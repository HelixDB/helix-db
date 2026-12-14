//! Literal execution of planner-selected cardinality programs.
//!
//! Every match arm implements the primitive named by executable IR. This
//! module may evaluate encoded arithmetic and execute cursor nodes, but it does
//! not substitute access families, batch leaves, reorder children, or push
//! windows across cursor operators.

use futures::future::BoxFuture;
use futures::{FutureExt, TryStreamExt};
use helix_ast::query::QueryValue;
use helix_ast::value::PropertyValue as AstPropertyValue;
use helix_planner::{exec, ir, properties};

use super::access::SearchReadLimit;
use super::*;
use crate::config::{TextElementType, VectorElementType};

pub(super) mod literal;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct EvaluatedCountWindow {
    pub(super) skip: usize,
    pub(super) take: Option<usize>,
}

// Keep leaf and recursive structural futures separate. Besides making a
// category mismatch unrepresentable, this bounds each recursive cursor frame
// by the structural operations instead of the much larger set of leaf reads.
enum CountCursorLeaf<'a> {
    EmptyRows,
    InputRows,
    NodeBitmap(&'a exec::ExecNodeBitmapExpr),
    EdgeBitmap(&'a exec::ExecEdgeBitmapExpr),
    NodeUnique {
        lookup: &'a exec::ExecNodeUniqueOwnerReadPlan,
        verification: &'a exec::ExecNodeAuthoritativeVerificationPlan,
    },
    NodeUniqueBatch {
        index: &'a exec::ExecNodeUniqueEqualityIndex,
        key: &'a helix_planner::catalog::ScopedPropertyKey,
        values: &'a ir::AtLeast<exec::ExecIndexedEqualityValue, 2>,
    },
    EdgeUnique {
        lookup: &'a exec::ExecEdgeUniqueOwnerReadPlan,
        verification: &'a exec::ExecEdgeAuthoritativeVerificationPlan,
    },
    EdgeUniqueBatch {
        index: &'a exec::ExecEdgeUniqueEqualityIndex,
        key: &'a helix_planner::catalog::ScopedPropertyKey,
        values: &'a ir::AtLeast<exec::ExecIndexedEqualityValue, 2>,
    },
    NodeRange(&'a exec::ExecNodeVerifiedRangeScanPlan),
    EdgeRange(&'a exec::ExecEdgeVerifiedRangeScanPlan),
    NodeAuthoritativeScan(&'a exec::ExecNodeAuthoritativeScanPredicate),
    EdgeAuthoritativeScan(&'a exec::ExecEdgeAuthoritativeScanPredicate),
    NodePointReads(&'a ir::ElementIds),
    EdgePointReads(&'a ir::ElementIds),
    NodeRuntimeInput(&'a exec::ExecRuntimeInputPlan),
    EdgeRuntimeInput(&'a exec::ExecRuntimeInputPlan),
    RuntimeInput(&'a exec::ExecRuntimeInputPlan),
    NodeFullScan,
    EdgeFullScan,
    NodeLabelBitmap(&'a ir::NonEmptyString),
    EdgeLabelBitmap(&'a ir::NonEmptyString),
    NodeVectorSearch {
        key: &'a helix_planner::catalog::NodeSearchIndexKey,
        index: &'a ir::SearchIndexPlan,
        query_vector: &'a ir::VectorQueryInputPlan,
        k: &'a ir::SearchLimitPlan,
    },
    EdgeVectorSearch {
        key: &'a helix_planner::catalog::EdgeSearchIndexKey,
        index: &'a ir::SearchIndexPlan,
        query_vector: &'a ir::VectorQueryInputPlan,
        k: &'a ir::SearchLimitPlan,
    },
    NodeTextSearch {
        key: &'a helix_planner::catalog::NodeSearchIndexKey,
        index: &'a ir::SearchIndexPlan,
        query_text: &'a ir::TextQueryInputPlan,
        k: &'a ir::SearchLimitPlan,
    },
    EdgeTextSearch {
        key: &'a helix_planner::catalog::EdgeSearchIndexKey,
        index: &'a ir::SearchIndexPlan,
        query_text: &'a ir::TextQueryInputPlan,
        k: &'a ir::SearchLimitPlan,
    },
    NodeDynamicEquality {
        index: &'a helix_planner::catalog::NodeEqualityIndexMeta,
        key: &'a helix_planner::catalog::ScopedPropertyKey,
        param: &'a ir::NonEmptyString,
    },
    EdgeDynamicEquality {
        index: &'a helix_planner::catalog::EdgeEqualityIndexMeta,
        key: &'a helix_planner::catalog::ScopedPropertyKey,
        param: &'a ir::NonEmptyString,
    },
    NodeDynamicMembership {
        index: &'a helix_planner::catalog::NodeEqualityIndexMeta,
        key: &'a helix_planner::catalog::ScopedPropertyKey,
        values: &'a ir::RuntimeEqualitySet,
    },
    EdgeDynamicMembership {
        index: &'a helix_planner::catalog::EdgeEqualityIndexMeta,
        key: &'a helix_planner::catalog::ScopedPropertyKey,
        values: &'a ir::RuntimeEqualitySet,
    },
}

impl EvaluatedCountWindow {
    fn apply(self, cardinality: usize) -> usize {
        let cardinality = cardinality.saturating_sub(self.skip);
        self.take.map_or(cardinality, |take| cardinality.min(take))
    }

    fn threshold(self) -> Option<usize> {
        self.take.map(|take| self.skip.saturating_add(take))
    }
}

pub(super) fn count_plan_window(plan: &exec::ExecCountPlan) -> Option<&exec::ExecCountWindowPlan> {
    match plan {
        exec::ExecCountPlan::Constant(_) => None,
        exec::ExecCountPlan::NodeBitmap(plan) => Some(&plan.window),
        exec::ExecCountPlan::EdgeBitmap(plan) => Some(&plan.window),
        exec::ExecCountPlan::NodeUnique(plan) => Some(&plan.window),
        exec::ExecCountPlan::EdgeUnique(plan) => Some(&plan.window),
        exec::ExecCountPlan::NodeRange(plan) => Some(&plan.window),
        exec::ExecCountPlan::EdgeRange(plan) => Some(&plan.window),
        exec::ExecCountPlan::NodeAuthoritativeScan(plan) => Some(&plan.window),
        exec::ExecCountPlan::EdgeAuthoritativeScan(plan) => Some(&plan.window),
        exec::ExecCountPlan::NodePointReads { window, .. }
        | exec::ExecCountPlan::EdgePointReads { window, .. }
        | exec::ExecCountPlan::NodeRuntimeInput { window, .. }
        | exec::ExecCountPlan::EdgeRuntimeInput { window, .. }
        | exec::ExecCountPlan::RuntimeInput { window, .. }
        | exec::ExecCountPlan::NodeFullScan { window }
        | exec::ExecCountPlan::EdgeFullScan { window }
        | exec::ExecCountPlan::NodeLabelBitmap { window, .. }
        | exec::ExecCountPlan::EdgeLabelBitmap { window, .. }
        | exec::ExecCountPlan::InputRows { window }
        | exec::ExecCountPlan::InputScalars { window } => Some(window),
        exec::ExecCountPlan::NodeVectorSearch(plan) => Some(&plan.window),
        exec::ExecCountPlan::EdgeVectorSearch(plan) => Some(&plan.window),
        exec::ExecCountPlan::NodeTextSearch(plan) => Some(&plan.window),
        exec::ExecCountPlan::EdgeTextSearch(plan) => Some(&plan.window),
        exec::ExecCountPlan::NodeDynamicEquality(plan) => Some(&plan.window),
        exec::ExecCountPlan::EdgeDynamicEquality(plan) => Some(&plan.window),
        exec::ExecCountPlan::NodeDynamicMembership(plan) => Some(&plan.window),
        exec::ExecCountPlan::EdgeDynamicMembership(plan) => Some(&plan.window),
        exec::ExecCountPlan::Stream(plan) => Some(&plan.window),
    }
}

impl<'db> ExecutionContext<'db> {
    pub(in crate::execution::interpreter) async fn execute_count(
        &mut self,
        input: ExecutionValue,
        plan: &exec::ExecCountPlan,
    ) -> Result<ExecutionValue> {
        plan.validate().map_err(|error| {
            HelixDbError::InvariantViolation(format!("invalid count program: {error:?}"))
        })?;
        pull::cardinality::validate_contract(self, plan)?;
        let evaluated_window = count_plan_window(plan)
            .map(|window| self.count_window(window))
            .transpose()?;
        let count = match plan {
            exec::ExecCountPlan::Constant(count) => *count,
            exec::ExecCountPlan::NodeBitmap(plan) => {
                let window = evaluated_window.expect("bitmap counts carry a window");
                let read = self.node_bitmap(&plan.bitmap, access::PARALLEL_INDEX_READS);
                window.apply(read.await?.len() as usize)
            }
            exec::ExecCountPlan::EdgeBitmap(plan) => {
                let window = evaluated_window.expect("bitmap counts carry a window");
                let read = self.edge_bitmap(&plan.bitmap, access::PARALLEL_INDEX_READS);
                window.apply(read.await?.len() as usize)
            }
            exec::ExecCountPlan::NodeUnique(plan) => {
                let window = evaluated_window.expect("unique counts carry a window");
                let read = self.verified_node_unique_owner(&plan.lookup, &plan.verification);
                window.apply(usize::from(read.await?.is_some()))
            }
            exec::ExecCountPlan::EdgeUnique(plan) => {
                let window = evaluated_window.expect("unique counts carry a window");
                let read = self.verified_edge_unique_owner(&plan.lookup, &plan.verification);
                window.apply(usize::from(read.await?.is_some()))
            }
            exec::ExecCountPlan::NodeRange(plan) => {
                validate_range_index("node_range:", &plan.driver.index.index_id, &plan.driver.key)?;
                let window = evaluated_window.expect("range counts carry a window");
                let filters = match &plan.membership {
                    exec::ExecNodeRangeMembershipPlan::All => Vec::new(),
                    exec::ExecNodeRangeMembershipPlan::BitmapFilters(filters) => {
                        self.read_children(
                            filters.iter().collect(),
                            access::PARALLEL_INDEX_READS,
                            |filter, reads| self.node_bitmap(filter, reads),
                        )
                        .try_collect::<Vec<_>>()
                        .await?
                    }
                };
                let membership = filters.iter().map(|bitmap| &**bitmap).collect::<Vec<_>>();
                let read = self.node_range_index_count_with_membership(
                    &plan.driver.key,
                    &plan.driver.range,
                    &membership,
                    window.threshold(),
                );
                let accepted = read.await?;
                window.apply(accepted)
            }
            exec::ExecCountPlan::EdgeRange(plan) => {
                validate_range_index("edge_range:", &plan.driver.index.index_id, &plan.driver.key)?;
                let window = evaluated_window.expect("range counts carry a window");
                let filters = match &plan.membership {
                    exec::ExecEdgeRangeMembershipPlan::All => Vec::new(),
                    exec::ExecEdgeRangeMembershipPlan::BitmapFilters(filters) => {
                        self.read_children(
                            filters.iter().collect(),
                            access::PARALLEL_INDEX_READS,
                            |filter, reads| self.edge_bitmap(filter, reads),
                        )
                        .try_collect::<Vec<_>>()
                        .await?
                    }
                };
                let membership = filters.iter().map(|bitmap| &**bitmap).collect::<Vec<_>>();
                let read = self.edge_range_index_count_with_membership(
                    &plan.driver.key,
                    &plan.driver.range,
                    &membership,
                    window.threshold(),
                );
                let accepted = read.await?;
                window.apply(accepted)
            }
            exec::ExecCountPlan::NodeAuthoritativeScan(plan) => {
                let window = evaluated_window.expect("scan counts carry a window");
                let read = self.authoritative_node_rows(&plan.predicate, window.threshold());
                let rows = read.await?;
                window.apply(rows)
            }
            exec::ExecCountPlan::EdgeAuthoritativeScan(plan) => {
                let window = evaluated_window.expect("scan counts carry a window");
                let read = self.authoritative_edge_rows(&plan.predicate, window.threshold());
                let rows = read.await?;
                window.apply(rows)
            }
            exec::ExecCountPlan::NodePointReads { ids, .. } => {
                let window = evaluated_window.expect("point-read counts carry a window");
                let read = self.existing_count(
                    exec::ElementKeyspace::NodeProperty,
                    ids.as_ref(),
                    window.threshold(),
                );
                window.apply(read.await?)
            }
            exec::ExecCountPlan::EdgePointReads { ids, .. } => {
                let window = evaluated_window.expect("point-read counts carry a window");
                let read = self.existing_count(
                    exec::ElementKeyspace::EdgeEndpoints,
                    ids.as_ref(),
                    window.threshold(),
                );
                window.apply(read.await?)
            }
            exec::ExecCountPlan::NodeRuntimeInput { input, .. } => {
                let window = evaluated_window.expect("runtime counts carry a window");
                let ids = self.runtime_ids(input)?;
                window.apply(
                    self.existing_count(
                        exec::ElementKeyspace::NodeProperty,
                        &ids,
                        window.threshold(),
                    )
                    .await?,
                )
            }
            exec::ExecCountPlan::EdgeRuntimeInput { input, .. } => {
                let window = evaluated_window.expect("runtime counts carry a window");
                let ids = self.runtime_ids(input)?;
                window.apply(
                    self.existing_count(
                        exec::ElementKeyspace::EdgeEndpoints,
                        &ids,
                        window.threshold(),
                    )
                    .await?,
                )
            }
            exec::ExecCountPlan::RuntimeInput { input, .. } => {
                let window = evaluated_window.expect("runtime counts carry a window");
                window.apply(self.runtime_row_count(input)?)
            }
            exec::ExecCountPlan::NodeFullScan { .. } => {
                let window = evaluated_window.expect("full-scan counts carry a window");
                let limit = positive_limit(window.threshold());
                let read = self.scan_element_ids(exec::ElementKeyspace::NodeProperty, limit);
                let ids = read.await?;
                window.apply(ids.len())
            }
            exec::ExecCountPlan::EdgeFullScan { .. } => {
                let window = evaluated_window.expect("full-scan counts carry a window");
                let limit = positive_limit(window.threshold());
                let read = self.scan_element_ids(exec::ElementKeyspace::EdgeEndpoints, limit);
                let ids = read.await?;
                window.apply(ids.len())
            }
            exec::ExecCountPlan::NodeLabelBitmap { label, .. } => {
                let window = evaluated_window.expect("label counts carry a window");
                let value = DbPropertyValue::String(label.as_ref().to_string());
                let read = self.lookup_equality_index_set("$label", &value);
                let bitmap = read.await?;
                window.apply(bitmap.len() as usize)
            }
            exec::ExecCountPlan::EdgeLabelBitmap { label, .. } => {
                let window = evaluated_window.expect("label counts carry a window");
                let bitmap = self.lookup_global_edge_label_index(label.as_ref()).await?;
                window.apply(bitmap.len() as usize)
            }
            exec::ExecCountPlan::NodeVectorSearch(plan) => {
                let window = evaluated_window.expect("search counts carry a window");
                let read = self.vector_search_results(
                    VectorElementType::Node,
                    &plan.key.label,
                    &plan.key.property,
                    &plan.index,
                    &plan.query_vector,
                    SearchReadLimit::new(&plan.k, None),
                );
                let results = read.await?;
                let ids = results
                    .into_iter()
                    .map(|result| result.entity_id().local_id())
                    .collect::<Vec<_>>();
                return self
                    .existing_count(
                        exec::ElementKeyspace::NodeProperty,
                        &ids,
                        window.threshold(),
                    )
                    .await
                    .map(|count| ExecutionValue::Count(window.apply(count)));
            }
            exec::ExecCountPlan::EdgeVectorSearch(plan) => {
                let window = evaluated_window.expect("search counts carry a window");
                let read = self.vector_search_results(
                    VectorElementType::Edge,
                    &plan.key.label,
                    &plan.key.property,
                    &plan.index,
                    &plan.query_vector,
                    SearchReadLimit::new(&plan.k, None),
                );
                let results = read.await?;
                let ids = results
                    .into_iter()
                    .map(|result| result.entity_id().local_id())
                    .collect::<Vec<_>>();
                return self
                    .existing_count(
                        exec::ElementKeyspace::EdgeEndpoints,
                        &ids,
                        window.threshold(),
                    )
                    .await
                    .map(|count| ExecutionValue::Count(window.apply(count)));
            }
            exec::ExecCountPlan::NodeTextSearch(plan) => {
                let window = evaluated_window.expect("search counts carry a window");
                let read = self.text_search_hits(
                    TextElementType::Node,
                    &plan.key.label,
                    &plan.key.property,
                    &plan.index,
                    &plan.query_text,
                    SearchReadLimit::new(&plan.k, None),
                );
                let results = read.await?;
                let ids = results
                    .into_iter()
                    .map(|result| result.entity_id)
                    .collect::<Vec<_>>();
                return self
                    .existing_count(
                        exec::ElementKeyspace::NodeProperty,
                        &ids,
                        window.threshold(),
                    )
                    .await
                    .map(|count| ExecutionValue::Count(window.apply(count)));
            }
            exec::ExecCountPlan::EdgeTextSearch(plan) => {
                let window = evaluated_window.expect("search counts carry a window");
                let read = self.text_search_hits(
                    TextElementType::Edge,
                    &plan.key.label,
                    &plan.key.property,
                    &plan.index,
                    &plan.query_text,
                    SearchReadLimit::new(&plan.k, None),
                );
                let results = read.await?;
                let ids = results
                    .into_iter()
                    .map(|result| result.entity_id)
                    .collect::<Vec<_>>();
                return self
                    .existing_count(
                        exec::ElementKeyspace::EdgeEndpoints,
                        &ids,
                        window.threshold(),
                    )
                    .await
                    .map(|count| ExecutionValue::Count(window.apply(count)));
            }
            exec::ExecCountPlan::NodeDynamicEquality(plan) => {
                validate_node_equality_index(&plan.index.index_id, &plan.key)?;
                let window = evaluated_window.expect("dynamic counts carry a window");
                let value = self.param_value(&plan.param)?;
                let read = self.lookup_managed_equality_union(
                    crate::index_lifecycle::IndexElementKind::Node,
                    &plan.key,
                    core::slice::from_ref(&value),
                );
                let ids = read.await?;
                window.apply(ids.len() as usize)
            }
            exec::ExecCountPlan::EdgeDynamicEquality(plan) => {
                validate_edge_equality_index(&plan.index.index_id, &plan.key)?;
                let window = evaluated_window.expect("dynamic counts carry a window");
                let value = self.param_value(&plan.param)?;
                let read = self.lookup_managed_equality_union(
                    crate::index_lifecycle::IndexElementKind::Edge,
                    &plan.key,
                    core::slice::from_ref(&value),
                );
                let ids = read.await?;
                window.apply(ids.len() as usize)
            }
            exec::ExecCountPlan::NodeDynamicMembership(plan) => {
                validate_node_equality_index(&plan.index.index_id, &plan.key)?;
                let window = evaluated_window.expect("dynamic counts carry a window");
                let ids = self
                    .dynamic_membership_ids(
                        crate::index_lifecycle::IndexElementKind::Node,
                        &plan.key,
                        &plan.values,
                        access::PARALLEL_INDEX_READS,
                        None,
                    )
                    .await?;
                window.apply(ids.len() as usize)
            }
            exec::ExecCountPlan::EdgeDynamicMembership(plan) => {
                validate_edge_equality_index(&plan.index.index_id, &plan.key)?;
                let window = evaluated_window.expect("dynamic counts carry a window");
                let ids = self
                    .dynamic_membership_ids(
                        crate::index_lifecycle::IndexElementKind::Edge,
                        &plan.key,
                        &plan.values,
                        access::PARALLEL_INDEX_READS,
                        None,
                    )
                    .await?;
                window.apply(ids.len() as usize)
            }
            exec::ExecCountPlan::Stream(plan) => {
                let mut dependency = Some(input);
                self.count_cursor_cardinality(
                    &plan.cursor,
                    &mut dependency,
                    evaluated_window.expect("stream counts carry a window"),
                )
                .await?
            }
            exec::ExecCountPlan::InputRows { .. } => {
                let rows = match input {
                    ExecutionValue::Stream(rows) => rows.len(),
                    other @ (ExecutionValue::FoldedStream(_)
                    | ExecutionValue::Count(_)
                    | ExecutionValue::Bool(_)
                    | ExecutionValue::Scalars(_)
                    | ExecutionValue::IndexDdlReceipt(_)
                    | ExecutionValue::IndexOperationStatus(_)) => {
                        return Err(count_shape_error("rows", &other));
                    }
                };
                evaluated_window
                    .expect("row-input counts carry a window")
                    .apply(rows)
            }
            exec::ExecCountPlan::InputScalars { .. } => {
                let scalars = match input {
                    ExecutionValue::Count(_) | ExecutionValue::Bool(_) => 1,
                    ExecutionValue::Scalars(values) => values.len(),
                    other @ (ExecutionValue::Stream(_)
                    | ExecutionValue::FoldedStream(_)
                    | ExecutionValue::IndexDdlReceipt(_)
                    | ExecutionValue::IndexOperationStatus(_)) => {
                        return Err(count_shape_error("scalar items", &other));
                    }
                };
                evaluated_window
                    .expect("scalar-input counts carry a window")
                    .apply(scalars)
            }
        };
        Ok(ExecutionValue::Count(count))
    }

    pub(super) fn count_window(
        &self,
        plan: &exec::ExecCountWindowPlan,
    ) -> Result<EvaluatedCountWindow> {
        let mut resolve = |name: &ir::NonEmptyString| self.count_bound_param(name);
        let skip = plan.skip.evaluate(&mut resolve)?;
        let take = match &plan.take {
            exec::ExecCountTake::All => None,
            exec::ExecCountTake::AtMost(take) => Some(take.evaluate(&mut resolve)?),
        };
        Ok(EvaluatedCountWindow { skip, take })
    }

    fn count_bound_param(&self, name: &ir::NonEmptyString) -> Result<usize> {
        if let Some(value) = self.params.values.get(name) {
            let AstPropertyValue::I64(value) = value else {
                return Err(HelixDbError::Query(format!(
                    "count window parameter `{name}` is not a non-negative integer"
                )));
            };
            return usize::try_from(*value).map_err(|_| {
                HelixDbError::Query(format!(
                    "count window parameter `{name}` is not a non-negative integer"
                ))
            });
        }
        let Some(value) = self.params.query_values.get(name) else {
            return Err(HelixDbError::UnboundParameter {
                used_as: crate::error::ParameterUse::CountWindow,
                name: name.to_string(),
            });
        };
        let QueryValue::I64(value) = value else {
            return Err(HelixDbError::Query(format!(
                "count window parameter `{name}` is not a non-negative integer"
            )));
        };
        usize::try_from(*value).map_err(|_| {
            HelixDbError::Query(format!(
                "count window parameter `{name}` is not a non-negative integer"
            ))
        })
    }

    pub(super) fn runtime_ids(&self, input: &exec::ExecRuntimeInputPlan) -> Result<Vec<u64>> {
        match input {
            exec::ExecRuntimeInputPlan::Param(param) => self.param_ids(param),
            exec::ExecRuntimeInputPlan::Variable(variable) => {
                let value = self.variable_value(variable)?;
                Ok(match value {
                    ExecutionValue::Stream(rows) => rows
                        .iter()
                        .filter_map(|row| row.current.as_ref().map(ElementRef::id))
                        .collect::<Vec<_>>(),
                    other @ (ExecutionValue::FoldedStream(_)
                    | ExecutionValue::Count(_)
                    | ExecutionValue::Bool(_)
                    | ExecutionValue::Scalars(_)
                    | ExecutionValue::IndexDdlReceipt(_)
                    | ExecutionValue::IndexOperationStatus(_)) => {
                        return Err(count_shape_error("element rows", other));
                    }
                })
            }
        }
    }

    fn runtime_row_count(&self, input: &exec::ExecRuntimeInputPlan) -> Result<usize> {
        match input {
            exec::ExecRuntimeInputPlan::Param(param) => self.param_ids(param).map(|ids| ids.len()),
            exec::ExecRuntimeInputPlan::Variable(variable) => {
                match self.variable_value(variable)? {
                    ExecutionValue::Stream(rows) => Ok(rows.len()),
                    other @ (ExecutionValue::FoldedStream(_)
                    | ExecutionValue::Count(_)
                    | ExecutionValue::Bool(_)
                    | ExecutionValue::Scalars(_)
                    | ExecutionValue::IndexDdlReceipt(_)
                    | ExecutionValue::IndexOperationStatus(_)) => {
                        Err(count_shape_error("rows", other))
                    }
                }
            }
        }
    }

    /// How many of `ids` exist, counting no further than `threshold`.
    ///
    /// Existence is read in multi-gets of at most
    /// [`helix_planner::cost::RECORD_BATCH_ROWS`] keys, and never of more keys
    /// than the threshold still needs.
    async fn existing_count(
        &self,
        keyspace: exec::ElementKeyspace,
        mut ids: &[u64],
        threshold: Option<usize>,
    ) -> Result<usize> {
        const BATCH: usize = helix_planner::cost::RECORD_BATCH_ROWS as usize;
        let mut count = 0usize;
        loop {
            let wanted = threshold.map_or(BATCH, |threshold| {
                threshold.saturating_sub(count).min(BATCH)
            });
            if wanted == 0 || ids.is_empty() {
                return Ok(count);
            }
            let (batch, rest) = ids.split_at(wanted.min(ids.len()));
            ids = rest;
            let keys = batch
                .iter()
                .map(|id| {
                    access::kv::physical_element_key(
                        self.tenant_scope,
                        &exec::KvKey::from_id(keyspace, *id),
                    )
                    .2
                })
                .collect::<Vec<_>>();
            // Boxed: the recursive count frames that await this stay small.
            count = count.saturating_add(
                Box::pin(self.multi_get_raw(&keys))
                    .await?
                    .iter()
                    .filter(|record| record.is_some())
                    .count(),
            );
        }
    }

    async fn authoritative_node_rows(
        &self,
        predicate: &exec::ExecNodeAuthoritativeScanPredicate,
        threshold: Option<usize>,
    ) -> Result<usize> {
        if threshold == Some(0) {
            return Ok(0);
        }
        let predicate = match predicate {
            exec::ExecNodeAuthoritativeScanPredicate::NullEquality { key } => {
                let read = self.null_equality_rows(
                    crate::index_lifecycle::IndexElementKind::Node,
                    key,
                    None,
                );
                let rows = usize::try_from(read.await?.len()).unwrap_or(usize::MAX);
                return Ok(threshold.map_or(rows, |threshold| rows.min(threshold)));
            }
            exec::ExecNodeAuthoritativeScanPredicate::Predicate(predicate) => predicate,
        };
        let keyspace = exec::ElementKeyspace::NodeProperty;
        let mut iter = self
            .open_raw_range(
                access::kv::physical_element_rows(keyspace).start(),
                access::kv::physical_element_rows(keyspace).end(),
            )
            .await?;
        let mut accepted = 0usize;
        let mut buffers = crate::encoding::v2::values::property::view::Buffers::default();
        while !threshold.is_some_and(|threshold| accepted >= threshold) {
            self.check_execution_deadline()?;
            let Some(entry) = iter.next().await? else {
                break;
            };
            let key = self.tenant_scope.strip_key(&entry.key).ok_or_else(|| {
                HelixDbError::InvariantViolation(
                    "tenant-scoped count returned key outside tenant prefix".into(),
                )
            })?;
            let Some(id) = access::kv::parse_element_id(keyspace, key) else {
                continue;
            };
            let row = ExecutionRow::current(ElementRef::Node(id));
            // Nothing writes between the scan and this read, so the scanned
            // record is the one storage would return. The predicate accounts
            // for it as the storage read it replaces, only if it reads it.
            let record = storage::ScannedRecord {
                key: entry.key,
                value: entry.value,
            };
            let read =
                self.eval_predicate_plan_on_record(&row, predicate, Some(record), &mut buffers);
            if read.await? {
                accepted = accepted.saturating_add(1);
            }
        }
        Ok(accepted)
    }

    async fn authoritative_edge_rows(
        &self,
        predicate: &exec::ExecEdgeAuthoritativeScanPredicate,
        threshold: Option<usize>,
    ) -> Result<usize> {
        if threshold == Some(0) {
            return Ok(0);
        }
        let predicate = match predicate {
            exec::ExecEdgeAuthoritativeScanPredicate::NullEquality { key } => {
                let read = self.null_equality_rows(
                    crate::index_lifecycle::IndexElementKind::Edge,
                    key,
                    None,
                );
                let rows = usize::try_from(read.await?.len()).unwrap_or(usize::MAX);
                return Ok(threshold.map_or(rows, |threshold| rows.min(threshold)));
            }
            exec::ExecEdgeAuthoritativeScanPredicate::Predicate(predicate) => predicate,
        };
        let keyspace = exec::ElementKeyspace::EdgeEndpoints;
        let mut iter = self
            .open_raw_range(
                access::kv::physical_element_rows(keyspace).start(),
                access::kv::physical_element_rows(keyspace).end(),
            )
            .await?;
        let mut accepted = 0usize;
        while !threshold.is_some_and(|threshold| accepted >= threshold) {
            self.check_execution_deadline()?;
            let Some(entry) = iter.next().await? else {
                break;
            };
            let key = self.tenant_scope.strip_key(&entry.key).ok_or_else(|| {
                HelixDbError::InvariantViolation(
                    "tenant-scoped count returned key outside tenant prefix".into(),
                )
            })?;
            let Some(id) = access::kv::parse_element_id(keyspace, key) else {
                continue;
            };
            let row = ExecutionRow::current(ElementRef::Edge(id));
            let read = self.eval_predicate_plan(&row, predicate);
            if read.await? {
                accepted = accepted.saturating_add(1);
            }
        }
        Ok(accepted)
    }

    /// Execute the exact unique-owner primitive of a node index and verify
    /// the authoritative node; see [`Self::verified_unique_owner`].
    pub(in crate::execution::interpreter) async fn verified_node_unique_owner(
        &self,
        lookup: &exec::ExecNodeUniqueOwnerReadPlan,
        verification: &exec::ExecNodeAuthoritativeVerificationPlan,
    ) -> Result<Option<u64>> {
        validate_node_equality_index(&lookup.index.metadata().index_id, &lookup.key)?;
        self.verified_unique_owner(
            crate::index_lifecycle::IndexElementKind::Node,
            (&lookup.key, &lookup.value),
            (&verification.key, &verification.value),
        )
        .await
    }

    /// Execute the exact unique-owner primitive of an edge index and verify
    /// the authoritative edge; see [`Self::verified_unique_owner`].
    pub(in crate::execution::interpreter) async fn verified_edge_unique_owner(
        &self,
        lookup: &exec::ExecEdgeUniqueOwnerReadPlan,
        verification: &exec::ExecEdgeAuthoritativeVerificationPlan,
    ) -> Result<Option<u64>> {
        validate_edge_equality_index(&lookup.index.metadata().index_id, &lookup.key)?;
        self.verified_unique_owner(
            crate::index_lifecycle::IndexElementKind::Edge,
            (&lookup.key, &lookup.value),
            (&verification.key, &verification.value),
        )
        .await
    }

    /// Read the owner of `lookup` in the Active unique lane of `kind` and
    /// verify its authoritative row against `verification`.
    ///
    /// An absent owner is a legitimate miss. A present owner whose label or
    /// indexed value disagrees with the plan is catalog corruption, never a
    /// reason to substitute an authoritative scan.
    async fn verified_unique_owner(
        &self,
        kind: crate::index_lifecycle::IndexElementKind,
        lookup: (
            &helix_planner::catalog::ScopedPropertyKey,
            &exec::ExecIndexedEqualityValue,
        ),
        verification: (
            &helix_planner::catalog::ScopedPropertyKey,
            &exec::ExecIndexedEqualityValue,
        ),
    ) -> Result<Option<u64>> {
        if lookup != verification {
            return Err(HelixDbError::InvariantViolation(
                "unique verification does not match its exact owner lookup".to_string(),
            ));
        }
        let (key, value) = lookup;
        let lookup_value = literal::Value::new(value, self.row_memory.as_ref())?;
        let read = self.lookup_managed_equality_point_exact(kind, key, &lookup_value, true);
        let ids = read.await?;
        let mut ids = ids.into_iter();
        let Some(id) = ids.next() else {
            return Ok(None);
        };
        let row = ExecutionRow::current(match kind {
            crate::index_lifecycle::IndexElementKind::Node => ElementRef::Node(id),
            crate::index_lifecycle::IndexElementKind::Edge => ElementRef::Edge(id),
        });
        crate::index_lifecycle::secondary::record_equality_graph_read();
        let verified = self
            .row_properties_match(&row, &["$label", key.property.as_ref()], |properties| {
                let label_matches = properties
                    .iter()
                    .find(|property| property.name == "$label")
                    .and_then(|property| property.value.as_str())
                    == Some(key.label.as_ref());
                let value_matches = properties
                    .iter()
                    .find(|property| property.name == key.property.as_ref())
                    .is_some_and(|property| property.value.eq_value(&lookup_value));
                label_matches && value_matches
            })
            .await?;
        if !verified {
            return Err(HelixDbError::IndexCatalogCorruption(format!(
                "unique equality owner disagrees with its authoritative {}",
                match kind {
                    crate::index_lifecycle::IndexElementKind::Node => "node",
                    crate::index_lifecycle::IndexElementKind::Edge => "edge",
                }
            )));
        }
        Ok(Some(id))
    }

    /// Resolve a bitmap program, reading the children of each `Union` and
    /// `Intersect` concurrently in plan order within `reads` leaf reads.
    pub(in crate::execution::interpreter) fn node_bitmap<'a>(
        &'a self,
        expression: &'a exec::ExecNodeBitmapExpr,
        reads: core::num::NonZeroUsize,
    ) -> crate::query_resources::future::Admitted<'a, crate::query_resources::bitmap::Bitmap> {
        crate::query_resources::future::Admitted::new(self.row_memory.as_ref(), async move {
            self.check_execution_deadline()?;
            match expression {
                exec::ExecNodeBitmapExpr::PointRead { index, key, value } => {
                    validate_node_equality_index(&index.metadata().index_id, key)?;
                    let value = literal::Value::new(value, self.row_memory.as_ref())?;
                    self.lookup_managed_equality_point_exact(
                        crate::index_lifecycle::IndexElementKind::Node,
                        key,
                        &value,
                        false,
                    )
                    .await
                }
                exec::ExecNodeBitmapExpr::BatchedUnionRead { index, key, values } => {
                    validate_node_equality_index(&index.metadata().index_id, key)?;
                    let values = literal::Batch::new(values.as_ref(), self.row_memory.as_ref())?;
                    self.lookup_managed_equality_literal_batch(
                        crate::index_lifecycle::IndexElementKind::Node,
                        key,
                        &values,
                    )
                    .await
                }
                exec::ExecNodeBitmapExpr::Union { driver, rest } => {
                    access::union(
                        self.read_children(
                            core::iter::once(driver.as_ref())
                                .chain(rest.iter())
                                .collect(),
                            reads,
                            |child, reads| self.node_bitmap(child, reads),
                        ),
                        self.row_memory.as_ref(),
                    )
                    .await
                }
                exec::ExecNodeBitmapExpr::Intersect { driver, rest } => {
                    access::intersection(
                        self.read_children(
                            core::iter::once(driver.as_ref())
                                .chain(rest.iter())
                                .collect(),
                            reads,
                            |child, reads| self.node_bitmap(child, reads),
                        ),
                        self.row_memory.as_ref(),
                    )
                    .await
                }
            }
        })
    }

    /// Resolve a bitmap program, reading the children of each `Union` and
    /// `Intersect` concurrently in plan order within `reads` leaf reads.
    pub(in crate::execution::interpreter) fn edge_bitmap<'a>(
        &'a self,
        expression: &'a exec::ExecEdgeBitmapExpr,
        reads: core::num::NonZeroUsize,
    ) -> crate::query_resources::future::Admitted<'a, crate::query_resources::bitmap::Bitmap> {
        crate::query_resources::future::Admitted::new(self.row_memory.as_ref(), async move {
            self.check_execution_deadline()?;
            match expression {
                exec::ExecEdgeBitmapExpr::PointRead { index, key, value } => {
                    validate_edge_equality_index(&index.metadata().index_id, key)?;
                    let value = literal::Value::new(value, self.row_memory.as_ref())?;
                    self.lookup_managed_equality_point_exact(
                        crate::index_lifecycle::IndexElementKind::Edge,
                        key,
                        &value,
                        false,
                    )
                    .await
                }
                exec::ExecEdgeBitmapExpr::BatchedUnionRead { index, key, values } => {
                    validate_edge_equality_index(&index.metadata().index_id, key)?;
                    let values = literal::Batch::new(values.as_ref(), self.row_memory.as_ref())?;
                    self.lookup_managed_equality_literal_batch(
                        crate::index_lifecycle::IndexElementKind::Edge,
                        key,
                        &values,
                    )
                    .await
                }
                exec::ExecEdgeBitmapExpr::Union { driver, rest } => {
                    access::union(
                        self.read_children(
                            core::iter::once(driver.as_ref())
                                .chain(rest.iter())
                                .collect(),
                            reads,
                            |child, reads| self.edge_bitmap(child, reads),
                        ),
                        self.row_memory.as_ref(),
                    )
                    .await
                }
                exec::ExecEdgeBitmapExpr::Intersect { driver, rest } => {
                    access::intersection(
                        self.read_children(
                            core::iter::once(driver.as_ref())
                                .chain(rest.iter())
                                .collect(),
                            reads,
                            |child, reads| self.edge_bitmap(child, reads),
                        ),
                        self.row_memory.as_ref(),
                    )
                    .await
                }
            }
        })
    }

    /// Count an exact recursive cursor without constructing its terminal row collection.
    ///
    /// Identity-sensitive cursor nodes still call `count_cursor`, which materializes only
    /// because their selected primitive requires complete rows. Source cursors and the
    /// terminal filter/window nodes execute directly to a scalar and honor the encoded
    /// accepted-row threshold.
    fn count_cursor_cardinality<'a>(
        &'a mut self,
        cursor: &'a exec::ExecCountCursorPlan,
        dependency: &'a mut Option<ExecutionValue>,
        window: EvaluatedCountWindow,
    ) -> BoxFuture<'a, Result<usize>> {
        async move {
            self.check_execution_deadline()?;
            let cardinality = match cursor {
                exec::ExecCountCursorPlan::EmptyRows => 0,
                exec::ExecCountCursorPlan::InputRows => match dependency.take() {
                    Some(ExecutionValue::Stream(rows)) => rows.len(),
                    Some(other) => return Err(count_shape_error("rows", &other)),
                    None => {
                        return Err(HelixDbError::InvariantViolation(
                            "count cursor consumed its row dependency more than once".to_string(),
                        ));
                    }
                },
                exec::ExecCountCursorPlan::NodeBitmap(bitmap) => {
                    let read = self.node_bitmap(bitmap, access::PARALLEL_INDEX_READS);
                    read.await?.len() as usize
                }
                exec::ExecCountCursorPlan::EdgeBitmap(bitmap) => {
                    let read = self.edge_bitmap(bitmap, access::PARALLEL_INDEX_READS);
                    read.await?.len() as usize
                }
                exec::ExecCountCursorPlan::NodeUnique {
                    lookup,
                    verification,
                } => usize::from(
                    self.verified_node_unique_owner(lookup, verification)
                        .await?
                        .is_some(),
                ),
                exec::ExecCountCursorPlan::EdgeUnique {
                    lookup,
                    verification,
                } => usize::from(
                    self.verified_edge_unique_owner(lookup, verification)
                        .await?
                        .is_some(),
                ),
                exec::ExecCountCursorPlan::EdgeUniqueBatch { index, key, values } => {
                    let read = self.edge_unique_batch_ids(index, key, values);
                    read.await?.len() as usize
                }
                exec::ExecCountCursorPlan::NodeUniqueBatch { index, key, values } => {
                    let read = self.node_unique_batch_ids(index, key, values);
                    read.await?.len() as usize
                }
                exec::ExecCountCursorPlan::NodeRange(plan) => {
                    validate_range_index("node_range:", &plan.index.index_id, &plan.key)?;
                    self.node_range_index_count_with_membership(
                        &plan.key,
                        &plan.range,
                        &[],
                        window.threshold(),
                    )
                    .await?
                }
                exec::ExecCountCursorPlan::EdgeRange(plan) => {
                    validate_range_index("edge_range:", &plan.index.index_id, &plan.key)?;
                    self.edge_range_index_count_with_membership(
                        &plan.key,
                        &plan.range,
                        &[],
                        window.threshold(),
                    )
                    .await?
                }
                exec::ExecCountCursorPlan::NodeAuthoritativeScan(predicate) => {
                    self.authoritative_node_rows(predicate, window.threshold())
                        .await?
                }
                exec::ExecCountCursorPlan::EdgeAuthoritativeScan(predicate) => {
                    self.authoritative_edge_rows(predicate, window.threshold())
                        .await?
                }
                exec::ExecCountCursorPlan::NodePointReads(ids) => {
                    self.existing_count(
                        exec::ElementKeyspace::NodeProperty,
                        ids.as_ref(),
                        window.threshold(),
                    )
                    .await?
                }
                exec::ExecCountCursorPlan::EdgePointReads(ids) => {
                    self.existing_count(
                        exec::ElementKeyspace::EdgeEndpoints,
                        ids.as_ref(),
                        window.threshold(),
                    )
                    .await?
                }
                exec::ExecCountCursorPlan::NodeRuntimeInput(input) => {
                    let ids = self.runtime_ids(input)?;
                    self.existing_count(
                        exec::ElementKeyspace::NodeProperty,
                        &ids,
                        window.threshold(),
                    )
                    .await?
                }
                exec::ExecCountCursorPlan::EdgeRuntimeInput(input) => {
                    let ids = self.runtime_ids(input)?;
                    self.existing_count(
                        exec::ElementKeyspace::EdgeEndpoints,
                        &ids,
                        window.threshold(),
                    )
                    .await?
                }
                exec::ExecCountCursorPlan::RuntimeInput(input) => self.runtime_row_count(input)?,
                exec::ExecCountCursorPlan::NodeFullScan => {
                    let limit = positive_limit(window.threshold());
                    self.scan_element_ids(exec::ElementKeyspace::NodeProperty, limit)
                        .await?
                        .len()
                }
                exec::ExecCountCursorPlan::EdgeFullScan => {
                    let limit = positive_limit(window.threshold());
                    self.scan_element_ids(exec::ElementKeyspace::EdgeEndpoints, limit)
                        .await?
                        .len()
                }
                exec::ExecCountCursorPlan::NodeLabelBitmap(label) => {
                    let value = DbPropertyValue::String(label.as_ref().to_string());
                    self.lookup_equality_index_set("$label", &value)
                        .await?
                        .len() as usize
                }
                exec::ExecCountCursorPlan::EdgeLabelBitmap(label) => {
                    self.lookup_global_edge_label_index(label.as_ref())
                        .await?
                        .len() as usize
                }
                exec::ExecCountCursorPlan::NodeVectorSearch {
                    key,
                    index,
                    query_vector,
                    k,
                } => {
                    let results = self
                        .vector_search_results(
                            VectorElementType::Node,
                            &key.label,
                            &key.property,
                            index,
                            query_vector,
                            SearchReadLimit::new(k, None),
                        )
                        .await?;
                    let ids = results
                        .into_iter()
                        .map(|result| result.entity_id().local_id())
                        .collect::<Vec<_>>();
                    return self
                        .existing_count(
                            exec::ElementKeyspace::NodeProperty,
                            &ids,
                            window.threshold(),
                        )
                        .await
                        .map(|cardinality| window.apply(cardinality));
                }
                exec::ExecCountCursorPlan::EdgeVectorSearch {
                    key,
                    index,
                    query_vector,
                    k,
                } => {
                    let results = self
                        .vector_search_results(
                            VectorElementType::Edge,
                            &key.label,
                            &key.property,
                            index,
                            query_vector,
                            SearchReadLimit::new(k, None),
                        )
                        .await?;
                    let ids = results
                        .into_iter()
                        .map(|result| result.entity_id().local_id())
                        .collect::<Vec<_>>();
                    return self
                        .existing_count(
                            exec::ElementKeyspace::EdgeEndpoints,
                            &ids,
                            window.threshold(),
                        )
                        .await
                        .map(|cardinality| window.apply(cardinality));
                }
                exec::ExecCountCursorPlan::NodeTextSearch {
                    key,
                    index,
                    query_text,
                    k,
                } => {
                    let hits = self
                        .text_search_hits(
                            TextElementType::Node,
                            &key.label,
                            &key.property,
                            index,
                            query_text,
                            SearchReadLimit::new(k, None),
                        )
                        .await?;
                    let ids = hits
                        .into_iter()
                        .map(|result| result.entity_id)
                        .collect::<Vec<_>>();
                    return self
                        .existing_count(
                            exec::ElementKeyspace::NodeProperty,
                            &ids,
                            window.threshold(),
                        )
                        .await
                        .map(|cardinality| window.apply(cardinality));
                }
                exec::ExecCountCursorPlan::EdgeTextSearch {
                    key,
                    index,
                    query_text,
                    k,
                } => {
                    let hits = self
                        .text_search_hits(
                            TextElementType::Edge,
                            &key.label,
                            &key.property,
                            index,
                            query_text,
                            SearchReadLimit::new(k, None),
                        )
                        .await?;
                    let ids = hits
                        .into_iter()
                        .map(|result| result.entity_id)
                        .collect::<Vec<_>>();
                    return self
                        .existing_count(
                            exec::ElementKeyspace::EdgeEndpoints,
                            &ids,
                            window.threshold(),
                        )
                        .await
                        .map(|cardinality| window.apply(cardinality));
                }
                exec::ExecCountCursorPlan::NodeDynamicEquality { index, key, param } => {
                    validate_node_equality_index(&index.index_id, key)?;
                    let value = self.param_value(param)?;
                    self.lookup_managed_equality_union(
                        crate::index_lifecycle::IndexElementKind::Node,
                        key,
                        core::slice::from_ref(&value),
                    )
                    .await?
                    .len() as usize
                }
                exec::ExecCountCursorPlan::EdgeDynamicEquality { index, key, param } => {
                    validate_edge_equality_index(&index.index_id, key)?;
                    let value = self.param_value(param)?;
                    self.lookup_managed_equality_union(
                        crate::index_lifecycle::IndexElementKind::Edge,
                        key,
                        core::slice::from_ref(&value),
                    )
                    .await?
                    .len() as usize
                }
                exec::ExecCountCursorPlan::NodeDynamicMembership { index, key, values } => {
                    validate_node_equality_index(&index.index_id, key)?;
                    self.dynamic_membership_ids(
                        crate::index_lifecycle::IndexElementKind::Node,
                        key,
                        values,
                        access::PARALLEL_INDEX_READS,
                        None,
                    )
                    .await?
                    .len() as usize
                }
                exec::ExecCountCursorPlan::EdgeDynamicMembership { index, key, values } => {
                    validate_edge_equality_index(&index.index_id, key)?;
                    self.dynamic_membership_ids(
                        crate::index_lifecycle::IndexElementKind::Edge,
                        key,
                        values,
                        access::PARALLEL_INDEX_READS,
                        None,
                    )
                    .await?
                    .len() as usize
                }
                exec::ExecCountCursorPlan::Filter { .. }
                | exec::ExecCountCursorPlan::IndexMembership { .. }
                | exec::ExecCountCursorPlan::Grep { .. }
                | exec::ExecCountCursorPlan::NodeSubstring { .. }
                | exec::ExecCountCursorPlan::EdgeSubstring { .. }
                | exec::ExecCountCursorPlan::Window { .. }
                | exec::ExecCountCursorPlan::Union { .. }
                | exec::ExecCountCursorPlan::Intersect { .. }
                | exec::ExecCountCursorPlan::Order { .. }
                | exec::ExecCountCursorPlan::Expand { .. }
                | exec::ExecCountCursorPlan::VectorSearch { .. }
                | exec::ExecCountCursorPlan::TextSearch { .. }
                | exec::ExecCountCursorPlan::Variable { .. }
                | exec::ExecCountCursorPlan::Distinct { .. } => {
                    return self
                        .pull_count_cardinality(cursor, dependency, window.skip, window.take)
                        .await;
                }
            };
            Ok(window.apply(cardinality))
        }
        .boxed()
    }

    pub(super) fn count_cursor<'a>(
        &'a mut self,
        cursor: &'a exec::ExecCountCursorPlan,
        dependency: &'a mut Option<ExecutionValue>,
    ) -> BoxFuture<'a, Result<Vec<ExecutionRow>>> {
        match cursor {
            exec::ExecCountCursorPlan::EmptyRows => {
                self.count_cursor_leaf(CountCursorLeaf::EmptyRows, dependency)
            }
            exec::ExecCountCursorPlan::InputRows => {
                self.count_cursor_leaf(CountCursorLeaf::InputRows, dependency)
            }
            exec::ExecCountCursorPlan::NodeBitmap(bitmap) => {
                self.count_cursor_leaf(CountCursorLeaf::NodeBitmap(bitmap), dependency)
            }
            exec::ExecCountCursorPlan::EdgeBitmap(bitmap) => {
                self.count_cursor_leaf(CountCursorLeaf::EdgeBitmap(bitmap), dependency)
            }
            exec::ExecCountCursorPlan::NodeUnique {
                lookup,
                verification,
            } => self.count_cursor_leaf(
                CountCursorLeaf::NodeUnique {
                    lookup,
                    verification,
                },
                dependency,
            ),
            exec::ExecCountCursorPlan::NodeUniqueBatch { index, key, values } => self
                .count_cursor_leaf(
                    CountCursorLeaf::NodeUniqueBatch { index, key, values },
                    dependency,
                ),
            exec::ExecCountCursorPlan::EdgeUnique {
                lookup,
                verification,
            } => self.count_cursor_leaf(
                CountCursorLeaf::EdgeUnique {
                    lookup,
                    verification,
                },
                dependency,
            ),
            exec::ExecCountCursorPlan::EdgeUniqueBatch { index, key, values } => self
                .count_cursor_leaf(
                    CountCursorLeaf::EdgeUniqueBatch { index, key, values },
                    dependency,
                ),
            exec::ExecCountCursorPlan::NodeRange(plan) => {
                self.count_cursor_leaf(CountCursorLeaf::NodeRange(plan), dependency)
            }
            exec::ExecCountCursorPlan::EdgeRange(plan) => {
                self.count_cursor_leaf(CountCursorLeaf::EdgeRange(plan), dependency)
            }
            exec::ExecCountCursorPlan::NodeAuthoritativeScan(predicate) => self.count_cursor_leaf(
                CountCursorLeaf::NodeAuthoritativeScan(predicate),
                dependency,
            ),
            exec::ExecCountCursorPlan::EdgeAuthoritativeScan(predicate) => self.count_cursor_leaf(
                CountCursorLeaf::EdgeAuthoritativeScan(predicate),
                dependency,
            ),
            exec::ExecCountCursorPlan::NodePointReads(ids) => {
                self.count_cursor_leaf(CountCursorLeaf::NodePointReads(ids), dependency)
            }
            exec::ExecCountCursorPlan::EdgePointReads(ids) => {
                self.count_cursor_leaf(CountCursorLeaf::EdgePointReads(ids), dependency)
            }
            exec::ExecCountCursorPlan::NodeRuntimeInput(input) => {
                self.count_cursor_leaf(CountCursorLeaf::NodeRuntimeInput(input), dependency)
            }
            exec::ExecCountCursorPlan::EdgeRuntimeInput(input) => {
                self.count_cursor_leaf(CountCursorLeaf::EdgeRuntimeInput(input), dependency)
            }
            exec::ExecCountCursorPlan::RuntimeInput(input) => {
                self.count_cursor_leaf(CountCursorLeaf::RuntimeInput(input), dependency)
            }
            exec::ExecCountCursorPlan::NodeFullScan => {
                self.count_cursor_leaf(CountCursorLeaf::NodeFullScan, dependency)
            }
            exec::ExecCountCursorPlan::EdgeFullScan => {
                self.count_cursor_leaf(CountCursorLeaf::EdgeFullScan, dependency)
            }
            exec::ExecCountCursorPlan::NodeLabelBitmap(label) => {
                self.count_cursor_leaf(CountCursorLeaf::NodeLabelBitmap(label), dependency)
            }
            exec::ExecCountCursorPlan::EdgeLabelBitmap(label) => {
                self.count_cursor_leaf(CountCursorLeaf::EdgeLabelBitmap(label), dependency)
            }
            exec::ExecCountCursorPlan::NodeVectorSearch {
                key,
                index,
                query_vector,
                k,
            } => self.count_cursor_leaf(
                CountCursorLeaf::NodeVectorSearch {
                    key,
                    index,
                    query_vector,
                    k,
                },
                dependency,
            ),
            exec::ExecCountCursorPlan::EdgeVectorSearch {
                key,
                index,
                query_vector,
                k,
            } => self.count_cursor_leaf(
                CountCursorLeaf::EdgeVectorSearch {
                    key,
                    index,
                    query_vector,
                    k,
                },
                dependency,
            ),
            exec::ExecCountCursorPlan::NodeTextSearch {
                key,
                index,
                query_text,
                k,
            } => self.count_cursor_leaf(
                CountCursorLeaf::NodeTextSearch {
                    key,
                    index,
                    query_text,
                    k,
                },
                dependency,
            ),
            exec::ExecCountCursorPlan::EdgeTextSearch {
                key,
                index,
                query_text,
                k,
            } => self.count_cursor_leaf(
                CountCursorLeaf::EdgeTextSearch {
                    key,
                    index,
                    query_text,
                    k,
                },
                dependency,
            ),
            exec::ExecCountCursorPlan::NodeDynamicEquality { index, key, param } => self
                .count_cursor_leaf(
                    CountCursorLeaf::NodeDynamicEquality { index, key, param },
                    dependency,
                ),
            exec::ExecCountCursorPlan::EdgeDynamicEquality { index, key, param } => self
                .count_cursor_leaf(
                    CountCursorLeaf::EdgeDynamicEquality { index, key, param },
                    dependency,
                ),
            exec::ExecCountCursorPlan::NodeDynamicMembership { index, key, values } => self
                .count_cursor_leaf(
                    CountCursorLeaf::NodeDynamicMembership { index, key, values },
                    dependency,
                ),
            exec::ExecCountCursorPlan::EdgeDynamicMembership { index, key, values } => self
                .count_cursor_leaf(
                    CountCursorLeaf::EdgeDynamicMembership { index, key, values },
                    dependency,
                ),
            exec::ExecCountCursorPlan::Filter { .. }
            | exec::ExecCountCursorPlan::IndexMembership { .. }
            | exec::ExecCountCursorPlan::Grep { .. }
            | exec::ExecCountCursorPlan::NodeSubstring { .. }
            | exec::ExecCountCursorPlan::EdgeSubstring { .. }
            | exec::ExecCountCursorPlan::Window { .. }
            | exec::ExecCountCursorPlan::Union { .. }
            | exec::ExecCountCursorPlan::Intersect { .. }
            | exec::ExecCountCursorPlan::Order { .. }
            | exec::ExecCountCursorPlan::Expand { .. }
            | exec::ExecCountCursorPlan::VectorSearch { .. }
            | exec::ExecCountCursorPlan::TextSearch { .. }
            | exec::ExecCountCursorPlan::Variable { .. }
            | exec::ExecCountCursorPlan::Distinct { .. } => {
                self.pull_count_rows(cursor, dependency).boxed()
            }
        }
    }

    fn count_cursor_leaf<'a>(
        &'a mut self,
        cursor: CountCursorLeaf<'a>,
        dependency: &'a mut Option<ExecutionValue>,
    ) -> BoxFuture<'a, Result<Vec<ExecutionRow>>> {
        async move {
            self.check_execution_deadline()?;
            match cursor {
                CountCursorLeaf::EmptyRows => Ok(Vec::new()),
                CountCursorLeaf::InputRows => match dependency.take() {
                    Some(ExecutionValue::Stream(rows)) => Ok(rows),
                    Some(other) => Err(count_shape_error("rows", &other)),
                    None => Err(HelixDbError::InvariantViolation(
                        "count cursor consumed its row dependency more than once".to_string(),
                    )),
                },
                CountCursorLeaf::NodeBitmap(bitmap) => {
                    let read = self.node_bitmap(bitmap, access::PARALLEL_INDEX_READS);
                    let ids = read.await?;
                    Ok(ids
                        .into_iter()
                        .map(|id| ExecutionRow::current(ElementRef::Node(id)))
                        .collect())
                }
                CountCursorLeaf::EdgeBitmap(bitmap) => {
                    let read = self.edge_bitmap(bitmap, access::PARALLEL_INDEX_READS);
                    let ids = read.await?;
                    Ok(ids
                        .into_iter()
                        .map(|id| ExecutionRow::current(ElementRef::Edge(id)))
                        .collect())
                }
                CountCursorLeaf::NodeUnique {
                    lookup,
                    verification,
                } => {
                    let read = self.verified_node_unique_owner(lookup, verification);
                    let id = read.await?;
                    Ok(id
                        .into_iter()
                        .map(|id| ExecutionRow::current(ElementRef::Node(id)))
                        .collect())
                }
                CountCursorLeaf::NodeUniqueBatch { index, key, values } => {
                    let read = self.node_unique_batch_ids(index, key, values);
                    let ids = read.await?;
                    Ok(ids
                        .into_iter()
                        .map(|id| ExecutionRow::current(ElementRef::Node(id)))
                        .collect())
                }
                CountCursorLeaf::EdgeUnique {
                    lookup,
                    verification,
                } => {
                    let read = self.verified_edge_unique_owner(lookup, verification);
                    let id = read.await?;
                    Ok(id
                        .into_iter()
                        .map(|id| ExecutionRow::current(ElementRef::Edge(id)))
                        .collect())
                }
                CountCursorLeaf::EdgeUniqueBatch { index, key, values } => {
                    let read = self.edge_unique_batch_ids(index, key, values);
                    let ids = read.await?;
                    Ok(ids
                        .into_iter()
                        .map(|id| ExecutionRow::current(ElementRef::Edge(id)))
                        .collect())
                }
                CountCursorLeaf::NodeRange(plan) => {
                    let read = self.validated_node_range_ids(plan);
                    let ids = read.await?;
                    Ok(ids
                        .into_iter()
                        .map(|id| ExecutionRow::current(ElementRef::Node(id)))
                        .collect())
                }
                CountCursorLeaf::EdgeRange(plan) => {
                    let read = self.validated_edge_range_ids(plan);
                    let ids = read.await?;
                    Ok(ids
                        .into_iter()
                        .map(|id| ExecutionRow::current(ElementRef::Edge(id)))
                        .collect())
                }
                CountCursorLeaf::NodeAuthoritativeScan(
                    exec::ExecNodeAuthoritativeScanPredicate::NullEquality { key },
                ) => {
                    let read = self.null_equality_rows(
                        crate::index_lifecycle::IndexElementKind::Node,
                        key,
                        None,
                    );
                    let ids = read.await?;
                    Ok(ids
                        .into_iter()
                        .map(|id| ExecutionRow::current(ElementRef::Node(id)))
                        .collect())
                }
                CountCursorLeaf::NodeAuthoritativeScan(
                    exec::ExecNodeAuthoritativeScanPredicate::Predicate(predicate),
                ) => {
                    let read = self.scan_element_ids(exec::ElementKeyspace::NodeProperty, None);
                    let ids = read.await?;
                    let mut rows = Vec::new();
                    for id in ids {
                        let row = ExecutionRow::current(ElementRef::Node(id));
                        let read = self.eval_predicate_plan(&row, predicate);
                        if read.await? {
                            rows.push(row);
                        }
                    }
                    Ok(rows)
                }
                CountCursorLeaf::EdgeAuthoritativeScan(
                    exec::ExecEdgeAuthoritativeScanPredicate::NullEquality { key },
                ) => {
                    let read = self.null_equality_rows(
                        crate::index_lifecycle::IndexElementKind::Edge,
                        key,
                        None,
                    );
                    let ids = read.await?;
                    Ok(ids
                        .into_iter()
                        .map(|id| ExecutionRow::current(ElementRef::Edge(id)))
                        .collect())
                }
                CountCursorLeaf::EdgeAuthoritativeScan(
                    exec::ExecEdgeAuthoritativeScanPredicate::Predicate(predicate),
                ) => {
                    let read = self.scan_element_ids(exec::ElementKeyspace::EdgeEndpoints, None);
                    let ids = read.await?;
                    let mut rows = Vec::new();
                    for id in ids {
                        let row = ExecutionRow::current(ElementRef::Edge(id));
                        let read = self.eval_predicate_plan(&row, predicate);
                        if read.await? {
                            rows.push(row);
                        }
                    }
                    Ok(rows)
                }
                CountCursorLeaf::NodePointReads(ids) => {
                    self.node_row_vec(ids.as_ref().to_vec()).await
                }
                CountCursorLeaf::EdgePointReads(ids) => {
                    self.edge_row_vec(ids.as_ref().to_vec()).await
                }
                CountCursorLeaf::NodeRuntimeInput(input) => {
                    let ids = self.runtime_ids(input)?;
                    self.node_row_vec(ids).await
                }
                CountCursorLeaf::EdgeRuntimeInput(input) => {
                    let ids = self.runtime_ids(input)?;
                    self.edge_row_vec(ids).await
                }
                CountCursorLeaf::RuntimeInput(input) => match input {
                    exec::ExecRuntimeInputPlan::Variable(variable) => {
                        match self.variable_value(variable)?.clone() {
                            ExecutionValue::Stream(rows) => Ok(rows),
                            other @ (ExecutionValue::FoldedStream(_)
                            | ExecutionValue::Count(_)
                            | ExecutionValue::Bool(_)
                            | ExecutionValue::Scalars(_)
                            | ExecutionValue::IndexDdlReceipt(_)
                            | ExecutionValue::IndexOperationStatus(_)) => {
                                Err(count_shape_error("rows", &other))
                            }
                        }
                    }
                    exec::ExecRuntimeInputPlan::Param(param) => {
                        let ids = self.param_ids(param)?;
                        Ok(ids
                            .into_iter()
                            .map(|id| ExecutionRow::current(ElementRef::Node(id)))
                            .collect())
                    }
                },
                CountCursorLeaf::NodeFullScan => {
                    let read = self.scan_element_ids(exec::ElementKeyspace::NodeProperty, None);
                    let ids = read.await?;
                    Ok(ids
                        .into_iter()
                        .map(|id| ExecutionRow::current(ElementRef::Node(id)))
                        .collect())
                }
                CountCursorLeaf::EdgeFullScan => {
                    let read = self.scan_element_ids(exec::ElementKeyspace::EdgeEndpoints, None);
                    let ids = read.await?;
                    Ok(ids
                        .into_iter()
                        .map(|id| ExecutionRow::current(ElementRef::Edge(id)))
                        .collect())
                }
                CountCursorLeaf::NodeLabelBitmap(label) => {
                    let value = DbPropertyValue::String(label.as_ref().to_string());
                    let read = self.lookup_equality_index_set("$label", &value);
                    let ids = read.await?;
                    Ok(ids
                        .into_iter()
                        .map(|id| ExecutionRow::current(ElementRef::Node(id)))
                        .collect())
                }
                CountCursorLeaf::EdgeLabelBitmap(label) => {
                    let read = self.lookup_global_edge_label_index(label.as_ref());
                    let ids = read.await?;
                    Ok(ids
                        .into_iter()
                        .map(|id| ExecutionRow::current(ElementRef::Edge(id)))
                        .collect())
                }
                CountCursorLeaf::NodeVectorSearch {
                    key,
                    index,
                    query_vector,
                    k,
                } => {
                    let read = self.vector_search_results(
                        VectorElementType::Node,
                        &key.label,
                        &key.property,
                        index,
                        query_vector,
                        SearchReadLimit::new(k, None),
                    );
                    let results = read.await?;
                    self.node_search_row_vec(results).await
                }
                CountCursorLeaf::EdgeVectorSearch {
                    key,
                    index,
                    query_vector,
                    k,
                } => {
                    let read = self.vector_search_results(
                        VectorElementType::Edge,
                        &key.label,
                        &key.property,
                        index,
                        query_vector,
                        SearchReadLimit::new(k, None),
                    );
                    let results = read.await?;
                    self.edge_search_row_vec(results).await
                }
                CountCursorLeaf::NodeTextSearch {
                    key,
                    index,
                    query_text,
                    k,
                } => {
                    let read = self.text_search_hits(
                        TextElementType::Node,
                        &key.label,
                        &key.property,
                        index,
                        query_text,
                        SearchReadLimit::new(k, None),
                    );
                    let hits = read.await?;
                    self.node_text_search_row_vec(hits).await
                }
                CountCursorLeaf::EdgeTextSearch {
                    key,
                    index,
                    query_text,
                    k,
                } => {
                    let read = self.text_search_hits(
                        TextElementType::Edge,
                        &key.label,
                        &key.property,
                        index,
                        query_text,
                        SearchReadLimit::new(k, None),
                    );
                    let hits = read.await?;
                    self.edge_text_search_row_vec(hits).await
                }
                CountCursorLeaf::NodeDynamicEquality { index, key, param } => {
                    validate_node_equality_index(&index.index_id, key)?;
                    let value = self.param_value(param)?;
                    let read = self.lookup_managed_equality_union(
                        crate::index_lifecycle::IndexElementKind::Node,
                        key,
                        core::slice::from_ref(&value),
                    );
                    let ids = read.await?;
                    Ok(ids
                        .into_iter()
                        .map(|id| ExecutionRow::current(ElementRef::Node(id)))
                        .collect())
                }
                CountCursorLeaf::EdgeDynamicEquality { index, key, param } => {
                    validate_edge_equality_index(&index.index_id, key)?;
                    let value = self.param_value(param)?;
                    let read = self.lookup_managed_equality_union(
                        crate::index_lifecycle::IndexElementKind::Edge,
                        key,
                        core::slice::from_ref(&value),
                    );
                    let ids = read.await?;
                    Ok(ids
                        .into_iter()
                        .map(|id| ExecutionRow::current(ElementRef::Edge(id)))
                        .collect())
                }
                CountCursorLeaf::NodeDynamicMembership { index, key, values } => {
                    validate_node_equality_index(&index.index_id, key)?;
                    let ids = self
                        .dynamic_membership_ids(
                            crate::index_lifecycle::IndexElementKind::Node,
                            key,
                            values,
                            access::PARALLEL_INDEX_READS,
                            None,
                        )
                        .await?;
                    Ok(ids
                        .into_iter()
                        .map(|id| ExecutionRow::current(ElementRef::Node(id)))
                        .collect())
                }
                CountCursorLeaf::EdgeDynamicMembership { index, key, values } => {
                    validate_edge_equality_index(&index.index_id, key)?;
                    let ids = self
                        .dynamic_membership_ids(
                            crate::index_lifecycle::IndexElementKind::Edge,
                            key,
                            values,
                            access::PARALLEL_INDEX_READS,
                            None,
                        )
                        .await?;
                    Ok(ids
                        .into_iter()
                        .map(|id| ExecutionRow::current(ElementRef::Edge(id)))
                        .collect())
                }
            }
        }
        .boxed()
    }

    /// The existing elements a set of ID leaves yields, and their keyspace.
    ///
    /// Boxed, and out of line, so recursive cursor polls stay small.
    pub(in crate::execution::interpreter) fn count_id_set<'a>(
        &'a self,
        plan: &'a exec::ExecCountCursorPlan,
    ) -> BoxFuture<'a, Result<(roaring::RoaringTreemap, exec::ElementKeyspace)>> {
        async move {
            let keyspace = id_set_keyspace(plan).ok_or_else(|| {
                HelixDbError::InvariantViolation(
                    "count set leaf holds a cursor that is not an ID leaf".into(),
                )
            })?;
            let ids = self
                .count_cursor_ids(plan, access::PARALLEL_INDEX_READS)
                .await?
                .existing(self, keyspace)
                .await?;
            Ok((ids, keyspace))
        }
        .boxed()
    }

    /// IDs of a count cursor over ID leaves: one leaf, or a union or
    /// intersection of them, nested to any depth.
    ///
    /// Set children are read concurrently within `reads`, in plan order, and
    /// combined as bitmaps: no row is built for any of them. Callers only pass
    /// plans [`id_set_keyspace`] accepts.
    pub(in crate::execution::interpreter) fn count_cursor_ids<'a>(
        &'a self,
        plan: &'a exec::ExecCountCursorPlan,
        reads: core::num::NonZeroUsize,
    ) -> BoxFuture<'a, Result<CountIds>> {
        use exec::ExecCountCursorPlan as C;
        async move {
            self.check_execution_deadline()?;
            let search = |k| SearchReadLimit::new(k, None);
            let (ids, existence) = match plan {
                C::Union { driver, rest } => {
                    return CountIds::union(
                        self.read_children(
                            core::iter::once(driver.as_ref())
                                .chain(rest.iter())
                                .collect(),
                            reads,
                            |child, reads| self.count_cursor_ids(child, reads),
                        ),
                    )
                    .await;
                }
                C::Intersect { driver, rest } => {
                    // Leaves that verify label records read only the IDs the
                    // other children keep, so those children are read first.
                    let (late, others): (Vec<_>, Vec<_>) = core::iter::once(driver.as_ref())
                        .chain(rest.iter())
                        .map(|child| (self.count_label_verified_leaf(child), child))
                        .partition(|(leaf, _)| leaf.is_some());
                    let others = others
                        .into_iter()
                        .map(|(_, child)| child)
                        .collect::<Vec<_>>();
                    let Some((kind, _)) = late.first().and_then(|(leaf, _)| leaf.as_ref()) else {
                        return CountIds::intersection(self.read_children(
                            others,
                            reads,
                            |child, reads| self.count_cursor_ids(child, reads),
                        ))
                        .await;
                    };
                    let kind = *kind;
                    let within = match others.is_empty() {
                        true => None,
                        false => {
                            let ids = CountIds::intersection(self.read_children(
                                others,
                                reads,
                                |child, reads| self.count_cursor_ids(child, reads),
                            ))
                            .await?;
                            Some(ids.proven | ids.unproven)
                        }
                    };
                    // Every remaining ID is in a label-verified leaf, which
                    // read its record, so all of them are proven.
                    let ids = self
                        .label_verified_intersection(
                            kind,
                            late.into_iter()
                                .filter_map(|(leaf, _)| leaf.map(|(_, leaf)| leaf))
                                .collect(),
                            within
                                .map(|ids| {
                                    crate::query_resources::bitmap::Bitmap::retain_legacy(
                                        ids,
                                        self.row_memory.as_ref(),
                                    )
                                })
                                .transpose()?,
                            reads,
                        )
                        .await?;
                    return Ok(CountIds::leaf(ids.into_unbudgeted(), Existence::Proven));
                }
                C::NodeBitmap(bitmap) => (
                    self.node_bitmap(bitmap, reads).await?.into_unbudgeted(),
                    Existence::Proven,
                ),
                C::EdgeBitmap(bitmap) => (
                    self.edge_bitmap(bitmap, reads).await?.into_unbudgeted(),
                    Existence::Proven,
                ),
                C::NodeUnique {
                    lookup,
                    verification,
                } => (
                    self.verified_node_unique_owner(lookup, verification)
                        .await?
                        .into_iter()
                        .collect(),
                    Existence::Proven,
                ),
                C::NodeUniqueBatch { index, key, values } => (
                    self.node_unique_batch_ids(index, key, values).await?,
                    Existence::Proven,
                ),
                C::EdgeUnique {
                    lookup,
                    verification,
                } => (
                    self.verified_edge_unique_owner(lookup, verification)
                        .await?
                        .into_iter()
                        .collect(),
                    Existence::Proven,
                ),
                C::EdgeUniqueBatch { index, key, values } => (
                    self.edge_unique_batch_ids(index, key, values).await?,
                    Existence::Proven,
                ),
                C::NodeRange(range) => (
                    self.validated_node_range_ids(range)
                        .await?
                        .into_iter()
                        .collect(),
                    Existence::Proven,
                ),
                C::EdgeRange(range) => (
                    self.validated_edge_range_ids(range)
                        .await?
                        .into_iter()
                        .collect(),
                    Existence::Proven,
                ),
                C::NodeLabelBitmap(label) => (
                    self.lookup_equality_index_set(
                        "$label",
                        &DbPropertyValue::String(label.as_ref().to_string()),
                    )
                    .await?
                    .into_unbudgeted(),
                    Existence::Proven,
                ),
                C::EdgeLabelBitmap(label) => (
                    self.lookup_global_edge_label_index(label.as_ref())
                        .await?
                        .into_unbudgeted(),
                    Existence::Proven,
                ),
                C::NodeDynamicEquality { index, key, param } => {
                    validate_node_equality_index(&index.index_id, key)?;
                    let value = self.param_value(param)?;
                    (
                        self.lookup_managed_equality_union(
                            crate::index_lifecycle::IndexElementKind::Node,
                            key,
                            core::slice::from_ref(&value),
                        )
                        .await?
                        .into_unbudgeted(),
                        Existence::Proven,
                    )
                }
                C::EdgeDynamicEquality { index, key, param } => {
                    validate_edge_equality_index(&index.index_id, key)?;
                    let value = self.param_value(param)?;
                    (
                        self.lookup_managed_equality_union(
                            crate::index_lifecycle::IndexElementKind::Edge,
                            key,
                            core::slice::from_ref(&value),
                        )
                        .await?
                        .into_unbudgeted(),
                        Existence::Proven,
                    )
                }
                C::NodeDynamicMembership { index, key, values } => {
                    validate_node_equality_index(&index.index_id, key)?;
                    (
                        self.dynamic_membership_ids(
                            crate::index_lifecycle::IndexElementKind::Node,
                            key,
                            values,
                            reads,
                            None,
                        )
                        .await?
                        .into_unbudgeted(),
                        Existence::Proven,
                    )
                }
                C::EdgeDynamicMembership { index, key, values } => {
                    validate_edge_equality_index(&index.index_id, key)?;
                    (
                        self.dynamic_membership_ids(
                            crate::index_lifecycle::IndexElementKind::Edge,
                            key,
                            values,
                            reads,
                            None,
                        )
                        .await?
                        .into_unbudgeted(),
                        Existence::Proven,
                    )
                }
                C::NodeAuthoritativeScan(
                    exec::ExecNodeAuthoritativeScanPredicate::NullEquality { key },
                ) => (
                    self.null_equality_rows(
                        crate::index_lifecycle::IndexElementKind::Node,
                        key,
                        None,
                    )
                    .await?
                    .into_unbudgeted(),
                    Existence::Proven,
                ),
                C::EdgeAuthoritativeScan(
                    exec::ExecEdgeAuthoritativeScanPredicate::NullEquality { key },
                ) => (
                    self.null_equality_rows(
                        crate::index_lifecycle::IndexElementKind::Edge,
                        key,
                        None,
                    )
                    .await?
                    .into_unbudgeted(),
                    Existence::Proven,
                ),
                C::NodePointReads(ids) | C::EdgePointReads(ids) => {
                    (ids.as_ref().iter().copied().collect(), Existence::Unproven)
                }
                C::NodeRuntimeInput(input) | C::EdgeRuntimeInput(input) => (
                    self.runtime_ids(input)?.into_iter().collect(),
                    Existence::Unproven,
                ),
                C::NodeTextSearch {
                    key,
                    index,
                    query_text,
                    k,
                } => (
                    self.text_search_hits(
                        TextElementType::Node,
                        &key.label,
                        &key.property,
                        index,
                        query_text,
                        search(k),
                    )
                    .await?
                    .into_iter()
                    .map(|hit| hit.entity_id)
                    .collect(),
                    Existence::Unproven,
                ),
                C::EdgeTextSearch {
                    key,
                    index,
                    query_text,
                    k,
                } => (
                    self.text_search_hits(
                        TextElementType::Edge,
                        &key.label,
                        &key.property,
                        index,
                        query_text,
                        search(k),
                    )
                    .await?
                    .into_iter()
                    .map(|hit| hit.entity_id)
                    .collect(),
                    Existence::Unproven,
                ),
                C::EmptyRows
                | C::InputRows
                | C::RuntimeInput(_)
                | C::NodeFullScan
                | C::EdgeFullScan
                | C::NodeAuthoritativeScan(exec::ExecNodeAuthoritativeScanPredicate::Predicate(
                    _,
                ))
                | C::EdgeAuthoritativeScan(exec::ExecEdgeAuthoritativeScanPredicate::Predicate(
                    _,
                ))
                | C::Filter { .. }
                | C::IndexMembership { .. }
                | C::Grep { .. }
                | C::NodeSubstring { .. }
                | C::EdgeSubstring { .. }
                | C::Window { .. }
                | C::Order { .. }
                | C::Expand { .. }
                | C::VectorSearch { .. }
                | C::TextSearch { .. }
                | C::NodeVectorSearch { .. }
                | C::EdgeVectorSearch { .. }
                | C::Variable { .. }
                | C::Distinct { .. } => {
                    return Err(HelixDbError::InvariantViolation(
                        "count ID set received a cursor that is not an ID leaf".to_string(),
                    ));
                }
            };
            Ok(CountIds::leaf(ids, existence))
        }
        .boxed()
    }

    /// Verified owners of `values` in a unique node equality index, read and
    /// verified in batched multi-gets, as a row read of the same set is.
    async fn node_unique_batch_ids(
        &self,
        index: &exec::ExecNodeUniqueEqualityIndex,
        key: &helix_planner::catalog::ScopedPropertyKey,
        values: &ir::AtLeast<exec::ExecIndexedEqualityValue, 2>,
    ) -> Result<roaring::RoaringTreemap> {
        validate_node_equality_index(&index.metadata().index_id, key)?;
        let values = values.iter().map(indexed_value).collect::<Vec<_>>();
        let ids = self
            .lookup_managed_equality_batch(
                crate::index_lifecycle::IndexElementKind::Node,
                key,
                &values,
                true,
            )
            .await?;
        self.check_execution_deadline()?;
        Ok(ids.into_unbudgeted())
    }

    /// Verified owners of `values` in a unique edge equality index, read and
    /// verified in batched multi-gets, as a row read of the same set is.
    async fn edge_unique_batch_ids(
        &self,
        index: &exec::ExecEdgeUniqueEqualityIndex,
        key: &helix_planner::catalog::ScopedPropertyKey,
        values: &ir::AtLeast<exec::ExecIndexedEqualityValue, 2>,
    ) -> Result<roaring::RoaringTreemap> {
        validate_edge_equality_index(&index.metadata().index_id, key)?;
        let values = values.iter().map(indexed_value).collect::<Vec<_>>();
        let ids = self
            .lookup_managed_equality_batch(
                crate::index_lifecycle::IndexElementKind::Edge,
                key,
                &values,
                true,
            )
            .await?;
        self.check_execution_deadline()?;
        Ok(ids.into_unbudgeted())
    }

    /// The label-verified leaf a count ID leaf reads, with its element kind,
    /// or `None` for a leaf answered by index reads alone.
    fn count_label_verified_leaf<'a>(
        &self,
        cursor: &'a exec::ExecCountCursorPlan,
    ) -> Option<(
        crate::index_lifecycle::IndexElementKind,
        access::LabelVerifiedLeaf<'a>,
    )> {
        use crate::index_lifecycle::IndexElementKind as K;
        use exec::ExecCountCursorPlan as C;
        match cursor {
            C::NodeAuthoritativeScan(exec::ExecNodeAuthoritativeScanPredicate::NullEquality {
                key,
            }) => Some((K::Node, access::LabelVerifiedLeaf::Null(key))),
            C::EdgeAuthoritativeScan(exec::ExecEdgeAuthoritativeScanPredicate::NullEquality {
                key,
            }) => Some((K::Edge, access::LabelVerifiedLeaf::Null(key))),
            C::NodeDynamicEquality { key, param, .. } => self
                .label_verified_equality(key, param)
                .map(|leaf| (K::Node, leaf)),
            C::EdgeDynamicEquality { key, param, .. } => self
                .label_verified_equality(key, param)
                .map(|leaf| (K::Edge, leaf)),
            C::NodeDynamicMembership { key, values, .. } => self
                .label_verified_membership(key, values)
                .map(|leaf| (K::Node, leaf)),
            C::EdgeDynamicMembership { key, values, .. } => self
                .label_verified_membership(key, values)
                .map(|leaf| (K::Edge, leaf)),
            C::EmptyRows
            | C::InputRows
            | C::NodeBitmap(_)
            | C::EdgeBitmap(_)
            | C::NodeUnique { .. }
            | C::NodeUniqueBatch { .. }
            | C::EdgeUnique { .. }
            | C::EdgeUniqueBatch { .. }
            | C::NodeRange(_)
            | C::EdgeRange(_)
            | C::NodeAuthoritativeScan(exec::ExecNodeAuthoritativeScanPredicate::Predicate(_))
            | C::EdgeAuthoritativeScan(exec::ExecEdgeAuthoritativeScanPredicate::Predicate(_))
            | C::NodePointReads(_)
            | C::EdgePointReads(_)
            | C::NodeRuntimeInput(_)
            | C::EdgeRuntimeInput(_)
            | C::RuntimeInput(_)
            | C::NodeFullScan
            | C::EdgeFullScan
            | C::NodeLabelBitmap(_)
            | C::EdgeLabelBitmap(_)
            | C::NodeVectorSearch { .. }
            | C::EdgeVectorSearch { .. }
            | C::NodeTextSearch { .. }
            | C::EdgeTextSearch { .. }
            | C::Union { .. }
            | C::Intersect { .. }
            | C::Filter { .. }
            | C::IndexMembership { .. }
            | C::Grep { .. }
            | C::NodeSubstring { .. }
            | C::EdgeSubstring { .. }
            | C::Window { .. }
            | C::Order { .. }
            | C::Expand { .. }
            | C::VectorSearch { .. }
            | C::TextSearch { .. }
            | C::Variable { .. }
            | C::Distinct { .. } => None,
        }
    }

    /// The elements of `ids` that exist, read in multi-gets of at most
    /// [`helix_planner::cost::RECORD_BATCH_ROWS`] keys.
    pub(in crate::execution::interpreter) async fn existing_ids(
        &self,
        keyspace: exec::ElementKeyspace,
        ids: roaring::RoaringTreemap,
    ) -> Result<roaring::RoaringTreemap> {
        let mut ids = ids.into_iter();
        let mut existing = roaring::RoaringTreemap::new();
        loop {
            let batch = ids
                .by_ref()
                .take(helix_planner::cost::RECORD_BATCH_ROWS as usize)
                .collect::<Vec<_>>();
            if batch.is_empty() {
                return Ok(existing);
            }
            let keys = batch
                .iter()
                .map(|id| {
                    access::kv::physical_element_key(
                        self.tenant_scope,
                        &exec::KvKey::from_id(keyspace, *id),
                    )
                    .2
                })
                .collect::<Vec<_>>();
            existing.extend(
                batch
                    .into_iter()
                    .zip(Box::pin(self.multi_get_raw(&keys)).await?)
                    .filter_map(|(id, record)| record.map(|_| id)),
            );
        }
    }

    async fn validated_node_range_ids(
        &self,
        plan: &exec::ExecNodeVerifiedRangeScanPlan,
    ) -> Result<Vec<u64>> {
        validate_range_index("node_range:", &plan.index.index_id, &plan.key)?;
        self.node_range_index_ids(&plan.key, &plan.range, None)
            .await
    }

    async fn validated_edge_range_ids(
        &self,
        plan: &exec::ExecEdgeVerifiedRangeScanPlan,
    ) -> Result<Vec<u64>> {
        validate_range_index("edge_range:", &plan.index.index_id, &plan.key)?;
        self.edge_range_index_ids(&plan.key, &plan.range, None)
            .await
    }
}

/// Whether storage already proves that the elements of a set exist.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Existence {
    /// Index, range, label and null-equality sets hold only live elements.
    Proven,
    /// Point IDs, runtime inputs and search results may name deleted ones.
    Unproven,
}

/// IDs a count cursor over ID leaves yields, split by whether storage already
/// proves each element exists. The two sets are disjoint.
#[derive(Debug, Default, PartialEq)]
pub(in crate::execution::interpreter) struct CountIds {
    proven: roaring::RoaringTreemap,
    unproven: roaring::RoaringTreemap,
}

impl CountIds {
    fn leaf(ids: roaring::RoaringTreemap, existence: Existence) -> Self {
        match existence {
            Existence::Proven => Self {
                proven: ids,
                unproven: roaring::RoaringTreemap::new(),
            },
            Existence::Unproven => Self {
                proven: roaring::RoaringTreemap::new(),
                unproven: ids,
            },
        }
    }

    /// Every child's IDs; an ID any child proves is proven.
    async fn union(children: impl futures::Stream<Item = Result<Self>>) -> Result<Self> {
        let united = children
            .try_fold(Self::default(), |mut united, child| {
                united.proven |= child.proven;
                united.unproven |= child.unproven;
                futures::future::ready(Ok(united))
            })
            .await?;
        Ok(Self {
            unproven: united.unproven - &united.proven,
            proven: united.proven,
        })
    }

    /// The IDs every child holds; an ID any child proves is proven.
    async fn intersection(children: impl futures::Stream<Item = Result<Self>>) -> Result<Self> {
        let (all, proven) = children
            .try_fold(
                (None, roaring::RoaringTreemap::new()),
                |(all, mut proven): (Option<roaring::RoaringTreemap>, _), child| {
                    proven |= &child.proven;
                    let ids = child.proven | child.unproven;
                    futures::future::ready(Ok((
                        Some(match all {
                            None => ids,
                            Some(all) => all & ids,
                        }),
                        proven,
                    )))
                },
            )
            .await?;
        let all = all.unwrap_or_default();
        let proven = &all & proven;
        Ok(Self {
            unproven: all - &proven,
            proven,
        })
    }

    /// Proven IDs plus the unproven ones that exist.
    pub(in crate::execution::interpreter) async fn existing(
        self,
        ctx: &ExecutionContext<'_>,
        keyspace: exec::ElementKeyspace,
    ) -> Result<roaring::RoaringTreemap> {
        Ok(self.proven | ctx.existing_ids(keyspace, self.unproven).await?)
    }
}

/// Element keyspace of a count cursor made only of ID leaves of one element
/// kind (point reads, runtime inputs, text-search results, and index, range,
/// label and null-equality sets), unions and intersections of them included;
/// `None` for any other cursor. Such a cursor is counted on ID bitmaps.
pub(in crate::execution::interpreter) fn id_set_keyspace(
    plan: &exec::ExecCountCursorPlan,
) -> Option<exec::ElementKeyspace> {
    use exec::ExecCountCursorPlan as C;
    match plan {
        C::Union { driver, rest } | C::Intersect { driver, rest } => {
            let keyspace = id_set_keyspace(driver)?;
            rest.iter()
                .all(|child| id_set_keyspace(child) == Some(keyspace))
                .then_some(keyspace)
        }
        C::NodeBitmap(_)
        | C::NodeUnique { .. }
        | C::NodeUniqueBatch { .. }
        | C::NodeRange(_)
        | C::NodeLabelBitmap(_)
        | C::NodeDynamicEquality { .. }
        | C::NodeDynamicMembership { .. }
        | C::NodeAuthoritativeScan(exec::ExecNodeAuthoritativeScanPredicate::NullEquality {
            ..
        })
        | C::NodePointReads(_)
        | C::NodeRuntimeInput(_)
        | C::NodeTextSearch { .. } => Some(exec::ElementKeyspace::NodeProperty),
        C::EdgeBitmap(_)
        | C::EdgeUnique { .. }
        | C::EdgeUniqueBatch { .. }
        | C::EdgeRange(_)
        | C::EdgeLabelBitmap(_)
        | C::EdgeDynamicEquality { .. }
        | C::EdgeDynamicMembership { .. }
        | C::EdgeAuthoritativeScan(exec::ExecEdgeAuthoritativeScanPredicate::NullEquality {
            ..
        })
        | C::EdgePointReads(_)
        | C::EdgeRuntimeInput(_)
        | C::EdgeTextSearch { .. } => Some(exec::ElementKeyspace::EdgeEndpoints),
        C::EmptyRows
        | C::InputRows
        | C::RuntimeInput(_)
        | C::NodeFullScan
        | C::EdgeFullScan
        | C::NodeAuthoritativeScan(exec::ExecNodeAuthoritativeScanPredicate::Predicate(_))
        | C::EdgeAuthoritativeScan(exec::ExecEdgeAuthoritativeScanPredicate::Predicate(_))
        | C::Filter { .. }
        | C::IndexMembership { .. }
        | C::Grep { .. }
        | C::NodeSubstring { .. }
        | C::EdgeSubstring { .. }
        | C::Window { .. }
        | C::Order { .. }
        | C::Expand { .. }
        | C::NodeVectorSearch { .. }
        | C::EdgeVectorSearch { .. }
        | C::VectorSearch { .. }
        | C::TextSearch { .. }
        | C::Variable { .. }
        | C::Distinct { .. } => None,
    }
}

pub(in crate::execution::interpreter) fn indexed_value(
    value: &exec::ExecIndexedEqualityValue,
) -> DbPropertyValue {
    stream::ast_to_db_value(value.literal().as_property_value().clone())
}

fn positive_limit(limit: Option<usize>) -> Option<properties::PositiveUsize> {
    limit.and_then(properties::PositiveUsize::new)
}

fn count_shape_error(expected: &str, actual: &ExecutionValue) -> HelixDbError {
    if matches!(
        actual,
        ExecutionValue::IndexDdlReceipt(_) | ExecutionValue::IndexOperationStatus(_)
    ) {
        return HelixDbError::Query("count cannot consume an index lifecycle value".to_string());
    }
    HelixDbError::InvariantViolation(format!("count plan expected {expected}, got {actual:?}"))
}

pub(in crate::execution::interpreter) fn validate_node_equality_index(
    index_id: &ir::NonEmptyString,
    key: &helix_planner::catalog::ScopedPropertyKey,
) -> Result<()> {
    validate_index_id("node_eq:", index_id, key)
}

pub(in crate::execution::interpreter) fn validate_edge_equality_index(
    index_id: &ir::NonEmptyString,
    key: &helix_planner::catalog::ScopedPropertyKey,
) -> Result<()> {
    validate_index_id("edge_eq:", index_id, key)
}

pub(super) fn validate_range_index(
    prefix: &'static str,
    index_id: &ir::NonEmptyString,
    key: &helix_planner::catalog::ScopedPropertyDirectionKey,
) -> Result<()> {
    validate_index_id(prefix, index_id, key)
}

fn validate_index_id(
    prefix: &'static str,
    actual: &ir::NonEmptyString,
    key: &impl std::fmt::Display,
) -> Result<()> {
    // Compare formatting chunks against the borrowed identity. Long labels and
    // property names must not allocate a second identity on every index probe.
    struct Remaining<'a>(&'a str);
    impl std::fmt::Write for Remaining<'_> {
        fn write_str(&mut self, text: &str) -> std::fmt::Result {
            self.0 = self.0.strip_prefix(text).ok_or(std::fmt::Error)?;
            Ok(())
        }
    }
    let mut remaining = Remaining(actual.as_ref());
    if std::fmt::write(&mut remaining, format_args!("{prefix}{key}")).is_err()
        || !remaining.0.is_empty()
    {
        return Err(HelixDbError::IndexCatalogCorruption(format!(
            "planner logical index identity `{actual}` disagrees with `{prefix}{key}`"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
