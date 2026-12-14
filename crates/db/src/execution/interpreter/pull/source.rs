//! Resumable graph sources. Stored bitmaps are prepared once; storage scans keep
//! their original iterator in the request's read view until demand ends.
use super::*;
use crate::encoding::v2::values::property::view;
use access::kv;
use helix_planner::properties;

/// Most unverified IDs checked for existence per `multi_get`.
const RECORD_BATCH_ROWS: usize = helix_planner::cost::RECORD_BATCH_ROWS as usize;

/// Factor by which each existence check of a source with no access-local
/// limit reads more IDs than the last, from one up to [`RECORD_BATCH_ROWS`]:
/// a consumer that stops after a few rows reads a few records, and a long
/// read still reaches full batches after three checks (1, 8, 64, 256).
const EXISTENCE_BATCH_GROWTH: usize = 8;

pub(super) enum Plan<'a> {
    Prepared,
    Access(&'a exec::ExecAccessPlan),
    Kv(&'a exec::KvReadPlan),
}

pub(super) struct Source<'a> {
    plan: Plan<'a>,
    state: State,
    remaining: Demand,
    /// Aligned property-record copies a predicate scan reuses across rows.
    buffers: view::Buffers,
    /// The record of the row a read-only node scan just yielded, until that
    /// row's predicate takes it. Held here rather than in a local so the
    /// per-row future of every source, including ID-only lookups, stays as
    /// small as before records were reused.
    scanned: Option<storage::ScannedRecord>,
}

enum Ids {
    Values(std::vec::IntoIter<u64>),
    Bitmap(Box<crate::query_resources::bitmap::IntoIter>),
}

impl Iterator for Ids {
    type Item = u64;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Values(ids) => ids.next(),
            Self::Bitmap(ids) => ids.next(),
        }
    }
}

enum State {
    Unopened,
    /// IDs to emit. Unverified IDs are checked for existence in batches of
    /// at most [`RECORD_BATCH_ROWS`]; `pending` holds the rest of the last
    /// batch in order, each with whether its element exists. Without an
    /// access-local limit, `batch` IDs are checked next, a number that grows
    /// by [`EXISTENCE_BATCH_GROWTH`] with every check.
    Ids {
        ids: Ids,
        keyspace: exec::ElementKeyspace,
        verified: bool,
        pending: std::collections::VecDeque<(u64, bool)>,
        batch: usize,
    },
    Scan {
        iter: slatedb::DbIterator,
        keyspace: exec::ElementKeyspace,
    },
    Range {
        cursor: Box<crate::index_lifecycle::secondary::OrderedRangeCursor>,
        keyspace: exec::ElementKeyspace,
    },
    Rows(Items),
    /// Verified rows of a substring filter.
    Substring(Box<access::SubstringRows>),
    Done,
}

impl<'a> Source<'a> {
    /// Retain compressed membership and expand only requested identifiers.
    pub(super) fn bitmap(
        ids: crate::query_resources::bitmap::Bitmap,
        keyspace: exec::ElementKeyspace,
        verified: bool,
    ) -> Self {
        Self {
            plan: Plan::Prepared,
            state: State::Ids {
                ids: Ids::Bitmap(Box::new(ids.into_iter())),
                keyspace,
                verified,
                pending: std::collections::VecDeque::new(),
                batch: 1,
            },
            remaining: Demand::All,
            buffers: view::Buffers::default(),
            scanned: None,
        }
    }

    pub(super) fn ids(ids: Vec<u64>, keyspace: exec::ElementKeyspace, verified: bool) -> Self {
        Self {
            plan: Plan::Prepared,
            state: State::Ids {
                ids: Ids::Values(ids.into_iter()),
                keyspace,
                verified,
                pending: std::collections::VecDeque::new(),
                batch: 1,
            },
            remaining: Demand::All,
            buffers: view::Buffers::default(),
            scanned: None,
        }
    }

    pub(super) fn new(ctx: &ExecutionContext<'_>, mut plan: Plan<'a>) -> Result<Self> {
        let mut limit = None;
        if let Plan::Access(mut source) = plan {
            let mut bounds = Vec::new();
            while let exec::ExecAccessPlan::Limited(limited) = source {
                bounds.push(limited.limit());
                source = limited.source();
            }
            for bound in bounds.into_iter().rev() {
                let count = match bound {
                    exec::ExecAccessLimit::Zero => 0,
                    exec::ExecAccessLimit::Static(n) => n.get(),
                    exec::ExecAccessLimit::Dynamic(expr) => stream::eval_stream_bound(
                        &ir::StreamBoundPlan::Expr(expr.clone()),
                        &ctx.params,
                    )?,
                };
                limit = Some(limit.map_or(count, |n: usize| n.min(count)));
            }
            plan = Plan::Access(source);
        }
        if let Plan::Kv(
            exec::KvReadPlan::RangeScan { limit: n, .. }
            | exec::KvReadPlan::PrefixScan { limit: n, .. },
        ) = plan
        {
            limit = n.map(properties::PositiveUsize::get);
        }
        Ok(Self {
            plan,
            state: State::Unopened,
            remaining: limit.map_or(Demand::All, Demand::take),
            buffers: view::Buffers::default(),
            scanned: None,
        })
    }

    async fn open(&self, ctx: &mut ExecutionContext<'_>) -> Result<State> {
        use exec::{
            ElementKeyspace as K, ExecAccessPlan as A, ExecEdgeAccessPlan as E,
            ExecNodeAccessPlan as N,
        };
        let ids = |ids: Vec<u64>, keyspace, verified| Self::ids(ids, keyspace, verified).state;
        let bitmap_ids = |ids, keyspace, verified| Self::bitmap(ids, keyspace, verified).state;
        match self.plan {
            Plan::Prepared => unreachable!("prepared IDs already have source state"),
            Plan::Access(A::Node(N::Empty)) | Plan::Access(A::Edge(E::Empty)) => Ok(State::Done),
            Plan::Access(A::Node(N::FromParam { param })) => {
                Ok(ids(ctx.param_ids(param)?, K::NodeProperty, false))
            }
            Plan::Access(A::Edge(E::FromParam { param })) => {
                Ok(ids(ctx.param_ids(param)?, K::EdgeEndpoints, false))
            }
            Plan::Access(A::Node(N::FromVar { variable })) => Ok(ids(
                ctx.access_variable_nodes(variable)?,
                K::NodeProperty,
                false,
            )),
            Plan::Access(A::Edge(E::FromVar { variable })) => Ok(ids(
                ctx.access_variable_edges(variable)?,
                K::EdgeEndpoints,
                false,
            )),
            Plan::Access(A::Node(
                N::AuthoritativeScan {
                    predicate: exec::ExecNodeAuthoritativeScanPredicate::NullEquality { key },
                }
                | N::SecondarySet {
                    set:
                        exec::ExecNodeSecondarySetPlan::AuthoritativeScan(
                            exec::ExecNodeAuthoritativeScanPredicate::NullEquality { key },
                        ),
                },
            )) => Ok(bitmap_ids(
                ctx.null_equality_rows(crate::index_lifecycle::IndexElementKind::Node, key, None)
                    .await?,
                K::NodeProperty,
                true,
            )),
            Plan::Access(A::Edge(
                E::AuthoritativeScan {
                    predicate: exec::ExecEdgeAuthoritativeScanPredicate::NullEquality { key },
                }
                | E::SecondarySet {
                    set:
                        exec::ExecEdgeSecondarySetPlan::AuthoritativeScan(
                            exec::ExecEdgeAuthoritativeScanPredicate::NullEquality { key },
                        ),
                },
            )) => Ok(bitmap_ids(
                ctx.null_equality_rows(crate::index_lifecycle::IndexElementKind::Edge, key, None)
                    .await?,
                K::EdgeEndpoints,
                true,
            )),
            Plan::Access(A::Node(
                N::AllScan
                | N::AuthoritativeScan { .. }
                | N::SecondarySet {
                    set: exec::ExecNodeSecondarySetPlan::AuthoritativeScan(_),
                },
            )) => Self::scan(ctx, K::NodeProperty).await,
            Plan::Access(A::Edge(
                E::AllScan
                | E::AuthoritativeScan { .. }
                | E::SecondarySet {
                    set: exec::ExecEdgeSecondarySetPlan::AuthoritativeScan(_),
                },
            )) => Self::scan(ctx, K::EdgeEndpoints).await,
            // Deletes remove label memberships in the same transaction, so a
            // label bitmap holds only live elements, as counts and index
            // memberships already rely on.
            Plan::Access(A::Node(N::LabelScan { label })) => Ok(bitmap_ids(
                ctx.lookup_equality_index_set(
                    "$label",
                    &DbPropertyValue::String(label.to_string()),
                )
                .await?,
                K::NodeProperty,
                true,
            )),
            Plan::Access(A::Edge(E::LabelScan { label })) => Ok(bitmap_ids(
                ctx.lookup_global_edge_label_index(label.as_ref()).await?,
                K::EdgeEndpoints,
                true,
            )),
            Plan::Access(A::Node(N::Bitmap { bitmap })) => Ok(bitmap_ids(
                ctx.node_bitmap(bitmap, access::PARALLEL_INDEX_READS)
                    .await?,
                K::NodeProperty,
                true,
            )),
            Plan::Access(A::Edge(E::Bitmap { bitmap })) => Ok(bitmap_ids(
                ctx.edge_bitmap(bitmap, access::PARALLEL_INDEX_READS)
                    .await?,
                K::EdgeEndpoints,
                true,
            )),
            Plan::Access(A::Node(N::Unique {
                lookup,
                verification,
            })) => Ok(ids(
                ctx.verified_node_unique_owner(lookup, verification)
                    .await?
                    .into_iter()
                    .collect(),
                K::NodeProperty,
                true,
            )),
            Plan::Access(A::Edge(E::Unique {
                lookup,
                verification,
            })) => Ok(ids(
                ctx.verified_edge_unique_owner(lookup, verification)
                    .await?
                    .into_iter()
                    .collect(),
                K::EdgeEndpoints,
                true,
            )),
            Plan::Access(A::Node(N::DynamicEquality { index, key, param })) => {
                count::validate_node_equality_index(&index.index_id, key)?;
                let value = ctx.index_value(&ir::IndexValue::Param(param.clone()))?;
                Ok(bitmap_ids(
                    ctx.lookup_managed_equality_union(
                        crate::index_lifecycle::IndexElementKind::Node,
                        key,
                        &[value],
                    )
                    .await?,
                    K::NodeProperty,
                    true,
                ))
            }
            Plan::Access(A::Edge(E::DynamicEquality { index, key, param })) => {
                count::validate_edge_equality_index(&index.index_id, key)?;
                let value = ctx.index_value(&ir::IndexValue::Param(param.clone()))?;
                Ok(bitmap_ids(
                    ctx.lookup_managed_equality_union(
                        crate::index_lifecycle::IndexElementKind::Edge,
                        key,
                        &[value],
                    )
                    .await?,
                    K::EdgeEndpoints,
                    true,
                ))
            }
            Plan::Access(A::Node(N::DynamicMembership { index, key, values })) => {
                count::validate_node_equality_index(&index.index_id, key)?;
                Ok(bitmap_ids(
                    ctx.dynamic_membership_ids(
                        crate::index_lifecycle::IndexElementKind::Node,
                        key,
                        values,
                        access::PARALLEL_INDEX_READS,
                        None,
                    )
                    .await?,
                    K::NodeProperty,
                    true,
                ))
            }
            Plan::Access(A::Edge(E::DynamicMembership { index, key, values })) => {
                count::validate_edge_equality_index(&index.index_id, key)?;
                Ok(bitmap_ids(
                    ctx.dynamic_membership_ids(
                        crate::index_lifecycle::IndexElementKind::Edge,
                        key,
                        values,
                        access::PARALLEL_INDEX_READS,
                        None,
                    )
                    .await?,
                    K::EdgeEndpoints,
                    true,
                ))
            }
            Plan::Access(A::Node(N::SecondarySet {
                set: exec::ExecNodeSecondarySetPlan::Range(driver),
            })) => {
                self.open_range(
                    ctx,
                    K::NodeProperty,
                    &driver.key,
                    &driver.range,
                    driver.iteration,
                    Vec::new(),
                )
                .await
            }
            Plan::Access(A::Edge(E::SecondarySet {
                set: exec::ExecEdgeSecondarySetPlan::Range(driver),
            })) => {
                self.open_range(
                    ctx,
                    K::EdgeEndpoints,
                    &driver.key,
                    &driver.range,
                    driver.iteration,
                    Vec::new(),
                )
                .await
            }
            Plan::Access(A::Node(N::SecondarySet {
                set: exec::ExecNodeSecondarySetPlan::OrderedIntersect { driver, filters },
            })) => {
                let allowed = ctx
                    .node_secondary_filter_intersection(filters, access::PARALLEL_INDEX_READS)
                    .await?;
                self.open_range(
                    ctx,
                    K::NodeProperty,
                    &driver.key,
                    &driver.range,
                    driver.iteration,
                    vec![allowed],
                )
                .await
            }
            Plan::Access(A::Edge(E::SecondarySet {
                set: exec::ExecEdgeSecondarySetPlan::OrderedIntersect { driver, filters },
            })) => {
                let allowed = ctx
                    .edge_secondary_filter_intersection(filters, access::PARALLEL_INDEX_READS)
                    .await?;
                self.open_range(
                    ctx,
                    K::EdgeEndpoints,
                    &driver.key,
                    &driver.range,
                    driver.iteration,
                    vec![allowed],
                )
                .await
            }
            Plan::Access(plan @ (A::Node(N::Substring { .. }) | A::Edge(E::Substring { .. }))) => {
                Ok(State::Substring(Box::new(
                    Box::pin(ctx.open_substring_rows(plan)).await?,
                )))
            }
            Plan::Access(A::Node(
                N::SecondarySet { .. } | N::VectorSearch { .. } | N::TextSearch { .. },
            ))
            | Plan::Access(A::Edge(
                E::SecondarySet { .. } | E::VectorSearch { .. } | E::TextSearch { .. },
            )) => {
                let Plan::Access(plan) = self.plan else {
                    unreachable!()
                };
                Ok(State::Rows(Items::new(
                    Box::pin(ctx.execute_prepared_access(
                        plan,
                        match self.remaining {
                            Demand::All => None,
                            Demand::Take(n) => properties::PositiveUsize::new(n.get()),
                            Demand::Done => unreachable!("zero demand does not open a source"),
                        },
                    ))
                    .await?,
                )))
            }
            Plan::Access(A::Node(N::RangeIndex {
                key,
                range,
                iteration,
                ..
            })) => {
                self.open_range(ctx, K::NodeProperty, key, range, *iteration, Vec::new())
                    .await
            }
            Plan::Access(A::Edge(E::RangeIndex {
                key,
                range,
                iteration,
                ..
            })) => {
                self.open_range(ctx, K::EdgeEndpoints, key, range, *iteration, Vec::new())
                    .await
            }
            Plan::Access(A::Limited(_)) => unreachable!("bounds resolved when source is activated"),
            Plan::Kv(exec::KvReadPlan::RangeScan {
                keyspace,
                start,
                end,
                ..
            }) => {
                let (start, end) = kv::element_range_bounds(*keyspace, start, end);
                Ok(State::Scan {
                    iter: ctx.open_raw_range(start, end).await?,
                    keyspace: *keyspace,
                })
            }
            Plan::Kv(exec::KvReadPlan::PrefixScan {
                keyspace, prefix, ..
            }) => Ok(State::Scan {
                iter: ctx
                    .open_raw_prefix(kv::physical_element_rows(*keyspace).key(prefix.as_ref()))
                    .await?,
                keyspace: *keyspace,
            }),
            // Keep the planner-selected point and multi-get primitives intact.
            Plan::Kv(plan @ (exec::KvReadPlan::Get { .. } | exec::KvReadPlan::MultiGet(_))) => Ok(
                State::Rows(Items::new(Box::pin(ctx.execute_kv_read(plan)).await?)),
            ),
        }
    }

    /// Known reverse bounds use the native bounded tie-group preparation.
    /// Unknown demand (for example a residual filter) keeps the resumable
    /// cursor. Both paths use the same request view and authoritative checks.
    async fn open_range(
        &self,
        ctx: &ExecutionContext<'_>,
        keyspace: exec::ElementKeyspace,
        key: &helix_planner::catalog::ScopedPropertyDirectionKey,
        range: &ir::IndexRange,
        iteration: ir::RangeScanIteration,
        membership: Vec<crate::query_resources::bitmap::Bitmap>,
    ) -> Result<State> {
        if membership.iter().any(|ids| ids.is_empty()) {
            return Ok(State::Done);
        }
        let element = match keyspace {
            exec::ElementKeyspace::NodeProperty => crate::index_lifecycle::IndexElementKind::Node,
            exec::ElementKeyspace::EdgeEndpoints => crate::index_lifecycle::IndexElementKind::Edge,
        };
        if let Demand::Take(limit) = self.remaining
            && iteration == ir::RangeScanIteration::Reverse
        {
            let ids = ctx
                .range_index_ids(
                    element,
                    key,
                    range,
                    iteration,
                    &membership
                        .iter()
                        .map(|bitmap| &**bitmap)
                        .collect::<Vec<_>>(),
                    properties::PositiveUsize::new(limit.get()),
                )
                .await?;
            return Ok(Self::ids(ids, keyspace, true).state);
        }
        Ok(State::Range {
            cursor: Box::new(
                ctx.open_range_cursor(element, key, range, iteration)
                    .await?
                    .with_membership(membership),
            ),
            keyspace,
        })
    }

    async fn scan(ctx: &ExecutionContext<'_>, keyspace: exec::ElementKeyspace) -> Result<State> {
        Ok(State::Scan {
            iter: ctx
                .open_raw_range(
                    kv::physical_element_rows(keyspace).start(),
                    kv::physical_element_rows(keyspace).end(),
                )
                .await?,
            keyspace,
        })
    }

    pub(super) async fn next(
        &mut self,
        ctx: &mut ExecutionContext<'_>,
    ) -> Result<Option<ExecutionValue>> {
        loop {
            ctx.check_execution_deadline()?;
            if matches!(self.remaining, Demand::Done) {
                return Ok(None);
            }
            let row = match &mut self.state {
                State::Unopened => {
                    self.state = Box::pin(self.open(ctx)).await?;
                    continue;
                }
                State::Done => return Ok(None),
                State::Range { cursor, keyspace } => {
                    let Some(id) = ctx.next_range_cursor(cursor).await? else {
                        self.state = State::Done;
                        continue;
                    };
                    self.remaining.consume();
                    ExecutionRow::current(kv::element_ref(*keyspace, id))
                }
                State::Rows(items) => {
                    let item = items.next();
                    self.remaining.consume();
                    return Ok(item);
                }
                State::Substring(rows) => {
                    let demand = match self.remaining {
                        Demand::Take(remaining) => Some(remaining.get()),
                        Demand::All | Demand::Done => None,
                    };
                    let Some(row) = Box::pin(rows.next(ctx, demand)).await? else {
                        self.state = State::Done;
                        continue;
                    };
                    self.remaining.consume();
                    return Ok(Some(ExecutionValue::Stream(vec![row])));
                }
                State::Ids {
                    ids,
                    keyspace,
                    verified,
                    pending,
                    batch,
                } => {
                    let (id, exists) = match (*verified, pending.pop_front()) {
                        (true, _) => {
                            let Some(id) = ids.next() else {
                                self.state = State::Done;
                                continue;
                            };
                            (id, true)
                        }
                        (false, Some(checked)) => checked,
                        (false, None) => {
                            // Check the next batch, no longer than the
                            // access-local limit still allows, or growing
                            // from one ID when the demand is unknown.
                            let wanted = match self.remaining {
                                Demand::Take(remaining) => remaining.get().min(RECORD_BATCH_ROWS),
                                Demand::All | Demand::Done => {
                                    let wanted = *batch;
                                    *batch = wanted
                                        .saturating_mul(EXISTENCE_BATCH_GROWTH)
                                        .min(RECORD_BATCH_ROWS);
                                    wanted
                                }
                            };
                            let batch = ids.by_ref().take(wanted).collect::<Vec<_>>();
                            if batch.is_empty() {
                                self.state = State::Done;
                                continue;
                            }
                            // A write takes no dependency on a node it only
                            // proves exists; see `write_nodes_exist`.
                            let exists = match (*keyspace, ctx.active_write_tx()) {
                                (exec::ElementKeyspace::NodeProperty, Some(active)) => {
                                    Box::pin(ctx.write_nodes_exist(active, &batch)).await?
                                }
                                _ => {
                                    let keys = batch
                                        .iter()
                                        .map(|id| {
                                            kv::physical_element_key(
                                                ctx.tenant_scope,
                                                &exec::KvKey::from_id(*keyspace, *id),
                                            )
                                            .2
                                        })
                                        .collect::<Vec<_>>();
                                    Box::pin(ctx.multi_get_raw(&keys))
                                        .await?
                                        .into_iter()
                                        .map(|record| record.is_some())
                                        .collect()
                                }
                            };
                            pending.extend(batch.into_iter().zip(exists));
                            continue;
                        }
                    };
                    #[cfg(test)]
                    ctx.pull_work
                        .source_visits
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    // An access-local limit applies at its original ID boundary.
                    self.remaining.consume();
                    if !exists {
                        continue;
                    }
                    ExecutionRow::current(kv::element_ref(*keyspace, id))
                }
                State::Scan { iter, keyspace } => {
                    let Some(entry) = iter.next().await? else {
                        self.state = State::Done;
                        continue;
                    };
                    if let Some(budget) = &ctx.row_memory {
                        budget.record_reads(crate::query_resources::StorageReadUsage {
                            scan_rows: 1,
                            ..Default::default()
                        });
                    }
                    #[cfg(test)]
                    ctx.pull_work
                        .source_visits
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let Some(key) = ctx.tenant_scope.strip_key(&entry.key) else {
                        return Err(HelixDbError::InvariantViolation(
                            "tenant-scoped scan returned key outside tenant prefix".into(),
                        ));
                    };
                    let Some(id) = kv::parse_element_id(*keyspace, key) else {
                        continue;
                    };
                    // Inside a write transaction a consumer may write a later
                    // row after this scan read it, so only read-only requests
                    // reuse the scanned record instead of reading it again.
                    // A predicate accounts for it as the read it replaces.
                    self.scanned = (*keyspace == exec::ElementKeyspace::NodeProperty
                        && ctx.active_write_tx().is_none())
                    .then_some(storage::ScannedRecord {
                        key: entry.key,
                        value: entry.value,
                    });
                    ExecutionRow::current(kv::element_ref(*keyspace, id))
                }
            };
            // Null equality opens as verified label rows; only a predicate
            // scan evaluates each row here.
            let accepted = match self.plan {
                Plan::Access(exec::ExecAccessPlan::Node(
                    exec::ExecNodeAccessPlan::AuthoritativeScan {
                        predicate: exec::ExecNodeAuthoritativeScanPredicate::Predicate(predicate),
                    }
                    | exec::ExecNodeAccessPlan::SecondarySet {
                        set:
                            exec::ExecNodeSecondarySetPlan::AuthoritativeScan(
                                exec::ExecNodeAuthoritativeScanPredicate::Predicate(predicate),
                            ),
                    },
                ))
                | Plan::Access(exec::ExecAccessPlan::Edge(
                    exec::ExecEdgeAccessPlan::AuthoritativeScan {
                        predicate: exec::ExecEdgeAuthoritativeScanPredicate::Predicate(predicate),
                    }
                    | exec::ExecEdgeAccessPlan::SecondarySet {
                        set:
                            exec::ExecEdgeSecondarySetPlan::AuthoritativeScan(
                                exec::ExecEdgeAuthoritativeScanPredicate::Predicate(predicate),
                            ),
                    },
                )) => {
                    // Boxed so a source that never evaluates a predicate does
                    // not carry the evaluation's state in every row's future.
                    Box::pin(ctx.eval_predicate_plan_on_record(
                        &row,
                        predicate,
                        self.scanned.take(),
                        &mut self.buffers,
                    ))
                    .await?
                }
                Plan::Prepared | Plan::Access(_) | Plan::Kv(_) => {
                    self.scanned = None;
                    true
                }
            };
            if !accepted {
                continue;
            }
            if matches!(self.state, State::Scan { .. }) {
                self.remaining.consume();
            }
            return Ok(Some(ExecutionValue::Stream(vec![row])));
        }
    }
}

#[cfg(test)]
mod tests;
