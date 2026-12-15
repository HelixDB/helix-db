//! Shared physical planning for resolved graph/row queries. Graph access uses
//! the production Cascades rules and executable lowering, not frontend ASTs.
use super::*;
use crate::relational::{category, detail};
use crate::{analysis, catalog, context, exec, ir, logical, optimizer, rules, trace};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct PlannedNode {
    pub slot: Slot,
    pub access: Arc<exec::ExecutablePlan>,
    pub estimated_rows: usize,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub enum MatchStep {
    Scan(Slot),
    IndexLookup(PatternLookup),
    Expand {
        relationship: usize,
        from: Slot,
        to: Slot,
        reverse: bool,
    },
    /// Bind an unbound typed relationship and both its unbound endpoints from
    /// the edge bitmaps of its types, in place of a full node scan whose
    /// expansion would reach the same edges through every node's adjacency.
    ScanRelationship {
        relationship: usize,
    },
    HashJoin {
        slot: Slot,
        property: String,
        probe: Slot,
        probe_property: String,
    },
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct MatchPlan {
    pub sources: Vec<PlannedNode>,
    pub steps: Vec<MatchStep>,
    pub cartesian_products: usize,
    pub estimated_rows: u64,
    pub incoming: BTreeSet<Slot>,
}

/// Physical program whose schema/effects are inherited from a validated query.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct RowPlan {
    pipeline: Arc<RowPipeline>,
    matches: Arc<BTreeMap<usize, MatchPlan>>,
    #[serde(skip)]
    consumers: Arc<BTreeMap<usize, BatchConsumer>>,
    #[serde(skip)]
    program: Arc<RowProgram>,
    /// The statement clock the plan's index bounds were folded from, which
    /// execution evaluates every `datetime()` and `timestamp()` to.
    #[serde(skip)]
    statement_time: i64,
    /// Native counts that answer the leading MATCH and its count projection.
    #[serde(skip_serializing_if = "Option::is_none")]
    native_counts: Option<Arc<NativeCounts>>,
    pub metrics: exec::PlannerMetrics,
}

impl RowPlan {
    /// Construct a diagnostic reference execution from the validated logical
    /// query. Every node source scans all nodes; graph steps follow binding order
    /// without index probes or hash joins, and row operators materialize. This
    /// does no optimizer exploration and preserves expression/effect boundaries.
    /// Estimates are unit placeholders, not production cost diagnostics.
    /// Execution evaluates the statement clock to `statement_time`.
    ///
    /// ```
    /// use helix_planner::relational as r;
    /// let query = r::Query::new(Vec::new(), Vec::new(), Vec::new()).unwrap();
    /// let reference = r::RowPlan::reference(query, 7).unwrap();
    /// assert_eq!(reference.pipeline().execution(), r::RowExecution::Materialized);
    /// assert_eq!(reference.metrics.memo_groups, 0);
    /// assert_eq!(reference.statement_time(), 7);
    /// ```
    pub fn reference(query: Query, statement_time: i64) -> Result<Self> {
        let matches = Arc::new(super::reference::matches(&query)?);
        let pipeline = Arc::new(RowPipeline::new(
            Arc::new(query),
            RowExecution::Materialized,
        ));
        let consumers = Arc::new(BTreeMap::new());
        let program = Arc::new(RowProgram::new(
            Arc::clone(&pipeline),
            Arc::clone(&matches),
            Arc::clone(&consumers),
            RowLayoutMode::Identity,
        ));
        Ok(Self {
            pipeline,
            matches,
            consumers,
            program,
            statement_time,
            native_counts: None,
            metrics: exec::PlannerMetrics::default(),
        })
    }

    /// Select a validated execution strategy without changing graph access,
    /// expression semantics, schemas, or effect boundaries. This also permits
    /// independent batch-versus-materialized execution checks.
    pub fn with_execution(mut self, execution: RowExecution) -> Self {
        self.pipeline = Arc::new(RowPipeline::new(
            Arc::clone(&self.pipeline.query),
            execution,
        ));
        self.consumers = Arc::new(super::consumers::prepare(&self.pipeline, &self.matches));
        self.program = Arc::new(RowProgram::new(
            Arc::clone(&self.pipeline),
            Arc::clone(&self.matches),
            Arc::clone(&self.consumers),
            self.program.layout_mode(),
        ));
        self
    }

    /// Select an execution layout without changing logical bindings, access
    /// selection or semantics. Identity is a diagnostic correctness oracle;
    /// planner cost estimates still describe the optimized layout.
    pub fn with_layout(mut self, mode: RowLayoutMode) -> Self {
        self.program = Arc::new(RowProgram::new(
            Arc::clone(&self.pipeline),
            Arc::clone(&self.matches),
            Arc::clone(&self.consumers),
            mode,
        ));
        self
    }

    /// Validated cell-addressed operators for execution. Explain and serialized
    /// plans continue to use the logical query and logical match metadata.
    pub fn program(&self) -> &RowProgram {
        &self.program
    }
    /// The statement clock in UTC epoch milliseconds: the planning context's
    /// [`context::PlannerContext::statement_time`], from which the plan's
    /// clock-relative index bounds were folded. Execution must evaluate every
    /// `datetime()` and `timestamp()` to it, or a bound and the residual
    /// comparison it narrows would disagree.
    pub fn statement_time(&self) -> i64 {
        self.statement_time
    }
    /// Validated adjacent consumer. Node cursor availability also depends on the
    /// selected native access primitive; unsupported primitives keep their executor.
    pub fn batch_consumer(&self, source: usize) -> Option<BatchConsumer> {
        self.consumers.get(&source).copied()
    }
    /// Safe upstream demand for a window over total, row-preserving projections
    /// and OPTIONAL MATCHes that cannot fail and keep at least one row per
    /// input, null-extending unmatched inputs. No
    /// filter, aggregation, ordering, distinct, or write boundary is crossed.
    pub fn input_window(&self, operator: usize) -> Option<&InputWindow> {
        self.pipeline.input_window(operator)
    }
    pub fn query(&self) -> &Query {
        self.pipeline.query()
    }
    pub fn pipeline(&self) -> &RowPipeline {
        &self.pipeline
    }
    pub fn matches(&self) -> &BTreeMap<usize, MatchPlan> {
        &self.matches
    }
    /// The native count program that replaces operators 0 and 1, when the
    /// query opens with a MATCH whose rows feed only counts the native
    /// frontend answers exactly (see [`NativeCounts`]). The match plan stays
    /// available to the reference and to diagnostics.
    pub fn native_counts(&self) -> Option<&NativeCounts> {
        self.native_counts.as_deref()
    }
}

/// Plan shared relational operators using the same access rules and immutable
/// catalog snapshot as the native frontend.
pub fn plan(query: Query, ctx: &context::PlannerContext) -> Result<RowPlan> {
    let native_counts = native_counts::lower(&query, ctx).map(Arc::new);
    let query = std::sync::Arc::new(query);
    let (mut accesses, mut schedules, pipeline, metrics) = plan_accesses(&query, ctx)?;
    let mut matches = BTreeMap::new();
    for (index, operator) in query.operators().iter().enumerate() {
        match operator {
            Operator::Match { pattern, .. } => {
                let sources = pattern
                    .nodes
                    .iter()
                    .map(|n| n.slot)
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .map(|slot| {
                        accesses
                            .remove(&(index, slot))
                            .expect("every node has a validated access plan")
                    })
                    .collect::<Vec<_>>();
                let bound = query.contracts()[index].input().slots();
                let schedule = schedules
                    .remove(&index)
                    .expect("every match has a selected schedule");
                let incoming = bound.intersection(&pattern.slots()).copied().collect();
                matches.insert(
                    index,
                    MatchPlan {
                        sources,
                        steps: schedule.steps,
                        cartesian_products: schedule.cartesian_products,
                        estimated_rows: schedule.estimated_rows,
                        incoming,
                    },
                );
            }
            Operator::Create(_)
            | Operator::Unwind { .. }
            | Operator::Project { .. }
            | Operator::Filter(_)
            | Operator::Update(_)
            | Operator::Delete { .. } => {}
        }
    }
    let consumers = Arc::new(super::consumers::prepare(&pipeline, &matches));
    let matches = Arc::new(matches);
    let pipeline = Arc::new(pipeline);
    let program = Arc::new(RowProgram::new(
        Arc::clone(&pipeline),
        Arc::clone(&matches),
        Arc::clone(&consumers),
        RowLayoutMode::Compact,
    ));
    Ok(RowPlan {
        pipeline,
        consumers,
        matches,
        program,
        statement_time: ctx.statement_time,
        native_counts,
        metrics,
    })
}

/// All source alternatives share one production Cascades memo and budget.
/// Guardrail exhaustion falls back to the seed implementation rule for an
/// unfiltered label/all scan, preserving correctness without further search.
type PlannedAccesses = BTreeMap<(usize, Slot), PlannedNode>;
type PlannedPatterns = BTreeMap<usize, PatternSchedule>;

fn plan_accesses(
    query: &std::sync::Arc<Query>,
    ctx: &context::PlannerContext,
) -> Result<(
    PlannedAccesses,
    PlannedPatterns,
    RowPipeline,
    exec::PlannerMetrics,
)> {
    use optimizer::OptimizerRule;
    let config = optimizer::OptimizerConfig::from_context(ctx);
    // An IN list shares the optimizer's Boolean index-union budget.
    let union_branches = match ctx.limits.max_index_union_branches {
        context::IndexUnionBranchLimit::Disabled => 0,
        context::IndexUnionBranchLimit::Limited(limit) => limit.get(),
    };
    let mut roots = Vec::new();
    let mut nodes = Vec::new();
    let sort = sort_key(query);
    // Every MATCH's walk through the later clauses draws on this budget, so
    // the copies substitution makes stay bounded however many MATCHes a
    // query holds; each walk runs once and serves both source and lookup
    // selection.
    let mut substitution_budget = MAX_EXPRESSION_NODES;
    let mut index_predicates = BTreeMap::new();
    // Native substring conjuncts of each labelled source, re-checked by the
    // WHERE like every other source predicate.
    let mut substring_conjuncts = BTreeMap::new();
    for (operator_index, operator) in query.operators().iter().enumerate() {
        let Operator::Match { pattern, .. } = operator else {
            continue;
        };
        let predicate = index_predicate(
            query,
            operator_index,
            pattern,
            ctx,
            &mut substitution_budget,
        );
        index_predicates.insert(operator_index, predicate.clone());
        let totality = Totality {
            pattern,
            bindings: query.bindings(),
            params: Parameters::Bound(ctx),
        };
        // An index source skips candidate nodes, so it must not hide an error
        // that another property constraint of this pattern could raise.
        let constraints_total = pattern
            .nodes
            .iter()
            .flat_map(|node| &node.properties)
            .chain(pattern.relationships.iter().flat_map(|rel| &rel.properties))
            .all(|(_, expression)| totality.operand(expression));
        let mut seen = BTreeSet::new();
        for node in &pattern.nodes {
            if !seen.insert(node.slot) {
                continue;
            }
            let total_predicate = predicate
                .as_ref()
                .filter(|predicate| totality.predicate(predicate));
            // A WHERE label test rejects every node without the label, so it
            // can name the label a source reads when the pattern has none.
            let label = node
                .label
                .as_ref()
                .or_else(|| {
                    pattern
                        .nodes
                        .iter()
                        .find(|n| n.slot == node.slot && n.label.is_some())
                        .and_then(|n| n.label.as_ref())
                })
                // Skipping nodes of other labels would also skip their pattern
                // constraints, so only constraints that cannot fail allow it.
                .or_else(|| {
                    total_predicate
                        .filter(|_| constraints_total)
                        .and_then(|predicate| conjunct_label(predicate, node.slot))
                });
            if let (Some(_), Some(predicate)) = (label, total_predicate)
                && constraints_total
            {
                let mut conjuncts = Vec::new();
                collect_substrings(predicate, node.slot, ctx, &mut conjuncts);
                if !conjuncts.is_empty() {
                    substring_conjuncts.insert((operator_index, node.slot), conjuncts);
                }
            }
            let mut candidates = vec![match label {
                Some(label) => ir::NodeAccessPlan::LabelScan {
                    label: ir::NonEmptyString::new(label.clone()).expect("validated label"),
                },
                None => ir::NodeAccessPlan::AllScan,
            }];
            // Point reads of the admitted IDs, labelled or not; pattern
            // validation still checks each node's label and existence.
            if constraints_total
                && let Some(admitted) =
                    total_predicate.and_then(|predicate| conjunct_ids(predicate, node.slot, ctx))
            {
                let (AdmittedIds::Written(ids) | AdmittedIds::Parameter(ids)) = &admitted;
                let listed = ids.len();
                let candidate = match ir::AtLeast::try_from_vec(ids.iter().copied().collect()) {
                    Some(ids) => ir::NodeAccessPlan::PointIds {
                        ids: ir::ElementIds::new(ids).expect("a set holds distinct IDs"),
                    },
                    None => ir::NodeAccessPlan::Empty,
                };
                match admitted {
                    // Up to one record batch of IDs replaces the scan whatever
                    // the size of the graph or the label: cost alone would
                    // keep the scan, whose source cost omits reading each
                    // scanned node.
                    _ if listed <= ir::ElementIds::MAX_FILTER_POINT_READS => {
                        candidates = vec![candidate];
                    }
                    // A wider list the statement writes stays one costed
                    // candidate beside the scan and any index. Planner stats
                    // rarely know a label's size, so no estimate decides it.
                    AdmittedIds::Written(_) => candidates.push(candidate),
                    // A wider list parameter may name far more nodes than the
                    // label holds or an index reads, and no estimate bounds
                    // the label, so the scan or an index serves it, testing
                    // each node's ID.
                    AdmittedIds::Parameter(_) => {}
                }
            }
            if let Some(label) = label
                && constraints_total
            {
                // Every occurrence of a repeated variable constrains the node.
                let mut equalities = pattern
                    .nodes
                    .iter()
                    .filter(|n| n.slot == node.slot)
                    .flat_map(|n| n.properties.iter().cloned())
                    .collect::<Vec<_>>();
                let mut memberships = Vec::new();
                let mut ranges = Vec::new();
                let range_index = |property: &str| {
                    [
                        helix_ast::index::RangeIndexDirection::Asc,
                        helix_ast::index::RangeIndexDirection::Desc,
                    ]
                    .into_iter()
                    .filter_map(|direction| {
                        catalog::ScopedPropertyDirectionKey::try_new(
                            label.clone(),
                            property.to_owned(),
                            direction,
                        )
                    })
                    .find_map(|key| {
                        let index = ctx.indexes.node_range.get(&key)?.clone();
                        Some((key, index))
                    })
                };
                if let Some(predicate) = total_predicate {
                    collect_equalities(predicate, node.slot, &mut equalities);
                    collect_memberships(predicate, node.slot, &mut memberships);
                    collect_ranges(predicate, node.slot, ctx, &mut ranges);
                }
                let mut exact = BTreeSet::new();
                let mut unique = false;
                for (property, value) in equalities {
                    let value = match value {
                        Expression::Literal(v) => literal(v),
                        value => bound_value(&value, ctx).map(Cow::into_owned),
                    };
                    let Some(value) = value else {
                        continue;
                    };
                    // Null never equals a value, so the conjunct rejects every node.
                    if value == helix_ast::value::PropertyValue::Null {
                        candidates.push(ir::NodeAccessPlan::Empty);
                        continue;
                    }
                    let Some(key) =
                        catalog::ScopedPropertyKey::try_new(label.clone(), property.clone())
                    else {
                        continue;
                    };
                    let Some(index) = ctx.indexes.node_eq.get(&key) else {
                        // A range index orders every indexable value, so the
                        // closed range [v, v] holds the nodes equal to v.
                        let point =
                            (!matches!(&value, helix_ast::value::PropertyValue::String(text)
                            if text.len() > ir::MAX_INDEXED_EQUALITY_BYTES / 2))
                            .then(|| ir::RangeIndexValue::literal(value))
                            .flatten()
                            .and_then(|value| {
                                ir::IndexBetweenRange::new(
                                    ir::IndexBound::Inclusive(value.clone()),
                                    ir::IndexBound::Inclusive(value),
                                )
                            });
                        if let Some(range) = point
                            && let Some((key, index)) = range_index(&property)
                        {
                            exact.insert(property);
                            candidates.push(ir::NodeAccessPlan::RangeIndex {
                                index,
                                key,
                                range: ir::IndexRange::Between(range),
                                iteration: ir::RangeScanIteration::Forward,
                            });
                        }
                        continue;
                    };
                    // Storage rejects an oversized lookup, while no indexed
                    // element can hold one, so only the scan answers exactly.
                    let Ok(value) = ir::SecondaryIndexLiteral::new(value) else {
                        continue;
                    };
                    if value.may_exceed_index_key() {
                        continue;
                    }
                    unique |= index.uniqueness == catalog::IndexUniqueness::Unique;
                    exact.insert(property);
                    candidates.push(ir::NodeAccessPlan::EqualityIndex {
                        index: index.clone(),
                        key,
                        value: ir::IndexValue::Literal(value),
                    });
                }
                // The residual predicate still checks every candidate, so each
                // membership source only needs to contain the matching nodes.
                // A small batched lookup is priced below one point read, so
                // cost alone would always pick a set. A unique lookup, or an
                // equality on the list's own property, is at least as selective
                // as the set; any other set must also estimate fewer rows than
                // the most selective equality.
                memberships.retain(|(property, _)| !unique && !exact.contains(property));
                let equality_rows = candidates
                    .iter()
                    .filter(|candidate| {
                        matches!(candidate, ir::NodeAccessPlan::EqualityIndex { .. })
                    })
                    .map(|candidate| access_rows(candidate, &config))
                    .min();
                for (property, list) in memberships {
                    let Some(key) = catalog::ScopedPropertyKey::try_new(label.clone(), property)
                    else {
                        continue;
                    };
                    let Some(index) = ctx.indexes.node_eq.get(&key) else {
                        continue;
                    };
                    let Some(values) = membership_values(&list, ctx) else {
                        continue;
                    };
                    let Some(domain) = analysis::literal_equality_domain(values) else {
                        continue;
                    };
                    let exceeds_index_key = match &domain {
                        analysis::EqualityIndexDomain::One(ir::IndexValue::Literal(value)) => {
                            value.may_exceed_index_key()
                        }
                        analysis::EqualityIndexDomain::Many(values) => values
                            .iter()
                            .any(ir::SecondaryIndexLiteral::may_exceed_index_key),
                        analysis::EqualityIndexDomain::One(_)
                        | analysis::EqualityIndexDomain::Empty
                        | analysis::EqualityIndexDomain::RuntimeSet(_) => false,
                    };
                    if exceeds_index_key {
                        continue;
                    }
                    let equality = |value| ir::NodeAccessPlan::EqualityIndex {
                        index: index.clone(),
                        key: key.clone(),
                        value,
                    };
                    let candidate = match domain {
                        analysis::EqualityIndexDomain::Empty => ir::NodeAccessPlan::Empty,
                        analysis::EqualityIndexDomain::One(value) => equality(value),
                        analysis::EqualityIndexDomain::Many(values)
                            if values.as_ref().len() <= union_branches =>
                        {
                            ir::NodeAccessPlan::Union(
                                ir::AtLeast::try_from_vec(
                                    values
                                        .into_iter()
                                        .map(|value| {
                                            ir::NodeAccessSourcePlan::from_unfiltered(equality(
                                                ir::IndexValue::Literal(value),
                                            ))
                                        })
                                        .collect(),
                                )
                                .expect("a multi-value domain has at least two values"),
                            )
                        }
                        analysis::EqualityIndexDomain::Many(_)
                        | analysis::EqualityIndexDomain::RuntimeSet(_) => continue,
                    };
                    if equality_rows.is_some_and(|rows| access_rows(&candidate, &config) >= rows) {
                        continue;
                    }
                    candidates.push(candidate);
                }
                // A range scan reads every value its bounds admit in the
                // bound's domain; the residual predicate applies strictness.
                let mut ordered = None;
                for (property, range) in ranges {
                    let Some((key, index)) = range_index(&property) else {
                        continue;
                    };
                    // An index whose own direction is the ORDER BY direction
                    // reads the sort property in order. Reverse iteration is
                    // not used: the storage engine's descending scans do not
                    // yet order keys across the files of one sorted run.
                    let sorted = sort.as_ref().is_some_and(|(slot, sorted, descending)| {
                        operator_index == 0
                            && *slot == node.slot
                            && *sorted == property
                            && (key.direction == helix_ast::index::RangeIndexDirection::Desc)
                                == *descending
                    });
                    let candidate = ir::NodeAccessPlan::RangeIndex {
                        index,
                        key,
                        range,
                        iteration: ir::RangeScanIteration::Forward,
                    };
                    if sorted {
                        ordered = Some(candidate.clone());
                    }
                    candidates.push(candidate);
                }
                // An ordered range lets the LIMIT stop the scan, unless an
                // equality, ID read or another range may bound the candidates
                // more tightly; cost then chooses.
                if let Some(ordered) = ordered
                    && candidates.iter().all(|candidate| {
                        matches!(
                            candidate,
                            ir::NodeAccessPlan::LabelScan { .. } | ir::NodeAccessPlan::AllScan
                        ) || *candidate == ordered
                    })
                {
                    candidates = vec![ordered];
                }
            }
            let node_roots = candidates
                .into_iter()
                .map(|candidate| {
                    logical::LogicalExpr::AccessPath(logical::AccessPath::Node(
                        logical::NodeAccessPath::new(
                            ir::NodeAccessSourcePlan::new(candidate).expect("unfiltered source"),
                        ),
                    ))
                })
                .collect::<Vec<_>>();

            let indices = node_roots
                .into_iter()
                .map(|root| {
                    let index = roots.len();
                    roots.push(root);
                    index
                })
                .collect::<Vec<_>>();
            nodes.push((operator_index, node.slot, indices));
        }
    }
    // Pattern topology is a first-class root in this same memo. Source estimates
    // use the production access implementation kernel; final source alternatives
    // and pattern orders remain selected by Cascades under one shared budget.
    let access_rule = rules::AccessPathImplementationRule::default();
    let mut pattern_roots = Vec::new();
    for (operator_index, operator) in query.operators().iter().enumerate() {
        let Operator::Match {
            pattern, predicate, ..
        } = operator
        else {
            continue;
        };
        let lookup_predicate = index_predicates
            .remove(&operator_index)
            .expect("every MATCH has its index predicate");
        let incoming = query.contracts()[operator_index].input().slots();
        let (pattern_sources, full_scans): (Vec<_>, Vec<_>) = nodes
            .iter()
            .filter(|(index, _, _)| *index == operator_index)
            .map(|(_, slot, indices)| {
                let (index, alternative) = indices
                    .iter()
                    .map(|index| {
                        let optimizer::RuleResult::Applied(optimizer::RuleEffect::Physical(
                            alternatives,
                        )) = access_rule.apply(optimizer::RuleInput {
                            expr: &roots[*index],
                            planner_limits: &config.planner_limits,
                            stats: &config.stats,
                            storage: &config.storage,
                            indexes: &config.indexes,
                        })
                        else {
                            unreachable!(
                                "validated unfiltered access always has a seed implementation"
                            );
                        };
                        (
                            *index,
                            alternatives
                                .iter()
                                .next()
                                .expect("nonempty physical alternatives")
                                .clone(),
                        )
                    })
                    .min_by(|(_, a), (_, b)| {
                        crate::optimizer::ordering::compare_alternatives((a, a.cost), (b, b.cost))
                    })
                    .expect("every source has an access candidate");
                let logical::LogicalExpr::AccessPath(logical::AccessPath::Node(access)) =
                    &roots[index]
                else {
                    unreachable!("source candidates are node access roots");
                };
                (
                    PatternSource {
                        slot: *slot,
                        rows: source_rows(&roots[index], &config),
                        access_cost: alternative.cost,
                    },
                    (*access.source().as_ref() == ir::NodeAccessPlan::AllScan).then_some(*slot),
                )
            })
            .unzip();
        // A labeled, indexed or bound node can anchor its connected pattern
        // more selectively than any edge type, so only relationships whose
        // whole component is unbound full scans may start from their edges.
        let full_scans = full_scans.into_iter().flatten().collect::<BTreeSet<_>>();
        let mut neighbors = BTreeMap::<Slot, Vec<Slot>>::new();
        for rel in &pattern.relationships {
            neighbors.entry(rel.from).or_default().push(rel.to);
            neighbors.entry(rel.to).or_default().push(rel.from);
        }
        let mut anchored = BTreeSet::new();
        let mut pending = pattern
            .nodes
            .iter()
            .map(|node| node.slot)
            .filter(|slot| !full_scans.contains(slot) || incoming.contains(slot))
            .collect::<Vec<_>>();
        while let Some(slot) = pending.pop() {
            if anchored.insert(slot) {
                pending.extend(neighbors.get(&slot).into_iter().flatten().copied());
            }
        }
        let population = |slot| {
            pattern
                .nodes
                .iter()
                .filter(|n| n.slot == slot)
                .find_map(|n| n.label.as_ref())
                .and_then(|label| ir::NonEmptyString::new(label.clone()))
                .and_then(|label| config.stats.node_label_cardinality.get(&label).copied())
                .unwrap_or(config.storage.default_unknown_scan_rows.as_rows())
                .max(1)
        };
        let relationships = pattern
            .relationships
            .iter()
            .map(|rel| {
                // Execution reads each distinct type once.
                let edge_rows = if rel.types.is_empty() {
                    config.storage.default_unknown_scan_rows.as_rows()
                } else {
                    rel.types
                        .iter()
                        .collect::<BTreeSet<_>>()
                        .into_iter()
                        .map(|kind| {
                            config
                                .stats
                                .edge_label_cardinality
                                .get(
                                    &ir::NonEmptyString::new(kind.clone()).expect("validated type"),
                                )
                                .copied()
                                .unwrap_or(config.storage.default_unknown_scan_rows.as_rows())
                        })
                        .fold(0_u64, u64::saturating_add)
                };
                let directions = if rel.direction == Direction::Undirected {
                    2
                } else {
                    1
                };
                // Either endpoint's scan would reach every edge of the type,
                // so an unselective start reads the edges themselves instead.
                let scannable = !rel.types.is_empty()
                    && !anchored.contains(&rel.from)
                    && !incoming.contains(&rel.slot);
                PatternExpansion {
                    from: rel.from,
                    to: rel.to,
                    relationship: rel.slot,
                    forward_rows: edge_rows
                        .div_ceil(population(rel.from))
                        .saturating_mul(directions),
                    reverse_rows: edge_rows
                        .div_ceil(population(rel.to))
                        .saturating_mul(directions),
                    scan: scannable.then_some(RelationshipScan {
                        edges: edge_rows,
                        undirected: rel.direction == Direction::Undirected,
                    }),
                }
            })
            .collect();
        let mut order = GraphPatternOrder::new(pattern_sources, relationships, incoming.clone())?;
        // Probe extraction may eliminate candidates before final validation.
        // Only total constraints can cross that boundary: unbound parameters,
        // arithmetic, functions and dynamic property access retain their order.
        let totality = Totality {
            pattern,
            bindings: query.bindings(),
            params: Parameters::Bound(ctx),
        };
        let constraints_total = pattern
            .nodes
            .iter()
            .flat_map(|node| &node.properties)
            .chain(pattern.relationships.iter().flat_map(|rel| &rel.properties))
            .all(|(_, expression)| match expression {
                Expression::Slot(slot) => incoming.contains(slot),
                expression => totality.operand(expression),
            });
        let predicate_total = lookup_predicate
            .as_ref()
            .is_none_or(|expression| totality.predicate(expression));
        let mut lookups = Vec::new();
        if constraints_total && predicate_total {
            // Group repeated bindings once; do not rescan the whole pattern
            // for every node in a wide disconnected conjunction.
            let mut lookup_nodes = BTreeMap::<_, Vec<_>>::new();
            for node in &pattern.nodes {
                if !incoming.contains(&node.slot) {
                    lookup_nodes.entry(node.slot).or_default().push(node);
                }
            }
            for (slot, nodes) in lookup_nodes {
                let Some(label) = nodes.iter().find_map(|node| node.label.as_ref()) else {
                    continue;
                };
                let mut equalities = nodes
                    .iter()
                    .flat_map(|node| node.properties.iter().cloned())
                    .collect();
                let mut memberships = Vec::new();
                if let Some(predicate) = &lookup_predicate {
                    collect_equalities(predicate, slot, &mut equalities);
                    collect_memberships(predicate, slot, &mut memberships);
                }
                // The most selective indexed equality or membership, a unique
                // one first, keys the lookup regardless of written order.
                let (correlated, bound): (Vec<_>, Vec<_>) = equalities
                    .into_iter()
                    .map(|(property, expression)| (property, expression, LookupMatch::Value))
                    .chain(
                        memberships
                            .into_iter()
                            .map(|(property, list)| (property, list, LookupMatch::Member)),
                    )
                    .filter_map(|(property, expression, matches)| {
                        // Totality admitted a property only of a slot that
                        // holds a node, relationship or map, and IN over a
                        // slot only when that slot holds a list or null.
                        let (probe, probe_property) = match (expression, matches) {
                            (Expression::Slot(probe), _) => (probe, None),
                            (Expression::Property(value, key), LookupMatch::Value) => {
                                match *value {
                                    Expression::Slot(probe) => (probe, Some(key)),
                                    _ => return None,
                                }
                            }
                            _ => return None,
                        };
                        // A node or relationship of this pattern probes once
                        // the schedule has bound it.
                        if !incoming.contains(&probe)
                            && (probe == slot
                                || !pattern
                                    .nodes
                                    .iter()
                                    .map(|node| node.slot)
                                    .chain(pattern.relationships.iter().map(|rel| rel.slot))
                                    .any(|bound| bound == probe))
                        {
                            return None;
                        }
                        let key = catalog::ScopedPropertyKey::try_new(label.clone(), property)?;
                        let index = ctx.indexes.node_eq.get(&key)?.clone();
                        // A unique index holds at most one node per value.
                        // Without statistics a probe list is taken to hold
                        // ten members.
                        let estimated_rows =
                            if index.uniqueness == catalog::IndexUniqueness::Unique {
                                1
                            } else {
                                config
                                    .storage
                                    .equality_index_rows(
                                        config.stats.node_eq_cardinality.get(&key).copied(),
                                    )
                                    .as_rows()
                            }
                            .saturating_mul(match matches {
                                LookupMatch::Value => 1,
                                LookupMatch::Member => 10,
                            });
                        Some(PatternLookup {
                            slot,
                            probe,
                            probe_property,
                            matches,
                            index,
                            key,
                            estimated_rows,
                        })
                    })
                    .partition(|lookup| incoming.contains(&lookup.probe));
                // The cheapest lookup keyed on an earlier clause always applies.
                // The cheapest keyed on another binding of this pattern is kept
                // as well when it is cheaper; the schedule uses it once that
                // binding is known.
                let correlated = correlated
                    .into_iter()
                    .min_by_key(|lookup| lookup.estimated_rows);
                let bound = bound
                    .into_iter()
                    .min_by_key(|lookup| lookup.estimated_rows)
                    .filter(|bound| {
                        correlated.as_ref().is_none_or(|correlated| {
                            bound.estimated_rows < correlated.estimated_rows
                        })
                    });
                lookups.extend(correlated);
                lookups.extend(bound);
            }
        }
        order = order.with_lookups(lookups)?;
        // Equality is the complete predicate here: pushing a key evaluation
        // through an earlier short-circuiting expression could expose an error.
        if pattern.relationships.is_empty()
            && pattern.paths.is_empty()
            && pattern.nodes.len() == 2
            && constraints_total
            && let Some(Expression::Binary(Binary::Equal, left, right)) = predicate.as_deref()
            && let (Expression::Property(left, left_key), Expression::Property(right, right_key)) =
                (left.as_ref(), right.as_ref())
            && let (Expression::Slot(left), Expression::Slot(right)) =
                (left.as_ref(), right.as_ref())
            && left != right
            && [left, right]
                .iter()
                .all(|slot| pattern.nodes.iter().any(|n| n.slot == **slot))
        {
            order = order.with_equality(PatternEquality {
                left: *left,
                left_key: left_key.clone(),
                right: *right,
                right_key: right_key.clone(),
            })?;
        }
        pattern_roots.push((operator_index, roots.len()));
        roots.push(logical::LogicalExpr::GraphPattern(order));
    }
    let pipeline_index = roots.len();
    roots.push(logical::LogicalExpr::Rows(std::sync::Arc::clone(query)));
    let optimizer = rules::SeedRuleSet::shared_optimizer();
    let result = optimizer
        .optimize_many(
            ir::AtLeast::try_from_vec(roots.clone()).expect("nonempty roots"),
            &config,
        )
        .map_err(|e| planning_error(e.to_string()))?;
    let mut metrics = result.metrics().clone();
    let mut sources = BTreeMap::new();
    for (operator, slot, indices) in nodes {
        let selected = indices
            .iter()
            .filter_map(|index| {
                result
                    .roots()
                    .get(*index)
                    .and_then(|group| result.best_alternative(*group).ok())
                    .map(|alternative| (*index, alternative.clone()))
            })
            .min_by(|(_, a), (_, b)| {
                crate::optimizer::ordering::compare_alternatives((a, a.cost), (b, b.cost))
            });
        let (index, alternative) = match selected {
            Some(selected) => selected,
            None if metrics.guardrail_hit => {
                let index = indices[0];
                let rule = rules::AccessPathImplementationRule::default();
                let optimizer::RuleResult::Applied(optimizer::RuleEffect::Physical(alternatives)) =
                    rule.apply(optimizer::RuleInput {
                        expr: &roots[index],
                        planner_limits: &config.planner_limits,
                        stats: &config.stats,
                        storage: &config.storage,
                        indexes: &config.indexes,
                    })
                else {
                    return Err(planning_error("fallback access implementation unavailable"));
                };
                (
                    index,
                    alternatives
                        .iter()
                        .next()
                        .expect("physical effect is nonempty")
                        .clone(),
                )
            }
            None => return Err(planning_error("no executable access alternative")),
        };
        let root = &roots[index];
        let logical::LogicalExpr::AccessPath(logical::AccessPath::Node(_)) = root else {
            return Err(planning_error("node access root changed kind"));
        };
        let estimated_rows = source_rows(root, &config);
        let substring = substring_conjuncts
            .get(&(operator, slot))
            .and_then(|conjuncts| substring_source(root, conjuncts, &config));
        let (root, alternative) = match &substring {
            Some((root, alternative)) => (root, alternative.clone()),
            None => (root, alternative),
        };
        let access = exec::ExecutablePlan::from_selected_executable_alternative(
            ir::PlanKind::Read,
            ir::ReturnPlan::None,
            trace::PlanningTrace::default(),
            result.metrics().clone(),
            root,
            &alternative,
            &ctx.storage,
        )
        .map_err(|e| planning_error(e.to_string()))?;
        sources.insert(
            (operator, slot),
            PlannedNode {
                slot,
                access: Arc::new(access),
                estimated_rows: usize::try_from(estimated_rows).unwrap_or(usize::MAX),
            },
        );
    }
    let mut schedules = BTreeMap::new();
    // optimize_many also measures exploration roots that are not selected for
    // execution (for example an all-scan alternative to an equality lookup).
    // Each selected graph schedule already includes its chosen access costs.
    metrics.selected_cost = crate::cost::CostVector::ZERO;
    for (operator, index) in pattern_roots {
        let chosen = result
            .roots()
            .get(index)
            .and_then(|group| result.best_alternative(*group).ok());
        let order = match chosen.map(|a| &a.expr) {
            Some(crate::physical::PhysicalExpr::GraphPattern(order)) => order,
            None if metrics.guardrail_hit => {
                let logical::LogicalExpr::GraphPattern(order) = &roots[index] else {
                    unreachable!("pattern root retains its kind");
                };
                order
            }
            _ => return Err(planning_error("no physical graph pattern order")),
        };
        let schedule = order.schedule(&ctx.storage);
        metrics.selected_cost = metrics.selected_cost.serial(schedule.cost);
        schedules.insert(operator, schedule);
    }
    let selected = result
        .roots()
        .get(pipeline_index)
        .and_then(|group| result.best_alternative(*group).ok());
    let pipeline = match selected.map(|alternative| &alternative.expr) {
        Some(crate::physical::PhysicalExpr::Rows(pipeline)) => pipeline.clone(),
        None if metrics.guardrail_hit => {
            RowPipeline::new(std::sync::Arc::clone(query), RowExecution::Batched)
        }
        _ => return Err(planning_error("no physical row pipeline")),
    };
    metrics.selected_cost = metrics.selected_cost.serial(pipeline.cost(&ctx.storage));
    Ok((sources, schedules, pipeline, metrics))
}

/// The node, property and direction that order the rows of a projection
/// with a LIMIT and a single ORDER BY key that directly follows the first
/// MATCH and only passes variables, literals and parameters along: a window
/// stops before later rows, where reading another stored property could fail.
pub(super) fn sort_key(query: &Query) -> Option<(Slot, String, bool)> {
    let [Operator::Match { .. }, Operator::Project {
        items,
        distinct: false,
        ordering,
        predicate: None,
        limit: Some(_),
        ..
    }, ..] = query.operators()
    else {
        return None;
    };
    if !items.iter().all(|item| {
        matches!(
            item.expression,
            Expression::Slot(_) | Expression::Literal(_) | Expression::Parameter(_)
        )
    }) {
        return None;
    }
    let [order] = ordering.as_slice() else {
        return None;
    };
    let Expression::Property(value, key) = &order.expression else {
        return None;
    };
    let Expression::Slot(slot) = value.as_ref() else {
        return None;
    };
    // A projected variable orders by the input it passes along.
    let slot = match items.iter().find(|item| item.slot == *slot) {
        Some(item) => match item.expression {
            Expression::Slot(input) => input,
            _ => return None,
        },
        None => *slot,
    };
    Some((slot, key.clone(), order.descending))
}

/// The predicate an index source of the MATCH at `index` may use: its own
/// WHERE conjoined with the WHERE of directly following filters and
/// pass-through WITH clauses, rewritten over the MATCH's slots.
///
/// Those later predicates drop every row they reject, so a source may skip
/// such rows as well, provided nothing in between could fail on them: each
/// projected item must be a total operand, and a later WHERE that can fail,
/// ordering, SKIP, LIMIT, DISTINCT and aggregation stop the walk. A later
/// MATCH whose constraints and WHERE cannot fail contributes the conditions
/// it places on values bound before it, such as `(a {uid: 5})` for a bound
/// `a`. An OPTIONAL MATCH keeps rows its predicate rejects, so only its own
/// predicate applies. The caller still requires the result, including the
/// MATCH's own WHERE, to be total before extracting any lookup.
///
/// Substitution copies the value each named slot is bound to. Each copied
/// node is charged to `budget`, shared by every walk of one plan, counting
/// owned text as the nodes its bytes would fill. A substitution stops before
/// any copy that would exceed the budget and fails like any other: it ends
/// the walk or drops that filter.
fn index_predicate(
    query: &Query,
    index: usize,
    pattern: &Pattern,
    ctx: &context::PlannerContext,
    budget: &mut usize,
) -> Option<Expression> {
    let Operator::Match {
        optional,
        predicate,
        ..
    } = &query.operators()[index]
    else {
        unreachable!("index predicates belong to a MATCH");
    };
    let totality = Totality {
        pattern,
        bindings: query.bindings(),
        params: Parameters::Bound(ctx),
    };
    let mut conjuncts = predicate
        .iter()
        .map(|predicate| predicate.expression().clone())
        .collect::<Vec<_>>();
    // Each visible slot bound to its value over the MATCH output, with the
    // nodes a copy of that value costs.
    let mut bindings = query.contracts()[index]
        .output()
        .slots()
        .into_iter()
        .map(|slot| (slot, (Expression::Slot(slot), 1)))
        .collect::<BTreeMap<_, _>>();
    // An item naming a slot m times is m copies of its binding, so clause
    // after clause the copies could grow with the square of the query. Every
    // node is charged to the plan's budget before it is copied, which also
    // bounds many items, filters or MATCHes that each copy a large binding.
    let remaining = budget;
    let mut substitute = |expression: &Expression,
                          bindings: &BTreeMap<Slot, (Expression, usize)>| {
        let budget = *remaining;
        let value = expression
            .rewrite(&mut |value| {
                // A slot copies its binding; any other node copies itself and
                // the text it owns.
                let (nodes, bytes) = match value {
                    Expression::Slot(slot) => {
                        (bindings.get(slot).map_or(0, |(_, nodes)| *nodes), 0)
                    }
                    Expression::Literal(literal) => {
                        (1, literal.allocated_bytes() - size_of::<Value>())
                    }
                    Expression::Parameter(text)
                    | Expression::Property(_, text)
                    | Expression::HasLabel(_, text) => (1, text.len()),
                    Expression::Map(entries) => (1, entries.iter().map(|(key, _)| key.len()).sum()),
                    Expression::Index(..)
                    | Expression::Slice { .. }
                    | Expression::Unary(..)
                    | Expression::Binary(..)
                    | Expression::Connective(..)
                    | Expression::Function(..)
                    | Expression::Aggregate { .. }
                    | Expression::List(_)
                    | Expression::Case { .. }
                    | Expression::SimpleCase(_) => (1, 0),
                };
                *remaining = remaining
                    .checked_sub(nodes + bytes.div_ceil(size_of::<Expression>()))
                    .ok_or_else(|| planning_error("substitution exceeds the expression budget"))?;
                match value {
                    Expression::Slot(slot) => bindings
                        .get(slot)
                        .map(|(bound, _)| Some(bound.clone()))
                        .ok_or_else(|| planning_error("unbound slot")),
                    Expression::HasLabel(slot, label) => match bindings.get(slot) {
                        Some((Expression::Slot(source), _)) => {
                            Ok(Some(Expression::HasLabel(*source, label.clone())))
                        }
                        _ => Err(planning_error("label test of a derived value")),
                    },
                    _ => Ok(None),
                }
            })
            .ok()
            // A substituted value nests the values its slots are bound to, so
            // clause after clause it could deepen without bound. Checking the
            // shape iteratively keeps every binding, and so every copy and walk
            // of one, within the depth limit; a deeper value ends the walk.
            .filter(|value| value.validate_shape().is_ok())?;
        // The nodes charged for this value are what a copy of it will cost.
        Some((value, budget - *remaining))
    };
    for operator in query.operators()[index + 1..]
        .iter()
        .take_while(|_| !optional)
    {
        let next = match operator {
            Operator::Filter(predicate) => substitute(predicate.expression(), &bindings),
            Operator::Project {
                items,
                distinct: false,
                ordering,
                predicate,
                skip: None,
                limit: None,
            } if ordering.is_empty() => {
                let Some(projected) = items
                    .iter()
                    .map(|item| {
                        let (value, nodes) = substitute(&item.expression, &bindings)?;
                        (totality.operand(&value) || totality.predicate(&value))
                            .then_some((item.slot, (value, nodes)))
                    })
                    .collect::<Option<BTreeMap<_, _>>>()
                else {
                    break;
                };
                bindings = projected;
                let Some(predicate) = predicate else {
                    continue;
                };
                substitute(predicate.expression(), &bindings)
            }
            Operator::Match {
                pattern: later,
                optional: false,
                predicate: later_predicate,
            } => {
                // A later MATCH drops each row whose bound nodes fail its
                // constraints, as a WHERE would, unless a constraint can fail
                // or a variable it names again may not hold a node or
                // relationship.
                let later_totality = Totality {
                    pattern: later,
                    bindings: query.bindings(),
                    params: Parameters::Bound(ctx),
                };
                let value_type = |slot: Slot| &query.bindings()[slot.0 as usize].value_type;
                if !later.nodes.iter().all(|node| {
                    !bindings.contains_key(&node.slot)
                        || matches!(
                            value_type(node.slot),
                            super::ValueType::Node | super::ValueType::Null
                        )
                }) || !later.relationships.iter().all(|rel| {
                    !bindings.contains_key(&rel.slot)
                        || matches!(
                            value_type(rel.slot),
                            super::ValueType::Relationship | super::ValueType::Null
                        )
                }) || !later
                    .nodes
                    .iter()
                    .flat_map(|node| &node.properties)
                    .chain(later.relationships.iter().flat_map(|rel| &rel.properties))
                    .all(|(_, value)| later_totality.operand(value))
                    || !later_predicate
                        .as_ref()
                        .is_none_or(|predicate| later_totality.predicate(predicate.expression()))
                {
                    break;
                }
                let mut filters = Vec::new();
                for node in later
                    .nodes
                    .iter()
                    .filter(|node| bindings.contains_key(&node.slot))
                {
                    filters.extend(
                        node.label
                            .iter()
                            .map(|label| Expression::HasLabel(node.slot, label.clone())),
                    );
                    filters.extend(node.properties.iter().map(|(key, value)| {
                        Expression::Binary(
                            Binary::Equal,
                            Box::new(Expression::Property(
                                Box::new(Expression::Slot(node.slot)),
                                key.clone(),
                            )),
                            Box::new(value.clone()),
                        )
                    }));
                }
                if let Some(predicate) = later_predicate {
                    let mut pending = vec![predicate.expression()];
                    while let Some(expression) = pending.pop() {
                        match expression {
                            Expression::Connective(Connective::And, operands) => {
                                pending.extend(operands);
                            }
                            conjunct => filters.push(conjunct.clone()),
                        }
                    }
                }
                // Only conditions on values bound before the MATCH apply to
                // this source; the MATCH's new variables stop later filters.
                conjuncts.extend(
                    filters
                        .iter()
                        .filter_map(|filter| substitute(filter, &bindings))
                        .map(|(filter, _)| filter)
                        .filter(|filter| totality.predicate(filter)),
                );
                continue;
            }
            _ => break,
        };
        // A later WHERE that can fail may raise an error on a row the source
        // would skip, so neither it nor anything after it can select an index.
        let Some((next, _)) = next.filter(|(next, _)| totality.predicate(next)) else {
            break;
        };
        conjuncts.push(next);
    }
    // One conjunct is the predicate itself; more form one flat conjunction.
    if conjuncts.len() > 1 {
        return ir::AtLeast::try_from_vec(conjuncts)
            .map(|operands| Expression::Connective(Connective::And, operands));
    }
    conjuncts.pop()
}

/// What a totality proof knows about query parameters.
#[derive(Clone, Copy)]
pub(super) enum Parameters<'a> {
    /// Planning-time values: the bound parameters and the statement clock. An
    /// unbound parameter could fail on any row.
    Bound(&'a context::PlannerContext),
    /// Execution rejects a missing parameter before reading any row, but the
    /// values, and so an `IN $list` operand's type, are unknown.
    Validated,
}

/// What a totality proof over one MATCH knows: its pattern, the query's
/// binding types and its parameters.
#[derive(Clone, Copy)]
pub(super) struct Totality<'a> {
    pub(super) pattern: &'a Pattern,
    pub(super) bindings: &'a [super::Binding],
    pub(super) params: Parameters<'a>,
}

impl Totality<'_> {
    /// Whether `slot` holds a node, relationship or map, or null: property
    /// access on those cannot fail, except on a stored binary value, which a
    /// read rejects (`stored_value_type`). Totality does not model stored
    /// types, so an index source (equality, range, ID or substring) may skip
    /// a row whose binary value a scan would read and fail on.
    fn has_properties(self, slot: Slot) -> bool {
        self.pattern.nodes.iter().any(|node| node.slot == slot)
            || self
                .pattern
                .relationships
                .iter()
                .any(|rel| rel.slot == slot)
            || matches!(
                self.bindings[slot.0 as usize].value_type,
                super::ValueType::Node
                    | super::ValueType::Relationship
                    | super::ValueType::Map
                    | super::ValueType::Null
            )
    }

    /// An operand that evaluates without failing: a literal, a slot, a bound
    /// parameter, a property of a slot that holds properties, the statement
    /// clock, a planning-time value [`bound_value`] reads, such as
    /// `datetime()` of bound text or integer arithmetic over the clock, or a
    /// list or map built from such operands.
    pub(super) fn operand(self, operand: &Expression) -> bool {
        match operand {
            Expression::Literal(_) | Expression::Slot(_) => true,
            Expression::List(items) => items.iter().all(|item| self.operand(item)),
            Expression::Map(entries) => entries.iter().all(|(_, value)| self.operand(value)),
            Expression::Parameter(name) => match self.params {
                Parameters::Bound(ctx) => {
                    let name = ir::NonEmptyString::new(name.clone()).expect("validated parameter");
                    ctx.params.values.contains_key(&name)
                        || ctx.params.query_values.contains_key(&name)
                }
                Parameters::Validated => true,
            },
            Expression::Property(value, _) => {
                matches!(value.as_ref(), Expression::Slot(slot) if self.has_properties(*slot))
                    || matches!(self.params, Parameters::Bound(ctx)
                        if bound_value(operand, ctx).is_some())
            }
            Expression::Index(..) => {
                matches!(self.params, Parameters::Bound(ctx)
                    if bound_value(operand, ctx).is_some())
            }
            Expression::Function(Function::DateTime | Function::Timestamp, arguments)
                if arguments.is_empty() =>
            {
                true
            }
            // Bound text, an epochMillis map or integer arithmetic over
            // planning-time values, such as `timestamp() - $window`, cannot
            // fail when it evaluates before any row is read.
            Expression::Function(Function::DateTime, _)
            | Expression::Binary(
                Binary::Add | Binary::Subtract | Binary::Multiply | Binary::Divide | Binary::Modulo,
                ..,
            )
            | Expression::Unary(Unary::Negate, _) => {
                matches!(self.params, Parameters::Bound(ctx)
                    if bound_value(operand, ctx).is_some())
            }
            // id() of a node, relationship or null cannot fail.
            Expression::Function(Function::Id, arguments) => matches!(
                arguments.as_slice(),
                [Expression::Slot(slot)] if self.pattern.nodes.iter().any(|node| node.slot == *slot)
                    || self.pattern.relationships.iter().any(|rel| rel.slot == *slot)
                    || matches!(
                        self.bindings[slot.0 as usize].value_type,
                        super::ValueType::Node
                            | super::ValueType::Relationship
                            | super::ValueType::Null
                    )
            ),
            _ => false,
        }
    }

    // Extracting an index equality from AND may otherwise suppress an
    // observable error in another conjunct. In particular NULL AND an error
    // still evaluates that error; treating NULL as an early false result would
    // be incorrect. A total predicate is a boolean combination of comparisons,
    // string predicates, label and null tests, and IN over total operands:
    // these return null for mismatched types instead of failing. Keep
    // potentially failing arithmetic, functions, and dynamic access above a scan.
    pub(super) fn predicate(self, expression: &Expression) -> bool {
        match expression {
            Expression::Literal(Value::Boolean(_) | Value::Null) => true,
            // A condition must be boolean or null; other values fail its truth.
            Expression::Slot(slot) => matches!(
                self.bindings[slot.0 as usize].value_type,
                super::ValueType::Boolean | super::ValueType::Null
            ),
            Expression::Parameter(_) | Expression::Property(..) | Expression::Index(..) => {
                matches!(self.params, Parameters::Bound(ctx)
                if matches!(
                    bound_value(expression, ctx).as_deref(),
                    Some(
                        helix_ast::value::PropertyValue::Bool(_)
                            | helix_ast::value::PropertyValue::Null
                    )
                ))
            }
            Expression::Connective(_, operands) => {
                operands.iter().all(|operand| self.predicate(operand))
            }
            Expression::Unary(Unary::Not, negated) => self.predicate(negated),
            Expression::Unary(Unary::IsNull | Unary::IsNotNull, value) => self.operand(value),
            Expression::HasLabel(slot, _) => {
                self.pattern.nodes.iter().any(|node| node.slot == *slot)
                    || matches!(
                        self.bindings[slot.0 as usize].value_type,
                        super::ValueType::Node | super::ValueType::Null
                    )
            }
            // IN fails only for a right operand that is neither a list nor
            // null; comparing a value with list members cannot fail.
            Expression::Binary(Binary::In, value, list) => {
                self.operand(value)
                    && match list.as_ref() {
                        Expression::Literal(Value::List(_) | Value::Null) => true,
                        Expression::Slot(slot) => matches!(
                            self.bindings[slot.0 as usize].value_type,
                            super::ValueType::List | super::ValueType::Null
                        ),
                        Expression::List(items) => items.iter().all(|item| match item {
                            Expression::Literal(_) | Expression::Parameter(_) => self.operand(item),
                            item => matches!(self.params, Parameters::Bound(ctx)
                                if bound_value(item, ctx).is_some()),
                        }),
                        list @ (Expression::Parameter(_)
                        | Expression::Property(..)
                        | Expression::Index(..)) => {
                            matches!(self.params, Parameters::Bound(ctx)
                            if matches!(
                                bound_value(list, ctx).as_deref(),
                                Some(
                                    helix_ast::value::PropertyValue::Array(_)
                                        | helix_ast::value::PropertyValue::Null
                                )
                            ))
                        }
                        _ => false,
                    }
            }
            Expression::Binary(
                Binary::Equal
                | Binary::NotEqual
                | Binary::Less
                | Binary::LessEqual
                | Binary::Greater
                | Binary::GreaterEqual
                | Binary::StartsWith
                | Binary::EndsWith
                | Binary::Contains,
                left,
                right,
            ) => self.operand(left) && self.operand(right),
            // `=~` is null for a null or non-string operand and fails only for
            // an invalid string pattern, so a pattern known to compile, from
            // a literal or a bound parameter, cannot fail.
            Expression::Binary(Binary::RegexMatch, value, pattern) => {
                let compiles = |text: &str| {
                    helix_grep::Matcher::compile_full_match(helix_grep::Pattern {
                        kind: helix_grep::PatternKind::Regex,
                        text,
                        case_insensitive: false,
                    })
                    .is_ok()
                };
                self.operand(value)
                    && self.operand(pattern)
                    && match pattern.as_ref() {
                        Expression::Literal(Value::String(text)) => compiles(text),
                        Expression::Literal(_) => true,
                        pattern => matches!(self.params, Parameters::Bound(params)
                        if bound_value(pattern, params).is_some_and(|value| match value.as_ref() {
                            helix_ast::value::PropertyValue::String(text) => compiles(text),
                            _ => true,
                        })),
                    }
            }
            _ => false,
        }
    }
}

/// The node IDs an `id(slot)` conjunct admits, by what decides how many it
/// can list.
enum AdmittedIds {
    /// One value, or a list whose items the statement writes: at most as many
    /// IDs as the statement text holds.
    Written(BTreeSet<u64>),
    /// A parameter holding a list: as many IDs as the request binds.
    Parameter(BTreeSet<u64>),
}

/// Node IDs that a conjunct `id(slot) = v` or `id(slot) IN list` of
/// `expression` admits, from integer literals and bound integer parameters:
/// `list` is a literal list, a list of literals and parameters
/// ([`AdmittedIds::Written`]), or a bound parameter holding a list
/// ([`AdmittedIds::Parameter`]). Null and negative values admit nothing;
/// other values are not handled. A conjunction admits the intersection of
/// its ID conjuncts.
fn conjunct_ids(
    expression: &Expression,
    slot: Slot,
    ctx: &context::PlannerContext,
) -> Option<AdmittedIds> {
    use helix_ast::value::PropertyValue as P;
    let is_id = |expression: &Expression| {
        matches!(expression, Expression::Function(Function::Id, arguments)
            if matches!(arguments.as_slice(), [Expression::Slot(target)] if *target == slot))
    };
    // `Some(None)` is a value that admits no ID.
    let id = |value: &Value| match value {
        Value::Integer(id) => Some(u64::try_from(*id).ok()),
        Value::Null => Some(None),
        _ => None,
    };
    let bound_id = |value: &P| match value {
        P::I64(id) => Some(u64::try_from(*id).ok()),
        P::Null => Some(None),
        _ => None,
    };
    let value_id = |expression: &Expression| match expression {
        Expression::Literal(value) => id(value),
        expression => bound_id(bound_value(expression, ctx)?.as_ref()),
    };
    let ids = |ids: Option<Vec<Option<u64>>>| {
        ids.map(|ids| ids.into_iter().flatten().collect::<BTreeSet<_>>())
    };
    match expression {
        // A conjunction admits only the IDs every ID conjunct admits, so a
        // wide list beside a narrow one reads no more than the narrow one
        // lists. The statement bounds the intersection once one of its lists
        // is written; the WHERE still re-checks every conjunct.
        Expression::Connective(Connective::And, operands) => operands
            .iter()
            .filter_map(|operand| conjunct_ids(operand, slot, ctx))
            .reduce(|left, right| match (left, right) {
                (AdmittedIds::Parameter(left), AdmittedIds::Parameter(right)) => {
                    AdmittedIds::Parameter(&left & &right)
                }
                (
                    AdmittedIds::Written(left) | AdmittedIds::Parameter(left),
                    AdmittedIds::Written(right) | AdmittedIds::Parameter(right),
                ) => AdmittedIds::Written(&left & &right),
            }),
        Expression::Binary(Binary::Equal, a, b) => [(a, b), (b, a)]
            .into_iter()
            .filter(|(target, _)| is_id(target))
            .find_map(|(_, value)| ids(value_id(value).map(|id| vec![id])))
            .map(AdmittedIds::Written),
        Expression::Binary(Binary::In, value, list) if is_id(value) => match list.as_ref() {
            Expression::Literal(Value::List(values)) => {
                ids(values.iter().map(id).collect()).map(AdmittedIds::Written)
            }
            Expression::Literal(Value::Null) => Some(AdmittedIds::Written(BTreeSet::new())),
            Expression::List(items) => {
                ids(items.iter().map(value_id).collect()).map(AdmittedIds::Written)
            }
            list => match bound_value(list, ctx)?.as_ref() {
                P::Array(values) => ids(values.iter().map(bound_id).collect()),
                P::I64Array(values) => ids(Some(
                    values.iter().map(|id| u64::try_from(*id).ok()).collect(),
                )),
                P::Null => Some(BTreeSet::new()),
                _ => None,
            }
            .map(AdmittedIds::Parameter),
        },
        _ => None,
    }
}

/// A label that a conjunct of `expression` requires `slot` to carry.
fn conjunct_label(expression: &Expression, slot: Slot) -> Option<&String> {
    match expression {
        Expression::Connective(Connective::And, operands) => operands
            .iter()
            .find_map(|operand| conjunct_label(operand, slot)),
        Expression::HasLabel(target, label) if *target == slot => Some(label),
        _ => None,
    }
}

fn collect_equalities(expression: &Expression, slot: Slot, out: &mut Vec<(String, Expression)>) {
    match expression {
        Expression::Connective(Connective::And, operands) => {
            for operand in operands {
                collect_equalities(operand, slot, out);
            }
        }
        Expression::Binary(Binary::Equal, a, b) => {
            for (a, b) in [(a, b), (b, a)] {
                let Expression::Property(value, key) = a.as_ref() else {
                    continue;
                };
                if value.as_ref() == &Expression::Slot(slot) {
                    out.push((key.clone(), b.as_ref().clone()));
                }
            }
        }
        _ => {}
    }
}

/// Native predicates implied by the substring conjuncts on properties of
/// `slot` of a total predicate: `CONTAINS`, `STARTS WITH` and `ENDS WITH`
/// with a text literal or bound parameter, and `=~` with a pattern that
/// compiles both for a full match and for search. A full match is a match
/// somewhere, so the unanchored `matches` accepts every value `=~` does; the
/// WHERE re-checks the anchoring.
///
/// A disjunction whose every branch implies some of them implies the
/// disjunction of what each branch implies: a row the WHERE keeps makes one
/// branch true, and with it that branch's predicates.
fn collect_substrings(
    expression: &Expression,
    slot: Slot,
    ctx: &context::PlannerContext,
    out: &mut Vec<helix_ast::expr::Predicate>,
) {
    let (op, value, needle) = match expression {
        Expression::Connective(Connective::And, operands) => {
            for operand in operands {
                collect_substrings(operand, slot, ctx, out);
            }
            return;
        }
        Expression::Connective(Connective::Or, operands) => {
            let branches = operands
                .iter()
                .map(|operand| {
                    let mut implied = Vec::new();
                    collect_substrings(operand, slot, ctx, &mut implied);
                    match implied.len() {
                        0 => None,
                        1 => implied.pop(),
                        _ => Some(helix_ast::expr::Predicate::and(implied)),
                    }
                })
                .collect::<Option<Vec<_>>>()
                .filter(|branches| !branches.is_empty());
            out.extend(branches.map(helix_ast::expr::Predicate::or));
            return;
        }
        Expression::Binary(
            op @ (Binary::StartsWith | Binary::EndsWith | Binary::Contains | Binary::RegexMatch),
            value,
            needle,
        ) => (op, value, needle),
        _ => return,
    };
    let Expression::Property(target, property) = value.as_ref() else {
        return;
    };
    if target.as_ref() != &Expression::Slot(slot) {
        return;
    }
    let text = match needle.as_ref() {
        Expression::Literal(Value::String(text)) => text.clone(),
        needle => match bound_value(needle, ctx).as_deref() {
            Some(helix_ast::value::PropertyValue::String(text)) => text.clone(),
            _ => return,
        },
    };
    out.push(match op {
        Binary::StartsWith => helix_ast::expr::Predicate::starts_with(property.clone(), text),
        Binary::EndsWith => helix_ast::expr::Predicate::ends_with(property.clone(), text),
        Binary::Contains => helix_ast::expr::Predicate::contains(property.clone(), text),
        _ => {
            let pattern = helix_grep::Pattern {
                kind: helix_grep::PatternKind::Regex,
                text: &text,
                case_insensitive: false,
            };
            if helix_grep::Matcher::compile_full_match(pattern).is_err()
                || helix_grep::Matcher::compile(pattern).is_err()
            {
                return;
            }
            helix_ast::expr::Predicate::matches(
                property.clone(),
                helix_ast::grep::GrepPattern::regex(text),
            )
        }
    });
}

/// `root`, a node source, wrapped in the substring filter of `conjuncts`
/// and implemented, or `None` when no conjunct reads a substring index of
/// its label or the source cannot scope one.
fn substring_source(
    root: &logical::LogicalExpr,
    conjuncts: &[helix_ast::expr::Predicate],
    config: &optimizer::OptimizerConfig,
) -> Option<(logical::LogicalExpr, crate::physical::PhysicalAlternative)> {
    use optimizer::OptimizerRule;
    let logical::LogicalExpr::AccessPath(logical::AccessPath::Node(path)) = root else {
        return None;
    };
    let residual = match conjuncts {
        [one] => ir::PredicatePlan::new(one.clone()),
        many => ir::PredicatePlan::new(helix_ast::expr::Predicate::and(many.to_vec())),
    }
    .ok()?;
    let filter = ir::SubstringFilterPlan::derive(path.source().clone(), residual, &config.indexes)?;
    let root =
        logical::LogicalExpr::AccessPath(logical::AccessPath::Node(logical::NodeAccessPath::new(
            ir::NodeAccessSourcePlan::new(ir::NodeAccessPlan::SubstringFilter(filter))?,
        )));
    let optimizer::RuleResult::Applied(optimizer::RuleEffect::Physical(alternatives)) =
        rules::AccessPathImplementationRule::default().apply(optimizer::RuleInput {
            expr: &root,
            planner_limits: &config.planner_limits,
            stats: &config.stats,
            storage: &config.storage,
            indexes: &config.indexes,
        })
    else {
        return None;
    };
    let alternative = alternatives.iter().next()?.clone();
    Some((root, alternative))
}

/// Range bounds on properties of `slot` from the conjuncts of a total
/// predicate, intersected per property. A parameter, the statement clock or
/// an operand built from them resolves to its planning-time value
/// ([`bound_value`]), so `n.at > datetime({epochMillis: timestamp() - $w})`
/// bounds `at` below; unorderable, NaN and oversized bounds are skipped,
/// so a scan never fails where the comparison would yield null.
fn collect_ranges(
    expression: &Expression,
    slot: Slot,
    ctx: &context::PlannerContext,
    out: &mut Vec<(String, ir::IndexRange)>,
) {
    let (op, a, b) = match expression {
        Expression::Connective(Connective::And, operands) => {
            for operand in operands {
                collect_ranges(operand, slot, ctx, out);
            }
            return;
        }
        Expression::Binary(
            op @ (Binary::Less | Binary::LessEqual | Binary::Greater | Binary::GreaterEqual),
            a,
            b,
        ) => (*op, a, b),
        _ => return,
    };
    let greater = matches!(op, Binary::Greater | Binary::GreaterEqual);
    // `n.p > v` bounds p below; `v > n.p` bounds it above.
    for (property, value, lower) in [(a, b, greater), (b, a, !greater)] {
        let Expression::Property(target, key) = property.as_ref() else {
            continue;
        };
        if target.as_ref() != &Expression::Slot(slot) {
            continue;
        }
        let value = match value.as_ref() {
            Expression::Literal(value) => literal(value.clone()),
            value => bound_value(value, ctx).map(Cow::into_owned),
        };
        // Escaping can double a string's encoded key.
        let Some(value) = value
            .filter(|value| {
                !matches!(value, helix_ast::value::PropertyValue::String(text)
                    if text.len() > ir::MAX_INDEXED_EQUALITY_BYTES / 2)
            })
            .and_then(ir::RangeIndexValue::literal)
        else {
            continue;
        };
        let bound = match op {
            Binary::LessEqual | Binary::GreaterEqual => ir::IndexBound::Inclusive(value),
            _ => ir::IndexBound::Exclusive(value),
        };
        let range = if lower {
            ir::IndexRange::Lower { lower: bound }
        } else {
            ir::IndexRange::Upper { upper: bound }
        };
        match out.iter_mut().find(|(existing, _)| existing == key) {
            // Bounds that cannot be combined keep the earlier, wider range.
            Some((_, existing)) => {
                if let Some(both) = existing.intersect(&range) {
                    *existing = both;
                }
            }
            None => out.push((key.clone(), range)),
        }
    }
}

fn collect_memberships(expression: &Expression, slot: Slot, out: &mut Vec<(String, Expression)>) {
    match expression {
        Expression::Connective(Connective::And, operands) => {
            for operand in operands {
                collect_memberships(operand, slot, out);
            }
        }
        Expression::Binary(Binary::In, value, list) => {
            let Expression::Property(value, key) = value.as_ref() else {
                return;
            };
            if value.as_ref() == &Expression::Slot(slot) {
                out.push((key.clone(), list.as_ref().clone()));
            }
        }
        // `n.p = a OR n.p = b` has the three-valued result of `n.p IN [a, b]`.
        Expression::Connective(Connective::Or, _) => {
            let mut key = None;
            let mut members = Vec::new();
            if equality_disjuncts(expression, slot, &mut key, &mut members)
                && let Some(key) = key
            {
                out.push((key, Expression::List(members)));
            }
        }
        _ => {}
    }
}

/// Whether `expression` is a disjunction of equalities between one property of
/// `slot` and literals or parameters; collects that property and the members.
fn equality_disjuncts(
    expression: &Expression,
    slot: Slot,
    key: &mut Option<String>,
    members: &mut Vec<Expression>,
) -> bool {
    match expression {
        Expression::Connective(Connective::Or, operands) => operands
            .iter()
            .all(|operand| equality_disjuncts(operand, slot, key, members)),
        Expression::Binary(Binary::Equal, a, b) => {
            [(a, b), (b, a)].into_iter().any(|(property, member)| {
                let Expression::Property(value, name) = property.as_ref() else {
                    return false;
                };
                if value.as_ref() != &Expression::Slot(slot)
                    || !matches!(
                        member.as_ref(),
                        Expression::Literal(_)
                            | Expression::Parameter(_)
                            | Expression::Property(..)
                            | Expression::Index(..)
                    )
                    || key.as_ref().is_some_and(|key| key != name)
                {
                    return false;
                }
                *key = Some(name.clone());
                members.push(member.as_ref().clone());
                true
            })
        }
        _ => false,
    }
}

/// The value a statement-constant operand evaluates to on every row, known
/// before any row is read: a bound parameter, or a property or element of
/// one, as `$p`, `$p.key`, `$p['key']` and `$ids[1]` evaluate; the statement
/// clock `datetime()` and `timestamp()` ([`context::PlannerContext::statement_time`]);
/// integer arithmetic and negation over such integers or integer literals,
/// as `timestamp() - $window` evaluates; and `datetime($text)` of bound text
/// or `datetime({epochMillis: n})` of such an integer, as evaluation reads
/// them. Access, arithmetic or conversion that could fail, such as a property
/// of a list, an overflow or unreadable text, has no value here, so a scan
/// evaluates it and raises its error.
fn bound_value<'a>(
    expression: &Expression,
    ctx: &'a context::PlannerContext,
) -> Option<Cow<'a, helix_ast::value::PropertyValue>> {
    use helix_ast::value::PropertyValue as P;
    let integer = |operand: &Expression| match operand {
        Expression::Literal(Value::Integer(value)) => Some(*value),
        operand => match bound_value(operand, ctx)?.as_ref() {
            P::I64(value) => Some(*value),
            _ => None,
        },
    };
    let entry = |value: Cow<'a, P>, key: &str| match value {
        Cow::Borrowed(P::Object(map)) => {
            Some(map.get(key).map_or(Cow::Owned(P::Null), Cow::Borrowed))
        }
        Cow::Owned(P::Object(mut map)) => Some(Cow::Owned(map.remove(key).unwrap_or(P::Null))),
        value if *value == P::Null => Some(Cow::Owned(P::Null)),
        _ => None,
    };
    match expression {
        Expression::Parameter(name) => ctx
            .params
            .values
            .get(&ir::NonEmptyString::new(name.clone()).expect("validated parameter"))
            .map(Cow::Borrowed),
        Expression::Property(value, key) => entry(bound_value(value, ctx)?, key),
        Expression::Index(value, index) => {
            let value = bound_value(value, ctx)?;
            match index.as_ref() {
                Expression::Literal(Value::String(key)) => entry(value, key),
                Expression::Literal(Value::Integer(index)) => {
                    // A negative index counts from the end; beyond either end is null.
                    let element = |len: usize| {
                        let len = i64::try_from(len).ok()?;
                        let position = if *index < 0 { len + index } else { *index };
                        usize::try_from(position).ok().filter(|_| position < len)
                    };
                    let element = match value.as_ref() {
                        P::Array(values) => element(values.len()).map(|i| values[i].clone()),
                        P::I64Array(values) => element(values.len()).map(|i| P::I64(values[i])),
                        P::F64Array(values) => element(values.len()).map(|i| P::F64(values[i])),
                        P::F32Array(values) => element(values.len()).map(|i| P::F32(values[i])),
                        P::StringArray(values) => {
                            element(values.len()).map(|i| P::String(values[i].clone()))
                        }
                        P::Null => None,
                        _ => return None,
                    };
                    Some(Cow::Owned(element.unwrap_or(P::Null)))
                }
                Expression::Literal(Value::Null) if *value == P::Null => Some(Cow::Owned(P::Null)),
                _ => None,
            }
        }
        // A list of datetimes, the one list an equality index holds.
        Expression::List(items) if !items.is_empty() => Some(Cow::Owned(P::Array(
            items
                .iter()
                .map(|item| match item {
                    Expression::Literal(Value::DateTime(millis)) => Some(P::DateTime(*millis)),
                    item => match bound_value(item, ctx)?.into_owned() {
                        datetime @ P::DateTime(_) => Some(datetime),
                        _ => None,
                    },
                })
                .collect::<Option<_>>()?,
        ))),
        Expression::Function(Function::DateTime, arguments) if arguments.is_empty() => {
            Some(Cow::Owned(P::DateTime(ctx.statement_time)))
        }
        Expression::Function(Function::Timestamp, arguments) if arguments.is_empty() => {
            Some(Cow::Owned(P::I64(ctx.statement_time)))
        }
        Expression::Binary(
            op @ (Binary::Add
            | Binary::Subtract
            | Binary::Multiply
            | Binary::Divide
            | Binary::Modulo),
            a,
            b,
        ) => {
            let (a, b) = (integer(a)?, integer(b)?);
            match evaluation::binary(*op, Value::Integer(a), Value::Integer(b)).ok()? {
                Value::Integer(value) => Some(Cow::Owned(P::I64(value))),
                _ => None,
            }
        }
        Expression::Unary(Unary::Negate, value) => {
            Some(Cow::Owned(P::I64(integer(value)?.checked_neg()?)))
        }
        Expression::Function(Function::DateTime, arguments) => {
            let [argument] = arguments.as_slice() else {
                return None;
            };
            let value = match argument {
                // Only a map of exactly one integer `epochMillis` names an
                // instant, and only inside the years a datetime renders.
                Expression::Map(entries) => {
                    let [(key, millis)] = entries.as_slice() else {
                        return None;
                    };
                    let millis = integer(millis).filter(|_| key == "epochMillis")?;
                    format_datetime(millis)?;
                    return Some(Cow::Owned(P::DateTime(millis)));
                }
                argument => bound_value(argument, ctx)?,
            };
            match value.as_ref() {
                P::String(text) => parse_datetime(text)
                    .ok()
                    .map(|millis| Cow::Owned(P::DateTime(millis))),
                P::DateTime(_) | P::Null => Some(value),
                P::Bool(_)
                | P::I64(_)
                | P::F64(_)
                | P::F32(_)
                | P::Bytes(_)
                | P::I64Array(_)
                | P::F64Array(_)
                | P::F32Array(_)
                | P::StringArray(_)
                | P::Array(_)
                | P::Object(_) => None,
            }
        }
        _ => None,
    }
}

/// Non-null members of a total IN list operand. Cypher null never equals a
/// member, and a member that is not a scalar literal prevents index access.
fn membership_values(
    list: &Expression,
    ctx: &context::PlannerContext,
) -> Option<Vec<helix_ast::value::PropertyValue>> {
    use helix_ast::value::PropertyValue as P;
    let members = match list {
        Expression::Literal(Value::List(values)) => values
            .iter()
            .cloned()
            .map(literal)
            .collect::<Option<Vec<_>>>()?,
        Expression::List(items) => items
            .iter()
            .map(|item| match item {
                Expression::Literal(value) => literal(value.clone()),
                item => bound_value(item, ctx).map(Cow::into_owned),
            })
            .collect::<Option<Vec<_>>>()?,
        Expression::Literal(Value::Null) => Vec::new(),
        list => match bound_value(list, ctx)? {
            Cow::Borrowed(P::Array(values)) => values.clone(),
            Cow::Owned(P::Array(values)) => values,
            value if *value == P::Null => Vec::new(),
            _ => return None,
        },
    };
    Some(
        members
            .into_iter()
            .filter(|value| *value != P::Null)
            .collect(),
    )
}

fn literal(value: Value) -> Option<helix_ast::value::PropertyValue> {
    use helix_ast::value::PropertyValue as P;
    match value {
        Value::Null => Some(P::Null),
        Value::Boolean(b) => Some(P::Bool(b)),
        Value::Integer(i) => Some(P::I64(i)),
        Value::Float(f) => Some(P::F64(f)),
        Value::String(s) => Some(P::String(s)),
        Value::DateTime(millis) => Some(P::DateTime(millis)),
        // A datetime list is the one list an equality index holds, as storage
        // keeps it in one typed form.
        Value::List(values)
            if !values.is_empty()
                && values
                    .iter()
                    .all(|value| matches!(value, Value::DateTime(_))) =>
        {
            Some(P::Array(
                values
                    .into_iter()
                    .filter_map(|value| match value {
                        Value::DateTime(millis) => Some(P::DateTime(millis)),
                        _ => None,
                    })
                    .collect(),
            ))
        }
        Value::List(_) | Value::Map(_) | Value::Entity(_) | Value::Path(_) => None,
    }
}

fn planning_error(message: impl Into<String>) -> QueryError {
    QueryError::compile(
        category::INTERNAL_PLANNER_ERROR,
        detail::PHYSICAL_PLANNING,
        message,
    )
}

fn source_rows(root: &logical::LogicalExpr, config: &optimizer::OptimizerConfig) -> u64 {
    let logical::LogicalExpr::AccessPath(logical::AccessPath::Node(node)) = root else {
        unreachable!("source candidates are node access roots");
    };
    access_rows(node.source().as_ref(), config)
}

fn access_rows(access: &ir::NodeAccessPlan, config: &optimizer::OptimizerConfig) -> u64 {
    match access {
        ir::NodeAccessPlan::Empty => 0,
        ir::NodeAccessPlan::Union(children) => children
            .iter()
            .map(|child| access_rows(child.as_ref(), config))
            .fold(0, u64::saturating_add),
        // A unique index holds at most one node per value.
        ir::NodeAccessPlan::EqualityIndex { index, .. }
            if index.uniqueness == catalog::IndexUniqueness::Unique =>
        {
            1
        }
        ir::NodeAccessPlan::EqualityIndex { key, .. } => config
            .storage
            .equality_index_rows(config.stats.node_eq_cardinality.get(key).copied())
            .as_rows(),
        ir::NodeAccessPlan::LabelScan { label } => config
            .stats
            .node_label_cardinality
            .get(label)
            .copied()
            .unwrap_or(config.storage.default_unknown_scan_rows.as_rows()),
        ir::NodeAccessPlan::AllScan => config.storage.default_unknown_scan_rows.as_rows(),
        ir::NodeAccessPlan::PointIds { ids } => ids.as_ref().len() as u64,
        ir::NodeAccessPlan::RangeIndex { key, .. } => config
            .stats
            .node_range_cardinality
            .get(key)
            .copied()
            .unwrap_or(config.storage.default_range_index_rows.as_rows()),
        _ => unreachable!("candidate construction admits all/label/equality/range/set access only"),
    }
}
