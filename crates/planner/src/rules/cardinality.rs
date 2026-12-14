//! Logical cardinality implementation and physical program construction.

use helix_ast::{query, value};

use crate::{catalog, context, cost, exec, ir, logical, optimizer, physical, properties};

use super::{KnownRuleId, RuleId, RuleKind, RuleMetadata, RuleRejection};

/// Implement logical cardinality as payload-complete physical alternatives.
pub struct StreamCardinalityImplementationRule {
    metadata: RuleMetadata,
}

impl Default for StreamCardinalityImplementationRule {
    fn default() -> Self {
        Self {
            metadata: RuleMetadata::new(
                RuleId::known(KnownRuleId::SeedStreamCardinality),
                RuleKind::Implementation,
            ),
        }
    }
}

impl optimizer::OptimizerRule for StreamCardinalityImplementationRule {
    fn metadata(&self) -> &RuleMetadata {
        &self.metadata
    }

    fn apply(&self, input: optimizer::RuleInput<'_>) -> optimizer::RuleResult {
        let logical::LogicalExpr::StreamCardinality(cardinality) = input.expr else {
            return optimizer::RuleResult::NotApplicable;
        };
        if crate::rules::required_filter_rewrite_pending(
            input.expr,
            input.indexes,
            input.planner_limits,
        ) {
            return optimizer::RuleResult::NotApplicable;
        }
        let plans = match count_plans(cardinality.input(), &input) {
            Ok(plans) => plans,
            Err(rejection) => return optimizer::RuleResult::Rejected(rejection),
        };
        let input_delivered = super::root_stream_delivered_properties(
            cardinality.input(),
            input.storage,
            input.stats,
        );
        let delivered = super::cardinality_output_delivered(input_delivered);
        let alternatives = plans
            .into_iter()
            .map(|plan| {
                let cost = count_cost(&plan, input.stats, input.storage);
                physical::PhysicalAlternative::new(
                    physical::PhysicalExpr::Cardinality(Box::new(
                        physical::PhysicalCountPlan::new(plan),
                    )),
                    delivered.clone(),
                    cost,
                )
            })
            .collect::<Vec<_>>();
        let alternatives = ir::AtLeast::<_, 1>::try_from_vec(alternatives)
            .expect("cardinality implementation always produces an alternative");
        optimizer::RuleResult::Applied(optimizer::RuleEffect::Physical(alternatives))
    }
}

fn count_plans(
    input: &logical::RootStream,
    rule: &optimizer::RuleInput<'_>,
) -> Result<Vec<exec::ExecCountPlan>, RuleRejection> {
    match input {
        logical::RootStream::Access(access) => access_count_plans(access, rule),
        logical::RootStream::Pipeline(pipeline) if has_variable_write(pipeline.ops()) => {
            Ok(vec![exec::ExecCountPlan::InputRows {
                window: exec::ExecCountWindowPlan::identity(),
            }])
        }
        logical::RootStream::Pipeline(pipeline) => Ok(vec![root_pipeline_count(pipeline, rule)?]),
        logical::RootStream::Project(_)
        | logical::RootStream::Cardinality(_)
        | logical::RootStream::Aggregate(_) => Ok(vec![exec::ExecCountPlan::InputScalars {
            window: exec::ExecCountWindowPlan::identity(),
        }]),
        logical::RootStream::VariableSource(source) => {
            Ok(vec![exec::ExecCountPlan::RuntimeInput {
                input: exec::ExecRuntimeInputPlan::Variable(source.variable().clone()),
                window: exec::ExecCountWindowPlan::identity(),
            }])
        }
        logical::RootStream::Mutation(_)
        | logical::RootStream::Branch(_)
        | logical::RootStream::Repeat(_)
        | logical::RootStream::Reserved(_)
        | logical::RootStream::VariableWrite(_) => Ok(vec![exec::ExecCountPlan::InputRows {
            window: exec::ExecCountWindowPlan::identity(),
        }]),
    }
}

fn access_count_plans(
    access: &logical::AccessStream,
    rule: &optimizer::RuleInput<'_>,
) -> Result<Vec<exec::ExecCountPlan>, RuleRejection> {
    match access {
        logical::AccessStream::Path(path) => {
            direct_access_plans(path, exec::ExecCountWindowPlan::identity(), rule)
        }
        logical::AccessStream::Order(order) => {
            direct_access_plans(order.access(), exec::ExecCountWindowPlan::identity(), rule)
        }
        logical::AccessStream::Distinct(distinct) => Ok(vec![exec::ExecCountPlan::Stream(
            exec::ExecCountStreamPlan {
                cursor: exec::ExecCountCursorPlan::Distinct {
                    input: Box::new(access_cursor(distinct.access(), rule)?),
                    plan: exec::ExecCountDistinctPlan::HashRows,
                },
                window: exec::ExecCountWindowPlan::identity(),
            },
        )]),
        logical::AccessStream::Window(window) => {
            direct_access_plans(window.access(), static_window(window.window()), rule)
        }
        logical::AccessStream::Filter(filter) => {
            let (_, late_bound_params) = rule
                .cardinality_bindings()
                .expect("cardinality helpers are only called by the cardinality rule");
            // An index rewrite with no row cursor, such as a range read
            // filtered by an equality bitmap, counts through the filter.
            let rewritten = if late_bound_params.is_empty() {
                None
            } else {
                match super::access::index_access_filter(filter, rule.indexes, rule.planner_limits)
                {
                    super::access::AccessFilterRewrite::Rewritten(access) => {
                        direct_access_plans(&access, exec::ExecCountWindowPlan::identity(), rule)
                            .ok()
                    }
                    super::access::AccessFilterRewrite::RewrittenPipeline(pipeline) => {
                        access_pipeline_count(&pipeline, rule).ok()
                    }
                    super::access::AccessFilterRewrite::NotApplicable => None,
                }
            };
            match rewritten {
                Some(plans) => Ok(plans),
                None => Ok(vec![exec::ExecCountPlan::Stream(
                    exec::ExecCountStreamPlan {
                        cursor: exec::ExecCountCursorPlan::Filter {
                            input: Box::new(access_cursor(filter.access(), rule)?),
                            predicate: filter.predicate().clone(),
                        },
                        window: exec::ExecCountWindowPlan::identity(),
                    },
                )]),
            }
        }
        logical::AccessStream::Pipeline(pipeline) if has_variable_write(pipeline.ops()) => {
            Ok(vec![exec::ExecCountPlan::InputRows {
                window: exec::ExecCountWindowPlan::identity(),
            }])
        }
        logical::AccessStream::Pipeline(pipeline) => access_pipeline_count(pipeline, rule),
    }
}

fn access_pipeline_count(
    pipeline: &logical::AccessPipeline,
    rule: &optimizer::RuleInput<'_>,
) -> Result<Vec<exec::ExecCountPlan>, RuleRejection> {
    let (prefix, window) = trailing_count_window(pipeline.ops())?;
    if prefix.is_empty() {
        return direct_access_plans(pipeline.access(), window, rule);
    }
    let cursor = fold_cursor(access_cursor(pipeline.access(), rule)?, prefix)?;
    Ok(vec![exec::ExecCountPlan::Stream(
        exec::ExecCountStreamPlan { cursor, window },
    )])
}

fn root_pipeline_count(
    pipeline: &logical::RootPipeline,
    rule: &optimizer::RuleInput<'_>,
) -> Result<exec::ExecCountPlan, RuleRejection> {
    let (prefix, window) = trailing_count_window(pipeline.ops())?;
    let cursor = match pipeline.input() {
        logical::RootStream::Access(access) => access_stream_cursor(access, rule)?,
        logical::RootStream::VariableSource(source) => exec::ExecCountCursorPlan::RuntimeInput(
            exec::ExecRuntimeInputPlan::Variable(source.variable().clone()),
        ),
        logical::RootStream::Mutation(_)
        | logical::RootStream::Branch(_)
        | logical::RootStream::Repeat(_)
        | logical::RootStream::Pipeline(_)
        | logical::RootStream::Reserved(_)
        | logical::RootStream::Project(_)
        | logical::RootStream::Cardinality(_)
        | logical::RootStream::Aggregate(_)
        | logical::RootStream::VariableWrite(_) => exec::ExecCountCursorPlan::InputRows,
    };
    let cursor = fold_cursor(cursor, prefix)?;
    Ok(exec::ExecCountPlan::Stream(exec::ExecCountStreamPlan {
        cursor,
        window,
    }))
}

fn has_variable_write(ops: &[logical::StreamPipelineOp]) -> bool {
    ops.iter()
        .any(|op| matches!(op, logical::StreamPipelineOp::VariableWrite { .. }))
}

fn static_window(window: logical::AccessWindowRange) -> exec::ExecCountWindowPlan {
    let window_plan = exec::ExecCountWindowPlan::identity()
        .then_skip(exec::ExecUsizeExpr::literal(window.start()));
    match window.end() {
        Some(end) => window_plan.then_limit(exec::ExecUsizeExpr::literal(
            end.saturating_sub(window.start()),
        )),
        None => window_plan,
    }
}

fn trailing_count_window(
    ops: &[logical::StreamPipelineOp],
) -> Result<(&[logical::StreamPipelineOp], exec::ExecCountWindowPlan), RuleRejection> {
    let suffix_start = ops
        .iter()
        .rposition(|op| {
            !matches!(
                op,
                logical::StreamPipelineOp::Window { .. }
                    | logical::StreamPipelineOp::Limit { .. }
                    | logical::StreamPipelineOp::Skip { .. }
                    | logical::StreamPipelineOp::Range { .. }
                    | logical::StreamPipelineOp::Order { .. }
            )
        })
        .map_or(0, |position| position.saturating_add(1));
    let window = ops[suffix_start..]
        .iter()
        .try_fold(exec::ExecCountWindowPlan::identity(), |window, op| {
            append_window(window, op)
        })?;
    Ok((&ops[..suffix_start], window))
}

fn append_window(
    window: exec::ExecCountWindowPlan,
    op: &logical::StreamPipelineOp,
) -> Result<exec::ExecCountWindowPlan, RuleRejection> {
    match op {
        logical::StreamPipelineOp::Window {
            window: static_range,
        } => {
            let window = window.then_skip(exec::ExecUsizeExpr::literal(static_range.start()));
            Ok(match static_range.end() {
                Some(end) => window.then_limit(exec::ExecUsizeExpr::literal(
                    end.saturating_sub(static_range.start()),
                )),
                None => window,
            })
        }
        logical::StreamPipelineOp::Limit { count } => Ok(window.then_limit(bound_expr(count)?)),
        logical::StreamPipelineOp::Skip { count } => Ok(window.then_skip(bound_expr(count)?)),
        logical::StreamPipelineOp::Range { range } => {
            let (start, end) = range_exprs(range)?;
            Ok(window.then_range(start, end))
        }
        logical::StreamPipelineOp::Order { .. } => Ok(window),
        logical::StreamPipelineOp::Filter { .. }
        | logical::StreamPipelineOp::IndexMembership { .. }
        | logical::StreamPipelineOp::Grep { .. }
        | logical::StreamPipelineOp::Expand { .. }
        | logical::StreamPipelineOp::VectorSearch { .. }
        | logical::StreamPipelineOp::TextSearch { .. }
        | logical::StreamPipelineOp::Variable { .. }
        | logical::StreamPipelineOp::VariableWrite { .. }
        | logical::StreamPipelineOp::Distinct => Err(rejection("non_window_suffix_operator")),
    }
}

fn fold_cursor(
    cursor: exec::ExecCountCursorPlan,
    ops: &[logical::StreamPipelineOp],
) -> Result<exec::ExecCountCursorPlan, RuleRejection> {
    let mut cursor = cursor;
    let mut positioned_window = exec::ExecCountWindowPlan::identity();
    let mut has_positioned_window = false;
    macro_rules! flush_positioned_window {
        () => {
            if has_positioned_window {
                cursor = exec::ExecCountCursorPlan::Window {
                    input: Box::new(cursor),
                    window: positioned_window,
                };
                positioned_window = exec::ExecCountWindowPlan::identity();
                has_positioned_window = false;
            }
        };
    }
    for op in ops {
        match op {
            logical::StreamPipelineOp::Window { .. }
            | logical::StreamPipelineOp::Limit { .. }
            | logical::StreamPipelineOp::Skip { .. }
            | logical::StreamPipelineOp::Range { .. } => {
                positioned_window = append_window(positioned_window, op)?;
                has_positioned_window = true;
            }
            logical::StreamPipelineOp::VariableWrite { .. } => {
                return Err(rejection("count_cursor_crossed_variable_write_barrier"));
            }
            // Counting grep rows runs the step itself: there is no index to
            // count matches from.
            logical::StreamPipelineOp::Grep { plan } => {
                flush_positioned_window!();
                cursor = exec::ExecCountCursorPlan::Grep {
                    input: Box::new(cursor),
                    plan: plan.clone(),
                };
            }
            logical::StreamPipelineOp::Filter { predicate } => {
                flush_positioned_window!();
                cursor = exec::ExecCountCursorPlan::Filter {
                    input: Box::new(cursor),
                    predicate: predicate.clone(),
                };
            }
            logical::StreamPipelineOp::IndexMembership { plan } => {
                flush_positioned_window!();
                cursor = exec::ExecCountCursorPlan::IndexMembership {
                    input: Box::new(cursor),
                    plan: Box::new(exec::ExecNodeIndexMembershipPlan::from(plan.as_ref())),
                };
            }
            logical::StreamPipelineOp::Order { ordering } => {
                flush_positioned_window!();
                cursor = exec::ExecCountCursorPlan::Order {
                    input: Box::new(cursor),
                    plan: ir::OrderPlan::ExplicitSort(ordering.clone()),
                };
            }
            logical::StreamPipelineOp::Expand { plan } => {
                flush_positioned_window!();
                cursor = exec::ExecCountCursorPlan::Expand {
                    input: Box::new(cursor),
                    plan: plan.clone(),
                };
            }
            logical::StreamPipelineOp::VectorSearch { plan } => {
                flush_positioned_window!();
                cursor = exec::ExecCountCursorPlan::VectorSearch {
                    input: Box::new(cursor),
                    plan: plan.clone(),
                };
            }
            logical::StreamPipelineOp::TextSearch { plan } => {
                flush_positioned_window!();
                cursor = exec::ExecCountCursorPlan::TextSearch {
                    input: Box::new(cursor),
                    plan: plan.clone(),
                };
            }
            logical::StreamPipelineOp::Variable { op } => {
                flush_positioned_window!();
                cursor = exec::ExecCountCursorPlan::Variable {
                    input: Box::new(cursor),
                    op: op.clone(),
                };
            }
            logical::StreamPipelineOp::Distinct => {
                flush_positioned_window!();
                cursor = exec::ExecCountCursorPlan::Distinct {
                    input: Box::new(cursor),
                    plan: exec::ExecCountDistinctPlan::HashRows,
                };
            }
        }
    }
    if has_positioned_window {
        cursor = exec::ExecCountCursorPlan::Window {
            input: Box::new(cursor),
            window: positioned_window,
        };
    }
    Ok(cursor)
}

fn bound_expr(bound: &ir::StreamBoundPlan) -> Result<exec::ExecUsizeExpr, RuleRejection> {
    match bound {
        ir::StreamBoundPlan::Literal(value) => Ok(exec::ExecUsizeExpr::literal(*value)),
        ir::StreamBoundPlan::Expr(expr) => match expr.expression_plan().resolved() {
            ir::native::Expression::Parameter(param) => Ok(exec::ExecUsizeExpr::Param(
                ir::NonEmptyString::new(param.clone())
                    .expect("validated stream-bound parameters are non-empty"),
            )),
            _ => Err(rejection("unsupported_count_window_expression")),
        },
    }
}

fn range_exprs(
    range: &ir::StreamRangePlan,
) -> Result<(exec::ExecUsizeExpr, exec::ExecUsizeExpr), RuleRejection> {
    match range {
        ir::StreamRangePlan::Literal(range) => Ok((
            exec::ExecUsizeExpr::literal(range.start()),
            exec::ExecUsizeExpr::literal(range.end()),
        )),
        ir::StreamRangePlan::Dynamic(range) => {
            Ok((bound_expr(range.start())?, bound_expr(range.end())?))
        }
    }
}

fn direct_access_plans(
    access: &logical::AccessPath,
    window: exec::ExecCountWindowPlan,
    rule: &optimizer::RuleInput<'_>,
) -> Result<Vec<exec::ExecCountPlan>, RuleRejection> {
    match access {
        logical::AccessPath::Node(path) => node_count_plans(path.source().as_ref(), window, rule),
        logical::AccessPath::Edge(path) => edge_count_plans(path.source().as_ref(), window, rule),
    }
}

fn node_count_plans(
    source: &ir::NodeAccessPlan,
    window: exec::ExecCountWindowPlan,
    rule: &optimizer::RuleInput<'_>,
) -> Result<Vec<exec::ExecCountPlan>, RuleRejection> {
    let plan = match source {
        ir::NodeAccessPlan::Empty => exec::ExecCountPlan::Constant(0),
        ir::NodeAccessPlan::PointIds { ids } => exec::ExecCountPlan::NodePointReads {
            ids: ids.clone(),
            window,
        },
        ir::NodeAccessPlan::FromParam { param } => exec::ExecCountPlan::NodeRuntimeInput {
            input: exec::ExecRuntimeInputPlan::Param(param.clone()),
            window,
        },
        ir::NodeAccessPlan::FromVar { variable } => exec::ExecCountPlan::NodeRuntimeInput {
            input: exec::ExecRuntimeInputPlan::Variable(variable.clone()),
            window,
        },
        ir::NodeAccessPlan::AllScan => exec::ExecCountPlan::NodeFullScan { window },
        ir::NodeAccessPlan::LabelScan { label } => exec::ExecCountPlan::NodeLabelBitmap {
            label: label.clone(),
            window,
        },
        ir::NodeAccessPlan::EqualityIndex { index, key, value } => {
            return Ok(vec![node_equality_count(index, key, value, window, rule)?]);
        }
        ir::NodeAccessPlan::RangeIndex {
            index, key, range, ..
        } => exec::ExecCountPlan::NodeRange(exec::ExecNodeRangeCountPlan {
            driver: exec::ExecNodeVerifiedRangeScanPlan {
                index: index.clone(),
                key: key.clone(),
                range: range.clone(),
            },
            membership: exec::ExecNodeRangeMembershipPlan::All,
            window,
        }),
        ir::NodeAccessPlan::VectorSearch {
            key,
            index,
            query_vector,
            k,
        } => exec::ExecCountPlan::NodeVectorSearch(exec::ExecNodeVectorSearchCountPlan {
            key: key.clone(),
            index: index.clone(),
            query_vector: query_vector.clone(),
            k: k.clone(),
            window,
        }),
        ir::NodeAccessPlan::TextSearch {
            key,
            index,
            query_text,
            k,
        } => exec::ExecCountPlan::NodeTextSearch(exec::ExecNodeTextSearchCountPlan {
            key: key.clone(),
            index: index.clone(),
            query_text: query_text.clone(),
            k: k.clone(),
            window,
        }),
        ir::NodeAccessPlan::Intersect(children) => {
            return node_intersection_count_plans(children, window, rule);
        }
        ir::NodeAccessPlan::Union(children) => {
            if let Some(bitmap) = node_bitmap_set(children, true, rule)? {
                return Ok(vec![exec::ExecCountPlan::NodeBitmap(
                    exec::ExecNodeBitmapCountPlan { bitmap, window },
                )]);
            }
            exec::ExecCountPlan::Stream(exec::ExecCountStreamPlan {
                cursor: node_set_cursor(children, true, rule)?,
                window,
            })
        }
        ir::NodeAccessPlan::ScanThenFilter { source, residual } => {
            exec::ExecCountPlan::Stream(exec::ExecCountStreamPlan {
                cursor: exec::ExecCountCursorPlan::Filter {
                    input: Box::new(node_cursor(source.as_ref(), rule)?),
                    predicate: residual.clone(),
                },
                window,
            })
        }
        // Counted from the rows the row path returns: substring-index
        // candidates when they cost less than the scope, each verified.
        ir::NodeAccessPlan::SubstringFilter(filter) => {
            exec::ExecCountPlan::Stream(exec::ExecCountStreamPlan {
                cursor: exec::ExecCountCursorPlan::NodeSubstring {
                    scope: exec::ExecNodeSubstringScope::of(filter.scope().as_ref()),
                    query: filter.query().clone(),
                    residual: filter.residual().clone(),
                },
                window,
            })
        }
        // Each branch counts its own index set, filtered by its residual;
        // the union counts a row several branches accept once.
        ir::NodeAccessPlan::BranchResidualUnion(branches) => {
            let mut cursors = branches
                .as_ref()
                .iter()
                .map(|branch| {
                    let cursor = node_cursor(branch.source().as_ref(), rule)?;
                    Ok(match branch.residual() {
                        Some(residual) => exec::ExecCountCursorPlan::Filter {
                            input: Box::new(cursor),
                            predicate: residual.clone(),
                        },
                        None => cursor,
                    })
                })
                .collect::<Result<Vec<_>, RuleRejection>>()?;
            let driver = cursors.remove(0);
            exec::ExecCountPlan::Stream(exec::ExecCountStreamPlan {
                cursor: exec::ExecCountCursorPlan::Union {
                    driver: Box::new(driver),
                    rest: ir::AtLeast::<_, 1>::try_from_vec(cursors)
                        .expect("a branch residual union has at least two branches"),
                },
                window,
            })
        }
    };
    Ok(vec![plan])
}

fn edge_count_plans(
    source: &ir::EdgeAccessPlan,
    window: exec::ExecCountWindowPlan,
    rule: &optimizer::RuleInput<'_>,
) -> Result<Vec<exec::ExecCountPlan>, RuleRejection> {
    let plan = match source {
        ir::EdgeAccessPlan::Empty => exec::ExecCountPlan::Constant(0),
        ir::EdgeAccessPlan::PointIds { ids } => exec::ExecCountPlan::EdgePointReads {
            ids: ids.clone(),
            window,
        },
        ir::EdgeAccessPlan::FromParam { param } => exec::ExecCountPlan::EdgeRuntimeInput {
            input: exec::ExecRuntimeInputPlan::Param(param.clone()),
            window,
        },
        ir::EdgeAccessPlan::FromVar { variable } => exec::ExecCountPlan::EdgeRuntimeInput {
            input: exec::ExecRuntimeInputPlan::Variable(variable.clone()),
            window,
        },
        ir::EdgeAccessPlan::AllScan => exec::ExecCountPlan::EdgeFullScan { window },
        ir::EdgeAccessPlan::LabelScan { label } => exec::ExecCountPlan::EdgeLabelBitmap {
            label: label.clone(),
            window,
        },
        ir::EdgeAccessPlan::EqualityIndex { index, key, value } => {
            return Ok(vec![edge_equality_count(index, key, value, window, rule)?]);
        }
        ir::EdgeAccessPlan::RangeIndex {
            index, key, range, ..
        } => exec::ExecCountPlan::EdgeRange(exec::ExecEdgeRangeCountPlan {
            driver: exec::ExecEdgeVerifiedRangeScanPlan {
                index: index.clone(),
                key: key.clone(),
                range: range.clone(),
            },
            membership: exec::ExecEdgeRangeMembershipPlan::All,
            window,
        }),
        ir::EdgeAccessPlan::VectorSearch {
            key,
            index,
            query_vector,
            k,
        } => exec::ExecCountPlan::EdgeVectorSearch(exec::ExecEdgeVectorSearchCountPlan {
            key: key.clone(),
            index: index.clone(),
            query_vector: query_vector.clone(),
            k: k.clone(),
            window,
        }),
        ir::EdgeAccessPlan::TextSearch {
            key,
            index,
            query_text,
            k,
        } => exec::ExecCountPlan::EdgeTextSearch(exec::ExecEdgeTextSearchCountPlan {
            key: key.clone(),
            index: index.clone(),
            query_text: query_text.clone(),
            k: k.clone(),
            window,
        }),
        ir::EdgeAccessPlan::Intersect(children) => {
            return edge_intersection_count_plans(children, window, rule);
        }
        ir::EdgeAccessPlan::Union(children) => {
            if let Some(bitmap) = edge_bitmap_set(children, true, rule)? {
                return Ok(vec![exec::ExecCountPlan::EdgeBitmap(
                    exec::ExecEdgeBitmapCountPlan { bitmap, window },
                )]);
            }
            exec::ExecCountPlan::Stream(exec::ExecCountStreamPlan {
                cursor: edge_set_cursor(children, true, rule)?,
                window,
            })
        }
        ir::EdgeAccessPlan::ScanThenFilter { source, residual } => {
            exec::ExecCountPlan::Stream(exec::ExecCountStreamPlan {
                cursor: exec::ExecCountCursorPlan::Filter {
                    input: Box::new(edge_cursor(source.as_ref(), rule)?),
                    predicate: residual.clone(),
                },
                window,
            })
        }
        // Counted from the rows the row path returns: substring-index
        // candidates when they cost less than the scope, each verified.
        ir::EdgeAccessPlan::SubstringFilter(filter) => {
            exec::ExecCountPlan::Stream(exec::ExecCountStreamPlan {
                cursor: exec::ExecCountCursorPlan::EdgeSubstring {
                    scope: exec::ExecEdgeSubstringScope::of(filter.scope().as_ref()),
                    query: filter.query().clone(),
                    residual: filter.residual().clone(),
                },
                window,
            })
        }
        // Each branch counts its own index set, filtered by its residual;
        // the union counts a row several branches accept once.
        ir::EdgeAccessPlan::BranchResidualUnion(branches) => {
            let mut cursors = branches
                .as_ref()
                .iter()
                .map(|branch| {
                    let cursor = edge_cursor(branch.source().as_ref(), rule)?;
                    Ok(match branch.residual() {
                        Some(residual) => exec::ExecCountCursorPlan::Filter {
                            input: Box::new(cursor),
                            predicate: residual.clone(),
                        },
                        None => cursor,
                    })
                })
                .collect::<Result<Vec<_>, RuleRejection>>()?;
            let driver = cursors.remove(0);
            exec::ExecCountPlan::Stream(exec::ExecCountStreamPlan {
                cursor: exec::ExecCountCursorPlan::Union {
                    driver: Box::new(driver),
                    rest: ir::AtLeast::<_, 1>::try_from_vec(cursors)
                        .expect("a branch residual union has at least two branches"),
                },
                window,
            })
        }
    };
    Ok(vec![plan])
}

enum EqualityValue {
    Indexed(exec::ExecIndexedEqualityValue),
    AuthoritativeNull,
    NonReflexive,
    Dynamic(ir::NonEmptyString),
    DynamicSet(ir::RuntimeEqualitySet),
    /// A literal set: its indexed members, and whether it holds null.
    /// Non-reflexive members match nothing and are dropped.
    Set {
        indexed: Vec<exec::ExecIndexedEqualityValue>,
        null: bool,
    },
}

fn classify_equality(
    value: &ir::IndexValue,
    rule: &optimizer::RuleInput<'_>,
) -> Result<EqualityValue, RuleRejection> {
    let (params, late_bound_params) = rule
        .cardinality_bindings()
        .expect("cardinality helpers are only called by the cardinality rule");
    let literal = match value {
        ir::IndexValue::Literal(literal) => literal.clone(),
        ir::IndexValue::ParamSet(values) => {
            return Ok(EqualityValue::DynamicSet(values.clone()));
        }
        ir::IndexValue::LiteralSet(values) => {
            return Ok(EqualityValue::Set {
                indexed: values
                    .iter()
                    .filter(|literal| {
                        literal.semantics() == ir::LiteralEqualityIndexValueSemantics::Indexed
                    })
                    .map(|literal| {
                        exec::ExecIndexedEqualityValue::try_from(literal.clone())
                            .expect("indexed literal semantics satisfy the executable wrapper")
                    })
                    .collect(),
                null: values.iter().any(|literal| {
                    literal.semantics() == ir::LiteralEqualityIndexValueSemantics::AuthoritativeNull
                }),
            });
        }
        // A foreach frame expands object fields into the parameter namespace.
        // The AST exposes the container name but cannot enumerate every field
        // that an iteration may shadow, so any active runtime parameter scope
        // makes equality parameters inside that scope genuinely late-bound.
        ir::IndexValue::Param(param) if !late_bound_params.is_empty() => {
            return Ok(EqualityValue::Dynamic(param.clone()));
        }
        ir::IndexValue::Param(param) => {
            let value = if let Some(value) = params.values.get(param) {
                value.clone()
            } else if let Some(value) = params.query_values.get(param) {
                query_property_value(value)?
            } else {
                return Err(rejection("missing_planning_equality_parameter"));
            };
            ir::SecondaryIndexLiteral::new(value)
                .map_err(|_| rejection("unsupported_planning_equality_parameter"))?
        }
    };
    match literal.semantics() {
        ir::LiteralEqualityIndexValueSemantics::Indexed => Ok(EqualityValue::Indexed(
            exec::ExecIndexedEqualityValue::try_from(literal)
                .expect("indexed literal semantics satisfy the executable wrapper"),
        )),
        ir::LiteralEqualityIndexValueSemantics::AuthoritativeNull => {
            Ok(EqualityValue::AuthoritativeNull)
        }
        ir::LiteralEqualityIndexValueSemantics::NonReflexive => Ok(EqualityValue::NonReflexive),
    }
}

fn query_property_value(value: &query::QueryValue) -> Result<value::PropertyValue, RuleRejection> {
    match value {
        query::QueryValue::Null => Ok(value::PropertyValue::Null),
        query::QueryValue::Bool(value) => Ok(value::PropertyValue::Bool(*value)),
        query::QueryValue::I64(value) => Ok(value::PropertyValue::I64(*value)),
        query::QueryValue::F64(value) => Ok(value::PropertyValue::F64(*value)),
        query::QueryValue::F32(value) => Ok(value::PropertyValue::F32(*value)),
        query::QueryValue::DateTime(value) => Ok(value::PropertyValue::DateTime(*value)),
        query::QueryValue::String(value) => Ok(value::PropertyValue::String(value.clone())),
        query::QueryValue::Array(_) | query::QueryValue::Object(_) => {
            Err(rejection("unsupported_planning_equality_parameter"))
        }
    }
}

fn node_equality_count(
    index: &catalog::NodeEqualityIndexMeta,
    key: &catalog::ScopedPropertyKey,
    value: &ir::IndexValue,
    window: exec::ExecCountWindowPlan,
    rule: &optimizer::RuleInput<'_>,
) -> Result<exec::ExecCountPlan, RuleRejection> {
    Ok(match classify_equality(value, rule)? {
        EqualityValue::Indexed(value) => match index.uniqueness {
            catalog::IndexUniqueness::NonUnique => {
                exec::ExecCountPlan::NodeBitmap(exec::ExecNodeBitmapCountPlan {
                    bitmap: exec::ExecNodeBitmapExpr::PointRead {
                        index: index
                            .clone()
                            .try_into()
                            .expect("non-unique catalog metadata satisfies the bitmap wrapper"),
                        key: key.clone(),
                        value,
                    },
                    window,
                })
            }
            catalog::IndexUniqueness::Unique => {
                let index = exec::ExecNodeUniqueEqualityIndex::try_from(index.clone())
                    .expect("unique catalog metadata satisfies the owner wrapper");
                exec::ExecCountPlan::NodeUnique(exec::ExecNodeUniqueCountPlan {
                    lookup: exec::ExecNodeUniqueOwnerReadPlan {
                        index,
                        key: key.clone(),
                        value: value.clone(),
                    },
                    verification: exec::ExecNodeAuthoritativeVerificationPlan {
                        key: key.clone(),
                        value,
                    },
                    window,
                })
            }
        },
        EqualityValue::AuthoritativeNull => {
            exec::ExecCountPlan::NodeAuthoritativeScan(exec::ExecNodeScanCountPlan {
                predicate: exec::ExecNodeAuthoritativeScanPredicate::NullEquality {
                    key: key.clone(),
                },
                window,
            })
        }
        EqualityValue::NonReflexive => exec::ExecCountPlan::Constant(0),
        EqualityValue::Dynamic(param) => {
            exec::ExecCountPlan::NodeDynamicEquality(exec::ExecNodeDynamicEqualityCountPlan {
                index: index.clone(),
                key: key.clone(),
                param,
                window,
            })
        }
        EqualityValue::DynamicSet(values) => {
            exec::ExecCountPlan::NodeDynamicMembership(exec::ExecNodeDynamicMembershipCountPlan {
                index: index.clone(),
                key: key.clone(),
                values,
                window,
            })
        }
        EqualityValue::Set { indexed, null } => {
            // Batched indexed members (bitmaps or unique owners), and the
            // label rows outside the lane for null, counted as one union.
            let mut cursors = match index.uniqueness {
                catalog::IndexUniqueness::NonUnique => {
                    let index = exec::ExecNodeNonUniqueEqualityIndex::try_from(index.clone())
                        .expect("non-unique catalog metadata satisfies the bitmap wrapper");
                    match <[_; 1]>::try_from(indexed) {
                        Ok([value]) => vec![exec::ExecCountCursorPlan::NodeBitmap(
                            exec::ExecNodeBitmapExpr::PointRead {
                                index,
                                key: key.clone(),
                                value,
                            },
                        )],
                        Err(indexed) => ir::AtLeast::try_from_vec(indexed)
                            .map(|values| {
                                exec::ExecCountCursorPlan::NodeBitmap(
                                    exec::ExecNodeBitmapExpr::BatchedUnionRead {
                                        index,
                                        key: key.clone(),
                                        values,
                                    },
                                )
                            })
                            .into_iter()
                            .collect(),
                    }
                }
                catalog::IndexUniqueness::Unique => {
                    let index = exec::ExecNodeUniqueEqualityIndex::try_from(index.clone())
                        .expect("unique catalog metadata satisfies the owner wrapper");
                    match <[_; 1]>::try_from(indexed) {
                        Ok([value]) => vec![exec::ExecCountCursorPlan::NodeUnique {
                            lookup: exec::ExecNodeUniqueOwnerReadPlan {
                                index,
                                key: key.clone(),
                                value: value.clone(),
                            },
                            verification: exec::ExecNodeAuthoritativeVerificationPlan {
                                key: key.clone(),
                                value,
                            },
                        }],
                        Err(indexed) => ir::AtLeast::try_from_vec(indexed)
                            .map(|values| exec::ExecCountCursorPlan::NodeUniqueBatch {
                                index,
                                key: key.clone(),
                                values,
                            })
                            .into_iter()
                            .collect(),
                    }
                }
            };
            if null {
                cursors.push(exec::ExecCountCursorPlan::NodeAuthoritativeScan(
                    exec::ExecNodeAuthoritativeScanPredicate::NullEquality { key: key.clone() },
                ));
            }
            match cursors.len() {
                0 => exec::ExecCountPlan::Constant(0),
                _ => {
                    let driver = cursors.remove(0);
                    exec::ExecCountPlan::Stream(exec::ExecCountStreamPlan {
                        cursor: match ir::AtLeast::<_, 1>::try_from_vec(cursors) {
                            Some(rest) => exec::ExecCountCursorPlan::Union {
                                driver: Box::new(driver),
                                rest,
                            },
                            None => driver,
                        },
                        window,
                    })
                }
            }
        }
    })
}

fn edge_equality_count(
    index: &catalog::EdgeEqualityIndexMeta,
    key: &catalog::ScopedPropertyKey,
    value: &ir::IndexValue,
    window: exec::ExecCountWindowPlan,
    rule: &optimizer::RuleInput<'_>,
) -> Result<exec::ExecCountPlan, RuleRejection> {
    Ok(match classify_equality(value, rule)? {
        EqualityValue::Indexed(value) => match index.uniqueness {
            catalog::IndexUniqueness::NonUnique => {
                exec::ExecCountPlan::EdgeBitmap(exec::ExecEdgeBitmapCountPlan {
                    bitmap: exec::ExecEdgeBitmapExpr::PointRead {
                        index: index
                            .clone()
                            .try_into()
                            .expect("non-unique catalog metadata satisfies the bitmap wrapper"),
                        key: key.clone(),
                        value,
                    },
                    window,
                })
            }
            catalog::IndexUniqueness::Unique => {
                let index = exec::ExecEdgeUniqueEqualityIndex::try_from(index.clone())
                    .expect("unique catalog metadata satisfies the owner wrapper");
                exec::ExecCountPlan::EdgeUnique(exec::ExecEdgeUniqueCountPlan {
                    lookup: exec::ExecEdgeUniqueOwnerReadPlan {
                        index,
                        key: key.clone(),
                        value: value.clone(),
                    },
                    verification: exec::ExecEdgeAuthoritativeVerificationPlan {
                        key: key.clone(),
                        value,
                    },
                    window,
                })
            }
        },
        EqualityValue::AuthoritativeNull => {
            exec::ExecCountPlan::EdgeAuthoritativeScan(exec::ExecEdgeScanCountPlan {
                predicate: exec::ExecEdgeAuthoritativeScanPredicate::NullEquality {
                    key: key.clone(),
                },
                window,
            })
        }
        EqualityValue::NonReflexive => exec::ExecCountPlan::Constant(0),
        EqualityValue::Dynamic(param) => {
            exec::ExecCountPlan::EdgeDynamicEquality(exec::ExecEdgeDynamicEqualityCountPlan {
                index: index.clone(),
                key: key.clone(),
                param,
                window,
            })
        }
        EqualityValue::DynamicSet(values) => {
            exec::ExecCountPlan::EdgeDynamicMembership(exec::ExecEdgeDynamicMembershipCountPlan {
                index: index.clone(),
                key: key.clone(),
                values,
                window,
            })
        }
        EqualityValue::Set { indexed, null } => {
            // Batched indexed members (bitmaps or unique owners), and the
            // label rows outside the lane for null, counted as one union.
            let mut cursors = match index.uniqueness {
                catalog::IndexUniqueness::NonUnique => {
                    let index = exec::ExecEdgeNonUniqueEqualityIndex::try_from(index.clone())
                        .expect("non-unique catalog metadata satisfies the bitmap wrapper");
                    match <[_; 1]>::try_from(indexed) {
                        Ok([value]) => vec![exec::ExecCountCursorPlan::EdgeBitmap(
                            exec::ExecEdgeBitmapExpr::PointRead {
                                index,
                                key: key.clone(),
                                value,
                            },
                        )],
                        Err(indexed) => ir::AtLeast::try_from_vec(indexed)
                            .map(|values| {
                                exec::ExecCountCursorPlan::EdgeBitmap(
                                    exec::ExecEdgeBitmapExpr::BatchedUnionRead {
                                        index,
                                        key: key.clone(),
                                        values,
                                    },
                                )
                            })
                            .into_iter()
                            .collect(),
                    }
                }
                catalog::IndexUniqueness::Unique => {
                    let index = exec::ExecEdgeUniqueEqualityIndex::try_from(index.clone())
                        .expect("unique catalog metadata satisfies the owner wrapper");
                    match <[_; 1]>::try_from(indexed) {
                        Ok([value]) => vec![exec::ExecCountCursorPlan::EdgeUnique {
                            lookup: exec::ExecEdgeUniqueOwnerReadPlan {
                                index,
                                key: key.clone(),
                                value: value.clone(),
                            },
                            verification: exec::ExecEdgeAuthoritativeVerificationPlan {
                                key: key.clone(),
                                value,
                            },
                        }],
                        Err(indexed) => ir::AtLeast::try_from_vec(indexed)
                            .map(|values| exec::ExecCountCursorPlan::EdgeUniqueBatch {
                                index,
                                key: key.clone(),
                                values,
                            })
                            .into_iter()
                            .collect(),
                    }
                }
            };
            if null {
                cursors.push(exec::ExecCountCursorPlan::EdgeAuthoritativeScan(
                    exec::ExecEdgeAuthoritativeScanPredicate::NullEquality { key: key.clone() },
                ));
            }
            match cursors.len() {
                0 => exec::ExecCountPlan::Constant(0),
                _ => {
                    let driver = cursors.remove(0);
                    exec::ExecCountPlan::Stream(exec::ExecCountStreamPlan {
                        cursor: match ir::AtLeast::<_, 1>::try_from_vec(cursors) {
                            Some(rest) => exec::ExecCountCursorPlan::Union {
                                driver: Box::new(driver),
                                rest,
                            },
                            None => driver,
                        },
                        window,
                    })
                }
            }
        }
    })
}

fn node_cursor(
    source: &ir::NodeAccessPlan,
    rule: &optimizer::RuleInput<'_>,
) -> Result<exec::ExecCountCursorPlan, RuleRejection> {
    let identity = exec::ExecCountWindowPlan::identity();
    let plan = node_count_plans(source, identity, rule)?
        .into_iter()
        .next()
        .expect("node source produces a count plan");
    count_plan_cursor(plan)
}

fn edge_cursor(
    source: &ir::EdgeAccessPlan,
    rule: &optimizer::RuleInput<'_>,
) -> Result<exec::ExecCountCursorPlan, RuleRejection> {
    let identity = exec::ExecCountWindowPlan::identity();
    let plan = edge_count_plans(source, identity, rule)?
        .into_iter()
        .next()
        .expect("edge source produces a count plan");
    count_plan_cursor(plan)
}

fn access_cursor(
    access: &logical::AccessPath,
    rule: &optimizer::RuleInput<'_>,
) -> Result<exec::ExecCountCursorPlan, RuleRejection> {
    match access {
        logical::AccessPath::Node(path) => node_cursor(path.source().as_ref(), rule),
        logical::AccessPath::Edge(path) => edge_cursor(path.source().as_ref(), rule),
    }
}

fn access_stream_cursor(
    access: &logical::AccessStream,
    rule: &optimizer::RuleInput<'_>,
) -> Result<exec::ExecCountCursorPlan, RuleRejection> {
    match access {
        logical::AccessStream::Path(path) => access_cursor(path, rule),
        logical::AccessStream::Order(order) => Ok(exec::ExecCountCursorPlan::Order {
            input: Box::new(access_cursor(order.access(), rule)?),
            plan: ir::OrderPlan::ExplicitSort(order.ordering().clone()),
        }),
        logical::AccessStream::Distinct(distinct) => Ok(exec::ExecCountCursorPlan::Distinct {
            input: Box::new(access_cursor(distinct.access(), rule)?),
            plan: exec::ExecCountDistinctPlan::HashRows,
        }),
        logical::AccessStream::Window(window) => Ok(exec::ExecCountCursorPlan::Window {
            input: Box::new(access_cursor(window.access(), rule)?),
            window: static_window(window.window()),
        }),
        logical::AccessStream::Filter(filter) => Ok(exec::ExecCountCursorPlan::Filter {
            input: Box::new(access_cursor(filter.access(), rule)?),
            predicate: filter.predicate().clone(),
        }),
        logical::AccessStream::Pipeline(pipeline) => {
            if has_variable_write(pipeline.ops()) {
                return Err(rejection("count_cursor_crossed_variable_write_barrier"));
            }
            fold_cursor(access_cursor(pipeline.access(), rule)?, pipeline.ops())
        }
    }
}

fn count_plan_cursor(
    plan: exec::ExecCountPlan,
) -> Result<exec::ExecCountCursorPlan, RuleRejection> {
    match plan {
        exec::ExecCountPlan::Constant(0) => Ok(exec::ExecCountCursorPlan::EmptyRows),
        exec::ExecCountPlan::Constant(_) => Err(rejection("nonzero_constant_is_not_a_row_cursor")),
        exec::ExecCountPlan::NodeBitmap(plan) => {
            Ok(exec::ExecCountCursorPlan::NodeBitmap(plan.bitmap))
        }
        exec::ExecCountPlan::EdgeBitmap(plan) => {
            Ok(exec::ExecCountCursorPlan::EdgeBitmap(plan.bitmap))
        }
        exec::ExecCountPlan::NodeUnique(plan) => Ok(exec::ExecCountCursorPlan::NodeUnique {
            lookup: plan.lookup,
            verification: plan.verification,
        }),
        exec::ExecCountPlan::EdgeUnique(plan) => Ok(exec::ExecCountCursorPlan::EdgeUnique {
            lookup: plan.lookup,
            verification: plan.verification,
        }),
        // A range cursor streams only its driver, so an ordered
        // intersection's bitmap filters join it in one intersection cursor,
        // which the executor streams in range order; dropping them would
        // count every range match.
        exec::ExecCountPlan::NodeRange(plan) => Ok(match plan.membership {
            exec::ExecNodeRangeMembershipPlan::All => {
                exec::ExecCountCursorPlan::NodeRange(plan.driver)
            }
            exec::ExecNodeRangeMembershipPlan::BitmapFilters(filters) => {
                exec::ExecCountCursorPlan::Intersect {
                    driver: Box::new(exec::ExecCountCursorPlan::NodeRange(plan.driver)),
                    rest: filters.map(exec::ExecCountCursorPlan::NodeBitmap),
                }
            }
        }),
        exec::ExecCountPlan::EdgeRange(plan) => Ok(match plan.membership {
            exec::ExecEdgeRangeMembershipPlan::All => {
                exec::ExecCountCursorPlan::EdgeRange(plan.driver)
            }
            exec::ExecEdgeRangeMembershipPlan::BitmapFilters(filters) => {
                exec::ExecCountCursorPlan::Intersect {
                    driver: Box::new(exec::ExecCountCursorPlan::EdgeRange(plan.driver)),
                    rest: filters.map(exec::ExecCountCursorPlan::EdgeBitmap),
                }
            }
        }),
        exec::ExecCountPlan::NodeAuthoritativeScan(plan) => Ok(
            exec::ExecCountCursorPlan::NodeAuthoritativeScan(plan.predicate),
        ),
        exec::ExecCountPlan::EdgeAuthoritativeScan(plan) => Ok(
            exec::ExecCountCursorPlan::EdgeAuthoritativeScan(plan.predicate),
        ),
        exec::ExecCountPlan::NodePointReads { ids, .. } => {
            Ok(exec::ExecCountCursorPlan::NodePointReads(ids))
        }
        exec::ExecCountPlan::EdgePointReads { ids, .. } => {
            Ok(exec::ExecCountCursorPlan::EdgePointReads(ids))
        }
        exec::ExecCountPlan::NodeRuntimeInput { input, .. } => {
            Ok(exec::ExecCountCursorPlan::NodeRuntimeInput(input))
        }
        exec::ExecCountPlan::EdgeRuntimeInput { input, .. } => {
            Ok(exec::ExecCountCursorPlan::EdgeRuntimeInput(input))
        }
        exec::ExecCountPlan::RuntimeInput { input, .. } => {
            Ok(exec::ExecCountCursorPlan::RuntimeInput(input))
        }
        exec::ExecCountPlan::NodeFullScan { .. } => Ok(exec::ExecCountCursorPlan::NodeFullScan),
        exec::ExecCountPlan::EdgeFullScan { .. } => Ok(exec::ExecCountCursorPlan::EdgeFullScan),
        exec::ExecCountPlan::NodeLabelBitmap { label, .. } => {
            Ok(exec::ExecCountCursorPlan::NodeLabelBitmap(label))
        }
        exec::ExecCountPlan::EdgeLabelBitmap { label, .. } => {
            Ok(exec::ExecCountCursorPlan::EdgeLabelBitmap(label))
        }
        exec::ExecCountPlan::NodeVectorSearch(plan) => {
            Ok(exec::ExecCountCursorPlan::NodeVectorSearch {
                key: plan.key,
                index: plan.index,
                query_vector: plan.query_vector,
                k: plan.k,
            })
        }
        exec::ExecCountPlan::EdgeVectorSearch(plan) => {
            Ok(exec::ExecCountCursorPlan::EdgeVectorSearch {
                key: plan.key,
                index: plan.index,
                query_vector: plan.query_vector,
                k: plan.k,
            })
        }
        exec::ExecCountPlan::NodeTextSearch(plan) => {
            Ok(exec::ExecCountCursorPlan::NodeTextSearch {
                key: plan.key,
                index: plan.index,
                query_text: plan.query_text,
                k: plan.k,
            })
        }
        exec::ExecCountPlan::EdgeTextSearch(plan) => {
            Ok(exec::ExecCountCursorPlan::EdgeTextSearch {
                key: plan.key,
                index: plan.index,
                query_text: plan.query_text,
                k: plan.k,
            })
        }
        exec::ExecCountPlan::NodeDynamicEquality(plan) => {
            Ok(exec::ExecCountCursorPlan::NodeDynamicEquality {
                index: plan.index,
                key: plan.key,
                param: plan.param,
            })
        }
        exec::ExecCountPlan::EdgeDynamicEquality(plan) => {
            Ok(exec::ExecCountCursorPlan::EdgeDynamicEquality {
                index: plan.index,
                key: plan.key,
                param: plan.param,
            })
        }
        exec::ExecCountPlan::NodeDynamicMembership(plan) => {
            Ok(exec::ExecCountCursorPlan::NodeDynamicMembership {
                index: plan.index,
                key: plan.key,
                values: plan.values,
            })
        }
        exec::ExecCountPlan::EdgeDynamicMembership(plan) => {
            Ok(exec::ExecCountCursorPlan::EdgeDynamicMembership {
                index: plan.index,
                key: plan.key,
                values: plan.values,
            })
        }
        exec::ExecCountPlan::Stream(plan) => Ok(plan.cursor),
        exec::ExecCountPlan::InputRows { .. } => Ok(exec::ExecCountCursorPlan::InputRows),
        exec::ExecCountPlan::InputScalars { .. } => {
            Err(rejection("scalar_count_input_is_not_a_row_cursor"))
        }
    }
}

fn node_bitmap_set(
    children: &ir::AtLeast<ir::NodeAccessSourcePlan, 2>,
    union: bool,
    rule: &optimizer::RuleInput<'_>,
) -> Result<Option<exec::ExecNodeBitmapExpr>, RuleRejection> {
    let mut bitmaps = Vec::with_capacity(children.len());
    for child in children {
        let Some(bitmap) = node_bitmap_expr(child.as_ref(), rule)? else {
            return Ok(None);
        };
        bitmaps.push(bitmap);
    }
    if union && let Some(batch) = node_bitmap_batch(&bitmaps) {
        return Ok(Some(batch));
    }
    let driver = bitmaps.remove(0);
    let rest = ir::AtLeast::<_, 1>::try_from_vec(bitmaps)
        .expect("set source has at least two bitmap children");
    Ok(Some(if union {
        exec::ExecNodeBitmapExpr::Union {
            driver: Box::new(driver),
            rest,
        }
    } else {
        exec::ExecNodeBitmapExpr::Intersect {
            driver: Box::new(driver),
            rest,
        }
    }))
}

fn edge_bitmap_set(
    children: &ir::AtLeast<ir::EdgeAccessSourcePlan, 2>,
    union: bool,
    rule: &optimizer::RuleInput<'_>,
) -> Result<Option<exec::ExecEdgeBitmapExpr>, RuleRejection> {
    let mut bitmaps = Vec::with_capacity(children.len());
    for child in children {
        let Some(bitmap) = edge_bitmap_expr(child.as_ref(), rule)? else {
            return Ok(None);
        };
        bitmaps.push(bitmap);
    }
    if union && let Some(batch) = edge_bitmap_batch(&bitmaps) {
        return Ok(Some(batch));
    }
    let driver = bitmaps.remove(0);
    let rest = ir::AtLeast::<_, 1>::try_from_vec(bitmaps)
        .expect("set source has at least two bitmap children");
    Ok(Some(if union {
        exec::ExecEdgeBitmapExpr::Union {
            driver: Box::new(driver),
            rest,
        }
    } else {
        exec::ExecEdgeBitmapExpr::Intersect {
            driver: Box::new(driver),
            rest,
        }
    }))
}

fn node_bitmap_expr(
    source: &ir::NodeAccessPlan,
    rule: &optimizer::RuleInput<'_>,
) -> Result<Option<exec::ExecNodeBitmapExpr>, RuleRejection> {
    match source {
        ir::NodeAccessPlan::EqualityIndex { index, key, value }
            if index.uniqueness == catalog::IndexUniqueness::NonUnique =>
        {
            Ok(match classify_equality(value, rule)? {
                EqualityValue::Indexed(value) => Some(exec::ExecNodeBitmapExpr::PointRead {
                    index: index
                        .clone()
                        .try_into()
                        .expect("non-unique catalog metadata satisfies the bitmap wrapper"),
                    key: key.clone(),
                    value,
                }),
                EqualityValue::Set {
                    indexed,
                    null: false,
                } => match <[_; 1]>::try_from(indexed) {
                    Ok([value]) => Some(exec::ExecNodeBitmapExpr::PointRead {
                        index: index
                            .clone()
                            .try_into()
                            .expect("non-unique catalog metadata satisfies the bitmap wrapper"),
                        key: key.clone(),
                        value,
                    }),
                    Err(indexed) => ir::AtLeast::try_from_vec(indexed).map(|values| {
                        exec::ExecNodeBitmapExpr::BatchedUnionRead {
                            index: index
                                .clone()
                                .try_into()
                                .expect("non-unique catalog metadata satisfies the bitmap wrapper"),
                            key: key.clone(),
                            values,
                        }
                    }),
                },
                EqualityValue::AuthoritativeNull
                | EqualityValue::NonReflexive
                | EqualityValue::Dynamic(_)
                | EqualityValue::DynamicSet(_)
                | EqualityValue::Set { null: true, .. } => None,
            })
        }
        ir::NodeAccessPlan::Union(children) => node_bitmap_set(children, true, rule),
        ir::NodeAccessPlan::Intersect(children) => node_bitmap_set(children, false, rule),
        ir::NodeAccessPlan::Empty
        | ir::NodeAccessPlan::PointIds { .. }
        | ir::NodeAccessPlan::FromParam { .. }
        | ir::NodeAccessPlan::FromVar { .. }
        | ir::NodeAccessPlan::AllScan
        | ir::NodeAccessPlan::LabelScan { .. }
        | ir::NodeAccessPlan::EqualityIndex { .. }
        | ir::NodeAccessPlan::RangeIndex { .. }
        | ir::NodeAccessPlan::VectorSearch { .. }
        | ir::NodeAccessPlan::TextSearch { .. }
        | ir::NodeAccessPlan::ScanThenFilter { .. }
        | ir::NodeAccessPlan::SubstringFilter(_)
        | ir::NodeAccessPlan::BranchResidualUnion(_) => Ok(None),
    }
}

fn edge_bitmap_expr(
    source: &ir::EdgeAccessPlan,
    rule: &optimizer::RuleInput<'_>,
) -> Result<Option<exec::ExecEdgeBitmapExpr>, RuleRejection> {
    match source {
        ir::EdgeAccessPlan::EqualityIndex { index, key, value }
            if index.uniqueness == catalog::IndexUniqueness::NonUnique =>
        {
            Ok(match classify_equality(value, rule)? {
                EqualityValue::Indexed(value) => Some(exec::ExecEdgeBitmapExpr::PointRead {
                    index: index
                        .clone()
                        .try_into()
                        .expect("non-unique catalog metadata satisfies the bitmap wrapper"),
                    key: key.clone(),
                    value,
                }),
                EqualityValue::Set {
                    indexed,
                    null: false,
                } => match <[_; 1]>::try_from(indexed) {
                    Ok([value]) => Some(exec::ExecEdgeBitmapExpr::PointRead {
                        index: index
                            .clone()
                            .try_into()
                            .expect("non-unique catalog metadata satisfies the bitmap wrapper"),
                        key: key.clone(),
                        value,
                    }),
                    Err(indexed) => ir::AtLeast::try_from_vec(indexed).map(|values| {
                        exec::ExecEdgeBitmapExpr::BatchedUnionRead {
                            index: index
                                .clone()
                                .try_into()
                                .expect("non-unique catalog metadata satisfies the bitmap wrapper"),
                            key: key.clone(),
                            values,
                        }
                    }),
                },
                EqualityValue::AuthoritativeNull
                | EqualityValue::NonReflexive
                | EqualityValue::Dynamic(_)
                | EqualityValue::DynamicSet(_)
                | EqualityValue::Set { null: true, .. } => None,
            })
        }
        ir::EdgeAccessPlan::Union(children) => edge_bitmap_set(children, true, rule),
        ir::EdgeAccessPlan::Intersect(children) => edge_bitmap_set(children, false, rule),
        ir::EdgeAccessPlan::Empty
        | ir::EdgeAccessPlan::PointIds { .. }
        | ir::EdgeAccessPlan::FromParam { .. }
        | ir::EdgeAccessPlan::FromVar { .. }
        | ir::EdgeAccessPlan::AllScan
        | ir::EdgeAccessPlan::LabelScan { .. }
        | ir::EdgeAccessPlan::EqualityIndex { .. }
        | ir::EdgeAccessPlan::RangeIndex { .. }
        | ir::EdgeAccessPlan::VectorSearch { .. }
        | ir::EdgeAccessPlan::TextSearch { .. }
        | ir::EdgeAccessPlan::ScanThenFilter { .. }
        | ir::EdgeAccessPlan::SubstringFilter(_)
        | ir::EdgeAccessPlan::BranchResidualUnion(_) => Ok(None),
    }
}

fn node_bitmap_batch(bitmaps: &[exec::ExecNodeBitmapExpr]) -> Option<exec::ExecNodeBitmapExpr> {
    let exec::ExecNodeBitmapExpr::PointRead { index, key, value } = bitmaps.first()? else {
        return None;
    };
    let mut values = vec![value.clone()];
    for bitmap in &bitmaps[1..] {
        let exec::ExecNodeBitmapExpr::PointRead {
            index: next_index,
            key: next_key,
            value,
        } = bitmap
        else {
            return None;
        };
        if next_index != index || next_key != key {
            return None;
        }
        values.push(value.clone());
    }
    Some(exec::ExecNodeBitmapExpr::BatchedUnionRead {
        index: index.clone(),
        key: key.clone(),
        values: ir::AtLeast::<_, 2>::try_from_vec(values)
            .expect("bitmap batch comes from an at-least-two set"),
    })
}

fn edge_bitmap_batch(bitmaps: &[exec::ExecEdgeBitmapExpr]) -> Option<exec::ExecEdgeBitmapExpr> {
    let exec::ExecEdgeBitmapExpr::PointRead { index, key, value } = bitmaps.first()? else {
        return None;
    };
    let mut values = vec![value.clone()];
    for bitmap in &bitmaps[1..] {
        let exec::ExecEdgeBitmapExpr::PointRead {
            index: next_index,
            key: next_key,
            value,
        } = bitmap
        else {
            return None;
        };
        if next_index != index || next_key != key {
            return None;
        }
        values.push(value.clone());
    }
    Some(exec::ExecEdgeBitmapExpr::BatchedUnionRead {
        index: index.clone(),
        key: key.clone(),
        values: ir::AtLeast::<_, 2>::try_from_vec(values)
            .expect("bitmap batch comes from an at-least-two set"),
    })
}

fn node_set_cursor(
    children: &ir::AtLeast<ir::NodeAccessSourcePlan, 2>,
    union: bool,
    rule: &optimizer::RuleInput<'_>,
) -> Result<exec::ExecCountCursorPlan, RuleRejection> {
    let mut cursors = children
        .iter()
        .map(|child| node_cursor(child.as_ref(), rule))
        .collect::<Result<Vec<_>, _>>()?;
    let driver = cursors.remove(0);
    let rest = ir::AtLeast::<_, 1>::try_from_vec(cursors).expect("set has remaining children");
    Ok(if union {
        exec::ExecCountCursorPlan::Union {
            driver: Box::new(driver),
            rest,
        }
    } else {
        exec::ExecCountCursorPlan::Intersect {
            driver: Box::new(driver),
            rest,
        }
    })
}

fn edge_set_cursor(
    children: &ir::AtLeast<ir::EdgeAccessSourcePlan, 2>,
    union: bool,
    rule: &optimizer::RuleInput<'_>,
) -> Result<exec::ExecCountCursorPlan, RuleRejection> {
    let mut cursors = children
        .iter()
        .map(|child| edge_cursor(child.as_ref(), rule))
        .collect::<Result<Vec<_>, _>>()?;
    let driver = cursors.remove(0);
    let rest = ir::AtLeast::<_, 1>::try_from_vec(cursors).expect("set has remaining children");
    Ok(if union {
        exec::ExecCountCursorPlan::Union {
            driver: Box::new(driver),
            rest,
        }
    } else {
        exec::ExecCountCursorPlan::Intersect {
            driver: Box::new(driver),
            rest,
        }
    })
}

fn node_intersection_count_plans(
    children: &ir::AtLeast<ir::NodeAccessSourcePlan, 2>,
    window: exec::ExecCountWindowPlan,
    rule: &optimizer::RuleInput<'_>,
) -> Result<Vec<exec::ExecCountPlan>, RuleRejection> {
    let bitmaps = children
        .iter()
        .map(|child| node_bitmap_expr(child.as_ref(), rule))
        .collect::<Result<Option<Vec<_>>, _>>()?;
    if let Some(bitmaps) = bitmaps {
        let bitmaps = ir::AtLeast::<_, 1>::try_from_vec(bitmaps)
            .expect("an intersection has at least two bitmap children");
        return Ok(planner_selected_orders(
            &bitmaps,
            set_order_alternative_limit(rule.planner_limits),
        )
        .into_iter()
        .map(|order| {
            let (driver, rest) = order.into_first_and_rest();
            exec::ExecCountPlan::NodeBitmap(exec::ExecNodeBitmapCountPlan {
                bitmap: exec::ExecNodeBitmapExpr::Intersect {
                    driver: Box::new(driver),
                    rest: ir::AtLeast::try_from_vec(rest)
                        .expect("a bitmap intersection retains at least one child"),
                },
                window: window.clone(),
            })
        })
        .collect());
    }
    let mut alternatives = Vec::new();
    let alternative_limit = set_order_alternative_limit(rule.planner_limits);
    for (driver_index, child) in children.iter().enumerate() {
        if alternatives.len() >= alternative_limit {
            break;
        }
        let ir::NodeAccessPlan::RangeIndex {
            index, key, range, ..
        } = child.as_ref()
        else {
            continue;
        };
        let filters = children
            .iter()
            .enumerate()
            .filter(|(index, _)| *index != driver_index)
            .map(|(_, child)| node_bitmap_expr(child.as_ref(), rule))
            .collect::<Result<Option<Vec<_>>, _>>()?;
        let Some(filters) = filters else { continue };
        let filters = ir::AtLeast::<_, 1>::try_from_vec(filters)
            .expect("a range-driver intersection retains at least one bitmap filter");
        let remaining = alternative_limit.saturating_sub(alternatives.len());
        alternatives.extend(
            planner_selected_orders(&filters, remaining)
                .into_iter()
                .map(|filters| {
                    exec::ExecCountPlan::NodeRange(exec::ExecNodeRangeCountPlan {
                        driver: exec::ExecNodeVerifiedRangeScanPlan {
                            index: index.clone(),
                            key: key.clone(),
                            range: range.clone(),
                        },
                        membership: exec::ExecNodeRangeMembershipPlan::BitmapFilters(filters),
                        window: window.clone(),
                    })
                }),
        );
    }
    if alternatives.is_empty() {
        alternatives.push(exec::ExecCountPlan::Stream(exec::ExecCountStreamPlan {
            cursor: node_set_cursor(children, false, rule)?,
            window,
        }));
    }
    Ok(alternatives)
}

fn edge_intersection_count_plans(
    children: &ir::AtLeast<ir::EdgeAccessSourcePlan, 2>,
    window: exec::ExecCountWindowPlan,
    rule: &optimizer::RuleInput<'_>,
) -> Result<Vec<exec::ExecCountPlan>, RuleRejection> {
    let bitmaps = children
        .iter()
        .map(|child| edge_bitmap_expr(child.as_ref(), rule))
        .collect::<Result<Option<Vec<_>>, _>>()?;
    if let Some(bitmaps) = bitmaps {
        let bitmaps = ir::AtLeast::<_, 1>::try_from_vec(bitmaps)
            .expect("an intersection has at least two bitmap children");
        return Ok(planner_selected_orders(
            &bitmaps,
            set_order_alternative_limit(rule.planner_limits),
        )
        .into_iter()
        .map(|order| {
            let (driver, rest) = order.into_first_and_rest();
            exec::ExecCountPlan::EdgeBitmap(exec::ExecEdgeBitmapCountPlan {
                bitmap: exec::ExecEdgeBitmapExpr::Intersect {
                    driver: Box::new(driver),
                    rest: ir::AtLeast::try_from_vec(rest)
                        .expect("a bitmap intersection retains at least one child"),
                },
                window: window.clone(),
            })
        })
        .collect());
    }
    let mut alternatives = Vec::new();
    let alternative_limit = set_order_alternative_limit(rule.planner_limits);
    for (driver_index, child) in children.iter().enumerate() {
        if alternatives.len() >= alternative_limit {
            break;
        }
        let ir::EdgeAccessPlan::RangeIndex {
            index, key, range, ..
        } = child.as_ref()
        else {
            continue;
        };
        let filters = children
            .iter()
            .enumerate()
            .filter(|(index, _)| *index != driver_index)
            .map(|(_, child)| edge_bitmap_expr(child.as_ref(), rule))
            .collect::<Result<Option<Vec<_>>, _>>()?;
        let Some(filters) = filters else { continue };
        let filters = ir::AtLeast::<_, 1>::try_from_vec(filters)
            .expect("a range-driver intersection retains at least one bitmap filter");
        let remaining = alternative_limit.saturating_sub(alternatives.len());
        alternatives.extend(
            planner_selected_orders(&filters, remaining)
                .into_iter()
                .map(|filters| {
                    exec::ExecCountPlan::EdgeRange(exec::ExecEdgeRangeCountPlan {
                        driver: exec::ExecEdgeVerifiedRangeScanPlan {
                            index: index.clone(),
                            key: key.clone(),
                            range: range.clone(),
                        },
                        membership: exec::ExecEdgeRangeMembershipPlan::BitmapFilters(filters),
                        window: window.clone(),
                    })
                }),
        );
    }
    if alternatives.is_empty() {
        alternatives.push(exec::ExecCountPlan::Stream(exec::ExecCountStreamPlan {
            cursor: edge_set_cursor(children, false, rule)?,
            window,
        }));
    }
    Ok(alternatives)
}

fn set_order_alternative_limit(limits: &context::PlannerLimits) -> usize {
    match limits.max_index_union_branches {
        context::IndexUnionBranchLimit::Disabled => 1,
        context::IndexUnionBranchLimit::Limited(limit) => limit.get(),
    }
}

fn planner_selected_orders<T: Clone>(
    values: &ir::AtLeast<T, 1>,
    limit: usize,
) -> Vec<ir::AtLeast<T, 1>> {
    (0..values.len().min(limit))
        .map(|driver_index| {
            let mut order = values.as_ref().to_vec();
            let driver = order.remove(driver_index);
            order.insert(0, driver);
            ir::AtLeast::try_from_vec(order).expect("a planner-selected order stays non-empty")
        })
        .collect()
}

fn count_cost(
    plan: &exec::ExecCountPlan,
    stats: &context::StatsSnapshot,
    storage: &cost::StorageCostProfile,
) -> cost::CostVector {
    match plan {
        exec::ExecCountPlan::Constant(_) => cost::CostVector::ZERO,
        exec::ExecCountPlan::NodeBitmap(plan) => node_bitmap_cost(&plan.bitmap, stats, storage),
        exec::ExecCountPlan::EdgeBitmap(plan) => edge_bitmap_cost(&plan.bitmap, stats, storage),
        exec::ExecCountPlan::NodeUnique(plan) => storage.unique_equality_lookup(
            storage.unique_equality_rows(stats.node_eq_cardinality.get(&plan.lookup.key).copied()),
        ),
        exec::ExecCountPlan::EdgeUnique(plan) => storage.unique_equality_lookup(
            storage.unique_equality_rows(stats.edge_eq_cardinality.get(&plan.lookup.key).copied()),
        ),
        exec::ExecCountPlan::NodeRange(plan) => node_range_count_cost(plan, stats, storage),
        exec::ExecCountPlan::EdgeRange(plan) => edge_range_count_cost(plan, stats, storage),
        exec::ExecCountPlan::NodeAuthoritativeScan(plan) => {
            storage.null_equality_scan(node_scan_rows(&plan.predicate, stats, storage))
        }
        exec::ExecCountPlan::EdgeAuthoritativeScan(plan) => {
            storage.null_equality_scan(edge_scan_rows(&plan.predicate, stats, storage))
        }
        exec::ExecCountPlan::NodePointReads { ids, .. }
        | exec::ExecCountPlan::EdgePointReads { ids, .. } => {
            storage.point_gets(properties::PositiveUsize::at_least_one(ids.as_ref().len()))
        }
        exec::ExecCountPlan::NodeRuntimeInput { .. }
        | exec::ExecCountPlan::EdgeRuntimeInput { .. }
        | exec::ExecCountPlan::RuntimeInput { .. }
        | exec::ExecCountPlan::InputRows { .. }
        | exec::ExecCountPlan::InputScalars { .. } => storage.source_inject(),
        exec::ExecCountPlan::NodeFullScan { .. } | exec::ExecCountPlan::EdgeFullScan { .. } => {
            storage.range_scan(storage.default_unknown_scan_rows)
        }
        exec::ExecCountPlan::NodeLabelBitmap { label, .. } => storage.range_scan(
            stats
                .node_label_cardinality
                .get(label)
                .copied()
                .map_or(storage.default_unknown_scan_rows, cost::EstimatedRows::rows),
        ),
        exec::ExecCountPlan::EdgeLabelBitmap { label, .. } => storage.range_scan(
            stats
                .edge_label_cardinality
                .get(label)
                .copied()
                .map_or(storage.default_unknown_scan_rows, cost::EstimatedRows::rows),
        ),
        exec::ExecCountPlan::NodeVectorSearch(_)
        | exec::ExecCountPlan::EdgeVectorSearch(_)
        | exec::ExecCountPlan::NodeTextSearch(_)
        | exec::ExecCountPlan::EdgeTextSearch(_) => {
            storage.range_scan(storage.default_unknown_scan_rows)
        }
        exec::ExecCountPlan::NodeDynamicEquality(_)
        | exec::ExecCountPlan::EdgeDynamicEquality(_)
        | exec::ExecCountPlan::NodeDynamicMembership(_)
        | exec::ExecCountPlan::EdgeDynamicMembership(_) => storage
            .bitmap_equality_lookup(storage.default_equality_index_rows)
            .serial(storage.null_equality_scan(storage.default_unknown_scan_rows)),
        exec::ExecCountPlan::Stream(plan) => cursor_cost(&plan.cursor, stats, storage),
    }
}

fn node_bitmap_cost(
    bitmap: &exec::ExecNodeBitmapExpr,
    stats: &context::StatsSnapshot,
    storage: &cost::StorageCostProfile,
) -> cost::CostVector {
    match bitmap {
        exec::ExecNodeBitmapExpr::PointRead { key, .. } => {
            storage.bitmap_equality_lookup(stats.node_eq_cardinality.get(key).copied().map_or(
                storage.default_equality_index_rows,
                cost::EstimatedRows::rows,
            ))
        }
        exec::ExecNodeBitmapExpr::BatchedUnionRead { key, values, .. } => {
            let rows = stats.node_eq_cardinality.get(key).copied().map_or(
                storage.default_equality_index_rows,
                cost::EstimatedRows::rows,
            );
            storage.bitmap_equality_batch(
                properties::PositiveUsize::at_least_one(values.len()),
                cost::EstimatedRows::rows(rows.as_rows().saturating_mul(values.len() as u64)),
            )
        }
        // The count program reads set children concurrently, then combines
        // every child's rows once.
        exec::ExecNodeBitmapExpr::Union { driver, rest }
        | exec::ExecNodeBitmapExpr::Intersect { driver, rest } => {
            let children = core::iter::once(driver.as_ref())
                .chain(rest.iter())
                .collect::<Vec<_>>();
            let costs = children
                .iter()
                .map(|child| node_bitmap_cost(child, stats, storage))
                .collect::<Vec<_>>();
            let input_rows = children.iter().fold(0_u64, |rows, child| {
                rows.saturating_add(node_bitmap_rows(child, stats, storage).as_rows())
            });
            storage
                .parallel_reads(&costs)
                .serial(storage.secondary_set_operation(cost::EstimatedRows::rows(input_rows)))
        }
    }
}

fn edge_bitmap_cost(
    bitmap: &exec::ExecEdgeBitmapExpr,
    stats: &context::StatsSnapshot,
    storage: &cost::StorageCostProfile,
) -> cost::CostVector {
    match bitmap {
        exec::ExecEdgeBitmapExpr::PointRead { key, .. } => {
            storage.bitmap_equality_lookup(stats.edge_eq_cardinality.get(key).copied().map_or(
                storage.default_equality_index_rows,
                cost::EstimatedRows::rows,
            ))
        }
        exec::ExecEdgeBitmapExpr::BatchedUnionRead { key, values, .. } => {
            let rows = stats.edge_eq_cardinality.get(key).copied().map_or(
                storage.default_equality_index_rows,
                cost::EstimatedRows::rows,
            );
            storage.bitmap_equality_batch(
                properties::PositiveUsize::at_least_one(values.len()),
                cost::EstimatedRows::rows(rows.as_rows().saturating_mul(values.len() as u64)),
            )
        }
        // The count program reads set children concurrently, then combines
        // every child's rows once.
        exec::ExecEdgeBitmapExpr::Union { driver, rest }
        | exec::ExecEdgeBitmapExpr::Intersect { driver, rest } => {
            let children = core::iter::once(driver.as_ref())
                .chain(rest.iter())
                .collect::<Vec<_>>();
            let costs = children
                .iter()
                .map(|child| edge_bitmap_cost(child, stats, storage))
                .collect::<Vec<_>>();
            let input_rows = children.iter().fold(0_u64, |rows, child| {
                rows.saturating_add(edge_bitmap_rows(child, stats, storage).as_rows())
            });
            storage
                .parallel_reads(&costs)
                .serial(storage.secondary_set_operation(cost::EstimatedRows::rows(input_rows)))
        }
    }
}

fn node_bitmap_rows(
    bitmap: &exec::ExecNodeBitmapExpr,
    stats: &context::StatsSnapshot,
    storage: &cost::StorageCostProfile,
) -> cost::EstimatedRows {
    match bitmap {
        exec::ExecNodeBitmapExpr::PointRead { key, .. } => {
            storage.equality_index_rows(stats.node_eq_cardinality.get(key).copied())
        }
        exec::ExecNodeBitmapExpr::BatchedUnionRead { key, values, .. } => {
            let rows = storage
                .equality_index_rows(stats.node_eq_cardinality.get(key).copied())
                .as_rows();
            cost::EstimatedRows::rows(rows.saturating_mul(values.len() as u64))
        }
        exec::ExecNodeBitmapExpr::Union { driver, rest } => {
            let rows = rest.iter().fold(
                node_bitmap_rows(driver, stats, storage).as_rows(),
                |rows, child| {
                    rows.saturating_add(node_bitmap_rows(child, stats, storage).as_rows())
                },
            );
            cost::EstimatedRows::rows(rows)
        }
        exec::ExecNodeBitmapExpr::Intersect { driver, rest } => {
            let rows = rest.iter().fold(
                node_bitmap_rows(driver, stats, storage).as_rows(),
                |rows, child| rows.min(node_bitmap_rows(child, stats, storage).as_rows()),
            );
            cost::EstimatedRows::rows(rows)
        }
    }
}

fn edge_bitmap_rows(
    bitmap: &exec::ExecEdgeBitmapExpr,
    stats: &context::StatsSnapshot,
    storage: &cost::StorageCostProfile,
) -> cost::EstimatedRows {
    match bitmap {
        exec::ExecEdgeBitmapExpr::PointRead { key, .. } => {
            storage.equality_index_rows(stats.edge_eq_cardinality.get(key).copied())
        }
        exec::ExecEdgeBitmapExpr::BatchedUnionRead { key, values, .. } => {
            let rows = storage
                .equality_index_rows(stats.edge_eq_cardinality.get(key).copied())
                .as_rows();
            cost::EstimatedRows::rows(rows.saturating_mul(values.len() as u64))
        }
        exec::ExecEdgeBitmapExpr::Union { driver, rest } => {
            let rows = rest.iter().fold(
                edge_bitmap_rows(driver, stats, storage).as_rows(),
                |rows, child| {
                    rows.saturating_add(edge_bitmap_rows(child, stats, storage).as_rows())
                },
            );
            cost::EstimatedRows::rows(rows)
        }
        exec::ExecEdgeBitmapExpr::Intersect { driver, rest } => {
            let rows = rest.iter().fold(
                edge_bitmap_rows(driver, stats, storage).as_rows(),
                |rows, child| rows.min(edge_bitmap_rows(child, stats, storage).as_rows()),
            );
            cost::EstimatedRows::rows(rows)
        }
    }
}

fn node_range_count_cost(
    plan: &exec::ExecNodeRangeCountPlan,
    stats: &context::StatsSnapshot,
    storage: &cost::StorageCostProfile,
) -> cost::CostVector {
    let driver_rows = stats
        .node_range_cardinality
        .get(&plan.driver.key)
        .copied()
        .map_or(storage.default_range_index_rows, cost::EstimatedRows::rows);
    let filters = match &plan.membership {
        exec::ExecNodeRangeMembershipPlan::All => Vec::new(),
        exec::ExecNodeRangeMembershipPlan::BitmapFilters(filters) => filters
            .iter()
            .map(|filter| {
                (
                    node_bitmap_cost(filter, stats, storage),
                    node_bitmap_rows(filter, stats, storage),
                )
            })
            .collect(),
    };
    verified_range_count_cost(driver_rows, &filters, &plan.window, storage)
}

fn edge_range_count_cost(
    plan: &exec::ExecEdgeRangeCountPlan,
    stats: &context::StatsSnapshot,
    storage: &cost::StorageCostProfile,
) -> cost::CostVector {
    let driver_rows = stats
        .edge_range_cardinality
        .get(&plan.driver.key)
        .copied()
        .map_or(storage.default_range_index_rows, cost::EstimatedRows::rows);
    let filters = match &plan.membership {
        exec::ExecEdgeRangeMembershipPlan::All => Vec::new(),
        exec::ExecEdgeRangeMembershipPlan::BitmapFilters(filters) => filters
            .iter()
            .map(|filter| {
                (
                    edge_bitmap_cost(filter, stats, storage),
                    edge_bitmap_rows(filter, stats, storage),
                )
            })
            .collect(),
    };
    verified_range_count_cost(driver_rows, &filters, &plan.window, storage)
}

fn verified_range_count_cost(
    driver_rows: cost::EstimatedRows,
    filters: &[(cost::CostVector, cost::EstimatedRows)],
    window: &exec::ExecCountWindowPlan,
    storage: &cost::StorageCostProfile,
) -> cost::CostVector {
    let accepted_rows = filters
        .iter()
        .fold(driver_rows.as_rows(), |rows, (_, filter)| {
            apply_membership_selectivity(rows, filter.as_rows(), driver_rows.as_rows())
        });
    let scanned_rows = static_window_threshold(window).map_or(driver_rows.as_rows(), |threshold| {
        if threshold == 0 {
            return 0;
        }
        if accepted_rows == 0 {
            return driver_rows.as_rows();
        }
        let threshold = u64::try_from(threshold).unwrap_or(u64::MAX);
        threshold
            .saturating_mul(driver_rows.as_rows())
            .saturating_add(accepted_rows.saturating_sub(1))
            .checked_div(accepted_rows)
            .unwrap_or(u64::MAX)
            .min(driver_rows.as_rows())
    });
    // Bitmap filters are read concurrently before the driver scan.
    let mut total = storage.parallel_reads(
        &filters
            .iter()
            .map(|(filter, _)| *filter)
            .collect::<Vec<_>>(),
    );
    if scanned_rows > 0 {
        total =
            total.serial(storage.secondary_range_lookup(cost::EstimatedRows::rows(scanned_rows)));
    }
    let mut candidates = scanned_rows;
    for (_, filter_rows) in filters {
        total =
            total.serial(storage.secondary_set_operation(cost::EstimatedRows::rows(candidates)));
        candidates =
            apply_membership_selectivity(candidates, filter_rows.as_rows(), driver_rows.as_rows());
    }
    total
}

fn apply_membership_selectivity(rows: u64, filter_rows: u64, driver_rows: u64) -> u64 {
    if driver_rows == 0 {
        return 0;
    }
    let filter_rows = filter_rows.min(driver_rows);
    let numerator = u128::from(rows).saturating_mul(u128::from(filter_rows));
    let rounded = numerator.saturating_add(u128::from(driver_rows.saturating_sub(1)))
        / u128::from(driver_rows);
    u64::try_from(rounded).unwrap_or(u64::MAX)
}

fn static_window_threshold(window: &exec::ExecCountWindowPlan) -> Option<usize> {
    let exec::ExecCountTake::AtMost(take) = &window.take else {
        return None;
    };
    let skip = window.skip.evaluate(&mut |_| Err(())).ok()?;
    let take = take.evaluate(&mut |_| Err(())).ok()?;
    Some(skip.saturating_add(take))
}

fn cursor_cost(
    cursor: &exec::ExecCountCursorPlan,
    stats: &context::StatsSnapshot,
    storage: &cost::StorageCostProfile,
) -> cost::CostVector {
    match cursor {
        exec::ExecCountCursorPlan::EmptyRows => cost::CostVector::ZERO,
        exec::ExecCountCursorPlan::InputRows
        | exec::ExecCountCursorPlan::NodeRuntimeInput(_)
        | exec::ExecCountCursorPlan::EdgeRuntimeInput(_)
        | exec::ExecCountCursorPlan::RuntimeInput(_) => storage.source_inject(),
        exec::ExecCountCursorPlan::NodeBitmap(bitmap) => node_bitmap_cost(bitmap, stats, storage),
        exec::ExecCountCursorPlan::EdgeBitmap(bitmap) => edge_bitmap_cost(bitmap, stats, storage),
        exec::ExecCountCursorPlan::NodeUnique { lookup, .. } => storage.unique_equality_lookup(
            storage.unique_equality_rows(stats.node_eq_cardinality.get(&lookup.key).copied()),
        ),
        exec::ExecCountCursorPlan::EdgeUnique { lookup, .. } => storage.unique_equality_lookup(
            storage.unique_equality_rows(stats.edge_eq_cardinality.get(&lookup.key).copied()),
        ),
        exec::ExecCountCursorPlan::NodeUniqueBatch { values, .. }
        | exec::ExecCountCursorPlan::EdgeUniqueBatch { values, .. } => storage
            .unique_equality_batch(
                properties::PositiveUsize::at_least_one(values.len()),
                cost::EstimatedRows::rows(values.len() as u64),
            ),
        exec::ExecCountCursorPlan::NodeRange(plan) => storage.secondary_range_lookup(
            stats
                .node_range_cardinality
                .get(&plan.key)
                .copied()
                .map_or(storage.default_range_index_rows, cost::EstimatedRows::rows),
        ),
        exec::ExecCountCursorPlan::EdgeRange(plan) => storage.secondary_range_lookup(
            stats
                .edge_range_cardinality
                .get(&plan.key)
                .copied()
                .map_or(storage.default_range_index_rows, cost::EstimatedRows::rows),
        ),
        exec::ExecCountCursorPlan::NodeAuthoritativeScan(predicate) => {
            storage.null_equality_scan(node_scan_rows(predicate, stats, storage))
        }
        exec::ExecCountCursorPlan::EdgeAuthoritativeScan(predicate) => {
            storage.null_equality_scan(edge_scan_rows(predicate, stats, storage))
        }
        exec::ExecCountCursorPlan::NodePointReads(ids)
        | exec::ExecCountCursorPlan::EdgePointReads(ids) => {
            storage.point_gets(properties::PositiveUsize::at_least_one(ids.as_ref().len()))
        }
        exec::ExecCountCursorPlan::NodeFullScan | exec::ExecCountCursorPlan::EdgeFullScan => {
            storage.range_scan(storage.default_unknown_scan_rows)
        }
        exec::ExecCountCursorPlan::NodeLabelBitmap(label) => storage.range_scan(
            stats
                .node_label_cardinality
                .get(label)
                .copied()
                .map_or(storage.default_unknown_scan_rows, cost::EstimatedRows::rows),
        ),
        exec::ExecCountCursorPlan::EdgeLabelBitmap(label) => storage.range_scan(
            stats
                .edge_label_cardinality
                .get(label)
                .copied()
                .map_or(storage.default_unknown_scan_rows, cost::EstimatedRows::rows),
        ),
        exec::ExecCountCursorPlan::NodeVectorSearch { .. }
        | exec::ExecCountCursorPlan::EdgeVectorSearch { .. }
        | exec::ExecCountCursorPlan::NodeTextSearch { .. }
        | exec::ExecCountCursorPlan::EdgeTextSearch { .. } => {
            storage.range_scan(storage.default_unknown_scan_rows)
        }
        exec::ExecCountCursorPlan::NodeDynamicEquality { .. }
        | exec::ExecCountCursorPlan::EdgeDynamicEquality { .. }
        | exec::ExecCountCursorPlan::NodeDynamicMembership { .. }
        | exec::ExecCountCursorPlan::EdgeDynamicMembership { .. } => storage
            .bitmap_equality_lookup(storage.default_equality_index_rows)
            .serial(storage.null_equality_scan(storage.default_unknown_scan_rows)),
        // The executor reads a set of ID leaves concurrently and combines
        // their bitmaps; point IDs cost one batched existence read. An
        // intersection reads its null equalities after the other children,
        // one at a time, so they verify only the rows the others keep.
        exec::ExecCountCursorPlan::Union { driver, rest }
        | exec::ExecCountCursorPlan::Intersect { driver, rest }
            if count_id_set(cursor) =>
        {
            let (nulls, others): (Vec<_>, Vec<_>) = core::iter::once(driver.as_ref())
                .chain(rest.iter())
                .partition(|child| {
                    matches!(cursor, exec::ExecCountCursorPlan::Intersect { .. })
                        && matches!(
                            child,
                            exec::ExecCountCursorPlan::NodeAuthoritativeScan(
                                exec::ExecNodeAuthoritativeScanPredicate::NullEquality { .. }
                            ) | exec::ExecCountCursorPlan::EdgeAuthoritativeScan(
                                exec::ExecEdgeAuthoritativeScanPredicate::NullEquality { .. }
                            )
                        )
                });
            let child_cost = |child: &exec::ExecCountCursorPlan| match child {
                exec::ExecCountCursorPlan::NodePointReads(ids)
                | exec::ExecCountCursorPlan::EdgePointReads(ids) => storage.multi_get(
                    properties::PositiveUsize::at_least_one(ids.as_ref().len()),
                    properties::KeyLocality::Sparse,
                ),
                child => cursor_cost(child, stats, storage),
            };
            storage
                .parallel_reads(&others.into_iter().map(child_cost).collect::<Vec<_>>())
                .serial(
                    nulls
                        .into_iter()
                        .map(child_cost)
                        .fold(cost::CostVector::ZERO, cost::CostVector::serial),
                )
                .serial(storage.secondary_set_operation(storage.default_unknown_scan_rows))
        }
        exec::ExecCountCursorPlan::Union { driver, rest }
        | exec::ExecCountCursorPlan::Intersect { driver, rest } => {
            rest.iter()
                .fold(cursor_cost(driver, stats, storage), |cost, child| {
                    cost.serial(cursor_cost(child, stats, storage))
                        .serial(storage.secondary_set_operation(storage.default_unknown_scan_rows))
                })
        }
        exec::ExecCountCursorPlan::Filter { input, .. }
        | exec::ExecCountCursorPlan::Grep { input, .. } => cursor_cost(input, stats, storage)
            .serial(storage.stored_predicate_filter(storage.default_unknown_scan_rows)),
        // Priced as the scan of its scope it may choose at runtime, the
        // filter over the scope's own cursor: the index only ever spares
        // rows.
        exec::ExecCountCursorPlan::NodeSubstring { scope, .. } => {
            let scope = match scope {
                exec::ExecNodeSubstringScope::Label(label) => {
                    exec::ExecCountCursorPlan::NodeLabelBitmap(label.clone())
                }
                exec::ExecNodeSubstringScope::Set(set) => node_set_scope_cursor(set),
            };
            cursor_cost(&scope, stats, storage)
                .serial(storage.stored_predicate_filter(storage.default_unknown_scan_rows))
        }
        exec::ExecCountCursorPlan::EdgeSubstring { scope, .. } => {
            let scope = match scope {
                exec::ExecEdgeSubstringScope::Label(label) => {
                    exec::ExecCountCursorPlan::EdgeLabelBitmap(label.clone())
                }
                exec::ExecEdgeSubstringScope::Set(set) => edge_set_scope_cursor(set),
            };
            cursor_cost(&scope, stats, storage)
                .serial(storage.stored_predicate_filter(storage.default_unknown_scan_rows))
        }
        exec::ExecCountCursorPlan::IndexMembership { input, plan } => {
            // A count cursor proves no bound on its input and prices every
            // operator at the unknown-input default; an index set holds the
            // default equality rows.
            let (set, label_domain, matches) = match &plan.set {
                exec::ExecNodeMembershipSet::Index {
                    label,
                    outside_label,
                    ..
                } => (
                    storage.bitmap_equality_lookup(storage.default_equality_index_rows),
                    super::membership_label_domain_cost(*outside_label, label, stats, storage),
                    storage.default_equality_index_rows,
                ),
                exec::ExecNodeMembershipSet::Labels(labels) => {
                    let (set, matches) = super::membership_labels_cost(labels, stats, storage);
                    (set, None, matches)
                }
            };
            cursor_cost(input, stats, storage).serial(storage.index_membership_filter(
                set,
                label_domain.map(|(read, label_rows)| cost::MembershipLabelDomain {
                    read,
                    label_rows,
                    predicate: plan.predicate.predicate(),
                }),
                plan.residual.as_ref().map(AsRef::as_ref),
                storage.default_unknown_scan_rows,
                matches,
            ))
        }
        exec::ExecCountCursorPlan::Window { input, .. } => cursor_cost(input, stats, storage),
        exec::ExecCountCursorPlan::Order { input, .. } => cursor_cost(input, stats, storage)
            .serial(storage.explicit_sort(storage.default_unknown_scan_rows)),
        exec::ExecCountCursorPlan::Expand { input, .. }
        | exec::ExecCountCursorPlan::VectorSearch { input, .. }
        | exec::ExecCountCursorPlan::TextSearch { input, .. }
        | exec::ExecCountCursorPlan::Variable { input, .. }
        | exec::ExecCountCursorPlan::Distinct { input, .. } => cursor_cost(input, stats, storage)
            .serial(storage.stream_operator(storage.default_unknown_scan_rows)),
    }
}

/// The count cursor [`node_cursor`] gives the IR scope that lowers to a
/// substring filter's index-only scope `set`, so a substring count costs the
/// filter it replaced. A set whose children are all bitmaps is one bitmap
/// program, as [`node_bitmap_set`] reads it. Only costing uses it.
fn node_set_scope_cursor(set: &exec::ExecNodeSecondarySetPlan) -> exec::ExecCountCursorPlan {
    use exec::{ExecCountCursorPlan as C, ExecNodeBitmapExpr as B, ExecNodeSecondarySetPlan as S};
    let set_of = |driver: &S, rest: &ir::AtLeast<S, 1>, union: bool| {
        let driver = node_set_scope_cursor(driver);
        let rest = rest.map_ref(node_set_scope_cursor);
        let bitmaps = core::iter::once(&driver)
            .chain(rest.iter())
            .map(|child| match child {
                C::NodeBitmap(bitmap) => Some(bitmap.clone()),
                _ => None,
            })
            .collect::<Option<Vec<_>>>();
        match (bitmaps, union) {
            (Some(mut bitmaps), _) => {
                let driver = Box::new(bitmaps.remove(0));
                let rest = ir::AtLeast::try_from_vec(bitmaps)
                    .expect("a secondary set has at least two children");
                C::NodeBitmap(match union {
                    true => B::Union { driver, rest },
                    false => B::Intersect { driver, rest },
                })
            }
            (None, true) => C::Union {
                driver: Box::new(driver),
                rest,
            },
            (None, false) => C::Intersect {
                driver: Box::new(driver),
                rest,
            },
        }
    };
    let range = |range: &exec::ExecNodeSecondaryRangePlan| {
        C::NodeRange(exec::ExecNodeVerifiedRangeScanPlan {
            index: range.index.clone(),
            key: range.key.clone(),
            range: range.range.clone(),
        })
    };
    match set {
        S::Empty => C::EmptyRows,
        S::Bitmap(bitmap) => C::NodeBitmap(bitmap.clone()),
        S::UniqueUnion { index, key, values } => C::NodeUniqueBatch {
            index: index.clone(),
            key: key.clone(),
            values: values.clone(),
        },
        S::Unique {
            lookup,
            verification,
        } => C::NodeUnique {
            lookup: lookup.clone(),
            verification: verification.clone(),
        },
        S::AuthoritativeScan(predicate) => C::NodeAuthoritativeScan(predicate.clone()),
        S::DynamicEquality { index, key, param } => C::NodeDynamicEquality {
            index: index.clone(),
            key: key.clone(),
            param: param.clone(),
        },
        S::DynamicMembership { index, key, values } => C::NodeDynamicMembership {
            index: index.clone(),
            key: key.clone(),
            values: values.clone(),
        },
        S::Range(plan) => range(plan),
        S::Intersect { driver, rest } => set_of(driver, rest, false),
        S::Union { driver, rest } => set_of(driver, rest, true),
        S::OrderedIntersect { driver, filters } => C::Intersect {
            driver: Box::new(range(driver)),
            rest: filters.map_ref(node_set_scope_cursor),
        },
    }
}

/// The edge counterpart of [`node_set_scope_cursor`].
fn edge_set_scope_cursor(set: &exec::ExecEdgeSecondarySetPlan) -> exec::ExecCountCursorPlan {
    use exec::{ExecCountCursorPlan as C, ExecEdgeBitmapExpr as B, ExecEdgeSecondarySetPlan as S};
    let set_of = |driver: &S, rest: &ir::AtLeast<S, 1>, union: bool| {
        let driver = edge_set_scope_cursor(driver);
        let rest = rest.map_ref(edge_set_scope_cursor);
        let bitmaps = core::iter::once(&driver)
            .chain(rest.iter())
            .map(|child| match child {
                C::EdgeBitmap(bitmap) => Some(bitmap.clone()),
                _ => None,
            })
            .collect::<Option<Vec<_>>>();
        match (bitmaps, union) {
            (Some(mut bitmaps), _) => {
                let driver = Box::new(bitmaps.remove(0));
                let rest = ir::AtLeast::try_from_vec(bitmaps)
                    .expect("a secondary set has at least two children");
                C::EdgeBitmap(match union {
                    true => B::Union { driver, rest },
                    false => B::Intersect { driver, rest },
                })
            }
            (None, true) => C::Union {
                driver: Box::new(driver),
                rest,
            },
            (None, false) => C::Intersect {
                driver: Box::new(driver),
                rest,
            },
        }
    };
    let range = |range: &exec::ExecEdgeSecondaryRangePlan| {
        C::EdgeRange(exec::ExecEdgeVerifiedRangeScanPlan {
            index: range.index.clone(),
            key: range.key.clone(),
            range: range.range.clone(),
        })
    };
    match set {
        S::Empty => C::EmptyRows,
        S::Bitmap(bitmap) => C::EdgeBitmap(bitmap.clone()),
        S::UniqueUnion { index, key, values } => C::EdgeUniqueBatch {
            index: index.clone(),
            key: key.clone(),
            values: values.clone(),
        },
        S::Unique {
            lookup,
            verification,
        } => C::EdgeUnique {
            lookup: lookup.clone(),
            verification: verification.clone(),
        },
        S::AuthoritativeScan(predicate) => C::EdgeAuthoritativeScan(predicate.clone()),
        S::DynamicEquality { index, key, param } => C::EdgeDynamicEquality {
            index: index.clone(),
            key: key.clone(),
            param: param.clone(),
        },
        S::DynamicMembership { index, key, values } => C::EdgeDynamicMembership {
            index: index.clone(),
            key: key.clone(),
            values: values.clone(),
        },
        S::Range(plan) => range(plan),
        S::Intersect { driver, rest } => set_of(driver, rest, false),
        S::Union { driver, rest } => set_of(driver, rest, true),
        S::OrderedIntersect { driver, filters } => C::Intersect {
            driver: Box::new(range(driver)),
            rest: filters.map_ref(edge_set_scope_cursor),
        },
    }
}

/// Whether `cursor` is made only of ID leaves of one element kind (point
/// reads, runtime inputs, text-search results, and index, range, label and
/// null-equality sets), unions and intersections of them included. The
/// executor counts such a cursor on ID bitmaps, never building a row.
fn count_id_set(cursor: &exec::ExecCountCursorPlan) -> bool {
    fn element(cursor: &exec::ExecCountCursorPlan) -> Option<properties::ElementKind> {
        use exec::ExecCountCursorPlan as C;
        match cursor {
            C::Union { driver, rest } | C::Intersect { driver, rest } => {
                let kind = element(driver)?;
                rest.iter()
                    .all(|child| element(child) == Some(kind))
                    .then_some(kind)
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
            | C::NodeTextSearch { .. } => Some(properties::ElementKind::Node),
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
            | C::EdgeTextSearch { .. } => Some(properties::ElementKind::Edge),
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
    element(cursor).is_some()
}

fn node_scan_rows(
    predicate: &exec::ExecNodeAuthoritativeScanPredicate,
    stats: &context::StatsSnapshot,
    storage: &cost::StorageCostProfile,
) -> cost::EstimatedRows {
    match predicate {
        exec::ExecNodeAuthoritativeScanPredicate::NullEquality { key } => stats
            .node_label_cardinality
            .get(&key.label)
            .copied()
            .map_or(storage.default_unknown_scan_rows, cost::EstimatedRows::rows),
        exec::ExecNodeAuthoritativeScanPredicate::Predicate(_) => storage.default_unknown_scan_rows,
    }
}

fn edge_scan_rows(
    predicate: &exec::ExecEdgeAuthoritativeScanPredicate,
    stats: &context::StatsSnapshot,
    storage: &cost::StorageCostProfile,
) -> cost::EstimatedRows {
    match predicate {
        exec::ExecEdgeAuthoritativeScanPredicate::NullEquality { key } => stats
            .edge_label_cardinality
            .get(&key.label)
            .copied()
            .map_or(storage.default_unknown_scan_rows, cost::EstimatedRows::rows),
        exec::ExecEdgeAuthoritativeScanPredicate::Predicate(_) => storage.default_unknown_scan_rows,
    }
}

fn rejection(reason: &'static str) -> RuleRejection {
    RuleRejection::new(reason).expect("cardinality rejection reasons are non-empty")
}

#[cfg(test)]
mod tests;
