//! Canonical non-empty stream-pipeline operator storage.

use serde::de::Error as DeError;
use serde::{Deserialize, Deserializer, Serialize};

use super::validation::validate_stream_pipeline_ops;
use super::StreamPipelineOp;
use crate::ir;

/// Validated, canonical, non-empty stream-pipeline operators.
///
/// Every filter runs as early as its rows allow: it sits in front of each
/// directly preceding operator it can run before (see
/// [`StreamPipelineOp::filter_runs_first`]), so a filter written after
/// `dedup()`, `orderBy()` or `bind()` reaches the source and its indexes.
/// Contiguous filter runs are then stored as one flat conjunction. Every
/// other operator terminates the current run, so canonicalization never
/// moves a predicate across a semantic boundary.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(transparent)]
pub(in crate::logical) struct CanonicalStreamPipelineOps(ir::AtLeast<StreamPipelineOp, 1>);

impl CanonicalStreamPipelineOps {
    pub(in crate::logical) fn new(ops: ir::AtLeast<StreamPipelineOp, 1>) -> Option<Self> {
        let ops = canonicalize_stream_pipeline_ops(ops.into_iter().collect());
        validate_stream_pipeline_ops(&ops)?;
        Some(Self(ir::AtLeast::try_from_vec(ops).expect(
            "canonicalizing non-empty pipeline operators preserves cardinality",
        )))
    }

    pub(in crate::logical) fn as_slice(&self) -> &[StreamPipelineOp] {
        self.0.as_ref()
    }

    pub(in crate::logical) const fn as_at_least(&self) -> &ir::AtLeast<StreamPipelineOp, 1> {
        &self.0
    }

    pub(in crate::logical) fn into_at_least(self) -> ir::AtLeast<StreamPipelineOp, 1> {
        self.0
    }
}

impl<'de> Deserialize<'de> for CanonicalStreamPipelineOps {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let ops = ir::AtLeast::<StreamPipelineOp, 1>::deserialize(deserializer)?;
        Self::new(ops).ok_or_else(|| D::Error::custom("non-canonical stream pipeline operators"))
    }
}

pub(crate) fn canonicalize_stream_pipeline_ops(
    ops: Vec<StreamPipelineOp>,
) -> Vec<StreamPipelineOp> {
    let mut canonical = Vec::with_capacity(ops.len());
    let mut filters = Vec::new();

    for op in hoist_filters(ops) {
        match op {
            StreamPipelineOp::Filter { predicate } => filters.push(predicate),
            op => {
                flush_filters(&mut canonical, &mut filters);
                canonical.push(op);
            }
        }
    }
    flush_filters(&mut canonical, &mut filters);
    canonical
}

/// `ops` with each filter moved in front of the operators directly before it
/// that it can run before, keeping filters in written order.
///
/// Each filter scans back over the operators already placed, so this is
/// quadratic in the pipeline length; pipelines are as long as the query
/// text, and a linear pass would need the same scan to find each insertion
/// point.
fn hoist_filters(ops: Vec<StreamPipelineOp>) -> Vec<StreamPipelineOp> {
    ops.into_iter().fold(Vec::new(), |mut hoisted, op| {
        let StreamPipelineOp::Filter { predicate } = &op else {
            hoisted.push(op);
            return hoisted;
        };
        let at = hoisted
            .iter()
            .rposition(|earlier| !earlier.filter_runs_first(predicate))
            .map_or(0, |blocker| blocker + 1);
        hoisted.insert(at, op);
        hoisted
    })
}

/// A lone filter that is not itself a conjunction moves through unchanged;
/// a run of filters, or a conjunction, becomes one flattened conjunction.
fn flush_filters(ops: &mut Vec<StreamPipelineOp>, filters: &mut Vec<ir::PredicatePlan>) {
    match filters.as_slice() {
        [] => {}
        [predicate]
            if !matches!(
                predicate.resolved(),
                ir::native::Expression::Function(ir::native::Function::All, _)
            ) =>
        {
            ops.push(StreamPipelineOp::Filter {
                predicate: filters.pop().expect("one filter is pending"),
            })
        }
        [first, rest @ ..] => {
            ops.push(StreamPipelineOp::Filter {
                predicate: ir::PredicatePlan::flattened_conjunction(first, rest),
            });
        }
    }
    filters.clear();
}

#[cfg(test)]
mod tests {
    use super::*;
    use helix_ast::expr::Predicate;

    #[test]
    fn canonicalization_preserves_empty_and_single_filter_inputs() {
        assert!(canonicalize_stream_pipeline_ops(Vec::new()).is_empty());

        let predicate = ir::PredicatePlan::new(Predicate::eq("active", true)).unwrap();
        let canonical = canonicalize_stream_pipeline_ops(vec![StreamPipelineOp::Filter {
            predicate: predicate.clone(),
        }]);
        assert_eq!(canonical, vec![StreamPipelineOp::Filter { predicate }]);
    }

    #[test]
    fn canonicalization_flattens_a_nested_single_filter() {
        let canonical = canonicalize_stream_pipeline_ops(vec![StreamPipelineOp::Filter {
            predicate: ir::PredicatePlan::new(Predicate::and(vec![
                Predicate::eq("$label", "Organization"),
                Predicate::and(vec![
                    Predicate::eq_param("organization_id", "organization_id"),
                    Predicate::eq("organization_type", "company"),
                ]),
            ]))
            .unwrap(),
        }]);

        assert!(matches!(
            canonical.as_slice(),
            [StreamPipelineOp::Filter { predicate }]
                if predicate.as_ref() == &Predicate::and(vec![
                    Predicate::eq("$label", "Organization"),
                    Predicate::eq_param("organization_id", "organization_id"),
                    Predicate::eq("organization_type", "company"),
                ])
        ));
    }

    #[test]
    fn resolved_filter_runs_preserve_order_and_semantic_boundaries() {
        use crate::logical::variables::StreamVariableWriteOp;
        let first =
            ir::PredicatePlan::new(Predicate::and(vec![Predicate::eq("first", 1)])).unwrap();
        let second = ir::PredicatePlan::new(Predicate::eq("second", 2)).unwrap();
        let expected = ir::PredicatePlan::new(Predicate::and(vec![
            Predicate::eq("first", 1),
            Predicate::eq("second", 2),
        ]))
        .unwrap();
        for boundary in [
            StreamPipelineOp::Limit {
                count: ir::StreamBoundPlan::Literal(1),
            },
            StreamPipelineOp::Skip {
                count: ir::StreamBoundPlan::Literal(1),
            },
            StreamPipelineOp::VariableWrite {
                op: StreamVariableWriteOp::Store(ir::NonEmptyString::new("saved").unwrap()),
            },
        ] {
            let actual = canonicalize_stream_pipeline_ops(vec![
                StreamPipelineOp::Filter {
                    predicate: first.clone(),
                },
                StreamPipelineOp::Filter {
                    predicate: second.clone(),
                },
                boundary.clone(),
                StreamPipelineOp::Filter {
                    predicate: second.clone(),
                },
            ]);
            assert_eq!(
                actual,
                vec![
                    StreamPipelineOp::Filter {
                        predicate: expected.clone()
                    },
                    boundary,
                    StreamPipelineOp::Filter {
                        predicate: second.clone()
                    }
                ]
            );
            let StreamPipelineOp::Filter { predicate: last } = &actual[2] else {
                panic!("last filter")
            };
            assert!(
                std::ptr::eq(last.program().expression(), second.program().expression()),
                "a lone filter retains its shared program"
            );
        }
    }

    fn filter(predicate: Predicate) -> StreamPipelineOp {
        StreamPipelineOp::Filter {
            predicate: ir::PredicatePlan::new(predicate).unwrap(),
        }
    }

    fn order() -> StreamPipelineOp {
        StreamPipelineOp::Order {
            ordering: ir::OrderKeys::from(ir::OrderKey {
                property: ir::NonEmptyString::new("seq").unwrap(),
                order: helix_ast::traversal::Order::Desc,
            }),
        }
    }

    fn bind() -> StreamPipelineOp {
        StreamPipelineOp::Variable {
            op: crate::logical::PureStreamVariableOp::Bind(ir::NonEmptyString::new("u").unwrap()),
        }
    }

    #[test]
    fn filters_run_before_dedup_order_and_bind_and_merge_with_the_leading_filter() {
        for transparent in [StreamPipelineOp::Distinct, order(), bind()] {
            let canonical = canonicalize_stream_pipeline_ops(vec![
                transparent.clone(),
                filter(Predicate::eq("tenant", "a")),
            ]);
            assert_eq!(
                canonical,
                vec![filter(Predicate::eq("tenant", "a")), transparent.clone()]
            );

            let canonical = canonicalize_stream_pipeline_ops(vec![
                filter(Predicate::eq("first", 1)),
                transparent.clone(),
                StreamPipelineOp::Distinct,
                filter(Predicate::eq("second", 2)),
            ]);
            assert_eq!(
                canonical,
                vec![
                    filter(Predicate::and(vec![
                        Predicate::eq("first", 1),
                        Predicate::eq("second", 2),
                    ])),
                    transparent,
                    StreamPipelineOp::Distinct,
                ],
                "the hoisted filter keeps its written place after the first"
            );
        }
    }

    #[test]
    fn filters_reading_row_annotations_stop_at_dedup_but_cross_order_and_bind() {
        for annotation in [
            "$distance",
            "$score",
            "$rrf_score",
            "$match_count",
            "$matches",
        ] {
            let annotated = filter(Predicate::has_key(annotation));
            let canonical = canonicalize_stream_pipeline_ops(vec![
                StreamPipelineOp::Distinct,
                order(),
                bind(),
                annotated.clone(),
            ]);
            assert_eq!(
                canonical,
                vec![StreamPipelineOp::Distinct, annotated, order(), bind()],
                "{annotation}"
            );
        }
    }

    #[test]
    fn filters_never_cross_a_semantic_boundary() {
        let variable = || ir::NonEmptyString::new("v").unwrap();
        let membership = StreamPipelineOp::IndexMembership {
            plan: Box::new(
                ir::NodeIndexMembershipPlan::new(
                    ir::NodeAccessSourcePlan::new(ir::NodeAccessPlan::EqualityIndex {
                        index: crate::catalog::NodeEqualityIndexMeta::try_new("item_kind").unwrap(),
                        key: crate::catalog::ScopedPropertyKey::try_new("Item", "kind").unwrap(),
                        value: ir::IndexValue::Literal(
                            ir::SecondaryIndexLiteral::new("B".into()).unwrap(),
                        ),
                    })
                    .unwrap(),
                    ir::PredicatePlan::new(Predicate::eq("kind", "B")).unwrap(),
                    None,
                )
                .unwrap(),
            ),
        };
        let boundaries = [
            StreamPipelineOp::Limit {
                count: ir::StreamBoundPlan::Literal(3),
            },
            StreamPipelineOp::Skip {
                count: ir::StreamBoundPlan::Literal(3),
            },
            StreamPipelineOp::Range {
                range: ir::StreamRangePlan::Literal(ir::StreamLiteralRange::new(1, 3).unwrap()),
            },
            StreamPipelineOp::Window {
                window: crate::logical::AccessWindowRange::new(1, Some(3)).unwrap(),
            },
            StreamPipelineOp::Expand {
                plan: ir::ExpandPlan {
                    direction: ir::ExpandDirection::Out,
                    output: ir::ExpandOutput::Nodes,
                    label: ir::ExpandLabelPlan::Any,
                },
            },
            membership,
            StreamPipelineOp::Variable {
                op: crate::logical::PureStreamVariableOp::Within(variable()),
            },
            StreamPipelineOp::Variable {
                op: crate::logical::PureStreamVariableOp::Without(variable()),
            },
            StreamPipelineOp::Variable {
                op: crate::logical::PureStreamVariableOp::Select(variable()),
            },
            StreamPipelineOp::Variable {
                op: crate::logical::PureStreamVariableOp::Inject(variable()),
            },
            StreamPipelineOp::VariableWrite {
                op: crate::logical::StreamVariableWriteOp::As(variable()),
            },
            StreamPipelineOp::VariableWrite {
                op: crate::logical::StreamVariableWriteOp::Store(variable()),
            },
        ];
        for boundary in boundaries {
            let ops = vec![
                boundary.clone(),
                StreamPipelineOp::Distinct,
                filter(Predicate::eq("tenant", "a")),
            ];
            assert_eq!(
                canonicalize_stream_pipeline_ops(ops),
                vec![
                    boundary,
                    filter(Predicate::eq("tenant", "a")),
                    StreamPipelineOp::Distinct,
                ]
            );
        }
    }

    #[test]
    fn canonicalization_is_idempotent() {
        let ops = vec![
            order(),
            filter(Predicate::eq("a", 1)),
            StreamPipelineOp::Limit {
                count: ir::StreamBoundPlan::Literal(3),
            },
            bind(),
            StreamPipelineOp::Distinct,
            filter(Predicate::gt("$score", 1.0)),
            filter(Predicate::eq("b", 2)),
        ];
        let once = canonicalize_stream_pipeline_ops(ops);
        assert_eq!(canonicalize_stream_pipeline_ops(once.clone()), once);
        assert_eq!(
            once,
            vec![
                filter(Predicate::eq("a", 1)),
                order(),
                StreamPipelineOp::Limit {
                    count: ir::StreamBoundPlan::Literal(3),
                },
                bind(),
                StreamPipelineOp::Distinct,
                // A filter never crosses another, so conjuncts keep their
                // written evaluation order.
                filter(Predicate::and(vec![
                    Predicate::gt("$score", 1.0),
                    Predicate::eq("b", 2),
                ])),
            ]
        );
    }
}
