use super::support;
use crate::logical;
use helix_ast::traversal::{AggregateFunction, AstNode};

#[test]
fn native_terminals_lower_aggregate_contracts() {
    [
        AstNode::Group {
            input: support::node_source(),
            property: "kind".to_owned(),
        },
        AstNode::GroupCount {
            input: support::node_source(),
            property: "kind".to_owned(),
        },
        AstNode::AggregateBy {
            input: support::node_source(),
            function: AggregateFunction::Count,
            property: "kind".to_owned(),
        },
    ]
    .into_iter()
    .for_each(|root| {
        let expr = support::lower(&root)
            .unwrap()
            .expect_native("aggregate should lower");
        assert!(matches!(expr, logical::LogicalExpr::StreamAggregate(_)));
    });
}

mod fold {
    use super::super::super::NativeTerminalPayload;
    use super::*;
    use crate::{error, ir};
    use helix_ast::expr::Expr;
    use helix_ast::projection::BindingTarget;
    use helix_ast::traversal::{FoldFn, FoldLimits, GroupKey, Measure, Top};

    fn fold(
        group: Option<GroupKey>,
        measure: Measure,
        functions: Vec<FoldFn>,
        top: Option<Top>,
        limits: FoldLimits,
    ) -> AstNode {
        AstNode::AggregateFold {
            input: support::node_source(),
            group,
            measure,
            functions,
            distinct_on: vec!["owner".to_owned()],
            top,
            limits,
        }
    }

    fn plan_of(root: &AstNode) -> ir::FoldPlan {
        let (_, payload) = support::terminal_payload(root).unwrap().into_parts();
        let NativeTerminalPayload::Aggregate(ir::AggregatePlan::Fold(plan)) = payload else {
            panic!("fold payload")
        };
        plan
    }

    #[test]
    fn a_fold_lowers_every_group_and_measure_form() {
        for (group, measure) in [
            (None, Measure::Prop("amount".into())),
            (
                Some(GroupKey::ElementProp("status".into())),
                Measure::BindingProp {
                    binding: "owner".into(),
                    prop: "score".into(),
                },
            ),
            (
                Some(GroupKey::BindingProp {
                    binding: "owner".into(),
                    prop: "$id".into(),
                }),
                Measure::Expr(Expr::prop("closed").epoch_millis()),
            ),
            (
                Some(GroupKey::ElementId),
                Measure::Distinct {
                    at: BindingTarget::Binding("owner".into()),
                },
            ),
            (
                Some(GroupKey::Expr(Expr::prop("issued").epoch_millis())),
                Measure::Distinct {
                    at: BindingTarget::Current,
                },
            ),
        ] {
            let root = fold(
                group,
                measure,
                vec![FoldFn::Count, FoldFn::VarSamp],
                Some(Top {
                    by: 1,
                    desc: true,
                    limit: 5,
                }),
                FoldLimits::default(),
            );
            let expr = support::lower(&root)
                .unwrap()
                .expect_native("fold should lower");
            assert!(matches!(expr, logical::LogicalExpr::StreamAggregate(_)));
            let plan = plan_of(&root);
            assert_eq!(plan.functions(), [FoldFn::Count, FoldFn::VarSamp]);
            assert_eq!(plan.distinct_on().len(), 1);
            assert_eq!(plan.top().map(|top| top.limit), Some(5));
            assert_eq!(plan.limits(), FoldLimits::default());
        }
    }

    #[test]
    fn a_fold_without_functions_or_with_unsatisfiable_bounds_is_rejected() {
        let measure = || Measure::Prop("amount".into());
        let with = |functions, top, limits| {
            support::lower(&fold(None, measure(), functions, top, limits)).unwrap_err()
        };
        assert_eq!(
            with(Vec::new(), None, FoldLimits::default()),
            error::PlannerError::InvalidProjectionArity {
                op: error::ProjectionOp::AggregateFold,
                min: 1,
                actual: 0,
            }
        );
        let zero = |max_groups, max_distinct, max_bytes| FoldLimits {
            max_groups,
            max_distinct,
            max_bytes,
        };
        for (top, limits, reason) in [
            (
                Some(Top {
                    by: 1,
                    desc: true,
                    limit: 1,
                }),
                FoldLimits::default(),
                ir::FoldPlanError::TopByOutOfRange {
                    by: 1,
                    functions: 1,
                },
            ),
            (
                Some(Top {
                    by: 0,
                    desc: true,
                    limit: 0,
                }),
                FoldLimits::default(),
                ir::FoldPlanError::TopLimitZero,
            ),
            (None, zero(0, 1, 1), ir::FoldPlanError::LimitZero),
            (None, zero(1, 0, 1), ir::FoldPlanError::LimitZero),
            (None, zero(1, 1, 0), ir::FoldPlanError::LimitZero),
        ] {
            let error = with(vec![FoldFn::Sum], top, limits);
            assert_eq!(
                error,
                error::PlannerError::InvalidAggregateFold { error: reason }
            );
            assert_eq!(
                error.error_code(),
                helix_ast::error_code::QueryErrorCode::InvalidAggregateFold
            );
        }
        // Exactly one of each limit is satisfiable.
        assert!(support::lower(&fold(
            None,
            measure(),
            vec![FoldFn::Sum],
            Some(Top {
                by: 0,
                desc: false,
                limit: 1
            }),
            zero(1, 1, 1),
        ))
        .is_ok());
    }

    #[test]
    fn empty_names_inside_a_fold_are_rejected() {
        for (group, measure) in [
            (
                Some(GroupKey::ElementProp(String::new())),
                Measure::Prop("v".into()),
            ),
            (None, Measure::Prop(String::new())),
            (
                None,
                Measure::BindingProp {
                    binding: String::new(),
                    prop: "v".into(),
                },
            ),
            (
                Some(GroupKey::Expr(Expr::prop(""))),
                Measure::Prop("v".into()),
            ),
            (
                None,
                Measure::Distinct {
                    at: BindingTarget::Binding(String::new()),
                },
            ),
        ] {
            let error = support::lower(&fold(
                group,
                measure,
                vec![FoldFn::Count],
                None,
                FoldLimits::default(),
            ))
            .unwrap_err();
            assert!(
                matches!(error, error::PlannerError::InvalidEmptyName { .. }),
                "{error:?}"
            );
        }
    }

    #[test]
    fn a_fold_plan_round_trips_through_serde_and_rejects_invalid_payloads() {
        let plan = plan_of(&fold(
            Some(GroupKey::Expr(Expr::prop("issued").epoch_millis())),
            Measure::Prop("amount".into()),
            vec![FoldFn::Mean],
            Some(Top {
                by: 0,
                desc: false,
                limit: 3,
            }),
            FoldLimits::default(),
        ));
        let json = serde_json::to_value(&plan).unwrap();
        assert_eq!(
            serde_json::from_value::<ir::FoldPlan>(json.clone()).unwrap(),
            plan
        );

        for (field, value) in [
            ("functions", serde_json::json!([])),
            (
                "top",
                serde_json::json!({"by": 4, "desc": true, "limit": 1}),
            ),
            (
                "limits",
                serde_json::json!({"max_groups": 0, "max_distinct": 1, "max_bytes": 1}),
            ),
        ] {
            let mut invalid = json.clone();
            invalid[field] = value;
            assert!(
                serde_json::from_value::<ir::FoldPlan>(invalid).is_err(),
                "{field}"
            );
        }
    }
}
