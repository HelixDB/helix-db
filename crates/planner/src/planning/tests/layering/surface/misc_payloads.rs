use super::*;

#[test]
fn aggregate_terminals_preserve_aggregate_payloads() {
    assert_eq!(
        aggregate_of(AstNode::Group {
            input: boxed(nodes_root()),
            property: "tenant_id".to_string(),
        }),
        AggregatePlan::Group(NonEmptyString::new("tenant_id").unwrap())
    );
    assert_eq!(
        aggregate_of(AstNode::GroupCount {
            input: boxed(nodes_root()),
            property: "status".to_string(),
        }),
        AggregatePlan::GroupCount(NonEmptyString::new("status").unwrap())
    );
    assert_eq!(
        aggregate_of(AstNode::AggregateBy {
            input: boxed(nodes_root()),
            function: AggregateFunction::Mean,
            property: "score".to_string(),
        }),
        AggregatePlan::AggregateBy {
            function: AggregateFunction::Mean,
            property: NonEmptyString::new("score").unwrap(),
        }
    );
}

#[test]
fn reserved_operations_are_all_preserved() {
    let cases = [
        (
            AstNode::Unfold {
                input: boxed(nodes_root()),
            },
            ReservedOp::Unfold,
        ),
        (
            AstNode::Path {
                input: boxed(nodes_root()),
            },
            ReservedOp::Path,
        ),
        (
            AstNode::SimplePath {
                input: boxed(nodes_root()),
            },
            ReservedOp::SimplePath,
        ),
        (
            AstNode::WithSack {
                input: boxed(nodes_root()),
                initial: PropertyValue::from(0),
            },
            ReservedOp::WithSack(PropertyValue::from(0)),
        ),
        (
            AstNode::SackSet {
                input: boxed(nodes_root()),
                property: "score".to_string(),
            },
            ReservedOp::SackSet(NonEmptyString::new("score").unwrap()),
        ),
        (
            AstNode::SackAdd {
                input: boxed(nodes_root()),
                property: "score".to_string(),
            },
            ReservedOp::SackAdd(NonEmptyString::new("score").unwrap()),
        ),
        (
            AstNode::SackGet {
                input: boxed(nodes_root()),
            },
            ReservedOp::SackGet,
        ),
    ];

    for (root, expected) in cases {
        let executable = executable_ast(root, PlannerContext::default());
        assert!(matches!(
            first_exec_op(&executable, |op| matches!(op, ExecOp::Reserved { .. })),
            ExecOp::Reserved { op } if *op == expected
        ));
    }
}
