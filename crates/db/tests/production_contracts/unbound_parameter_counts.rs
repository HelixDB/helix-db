//! Counts over an equality index planned before their parameter has a value.
//!
//! The plan reads the parameter when it runs, so one plan counts every value,
//! and a request that never supplies the value fails by naming it.

use db::execution::interpreter::ExecutionValue;
use db::{HelixDB, HelixDbSource};
use helix_ast::batch::{self, ReadBatch};
use helix_ast::error_code::QueryErrorCode;
use helix_ast::expr::Predicate;
use helix_ast::graph::NodeRef;
use helix_ast::index::IndexSpec;
use helix_ast::query::{QueryRequest, QueryValue};
use helix_ast::traversal;
use helix_ast::value::{PropertyInput, PropertyValue};
use helix_planner::{context, exec, ir, planning};

/// Opens a database holding one `User` per entry of `properties` and, between
/// consecutive users, one `FOLLOWS` edge with the source's properties, then
/// builds `indexes`.
async fn followed_users(
    database: &str,
    properties: &[Vec<(&str, PropertyValue)>],
    indexes: impl IntoIterator<Item = IndexSpec>,
) -> HelixDB {
    let db = HelixDB::open(HelixDbSource::InMemory {
        database: database.to_owned(),
    })
    .await
    .expect("count fixture opens");
    let inputs = |index: usize| {
        properties[index]
            .iter()
            .map(|(name, value)| (*name, PropertyInput::from(value.clone())))
            .collect::<Vec<_>>()
    };
    let seed = (0..properties.len()).fold(batch::write_batch(), |write, index| {
        let write = write.var_as(
            &format!("n{index}"),
            traversal::g().add_n("User", inputs(index)),
        );
        match index {
            0 => write,
            _ => write.var_as(
                &format!("e{index}"),
                traversal::g()
                    .n(NodeRef::var(format!("n{}", index - 1)))
                    .add_e(
                        "FOLLOWS",
                        NodeRef::var(format!("n{index}")),
                        inputs(index - 1),
                    ),
            ),
        }
    });
    db.query(QueryRequest::write(seed.returning(Vec::<String>::new())))
        .await
        .expect("count fixture commits");
    for spec in indexes {
        let receipt = db
            .query(QueryRequest::write(
                batch::write_batch()
                    .var_as("operation", traversal::g().create_index_if_not_exists(spec))
                    .returning(["operation"]),
            ))
            .await
            .expect("count index is accepted");
        let Some(operation_id) = receipt["operation"]["operation_id"].as_str() else {
            panic!("accepted count index has an operation ID: {receipt}");
        };
        super::await_index_operation_success(&db, operation_id, "count index").await;
    }
    db
}

/// Each count under test, over `User` nodes and over `FOLLOWS` edges.
fn counts(predicate: &Predicate) -> Vec<ReadBatch> {
    let users = || {
        traversal::g()
            .n_with_label("User")
            .where_(predicate.clone())
    };
    let follows = || {
        traversal::g()
            .e_with_label("FOLLOWS")
            .where_(predicate.clone())
    };
    [
        users().count(),
        users().bind("u").count(),
        users().as_("u").count(),
        users().bind("u").limit(2_usize).count(),
        follows().count(),
        follows().bind("f").count(),
        follows().as_("f").count(),
        follows().bind("f").limit(2_usize).count(),
    ]
    .map(|count| {
        batch::read_batch()
            .var_as("count", count)
            .returning(["count"])
    })
    .into()
}

#[tokio::test]
async fn counts_planned_without_a_parameter_value_count_every_value() {
    // `None` stores no tenant, and every code but the missing one is unique.
    let list = || PropertyValue::StringArray(vec!["a".to_owned()]);
    // No index holds a mixed list, so a build over a stored one would stop.
    let mixed = || PropertyValue::Array(vec!["a".into(), 1_i64.into()]);
    let properties = [
        Some("a".into()),
        Some("a".into()),
        Some("a".into()),
        Some("b".into()),
        Some(PropertyValue::Null),
        None,
        Some(list()),
        Some("b".into()),
    ]
    .into_iter()
    .enumerate()
    .map(|(index, tenant)| {
        tenant
            .map(|tenant| ("tenant", tenant))
            .into_iter()
            .chain((index != 5).then(|| ("code", format!("c{index}").into())))
            .collect()
    })
    .collect::<Vec<_>>();
    let db = followed_users(
        "production-unbound-parameter-counts",
        &properties,
        [
            IndexSpec::node_equality("User", "tenant"),
            IndexSpec::edge_equality("FOLLOWS", "tenant"),
            IndexSpec::node_unique_equality("User", "code"),
            IndexSpec::edge_unique_equality("FOLLOWS", "code"),
        ],
    )
    .await;
    let indexed = db.planner_context(context::ParamBindings::default());
    let param = ir::NonEmptyString::new("t").expect("parameter name is non-empty");

    for (property, values) in [
        (
            "tenant",
            vec![
                (PropertyValue::from("a"), 3, 3),
                (PropertyValue::from("b"), 2, 1),
                (PropertyValue::from("absent"), 0, 0),
                // A missing tenant equals null, and only a label scan finds
                // either.
                (PropertyValue::Null, 2, 2),
                (list(), 1, 1),
                (mixed(), 0, 0),
                (PropertyValue::F64(f64::NAN), 0, 0),
            ],
        ),
        (
            "code",
            vec![
                (PropertyValue::from("c0"), 1, 1),
                (PropertyValue::from("c7"), 1, 0),
                (PropertyValue::from("absent"), 0, 0),
                (PropertyValue::Null, 1, 1),
                (list(), 0, 0),
                (mixed(), 0, 0),
                (PropertyValue::F64(f64::NAN), 0, 0),
            ],
        ),
    ] {
        let parameterized = counts(&Predicate::eq_param(property, "t"));
        let plans = parameterized
            .iter()
            .map(|read| planning::plan_read_batch(read, &indexed).expect("unbound count plans"))
            .collect::<Vec<_>>();
        for plan in &plans {
            let [step] = plan.steps() else {
                panic!("one count step: {:?}", plan.steps());
            };
            let exec::ExecOp::Count { plan } = &step.op else {
                panic!("a count step: {:?}", step.op);
            };
            assert!(
                matches!(
                    plan.as_ref(),
                    exec::ExecCountPlan::NodeDynamicEquality(_)
                        | exec::ExecCountPlan::EdgeDynamicEquality(_)
                ) || matches!(
                    plan.as_ref(),
                    exec::ExecCountPlan::Stream(exec::ExecCountStreamPlan {
                        cursor: exec::ExecCountCursorPlan::Variable { input, .. },
                        ..
                    }) if matches!(
                        input.as_ref(),
                        exec::ExecCountCursorPlan::NodeDynamicEquality { .. }
                            | exec::ExecCountCursorPlan::EdgeDynamicEquality { .. }
                    )
                ),
                "the index answers the count: {plan:?}"
            );
        }

        for (value, users, follows) in values {
            let expected = [users, users, users, users.min(2)].into_iter().chain([
                follows,
                follows,
                follows,
                follows.min(2),
            ]);
            let literals = counts(&Predicate::eq(property, value.clone()));
            for (((plan, literal), read), expected) in plans
                .iter()
                .zip(&literals)
                .zip(&parameterized)
                .zip(expected)
            {
                let bindings =
                    context::ParamBindings::default().with_value(param.clone(), value.clone());
                let bound = planning::plan_read_batch(read, &db.planner_context(bindings.clone()))
                    .unwrap_or_else(|error| panic!("{value:?} plans: {error}; {read:?}"));
                for plan in [plan, &bound] {
                    let counted = db
                        .execute(plan, bindings.clone())
                        .await
                        .unwrap_or_else(|error| panic!("{value:?} counts: {error}; {read:?}"));
                    assert_eq!(
                        counted.last,
                        Some(ExecutionValue::Count(expected)),
                        "{value:?}: {read:?}"
                    );
                }
                // Filtering every row without an index agrees.
                let unindexed =
                    planning::plan_read_batch(literal, &context::PlannerContext::default())
                        .expect("unindexed count plans");
                let filtered = db
                    .execute(&unindexed, context::ParamBindings::default())
                    .await
                    .expect("unindexed count executes");
                assert_eq!(
                    filtered.last,
                    Some(ExecutionValue::Count(expected)),
                    "{value:?}: {literal:?}"
                );
            }
        }

        for read in &parameterized {
            let error = db
                .query(QueryRequest::read(read.clone()))
                .await
                .expect_err("a count without its parameter fails");
            assert_eq!(
                error.error_code(),
                QueryErrorCode::UnboundParameter,
                "{error}: {read:?}"
            );
            assert!(error.to_string().contains("`t`"), "{error}");
            let value = properties[0]
                .iter()
                .find_map(|(name, value)| (*name == property).then(|| value.as_str()))
                .flatten()
                .expect("the first user has every indexed property");
            let counted = db
                .query(
                    QueryRequest::read(read.clone())
                        .with_parameter_value("t", QueryValue::String(value.to_owned())),
                )
                .await
                .unwrap_or_else(|error| panic!("a bound count runs: {error}; {read:?}"));
            assert!(
                counted["count"].as_u64().is_some_and(|count| count > 0),
                "{counted}: {read:?}"
            );
        }
    }
    db.close().await.expect("count fixture closes");
}

#[tokio::test]
async fn counts_of_an_unbound_parameter_and_a_range_keep_the_rows_their_query_keeps() {
    // Ages fall and scores rise as IDs rise, and only the highest IDs are
    // `late`: the first rows by age are late ones, and the first by score or ID
    // are not.
    let properties = (0..8_i64)
        .map(|index| {
            vec![
                ("tenant", if index == 0 { "b" } else { "a" }.into()),
                ("status", "active".into()),
                ("age", (80 - index).into()),
                ("score", (10 + index).into()),
                // The last user has no edge, so the two last edges are those of
                // users five and six.
                ("late", (index >= 5).into()),
            ]
        })
        .collect::<Vec<_>>();
    let db = followed_users(
        "production-unbound-parameter-range-counts",
        &properties,
        [
            IndexSpec::node_equality("User", "tenant"),
            IndexSpec::edge_equality("FOLLOWS", "tenant"),
            IndexSpec::node_equality("User", "status"),
            IndexSpec::edge_equality("FOLLOWS", "status"),
            IndexSpec::node_range("User", "age"),
            IndexSpec::edge_range("FOLLOWS", "age"),
            IndexSpec::node_range("User", "score"),
            IndexSpec::edge_range("FOLLOWS", "score"),
        ],
    )
    .await;
    let param = ir::NonEmptyString::new("t").expect("parameter name is non-empty");
    let tenant = || Predicate::eq_param("tenant", "t");
    let active = || Predicate::eq("status", "active");
    let age = || Predicate::gt("age", 0_i64);
    let score = || Predicate::gt("score", 0_i64);
    let late = || Predicate::eq("late", true);

    for predicates in [
        vec![tenant(), age()],
        vec![age(), tenant()],
        vec![tenant(), age(), score()],
        vec![active(), tenant(), age()],
    ] {
        let predicate = Predicate::and(predicates);
        let users = || {
            traversal::g()
                .n_with_label("User")
                .where_(predicate.clone())
        };
        let follows = || {
            traversal::g()
                .e_with_label("FOLLOWS")
                .where_(predicate.clone())
        };
        let read = |query| {
            batch::read_batch()
                .var_as("read", query)
                .returning(["read"])
        };
        for (value, matching, kept) in [
            (PropertyValue::from("a"), [7, 6], 2),
            (PropertyValue::from("b"), [1, 1], 0),
            (PropertyValue::from("absent"), [0, 0], 0),
            (PropertyValue::Null, [0, 0], 0),
        ] {
            let bindings = context::ParamBindings::default().with_value(param.clone(), value);
            let [matching_users, matching_follows] = matching;
            for (count, rows, expected) in [
                (read(users().count()), read(users().id()), matching_users),
                (
                    read(follows().count()),
                    read(follows().id()),
                    matching_follows,
                ),
                (
                    read(users().limit(2_usize).where_(late()).count()),
                    read(users().limit(2_usize).where_(late()).id()),
                    kept,
                ),
                (
                    read(follows().limit(2_usize).where_(late()).count()),
                    read(follows().limit(2_usize).where_(late()).id()),
                    kept,
                ),
            ] {
                let unbound = db.planner_context(context::ParamBindings::default());
                // A `for_each` body may shadow a supplied value.
                let mut late_bound = db.planner_context(bindings.clone());
                late_bound.late_bound_params.insert(param.clone());
                for planned in [unbound, late_bound] {
                    let [counted, queried] = [&count, &rows].map(|read| {
                        planning::plan_read_batch(read, &planned)
                            .unwrap_or_else(|error| panic!("{error}: {read:?}"))
                    });
                    let queried = db
                        .execute(&queried, bindings.clone())
                        .await
                        .expect("rows execute");
                    let Some(ExecutionValue::Scalars(queried)) = queried.last else {
                        panic!("row IDs are scalars: {:?}", queried.last);
                    };
                    assert_eq!(queried.len(), expected, "{bindings:?}: {rows:?}");
                    let counted = db
                        .execute(&counted, bindings.clone())
                        .await
                        .expect("count executes");
                    assert_eq!(
                        counted.last,
                        Some(ExecutionValue::Count(expected)),
                        "{bindings:?}: {count:?}"
                    );
                }
            }
        }
    }
    db.close().await.expect("count fixture closes");
}
