//! Counts over an equality index planned before their parameter has a value.
//!
//! The plan reads the parameter when it runs, so one plan counts every value,
//! and a request that never supplies the value fails by naming it. Whatever the
//! plan knew, a count keeps the rows its query keeps, so a step that keeps the
//! first rows does not change what a later step counts.

use db::execution::interpreter::{ExecutionScalar, ExecutionValue};
use db::{HelixDB, HelixDbSource};
use helix_ast::batch::{self, ReadBatch};
use helix_ast::error_code::QueryErrorCode;
use helix_ast::expr::{Expr, Predicate};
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

/// A value no index holds, beside a range that keeps more than a thousand
/// rows, is checked on the records the range scan reads, and a count keeps the
/// rows its query keeps, with and without a limit. Without the range's own
/// parameter, a count and its rows agree: a null, which rows hold, fails both,
/// while a value no row can hold (one the index cannot encode, or an indexed
/// one no row has) leaves both empty.
#[tokio::test]
async fn counts_of_an_unindexed_value_beside_a_wide_range_keep_the_rows_their_query_keeps() {
    // Each tenth user has no tenant, so a null tenant matches 110 users, and
    // every range below keeps more than 1024 of the 1100 users.
    let properties = (0..1100_i64)
        .map(|index| {
            std::iter::once(("age", PropertyValue::from(index)))
                .chain((index % 10 != 0).then(|| ("tenant", PropertyValue::from("a"))))
                .collect()
        })
        .collect::<Vec<_>>();
    let db = followed_users(
        "production-unindexed-value-wide-range-counts",
        &properties,
        [
            IndexSpec::node_equality("User", "tenant"),
            IndexSpec::edge_equality("FOLLOWS", "tenant"),
            IndexSpec::node_range("User", "age"),
            IndexSpec::edge_range("FOLLOWS", "age"),
        ],
    )
    .await;
    let param = ir::NonEmptyString::new("t").expect("parameter name is non-empty");
    let read = |query| {
        batch::read_batch()
            .var_as("read", query)
            .returning(["read"])
    };
    for (from, value, users, follows) in [
        (0_i64, PropertyValue::Null, 110, 110),
        (50, PropertyValue::Null, 105, 105),
        (
            0,
            PropertyValue::Array(vec!["a".into(), 1_i64.into()]),
            0,
            0,
        ),
    ] {
        let predicate = Predicate::and(vec![
            Predicate::eq_param("tenant", "t"),
            Predicate::gte("age", from),
        ]);
        let users_where = || {
            traversal::g()
                .n_with_label("User")
                .where_(predicate.clone())
        };
        let follows_where = || {
            traversal::g()
                .e_with_label("FOLLOWS")
                .where_(predicate.clone())
        };
        let bindings = context::ParamBindings::default().with_value(param.clone(), value);
        for (count, rows, expected) in [
            (read(users_where().count()), read(users_where().id()), users),
            (
                read(follows_where().count()),
                read(follows_where().id()),
                follows,
            ),
            (
                read(users_where().limit(5_usize).count()),
                read(users_where().limit(5_usize).id()),
                users.min(5),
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
    let unbound_range = Predicate::and(vec![
        Predicate::eq_param("tenant", "t"),
        Predicate::gte_param("age", "from"),
    ]);
    let users_where = || {
        traversal::g()
            .n_with_label("User")
            .where_(unbound_range.clone())
    };
    for (value, fails) in [
        (PropertyValue::Null, true),
        (PropertyValue::Array(vec!["a".into(), 1_i64.into()]), false),
        (PropertyValue::from("absent"), false),
    ] {
        let bindings = context::ParamBindings::default().with_value(param.clone(), value);
        for (read, empty) in [
            (read(users_where().count()), ExecutionValue::Count(0)),
            (
                read(users_where().id()),
                ExecutionValue::Scalars(Vec::new()),
            ),
        ] {
            let plan = planning::plan_read_batch(
                &read,
                &db.planner_context(context::ParamBindings::default()),
            )
            .unwrap_or_else(|error| panic!("{error}: {read:?}"));
            let result = db.execute(&plan, bindings.clone()).await;
            match fails {
                true => assert_eq!(
                    result
                        .expect_err("a read without its range parameter fails")
                        .error_code(),
                    QueryErrorCode::UnboundParameter,
                    "{bindings:?} {read:?}"
                ),
                false => assert_eq!(
                    result
                        .unwrap_or_else(|error| panic!("{error}: {bindings:?} {read:?}"))
                        .last,
                    Some(empty),
                    "{bindings:?} {read:?}"
                ),
            }
        }
    }
    db.close().await.expect("count fixture closes");
}

#[tokio::test]
async fn counts_after_first_rows_keep_the_rows_their_query_keeps() {
    // Ages and scores fall as IDs rise, and only the highest IDs are `late`: a
    // window over a range keeps late rows, and one over IDs in order keeps none.
    let properties = (0..8_i64)
        .map(|index| {
            vec![
                ("tenant", "a".into()),
                ("code", format!("c{index}").into()),
                ("age", (80 - index).into()),
                ("score", (40 - index).into()),
                ("plain", true.into()),
                ("body", "hello world".into()),
                // The last user has no edge, so the two last edges are those of
                // users five and six.
                ("late", (index >= 5).into()),
            ]
        })
        .collect::<Vec<_>>();
    let range = |property| {
        [
            IndexSpec::node_range("User", property),
            IndexSpec::edge_range("FOLLOWS", property),
        ]
    };
    let db = followed_users(
        "production-first-row-counts",
        &properties,
        [
            IndexSpec::node_equality("User", "tenant"),
            IndexSpec::edge_equality("FOLLOWS", "tenant"),
            IndexSpec::node_equality("User", "missing"),
            IndexSpec::edge_equality("FOLLOWS", "missing"),
            IndexSpec::node_unique_equality("User", "code"),
            IndexSpec::edge_unique_equality("FOLLOWS", "code"),
            IndexSpec::edge_text("FOLLOWS", "body", None::<String>),
        ]
        .into_iter()
        .chain(range("age"))
        .chain(range("score")),
    )
    .await;

    // Teams are late and come after every user in ID order.
    db.query(QueryRequest::write((0..3).fold(
        batch::write_batch(),
        |write, index| {
            write.var_as(
                &format!("t{index}"),
                traversal::g().add_n("Team", vec![("late", PropertyInput::from(true))]),
            )
        },
    )))
    .await
    .expect("teams commit");

    let tenant = || Predicate::eq_param("tenant", "t");
    let age = || Predicate::gt("age", 0_i64);
    let score = || Predicate::gt("score", 0_i64);
    let codes = || PropertyValue::StringArray((0..8).map(|index| format!("c{index}")).collect());
    let nan = || PropertyValue::F64(f64::NAN);
    let bindings = context::ParamBindings::default()
        .with_value(
            ir::NonEmptyString::new("t").expect("parameter name is non-empty"),
            "a",
        )
        .with_value(
            ir::NonEmptyString::new("code").expect("parameter name is non-empty"),
            "c6",
        )
        .with_value(
            ir::NonEmptyString::new("tenants").expect("parameter name is non-empty"),
            PropertyValue::StringArray(vec!["a".to_owned(), "b".to_owned()]),
        )
        .with_value(
            ir::NonEmptyString::new("l").expect("parameter name is non-empty"),
            2_i64,
        );
    // Each filter with the late rows among its first two, and the late users at
    // the other end of the edges of every row: in age order the last user
    // claims the last edge first, and in ID order the user before does.
    let cases = [
        (vec![tenant(), age()], 2, 2),
        (vec![age(), tenant()], 2, 2),
        (vec![tenant(), age(), score()], 2, 2),
        (vec![Predicate::eq("tenant", "a"), age()], 2, 2),
        (vec![Predicate::eq("tenant", "a"), age(), score()], 2, 2),
        (vec![Predicate::eq_param("code", "code"), age()], 1, 2),
        // Unique owners are read first and the range filters them, in ID order.
        (vec![Predicate::is_in("code", codes()), age()], 0, 3),
        (
            vec![Predicate::is_in_param("tenant", "tenants"), age()],
            2,
            2,
        ),
        (
            vec![Predicate::eq("missing", PropertyValue::Null), age()],
            2,
            2,
        ),
        (
            vec![
                Predicate::or(vec![tenant(), Predicate::eq("code", "c1")]),
                age(),
            ],
            2,
            2,
        ),
        (
            vec![
                Predicate::or(vec![
                    Predicate::and(vec![tenant(), score()]),
                    Predicate::eq("code", "c1"),
                ]),
                age(),
            ],
            2,
            2,
        ),
        (vec![Predicate::eq("tenant", nan()), age()], 0, 0),
        // A branch nothing matches leaves the range to drive, alone or not.
        (
            vec![
                tenant(),
                Predicate::or(vec![Predicate::eq("code", nan()), age()]),
            ],
            2,
            2,
        ),
        (
            vec![Predicate::or(vec![Predicate::eq("code", nan()), age()])],
            2,
            2,
        ),
        // Without a range to follow, indexes yield IDs in order.
        (vec![tenant(), Predicate::is_in("code", codes())], 0, 3),
        (
            vec![Predicate::or(vec![Predicate::eq("code", "c6"), tenant()])],
            0,
            3,
        ),
        // A branch with an unindexed conjunct makes the union yield IDs in
        // order, though its first branch holds a late row.
        (
            vec![Predicate::or(vec![
                Predicate::and(vec![
                    Predicate::eq("code", "c6"),
                    Predicate::eq("plain", true),
                ]),
                tenant(),
            ])],
            0,
            3,
        ),
    ];
    let late = || Predicate::eq("late", true);
    let read = |query| {
        batch::read_batch()
            .var_as("read", query)
            .returning(["read"])
    };
    let mut first_rows = Vec::new();
    let mut whole = Vec::new();
    for (mut predicates, kept, others) in cases {
        let predicate = match predicates.len() {
            1 => predicates.remove(0),
            _ => Predicate::and(predicates),
        };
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
        let other_users = || {
            users()
                .both_e(Some("FOLLOWS"))
                .dedup()
                .other_n()
                .where_(late())
        };
        // A text search over the edges keeps the first row of each edge too.
        let searched_users = || {
            users()
                .both_e(Some("FOLLOWS"))
                .text_search("FOLLOWS", "body", "hello", 100, None)
                .other_n()
                .where_(late())
        };
        first_rows.extend([
            (
                read(users().limit(2_usize).where_(late()).count()),
                read(users().limit(2_usize).where_(late()).id()),
                Some(kept),
            ),
            (
                read(follows().limit(2_usize).where_(late()).count()),
                read(follows().limit(2_usize).where_(late()).id()),
                Some(kept),
            ),
            (
                read(other_users().count()),
                read(other_users().id()),
                Some(others),
            ),
            (
                read(searched_users().count()),
                read(searched_users().id()),
                Some(others),
            ),
        ]);
        // Every other window or dedup a later step reads counts the rows its
        // query returns.
        first_rows.extend(
            [
                (
                    users().skip(6_usize).where_(late()).count(),
                    users().skip(6_usize).where_(late()).id(),
                ),
                (
                    users().range(1_usize, 3_usize).where_(late()).count(),
                    users().range(1_usize, 3_usize).where_(late()).id(),
                ),
                (
                    users().limit(Expr::param("l")).where_(late()).count(),
                    users().limit(Expr::param("l")).where_(late()).id(),
                ),
                (
                    users()
                        .order_by("score", traversal::Order::Asc)
                        .limit(2_usize)
                        .where_(late())
                        .count(),
                    users()
                        .order_by("score", traversal::Order::Asc)
                        .limit(2_usize)
                        .where_(late())
                        .id(),
                ),
                (
                    users()
                        .skip(1_usize)
                        .where_(late())
                        .order_by("code", traversal::Order::Desc)
                        .count(),
                    users()
                        .skip(1_usize)
                        .where_(late())
                        .order_by("code", traversal::Order::Desc)
                        .id(),
                ),
                (
                    users()
                        .both_e(Some("FOLLOWS"))
                        .dedup()
                        .limit(3_usize)
                        .other_n()
                        .count(),
                    users()
                        .both_e(Some("FOLLOWS"))
                        .dedup()
                        .limit(3_usize)
                        .other_n()
                        .id(),
                ),
            ]
            .map(|(count, rows)| (read(count), read(rows), None)),
        );
        first_rows.push((
            read(follows().limit(2_usize).out_n().where_(late()).count()),
            read(follows().limit(2_usize).out_n().where_(late()).id()),
            None,
        ));
        whole.extend([read(users().count()), read(follows().count())]);
    }
    // Point IDs keep the order they were given in, late rows first.
    let everyone = read(traversal::g().n_with_label("User").id());
    let everyone = planning::plan_read_batch(&everyone, &context::PlannerContext::default())
        .expect("every user plans");
    let everyone = db
        .execute(&everyone, context::ParamBindings::default())
        .await
        .expect("every user is read");
    let Some(ExecutionValue::Scalars(everyone)) = everyone.last else {
        panic!("user IDs are scalars: {:?}", everyone.last);
    };
    let mut descending = everyone
        .iter()
        .map(|id| {
            let ExecutionScalar::NodeId(id) = id else {
                panic!("a user ID: {id:?}");
            };
            *id
        })
        .collect::<Vec<_>>();
    descending.sort_unstable_by(|left, right| right.cmp(left));
    let picked = || {
        traversal::g()
            .n(NodeRef::ids(descending.clone()))
            .where_(tenant())
    };
    first_rows.push((
        read(picked().limit(2_usize).where_(late()).count()),
        read(picked().limit(2_usize).where_(late()).id()),
        Some(2),
    ));
    whole.push(read(picked().count()));

    // Labels are read one after the other, as listed.
    for (labels, kept) in [(["Team", "User"], 2), (["User", "Team"], 0)] {
        let labelled = || {
            traversal::g().n_where(Predicate::is_in(
                "$label",
                PropertyValue::StringArray(labels.map(str::to_owned).into()),
            ))
        };
        first_rows.push((
            read(labelled().limit(2_usize).where_(late()).count()),
            read(labelled().limit(2_usize).where_(late()).id()),
            Some(kept),
        ));
        // A sort of the remaining rows makes reading the labels apart cost more
        // than one scan in ID order, so the skip drops the first six users
        // whichever label is listed first. Without the sort the plan would read
        // the listed label first, and count three rows where teams lead.
        let sorted = || {
            labelled()
                .skip(6_usize)
                .where_(late())
                .order_by("age", traversal::Order::Asc)
        };
        first_rows.extend([
            (read(sorted().count()), read(sorted().id()), Some(5)),
            (
                read(sorted().skip(1_usize).count()),
                read(sorted().skip(1_usize).id()),
                Some(4),
            ),
        ]);
        whole.push(read(labelled().count()));
    }

    for (count, rows, kept) in &first_rows {
        for planned in [context::ParamBindings::default(), bindings.clone()] {
            let planned = db.planner_context(planned);
            let [counted, queried] = [count, rows].map(|read| {
                planning::plan_read_batch(read, &planned)
                    .unwrap_or_else(|error| panic!("{error}: {read:?}"))
            });
            let queried = db
                .execute(&queried, bindings.clone())
                .await
                .expect("first rows execute");
            let Some(ExecutionValue::Scalars(queried)) = queried.last else {
                panic!("first rows are scalars: {:?}", queried.last);
            };
            assert!(
                kept.is_none_or(|kept| queried.len() == kept),
                "{} rows: {rows:?}",
                queried.len()
            );
            let counted = db
                .execute(&counted, bindings.clone())
                .await
                .expect("count of first rows executes");
            assert_eq!(
                counted.last,
                Some(ExecutionValue::Count(queried.len())),
                "{count:?}"
            );
        }
    }
    // A stream saved before or after the window, which a later entry reads,
    // keeps every row it saw, and the count keeps the rows its query keeps.
    let first = || {
        traversal::g()
            .n_with_label("User")
            .where_(Predicate::and(vec![tenant(), age()]))
    };
    let saved = db
        .query(
            QueryRequest::read(
                batch::read_batch()
                    .var_as(
                        "before",
                        first().as_("all").limit(2_usize).where_(late()).count(),
                    )
                    .var_as(
                        "after",
                        first().limit(2_usize).where_(late()).as_("kept").count(),
                    )
                    .var_as("all_ids", traversal::g().n(NodeRef::var("all")).id())
                    .var_as("kept_ids", traversal::g().n(NodeRef::var("kept")).id())
                    .returning(["before", "after", "all_ids", "kept_ids"]),
            )
            .with_parameter_value("t", QueryValue::String("a".to_owned())),
        )
        .await
        .expect("saved streams run");
    assert_eq!(saved["before"].as_u64(), Some(2), "{saved}");
    assert_eq!(saved["after"].as_u64(), Some(2), "{saved}");
    assert_eq!(
        saved["all_ids"].as_array().map(Vec::len),
        Some(8),
        "{saved}"
    );
    assert_eq!(
        saved["kept_ids"].as_array().map(Vec::len),
        Some(2),
        "{saved}"
    );

    // Where every row is kept the order does not matter, and the count matches a
    // filter over every row.
    for count in &whole {
        let filtered = planning::plan_read_batch(count, &context::PlannerContext::default())
            .expect("unindexed count plans");
        let filtered = db
            .execute(&filtered, bindings.clone())
            .await
            .expect("unindexed count executes");
        for planned in [context::ParamBindings::default(), bindings.clone()] {
            let counted = planning::plan_read_batch(count, &db.planner_context(planned))
                .expect("indexed count plans");
            let counted = db
                .execute(&counted, bindings.clone())
                .await
                .expect("indexed count executes");
            assert_eq!(counted.last, filtered.last, "{count:?}");
        }
    }
    db.close().await.expect("count fixture closes");
}

/// A sort among the steps that end a count changes no count, so the windows on
/// either side of it cut the rows as if they were adjacent.
#[tokio::test]
async fn counts_with_sorts_between_their_last_windows_keep_the_rows_their_query_keeps() {
    // Ages fall as IDs rise, and only the highest IDs are not `late`: the first
    // six users by age are not the first six by ID.
    let properties = (0..8_i64)
        .map(|index| {
            vec![
                ("tenant", "a".into()),
                ("age", (80 - index).into()),
                ("late", (index < 6).into()),
            ]
        })
        .collect::<Vec<_>>();
    let db = followed_users(
        "production-trailing-sort-counts",
        &properties,
        [
            IndexSpec::node_equality("User", "tenant"),
            IndexSpec::node_range("User", "age"),
        ],
    )
    .await;

    enum Step {
        Limit(usize),
        Skip(usize),
        Range(usize, usize),
        LimitParam,
        SkipParam,
        RangeParam,
        Sort,
    }
    use Step::{Limit, LimitParam, Range, RangeParam, Skip, SkipParam, Sort};
    let bindings = [("t", PropertyValue::from("a")), ("one", 1_i64.into())]
        .into_iter()
        .chain([("three", 3_i64.into())])
        .fold(
            context::ParamBindings::default(),
            |bindings, (name, value)| {
                bindings.with_value(
                    ir::NonEmptyString::new(name).expect("parameter name is non-empty"),
                    value,
                )
            },
        );
    let kept = || {
        traversal::g()
            .n_with_label("User")
            .where_(Predicate::and(vec![
                Predicate::eq_param("tenant", "t"),
                Predicate::gt("age", 0_i64),
            ]))
            .limit(6_usize)
            .where_(Predicate::eq("late", true))
    };
    let deduplicated = || {
        traversal::g()
            .n_with_label("User")
            .both_e(Some("FOLLOWS"))
            .dedup()
            .other_n()
            .dedup()
    };
    // How many of the four rows, the first six by age that are late, each
    // ending keeps.
    for (ending, expected) in [
        (vec![Limit(3), Sort, Skip(1)], 2),
        (vec![Skip(1), Sort, Limit(2)], 2),
        (vec![Skip(1), Sort, Skip(1)], 2),
        (vec![Range(1, 4), Sort, Range(1, 9)], 2),
        (vec![Limit(3), Sort, Sort, Skip(1), Sort], 2),
        (vec![Sort, Skip(1), Sort, Limit(3), Sort, Skip(1)], 2),
        // Windows no row passes.
        (vec![Limit(2), Sort, Skip(5)], 0),
        (vec![Limit(2), Sort, Range(3, 5)], 0),
        (vec![Limit(0), Sort, Skip(1)], 0),
        (vec![Skip(1), Sort, Limit(0)], 0),
        (vec![Skip(usize::MAX), Sort, Skip(1)], 0),
        // Windows that cut nothing.
        (vec![Skip(0), Sort, Skip(0)], 4),
        (vec![Skip(0), Sort, Limit(3), Sort, Skip(0)], 3),
        (vec![Limit(9), Sort, Range(0, 9)], 4),
        // Bounds only the request knows.
        (vec![LimitParam, Sort, SkipParam], 2),
        (vec![Limit(3), Sort, SkipParam], 2),
        (vec![LimitParam, Sort, Skip(1)], 2),
        (vec![RangeParam, Sort, Skip(1), Sort, LimitParam], 1),
        (vec![Skip(1), Sort, RangeParam, Sort, Limit(1)], 1),
        (vec![LimitParam, Sort, Skip(3), Sort, SkipParam], 0),
    ] {
        for (source, expected) in [(kept(), Some(expected)), (deduplicated(), None)] {
            let rows = ending.iter().fold(source, |rows, step| match step {
                Limit(count) => rows.limit(*count),
                Skip(count) => rows.skip(*count),
                Range(start, end) => rows.range(*start, *end),
                LimitParam => rows.limit(Expr::param("three")),
                SkipParam => rows.skip(Expr::param("one")),
                RangeParam => rows.range(Expr::param("one"), Expr::param("three")),
                Sort => rows.order_by("age", traversal::Order::Asc),
            });
            let [count, rows] = [rows.clone().count(), rows.id()].map(|query| {
                batch::read_batch()
                    .var_as("read", query)
                    .returning(["read"])
            });
            for planned in [context::ParamBindings::default(), bindings.clone()] {
                let planned = db.planner_context(planned);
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
                assert!(
                    expected.is_none_or(|expected| queried.len() == expected),
                    "{} rows: {rows:?}",
                    queried.len()
                );
                let counted = db
                    .execute(&counted, bindings.clone())
                    .await
                    .expect("count executes");
                assert_eq!(
                    counted.last,
                    Some(ExecutionValue::Count(queried.len())),
                    "{count:?}"
                );
            }
        }
    }
    db.close().await.expect("count fixture closes");
}

/// Sorting rows an earlier sort already ordered plans over a source of at most
/// one row too, so such a query returns its rows in order and its count agrees.
#[tokio::test]
async fn repeated_sorts_after_a_hop_from_at_most_one_row_keep_every_row() {
    // Ages fall as IDs rise, so a sort by age reverses the users.
    let properties = (0..8_i64)
        .map(|index| {
            vec![
                ("tenant", "a".into()),
                ("code", format!("c{index}").into()),
                ("age", (80 - index).into()),
                ("late", (index >= 5).into()),
            ]
        })
        .collect::<Vec<_>>();
    let db = followed_users(
        "production-repeated-sort-counts",
        &properties,
        [
            IndexSpec::node_equality("User", "tenant"),
            IndexSpec::node_unique_equality("User", "code"),
            IndexSpec::edge_unique_equality("FOLLOWS", "code"),
        ],
    )
    .await;
    let everyone = db
        .query(QueryRequest::read(
            batch::read_batch()
                .var_as("read", traversal::g().n_with_label("User").id())
                .returning(["read"]),
        ))
        .await
        .expect("every user is read");
    let mut everyone = everyone["read"]
        .as_array()
        .expect("user IDs are a list")
        .iter()
        .map(|id| id.as_u64().expect("a user ID"))
        .collect::<Vec<_>>();
    everyone.sort_unstable();

    let bindings = context::ParamBindings::default()
        .with_value(
            ir::NonEmptyString::new("code").expect("parameter name is non-empty"),
            "c6",
        )
        .with_value(
            ir::NonEmptyString::new("none").expect("parameter name is non-empty"),
            PropertyValue::StringArray(vec![]),
        );
    let asc = traversal::Order::Asc;
    let users = |predicate| traversal::g().n_with_label("User").where_(predicate);
    let mut cases = Vec::new();
    for (source, found) in [
        (users(Predicate::eq_param("code", "code")), true),
        (users(Predicate::eq("code", "c6")), true),
        (traversal::g().n(NodeRef::ids(vec![everyone[6]])), true),
        (users(Predicate::is_in_param("tenant", "none")), false),
        (
            users(Predicate::is_in(
                "tenant",
                PropertyValue::StringArray(vec![]),
            )),
            false,
        ),
        (
            users(Predicate::and(vec![
                Predicate::eq("tenant", "a"),
                Predicate::eq("tenant", "b"),
            ])),
            false,
        ),
        (traversal::g().n(NodeRef::ids(Vec::<u64>::new())), false),
    ] {
        let both = || source.clone().both(Some("FOLLOWS"));
        // User six follows user seven and is followed by user five.
        for (rows, expected) in [
            (both().order_by("age", asc).order_by("age", asc), vec![7, 5]),
            (both().order_by("$id", asc).order_by("$id", asc), vec![5, 7]),
            (
                source
                    .clone()
                    .limit(2_usize)
                    .out(Some("FOLLOWS"))
                    .order_by("age", asc)
                    .order_by("age", asc),
                vec![7],
            ),
            (
                source
                    .clone()
                    .both_e(Some("FOLLOWS"))
                    .dedup()
                    .other_n()
                    .order_by("age", asc)
                    .order_by("age", asc),
                vec![7, 5],
            ),
            (
                both()
                    .order_by("age", asc)
                    .limit(5_usize)
                    .where_(Predicate::eq("late", true))
                    .order_by("age", asc),
                vec![7, 5],
            ),
            (
                both()
                    .order_by("age", asc)
                    .limit(1_usize)
                    .order_by("age", asc),
                vec![7],
            ),
        ] {
            cases.push((rows, if found { expected } else { vec![] }));
        }
    }
    cases.push((
        traversal::g()
            .e_with_label("FOLLOWS")
            .where_(Predicate::eq_param("code", "code"))
            .out_n()
            .order_by("$id", asc)
            .order_by("$id", asc),
        vec![6],
    ));

    for (rows, expected) in cases {
        let [count, rows] = [rows.clone().count(), rows.id()].map(|query| {
            batch::read_batch()
                .var_as("read", query)
                .returning(["read"])
        });
        let expected = expected
            .into_iter()
            .map(|user: usize| ExecutionScalar::NodeId(everyone[user]))
            .collect::<Vec<_>>();
        for planned in [context::ParamBindings::default(), bindings.clone()] {
            let planned = db.planner_context(planned);
            let [counted, queried] = [&count, &rows].map(|read| {
                planning::plan_read_batch(read, &planned)
                    .unwrap_or_else(|error| panic!("{error}: {read:?}"))
            });
            let queried = db
                .execute(&queried, bindings.clone())
                .await
                .expect("rows execute");
            let counted = db
                .execute(&counted, bindings.clone())
                .await
                .expect("count executes");
            assert_eq!(
                counted.last,
                Some(ExecutionValue::Count(expected.len())),
                "{count:?}"
            );
            assert_eq!(
                queried.last,
                Some(ExecutionValue::Scalars(expected.clone())),
                "{rows:?}"
            );
        }
    }
    db.close().await.expect("count fixture closes");
}
