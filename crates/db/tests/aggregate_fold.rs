//! Public `AggregateFold` contracts: grouping, functions, skipping, top-k,
//! deduplication, limits and calendar buckets through the query boundary.

#![recursion_limit = "256"]

use chrono::{TimeZone, Utc};
use db::{HelixDB, HelixDbSource};
use helix_ast::batch;
use helix_ast::expr::{Expr, Predicate};
use helix_ast::graph::NodeRef;
use helix_ast::projection::BindingTarget;
use helix_ast::query::QueryRequest;
use helix_ast::traversal::{self, FoldFn, FoldLimits, GroupKey, Measure, Top};
use helix_ast::value::{DateTime, PropertyInput, PropertyValue};
use serde_json::{json, Value};

async fn open(name: &str) -> HelixDB {
    HelixDB::open(HelixDbSource::InMemory {
        database: format!("aggregate-fold-{name}"),
    })
    .await
    .expect("fold fixture opens")
}

/// Adds one node and returns its id.
async fn node(db: &HelixDB, label: &str, props: Vec<(&str, PropertyValue)>) -> u64 {
    let props = props
        .into_iter()
        .map(|(name, value)| (name, PropertyInput::from(value)))
        .collect();
    let write = batch::write_batch()
        .var_as("n", traversal::g().add_n(label, props).id())
        .returning(["n"]);
    db.query(QueryRequest::write(write)).await.unwrap()["n"][0]
        .as_u64()
        .expect("node id")
}

async fn edge(db: &HelixDB, label: &str, from: u64, to: u64) {
    let write = batch::write_batch()
        .var_as(
            "e",
            traversal::g().n(NodeRef::id(from)).add_e(
                label,
                NodeRef::ids([to]),
                Vec::<(&str, PropertyInput)>::new(),
            ),
        )
        .returning(Vec::<String>::new());
    db.query(QueryRequest::write(write)).await.unwrap();
}

fn fold(
    root: traversal::Traversal,
    group: Option<GroupKey>,
    measure: Measure,
    functions: &[FoldFn],
) -> traversal::Traversal<traversal::Terminal> {
    root.aggregate_fold(
        group,
        measure,
        functions.to_vec(),
        Vec::new(),
        None,
        FoldLimits::default(),
    )
}

async fn run(
    db: &HelixDB,
    terminal: traversal::Traversal<traversal::Terminal>,
) -> Result<Value, db::error::HelixDbError> {
    let read = batch::read_batch()
        .var_as("fold", terminal)
        .returning(["fold"]);
    db.query(QueryRequest::read(read))
        .await
        .map(|mut answer| answer["fold"].take())
}

/// The single object a fold returns.
async fn answer(db: &HelixDB, terminal: traversal::Traversal<traversal::Terminal>) -> Value {
    let mut rows = run(db, terminal).await.expect("fold runs");
    assert_eq!(rows.as_array().map(Vec::len), Some(1), "{rows}");
    rows[0].take()
}

const ALL: [FoldFn; 6] = [
    FoldFn::Count,
    FoldFn::Sum,
    FoldFn::Mean,
    FoldFn::Min,
    FoldFn::Max,
    FoldFn::VarSamp,
];

#[tokio::test]
async fn groups_accumulate_every_function_and_count_what_they_skip() {
    let db = open("grouped").await;
    for (status, amount) in [
        (Some("open"), PropertyValue::I64(10)),
        (Some("open"), PropertyValue::F64(20.0)),
        (Some("closed"), PropertyValue::I64(6)),
        (Some("closed"), PropertyValue::String("n/a".into())),
        (Some("closed"), PropertyValue::Null),
        (None, PropertyValue::I64(99)),
    ] {
        let mut props = vec![("amount", amount)];
        props.extend(status.map(|status| ("status", PropertyValue::from(status))));
        node(&db, "Deal", props).await;
    }
    // A node of another label never reaches the fold.
    node(
        &db,
        "Other",
        vec![("status", "open".into()), ("amount", 1_i64.into())],
    )
    .await;

    let result = answer(
        &db,
        fold(
            traversal::g().n_with_label("Deal"),
            Some(GroupKey::ElementProp("status".into())),
            Measure::Prop("amount".into()),
            &ALL,
        ),
    )
    .await;
    assert_eq!(
        result,
        json!({
            "groups": [
                { "key": "closed", "values": [1, 6.0, 6.0, 6.0, 6.0, null], "count": 3, "skipped": 2 },
                { "key": "open", "values": [2, 30.0, 15.0, 10.0, 20.0, 50.0], "count": 2, "skipped": 0 },
            ],
            "total_groups": 2,
            // The row without a status is skipped whole, so it adds to `skipped`
            // but to no function.
            "total": { "values": [3, 36.0, 12.0, 6.0, 20.0, 52.0], "count": 6, "skipped": 3 },
        })
    );
}

#[tokio::test]
async fn an_ungrouped_fold_answers_one_total_only() {
    let db = open("ungrouped").await;
    for amount in [4_i64, 8] {
        node(&db, "Deal", vec![("amount", amount.into())]).await;
    }
    let result = answer(
        &db,
        fold(
            traversal::g().n_with_label("Deal"),
            None,
            Measure::Prop("amount".into()),
            &ALL,
        ),
    )
    .await;
    assert_eq!(
        result,
        json!({ "total": { "values": [2, 12.0, 6.0, 4.0, 8.0, 8.0], "count": 2, "skipped": 0 } })
    );
}

#[tokio::test]
async fn sample_variance_needs_two_values_and_an_empty_input_has_no_answer() {
    let db = open("variance").await;
    let var = |label: &'static str, group: Option<GroupKey>| {
        fold(
            traversal::g().n_with_label(label),
            group,
            Measure::Prop("v".into()),
            &[FoldFn::VarSamp, FoldFn::Mean, FoldFn::Count, FoldFn::Sum],
        )
    };

    // Zero rows: count and sum have identities, the rest are null.
    assert_eq!(
        answer(&db, var("Nothing", None)).await,
        json!({ "total": { "values": [null, null, 0, 0.0], "count": 0, "skipped": 0 } })
    );
    assert_eq!(
        answer(&db, var("Nothing", Some(GroupKey::ElementProp("g".into())))).await,
        json!({
            "groups": [],
            "total_groups": 0,
            "total": { "values": [null, null, 0, 0.0], "count": 0, "skipped": 0 },
        })
    );

    // One value: variance is undefined, not zero.
    node(&db, "One", vec![("v", 5_i64.into())]).await;
    assert_eq!(
        answer(&db, var("One", None)).await,
        json!({ "total": { "values": [null, 5.0, 1, 5.0], "count": 1, "skipped": 0 } })
    );

    // Two values: the unbiased estimate, (4 + 4) / (2 - 1).
    node(&db, "Two", vec![("v", 4_i64.into())]).await;
    node(&db, "Two", vec![("v", 8_i64.into())]).await;
    assert_eq!(
        answer(&db, var("Two", None)).await,
        json!({ "total": { "values": [8.0, 6.0, 2, 12.0], "count": 2, "skipped": 0 } })
    );
}

fn keys(result: &Value) -> Vec<String> {
    result["groups"]
        .as_array()
        .unwrap()
        .iter()
        .map(|group| group["key"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn top_k_keeps_the_best_groups_and_breaks_ties_by_key() {
    let db = open("top").await;
    for (kind, rows) in [("a", 3), ("b", 3), ("c", 1), ("d", 2)] {
        for _ in 0..rows {
            node(
                &db,
                "Item",
                vec![("kind", kind.into()), ("v", 1_i64.into())],
            )
            .await;
        }
    }
    let top = |by, desc, limit| {
        traversal::g().n_with_label("Item").aggregate_fold(
            Some(GroupKey::ElementProp("kind".into())),
            Measure::Prop("v".into()),
            vec![FoldFn::Count],
            Vec::new(),
            Some(Top { by, desc, limit }),
            FoldLimits::default(),
        )
    };

    let largest = answer(&db, top(0, true, 2)).await;
    assert_eq!(keys(&largest), ["a", "b"], "the tie at 3 breaks by key");
    assert_eq!(largest["total_groups"], 4, "groups counted before the cut");
    assert_eq!(largest["total"]["count"], 9, "the total ignores the cut");
    assert_eq!(keys(&answer(&db, top(0, true, 3)).await), ["a", "b", "d"]);
    assert_eq!(keys(&answer(&db, top(0, false, 2)).await), ["c", "d"]);
    assert_eq!(
        keys(&answer(&db, top(0, true, 10)).await),
        ["a", "b", "d", "c"],
        "a limit above the group count keeps every group, best first"
    );
}

#[tokio::test]
async fn top_k_ranks_undefined_values_last_in_either_direction() {
    let db = open("top-null").await;
    for (group, values) in [("x", vec![1_i64, 3]), ("y", vec![5]), ("z", vec![10, 20])] {
        for value in values {
            node(&db, "Item", vec![("g", group.into()), ("v", value.into())]).await;
        }
    }
    let ranked = |desc| {
        traversal::g().n_with_label("Item").aggregate_fold(
            Some(GroupKey::ElementProp("g".into())),
            Measure::Prop("v".into()),
            vec![FoldFn::VarSamp],
            Vec::new(),
            Some(Top {
                by: 0,
                desc,
                limit: 3,
            }),
            FoldLimits::default(),
        )
    };
    for (desc, expected) in [(true, ["z", "x", "y"]), (false, ["x", "z", "y"])] {
        let result = answer(&db, ranked(desc)).await;
        assert_eq!(keys(&result), expected, "desc = {desc}");
    }
}

#[tokio::test]
async fn absent_nan_and_null_group_keys_belong_to_no_group() {
    let db = open("absent-keys").await;
    node(
        &db,
        "Row",
        vec![("region", "eu".into()), ("v", 1_i64.into())],
    )
    .await;
    node(
        &db,
        "Row",
        vec![("region", "eu".into()), ("v", 3_i64.into())],
    )
    .await;
    node(&db, "Row", vec![("v", 100_i64.into())]).await;
    node(
        &db,
        "Row",
        vec![("region", PropertyValue::Null), ("v", 100_i64.into())],
    )
    .await;

    let result = answer(
        &db,
        fold(
            traversal::g().n_with_label("Row"),
            Some(GroupKey::ElementProp("region".into())),
            Measure::Prop("v".into()),
            &[FoldFn::Count, FoldFn::Sum],
        ),
    )
    .await;
    assert_eq!(
        result,
        json!({
            "groups": [{ "key": "eu", "values": [2, 4.0], "count": 2, "skipped": 0 }],
            "total_groups": 1,
            "total": { "values": [2, 4.0], "count": 4, "skipped": 2 },
        })
    );

    // NaN is no key either: every row of this fold is skipped.
    let nan = Expr::val(0.0_f64).div(Expr::val(0.0_f64));
    let result = answer(
        &db,
        fold(
            traversal::g().n_with_label("Row"),
            Some(GroupKey::Expr(nan)),
            Measure::Prop("v".into()),
            &[FoldFn::Count],
        ),
    )
    .await;
    assert_eq!(
        result,
        json!({
            "groups": [],
            "total_groups": 0,
            "total": { "values": [0], "count": 4, "skipped": 4 },
        })
    );
}

#[tokio::test]
async fn measures_that_are_not_finite_numbers_are_skipped_not_summed() {
    let db = open("mixed").await;
    for value in [
        PropertyValue::I64(1),
        PropertyValue::F64(2.5),
        PropertyValue::F32(0.5),
        PropertyValue::String("7".into()),
        PropertyValue::Bool(true),
        PropertyValue::Null,
        PropertyValue::F64(f64::INFINITY),
        PropertyValue::F64(f64::NAN),
        PropertyValue::DateTime(5),
    ] {
        node(&db, "Mixed", vec![("v", value)]).await;
    }
    node(&db, "Mixed", Vec::new()).await;

    let numeric = answer(
        &db,
        fold(
            traversal::g().n_with_label("Mixed"),
            None,
            Measure::Prop("v".into()),
            &[FoldFn::Count, FoldFn::Sum, FoldFn::Max],
        ),
    )
    .await;
    assert_eq!(
        numeric,
        json!({ "total": { "values": [3, 4.0, 2.5], "count": 10, "skipped": 7 } })
    );

    // A count-only fold counts any present, non-null value of any type.
    let counted = answer(
        &db,
        fold(
            traversal::g().n_with_label("Mixed"),
            None,
            Measure::Prop("v".into()),
            &[FoldFn::Count],
        ),
    )
    .await;
    assert_eq!(
        counted,
        json!({ "total": { "values": [8], "count": 10, "skipped": 2 } })
    );
}

#[tokio::test]
async fn a_sum_that_leaves_the_f64_range_fails_instead_of_answering_infinity() {
    let db = open("overflow").await;
    for _ in 0..2 {
        node(&db, "Big", vec![("v", PropertyValue::F64(f64::MAX))]).await;
    }
    let error = run(
        &db,
        fold(
            traversal::g().n_with_label("Big"),
            None,
            Measure::Prop("v".into()),
            &[FoldFn::Sum],
        ),
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("overflows f64"), "{error}");
}

#[tokio::test]
async fn epoch_millis_reads_datetimes_and_whole_days_and_nothing_else() {
    let db = open("epoch").await;
    let day = Utc
        .with_ymd_and_hms(2026, 3, 15, 0, 0, 0)
        .unwrap()
        .timestamp_millis();
    for value in [
        PropertyValue::DateTime(day + 12 * 3_600_000),
        PropertyValue::String("2026-03-15".into()),
        PropertyValue::String("2026-03".into()),
        PropertyValue::String("2026".into()),
        PropertyValue::String("garbage".into()),
        PropertyValue::String("2026-03-15T00:00:00Z".into()),
        PropertyValue::String("2026-02-30".into()),
        PropertyValue::I64(day),
    ] {
        node(&db, "Dated", vec![("d", value)]).await;
    }
    node(&db, "Dated", Vec::new()).await;

    let result = answer(
        &db,
        fold(
            traversal::g().n_with_label("Dated"),
            None,
            Measure::Expr(Expr::prop("d").epoch_millis()),
            &[FoldFn::Count, FoldFn::Min, FoldFn::Max],
        ),
    )
    .await;
    assert_eq!(
        result,
        json!({
            "total": {
                "values": [2, day as f64, (day + 12 * 3_600_000) as f64],
                "count": 9,
                "skipped": 7,
            },
        })
    );
}

/// Calendar months of 2026 as a balanced `Case` over `EpochMillis`, with a
/// `"before"` leaf for earlier dates. Absent and non-day values give null.
fn month_bucket(prop: &str) -> Expr {
    let starts: Vec<_> = (1..=12)
        .map(|month| {
            (
                Utc.with_ymd_and_hms(2026, month, 1, 0, 0, 0)
                    .unwrap()
                    .timestamp_millis(),
                format!("2026-{month:02}"),
            )
        })
        .collect();
    fn tree(prop: &str, starts: &[(i64, String)]) -> Expr {
        let [(_, label)] = starts else {
            let (low, high) = starts.split_at(starts.len() / 2);
            return Expr::case(
                vec![(
                    Predicate::Gte {
                        left: Expr::prop(prop).epoch_millis(),
                        right: Expr::val(high[0].0),
                    },
                    tree(prop, high),
                )],
                Some(tree(prop, low)),
            );
        };
        Expr::val(label.as_str())
    }
    let present = Predicate::Gte {
        left: Expr::prop(prop).epoch_millis(),
        right: Expr::val(i64::MIN),
    };
    let before = Predicate::Lt {
        left: Expr::prop(prop).epoch_millis(),
        right: Expr::val(starts[0].0),
    };
    Expr::case(
        vec![(
            present,
            Expr::case(
                vec![(before, Expr::val("before"))],
                Some(tree(prop, &starts)),
            ),
        )],
        None,
    )
}

#[tokio::test]
async fn calendar_buckets_follow_utc_across_boundaries_and_offsets() {
    let db = open("buckets").await;
    let rfc = |text: &str| PropertyValue::DateTime(DateTime::parse_rfc3339(text).unwrap().millis());
    for value in [
        // Exact month boundaries and the millisecond before one.
        PropertyValue::String("2026-03-01".into()),
        PropertyValue::String("2026-02-28".into()),
        rfc("2026-03-01T00:00:00.000Z"),
        rfc("2026-02-28T23:59:59.999Z"),
        // Offsets move the instant across a boundary in either direction.
        rfc("2026-03-31T23:30:00-05:00"),
        rfc("2026-03-01T00:30:00+05:30"),
        rfc("2026-12-31T23:59:59.999Z"),
        rfc("2026-01-01T00:00:00Z"),
        // Before the first bucket.
        PropertyValue::String("2025-12-31".into()),
        rfc("2025-12-31T23:59:59.999Z"),
        // Not to the day: absent.
        PropertyValue::String("2026-06".into()),
        PropertyValue::String("garbage".into()),
        PropertyValue::I64(1),
    ] {
        node(&db, "Invoice", vec![("issued_on", value)]).await;
    }
    node(&db, "Invoice", Vec::new()).await;

    let result = answer(
        &db,
        fold(
            traversal::g().n_with_label("Invoice"),
            Some(GroupKey::Expr(month_bucket("issued_on"))),
            Measure::Distinct {
                at: BindingTarget::Current,
            },
            &[FoldFn::Count],
        ),
    )
    .await;
    let counts: Vec<_> = result["groups"]
        .as_array()
        .unwrap()
        .iter()
        .map(|group| {
            (
                group["key"].as_str().unwrap(),
                group["count"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        counts,
        [
            ("2026-01", 1),
            ("2026-02", 3),
            ("2026-03", 2),
            ("2026-04", 1),
            ("2026-12", 1),
            ("before", 2),
        ]
    );
    assert_eq!(result["total"]["count"], 14);
    assert_eq!(
        result["total"]["skipped"], 4,
        "month text, garbage, the integer and the absent date give no bucket"
    );
}

#[tokio::test]
async fn binding_groups_and_measures_read_elements_bound_earlier_in_the_path() {
    let db = open("bindings").await;
    let red = node(&db, "Person", vec![("team", "red".into())]).await;
    let blue = node(&db, "Person", vec![("team", "blue".into())]).await;
    for (owner, score) in [(red, 3_i64), (red, 4), (blue, 10)] {
        let item = node(&db, "Item", vec![("score", score.into())]).await;
        edge(&db, "OWNS", owner, item).await;
    }
    let owned = || {
        traversal::g()
            .n_with_label("Person")
            .bind("p")
            .out(Some("OWNS"))
            .bind("i")
    };

    let by_team = answer(
        &db,
        fold(
            owned(),
            Some(GroupKey::BindingProp {
                binding: "p".into(),
                prop: "team".into(),
            }),
            Measure::BindingProp {
                binding: "i".into(),
                prop: "score".into(),
            },
            &[FoldFn::Count, FoldFn::Sum],
        ),
    )
    .await;
    assert_eq!(
        by_team["groups"],
        json!([
            { "key": "blue", "values": [1, 10.0], "count": 1, "skipped": 0 },
            { "key": "red", "values": [2, 7.0], "count": 2, "skipped": 0 },
        ])
    );

    // `$id` of a binding is its element id: group by the owner node itself.
    let by_owner = answer(
        &db,
        fold(
            owned(),
            Some(GroupKey::BindingProp {
                binding: "p".into(),
                prop: "$id".into(),
            }),
            Measure::Distinct {
                at: BindingTarget::Current,
            },
            &[FoldFn::Count],
        ),
    )
    .await;
    assert_eq!(
        by_owner["groups"],
        json!([
            { "key": red, "values": [2], "count": 2, "skipped": 0 },
            { "key": blue, "values": [1], "count": 1, "skipped": 0 },
        ])
    );

    // A binding the path never made leaves no value: every row is skipped.
    let unbound = answer(
        &db,
        fold(
            owned(),
            None,
            Measure::BindingProp {
                binding: "missing".into(),
                prop: "score".into(),
            },
            &[FoldFn::Sum],
        ),
    )
    .await;
    assert_eq!(
        unbound["total"],
        json!({ "values": [0.0], "count": 3, "skipped": 3 })
    );
}

#[tokio::test]
async fn distinct_on_counts_each_element_tuple_once_per_group_across_multi_hop_paths() {
    let db = open("distinct").await;
    // Two sources each reach the one target by two routes: four paths.
    let target = node(&db, "T", vec![("w", 7_i64.into())]).await;
    let middles = [
        node(&db, "M", Vec::new()).await,
        node(&db, "M", Vec::new()).await,
    ];
    for _ in 0..2 {
        let source = node(&db, "S", Vec::new()).await;
        for middle in middles {
            edge(&db, "E", source, middle).await;
        }
    }
    for middle in middles {
        edge(&db, "E", middle, target).await;
    }
    let paths = || {
        traversal::g()
            .n_with_label("S")
            .bind("s")
            .out(Some("E"))
            .bind("m")
            .out(Some("E"))
    };
    let by_target = |measure, distinct_on: &[&str]| {
        paths().aggregate_fold(
            Some(GroupKey::ElementId),
            measure,
            vec![FoldFn::Count, FoldFn::Sum],
            distinct_on.iter().map(|name| name.to_string()).collect(),
            None,
            FoldLimits::default(),
        )
    };
    let group_of = |result: &Value| result["groups"][0].clone();

    // Every path is a row, so the target's weight is counted four times.
    let all = answer(&db, by_target(Measure::Prop("w".into()), &[])).await;
    assert_eq!(
        group_of(&all),
        json!({ "key": target, "values": [4, 28.0], "count": 4, "skipped": 0 })
    );

    // One row per source, whichever middle it went through.
    let per_source = answer(&db, by_target(Measure::Prop("w".into()), &["s"])).await;
    assert_eq!(
        group_of(&per_source),
        json!({ "key": target, "values": [2, 14.0], "count": 2, "skipped": 0 })
    );

    // Per (source, middle): all four stay.
    let per_pair = answer(&db, by_target(Measure::Prop("w".into()), &["s", "m"])).await;
    assert_eq!(group_of(&per_pair)["count"], 4);

    // Per middle: two.
    let per_middle = answer(&db, by_target(Measure::Prop("w".into()), &["m"])).await;
    assert_eq!(group_of(&per_middle)["count"], 2);

    // The distinct measure deduplicates on the element it names.
    let distinct = answer(
        &db,
        by_target(
            Measure::Distinct {
                at: BindingTarget::Current,
            },
            &[],
        ),
    )
    .await;
    assert_eq!(group_of(&distinct)["count"], 1);
    let distinct = answer(
        &db,
        by_target(
            Measure::Distinct {
                at: BindingTarget::Binding("s".into()),
            },
            &[],
        ),
    )
    .await;
    assert_eq!(group_of(&distinct)["count"], 2, "two distinct sources");
    assert_eq!(distinct["total"]["count"], 2);
}

async fn limit_fixture(name: &str, groups: u32) -> HelixDB {
    let db = open(name).await;
    for key in 0..groups {
        node(&db, "Row", vec![("k", i64::from(key).into())]).await;
    }
    db
}

fn limited(limits: FoldLimits, measure: Measure) -> traversal::Traversal<traversal::Terminal> {
    traversal::g().n_with_label("Row").aggregate_fold(
        Some(GroupKey::ElementProp("k".into())),
        measure,
        vec![FoldFn::Count],
        Vec::new(),
        None,
        limits,
    )
}

#[tokio::test]
async fn the_group_limit_holds_exactly_at_the_boundary_and_fails_one_past_it() {
    let db = limit_fixture("max-groups", 5).await;
    let with = |max_groups| FoldLimits {
        max_groups,
        ..FoldLimits::default()
    };
    let measure = || Measure::Distinct {
        at: BindingTarget::Current,
    };

    let at_limit = answer(&db, limited(with(5), measure())).await;
    assert_eq!(at_limit["total_groups"], 5);
    assert!(at_limit.get("too_broad").is_none());

    // The count reports the groups held when the fold stopped.
    let past = answer(&db, limited(with(4), measure())).await;
    assert_eq!(past, json!({ "too_broad": { "groups": 4 } }));
}

#[tokio::test]
async fn the_pair_limit_holds_exactly_at_the_boundary_and_fails_one_past_it() {
    let db = limit_fixture("max-distinct", 3).await;
    let with = |max_distinct| FoldLimits {
        max_distinct,
        ..FoldLimits::default()
    };
    let measure = || Measure::Distinct {
        at: BindingTarget::Current,
    };

    assert_eq!(
        answer(&db, limited(with(3), measure())).await["total_groups"],
        3
    );
    assert_eq!(
        answer(&db, limited(with(2), measure())).await,
        json!({ "too_broad": { "pairs": 2 } })
    );
}

#[tokio::test]
async fn the_byte_limit_stops_a_fold_before_its_state_outgrows_it() {
    let db = limit_fixture("max-bytes", 3).await;
    let tiny = FoldLimits {
        max_bytes: 1,
        ..FoldLimits::default()
    };
    assert_eq!(
        answer(&db, limited(tiny, Measure::Prop("k".into()))).await,
        json!({ "too_broad": { "groups": 0 } })
    );
    let roomy = FoldLimits {
        max_bytes: 1 << 20,
        ..FoldLimits::default()
    };
    assert_eq!(
        answer(&db, limited(roomy, Measure::Prop("k".into()))).await["total_groups"],
        3
    );
}

#[tokio::test]
async fn invalid_folds_are_rejected_at_planning() {
    let db = open("invalid").await;
    node(&db, "Row", vec![("k", 1_i64.into())]).await;
    for limits in [
        FoldLimits {
            max_groups: 0,
            ..FoldLimits::default()
        },
        FoldLimits {
            max_distinct: 0,
            ..FoldLimits::default()
        },
        FoldLimits {
            max_bytes: 0,
            ..FoldLimits::default()
        },
    ] {
        let error = run(&db, limited(limits, Measure::Prop("k".into())))
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("invalid aggregate fold"),
            "{error}"
        );
    }
}

#[tokio::test]
async fn numeric_group_keys_of_different_widths_share_one_group() {
    let db = open("key-identity").await;
    for key in [
        PropertyValue::I64(1),
        PropertyValue::F64(1.0),
        PropertyValue::F32(1.0),
        PropertyValue::I64(2),
        PropertyValue::String("1".into()),
        PropertyValue::Bool(true),
    ] {
        node(&db, "Row", vec![("k", key), ("v", 1_i64.into())]).await;
    }
    let result = answer(
        &db,
        fold(
            traversal::g().n_with_label("Row"),
            Some(GroupKey::ElementProp("k".into())),
            Measure::Prop("v".into()),
            &[FoldFn::Count],
        ),
    )
    .await;
    // Storage total order: booleans, numbers, then strings.
    assert_eq!(
        result["groups"],
        json!([
            { "key": true, "values": [1], "count": 1, "skipped": 0 },
            { "key": 1, "values": [3], "count": 3, "skipped": 0 },
            { "key": 2, "values": [1], "count": 1, "skipped": 0 },
            { "key": "1", "values": [1], "count": 1, "skipped": 0 },
        ])
    );
}

#[tokio::test]
async fn a_top_k_of_one_and_a_fold_over_no_rows_are_well_formed() {
    let db = open("top-one").await;
    for (kind, v) in [("a", 5_i64), ("b", 9)] {
        node(&db, "Item", vec![("kind", kind.into()), ("v", v.into())]).await;
    }
    let top = |label: &'static str| {
        traversal::g().n_with_label(label).aggregate_fold(
            Some(GroupKey::ElementProp("kind".into())),
            Measure::Prop("v".into()),
            vec![FoldFn::Sum],
            Vec::new(),
            Some(Top {
                by: 0,
                desc: true,
                limit: 1,
            }),
            FoldLimits::default(),
        )
    };
    let best = answer(&db, top("Item")).await;
    assert_eq!(keys(&best), ["b"]);
    assert_eq!(best["total_groups"], 2);
    let none = answer(&db, top("Nothing")).await;
    assert_eq!(none["groups"], json!([]));
    assert_eq!(none["total_groups"], 0);
}
