//! Which count queries lower onto native count programs, and onto which.
//! Execution equivalence with row mode and the native frontend is covered by
//! the database's differential tests.
use helix_planner::{catalog, context, exec, ir, relational as r};

fn context(indexed: bool) -> context::PlannerContext {
    let mut context = context::PlannerContext::default();
    context.stats = context
        .stats
        .with_node_label_cardinality(ir::NonEmptyString::new("User").unwrap(), 100_000)
        .with_edge_label_cardinality(ir::NonEmptyString::new("FOLLOWS").unwrap(), 800_000);
    if indexed {
        for property in ["region", "email"] {
            let key = catalog::ScopedPropertyKey::try_new("User", property).unwrap();
            context.indexes = context.indexes.with_node_eq(key.clone());
            context.stats = context.stats.with_node_eq_cardinality(key.clone(), 1_000);
            if property == "email" {
                context.indexes.node_eq.insert(
                    key,
                    catalog::NodeEqualityIndexMeta::try_new("user_email")
                        .unwrap()
                        .with_uniqueness(catalog::IndexUniqueness::Unique),
                );
            }
        }
        let key = catalog::ScopedPropertyDirectionKey::try_new(
            "User",
            "age",
            helix_ast::index::RangeIndexDirection::Asc,
        )
        .unwrap();
        context.indexes = context.indexes.with_node_range(key.clone());
        context.stats = context.stats.with_node_range_cardinality(key, 30_000);
    }
    context
}

/// The steps of the one native count program, or `None` when row mode answers.
fn counts(query: r::Query, context: &context::PlannerContext) -> Option<Vec<exec::ExecCountPlan>> {
    let plan = r::plan(query, context).unwrap();
    let counts = plan.native_counts()?;
    let operator = &plan.query().operators()[1];
    assert!(
        matches!(operator, r::Operator::Project { .. }),
        "lowered counts fill a projection, not {operator:?}"
    );
    // One count step fills every item.
    assert_eq!(counts.plan().steps().len(), 1, "{counts:?}");
    // Explain shows the program that runs.
    let explained = serde_json::to_value(plan.explain()).unwrap();
    assert!(explained["native_counts"].is_object());
    Some(
        counts
            .plan()
            .steps()
            .iter()
            .map(|step| {
                let exec::ExecOp::Count { plan } = &step.op else {
                    panic!("lowered counts run only count steps, not {:?}", step.op);
                };
                (**plan).clone()
            })
            .collect(),
    )
}

fn cypher(text: &str, context: &context::PlannerContext) -> Option<Vec<exec::ExecCountPlan>> {
    counts(helix_cypher::compile(text).unwrap(), context)
}

fn cursor(plan: &exec::ExecCountPlan) -> &exec::ExecCountCursorPlan {
    let exec::ExecCountPlan::Stream(stream) = plan else {
        panic!("expected a streaming count, got {plan:?}");
    };
    &stream.cursor
}

#[test]
fn label_and_edge_type_counts_read_bitmap_cardinalities() {
    let context = context(false);
    for text in [
        "MATCH (n:User) RETURN count(*)",
        "MATCH (n:User) RETURN count(n)",
        "MATCH (n:User) RETURN count(DISTINCT n)",
        "MATCH (n) WHERE n:User RETURN count(n)",
        "MATCH (n:User) WITH count(*) AS c RETURN c + 1 AS next",
        // The binder projects the count before the arithmetic.
        "MATCH (n:User) RETURN count(*) + 1",
    ] {
        let plans = cypher(text, &context).unwrap_or_else(|| panic!("{text}"));
        assert!(
            matches!(plans.as_slice(), [exec::ExecCountPlan::NodeLabelBitmap { label, .. }] if label.as_ref() == "User"),
            "{text}: {plans:?}"
        );
    }
    // Items that count the same rows share one native count.
    let plans = cypher(
        "MATCH (n:User) RETURN count(n) AS a, count(*) AS b, count(DISTINCT n) AS c",
        &context,
    )
    .unwrap();
    assert!(
        matches!(
            plans.as_slice(),
            [exec::ExecCountPlan::NodeLabelBitmap { .. }]
        ),
        "{plans:?}"
    );
    for text in [
        "MATCH ()-[r:FOLLOWS]->() RETURN count(r)",
        "MATCH (a)<-[r:FOLLOWS]-(b) RETURN count(*)",
        "MATCH (a)-[r:FOLLOWS]->(b) RETURN count(DISTINCT r)",
    ] {
        let plans = cypher(text, &context).unwrap_or_else(|| panic!("{text}"));
        assert!(
            matches!(plans.as_slice(), [exec::ExecCountPlan::EdgeLabelBitmap { label, .. }] if label.as_ref() == "FOLLOWS"),
            "{text}: {plans:?}"
        );
    }
    let plans = cypher("MATCH (n) RETURN count(n)", &context).unwrap();
    assert!(matches!(
        plans.as_slice(),
        [exec::ExecCountPlan::NodeFullScan { .. }]
    ));
    let plans = cypher("MATCH ()-[r]->() RETURN count(r)", &context).unwrap();
    assert!(matches!(
        plans.as_slice(),
        [exec::ExecCountPlan::EdgeFullScan { .. }]
    ));
    // SQL translates to the same Cypher.
    let query = helix_cypher::sql::request::Request::new("SELECT count(*) FROM User")
        .compile()
        .unwrap()
        .into_parts()
        .0;
    assert!(matches!(
        counts(query, &context).unwrap().as_slice(),
        [exec::ExecCountPlan::NodeLabelBitmap { .. }]
    ));
}

#[test]
fn indexed_predicates_count_index_bitmaps_without_reading_nodes() {
    let indexed = context(true);
    let plans = cypher(
        "MATCH (n:User) WHERE n.region = 'eu' RETURN count(n)",
        &indexed,
    )
    .unwrap();
    assert!(
        matches!(plans.as_slice(), [exec::ExecCountPlan::NodeBitmap(_)]),
        "{plans:?}"
    );
    let plans = cypher("MATCH (n:User {region: 'eu'}) RETURN count(*)", &indexed).unwrap();
    assert!(matches!(
        plans.as_slice(),
        [exec::ExecCountPlan::NodeBitmap(_)]
    ));
    let plans = cypher(
        "MATCH (n:User) WHERE n.email = 'a@b' RETURN count(n)",
        &indexed,
    )
    .unwrap();
    assert!(
        matches!(plans.as_slice(), [exec::ExecCountPlan::NodeUnique(_)]),
        "{plans:?}"
    );
    assert!(cypher(
        "MATCH (n:User) WHERE n.region IN ['eu', null, 'us'] RETURN count(n)",
        &indexed,
    )
    .is_some());
    assert!(cypher(
        "MATCH (n:User) WHERE n.age >= 30 AND n.age < 40 RETURN count(n)",
        &indexed,
    )
    .is_some());
    // A bound parameter is the value it is bound to.
    let bind = |name: &str, value| {
        let mut context = indexed.clone();
        let mut params = context::ParamBindings::default();
        params
            .values
            .insert(ir::NonEmptyString::new(name).unwrap(), value);
        context.params = params.into();
        context
    };
    let bound = bind(
        "region",
        helix_ast::value::PropertyValue::String("eu".into()),
    );
    let plans = cypher(
        "MATCH (n:User) WHERE n.region = $region RETURN count(n)",
        &bound,
    )
    .unwrap();
    assert!(matches!(
        plans.as_slice(),
        [exec::ExecCountPlan::NodeBitmap(_)]
    ));
    // A null parameter never equals a value; native equality would match a
    // missing property.
    let bound = bind("region", helix_ast::value::PropertyValue::Null);
    assert!(cypher(
        "MATCH (n:User) WHERE n.region = $region RETURN count(n)",
        &bound,
    )
    .is_none());
}

#[test]
fn residual_predicates_stay_in_row_mode_and_expansions_lower() {
    let context = context(false);
    // Row mode reads the records a residual predicate tests in batches.
    for text in [
        "MATCH (n:User) WHERE n.region = 'eu' RETURN count(n)",
        "MATCH (n:User) WHERE n.region CONTAINS 'e' RETURN count(n)",
        "MATCH (n:User) RETURN count(n.region)",
        "MATCH (n:User)-[:FOLLOWS]->(m) WHERE m.region = 'eu' RETURN count(m)",
        "MATCH (n:User)-[:FOLLOWS]->(m) RETURN count(m.region)",
    ] {
        assert!(cypher(text, &context).is_none(), "{text}");
    }
    for text in [
        "MATCH (n:User)-[:FOLLOWS]->(m) RETURN count(m)",
        "MATCH (m)<-[:FOLLOWS]-(n:User) RETURN count(*)",
        "MATCH (n:User)-[r:FOLLOWS]->(m) RETURN count(r)",
        "MATCH (n:User)-[:FOLLOWS]->(m:User) RETURN count(m)",
        "MATCH (n:User)-[]->(m) RETURN count(m)",
    ] {
        let plans = cypher(text, &context).unwrap_or_else(|| panic!("{text}"));
        let [plan] = plans.as_slice() else {
            panic!("{text}: {plans:?}");
        };
        // Filters and expansions over the anchor's label bitmap.
        let mut cursor = cursor(plan);
        let mut expansions = 0;
        while let exec::ExecCountCursorPlan::Filter { input, .. }
        | exec::ExecCountCursorPlan::IndexMembership { input, .. }
        | exec::ExecCountCursorPlan::Expand { input, .. } = cursor
        {
            expansions += usize::from(matches!(cursor, exec::ExecCountCursorPlan::Expand { .. }));
            cursor = input;
        }
        assert!(
            expansions > 0 && matches!(cursor, exec::ExecCountCursorPlan::NodeLabelBitmap(_)),
            "{text}: {plan:?}"
        );
    }
}

#[test]
fn constrained_endpoints_anchor_on_the_cheaper_side() {
    let mut context = context(true);
    context.stats = context
        .stats
        .with_node_label_cardinality(ir::NonEmptyString::new("Other").unwrap(), 10);
    // Label-only endpoints: the walk starts from the smaller label, in either
    // pattern direction, and follows the relationship's direction from there.
    for (text, direction) in [
        (
            "MATCH (n:User)-[:FOLLOWS]->(m:Other) RETURN count(*)",
            ir::ExpandDirection::In,
        ),
        (
            "MATCH (n:User)<-[:FOLLOWS]-(m:Other) RETURN count(n)",
            ir::ExpandDirection::Out,
        ),
        (
            "MATCH (m:Other)-[r:FOLLOWS]->(n:User) RETURN count(r)",
            ir::ExpandDirection::Out,
        ),
        (
            "MATCH (m:Other)<-[:FOLLOWS]-(n:User) RETURN count(*)",
            ir::ExpandDirection::In,
        ),
    ] {
        let plans = cypher(text, &context).unwrap_or_else(|| panic!("{text}"));
        let [plan] = plans.as_slice() else {
            panic!("{text}: {plans:?}");
        };
        let mut cursor = cursor(plan);
        // The expansion nearest the anchor walks the relationship.
        let mut walked = None;
        while let exec::ExecCountCursorPlan::IndexMembership { input, .. }
        | exec::ExecCountCursorPlan::Expand { input, .. } = cursor
        {
            walked = match cursor {
                exec::ExecCountCursorPlan::Expand { plan, .. } => Some(plan.direction),
                _ => walked,
            };
            cursor = input;
        }
        assert!(
            matches!(cursor, exec::ExecCountCursorPlan::NodeLabelBitmap(label) if label.as_ref() == "Other"),
            "{text}: {plan:?}"
        );
        assert_eq!(walked, Some(direction), "{text}: {plan:?}");
    }
    // A property predicate on either constrained endpoint keeps row mode. An
    // index lookup anchors a walk row mode answers from a few records, while
    // the native walk would still test the other endpoint's label bitmap.
    for text in [
        "MATCH (n:User)-[:FOLLOWS]->(m:User) WHERE m.email = 'a@b' RETURN count(*)",
        "MATCH (n:User)<-[:FOLLOWS]-(m:User) WHERE m.email = 'a@b' RETURN count(n)",
        "MATCH (m:User {email: 'a@b'})-[:FOLLOWS]->(n:User) RETURN count(*)",
        "MATCH (n:User)-[r:FOLLOWS]->(m:User) WHERE n.region = 'eu' AND m.email = 'a@b' \
         RETURN count(r)",
        "MATCH (n:User)-[:FOLLOWS]->(m:User) WHERE n.region = 'eu' RETURN count(*)",
    ] {
        assert!(cypher(text, &context).is_none(), "{text}");
    }
    // With the other endpoint unconstrained, the lookup anchors the count.
    for text in [
        "MATCH (m:User {email: 'a@b'})-[:FOLLOWS]->(n) RETURN count(n)",
        "MATCH (n)-[:FOLLOWS]->(m:User) WHERE m.email = 'a@b' RETURN count(*)",
    ] {
        let plans = cypher(text, &context).unwrap_or_else(|| panic!("{text}"));
        let [plan] = plans.as_slice() else {
            panic!("{text}: {plans:?}");
        };
        let mut cursor = cursor(plan);
        while let exec::ExecCountCursorPlan::Expand { input, .. } = cursor {
            cursor = input;
        }
        assert!(
            matches!(cursor, exec::ExecCountCursorPlan::NodeUnique { .. }),
            "{text}: {plan:?}"
        );
    }
}

#[test]
fn semantics_native_counts_cannot_match_stay_in_row_mode() {
    let indexed = context(true);
    let lowered = [
        // An unmatched OPTIONAL MATCH counts one null row.
        "OPTIONAL MATCH (n:User) RETURN count(*)",
        // Grouping, distinct values and other aggregates.
        "MATCH (n:User) RETURN n.region, count(*)",
        "MATCH (n:User) RETURN count(DISTINCT n.region)",
        "MATCH (n:User) RETURN count(*), sum(n.age)",
        "MATCH (n:User) RETURN DISTINCT count(*)",
        "MATCH (n:User) RETURN count(*) LIMIT 1",
        "MATCH (n:User) RETURN count(*) SKIP 1",
        "MATCH (n:User) RETURN count(*) LIMIT 0",
        "MATCH (n:User) WITH count(*) AS c WHERE c > 1 RETURN c",
        // Native negation and inequality keep rows Cypher's null rejects.
        "MATCH (n:User) WHERE NOT n.region = 'eu' RETURN count(n)",
        "MATCH (n:User) WHERE n.region <> 'eu' RETURN count(n)",
        "MATCH (n:User) WHERE n.region = 'eu' XOR n.email = 'a' RETURN count(n)",
        // Null, collections, NaN and boolean ordering.
        "MATCH (n:User) WHERE n.region = null RETURN count(n)",
        "MATCH (n:User) WHERE n.region = ['eu'] RETURN count(n)",
        "MATCH (n:User) WHERE n.region IN [['eu']] RETURN count(n)",
        "MATCH (n:User) WHERE n.age = 0.0 / 0.0 RETURN count(n)",
        "MATCH (n:User) WHERE n.vip < true RETURN count(n)",
        "MATCH (n:User) WHERE n.region STARTS WITH 1 RETURN count(n)",
        // Regex is anchored in Cypher and unanchored natively.
        "MATCH (n:User) WHERE n.region =~ 'e.*' RETURN count(n)",
        // Expressions natively evaluated differently, or not at all.
        "MATCH (n:User) WHERE toLower(n.region) = 'eu' RETURN count(n)",
        "MATCH (n:User) WHERE n.region = n.email RETURN count(n)",
        "MATCH (n:User) WHERE true RETURN count(n)",
        "MATCH (n:User) WHERE n:Other RETURN count(n)",
        "MATCH (n:User) WHERE n:User OR n.region = 'eu' RETURN count(n)",
        // Patterns other than one node or one directed single-type hop.
        "MATCH (a:User)-[:FOLLOWS]-(b) RETURN count(*)",
        "MATCH (a:User)-[:FOLLOWS|LIKES]->(b) RETURN count(*)",
        "MATCH (a:User)-[:FOLLOWS {since: 1}]->(b) RETURN count(*)",
        "MATCH (a:User)-[:FOLLOWS]->(a) RETURN count(*)",
        "MATCH (a:User)-[:FOLLOWS]->(b)-[:FOLLOWS]->(c) RETURN count(*)",
        "MATCH (a:User), (b:User) RETURN count(*)",
        // Another comma-separated node multiplies the relationship's rows.
        "MATCH (a:User)-[:FOLLOWS]->(b), (c:User) RETURN count(*)",
        "MATCH ()-[r:FOLLOWS]->(), (c:User) RETURN count(r)",
        "MATCH (a:User)-[:FOLLOWS]->(b), (c) WHERE c.email = 'a@b' RETURN count(*)",
        "MATCH p = (a:User)-[:FOLLOWS]->(b) RETURN count(p)",
        "MATCH (a:User)-[r:FOLLOWS]->(b) WHERE r.since = 1 RETURN count(*)",
        // An expanded endpoint repeats across rows.
        "MATCH (a:User)-[:FOLLOWS]->(b) RETURN count(DISTINCT b)",
        "MATCH (a:User)-[:FOLLOWS]->(b) RETURN count(DISTINCT a)",
        // Writes and later references to matched elements.
        "MATCH (n:User) WITH count(*) AS c CREATE (:Total {c: c})",
        "MATCH (n:User) WITH n, count(*) AS c RETURN n, c",
    ]
    .into_iter()
    .filter(|text| cypher(text, &indexed).is_some())
    .collect::<Vec<_>>();
    assert!(lowered.is_empty(), "{lowered:#?}");
    let mut params = context::ParamBindings::default();
    for (name, value) in [
        ("nan", helix_ast::value::PropertyValue::F64(f64::NAN)),
        (
            "list",
            helix_ast::value::PropertyValue::StringArray(vec!["eu".into()]),
        ),
    ] {
        params
            .values
            .insert(ir::NonEmptyString::new(name).unwrap(), value);
    }
    let mut bound = indexed.clone();
    bound.params = params.into();
    for text in [
        "MATCH (n:User) WHERE n.region = $nan RETURN count(n)",
        "MATCH (n:User) WHERE n.region = $list RETURN count(n)",
    ] {
        assert!(cypher(text, &bound).is_none(), "{text}");
    }
    // A list parameter's members are admitted like a literal list's.
    assert!(cypher(
        "MATCH (n:User) WHERE n.region IN $list RETURN count(n)",
        &bound
    )
    .is_some());
}
