use crate::allocations;
use helix_planner::{catalog, context, cost, exec, ir, properties, relational as r};
use std::collections::{BTreeMap, BTreeSet};

#[test]
fn all_sources_share_one_budget_and_have_deterministic_fallbacks() {
    let query = helix_cypher::compile("MATCH (a:A),(b:B),(c:C) RETURN a,b,c").unwrap();
    let mut context = context::PlannerContext::default();
    context.optimizer_limits.memo_groups = properties::PositiveUsize::at_least_one(1);
    context.optimizer_limits.rule_fires = properties::PositiveUsize::at_least_one(1);
    let first = r::plan(query.clone(), &context).unwrap();
    let second = r::plan(query, &context).unwrap();
    assert!(first.metrics.guardrail_hit);
    assert!(first
        .explain()
        .notices
        .contains(&r::PlanNotice::OptimizerBudgetExhausted));
    // Every root is seeded (three sources, the pattern and the row
    // pipeline), but the sources share one query's budget, so nothing
    // grows past the seed and only one rule fires.
    assert_eq!(first.metrics.memo_groups, 5);
    assert_eq!(first.metrics.memo_exprs, 5);
    assert!(first.metrics.rule_fires <= 1);
    assert_eq!(first.matches()[&0].steps, second.matches()[&0].steps);
    assert_eq!(first.matches()[&0].cartesian_products, 2);
    assert_eq!(first.matches()[&0].sources.len(), 3);
}

#[test]
fn indexed_cardinality_selects_the_start_and_preserves_optional_boundaries() {
    let query = helix_cypher::compile(
        "MATCH (a:N)-[:R]->(b:N {key:7}) OPTIONAL MATCH (b)-[:R]->(c:N) RETURN a,b,c",
    )
    .unwrap();
    let key = catalog::ScopedPropertyKey::try_new("N", "key").unwrap();
    let context = context::PlannerContext {
        indexes: catalog::IndexCatalogSnapshot::default().with_node_eq(key.clone()),
        stats: context::StatsSnapshot::default()
            .with_node_label_cardinality(ir::NonEmptyString::new("N").unwrap(), 1_000_000)
            .with_node_eq_cardinality(key, 1),
        ..context::PlannerContext::default()
    };
    let plan = r::plan(query, &context).unwrap();
    let b = r::Slot(
        plan.query()
            .bindings()
            .iter()
            .position(|binding| binding.name == "b")
            .unwrap() as u32,
    );
    assert_eq!(plan.matches()[&0].steps[0], r::MatchStep::Scan(b));
    assert_eq!(plan.matches()[&1].incoming, BTreeSet::from([b]));
    assert_eq!(
        plan.matches()[&0]
            .sources
            .iter()
            .find(|s| s.slot == b)
            .unwrap()
            .estimated_rows,
        1
    );
}

#[test]
fn membership_sources_respect_the_union_budget_and_constraint_totality() {
    #[derive(Debug, PartialEq)]
    enum Source {
        Scan,
        Point,
        Unique,
        Union,
        Range,
        Empty,
    }
    let key = catalog::ScopedPropertyKey::try_new("N", "key").unwrap();
    let mut indexes = catalog::IndexCatalogSnapshot::default().with_node_eq(key);
    indexes.node_eq.insert(
        catalog::ScopedPropertyKey::try_new("N", "email").unwrap(),
        catalog::NodeEqualityIndexMeta::try_new("node_eq:N:email")
            .unwrap()
            .with_uniqueness(catalog::IndexUniqueness::Unique),
    );
    let region = catalog::ScopedPropertyKey::try_new("N", "region").unwrap();
    indexes = indexes
        .with_node_eq(region.clone())
        .with_node_eq(catalog::ScopedPropertyKey::try_new("N", "name").unwrap())
        .with_node_range(
            catalog::ScopedPropertyDirectionKey::try_new(
                "N",
                "age",
                helix_ast::index::RangeIndexDirection::Desc,
            )
            .unwrap(),
        );
    let source = |text: &str, limit: usize, parameter: Option<helix_ast::value::PropertyValue>| {
        let mut context = context::PlannerContext {
            indexes: indexes.clone(),
            stats: context::StatsSnapshot::default()
                .with_node_label_cardinality(ir::NonEmptyString::new("N").unwrap(), 1_000_000)
                .with_node_eq_cardinality(region.clone(), 250_000),
            ..context::PlannerContext::default()
        };
        context.limits.max_index_union_branches = context::IndexUnionBranchLimit::from_usize(limit);
        if let Some(value) = parameter {
            context
                .params
                .make_mut()
                .values
                .insert(ir::NonEmptyString::new("keys").unwrap(), value);
        }
        let plan = r::plan(helix_cypher::compile(text).unwrap(), &context).unwrap();
        let [step] = plan.matches()[&0].sources[0].access.steps() else {
            panic!("single access step: {text}");
        };
        let exec::ExecOp::Access { plan: access } = &step.op else {
            panic!("access step: {text}");
        };
        match access.as_ref() {
            exec::ExecAccessPlan::Node(exec::ExecNodeAccessPlan::LabelScan { .. }) => Source::Scan,
            exec::ExecAccessPlan::Node(exec::ExecNodeAccessPlan::Bitmap { .. }) => Source::Point,
            exec::ExecAccessPlan::Node(exec::ExecNodeAccessPlan::Unique { .. }) => Source::Unique,
            exec::ExecAccessPlan::Node(exec::ExecNodeAccessPlan::SecondarySet { .. }) => {
                Source::Union
            }
            exec::ExecAccessPlan::Node(exec::ExecNodeAccessPlan::RangeIndex { .. }) => {
                Source::Range
            }
            exec::ExecAccessPlan::Node(exec::ExecNodeAccessPlan::Empty) => Source::Empty,
            other @ (exec::ExecAccessPlan::Node(_)
            | exec::ExecAccessPlan::Edge(_)
            | exec::ExecAccessPlan::Limited(_)) => panic!("unexpected source {other:?}: {text}"),
        }
    };
    let membership = |list: &str| format!("MATCH (n:N) WHERE n.key IN {list} RETURN n");
    for (list, limit, expected) in [
        ("[1, 2, 3]", 3, Source::Union),
        ("[1, 2, 3, 4]", 3, Source::Scan),
        ("[1, 2, 3]", 2, Source::Scan),
        ("[1, 2]", 0, Source::Scan),
        ("[1, 1, null]", 0, Source::Point),
        ("[1]", 64, Source::Point),
        ("[]", 0, Source::Empty),
        ("[null]", 64, Source::Empty),
        ("null", 64, Source::Empty),
        ("[[1], 2]", 64, Source::Scan),
    ] {
        assert_eq!(
            source(&membership(list), limit, None),
            expected,
            "{list} within {limit}"
        );
    }
    use helix_ast::value::PropertyValue as P;
    for (value, expected) in [
        (P::Array(vec![P::I64(1), P::Null, P::I64(2)]), Source::Union),
        (P::Array(vec![P::Array(vec![P::I64(1)])]), Source::Scan),
        (P::Null, Source::Empty),
        (P::I64(3), Source::Scan),
    ] {
        assert_eq!(
            source(
                "MATCH (n:N) WHERE n.key IN $keys RETURN n",
                64,
                Some(value.clone())
            ),
            expected,
            "{value:?}"
        );
    }
    // An index source would skip the failing expression for every other node.
    for text in [
        "MATCH (n:N) WHERE n.key IN [1, 2] AND n.x / 0 = 1 RETURN n",
        "MATCH (n:N {name: toString(1 / $z)}) WHERE n.key IN [1] RETURN n",
        "MATCH (n:N {key: 1, name: toString(1 / $z)}) RETURN n",
        "MATCH (n:N)-[:R {w: 1 / $z}]->(m) WHERE n.key = 1 RETURN n",
    ] {
        assert_eq!(source(text, 64, None), Source::Scan, "{text}");
    }
    assert_eq!(
        source(
            "MATCH (n:N {key: $keys, name: 'a'}) RETURN n",
            64,
            Some(P::I64(1))
        ),
        Source::Point
    );
    // An exact equality lookup is kept rather than replaced by a set.
    for (text, expected) in [
        (
            "MATCH (n:N {email: 'a'}) WHERE n.key IN [1, 2] RETURN n",
            Source::Unique,
        ),
        (
            "MATCH (n:N) WHERE n.email = 'a' AND n.key IN [1, 2] RETURN n",
            Source::Unique,
        ),
        (
            "MATCH (n:N {key: 1}) WHERE n.key IN [1, 2, 3] RETURN n",
            Source::Point,
        ),
        (
            "MATCH (n:N) WHERE n.email IN ['a', 'b'] RETURN n",
            Source::Union,
        ),
        // Without statistics a set never estimates fewer rows than one equality.
        (
            "MATCH (n:N) WHERE n.name = 'x' AND n.key IN [1, 2] RETURN n",
            Source::Point,
        ),
        (
            "MATCH (n:N) WHERE n.name = 'x' AND (n.key = 1 OR n.key = 2) RETURN n",
            Source::Point,
        ),
        // A set on another property competes with an unselective equality.
        (
            "MATCH (n:N) WHERE n.region = 'eu' AND n.key IN [1, 2] RETURN n",
            Source::Union,
        ),
        (
            "MATCH (n:N) WHERE n.region = 'eu' AND (n.key = 1 OR n.key = 2) RETURN n",
            Source::Union,
        ),
        (
            "MATCH (n:N) WHERE n.region = 'eu' AND n.email IN ['a', 'b'] RETURN n",
            Source::Union,
        ),
    ] {
        assert_eq!(source(text, 64, None), expected, "{text}");
    }
    // Storage rejects oversized lookups, so they keep the exact label scan.
    let oversized = P::String("x".repeat(ir::MAX_INDEXED_EQUALITY_BYTES));
    for text in [
        "MATCH (n:N) WHERE n.key IN [1, $keys] RETURN n",
        "MATCH (n:N) WHERE n.key = $keys RETURN n",
        "MATCH (n:N {key: $keys}) RETURN n",
    ] {
        assert_eq!(
            source(text, 64, Some(oversized.clone())),
            Source::Scan,
            "{text}"
        );
    }
    assert_eq!(
        source(
            "MATCH (n:N) WHERE n.key IN $keys RETURN n",
            64,
            Some(P::Array(vec![P::I64(1), oversized]))
        ),
        Source::Scan
    );
    // Comparisons, string predicates, label and null tests, and their boolean
    // combinations return null for mismatched types, so they keep the index.
    for sibling in [
        "n.age > 20",
        "n.age <= $keys",
        "n.age < n.limit AND n.age <> 3",
        "n.name STARTS WITH 'a'",
        "n.name ENDS WITH 'a' OR n.name CONTAINS 'b'",
        "n.nick IS NULL OR n.nick IS NOT NULL",
        "NOT (n.age >= 1)",
        "n:N XOR n.age = 1",
        "null",
    ] {
        for (predicate, expected) in [
            ("n.email = 'a'", Source::Unique),
            ("n.key IN [1, 2]", Source::Union),
        ] {
            let text = format!("MATCH (n:N) WHERE {predicate} AND ({sibling}) RETURN n");
            assert_eq!(source(&text, 64, Some(P::I64(3))), expected, "{text}");
        }
    }
    // Boolean parameters, collection literals and projected conditions cannot
    // fail; a parameter that is not boolean fails as a condition.
    for (text, parameter, expected) in [
        (
            "MATCH (n:N) WHERE n.email = 'a' AND $keys RETURN n",
            P::Bool(true),
            Source::Unique,
        ),
        (
            "MATCH (n:N) WHERE n.email = 'a' AND NOT $keys RETURN n",
            P::Null,
            Source::Unique,
        ),
        (
            "MATCH (n:N) WHERE n.email = 'a' AND $keys RETURN n",
            P::I64(1),
            Source::Scan,
        ),
        (
            "MATCH (n:N) WHERE n.email = 'a' AND {a: n.age} = {a: [1, $keys]} RETURN n",
            P::I64(1),
            Source::Unique,
        ),
        (
            "MATCH (n:N) WITH n, [1, 2] AS xs WHERE n.email = 'a' RETURN n",
            P::Null,
            Source::Unique,
        ),
        (
            "MATCH (n:N) WITH n, n.age > 3 AS adult WHERE adult AND n.email = 'a' RETURN n",
            P::Null,
            Source::Unique,
        ),
    ] {
        assert_eq!(source(text, 64, Some(parameter)), expected, "{text}");
    }
    // Arithmetic, functions, non-boolean operands and unbound parameters can fail.
    for sibling in [
        "n.age + 1 > 20",
        "toLower(n.name) = 'a'",
        "NOT n.flag",
        "n.flag AND true",
        "n.age > $missing",
        "n.age IN [1, $missing]",
    ] {
        let text = format!("MATCH (n:N) WHERE n.email = 'a' AND ({sibling}) RETURN n");
        assert_eq!(source(&text, 64, None), Source::Scan, "{text}");
    }
    // WHERE after a pass-through WITH drops the same rows as a MATCH WHERE.
    for (text, expected) in [
        (
            "MATCH (n:N) WITH n WHERE n.email = 'a' RETURN n",
            Source::Unique,
        ),
        (
            "MATCH (n:N) WITH n AS m WHERE m.email = 'a' RETURN m",
            Source::Unique,
        ),
        (
            "MATCH (n:N) WITH n.email AS e, n WHERE e = $keys RETURN n",
            Source::Unique,
        ),
        (
            "MATCH (n:N) WHERE n.age > 1 WITH n WITH n WHERE n.key IN [1, 2] RETURN n",
            Source::Union,
        ),
        (
            "MATCH (n:N) WITH n, 'x' AS c WHERE n.key = 1 OR n.key = 2 RETURN n",
            Source::Union,
        ),
        // A later WHERE that can fail ends the walk but keeps earlier predicates.
        (
            "MATCH (n:N) WHERE n.email = 'a' WITH n WHERE n.age + 1 > 3 RETURN n",
            Source::Unique,
        ),
        (
            "MATCH (n:N) WITH n WHERE n.email = 'a' WITH n WHERE toLower(n.name) = 'x' RETURN n",
            Source::Unique,
        ),
        (
            "MATCH (n:N) WITH n WHERE n.age + 1 > 3 WITH n WHERE n.email = 'a' RETURN n",
            Source::Scan,
        ),
        // A window, DISTINCT, aggregation or a failing item runs first.
        (
            "MATCH (n:N) WITH n ORDER BY n.age LIMIT 3 WHERE n.email = 'a' RETURN n",
            Source::Scan,
        ),
        (
            "MATCH (n:N) WITH DISTINCT n WHERE n.email = 'a' RETURN n",
            Source::Scan,
        ),
        (
            "MATCH (n:N) WITH n, count(*) AS c WHERE n.email = 'a' RETURN n",
            Source::Scan,
        ),
        (
            "MATCH (n:N) WITH n, 1 / n.age AS x WHERE n.email = 'a' RETURN n",
            Source::Scan,
        ),
        (
            "MATCH (n:N) WITH n WHERE n.email = 'a' AND toLower(n.name) = 'x' RETURN n",
            Source::Scan,
        ),
        (
            "MATCH (n:N) UNWIND [1] AS x WITH n WHERE n.email = 'a' RETURN n",
            Source::Scan,
        ),
        (
            "OPTIONAL MATCH (n:N) WITH n WHERE n.email = 'a' RETURN n",
            Source::Scan,
        ),
    ] {
        assert_eq!(
            source(text, 64, Some(P::String("a".into()))),
            expected,
            "{text}"
        );
    }
    // Orderable literal and bound-parameter comparisons read a range index.
    let oversized = "x".repeat(ir::MAX_INDEXED_EQUALITY_BYTES / 2 + 1);
    for (text, expected) in [
        ("MATCH (n:N) WHERE n.age > 20 RETURN n", Source::Range),
        (
            "MATCH (n:N) WHERE 20 < n.age AND n.age <= $keys RETURN n",
            Source::Range,
        ),
        (
            "MATCH (n:N) WHERE n.age >= 'a' AND n.age < 2.5 RETURN n",
            Source::Range,
        ),
        ("MATCH (n:N) WITH n WHERE n.age < 3 RETURN n", Source::Range),
        (
            "MATCH (n:N) WHERE n.email = 'a' AND n.age > 20 RETURN n",
            Source::Unique,
        ),
        ("MATCH (n:N) WHERE n.age > true RETURN n", Source::Scan),
        ("MATCH (n:N) WHERE n.age > null RETURN n", Source::Scan),
        ("MATCH (n:N) WHERE n.age > [1] RETURN n", Source::Scan),
        ("MATCH (n:N) WHERE n.age > $missing RETURN n", Source::Scan),
        ("MATCH (n:N) WHERE n.age + 1 > 20 RETURN n", Source::Scan),
        (
            "MATCH (n:N) WHERE n.age > 20 OR n.age < 1 RETURN n",
            Source::Scan,
        ),
        ("MATCH (n:N) WHERE n.other > 20 RETURN n", Source::Scan),
    ] {
        assert_eq!(source(text, 64, Some(P::I64(30))), expected, "{text}");
    }
    assert_eq!(
        source(
            "MATCH (n:N) WHERE n.age > $keys RETURN n",
            64,
            Some(P::String(oversized))
        ),
        Source::Scan
    );
    // A WHERE label test names the source label; null never equals a value;
    // every occurrence of a repeated variable constrains its source; and a
    // range index answers an equality with the closed range [v, v].
    for (text, parameter, expected) in [
        ("MATCH (n) WHERE n:N RETURN n", P::Null, Source::Scan),
        (
            "MATCH (n) WHERE n:N AND n.key = 1 RETURN n",
            P::Null,
            Source::Point,
        ),
        (
            "MATCH (n) WHERE n.key = 1 AND (n:N) RETURN n",
            P::Null,
            Source::Point,
        ),
        (
            "MATCH (n:N) WHERE n.key = null RETURN n",
            P::Null,
            Source::Empty,
        ),
        ("MATCH (n:N {key: $keys}) RETURN n", P::Null, Source::Empty),
        (
            "MATCH (n:N)-[:R]->(m), (n {email: 'a'}) RETURN n",
            P::Null,
            Source::Unique,
        ),
        (
            "MATCH (n:N) WHERE n.age = 5 RETURN n",
            P::Null,
            Source::Range,
        ),
        (
            "MATCH (n:N {age: $keys}) RETURN n",
            P::I64(5),
            Source::Range,
        ),
    ] {
        assert_eq!(source(text, 64, Some(parameter)), expected, "{text}");
    }
    // Equalities of one property joined by OR read the index like IN.
    for (text, expected) in [
        (
            "MATCH (n:N) WHERE n.key = 1 OR n.key = 2 RETURN n",
            Source::Union,
        ),
        (
            "MATCH (n:N) WHERE n.email = 'a' OR 'b' = n.email RETURN n",
            Source::Union,
        ),
        (
            "MATCH (n:N) WHERE n.key = 1 OR (n.key = 1 OR n.key = null) RETURN n",
            Source::Point,
        ),
        (
            "MATCH (n:N) WHERE (n.key = 1 OR n.key = $keys) AND n.age > 1 RETURN n",
            Source::Union,
        ),
        (
            "MATCH (n:N) WHERE n.key = 1 OR n.email = 'a' RETURN n",
            Source::Scan,
        ),
        (
            "MATCH (n:N) WHERE n.key = 1 OR n.key > 2 RETURN n",
            Source::Scan,
        ),
        (
            "MATCH (n:N) WHERE n.key = 1 OR n.key = n.age RETURN n",
            Source::Scan,
        ),
    ] {
        assert_eq!(source(text, 64, Some(P::I64(3))), expected, "{text}");
    }
}

#[test]
fn correlated_lookups_accept_bound_parameters_in_the_predicate() {
    let mut context = context::PlannerContext {
        indexes: catalog::IndexCatalogSnapshot::default()
            .with_node_eq(catalog::ScopedPropertyKey::try_new("N", "key").unwrap()),
        ..context::PlannerContext::default()
    };
    let lookups_of = |context: &context::PlannerContext, text: &str| {
        r::plan(helix_cypher::compile(text).unwrap(), context)
            .unwrap()
            .matches()
            .values()
            .flat_map(|plan| &plan.steps)
            .filter(|step| matches!(step, r::MatchStep::IndexLookup(_)))
            .count()
    };
    let lookups = |context: &context::PlannerContext| {
        lookups_of(
            context,
            "UNWIND [1, 2, 3] AS k MATCH (n:N {key: k}) WHERE n.region = $r RETURN n",
        )
    };
    // An unbound parameter could fail on a row the lookup would skip.
    assert_eq!(lookups(&context), 0);
    context.params.make_mut().values.insert(
        ir::NonEmptyString::new("r").unwrap(),
        helix_ast::value::PropertyValue::from("us"),
    );
    assert_eq!(lookups(&context), 1);
    // A later WHERE that can fail runs after the lookup and keeps it.
    assert_eq!(
        lookups_of(
            &context,
            "UNWIND [1, 2] AS k MATCH (n:N {key: k}) WITH n WHERE n.age + 0 > 0 RETURN n",
        ),
        1
    );
}

#[test]
fn property_hydration_excludes_identity_and_unused_bindings() {
    let query = helix_cypher::compile("MATCH (n:N),(m:M) RETURN id(n), n.name, labels(m)").unwrap();
    let r::Operator::Project { items, .. } = &query.operators()[1] else {
        panic!("projection");
    };
    let mut demand = BTreeMap::new();
    items[0].expression.graph_requirements(&mut demand);
    assert!(demand.is_empty());
    for item in &items[1..] {
        item.expression.graph_requirements(&mut demand);
    }
    assert_eq!(demand.len(), 2);
    let n = items[1].expression.slots().into_iter().next().unwrap();
    assert!(demand[&n].contains("name"));
    assert!(!demand[&n].contains("unrelated"));
}

#[test]
fn numeric_predicate_equality_is_separate_from_grouping() {
    assert_eq!(r::Value::Null.equals(&r::Value::Null), None);
    assert!(r::Value::Null.total_cmp(&r::Value::Null).is_eq());
    assert_eq!(
        r::Value::Float(f64::NAN).equals(&r::Value::Float(f64::NAN)),
        Some(false)
    );
    assert_eq!(
        r::Value::Integer(i64::MAX).equals(&r::Value::Float(i64::MAX as f64)),
        Some(false)
    );
    assert_eq!(
        r::Value::Integer(9_007_199_254_740_993).equals(&r::Value::Float(9_007_199_254_740_992.0)),
        Some(false)
    );
    assert_eq!(
        r::Value::List(vec![r::Value::Null, r::Value::Integer(1)])
            .equals(&r::Value::List(vec![r::Value::Null, r::Value::Integer(2)])),
        Some(false)
    );
}

#[test]
fn validated_plans_reject_malformed_paths_and_dangling_slots() {
    let binding = r::Binding {
        name: "n".into(),
        kind: r::BindingType::Node,
        nullable: false,
        value_type: r::ValueType::Node,
    };
    let invalid = r::Operator::Unwind {
        expression: r::Expression::Slot(r::Slot(999)),
        slot: r::Slot(0),
    };
    assert_eq!(
        r::Query::new(vec![binding.clone()], vec![invalid], vec![])
            .unwrap_err()
            .detail,
        "unbound_slot"
    );
    let pattern = r::Pattern {
        nodes: vec![r::NodePattern {
            slot: r::Slot(0),
            label: Some(String::new()),
            properties: vec![],
        }],
        relationships: vec![],
        paths: vec![],
    };
    assert_eq!(
        r::Query::new(
            vec![binding],
            vec![r::Operator::Match {
                pattern,
                optional: false,
                predicate: None
            }],
            vec![]
        )
        .unwrap_err()
        .detail,
        "empty_label"
    );
    assert!(r::Path::new(vec![1], vec![1]).is_err());
    assert!(r::Path::new(vec![], vec![]).is_err());
    assert_eq!(r::Path::new(vec![1, 1], vec![2]).unwrap().nodes(), &[1, 1]);
    let invalid = r::Expression::Function(r::Function::Id, vec![]);
    assert_eq!(
        invalid.validate_shape().unwrap_err().detail,
        "function_arity"
    );
}

#[test]
fn named_path_nodes_must_belong_to_their_own_validated_pattern() {
    let query = helix_cypher::compile("OPTIONAL MATCH (a:N) MATCH p=(b:M) RETURN p").unwrap();
    let mut operators = query.operators().to_vec();
    let r::Operator::Match { pattern, .. } = &mut operators[1] else {
        panic!("second match");
    };
    // A nullable node from an earlier optional match cannot silently replace
    // the node named by this path's pattern, even when its binding type agrees.
    pattern.paths[0].nodes[0] = r::Slot(0);
    let serialized = serde_json::json!({
        "bindings": query.bindings(), "operators": operators, "returns": query.returns(),
    });
    assert!(serde_json::from_value::<r::Query>(serialized).is_err());
    assert_eq!(
        r::Query::new(
            query.bindings().to_vec(),
            operators,
            query.returns().to_vec()
        )
        .unwrap_err()
        .detail,
        "invalid_path"
    );

    let query = helix_cypher::compile("MATCH p=(n) RETURN p").unwrap();
    let mut operators = query.operators().to_vec();
    let mut bindings = query.bindings().to_vec();
    let r::Operator::Match { pattern, .. } = &mut operators[0] else {
        panic!("match");
    };
    let path = pattern.paths[0].slot;
    pattern.nodes[0].slot = path;
    pattern.paths[0].nodes[0] = path;
    bindings[path.0 as usize].value_type = r::ValueType::Any;
    assert_eq!(
        r::Query::new(bindings, operators, query.returns().to_vec())
            .unwrap_err()
            .detail,
        "invalid_path"
    );
}

#[test]
fn source_and_expression_limits_fail_cleanly() {
    assert_eq!(
        helix_cypher::parse(&" ".repeat(16 * 1024 * 1024 + 1))
            .unwrap_err()
            .detail,
        "query_too_large"
    );
    let query = format!("RETURN {}1{}", "(".repeat(150), ")".repeat(150));
    assert_eq!(
        helix_cypher::compile(&query).unwrap_err().category,
        "resource_limit"
    );
    let query = format!("RETURN 1{}", "+1".repeat(150));
    assert_eq!(
        helix_cypher::compile(&query).unwrap_err().category,
        "resource_limit"
    );
    let mut value = r::Value::Null;
    for _ in 0..130 {
        value = r::Value::List(vec![value]);
    }
    assert_eq!(value.validate_shape().unwrap_err().detail, "value_depth");
    let query = format!("RETURN {}", vec!["1"; 100_001].join(","));
    assert_eq!(
        helix_cypher::compile(&query).unwrap_err().detail,
        "too_many_tokens"
    );
}

/// Planning keeps query-sized structure off the stack: the conditions a
/// later MATCH puts on a bound node form one flat conjunction, and values
/// substituted through pass-through WITH clauses stop at the expression
/// limit, so each of these plans on a default test thread.
#[test]
fn long_conjunctions_and_substitution_chains_plan_without_deep_recursion() {
    let properties = (0..10_000)
        .map(|i| format!("p{i}: {i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let clause = format!(" WITH {}n{} AS n", "[".repeat(47), "]".repeat(47));
    for query in [
        format!(
            "MATCH (n) MATCH (n) WHERE {} RETURN 1 AS x",
            vec!["true"; 20_000].join(" AND ")
        ),
        format!("MATCH (n) MATCH (n {{{properties}}}) RETURN 1 AS x"),
        format!("MATCH (n){} RETURN 1 AS x", clause.repeat(100)),
    ] {
        r::plan(
            helix_cypher::compile(&query).unwrap(),
            &context::PlannerContext::default(),
        )
        .unwrap();
    }
}

/// Substituting bindings through the clauses after a MATCH copies each named
/// slot's value, so naming a large binding many times once made planning
/// memory grow with the square of the query: over a gigabyte for each of
/// these. A plan now copies at most `MAX_EXPRESSION_NODES` nodes, however the
/// copies are spread over items, clauses, filters and MATCH clauses.
#[test]
fn repeated_references_to_large_bindings_plan_in_bounded_memory() {
    let list = |name: &str| format!("[{}]", vec![name; 5_000].join(", "));
    let (n, a) = (list("n"), list("a"));
    let items = (0..2_000)
        .map(|i| format!("a AS b{i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let text = "x".repeat(500_000);
    for query in [
        format!("MATCH (n) WITH {n} AS a WITH {a} AS a RETURN 1 AS x"),
        format!("MATCH (n) WITH {n} AS a WHERE {a} = [] RETURN 1 AS x"),
        format!("MATCH (n) WITH {n} AS a, n AS n MATCH (n {{p: {a}}}) RETURN 1 AS x"),
        // Items and clauses that each copy the binding share one budget.
        format!("MATCH (n) WITH {n} AS a WITH {items} RETURN 1 AS x"),
        format!(
            "MATCH (n) WITH {n} AS a{} RETURN 1 AS x",
            " WITH a AS a WHERE a = []".repeat(500)
        ),
        // Owned text costs the nodes its bytes would fill.
        format!(
            "MATCH (n) WITH '{text}' AS s WITH {} AS a RETURN 1 AS x",
            list("s")
        ),
        // Every MATCH walks the clauses after it, all from one budget.
        format!(
            "MATCH (n){} WITH {n} AS a WITH {a} AS a RETURN 1 AS x",
            " MATCH (n)".repeat(4_000)
        ),
    ] {
        let compiled = helix_cypher::compile(&query).unwrap();
        let (plan, count) =
            allocations::observe(|| r::plan(compiled, &context::PlannerContext::default()));
        plan.unwrap();
        // Growing vectors and the rest of planning stay within a small
        // multiple of the plan's substitution budget.
        assert!(
            count.bytes < 8 * r::MAX_EXPRESSION_NODES * size_of::<r::Expression>(),
            "{}: {count:?}",
            &query[..80]
        );
    }
}

/// The budget admits a walk that copies exactly `MAX_EXPRESSION_NODES` nodes,
/// so a later WHERE still selects the index; one node more ends the walk
/// before that WHERE, as any failed substitution does. Owned text costs the
/// nodes its bytes would fill.
#[test]
fn substitution_budget_ends_the_walk_only_past_its_limit() {
    let context = context::PlannerContext {
        indexes: catalog::IndexCatalogSnapshot::default()
            .with_node_eq(catalog::ScopedPropertyKey::try_new("N", "key").unwrap()),
        ..context::PlannerContext::default()
    };
    // Each MATCH output slot costs one node, and each copy of `a` its list
    // and 2,856 slots. The walk charges n, a and z, then n and b, then the
    // WHERE's equality, property (one more for its key's text), slot and
    // literal, which leaves two nodes for z.
    assert_eq!(
        (1 + 2_857 + 2) + (1 + 1 + 69 * 2_857) + (1 + 2 + 1 + 1),
        r::MAX_EXPRESSION_NODES
    );
    let source = |z: &str| {
        let text = format!(
            "MATCH (n:N) WITH n, [{}] AS a, {z} AS z WITH n, [{}] AS b WHERE n.key = 1 RETURN n",
            vec!["n"; 2_856].join(", "),
            vec!["a"; 69].join(", "),
        );
        let plan = r::plan(helix_cypher::compile(&text).unwrap(), &context).unwrap();
        let [step] = plan.matches()[&0].sources[0].access.steps() else {
            panic!("single access step: {z}");
        };
        format!("{:?}", step.op)
            .trim_start_matches("Access { plan: Node(")
            .split(|c: char| !c.is_alphanumeric())
            .next()
            .unwrap()
            .to_owned()
    };
    let text = |bytes| format!("'{}'", "x".repeat(bytes));
    for (z, expected) in [
        ("0".to_owned(), "Bitmap"),
        ("[0]".to_owned(), "Bitmap"),
        ("[0, 0]".to_owned(), "LabelScan"),
        // A label test keeps its label, and a map its keys.
        ("n:N".to_owned(), "Bitmap"),
        ("{k: 0}".to_owned(), "LabelScan"),
        (text(size_of::<r::Expression>()), "Bitmap"),
        (text(size_of::<r::Expression>() + 1), "LabelScan"),
    ] {
        assert_eq!(source(&z), expected, "{z}");
    }
}

#[test]
fn operator_contracts_preserve_optional_correlation_scope_and_effects() {
    let query = helix_cypher::compile(
        "WITH 1 AS seed OPTIONAL MATCH (n:N) WHERE n.x = seed WITH n AS chosen RETURN chosen",
    )
    .unwrap();
    let contracts = query.contracts();
    let seed = *contracts[0].output().columns().keys().next().unwrap();
    assert!(
        matches!(contracts[1].correlation(),r::Correlation::Bound(slots) if slots.as_ref().contains(&seed))
    );
    assert_eq!(contracts[1].boundaries(), &[r::Boundary::OptionalMatch]);
    let node = contracts[1]
        .output()
        .columns()
        .iter()
        .find(|(_, column)| column.value_type == r::ValueType::Node)
        .unwrap();
    assert!(node.1.nullable);
    assert!(!contracts[2].output().columns().contains_key(&seed));
    assert!(contracts[3]
        .input()
        .columns()
        .values()
        .all(|column| column.nullable));
    let write = helix_cypher::compile("MATCH (n:N) SET n.x=1 RETURN count(n)").unwrap();
    assert_eq!(write.contracts()[1].effect(), r::Effect::Write);
    assert_eq!(write.contracts()[1].boundaries(), &[r::Boundary::Mutation]);
    assert_eq!(
        write.contracts()[2].multiplicity(),
        r::Multiplicity::GroupsRows
    );
    assert!(!write.contracts()[2].is_total_projection());
    let order =
        helix_cypher::compile("UNWIND [1,2] AS x RETURN DISTINCT x ORDER BY x LIMIT 1").unwrap();
    assert_eq!(
        order.contracts()[1].boundaries(),
        &[
            r::Boundary::Distinct,
            r::Boundary::Ordering,
            r::Boundary::Window
        ]
    );
}

#[test]
fn escaped_parameter_names_share_identifier_escaping_and_source_validation() {
    let query =
        helix_cypher::compile("RETURN $`space name` AS x, $`a``b` AS y, $`λ` AS z").unwrap();
    assert_eq!(
        query.parameters(),
        BTreeSet::from(["space name".into(), "a`b".into(), "λ".into()])
    );
    for malformed in ["RETURN $``", "RETURN $`unterminated"] {
        let error = helix_cypher::compile(malformed).unwrap_err();
        assert_eq!(error.category, "syntax_error");
        assert!(error.span.is_some());
    }
}

#[test]
fn mixed_batch_spans_stop_at_blocking_and_effect_boundaries() {
    for (text, end) in [
        ("UNWIND [1] AS x UNWIND [x] AS y RETURN count(*)", Some(2)),
        ("UNWIND [1] AS x WITH x UNWIND [x] AS y RETURN y", Some(3)),
        (
            "UNWIND [1] AS x OPTIONAL MATCH (n:N {key:x}) RETURN count(*)",
            Some(2),
        ),
        (
            "MATCH (n:N) OPTIONAL MATCH (n) UNWIND [n] AS y RETURN count(*)",
            Some(3),
        ),
        (
            "UNWIND [1] AS x WITH DISTINCT x UNWIND [x] AS y RETURN y",
            Some(1),
        ),
        (
            "UNWIND [1] AS x WITH x UNWIND [x] AS y RETURN DISTINCT y",
            Some(3),
        ),
        (
            "UNWIND [1] AS x WITH x ORDER BY x UNWIND [x] AS y RETURN y",
            None,
        ),
        (
            "UNWIND [1] AS x WITH x CREATE (:N {key:x}) UNWIND [x] AS y RETURN y",
            Some(1),
        ),
        (
            "MATCH (n:N) OPTIONAL MATCH (n)-[:R]->(m:N) UNWIND [m] AS y RETURN y",
            Some(3),
        ),
    ] {
        let query = helix_cypher::compile(text).unwrap();
        let pipeline = r::RowPipeline::new(std::sync::Arc::new(query), r::RowExecution::Batched);
        let actual = pipeline.batch_consumer(0).map(|consumer| match consumer {
            r::BatchConsumer::Pipeline { end } => end,
            r::BatchConsumer::Aggregate
            | r::BatchConsumer::Distinct
            | r::BatchConsumer::TopK
            | r::BatchConsumer::OrderedWindow
            | r::BatchConsumer::Project { .. } => 1,
        });
        assert_eq!(actual, end, "{text}");
        let round_trip: r::RowPipeline =
            serde_json::from_str(&serde_json::to_string(&pipeline).unwrap()).unwrap();
        assert_eq!(round_trip.batch_consumer(0), pipeline.batch_consumer(0));
    }
}

#[test]
fn correlated_graph_batches_require_a_supported_physical_schedule() {
    for (text, batched) in [
        ("UNWIND [1] AS x MATCH (a:N),(b:N) RETURN count(*)", true),
        (
            "MATCH (a:N) OPTIONAL MATCH (a)-[:R]->(b),(c:N) RETURN count(*)",
            true,
        ),
        (
            "MATCH (a:N) OPTIONAL MATCH (a)-[:R]->(b) RETURN count(*)",
            true,
        ),
        ("UNWIND [1] AS x MATCH (n:N) RETURN n", true),
        ("MATCH (a:N) MATCH (a),(a) RETURN count(*)", true),
    ] {
        let query = helix_cypher::compile(text).unwrap();
        let plan = r::plan(query, &helix_planner::context::PlannerContext::default()).unwrap();
        assert_eq!(plan.batch_consumer(0).is_some(), batched, "{text}");
    }
}

#[test]
fn properties_of_bound_nodes_cannot_fail() {
    let context = context::PlannerContext {
        indexes: catalog::IndexCatalogSnapshot::default()
            .with_node_eq(catalog::ScopedPropertyKey::try_new("N", "key").unwrap()),
        stats: context::StatsSnapshot::default()
            .with_node_label_cardinality(ir::NonEmptyString::new("N").unwrap(), 1_000_000),
        ..context::PlannerContext::default()
    };
    // Every node source and correlated lookup that reads the key index.
    let indexed = |text: &str| {
        let plan = r::plan(helix_cypher::compile(text).unwrap(), &context).unwrap();
        plan.matches()
            .values()
            .map(|plan| {
                plan.steps
                    .iter()
                    .filter(|step| matches!(step, r::MatchStep::IndexLookup(_)))
                    .count()
                    + plan
                        .sources
                        .iter()
                        .filter(|source| {
                            source.access.steps().iter().any(|step| {
                                matches!(
                                    &step.op,
                                    exec::ExecOp::Access { plan } if matches!(
                                        plan.as_ref(),
                                        exec::ExecAccessPlan::Node(
                                            exec::ExecNodeAccessPlan::Bitmap { .. }
                                        )
                                    )
                                )
                            })
                        })
                        .count()
            })
            .sum::<usize>()
    };
    for text in [
        "MATCH (a:N {key: 1})-[:R]->(b:N {region: a.region}) RETURN b",
        "MATCH (a:N {key: 1}) MATCH (b:N) WHERE b.key = 2 AND b.age > a.age RETURN b",
        "MATCH (a:N {key: 1}) WITH a MATCH (b:N {key: 2}) WHERE a.region IN ['x'] RETURN b",
        "MATCH (a:N {key: 1})-[r:R]->(b) WHERE r.w > a.age AND a:N RETURN b",
    ] {
        assert!(indexed(text) >= 1, "{text}");
    }
    // A value of unknown type may be a scalar, whose property access fails.
    for text in [
        "UNWIND [1] AS row MATCH (b:N) WHERE b.key = 2 AND b.age > row.age RETURN b",
        "UNWIND [1] AS row MATCH (b:N {key: 2, age: row.age}) RETURN b",
    ] {
        assert_eq!(indexed(text), 0, "{text}");
    }
}

#[test]
fn unique_correlated_lookups_beat_static_sources_and_other_keys() {
    let mut indexes = catalog::IndexCatalogSnapshot::default()
        .with_node_eq(catalog::ScopedPropertyKey::try_new("N", "tier").unwrap());
    indexes.node_eq.insert(
        catalog::ScopedPropertyKey::try_new("N", "uid").unwrap(),
        catalog::NodeEqualityIndexMeta::try_new("node_eq:N:uid")
            .unwrap()
            .with_uniqueness(catalog::IndexUniqueness::Unique),
    );
    let context = context::PlannerContext {
        indexes,
        ..context::PlannerContext::default()
    };
    let lookups = |text: &str| {
        r::plan(helix_cypher::compile(text).unwrap(), &context)
            .unwrap()
            .matches()
            .values()
            .flat_map(|plan| &plan.steps)
            .filter_map(|step| match step {
                r::MatchStep::IndexLookup(lookup) => Some(lookup.key.property.as_ref().to_owned()),
                r::MatchStep::Scan(_)
                | r::MatchStep::Expand { .. }
                | r::MatchStep::ScanRelationship { .. }
                | r::MatchStep::HashJoin { .. } => None,
            })
            .collect::<Vec<_>>()
    };
    // A unique lookup per row reads one node; a static bitmap is re-read per row.
    for text in [
        "UNWIND [1, 2] AS k MATCH (n:N {uid: k, tier: 0}) RETURN n",
        "UNWIND [1, 2] AS k MATCH (n:N {tier: 0}) WHERE n.uid = k RETURN n",
    ] {
        assert_eq!(lookups(text), ["uid"], "{text}");
    }
    // The unique key wins whichever equality is written first.
    for text in [
        "UNWIND [1, 2] AS k MATCH (n:N {tier: k, uid: k}) RETURN n",
        "UNWIND [1, 2] AS k MATCH (n:N) WHERE n.tier = k AND n.uid = k RETURN n",
    ] {
        assert_eq!(lookups(text), ["uid"], "{text}");
    }
}

#[test]
fn correlated_lookups_probe_properties_of_bound_values() {
    let mut indexes = catalog::IndexCatalogSnapshot::default();
    indexes.node_eq.insert(
        catalog::ScopedPropertyKey::try_new("N", "uid").unwrap(),
        catalog::NodeEqualityIndexMeta::try_new("node_eq:N:uid")
            .unwrap()
            .with_uniqueness(catalog::IndexUniqueness::Unique),
    );
    let context = context::PlannerContext {
        indexes,
        ..context::PlannerContext::default()
    };
    let probes = |text: &str| {
        r::plan(helix_cypher::compile(text).unwrap(), &context)
            .unwrap()
            .matches()
            .values()
            .flat_map(|plan| &plan.steps)
            .filter_map(|step| match step {
                r::MatchStep::IndexLookup(lookup) => Some(lookup.probe_property.clone()),
                r::MatchStep::Scan(_)
                | r::MatchStep::Expand { .. }
                | r::MatchStep::ScanRelationship { .. }
                | r::MatchStep::HashJoin { .. } => None,
            })
            .collect::<Vec<_>>()
    };
    for (text, property) in [
        ("MATCH (p:P) MATCH (n:N {uid: p.author}) RETURN n", "author"),
        (
            "MATCH (p:P) MATCH (n:N) WHERE n.uid = p.author RETURN n",
            "author",
        ),
        ("MATCH ()-[r:R]->() MATCH (n:N {uid: r.w}) RETURN n", "w"),
        ("WITH {id: 1} AS m MATCH (n:N {uid: m.id}) RETURN n", "id"),
        (
            "MATCH (p:P) MATCH (p), (n:N {uid: p.author}) RETURN n",
            "author",
        ),
        (
            "MATCH (p:P) MATCH (n:N {uid: p.author}) SET n.seen = 1",
            "author",
        ),
    ] {
        assert_eq!(probes(text), [Some(property.to_owned())], "{text}");
    }
    // A variable probes as before.
    assert_eq!(
        probes("UNWIND [1, 2] AS k MATCH (n:N {uid: k}) RETURN n"),
        [None]
    );
    // A property of a value of unknown type can fail, so the label is scanned.
    assert!(probes("UNWIND [{id: 1}, 2] AS row MATCH (n:N {uid: row.id}) RETURN n").is_empty());
}

#[test]
fn lookups_probe_properties_bound_earlier_in_the_pattern() {
    let mut indexes = catalog::IndexCatalogSnapshot::default();
    for (label, property) in [("N", "uid"), ("P", "pid")] {
        indexes.node_eq.insert(
            catalog::ScopedPropertyKey::try_new(label, property).unwrap(),
            catalog::NodeEqualityIndexMeta::try_new(format!("node_eq:{label}:{property}"))
                .unwrap()
                .with_uniqueness(catalog::IndexUniqueness::Unique),
        );
    }
    let context = context::PlannerContext {
        indexes,
        ..context::PlannerContext::default()
    };
    let steps = |text: &str| {
        r::plan(helix_cypher::compile(text).unwrap(), &context)
            .unwrap()
            .matches()
            .values()
            .flat_map(|plan| plan.steps.clone())
            .collect::<Vec<_>>()
    };
    for text in [
        "MATCH (p:P {pid: 1}), (n:N {uid: p.author}) RETURN n",
        "MATCH (n:N {uid: p.author}), (p:P {pid: 1}) RETURN n",
        "MATCH (p:P {pid: 1}), (n:N) WHERE n.uid = p.author RETURN n",
    ] {
        let steps = steps(text);
        let [r::MatchStep::Scan(_), r::MatchStep::IndexLookup(lookup)] = steps.as_slice() else {
            panic!("{text}: {steps:?}");
        };
        assert_eq!(lookup.probe_property.as_deref(), Some("author"), "{text}");
    }
    // A relationship probes once an expansion binds it.
    let steps = steps("MATCH (a:P {pid: 1})-[r:R]->(b), (n:N {uid: r.w}) RETURN n");
    let [r::MatchStep::Scan(_), r::MatchStep::Expand { .. }, r::MatchStep::IndexLookup(lookup)] =
        steps.as_slice()
    else {
        panic!("{steps:?}");
    };
    assert_eq!(lookup.probe_property.as_deref(), Some("w"));
}

#[test]
fn bound_parameter_properties_and_elements_read_indexes() {
    use helix_ast::value::PropertyValue as P;
    let mut indexes = catalog::IndexCatalogSnapshot::default()
        .with_node_eq(catalog::ScopedPropertyKey::try_new("N", "key").unwrap())
        .with_node_range(
            catalog::ScopedPropertyDirectionKey::try_new(
                "N",
                "age",
                helix_ast::index::RangeIndexDirection::Asc,
            )
            .unwrap(),
        );
    indexes.node_eq.insert(
        catalog::ScopedPropertyKey::try_new("N", "email").unwrap(),
        catalog::NodeEqualityIndexMeta::try_new("node_eq:N:email")
            .unwrap()
            .with_uniqueness(catalog::IndexUniqueness::Unique),
    );
    let mut context = context::PlannerContext {
        indexes,
        ..context::PlannerContext::default()
    };
    for (name, value) in [
        (
            "p",
            P::Object(BTreeMap::from([
                ("email".to_owned(), P::String("a".to_owned())),
                ("key".to_owned(), P::I64(1)),
                ("keys".to_owned(), P::Array(vec![P::I64(1), P::I64(2)])),
                ("min".to_owned(), P::I64(30)),
                ("id".to_owned(), P::I64(7)),
                ("flag".to_owned(), P::Bool(true)),
            ])),
        ),
        ("ids", P::Array(vec![P::I64(1), P::I64(2)])),
        ("s", P::I64(5)),
    ] {
        context
            .params
            .make_mut()
            .values
            .insert(ir::NonEmptyString::new(name).unwrap(), value);
    }
    let source = |text: &str| {
        let plan = r::plan(helix_cypher::compile(text).unwrap(), &context).unwrap();
        let [step] = plan.matches()[&0].sources[0].access.steps() else {
            panic!("single access step: {text}");
        };
        format!("{:?}", step.op)
            .trim_start_matches("Access { plan: Node(")
            .split(|c: char| !c.is_alphanumeric())
            .next()
            .unwrap()
            .to_owned()
    };
    for (text, expected) in [
        ("MATCH (n:N {email: $p.email}) RETURN n", "Unique"),
        ("MATCH (n:N {email: $p['email']}) RETURN n", "Unique"),
        ("MATCH (n:N) WHERE n.key = $ids[1] RETURN n", "Bitmap"),
        ("MATCH (n:N) WHERE n.key = $ids[-2] RETURN n", "Bitmap"),
        // A missing member or an element beyond the list is null.
        ("MATCH (n:N) WHERE n.key = $ids[5] RETURN n", "Empty"),
        ("MATCH (n:N) WHERE n.key = $p.missing RETURN n", "Empty"),
        (
            "MATCH (n:N) WHERE n.key IN $p.keys RETURN n",
            "SecondarySet",
        ),
        (
            "MATCH (n:N) WHERE n.key = $p.key OR n.key = $ids[1] RETURN n",
            "SecondarySet",
        ),
        ("MATCH (n:N) WHERE n.age > $p.min RETURN n", "RangeIndex"),
        (
            "MATCH (n:N) WHERE $p.flag AND n.email = 'a' RETURN n",
            "Unique",
        ),
        ("MATCH (n:N) WHERE id(n) = $p.id RETURN n", "KvRead"),
        // Access that could fail keeps the label scan.
        ("MATCH (n:N {email: $s.email}) RETURN n", "LabelScan"),
        ("MATCH (n:N) WHERE n.email = $p[0] RETURN n", "LabelScan"),
        ("MATCH (n:N {email: 'a', key: $s.x}) RETURN n", "LabelScan"),
    ] {
        assert_eq!(source(text), expected, "{text}");
    }
}

/// `id(n) IN` lists of up to one record batch replace the scan with point
/// reads. A wider list parameter leaves the scan or an index to serve it,
/// whatever the stats; a wider list the statement writes stays one costed
/// candidate beside them, so with no stats for the label it still point
/// reads, however large the label.
#[test]
fn wide_id_lists_by_where_the_list_comes_from() {
    use helix_ast::value::PropertyValue as P;
    let label = |name: &str| ir::NonEmptyString::new(name).unwrap();
    // `Big` has no stats, as no label has in production, so a scan of it is
    // estimated at the default row count, below the 1,500 IDs listed.
    let mut context = context::PlannerContext {
        indexes: catalog::IndexCatalogSnapshot::default()
            .with_node_eq(catalog::ScopedPropertyKey::try_new("User", "city").unwrap()),
        stats: context::StatsSnapshot::default()
            .with_node_label_cardinality(label("Tag"), 50)
            .with_node_label_cardinality(label("User"), 10_000_000),
        ..context::PlannerContext::default()
    };
    let served = i64::try_from(ir::ElementIds::MAX_FILTER_POINT_READS).unwrap();
    for (name, ids) in [("served", 0..served), ("wide", 0..served + 1)] {
        context
            .params
            .make_mut()
            .values
            .insert(label(name), P::Array(ids.map(P::I64).collect()));
    }
    assert!(1_500 > context.storage.default_unknown_scan_rows.as_rows());
    let written = format!(
        "[{}]",
        (0..1_500)
            .map(|id: i64| id.to_string())
            .collect::<Vec<_>>()
            .join(", ")
    );
    let sources = |text: &str| {
        let plan = r::plan(helix_cypher::compile(text).unwrap(), &context).unwrap();
        plan.matches()[&0].sources[0]
            .access
            .steps()
            .iter()
            .map(|step| {
                // A scan of every node is a key scan; point reads are gets.
                if matches!(
                    &step.op,
                    exec::ExecOp::KvRead(
                        exec::KvReadPlan::RangeScan { .. } | exec::KvReadPlan::PrefixScan { .. },
                    )
                ) {
                    return "KvScan".to_owned();
                }
                format!("{:?}", step.op)
                    .trim_start_matches("Access { plan: Node(")
                    .split(|c: char| !c.is_alphanumeric())
                    .next()
                    .unwrap()
                    .to_owned()
            })
            .collect::<BTreeSet<_>>()
    };
    let only = |op: &str| BTreeSet::from([op.to_owned()]);
    let merged_reads = BTreeSet::from(["KvRead".to_owned(), "Merge".to_owned()]);
    for (text, expected) in [
        // Served lists read their nodes, however few the label holds.
        (
            "MATCH (n:Tag) WHERE id(n) IN $served RETURN n".to_owned(),
            only("KvRead"),
        ),
        (
            "MATCH (n) WHERE id(n) IN $served RETURN n".to_owned(),
            only("KvRead"),
        ),
        // A wider parameter reads the 50 tags instead of 257 IDs ...
        (
            "MATCH (n:Tag) WHERE id(n) IN $wide RETURN n".to_owned(),
            only("LabelScan"),
        ),
        // ... or the selective index, testing each candidate's ID ...
        (
            "MATCH (n:User) WHERE id(n) IN $wide AND n.city = 'X' RETURN n".to_owned(),
            only("Bitmap"),
        ),
        // ... or, with no estimate of the label's size, its scan.
        (
            "MATCH (n:Big) WHERE id(n) IN $wide RETURN n".to_owned(),
            only("LabelScan"),
        ),
        (
            "MATCH (n) WHERE id(n) IN $wide RETURN n".to_owned(),
            only("KvScan"),
        ),
        // A wider written list reads its 1,500 IDs in merged batches, though
        // the scan is estimated to read fewer nodes.
        (
            format!("MATCH (n:Big) WHERE id(n) IN {written} RETURN n"),
            merged_reads.clone(),
        ),
        (
            format!("MATCH (n) WHERE id(n) IN {written} RETURN n"),
            merged_reads,
        ),
    ] {
        assert_eq!(sources(&text), expected, "{text}");
    }
}

/// A conjunction of `id(n)` tests reads only the IDs every served test
/// admits. A list parameter too wide to drive is never read into a set, so it
/// neither stops a narrower test beside it, in either order, from driving
/// point reads nor narrows them: the WHERE re-checks it on each node read.
#[test]
fn id_conjunctions_read_the_ids_every_served_test_admits() {
    use helix_ast::value::PropertyValue as P;
    let label = |name: &str| ir::NonEmptyString::new(name).unwrap();
    let mut context = context::PlannerContext {
        stats: context::StatsSnapshot::default()
            .with_node_label_cardinality(label("Tag"), 50)
            .with_node_label_cardinality(label("User"), 10_000_000),
        ..context::PlannerContext::default()
    };
    let wide = 1_000_i64;
    let served = i64::try_from(ir::ElementIds::MAX_FILTER_POINT_READS).unwrap();
    assert!(wide > served);
    for (name, value) in [
        ("wide", P::Array((0..wide).map(P::I64).collect())),
        // Overlaps `$wide` in 100 IDs.
        (
            "shifted",
            P::Array((wide - 100..3 * wide).map(P::I64).collect()),
        ),
        // Overlaps `$wide` in more IDs than point reads serve.
        (
            "overlapping",
            P::Array((wide - served - 1..3 * wide).map(P::I64).collect()),
        ),
        // Served lists sharing 50 IDs.
        ("low", P::Array((0..200).map(P::I64).collect())),
        ("high", P::Array((150..300).map(P::I64).collect())),
        ("target", P::I64(7)),
        ("outside", P::I64(5_000)),
    ] {
        context.params.make_mut().values.insert(label(name), value);
    }
    // The operations of the first source's access, and the IDs it gets.
    let source = |text: &str| {
        let plan = r::plan(helix_cypher::compile(text).unwrap(), &context).unwrap();
        let steps = plan.matches()[&0].sources[0].access.steps();
        let ops = steps
            .iter()
            .map(|step| {
                format!("{:?}", step.op)
                    .trim_start_matches("Access { plan: Node(")
                    .split(|c: char| !c.is_alphanumeric())
                    .next()
                    .unwrap()
                    .to_owned()
            })
            .collect::<BTreeSet<_>>();
        let mut ids = steps
            .iter()
            .flat_map(|step| {
                let exec::ExecOp::KvRead(read) = &step.op else {
                    return Vec::new();
                };
                match read {
                    exec::KvReadPlan::Get { key } => vec![key.id()],
                    exec::KvReadPlan::MultiGet(batch) => {
                        batch.keys().iter().map(|key| key.id()).collect()
                    }
                    exec::KvReadPlan::RangeScan { .. } | exec::KvReadPlan::PrefixScan { .. } => {
                        Vec::new()
                    }
                }
            })
            .collect::<Vec<_>>();
        ids.sort_unstable();
        (ops, ids)
    };
    let reads = |ids: Vec<u64>| (BTreeSet::from(["KvRead".to_owned()]), ids);
    let only = |op: &str| (BTreeSet::from([op.to_owned()]), Vec::new());
    for (text, expected) in [
        // One ID beside a wide list reads that one node, in either order,
        // labelled or not.
        (
            "MATCH (n:User) WHERE id(n) IN $wide AND id(n) = $target RETURN n",
            reads(vec![7]),
        ),
        (
            "MATCH (n:User) WHERE id(n) = $target AND id(n) IN $wide RETURN n",
            reads(vec![7]),
        ),
        (
            "MATCH (n) WHERE id(n) IN $wide AND id(n) = $target RETURN n",
            reads(vec![7]),
        ),
        // A written list beside a wide one reads every ID it lists ...
        (
            "MATCH (n:User) WHERE id(n) IN $wide AND id(n) IN [1, 2, 3, 5000] RETURN n",
            reads(vec![1, 2, 3, 5_000]),
        ),
        // ... and beside a served one, the IDs both hold.
        (
            "MATCH (n:User) WHERE id(n) IN $low AND id(n) IN [1, 2, 3, 5000] RETURN n",
            reads(vec![1, 2, 3]),
        ),
        // So does a test nested in a further conjunction.
        (
            "MATCH (n:User) WHERE id(n) IN $wide AND (n.x = 1 AND id(n) = $target) RETURN n",
            reads(vec![7]),
        ),
        // Beside a wide list, an ID it does not hold is still read ...
        (
            "MATCH (n:User) WHERE id(n) IN $wide AND id(n) = $outside RETURN n",
            reads(vec![5_000]),
        ),
        // ... while disjoint served tests admit no node, so nothing is read.
        (
            "MATCH (n:User) WHERE id(n) IN $low AND id(n) = $outside RETURN n",
            only("Empty"),
        ),
        // Two served parameters read the IDs they share.
        (
            "MATCH (n:User) WHERE id(n) IN $low AND id(n) IN $high RETURN n",
            reads((150..200).collect()),
        ),
        // Two wide parameters leave the scan to serve them, however few IDs
        // they share.
        (
            "MATCH (n:User) WHERE id(n) IN $wide AND id(n) IN $shifted RETURN n",
            only("LabelScan"),
        ),
        (
            "MATCH (n:Tag) WHERE id(n) IN $wide AND id(n) IN $overlapping RETURN n",
            only("LabelScan"),
        ),
    ] {
        assert_eq!(source(text), expected, "{text}");
    }
}

/// The union budget decides how many admitted IDs replace the scan: up to
/// one record batch at the default budget or above, up to the budget below
/// it, and none but the empty list when unions are disabled. Every other
/// admitted list stays one costed candidate beside the scan, which here
/// wins: the graph is estimated to hold four nodes.
#[test]
fn id_point_reads_replace_the_scan_within_the_union_budget() {
    use helix_ast::value::PropertyValue as P;
    let label = |name: &str| ir::NonEmptyString::new(name).unwrap();
    let served = i64::try_from(ir::ElementIds::MAX_FILTER_POINT_READS).unwrap();
    let mut context = context::PlannerContext::default();
    context.storage.default_unknown_scan_rows = cost::EstimatedRows::rows(4);
    // Cypher binds a list parameter as an untyped array.
    for (name, value) in [
        ("served", P::Array((0..served).map(P::I64).collect())),
        ("wide", P::Array((0..=served).map(P::I64).collect())),
        ("budget", P::Array((0..64).map(P::I64).collect())),
        ("target", P::I64(7)),
    ] {
        context.params.make_mut().values.insert(label(name), value);
    }
    let source = |limit: context::IndexUnionBranchLimit, text: &str| {
        let mut context = context.clone();
        context.limits.max_index_union_branches = limit;
        let plan = r::plan(helix_cypher::compile(text).unwrap(), &context).unwrap();
        plan.matches()[&0].sources[0]
            .access
            .steps()
            .iter()
            .map(|step| match &step.op {
                exec::ExecOp::KvRead(
                    exec::KvReadPlan::Get { .. } | exec::KvReadPlan::MultiGet(_),
                ) => "Points",
                exec::ExecOp::KvRead(
                    exec::KvReadPlan::RangeScan { .. } | exec::KvReadPlan::PrefixScan { .. },
                ) => "Scan",
                exec::ExecOp::Access { .. } => "Empty",
                op @ (exec::ExecOp::Count { .. }
                | exec::ExecOp::Expand { .. }
                | exec::ExecOp::VectorSearch { .. }
                | exec::ExecOp::TextSearch { .. }
                | exec::ExecOp::HybridSearch { .. }
                | exec::ExecOp::Filter { .. }
                | exec::ExecOp::Grep { .. }
                | exec::ExecOp::IndexMembership { .. }
                | exec::ExecOp::Limit { .. }
                | exec::ExecOp::Skip { .. }
                | exec::ExecOp::Range { .. }
                | exec::ExecOp::Distinct
                | exec::ExecOp::Order { .. }
                | exec::ExecOp::Project { .. }
                | exec::ExecOp::Aggregate { .. }
                | exec::ExecOp::Variable { .. }
                | exec::ExecOp::Branch { .. }
                | exec::ExecOp::Repeat { .. }
                | exec::ExecOp::ShortestPath { .. }
                | exec::ExecOp::Mutation { .. }
                | exec::ExecOp::IndexDdl { .. }
                | exec::ExecOp::Merge { .. }
                | exec::ExecOp::Reserved { .. }
                | exec::ExecOp::ForEach { .. }
                | exec::ExecOp::Barrier { .. }
                | exec::ExecOp::Noop) => panic!("{text}: {op:?}"),
            })
            .collect::<BTreeSet<_>>()
    };
    let limited = |limit| context::IndexUnionBranchLimit::limited(limit).unwrap();
    let default =
        context::IndexUnionBranchLimit::Limited(context::IndexUnionBranchLimit::DEFAULT_LIMIT);
    let disabled = context::IndexUnionBranchLimit::Disabled;
    let one = "MATCH (n) WHERE id(n) = $target RETURN n";
    let budget = "MATCH (n) WHERE id(n) IN $budget RETURN n";
    let batch = "MATCH (n) WHERE id(n) IN $served RETURN n";
    for (limit, text, expected) in [
        // The default budget, or a larger one, forces a record batch of IDs
        // however few nodes the graph holds; a wider parameter is not read.
        (default, one, "Points"),
        (default, budget, "Points"),
        (default, batch, "Points"),
        (limited(64), batch, "Points"),
        (limited(1_000), batch, "Points"),
        (
            limited(1_000),
            "MATCH (n) WHERE id(n) IN $wide RETURN n",
            "Scan",
        ),
        // A narrower budget forces up to its own size and leaves longer
        // lists to cost.
        (limited(63), budget, "Scan"),
        (limited(63), batch, "Scan"),
        (limited(1), one, "Points"),
        (limited(1), budget, "Scan"),
        // A disabled budget forces only the empty list.
        (disabled, "MATCH (n) WHERE id(n) IN [] RETURN n", "Empty"),
        (disabled, one, "Scan"),
        (disabled, budget, "Scan"),
        (disabled, batch, "Scan"),
    ] {
        assert_eq!(
            source(limit, text),
            BTreeSet::from([expected]),
            "{limit:?}: {text}"
        );
    }
}

#[test]
fn later_matches_constrain_the_sources_of_earlier_ones() {
    let mut indexes = catalog::IndexCatalogSnapshot::default()
        .with_node_eq(catalog::ScopedPropertyKey::try_new("N", "key").unwrap());
    indexes.node_eq.insert(
        catalog::ScopedPropertyKey::try_new("N", "email").unwrap(),
        catalog::NodeEqualityIndexMeta::try_new("node_eq:N:email")
            .unwrap()
            .with_uniqueness(catalog::IndexUniqueness::Unique),
    );
    let context = context::PlannerContext {
        indexes,
        ..context::PlannerContext::default()
    };
    let source = |text: &str| {
        let plan = r::plan(helix_cypher::compile(text).unwrap(), &context).unwrap();
        let [step] = plan.matches()[&0].sources[0].access.steps() else {
            panic!("single access step: {text}");
        };
        format!("{:?}", step.op)
            .trim_start_matches("Access { plan: Node(")
            .split(|c: char| !c.is_alphanumeric())
            .next()
            .unwrap()
            .to_owned()
    };
    for (text, expected) in [
        ("MATCH (a:N) MATCH (a {email: 'x'}) RETURN a", "Unique"),
        (
            "MATCH (a:N) MATCH (a)-[:R]->(b) WHERE a.email = 'x' RETURN b",
            "Unique",
        ),
        (
            "MATCH (a:N) WITH a MATCH (a {key: 1})-[:R]->(b) RETURN b",
            "Bitmap",
        ),
        // A condition on the later MATCH's own variables stays there.
        (
            "MATCH (a:N) MATCH (a)-[:R]->(b) WHERE b.email = 'x' RETURN b",
            "LabelScan",
        ),
        // A constraint that can fail, or an optional MATCH, keeps the scan.
        (
            "MATCH (a:N) MATCH (a {email: 'x'})-[:R]->(b {v: toString(1 / $z)}) RETURN b",
            "LabelScan",
        ),
        (
            "MATCH (a:N) OPTIONAL MATCH (a {email: 'x'}) RETURN a",
            "LabelScan",
        ),
    ] {
        assert_eq!(source(text), expected, "{text}");
    }
}

#[test]
fn ordered_range_sources_end_top_k_projections_early() {
    let indexes = |direction| {
        catalog::IndexCatalogSnapshot::default()
            .with_node_eq(catalog::ScopedPropertyKey::try_new("N", "key").unwrap())
            .with_node_range(
                catalog::ScopedPropertyDirectionKey::try_new("N", "age", direction).unwrap(),
            )
    };
    let consumer = |text: &str, direction| {
        let context = context::PlannerContext {
            indexes: indexes(direction),
            ..context::PlannerContext::default()
        };
        let plan = r::plan(helix_cypher::compile(text).unwrap(), &context).unwrap();
        let iteration = plan.matches()[&0].sources[0].access.steps()[0]
            .op
            .node_cursor_access()
            .and_then(|cursor| match cursor {
                exec::ExecNodeCursor::Range { iteration, .. } => Some(iteration),
                exec::ExecNodeCursor::Empty
                | exec::ExecNodeCursor::AllScan
                | exec::ExecNodeCursor::LabelScan { .. }
                | exec::ExecNodeCursor::Bitmap { .. }
                | exec::ExecNodeCursor::Unique { .. }
                | exec::ExecNodeCursor::SecondarySet { .. } => None,
            });
        (plan.batch_consumer(0), iteration)
    };
    use helix_ast::index::RangeIndexDirection::{Asc, Desc};
    use ir::RangeScanIteration::Forward;
    let ordered = Some(r::BatchConsumer::OrderedWindow);
    let top_k = Some(r::BatchConsumer::TopK);
    for (text, direction, expected) in [
        (
            "MATCH (u:N) WHERE u.age > 0 RETURN u ORDER BY u.age LIMIT 3",
            Asc,
            (ordered, Some(Forward)),
        ),
        (
            "MATCH (u:N) WHERE u.age > 0 RETURN u, 1 AS one, $k AS k \
             ORDER BY u.age DESC SKIP 2 LIMIT $k",
            Desc,
            (ordered, Some(Forward)),
        ),
        (
            "MATCH (u:N) WHERE u.age < 'z' WITH u ORDER BY u.age LIMIT 3 RETURN u.key",
            Asc,
            (ordered, Some(Forward)),
        ),
        // Only the index's own direction is read in order.
        (
            "MATCH (u:N) WHERE u.age > 0 RETURN u ORDER BY u.age DESC LIMIT 3",
            Asc,
            (top_k, Some(Forward)),
        ),
        (
            "MATCH (u:N) WHERE u.age > 0 RETURN u ORDER BY u.age LIMIT 3",
            Desc,
            (top_k, Some(Forward)),
        ),
        // Without a range bound, nulls and other types would order differently.
        (
            "MATCH (u:N) RETURN u ORDER BY u.age LIMIT 3",
            Asc,
            (top_k, None),
        ),
        // Another stored property could fail on a row past the window; a second
        // key or a range on another property needs every row.
        (
            "MATCH (u:N) WHERE u.age > 0 RETURN u.key ORDER BY u.age LIMIT 3",
            Asc,
            (top_k, Some(Forward)),
        ),
        (
            "MATCH (u:N) WHERE u.age > 0 RETURN u.age AS a ORDER BY a LIMIT 3",
            Asc,
            (top_k, Some(Forward)),
        ),
        (
            "MATCH (u:N) WHERE u.age > 0 RETURN u ORDER BY u.age, u.key LIMIT 3",
            Asc,
            (top_k, Some(Forward)),
        ),
        (
            "MATCH (u:N) WHERE u.age > 0 RETURN u ORDER BY u.key LIMIT 3",
            Asc,
            (top_k, Some(Forward)),
        ),
    ] {
        assert_eq!(consumer(text, direction), expected, "{text}");
    }
}

#[test]
fn membership_lookups_probe_list_variables() {
    let mut indexes = catalog::IndexCatalogSnapshot::default()
        .with_node_eq(catalog::ScopedPropertyKey::try_new("N", "key").unwrap());
    indexes.node_eq.insert(
        catalog::ScopedPropertyKey::try_new("N", "uid").unwrap(),
        catalog::NodeEqualityIndexMeta::try_new("node_eq:N:uid")
            .unwrap()
            .with_uniqueness(catalog::IndexUniqueness::Unique),
    );
    let context = context::PlannerContext {
        indexes,
        ..context::PlannerContext::default()
    };
    let lookups = |text: &str| {
        r::plan(helix_cypher::compile(text).unwrap(), &context)
            .unwrap()
            .matches()
            .values()
            .flat_map(|plan| &plan.steps)
            .filter_map(|step| match step {
                r::MatchStep::IndexLookup(lookup) => {
                    Some((lookup.key.property.as_ref().to_owned(), lookup.matches))
                }
                r::MatchStep::Scan(_)
                | r::MatchStep::Expand { .. }
                | r::MatchStep::ScanRelationship { .. }
                | r::MatchStep::HashJoin { .. } => None,
            })
            .collect::<Vec<_>>()
    };
    let member = |property: &str| vec![(property.to_owned(), r::LookupMatch::Member)];
    for (text, expected) in [
        (
            "WITH [1, 2] AS ids MATCH (n:N) WHERE n.uid IN ids RETURN n",
            member("uid"),
        ),
        (
            "MATCH (m:M) WITH collect(m.k) AS ids MATCH (n:N) WHERE n.key IN ids RETURN n",
            member("key"),
        ),
        // An equality on a unique index keys the lookup before a list.
        (
            "WITH [1, 2] AS ids, 3 AS k MATCH (n:N) WHERE n.key IN ids AND n.uid = k RETURN n",
            vec![("uid".to_owned(), r::LookupMatch::Value)],
        ),
        // IN fails on a value that may not be a list, so the label is scanned.
        (
            "UNWIND [1, [2]] AS ids MATCH (n:N) WHERE n.uid IN ids RETURN n",
            Vec::new(),
        ),
    ] {
        assert_eq!(lookups(text), expected, "{text}");
    }
}

#[test]
fn incoming_lookups_survive_cheaper_lookups_on_the_same_pattern() {
    let mut indexes = catalog::IndexCatalogSnapshot::default()
        .with_node_eq(catalog::ScopedPropertyKey::try_new("N", "key").unwrap());
    for property in ["uid", "email"] {
        indexes.node_eq.insert(
            catalog::ScopedPropertyKey::try_new("N", property).unwrap(),
            catalog::NodeEqualityIndexMeta::try_new(format!("node_eq:N:{property}"))
                .unwrap()
                .with_uniqueness(catalog::IndexUniqueness::Unique),
        );
    }
    let context = context::PlannerContext {
        indexes,
        ..context::PlannerContext::default()
    };
    let lookups = |text: &str| {
        r::plan(helix_cypher::compile(text).unwrap(), &context)
            .unwrap()
            .matches()
            .values()
            .flat_map(|plan| &plan.steps)
            .filter_map(|step| match step {
                r::MatchStep::IndexLookup(lookup) => Some(lookup.key.property.as_ref().to_owned()),
                r::MatchStep::Scan(_)
                | r::MatchStep::Expand { .. }
                | r::MatchStep::ScanRelationship { .. }
                | r::MatchStep::HashJoin { .. } => None,
            })
            .collect::<Vec<_>>()
    };
    // `p` is reached only through `n`, so `p.author` never probes first.
    for text in [
        "UNWIND [1, 2] AS c MATCH (n:N {key: c, uid: p.author})-[:R]->(p:P) RETURN n",
        "WITH 'e' AS e MATCH (p:P)<-[:R]-(n:N) WHERE n.uid = p.author AND n.email = e RETURN n",
        "WITH 'e' AS e MATCH (p:P)<-[:R]-(n:N) WHERE n.email = e AND n.uid = p.author RETURN n",
    ] {
        let found = lookups(text);
        assert!(found == ["key"] || found == ["email"], "{text}: {found:?}");
    }
}

#[test]
fn typed_relationships_between_full_scans_start_from_their_edges() {
    let mut indexes = catalog::IndexCatalogSnapshot::default();
    indexes.node_eq.insert(
        catalog::ScopedPropertyKey::try_new("N", "uid").unwrap(),
        catalog::NodeEqualityIndexMeta::try_new("node_eq:N:uid")
            .unwrap()
            .with_uniqueness(catalog::IndexUniqueness::Unique),
    );
    let unknown = context::PlannerContext {
        indexes,
        ..context::PlannerContext::default()
    };
    let mut known = unknown.clone();
    known.stats = known
        .stats
        .with_edge_label_cardinality(ir::NonEmptyString::new("R").unwrap(), 7)
        .with_edge_label_cardinality(ir::NonEmptyString::new("S").unwrap(), 5);
    let planned = |text: &str, context: &context::PlannerContext| {
        r::plan(helix_cypher::compile(text).unwrap(), context)
            .unwrap()
            .matches()[&0]
            .clone()
    };
    let plan = |text: &str| planned(text, &known);
    let scan = |relationship| r::MatchStep::ScanRelationship { relationship };
    // The scan binds one row per edge and orientation of the distinct types.
    for (text, rows) in [
        ("MATCH ()-[r:R]->() RETURN count(r)", 7),
        ("MATCH ()<-[r:R|R]-() RETURN count(r)", 7),
        ("MATCH ()-[r:R|S]-() RETURN count(r)", 24),
    ] {
        let plan = plan(text);
        assert_eq!(plan.steps, [scan(0)], "{text}");
        assert_eq!(plan.estimated_rows, rows, "{text}");
    }
    // Later relationships expand from the endpoints the scan bound.
    let chain = plan("MATCH (a)-[r:R]->(b)-[s:S]->(c) RETURN count(*)");
    assert!(
        matches!(
            chain.steps.as_slice(),
            [
                r::MatchStep::ScanRelationship { .. },
                r::MatchStep::Expand { .. }
            ]
        ),
        "{:?}",
        chain.steps
    );
    // Another component is a cartesian product whichever side starts.
    let product = plan("MATCH (x:N), ()-[r:R]->() RETURN count(*)");
    assert_eq!(product.steps.len(), 2);
    assert!(product.steps.contains(&scan(0)));
    assert_eq!(product.cartesian_products, 1);
    // A selective anchor or label anywhere in the connected pattern, or an
    // untyped relationship, keeps the node start.
    for text in [
        "MATCH (a:N {uid: 1})-[r:R]->(b)-[s:R]->(c) RETURN count(*)",
        "MATCH (a)-[r:R]->(b)-[s:S]->(c:N) RETURN count(*)",
        "MATCH (a:N)-[r:R]->(b) RETURN count(*)",
        "MATCH (a)-[r]->(b) RETURN count(*)",
    ] {
        let plan = planned(text, &unknown);
        assert!(
            !plan
                .steps
                .iter()
                .any(|step| matches!(step, r::MatchStep::ScanRelationship { .. })),
            "{text}: {:?}",
            plan.steps
        );
    }
}
