//! Bounds on one range-indexed property read one range scan.
//!
//! `p >= a AND p < b` is exactly the range `[a, b)`. Whatever follows the
//! source step (`values`, `id`, `limit`, `order_by`, `count`) and however the
//! bounds are written (literals or parameters, either order, `gt`/`lte`,
//! chained `where` steps, on nodes or edges), the plan reads that one range
//! and never intersects two half-open scans, each of which may cover the
//! label's whole history. Contradictory windows plan no read at all.

use crate::planning::tests::support::*;

fn indexes() -> IndexCatalogSnapshot {
    IndexCatalogSnapshot::default()
        .with_node_range(
            ScopedPropertyDirectionKey::try_new("Post", "createdAt", RangeIndexDirection::Asc)
                .unwrap(),
        )
        .with_node_eq(ScopedPropertyKey::try_new("Post", "status").unwrap())
        .with_edge_range(
            ScopedPropertyDirectionKey::try_new("FOLLOWS", "since", RangeIndexDirection::Asc)
                .unwrap(),
        )
}

/// Request parameters bound as production binds them. With `late_bound`, an
/// enclosing runtime scope (such as `forEach`) may shadow them, so they stay
/// dynamic bounds instead of specializing into literals.
fn params_ctx(values: &[(&str, i64)], late_bound: bool) -> PlannerContext {
    PlannerContext {
        late_bound_params: match late_bound {
            true => [NonEmptyString::new("row").unwrap()].into(),
            false => Default::default(),
        },
        params: values
            .iter()
            .fold(ParamBindings::default(), |bindings, (name, value)| {
                bindings
                    .with_query_value(NonEmptyString::new(*name).unwrap(), QueryValue::I64(*value))
            })
            .into(),
        ..ctx(indexes())
    }
}

/// Visit every JSON value inside `value`, depth first.
fn visit<'a>(value: &'a serde_json::Value, f: &mut impl FnMut(&'a serde_json::Value)) {
    f(value);
    match value {
        serde_json::Value::Array(items) => items.iter().for_each(|item| visit(item, f)),
        serde_json::Value::Object(fields) => fields.values().for_each(|field| visit(field, f)),
        _ => {}
    }
}

/// Every range read of `property` anywhere in `plan`, including count
/// programs and ordered-intersection drivers.
fn ranges(plan: &ExecutablePlan, property: &str) -> Vec<IndexRange> {
    let plan = serde_json::to_value(plan).unwrap();
    let mut found = Vec::new();
    visit(&plan, &mut |value| {
        let (Some(key), Some(range)) = (value.get("key"), value.get("range")) else {
            return;
        };
        if key.get("property").and_then(serde_json::Value::as_str) == Some(property) {
            found.push(serde_json::from_value(range.clone()).unwrap());
        }
    });
    found
}

fn literal(value: impl Into<PropertyValue>, inclusive: bool) -> IndexBound {
    let value = RangeIndexValue::literal(value.into()).unwrap();
    match inclusive {
        true => IndexBound::Inclusive(value),
        false => IndexBound::Exclusive(value),
    }
}

fn param(name: &str, inclusive: bool) -> IndexBound {
    let value = RangeIndexValue::param(name).unwrap();
    match inclusive {
        true => IndexBound::Inclusive(value),
        false => IndexBound::Exclusive(value),
    }
}

fn between(lower: IndexBound, upper: IndexBound) -> IndexRange {
    IndexRange::Between(IndexBetweenRange::new(lower, upper).unwrap())
}

fn window() -> Predicate {
    Predicate::and(vec![
        Predicate::gte("createdAt", 100),
        Predicate::lt("createdAt", 110),
    ])
}

/// The node shapes the audit measured, each with a suffix after the source.
fn node_shapes(
    predicate: Predicate,
) -> Vec<(
    &'static str,
    Traversal<helix_ast::traversal::Terminal, ReadOnly>,
)> {
    let source = || g().n_with_label_where("Post", predicate.clone());
    vec![
        ("values", source().values(vec!["createdAt"])),
        ("id", source().id()),
        ("limit", source().limit(10).values(vec!["createdAt"])),
        (
            "order limit",
            source()
                .order_by("createdAt", Order::Asc)
                .limit(10)
                .values(vec!["createdAt"]),
        ),
        (
            "order desc limit",
            source()
                .order_by("createdAt", Order::Desc)
                .limit(10)
                .values(vec!["createdAt"]),
        ),
        ("count", source().count()),
    ]
}

#[test]
fn time_windows_read_one_range_under_every_suffix() {
    let expected = between(literal(100, true), literal(110, false));
    for (conjuncts, label) in [
        (window(), "gte, lt"),
        (
            Predicate::and(vec![
                Predicate::lt("createdAt", 110),
                Predicate::gte("createdAt", 100),
            ]),
            "lt, gte",
        ),
    ] {
        for (shape, traversal) in node_shapes(conjuncts) {
            let plan = executable_traversal(traversal, ctx(indexes()));
            assert_eq!(
                ranges(&plan, "createdAt"),
                vec![expected.clone()],
                "{label} {shape}: {:#?}",
                plan.steps()
            );
        }
    }
}

#[test]
fn parameter_windows_read_one_range_under_every_suffix() {
    let predicate = Predicate::and(vec![
        Predicate::gte_param("createdAt", "from"),
        Predicate::lt_param("createdAt", "to"),
    ]);
    for (late_bound, expected) in [
        (false, between(literal(100, true), literal(110, false))),
        (true, between(param("from", true), param("to", false))),
    ] {
        for (shape, traversal) in node_shapes(predicate.clone()) {
            let plan = executable_traversal(
                traversal,
                params_ctx(&[("from", 100), ("to", 110)], late_bound),
            );
            assert_eq!(
                ranges(&plan, "createdAt"),
                vec![expected.clone()],
                "late_bound={late_bound} {shape}: {:#?}",
                plan.steps()
            );
        }
    }
}

#[test]
fn every_bound_kind_merges_and_keeps_its_inclusivity() {
    for (predicate, expected) in [
        (
            Predicate::and(vec![
                Predicate::gt("createdAt", 100),
                Predicate::lte("createdAt", 110),
            ]),
            between(literal(100, false), literal(110, true)),
        ),
        // Equal inclusive bounds are one point.
        (
            Predicate::and(vec![
                Predicate::gte("createdAt", 100),
                Predicate::lte("createdAt", 100),
            ]),
            between(literal(100, true), literal(100, true)),
        ),
        // A redundant bound keeps only the tighter one.
        (
            Predicate::and(vec![
                Predicate::gte("createdAt", 0),
                Predicate::gte("createdAt", 500),
            ]),
            IndexRange::Lower {
                lower: literal(500, true),
            },
        ),
        // Mixed numeric literals compare exactly.
        (
            Predicate::and(vec![
                Predicate::gte("createdAt", 100),
                Predicate::lt("createdAt", 110.5),
            ]),
            between(literal(100, true), literal(110.5, false)),
        ),
        // A `between` and a cursor bound on the same key, as keyset
        // pagination writes them.
        (
            Predicate::and(vec![
                Predicate::between("createdAt", 100, 200),
                Predicate::lt("createdAt", 150),
            ]),
            between(literal(100, true), literal(150, false)),
        ),
    ] {
        let plan = executable_traversal(
            g().n_with_label_where("Post", predicate.clone())
                .limit(10)
                .values(vec!["createdAt"]),
            ctx(indexes()),
        );
        assert_eq!(
            ranges(&plan, "createdAt"),
            vec![expected],
            "{predicate:?}: {:#?}",
            plan.steps()
        );
    }
}

#[test]
fn chained_where_steps_merge_into_the_source_range() {
    let plan = executable_traversal(
        g().n_with_label_where("Post", Predicate::gte("createdAt", 100))
            .where_(Predicate::lt("createdAt", 110))
            .limit(10)
            .values(vec!["createdAt"]),
        ctx(indexes()),
    );
    assert_eq!(
        ranges(&plan, "createdAt"),
        vec![between(literal(100, true), literal(110, false))],
        "{:#?}",
        plan.steps()
    );
    // A descending order reverses the merged scan.
    let plan = executable_traversal(
        g().n_with_label_where("Post", Predicate::gte("createdAt", 100))
            .where_(Predicate::lt("createdAt", 110))
            .order_by("createdAt", Order::Desc)
            .limit(10)
            .values(vec!["createdAt"]),
        ctx(indexes()),
    );
    assert_eq!(
        ranges(&plan, "createdAt"),
        vec![between(literal(100, true), literal(110, false))],
        "{:#?}",
        plan.steps()
    );
    // Chained bounds no value satisfies read nothing.
    for (lower, upper) in [
        (Predicate::gt("createdAt", 5), Predicate::lt("createdAt", 3)),
        (
            Predicate::gt("createdAt", 5),
            Predicate::lt("createdAt", "x"),
        ),
    ] {
        let plan = executable_traversal(
            g().n_with_label_where("Post", lower.clone())
                .where_(upper.clone())
                .limit(10)
                .values(vec!["createdAt"]),
            ctx(indexes()),
        );
        assert_eq!(
            ranges(&plan, "createdAt"),
            Vec::new(),
            "{lower:?} {upper:?}: {:#?}",
            plan.steps()
        );
    }
}

#[test]
fn windows_merge_beside_other_indexed_conjuncts() {
    let plan = executable_traversal(
        g().n_with_label_where(
            "Post",
            Predicate::and(vec![
                Predicate::gte("createdAt", 100),
                Predicate::eq("status", "published"),
                Predicate::lt("createdAt", 110),
            ]),
        )
        .limit(10)
        .values(vec!["createdAt"]),
        ctx(indexes()),
    );
    assert_eq!(
        ranges(&plan, "createdAt"),
        vec![between(literal(100, true), literal(110, false))],
        "{:#?}",
        plan.steps()
    );
}

#[test]
fn edge_windows_read_one_range() {
    let window = Predicate::and(vec![
        Predicate::gte("since", 100),
        Predicate::lt("since", 110),
    ]);
    let source = || g().e_with_label_where("FOLLOWS", window.clone());
    for (shape, traversal) in [
        ("values", source().limit(10).values(vec!["since"])),
        ("id", source().id()),
        ("count", source().count()),
    ] {
        let plan = executable_traversal(traversal, ctx(indexes()));
        assert_eq!(
            ranges(&plan, "since"),
            vec![between(literal(100, true), literal(110, false))],
            "{shape}: {:#?}",
            plan.steps()
        );
    }
}

#[test]
fn bounds_that_cannot_be_combined_keep_both_ranges() {
    // Two parameter lower bounds: the tighter is only known at runtime.
    let plan = executable_traversal(
        g().n_with_label_where(
            "Post",
            Predicate::and(vec![
                Predicate::gte_param("createdAt", "a"),
                Predicate::gt_param("createdAt", "b"),
            ]),
        )
        .limit(10)
        .values(vec!["createdAt"]),
        params_ctx(&[("a", 1), ("b", 2)], true),
    );
    assert_eq!(ranges(&plan, "createdAt").len(), 2, "{:#?}", plan.steps());
}

#[test]
fn contradictory_windows_read_nothing() {
    for predicate in [
        Predicate::and(vec![
            Predicate::gt("createdAt", 5),
            Predicate::lt("createdAt", 3),
        ]),
        Predicate::and(vec![
            Predicate::gte("createdAt", 5),
            Predicate::lt("createdAt", 5),
        ]),
        Predicate::and(vec![
            Predicate::gt("createdAt", 5),
            Predicate::lte("createdAt", 5),
        ]),
    ] {
        for (shape, traversal) in node_shapes(predicate.clone()) {
            let plan = executable_traversal(traversal, ctx(indexes()));
            assert_eq!(
                ranges(&plan, "createdAt"),
                Vec::new(),
                "{predicate:?} {shape}: {:#?}",
                plan.steps()
            );
        }
    }
}
