//! Two range-indexed properties: the narrower range drives.
//!
//! Without statistics a range is judged by its shape (a point, then bounded,
//! then half-open, then unbounded). The narrowest drives the ordered
//! intersection whichever conjunct is written first, ties keep the written
//! order, and an ordering on a range keeps that range as the driver.

use crate::planning::tests::support::*;

fn indexes() -> IndexCatalogSnapshot {
    IndexCatalogSnapshot::default()
        .with_node_range(
            ScopedPropertyDirectionKey::try_new("Post", "createdAt", RangeIndexDirection::Asc)
                .unwrap(),
        )
        .with_node_range(
            ScopedPropertyDirectionKey::try_new("Post", "age", RangeIndexDirection::Asc).unwrap(),
        )
        .with_edge_range(
            ScopedPropertyDirectionKey::try_new("FOLLOWS", "since", RangeIndexDirection::Asc)
                .unwrap(),
        )
        .with_edge_range(
            ScopedPropertyDirectionKey::try_new("FOLLOWS", "weight", RangeIndexDirection::Asc)
                .unwrap(),
        )
}

/// The property of every set driver in `plan`, in plan order: ordered
/// intersections and the intersections of count programs.
fn drivers(plan: &ExecutablePlan) -> Vec<String> {
    fn visit(value: &serde_json::Value, found: &mut Vec<String>) {
        found.extend(value.get("driver").and_then(first_property));
        match value {
            serde_json::Value::Array(items) => items.iter().for_each(|item| visit(item, found)),
            serde_json::Value::Object(fields) => {
                fields.values().for_each(|field| visit(field, found))
            }
            _ => {}
        }
    }
    fn first_property(value: &serde_json::Value) -> Option<String> {
        match value {
            serde_json::Value::Object(fields) => fields
                .get("key")
                .and_then(|key| key.get("property"))
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned)
                .or_else(|| fields.values().find_map(first_property)),
            serde_json::Value::Array(items) => items.iter().find_map(first_property),
            _ => None,
        }
    }
    let mut found = Vec::new();
    visit(&serde_json::to_value(plan).unwrap(), &mut found);
    found
}

fn shapes(
    predicate: Predicate,
) -> Vec<(
    &'static str,
    Traversal<helix_ast::traversal::Terminal, ReadOnly>,
)> {
    let source = || g().n_with_label_where("Post", predicate.clone());
    vec![
        ("limit", source().limit(10).values(vec!["createdAt"])),
        ("id", source().id()),
        ("count", source().count()),
    ]
}

#[test]
fn the_narrower_range_drives_whichever_is_written_first() {
    let narrow = || Predicate::between("age", 30, 31);
    let broad = || Predicate::gte("createdAt", 0);
    for predicate in [
        Predicate::and(vec![narrow(), broad()]),
        Predicate::and(vec![broad(), narrow()]),
    ] {
        for (shape, traversal) in shapes(predicate.clone()) {
            let plan = executable_traversal(traversal, ctx(indexes()));
            assert_eq!(
                drivers(&plan),
                vec!["age"],
                "{predicate:?} {shape}: {:#?}",
                plan.steps()
            );
        }
    }
}

#[test]
fn a_point_beats_a_bounded_range_and_ties_keep_the_written_order() {
    let point = || {
        Predicate::and(vec![
            Predicate::gte("createdAt", 7),
            Predicate::lte("createdAt", 7),
        ])
    };
    for (predicate, expected) in [
        (
            Predicate::and(vec![Predicate::between("age", 30, 31), point()]),
            "createdAt",
        ),
        (
            Predicate::and(vec![
                Predicate::between("createdAt", 0, 9),
                Predicate::between("age", 30, 31),
            ]),
            "createdAt",
        ),
        (
            Predicate::and(vec![
                Predicate::between("age", 30, 31),
                Predicate::between("createdAt", 0, 9),
            ]),
            "age",
        ),
        (
            Predicate::and(vec![
                Predicate::gte("age", 30),
                Predicate::lt("createdAt", 9),
            ]),
            "age",
        ),
    ] {
        let plan = executable_traversal(
            g().n_with_label_where("Post", predicate.clone())
                .limit(10)
                .id(),
            ctx(indexes()),
        );
        assert_eq!(drivers(&plan), vec![expected], "{predicate:?}");
    }
}

#[test]
fn an_ordering_keeps_its_range_as_the_driver() {
    for order in [Order::Asc, Order::Desc] {
        let plan = executable_traversal(
            g().n_with_label_where(
                "Post",
                Predicate::and(vec![
                    Predicate::between("age", 30, 31),
                    Predicate::gte("createdAt", 0),
                ]),
            )
            .order_by("createdAt", order)
            .limit(10)
            .id(),
            ctx(indexes()),
        );
        assert_eq!(drivers(&plan), vec!["createdAt"], "{order:?}");
    }
}

#[test]
fn the_narrower_edge_range_drives() {
    for predicate in [
        Predicate::and(vec![
            Predicate::gte("since", 0),
            Predicate::between("weight", 1, 2),
        ]),
        Predicate::and(vec![
            Predicate::between("weight", 1, 2),
            Predicate::gte("since", 0),
        ]),
    ] {
        let plan = executable_traversal(
            g().e_with_label_where("FOLLOWS", predicate.clone())
                .limit(10)
                .id(),
            ctx(indexes()),
        );
        assert_eq!(drivers(&plan), vec!["weight"], "{predicate:?}");
    }
}

#[test]
fn ranges_no_narrower_than_the_driver_on_its_label_are_checked_per_row() {
    let range =
        |label: &str, property: &str, range: IndexRange| crate::exec::ExecNodeSecondaryRangePlan {
            index: crate::catalog::NodeRangeIndexMeta::try_new(format!("{label}_{property}"))
                .unwrap(),
            key: ScopedPropertyDirectionKey::try_new(label, property, RangeIndexDirection::Asc)
                .unwrap(),
            range,
            iteration: crate::ir::RangeScanIteration::Forward,
        };
    let bound = |value: i64| IndexBound::Inclusive(RangeIndexValue::literal(value.into()).unwrap());
    let bounded = || IndexRange::Between(IndexBetweenRange::new(bound(1), bound(2)).unwrap());
    let half_open = || IndexRange::Lower { lower: bound(1) };
    let driver = range("Post", "age", bounded());
    for (filter, checked) in [
        (range("Post", "createdAt", half_open()), true),
        (range("Post", "createdAt", IndexRange::All), true),
        (range("Post", "createdAt", bounded()), true),
        // A narrower filter is read first; another label is another set.
        (
            range(
                "Post",
                "createdAt",
                IndexRange::Between(IndexBetweenRange::new(bound(1), bound(1)).unwrap()),
            ),
            false,
        ),
        (range("User", "createdAt", half_open()), false),
    ] {
        assert_eq!(
            filter.checked_per_driver_row(&driver),
            checked,
            "{filter:?}"
        );
    }
}
