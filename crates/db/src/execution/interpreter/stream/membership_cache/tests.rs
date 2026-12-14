use std::num::NonZeroUsize;

use helix_ast::expr::Predicate;
use helix_ast::index::RangeIndexDirection;
use helix_planner::catalog;

use super::*;

fn label_bitmap<const N: usize>(ids: [u64; N]) -> Arc<crate::query_resources::bitmap::Bitmap> {
    Arc::new(
        crate::query_resources::bitmap::Bitmap::retain_legacy(
            roaring::RoaringTreemap::from_iter(ids),
            None,
        )
        .unwrap(),
    )
}

fn candidate_rows() -> LabelDependency {
    LabelDependency::CandidateRows(super::super::filter::CandidateMarks::new(Vec::new()))
}

fn name(value: &str) -> ir::NonEmptyString {
    ir::NonEmptyString::new(value).unwrap()
}

fn key(property: &str) -> catalog::ScopedPropertyKey {
    catalog::ScopedPropertyKey::try_new("Item", property).unwrap()
}

fn index(property: &str) -> catalog::NodeEqualityIndexMeta {
    catalog::IndexCatalogSnapshot::default()
        .with_node_eq(key(property))
        .node_eq[&key(property)]
        .clone()
}

fn literals(
    property: &str,
    uniqueness: catalog::IndexUniqueness,
    values: &[&str],
) -> exec::ExecNodeSecondarySetPlan {
    exec::ExecNodeSecondarySetPlan::exact_equalities(
        index(property).with_uniqueness(uniqueness),
        key(property),
        ir::AtLeast::try_from_vec(
            values
                .iter()
                .map(|value| {
                    ir::IndexValue::Literal(
                        ir::SecondaryIndexLiteral::new((*value).into()).unwrap(),
                    )
                })
                .collect(),
        )
        .unwrap(),
    )
}

/// One point read of `property`.
fn point(property: &str) -> exec::ExecNodeSecondarySetPlan {
    literals(property, catalog::IndexUniqueness::NonUnique, &["B"])
}

fn unique(property: &str) -> exec::ExecNodeSecondarySetPlan {
    literals(property, catalog::IndexUniqueness::Unique, &["a1"])
}

fn unique_union(property: &str) -> exec::ExecNodeSecondarySetPlan {
    let exec::ExecNodeSecondarySetPlan::Unique { lookup, .. } = unique(property) else {
        panic!("a unique literal lowers to a unique lookup");
    };
    exec::ExecNodeSecondarySetPlan::UniqueUnion {
        index: lookup.index,
        key: lookup.key,
        values: ir::AtLeast::from_pair(lookup.value.clone(), lookup.value),
    }
}

fn dynamic(property: &str, param: &str) -> exec::ExecNodeSecondarySetPlan {
    exec::ExecNodeSecondarySetPlan::DynamicEquality {
        index: index(property),
        key: key(property),
        param: name(param),
    }
}

fn domain(property: &str, param: &str) -> exec::ExecNodeSecondarySetPlan {
    exec::ExecNodeSecondarySetPlan::DynamicMembership {
        index: index(property),
        key: key(property),
        values: ir::RuntimeEqualitySet::new(name(param), NonZeroUsize::new(2).unwrap()),
    }
}

fn range_plan(property: &str) -> exec::ExecNodeSecondaryRangePlan {
    let key =
        catalog::ScopedPropertyDirectionKey::try_new("Item", property, RangeIndexDirection::Asc)
            .unwrap();
    exec::ExecNodeSecondaryRangePlan {
        index: catalog::IndexCatalogSnapshot::default()
            .with_node_range(key.clone())
            .node_range[&key]
            .clone(),
        key,
        range: ir::IndexRange::All,
        iteration: ir::RangeScanIteration::Forward,
    }
}

fn union(
    driver: exec::ExecNodeSecondarySetPlan,
    rest: exec::ExecNodeSecondarySetPlan,
) -> exec::ExecNodeSecondarySetPlan {
    exec::ExecNodeSecondarySetPlan::Union {
        driver: Box::new(driver),
        rest: ir::AtLeast::from_one(rest),
    }
}

fn intersect(
    driver: exec::ExecNodeSecondarySetPlan,
    rest: exec::ExecNodeSecondarySetPlan,
) -> exec::ExecNodeSecondarySetPlan {
    exec::ExecNodeSecondarySetPlan::Intersect {
        driver: Box::new(driver),
        rest: ir::AtLeast::from_one(rest),
    }
}

/// Sets that read no parameter and more than point indexes.
fn non_point_sets() -> Vec<exec::ExecNodeSecondarySetPlan> {
    let exec::ExecNodeSecondarySetPlan::Bitmap(first) = point("kind") else {
        panic!("a non-unique literal lowers to a bitmap");
    };
    vec![
        exec::ExecNodeSecondarySetPlan::Empty,
        exec::ExecNodeSecondarySetPlan::AuthoritativeScan(
            exec::ExecNodeAuthoritativeScanPredicate::NullEquality { key: key("kind") },
        ),
        exec::ExecNodeSecondarySetPlan::Range(range_plan("rank")),
        exec::ExecNodeSecondarySetPlan::OrderedIntersect {
            driver: range_plan("rank"),
            filters: ir::AtLeast::from_one(point("kind")),
        },
        exec::ExecNodeSecondarySetPlan::Bitmap(exec::ExecNodeBitmapExpr::Union {
            driver: Box::new(first.clone()),
            rest: ir::AtLeast::from_one(first.clone()),
        }),
        exec::ExecNodeSecondarySetPlan::Bitmap(exec::ExecNodeBitmapExpr::Intersect {
            driver: Box::new(first.clone()),
            rest: ir::AtLeast::from_one(first),
        }),
    ]
}

fn index_plan(set: exec::ExecNodeSecondarySetPlan) -> exec::ExecNodeIndexMembershipPlan {
    exec::ExecNodeIndexMembershipPlan {
        set: exec::ExecNodeMembershipSet::Index {
            set,
            label: name("Item"),
            outside_label: ir::NodeMembershipOutsideLabel::Evaluate,
        },
        predicate: ir::PredicatePlan::new(Predicate::eq("kind", "B")).unwrap(),
        residual: None,
    }
}

fn labels_plan(labels: &[&str]) -> exec::ExecNodeIndexMembershipPlan {
    exec::ExecNodeIndexMembershipPlan {
        set: exec::ExecNodeMembershipSet::Labels(
            ir::AtLeast::try_from_vec(labels.iter().map(|label| name(label)).collect()).unwrap(),
        ),
        predicate: ir::PredicatePlan::new(Predicate::eq("$label", labels[0])).unwrap(),
        residual: None,
    }
}

fn cache(plans: &[exec::ExecNodeIndexMembershipPlan]) -> PreparedMemberships {
    let mut cache = PreparedMemberships::default();
    for plan in plans {
        cache.insert(&plan.set, Arc::new(PreparedIndexMembership::PerRow));
    }
    cache
}

fn cached(cache: &PreparedMemberships, plans: &[exec::ExecNodeIndexMembershipPlan]) -> Vec<bool> {
    plans
        .iter()
        .map(|plan| cache.get(&plan.set).is_some())
        .collect()
}

/// Plans with one set share its entry whatever their predicate and
/// residual.
#[test]
fn entries_are_keyed_by_set_alone() {
    let plan = index_plan(point("kind"));
    let probed = exec::ExecNodeIndexMembershipPlan {
        predicate: ir::PredicatePlan::new(Predicate::and(vec![
            Predicate::eq("kind", "B"),
            Predicate::eq("uid", "u1"),
        ]))
        .unwrap(),
        residual: Some(ir::PredicatePlan::new(Predicate::eq("uid", "u1")).unwrap()),
        ..plan.clone()
    };
    let cache = cache(std::slice::from_ref(&plan));
    assert_eq!(
        cached(&cache, &[probed, index_plan(point("status"))]),
        [true, false]
    );
}

/// The cache holds at most `MAX_ENTRIES` sets, evicting the oldest.
#[test]
fn a_full_cache_evicts_its_oldest_set() {
    let plans = (0..=PreparedMemberships::MAX_ENTRIES)
        .map(|value| {
            index_plan(literals(
                "kind",
                catalog::IndexUniqueness::NonUnique,
                &[&format!("v{value}")],
            ))
        })
        .collect::<Vec<_>>();
    let cache = cache(&plans);
    assert_eq!(cache.len(), PreparedMemberships::MAX_ENTRIES);
    assert_eq!(
        cached(&cache, &plans),
        core::iter::once(false)
            .chain(core::iter::repeat_n(true, PreparedMemberships::MAX_ENTRIES))
            .collect::<Vec<_>>()
    );
}

/// Set leaves cannot hold NaN, so a set with a NaN literal still equals
/// itself and every stored set can be found again.
#[test]
fn sets_equal_themselves_even_for_nan_literals() {
    let nan =
        || ir::SecondaryIndexLiteral::new(helix_ast::value::PropertyValue::F64(f64::NAN)).unwrap();
    assert!(exec::ExecIndexedEqualityValue::try_from(nan()).is_err());
    let set = index_plan(exec::ExecNodeSecondarySetPlan::exact_equalities(
        index("kind"),
        key("kind"),
        ir::AtLeast::from_one(ir::IndexValue::Literal(nan())),
    ))
    .set;
    assert_eq!(set, set.clone());
    let cache = cache(&[index_plan(point("kind"))]);
    assert!(cache.get(&index_plan(point("kind")).set).is_some());
}

#[test]
fn only_runtime_equality_leaves_read_parameters() {
    let named = |name: &'static str| move |param: &ir::NonEmptyString| param.as_ref() == name;
    for (set, reads) in [
        (dynamic("kind", "kind"), true),
        (domain("kind", "kind"), true),
        (dynamic("kind", "other"), false),
        (domain("kind", "other"), false),
        (union(point("kind"), dynamic("status", "kind")), true),
        (intersect(point("kind"), domain("status", "other")), false),
        (
            intersect(
                point("kind"),
                union(point("title"), dynamic("status", "kind")),
            ),
            true,
        ),
        (point("kind"), false),
        (
            literals("kind", catalog::IndexUniqueness::NonUnique, &["A", "B"]),
            false,
        ),
        (unique("uid"), false),
        (unique_union("uid"), false),
    ]
    .into_iter()
    .chain(non_point_sets().into_iter().map(|set| (set, false)))
    {
        assert_eq!(reads_param(&set, &named("kind")), reads, "{set:?}");
    }
}

#[test]
fn forgetting_params_drops_only_sets_that_read_them() {
    let plans = [
        index_plan(dynamic("kind", "kind")),
        index_plan(domain("kind", "kinds")),
        index_plan(point("kind")),
        labels_plan(&["Item"]),
        index_plan(union(point("kind"), dynamic("kind", "other"))),
    ];
    let mut cache = cache(&plans);
    cache.forget_params(|name| name.as_ref() == "unrelated");
    assert_eq!(cached(&cache, &plans), [true; 5]);
    cache.forget_params(|name| name.as_ref() == "kind");
    assert_eq!(cached(&cache, &plans), [false, true, true, true, true]);
    cache.forget_params(|name| ["kinds", "other"].contains(&name.as_ref()));
    assert_eq!(cached(&cache, &plans), [false, false, true, true, false]);
    assert_eq!(cache.len(), 2);
    cache.clear();
    assert_eq!(cache.len(), 0);
}

#[test]
fn only_point_leaves_of_unchanged_properties_are_unread() {
    let changed = |names: &'static [&'static str]| {
        move |property: &ir::NonEmptyString| names.contains(&property.as_ref())
    };
    for (set, read) in [
        (point("kind"), &["kind"][..]),
        (
            literals("kind", catalog::IndexUniqueness::NonUnique, &["A", "B"]),
            &["kind"],
        ),
        (unique("uid"), &["uid"]),
        (unique_union("uid"), &["uid"]),
        (dynamic("kind", "kind"), &["kind"]),
        (domain("status", "kinds"), &["status"]),
        (
            union(
                point("kind"),
                intersect(unique("uid"), domain("status", "s")),
            ),
            &["kind", "uid", "status"],
        ),
    ] {
        assert!(!reads_property(&set, &changed(&["title"])), "{set:?}");
        for property in read {
            let property = name(property);
            assert!(
                reads_property(&set, &|changed| *changed == property),
                "{set:?} {property:?}"
            );
        }
    }
    for set in non_point_sets()
        .into_iter()
        .chain([union(point("kind"), exec::ExecNodeSecondarySetPlan::Empty)])
    {
        assert!(reads_property(&set, &changed(&["title"])), "{set:?}");
    }
}

/// Writes that create a node of each of `nodes` and change `properties`
/// of existing nodes of their label.
fn writes(nodes: &[&str], properties: &[(&str, &str)]) -> mutation::NodeIndexWrites {
    use crate::encoding::v2::keys::scope::DataScope;
    use crate::encoding::v2::values::property::Property;
    use crate::index_lifecycle::graph_mutation::{
        CanonicalPropertyRow, GraphEntity, GraphMutationTransition, PropertyEdit,
        PropertyEditOutcome,
    };

    let row = |label: &str| CanonicalPropertyRow::new(vec![Property::string("$label", label)]);
    let mut writes = mutation::NodeIndexWrites::default();
    for label in nodes {
        writes.record(&GraphMutationTransition::create(
            DataScope::LegacyUnscoped,
            GraphEntity::node(1),
            row(label),
        ));
    }
    for (label, property) in properties {
        let PropertyEditOutcome::Changed(transition) = GraphMutationTransition::edit(
            DataScope::LegacyUnscoped,
            GraphEntity::node(1),
            row(label),
            PropertyEdit::set(Property::string(*property, "v")),
        ) else {
            panic!("the edit changes the row");
        };
        writes.record(&transition);
    }
    writes
}

/// Only a write transaction's `Evaluate` entries keep their label
/// bitmap for later sets, and it is forgotten exactly when a `Labels` set
/// of the label would be.
#[test]
fn write_label_bitmaps_outlive_their_sets_until_label_writes() {
    let nodes = label_bitmap([1, 2]);
    let indexed = |outside, label_dependency| {
        Arc::new(PreparedIndexMembership::Indexed {
            matches: roaring::RoaringTreemap::new(),
            outside,
            label_dependency,
            _memory: None,
        })
    };
    let evaluate = || OutsideMatches::Evaluate {
        label_nodes: Arc::clone(&nodes),
    };
    let item = name("Item");
    let plan = index_plan(point("kind"));
    for (prepared, kept) in [
        (indexed(evaluate(), candidate_rows()), true),
        (indexed(evaluate(), LabelDependency::Row), false),
        (indexed(OutsideMatches::Reject, candidate_rows()), false),
        (Arc::new(PreparedIndexMembership::PerRow), false),
    ] {
        let mut cache = PreparedMemberships::default();
        cache.insert(&plan.set, prepared);
        assert_eq!(cache.label_nodes(&item).is_some(), kept);
    }

    for (nodes_written, properties, kept) in [
        (&[][..], &[("Item", "kind")][..], true),
        (&["Group"], &[], true),
        (&["Item"], &[], false),
        (&[], &[("Item", "$label")], false),
    ] {
        let mut cache = PreparedMemberships::default();
        cache.insert(&plan.set, indexed(evaluate(), candidate_rows()));
        cache.forget_params(|_| true);
        cache.forget_writes(&writes(nodes_written, properties));
        assert_eq!(
            cache.label_nodes(&item).map(|kept| Arc::as_ptr(&kept)),
            kept.then_some(Arc::as_ptr(&nodes)),
            "{nodes_written:?} {properties:?}"
        );
        cache.clear();
        assert!(cache.label_nodes(&item).is_none());
    }
}

/// Kept label bitmaps are bounded like sets: storing a new label when
/// full evicts the oldest, and a label stored again keeps only its
/// latest bitmap.
#[test]
fn kept_label_bitmaps_are_bounded_and_replaced() {
    let indexed = |nodes: &Arc<crate::query_resources::bitmap::Bitmap>| {
        Arc::new(PreparedIndexMembership::Indexed {
            matches: roaring::RoaringTreemap::new(),
            outside: OutsideMatches::Evaluate {
                label_nodes: Arc::clone(nodes),
            },
            label_dependency: candidate_rows(),
            _memory: None,
        })
    };
    let kept = |cache: &PreparedMemberships, label: &str| {
        cache
            .label_nodes(&name(label))
            .map(|nodes| Arc::as_ptr(&nodes))
    };
    let labelled = |label: &str, value: &str| exec::ExecNodeMembershipSet::Index {
        set: literals("kind", catalog::IndexUniqueness::NonUnique, &[value]),
        label: name(label),
        outside_label: ir::NodeMembershipOutsideLabel::Evaluate,
    };
    let labels = (0..=PreparedMemberships::MAX_ENTRIES)
        .map(|label| format!("L{label}"))
        .collect::<Vec<_>>();
    let mut cache = PreparedMemberships::default();
    let bitmaps = labels
        .iter()
        .enumerate()
        .map(|(id, label)| {
            let nodes = label_bitmap([id as u64]);
            cache.insert(&labelled(label, "B"), indexed(&nodes));
            nodes
        })
        .collect::<Vec<_>>();
    assert_eq!(cache.labels.len(), PreparedMemberships::MAX_ENTRIES);
    assert_eq!(
        labels
            .iter()
            .map(|label| kept(&cache, label))
            .collect::<Vec<_>>(),
        core::iter::once(None)
            .chain(bitmaps.iter().skip(1).map(|nodes| Some(Arc::as_ptr(nodes))))
            .collect::<Vec<_>>()
    );

    let latest = label_bitmap([7, 8]);
    cache.insert(&labelled("L1", "C"), indexed(&latest));
    assert_eq!(cache.labels.len(), PreparedMemberships::MAX_ENTRIES);
    assert_eq!(kept(&cache, "L1"), Some(Arc::as_ptr(&latest)));
    // Replacing `L1` made it the newest, so the next label evicts `L2`.
    cache.insert(&labelled("L0", "B"), indexed(&bitmaps[0]));
    assert_eq!(kept(&cache, "L2"), None);
    assert!(kept(&cache, "L1").is_some());
    assert_eq!(cache.labels.len(), PreparedMemberships::MAX_ENTRIES);
}

#[test]
fn forgetting_writes_drops_only_sets_whose_footprint_they_reach() {
    let labels = labels_plan(&["Item", "Group"]);
    let kind = index_plan(point("kind"));
    let kind_and_status = index_plan(intersect(point("kind"), dynamic("status", "s")));
    let uid = index_plan(unique("uid"));
    let range = index_plan(exec::ExecNodeSecondarySetPlan::Range(range_plan("rank")));
    let plans = [labels, kind, kind_and_status, uid, range];
    for (nodes, properties, expected) in [
        (&[][..], &[][..], [true, true, true, true, true]),
        (&["Note"], &[("Note", "kind")], [true; 5]),
        (&["Group"], &[], [false, true, true, true, true]),
        (&["Item"], &[], [false; 5]),
        (&[], &[("Item", "title")], [true, true, true, true, false]),
        (&[], &[("Item", "status")], [true, true, false, true, false]),
        (&[], &[("Item", "kind")], [true, false, false, true, false]),
        (&[], &[("Item", "uid")], [true, true, true, false, false]),
        (&[], &[("Item", "$label")], [false; 5]),
    ] {
        let mut cache = cache(&plans);
        cache.forget_writes(&writes(nodes, properties));
        assert_eq!(cached(&cache, &plans), expected, "{nodes:?} {properties:?}");
    }
}
