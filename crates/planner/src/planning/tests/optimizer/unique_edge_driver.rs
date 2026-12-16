//! A unique edge key drives its source filter, as a unique node key does.
//!
//! An equality on a unique edge index reads at most one owner per value, and
//! every owner is verified against its authoritative edge, so every other
//! conjunct is evaluated on those candidates instead of reading another index
//! set or the label.

use crate::planning::tests::support::*;

const LABEL: &str = "PAID";

fn indexes(unique: bool) -> IndexCatalogSnapshot {
    let mut indexes = IndexCatalogSnapshot::default()
        .with_edge_eq(ScopedPropertyKey::try_new(LABEL, "currency").unwrap())
        .with_edge_range(
            ScopedPropertyDirectionKey::try_new(LABEL, "amount", RangeIndexDirection::Asc).unwrap(),
        );
    for (property, index_id) in [("event_id", "paid-event"), ("receipt", "paid-receipt")] {
        indexes.edge_eq.insert(
            ScopedPropertyKey::try_new(LABEL, property).unwrap(),
            EdgeEqualityIndexMeta::try_new(index_id)
                .unwrap()
                .with_uniqueness(if unique {
                    IndexUniqueness::Unique
                } else {
                    IndexUniqueness::NonUnique
                }),
        );
    }
    indexes
}

/// No statistics, statistics claiming huge competing sets, the exploration
/// budget exhausted, and a late-bound key: the key drives under each.
fn contexts(unique: bool) -> Vec<PlannerContext> {
    let base = PlannerContext {
        params: ParamBindings::default()
            .with_value(
                NonEmptyString::new("id").unwrap(),
                PropertyValue::from("evt-1"),
            )
            .with_value(NonEmptyString::new("ids").unwrap(), event_ids(5))
            .into(),
        ..ctx(indexes(unique))
    };
    let mut stats = base.clone();
    stats.stats = StatsSnapshot::default()
        .with_edge_label_cardinality(NonEmptyString::new(LABEL).unwrap(), 1_000_000)
        .with_edge_eq_cardinality(
            ScopedPropertyKey::try_new(LABEL, "currency").unwrap(),
            500_000,
        )
        .with_edge_range_cardinality(
            ScopedPropertyDirectionKey::try_new(LABEL, "amount", RangeIndexDirection::Asc).unwrap(),
            900_000,
        );
    let mut exhausted = base.clone();
    exhausted.optimizer_limits.exploration_rule_fires =
        crate::properties::PositiveUsize::at_least_one(1);
    let mut late = base.clone();
    late.late_bound_params = [NonEmptyString::new("id").unwrap()].into_iter().collect();
    vec![base, stats, exhausted, late]
}

fn event_ids(count: usize) -> PropertyValue {
    PropertyValue::StringArray((0..count).map(|n| format!("evt-{n}")).collect())
}

fn guard() -> Predicate {
    Predicate::and(vec![
        Predicate::eq("currency", "usd"),
        Predicate::lt("amount", 100_i64),
    ])
}

fn keyed(key: Predicate) -> Predicate {
    let Predicate::And { predicates } = guard() else {
        unreachable!("the guard is a conjunction");
    };
    Predicate::and(std::iter::once(key).chain(predicates).collect())
}

fn filter_predicates(plan: &ExecutablePlan) -> Vec<&Predicate> {
    plan.steps()
        .iter()
        .filter_map(|step| match &step.op {
            ExecOp::Filter { predicate } => Some(predicate.predicate()),
            _ => None,
        })
        .collect()
}

/// `lookups` unique edge lookups, no other index read or scan, and
/// `residual` as the only per-row filter.
fn assert_key_driven(
    plan: &ExecutablePlan,
    context: &PlannerContext,
    lookups: usize,
    residual: &Predicate,
) {
    let accesses = crate::diagnostics::analyze(plan, context)
        .statistics
        .edge_accesses;
    assert_eq!(accesses.range_index_scans, 0, "{:#?}", plan.steps());
    assert_eq!(accesses.label_scans, 0, "{:#?}", plan.steps());
    assert_eq!(accesses.all_scans, 0, "{:#?}", plan.steps());
    assert_eq!(
        accesses.equality_index_lookups,
        lookups,
        "{:#?}",
        plan.steps()
    );
    assert_eq!(filter_predicates(plan), [residual], "{:#?}", plan.steps());
}

#[test]
fn unique_edge_key_drives_reads_counts_and_updates() {
    for context in contexts(true) {
        for key in [
            Predicate::eq("event_id", "evt-1"),
            Predicate::eq_param("event_id", "id"),
        ] {
            let read = executable_traversal(
                g().e_with_label_where(LABEL, keyed(key.clone()))
                    .values(vec!["event_id"]),
                context.clone(),
            );
            assert_key_driven(&read, &context, 1, &guard());

            let update = crate::planning::plan_write_batch(
                &write_batch()
                    .var_as(
                        "paid",
                        g().e_with_label_where(LABEL, keyed(key.clone()))
                            .set_property("settled", true),
                    )
                    .returning(["paid"]),
                &context,
            )
            .unwrap();
            assert_key_driven(&update, &context, 1, &guard());
        }
        // A literal key reads its verified owner directly.
        let read = executable_traversal(
            g().e_with_label_where(LABEL, Predicate::eq("event_id", "evt-1"))
                .values(vec!["event_id"]),
            context.clone(),
        );
        assert!(
            read.steps().iter().any(|step| matches!(
                &step.op,
                ExecOp::Access { plan } if matches!(
                    plan.as_ref(),
                    ExecAccessPlan::Edge(ExecEdgeAccessPlan::Unique { lookup, .. })
                        if lookup.key.property.as_ref() == "event_id"
                )
            )),
            "{:#?}",
            read.steps()
        );
        assert!(filter_predicates(&read).is_empty(), "{:#?}", read.steps());

        let count = executable_traversal(
            g().e_with_label_where(LABEL, keyed(Predicate::eq("event_id", "evt-1")))
                .count(),
            context.clone(),
        );
        let counted = count.steps().iter().find_map(|step| match &step.op {
            ExecOp::Count { plan } => Some(plan.as_ref()),
            _ => None,
        });
        assert!(
            matches!(
                counted,
                Some(ExecCountPlan::Stream(crate::exec::ExecCountStreamPlan {
                    cursor: crate::exec::ExecCountCursorPlan::Filter { input, predicate },
                    ..
                })) if matches!(input.as_ref(), crate::exec::ExecCountCursorPlan::EdgeUnique { .. })
                    && predicate.predicate() == &guard()
            ),
            "{:#?}",
            count.steps()
        );
        let bare = executable_traversal(
            g().e_with_label_where(LABEL, Predicate::eq("event_id", "evt-1"))
                .count(),
            context.clone(),
        );
        assert!(
            bare.steps().iter().any(|step| matches!(
                &step.op,
                ExecOp::Count { plan } if matches!(plan.as_ref(), ExecCountPlan::EdgeUnique(_))
            )),
            "{:#?}",
            bare.steps()
        );
    }
}

#[test]
fn unique_edge_key_lists_read_one_verified_owner_batch() {
    for context in contexts(true) {
        for (key, lookups) in [
            (Predicate::is_in("event_id", event_ids(2)), 2),
            (Predicate::is_in("event_id", event_ids(65)), 65),
            (
                Predicate::is_in_param("event_id", "ids"),
                if context.late_bound_params.is_empty() {
                    5
                } else {
                    64
                },
            ),
            (
                Predicate::or(vec![
                    Predicate::eq("event_id", "evt-1"),
                    Predicate::eq("receipt", "r-1"),
                ]),
                2,
            ),
        ] {
            let plan = executable_traversal(
                g().e_with_label_where(LABEL, keyed(key.clone()))
                    .values(vec!["event_id"]),
                context.clone(),
            );
            assert_key_driven(&plan, &context, lookups, &guard());
        }
        // A literal list without a residual is one owner multi-get and one
        // verification multi-get of every owner.
        let plan = executable_traversal(
            g().e_with_label_where(LABEL, Predicate::is_in("event_id", event_ids(8)))
                .values(vec!["event_id"]),
            context.clone(),
        );
        assert_eq!(plan.metrics().selected_cost.multi_get_calls, 1);
        assert_eq!(plan.metrics().selected_cost.authoritative_graph_reads, 8);
        let count = executable_traversal(
            g().e_with_label_where(LABEL, Predicate::is_in("event_id", event_ids(100)))
                .count(),
            context.clone(),
        );
        let batches = count
            .steps()
            .iter()
            .filter_map(|step| match &step.op {
                ExecOp::Count { plan } => Some(plan.as_ref()),
                _ => None,
            })
            .filter_map(|plan| match plan {
                ExecCountPlan::Stream(crate::exec::ExecCountStreamPlan {
                    cursor: crate::exec::ExecCountCursorPlan::EdgeUniqueBatch { values, .. },
                    ..
                }) => Some(values.len()),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(batches, [100], "{:#?}", count.steps());
    }
}

#[test]
fn null_mixed_and_non_unique_edge_values_are_no_keys() {
    for key in [
        // Null matches every edge missing the property.
        Predicate::eq("event_id", PropertyValue::Null),
        Predicate::is_in(
            "event_id",
            PropertyValue::Array(vec![PropertyValue::from("evt-1"), PropertyValue::Null]),
        ),
        // A branch that is no key may match any number of edges.
        Predicate::or(vec![
            Predicate::eq("event_id", "evt-1"),
            Predicate::eq("currency", "eur"),
        ]),
    ] {
        let plan = executable_traversal(
            g().e_with_label_where(LABEL, keyed(key.clone()))
                .values(vec!["event_id"]),
            contexts(true).remove(0),
        );
        assert!(
            filter_predicates(&plan)
                .iter()
                .all(|predicate| **predicate != guard()),
            "{key:?}: {:#?}",
            plan.steps()
        );
    }

    // A non-unique edge index is no key and never selects an owner read.
    for context in contexts(false) {
        let plan = executable_traversal(
            g().e_with_label_where(LABEL, keyed(Predicate::eq("event_id", "evt-1")))
                .values(vec!["event_id"]),
            context.clone(),
        );
        assert!(
            !plan.steps().iter().any(|step| matches!(
                &step.op,
                ExecOp::Access { plan } if matches!(
                    plan.as_ref(),
                    ExecAccessPlan::Edge(ExecEdgeAccessPlan::Unique { .. })
                )
            )),
            "{:#?}",
            plan.steps()
        );
        assert_ne!(filter_predicates(&plan), [&guard()], "{:#?}", plan.steps());
    }
}

#[test]
fn a_unique_edge_key_after_another_filter_still_drives() {
    for context in contexts(true) {
        let plan = executable_traversal(
            g().e_with_label_where(LABEL, Predicate::lt("amount", 100_i64))
                .where_(Predicate::eq("event_id", "evt-1"))
                .values(vec!["event_id"]),
            context.clone(),
        );
        assert_key_driven(&plan, &context, 1, &Predicate::lt("amount", 100_i64));
    }
}

#[test]
fn unique_edge_reads_keep_or_drop_their_read_limit_by_bound() {
    let context = contexts(true).remove(0);
    for predicate in [
        Predicate::is_in("event_id", event_ids(70)),
        Predicate::eq("event_id", PropertyValue::Null),
        // An unbound parameter may bind null at run time.
        Predicate::eq_param("event_id", "unbound"),
    ] {
        let plan = executable_traversal(
            g().e_with_label_where(LABEL, predicate.clone())
                .limit(5usize)
                .values(vec!["event_id"]),
            context.clone(),
        );
        assert_eq!(
            first_limited_access_limit(&plan),
            Some(5),
            "{predicate:?}: {:#?}",
            plan.steps()
        );
    }
    // One indexed literal has at most one owner, so its limit is covered.
    let plan = executable_traversal(
        g().e_with_label_where(LABEL, Predicate::eq("event_id", "evt-1"))
            .limit(5usize)
            .values(vec!["event_id"]),
        context,
    );
    assert_eq!(first_limited_access_limit(&plan), None);
}

/// A unique lookup yields each edge at most once whatever its value, so a
/// dedup over it adds no distinct operator; a non-unique list unions
/// bitmaps, which also hold each edge once, so it adds none either.
#[test]
fn dedup_over_unique_edge_lookups_adds_no_distinct() {
    for predicate in [
        Predicate::eq("event_id", "evt-1"),
        Predicate::eq_param("event_id", "id"),
        Predicate::eq("event_id", PropertyValue::Null),
        // A literal set wider than one index union is one unique lookup.
        Predicate::is_in("event_id", event_ids(1_024)),
        Predicate::and(vec![
            Predicate::eq("event_id", "evt-1"),
            Predicate::eq("currency", "usd"),
        ]),
    ] {
        let plan = executable_traversal(
            g().e_with_label_where(LABEL, predicate.clone()).dedup(),
            contexts(true).remove(0),
        );
        assert!(
            !has_exec_op_family(&plan, ExecOpFamily::Distinct),
            "{predicate:?}: {:#?}",
            plan.steps()
        );
    }
    let non_unique = executable_traversal(
        g().e_with_label_where(LABEL, Predicate::is_in("event_id", event_ids(3)))
            .dedup(),
        contexts(false).remove(0),
    );
    assert!(!has_exec_op_family(&non_unique, ExecOpFamily::Distinct));
}
