//! Large write batches plan under per-root optimizer limits.
//!
//! A batch of lookup-guarded upserts once failed with an internal root-count
//! mismatch: seeding stopped adding roots once the memo passed the
//! request-wide `memo_groups` budget, so the batch size, not any one query,
//! decided whether it planned (#1361). Memo and rule-fire limits are now
//! per-root allowances pooled across the request, up to request ceilings
//! that bound what any one request may hold.

use crate::planning::tests::support::*;

fn unique_key_indexes() -> IndexCatalogSnapshot {
    let mut indexes = IndexCatalogSnapshot::default();
    indexes.node_eq.insert(
        ScopedPropertyKey::try_new("Doc", "key").unwrap(),
        NodeEqualityIndexMeta::try_new("doc-key")
            .unwrap()
            .with_uniqueness(IndexUniqueness::Unique),
    );
    indexes
}

fn entry(name: Option<String>, condition: Option<BatchCondition>, root: AstNode) -> BatchEntry {
    BatchEntry::Query(Box::new(NamedQuery {
        name,
        root,
        condition,
    }))
}

/// `steps` upserts: a unique-key lookup, an `add_n` when it found nothing,
/// and a `set_property`/`remove_property` chain when it found the node.
fn upserts(steps: usize) -> helix_ast::batch::WriteBatch {
    let entries = (0..steps)
        .flat_map(|step| {
            let found = format!("found{step}");
            let key = format!("key-{step}");
            [
                entry(
                    Some(found.clone()),
                    None,
                    g().n_with_label_where("Doc", Predicate::eq("key", key.as_str()))
                        .into_ast(),
                ),
                entry(
                    None,
                    Some(BatchCondition::VarEmpty(found.clone())),
                    g().add_n(
                        "Doc",
                        vec![
                            ("key", PropertyValue::from(key.as_str())),
                            ("rank", PropertyValue::I64(step as i64)),
                            ("embedding", PropertyValue::F32Array(vec![0.5; 8])),
                        ],
                    )
                    .into_ast(),
                ),
                entry(
                    None,
                    Some(BatchCondition::VarNotEmpty(found.clone())),
                    g().n(NodeRef::var(found))
                        .set_property("rank", PropertyValue::I64(step as i64))
                        .remove_property("stale")
                        .into_ast(),
                ),
            ]
        })
        .collect();
    helix_ast::batch::WriteBatch {
        entries,
        returns: Vec::new(),
    }
}

/// Plan `steps` upserts under `context`.
fn plan_upserts(
    steps: usize,
    context: &PlannerContext,
) -> Result<crate::planning::PlanningOutput, PlannerError> {
    crate::planning::plan_write_batch_with_diagnostics(&upserts(steps), context)
}

fn assert_every_lookup_uses_the_unique_key(
    output: &crate::planning::PlanningOutput,
    context: &PlannerContext,
    steps: usize,
) {
    let accesses = crate::diagnostics::analyze(output.plan(), context)
        .statistics
        .node_accesses;
    assert_eq!(accesses.equality_index_lookups, steps);
    assert_eq!(accesses.label_scans, 0);
    assert_eq!(accesses.all_scans, 0);
}

#[test]
fn upsert_batch_larger_than_one_roots_default_budget_plans_every_lookup() {
    let context = ctx(unique_key_indexes());
    let limits = crate::context::OptimizerLimits::default();
    // Each step seeds five memo groups.
    let steps = 2_500;

    let output = plan_upserts(steps, &context).unwrap();

    // The seed alone holds more memo groups than one root may use, which a
    // request-wide budget refused.
    let metrics = output.plan().metrics();
    assert!(
        metrics.memo_groups > limits.memo_groups.get(),
        "{metrics:?}"
    );
    assert!(metrics.rule_fires < limits.rule_fires.get(), "{metrics:?}");
    assert_every_lookup_uses_the_unique_key(&output, &context, steps);
}

#[test]
fn upsert_batch_spending_the_exploration_budget_still_uses_the_unique_key() {
    // Optional exploration has one request-wide budget. Once a batch spends
    // it, the unique key still drives every later lookup.
    let mut context = ctx(unique_key_indexes());
    context.optimizer_limits.exploration_rule_fires =
        crate::properties::PositiveUsize::new(10).unwrap();
    let steps = 200;

    let output = plan_upserts(steps, &context).unwrap();

    assert!(output.plan().metrics().guardrail_hit);
    assert_every_lookup_uses_the_unique_key(&output, &context, steps);
}

#[test]
fn per_root_rule_budget_that_plans_one_upsert_plans_any_number() {
    let with_rule_fires = |fires| {
        let mut context = ctx(unique_key_indexes());
        context.optimizer_limits.rule_fires = crate::properties::PositiveUsize::new(fires).unwrap();
        context
    };
    // The smallest per-root rule budget one upsert step plans under.
    let at_budget = (1..=64)
        .find(|fires| plan_upserts(1, &with_rule_fires(*fires)).is_ok())
        .expect("one upsert step plans within 64 rule fires per root");
    assert!(at_budget > 1);

    // Exactly at that budget, any batch of identical-cost steps plans: each
    // step brings its own allowance.
    let context = with_rule_fires(at_budget);
    for steps in [1, 2, 300] {
        let output = plan_upserts(steps, &context).unwrap();
        assert_every_lookup_uses_the_unique_key(&output, &context, steps);
    }

    // One below it, no batch size plans: a larger batch never borrows
    // allowance it did not bring.
    let context = with_rule_fires(at_budget - 1);
    for steps in [1, 2, 300] {
        assert!(matches!(
            plan_upserts(steps, &context),
            Err(PlannerError::UnsupportedCascadesPlan { .. })
        ));
    }
}

#[test]
fn upsert_batch_past_a_request_ceiling_fails_with_the_split_error() {
    let steps = 50;
    let groups = plan_upserts(steps, &ctx(unique_key_indexes()))
        .unwrap()
        .plan()
        .metrics()
        .memo_groups;
    // Two groups per root pool more than the batch needs, so only the
    // ceiling, which never binds below one root's allowance, can stop it.
    let with_ceiling = |ceiling| {
        let mut context = ctx(unique_key_indexes());
        context.optimizer_limits.memo_groups = crate::properties::PositiveUsize::new(2).unwrap();
        context.optimizer_limits.request_memo_groups =
            crate::properties::PositiveUsize::new(ceiling).unwrap();
        context
    };
    assert!(2 * 3 * steps > groups);

    // A ceiling the batch's memo just fits still plans every lookup.
    let context = with_ceiling(groups);
    let output = plan_upserts(steps, &context).unwrap();
    assert_every_lookup_uses_the_unique_key(&output, &context, steps);

    // One group less refuses the whole batch with the error that tells the
    // caller to split it, never a plan for fewer entries.
    assert_eq!(
        plan_upserts(steps, &with_ceiling(groups - 1)).err(),
        Some(PlannerError::PlanningLimitExceeded {
            limit: crate::context::HardLimit::MemoGroups,
            ceiling: groups - 1,
        })
    );
    // Splitting it plans each half.
    let context = with_ceiling(groups - 1);
    let output = plan_upserts(steps / 2, &context).unwrap();
    assert_every_lookup_uses_the_unique_key(&output, &context, steps / 2);
}

/// A ceiling never caps a request below one root's allowance, so a batch
/// that fits one root's limits plans under any ceiling.
#[test]
fn a_batch_within_one_roots_allowance_ignores_lower_ceilings() {
    let mut context = ctx(unique_key_indexes());
    let one = crate::properties::PositiveUsize::new(1).unwrap();
    context.optimizer_limits.request_memo_groups = one;
    context.optimizer_limits.request_memo_expressions = one;
    context.optimizer_limits.request_rule_fires = one;

    let output = plan_upserts(1, &context).unwrap();
    assert_every_lookup_uses_the_unique_key(&output, &context, 1);
}
