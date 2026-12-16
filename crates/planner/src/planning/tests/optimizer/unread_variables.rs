//! An unread `as()`/`store()` and a variable read only as later sources plan
//! exactly like the batch written without them, so a downstream limit or
//! count reaches the source instead of a fully materialized stream.

use crate::planning::tests::support::*;

fn indexes() -> IndexCatalogSnapshot {
    IndexCatalogSnapshot::default()
        .with_node_eq(ScopedPropertyKey::try_new("User", "tenant").unwrap())
        .with_node_range(
            ScopedPropertyDirectionKey::try_new("User", "created_at", RangeIndexDirection::Asc)
                .unwrap(),
        )
}

fn plan(batch: &ReadBatch) -> ExecutablePlan {
    crate::planning::plan_read_batch(batch, &ctx(indexes())).unwrap()
}

fn assert_same_plan(written: &ReadBatch, streaming: &ReadBatch) {
    let (written, streaming) = (plan(written), plan(streaming));
    assert_eq!(
        format!("{:#?}", written.steps()),
        format!("{:#?}", streaming.steps())
    );
    // The trace numbers the planned entries, so it matches too.
    assert_eq!(written.trace(), streaming.trace());
}

fn variable_steps(plan: &ExecutablePlan) -> usize {
    plan.steps()
        .iter()
        .filter(|step| matches!(step.op, ExecOp::Variable { .. }))
        .count()
}

fn users() -> Traversal {
    g().n_with_label("User")
}

#[test]
fn unread_captures_plan_like_the_traversal_without_them() {
    let active = || Predicate::eq("status", "active");
    for (written, streaming) in [
        (
            users().as_("u").out(Some("FOLLOWS")).limit(10_usize).id(),
            users().out(Some("FOLLOWS")).limit(10_usize).id(),
        ),
        (
            users().where_(active()).store("seen").limit(10_usize).id(),
            users().where_(active()).limit(10_usize).id(),
        ),
        (users().as_("u").count(), users().count()),
    ] {
        let written = read_batch().var_as("r", written).returning(["r"]);
        assert_eq!(variable_steps(&plan(&written)), 0, "{written:#?}");
        assert_same_plan(
            &written,
            &read_batch().var_as("r", streaming).returning(["r"]),
        );
    }
}

#[test]
fn read_captures_keep_their_variable_step() {
    for batch in [
        read_batch()
            .var_as("r", users().as_("u").limit(10_usize).select("u").id())
            .returning(["r"]),
        read_batch()
            .var_as("r", users().as_("u").limit(10_usize).id())
            .var_as("s", g().n(NodeRef::var("u")).count())
            .returning(["r", "s"]),
    ] {
        assert!(variable_steps(&plan(&batch)) >= 1, "{batch:#?}");
    }
}

#[test]
fn variables_read_only_as_sources_plan_like_their_inlined_batch() {
    assert_same_plan(
        &read_batch()
            .var_as("users", users())
            .var_as("total", g().n(NodeRef::var("users")).count())
            .var_as("page", g().n(NodeRef::var("users")).limit(10_usize).id())
            .returning(["total", "page"]),
        &read_batch()
            .var_as("total", users().count())
            .var_as("page", users().limit(10_usize).id())
            .returning(["total", "page"]),
    );
    // The tenant set is read from its index by the consumer itself.
    let tenant = || g().n_with_label_where("User", Predicate::eq("tenant", "a"));
    let written = read_batch()
        .var_as("tenant", tenant())
        .var_as(
            "r",
            g().n(NodeRef::var("tenant"))
                .order_by("created_at", Order::Desc)
                .limit(10_usize)
                .id(),
        )
        .returning(["r"]);
    assert_same_plan(
        &written,
        &read_batch()
            .var_as(
                "r",
                tenant()
                    .order_by("created_at", Order::Desc)
                    .limit(10_usize)
                    .id(),
            )
            .returning(["r"]),
    );
}

#[test]
fn variables_with_other_readers_stay_materialized() {
    let batch = read_batch()
        .var_as("users", users())
        .var_as("r", g().n(NodeRef::var("users")).limit(10_usize).id())
        .var_as("s", g().n_with_label("Admin").within("users").count())
        .returning(["r", "s"]);
    assert!(
        plan(&batch).steps().iter().any(|step| matches!(
            &step.output,
            BatchOutputPlan::Bind(name) if name.as_ref() == "users"
        )),
        "{batch:#?}"
    );
}
