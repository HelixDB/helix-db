//! A descending order over an ascending range index reads the index in
//! reverse even when `dedup()` sits before or after the order, and a
//! following literal limit caps the index read. (`bind()` can only be
//! followed by a count or a binding projection, so it never reaches an
//! order; the order rule's handling of it is unit-tested.)
//!
//! Range, label and equality sources hold each element once, so the dedup
//! over them is dropped and the order sees the source directly. Steps that
//! change rows or their order before the order (a limit, an expansion, a
//! capture) still keep the explicit sort.

use crate::planning::tests::support::*;

fn indexes() -> IndexCatalogSnapshot {
    IndexCatalogSnapshot::default()
        .with_node_eq(ScopedPropertyKey::try_new("Message", "tenant").unwrap())
        .with_node_range(
            ScopedPropertyDirectionKey::try_new("Message", "createdAt", RangeIndexDirection::Asc)
                .unwrap(),
        )
        .with_edge_range(
            ScopedPropertyDirectionKey::try_new("SENT", "at", RangeIndexDirection::Asc).unwrap(),
        )
}

fn messages() -> Traversal<helix_ast::traversal::OnNodes, ReadOnly> {
    g().n_with_label_where("Message", Predicate::gte("createdAt", 0))
}

fn reverse_scans(plan: &ExecutablePlan, context: &PlannerContext) -> (usize, usize) {
    let statistics = crate::diagnostics::analyze(plan, context).statistics;
    (
        statistics.node_accesses.reverse_range_index_scans,
        statistics.edge_accesses.reverse_range_index_scans,
    )
}

fn assert_static_read_limit(plan: &ExecutablePlan, limit: usize) {
    let access = first_exec_access(plan);
    assert!(
        matches!(access, ExecAccessPlan::Limited(limited)
            if matches!(limited.limit(), crate::exec::ExecAccessLimit::Static(count) if count.get() == limit)),
        "{access:#?}"
    );
}

#[test]
fn descending_order_around_dedup_reads_the_range_index_in_reverse() {
    let context = ctx(indexes());
    for traversal in [
        messages()
            .dedup()
            .order_by("createdAt", Order::Desc)
            .limit(50),
        messages()
            .dedup()
            .dedup()
            .order_by("createdAt", Order::Desc)
            .limit(50),
        g().n_with_label_where(
            "Message",
            Predicate::and(vec![
                Predicate::eq("tenant", "a"),
                Predicate::gte("createdAt", 0),
            ]),
        )
        .dedup()
        .order_by("createdAt", Order::Desc)
        .limit(50),
        messages()
            .order_by("createdAt", Order::Desc)
            .dedup()
            .limit(50),
    ] {
        // A terminal inlines the stream into its projection, which a
        // separate rewrite explores; both must read the index in reverse.
        for plan in [
            executable_traversal(traversal.clone(), context.clone()),
            executable_traversal(traversal.clone().id(), context.clone()),
            executable_traversal(traversal.values(vec!["createdAt"]), context.clone()),
        ] {
            assert_eq!(reverse_scans(&plan, &context), (1, 0), "{plan:#?}");
            assert_no_exec_op_family(&plan, ExecOpFamily::Order);
            assert_no_exec_op_family(&plan, ExecOpFamily::Distinct);
            assert_no_exec_op_family(&plan, ExecOpFamily::Limit);
            assert_static_read_limit(&plan, 50);
        }
    }
}

#[test]
fn descending_edge_order_after_dedup_reads_the_range_index_in_reverse() {
    let context = ctx(indexes());
    let traversal = g()
        .e_with_label_where("SENT", Predicate::gte("at", 0))
        .dedup()
        .order_by("at", Order::Desc)
        .limit(10);
    for plan in [
        executable_traversal(traversal.clone(), context.clone()),
        executable_traversal(traversal.id(), context.clone()),
    ] {
        assert_eq!(reverse_scans(&plan, &context), (0, 1), "{plan:#?}");
        assert_no_exec_op_family(&plan, ExecOpFamily::Order);
        assert_no_exec_op_family(&plan, ExecOpFamily::Distinct);
        assert_static_read_limit(&plan, 10);
    }
}

#[test]
fn ascending_order_after_dedup_reads_forward_without_a_sort() {
    let context = ctx(indexes());
    let plan = executable_traversal(
        messages()
            .dedup()
            .order_by("createdAt", Order::Asc)
            .limit(5),
        context.clone(),
    );
    assert_eq!(reverse_scans(&plan, &context), (0, 0), "{plan:#?}");
    assert_no_exec_op_family(&plan, ExecOpFamily::Order);
    assert_static_read_limit(&plan, 5);
}

#[test]
fn a_lone_dedup_over_a_duplicate_free_source_is_dropped() {
    let context = ctx(indexes());
    for traversal in [
        g().n_with_label("Message").dedup(),
        g().n(NodeRef::all()).dedup(),
        messages().dedup(),
        g().n_with_label_where("Message", Predicate::eq("tenant", "a"))
            .dedup(),
    ] {
        for plan in [
            executable_traversal(traversal.clone(), context.clone()),
            executable_traversal(traversal.id(), context.clone()),
        ] {
            assert_no_exec_op_family(&plan, ExecOpFamily::Distinct);
        }
    }
}

#[test]
fn steps_that_change_rows_before_the_order_keep_the_sort() {
    let context = ctx(indexes());
    for traversal in [
        messages()
            .limit(100)
            .dedup()
            .order_by("createdAt", Order::Desc)
            .limit(5),
        // A capture read later holds the stream in access order.
        messages()
            .as_("all")
            .order_by("createdAt", Order::Desc)
            .limit(5)
            .within("all"),
        messages()
            .out(Some("REPLY"))
            .dedup()
            .order_by("createdAt", Order::Desc)
            .limit(5),
    ] {
        for plan in [
            executable_traversal(traversal.clone(), context.clone()),
            executable_traversal(traversal.id(), context.clone()),
        ] {
            assert!(has_exec_op_family(&plan, ExecOpFamily::Order), "{plan:#?}");
        }
    }
}

#[test]
fn a_dedup_over_a_variable_source_stays() {
    let context = ctx(indexes());
    let batch = read_batch()
        .var_as("ids", messages())
        .var_as(
            "result",
            g().n(NodeRef::var("ids"))
                .dedup()
                .order_by("createdAt", Order::Desc)
                .limit(5),
        )
        // Returned, so `ids` stays a variable instead of being inlined.
        .returning(["result", "ids"]);
    let plan = crate::planning::plan_read_batch(&batch, &context).unwrap();
    assert!(
        has_exec_op_family(&plan, ExecOpFamily::Distinct),
        "{plan:#?}"
    );
    assert!(has_exec_op_family(&plan, ExecOpFamily::Order), "{plan:#?}");
}
