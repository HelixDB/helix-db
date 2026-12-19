//! A filter written after `dedup()`, `orderBy()` or `bind()` runs before
//! them, so a property index serves it instead of a label scan (the `bind()`
//! shapes, which only a count can follow, are in `index_served_sources`), while a
//! filter after a step it cannot cross (a live `as`/`store` capture, a
//! window, an expansion) keeps reading the whole label.

use crate::planning::tests::support::*;

fn indexes() -> IndexCatalogSnapshot {
    let mut indexes = IndexCatalogSnapshot::default()
        .with_node_eq(ScopedPropertyKey::try_new("User", "tenant").unwrap())
        .with_node_range(
            ScopedPropertyDirectionKey::try_new("User", "seq", RangeIndexDirection::Asc).unwrap(),
        );
    indexes.node_eq.insert(
        ScopedPropertyKey::try_new("User", "email").unwrap(),
        NodeEqualityIndexMeta::try_new("user-email")
            .unwrap()
            .with_uniqueness(IndexUniqueness::Unique),
    );
    indexes
}

fn label_scans(traversal: Traversal<helix_ast::traversal::Terminal, ReadOnly>) -> usize {
    let context = ctx(indexes());
    let plan = executable_traversal(traversal, context.clone());
    crate::diagnostics::analyze(&plan, &context)
        .statistics
        .node_accesses
        .label_scans
}

/// The audited shapes: each reads only the matching index entries.
#[test]
fn filters_after_dedup_order_and_bind_read_the_index() {
    let tenant = || Predicate::eq_param("tenant", "t");
    let users = || g().n_with_label("User");
    for shape in [
        users()
            .order_by("seq", Order::Desc)
            .where_(tenant())
            .limit(10_usize)
            .values(vec!["uid"]),
        users().dedup().where_(tenant()).values(vec!["uid"]),
        users()
            .dedup()
            .where_(Predicate::eq("email", "a@b"))
            .values(vec!["uid"]),
        // Two filters around a reorder both reach the source.
        users()
            .where_(Predicate::eq("email", "a@b"))
            .order_by("seq", Order::Asc)
            .where_(tenant())
            .values(vec!["uid"]),
    ] {
        let context = ctx(indexes());
        let plan = executable_traversal(shape.clone(), context.clone());
        let statistics = crate::diagnostics::analyze(&plan, &context).statistics;
        assert_eq!(
            statistics.node_accesses.label_scans, 0,
            "{shape:?}: {plan:#?}"
        );
        assert_eq!(
            statistics.node_accesses.all_scans, 0,
            "{shape:?}: {plan:#?}"
        );
        assert!(
            statistics.node_accesses.equality_index_lookups
                + statistics.node_accesses.point_lookups
                + statistics.node_accesses.range_index_scans
                >= 1,
            "{shape:?}: {plan:#?}"
        );
    }
}

/// Moving a filter across these steps would change what they see, so the
/// label is still scanned: an `as`/`store` captures every row before the
/// filter (and the capture is read later), a window keeps rows by position,
/// and an expansion changes the element the filter reads.
#[test]
fn filters_never_cross_captures_windows_or_expansions() {
    let tenant = || Predicate::eq("tenant", "a");
    let users = || g().n_with_label("User");
    for shape in [
        users().as_("all").where_(tenant()).select("all").count(),
        users().store("all").where_(tenant()).select("all").count(),
        users().limit(5_usize).where_(tenant()).id(),
        users().skip(5_usize).where_(tenant()).id(),
        users().dedup().limit(5_usize).where_(tenant()).id(),
    ] {
        assert!(label_scans(shape.clone()) >= 1, "{shape:?}");
    }
    let plan = executable_traversal(
        users().out(Some("FOLLOWS")).where_(tenant()).id(),
        ctx(indexes()),
    );
    assert_eq!(
        crate::diagnostics::analyze(&plan, &ctx(indexes()))
            .statistics
            .node_accesses
            .label_scans,
        1,
        "{plan:#?}"
    );
}
