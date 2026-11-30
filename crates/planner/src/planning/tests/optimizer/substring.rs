//! Planning of substring filters: a leading filter or grep step over a label
//! scan or an unordered index set whose residual has a conjunct a substring
//! index serves reads that scope through one `Substring` access, which
//! carries the whole residual. Everything else plans as before.

use helix_ast::grep::GrepPattern;

use crate::planning::tests::support::*;

fn substring(property: &str) -> crate::catalog::SubstringIndexKey {
    crate::catalog::SubstringIndexKey::property(
        crate::catalog::ElementKind::Node,
        "Resource",
        property,
    )
    .unwrap()
}

fn indexes() -> IndexCatalogSnapshot {
    IndexCatalogSnapshot::default()
        .with_substring(substring("payload"))
        .with_substring(
            crate::catalog::SubstringIndexKey::property(
                crate::catalog::ElementKind::Edge,
                "CALLS",
                "note",
            )
            .unwrap(),
        )
        .with_node_eq(ScopedPropertyKey::try_new("Resource", "tenant").unwrap())
        .with_node_eq(ScopedPropertyKey::try_new("Resource", "app").unwrap())
}

fn unlimited(access: &ExecAccessPlan) -> &ExecAccessPlan {
    match access {
        ExecAccessPlan::Limited(limited) => unlimited(limited.source()),
        access => access,
    }
}

fn substring_accesses(plan: &ExecutablePlan) -> Vec<&ExecAccessPlan> {
    plan.steps()
        .iter()
        .filter_map(|step| match &step.op {
            ExecOp::Access { plan } => Some(unlimited(plan)),
            _ => None,
        })
        .filter(|access| {
            matches!(
                access,
                ExecAccessPlan::Node(ExecNodeAccessPlan::Substring { .. })
                    | ExecAccessPlan::Edge(ExecEdgeAccessPlan::Substring { .. })
            )
        })
        .collect()
}

fn contains() -> Predicate {
    Predicate::contains("payload", "timeout")
}

#[test]
fn a_label_scan_filter_reads_its_label_through_one_substring_access() {
    for traversal in [
        g().n_with_label("Resource").where_(contains()),
        g().n_with_label_where("Resource", contains()),
    ] {
        let plan = executable_traversal(traversal, ctx(indexes()));
        let [ExecAccessPlan::Node(ExecNodeAccessPlan::Substring {
            scope,
            query,
            residual,
        })] = substring_accesses(&plan)[..]
        else {
            panic!("one substring access: {:?}", plan.steps());
        };
        assert_eq!(
            scope,
            &crate::exec::ExecNodeSubstringScope::Label(NonEmptyString::new("Resource").unwrap())
        );
        assert_eq!(query.leaves().count(), 1);
        assert_eq!(residual.predicate(), &contains());
        assert!(
            !plan
                .steps()
                .iter()
                .any(|step| matches!(step.op, ExecOp::Filter { .. })),
            "the access verifies its rows itself"
        );
    }
}

#[test]
fn prefilters_narrow_the_scope_and_every_conjunct_stays_in_the_residual() {
    let predicate = Predicate::and(vec![
        Predicate::eq("tenant", "t0"),
        Predicate::eq("app", "a1"),
        contains(),
        Predicate::gte("status", 500),
    ]);
    let plan = executable_traversal(
        g().n_with_label("Resource").where_(predicate),
        ctx(indexes()),
    );
    let [ExecAccessPlan::Node(ExecNodeAccessPlan::Substring {
        scope: crate::exec::ExecNodeSubstringScope::Set(set),
        residual,
        ..
    })] = substring_accesses(&plan)[..]
    else {
        panic!("one substring access over an index set: {:?}", plan.steps());
    };
    assert!(
        matches!(set, crate::exec::ExecNodeSecondarySetPlan::Intersect { .. }),
        "{set:?}"
    );
    // The equalities the scope decides are dropped; the rest is verified.
    let Predicate::And { predicates } = residual.predicate() else {
        panic!("a conjunction: {residual:?}");
    };
    assert_eq!(predicates, &vec![contains(), Predicate::gte("status", 500)]);
}

#[test]
fn grep_steps_keep_their_step_behind_a_substring_access() {
    let plan = executable_traversal(
        g().n_with_label("Resource")
            .grep("Resource", "payload", GrepPattern::regex(r"ERR-\d{4}")),
        ctx(indexes()),
    );
    let [ExecAccessPlan::Node(ExecNodeAccessPlan::Substring { residual, .. })] =
        substring_accesses(&plan)[..]
    else {
        panic!("one substring access: {:?}", plan.steps());
    };
    assert_eq!(
        residual.predicate(),
        &Predicate::matches("payload", GrepPattern::regex(r"ERR-\d{4}"))
    );
    assert!(plan
        .steps()
        .iter()
        .any(|step| matches!(step.op, ExecOp::Grep { .. })));

    // A grep of another label keeps nothing of this scope, so it reads it.
    let other = executable_traversal(
        g().n_with_label("Resource")
            .grep("Other", "payload", GrepPattern::regex(r"ERR-\d{4}")),
        ctx(indexes()),
    );
    assert!(substring_accesses(&other).is_empty());
}

#[test]
fn edge_filters_read_through_substring_accesses() {
    let plan = executable_traversal(
        g().e_with_label("CALLS").where_(Predicate::matches(
            "note",
            GrepPattern::literal("refused").case_insensitive(),
        )),
        ctx(indexes()),
    );
    assert!(matches!(
        substring_accesses(&plan)[..],
        [ExecAccessPlan::Edge(ExecEdgeAccessPlan::Substring {
            scope: crate::exec::ExecEdgeSubstringScope::Label(_),
            ..
        })]
    ));
}

#[test]
fn without_an_indexable_conjunct_or_index_nothing_changes() {
    for (traversal, indexes) in [
        (
            g().n_with_label("Resource").where_(contains()),
            IndexCatalogSnapshot::default(),
        ),
        (
            g().n_with_label("Resource")
                .where_(Predicate::contains("payload", "ab")),
            indexes(),
        ),
        (
            g().n_with_label("Resource")
                .where_(Predicate::not(contains())),
            indexes(),
        ),
        (g().n_with_label("Other").where_(contains()), indexes()),
        // Point reads are no scope a substring filter narrows.
        (g().n(NodeRef::ids([1, 2])).where_(contains()), indexes()),
    ] {
        let plan = executable_traversal(traversal, ctx(indexes));
        assert!(substring_accesses(&plan).is_empty(), "{:?}", plan.steps());
    }
}

#[test]
fn every_terminal_over_a_substring_filter_plans() {
    let source = || g().n_with_label("Resource").where_(contains());
    for plan in [
        executable_traversal(source().limit(5), ctx(indexes())),
        executable_traversal(source().range(3, 9), ctx(indexes())),
        executable_traversal(source().values(vec!["payload"]), ctx(indexes())),
        executable_traversal(source().exists(), ctx(indexes())),
        executable_traversal(source().order_by("payload", Order::Asc), ctx(indexes())),
    ] {
        assert_eq!(substring_accesses(&plan).len(), 1, "{:?}", plan.steps());
    }
    // Counts read the scope with the residual: count cursors have no
    // substring leaf yet.
    let count = executable_traversal(source().count(), ctx(indexes()));
    assert!(substring_accesses(&count).is_empty());
}
