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
        .with_edge_eq(ScopedPropertyKey::try_new("CALLS", "kind").unwrap())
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
fn a_filter_no_index_serves_joins_the_grep_step_behind_it() {
    let regex = || GrepPattern::regex(r"ERR-\d{4}");
    let matches = || Predicate::matches("payload", regex());
    let status = || Predicate::gte("status", 500);
    let plan = executable_traversal(
        g().n_with_label("Resource")
            .where_(status())
            .grep("Resource", "payload", regex()),
        ctx(indexes()),
    );
    let [ExecAccessPlan::Node(ExecNodeAccessPlan::Substring {
        scope: crate::exec::ExecNodeSubstringScope::Label(_),
        residual,
        ..
    })] = substring_accesses(&plan)[..]
    else {
        panic!("one substring access: {:?}", plan.steps());
    };
    // The filter's conjuncts first, then the step's pattern.
    assert_eq!(
        residual.predicate(),
        &Predicate::and(vec![status(), matches()])
    );
    assert!(plan
        .steps()
        .iter()
        .any(|step| matches!(step.op, ExecOp::Grep { .. })));
    assert!(!plan
        .steps()
        .iter()
        .any(|step| matches!(step.op, ExecOp::Filter { .. })));

    // An equality index narrows the scope; its residual joins the step.
    let plan = executable_traversal(
        g().n_with_label("Resource")
            .where_(Predicate::and(vec![
                Predicate::eq("tenant", "t0"),
                status(),
            ]))
            .grep("Resource", "payload", regex()),
        ctx(indexes()),
    );
    let [ExecAccessPlan::Node(ExecNodeAccessPlan::Substring {
        scope: crate::exec::ExecNodeSubstringScope::Set(_),
        residual,
        ..
    })] = substring_accesses(&plan)[..]
    else {
        panic!("one substring access over an index set: {:?}", plan.steps());
    };
    assert_eq!(
        residual.predicate(),
        &Predicate::and(vec![status(), matches()])
    );

    // The count counts the step over the same substring rows.
    let plan = executable_traversal(
        g().n_with_label("Resource")
            .where_(status())
            .grep("Resource", "payload", regex())
            .count(),
        ctx(indexes()),
    );
    let crate::exec::ExecCountCursorPlan::Grep { input, .. } = count_cursor(&plan) else {
        panic!("a grep count: {:?}", plan.steps());
    };
    assert!(matches!(
        input.as_ref(),
        crate::exec::ExecCountCursorPlan::NodeSubstring { .. }
    ));

    // A grep of another label, a filter that can fail on a row's value, or
    // a step that is not right behind the filter leaves the plan alone.
    for traversal in [
        g().n_with_label("Resource")
            .where_(status())
            .grep("Other", "payload", regex()),
        g().n_with_label("Resource")
            .where_(Predicate::compare(
                helix_ast::expr::Expr::prop("status").add(helix_ast::expr::Expr::val(1)),
                helix_ast::expr::CompareOp::Gt,
                helix_ast::expr::Expr::val(0),
            ))
            .grep("Resource", "payload", regex()),
        g().n_with_label("Resource")
            .where_(status())
            .limit(10)
            .grep("Resource", "payload", regex()),
    ] {
        let plan = executable_traversal(traversal, ctx(indexes()));
        assert!(substring_accesses(&plan).is_empty(), "{:?}", plan.steps());
    }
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
}

/// The count cursor of a plan's one count step.
fn count_cursor(plan: &ExecutablePlan) -> &crate::exec::ExecCountCursorPlan {
    let [crate::exec::ExecCountPlan::Stream(stream)] = plan
        .steps()
        .iter()
        .filter_map(|step| match &step.op {
            ExecOp::Count { plan } => Some(plan.as_ref()),
            _ => None,
        })
        .collect::<Vec<_>>()[..]
    else {
        panic!("one streamed count: {:?}", plan.steps());
    };
    &stream.cursor
}

#[test]
fn counts_read_the_substring_rows_the_row_path_reads() {
    use crate::exec::ExecCountCursorPlan as C;
    let resources = || g().n_with_label("Resource");
    let regex = || GrepPattern::regex(r"ERR-\d{4}");
    let filters = [
        (resources().where_(contains()).count(), contains()),
        (
            resources()
                .where_(Predicate::matches("payload", regex()))
                .count(),
            Predicate::matches("payload", regex()),
        ),
        (
            resources()
                .where_(Predicate::matches(
                    "payload",
                    GrepPattern::literal_param("needle"),
                ))
                .count(),
            Predicate::matches("payload", GrepPattern::literal_param("needle")),
        ),
    ];
    for (traversal, predicate) in filters {
        let plan = executable_traversal(traversal, ctx(indexes()));
        let C::NodeSubstring {
            scope: crate::exec::ExecNodeSubstringScope::Label(label),
            residual,
            ..
        } = count_cursor(&plan)
        else {
            panic!("a substring count: {:?}", plan.steps());
        };
        assert_eq!(label.as_ref(), "Resource");
        assert_eq!(residual.predicate(), &predicate);
    }

    // A grep step keeps its step over the substring rows.
    let plan = executable_traversal(
        resources().grep("Resource", "payload", regex()).count(),
        ctx(indexes()),
    );
    let C::Grep { input, .. } = count_cursor(&plan) else {
        panic!("a grep count: {:?}", plan.steps());
    };
    assert!(
        matches!(input.as_ref(), C::NodeSubstring { .. }),
        "{input:?}"
    );

    // A prefiltered scope is an index set; a window counts within it.
    let plan = executable_traversal(
        resources()
            .where_(Predicate::and(vec![
                Predicate::eq("tenant", "t0"),
                contains(),
            ]))
            .limit(5)
            .count(),
        ctx(indexes()),
    );
    assert!(matches!(
        count_cursor(&plan),
        C::NodeSubstring {
            scope: crate::exec::ExecNodeSubstringScope::Set(_),
            ..
        }
    ));

    let plan = executable_traversal(
        g().e_with_label("CALLS")
            .where_(Predicate::contains("note", "timeout"))
            .count(),
        ctx(indexes()),
    );
    assert!(matches!(
        count_cursor(&plan),
        C::EdgeSubstring {
            scope: crate::exec::ExecEdgeSubstringScope::Label(_),
            ..
        }
    ));
    // An edge equality narrows the scope to its index set.
    let plan = executable_traversal(
        g().e_with_label("CALLS")
            .where_(Predicate::and(vec![
                Predicate::eq("kind", "k1"),
                Predicate::contains("note", "timeout"),
            ]))
            .count(),
        ctx(indexes()),
    );
    assert!(
        matches!(
            count_cursor(&plan),
            C::EdgeSubstring {
                scope: crate::exec::ExecEdgeSubstringScope::Set(_),
                ..
            }
        ),
        "{:?}",
        plan.steps()
    );
    // An edge filter no index serves joins the grep step behind it.
    let plan = executable_traversal(
        g().e_with_label("CALLS")
            .where_(Predicate::has_key("note"))
            .grep("CALLS", "note", regex())
            .count(),
        ctx(indexes()),
    );
    let C::Grep { input, .. } = count_cursor(&plan) else {
        panic!("a grep count: {:?}", plan.steps());
    };
    let C::EdgeSubstring { residual, .. } = input.as_ref() else {
        panic!("an edge substring count: {input:?}");
    };
    assert_eq!(
        residual.predicate(),
        &Predicate::and(vec![
            Predicate::has_key("note"),
            Predicate::matches("note", regex()),
        ])
    );

    // Without a substring index the count filters the label as before.
    let plan = executable_traversal(
        resources().where_(contains()).count(),
        ctx(IndexCatalogSnapshot::default()),
    );
    assert!(matches!(count_cursor(&plan), C::Filter { .. }));
}

fn all_strings(element: crate::catalog::ElementKind, label: &str) -> IndexCatalogSnapshot {
    IndexCatalogSnapshot::default()
        .with_substring(
            crate::catalog::SubstringIndexKey::try_new(
                element,
                label,
                crate::catalog::SubstringSource::AllStrings,
            )
            .unwrap(),
        )
        .with_node_eq(ScopedPropertyKey::try_new("Resource", "tenant").unwrap())
        .with_node_eq(ScopedPropertyKey::try_new("Resource", "app").unwrap())
}

#[test]
fn one_needle_across_every_string_property_reads_one_all_strings_leaf() {
    let needle = |property: &str| {
        Predicate::matches(property, GrepPattern::regex("timeout").case_insensitive())
    };
    let predicate = Predicate::and(vec![
        Predicate::eq("tenant", "t0"),
        Predicate::eq("app", "a1"),
        Predicate::or(vec![needle("name"), needle("payload"), needle("owner")]),
        Predicate::or(vec![
            Predicate::contains("name", "refused"),
            Predicate::contains("payload", "refused"),
        ]),
    ]);
    let indexes = all_strings(crate::catalog::ElementKind::Node, "Resource");
    let plan = executable_traversal(g().n_with_label("Resource").where_(predicate), ctx(indexes));
    let [ExecAccessPlan::Node(ExecNodeAccessPlan::Substring {
        scope: crate::exec::ExecNodeSubstringScope::Set(_),
        query,
        residual,
    })] = substring_accesses(&plan)[..]
    else {
        panic!("one substring access over an index set: {:?}", plan.steps());
    };
    // Two needles, each one leaf on the all-strings index.
    let crate::ir::SubstringQueryPlan::And(operands) = query else {
        panic!("a conjunction of two leaves: {query:?}");
    };
    assert_eq!(operands.len(), 2);
    assert!(query
        .leaves()
        .all(|leaf| leaf.key.source == crate::catalog::SubstringSource::AllStrings));
    // Every disjunction stays in the residual, branch by branch.
    let Predicate::And { predicates } = residual.predicate() else {
        panic!("a conjunction: {residual:?}");
    };
    assert_eq!(predicates.len(), 2);

    // A grep step over any property reads the all-strings index too.
    let grep = executable_traversal(
        g().n_with_label("Resource")
            .grep("Resource", "owner", GrepPattern::regex(r"ERR-\d{4}")),
        ctx(all_strings(crate::catalog::ElementKind::Node, "Resource")),
    );
    assert_eq!(substring_accesses(&grep).len(), 1);

    // Edges serve their own label's all-strings index.
    let edges = executable_traversal(
        g().e_with_label("CALLS")
            .where_(Predicate::contains("note", "timeout")),
        ctx(all_strings(crate::catalog::ElementKind::Edge, "CALLS")),
    );
    assert!(matches!(
        substring_accesses(&edges)[..],
        [ExecAccessPlan::Edge(ExecEdgeAccessPlan::Substring { .. })]
    ));
    let nodes = executable_traversal(
        g().n_with_label("CALLS")
            .where_(Predicate::contains("note", "timeout")),
        ctx(all_strings(crate::catalog::ElementKind::Edge, "CALLS")),
    );
    assert!(substring_accesses(&nodes).is_empty());
}
