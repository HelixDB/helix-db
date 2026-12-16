//! `$id` filters read their elements by point reads.
//!
//! A filter `$id == v` or `$id IN [...]` over every node or edge, or over one
//! label, used to scan the whole graph (or decode the label's whole bitmap)
//! to evaluate the ID of each element. It now reads only the listed IDs,
//! batched into multi-gets, and checks the label on each record it reads, so
//! the plan is the same whatever the size of the graph or the label. A list
//! of more than [`ElementIds::MAX_FILTER_POINT_READS`] IDs keeps the scan or
//! index plan instead, testing the ID of each element it reads, and so does a
//! list of more than [`ElementIds::MAX_POINT_READS_BESIDE_INDEX`] IDs beside a
//! conjunct an index serves.

use crate::planning::tests::support::*;

fn id_list(values: &[i64]) -> PropertyValue {
    PropertyValue::I64Array(values.to_vec())
}

/// Element IDs the point reads of `plan` name, in ascending order.
fn point_read_ids(plan: &ExecutablePlan) -> Vec<u64> {
    let mut ids = plan
        .steps()
        .iter()
        .flat_map(|step| match &step.op {
            ExecOp::KvRead(KvReadPlan::Get { key }) => vec![key.id()],
            ExecOp::KvRead(KvReadPlan::MultiGet(batch)) => {
                batch.keys().iter().map(|key| key.id()).collect()
            }
            _ => Vec::new(),
        })
        .collect::<Vec<_>>();
    ids.sort_unstable();
    ids
}

fn multi_get_batches(plan: &ExecutablePlan) -> usize {
    plan.steps()
        .iter()
        .filter(|step| matches!(step.op, ExecOp::KvRead(KvReadPlan::MultiGet(_))))
        .count()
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

/// No scan, label bitmap, index read, set intersection or membership.
fn assert_reads_no_set(plan: &ExecutablePlan, context: &PlannerContext) {
    let statistics = crate::diagnostics::analyze(plan, context).statistics;
    for accesses in [&statistics.node_accesses, &statistics.edge_accesses] {
        assert_eq!(accesses.all_scans, 0, "{:#?}", plan.steps());
        assert_eq!(accesses.label_scans, 0, "{:#?}", plan.steps());
        assert_eq!(accesses.equality_index_lookups, 0, "{:#?}", plan.steps());
        assert_eq!(accesses.range_index_scans, 0, "{:#?}", plan.steps());
    }
    assert_eq!(statistics.intersections, 0, "{:#?}", plan.steps());
    assert!(
        !plan.steps().iter().any(|step| matches!(
            step.op,
            ExecOp::KvRead(KvReadPlan::RangeScan { .. } | KvReadPlan::PrefixScan { .. })
                | ExecOp::IndexMembership { .. }
        )),
        "{:#?}",
        plan.steps()
    );
}

fn bound(context: PlannerContext) -> PlannerContext {
    PlannerContext {
        params: ParamBindings::default()
            .with_value(NonEmptyString::new("id").unwrap(), PropertyValue::I64(5))
            .with_value(NonEmptyString::new("ids").unwrap(), id_list(&[7, 5, 9]))
            .into(),
        ..context
    }
}

/// The four ID tests of one kind: a literal and a bound parameter, as one
/// value and as a list, with the IDs each reads.
fn id_tests() -> [(Predicate, Vec<u64>); 4] {
    [
        (Predicate::eq("$id", 5_i64), vec![5]),
        (Predicate::eq_param("$id", "id"), vec![5]),
        (Predicate::is_in("$id", id_list(&[9, 5, 7])), vec![5, 7, 9]),
        (Predicate::is_in_param("$id", "ids"), vec![5, 7, 9]),
    ]
}

#[test]
fn unlabeled_id_filters_read_only_the_listed_ids() {
    let context = bound(ctx(IndexCatalogSnapshot::default()));
    for (predicate, expected) in id_tests() {
        for plan in [
            executable_traversal(g().n_where(predicate.clone()), context.clone()),
            executable_traversal(g().e_where(predicate.clone()), context.clone()),
            executable_traversal(
                g().n(NodeRef::All).where_(predicate.clone()),
                context.clone(),
            ),
        ] {
            assert_eq!(point_read_ids(&plan), expected, "{predicate:?}");
            assert_reads_no_set(&plan, &context);
            // The read decides the whole filter.
            assert!(filter_predicates(&plan).is_empty(), "{:#?}", plan.steps());
        }
    }
}

#[test]
fn labeled_id_filters_check_the_label_on_each_record_read() {
    let context = bound(ctx(IndexCatalogSnapshot::default()));
    for (predicate, expected) in id_tests() {
        for (plan, label) in [
            (
                executable_traversal(
                    g().n_with_label_where("User", predicate.clone()),
                    context.clone(),
                ),
                "User",
            ),
            (
                executable_traversal(
                    g().e_with_label_where("FOLLOWS", predicate.clone()),
                    context.clone(),
                ),
                "FOLLOWS",
            ),
        ] {
            assert_eq!(point_read_ids(&plan), expected, "{predicate:?}");
            assert_reads_no_set(&plan, &context);
            assert_eq!(
                filter_predicates(&plan),
                [&Predicate::eq("$label", label)],
                "{:#?}",
                plan.steps()
            );
        }
    }
}

#[test]
fn id_plans_do_not_depend_on_graph_or_label_size() {
    let plans = |context: PlannerContext| {
        [
            executable_traversal(
                g().n_where(Predicate::is_in("$id", id_list(&[1, 2, 3]))),
                context.clone(),
            ),
            executable_traversal(
                g().n_with_label_where("User", Predicate::eq("$id", 2_i64)),
                context.clone(),
            ),
            executable_traversal(
                g().e_with_label_where("FOLLOWS", Predicate::is_in("$id", id_list(&[4, 8]))),
                context,
            ),
        ]
    };
    let sized = |rows: u64| {
        let mut context = ctx(IndexCatalogSnapshot::default());
        context.stats = StatsSnapshot::default()
            .with_node_label_cardinality(NonEmptyString::new("User").unwrap(), rows)
            .with_edge_label_cardinality(NonEmptyString::new("FOLLOWS").unwrap(), rows);
        context.storage.default_unknown_scan_rows = crate::cost::EstimatedRows::rows(rows);
        context
    };
    let ops = |plan: ExecutablePlan| {
        plan.steps()
            .iter()
            .map(|step| step.op.clone())
            .collect::<Vec<_>>()
    };
    for (small, large) in plans(sized(10)).into_iter().zip(plans(sized(100_000_000))) {
        assert_eq!(ops(small), ops(large));
    }
}

#[test]
fn missing_duplicate_negative_and_empty_ids_read_what_can_match() {
    let context = ctx(IndexCatalogSnapshot::default());
    // Repeats read once; a negative ID names no element.
    let repeated = executable_traversal(
        g().n_where(Predicate::is_in("$id", id_list(&[3, 3, -1, 1, 3]))),
        context.clone(),
    );
    assert_eq!(point_read_ids(&repeated), [1, 3]);
    assert_reads_no_set(&repeated, &context);

    // An ID no element has is still read once: the read finds nothing.
    let missing = executable_traversal(
        g().n_where(Predicate::eq("$id", i64::MAX - 1)),
        context.clone(),
    );
    assert_eq!(
        point_read_ids(&missing),
        [u64::try_from(i64::MAX - 1).unwrap()]
    );

    // Filters no ID satisfies read nothing at all.
    for predicate in [
        Predicate::is_in("$id", id_list(&[])),
        Predicate::is_in("$id", id_list(&[-4, -2])),
        Predicate::eq("$id", -1_i64),
    ] {
        for plan in [
            executable_traversal(g().n_where(predicate.clone()), context.clone()),
            executable_traversal(
                g().n_with_label_where("User", predicate.clone()),
                context.clone(),
            ),
            executable_traversal(
                g().e_with_label_where("FOLLOWS", predicate.clone()),
                context.clone(),
            ),
        ] {
            assert!(point_read_ids(&plan).is_empty(), "{predicate:?}");
            assert_reads_no_set(&plan, &context);
            assert!(
                plan.steps().iter().all(|step| !matches!(
                    &step.op,
                    ExecOp::Access { plan }
                        if !matches!(
                            plan.as_ref(),
                            ExecAccessPlan::Node(ExecNodeAccessPlan::Empty)
                                | ExecAccessPlan::Edge(ExecEdgeAccessPlan::Empty)
                        )
                )),
                "{:#?}",
                plan.steps()
            );
        }
    }
}

/// The widest list point reads serve: one record batch of IDs.
fn widest_served_list() -> Vec<i64> {
    let widest = i64::try_from(ElementIds::MAX_FILTER_POINT_READS).unwrap();
    (0..widest).rev().collect()
}

/// One ID more than point reads serve.
fn unserved_list() -> Vec<i64> {
    let unserved = i64::try_from(ElementIds::MAX_FILTER_POINT_READS + 1).unwrap();
    (0..unserved).rev().collect()
}

fn node_accesses(
    plan: &ExecutablePlan,
    context: &PlannerContext,
) -> crate::diagnostics::AccessStatistics {
    crate::diagnostics::analyze(plan, context)
        .statistics
        .node_accesses
}

#[test]
fn id_lists_up_to_one_record_batch_read_in_multi_get_batches() {
    // Batches narrower than the list, so its reads span several.
    let mut context = ctx(IndexCatalogSnapshot::default());
    context.storage.close_key_multi_get_batch = crate::properties::PositiveUsize::at_least_one(16);
    let listed = widest_served_list();
    let expected = (0..u64::try_from(listed.len()).unwrap()).collect::<Vec<_>>();
    for plan in [
        executable_traversal(
            g().n_where(Predicate::is_in("$id", id_list(&listed))),
            context.clone(),
        ),
        executable_traversal(
            g().e_with_label_where("FOLLOWS", Predicate::is_in("$id", id_list(&listed))),
            context.clone(),
        ),
    ] {
        assert_eq!(point_read_ids(&plan), expected);
        assert_eq!(
            multi_get_batches(&plan),
            ElementIds::MAX_FILTER_POINT_READS / 16,
            "{:#?}",
            plan.steps()
        );
        assert_reads_no_set(&plan, &context);
    }
}

/// A list wider than one record batch could read far more than the label
/// holds, so it keeps the scan, whose filter tests the ID of each element.
#[test]
fn id_lists_wider_than_one_record_batch_keep_the_scan() {
    let mut context = ctx(IndexCatalogSnapshot::default());
    context.stats = StatsSnapshot::default()
        .with_node_label_cardinality(NonEmptyString::new("Tag").unwrap(), 50)
        .with_edge_label_cardinality(NonEmptyString::new("TAGGED").unwrap(), 50);
    let listed = unserved_list();
    context.params = ParamBindings::default()
        .with_value(NonEmptyString::new("ids").unwrap(), id_list(&listed))
        .into();
    for predicate in [
        Predicate::is_in("$id", id_list(&listed)),
        Predicate::is_in_param("$id", "ids"),
    ] {
        for (plan, label_scans, all_scans) in [
            (
                executable_traversal(
                    g().n_with_label_where("Tag", predicate.clone()),
                    context.clone(),
                ),
                1,
                0,
            ),
            (
                executable_traversal(g().n_where(predicate.clone()), context.clone()),
                0,
                1,
            ),
        ] {
            assert!(
                point_read_ids(&plan).is_empty(),
                "{predicate:?}: {:#?}",
                plan.steps()
            );
            let accesses = node_accesses(&plan, &context);
            assert_eq!(
                accesses.label_scans,
                label_scans,
                "{predicate:?}: {:#?}",
                plan.steps()
            );
            assert_eq!(
                accesses.all_scans,
                all_scans,
                "{predicate:?}: {:#?}",
                plan.steps()
            );
            assert!(
                has_exec_op_family(&plan, ExecOpFamily::Filter),
                "{predicate:?}: {:#?}",
                plan.steps()
            );
        }
        let edges = executable_traversal(
            g().e_with_label_where("TAGGED", predicate.clone()),
            context.clone(),
        );
        assert!(
            point_read_ids(&edges).is_empty(),
            "{predicate:?}: {:#?}",
            edges.steps()
        );
        assert_eq!(
            crate::diagnostics::analyze(&edges, &context)
                .statistics
                .edge_accesses
                .label_scans,
            1,
            "{predicate:?}: {:#?}",
            edges.steps()
        );
    }
}

/// A list of more than [`ElementIds::MAX_POINT_READS_BESIDE_INDEX`] IDs next
/// to an indexed conjunct reads the index and tests each candidate's ID: the
/// index may name far fewer records than the list. A single ID, or a list of
/// up to that many, drives, the indexed conjunct evaluated on each record
/// read; so does a list point reads serve when no index serves another
/// conjunct.
#[test]
fn id_lists_longer_than_the_concurrent_reads_yield_to_an_index() {
    let mut context = ctx(IndexCatalogSnapshot::default()
        .with_node_eq(ScopedPropertyKey::try_new("User", "city").unwrap())
        .with_node_range(
            ScopedPropertyDirectionKey::try_new("User", "age", RangeIndexDirection::Asc).unwrap(),
        )
        .with_edge_eq(ScopedPropertyKey::try_new("FOLLOWS", "kind").unwrap()));
    context.stats = StatsSnapshot::default()
        .with_node_label_cardinality(NonEmptyString::new("User").unwrap(), 1_000_000)
        .with_edge_label_cardinality(NonEmptyString::new("FOLLOWS").unwrap(), 1_000_000);
    let list = |len: usize| (0..i64::try_from(len).unwrap()).rev().collect::<Vec<_>>();
    let small = ElementIds::MAX_POINT_READS_BESIDE_INDEX;
    // Each list, and whether its point reads drive beside an index.
    let lists = [
        (list(1), true),
        (list(2), true),
        (list(small), true),
        (list(small + 1), false),
        (widest_served_list(), false),
        (unserved_list(), false),
    ];
    let edge_accesses = |plan: &ExecutablePlan| {
        crate::diagnostics::analyze(plan, &context)
            .statistics
            .edge_accesses
    };
    for (listed, drives) in lists {
        let ids = Predicate::is_in("$id", id_list(&listed));
        let read = (0..u64::try_from(listed.len()).unwrap()).collect::<Vec<_>>();
        for (indexed, equality_index_lookups, range_index_scans) in [
            (Predicate::eq("city", "X"), 1, 0),
            (Predicate::gt("age", 30_i64), 0, 1),
        ] {
            let plan = executable_traversal(
                g().n_with_label_where("User", Predicate::and(vec![ids.clone(), indexed.clone()])),
                context.clone(),
            );
            let case = format!("{} IDs beside {indexed:?}", listed.len());
            if drives {
                assert_eq!(point_read_ids(&plan), read, "{case}");
                assert_reads_no_set(&plan, &context);
                assert!(
                    filter_predicates(&plan)
                        .iter()
                        .any(|predicate| match predicate {
                            Predicate::And { predicates } => predicates.contains(&indexed),
                            predicate => **predicate == indexed,
                        }),
                    "{case}: {:#?}",
                    plan.steps()
                );
                continue;
            }
            assert!(
                point_read_ids(&plan).is_empty(),
                "{case}: {:#?}",
                plan.steps()
            );
            let accesses = node_accesses(&plan, &context);
            assert_eq!(
                accesses.equality_index_lookups,
                equality_index_lookups,
                "{case}: {:#?}",
                plan.steps()
            );
            assert_eq!(
                accesses.range_index_scans,
                range_index_scans,
                "{case}: {:#?}",
                plan.steps()
            );
            assert_eq!(accesses.label_scans, 0, "{case}: {:#?}", plan.steps());
            assert!(
                filter_predicates(&plan)
                    .iter()
                    .any(|predicate| match predicate {
                        Predicate::And { predicates } => predicates.contains(&ids),
                        predicate => **predicate == ids,
                    }),
                "{case}: {:#?}",
                plan.steps()
            );
        }

        // Edges choose the same way.
        let edges = executable_traversal(
            g().e_with_label_where(
                "FOLLOWS",
                Predicate::and(vec![ids.clone(), Predicate::eq("kind", "close")]),
            ),
            context.clone(),
        );
        let accesses = edge_accesses(&edges);
        if drives {
            assert_eq!(point_read_ids(&edges), read, "{} IDs", listed.len());
            assert_reads_no_set(&edges, &context);
        } else {
            assert!(point_read_ids(&edges).is_empty(), "{:#?}", edges.steps());
            assert_eq!(accesses.equality_index_lookups, 1, "{:#?}", edges.steps());
            assert_eq!(accesses.label_scans, 0, "{:#?}", edges.steps());
        }

        // With no index on another conjunct, every list point reads serve
        // drives, the conjunct evaluated on each record read.
        let unindexed = Predicate::eq("name", "a");
        let plan = executable_traversal(
            g().n_with_label_where("User", Predicate::and(vec![ids.clone(), unindexed])),
            context.clone(),
        );
        if listed.len() <= ElementIds::MAX_FILTER_POINT_READS {
            assert_eq!(point_read_ids(&plan), read, "{} IDs", listed.len());
            assert_reads_no_set(&plan, &context);
        } else {
            assert!(point_read_ids(&plan).is_empty(), "{:#?}", plan.steps());
            assert_eq!(node_accesses(&plan, &context).label_scans, 1);
        }
    }
}

#[test]
fn other_conjuncts_are_evaluated_on_the_records_read() {
    // Indexes that would otherwise answer `name` and `email`, and a label
    // of a million users.
    let mut context = ctx(IndexCatalogSnapshot::default()
        .with_node_eq(ScopedPropertyKey::try_new("User", "name").unwrap())
        .with_node_range(
            ScopedPropertyDirectionKey::try_new("User", "age", RangeIndexDirection::Asc).unwrap(),
        ));
    context.stats = StatsSnapshot::default()
        .with_node_label_cardinality(NonEmptyString::new("User").unwrap(), 1_000_000);
    let rest = Predicate::and(vec![
        Predicate::eq("name", "ada"),
        Predicate::gt("age", 30_i64),
    ]);
    let filtered = executable_traversal(
        g().n_with_label_where(
            "User",
            Predicate::and(vec![Predicate::is_in("$id", id_list(&[4, 2])), rest]),
        ),
        context.clone(),
    );
    assert_eq!(point_read_ids(&filtered), [2, 4]);
    assert_reads_no_set(&filtered, &context);
    let [residual] = filter_predicates(&filtered)[..] else {
        panic!("one residual filter: {:#?}", filtered.steps());
    };
    let Predicate::And { predicates } = residual else {
        panic!("a conjunctive residual: {residual:?}");
    };
    for conjunct in [
        Predicate::eq("$label", "User"),
        Predicate::eq("name", "ada"),
        Predicate::gt("age", 30_i64),
    ] {
        assert!(predicates.contains(&conjunct), "{residual:?}");
    }

    // The same holds for named IDs under a label: they read their records
    // and never an index set or the label's bitmap.
    for predicate in [
        Predicate::eq("$label", "User"),
        Predicate::and(vec![
            Predicate::eq("$label", "User"),
            Predicate::eq("name", "ada"),
        ]),
    ] {
        let named = executable_traversal(
            g().n(NodeRef::Ids(vec![4, 2])).where_(predicate.clone()),
            context.clone(),
        );
        assert_eq!(point_read_ids(&named), [2, 4], "{predicate:?}");
        assert_reads_no_set(&named, &context);
    }
}

#[test]
fn the_narrowest_id_test_drives_and_the_others_stay_residual() {
    let context = ctx(IndexCatalogSnapshot::default());
    let wide = Predicate::is_in("$id", id_list(&[1, 2, 3]));
    let plan = executable_traversal(
        g().n_where(Predicate::and(vec![
            wide.clone(),
            Predicate::eq("$id", 2_i64),
        ])),
        context.clone(),
    );
    assert_eq!(point_read_ids(&plan), [2]);
    assert_eq!(filter_predicates(&plan), [&wide]);
    assert_reads_no_set(&plan, &context);

    // A served test drives even beside a list too wide to drive.
    let unserved = Predicate::is_in("$id", id_list(&unserved_list()));
    let plan = executable_traversal(
        g().n_where(Predicate::and(vec![
            unserved.clone(),
            Predicate::eq("$id", 2_i64),
        ])),
        context.clone(),
    );
    assert_eq!(point_read_ids(&plan), [2]);
    assert_eq!(filter_predicates(&plan), [&unserved]);
    assert_reads_no_set(&plan, &context);
}

#[test]
fn a_source_label_other_than_the_predicates_reads_nothing() {
    let context = ctx(IndexCatalogSnapshot::default());
    let plan = executable_traversal(
        g().n_with_label_where(
            "User",
            Predicate::and(vec![
                Predicate::eq("$label", "Account"),
                Predicate::eq("$id", 1_i64),
            ]),
        ),
        context.clone(),
    );
    assert!(point_read_ids(&plan).is_empty());
    assert_reads_no_set(&plan, &context);
}

#[test]
fn counts_and_existence_over_id_filters_read_only_the_listed_ids() {
    let context = bound(ctx(IndexCatalogSnapshot::default()));
    for (predicate, _) in id_tests() {
        for plan in [
            executable_traversal(g().n_where(predicate.clone()).count(), context.clone()),
            executable_traversal(g().e_where(predicate.clone()).exists(), context.clone()),
            executable_traversal(
                g().n_with_label_where("User", predicate.clone()).count(),
                context.clone(),
            ),
        ] {
            assert_reads_no_set(&plan, &context);
            // Counts read their IDs inside the count operator.
            assert!(
                !point_read_ids(&plan).is_empty()
                    || format!("{:?}", plan.steps()).contains("PointReads"),
                "{:#?}",
                plan.steps()
            );
        }
    }
}

/// Values a point read cannot decide exactly keep the per-element filter:
/// a float or string that query equality may compare with an ID, a
/// parameter bound only at runtime, and ID tests under `OR` or `NOT`.
#[test]
fn id_tests_point_reads_cannot_decide_keep_their_filter() {
    let mut late = bound(ctx(IndexCatalogSnapshot::default()));
    late.late_bound_params = [NonEmptyString::new("id").unwrap()].into_iter().collect();
    let context = ctx(IndexCatalogSnapshot::default());
    for (predicate, context) in [
        (Predicate::eq("$id", 5.0_f64), &context),
        (Predicate::eq("$id", "5"), &context),
        (Predicate::eq_param("$id", "id"), &late),
        (
            Predicate::or(vec![
                Predicate::eq("$id", 1_i64),
                Predicate::eq("$id", 2_i64),
            ]),
            &context,
        ),
        (Predicate::not(Predicate::eq("$id", 1_i64)), &context),
        // Every ID from `i64::MAX` up evaluates to `i64::MAX`.
        (Predicate::eq("$id", i64::MAX), &context),
    ] {
        let plan = executable_traversal(g().n_where(predicate.clone()), context.clone());
        assert!(point_read_ids(&plan).is_empty(), "{predicate:?}");
        assert!(
            has_exec_op_family(&plan, ExecOpFamily::Filter),
            "{predicate:?}: {:#?}",
            plan.steps()
        );
    }
}

#[test]
fn windows_over_id_filters_read_every_listed_id_and_count_rows_found() {
    let context = ctx(IndexCatalogSnapshot::default());
    // ID 0 may name no element, so ID 2 can still be the first row: the
    // window cannot shorten the list of IDs read.
    for plan in [
        executable_traversal(
            g().n_where(Predicate::is_in("$id", id_list(&[0, 1, 2])))
                .limit(1usize),
            context.clone(),
        ),
        executable_traversal(
            g().n_where(Predicate::is_in("$id", id_list(&[0, 1, 2])))
                .range(1, 2),
            context.clone(),
        ),
        executable_traversal(
            g().e_where(Predicate::is_in("$id", id_list(&[0, 1, 2])))
                .skip(1usize),
            context.clone(),
        ),
        executable_traversal(g().n([0u64, 1, 2]).limit(1usize), context.clone()),
    ] {
        assert_eq!(point_read_ids(&plan), [0, 1, 2], "{:#?}", plan.steps());
        assert_reads_no_set(&plan, &context);
        assert!(
            [ExecOpFamily::Limit, ExecOpFamily::Skip, ExecOpFamily::Range]
                .into_iter()
                .any(|family| has_exec_op_family(&plan, family)),
            "{:#?}",
            plan.steps()
        );
    }
}

#[test]
fn a_single_id_drives_before_a_unique_key_and_a_list_after_it() {
    let mut indexes = IndexCatalogSnapshot::default();
    indexes.node_eq.insert(
        ScopedPropertyKey::try_new("User", "email").unwrap(),
        NodeEqualityIndexMeta::try_new("user-email")
            .unwrap()
            .with_uniqueness(IndexUniqueness::Unique),
    );
    let context = ctx(indexes);
    let email = Predicate::eq("email", "a@x");
    let equality_lookups = |plan: &ExecutablePlan| {
        crate::diagnostics::analyze(plan, &context)
            .statistics
            .node_accesses
            .equality_index_lookups
    };

    // One ID reads at most one record, as the key does.
    let one = executable_traversal(
        g().n_with_label_where(
            "User",
            Predicate::and(vec![Predicate::eq("$id", 5_i64), email.clone()]),
        ),
        context.clone(),
    );
    assert_eq!(point_read_ids(&one), [5]);
    assert_eq!(equality_lookups(&one), 0, "{:#?}", one.steps());

    // A list of IDs, short or long, would read each; the unique key reads
    // one record.
    for listed in [vec![5, 9], widest_served_list()] {
        let ids = Predicate::is_in("$id", id_list(&listed));
        let many = executable_traversal(
            g().n_with_label_where("User", Predicate::and(vec![ids.clone(), email.clone()])),
            context.clone(),
        );
        assert!(point_read_ids(&many).len() <= 1, "{:#?}", many.steps());
        assert_eq!(equality_lookups(&many), 1, "{:#?}", many.steps());
        assert!(
            filter_predicates(&many).contains(&&ids),
            "{:#?}",
            many.steps()
        );
    }
}
