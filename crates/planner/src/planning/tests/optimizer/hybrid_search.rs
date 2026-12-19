//! End-to-end planning of hybrid search sources and prefiltered hybrid
//! search steps.

use helix_ast::hybrid::{HybridTextArm, HybridVectorArm, RrfK};
use helix_ast::traversal::{OnEdges, OnNodes};

use crate::planning::tests::support::*;
use crate::{digest, exec, ir};

/// `Doc` nodes and `MENTIONS` edges with unscoped `embedding` and `body`
/// indexes; `Org` nodes with both scoped by `org`; `Mixed` nodes with the
/// vector index scoped by `org` and the text index by `tenant`; `Half` nodes
/// with only the vector index scoped.
fn hybrid_indexes() -> IndexCatalogSnapshot {
    let both = |snapshot: IndexCatalogSnapshot, element, label, vector, text| {
        snapshot
            .with_vector(
                SearchIndexKey::try_new(element, label, "embedding").unwrap(),
                vector,
            )
            .with_text(
                SearchIndexKey::try_new(element, label, "body").unwrap(),
                text,
            )
    };
    let scoped = |property: &str| SearchIndexScope::try_new(Some(property)).unwrap();
    let unscoped = || SearchIndexScope::Unscoped;
    let snapshot = both(
        builtin_label_indexes(),
        ElementKind::Node,
        "Doc",
        unscoped(),
        unscoped(),
    );
    let snapshot = both(
        snapshot,
        ElementKind::Edge,
        "MENTIONS",
        unscoped(),
        unscoped(),
    );
    let snapshot = both(
        snapshot,
        ElementKind::Node,
        "Org",
        scoped("org"),
        scoped("org"),
    );
    let snapshot = both(
        snapshot,
        ElementKind::Node,
        "Mixed",
        scoped("org"),
        scoped("tenant"),
    );
    both(
        snapshot,
        ElementKind::Node,
        "Half",
        scoped("org"),
        unscoped(),
    )
}

fn vector(k: impl Into<StreamBound>) -> HybridVectorArm {
    HybridVectorArm::with("embedding", PropertyValue::F32Array(vec![1.0, 0.0]), k)
}

fn text(k: impl Into<StreamBound>) -> HybridTextArm {
    HybridTextArm::with("body", PropertyValue::from("graph"), k)
}

/// `Doc` hybrid source with both arms at `k` and the given fused limit.
fn docs(k: impl Into<StreamBound> + Clone, limit: impl Into<StreamBound>) -> Traversal<OnNodes> {
    g().hybrid_search_nodes(
        "Doc",
        vector(k.clone()),
        text(k),
        limit,
        RrfK::DEFAULT,
        None,
    )
}

fn mentions(k: usize, limit: usize) -> Traversal<OnEdges> {
    g().hybrid_search_edges("MENTIONS", vector(k), text(k), limit, RrfK::DEFAULT, None)
}

fn plan_of<S: helix_ast::traversal::TraversalState>(
    traversal: Traversal<S, ReadOnly>,
) -> ExecutablePlan {
    executable_traversal(traversal, ctx(hybrid_indexes()))
}

fn hybrid_access(plan: &ExecutablePlan) -> (&exec::ExecStep, &ir::HybridSearchPlan) {
    plan.steps()
        .iter()
        .find_map(|step| match &step.op {
            ExecOp::Access { plan: access } => {
                let mut access = access.as_ref();
                while let ExecAccessPlan::Limited(limited) = access {
                    access = limited.source();
                }
                match access {
                    ExecAccessPlan::Node(ExecNodeAccessPlan::HybridSearch { plan })
                    | ExecAccessPlan::Edge(ExecEdgeAccessPlan::HybridSearch { plan }) => {
                        Some((step, plan.as_ref()))
                    }
                    _ => None,
                }
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("expected a hybrid search access: {:?}", plan.steps()))
}

fn literal(value: usize) -> SearchLimitPlan {
    SearchLimitPlan::Literal(NonZeroUsize::new(value).unwrap())
}

/// Both arms and the limit kept their written literal values.
fn assert_untouched(plan: &ir::HybridSearchPlan, k: usize, limit: usize) {
    assert!(
        plan.arms().iter().all(|arm| arm.k() == &literal(k)),
        "{plan:?}"
    );
    assert_eq!(plan.limit(), &literal(limit));
}

fn count_plan(plan: &ExecutablePlan) -> &ExecCountPlan {
    let ExecOp::Count { plan } = first_exec_op(plan, |op| matches!(op, ExecOp::Count { .. }))
    else {
        unreachable!("first_exec_op returned a count");
    };
    plan
}

#[test]
fn node_and_edge_sources_lower_to_one_prepared_hybrid_access() {
    let nodes = plan_of(docs(7, 5));
    let (step, plan) = hybrid_access(&nodes);
    assert!(matches!(
        first_exec_access(&nodes),
        ExecAccessPlan::Node(ExecNodeAccessPlan::HybridSearch { .. })
    ));
    assert_eq!(step.schedule, crate::exec::ExecSchedule::Pipeline);
    assert_eq!(plan.label().as_ref(), "Doc");
    assert_eq!(plan.rrf_k(), RrfK::DEFAULT);
    let [ir::RankArmRef::Vector(vector_arm), ir::RankArmRef::Text(text_arm)] = plan.arms() else {
        panic!("arms are [vector, text]: {plan:?}");
    };
    assert_eq!(vector_arm.property.as_ref(), "embedding");
    assert_eq!(text_arm.property.as_ref(), "body");
    assert_ne!(vector_arm.index.index_id, text_arm.index.index_id);
    assert_eq!(vector_arm.index.tenant, SearchTenantPlan::Unscoped);
    assert_eq!(text_arm.index.tenant, SearchTenantPlan::Unscoped);
    assert_untouched(plan, 7, 5);
    // The access already delivers the fused order.
    assert_no_exec_op_family(&nodes, ExecOpFamily::Order);

    let edges = plan_of(mentions(4, 6));
    let (_, plan) = hybrid_access(&edges);
    assert!(matches!(
        first_exec_access(&edges),
        ExecAccessPlan::Edge(ExecEdgeAccessPlan::HybridSearch { .. })
    ));
    assert_eq!(plan.label().as_ref(), "MENTIONS");
    assert_untouched(plan, 4, 6);

    let scoped = plan_of(g().hybrid_search_nodes(
        "Org",
        vector(3),
        text(3),
        3,
        RrfK::new(10).unwrap(),
        Some(PropertyInput::from("acme")),
    ));
    let (_, plan) = hybrid_access(&scoped);
    assert_eq!(plan.rrf_k(), RrfK::new(10).unwrap());
    for arm in plan.arms() {
        let tenant = match arm {
            ir::RankArmRef::Vector(arm) => &arm.index.tenant,
            ir::RankArmRef::Text(arm) => &arm.index.tenant,
        };
        assert!(
            matches!(tenant, SearchTenantPlan::ScopedValue { property, .. } if property.as_ref() == "org"),
            "{tenant:?}"
        );
    }
}

#[test]
fn downstream_windows_never_reach_the_arms() {
    let limited = plan_of(docs(10, 10).limit(2usize));
    let ranged = plan_of(docs(10, 10).range(0usize, 2usize));
    let paged = plan_of(docs(10, 10).skip(1usize).limit(1usize));
    let edges = plan_of(mentions(10, 10).limit(2usize));

    for plan in [&limited, &ranged, &paged, &edges] {
        let (_, hybrid) = hybrid_access(plan);
        assert_untouched(hybrid, 10, 10);
        // The window only bounds the fused rows pulled: as pull demand on
        // the access, or as a separate op.
        assert!(
            matches!(first_exec_access(plan), ExecAccessPlan::Limited(_))
                || [ExecOpFamily::Limit, ExecOpFamily::Skip, ExecOpFamily::Range]
                    .into_iter()
                    .any(|family| has_exec_op_family(plan, family)),
            "{:?}",
            plan.steps()
        );
    }

    let exists = plan_of(docs(10, 10).exists());
    let (_, hybrid) = hybrid_access(&exists);
    assert_untouched(hybrid, 10, 10);
}

#[test]
fn only_all_literal_bounds_simplify_windows() {
    // A window covering every row is dropped.
    let covering = plan_of(docs(10, 10).limit(50usize));
    assert_untouched(hybrid_access(&covering).1, 10, 10);
    assert_no_exec_window(&covering);

    // A window past every row empties the stream before any search runs.
    let exhausted = plan_of(docs(10, 10).skip(20usize));
    assert!(
        !exhausted.steps().iter().any(|step| matches!(
            &step.op,
            ExecOp::Access { plan } if matches!(
                plan.as_ref(),
                ExecAccessPlan::Node(ExecNodeAccessPlan::HybridSearch { .. })
            )
        )),
        "{:?}",
        exhausted.steps()
    );

    // An expression bound has no hard bound, so the search still runs and
    // validates its parameters.
    for traversal in [
        docs(Expr::param("k"), Expr::param("limit")).skip(5000usize),
        docs(Expr::param("k"), 10).skip(20usize),
    ] {
        let plan = plan_of(traversal);
        let (_, hybrid) = hybrid_access(&plan);
        assert_eq!(hybrid.hard_upper_bound(), None);
        assert!(
            has_exec_op_family(&plan, ExecOpFamily::Skip),
            "{:?}",
            plan.steps()
        );
    }
}

#[test]
fn parameter_counts_stay_expressions_whatever_their_bound_value() {
    let params = ParamBindings::default()
        .with_query_value(NonEmptyString::new("k").unwrap(), QueryValue::I64(801))
        .with_query_value(NonEmptyString::new("limit").unwrap(), QueryValue::I64(0));
    let plan = executable_traversal(
        docs(Expr::param("k"), Expr::param("limit")),
        PlannerContext {
            params: params.into(),
            ..ctx(hybrid_indexes())
        },
    );
    let (_, hybrid) = hybrid_access(&plan);
    assert!(hybrid
        .arms()
        .iter()
        .all(|arm| matches!(arm.k(), SearchLimitPlan::Expr(_))));
    assert!(matches!(hybrid.limit(), SearchLimitPlan::Expr(_)));
}

#[test]
fn only_the_fused_order_is_elided() {
    let rrf_desc = plan_of(docs(5, 5).order_by("$rrf_score", Order::Desc));
    let rrf_then_id = plan_of(
        docs(5, 5).order_by_multiple(vec![("$rrf_score", Order::Desc), ("$id", Order::Asc)]),
    );
    for plan in [&rrf_desc, &rrf_then_id] {
        hybrid_access(plan);
        assert_no_exec_op_family(plan, ExecOpFamily::Order);
    }

    for plan in [
        plan_of(docs(5, 5).order_by("$rrf_score", Order::Asc)),
        plan_of(docs(5, 5).order_by("name", Order::Asc)),
        plan_of(
            docs(5, 5).order_by_multiple(vec![("$rrf_score", Order::Desc), ("$id", Order::Desc)]),
        ),
    ] {
        hybrid_access(&plan);
        assert!(
            has_exec_op_family(&plan, ExecOpFamily::Order),
            "{:?}",
            plan.steps()
        );
    }
}

#[test]
fn filters_after_a_hybrid_source_filter_its_fused_rows() {
    for predicate in [
        Predicate::gt("$rrf_score", 0.01),
        Predicate::eq("name", "graph"),
    ] {
        let plan = plan_of(docs(5, 5).where_(predicate.clone()));
        let (step, hybrid) = hybrid_access(&plan);
        assert_untouched(hybrid, 5, 5);
        let filter = plan
            .steps()
            .iter()
            .find(|candidate| matches!(candidate.op, ExecOp::Filter { .. }))
            .unwrap_or_else(|| panic!("{predicate:?} must stay a filter: {:?}", plan.steps()));
        assert!(
            filter.dependencies.contains(&step.id),
            "{predicate:?} filters the fused rows: {:?}",
            plan.steps()
        );
    }
}

#[test]
fn counts_and_exists_materialize_the_fused_rows() {
    let counts = [
        plan_of(docs(5, 5).count()),
        plan_of(docs(5, 5).limit(3usize).count()),
        plan_of(docs(5, 5).out(None::<&str>).count()),
        plan_of(docs(5, 5).where_(Predicate::gt("$rrf_score", 0.0)).count()),
        plan_of(mentions(5, 5).count()),
    ];
    for plan in &counts {
        assert!(
            matches!(count_plan(plan), ExecCountPlan::InputRows { .. }),
            "{:?}",
            plan.steps()
        );
        assert_untouched(hybrid_access(plan).1, 5, 5);
    }

    for plan in [
        plan_of(docs(5, 5).exists()),
        plan_of(mentions(5, 5).exists()),
    ] {
        let (step, hybrid) = hybrid_access(&plan);
        assert_untouched(hybrid, 5, 5);
        assert!(
            plan.steps().iter().any(|candidate| matches!(
                candidate.op,
                ExecOp::Project {
                    projection: ir::ProjectionPlan::Exists
                }
            ) && candidate.dependencies == [step.id]),
            "exists reads the fused rows: {:?}",
            plan.steps()
        );
    }
}

#[test]
fn invalid_sources_fail_planning_with_the_arm_or_fusion_code() {
    use helix_ast::error_code::QueryErrorCode as Code;

    let plan = |traversal: Traversal<OnNodes>| {
        let batch = read_batch()
            .var_as("result", traversal)
            .returning(["result"]);
        crate::planning::plan_read_batch(&batch, &ctx(hybrid_indexes()))
            .expect_err("invalid hybrid search must not plan")
    };
    let hybrid = |label: &str, vector, text, limit, tenant: Option<&str>| {
        g().hybrid_search_nodes(
            label,
            vector,
            text,
            limit,
            RrfK::DEFAULT,
            tenant.map(PropertyInput::from),
        )
    };
    let cases = [
        (
            plan(hybrid("Doc", vector(1), text(801), 1, None)),
            PlannerError::InvalidHybridSearch(ir::HybridSearchPlanError::ArmCountExceeded {
                kind: crate::catalog::SearchIndexKind::Text,
                actual: 801,
            }),
            Code::InvalidSearchResultCount,
        ),
        (
            plan(hybrid("Doc", vector(5), text(5), 11, None)),
            PlannerError::InvalidHybridSearch(ir::HybridSearchPlanError::LimitExceedsArms {
                limit: 11,
                arms: 10,
            }),
            Code::InvalidSearchResultCount,
        ),
        (
            plan(hybrid("Doc", vector(0), text(5), 1, None)),
            PlannerError::InvalidSearchResultCount {
                kind: crate::catalog::SearchIndexKind::Vector,
                actual: 0,
            },
            Code::InvalidSearchResultCount,
        ),
    ];
    for (error, expected, code) in cases {
        assert_eq!(error, expected);
        assert_eq!(error.error_code(), code);
    }

    for (error, code) in [
        (
            plan(hybrid("Mixed", vector(5), text(5), 5, Some("acme"))),
            Code::InvalidSearchTenant,
        ),
        (
            plan(hybrid("Half", vector(5), text(5), 5, Some("acme"))),
            Code::InvalidSearchTenant,
        ),
        (
            plan(g().hybrid_search_nodes(
                "Doc",
                vector(5),
                HybridTextArm::new("missing", "graph", 5),
                5,
                RrfK::DEFAULT,
                None,
            )),
            Code::IndexNotFound,
        ),
    ] {
        assert_eq!(error.error_code(), code, "{error:?}");
    }
}

#[test]
fn plans_are_deterministic_and_keep_rrf_k_in_their_digest() {
    let digest = |rrf_k: u32| {
        // Planner metrics vary run to run; the steps are the plan.
        digest::PlanDigest::for_value(
            &plan_of(g().hybrid_search_nodes(
                "Doc",
                vector(5),
                text(5),
                5,
                RrfK::new(rrf_k).unwrap(),
                None,
            ))
            .steps(),
        )
    };
    assert_eq!(digest(60), digest(60));
    assert_ne!(digest(60), digest(10));

    let plan = plan_of(docs(5, 5));
    let round_trip: ExecutablePlan =
        serde_json::from_str(&serde_json::to_string(&plan).unwrap()).unwrap();
    assert_eq!(round_trip, plan);
}

#[test]
fn diagnostics_count_one_vector_and_one_text_search_per_hybrid_access() {
    for (traversal, element) in [
        (
            read_batch()
                .var_as("result", docs(5, 5))
                .returning(["result"]),
            ElementKind::Node,
        ),
        (
            read_batch()
                .var_as("result", mentions(5, 5))
                .returning(["result"]),
            ElementKind::Edge,
        ),
    ] {
        let (_, diagnostics) =
            crate::planning::plan_read_batch_with_diagnostics(&traversal, &ctx(hybrid_indexes()))
                .unwrap()
                .into_parts();
        let (searched, other) = match element {
            ElementKind::Node => (
                &diagnostics.statistics.node_accesses,
                &diagnostics.statistics.edge_accesses,
            ),
            ElementKind::Edge => (
                &diagnostics.statistics.edge_accesses,
                &diagnostics.statistics.node_accesses,
            ),
        };
        assert_eq!(searched.vector_searches, 1, "{diagnostics:?}");
        assert_eq!(searched.text_searches, 1, "{diagnostics:?}");
        assert_eq!(other.vector_searches + other.text_searches, 0);
    }
}

/// `Doc` nodes reached by a label scan, ranked by a prefiltered hybrid step
/// with both arms at `k` and the given fused limit.
fn docs_within(
    k: impl Into<StreamBound> + Clone,
    limit: impl Into<StreamBound>,
) -> Traversal<OnNodes> {
    g().n_with_label("Doc").hybrid_search(
        "Doc",
        vector(k.clone()),
        text(k),
        limit,
        RrfK::DEFAULT,
        None,
    )
}

fn mentions_within(k: usize, limit: usize) -> Traversal<OnEdges> {
    g().e_with_label("MENTIONS").hybrid_search(
        "MENTIONS",
        vector(k),
        text(k),
        limit,
        RrfK::DEFAULT,
        None,
    )
}

fn hybrid_step(plan: &ExecutablePlan) -> (&exec::ExecStep, &ir::RestrictedHybridSearchPlan) {
    plan.steps()
        .iter()
        .find_map(|step| match &step.op {
            ExecOp::HybridSearch { plan } => Some((step, plan.as_ref())),
            _ => None,
        })
        .unwrap_or_else(|| panic!("expected a hybrid search step: {:?}", plan.steps()))
}

/// The steps that read `id`'s rows, directly or through other steps.
fn downstream_of(plan: &ExecutablePlan, id: exec::ExecStepId) -> Vec<&exec::ExecStep> {
    let mut reached = vec![id];
    plan.steps()
        .iter()
        .filter(|step| {
            let reads = step
                .dependencies
                .iter()
                .any(|dependency| reached.contains(dependency));
            if reads {
                reached.push(step.id);
            }
            reads
        })
        .collect()
}

#[test]
fn within_steps_lower_to_a_full_input_hybrid_barrier_over_the_input() {
    let nodes = plan_of(docs_within(7, 5));
    let (step, within) = hybrid_step(&nodes);
    let ir::RestrictedHybridSearchPlan::Nodes(plan) = within else {
        panic!("node input ranks nodes: {within:?}");
    };
    assert_eq!(step.schedule, exec::ExecSchedule::Barrier);
    assert_eq!(
        exec::ExecPullCapability::of(&step.op),
        exec::ExecPullCapability::FullInput
    );
    assert_eq!(plan.label().as_ref(), "Doc");
    assert_untouched(plan, 7, 5);
    // The label scan stays the input: a covering source is not rewritten
    // into a hybrid source.
    assert!(matches!(
        first_exec_access(&nodes),
        ExecAccessPlan::Node(ExecNodeAccessPlan::LabelScan { .. })
    ));
    assert!(step.dependencies.iter().all(|dependency| nodes
        .steps()
        .iter()
        .any(|input| input.id == *dependency && matches!(input.op, ExecOp::Access { .. }))));
    assert_no_exec_op_family(&nodes, ExecOpFamily::Order);

    let edges = plan_of(mentions_within(4, 6));
    let (step, within) = hybrid_step(&edges);
    let ir::RestrictedHybridSearchPlan::Edges(plan) = within else {
        panic!("edge input ranks edges: {within:?}");
    };
    assert_eq!(step.schedule, exec::ExecSchedule::Barrier);
    assert_eq!(plan.label().as_ref(), "MENTIONS");
    assert_untouched(plan, 4, 6);

    let scoped = plan_of(g().n_with_label("Org").hybrid_search(
        "Org",
        vector(3),
        text(3),
        3,
        RrfK::new(10).unwrap(),
        Some(PropertyInput::from("acme")),
    ));
    let plan = hybrid_step(&scoped).1.plan();
    assert_eq!(plan.rrf_k(), RrfK::new(10).unwrap());
    let [ir::RankArmRef::Vector(vector_arm), ir::RankArmRef::Text(text_arm)] = plan.arms() else {
        panic!("arms are [vector, text]: {plan:?}");
    };
    assert_eq!(vector_arm.index.tenant, text_arm.index.tenant);
    assert!(
        matches!(&vector_arm.index.tenant, SearchTenantPlan::ScopedValue { property, .. } if property.as_ref() == "org"),
        "{plan:?}"
    );
}

#[test]
fn downstream_windows_never_reach_within_arms() {
    for plan in [
        plan_of(docs_within(10, 10).limit(2usize)),
        plan_of(docs_within(10, 10).range(0usize, 2usize)),
        plan_of(docs_within(10, 10).skip(1usize).limit(1usize)),
        plan_of(mentions_within(10, 10).limit(2usize)),
    ] {
        let (step, within) = hybrid_step(&plan);
        assert_untouched(within.plan(), 10, 10);
        assert!(
            downstream_of(&plan, step.id).iter().any(|consumer| [
                ExecOpFamily::Limit,
                ExecOpFamily::Skip,
                ExecOpFamily::Range
            ]
            .into_iter()
            .any(|family| family.matches(&consumer.op))),
            "the window stays after the fused rows: {:?}",
            plan.steps()
        );
    }

    let exists = plan_of(docs_within(10, 10).exists());
    assert_untouched(hybrid_step(&exists).1.plan(), 10, 10);
}

/// Only an access source's delivered order elides a sort, as for the single
/// prefiltered searches: every order after a prefiltered step stays an
/// explicit sort of its at most `limit` rows.
#[test]
fn orders_after_a_within_step_stay_explicit_sorts() {
    for plan in [
        plan_of(docs_within(5, 5).order_by("$rrf_score", Order::Desc)),
        plan_of(docs_within(5, 5).order_by("$rrf_score", Order::Asc)),
        plan_of(docs_within(5, 5).order_by("name", Order::Asc)),
    ] {
        let (step, _) = hybrid_step(&plan);
        assert!(
            downstream_of(&plan, step.id)
                .iter()
                .any(|consumer| ExecOpFamily::Order.matches(&consumer.op)),
            "{:?}",
            plan.steps()
        );
    }
}

#[test]
fn filters_never_cross_a_within_step() {
    for predicate in [
        Predicate::gt("$rrf_score", 0.01),
        Predicate::eq("name", "graph"),
    ] {
        let plan = plan_of(docs_within(5, 5).where_(predicate.clone()));
        let (step, within) = hybrid_step(&plan);
        assert_untouched(within.plan(), 5, 5);
        assert!(
            downstream_of(&plan, step.id)
                .iter()
                .any(|consumer| ExecOpFamily::Filter.matches(&consumer.op)),
            "{predicate:?} filters the fused rows: {:?}",
            plan.steps()
        );
    }

    // A filter before the step narrows its candidates and stays before it.
    let plan = plan_of(
        g().n_with_label("Doc")
            .where_(Predicate::eq("name", "graph"))
            .hybrid_search("Doc", vector(5), text(5), 5, RrfK::DEFAULT, None),
    );
    let (step, _) = hybrid_step(&plan);
    let downstream = downstream_of(&plan, step.id)
        .into_iter()
        .map(|consumer| consumer.id)
        .collect::<Vec<_>>();
    assert!(
        plan.steps().iter().any(|candidate| candidate.id != step.id
            && !downstream.contains(&candidate.id)
            && ExecOpFamily::Filter.matches(&candidate.op)),
        "the filter stays upstream of the fused rows: {:?}",
        plan.steps()
    );
    assert!(
        !plan
            .steps()
            .iter()
            .any(|candidate| downstream.contains(&candidate.id)
                && ExecOpFamily::Filter.matches(&candidate.op)),
        "the filter must not move after the fused rows: {:?}",
        plan.steps()
    );
}

/// A prefiltered step's literal bound never simplifies a later window: the
/// window stays an op over the fused rows, and the arms keep their counts.
#[test]
fn literal_windows_after_a_within_step_stay_ops() {
    for (plan, family) in [
        (
            plan_of(docs_within(10, 10).limit(50usize)),
            ExecOpFamily::Limit,
        ),
        (
            plan_of(docs_within(10, 10).skip(20usize)),
            ExecOpFamily::Skip,
        ),
    ] {
        let (step, within) = hybrid_step(&plan);
        assert_untouched(within.plan(), 10, 10);
        assert!(
            downstream_of(&plan, step.id)
                .iter()
                .any(|consumer| family.matches(&consumer.op)),
            "{family:?}: {:?}",
            plan.steps()
        );
    }
}

/// Fusion keys rows by ID, so a dedup after a hybrid source plans no
/// distinct.
#[test]
fn a_dedup_after_a_hybrid_source_is_dropped() {
    for plan in [plan_of(docs(5, 5).dedup()), plan_of(mentions(5, 5).dedup())] {
        assert_untouched(hybrid_access(&plan).1, 5, 5);
        assert_no_exec_op_family(&plan, ExecOpFamily::Distinct);
    }
}

/// Every JSON example on the hybrid search guide plans, so the page never
/// shows a request the planner rejects. Examples with a tenant value plan
/// against indexes partitioned by `tenant`.
#[test]
fn hybrid_search_guide_json_examples_plan() {
    let page =
        include_str!("../../../../../../docs/database/helix-db/query-guides/hybrid-search.mdx");
    let examples = page
        .split("```json JSON\n")
        .skip(1)
        .map(|rest| {
            rest.split_once("\n```")
                .expect("JSON example fence is closed")
                .0
        })
        .collect::<Vec<_>>();
    assert_eq!(examples.len(), page.matches("<CodeGroup>").count());
    let indexes = |scope: SearchIndexScope| {
        let key = |property| SearchIndexKey::try_new(ElementKind::Node, "Doc", property).unwrap();
        builtin_label_indexes()
            .with_vector(key("embedding"), scope.clone())
            .with_text(key("body"), scope)
    };
    for example in examples {
        let request = helix_ast::query::QueryRequest::from_json_slice(example.as_bytes())
            .unwrap_or_else(|error| panic!("invalid guide example {example}: {error}"));
        let (query, parameters) = request.into_query();
        let scope = match example.contains("\"tenant_value\"") {
            true => SearchIndexScope::try_new(Some("tenant")).unwrap(),
            false => SearchIndexScope::Unscoped,
        };
        let context = PlannerContext {
            params: parameters
                .into_iter()
                .fold(ParamBindings::default(), |bindings, (name, value)| {
                    bindings.with_query_value(NonEmptyString::new(name).unwrap(), value)
                })
                .into(),
            ..ctx(indexes(scope))
        };
        crate::planning::plan_with_diagnostics(&query, &context)
            .unwrap_or_else(|error| panic!("guide example does not plan: {error}: {example}"));
    }
}

#[test]
fn within_counts_materialize_the_fused_rows() {
    for plan in [
        plan_of(docs_within(5, 5).count()),
        plan_of(docs_within(5, 5).limit(3usize).count()),
        plan_of(docs_within(5, 5).out(None::<&str>).count()),
        plan_of(mentions_within(5, 5).count()),
        plan_of(
            g().n(NodeRef::ids([1, 2]))
                .out(Some("CITES"))
                .hybrid_search("Doc", vector(5), text(5), 5, RrfK::DEFAULT, None)
                .count(),
        ),
    ] {
        assert!(
            matches!(count_plan(&plan), ExecCountPlan::InputRows { .. }),
            "{:?}",
            plan.steps()
        );
        assert_untouched(hybrid_step(&plan).1.plan(), 5, 5);
    }
}

#[test]
fn invalid_within_steps_fail_planning_with_the_arm_or_fusion_code() {
    use helix_ast::error_code::QueryErrorCode as Code;

    let plan = |traversal: Traversal<OnNodes>| {
        let batch = read_batch()
            .var_as("result", traversal)
            .returning(["result"]);
        crate::planning::plan_read_batch(&batch, &ctx(hybrid_indexes()))
            .expect_err("invalid hybrid search must not plan")
    };
    let within = |label: &str, vector, text, limit, tenant: Option<&str>| {
        g().n_with_label(label).hybrid_search(
            label,
            vector,
            text,
            limit,
            RrfK::DEFAULT,
            tenant.map(PropertyInput::from),
        )
    };
    assert_eq!(
        plan(within("Doc", vector(5), text(5), 11, None)),
        PlannerError::InvalidHybridSearch(ir::HybridSearchPlanError::LimitExceedsArms {
            limit: 11,
            arms: 10,
        })
    );
    for (error, code) in [
        (
            plan(within("Doc", vector(801), text(5), 5, None)),
            Code::InvalidSearchResultCount,
        ),
        (
            plan(within("Doc", vector(5), text(0), 5, None)),
            Code::InvalidSearchResultCount,
        ),
        (
            plan(within("Mixed", vector(5), text(5), 5, Some("acme"))),
            Code::InvalidSearchTenant,
        ),
        (
            plan(within("Doc", vector(5), text(5), 5, Some("acme"))),
            Code::InvalidSearchTenant,
        ),
        (
            plan(within("Missing", vector(5), text(5), 5, None)),
            Code::IndexNotFound,
        ),
    ] {
        assert_eq!(error.error_code(), code, "{error:?}");
    }

    let edge_error = crate::planning::plan_read_batch(
        &read_batch()
            .var_as("result", mentions_within(5, 11))
            .returning(["result"]),
        &ctx(hybrid_indexes()),
    )
    .expect_err("an edge limit past its arms must not plan");
    assert_eq!(edge_error.error_code(), Code::InvalidSearchResultCount);
}

#[test]
fn within_parameter_counts_stay_expressions() {
    let plan = plan_of(docs_within(Expr::param("k"), Expr::param("limit")).skip(5000usize));
    let (step, within) = hybrid_step(&plan);
    assert_eq!(within.plan().hard_upper_bound(), None);
    assert!(within
        .plan()
        .arms()
        .iter()
        .all(|arm| matches!(arm.k(), SearchLimitPlan::Expr(_))));
    // No hard bound, so the window stays and the step validates its
    // parameters at run time.
    assert!(
        downstream_of(&plan, step.id)
            .iter()
            .any(|consumer| ExecOpFamily::Skip.matches(&consumer.op)),
        "{:?}",
        plan.steps()
    );
}
