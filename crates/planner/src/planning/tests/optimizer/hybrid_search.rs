//! End-to-end planning of hybrid search sources.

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
