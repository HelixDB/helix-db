//! A text search over its index's whole domain (a label scan, or the lookup
//! of the tenant it searches) runs as the index-wide search: it returns
//! exactly the rows, order and scores of the direct search, and its work does
//! not grow with the size of the scope. An eventual read never returns an
//! element whose queued change moved it out of the scope or deleted it, and
//! still fills `k` past such elements.

use helix_ast::{batch, expr, query, traversal, value};

use super::super::super::ElementRef;
use super::support::*;

/// `docs` `Doc` nodes (body `alpha` for every node and `beta` for even
/// ranks), `docs` `Other` nodes with the same properties, and `TDoc` nodes in
/// tenants `t0` (even ranks) and `t1`.
async fn seed(name: &str, docs: i64) -> (HelixDB, Vec<u64>) {
    let db = test_support::open_db_with_config(
        test_support::in_memory_config(name)
            .with_node_text_index("Doc", "body")
            .with_tenant_text_index("TDoc", "body", "tenant")
            .with_equality_index("TDoc", "tenant"),
    )
    .await;
    let props = |rank: i64| {
        vec![
            (
                "body",
                value::PropertyInput::from(if rank % 2 == 0 { "alpha beta" } else { "alpha" }),
            ),
            (
                "tenant",
                value::PropertyInput::from(if rank % 2 == 0 { "t0" } else { "t1" }),
            ),
        ]
    };
    let ids = if docs == 0 {
        Vec::new()
    } else {
        let write = (0..docs).fold(batch::write_batch(), |write, rank| {
            write
                .var_as(
                    &format!("d{rank}"),
                    traversal::g().add_n("Doc", props(rank)),
                )
                .var_as(
                    &format!("o{rank}"),
                    traversal::g().add_n("Other", props(rank)),
                )
                .var_as(
                    &format!("t{rank}"),
                    traversal::g().add_n("TDoc", props(rank)),
                )
        });
        let created = db
            .query(query::QueryRequest::write(
                write.returning((0..docs).map(|rank| format!("d{rank}"))),
            ))
            .await
            .unwrap();
        (0..docs)
            .map(|rank| created[format!("d{rank}")][0]["$id"].as_u64().unwrap())
            .collect()
    };
    (db, ids)
}

/// The plan of `read` is one index-wide text search access and nothing else.
async fn assert_index_wide(db: &HelixDB, read: &batch::ReadBatch) {
    let plan = plan(db, read).await;
    let [step] = plan.steps() else {
        panic!("expected one search access: {:#?}", plan.steps());
    };
    assert!(
        matches!(
            &step.op,
            exec::ExecOp::Access { plan } if matches!(
                plan.as_ref(),
                exec::ExecAccessPlan::Node(exec::ExecNodeAccessPlan::TextSearch { .. })
            )
        ),
        "{:#?}",
        plan.steps()
    );
}

/// The plan of `read` ranks its scope with a restricted text search.
async fn assert_restricted(db: &HelixDB, read: &batch::ReadBatch) {
    let plan = plan(db, read).await;
    assert!(
        plan.steps()
            .iter()
            .any(|step| matches!(step.op, exec::ExecOp::TextSearch { .. })),
        "{:#?}",
        plan.steps()
    );
}

fn current_ids(rows: &ExecutionValue) -> Vec<u64> {
    let ExecutionValue::Stream(rows) = rows else {
        panic!("search returns rows: {rows:?}");
    };
    rows.iter()
        .map(|row| match row.current {
            Some(ElementRef::Node(id)) => id,
            ref current => panic!("search rows hold a node: {current:?}"),
        })
        .collect()
}

fn text(k: usize) -> traversal::Traversal<traversal::OnNodes> {
    traversal::g()
        .n_with_label("Doc")
        .text_search("Doc", "body", "beta", k, None)
}

/// [`text`] kept restricted: a limit above the label's size passes every
/// row, but stops the scope covering the index.
fn restricted_text(k: usize) -> traversal::Traversal<traversal::OnNodes> {
    traversal::g()
        .n_with_label("Doc")
        .limit(1_000usize)
        .text_search("Doc", "body", "beta", k, None)
}

fn direct_text(k: usize) -> traversal::Traversal<traversal::OnNodes> {
    traversal::g().text_search_nodes("Doc", "body", "beta", k, None)
}

fn tenant_text(tenant: &str) -> traversal::Traversal<traversal::OnNodes> {
    traversal::g()
        .n_with_label_where("TDoc", expr::Predicate::eq("tenant", tenant))
        .text_search(
            "TDoc",
            "body",
            "alpha",
            50,
            Some(value::PropertyValue::from(tenant)),
        )
}

fn restricted_tenant_text(tenant: &str) -> traversal::Traversal<traversal::OnNodes> {
    traversal::g()
        .n_with_label_where("TDoc", expr::Predicate::eq("tenant", tenant))
        .limit(1_000usize)
        .text_search(
            "TDoc",
            "body",
            "alpha",
            50,
            Some(value::PropertyValue::from(tenant)),
        )
}

fn direct_tenant_text(tenant: &str) -> traversal::Traversal<traversal::OnNodes> {
    traversal::g().text_search_nodes(
        "TDoc",
        "body",
        "alpha",
        50,
        Some(value::PropertyValue::from(tenant)),
    )
}

/// Each scoped search returns exactly what the restricted search over the
/// same scope and the direct search return: the same rows in the same order
/// with the same `$score`, equal scores ranked by node ID.
#[tokio::test]
async fn scoped_searches_return_exactly_the_direct_search() {
    let (db, ids) = seed("scoped-search-domain-equivalence", 12).await;
    type Case = (
        &'static str,
        batch::ReadBatch,
        batch::ReadBatch,
        batch::ReadBatch,
        Option<&'static [usize]>,
    );
    let cases: [Case; 4] = [
        // Every even rank scores alike, so the top 3 break ties by node ID.
        (
            "text",
            read(text(3)),
            read(restricted_text(3)),
            read(direct_text(3)),
            Some(&[0, 2, 4]),
        ),
        // `k` above the label's size returns every match.
        (
            "text k above the scope",
            read(text(50)),
            read(restricted_text(50)),
            read(direct_text(50)),
            Some(&[0, 2, 4, 6, 8, 10]),
        ),
        (
            "tenant",
            read(tenant_text("t0")),
            read(restricted_tenant_text("t0")),
            read(direct_tenant_text("t0")),
            None,
        ),
        // A tenant with no documents.
        (
            "empty tenant",
            read(tenant_text("t9")),
            read(restricted_tenant_text("t9")),
            read(direct_tenant_text("t9")),
            Some(&[]),
        ),
    ];
    for (name, scoped, restricted, direct, ranks) in cases {
        assert_index_wide(&db, &scoped).await;
        assert_restricted(&db, &restricted).await;
        let (scoped_rows, _) = run(&db, &scoped, context::ParamBindings::default()).await;
        let (direct_rows, _) = run(&db, &direct, context::ParamBindings::default()).await;
        let scoped_rows = scoped_rows.unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(scoped_rows, direct_rows.unwrap(), "{name}");
        assert!(
            ranks.is_none_or(|ranks| current_ids(&scoped_rows)
                == ranks.iter().map(|rank| ids[*rank]).collect::<Vec<_>>()),
            "{name}: {scoped_rows:?}"
        );

        // The public responses of all three agree.
        let scoped = db.query(query::QueryRequest::read(scoped)).await.unwrap();
        let restricted = db
            .query(query::QueryRequest::read(restricted))
            .await
            .unwrap();
        let direct = db.query(query::QueryRequest::read(direct)).await.unwrap();
        assert_eq!(scoped, restricted, "{name}");
        assert_eq!(scoped, direct, "{name}");
    }

    let (tenant, _) = run(
        &db,
        &read(tenant_text("t0")),
        context::ParamBindings::default(),
    )
    .await;
    assert_eq!(current_ids(&tenant.unwrap()).len(), 6);
}

/// A tenant bound through one parameter in both places keeps the restricted
/// search (the parameter could bind NaN) and returns the direct search.
#[tokio::test]
async fn a_tenant_parameter_searches_the_bound_tenant() {
    let (db, _) = seed("scoped-search-domain-tenant-param", 12).await;
    let search = |tenant: expr::Expr| {
        read(
            traversal::g()
                .n_with_label_where("TDoc", expr::Predicate::eq("tenant", tenant.clone()))
                .text_search_with(
                    "TDoc",
                    "body",
                    "alpha".to_string(),
                    50usize,
                    Some(value::PropertyInput::from(tenant)),
                ),
        )
    };
    let scoped = search(expr::Expr::param("tenant"));
    assert_restricted(&db, &scoped).await;
    for tenant in ["t0", "t1", "t9"] {
        let params = context::ParamBindings::default().with_value(
            test_support::name("tenant"),
            PropertyValue::String(tenant.to_string()),
        );
        let (scoped_rows, _) = run(&db, &scoped, params.clone()).await;
        let (direct_rows, _) = run(&db, &read(direct_tenant_text(tenant)), params).await;
        assert_eq!(scoped_rows.unwrap(), direct_rows.unwrap(), "{tenant}");
    }
}

async fn plan_with_params(
    db: &HelixDB,
    read: &batch::ReadBatch,
    params: context::ParamBindings,
) -> exec::ExecutablePlan {
    let prepared = db
        .planner_context_scoped_prepared(
            params,
            crate::encoding::keys::scope::DataScope::LegacyUnscoped,
        )
        .await
        .unwrap();
    helix_planner::planning::plan_read_batch(read, prepared.context()).unwrap()
}

async fn run_planned(
    db: &HelixDB,
    plan: &exec::ExecutablePlan,
    params: context::ParamBindings,
) -> (
    crate::error::Result<ExecutionValue>,
    super::super::super::pull::metrics::WorkSnapshot,
) {
    let mut ctx = super::super::super::ExecutionContext::new(db, params);
    ctx.enable_request_read_view().await.unwrap();
    let ran = ctx
        .execute_steps(
            plan.steps(),
            plan.execution_order(),
            plan.root(),
            plan.execution_program(),
        )
        .await
        .map(|()| {
            ctx.variables
                .get(&test_support::name("hits"))
                .cloned()
                .expect("the read binds its hits")
        });
    (ran, ctx.pull_work.snapshot())
}

#[tokio::test]
async fn bound_tenant_parameter_plans_as_index_wide_search_with_full_isolation() {
    for (suffix, with_eq_index) in [("with-eq", true), ("without-eq", false)] {
        let mut cfg =
            test_support::in_memory_config(&format!("scoped-search-domain-bound-param-{suffix}"))
                .with_tenant_text_index("TDoc", "body", "tenant");
        if with_eq_index {
            cfg = cfg
                .with_equality_index("TDoc", "tenant")
                .with_edge_equality_index("TCITES", "tenant");
        }
        let db = test_support::open_db_with_config(cfg).await;
        db.install_index_for_tests(index(
            config::TextIndexDefinition::new_edge("TCITES", "body")
                .unwrap()
                .with_tenant_property("tenant")
                .unwrap(),
        ))
        .await
        .unwrap();

        let write_nodes = (0..24_i64).fold(batch::write_batch(), |write, rank| {
            let tenant = if rank % 2 == 0 { "t0" } else { "t1" };
            let body = if rank % 4 == 0 { "alpha beta" } else { "alpha" };
            write.var_as(
                &format!("n{rank}"),
                traversal::g().add_n(
                    "TDoc",
                    vec![
                        ("body", value::PropertyInput::from(body)),
                        ("tenant", value::PropertyInput::from(tenant)),
                    ],
                ),
            )
        });
        let created = db
            .query(query::QueryRequest::write(
                write_nodes.returning(["n0", "n1"]),
            ))
            .await
            .unwrap();
        let from = created["n0"][0]["$id"].as_u64().unwrap();
        let to = created["n1"][0]["$id"].as_u64().unwrap();
        let _edges = add_edges(&db, from, to, &["t0", "t0", "t1", "t1"]).await;

        let node_scoped = read(
            traversal::g()
                .n_with_label_where(
                    "TDoc",
                    expr::Predicate::eq("tenant", expr::Expr::param("tenant")),
                )
                .text_search_with(
                    "TDoc",
                    "body",
                    "alpha".to_string(),
                    50usize,
                    Some(value::PropertyInput::param("tenant")),
                ),
        );
        let edge_scoped = read(
            traversal::g()
                .e_with_label_where(
                    "TCITES",
                    expr::Predicate::eq("tenant", expr::Expr::param("tenant")),
                )
                .text_search_with(
                    "TCITES",
                    "body",
                    "alpha".to_string(),
                    50usize,
                    Some(value::PropertyInput::param("tenant")),
                ),
        );

        for tenant in ["t0", "t1", "t9"] {
            let params = context::ParamBindings::default().with_query_value(
                test_support::name("tenant"),
                query::QueryValue::String(tenant.to_owned()),
            );

            let node_plan = plan_with_params(&db, &node_scoped, params.clone()).await;
            assert!(
                matches!(
                    node_plan.steps(),
                    [step] if matches!(
                        &step.op,
                        exec::ExecOp::Access { plan } if matches!(
                            plan.as_ref(),
                            exec::ExecAccessPlan::Node(exec::ExecNodeAccessPlan::TextSearch { .. })
                        )
                    )
                ),
                "{suffix} {tenant}: {:#?}",
                node_plan.steps()
            );
            let (scoped_rows, scoped_work) = run_planned(&db, &node_plan, params.clone()).await;
            let (direct_rows, direct_work) = run(
                &db,
                &read(direct_tenant_text(tenant)),
                context::ParamBindings::default(),
            )
            .await;
            assert_eq!(
                scoped_rows.unwrap(),
                direct_rows.unwrap(),
                "{suffix} {tenant}"
            );
            assert_eq!(scoped_work.source_visits, 0, "{suffix} {tenant}");
            assert_eq!(scoped_work, direct_work, "{suffix} {tenant}");

            let edge_plan = plan_with_params(&db, &edge_scoped, params.clone()).await;
            assert!(
                matches!(
                    edge_plan.steps(),
                    [step] if matches!(
                        &step.op,
                        exec::ExecOp::Access { plan } if matches!(
                            plan.as_ref(),
                            exec::ExecAccessPlan::Edge(exec::ExecEdgeAccessPlan::TextSearch { .. })
                        )
                    )
                ),
                "{suffix} edge {tenant}: {:#?}",
                edge_plan.steps()
            );
            let (edge_scoped_rows, edge_work) = run_planned(&db, &edge_plan, params).await;
            let edge_direct = read(traversal::g().text_search_edges(
                "TCITES",
                "body",
                "alpha",
                50,
                Some(value::PropertyValue::from(tenant)),
            ));
            let (edge_direct_rows, _) =
                run(&db, &edge_direct, context::ParamBindings::default()).await;
            assert_eq!(
                edge_scoped_rows.unwrap(),
                edge_direct_rows.unwrap(),
                "{suffix} edge {tenant}"
            );
            assert_eq!(edge_work.source_visits, 0, "{suffix} edge {tenant}");

            let public_scoped = db
                .query(
                    query::QueryRequest::read(node_scoped.clone()).with_parameter_value(
                        "tenant",
                        query::QueryValue::String(tenant.to_owned()),
                    ),
                )
                .await
                .unwrap();
            let public_direct = db
                .query(query::QueryRequest::read(read(direct_tenant_text(tenant))))
                .await
                .unwrap();
            assert_eq!(public_scoped, public_direct, "{suffix} public {tenant}");
        }

        let mismatched = read(
            traversal::g()
                .n_with_label_where(
                    "TDoc",
                    expr::Predicate::eq("tenant", expr::Expr::param("filter_tenant")),
                )
                .text_search_with(
                    "TDoc",
                    "body",
                    "alpha".to_string(),
                    50usize,
                    Some(value::PropertyInput::param("search_tenant")),
                ),
        );
        let mismatched_res = db
            .query(
                query::QueryRequest::read(mismatched)
                    .with_parameter_value(
                        "filter_tenant",
                        query::QueryValue::String("t1".to_owned()),
                    )
                    .with_parameter_value(
                        "search_tenant",
                        query::QueryValue::String("t0".to_owned()),
                    ),
            )
            .await
            .unwrap();
        assert_eq!(mismatched_res["hits"], serde_json::json!([]), "{suffix}");

        let null_res = db
            .query(
                query::QueryRequest::read(node_scoped.clone())
                    .with_parameter_value("tenant", query::QueryValue::Null),
            )
            .await
            .unwrap();
        assert_eq!(null_res["hits"], serde_json::json!([]), "{suffix} null");

        db.close().await.unwrap();
    }
}

/// An empty label and deleted nodes give the direct search's answer.
#[tokio::test]
async fn empty_labels_and_deleted_nodes_match_the_direct_search() {
    let (empty, _) = seed("scoped-search-domain-empty", 0).await;
    let (scoped_rows, _) = run(&empty, &read(text(4)), context::ParamBindings::default()).await;
    let (direct_rows, _) = run(
        &empty,
        &read(direct_text(4)),
        context::ParamBindings::default(),
    )
    .await;
    let scoped_rows = scoped_rows.unwrap();
    assert_eq!(scoped_rows, direct_rows.unwrap());
    assert!(current_ids(&scoped_rows).is_empty());

    // An empty scope no longer hides a query text that fails to evaluate:
    // the scoped search fails as the direct search does, where the
    // restricted search returned no rows without evaluating it.
    let search = |source: traversal::Traversal<traversal::OnNodes>| {
        read(source.text_search_with("Doc", "body", expr::Expr::param("q"), 4usize, None))
    };
    let params = context::ParamBindings::default()
        .with_value(test_support::name("q"), PropertyValue::I64(1));
    let scoped = search(traversal::g().n_with_label("Doc"));
    let restricted = search(traversal::g().n_with_label("Doc").limit(1_000usize));
    let direct = read(traversal::g().text_search_nodes_with(
        "Doc",
        "body",
        expr::Expr::param("q"),
        4usize,
        None,
    ));
    assert_index_wide(&empty, &scoped).await;
    assert_restricted(&empty, &restricted).await;
    let (scoped_rows, _) = run(&empty, &scoped, params.clone()).await;
    let (restricted_rows, _) = run(&empty, &restricted, params.clone()).await;
    let (direct_rows, _) = run(&empty, &direct, params).await;
    assert!(scoped_rows.is_err() && direct_rows.is_err());
    assert!(current_ids(&restricted_rows.unwrap()).is_empty());

    let (db, ids) = seed("scoped-search-domain-deleted", 12).await;
    db.query(query::QueryRequest::write(
        batch::write_batch()
            .var_as("gone", traversal::g().n(vec![ids[0], ids[2]]).drop())
            .returning(Vec::<String>::new()),
    ))
    .await
    .unwrap();
    let (scoped_rows, _) = run(&db, &read(text(50)), context::ParamBindings::default()).await;
    let (direct_rows, _) = run(
        &db,
        &read(direct_text(50)),
        context::ParamBindings::default(),
    )
    .await;
    let scoped_rows = scoped_rows.unwrap();
    assert_eq!(scoped_rows, direct_rows.unwrap());
    assert_eq!(
        current_ids(&scoped_rows),
        [4_usize, 6, 8, 10].map(|rank| ids[rank]).to_vec()
    );
}

/// The scoped search does the direct search's work, whatever the size of
/// the label: it visits no source row, where the label scan it replaced
/// visited one per node.
#[tokio::test]
async fn scoped_search_work_does_not_grow_with_the_label() {
    for docs in [12, 240] {
        let (db, _) = seed(&format!("scoped-search-domain-work-{docs}"), docs).await;
        for (scoped, direct) in [
            (read(text(3)), read(direct_text(3))),
            (read(tenant_text("t0")), read(direct_tenant_text("t0"))),
        ] {
            let (_, scoped_work) = run(&db, &scoped, context::ParamBindings::default()).await;
            let (_, direct_work) = run(&db, &direct, context::ParamBindings::default()).await;
            assert_eq!(scoped_work, direct_work, "{docs}");
            assert_eq!(scoped_work.source_visits, 0, "{docs}");
        }
    }
}

/// Creates one `label` node per `(body, tenant)`, returning their IDs.
async fn add_nodes(db: &HelixDB, label: &str, nodes: &[(&str, &str)]) -> Vec<u64> {
    let created = write(
        db,
        nodes
            .iter()
            .enumerate()
            .fold(batch::write_batch(), |write, (rank, (body, tenant))| {
                write.var_as(
                    &format!("n{rank}"),
                    traversal::g().add_n(
                        label,
                        vec![
                            ("body", value::PropertyInput::from(*body)),
                            ("tenant", value::PropertyInput::from(*tenant)),
                        ],
                    ),
                )
            })
            .returning((0..nodes.len()).map(|rank| format!("n{rank}"))),
    )
    .await;
    (0..nodes.len())
        .map(|rank| created[format!("n{rank}")][0]["$id"].as_u64().unwrap())
        .collect()
}

/// Creates one `TCITES` edge from `from` to `to` with body `alpha` per
/// tenant, returning their IDs.
async fn add_edges(db: &HelixDB, from: u64, to: u64, tenants: &[&str]) -> Vec<u64> {
    let created = write(
        db,
        tenants
            .iter()
            .enumerate()
            .fold(batch::write_batch(), |write, (rank, tenant)| {
                write.var_as(
                    &format!("e{rank}"),
                    traversal::g().n(from).add_e(
                        "TCITES",
                        to,
                        vec![
                            ("body", value::PropertyInput::from("alpha")),
                            ("tenant", value::PropertyInput::from(*tenant)),
                        ],
                    ),
                )
            })
            .returning((0..tenants.len()).map(|rank| format!("e{rank}"))),
    )
    .await;
    (0..tenants.len())
        .map(|rank| created[format!("e{rank}")][0]["$id"].as_u64().unwrap())
        .collect()
}

/// The count `counted` returns at `consistency`.
async fn count_of(
    db: &HelixDB,
    counted: traversal::Traversal<traversal::Terminal>,
    consistency: query::SearchConsistency,
) -> serde_json::Value {
    let request = query::QueryRequest::read(read(counted))
        .with_search_consistency(consistency)
        .unwrap();
    db.query(request).await.unwrap()["hits"].clone()
}

/// The plan of `read` is one count over a text search's hits.
async fn assert_text_search_count(db: &HelixDB, read: &batch::ReadBatch) {
    let plan = plan(db, read).await;
    let [step] = plan.steps() else {
        panic!("expected one count step: {:#?}", plan.steps());
    };
    assert!(
        matches!(
            &step.op,
            exec::ExecOp::Count { plan } if matches!(
                plan.as_ref(),
                exec::ExecCountPlan::NodeTextSearch(_) | exec::ExecCountPlan::EdgeTextSearch(_)
            )
        ),
        "{:#?}",
        plan.steps()
    );
}

fn tdoc_text(
    source: traversal::Traversal<traversal::OnNodes>,
    tenant: &str,
    k: usize,
) -> traversal::Traversal<traversal::OnNodes> {
    source.text_search(
        "TDoc",
        "body",
        "alpha",
        k,
        Some(value::PropertyValue::from(tenant)),
    )
}

/// The tenant lookup's index-wide search, its restricted search and the
/// direct search of `tenant`.
fn tenant_searches(tenant: &str, k: usize) -> [traversal::Traversal<traversal::OnNodes>; 3] {
    let lookup =
        || traversal::g().n_with_label_where("TDoc", expr::Predicate::eq("tenant", tenant));
    [
        tdoc_text(lookup(), tenant, k),
        tdoc_text(lookup().limit(1_000usize), tenant, k),
        traversal::g().text_search_nodes(
            "TDoc",
            "body",
            "alpha",
            k,
            Some(value::PropertyValue::from(tenant)),
        ),
    ]
}

/// A tenant change the eventual read does not overlay leaves the node's
/// document in its old partition. The tenant's index-wide search drops it
/// and fills `k` past it, answering exactly as the equality lookup's
/// restricted search and the direct search do, at both consistencies.
#[tokio::test]
async fn eventual_tenant_searches_drop_nodes_moved_to_another_tenant() {
    let db = open_queued(
        "scoped-search-eventual-tenant",
        unpublished(),
        [
            index(
                config::TextIndexDefinition::new_node("TDoc", "body")
                    .unwrap()
                    .with_tenant_property("tenant")
                    .unwrap(),
            ),
            index(config::SecondaryIndexDefinition::node_equality("TDoc", "tenant").unwrap()),
        ],
    )
    .await;
    let ids = add_nodes(
        &db,
        "TDoc",
        &[
            ("alpha", "t0"),
            ("alpha", "t0"),
            ("alpha", "t0"),
            ("alpha", "t0"),
            ("alpha", "t1"),
        ],
    )
    .await;
    publish(&db, QueueFamily::Text).await;
    write(
        &db,
        batch::write_batch().var_as(
            "moved",
            traversal::g().n(ids[0]).set_property("tenant", "t1"),
        ),
    )
    .await;

    let [scoped, ..] = tenant_searches("t0", 2);
    assert_index_wide(&db, &read(scoped)).await;
    let [_, restricted, _] = tenant_searches("t0", 2);
    assert_restricted(&db, &read(restricted)).await;
    // The moved node ranked first in `t0`; every search skips it and fills
    // `k` from the next.
    for consistency in [
        query::SearchConsistency::Strong,
        query::SearchConsistency::Eventual,
    ] {
        for (shape, search) in ["index-wide", "restricted", "direct"]
            .into_iter()
            .zip(tenant_searches("t0", 2))
        {
            assert_eq!(
                hit_ids(&db, search, consistency).await.unwrap(),
                [ids[1], ids[2]],
                "{shape} {consistency:?}"
            );
        }
    }
    // The move is still queued: a strong read of `t1` overlays it, and an
    // eventual one serves `t1` as published, without the moved node.
    for (consistency, expected) in [
        (query::SearchConsistency::Strong, vec![ids[0], ids[4]]),
        (query::SearchConsistency::Eventual, vec![ids[4]]),
    ] {
        for (shape, search) in ["index-wide", "restricted", "direct"]
            .into_iter()
            .zip(tenant_searches("t1", 50))
        {
            assert_eq!(
                hit_ids(&db, search, consistency).await.unwrap(),
                expected,
                "{shape} {consistency:?}"
            );
        }
    }

    // Once published, both consistencies agree.
    publish(&db, QueueFamily::Text).await;
    for consistency in [
        query::SearchConsistency::Strong,
        query::SearchConsistency::Eventual,
    ] {
        let [scoped, ..] = tenant_searches("t0", 50);
        assert_eq!(
            hit_ids(&db, scoped, consistency).await.unwrap(),
            [ids[1], ids[2], ids[3]],
            "{consistency:?}"
        );
    }
    db.close().await.unwrap();
}

/// The label scan's index-wide search, its restricted search and the direct
/// search of `Doc` for `beta`.
fn label_searches(k: usize) -> [traversal::Traversal<traversal::OnNodes>; 3] {
    [text(k), restricted_text(k), direct_text(k)]
}

/// A relabel or delete the eventual read does not overlay leaves the node's
/// published document in the label's index. The label's index-wide search
/// drops it and fills `k` past it; a node still in the label keeps its
/// published text, as the restricted search ranks it.
#[tokio::test]
async fn eventual_label_searches_drop_relabelled_and_deleted_nodes() {
    let db = open_queued(
        "scoped-search-eventual-label",
        unpublished(),
        [config::TextIndexDefinition::new_node("Doc", "body").unwrap()].map(index),
    )
    .await;
    let ids = add_nodes(&db, "Doc", &[("beta", "t0"); 7]).await;
    publish(&db, QueueFamily::Text).await;
    write(
        &db,
        batch::write_batch()
            .var_as(
                "relabelled",
                traversal::g().n(ids[0]).set_property("$label", "Other"),
            )
            .var_as("deleted", traversal::g().n(ids[2]).drop())
            .var_as(
                "rewritten",
                traversal::g().n(ids[1]).set_property("body", "gamma"),
            ),
    )
    .await;

    // The relabelled and deleted nodes rank first and third as published.
    for (consistency, expected) in [
        (query::SearchConsistency::Strong, [3, 4, 5]),
        // The rewritten node stays in the label, so the eventual read ranks
        // its published body.
        (query::SearchConsistency::Eventual, [1, 3, 4]),
    ] {
        for (shape, search) in ["index-wide", "restricted", "direct"]
            .into_iter()
            .zip(label_searches(3))
        {
            assert_eq!(
                hit_ids(&db, search, consistency).await.unwrap(),
                expected.map(|rank| ids[rank]),
                "{shape} {consistency:?}"
            );
        }
    }
    db.close().await.unwrap();
}

/// Deletes past the suppression limit: a strong index-wide search fails with
/// retryable backpressure, as the direct search does, where the restricted
/// search answers. An eventual search overlays only the limit's worth, drops
/// the deleted nodes it serves as published and fills `k` past them.
#[tokio::test]
async fn deletes_past_the_suppression_limit_fail_strong_and_refill_eventual_searches() {
    let db = open_queued(
        "scoped-search-suppressed-deletes",
        config::IndexOperationQueueTuning::default()
            .with_max_suppressed_search_results_for_tests(1),
        [config::TextIndexDefinition::new_node("Doc", "body").unwrap()].map(index),
    )
    .await;
    let ids = add_nodes(&db, "Doc", &[("beta", "t0"); 6]).await;
    publish(&db, QueueFamily::Text).await;
    write(
        &db,
        batch::write_batch().var_as("deleted", traversal::g().n(ids[..3].to_vec()).drop()),
    )
    .await;

    let [scoped, restricted, direct] = label_searches(3);
    assert_index_wide(&db, &read(text(3))).await;
    for (shape, search) in [("index-wide", scoped), ("direct", direct)] {
        let error = hit_ids(&db, search, query::SearchConsistency::Strong)
            .await
            .expect_err("a strong search past the suppression limit does not answer");
        assert!(error.is_index_backpressure(), "{shape}: {error}");
    }
    assert_eq!(
        hit_ids(&db, restricted, query::SearchConsistency::Strong)
            .await
            .unwrap(),
        ids[3..]
    );
    for (shape, search) in ["index-wide", "restricted", "direct"]
        .into_iter()
        .zip(label_searches(3))
    {
        assert_eq!(
            hit_ids(&db, search, query::SearchConsistency::Eventual)
                .await
                .unwrap(),
            ids[3..],
            "{shape}"
        );
    }

    // The retry succeeds once the deletes are published.
    publish(&db, QueueFamily::Text).await;
    for consistency in [
        query::SearchConsistency::Strong,
        query::SearchConsistency::Eventual,
    ] {
        for (shape, search) in ["index-wide", "restricted", "direct"]
            .into_iter()
            .zip(label_searches(3))
        {
            assert_eq!(
                hit_ids(&db, search, consistency).await.unwrap(),
                ids[3..],
                "{shape} {consistency:?}"
            );
        }
    }
    db.close().await.unwrap();
}

/// The tenant lookup's and the label scan's index-wide edge searches, the
/// restricted search and the direct search of `tenant`.
fn edge_searches(tenant: &str, k: usize) -> [traversal::Traversal<traversal::OnEdges>; 4] {
    let search = |source: traversal::Traversal<traversal::OnEdges>| {
        source.text_search(
            "TCITES",
            "body",
            "alpha",
            k,
            Some(value::PropertyValue::from(tenant)),
        )
    };
    let lookup =
        || traversal::g().e_with_label_where("TCITES", expr::Predicate::eq("tenant", tenant));
    [
        search(lookup()),
        search(traversal::g().e_with_label("TCITES")),
        search(lookup().limit(1_000usize)),
        traversal::g().text_search_edges(
            "TCITES",
            "body",
            "alpha",
            k,
            Some(value::PropertyValue::from(tenant)),
        ),
    ]
}

/// Edges moved to another tenant or deleted without an overlay are dropped
/// from every eventual edge search, which fills `k` past them.
#[tokio::test]
async fn eventual_edge_searches_drop_moved_and_deleted_edges() {
    let db = open_queued(
        "scoped-search-eventual-edges",
        unpublished(),
        [
            index(
                config::TextIndexDefinition::new_edge("TCITES", "body")
                    .unwrap()
                    .with_tenant_property("tenant")
                    .unwrap(),
            ),
            index(config::SecondaryIndexDefinition::edge_equality("TCITES", "tenant").unwrap()),
        ],
    )
    .await;
    let [from, to] = add_nodes(&db, "Paper", &[("", "t0"), ("", "t0")])
        .await
        .try_into()
        .unwrap();
    let ids = add_edges(&db, from, to, &["t0", "t0", "t0", "t0", "t1"]).await;
    publish(&db, QueueFamily::Text).await;
    write(
        &db,
        batch::write_batch()
            .var_as(
                "moved",
                traversal::g().e(ids[0]).set_property("tenant", "t1"),
            )
            .var_as("deleted", traversal::g().e(ids[1]).drop()),
    )
    .await;

    // The lookup and the label scan both cover `t0`, so each plans as the
    // index-wide search.
    for search in edge_searches("t0", 2).into_iter().take(2) {
        let plan = plan(&db, &read(search)).await;
        assert!(
            matches!(
                plan.steps(),
                [step] if matches!(
                    &step.op,
                    exec::ExecOp::Access { plan } if matches!(
                        plan.as_ref(),
                        exec::ExecAccessPlan::Edge(exec::ExecEdgeAccessPlan::TextSearch { .. })
                    )
                )
            ),
            "{:#?}",
            plan.steps()
        );
    }
    let shapes = ["lookup", "label", "restricted", "direct"];
    for consistency in [
        query::SearchConsistency::Strong,
        query::SearchConsistency::Eventual,
    ] {
        for (shape, search) in shapes.into_iter().zip(edge_searches("t0", 2)) {
            assert_eq!(
                hit_ids(&db, search, consistency).await.unwrap(),
                [ids[2], ids[3]],
                "{shape} {consistency:?}"
            );
        }
    }
    for (consistency, expected) in [
        (query::SearchConsistency::Strong, vec![ids[0], ids[4]]),
        (query::SearchConsistency::Eventual, vec![ids[4]]),
    ] {
        for (shape, search) in shapes.into_iter().zip(edge_searches("t1", 50)) {
            assert_eq!(
                hit_ids(&db, search, consistency).await.unwrap(),
                expected,
                "{shape} {consistency:?}"
            );
        }
    }
    db.close().await.unwrap();
}

/// A count over a text search counts the search's hits, so an eventual
/// count drops the elements moved to another tenant, deleted or stripped of
/// the indexed property since publication, and fills `k` past them: it
/// counts exactly the rows the same search returns, at both consistencies.
#[tokio::test]
async fn eventual_text_search_counts_drop_moved_deleted_and_unindexed_nodes() {
    let db = open_queued(
        "scoped-search-eventual-node-counts",
        unpublished(),
        [
            index(
                config::TextIndexDefinition::new_node("TDoc", "body")
                    .unwrap()
                    .with_tenant_property("tenant")
                    .unwrap(),
            ),
            index(config::SecondaryIndexDefinition::node_equality("TDoc", "tenant").unwrap()),
        ],
    )
    .await;
    let mut nodes = vec![("alpha", "t0"); 6];
    nodes.push(("alpha", "t1"));
    let ids = add_nodes(&db, "TDoc", &nodes).await;
    publish(&db, QueueFamily::Text).await;
    write(
        &db,
        batch::write_batch()
            .var_as(
                "moved",
                traversal::g().n(ids[0]).set_property("tenant", "t1"),
            )
            .var_as("deleted", traversal::g().n(ids[1]).drop())
            .var_as(
                "unindexed",
                traversal::g().n(ids[2]).remove_property("body"),
            ),
    )
    .await;

    // The tenant lookup's index-wide search and the direct search.
    let searches = |tenant: &str, k: usize| {
        let [lookup, _, direct] = tenant_searches(tenant, k);
        [lookup, direct]
    };
    for search in searches("t0", 3) {
        assert_text_search_count(&db, &read(search.count())).await;
    }
    for consistency in [
        query::SearchConsistency::Strong,
        query::SearchConsistency::Eventual,
    ] {
        // The three changed nodes ranked first in `t0` as published; `k`
        // below, at and above what remains.
        for (k, expected) in [(2, &ids[3..5]), (3, &ids[3..6]), (50, &ids[3..6])] {
            for (shape, search) in ["index-wide", "direct"].into_iter().zip(searches("t0", k)) {
                assert_eq!(
                    hit_ids(&db, search.clone(), consistency).await.unwrap(),
                    expected,
                    "{shape} {consistency:?} k={k}"
                );
                assert_eq!(
                    count_of(&db, search.count(), consistency).await,
                    serde_json::json!(expected.len()),
                    "{shape} {consistency:?} k={k}"
                );
            }
        }
    }
    // A strong count of `t1` overlays the queued move; an eventual one
    // serves `t1` as published, without the moved node.
    for (consistency, expected) in [
        (query::SearchConsistency::Strong, 2),
        (query::SearchConsistency::Eventual, 1),
    ] {
        for (shape, search) in ["index-wide", "direct"].into_iter().zip(searches("t1", 50)) {
            assert_eq!(
                count_of(&db, search.count(), consistency).await,
                serde_json::json!(expected),
                "{shape} {consistency:?}"
            );
        }
    }
    db.close().await.unwrap();
}

/// [`eventual_text_search_counts_drop_moved_deleted_and_unindexed_nodes`]
/// for edges: an edge text-search count drops the edges moved to another
/// tenant, deleted or stripped of the indexed property, and fills `k`.
#[tokio::test]
async fn eventual_text_search_counts_drop_moved_deleted_and_unindexed_edges() {
    let db = open_queued(
        "scoped-search-eventual-edge-counts",
        unpublished(),
        [
            index(
                config::TextIndexDefinition::new_edge("TCITES", "body")
                    .unwrap()
                    .with_tenant_property("tenant")
                    .unwrap(),
            ),
            index(config::SecondaryIndexDefinition::edge_equality("TCITES", "tenant").unwrap()),
        ],
    )
    .await;
    let [from, to] = add_nodes(&db, "Paper", &[("", "t0"), ("", "t0")])
        .await
        .try_into()
        .unwrap();
    let ids = add_edges(&db, from, to, &["t0", "t0", "t0", "t0", "t0", "t0", "t1"]).await;
    publish(&db, QueueFamily::Text).await;
    write(
        &db,
        batch::write_batch()
            .var_as(
                "moved",
                traversal::g().e(ids[0]).set_property("tenant", "t1"),
            )
            .var_as("deleted", traversal::g().e(ids[1]).drop())
            .var_as(
                "unindexed",
                traversal::g().e(ids[2]).remove_property("body"),
            ),
    )
    .await;

    // The tenant lookup's and the label scan's index-wide searches and the
    // direct search.
    let searches = |tenant: &str, k: usize| {
        let [lookup, label, _, direct] = edge_searches(tenant, k);
        [lookup, label, direct]
    };
    let shapes = ["lookup", "label", "direct"];
    for search in searches("t0", 3) {
        assert_text_search_count(&db, &read(search.count())).await;
    }
    for consistency in [
        query::SearchConsistency::Strong,
        query::SearchConsistency::Eventual,
    ] {
        for (k, expected) in [(2, &ids[3..5]), (3, &ids[3..6]), (50, &ids[3..6])] {
            for (shape, search) in shapes.into_iter().zip(searches("t0", k)) {
                assert_eq!(
                    hit_ids(&db, search.clone(), consistency).await.unwrap(),
                    expected,
                    "{shape} {consistency:?} k={k}"
                );
                assert_eq!(
                    count_of(&db, search.count(), consistency).await,
                    serde_json::json!(expected.len()),
                    "{shape} {consistency:?} k={k}"
                );
            }
        }
    }
    for (consistency, expected) in [
        (query::SearchConsistency::Strong, 2),
        (query::SearchConsistency::Eventual, 1),
    ] {
        for (shape, search) in shapes.into_iter().zip(searches("t1", 50)) {
            assert_eq!(
                count_of(&db, search.count(), consistency).await,
                serde_json::json!(expected),
                "{shape} {consistency:?}"
            );
        }
    }
    db.close().await.unwrap();
}
