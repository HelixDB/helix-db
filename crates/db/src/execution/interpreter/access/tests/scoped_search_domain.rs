//! A text search over its index's whole domain (a label scan, or the lookup
//! of the tenant it searches) runs as the index-wide search: it returns
//! exactly the rows, order and scores of the direct search, and its work does
//! not grow with the size of the scope.

use helix_ast::{batch, expr, query, traversal, value};
use helix_planner::planning;

use super::super::super::{ElementRef, ExecutionContext};
use super::support::*;
use crate::encoding::keys::scope::DataScope;
use crate::error::Result;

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

fn read(traversal: traversal::Traversal<impl traversal::TraversalState>) -> batch::ReadBatch {
    batch::read_batch()
        .var_as("hits", traversal)
        .returning(["hits"])
}

async fn plan(db: &HelixDB, read: &batch::ReadBatch) -> exec::ExecutablePlan {
    let prepared = db
        .planner_context_scoped_prepared(
            context::ParamBindings::default(),
            DataScope::LegacyUnscoped,
        )
        .await
        .unwrap();
    planning::plan_read_batch(read, prepared.context()).unwrap()
}

/// Runs `read`, returning its rows and the work the run counted.
async fn run(
    db: &HelixDB,
    read: &batch::ReadBatch,
    params: context::ParamBindings,
) -> (
    Result<ExecutionValue>,
    crate::execution::interpreter::pull::metrics::WorkSnapshot,
) {
    let plan = plan(db, read).await;
    let mut ctx = ExecutionContext::new(db, params);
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
