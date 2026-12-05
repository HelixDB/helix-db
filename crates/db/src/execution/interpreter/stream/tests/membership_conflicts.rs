//! Write-transaction conflicts of node index membership.
//!
//! A membership that decides nodes from `$label` rows inside a write
//! transaction depends on each decided node's row, not on the whole label
//! row. A concurrent commit that creates, deletes, or updates another node of
//! the label leaves the transaction free to commit; one that changes a
//! decided node, present in the snapshot or not, aborts it. Label-wide reads
//! (counts and scans) keep the whole-row dependency.
//!
//! Every race runs the first transaction up to its commit, commits the
//! second in between, and then commits the first.

use helix_ast::{batch, traversal, value::PropertyInput};

use super::super::super::{ExecutionContext, ReturnedValue};
use super::support::*;
use crate::encoding::keys::scope::{DataScope, TenantId};
use crate::index_lifecycle::graph_mutation::GraphEntity;
use crate::index_lifecycle::repository::{LabelRowLayout, LayoutView as _};

/// Nodes of one scope: `Attribute`s with kind `B` and `A`, a second kind-`A`
/// `Attribute` no race streams, and a `Note` with kind `B`.
struct Graph {
    db: crate::HelixDB,
    scope: DataScope,
    kind_b: u64,
    kind_a: u64,
    bystander: u64,
    note: u64,
}

fn tenant() -> DataScope {
    DataScope::Tenant(TenantId::from_u128(42))
}

async fn open(name: &str) -> crate::HelixDB {
    // Every store is in memory and private to its handle.
    test_support::open_db_with_config(
        test_support::in_memory_config(name).with_equality_index("Attribute", "kind"),
    )
    .await
}

fn write_context(db: &crate::HelixDB, scope: DataScope) -> ExecutionContext<'_> {
    ExecutionContext::new_scoped(db, context::ParamBindings::default(), scope)
}

async fn mutate(
    ctx: &mut ExecutionContext<'_>,
    plan: exec::ExecMutationPlan,
    input: &[u64],
) -> Vec<ExecutionRow> {
    let ExecutionValue::Stream(streamed) = ctx
        .execute_op(
            &exec::ExecOp::Mutation { plan },
            ExecutionValue::Stream(rows(input)),
        )
        .await
        .unwrap()
    else {
        panic!("mutations stream their rows");
    };
    streamed
}

fn add_node(label: &str, kind: Option<&str>) -> exec::ExecMutationPlan {
    exec::ExecMutationPlan::AddNodeSource {
        label: name(label),
        properties: test_support::assignments(
            kind.map(|kind| ("kind", PropertyValue::from(kind)))
                .into_iter()
                .collect(),
        ),
    }
}

/// Creates one node in its own committed transaction.
async fn create(db: &crate::HelixDB, scope: DataScope, label: &str, kind: Option<&str>) -> u64 {
    let mut ctx = write_context(db, scope);
    ctx.enable_request_write_scope().await.unwrap();
    let created = row_ids(mutate(&mut ctx, add_node(label, kind), &[]).await);
    ctx.commit_request_write_scope().await.unwrap();
    let [id] = created[..] else {
        panic!("one created node");
    };
    id
}

/// A fresh store holding one scope's [`Graph`], so each race starts from the
/// same nodes.
async fn fresh(scope: DataScope) -> Graph {
    graph(open("membership-conflicts").await, scope).await
}

async fn graph(db: crate::HelixDB, scope: DataScope) -> Graph {
    Graph {
        kind_b: create(&db, scope, "Attribute", Some("B")).await,
        kind_a: create(&db, scope, "Attribute", Some("A")).await,
        bystander: create(&db, scope, "Attribute", Some("A")).await,
        note: create(&db, scope, "Note", Some("B")).await,
        db,
        scope,
    }
}

/// `kind == "B"`, decided by the `Attribute.kind` index: `Attribute` nodes
/// outside the set are dropped and other nodes evaluate the predicate, both
/// from the `Attribute` label row.
fn evaluate_outside() -> exec::ExecOp {
    let op = membership(kind_equality(literal("B")), Predicate::eq("kind", "B"));
    let exec::ExecOp::IndexMembership { plan } = &op else {
        unreachable!("membership helper builds membership");
    };
    assert!(matches!(
        plan.set,
        exec::ExecNodeMembershipSet::Index {
            outside_label: ir::NodeMembershipOutsideLabel::Evaluate,
            ..
        }
    ));
    op
}

/// `$label == "Attribute"`, decided by the label row alone.
fn labels() -> exec::ExecOp {
    label_membership(Predicate::eq("$label", "Attribute"), None)
}

/// A commit made while the first transaction is open.
#[derive(Debug, Clone, Copy)]
enum Concurrent {
    /// Creates a node of the label that no race streams.
    CreateUnrelated,
    /// Deletes the node.
    Delete(u64),
    /// Sets a property of the node: `$label` relabels it.
    Set(u64, &'static str, &'static str),
    /// Puts the node's row directly, as a create of that ID would.
    PutRow(u64),
    /// Relabels the node and sets its `kind` in one commit.
    RelabelWithKind(u64, &'static str, &'static str),
}

impl Concurrent {
    async fn commit(self, db: &crate::HelixDB, scope: DataScope) {
        let set = |property, value| exec::ExecMutationPlan::SetProperty {
            name: name(property),
            value: ir::PropertyInputPlan::Value(PropertyValue::from(value)),
        };
        let (plan, input) = match self {
            Self::CreateUnrelated => (add_node("Attribute", Some("A")), None),
            Self::Delete(id) => (exec::ExecMutationPlan::Drop, Some(id)),
            Self::Set(id, property, value) => (set(property, value), Some(id)),
            Self::RelabelWithKind(id, label, kind) => {
                let mut ctx = write_context(db, scope);
                ctx.enable_request_write_scope().await.unwrap();
                mutate(&mut ctx, set("$label", label), &[id]).await;
                mutate(&mut ctx, set("kind", kind), &[id]).await;
                ctx.commit_request_write_scope().await.unwrap();
                return;
            }
            Self::PutRow(id) => {
                let row =
                    crate::index_lifecycle::graph_mutation::CanonicalPropertyRow::new(Vec::new());
                db.inner_db()
                    .put(GraphEntity::node(id).property_key(scope), row.encoded())
                    .await
                    .unwrap();
                return;
            }
        };
        let mut ctx = write_context(db, scope);
        ctx.enable_request_write_scope().await.unwrap();
        mutate(&mut ctx, plan, &Vec::from_iter(input)).await;
        ctx.commit_request_write_scope().await.unwrap();
    }
}

/// Whether the first transaction committed or lost to a conflict.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome {
    Committed,
    Conflict,
}

/// A concurrent commit, built from the race's graph, and the first
/// transaction's expected outcome.
type Race = (fn(&Graph) -> Concurrent, Outcome);

/// Commits the first transaction after a write of its own, and reports how
/// its commit ended.
async fn finish(ctx: &mut ExecutionContext<'_>) -> Outcome {
    mutate(ctx, add_node("Group", None), &[]).await;
    match ctx.commit_request_write_scope().await {
        Ok(()) => Outcome::Committed,
        Err(error) if error.is_transaction_conflict() => Outcome::Conflict,
        Err(error) => panic!("unexpected commit error: {error}"),
    }
}

/// Runs `op` eagerly over `input` in a write transaction, races `concurrent`
/// against it, and returns the kept node IDs and the first commit's outcome.
async fn race(
    graph: &Graph,
    op: &exec::ExecOp,
    input: &[u64],
    concurrent: Concurrent,
) -> (Vec<u64>, Outcome) {
    let mut ctx = write_context(&graph.db, graph.scope);
    ctx.enable_request_write_scope().await.unwrap();
    let ExecutionValue::Stream(kept) = ctx
        .execute_op(op, ExecutionValue::Stream(rows(input)))
        .await
        .unwrap()
    else {
        panic!("membership streams its rows");
    };
    concurrent.commit(&graph.db, graph.scope).await;
    (row_ids(kept), finish(&mut ctx).await)
}

/// The eager operator, in either scope: only changes to decided nodes
/// conflict.
#[tokio::test]
async fn evaluate_memberships_depend_on_decided_nodes_not_the_label_row() {
    let cases: [Race; 7] = [
        (|_| Concurrent::CreateUnrelated, Outcome::Committed),
        (
            |graph| Concurrent::Set(graph.bystander, "title", "touched"),
            Outcome::Committed,
        ),
        (
            |graph| Concurrent::Delete(graph.bystander),
            Outcome::Committed,
        ),
        // `kind_a` is dropped by the label row without reading its record,
        // so only its marked row ties these to the first transaction.
        (|graph| Concurrent::Delete(graph.kind_a), Outcome::Conflict),
        (
            |graph| Concurrent::Set(graph.kind_a, "$label", "Note"),
            Outcome::Conflict,
        ),
        (
            |graph| Concurrent::Set(graph.kind_a, "kind", "B"),
            Outcome::Conflict,
        ),
        (|graph| Concurrent::Delete(graph.note), Outcome::Conflict),
    ];
    for scope in [DataScope::LegacyUnscoped, tenant()] {
        for (concurrent, outcome) in cases {
            let graph = fresh(scope).await;
            let concurrent = concurrent(&graph);
            assert_eq!(
                race(
                    &graph,
                    &evaluate_outside(),
                    &[graph.kind_a, graph.note, graph.kind_b],
                    concurrent
                )
                .await,
                (vec![graph.note, graph.kind_b], outcome),
                "{scope:?} {concurrent:?}"
            );
            graph.db.close().await.unwrap();
        }
    }
}

/// Every node a `Labels` set decides depends on its row, a node absent from
/// the snapshot included.
#[tokio::test]
async fn label_set_memberships_depend_on_decided_nodes_not_the_label_row() {
    const ABSENT: u64 = 1 << 40;
    let cases: [Race; 6] = [
        (|_| Concurrent::CreateUnrelated, Outcome::Committed),
        (
            |graph| Concurrent::Delete(graph.bystander),
            Outcome::Committed,
        ),
        (|graph| Concurrent::Delete(graph.kind_a), Outcome::Conflict),
        (
            |graph| Concurrent::Set(graph.note, "$label", "Attribute"),
            Outcome::Conflict,
        ),
        (|graph| Concurrent::Delete(graph.note), Outcome::Conflict),
        (|_| Concurrent::PutRow(ABSENT), Outcome::Conflict),
    ];
    for (concurrent, outcome) in cases {
        let graph = fresh(DataScope::LegacyUnscoped).await;
        let concurrent = concurrent(&graph);
        assert_eq!(
            race(
                &graph,
                &labels(),
                &[graph.kind_a, graph.note, ABSENT],
                concurrent
            )
            .await,
            (vec![graph.kind_a], outcome),
            "{concurrent:?}"
        );
        graph.db.close().await.unwrap();
    }
}

/// A set resolved once and reused decides, and marks, each later
/// execution's own nodes.
#[tokio::test]
async fn reused_memberships_mark_the_nodes_each_execution_decides() {
    let graph = fresh(DataScope::LegacyUnscoped).await;
    let op = evaluate_outside();
    for (concurrent, outcome) in [
        (Concurrent::Delete(graph.note), Outcome::Committed),
        (Concurrent::Delete(graph.kind_a), Outcome::Conflict),
    ] {
        let mut ctx = write_context(&graph.db, graph.scope);
        ctx.enable_request_write_scope().await.unwrap();
        let resolved_before = resolved(&graph.db);
        for input in [[graph.kind_b], [graph.kind_a]] {
            ctx.execute_op(&op, ExecutionValue::Stream(rows(&input)))
                .await
                .unwrap();
        }
        assert_eq!(resolved(&graph.db) - resolved_before, 1, "one resolve");
        concurrent.commit(&graph.db, graph.scope).await;
        assert_eq!(finish(&mut ctx).await, outcome, "{concurrent:?}");
    }
    graph.db.close().await.unwrap();
}

/// Plans `read` as a write request and runs it in a write transaction,
/// races `concurrent` against it, and returns its value and the first
/// commit's outcome.
async fn race_planned(
    graph: &Graph,
    read: traversal::Traversal<traversal::Terminal>,
    concurrent: Concurrent,
) -> (ExecutionValue, Outcome) {
    let request = batch::write_batch()
        .var_as("read", read)
        .returning(["read"]);
    let params = context::ParamBindings::default();
    let plan =
        planning::plan_write_batch(&request, &graph.db.planner_context(params.clone())).unwrap();
    let shape = format!("{plan:?}");
    assert!(shape.contains("IndexMembership"), "{shape}");
    let mut ctx = ExecutionContext::new(&graph.db, params);
    ctx.enable_request_write_scope().await.unwrap();
    ctx.execute_steps(
        plan.steps(),
        plan.execution_order(),
        plan.root(),
        plan.execution_program(),
    )
    .await
    .unwrap();
    let value = ctx
        .finish(plan.root(), &exec::ExecutableReturns::None)
        .unwrap()
        .last
        .expect("root result");
    concurrent.commit(&graph.db, graph.scope).await;
    (value, finish(&mut ctx).await)
}

/// The pull cursor (an existence-style `limit(1)`) and the count cursor mark
/// the nodes they decide, as the eager operator does. Their input is an
/// expansion, which, unlike an ID source, reads no node row of its own.
#[tokio::test]
async fn pull_and_count_cursors_mark_the_nodes_they_decide() {
    fn expand(group: u64) -> traversal::Traversal<traversal::OnNodes> {
        traversal::g().n(NodeRef::id(group)).out(Some("LINK"))
    }
    type Read = fn(&Graph, u64) -> (traversal::Traversal<traversal::Terminal>, ExecutionValue);
    let reads: [Read; 4] = [
        |graph, group| {
            (
                expand(group)
                    .where_(Predicate::eq("kind", "B"))
                    .limit(1)
                    .id(),
                ExecutionValue::Scalars(vec![ExecutionScalar::NodeId(graph.note)]),
            )
        },
        |_, group| {
            (
                expand(group).where_(Predicate::eq("kind", "B")).count(),
                ExecutionValue::Count(1),
            )
        },
        |graph, group| {
            (
                expand(group)
                    .where_(Predicate::eq("$label", "Attribute"))
                    .limit(1)
                    .id(),
                ExecutionValue::Scalars(vec![ExecutionScalar::NodeId(graph.kind_a)]),
            )
        },
        |_, group| {
            (
                expand(group)
                    .where_(Predicate::eq("$label", "Attribute"))
                    .count(),
                ExecutionValue::Count(1),
            )
        },
    ];
    let cases: [Race; 3] = [
        (|_| Concurrent::CreateUnrelated, Outcome::Committed),
        (
            |graph| Concurrent::Delete(graph.bystander),
            Outcome::Committed,
        ),
        (
            |graph| Concurrent::Set(graph.kind_a, "$label", "Note"),
            Outcome::Conflict,
        ),
    ];
    for (shape, read) in reads.into_iter().enumerate() {
        for (concurrent, outcome) in cases {
            let graph = fresh(DataScope::LegacyUnscoped).await;
            let group = create(&graph.db, graph.scope, "Group", None).await;
            for neighbor in [graph.kind_a, graph.note] {
                test_support::add_edge(&graph.db, group, neighbor, "LINK").await;
            }
            let (read, expected) = read(&graph, group);
            let concurrent = concurrent(&graph);
            let (value, actual) = race_planned(&graph, read, concurrent).await;
            assert_eq!(value, expected, "{shape} {concurrent:?}");
            assert_eq!(actual, outcome, "{shape} {concurrent:?}");
            graph.db.close().await.unwrap();
        }
    }
}

/// The existence check of the shape that motivated this contract: a `kind`
/// filter after an edge expansion, decided by the `Attribute.kind` index and
/// the `Attribute` label row.
fn existence_check(from: u64) -> traversal::Traversal<traversal::Terminal> {
    traversal::g()
        .n(NodeRef::id(from))
        .out(Some("LINK"))
        .where_(Predicate::eq(
            "kind",
            PropertyInput::Expr(Expr::param("kind")),
        ))
        .limit(1)
        .id()
}

/// Binds the checked `kind` to `C`, which no node has before a race.
fn kind_c() -> context::ParamBindings {
    context::ParamBindings::default().with_value(name("kind"), PropertyValue::from("C"))
}

/// Plans `read` as a read request, runs it on the latest commit, and returns
/// its value.
async fn read_now(
    db: &crate::HelixDB,
    read: traversal::Traversal<traversal::Terminal>,
    params: context::ParamBindings,
) -> ExecutionValue {
    let plan = planning::plan_read_batch(
        &batch::read_batch().var_as("read", read).returning(["read"]),
        &db.planner_context(params.clone()),
    )
    .unwrap();
    let mut ctx = ExecutionContext::new(db, params);
    ctx.enable_request_read_view().await.unwrap();
    ctx.execute_steps(
        plan.steps(),
        plan.execution_order(),
        plan.root(),
        plan.execution_program(),
    )
    .await
    .unwrap();
    let value = ctx
        .finish(plan.root(), &exec::ExecutableReturns::None)
        .unwrap()
        .last
        .expect("root result");
    ctx.close_request_read_view().unwrap();
    value
}

/// Plans and runs the shape that motivated this contract, an existence check
/// across an edge followed by an edge insert, in one write transaction, then
/// commits it after `concurrent`, and returns the node IDs the check found
/// and how the commit ended.
async fn existence_check_then_link(
    db: &crate::HelixDB,
    from: u64,
    to: u64,
    concurrent: Concurrent,
) -> (Vec<u64>, Outcome) {
    let request = batch::write_batch()
        .var_as("found", existence_check(from))
        .var_as(
            "linked",
            traversal::g().n(NodeRef::id(from)).add_e(
                "LINK",
                NodeRef::id(to),
                Vec::<(String, PropertyInput)>::new(),
            ),
        )
        .returning(["found"]);
    let params = kind_c();
    let plan = planning::plan_write_batch(&request, &db.planner_context(params.clone())).unwrap();
    // The planner decides the post-expansion filter with the kind index and
    // the label row of `Attribute`.
    let shape = format!("{plan:?}");
    assert!(shape.contains("IndexMembership"), "{shape}");
    assert!(shape.contains("Evaluate"), "{shape}");
    let mut ctx = ExecutionContext::new(db, params);
    ctx.enable_request_write_scope().await.unwrap();
    ctx.execute_steps(
        plan.steps(),
        plan.execution_order(),
        plan.root(),
        plan.execution_program(),
    )
    .await
    .unwrap();
    let found = match ctx
        .finish_returns(plan.executable_returns())
        .unwrap()
        .remove(&name("found"))
    {
        Some(ReturnedValue::EmptyList) => Vec::new(),
        Some(ReturnedValue::Present(ExecutionValue::Scalars(found))) => found
            .into_iter()
            .map(|scalar| match scalar {
                ExecutionScalar::NodeId(id) => id,
                other => panic!("the check returns node IDs: {other:?}"),
            })
            .collect(),
        other => panic!("the check returns node IDs: {other:?}"),
    };
    concurrent.commit(db, DataScope::LegacyUnscoped).await;
    let outcome = match ctx.commit_request_write_scope().await {
        Ok(()) => Outcome::Committed,
        Err(error) if error.is_transaction_conflict() => Outcome::Conflict,
        Err(error) => panic!("unexpected commit error: {error}"),
    };
    (found, outcome)
}

/// The planned existence check commits beside concurrent creates and
/// deletes of other nodes of the label, and still conflicts with a change to
/// a neighbor it decided.
///
/// Every race starts from a fresh graph, where `kind_a` is an `Attribute`
/// with kind `A`, so the check (`kind == "C"`) finds nothing and drops
/// `kind_a` by the `Attribute` label row without reading its record. The
/// relabel race makes `kind_a` a `Note` with kind `C` in one commit that
/// writes only its own row and the label and index rows, none of which the
/// check read with a dependency, and leaves the adjacency row `kind_a` came
/// from untouched. The check's answer is then stale (a read after the race
/// finds `kind_a`), so only `kind_a`'s own marked row makes it conflict: a
/// candidate keeps its dependency even when an adjacency read produced it.
#[tokio::test]
async fn planned_existence_checks_commit_beside_unrelated_label_writes() {
    // The concurrent commit, the first transaction's outcome, and whether
    // the check finds `kind_a` once the concurrent commit landed.
    let cases: [(fn(&Graph) -> Concurrent, Outcome, bool); 4] = [
        (|_| Concurrent::CreateUnrelated, Outcome::Committed, false),
        (
            |graph| Concurrent::Delete(graph.bystander),
            Outcome::Committed,
            false,
        ),
        (
            |graph| Concurrent::Set(graph.kind_a, "$label", "Note"),
            Outcome::Conflict,
            false,
        ),
        (
            |graph| Concurrent::RelabelWithKind(graph.kind_a, "Note", "C"),
            Outcome::Conflict,
            true,
        ),
    ];
    for (concurrent, outcome, stale) in cases {
        let graph = fresh(DataScope::LegacyUnscoped).await;
        let group = create(&graph.db, graph.scope, "Group", None).await;
        for neighbor in [graph.kind_a, graph.kind_b] {
            test_support::add_edge(&graph.db, group, neighbor, "LINK").await;
        }
        let concurrent = concurrent(&graph);
        assert_eq!(
            read_now(
                &graph.db,
                traversal::g()
                    .n(NodeRef::id(graph.kind_a))
                    .where_(Predicate::eq("$label", "Attribute"))
                    .id(),
                context::ParamBindings::default(),
            )
            .await,
            ExecutionValue::Scalars(vec![ExecutionScalar::NodeId(graph.kind_a)]),
            "{concurrent:?}: kind_a starts as an Attribute"
        );
        assert_eq!(
            existence_check_then_link(&graph.db, group, graph.note, concurrent).await,
            (Vec::new(), outcome),
            "{concurrent:?}"
        );
        assert_eq!(
            read_now(&graph.db, existence_check(group), kind_c()).await,
            ExecutionValue::Scalars(
                stale
                    .then_some(ExecutionScalar::NodeId(graph.kind_a))
                    .into_iter()
                    .collect()
            ),
            "{concurrent:?}"
        );
        graph.db.close().await.unwrap();
    }
}

/// Label-wide reads still depend on the whole label row: a concurrent
/// create of a node of the label aborts them.
#[tokio::test]
async fn label_counts_and_scans_keep_the_label_row_dependency() {
    let graph = fresh(DataScope::LegacyUnscoped).await;
    for request in [
        batch::write_batch().var_as("read", traversal::g().n_with_label("Attribute").count()),
        batch::write_batch().var_as("read", traversal::g().n_with_label("Attribute").limit(100)),
    ] {
        let request = request
            .var_as(
                "created",
                traversal::g().add_n("Group", Vec::<(String, PropertyInput)>::new()),
            )
            .returning(["read"]);
        let plan = planning::plan_write_batch(
            &request,
            &graph.db.planner_context(context::ParamBindings::default()),
        )
        .unwrap();
        let mut ctx = ExecutionContext::new(&graph.db, context::ParamBindings::default());
        ctx.enable_request_write_scope().await.unwrap();
        ctx.execute_steps(
            plan.steps(),
            plan.execution_order(),
            plan.root(),
            plan.execution_program(),
        )
        .await
        .unwrap();
        Concurrent::CreateUnrelated
            .commit(&graph.db, graph.scope)
            .await;
        let error = ctx.commit_request_write_scope().await.unwrap_err();
        assert!(error.is_transaction_conflict(), "{error}");
    }
    graph.db.close().await.unwrap();
}

/// A store whose label identity copy has not published files label rows
/// under hash keys, and its write transactions read them there; the label
/// domain is read without its dependency in that layout too.
#[tokio::test]
async fn hash_keyed_label_rows_follow_the_same_contract() {
    use crate::config::{DbConfig, MigrationTuning, MigrationWorkerMode};
    use slatedb::object_store::{memory::InMemory, ObjectStore};
    let store: std::sync::Arc<dyn ObjectStore> = std::sync::Arc::new(InMemory::new());
    let path = "membership-conflicts-hash";
    let config = || {
        DbConfig::new().with_migration_tuning(
            MigrationTuning::default().with_worker_mode(MigrationWorkerMode::Disabled),
        )
    };
    let open = || async {
        crate::HelixDB::open_with_object_store_and_config(
            path,
            std::sync::Arc::clone(&store),
            config(),
        )
        .await
        .unwrap()
    };
    let db = open().await;
    let graph = graph(db, DataScope::LegacyUnscoped).await;
    crate::migrations::make_legacy_label_fixture(&graph.db.inner_db())
        .await
        .unwrap();
    graph.db.close().await.unwrap();
    let graph = Graph {
        db: open().await,
        ..graph
    };
    let mut ctx = write_context(&graph.db, graph.scope);
    ctx.enable_request_write_scope().await.unwrap();
    assert_eq!(
        ctx.active_write_tx()
            .unwrap()
            .txn
            .compatibility()
            .label_rows(),
        LabelRowLayout::Hash
    );
    ctx.abort_request_write_scope();
    let input = [graph.kind_a, graph.note];
    for (concurrent, outcome) in [
        (Concurrent::CreateUnrelated, Outcome::Committed),
        (Concurrent::Delete(graph.bystander), Outcome::Committed),
        (Concurrent::Delete(graph.kind_a), Outcome::Conflict),
    ] {
        assert_eq!(
            race(&graph, &labels(), &input, concurrent).await,
            (vec![graph.kind_a], outcome),
            "{concurrent:?}"
        );
    }
    graph.db.close().await.unwrap();
}

/// Only nodes a write transaction decides from `$label` rows mark their
/// rows: every node of a `Labels` set, and nodes outside `matches` under the
/// `Evaluate` policy. Index matches, the `Reject` policy, snapshot reads,
/// per-row memberships, and rows without a node mark nothing.
#[test]
fn label_decided_names_exactly_the_nodes_label_rows_decide() {
    use super::super::filter::{LabelDependency, OutsideMatches, PreparedIndexMembership};
    let plan = |op: exec::ExecOp| {
        let exec::ExecOp::IndexMembership { plan } = op else {
            unreachable!("membership helpers build memberships");
        };
        plan
    };
    let reject = plan(membership(
        kind_equality(literal("B")),
        Predicate::and(vec![
            Predicate::eq("$label", "Attribute"),
            Predicate::eq("kind", "B"),
        ]),
    ));
    assert!(matches!(
        reject.set,
        exec::ExecNodeMembershipSet::Index {
            outside_label: ir::NodeMembershipOutsideLabel::Reject,
            ..
        }
    ));
    let (evaluate, labels) = (plan(evaluate_outside()), plan(labels()));
    // Node 1 matches, node 2 is a label node outside `matches`, node 3 has
    // another label.
    let prepared = |outside, label_dependency| PreparedIndexMembership::Indexed {
        matches: [1].into_iter().collect(),
        outside,
        label_dependency,
    };
    let evaluate_outside = || OutsideMatches::Evaluate {
        label_nodes: std::sync::Arc::new([1, 2].into_iter().collect()),
    };
    let rows = [
        row(1),
        row(2),
        row(3),
        ExecutionRow::current(ElementRef::Edge(2)),
        ExecutionRow::empty(),
    ];
    let decided = |prepared: &PreparedIndexMembership, plan: &exec::ExecNodeIndexMembershipPlan| {
        rows.iter()
            .map(|row| prepared.label_decided(plan, row))
            .collect::<Vec<_>>()
    };
    let none = vec![None; rows.len()];
    for (prepared, plan, expected) in [
        (
            prepared(evaluate_outside(), LabelDependency::CandidateRows),
            &evaluate,
            vec![None, Some(2), Some(3), None, None],
        ),
        (
            prepared(OutsideMatches::Reject, LabelDependency::CandidateRows),
            &labels,
            vec![Some(1), Some(2), Some(3), None, None],
        ),
        (
            prepared(OutsideMatches::Reject, LabelDependency::Row),
            &reject,
            none.clone(),
        ),
        (
            prepared(evaluate_outside(), LabelDependency::Row),
            &evaluate,
            none.clone(),
        ),
        (
            prepared(OutsideMatches::Reject, LabelDependency::Row),
            &labels,
            none.clone(),
        ),
        (PreparedIndexMembership::PerRow, &evaluate, none.clone()),
        (PreparedIndexMembership::PerRow, &labels, none.clone()),
    ] {
        assert_eq!(decided(&prepared, plan), expected, "{prepared:?}");
    }
}

/// `kind == value` over the `Attribute.kind` index under `Evaluate`.
fn kind_outside(value: &str) -> exec::ExecOp {
    membership(kind_equality(literal(value)), Predicate::eq("kind", value))
}

/// Every set of a label in one write transaction decides from one read of
/// the label row, until the transaction writes a node of the label; read
/// requests read it per set as before. Results match the read request.
#[tokio::test]
async fn write_sets_of_a_label_share_one_label_row_read() {
    let graph = fresh(DataScope::LegacyUnscoped).await;
    let input = [graph.kind_a, graph.note, graph.kind_b, graph.bystander];
    let mut snapshot = ExecutionContext::new(&graph.db, context::ParamBindings::default());
    snapshot.enable_request_read_view().await.unwrap();
    let mut expected = Vec::new();
    let labels = label_reads(&graph.db);
    for value in ["A", "B", "C"] {
        let ExecutionValue::Stream(kept) = snapshot
            .execute_op(&kind_outside(value), ExecutionValue::Stream(rows(&input)))
            .await
            .unwrap()
        else {
            panic!("membership streams its rows");
        };
        expected.push(row_ids(kept));
    }
    snapshot.close_request_read_view().unwrap();
    assert_eq!(
        label_reads(&graph.db) - labels,
        3,
        "one read per read-request set"
    );
    assert_eq!(
        expected,
        [
            vec![graph.kind_a, graph.bystander],
            vec![graph.note, graph.kind_b],
            vec![],
        ]
    );

    let mut ctx = write_context(&graph.db, graph.scope);
    ctx.enable_request_write_scope().await.unwrap();
    let run = async |ctx: &mut ExecutionContext<'_>, value: &str| {
        let (labels, resolves) = (label_reads(&graph.db), resolved(&graph.db));
        let ExecutionValue::Stream(kept) = ctx
            .execute_op(&kind_outside(value), ExecutionValue::Stream(rows(&input)))
            .await
            .unwrap()
        else {
            panic!("membership streams its rows");
        };
        (
            row_ids(kept),
            label_reads(&graph.db) - labels,
            resolved(&graph.db) - resolves,
        )
    };
    // The first set reads the label row; the others reuse it.
    for ((value, kept), reads) in ["A", "B", "C"].into_iter().zip(expected).zip([1, 0, 0]) {
        assert_eq!(run(&mut ctx, value).await, (kept, reads, 1), "{value}");
    }
    // Creating a node of another label keeps it; one of the label forgets it.
    for (label, value, reads) in [("Note", "D", 0), ("Attribute", "E", 1)] {
        mutate(&mut ctx, add_node(label, None), &[]).await;
        assert_eq!(
            run(&mut ctx, value).await,
            (Vec::new(), reads, 1),
            "{label}"
        );
    }
    ctx.abort_request_write_scope();
    graph.db.close().await.unwrap();
}

/// A set that reuses a label row another set read marks the nodes it
/// decides itself.
#[tokio::test]
async fn sets_reusing_a_label_row_mark_their_own_nodes() {
    let cases: [Race; 2] = [
        (|_| Concurrent::CreateUnrelated, Outcome::Committed),
        (|graph| Concurrent::Delete(graph.kind_a), Outcome::Conflict),
    ];
    for (concurrent, outcome) in cases {
        let graph = fresh(DataScope::LegacyUnscoped).await;
        let concurrent = concurrent(&graph);
        let mut ctx = write_context(&graph.db, graph.scope);
        ctx.enable_request_write_scope().await.unwrap();
        let labels = label_reads(&graph.db);
        ctx.execute_op(
            &kind_outside("C"),
            ExecutionValue::Stream(rows(&[graph.note])),
        )
        .await
        .unwrap();
        let ExecutionValue::Stream(kept) = ctx
            .execute_op(
                &evaluate_outside(),
                ExecutionValue::Stream(rows(&[graph.kind_a, graph.note, graph.kind_b])),
            )
            .await
            .unwrap()
        else {
            panic!("membership streams its rows");
        };
        assert_eq!(label_reads(&graph.db) - labels, 1);
        assert_eq!(row_ids(kept), [graph.note, graph.kind_b]);
        concurrent.commit(&graph.db, graph.scope).await;
        assert_eq!(finish(&mut ctx).await, outcome, "{concurrent:?}");
        graph.db.close().await.unwrap();
    }
}

/// Planned `ForEach` existence checks, one index set per frame, read the
/// label row once for the request and keep the read request's results. Each
/// write frame then links the group to another `Attribute`, as the shape that
/// motivated this contract does: edge inserts, and the endpoint reads they
/// make, keep the shared label row.
#[tokio::test]
async fn for_each_existence_checks_read_the_label_row_once() {
    let graph = fresh(DataScope::LegacyUnscoped).await;
    let group = create(&graph.db, graph.scope, "Group", None).await;
    for neighbor in [graph.kind_a, graph.note, graph.kind_b] {
        test_support::add_edge(&graph.db, group, neighbor, "LINK").await;
    }
    // No frame checks for its kind, so links to it change no result.
    let spare = create(&graph.db, graph.scope, "Attribute", Some("Z")).await;
    let check = || existence_check(group);
    let frames = ["A", "B", "C", "A"];
    let params = context::ParamBindings::default().with_value(
        name("pairs"),
        PropertyValue::Array(
            frames
                .iter()
                .map(|kind| {
                    PropertyValue::Object(
                        [("kind".to_string(), PropertyValue::from(*kind))]
                            .into_iter()
                            .collect(),
                    )
                })
                .collect(),
        ),
    );
    let planner = graph.db.planner_context(params.clone());
    let write = planning::plan_write_batch(
        &batch::write_batch()
            .for_each_param(
                "pairs",
                batch::write_batch().var_as("found", check()).var_as(
                    "linked",
                    traversal::g().n(NodeRef::id(group)).add_e(
                        "LINK",
                        NodeRef::id(spare),
                        Vec::<(String, PropertyInput)>::new(),
                    ),
                ),
            )
            .returning(["found"]),
        &planner,
    )
    .unwrap();
    let read = planning::plan_read_batch(
        &batch::read_batch()
            .for_each_param("pairs", batch::read_batch().var_as("found", check()))
            .returning(["found"]),
        &planner,
    )
    .unwrap();
    let shape = format!("{write:?}");
    assert!(shape.contains("IndexMembership"), "{shape}");
    let mut values = Vec::new();
    for (plan, write_scope, expected_label_reads) in
        [(&read, false, frames.len()), (&write, true, 1)]
    {
        let mut ctx = ExecutionContext::new(&graph.db, params.clone());
        match write_scope {
            true => ctx.enable_request_write_scope().await.unwrap(),
            false => ctx.enable_request_read_view().await.unwrap(),
        }
        let (labels, resolves) = (label_reads(&graph.db), resolved(&graph.db));
        ctx.execute_steps(
            plan.steps(),
            plan.execution_order(),
            plan.root(),
            plan.execution_program(),
        )
        .await
        .unwrap();
        values.push(ctx.finish_returns(plan.executable_returns()).unwrap());
        assert_eq!(
            label_reads(&graph.db) - labels,
            expected_label_reads,
            "write {write_scope}"
        );
        assert_eq!(
            resolved(&graph.db) - resolves,
            frames.len(),
            "write {write_scope}"
        );
        match write_scope {
            true => ctx.abort_request_write_scope(),
            false => ctx.close_request_read_view().unwrap(),
        }
    }
    assert_eq!(values[0], values[1]);
    graph.db.close().await.unwrap();
}

/// Runs `op` over `input` and returns the kept node IDs, after flushing the
/// deferred label and index maintenance it reads first, as planned steps do;
/// `execute_op` runs the operator alone.
async fn run_flushed(ctx: &mut ExecutionContext<'_>, op: exec::ExecOp, input: &[u64]) -> Vec<u64> {
    ctx.flush_required_mutations(
        crate::execution::interpreter::mutation::visibility::required_for(&op),
    )
    .await
    .unwrap();
    let ExecutionValue::Stream(kept) = ctx
        .execute_op(&op, ExecutionValue::Stream(rows(input)))
        .await
        .unwrap()
    else {
        panic!("membership streams its rows");
    };
    row_ids(kept)
}

/// A write transaction's own relabel of a node out of a label forgets the
/// label row its sets share: a later set decides the node from its new label
/// and reads the row again, keeping what a request after the commit keeps.
/// A kept row would still list `kind_a` as an `Attribute` outside the
/// `Attribute.kind == "A"` set and drop it.
#[tokio::test]
async fn own_relabels_forget_the_shared_label_row() {
    let graph = fresh(DataScope::LegacyUnscoped).await;
    let mut ctx = write_context(&graph.db, graph.scope);
    ctx.enable_request_write_scope().await.unwrap();
    let labels = label_reads(&graph.db);
    assert_eq!(
        run_flushed(&mut ctx, kind_outside("B"), &[graph.kind_a]).await,
        Vec::<u64>::new()
    );
    assert_eq!(label_reads(&graph.db) - labels, 1);
    mutate(
        &mut ctx,
        exec::ExecMutationPlan::SetProperty {
            name: name("$label"),
            value: ir::PropertyInputPlan::Value(PropertyValue::from("Note")),
        },
        &[graph.kind_a],
    )
    .await;
    let labels = label_reads(&graph.db);
    assert_eq!(
        run_flushed(&mut ctx, kind_outside("A"), &[graph.kind_a]).await,
        [graph.kind_a]
    );
    assert_eq!(label_reads(&graph.db) - labels, 1, "read again");
    ctx.commit_request_write_scope().await.unwrap();
    let mut snapshot = ExecutionContext::new(&graph.db, context::ParamBindings::default());
    snapshot.enable_request_read_view().await.unwrap();
    assert_eq!(
        run_flushed(&mut snapshot, kind_outside("A"), &[graph.kind_a]).await,
        [graph.kind_a]
    );
    snapshot.close_request_read_view().unwrap();
    graph.db.close().await.unwrap();
}

/// The same inside planned `ForEach` frames: each frame relabels a node out
/// of `Attribute` and then runs the existence check. The second frame's
/// relabel of `kind_a` forgets the row the first frame's check read, so the
/// check finds `kind_a` by its new label, as a read request after the commit
/// does.
#[tokio::test]
async fn for_each_relabels_forget_the_shared_label_row() {
    let graph = fresh(DataScope::LegacyUnscoped).await;
    let group = create(&graph.db, graph.scope, "Group", None).await;
    for neighbor in [graph.kind_a, graph.kind_b] {
        test_support::add_edge(&graph.db, group, neighbor, "LINK").await;
    }
    let frames = [(graph.bystander, "C"), (graph.kind_a, "A")];
    let params = context::ParamBindings::default().with_value(
        name("frames"),
        PropertyValue::Array(
            frames
                .iter()
                .map(|(target, kind)| {
                    PropertyValue::Object(
                        [
                            ("target".to_string(), PropertyValue::I64(*target as i64)),
                            ("kind".to_string(), PropertyValue::from(*kind)),
                        ]
                        .into_iter()
                        .collect(),
                    )
                })
                .collect(),
        ),
    );
    let planner = graph.db.planner_context(params.clone());
    let write = planning::plan_write_batch(
        &batch::write_batch()
            .for_each_param(
                "frames",
                batch::write_batch()
                    .var_as(
                        "moved",
                        traversal::g()
                            .n(NodeRef::param("target"))
                            .set_property("$label", "Note"),
                    )
                    .var_as("found", existence_check(group)),
            )
            .returning(["found"]),
        &planner,
    )
    .unwrap();
    let read = planning::plan_read_batch(
        &batch::read_batch()
            .for_each_param(
                "frames",
                batch::read_batch().var_as("found", existence_check(group)),
            )
            .returning(["found"]),
        &planner,
    )
    .unwrap();
    let mut values = Vec::new();
    for (plan, write_scope) in [(&write, true), (&read, false)] {
        let mut ctx = ExecutionContext::new(&graph.db, params.clone());
        match write_scope {
            true => ctx.enable_request_write_scope().await.unwrap(),
            false => ctx.enable_request_read_view().await.unwrap(),
        }
        let labels = label_reads(&graph.db);
        ctx.execute_steps(
            plan.steps(),
            plan.execution_order(),
            plan.root(),
            plan.execution_program(),
        )
        .await
        .unwrap();
        values.push(ctx.finish_returns(plan.executable_returns()).unwrap());
        // Every write frame relabels an `Attribute`, so each reads the row.
        assert_eq!(
            label_reads(&graph.db) - labels,
            frames.len(),
            "write {write_scope}"
        );
        match write_scope {
            true => ctx.commit_request_write_scope().await.unwrap(),
            false => ctx.close_request_read_view().unwrap(),
        }
    }
    assert_eq!(values[0], values[1]);
    // The read request's second frame finds `kind_a`, so the write's did.
    assert_eq!(
        read_now(
            &graph.db,
            existence_check(group),
            context::ParamBindings::default().with_value(name("kind"), PropertyValue::from("A")),
        )
        .await,
        ExecutionValue::Scalars(vec![ExecutionScalar::NodeId(graph.kind_a)])
    );
    graph.db.close().await.unwrap();
}

/// Label rows read without a dependency still show the transaction's own
/// writes: nodes it created or deleted are decided exactly as a request
/// snapshot taken after its commit decides them.
#[tokio::test]
async fn own_writes_decide_like_the_committed_graph() {
    let graph = fresh(DataScope::LegacyUnscoped).await;
    let mut ctx = write_context(&graph.db, graph.scope);
    ctx.enable_request_write_scope().await.unwrap();
    let [attribute] = row_ids(mutate(&mut ctx, add_node("Attribute", Some("A")), &[]).await)[..]
    else {
        panic!("one created node");
    };
    let [note] = row_ids(mutate(&mut ctx, add_node("Note", Some("A")), &[]).await)[..] else {
        panic!("one created node");
    };
    mutate(&mut ctx, exec::ExecMutationPlan::Drop, &[graph.kind_b]).await;
    let input = [attribute, note, graph.kind_a, graph.kind_b, graph.note];
    let expected = [
        (
            vec![attribute, graph.kind_a],
            labels as fn() -> exec::ExecOp,
        ),
        (vec![graph.note], evaluate_outside),
    ];
    for (kept, op) in &expected {
        assert_eq!(
            &run_flushed(&mut ctx, op(), &input).await,
            kept,
            "write transaction"
        );
    }
    ctx.commit_request_write_scope().await.unwrap();
    for (kept, op) in &expected {
        let mut snapshot = ExecutionContext::new(&graph.db, context::ParamBindings::default());
        snapshot.enable_request_read_view().await.unwrap();
        assert_eq!(
            &run_flushed(&mut snapshot, op(), &input).await,
            kept,
            "committed graph"
        );
        snapshot.close_request_read_view().unwrap();
    }
    graph.db.close().await.unwrap();
}
