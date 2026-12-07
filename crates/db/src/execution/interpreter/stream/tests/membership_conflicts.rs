//! Write-transaction conflicts of node index membership.
//!
//! A membership that decides nodes from `$label` rows inside a write
//! transaction depends on each decided node's row, not on the whole label
//! row, up to `ExecutionMarks::NODE_ROWS` decisions per execution and
//! `MembershipMarks::MAX_NODES` distinct nodes per transaction. A
//! concurrent commit that creates, deletes, or updates another node of the
//! label leaves the transaction free to commit, unless it writes an index
//! value the set read (creating another node with the matched value conflicts
//! through the index read's own dependency). One that changes a decided node,
//! present in the snapshot or not, aborts it, a write of any of that node's
//! properties included. Past either bound, and in label-wide reads (label
//! counts and scans), the transaction depends on the whole label row.
//!
//! Every race runs the first transaction up to its commit, commits the
//! second in between, and then commits the first.

use helix_ast::{batch, traversal, value::PropertyInput};

use super::super::super::ExecutionContext;
use super::support::*;
use crate::encoding::keys::scope::{DataScope, TenantId};
use crate::index_lifecycle::graph_mutation::GraphEntity;
use crate::index_lifecycle::repository::{LabelRowLayout, LayoutView as _};

/// Nodes of one scope: `Attribute`s with kind `B` and `A`, a second kind-`A`
/// `Attribute` no race streams, a `Note` with kind `B`, and a second `Note`
/// no race streams.
struct Graph {
    db: crate::HelixDB,
    scope: DataScope,
    kind_b: u64,
    kind_a: u64,
    bystander: u64,
    note: u64,
    stray_note: u64,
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
        stray_note: create(&db, scope, "Note", Some("A")).await,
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
    /// Creates a node of the label, with this kind, that no race streams.
    CreateKind(&'static str),
    /// Creates a kind-`C` `Attribute` and links the node to it.
    CreateLinked(u64),
    /// Runs and commits [`check_then_link`] between the nodes.
    CheckThenLink(u64, u64),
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
            Self::CreateKind(kind) => (add_node("Attribute", Some(kind)), None),
            Self::CreateLinked(from) => {
                let request = batch::write_batch()
                    .var_as(
                        "created",
                        traversal::g().add_n(
                            "Attribute",
                            vec![("kind", PropertyInput::Value(PropertyValue::from("C")))],
                        ),
                    )
                    .var_as(
                        "linked",
                        traversal::g().n(NodeRef::id(from)).add_e(
                            "LINK",
                            NodeRef::var("created"),
                            Vec::<(String, PropertyInput)>::new(),
                        ),
                    )
                    .returning(["linked"]);
                let mut ctx =
                    run_planned_write(db, &request, context::ParamBindings::default()).await;
                ctx.commit_request_write_scope().await.unwrap();
                return;
            }
            Self::CheckThenLink(from, to) => {
                let mut ctx = check_then_link(db, from, to).await;
                ctx.commit_request_write_scope().await.unwrap();
                return;
            }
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
    let cases: [Race; 14] = [
        (|_| Concurrent::CreateUnrelated, Outcome::Committed),
        (
            |graph| Concurrent::Set(graph.bystander, "title", "touched"),
            Outcome::Committed,
        ),
        (
            |graph| Concurrent::Delete(graph.bystander),
            Outcome::Committed,
        ),
        (
            |graph| Concurrent::Set(graph.bystander, "$label", "Note"),
            Outcome::Committed,
        ),
        (
            |graph| Concurrent::Set(graph.stray_note, "$label", "Attribute"),
            Outcome::Committed,
        ),
        // Another node with the matched value writes the index value the
        // set read, which keeps its own dependency (see below for the
        // tenant scope).
        (|_| Concurrent::CreateKind("B"), Outcome::Conflict),
        // `kind_b` is kept by the index alone: the index read's dependency
        // ties every change to its match to the first transaction.
        (|graph| Concurrent::Delete(graph.kind_b), Outcome::Conflict),
        (
            |graph| Concurrent::Set(graph.kind_b, "kind", "A"),
            Outcome::Conflict,
        ),
        (
            |graph| Concurrent::Set(graph.kind_b, "$label", "Note"),
            Outcome::Conflict,
        ),
        // A node row is coarser than its label: any write to a node decided
        // from the label row conflicts, as a read of its record would.
        (
            |graph| Concurrent::Set(graph.kind_a, "title", "touched"),
            Outcome::Conflict,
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
    // Each race owns its store, so they run concurrently.
    let races = [DataScope::LegacyUnscoped, tenant()]
        .into_iter()
        .flat_map(|scope| cases.map(move |case| (scope, case)))
        .map(|(scope, (concurrent, outcome))| async move {
            // The kind index serves the unscoped graph only, so the tenant's
            // membership falls back to per-row evaluation, which reads every
            // input node's record and no index value.
            let served = matches!(scope, DataScope::LegacyUnscoped);
            let graph = fresh(scope).await;
            let concurrent = concurrent(&graph);
            let outcome = match matches!(concurrent, Concurrent::CreateKind(_)) && !served {
                true => Outcome::Committed,
                false => outcome,
            };
            let resolved_before = resolved(&graph.db);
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
            assert_eq!(
                resolved(&graph.db) - resolved_before,
                usize::from(served),
                "{scope:?} index-served"
            );
            graph.db.close().await.unwrap();
        });
    futures::future::join_all(races).await;
}

/// Every node a `Labels` set decides depends on its row, a node absent from
/// the snapshot included.
#[tokio::test]
async fn label_set_memberships_depend_on_decided_nodes_not_the_label_row() {
    const ABSENT: u64 = 1 << 40;
    let cases: [Race; 9] = [
        (|_| Concurrent::CreateUnrelated, Outcome::Committed),
        (
            |graph| Concurrent::Delete(graph.bystander),
            Outcome::Committed,
        ),
        (
            |graph| Concurrent::Set(graph.bystander, "$label", "Note"),
            Outcome::Committed,
        ),
        (
            |graph| Concurrent::Set(graph.stray_note, "$label", "Attribute"),
            Outcome::Committed,
        ),
        // A node row is coarser than its label: any write to a decided node
        // conflicts, kept or dropped.
        (
            |graph| Concurrent::Set(graph.kind_a, "title", "touched"),
            Outcome::Conflict,
        ),
        (|graph| Concurrent::Delete(graph.kind_a), Outcome::Conflict),
        (
            |graph| Concurrent::Set(graph.note, "$label", "Attribute"),
            Outcome::Conflict,
        ),
        (|graph| Concurrent::Delete(graph.note), Outcome::Conflict),
        (|_| Concurrent::PutRow(ABSENT), Outcome::Conflict),
    ];
    futures::future::join_all(cases.into_iter().map(|(concurrent, outcome)| async move {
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
    }))
    .await;
}

/// How one execution of a membership runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Execution {
    /// The eager operator over a materialised stream.
    Eager,
    /// A pull cursor, deciding growing batches (1, 2, 4, ..., 256 rows).
    Cursor,
}

/// Decides `input` with the membership `op` in one execution, and returns
/// the kept node IDs.
async fn decide_once(
    ctx: &mut ExecutionContext<'_>,
    op: &exec::ExecOp,
    input: &[u64],
    execution: Execution,
) -> Vec<u64> {
    let exec::ExecOp::IndexMembership { plan } = op else {
        unreachable!("membership helpers build memberships");
    };
    match execution {
        Execution::Eager => {
            let ExecutionValue::Stream(kept) = ctx
                .execute_op(op, ExecutionValue::Stream(rows(input)))
                .await
                .unwrap()
            else {
                panic!("membership streams its rows");
            };
            row_ids(kept)
        }
        Execution::Cursor => row_ids(
            super::super::super::pull::retain_membership(ctx, plan, rows(input))
                .await
                .unwrap(),
        ),
    }
}

/// [`ExecutionMarks::after`] keeps node rows through exactly
/// `ExecutionMarks::NODE_ROWS` decisions, however they are counted, and
/// never leaves the label rows.
///
/// [`ExecutionMarks::after`]: super::super::filter::ExecutionMarks::after
#[test]
fn execution_marks_switch_to_label_rows_past_the_bound() {
    use super::super::filter::ExecutionMarks::{self, LabelRows, NodeRows};
    const BOUND: usize = ExecutionMarks::NODE_ROWS;
    assert_eq!(BOUND, 256);
    let start = ExecutionMarks::default();
    assert_eq!(start, NodeRows { decided: 0 });
    for (decisions, expected) in [
        (0, NodeRows { decided: 0 }),
        (BOUND - 1, NodeRows { decided: BOUND - 1 }),
        (BOUND, NodeRows { decided: BOUND }),
        (BOUND + 1, LabelRows),
        (usize::MAX, LabelRows),
    ] {
        assert_eq!(start.after(decisions), expected, "{decisions}");
        // One decision at a time, as a pull cursor counts.
        assert_eq!(
            (0..decisions.min(BOUND + 1)).fold(start, |marks, _| marks.after(1)),
            expected,
            "{decisions} one by one"
        );
    }
    assert_eq!(
        NodeRows { decided: BOUND }.after(0),
        NodeRows { decided: BOUND }
    );
    assert_eq!(NodeRows { decided: BOUND }.after(usize::MAX), LabelRows);
    for decisions in [0, 1, usize::MAX] {
        assert_eq!(LabelRows.after(decisions), LabelRows);
    }
}

/// One execution marks the rows of at most `ExecutionMarks::NODE_ROWS`
/// nodes it decides from label rows, and past that the label row, so it
/// conflicts with a create of another node of the label as a label-wide
/// read does. The eager operator counts its materialised stream first and,
/// past the bound, marks no node row at all, so a raw put of a decided
/// node's row, which no label row sees, commits beside it. A pull cursor
/// cannot count ahead: it marks the nodes of its batches within the bound
/// and keeps those marks when it switches, so the same put conflicts.
///
/// A stream far past the bound fits a budget that could never hold one
/// read-set key per node, and releases every reservation when its
/// transaction ends. Under the budget the cursor pulls one row per batch.
#[tokio::test]
async fn executions_past_the_node_row_bound_depend_on_the_label_row() {
    use super::super::filter::ExecutionMarks;
    use Execution::{Cursor, Eager};
    use Outcome::{Committed, Conflict};
    const ABSENT: u64 = 1 << 40;
    const BOUND: usize = ExecutionMarks::NODE_ROWS;
    // About 25 bytes per node of the largest stream: far below one tracked
    // key per node.
    const LIMIT: usize = 4 << 20;
    // Well above the ledger of `NODE_ROWS` keys, far below one key per node
    // of the largest stream.
    const HELD: usize = 512 << 10;
    // Decided nodes, then per execution the outcomes beside a create of
    // another label node and beside a raw put of the second decided node's
    // row.
    type Case = (usize, [(Execution, [Outcome; 2]); 2]);
    let cases: [Case; 4] = [
        (
            BOUND - 1,
            [
                (Eager, [Committed, Conflict]),
                (Cursor, [Committed, Conflict]),
            ],
        ),
        (
            BOUND,
            [
                (Eager, [Committed, Conflict]),
                (Cursor, [Committed, Conflict]),
            ],
        ),
        (
            BOUND + 1,
            [
                (Eager, [Conflict, Committed]),
                (Cursor, [Conflict, Conflict]),
            ],
        ),
        (
            640 * BOUND,
            [
                (Eager, [Conflict, Committed]),
                (Cursor, [Conflict, Conflict]),
            ],
        ),
    ];
    let races = cases.into_iter().flat_map(|(decided, executions)| {
        executions
            .into_iter()
            .flat_map(move |(execution, outcomes)| {
                [
                    (Concurrent::CreateUnrelated, outcomes[0]),
                    (Concurrent::PutRow(ABSENT + 1), outcomes[1]),
                ]
                .map(move |(concurrent, outcome)| (decided, execution, concurrent, outcome))
            })
            .map(|(decided, execution, concurrent, outcome)| async move {
                let graph = fresh(DataScope::LegacyUnscoped).await;
                // `labels()` decides every node from the label row: `kind_a`
                // is kept, the absent nodes dropped.
                let input = std::iter::once(graph.kind_a)
                    .chain((1..decided as u64).map(|offset| ABSENT + offset))
                    .collect::<Vec<_>>();
                let budget = crate::query_resources::Budget::new(LIMIT);
                let mut ctx = write_context(&graph.db, graph.scope);
                ctx.row_memory = Some(budget.clone());
                ctx.enable_request_write_scope().await.unwrap();
                let case = format!("{decided} {execution:?} {concurrent:?}");
                assert_eq!(
                    decide_once(&mut ctx, &labels(), &input, execution).await,
                    [graph.kind_a],
                    "{case}"
                );
                let held = LIMIT - budget.available();
                assert!(held < HELD, "{case} held {held}");
                concurrent.commit(&graph.db, graph.scope).await;
                assert_eq!(finish(&mut ctx).await, outcome, "{case}");
                drop(ctx);
                assert_eq!(budget.available(), LIMIT, "{case}");
                graph.db.close().await.unwrap();
            })
    });
    futures::future::join_all(races).await;
}

/// Node marks are charged to the request budget, never dropped: a budget
/// too small for a transaction's marks fails the request with the memory
/// limit before it can commit. Each cursor stays within its execution's
/// bound, so only their sum outgrows the budget. Under a budget a cursor
/// decides one row per batch, as this one does.
#[tokio::test]
async fn node_marks_are_charged_to_the_request_budget() {
    use super::super::filter::{ExecutionMarks, MembershipMarks};
    const ABSENT: u64 = 1 << 40;
    // Below the ledger of `MAX_NODES` keys.
    const TINY: usize = 64 << 10;
    let graph = fresh(DataScope::LegacyUnscoped).await;
    let mut ctx = write_context(&graph.db, graph.scope);
    ctx.row_memory = Some(crate::query_resources::Budget::new(TINY));
    ctx.enable_request_write_scope().await.unwrap();
    let op = labels();
    let exec::ExecOp::IndexMembership { plan } = &op else {
        unreachable!("labels builds a membership");
    };
    let mut decided = 0;
    let error = 'executions: {
        for execution in 0..MembershipMarks::MAX_NODES / ExecutionMarks::NODE_ROWS {
            let mut cursor = super::super::filter::MembershipCursor::default();
            let first = ABSENT + (execution * ExecutionMarks::NODE_ROWS) as u64;
            for row in rows(&Vec::from_iter(
                first..first + ExecutionMarks::NODE_ROWS as u64,
            )) {
                let mut batch = Vec::new();
                if let Err(error) = cursor
                    .decide_batch(&mut ctx, plan, vec![row], &mut batch)
                    .await
                {
                    assert!(batch.is_empty(), "a row whose marks failed is not decided");
                    break 'executions error;
                }
                decided += batch.len();
            }
        }
        panic!("a budget below the bound fails the marks");
    };
    assert!(decided > 0, "the first marks fit");
    assert!(
        matches!(error, crate::error::HelixDbError::QueryMemoryLimitExceeded),
        "{error}"
    );
    ctx.abort_request_write_scope();
    drop(ctx);
    graph.db.close().await.unwrap();
}

/// The transaction bound counts distinct nodes across every execution and
/// set of the transaction: sets resolved again (as each `ForEach` frame,
/// forgotten set, or evicted entry is) share it, so they mark their label
/// rows once the transaction's nodes together pass it, while nodes decided
/// again, in one stream or by another set, count once against it. A set that
/// falls back to its label rows leaves its nodes unmarked, and the marked
/// label rows cover every later set that reads them, so a later set that
/// decides those nodes within the bound marks nothing: a raw put of such a
/// node's row, which no label row sees, commits beside it, while a real
/// create or relabel of the node writes the marked label row. Within one
/// execution, a node decided twice counts twice against the execution's
/// bound.
#[tokio::test]
async fn decided_node_marks_are_shared_by_the_sets_of_a_transaction() {
    use super::super::filter::{ExecutionMarks, MembershipMarks};
    const ABSENT: u64 = 1 << 40;
    const EXECUTION: u64 = ExecutionMarks::NODE_ROWS as u64;
    assert_eq!(MembershipMarks::MAX_NODES as u64, 4 * EXECUTION);
    // Disjoint runs of absent nodes, one execution's bound each.
    let run = |index: u64| {
        (1..=EXECUTION)
            .map(|offset| ABSENT + index * EXECUTION + offset)
            .collect::<Vec<_>>()
    };
    let [q1, q2, q3, q4] = [0, 1, 2, 3].map(run);
    let extra = vec![ABSENT + 5 * EXECUTION];
    let twice = |ids: &[u64]| ids.iter().chain(ids).copied().collect::<Vec<_>>();
    let half = &q1[..EXECUTION as usize / 2];
    let unrelated = Concurrent::CreateUnrelated;
    let put_q4 = Concurrent::PutRow(q4[0]);
    let cases = [
        // MAX_NODES distinct nodes over four executions.
        (
            vec![q1.clone(), q2.clone(), q3.clone(), q4.clone()],
            unrelated,
            Outcome::Committed,
        ),
        // MAX_NODES + 1.
        (
            vec![
                q1.clone(),
                q2.clone(),
                q3.clone(),
                q4.clone(),
                extra.clone(),
            ],
            unrelated,
            Outcome::Conflict,
        ),
        // A fifth execution decides the first one's nodes again.
        (
            vec![q1.clone(), q2.clone(), q3.clone(), q4.clone(), q1.clone()],
            unrelated,
            Outcome::Committed,
        ),
        // `q4` passes the bound at its last node, so it marks its label row
        // and none of its nodes, which a raw put of its first node's row
        // leaves alone.
        (
            vec![
                q1.clone(),
                q2.clone(),
                q3.clone(),
                extra.clone(),
                q4.clone(),
            ],
            put_q4,
            Outcome::Committed,
        ),
        // A later set decides that node again within the bound, covered by
        // the label row `q4` marked.
        (
            vec![
                q1.clone(),
                q2.clone(),
                q3.clone(),
                extra.clone(),
                q4.clone(),
                q4[..EXECUTION as usize - 1].to_vec(),
            ],
            put_q4,
            Outcome::Committed,
        ),
        // A set within the bound marks its nodes while the label row is not
        // marked yet.
        (
            vec![q4[..EXECUTION as usize - 1].to_vec()],
            put_q4,
            Outcome::Conflict,
        ),
        // One execution deciding `NODE_ROWS` rows, each node twice.
        (vec![twice(half)], unrelated, Outcome::Committed),
        // ... and one row more.
        (
            vec![[twice(half), extra.clone()].concat()],
            unrelated,
            Outcome::Conflict,
        ),
    ];
    futures::future::join_all(
        cases
            .into_iter()
            .map(|(streams, concurrent, outcome)| async move {
                let graph = fresh(DataScope::LegacyUnscoped).await;
                let mut ctx = write_context(&graph.db, graph.scope);
                ctx.enable_request_write_scope().await.unwrap();
                let resolved_before = resolved(&graph.db);
                for input in &streams {
                    // A new frame or a forgetting write resolves the set again.
                    ctx.prepared_memberships.clear();
                    let ExecutionValue::Stream(kept) = ctx
                        .execute_op(&labels(), ExecutionValue::Stream(rows(input)))
                        .await
                        .unwrap()
                    else {
                        panic!("membership streams its rows");
                    };
                    assert!(kept.is_empty(), "absent nodes have no label");
                }
                assert_eq!(resolved(&graph.db) - resolved_before, streams.len());
                concurrent.commit(&graph.db, graph.scope).await;
                assert_eq!(
                    finish(&mut ctx).await,
                    outcome,
                    "{} {concurrent:?}",
                    streams.len()
                );
                graph.db.close().await.unwrap();
            }),
    )
    .await;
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
    // Outcomes per read, in order. `note` follows `kind_a` in the
    // expansion, so the `$label` `limit(1)` never pulls it: a write to it
    // commits there, and conflicts wherever `note` was evaluated (`kind`
    // reads) or decided from the label row (the `$label` count).
    type Case = (fn(&Graph) -> Concurrent, [Outcome; 4]);
    use Outcome::{Committed, Conflict};
    let cases: [Case; 6] = [
        (|_| Concurrent::CreateUnrelated, [Committed; 4]),
        (|graph| Concurrent::Delete(graph.bystander), [Committed; 4]),
        (
            |graph| Concurrent::Set(graph.bystander, "$label", "Note"),
            [Committed; 4],
        ),
        (
            |graph| Concurrent::Set(graph.stray_note, "$label", "Attribute"),
            [Committed; 4],
        ),
        (
            |graph| Concurrent::Set(graph.kind_a, "$label", "Note"),
            [Conflict; 4],
        ),
        (
            |graph| Concurrent::Set(graph.note, "title", "touched"),
            [Conflict, Conflict, Committed, Conflict],
        ),
    ];
    let races = reads
        .into_iter()
        .enumerate()
        .flat_map(|(shape, read)| cases.map(move |case| (shape, read, case)))
        .map(|(shape, read, (concurrent, outcomes))| async move {
            let outcome = outcomes[shape];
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
        });
    futures::future::join_all(races).await;
}

/// Plans `request` as a write request and runs it in a write transaction,
/// leaving the transaction open.
async fn run_planned_write<'db>(
    db: &'db crate::HelixDB,
    request: &batch::WriteBatch,
    params: context::ParamBindings,
) -> ExecutionContext<'db> {
    let plan = planning::plan_write_batch(request, &db.planner_context(params.clone())).unwrap();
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
    ctx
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
/// for a kind-`C` neighbor across an edge followed by an edge insert, in one
/// write transaction, and leaves it open.
async fn check_then_link(db: &crate::HelixDB, from: u64, to: u64) -> ExecutionContext<'_> {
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
    run_planned_write(db, &request, params).await
}

/// The planned existence check, with and without a kind-`C` neighbor to
/// find, commits beside writes to other nodes of the label, and conflicts
/// with every commit that could change its answer or repeat its insert: a
/// delete, relabel, or `kind` change of a neighbor it decided from the label
/// row or found through the index, any node given the probed value (through
/// the index read's own dependency, even with no edge to it), a new matching
/// neighbor, and the same check-then-link on the same pair, which would
/// otherwise insert the edge twice.
#[tokio::test]
async fn planned_existence_checks_conflict_only_with_commits_that_change_them() {
    use Outcome::{Committed, Conflict};
    // The concurrent commit, built from the graph, the probe's group and its
    // kind-`C` node, and the outcome without and with an edge to that node.
    type Case = (fn(&Graph, u64, u64) -> Concurrent, [Outcome; 2]);
    let cases: [Case; 17] = [
        (|_, _, _| Concurrent::CreateUnrelated, [Committed; 2]),
        (
            |graph, _, _| Concurrent::Delete(graph.bystander),
            [Committed; 2],
        ),
        (
            |graph, _, _| Concurrent::Set(graph.bystander, "title", "touched"),
            [Committed; 2],
        ),
        (
            |graph, _, _| Concurrent::Set(graph.bystander, "$label", "Note"),
            [Committed; 2],
        ),
        (
            |graph, _, _| Concurrent::Set(graph.stray_note, "$label", "Attribute"),
            [Committed; 2],
        ),
        // An unlinked node with the probed value, created or updated to it.
        (|_, _, _| Concurrent::CreateKind("C"), [Conflict; 2]),
        (
            |graph, _, _| Concurrent::Set(graph.bystander, "kind", "C"),
            [Conflict; 2],
        ),
        // Neighbors decided from the label row.
        (
            |graph, _, _| Concurrent::Delete(graph.kind_a),
            [Conflict; 2],
        ),
        (
            |graph, _, _| Concurrent::Set(graph.kind_a, "$label", "Note"),
            [Conflict; 2],
        ),
        (
            |graph, _, _| Concurrent::Set(graph.kind_a, "kind", "C"),
            [Conflict; 2],
        ),
        // A relabel that also gives the probed value rewrites only the
        // neighbor's row and the label and index rows; the adjacency row it
        // came from is untouched.
        (
            |graph, _, _| Concurrent::RelabelWithKind(graph.kind_a, "Note", "C"),
            [Conflict; 2],
        ),
        (
            |graph, _, _| Concurrent::Set(graph.kind_b, "kind", "C"),
            [Conflict; 2],
        ),
        // The kind-`C` node: found through the index when linked, and holding
        // the probed value either way.
        (|_, _, hit| Concurrent::Delete(hit), [Conflict; 2]),
        (|_, _, hit| Concurrent::Set(hit, "kind", "D"), [Conflict; 2]),
        (
            |_, _, hit| Concurrent::Set(hit, "$label", "Note"),
            [Conflict; 2],
        ),
        (|_, group, _| Concurrent::CreateLinked(group), [Conflict; 2]),
        (
            |graph, group, _| Concurrent::CheckThenLink(group, graph.note),
            [Conflict; 2],
        ),
    ];
    let races = [(false, 0), (true, 1)]
        .into_iter()
        .flat_map(|linked| cases.map(move |case| (linked, case)))
        .map(|((linked, found), (concurrent, outcomes))| async move {
            let graph = fresh(DataScope::LegacyUnscoped).await;
            let hit = create(&graph.db, graph.scope, "Attribute", Some("C")).await;
            let group = create(&graph.db, graph.scope, "Group", None).await;
            let neighbors = [graph.kind_a, graph.kind_b]
                .into_iter()
                .chain(linked.then_some(hit));
            for neighbor in neighbors {
                test_support::add_edge(&graph.db, group, neighbor, "LINK").await;
            }
            let concurrent = concurrent(&graph, group, hit);
            let mut ctx = check_then_link(&graph.db, group, graph.note).await;
            assert_eq!(
                found_ids(&ctx),
                Vec::from_iter(linked.then_some(hit)),
                "{linked} {concurrent:?}"
            );
            concurrent.commit(&graph.db, graph.scope).await;
            let outcome = match ctx.commit_request_write_scope().await {
                Ok(()) => Committed,
                Err(error) if error.is_transaction_conflict() => Conflict,
                Err(error) => panic!("unexpected commit error: {error}"),
            };
            assert_eq!(outcome, outcomes[found], "{linked} {concurrent:?}");
            graph.db.close().await.unwrap();
        });
    futures::future::join_all(races).await;
}

/// The node IDs the check of [`check_then_link`] found.
fn found_ids(ctx: &ExecutionContext<'_>) -> Vec<u64> {
    match ctx.variables.get(&name("found")) {
        Some(ExecutionValue::Scalars(found)) => found
            .iter()
            .map(|scalar| {
                let ExecutionScalar::NodeId(id) = scalar else {
                    panic!("the check returns node IDs: {scalar:?}");
                };
                *id
            })
            .collect(),
        other => panic!("the check binds node IDs: {other:?}"),
    }
}

/// The check drops `kind_a` (an `Attribute` of kind `A`) by the `Attribute`
/// label row without reading its record. A relabel that makes it a `Note`
/// with kind `C` in one commit writes only its own row and the label and
/// index rows, none of which the check read with a dependency, and leaves
/// the adjacency row `kind_a` came from untouched. The check's answer is
/// then stale (a read after the race finds `kind_a`), so only `kind_a`'s own
/// marked row makes it conflict: a candidate keeps its dependency even when
/// an adjacency read produced it.
#[tokio::test]
async fn relabels_into_a_match_conflict_though_the_adjacency_row_is_unchanged() {
    let graph = fresh(DataScope::LegacyUnscoped).await;
    let group = create(&graph.db, graph.scope, "Group", None).await;
    for neighbor in [graph.kind_a, graph.kind_b] {
        test_support::add_edge(&graph.db, group, neighbor, "LINK").await;
    }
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
        "kind_a starts as an Attribute"
    );
    let mut ctx = check_then_link(&graph.db, group, graph.note).await;
    assert_eq!(found_ids(&ctx), Vec::<u64>::new());
    Concurrent::RelabelWithKind(graph.kind_a, "Note", "C")
        .commit(&graph.db, graph.scope)
        .await;
    assert!(ctx
        .commit_request_write_scope()
        .await
        .is_err_and(|error| error.is_transaction_conflict()));
    assert_eq!(
        read_now(&graph.db, existence_check(group), kind_c()).await,
        ExecutionValue::Scalars(vec![ExecutionScalar::NodeId(graph.kind_a)])
    );
    graph.db.close().await.unwrap();
}

/// Label-wide reads still depend on the whole label row: a concurrent
/// create of a node of the label aborts a count, a pulled label scan, and a
/// vector search restricted to the label, none of which reads a membership.
#[tokio::test]
async fn label_counts_scans_and_restricted_searches_keep_the_label_row_dependency() {
    let graph = graph(
        test_support::open_db_with_config(
            test_support::in_memory_config("membership-conflicts-label-wide")
                .with_equality_index("Attribute", "kind")
                .with_node_vector_index(
                    "Attribute",
                    "embedding",
                    2,
                    crate::search::vector::VectorDistanceMetric::Euclidean,
                ),
        )
        .await,
        DataScope::LegacyUnscoped,
    )
    .await;
    let mut seed = write_context(&graph.db, graph.scope);
    seed.enable_request_write_scope().await.unwrap();
    mutate(
        &mut seed,
        exec::ExecMutationPlan::AddNodeSource {
            label: name("Attribute"),
            properties: test_support::assignments(vec![(
                "embedding",
                PropertyValue::from(vec![0.0_f32, 0.0]),
            )]),
        },
        &[],
    )
    .await;
    seed.commit_request_write_scope().await.unwrap();
    let attributes = || traversal::g().n_with_label("Attribute");
    for (request, shape) in [
        (
            batch::write_batch().var_as("read", attributes().count()),
            &["Count"][..],
        ),
        (
            batch::write_batch().var_as("read", attributes().limit(100)),
            &["LabelScan"],
        ),
        (
            batch::write_batch().var_as(
                "read",
                attributes().vector_search("Attribute", "embedding", vec![0.0, 0.0], 2, None),
            ),
            &["LabelScan", "VectorSearch"],
        ),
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
        let planned = format!("{plan:?}");
        assert!(
            shape.iter().all(|op| planned.contains(op)),
            "{shape:?}: {planned}"
        );
        assert!(!planned.contains("IndexMembership"), "{planned}");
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
        assert!(error.is_transaction_conflict(), "{shape:?}: {error}");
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
    use super::super::filter::{
        CandidateMarks, LabelDependency, OutsideMatches, PreparedIndexMembership,
    };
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
    let candidate_rows = || LabelDependency::CandidateRows(CandidateMarks::new(Vec::new()));
    let prepared = |outside, label_dependency| PreparedIndexMembership::Indexed {
        matches: [1].into_iter().collect(),
        outside,
        label_dependency,
        _memory: None,
    };
    let evaluate_outside = || OutsideMatches::Evaluate {
        label_nodes: std::sync::Arc::new(
            crate::query_resources::bitmap::Bitmap::retain_legacy(
                [1, 2].into_iter().collect(),
                None,
            )
            .unwrap(),
        ),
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
            prepared(evaluate_outside(), candidate_rows()),
            &evaluate,
            vec![None, Some(2), Some(3), None, None],
        ),
        (
            prepared(OutsideMatches::Reject, candidate_rows()),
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

/// A `Group` linked to `degree` kind-`A` `Attribute`s, after a kind-`C` hit
/// it links first when `hit`, all created in one commit. Returns the group
/// and its kind-`A` neighbours in link order.
async fn hub(graph: &Graph, degree: usize, hit: Option<u64>) -> (u64, Vec<u64>) {
    let mut ctx = write_context(&graph.db, graph.scope);
    ctx.enable_request_write_scope().await.unwrap();
    let mut created = Vec::new();
    for (label, kind) in std::iter::once(("Group", None))
        .chain(std::iter::repeat_n(("Attribute", Some("A")), degree))
    {
        created.extend(row_ids(mutate(&mut ctx, add_node(label, kind), &[]).await));
    }
    let (group, neighbours) = created.split_first().expect("the group");
    mutate(
        &mut ctx,
        exec::ExecMutationPlan::AddEdge {
            label: name("LINK"),
            to: ir::NodeTargetPlan::PointIds {
                ids: test_support::ids(hit.into_iter().chain(neighbours.iter().copied()).collect()),
            },
            properties: test_support::assignments(Vec::new()),
        },
        &[*group],
    )
    .await;
    ctx.commit_request_write_scope().await.unwrap();
    (*group, neighbours.to_vec())
}

/// A neighbourhood's label decisions, eager and through a cursor, at the
/// execution bound: up to `ExecutionMarks::NODE_ROWS` decided neighbours
/// commit beside creates of other `Attribute`s and conflict with any write to
/// a decided neighbour; one more conflicts with the create, as a label-wide
/// read does. Past the bound, the eager operator marks no neighbour, so a
/// write to a neighbour that leaves its label alone commits, while the
/// cursor keeps the marks of its batches within the bound (the first 255
/// neighbours) and the neighbours of the batch that passed it are free. A
/// relabel of any decided neighbour conflicts in either mode, through its
/// own row or through the label row it leaves.
#[tokio::test]
async fn neighbourhood_decisions_switch_to_the_label_row_past_the_bound() {
    use super::super::filter::ExecutionMarks;
    use Execution::{Cursor, Eager};
    use Outcome::{Committed, Conflict};
    const BOUND: usize = ExecutionMarks::NODE_ROWS;
    type Case = (fn(&[u64]) -> Concurrent, [(Execution, [Outcome; 3]); 2]);
    // Outcomes per execution, for BOUND - 1, BOUND and BOUND + 1 neighbours.
    let cases: [Case; 7] = [
        (
            |_| Concurrent::CreateUnrelated,
            [
                (Eager, [Committed, Committed, Conflict]),
                (Cursor, [Committed, Committed, Conflict]),
            ],
        ),
        (
            |neighbours| Concurrent::Set(neighbours[0], "title", "touched"),
            [
                (Eager, [Conflict, Conflict, Committed]),
                (Cursor, [Conflict; 3]),
            ],
        ),
        // The 256th neighbour, or the last of a smaller hub. A cursor over
        // `BOUND + 1` neighbours decides it in its ninth batch, which passes
        // the bound and marks the label row in place of every node of the
        // batch.
        (
            |neighbours| {
                Concurrent::Set(
                    neighbours[neighbours.len().min(BOUND) - 1],
                    "title",
                    "touched",
                )
            },
            [
                (Eager, [Conflict, Conflict, Committed]),
                (Cursor, [Conflict, Conflict, Committed]),
            ],
        ),
        (
            |neighbours| Concurrent::Set(neighbours[neighbours.len() - 1], "title", "touched"),
            [
                (Eager, [Conflict, Conflict, Committed]),
                (Cursor, [Conflict, Conflict, Committed]),
            ],
        ),
        (
            |neighbours| Concurrent::Set(neighbours[0], "$label", "Note"),
            [(Eager, [Conflict; 3]), (Cursor, [Conflict; 3])],
        ),
        (
            |neighbours| Concurrent::RelabelWithKind(neighbours[neighbours.len() - 1], "Note", "B"),
            [(Eager, [Conflict; 3]), (Cursor, [Conflict; 3])],
        ),
        (
            |neighbours| Concurrent::Delete(neighbours[neighbours.len() - 1]),
            [(Eager, [Conflict; 3]), (Cursor, [Conflict; 3])],
        ),
    ];
    let races = cases.into_iter().flat_map(|(concurrent, executions)| {
        executions
            .into_iter()
            .flat_map(move |(execution, outcomes)| {
                [BOUND - 1, BOUND, BOUND + 1].into_iter().zip(outcomes).map(
                    move |(degree, outcome)| async move {
                        let graph = fresh(DataScope::LegacyUnscoped).await;
                        let (_, neighbours) = hub(&graph, degree, None).await;
                        let concurrent = concurrent(&neighbours);
                        let case = format!("{degree} {execution:?} {concurrent:?}");
                        let mut ctx = write_context(&graph.db, graph.scope);
                        ctx.enable_request_write_scope().await.unwrap();
                        // `kind == "B"` drops every kind-`A` neighbour by the
                        // `Attribute` label row.
                        assert_eq!(
                            decide_once(&mut ctx, &evaluate_outside(), &neighbours, execution)
                                .await,
                            Vec::<u64>::new(),
                            "{case}"
                        );
                        concurrent.commit(&graph.db, graph.scope).await;
                        assert_eq!(finish(&mut ctx).await, outcome, "{case}");
                        graph.db.close().await.unwrap();
                    },
                )
            })
    });
    futures::future::join_all(races).await;
}

/// A pull cursor marks each pulled batch's label decisions with one call,
/// not one per row: one per growing batch within the bound (1, 2, ..., 128
/// rows, so 255 decisions in eight calls), one for the label row at the
/// batch that passes it, and none after, since the marked label row covers
/// the rest. The eager operator makes one call however many it decides.
#[tokio::test]
async fn cursors_mark_each_pulled_batch_with_one_call() {
    use super::super::filter::ExecutionMarks;
    use Execution::{Cursor, Eager};
    const BOUND: usize = ExecutionMarks::NODE_ROWS;
    let graph = fresh(DataScope::LegacyUnscoped).await;
    // Hub degree, then the mark calls of each execution.
    let cases = [
        (1, [(Eager, 1), (Cursor, 1)]),
        (BOUND - 1, [(Eager, 1), (Cursor, 8)]),
        (BOUND, [(Eager, 1), (Cursor, 9)]),
        (BOUND + 1, [(Eager, 1), (Cursor, 9)]),
        (8 * BOUND - 29, [(Eager, 1), (Cursor, 9)]),
    ];
    for (degree, executions) in cases {
        let (_, neighbours) = hub(&graph, degree, None).await;
        for (execution, calls) in executions {
            let mut ctx = write_context(&graph.db, graph.scope);
            ctx.enable_request_write_scope().await.unwrap();
            let before = mark_calls(&graph.db);
            assert_eq!(
                decide_once(&mut ctx, &evaluate_outside(), &neighbours, execution).await,
                Vec::<u64>::new(),
                "{degree} {execution:?}"
            );
            assert_eq!(
                mark_calls(&graph.db) - before,
                calls,
                "{degree} {execution:?}"
            );
            ctx.abort_request_write_scope();
        }
    }
    graph.db.close().await.unwrap();
}

/// Planned existence checks (`limit(1)`) and counts over a hub, as a write
/// request runs them. A miss decides every neighbour from the label row: up
/// to `ExecutionMarks::NODE_ROWS` of them, the check commits beside a create
/// of another `Attribute`; one more and it conflicts, as on a label-wide
/// read. A hit linked first ends the check before it decides any neighbour,
/// however large the hub, while the count still decides them all. Writes to
/// a neighbour the check decided conflict in both modes; a relabel of the
/// last neighbour that makes it match conflicts through its own row up to
/// the bound and through the label row past it.
#[tokio::test]
async fn planned_hub_checks_and_counts_mark_node_rows_up_to_the_bound() {
    use super::super::filter::ExecutionMarks;
    use Outcome::{Committed, Conflict};
    const BOUND: usize = ExecutionMarks::NODE_ROWS;
    /// The planned read over the hub.
    #[derive(Debug, Clone, Copy)]
    enum Check {
        /// `limit(1)`, a pull cursor that stops at its first hit.
        Exists,
        /// `count()`, which decides every neighbour.
        Count,
    }
    fn expand(group: u64) -> traversal::Traversal<traversal::OnNodes> {
        traversal::g()
            .n(NodeRef::id(group))
            .out(Some("LINK"))
            .where_(Predicate::eq("kind", "C"))
    }
    // Hub degree and whether a hit is linked first.
    let hubs = [
        (BOUND - 1, false),
        (BOUND, false),
        (BOUND + 1, false),
        (BOUND + 44, true),
    ];
    type Case = (fn(&[u64]) -> Concurrent, [(Check, [Outcome; 4]); 2]);
    // Outcomes per check and hub.
    let cases: [Case; 3] = [
        (
            |_| Concurrent::CreateUnrelated,
            [
                (Check::Exists, [Committed, Committed, Conflict, Committed]),
                (Check::Count, [Committed, Committed, Conflict, Conflict]),
            ],
        ),
        (
            |neighbours| Concurrent::Set(neighbours[0], "title", "touched"),
            [
                (Check::Exists, [Conflict, Conflict, Conflict, Committed]),
                (Check::Count, [Conflict; 4]),
            ],
        ),
        (
            |neighbours| Concurrent::RelabelWithKind(neighbours[neighbours.len() - 1], "Note", "C"),
            [
                (Check::Exists, [Conflict, Conflict, Conflict, Committed]),
                (Check::Count, [Conflict; 4]),
            ],
        ),
    ];
    let races = cases.into_iter().flat_map(|(concurrent, checks)| {
        checks.into_iter().flat_map(move |(check, outcomes)| {
            hubs.into_iter()
                .zip(outcomes)
                .map(move |((degree, linked_hit), outcome)| async move {
                    let graph = fresh(DataScope::LegacyUnscoped).await;
                    let hit = match linked_hit {
                        true => Some(create(&graph.db, graph.scope, "Attribute", Some("C")).await),
                        false => None,
                    };
                    let (group, neighbours) = hub(&graph, degree, hit).await;
                    let concurrent = concurrent(&neighbours);
                    let (read, expected) = match check {
                        Check::Exists => (
                            expand(group).limit(1).id(),
                            ExecutionValue::Scalars(
                                hit.map(ExecutionScalar::NodeId).into_iter().collect(),
                            ),
                        ),
                        Check::Count => (
                            expand(group).count(),
                            ExecutionValue::Count(usize::from(linked_hit)),
                        ),
                    };
                    let case = format!("{degree} hit {linked_hit} {check:?} {concurrent:?}");
                    let (value, actual) = race_planned(&graph, read, concurrent).await;
                    assert_eq!(value, expected, "{case}");
                    assert_eq!(actual, outcome, "{case}");
                    graph.db.close().await.unwrap();
                })
        })
    });
    futures::future::join_all(races).await;
}

/// Planned `ForEach` existence checks then edge inserts, each frame binding
/// the checked kind, so each resolves its own set and runs one execution of
/// it: frames over small neighbourhoods depend on their decided nodes only,
/// so they commit beside a create of another `Attribute`, and a frame over a
/// hub past the bound takes the label row, so a request that mixes both
/// conflicts with it, as does one with the hub alone. A small frame before
/// the hub frame keeps its node marks in the mixed request; one after it is
/// covered by the label row the hub frame marked, so it marks no node row,
/// and a write to its node that leaves the label alone commits. The hub
/// frame marks the neighbours of its batches within the bound before it
/// switches.
#[tokio::test]
async fn for_each_frames_mix_node_and_label_row_marks() {
    use super::super::filter::ExecutionMarks;
    use Frame::{Hub, Small};
    use Outcome::{Committed, Conflict};
    /// The group one frame checks and links.
    #[derive(Debug, Clone, Copy)]
    enum Frame {
        /// The group with three neighbours.
        Small,
        /// The group with `NODE_ROWS + 1` neighbours.
        Hub,
    }
    type Case = (&'static [Frame], fn(&[u64], &[u64]) -> Concurrent, Outcome);
    let cases: [Case; 10] = [
        (
            &[Small, Small],
            |_, _| Concurrent::CreateUnrelated,
            Committed,
        ),
        (&[Hub], |_, _| Concurrent::CreateUnrelated, Conflict),
        (&[Small, Hub], |_, _| Concurrent::CreateUnrelated, Conflict),
        (&[Hub, Small], |_, _| Concurrent::CreateUnrelated, Conflict),
        (
            &[Hub, Small],
            |small, _| Concurrent::Set(small[0], "title", "touched"),
            Committed,
        ),
        (
            &[Small, Hub],
            |small, _| Concurrent::Set(small[0], "title", "touched"),
            Conflict,
        ),
        (
            &[Hub, Small],
            |small, _| Concurrent::Set(small[0], "$label", "Note"),
            Conflict,
        ),
        (
            &[Small, Hub],
            |small, _| Concurrent::Set(small[0], "$label", "Note"),
            Conflict,
        ),
        (
            &[Small, Small],
            |_, hub| Concurrent::Set(hub[0], "title", "touched"),
            Committed,
        ),
        (
            &[Small, Hub],
            |_, hub| Concurrent::Set(hub[0], "title", "touched"),
            Conflict,
        ),
    ];
    futures::future::join_all(
        cases
            .into_iter()
            .map(|(frames, concurrent, outcome)| async move {
                let graph = fresh(DataScope::LegacyUnscoped).await;
                let (small_group, small) = hub(&graph, 3, None).await;
                let (big_group, big) = hub(&graph, ExecutionMarks::NODE_ROWS + 1, None).await;
                // No frame checks for its kind, so links to it change no result.
                let spare = create(&graph.db, graph.scope, "Attribute", Some("Z")).await;
                let concurrent = concurrent(&small, &big);
                let params = context::ParamBindings::default().with_value(
                    name("pairs"),
                    PropertyValue::Array(
                        frames
                            .iter()
                            .map(|frame| {
                                let from = match frame {
                                    Small => small_group,
                                    Hub => big_group,
                                };
                                PropertyValue::Object(
                                    [
                                        ("from".to_string(), PropertyValue::I64(from as i64)),
                                        ("kind".to_string(), PropertyValue::from("C")),
                                    ]
                                    .into_iter()
                                    .collect(),
                                )
                            })
                            .collect(),
                    ),
                );
                let request = batch::write_batch()
                    .for_each_param(
                        "pairs",
                        batch::write_batch()
                            .var_as(
                                "found",
                                traversal::g()
                                    .n(NodeRef::param("from"))
                                    .out(Some("LINK"))
                                    .where_(Predicate::eq(
                                        "kind",
                                        PropertyInput::Expr(Expr::param("kind")),
                                    ))
                                    .limit(1)
                                    .id(),
                            )
                            .var_as(
                                "linked",
                                traversal::g().n(NodeRef::param("from")).add_e(
                                    "LINK",
                                    NodeRef::id(spare),
                                    Vec::<(String, PropertyInput)>::new(),
                                ),
                            ),
                    )
                    .returning(["found"]);
                let mut ctx = run_planned_write(&graph.db, &request, params).await;
                concurrent.commit(&graph.db, graph.scope).await;
                let actual = match ctx.commit_request_write_scope().await {
                    Ok(()) => Committed,
                    Err(error) if error.is_transaction_conflict() => Conflict,
                    Err(error) => panic!("unexpected commit error: {error}"),
                };
                assert_eq!(actual, outcome, "{frames:?} {concurrent:?}");
                graph.db.close().await.unwrap();
            }),
    )
    .await;
}
