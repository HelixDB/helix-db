//! Executable-plan interpreter.
//!
//! This interpreter consumes [`helix_planner::exec::ExecutablePlan`] directly.
//! It does not choose access paths, rewrite predicates, or infer dependencies;
//! those are planner responsibilities encoded in the executable DAG.

/// Selects how a read with no request view proceeds.
///
/// Every production read must run inside a request view, so non-test builds
/// expand only `closed`, the fail-closed arm; `relaxed` is dropped unparsed by
/// name resolution, exactly like `#[cfg(test)]` code. Unit tests may read live
/// handles directly through `relaxed`, unless a [`StrictRequestViews`] guard is
/// held, in which case they get the same `closed` arm production does.
#[cfg(test)]
macro_rules! outside_request_view {
    (relaxed: $relaxed:block, closed: $closed:expr $(,)?) => {
        if crate::execution::interpreter::request_views_required() {
            $closed
        } else {
            $relaxed
        }
    };
}
#[cfg(not(test))]
macro_rules! outside_request_view {
    (relaxed: $relaxed:block, closed: $closed:expr $(,)?) => {
        $closed
    };
}

#[cfg(test)]
thread_local! {
    static STRICT_REQUEST_VIEWS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Holds production's fail-closed reads outside request views on this thread.
#[cfg(test)]
pub(crate) struct StrictRequestViews;

#[cfg(test)]
impl StrictRequestViews {
    /// Makes reads without a request view fail closed until the guard drops.
    pub(crate) fn hold() -> Self {
        STRICT_REQUEST_VIEWS.with(|strict| strict.set(true));
        Self
    }
}

#[cfg(test)]
impl Drop for StrictRequestViews {
    fn drop(&mut self) {
        STRICT_REQUEST_VIEWS.with(|strict| strict.set(false));
    }
}

/// Whether reads without a request view fail closed on this thread.
#[cfg(test)]
pub(crate) fn request_views_required() -> bool {
    STRICT_REQUEST_VIEWS.with(std::cell::Cell::get)
}

mod access;
mod control;
mod count;
mod ddl;
mod dependencies;
mod dispatch;
#[cfg(test)]
mod early_termination_tests;
#[cfg(test)]
mod id_point_read_tests;
mod mutation;
mod pull;
#[cfg(test)]
mod range_window_tests;
pub(crate) mod read_view;
#[cfg(test)]
mod repeat_frontier_tests;
mod reserved;
mod row_mode;
mod rows;
mod runtime_context;
mod scheduler;
mod shortest_path;
mod state;
mod storage;
mod stream;
mod subplan;
#[cfg(test)]
mod test_support;
mod types;

#[cfg(test)]
#[path = "../../../tests/unit/interpreter_contracts.rs"]
mod contract_tests;
#[cfg(any(
    test,
    all(feature = "bench-internals", feature = "index-lifecycle-testing")
))]
mod text_fixtures;
#[cfg(all(
    feature = "index-lifecycle-testing",
    any(test, feature = "bench-internals")
))]
pub(crate) mod text_transaction_benchmark;

#[cfg(test)]
pub(crate) use access::SubstringCandidateSource;
pub use types::{
    ElementRef, ExecutionResult, ExecutionRow, ExecutionScalar, ExecutionValue, FoldedStream,
    ReturnedValue, ReturnedValues, RowPath, RowSack, RowVirtualProperties,
};
use types::{ExecutionValueSlot, ExecutionValueStore};

#[cfg(test)]
use helix_ast::expr::{Expr, Predicate};
use helix_planner::{context, exec, ir};

use self::runtime_context::ExecutionContext;
use crate::encoding::keys;
use crate::encoding::keys::scope::DataScope;
use crate::encoding::property::decode_properties;
use crate::encoding::property::property_value::PropertyValue as DbPropertyValue;
use crate::encoding::property::Property;
use crate::encoding::v2::values;
use crate::error::{HelixDbError, Result};
use crate::HelixDB;

/// Step-by-step executor for planner executable IR.
pub struct Interpreter<'db> {
    db: &'db HelixDB,
    ctx: ExecutionContext<'db>,
}

impl<'db> Interpreter<'db> {
    /// Create an interpreter for one request.
    pub fn new(db: &'db HelixDB, params: context::ParamBindings) -> Self {
        Self::new_scoped(db, params, DataScope::LegacyUnscoped)
    }

    /// Create an interpreter for one tenant-scoped request.
    pub fn new_scoped(
        db: &'db HelixDB,
        params: context::ParamBindings,
        tenant_scope: DataScope,
    ) -> Self {
        Self::new_scoped_controlled(
            db,
            params,
            tenant_scope,
            crate::execution_control::ExecutionControl::unlimited(),
        )
    }

    /// Create an interpreter with request-scoped monotonic cancellation.
    pub fn new_scoped_controlled(
        db: &'db HelixDB,
        params: context::ParamBindings,
        tenant_scope: DataScope,
        execution_control: crate::execution_control::ExecutionControl,
    ) -> Self {
        Self {
            db,
            ctx: ExecutionContext::new_scoped_controlled(
                db,
                params,
                tenant_scope,
                execution_control,
            ),
        }
    }

    /// Create an interpreter coupled to the catalog observation used for planning.
    pub(crate) fn new_scoped_controlled_prepared(
        db: &'db HelixDB,
        params: context::ParamBindings,
        tenant_scope: DataScope,
        execution_control: crate::execution_control::ExecutionControl,
        proof: crate::CatalogRefreshProof,
    ) -> Self {
        let catalog_freshness = if db.catalog_refresh_proof_belongs_to(&proof, tenant_scope) {
            runtime_context::PendingCatalogFreshness::Prepared(proof)
        } else {
            runtime_context::PendingCatalogFreshness::Unverified
        };
        Self {
            db,
            ctx: ExecutionContext::new_scoped_controlled_with_catalog_freshness(
                db,
                params,
                tenant_scope,
                execution_control,
                catalog_freshness,
            ),
        }
    }

    /// Selects read-request visibility of unpublished vector/text work.
    ///
    /// Write plans ignore this and always search strongly.
    pub(crate) const fn with_search_consistency(
        mut self,
        consistency: helix_ast::query::SearchConsistency,
    ) -> Self {
        self.ctx.search_consistency = consistency;
        self
    }

    /// Selects when this request's graph commits return.
    ///
    /// Reads never commit, and an index DDL request always returns once its
    /// DDL is durable.
    pub(crate) const fn with_commit_durability(
        mut self,
        durability: crate::transaction::CommitDurability,
    ) -> Self {
        self.ctx.commit_durability = durability;
        self
    }

    /// Execute a validated plan, keeping its root output, unreturned variables,
    /// and requested returns in the result.
    pub async fn execute(self, plan: &exec::ExecutablePlan) -> Result<ExecutionResult> {
        self.run(plan, |ctx| {
            ctx.finish(plan.root(), plan.executable_returns())
        })
        .await
        .map(|(result, _)| result)
    }

    /// Execute a validated executable plan and keep only its requested
    /// returns, which move out of the interpreter without being copied, and
    /// the time the request spent committing.
    pub(crate) async fn execute_returns(
        self,
        plan: &exec::ExecutablePlan,
    ) -> Result<(ReturnedValues, crate::query_resources::CommitTimings)> {
        self.run(plan, |ctx| ctx.finish_returns(plan.executable_returns()))
            .await
    }

    /// Runs the request lifecycle around `finish`, which shapes the result
    /// once execution and any commit have succeeded. The result comes with
    /// the time the request spent committing.
    async fn run<T>(
        mut self,
        plan: &exec::ExecutablePlan,
        finish: impl FnOnce(&mut ExecutionContext<'db>) -> Result<T>,
    ) -> Result<(T, crate::query_resources::CommitTimings)> {
        self.ctx.check_execution_deadline()?;
        let request_mode = RequestExecutionMode::try_from(plan)?;
        match request_mode {
            RequestExecutionMode::Read | RequestExecutionMode::IndexDdl => {
                self.ctx.enable_request_read_view().await?
            }
            RequestExecutionMode::GraphWrite => {
                self.ensure_writer()?;
                self.ctx.enable_request_write_scope().await?;
            }
        }

        if let Err(err) = self.ctx.check_execution_deadline() {
            self.ctx.abort_request_write_scope();
            return Err(err);
        }

        let result = self
            .ctx
            .execute_steps(
                plan.steps(),
                plan.execution_order(),
                plan.root(),
                plan.execution_program(),
            )
            .await;
        // Index DDL commits applied, so its request waits for durability
        // once for all of it, failed or not, as each DDL used to wait, and
        // as that wait was, within the request's deadline and the durable
        // wait limit. It covers every visible write: a DDL that changed
        // nothing commits nothing, and its receipt may rest on a racing DDL's
        // applied record.
        let result = match request_mode {
            RequestExecutionMode::IndexDdl => {
                let durable_started = std::time::Instant::now();
                let durable = self
                    .ctx
                    .execution_control
                    .run_within(
                        self.ctx.durable_wait_limit,
                        self.ctx.db.await_visible_writes_durable(),
                    )
                    .await;
                self.ctx
                    .commit_timings
                    .add(crate::query_resources::CommitTimings {
                        commit: None,
                        durable: Some(durable_started.elapsed()),
                        substring: None,
                    });
                // Applied writes still need reconciliation if durability fails,
                // even when a later statement failed too. Keep that error in
                // the log without hiding the durability failure from the caller.
                if let Err(error) = &result
                    && let Err(durable_error) = &durable
                {
                    tracing::warn!(%error, %durable_error, "Index DDL execution and durability wait failed");
                }
                durable.and(result)
            }
            RequestExecutionMode::Read | RequestExecutionMode::GraphWrite => result,
        };
        if let Err(err) = result {
            self.ctx.abort_request_write_scope();
            return Err(err);
        }

        if let Err(err) = self.ctx.check_execution_deadline() {
            self.ctx.abort_request_write_scope();
            return Err(err);
        }

        if request_mode == RequestExecutionMode::GraphWrite
            && let Err(err) = self.ctx.commit_request_write_scope().await
        {
            self.ctx.abort_request_write_scope();
            return Err(err);
        }
        if request_mode == RequestExecutionMode::Read
            && let Err(error) = self.ctx.validate_request_read_view()
        {
            return Err(error);
        }
        let result = finish(&mut self.ctx);
        if result.is_ok()
            && matches!(
                request_mode,
                RequestExecutionMode::Read | RequestExecutionMode::IndexDdl
            )
        {
            self.ctx.close_request_read_view()?;
        }
        result.map(|value| (value, self.ctx.request_timings()))
    }
}

/// Request-owned storage boundary derived from the validated executable plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RequestExecutionMode {
    Read,
    GraphWrite,
    IndexDdl,
}

/// Side effects reachable from one executable operation, including subplans.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RequestSideEffects {
    None,
    GraphMutation,
    IndexDdl,
    Mixed,
}

impl RequestSideEffects {
    const fn combine(self, other: Self) -> Self {
        match (self, other) {
            (Self::None, effect) | (effect, Self::None) => effect,
            (Self::GraphMutation, Self::GraphMutation) => Self::GraphMutation,
            (Self::IndexDdl, Self::IndexDdl) => Self::IndexDdl,
            (Self::Mixed, _)
            | (_, Self::Mixed)
            | (Self::GraphMutation, Self::IndexDdl)
            | (Self::IndexDdl, Self::GraphMutation) => Self::Mixed,
        }
    }

    fn subplan(plan: &exec::ExecutableSubplan) -> Self {
        plan.steps().iter().fold(Self::None, |effects, step| {
            effects.combine(Self::operation(&step.op))
        })
    }

    fn operation(operation: &exec::ExecOp) -> Self {
        match operation {
            exec::ExecOp::Mutation { .. } => Self::GraphMutation,
            exec::ExecOp::IndexDdl { plan } => {
                if plan.requires_isolated_catalog_transaction() {
                    Self::IndexDdl
                } else {
                    Self::None
                }
            }
            exec::ExecOp::Branch { plan } => match plan {
                exec::ExecBranchPlan::Union(plans) => {
                    plans.iter().fold(Self::None, |effects, plan| {
                        effects.combine(Self::subplan(plan))
                    })
                }
                exec::ExecBranchPlan::Coalesce(plans) => {
                    plans.iter().fold(Self::None, |effects, plan| {
                        effects.combine(Self::subplan(plan))
                    })
                }
                exec::ExecBranchPlan::Choose { then_plan, .. } => Self::subplan(then_plan),
                exec::ExecBranchPlan::ChooseElse {
                    then_plan,
                    else_plan,
                    ..
                } => Self::subplan(then_plan).combine(Self::subplan(else_plan)),
                exec::ExecBranchPlan::Optional(plan) => Self::subplan(plan),
            },
            exec::ExecOp::Repeat { plan } => Self::subplan(&plan.body),
            exec::ExecOp::ForEach { body, .. } => Self::subplan(body),
            exec::ExecOp::Access { .. }
            | exec::ExecOp::Count { .. }
            | exec::ExecOp::KvRead(_)
            | exec::ExecOp::Expand { .. }
            | exec::ExecOp::VectorSearch { .. }
            | exec::ExecOp::TextSearch { .. }
            | exec::ExecOp::HybridSearch { .. }
            | exec::ExecOp::Filter { .. }
            | exec::ExecOp::IndexMembership { .. }
            | exec::ExecOp::Grep { .. }
            | exec::ExecOp::Limit { .. }
            | exec::ExecOp::Skip { .. }
            | exec::ExecOp::Range { .. }
            | exec::ExecOp::Distinct
            | exec::ExecOp::Order { .. }
            | exec::ExecOp::Project { .. }
            | exec::ExecOp::Aggregate { .. }
            | exec::ExecOp::Variable { .. }
            | exec::ExecOp::ShortestPath { .. }
            | exec::ExecOp::Merge { .. }
            | exec::ExecOp::Reserved { .. }
            | exec::ExecOp::Barrier { .. }
            | exec::ExecOp::Noop => Self::None,
        }
    }
}

impl TryFrom<&exec::ExecutablePlan> for RequestExecutionMode {
    type Error = HelixDbError;

    fn try_from(plan: &exec::ExecutablePlan) -> Result<Self> {
        let side_effects = plan
            .steps()
            .iter()
            .fold(RequestSideEffects::None, |effects, step| {
                effects.combine(RequestSideEffects::operation(&step.op))
            });
        match (plan.kind(), side_effects) {
            (ir::PlanKind::Read, RequestSideEffects::None) => Ok(Self::Read),
            (ir::PlanKind::Write, RequestSideEffects::None | RequestSideEffects::GraphMutation) => {
                Ok(Self::GraphWrite)
            }
            (ir::PlanKind::Write, RequestSideEffects::IndexDdl) => Ok(Self::IndexDdl),
            (ir::PlanKind::Read, _) | (ir::PlanKind::Write, RequestSideEffects::Mixed) => {
                Err(HelixDbError::InvariantViolation(
                    "validated executable plan mixes incompatible request transaction modes"
                        .to_string(),
                ))
            }
        }
    }
}

#[cfg(test)]
mod request_execution_mode_tests {
    use super::*;

    fn mutation() -> exec::ExecOp {
        exec::ExecOp::Mutation {
            plan: exec::ExecMutationPlan::AddNodeSource {
                label: test_support::name("User"),
                properties: test_support::assignments(Vec::new()),
            },
        }
    }

    fn index_ddl() -> exec::ExecOp {
        exec::ExecOp::IndexDdl {
            plan: ir::IndexDdlPlan::RetryOperation {
                operation_id: ir::IndexOperationId::try_new("07070707-0707-0707-0707-070707070707")
                    .unwrap(),
            },
        }
    }

    fn index_status() -> exec::ExecOp {
        exec::ExecOp::IndexDdl {
            plan: ir::IndexDdlPlan::GetOperation {
                operation_id: ir::IndexOperationId::try_new("07070707-0707-0707-0707-070707070707")
                    .unwrap(),
            },
        }
    }

    fn for_each(body: exec::ExecutableSubplan) -> exec::ExecOp {
        exec::ExecOp::ForEach {
            param: test_support::name("items"),
            body: Box::new(body),
        }
    }

    #[test]
    fn nested_index_ddl_uses_operation_owned_catalog_transaction_mode() {
        let body = test_support::subplan(vec![test_support::step(1, Vec::new(), index_ddl())], 1);
        let plan = test_support::executable(
            ir::PlanKind::Write,
            vec![test_support::step(1, Vec::new(), for_each(body))],
            1,
        );

        assert_eq!(
            RequestExecutionMode::try_from(&plan).unwrap(),
            RequestExecutionMode::IndexDdl
        );
    }

    #[test]
    fn nested_graph_mutation_uses_request_write_transaction_mode() {
        let body = test_support::subplan(vec![test_support::step(1, Vec::new(), mutation())], 1);
        let plan = test_support::executable(
            ir::PlanKind::Write,
            vec![test_support::step(1, Vec::new(), for_each(body))],
            1,
        );

        assert_eq!(
            RequestExecutionMode::try_from(&plan).unwrap(),
            RequestExecutionMode::GraphWrite
        );
    }

    #[test]
    fn nested_mixed_writes_are_rejected_before_any_transaction_opens() {
        let first = exec::ExecStepId::new(1).unwrap();
        let body = test_support::subplan(
            vec![
                test_support::step(1, Vec::new(), mutation()),
                test_support::step(2, vec![first], index_ddl()),
            ],
            2,
        );
        let plan = test_support::executable(
            ir::PlanKind::Write,
            vec![test_support::step(1, Vec::new(), for_each(body))],
            1,
        );

        assert!(matches!(
            RequestExecutionMode::try_from(&plan),
            Err(HelixDbError::InvariantViolation(message))
                if message.contains("incompatible request transaction modes")
        ));
    }

    #[test]
    fn read_plan_cannot_hide_a_nested_mutation() {
        let body = test_support::subplan(vec![test_support::step(1, Vec::new(), mutation())], 1);
        let plan = test_support::executable(
            ir::PlanKind::Read,
            vec![test_support::step(1, Vec::new(), for_each(body))],
            1,
        );

        assert!(matches!(
            RequestExecutionMode::try_from(&plan),
            Err(HelixDbError::InvariantViolation(_))
        ));
    }

    #[test]
    fn index_operation_status_remains_a_read_request() {
        let plan = test_support::executable(
            ir::PlanKind::Read,
            vec![test_support::step(1, Vec::new(), index_status())],
            1,
        );

        assert_eq!(
            RequestExecutionMode::try_from(&plan).unwrap(),
            RequestExecutionMode::Read
        );
    }

    #[test]
    fn graph_write_with_index_status_stays_one_write_transaction() {
        let first = exec::ExecStepId::new(1).unwrap();
        let second = exec::ExecStepId::new(2).unwrap();
        let plan = test_support::executable(
            ir::PlanKind::Write,
            vec![
                test_support::step(1, Vec::new(), mutation()),
                test_support::step(2, vec![first], index_status()),
                test_support::step(3, vec![second], mutation()),
            ],
            3,
        );

        assert_eq!(
            RequestExecutionMode::try_from(&plan).unwrap(),
            RequestExecutionMode::GraphWrite
        );
    }
}

#[cfg(test)]
mod cancellation_tests {
    use super::*;

    #[tokio::test]
    async fn elapsed_deadline_aborts_write_before_any_mutation() {
        let db = test_support::open_db("deadline-precommit-abort").await;
        let plan = test_support::executable(
            ir::PlanKind::Write,
            vec![test_support::step(
                1,
                Vec::new(),
                exec::ExecOp::Mutation {
                    plan: exec::ExecMutationPlan::AddNodeSource {
                        label: test_support::name("User"),
                        properties: test_support::assignments(Vec::new()),
                    },
                },
            )],
            1,
        );

        let error = db
            .execute_scoped_controlled(
                &plan,
                context::ParamBindings::default(),
                DataScope::LegacyUnscoped,
                crate::execution_control::ExecutionControl::from_timeout(std::time::Duration::ZERO),
            )
            .await
            .expect_err("expired write must not execute");
        assert!(matches!(error, HelixDbError::QueryDeadlineExceeded));

        let node_key = keys::DataKey::Data {
            scope: DataScope::LegacyUnscoped,
            kind: keys::DataKeyKind::NodeProperty(keys::NodePropertyKey::new(0)),
        }
        .to_bytes();
        assert!(db.inner_db().get(node_key).await.unwrap().is_none());
    }
}

#[cfg(test)]
mod cutover_tests {
    use helix_ast::value::PropertyValue;

    use super::*;

    /// Reads the operations queued for one hidden build generation.
    async fn queued_operations(
        db: &crate::HelixDB,
        index_id: crate::index_lifecycle::IndexId,
        generation: crate::index_lifecycle::IndexGenerationId,
    ) -> Vec<crate::encoding::v2::values::indexes::operation_queue::QueuedOperation> {
        let target = crate::index_lifecycle::queue::QueueTarget::new(
            DataScope::LegacyUnscoped,
            index_id,
            generation,
        );
        let value = db
            .inner_db()
            .get(target.key())
            .await
            .unwrap()
            .expect("the graph write committed its queue operand");
        crate::encoding::v2::values::indexes::operation_queue::OperationQueue::decode(&value)
            .unwrap()
            .operations()
            .to_vec()
    }

    #[tokio::test]
    async fn graph_write_enqueues_vector_operation_in_its_graph_transaction() {
        let db = test_support::open_db("mutation-v2-vector-build-delta").await;
        let definition = crate::index_lifecycle::ValidatedDynamicIndexDefinition::try_from(
            crate::config::VectorIndexDefinition::new_node(
                "User",
                "embedding",
                3,
                crate::search::vector::VectorDistanceMetric::Cosine,
            )
            .expect("vector definition"),
        )
        .expect("validated vector definition");
        let source_upper_bound = crate::index_lifecycle::IndexCursor::try_new(
            keys::DataKey::Data {
                scope: DataScope::LegacyUnscoped,
                kind: keys::DataKeyKind::NodeProperty(keys::NodePropertyKey::new(0)),
            }
            .to_bytes(),
        )
        .expect("typed source cursor");
        let crate::HelixStorage::Writer(writer) = db.storage() else {
            panic!("test database is a writer");
        };
        let receipt = crate::index_lifecycle::lifecycle::create_index_operation(
            writer.db(),
            DataScope::LegacyUnscoped,
            definition,
            ir::IndexCreateMode::ErrorIfExists,
            crate::index_lifecycle::lifecycle::InitialBuildProgress::vector(source_upper_bound),
        )
        .await
        .expect("vector build fixture is enqueued");
        let crate::index_lifecycle::IndexDdlReceipt::Accepted {
            index_id,
            generation,
            ..
        } = receipt
        else {
            panic!("new vector build must be accepted");
        };
        let plan = test_support::executable(
            ir::PlanKind::Write,
            vec![test_support::step(
                1,
                Vec::new(),
                exec::ExecOp::Mutation {
                    plan: exec::ExecMutationPlan::AddNodeSource {
                        label: test_support::name("User"),
                        properties: test_support::assignments(vec![
                            ("email", PropertyValue::from("indexed@example.com")),
                            ("embedding", PropertyValue::F32Array(vec![1.0, 0.0, 0.0])),
                        ]),
                    },
                },
            )],
            1,
        );

        db.execute(&plan, context::ParamBindings::default())
            .await
            .expect("graph mutation and vector operation commit together");

        let operations = queued_operations(&db, index_id, generation).await;
        let [operation] = operations.as_slice() else {
            panic!("one graph write queues exactly one operation: {operations:?}");
        };
        let crate::encoding::v2::values::indexes::operation_queue::QueuedPayload::Vector(payload) =
            operation.payload()
        else {
            panic!("a vector build queues a vector payload");
        };
        assert!(payload.previous.is_none());
        assert_eq!(
            payload
                .replacement
                .as_ref()
                .map(|replacement| replacement.vector().to_vec()),
            Some(vec![1.0, 0.0, 0.0])
        );

        let allocator_key = keys::DataKey::Global {
            kind: keys::GlobalKeyKind::Metadata(keys::metadata::MetadataKey::next_node_id_key()),
        }
        .to_bytes();
        assert!(db.inner_db().get(&allocator_key).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn graph_write_enqueues_text_operation_in_its_graph_transaction() {
        let db = test_support::open_db("mutation-v2-text-build-delta").await;
        let definition = crate::index_lifecycle::ValidatedDynamicIndexDefinition::try_from(
            crate::config::TextIndexDefinition::new_node("User", "bio").expect("text definition"),
        )
        .expect("validated text definition");
        let source_upper_bound = crate::index_lifecycle::IndexCursor::try_new(
            keys::DataKey::Data {
                scope: DataScope::LegacyUnscoped,
                kind: keys::DataKeyKind::NodeProperty(keys::NodePropertyKey::new(0)),
            }
            .to_bytes(),
        )
        .expect("typed source cursor");
        let crate::HelixStorage::Writer(writer) = db.storage() else {
            panic!("test database is a writer");
        };
        let receipt = crate::index_lifecycle::lifecycle::create_index_operation(
            writer.db(),
            DataScope::LegacyUnscoped,
            definition,
            ir::IndexCreateMode::ErrorIfExists,
            crate::index_lifecycle::lifecycle::InitialBuildProgress::text(source_upper_bound),
        )
        .await
        .expect("text build fixture is enqueued");
        let crate::index_lifecycle::IndexDdlReceipt::Accepted {
            index_id,
            generation,
            ..
        } = receipt
        else {
            panic!("new text build must be accepted");
        };
        let plan = test_support::executable(
            ir::PlanKind::Write,
            vec![test_support::step(
                1,
                Vec::new(),
                exec::ExecOp::Mutation {
                    plan: exec::ExecMutationPlan::AddNodeSource {
                        label: test_support::name("User"),
                        properties: test_support::assignments(vec![(
                            "bio",
                            PropertyValue::from("coalesced text delta"),
                        )]),
                    },
                },
            )],
            1,
        );

        db.execute(&plan, context::ParamBindings::default())
            .await
            .expect("graph mutation and text operation commit together");

        let operations = queued_operations(&db, index_id, generation).await;
        let [operation] = operations.as_slice() else {
            panic!("one graph write queues exactly one operation: {operations:?}");
        };
        let crate::encoding::v2::values::indexes::operation_queue::QueuedPayload::Text(payload) =
            operation.payload()
        else {
            panic!("a text build queues a text payload");
        };
        assert_eq!(
            payload
                .replacement
                .as_ref()
                .map(|replacement| replacement.text().to_string()),
            Some("coalesced text delta".to_string())
        );
    }
}
