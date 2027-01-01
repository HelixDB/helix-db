//! Paired databases: a baseline with no substring index and a subject in one
//! [`Mode`]. Every write goes to both and must answer the same; every read is
//! compared, rows, order, annotations and errors.
//!
//! Both are writers with explicit lifecycle scheduling, so nothing advances
//! or publishes unless a step says so. Setup and modes use public DDL and the
//! `index-lifecycle-testing` stepping and publication hooks only.

use std::future::Future;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use db::config::DbConfig;
use db::error::HelixDbError;
use db::index_lifecycle_testing::{LifecycleTestController, LifecycleTestScheduling};
use db::{HelixDB, HelixDbSource};
use helix_ast::batch::{self, ReadBatch};
use helix_ast::error_code::QueryErrorCode;
use helix_ast::index::IndexSpec;
use helix_ast::query::QueryRequest;
use helix_ast::traversal::{self, Terminal, Traversal, WriteEnabled};
use helix_planner::{context, exec, planning};
use serde_json::Value;

use super::query::{Element, APP, TENANT};

const LIFECYCLE_TURNS: usize = 4_096;
const CONFLICT_RETRY: Duration = Duration::from_secs(30);
const STACK_BYTES: usize = 16 * 1024 * 1024;

/// The subject's substring index state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// No substring index: the subject is a second baseline.
    NoIndex,
    /// Created and never advanced.
    Building,
    /// Created, then dropped before it built; the abort never advances.
    Aborting,
    /// Built after the initial load; every later write is published before
    /// the next read.
    Active,
    /// Built after the initial load; later writes stay queued.
    PublisherPaused,
    /// Built, then dropped; the drop never advances.
    Dropping,
}

impl Mode {
    pub const fn has_index(self) -> bool {
        !matches!(self, Self::NoIndex)
    }

    /// Modes whose index steps can drop and rebuild it.
    pub const fn rebuilds(self) -> bool {
        matches!(self, Self::Active | Self::PublisherPaused)
    }
}

/// Which text a mode's substring indexes cover on the subject.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Coverage {
    /// The `body` property.
    Body,
    /// Every String property of the label.
    AllStrings,
    /// Both: `body` reads its own index and every other property the
    /// all-strings one.
    Both,
}

impl Coverage {
    /// Whether the subject's indexes hold `property`'s String values.
    pub fn indexes(self, property: &str) -> bool {
        match self {
            Self::Body => property == "body",
            Self::AllStrings | Self::Both => true,
        }
    }
}

/// How the subject chooses between reading its index and scanning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cost {
    /// Read the index whenever an Active generation can serve a filter: the
    /// fixtures are far below the size at which the cost rule picks it.
    PreferIndex,
    /// The production cost rule.
    Rule,
}

/// Which prefilter properties carry an equality index on both databases.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Prefilters {
    pub tenant: bool,
    pub app: bool,
}

pub type Answer = Result<Value, QueryErrorCode>;

pub struct Pair {
    pub mode: Mode,
    pub coverage: Coverage,
    pub element: Element,
    baseline: HelixDB,
    subject: HelixDB,
    /// Cleared while a rebuild is under way: a Building generation's queue
    /// publishes only after it activates.
    publishing: AtomicBool,
}

impl Pair {
    /// Opens both databases and builds the prefilter equality indexes.
    pub async fn open(
        mode: Mode,
        coverage: Coverage,
        element: Element,
        prefilters: Prefilters,
        cost: Cost,
    ) -> Self {
        let pair = Self {
            mode,
            coverage,
            element,
            baseline: open_writer("baseline").await,
            subject: open_writer("subject").await,
            publishing: AtomicBool::new(true),
        };
        if mode.has_index() && cost == Cost::PreferIndex {
            pair.subject.prefer_substring_index_for_lifecycle_testing();
        }
        let label = element.indexed_label();
        for (property, indexed) in [(TENANT, prefilters.tenant), (APP, prefilters.app)] {
            if !indexed {
                continue;
            }
            let spec = match element {
                Element::Node => IndexSpec::node_equality(label, property),
                Element::Edge => IndexSpec::edge_equality(label, property),
            };
            for db in [&pair.baseline, &pair.subject] {
                build(db, spec.clone()).await;
            }
        }
        pair
    }

    /// Puts the subject's substring indexes into this pair's mode.
    pub async fn enter_mode(&self) {
        let db = &self.subject;
        for spec in self.substrings() {
            match self.mode {
                Mode::NoIndex => {}
                Mode::Building => {
                    ddl(db, traversal::g().create_index_if_not_exists(spec)).await;
                }
                Mode::Aborting => {
                    ddl(db, traversal::g().create_index_if_not_exists(spec.clone())).await;
                    ddl(db, traversal::g().drop_index(spec)).await;
                }
                Mode::Active | Mode::PublisherPaused => build(db, spec).await,
                Mode::Dropping => {
                    build(db, spec.clone()).await;
                    ddl(db, traversal::g().drop_index(spec)).await;
                }
            }
        }
        self.publish().await;
    }

    /// Drops and rebuilds the subject's indexes, in modes that build them.
    pub async fn drop_and_rebuild(&self) {
        if !self.mode.rebuilds() {
            return;
        }
        let db = &self.subject;
        for spec in self.substrings() {
            ddl(db, traversal::g().drop_index(spec)).await;
        }
        drain(db).await;
        for spec in self.substrings() {
            build(db, spec).await;
        }
        self.publish().await;
    }

    /// Drops the subject's indexes and creates them again without advancing
    /// the builds, in modes that build them; writes then stay unpublished
    /// until [`Self::finish_rebuild`]. Returns the create operations.
    pub async fn start_rebuild(&self) -> Option<Vec<String>> {
        if !self.mode.rebuilds() {
            return None;
        }
        let db = &self.subject;
        for spec in self.substrings() {
            ddl(db, traversal::g().drop_index(spec)).await;
        }
        drain(db).await;
        self.publishing.store(false, Ordering::Relaxed);
        let mut operations = Vec::new();
        for spec in self.substrings() {
            operations.push(ddl(db, traversal::g().create_index_if_not_exists(spec)).await);
        }
        Some(operations)
    }

    /// Advances each discoverable lifecycle operation of the subject one
    /// step.
    pub async fn advance(&self) {
        advance(&self.subject).await;
    }

    /// Drives the rebuild [`Self::start_rebuild`] began until it is Active,
    /// then publishes as the mode does.
    pub async fn finish_rebuild(&self, operations: Vec<String>) {
        let db = &self.subject;
        drain(db).await;
        for (operation_id, spec) in operations.into_iter().zip(self.substrings()) {
            assert_succeeded(db, operation_id, &spec).await;
        }
        self.publishing.store(true, Ordering::Relaxed);
        self.publish().await;
    }

    /// The subject's substring indexes, in creation order.
    fn substrings(&self) -> Vec<IndexSpec> {
        let label = self.element.indexed_label();
        let body = match self.element {
            Element::Node => IndexSpec::node_substring(label, "body"),
            Element::Edge => IndexSpec::edge_substring(label, "body"),
        };
        let all = match self.element {
            Element::Node => IndexSpec::node_substring_all_strings(label),
            Element::Edge => IndexSpec::edge_substring_all_strings(label),
        };
        match self.coverage {
            Coverage::Body => vec![body],
            Coverage::AllStrings => vec![all],
            Coverage::Both => vec![body, all],
        }
    }

    /// Publishes the subject's queued index work in `Active` mode.
    async fn publish(&self) {
        if self.mode == Mode::Active && self.publishing.load(Ordering::Relaxed) {
            self.subject
                .publish_index_queues_for_lifecycle_testing()
                .await
                .expect("queued substring work publishes");
        }
    }

    /// Runs one write on both databases; their answers must agree.
    pub async fn write(&self, request: QueryRequest, context: &str) -> Answer {
        let answer = self.compare(request, context).await;
        self.publish().await;
        answer
    }

    /// Runs one write on the subject only, publishing on success.
    pub async fn write_subject(&self, request: QueryRequest) -> Result<Value, HelixDbError> {
        let answer = retry(&self.subject, request).await;
        if answer.is_ok() {
            self.publish().await;
        }
        answer
    }

    /// Runs one request on both databases and returns the shared answer.
    pub async fn compare(&self, request: QueryRequest, context: &str) -> Answer {
        let baseline = retry(&self.baseline, request.clone())
            .await
            .map_err(|error| error.error_code());
        let subject = retry(&self.subject, request)
            .await
            .map_err(|error| error.error_code());
        assert_eq!(
            subject, baseline,
            "{:?} {:?} {:?} subject differs from no-index: {context}",
            self.mode, self.coverage, self.element
        );
        baseline
    }

    /// Runs one read request on both databases and returns its `rows`.
    pub async fn rows(&self, request: QueryRequest, context: &str) -> Answer {
        self.compare(request, context)
            .await
            .map(|mut response| response["rows"].take())
    }

    /// Runs one Cypher statement on both databases; errors compare by
    /// message.
    pub async fn compare_cypher(
        &self,
        statement: &str,
        parameters: Value,
    ) -> Result<Value, String> {
        let request = || -> db::cypher::Request {
            serde_json::from_value(serde_json::json!({
                "query": statement,
                "parameters": parameters,
            }))
            .expect("Cypher request is well formed")
        };
        let mut answers = Vec::with_capacity(2);
        for db in [&self.baseline, &self.subject] {
            answers.push(
                db.cypher(request())
                    .await
                    .map(|response| {
                        serde_json::json!({"columns": response.columns, "rows": response.rows})
                    })
                    .map_err(|error| error.to_string()),
            );
        }
        let [baseline, subject] = <[_; 2]>::try_from(answers).expect("two answers");
        assert_eq!(
            subject, baseline,
            "{:?} {:?} {:?} Cypher differs from no-index: {statement} {parameters}",
            self.mode, self.coverage, self.element
        );
        baseline
    }

    /// Plans `read` on both databases now, for [`Self::execute`] later.
    pub fn plan(&self, read: &ReadBatch) -> [Result<exec::ExecutablePlan, String>; 2] {
        [&self.baseline, &self.subject].map(|db| {
            planning::plan_read_batch(read, &db.planner_context(context::ParamBindings::default()))
                .map_err(|error| error.to_string())
        })
    }

    /// Executes plans from [`Self::plan`]; both must answer the same.
    pub async fn execute(&self, plans: [Result<exec::ExecutablePlan, String>; 2], context: &str) {
        let mut answers = Vec::with_capacity(2);
        for (db, plan) in [&self.baseline, &self.subject].into_iter().zip(plans) {
            answers.push(match plan {
                Ok(plan) => db
                    .execute(&plan, context::ParamBindings::default())
                    .await
                    .map(|result| format!("{:?}", result.returns))
                    .map_err(|error| format!("{:?}", error.error_code())),
                Err(error) => Err(error),
            });
        }
        assert_eq!(
            answers[1], answers[0],
            "{:?} {:?} {:?} stale plan differs from no-index: {context}",
            self.mode, self.coverage, self.element
        );
    }

    /// Substring filters of the subject that read index candidates.
    pub fn index_reads(&self) -> u64 {
        self.subject.substring_index_reads_for_lifecycle_testing()
    }

    pub async fn close(self) {
        self.baseline.close().await.expect("baseline closes");
        self.subject.close().await.expect("subject closes");
    }
}

async fn open_writer(role: &str) -> HelixDB {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let database = format!(
        "substring-differential-{role}-{}",
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    HelixDB::open_for_index_lifecycle_testing(
        HelixDbSource::InMemory { database },
        // Steps commit on both databases in turn, and each commit would
        // otherwise wait out the 100 ms default flush interval.
        DbConfig::new().with_wal_flush_interval_ms(NonZeroU64::MIN),
        LifecycleTestScheduling::Explicit,
    )
    .await
    .expect("fixture writer opens")
}

/// Runs a request, retrying only transaction conflicts.
async fn retry(db: &HelixDB, request: QueryRequest) -> Result<Value, HelixDbError> {
    let started = Instant::now();
    loop {
        match db.query(request.clone()).await {
            Err(error) if error.is_transaction_conflict() && started.elapsed() < CONFLICT_RETRY => {
                tokio::task::yield_now().await;
            }
            answer => return answer,
        }
    }
}

/// Runs one DDL statement and returns its operation ID.
async fn ddl(db: &HelixDB, statement: Traversal<Terminal, WriteEnabled>) -> String {
    let receipt = retry(
        db,
        QueryRequest::write(
            batch::write_batch()
                .var_as("operation", statement)
                .returning(["operation"]),
        ),
    )
    .await
    .unwrap_or_else(|error| panic!("DDL is accepted: {error}"));
    let Some(operation_id) = receipt["operation"]["operation_id"].as_str() else {
        panic!("DDL receipt has an operation ID: {receipt}");
    };
    operation_id.to_owned()
}

/// Creates one index and drives every lifecycle operation until it is Active.
async fn build(db: &HelixDB, spec: IndexSpec) {
    let operation_id = ddl(db, traversal::g().create_index_if_not_exists(spec.clone())).await;
    drain(db).await;
    assert_succeeded(db, operation_id, &spec).await;
}

async fn assert_succeeded(db: &HelixDB, operation_id: String, spec: &IndexSpec) {
    let status = retry(
        db,
        QueryRequest::read(
            batch::read_batch()
                .var_as("status", traversal::g().get_index_operation(operation_id))
                .returning(["status"]),
        ),
    )
    .await
    .expect("operation status is readable");
    assert_eq!(
        status["status"]["status"].as_str(),
        Some("succeeded"),
        "{spec:?} activates: {status}"
    );
}

/// Advances every discoverable lifecycle operation until none is left.
async fn drain(db: &HelixDB) {
    for _ in 0..LIFECYCLE_TURNS {
        if !advance(db).await {
            return;
        }
    }
    panic!("lifecycle work exceeded {LIFECYCLE_TURNS} turns");
}

/// Advances every discoverable lifecycle operation one step; `false` when
/// there was none.
async fn advance(db: &HelixDB) -> bool {
    let controller = LifecycleTestController::new();
    let page = controller
        .discover(db, NonZeroUsize::new(1_024).expect("positive"))
        .await
        .expect("lifecycle work is discoverable");
    let advanced = !page.targets.is_empty();
    for target in page.targets {
        controller
            .advance_at_unix_millis(db, target, logical_now())
            .await
            .unwrap_or_else(|error| panic!("{target:?} advances: {error}"));
    }
    advanced
}

/// A strictly increasing logical wall clock, ten minutes a step, so any
/// persisted retry deadline has passed by the next step.
fn logical_now() -> u64 {
    static START: OnceLock<u64> = const { OnceLock::new() };
    static TICKS: AtomicU64 = AtomicU64::new(0);
    let start = *START.get_or_init(|| {
        u64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock is after the Unix epoch")
                .as_millis(),
        )
        .expect("time fits u64 milliseconds")
    });
    start.saturating_add(
        TICKS
            .fetch_add(1, Ordering::Relaxed)
            .saturating_mul(600_000),
    )
}

/// Runs `body` on a large-stack thread with a multi-thread runtime: the
/// explicit lifecycle drivers compose deep futures.
pub fn on_runtime<F>(name: &str, body: F)
where
    F: FnOnce(&tokio::runtime::Runtime) + Send + 'static,
{
    std::thread::Builder::new()
        .name(name.to_owned())
        .stack_size(STACK_BYTES)
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .thread_stack_size(STACK_BYTES)
                .build()
                .expect("runtime builds");
            body(&runtime);
        })
        .expect("test thread starts")
        .join()
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
}

/// Runs one async contract via [`on_runtime`].
pub fn run<F, Fut>(name: &str, contract: F)
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = ()>,
{
    on_runtime(name, move |runtime| runtime.block_on(contract()));
}
