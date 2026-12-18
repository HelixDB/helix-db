//! The vector caches a node keeps in memory and the tasks that fill them.
//!
//! [`VectorMemoryRuntime`] owns the resident store registry, the SimHasher
//! projections, the background refresh loop, and the optional object-store
//! part warm. The node supplies what the vector module does not read itself,
//! its loaded scopes and a hydration of each scope's Active generations,
//! through [`VectorCacheCatalog`].

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{watch, Mutex};
use tokio::task::JoinHandle;

use super::hydration::{
    VectorCacheHydrationBudget, VectorCacheHydrationOutcome, VectorCacheSnapshotSource,
};
use super::reader_refresh::run_reader_refreshes;
use super::registry::{VectorCacheRegistry, VectorCacheRole};
use crate::config;
use crate::encoding::v2::keys::scope::DataScope;
use crate::error::{HelixDbError, Result};
use crate::search::vector::simhash::SimHasherRegistryLimits;
use crate::search::vector::SimHasherRegistry;

/// What one refresh pass reads from the node that owns the index catalog.
pub(crate) trait VectorCacheCatalog: Sync {
    /// The scopes whose runtime catalogs are loaded, in refresh order.
    fn loaded_scopes(&self) -> Vec<DataScope>;

    /// Brings `scope`'s runtime catalog current and hydrates its Active
    /// generations into `registry` within `budget`.
    ///
    /// Reports [`VectorCacheHydrationOutcome::Outrun`] instead of failing when
    /// a reader applied newer state during the scope's catalog read, so the
    /// scope keeps its stores until a later pass.
    fn hydrate_scope(
        &self,
        scope: DataScope,
        registry: &VectorCacheRegistry,
        budget: VectorCacheHydrationBudget,
        shutdown: Option<&mut watch::Receiver<bool>>,
    ) -> impl Future<Output = Result<VectorCacheHydrationOutcome>> + Send;
}

/// Every vector cache of one node and the background tasks that fill them.
pub(crate) struct VectorMemoryRuntime {
    registry: Arc<VectorCacheRegistry>,
    simhasher_registry: Arc<SimHasherRegistry>,
    tasks: Mutex<Option<BackgroundTasks>>,
}

/// The tasks [`VectorMemoryRuntime::start`] spawned.
struct BackgroundTasks {
    refresh: RefreshTask,
    part_warm: Option<PartWarmTask>,
}

/// The refresh loop: reader or writer pacing over repeated passes.
struct RefreshTask {
    shutdown: watch::Sender<bool>,
    /// Becomes `true` once the first pass ends, and closes if the loop ends first.
    initial_refresh: watch::Receiver<bool>,
    handle: JoinHandle<()>,
}

/// A part warm that [`VectorMemoryRuntime::stop`] can always abort: waiters
/// watch `finished`, which closes when the task ends or is aborted, instead
/// of taking the handle.
struct PartWarmTask {
    handle: JoinHandle<()>,
    finished: watch::Receiver<()>,
}

/// Which background tasks a runtime holds.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StartedTasks {
    /// Never started, or stopped.
    None,
    /// The refresh loop only.
    Refresh,
    /// The refresh loop and the object-store part warm.
    RefreshAndPartWarm,
}

impl VectorMemoryRuntime {
    /// Builds every vector cache from one validated, non-persisted policy.
    ///
    /// `role` must be the role of the node storage that later feeds
    /// [`Self::refresh`] and [`Self::start`].
    pub(crate) fn new(settings: config::VectorMemorySettings, role: VectorCacheRole) -> Self {
        Self {
            registry: Arc::new(VectorCacheRegistry::new(role)),
            simhasher_registry: Arc::new(SimHasherRegistry::new(
                SimHasherRegistryLimits::from_config(settings.simhasher_cache()),
            )),
            tasks: Mutex::new(None),
        }
    }

    /// The descriptor-bound resident store registry.
    pub(crate) const fn registry(&self) -> &Arc<VectorCacheRegistry> {
        &self.registry
    }

    /// The bounded SimHasher projection registry.
    pub(crate) const fn simhasher_registry(&self) -> &Arc<SimHasherRegistry> {
        &self.simhasher_registry
    }

    /// Refreshes every loaded scope of `catalog` from a fresh Active inventory.
    ///
    /// A bounded global `budget` is divided deterministically across scopes
    /// before per-index admission: each scope gets an equal share and the
    /// first `budget % scopes` scopes one byte more. The inventory is reread
    /// on every pass, so tenant scopes loaded after startup participate
    /// without restarting the loop. A scope that is outrun leaves the pass
    /// outrun, and the first scope error ends the pass with that error. Once
    /// `shutdown` reads `true`, no further scope starts.
    pub(crate) async fn refresh(
        &self,
        catalog: &impl VectorCacheCatalog,
        budget: config::VectorMemoryBudget,
        mut shutdown: Option<&mut watch::Receiver<bool>>,
    ) -> Result<VectorCacheHydrationOutcome> {
        let scopes = catalog.loaded_scopes();
        let scope_count = u64::try_from(scopes.len()).map_err(|_| {
            HelixDbError::InvariantViolation(
                "vector memory loaded scope count exceeds u64".to_string(),
            )
        })?;
        let mut outcome = VectorCacheHydrationOutcome::Settled;
        for (ordinal, scope) in scopes.into_iter().enumerate() {
            if shutdown.as_ref().is_some_and(|rx| *rx.borrow()) {
                break;
            }
            let scope_budget = match budget.bytes() {
                Some(bytes) => {
                    let ordinal = u64::try_from(ordinal).map_err(|_| {
                        HelixDbError::InvariantViolation(
                            "vector memory scope ordinal exceeds u64".to_string(),
                        )
                    })?;
                    let equal = bytes / scope_count;
                    let remainder = bytes % scope_count;
                    Some(equal + u64::from(ordinal < remainder))
                }
                None => None,
            };
            outcome = outcome.max(
                catalog
                    .hydrate_scope(
                        scope,
                        &self.registry,
                        VectorCacheHydrationBudget::from_optional_bytes(scope_budget),
                        shutdown.as_deref_mut(),
                    )
                    .await?,
            );
        }
        Ok(outcome)
    }

    /// Spawns the refresh loop over `pass`, then `part_warm` once the first
    /// pass ends.
    ///
    /// `pass` runs one refresh with the loop's shutdown flag, and returns
    /// `None` once the database is gone, which ends the loop. A failed pass is
    /// logged and counts as settled.
    ///
    /// * Reader snapshots advance only when the poller applies new WAL or
    ///   manifest state, and exact-sequence stores attach only at that state,
    ///   so a reader refreshes after each advance, paced by how long its
    ///   passes run ([`run_reader_refreshes`]).
    /// * Commit-fenced writer stores stay attached across sequences, so a
    ///   writer refreshes every `interval`.
    ///
    /// `part_warm` is polled only after the first pass ends, and never if the
    /// loop ends first. Starting again replaces the held tasks without
    /// stopping them.
    pub(crate) async fn start<Pass, PassFuture, Warm>(
        &self,
        source: VectorCacheSnapshotSource<'_>,
        interval: Duration,
        mut pass: Pass,
        part_warm: Option<Warm>,
    ) where
        Pass: FnMut(watch::Receiver<bool>) -> PassFuture + Send + 'static,
        PassFuture: Future<Output = Option<Result<VectorCacheHydrationOutcome>>> + Send + 'static,
        Warm: Future<Output = ()> + Send + 'static,
    {
        let (shutdown, shutdown_rx) = watch::channel(false);
        let (initial_refresh_tx, initial_refresh) = watch::channel(false);
        let pass_shutdown = shutdown_rx.clone();
        let mut refresh = move || {
            let passed = pass(pass_shutdown.clone());
            async move {
                Some(match passed.await? {
                    Ok(outcome) => outcome,
                    Err(error) => {
                        tracing::warn!(%error, "failed to refresh vector memory stores");
                        VectorCacheHydrationOutcome::Settled
                    }
                })
            }
        };
        let handle = match source {
            VectorCacheSnapshotSource::Reader(reader) => tokio::spawn(run_reader_refreshes(
                reader.subscribe(),
                |status: &slatedb::DbStatus| status.durable_seq,
                interval,
                shutdown_rx,
                initial_refresh_tx,
                refresh,
            )),
            VectorCacheSnapshotSource::Writer(_) => {
                let mut shutdown_rx = shutdown_rx;
                tokio::spawn(async move {
                    loop {
                        // Checked on its own so the flag's guard is released
                        // before the pass awaits.
                        if *shutdown_rx.borrow() {
                            break;
                        }
                        if refresh().await.is_none() {
                            break;
                        }
                        initial_refresh_tx
                            .send_if_modified(|refreshed| !std::mem::replace(refreshed, true));
                        tokio::select! {
                            changed = shutdown_rx.changed() => {
                                if changed.is_err() || *shutdown_rx.borrow() {
                                    break;
                                }
                            }
                            () = tokio::time::sleep(interval) => {}
                        }
                    }
                })
            }
        };
        let part_warm = part_warm.map(|warm| {
            let mut first_refresh = initial_refresh.clone();
            let (finished_tx, finished) = watch::channel(());
            let handle = tokio::spawn(async move {
                // Dropped when the task ends or is aborted, closing `finished`.
                let _finished = finished_tx;
                // After the first refresh, so the resident rows load first.
                while !*first_refresh.borrow() {
                    if first_refresh.changed().await.is_err() {
                        return;
                    }
                }
                warm.await;
            });
            PartWarmTask { handle, finished }
        });
        *self.tasks.lock().await = Some(BackgroundTasks {
            refresh: RefreshTask {
                shutdown,
                initial_refresh,
                handle,
            },
            part_warm,
        });
    }

    /// Waits for the first refresh pass, then for the part warm, without
    /// taking either task from [`Self::stop`].
    ///
    /// Returns at once when nothing was started, and once either task ends
    /// or is stopped.
    pub(crate) async fn wait_for_startup_warm(&self) {
        let Some((mut initial_refresh, part_warm)) =
            self.tasks.lock().await.as_ref().map(|tasks| {
                (
                    tasks.refresh.initial_refresh.clone(),
                    tasks.part_warm.as_ref().map(|warm| warm.finished.clone()),
                )
            })
        else {
            return;
        };
        while !*initial_refresh.borrow() {
            if initial_refresh.changed().await.is_err() {
                break;
            }
        }
        let Some(mut finished) = part_warm else {
            return;
        };
        // Nothing is ever sent: the channel closes when the warm ends.
        while finished.changed().await.is_ok() {}
    }

    /// Aborts the part warm without waiting for it to finish, then signals
    /// the refresh loop and waits for its pass to end.
    pub(crate) async fn stop(&self) {
        let Some(tasks) = self.tasks.lock().await.take() else {
            return;
        };
        if let Some(warm) = tasks.part_warm {
            warm.handle.abort();
            let _ = warm.handle.await;
        }
        let refresh = tasks.refresh;
        let _ = refresh.shutdown.send(true);
        match refresh.handle.await {
            Ok(()) => {}
            Err(err) if err.is_cancelled() => {}
            Err(err) => {
                tracing::warn!(error = %err, "vector memory refresh task failed during shutdown");
            }
        }
    }

    /// Which background tasks this runtime holds.
    #[cfg(test)]
    pub(crate) async fn started_tasks(&self) -> StartedTasks {
        match self.tasks.lock().await.as_ref() {
            None => StartedTasks::None,
            Some(BackgroundTasks {
                part_warm: None, ..
            }) => StartedTasks::Refresh,
            Some(BackgroundTasks {
                part_warm: Some(_), ..
            }) => StartedTasks::RefreshAndPartWarm,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex as StdMutex;

    use slatedb::object_store::memory::InMemory;
    use slatedb::Db;

    use super::*;
    use crate::encoding::v2::keys::scope::TenantId;

    /// A catalog of scripted scopes that records every hydration it is asked for.
    struct ScriptedCatalog {
        scopes: Vec<DataScope>,
        /// Outcome per scope, in scope order; missing entries settle.
        outcomes: Vec<Result<VectorCacheHydrationOutcome>>,
        /// Sent `true` while the scope at this ordinal hydrates.
        shutdown_during: Option<(usize, watch::Sender<bool>)>,
        calls: StdMutex<Vec<(DataScope, VectorCacheHydrationBudget)>>,
    }

    impl ScriptedCatalog {
        fn new(scopes: Vec<DataScope>) -> Self {
            Self {
                scopes,
                outcomes: Vec::new(),
                shutdown_during: None,
                calls: StdMutex::new(Vec::new()),
            }
        }

        fn calls(&self) -> Vec<(DataScope, VectorCacheHydrationBudget)> {
            self.calls.lock().unwrap().clone()
        }
    }

    impl VectorCacheCatalog for ScriptedCatalog {
        fn loaded_scopes(&self) -> Vec<DataScope> {
            self.scopes.clone()
        }

        fn hydrate_scope(
            &self,
            scope: DataScope,
            _registry: &VectorCacheRegistry,
            budget: VectorCacheHydrationBudget,
            _shutdown: Option<&mut watch::Receiver<bool>>,
        ) -> impl Future<Output = Result<VectorCacheHydrationOutcome>> + Send {
            let ordinal = {
                let mut calls = self.calls.lock().unwrap();
                calls.push((scope, budget));
                calls.len() - 1
            };
            self.shutdown_during
                .iter()
                .filter(|(at, _)| *at == ordinal)
                .for_each(|(_, sender)| {
                    sender.send_replace(true);
                });
            let outcome = match self.outcomes.get(ordinal) {
                Some(Ok(outcome)) => Ok(*outcome),
                Some(Err(_)) => Err(HelixDbError::InvariantViolation(
                    "scripted scope failure".to_string(),
                )),
                None => Ok(VectorCacheHydrationOutcome::Settled),
            };
            std::future::ready(outcome)
        }
    }

    fn tenants(count: u128) -> Vec<DataScope> {
        (1..=count)
            .map(|tenant| DataScope::Tenant(TenantId::from_u128(tenant)))
            .collect()
    }

    fn runtime() -> VectorMemoryRuntime {
        VectorMemoryRuntime::new(
            config::VectorMemorySettings::default(),
            VectorCacheRole::Writer,
        )
    }

    async fn writer_db(name: &str) -> Db {
        Db::builder(name, Arc::new(InMemory::new()))
            .build()
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn bounded_budget_splits_evenly_with_the_remainder_first() {
        for (bytes, expected) in [(10, vec![4, 3, 3]), (2, vec![1, 1, 0]), (9, vec![3, 3, 3])] {
            let catalog = ScriptedCatalog::new(tenants(3));
            let outcome = runtime()
                .refresh(
                    &catalog,
                    config::VectorMemoryBudget::bounded(bytes).unwrap(),
                    None,
                )
                .await
                .unwrap();
            assert_eq!(outcome, VectorCacheHydrationOutcome::Settled);
            assert_eq!(
                catalog.calls(),
                tenants(3)
                    .into_iter()
                    .zip(
                        expected
                            .into_iter()
                            .map(VectorCacheHydrationBudget::Bounded)
                    )
                    .collect::<Vec<_>>(),
                "{bytes} bytes"
            );
        }
    }

    #[tokio::test]
    async fn unbounded_budget_reaches_every_scope_unbounded() {
        let catalog = ScriptedCatalog::new(tenants(2));
        runtime()
            .refresh(
                &catalog,
                config::VectorMemoryBudget::unbounded_for_test(),
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            catalog.calls(),
            tenants(2)
                .into_iter()
                .map(|scope| (scope, VectorCacheHydrationBudget::Unbounded))
                .collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn no_loaded_scope_refreshes_nothing() {
        let catalog = ScriptedCatalog::new(Vec::new());
        let outcome = runtime()
            .refresh(
                &catalog,
                config::VectorMemoryBudget::bounded(8).unwrap(),
                None,
            )
            .await
            .unwrap();
        assert_eq!(outcome, VectorCacheHydrationOutcome::Settled);
        assert!(catalog.calls().is_empty());
    }

    #[tokio::test]
    async fn an_outrun_scope_leaves_the_pass_outrun_and_later_scopes_refresh() {
        let mut catalog = ScriptedCatalog::new(tenants(3));
        catalog.outcomes = vec![
            Ok(VectorCacheHydrationOutcome::Settled),
            Ok(VectorCacheHydrationOutcome::Outrun),
            Ok(VectorCacheHydrationOutcome::Settled),
        ];
        let outcome = runtime()
            .refresh(
                &catalog,
                config::VectorMemoryBudget::bounded(3).unwrap(),
                None,
            )
            .await
            .unwrap();
        assert_eq!(outcome, VectorCacheHydrationOutcome::Outrun);
        assert_eq!(catalog.calls().len(), 3);
    }

    #[tokio::test]
    async fn a_scope_error_ends_the_pass() {
        let mut catalog = ScriptedCatalog::new(tenants(3));
        catalog.outcomes = vec![
            Ok(VectorCacheHydrationOutcome::Outrun),
            Err(HelixDbError::InvariantViolation(String::new())),
        ];
        let error = runtime()
            .refresh(
                &catalog,
                config::VectorMemoryBudget::bounded(3).unwrap(),
                None,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(&error, HelixDbError::InvariantViolation(message) if message == "scripted scope failure"),
            "{error:?}"
        );
        assert_eq!(catalog.calls().len(), 2);
    }

    #[tokio::test]
    async fn shutdown_stops_the_pass_before_the_next_scope() {
        let (sender, mut receiver) = watch::channel(false);
        let mut catalog = ScriptedCatalog::new(tenants(3));
        catalog.shutdown_during = Some((0, sender));
        runtime()
            .refresh(
                &catalog,
                config::VectorMemoryBudget::bounded(3).unwrap(),
                Some(&mut receiver),
            )
            .await
            .unwrap();
        assert_eq!(catalog.calls().len(), 1);

        let (_sender, mut receiver) = watch::channel(true);
        let catalog = ScriptedCatalog::new(tenants(3));
        runtime()
            .refresh(
                &catalog,
                config::VectorMemoryBudget::bounded(3).unwrap(),
                Some(&mut receiver),
            )
            .await
            .unwrap();
        assert!(catalog.calls().is_empty(), "a set flag starts no scope");
    }

    #[tokio::test]
    async fn a_writer_warms_parts_after_its_first_pass_and_keeps_refreshing() {
        let db = writer_db("vector-runtime-writer").await;
        let runtime = runtime();
        assert_eq!(runtime.started_tasks().await, StartedTasks::None);
        runtime.wait_for_startup_warm().await;

        let passes = Arc::new(AtomicUsize::new(0));
        let warmed_after = Arc::new(StdMutex::new(None));
        let pass = {
            let passes = Arc::clone(&passes);
            move |_shutdown: watch::Receiver<bool>| {
                let pass = passes.fetch_add(1, Ordering::SeqCst);
                async move {
                    // A failed pass still counts as a refresh.
                    Some(if pass == 0 {
                        Err(HelixDbError::InvariantViolation("first pass".to_string()))
                    } else {
                        Ok(VectorCacheHydrationOutcome::Settled)
                    })
                }
            }
        };
        let warm = {
            let passes = Arc::clone(&passes);
            let warmed_after = Arc::clone(&warmed_after);
            async move {
                *warmed_after.lock().unwrap() = Some(passes.load(Ordering::SeqCst));
            }
        };
        runtime
            .start(
                VectorCacheSnapshotSource::Writer(&db),
                Duration::from_millis(5),
                pass,
                Some(warm),
            )
            .await;
        assert_eq!(
            runtime.started_tasks().await,
            StartedTasks::RefreshAndPartWarm
        );
        runtime.wait_for_startup_warm().await;
        let warmed_after = warmed_after
            .lock()
            .unwrap()
            .expect("the part warm ran before the wait returned");
        assert!(warmed_after >= 1, "the part warm waits for the first pass");
        assert_eq!(
            runtime.started_tasks().await,
            StartedTasks::RefreshAndPartWarm,
            "waiting leaves the tasks to stop()"
        );

        let seen = passes.load(Ordering::SeqCst);
        tokio::time::timeout(Duration::from_secs(10), async {
            while passes.load(Ordering::SeqCst) < seen + 2 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the writer refreshes on its interval");

        runtime.stop().await;
        assert_eq!(runtime.started_tasks().await, StartedTasks::None);
        let stopped = passes.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            passes.load(Ordering::SeqCst),
            stopped,
            "stop() ends the loop"
        );
        runtime.stop().await;
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_loop_whose_database_is_gone_releases_its_waiters() {
        let db = writer_db("vector-runtime-gone").await;
        let runtime = runtime();
        let warmed = Arc::new(AtomicUsize::new(0));
        let warm = {
            let warmed = Arc::clone(&warmed);
            async move {
                warmed.fetch_add(1, Ordering::SeqCst);
            }
        };
        runtime
            .start(
                VectorCacheSnapshotSource::Writer(&db),
                Duration::from_secs(3600),
                |_shutdown| std::future::ready(None),
                Some(warm),
            )
            .await;
        tokio::time::timeout(Duration::from_secs(10), runtime.wait_for_startup_warm())
            .await
            .expect("an ended loop releases the startup wait");
        assert_eq!(
            warmed.load(Ordering::SeqCst),
            0,
            "no part warm without a first pass"
        );
        runtime.stop().await;
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn stop_aborts_an_unfinished_part_warm() {
        let db = writer_db("vector-runtime-abort").await;
        let runtime = runtime();
        runtime
            .start(
                VectorCacheSnapshotSource::Writer(&db),
                Duration::from_secs(3600),
                |_shutdown| std::future::ready(Some(Ok(VectorCacheHydrationOutcome::Settled))),
                Some(std::future::pending::<()>()),
            )
            .await;
        tokio::time::timeout(Duration::from_secs(10), runtime.stop())
            .await
            .expect("stop() does not wait for the part warm");
        tokio::time::timeout(Duration::from_secs(10), runtime.wait_for_startup_warm())
            .await
            .expect("a stopped runtime has nothing to wait for");
        db.close().await.unwrap();
    }

    #[test]
    fn the_runtime_owns_configured_simhasher_limits() {
        let settings = config::VectorMemorySettings::default().with_simhasher_cache(
            config::SimHasherCacheSettings::try_new(3 * 64 * core::mem::size_of::<f32>(), 2)
                .unwrap(),
        );
        let runtime = VectorMemoryRuntime::new(settings, VectorCacheRole::Reader);
        assert!(runtime.simhasher_registry().validate_dimension(3).is_ok());
        assert!(runtime.simhasher_registry().validate_dimension(4).is_err());
    }
}
