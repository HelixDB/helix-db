//! Test-only `HelixDB` seams: fixture open paths, hooks that install test
//! state, and accessors that expose internals to unit tests.

use super::*;

impl HelixDB {
    pub(crate) async fn open_with_object_store_for_tests(
        database: impl Into<String>,
        object_store: Arc<dyn ObjectStore>,
    ) -> Result<Self> {
        Self::open_with_object_store_for_tests_inner(database, object_store).await
    }

    /// Opens a process-local test database from its non-forgeable identity.
    pub(crate) async fn open_with_process_local_token_for_tests(
        token: ProcessLocalDatabaseToken,
    ) -> Result<Self> {
        Self::open_with_object_store_for_tests_inner(
            token.database().to_string(),
            token.object_store(),
        )
        .await
    }

    /// Waits until the background migration worker has finished every job:
    /// the migration jobs, the label identity copy and its hash row cleanup,
    /// and the datetime string conversion.
    ///
    /// The datetime string job keeps scanning rows written after open until it
    /// catches up, committing a progress row per batch, and the label steps
    /// commit their own progress, so a fixture that compares stored rows
    /// across writes waits here before writing. A handle without a worker
    /// returns at once. There is no deadline: fixtures with paused clocks
    /// would fire one early, and a fresh store's jobs finish in a few batches.
    pub(crate) async fn wait_for_background_migrations(&self) {
        let worker = self.inner.migration_worker.lock().await.take();
        let Some(worker) = worker else {
            return;
        };
        worker.join().await;
    }

    pub(crate) async fn open_with_object_store_for_tests_inner(
        database: impl Into<String>,
        object_store: Arc<dyn ObjectStore>,
    ) -> Result<Self> {
        let path = database.into();
        let config = DbConfig::new();
        let settings = config
            .slate()
            .to_writer_settings(config.cache().object_store_cache());
        let dropped = Arc::<index_lifecycle::dropped::Registry>::default();
        let compactor = index_lifecycle::dropped::compactor(
            &settings,
            &path,
            Arc::clone(&object_store),
            Arc::clone(&dropped),
        );
        let compaction_slots = index_lifecycle::dropped::compaction_slots(&settings);
        let builder = Db::builder(path.clone(), Arc::clone(&object_store))
            .with_merge_operator(Arc::new(merge_operator::HelixMergeOperator::new()))
            .with_settings(settings);
        let db = Arc::new(
            match compactor {
                Some(compactor) => builder.with_compactor_builder(compactor),
                None => builder,
            }
            .build()
            .await?,
        );
        let writer = migrations::startup::prepare_writer(Arc::clone(&db), &config, dropped).await?;
        let runtime_inputs: Result<_> = async {
            let loaded_catalog = index_lifecycle::repository::load_scope_catalog(
                db.as_ref(),
                DataScope::LegacyUnscoped,
            )
            .await?;
            let fts_cache = build_fts_cache(&path, &object_store, &config)?;
            Ok((loaded_catalog, fts_cache))
        }
        .await;
        let (loaded_catalog, fts_cache) = writer.close_on_open_error(runtime_inputs).await?;
        let storage = HelixStorage::Writer(Arc::new(writer));
        let db = Self::from_storage(
            HelixStorageParts::new(path, object_store, storage),
            HelixConfig::new(config),
            loaded_catalog,
            None,
            fts_cache,
            index_lifecycle::repository::ReaderStorageCompatibility::Current,
        );
        let finish_result: Result<()> = async {
            migrations::startup::finish_writer(&db).await?;
            db.load_index_operation_backlog().await
        }
        .await;
        db.close_on_open_error(finish_result).await?;
        db.start_background_migration_worker(migrations::background::BackgroundMigrations::All)
            .await;
        db.start_dropped_generation_retirement(compaction_slots)
            .await;
        db.stop_background_tasks_when_storage_closes();
        Ok(db)
    }

    pub(crate) async fn open_reader_with_object_store_for_tests(
        database: impl Into<String>,
        object_store: Arc<dyn ObjectStore>,
    ) -> Result<Self> {
        Self::open_reader_with_object_store_for_tests_inner(database, object_store).await
    }

    pub(crate) async fn open_reader_with_object_store_for_tests_inner(
        database: impl Into<String>,
        object_store: Arc<dyn ObjectStore>,
    ) -> Result<Self> {
        let path = database.into();
        let config = DbConfig::new();
        let mut reader_options = config
            .slate()
            .to_reader_options(config.cache().object_store_cache());
        reader_options.manifest_poll_interval = Duration::from_millis(10);
        let reader = DbReader::builder(path.clone(), Arc::clone(&object_store))
            .with_merge_operator(Arc::new(merge_operator::HelixMergeOperator::new()))
            .with_options(reader_options)
            .build()
            .await?;
        let compatibility =
            index_lifecycle::repository::require_reader_bootstrap_or_legacy(&reader).await?;
        index_lifecycle::queue::recovery::require_layout(
            &reader,
            config.index_operation_queue().layout(),
        )
        .await?;
        let loaded_catalog =
            index_lifecycle::repository::load_scope_catalog(&reader, DataScope::LegacyUnscoped)
                .await?;
        let storage = HelixStorage::Reader(Arc::new(reader));
        let fts_cache = build_fts_cache(&path, &object_store, &config)?;
        let db = Self::from_storage(
            HelixStorageParts::new(path, object_store, storage),
            HelixConfig::new(config),
            loaded_catalog,
            None,
            fts_cache,
            compatibility,
        );
        db.stop_background_tasks_when_storage_closes();
        Ok(db)
    }

    /// The substring candidate source a test installed, if any.
    pub(crate) fn substring_candidate_source(
        &self,
    ) -> Option<Arc<dyn execution::interpreter::SubstringCandidateSource>> {
        self.inner.substring_candidates.read().clone()
    }

    /// Serve substring candidates from `source`, and plan with `keys` as
    /// Active substring indexes.
    pub(crate) fn install_substring_test_indexes(
        &self,
        source: Arc<dyn execution::interpreter::SubstringCandidateSource>,
        keys: impl IntoIterator<Item = helix_planner::catalog::SubstringIndexKey>,
    ) {
        *self.inner.substring_candidates.write() = Some(source);
        *self.inner.substring_test_indexes.write() = keys.into_iter().collect();
    }

    /// Validates and atomically enqueues one public CREATE against the current source cut.
    pub(crate) async fn enqueue_index_create(
        &self,
        scope: DataScope,
        spec: &ir::IndexDdlCreateSpec,
        mode: ir::IndexCreateMode,
    ) -> Result<index_lifecycle::IndexDdlReceipt> {
        let execution_control = execution_control::ExecutionControl::unlimited();
        self.enqueue_index_create_with_control(
            scope,
            spec,
            mode,
            transaction::CommitDurability::Durable,
            &execution_control,
        )
        .await
    }

    /// Resolves canonical settings and atomically enqueues one public DROP or abort.
    pub(crate) async fn enqueue_index_drop(
        &self,
        scope: DataScope,
        spec: &ir::IndexDdlDropSpec,
    ) -> Result<index_lifecycle::IndexDdlReceipt> {
        let execution_control = execution_control::ExecutionControl::unlimited();
        self.enqueue_index_drop_with_control(scope, spec, &execution_control)
            .await
    }

    pub(crate) fn inner_db(&self) -> Arc<Db> {
        match self.inner.storage.handle() {
            HelixStorage::Writer(writer) => Arc::clone(&writer.db),
            HelixStorage::Reader(_) => panic!("read-only handles do not expose writer storage"),
        }
    }

    pub(crate) fn set_embedded_query_metrics_for_tests(&self, query_metrics: OssQueryMetrics) {
        *self
            .inner
            .query_metrics
            .write()
            .expect("query metrics lock is not poisoned") = Some(query_metrics);
    }

    pub(crate) fn reader_storage_compatibility_for_tests(
        &self,
    ) -> index_lifecycle::repository::ReaderStorageCompatibility {
        self.inner
            .reader_storage_compatibility
            .read()
            .expect("reader storage compatibility lock is not poisoned")
            .newest()
    }

    /// Returns this writer's queued-publication runtime.
    pub(crate) fn index_queue_publisher(
        &self,
    ) -> Option<&Arc<index_lifecycle::queue::publication::QueuePublisher>> {
        self.inner.index_queue_publisher.as_ref()
    }

    /// Advances every pending background migration by one bounded step, as
    /// one turn of the background worker does, except the datetime string
    /// conversion, which tests step on its own; see
    /// [`migrations::background::process_background_step`].
    ///
    /// This writer-only surface is available only when the migration worker is
    /// Disabled so automatic and explicit controllers cannot race for a step.
    pub async fn process_migration_once(&self) -> Result<bool> {
        let HelixStorage::Writer(writer) = self.storage() else {
            return Err(HelixDbError::WriterModeRequired {
                actual: self.mode().as_str(),
            });
        };
        if self.config().db().migrations().worker_mode() != config::MigrationWorkerMode::Disabled {
            return Err(HelixDbError::MigrationSteppingRequiresDisabledMode);
        }
        // No database handle: the datetime string conversion keeps its own
        // stepping surface, so a step here takes the jobs it took before. A
        // fresh backoff takes every migration, so this step returns its first
        // failure after all have run, as the worker logs each.
        match migrations::background::process_background_step(
            writer,
            &std::sync::Weak::new(),
            self.config().db().migrations(),
            migrations::background::BackgroundMigrations::All,
            &mut migrations::LabelCopySession::new(),
            &mut migrations::background::MigrationRetries::default(),
            tokio::time::Instant::now,
        )
        .await
        {
            migrations::background::BackgroundStep::Active {
                failure: Some(error),
            }
            | migrations::background::BackgroundStep::RetryAt {
                failure: Some(error),
                ..
            } => Err(error),
            // A fresh backoff waits on nothing, so only a failure retries.
            migrations::background::BackgroundStep::Active { failure: None }
            | migrations::background::BackgroundStep::RetryAt { failure: None, .. } => Ok(true),
            migrations::background::BackgroundStep::Finished => Ok(false),
        }
    }

    pub(crate) fn runtime_catalog_generation_for_tests(&self, scope: DataScope) -> u64 {
        self.inner
            .runtime_state
            .read()
            .expect("runtime state lock is not poisoned")
            .generation(scope)
            .0
            .get()
    }
}
