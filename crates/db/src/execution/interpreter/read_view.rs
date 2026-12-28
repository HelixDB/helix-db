//! Stable storage views owned by one executable read request.
//!
//! Both reader and writer nodes pin one SlateDB [`DbSnapshot`] for the
//! complete request. Writer nodes deliberately avoid a read transaction:
//! SlateDB registers every transaction with its transaction manager, behind
//! one global lock, and keeps every later commit's write set in memory until
//! the oldest transaction ends. A snapshot only pins the versions it reads.
//! The two variants keep reader storage compatibility and the writer's
//! serial scheduling distinct.

use std::sync::Arc;

use slatedb::{DbReadOps, DbSnapshot};

use super::*;
use crate::HelixStorage;

/// Closed read-request authority for one exact storage view.
pub(in crate::execution::interpreter) enum RequestReadScopeState {
    /// No read request is active.
    Disabled,
    /// The request owns one complete storage/catalog authority.
    Active(Box<ReadScope>),
}

/// Optional reuse is owned by the same scope as its exact storage snapshot.
pub(in crate::execution::interpreter) struct ReadScope {
    view: ActiveRequestReadView,
    cache: Option<Arc<super::storage::read_cache::Cache>>,
}

/// Catalog authority that cannot be detached from its matching storage snapshot.
pub(in crate::execution::interpreter) enum ActiveRequestReadView {
    /// Planning and execution share one view while lifecycle publication is excluded.
    Prepared {
        view: StableRequestReadView,
        catalog: Arc<crate::index_lifecycle::LoadedV2ScopeCatalog>,
        _catalog_permit: Arc<crate::index_lifecycle::IndexScopeCatalogPermit>,
    },
    /// DDL released the process-local gate, while the pinned snapshot remains exact.
    Pinned {
        view: StableRequestReadView,
        catalog: Arc<crate::index_lifecycle::LoadedV2ScopeCatalog>,
    },
    /// Public physical-plan execution resolves canonical records from this view.
    Unprepared(StableRequestReadView),
}

impl ActiveRequestReadView {
    fn view(&self) -> &StableRequestReadView {
        match self {
            Self::Prepared { view, .. } | Self::Pinned { view, .. } | Self::Unprepared(view) => {
                view
            }
        }
    }

    fn catalog(&self) -> Option<&crate::index_lifecycle::LoadedV2ScopeCatalog> {
        match self {
            Self::Prepared { catalog, .. } | Self::Pinned { catalog, .. } => Some(catalog),
            Self::Unprepared(_) => None,
        }
    }

    fn release_catalog_permit(self) -> Self {
        match self {
            Self::Prepared { view, catalog, .. } => Self::Pinned { view, catalog },
            unchanged @ (Self::Pinned { .. } | Self::Unprepared(_)) => unchanged,
        }
    }

    fn clone_reader_snapshot(&self) -> Self {
        match self {
            Self::Prepared {
                view,
                catalog,
                _catalog_permit,
            } => Self::Prepared {
                view: view.clone_reader_snapshot(),
                catalog: Arc::clone(catalog),
                _catalog_permit: Arc::clone(_catalog_permit),
            },
            Self::Pinned { view, catalog } => Self::Pinned {
                view: view.clone_reader_snapshot(),
                catalog: Arc::clone(catalog),
            },
            Self::Unprepared(view) => Self::Unprepared(view.clone_reader_snapshot()),
        }
    }

    fn close(self) {
        match self {
            Self::Prepared { view, .. } | Self::Pinned { view, .. } | Self::Unprepared(view) => {
                view.close()
            }
        }
    }
}

impl RequestReadScopeState {
    fn active(&self) -> Option<&ActiveRequestReadView> {
        match self {
            Self::Disabled => None,
            Self::Active(active) => Some(&active.view),
        }
    }

    fn release_catalog_permit(&mut self) {
        let state = std::mem::replace(self, Self::Disabled);
        *self = match state {
            Self::Disabled => Self::Disabled,
            Self::Active(active) => {
                let ReadScope { view, cache } = *active;
                Self::Active(Box::new(ReadScope {
                    view: view.release_catalog_permit(),
                    cache,
                }))
            }
        };
    }
}

/// One read-only request view whose storage source cannot change between steps.
pub(crate) enum StableRequestReadView {
    /// A reader-node view pinned to one checkpoint generation and sequence.
    ReaderSnapshot {
        snapshot: Arc<DbSnapshot>,
        compatibility: crate::index_lifecycle::repository::ReaderStorageCompatibility,
    },
    /// A writer-node snapshot. Its store has equality bitmaps, and files
    /// label rows by hash until the label identity copy is published.
    WriterSnapshot {
        snapshot: Arc<DbSnapshot>,
        compatibility: crate::index_lifecycle::repository::ReaderStorageCompatibility,
        /// Keeps the shared search views serving this snapshot until it
        /// closes.
        _pin: crate::index_lifecycle::queue::shared::SnapshotPin,
    },
}

impl StableRequestReadView {
    /// Opens the storage view that planning and execution must share.
    pub(crate) async fn open(db: &HelixDB) -> Result<Self> {
        Ok(match db.storage() {
            HelixStorage::Reader(reader) => {
                let snapshot = reader.snapshot().await?;
                let compatibility =
                    crate::index_lifecycle::repository::require_reader_bootstrap_or_legacy(
                        snapshot.as_ref(),
                    )
                    .await?;
                db.observe_reader_storage_compatibility(compatibility, snapshot.seq())?;
                Self::ReaderSnapshot {
                    snapshot,
                    compatibility,
                }
            }
            HelixStorage::Writer(writer) => {
                // Read before the snapshot opens: publication known by now is in
                // the snapshot, so its exact rows are complete there. Known only
                // afterwards, it could follow a snapshot whose exact rows are not.
                let known = writer.known_label_row_writes();
                // Pinned before the snapshot opens, so it pins no later
                // sequence than the snapshot's (see `SnapshotPin`).
                let pin = db.index_queue_store().shared().pin();
                let snapshot = writer.db().snapshot()?;
                let writes = match known {
                    Some(known) => known,
                    None => crate::index_lifecycle::repository::LabelRowWrites::of_stored_version(
                        crate::migrations::startup::stored_storage_version(snapshot.as_ref())
                            .await?,
                    ),
                };
                let compatibility = writes.reads();
                Self::WriterSnapshot {
                    snapshot,
                    compatibility,
                    _pin: pin,
                }
            }
        })
    }

    /// Returns the sequence visible to this request-scoped storage view.
    pub(crate) fn comparable_sequence(&self) -> u64 {
        match self {
            Self::ReaderSnapshot { snapshot, .. } | Self::WriterSnapshot { snapshot, .. } => {
                snapshot.seq()
            }
        }
    }

    /// Returns whether this view must execute plan stages serially.
    ///
    /// Reader snapshots may be cloned into isolated parallel contexts. Writer
    /// reads keep serial stages: parallel isolated stages have only ever run
    /// on reader nodes, which serve no queued-index overlays. Lifting that is
    /// a separate scheduling change, not a property of the snapshot.
    pub(in crate::execution::interpreter) const fn requires_serial_stages(&self) -> bool {
        matches!(self, Self::WriterSnapshot { .. })
    }

    pub(in crate::execution::interpreter) const fn storage_compatibility(
        &self,
    ) -> crate::index_lifecycle::repository::ReaderStorageCompatibility {
        match self {
            Self::ReaderSnapshot { compatibility, .. }
            | Self::WriterSnapshot { compatibility, .. } => *compatibility,
        }
    }

    /// Clones the immutable reader view into an isolated parallel context.
    fn clone_reader_snapshot(&self) -> Self {
        let Self::ReaderSnapshot {
            snapshot,
            compatibility,
        } = self
        else {
            unreachable!("writer views are scheduled serially")
        };
        Self::ReaderSnapshot {
            snapshot: Arc::clone(snapshot),
            compatibility: *compatibility,
        }
    }

    /// Ends the request view and releases its pinned snapshot.
    pub(crate) fn close(self) {
        match self {
            Self::ReaderSnapshot { snapshot, .. } | Self::WriterSnapshot { snapshot, .. } => {
                drop(snapshot)
            }
        }
    }
}

impl crate::index_lifecycle::repository::LayoutView for StableRequestReadView {
    type Reads = Self;

    fn reads(&self) -> &Self {
        self
    }

    fn compatibility(&self) -> crate::index_lifecycle::repository::ReaderStorageCompatibility {
        self.storage_compatibility()
    }
}

/// Point and batched reads spend cooperative budget, as [`crate::cooperate`]
/// explains; a scan's iterator does so itself.
#[async_trait::async_trait]
impl DbReadOps for StableRequestReadView {
    async fn get_with_options<K: AsRef<[u8]> + Send>(
        &self,
        key: K,
        options: &slatedb::config::ReadOptions,
    ) -> std::result::Result<Option<bytes::Bytes>, slatedb::Error> {
        tokio::task::consume_budget().await;
        match self {
            Self::ReaderSnapshot { snapshot, .. } | Self::WriterSnapshot { snapshot, .. } => {
                snapshot.get_with_options(key, options).await
            }
        }
    }

    async fn get_key_value_with_options<K: AsRef<[u8]> + Send>(
        &self,
        key: K,
        options: &slatedb::config::ReadOptions,
    ) -> std::result::Result<Option<slatedb::KeyValue>, slatedb::Error> {
        tokio::task::consume_budget().await;
        match self {
            Self::ReaderSnapshot { snapshot, .. } | Self::WriterSnapshot { snapshot, .. } => {
                snapshot.get_key_value_with_options(key, options).await
            }
        }
    }

    async fn multi_get_with_options<K>(
        &self,
        keys: &[K],
        options: &slatedb::config::ReadOptions,
    ) -> std::result::Result<Vec<Option<bytes::Bytes>>, slatedb::Error>
    where
        K: AsRef<[u8]> + Send + Sync,
    {
        crate::cooperate::spend(keys.len()).await;
        match self {
            Self::ReaderSnapshot { snapshot, .. } | Self::WriterSnapshot { snapshot, .. } => {
                snapshot.multi_get_with_options(keys, options).await
            }
        }
    }

    async fn scan_with_options<T>(
        &self,
        range: T,
        options: &slatedb::config::ScanOptions,
    ) -> std::result::Result<slatedb::DbIterator, slatedb::Error>
    where
        T: slatedb::ByteRangeBounds + Send,
    {
        match self {
            Self::ReaderSnapshot { snapshot, .. } | Self::WriterSnapshot { snapshot, .. } => {
                snapshot.scan_with_options(range, options).await
            }
        }
    }

    async fn scan_prefix_with_options<P, T>(
        &self,
        prefix: P,
        subrange: T,
        options: &slatedb::config::ScanOptions,
    ) -> std::result::Result<slatedb::DbIterator, slatedb::Error>
    where
        P: AsRef<[u8]> + Send,
        T: slatedb::ByteRangeBounds + Send,
    {
        match self {
            Self::ReaderSnapshot { snapshot, .. } | Self::WriterSnapshot { snapshot, .. } => {
                snapshot
                    .scan_prefix_with_options(prefix, subrange, options)
                    .await
            }
        }
    }
}

impl<'db> ExecutionContext<'db> {
    /// Acquires the one stable storage view used by every read-plan step.
    pub(in crate::execution::interpreter) async fn enable_request_read_view(
        &mut self,
    ) -> Result<()> {
        assert!(
            matches!(self.request_read_scope, RequestReadScopeState::Disabled),
            "request read view must be acquired exactly once"
        );
        let pending = std::mem::replace(
            &mut self.pending_catalog_freshness,
            runtime_context::PendingCatalogFreshness::Consumed,
        );
        let active = match pending {
            runtime_context::PendingCatalogFreshness::Prepared(proof) => {
                let (view, catalog, catalog_permit) = proof.into_read_parts();
                ActiveRequestReadView::Prepared {
                    view: *view,
                    catalog,
                    _catalog_permit: Arc::new(catalog_permit),
                }
            }
            runtime_context::PendingCatalogFreshness::Unverified
            | runtime_context::PendingCatalogFreshness::Consumed => {
                ActiveRequestReadView::Unprepared(StableRequestReadView::open(self.db).await?)
            }
        };
        self.request_read_scope = RequestReadScopeState::Active(Box::new(ReadScope {
            view: active,
            cache: None,
        }));
        Ok(())
    }

    /// Verifies that a read plan acquired its request-scoped storage view.
    pub(in crate::execution::interpreter) fn validate_request_read_view(&self) -> Result<()> {
        let RequestReadScopeState::Active(_) = &self.request_read_scope else {
            return Err(HelixDbError::InvariantViolation(
                "read plan completed without a request read view".to_string(),
            ));
        };
        Ok(())
    }

    /// Ends a successful read view after result materialization.
    pub(in crate::execution::interpreter) fn close_request_read_view(&mut self) -> Result<()> {
        let state = std::mem::replace(
            &mut self.request_read_scope,
            RequestReadScopeState::Disabled,
        );
        let RequestReadScopeState::Active(view) = state else {
            return Err(HelixDbError::InvariantViolation(
                "read plan completed without a request read view".to_string(),
            ));
        };
        view.view.close();
        Ok(())
    }

    /// Borrows the request snapshot for storage and search operations.
    pub(in crate::execution::interpreter) fn request_read_view(
        &self,
    ) -> Option<&StableRequestReadView> {
        self.request_read_scope
            .active()
            .map(ActiveRequestReadView::view)
    }

    /// Only read-only row execution opts in. A write transaction always bypasses
    /// reuse, even in an internal context that also retains an old read view.
    pub(in crate::execution::interpreter) fn request_read_cache(
        &self,
    ) -> Option<&super::storage::read_cache::Cache> {
        if self.active_write_tx().is_some() {
            return None;
        }
        let RequestReadScopeState::Active(active) = &self.request_read_scope else {
            return None;
        };
        active.cache.as_deref()
    }

    pub(in crate::execution::interpreter) fn enable_request_read_cache(&mut self, limit: usize) {
        let budget = self.row_budget().clone();
        let RequestReadScopeState::Active(active) = &mut self.request_read_scope else {
            unreachable!("read reuse requires its exact storage view");
        };
        assert!(active.cache.is_none(), "read reuse is initialized once");
        active.cache = super::storage::read_cache::Cache::new(&budget, limit);
    }

    /// Returns the catalog decoded from the exact active read snapshot.
    pub(in crate::execution::interpreter) fn request_read_index_catalog(
        &self,
    ) -> Option<&crate::index_lifecycle::LoadedV2ScopeCatalog> {
        self.request_read_scope
            .active()
            .and_then(ActiveRequestReadView::catalog)
    }

    /// Releases only the process-local catalog gate before operation-owned DDL.
    pub(in crate::execution::interpreter) fn release_read_catalog_permit_for_ddl(&mut self) {
        self.request_read_scope.release_catalog_permit();
    }

    /// Returns whether this request view must keep plan stages serial.
    pub(in crate::execution::interpreter) fn request_read_view_requires_serial_stages(
        &self,
    ) -> bool {
        self.request_read_view()
            .is_some_and(StableRequestReadView::requires_serial_stages)
    }

    /// Clones a reader snapshot into one isolated parallel step context.
    pub(in crate::execution::interpreter) fn clone_parallel_request_read_scope(
        &self,
    ) -> RequestReadScopeState {
        match self.request_read_scope.active() {
            Some(active) => RequestReadScopeState::Active(Box::new(ReadScope {
                view: active.clone_reader_snapshot(),
                cache: None,
            })),
            None => RequestReadScopeState::Disabled,
        }
    }
}

#[cfg(test)]
mod tests {
    use slatedb::object_store::memory::InMemory;

    use super::super::test_support;
    use super::*;

    #[tokio::test]
    async fn context_enforces_read_view_acquire_validate_and_close_lifecycle() {
        let db = test_support::open_db("read-view-lifecycle").await;
        let mut context = ExecutionContext::new(&db, context::ParamBindings::default());

        assert!(matches!(
            context.validate_request_read_view(),
            Err(HelixDbError::InvariantViolation(_))
        ));
        assert!(matches!(
            context.close_request_read_view(),
            Err(HelixDbError::InvariantViolation(_))
        ));

        context
            .enable_request_read_view()
            .await
            .expect("request view opens");
        context
            .validate_request_read_view()
            .expect("request view validates");
        context
            .close_request_read_view()
            .expect("request view closes");
        assert!(context.request_read_view().is_none());
    }

    /// Read reuse is owned by one exact request snapshot, so enabling it
    /// before that snapshot exists is a caller contract violation.
    #[tokio::test]
    #[should_panic(expected = "read reuse requires its exact storage view")]
    async fn read_reuse_requires_an_active_request_view() {
        let db = test_support::open_db("read-view-reuse-without-view").await;
        let mut context = ExecutionContext::new(&db, context::ParamBindings::default());
        context.row_memory = Some(crate::query_resources::Budget::new(1024 * 1024));
        context.enable_request_read_cache(128 * 1024);
    }

    #[tokio::test]
    async fn writer_snapshot_keeps_its_initial_view_and_requires_serial_stages() {
        let object_store: Arc<dyn slatedb::object_store::ObjectStore> = Arc::new(InMemory::new());
        let db = slatedb::Db::open("writer-read-view", object_store)
            .await
            .expect("writer opens");
        db.put(b"key", b"before").await.expect("initial value");
        db.put(b"key-2", b"kept").await.expect("second value");
        let shared = Arc::new(crate::index_lifecycle::queue::shared::SharedQueues::default());
        let view = StableRequestReadView::WriterSnapshot {
            _pin: shared.pin(),
            snapshot: db.snapshot().expect("snapshot opens"),
            compatibility: crate::index_lifecycle::repository::ReaderStorageCompatibility::Current,
        };
        let opened_at = view.comparable_sequence();

        db.put(b"key", b"after")
            .await
            .expect("concurrent overwrite");
        db.delete(b"key-2").await.expect("concurrent delete");
        db.put(b"key-3", b"late").await.expect("concurrent insert");

        assert!(view.requires_serial_stages());
        assert_eq!(view.comparable_sequence(), opened_at);
        assert_eq!(
            view.storage_compatibility(),
            crate::index_lifecycle::repository::ReaderStorageCompatibility::Current
        );
        assert_eq!(
            view.get(b"key").await.expect("snapshot read"),
            Some(bytes::Bytes::from_static(b"before"))
        );
        let key_value = view
            .get_key_value(b"key")
            .await
            .expect("snapshot key-value read")
            .expect("snapshot key-value exists");
        assert_eq!(key_value.key, bytes::Bytes::from_static(b"key"));
        assert_eq!(key_value.value, bytes::Bytes::from_static(b"before"));
        assert_eq!(
            view.multi_get(&[b"key-3".as_slice(), b"key-2".as_slice(), b"key".as_slice()])
                .await
                .expect("snapshot multi-get"),
            vec![
                None,
                Some(bytes::Bytes::from_static(b"kept")),
                Some(bytes::Bytes::from_static(b"before")),
            ],
            "multi-get keeps order and hides every later write"
        );
        let mut rows = view.scan_prefix(b"key", ..).await.expect("snapshot scan");
        let mut keys = Vec::new();
        while let Some(row) = rows.next().await.expect("scan row") {
            keys.push(row.key);
        }
        assert_eq!(
            keys,
            vec![
                bytes::Bytes::from_static(b"key"),
                bytes::Bytes::from_static(b"key-2"),
            ],
            "scans see neither the later insert nor the later delete"
        );
        view.close();
        assert_eq!(
            db.get(b"key").await.expect("live read"),
            Some(bytes::Bytes::from_static(b"after")),
            "closing the view leaves committed writes intact"
        );
        db.close().await.expect("writer closes");
    }

    #[tokio::test]
    async fn writer_request_view_is_a_snapshot_not_a_transaction() {
        let db = test_support::open_db("writer-request-view-snapshot").await;
        let view = StableRequestReadView::open(&db)
            .await
            .expect("writer request view opens");
        assert!(matches!(view, StableRequestReadView::WriterSnapshot { .. }));
        assert!(view.requires_serial_stages());
        view.close();
    }

    #[tokio::test]
    async fn reader_snapshot_preserves_order_duplicates_and_missing_values() {
        let object_store: Arc<dyn slatedb::object_store::ObjectStore> = Arc::new(InMemory::new());
        let db = slatedb::Db::open("reader-read-view", Arc::clone(&object_store))
            .await
            .expect("writer opens");
        db.put(b"first", b"one").await.expect("first value");
        db.put(b"second", b"two").await.expect("second value");
        db.flush().await.expect("values flush");
        let reader = slatedb::DbReader::open(
            "reader-read-view",
            object_store,
            slatedb::DbReaderMode::ManagedCheckpoint,
            slatedb::config::DbReaderOptions {
                manifest_poll_interval: std::time::Duration::from_millis(10),
                ..slatedb::config::DbReaderOptions::default()
            },
        )
        .await
        .expect("reader opens");
        let view = StableRequestReadView::ReaderSnapshot {
            snapshot: reader.snapshot().await.expect("reader snapshot opens"),
            compatibility: crate::index_lifecycle::repository::ReaderStorageCompatibility::Current,
        };

        db.put(b"second", b"updated")
            .await
            .expect("concurrent update");
        db.put(b"second-new", b"phantom")
            .await
            .expect("concurrent prefix phantom");
        db.put(b"third", b"phantom")
            .await
            .expect("concurrent range phantom");
        db.delete(b"first").await.expect("concurrent delete");
        db.flush().await.expect("concurrent update flushes");
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if reader.get(b"second").await.expect("live reader reads")
                    == Some(bytes::Bytes::from_static(b"updated"))
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("live reader advances");

        assert!(!view.requires_serial_stages());
        assert_eq!(
            view.get(b"second").await.expect("snapshot point read"),
            Some(bytes::Bytes::from_static(b"two"))
        );
        let key_value = view
            .get_key_value(b"second")
            .await
            .expect("snapshot key-value read")
            .expect("snapshot key-value exists");
        assert_eq!(key_value.key, bytes::Bytes::from_static(b"second"));
        assert_eq!(key_value.value, bytes::Bytes::from_static(b"two"));
        assert_eq!(
            view.multi_get(&[b"second".as_slice(), b"missing", b"first", b"second"])
                .await
                .expect("snapshot multi-get"),
            vec![
                Some(bytes::Bytes::from_static(b"two")),
                None,
                Some(bytes::Bytes::from_static(b"one")),
                Some(bytes::Bytes::from_static(b"two")),
            ]
        );
        let mut range = view.scan(..).await.expect("snapshot range opens");
        let mut range_rows = Vec::new();
        while let Some(row) = range.next().await.expect("snapshot range advances") {
            range_rows.push((row.key, row.value));
        }
        assert_eq!(
            range_rows,
            vec![
                (
                    bytes::Bytes::from_static(b"first"),
                    bytes::Bytes::from_static(b"one"),
                ),
                (
                    bytes::Bytes::from_static(b"second"),
                    bytes::Bytes::from_static(b"two"),
                ),
            ]
        );
        let mut prefix = view
            .scan_prefix(b"second", ..)
            .await
            .expect("snapshot prefix opens");
        let mut prefix_rows = Vec::new();
        while let Some(row) = prefix.next().await.expect("snapshot prefix advances") {
            prefix_rows.push((row.key, row.value));
        }
        assert_eq!(
            prefix_rows,
            vec![(
                bytes::Bytes::from_static(b"second"),
                bytes::Bytes::from_static(b"two"),
            )]
        );
        let clone = view.clone_reader_snapshot();
        assert_eq!(clone.comparable_sequence(), view.comparable_sequence());

        drop((view, clone));
        reader.close().await.expect("reader closes");
        db.close().await.expect("writer closes");
    }
}
