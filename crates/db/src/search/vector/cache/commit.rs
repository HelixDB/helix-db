//! Transaction-owned vector cache mutation tracking.
//!
//! [`VectorCacheWriteSet`] groups the one post-commit cache effect for each
//! complete validated generation identity. Ordinary writes track dirty rows;
//! physical partition reclamation replaces that effect with exact retirement.
//! The set itself performs no shared-cache mutation. A commit's
//! [`VectorCacheFences`] resolve the dirty-row fences from the storage
//! outcome, while abort drops the set.

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex;

use super::registry::{VectorCacheCommitOutcome, VectorCacheIdentity, VectorCachePendingCommit};
use super::store::VectorMemoryDirtyRows;
use crate::encoding::v2::keys::indexes::vector::VectorKey;
use crate::error::HelixDbError;
use crate::search::vector::ValidatedVectorGenerationHandle;
use crate::transaction::applied;
use crate::transaction::recording;

/// The vector cache fences one storage commit holds, resolved from its apply
/// outcome by [`crate::transaction::applied::commit`].
///
/// SlateDB applies a batch it has accepted even when the caller drops the
/// commit future, so a commit carrying fences resolves them on a detached
/// task that keeps them pending until the storage outcome is known. A
/// definite pre-apply rejection (a transaction conflict or an empty batch)
/// releases them unchanged; every other outcome, including an error returned
/// after the batch may have been applied, evicts their dirty rows. Commits
/// without fences resolve inline.
///
/// The fences resolve as soon as the batch is applied and visible, before its
/// WAL upload is durable: request snapshots read the memtable, so holding the
/// fence through the flush would only detach the store from every newer
/// snapshot for that long. A durability failure after the fences resolved is
/// reported like any other post-apply error, whose rows were already evicted.
/// A participant paired after the fences resolves after them, on the same
/// task, so the publisher records its acknowledgement in its shared search
/// views once the cache can no longer serve the rows it replaced.
#[derive(Default)]
pub(crate) struct VectorCacheFences(Vec<VectorCachePendingCommit>);

impl VectorCacheFences {
    /// Whether this commit holds no fence.
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl FromIterator<VectorCachePendingCommit> for VectorCacheFences {
    fn from_iter<I: IntoIterator<Item = VectorCachePendingCommit>>(fences: I) -> Self {
        Self(fences.into_iter().collect())
    }
}

impl applied::Participant for VectorCacheFences {
    fn settling(&self) -> applied::Settling {
        if self.0.is_empty() {
            applied::Settling::Inline
        } else {
            applied::Settling::Detached
        }
    }

    async fn resolve(self, outcome: applied::ApplyOutcome) {
        let outcome = match outcome {
            applied::ApplyOutcome::Rejected => VectorCacheCommitOutcome::Rejected,
            applied::ApplyOutcome::Applied(_) | applied::ApplyOutcome::Uncertain => {
                VectorCacheCommitOutcome::MaybeApplied
            }
        };
        for fence in self.0 {
            fence.resolve(outcome).await;
        }
    }
}

/// One exact generation and its transaction-owned post-commit cache effect.
#[derive(Debug, Clone)]
pub(crate) struct VectorCacheWriteEntry {
    handle: ValidatedVectorGenerationHandle,
    effect: VectorCacheCommitEffect,
}

/// Only one post-commit cache effect can own an exact physical generation.
#[derive(Debug, Clone)]
enum VectorCacheCommitEffect {
    /// Evict rows whose durable storage changed.
    EvictDirty(Arc<VectorMemoryDirtyRows>),
    /// Close and forget an empty physical partition after its rows disappear.
    Retire,
}

impl VectorCacheWriteEntry {
    /// Returns the descriptor proof used to locate the registry entry.
    pub(crate) const fn handle(&self) -> &ValidatedVectorGenerationHandle {
        &self.handle
    }

    /// Returns the transaction-local rows to fence and evict at commit.
    pub(crate) const fn dirty_rows(&self) -> Option<&Arc<VectorMemoryDirtyRows>> {
        match &self.effect {
            VectorCacheCommitEffect::EvictDirty(dirty_rows) => Some(dirty_rows),
            VectorCacheCommitEffect::Retire => None,
        }
    }

    /// Returns the exact handle only for a post-commit physical retirement.
    pub(crate) const fn retirement(&self) -> Option<&ValidatedVectorGenerationHandle> {
        match self.effect {
            VectorCacheCommitEffect::EvictDirty(_) => None,
            VectorCacheCommitEffect::Retire => Some(&self.handle),
        }
    }
}

/// Complete vector cache write ownership for one database transaction.
#[derive(Debug, Default)]
pub(crate) struct VectorCacheWriteSet {
    entries: Mutex<HashMap<VectorCacheIdentity, VectorCacheWriteEntry>>,
}

impl VectorCacheWriteSet {
    /// Returns the single dirty tracker for an exact validated generation.
    ///
    /// Repeated mutations in one transaction share the tracker. Full identity
    /// equality is checked by the map key, so logical-name reuse across
    /// generations cannot merge write sets.
    pub(crate) fn dirty_rows_for(
        &self,
        handle: &ValidatedVectorGenerationHandle,
    ) -> Arc<VectorMemoryDirtyRows> {
        let identity = VectorCacheIdentity::from_validated(handle);
        let mut entries = self.entries.lock();
        let entry = entries
            .entry(identity)
            .or_insert_with(|| VectorCacheWriteEntry {
                handle: handle.clone(),
                effect: VectorCacheCommitEffect::EvictDirty(Arc::new(
                    VectorMemoryDirtyRows::default(),
                )),
            });
        let VectorCacheCommitEffect::EvictDirty(dirty_rows) = &entry.effect else {
            panic!("a retired vector cache generation cannot receive later physical writes");
        };
        Arc::clone(dirty_rows)
    }

    /// Marks every resident-cache row `plan` writes in `handle`'s namespace dirty.
    ///
    /// Resident stores hold only SimHash, upper-vector, and upper-neighbor
    /// rows, so exactly those are fenced. Writes to another namespace are left
    /// to that namespace's handle.
    pub(crate) fn record_planned(
        &self,
        handle: &ValidatedVectorGenerationHandle,
        plan: &recording::PlannedWrites,
    ) -> Result<(), HelixDbError> {
        let dirty_rows = self.dirty_rows_for(handle);
        for key in plan.keys() {
            let Some(logical) = handle.scope().strip_key(key) else {
                return Err(HelixDbError::InvariantViolation(
                    "planned vector write left its data scope".to_string(),
                ));
            };
            let key = VectorKey::parse_from_slice(logical).map_err(|error| {
                HelixDbError::InvariantViolation(format!(
                    "planned vector write has a malformed key: {error}"
                ))
            })?;
            if key.index_id() != handle.physical_index_id() {
                continue;
            }
            match key {
                VectorKey::SimHash(key) => dirty_rows.mark_node_dirty(key.node_id()),
                VectorKey::UpperVector(key) => dirty_rows.mark_node_dirty(key.node_id()),
                VectorKey::UpperNeighbors(key) => {
                    dirty_rows.mark_upper_neighbors_dirty(key.layer(), key.node_id());
                }
                VectorKey::IndexMetadata(_)
                | VectorKey::IndexPrefix(_)
                | VectorKey::TxnGuard(_)
                | VectorKey::Layer0Neighbors(_)
                | VectorKey::VectorPrefix(_)
                | VectorKey::Vector(_)
                | VectorKey::SimHashDirectoryPrefix(_)
                | VectorKey::SimHashDirectory(_)
                | VectorKey::EntryCandidatePrefix(_)
                | VectorKey::EntryCandidateSorted(_)
                | VectorKey::EntryCandidateNode(_)
                | VectorKey::MemoryPrefix(_)
                | VectorKey::L0Prefix(_)
                | VectorKey::ReverseEdgePrefix(_)
                | VectorKey::ReverseEdge(_) => {}
            }
        }
        Ok(())
    }

    /// Replaces dirty-row eviction with exact post-commit physical retirement.
    ///
    /// The shared registry remains untouched until storage commits. Dropping
    /// the transaction therefore discards this effect without closing a cache
    /// entry that still has durable physical ownership.
    pub(crate) fn retire_after_commit(&self, handle: &ValidatedVectorGenerationHandle) {
        self.entries.lock().insert(
            VectorCacheIdentity::from_validated(handle),
            VectorCacheWriteEntry {
                handle: handle.clone(),
                effect: VectorCacheCommitEffect::Retire,
            },
        );
    }

    /// Takes a stable snapshot for pre-commit pending-guard acquisition.
    pub(crate) fn entries(&self) -> Vec<VectorCacheWriteEntry> {
        self.entries.lock().values().cloned().collect()
    }
}

#[cfg(test)]
mod contract_tests {
    use std::num::NonZeroU64;
    use std::panic::AssertUnwindSafe;

    use super::*;
    use crate::encoding::keys::scope::DataScope;
    use crate::search::vector::distance::Cosine;
    use crate::search::vector::{VectorDimension, VectorGenerationIdentity};

    /// Proves retirement closes the transaction-local physical-write state.
    #[test]
    fn retired_generations_reject_later_writes() {
        let handle = ValidatedVectorGenerationHandle::create_current::<Cosine>(
            VectorGenerationIdentity::try_new(
                DataScope::LegacyUnscoped,
                8,
                "production-write-cache-retirement".to_string(),
                80,
                NonZeroU64::MIN,
                1,
                crate::index_lifecycle::IndexElementKind::Node,
                VectorDimension::try_new(3).unwrap(),
            )
            .unwrap(),
        )
        .unwrap();
        let writes = VectorCacheWriteSet::default();
        writes.retire_after_commit(&handle);
        let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
            drop(writes.dirty_rows_for(&handle));
        }));
        assert!(result.is_err(), "retired generations reject later writes");
    }

    /// Verifies a plan dirties only its namespace's resident rows and fails closed
    /// on a write outside the handle's data scope or with a non-vector key.
    #[tokio::test]
    async fn planned_cache_contract() {
        use crate::encoding::keys::scope::DataScope;
        use crate::encoding::v2::keys::indexes::vector::{
            VectorIndexMetadataKey, VectorKey, VectorLayer0NeighborsKey, VectorSimHashKey,
            VectorUpperNeighborsKey, VectorUpperVectorKey,
        };
        use crate::encoding::v2::keys::scope::TenantId;
        use crate::encoding::v2::keys::{DataKey, DataKeyKind};
        use crate::error::HelixDbError;
        use crate::search::vector::distance::Cosine;
        use crate::search::vector::{
            ValidatedVectorGenerationHandle, VectorCacheWriteSet, VectorDimension,
            VectorGenerationIdentity,
        };

        let handle = |scope| {
            ValidatedVectorGenerationHandle::create_current::<Cosine>(
                VectorGenerationIdentity::try_new(
                    scope,
                    8,
                    "production-planned-cache-rows".to_string(),
                    80,
                    std::num::NonZeroU64::MIN,
                    1,
                    crate::index_lifecycle::IndexElementKind::Node,
                    VectorDimension::try_new(3).unwrap(),
                )
                .unwrap(),
            )
            .unwrap()
        };
        let key = |key| {
            DataKey::Data {
                scope: DataScope::LegacyUnscoped,
                kind: DataKeyKind::Vector(key),
            }
            .to_bytes()
        };
        let db = slatedb::Db::open(
            "production-vector-planned-cache-rows",
            Arc::new(slatedb::object_store::memory::InMemory::new()),
        )
        .await
        .unwrap();
        let txn = db.begin(slatedb::IsolationLevel::Snapshot).unwrap();
        let recorder = crate::search::vector::VectorWriteRecorder::new();
        let write = recorder.bind(&txn);
        let checkpoint = write.checkpoint();
        write
            .put(key(VectorKey::SimHash(VectorSimHashKey::new(80, 1))), b"s")
            .unwrap();
        write
            .delete(key(VectorKey::UpperVector(VectorUpperVectorKey::new(
                80, 2,
            ))))
            .unwrap();
        write
            .put(
                key(VectorKey::UpperNeighbors(VectorUpperNeighborsKey::new(
                    80, 3, 4,
                ))),
                b"n",
            )
            .unwrap();
        write
            .put(
                key(VectorKey::Layer0Neighbors(VectorLayer0NeighborsKey::new(
                    80, 5,
                ))),
                b"l",
            )
            .unwrap();
        write
            .put(
                key(VectorKey::IndexMetadata(VectorIndexMetadataKey::new(80))),
                b"m",
            )
            .unwrap();
        write
            .put(key(VectorKey::SimHash(VectorSimHashKey::new(81, 6))), b"o")
            .unwrap();
        let plan = write.plan_since(checkpoint).unwrap();

        let writes = VectorCacheWriteSet::default();
        writes
            .record_planned(&handle(DataScope::LegacyUnscoped), &plan)
            .unwrap();
        let entries = writes.entries();
        assert_eq!(entries.len(), 1, "one namespace was recorded");
        let rows = entries[0].dirty_rows().expect("recorded rows are evicted");
        let mut nodes = rows.dirty_nodes();
        nodes.sort_unstable();
        assert_eq!(
            nodes,
            [1, 2],
            "only SimHash and upper-vector rows are resident"
        );
        assert_eq!(rows.dirty_upper_neighbors(), [(3, 4)]);

        let tenant = DataScope::Tenant(TenantId::from_u128(1));
        assert!(
            matches!(
                VectorCacheWriteSet::default().record_planned(&handle(tenant), &plan),
                Err(HelixDbError::InvariantViolation(_))
            ),
            "a write outside the handle's data scope fails closed"
        );
        let checkpoint = write.checkpoint();
        write.put(b"not a vector key", b"x").unwrap();
        assert!(
            matches!(
                VectorCacheWriteSet::default().record_planned(
                    &handle(DataScope::LegacyUnscoped),
                    &write.plan_since(checkpoint).unwrap()
                ),
                Err(HelixDbError::InvariantViolation(_))
            ),
            "a non-vector key fails closed"
        );
        txn.rollback();
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use bytes::Bytes;
    use helix_db_testkit::gated_wal::GatedWalStore;
    use slatedb::object_store::ObjectStore;
    use slatedb::{DbTransaction, IsolationLevel};

    use super::super::registry::{VectorCacheRegistry, VectorCacheRole};
    use super::super::store::{
        VectorMemoryPendingDirtyRows, VectorMemoryStore, VectorMemoryStoreBuilder,
    };
    use super::*;
    use crate::encoding::keys::scope::DataScope;
    use crate::search::vector::distance::Cosine;
    use crate::search::vector::{VectorDimension, VectorGenerationIdentity};

    /// Builds a distinct descriptor identity for write-set isolation tests.
    fn handle(generation: u64) -> ValidatedVectorGenerationHandle {
        ValidatedVectorGenerationHandle::create_current::<Cosine>(
            VectorGenerationIdentity::try_new(
                DataScope::LegacyUnscoped,
                8,
                format!("write-cache-generation-{generation}"),
                80,
                NonZeroU64::new(generation).unwrap(),
                1,
                crate::index_lifecycle::IndexElementKind::Node,
                VectorDimension::try_new(3).unwrap(),
            )
            .unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn write_set_shares_exact_identity_and_isolates_successors() {
        let writes = VectorCacheWriteSet::default();
        let first = handle(1);
        let successor = handle(2);
        let first_rows = writes.dirty_rows_for(&first);
        let same_rows = writes.dirty_rows_for(&first);
        let successor_rows = writes.dirty_rows_for(&successor);

        assert!(Arc::ptr_eq(&first_rows, &same_rows));
        assert!(!Arc::ptr_eq(&first_rows, &successor_rows));
        first_rows.mark_node_dirty(7);
        assert_eq!(same_rows.dirty_nodes(), [7]);
        assert!(successor_rows.dirty_nodes().is_empty());
        assert_eq!(writes.entries().len(), 2);
    }

    /// Returns a Cosine generation handle for one scope and physical namespace.
    fn physical_handle(
        scope: DataScope,
        physical_index_id: u64,
    ) -> ValidatedVectorGenerationHandle {
        ValidatedVectorGenerationHandle::create_current::<Cosine>(
            VectorGenerationIdentity::try_new(
                scope,
                8,
                format!("write-cache-physical-{physical_index_id}"),
                physical_index_id,
                NonZeroU64::MIN,
                1,
                crate::index_lifecycle::IndexElementKind::Node,
                VectorDimension::try_new(3).unwrap(),
            )
            .unwrap(),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn planned_writes_dirty_exactly_the_resident_rows_of_their_namespace() {
        use crate::encoding::v2::keys::indexes::vector::{
            VectorIndexMetadataKey, VectorLayer0NeighborsKey, VectorSimHashKey,
            VectorUpperNeighborsKey, VectorUpperVectorKey,
        };
        use crate::encoding::v2::keys::{DataKey, DataKeyKind};

        let db = slatedb::Db::builder(
            "write-cache-planned-rows",
            Arc::new(slatedb::object_store::memory::InMemory::new()),
        )
        .build()
        .await
        .unwrap();
        let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
        let recorder = crate::search::vector::VectorWriteRecorder::new();
        let write = recorder.bind(&transaction);
        let checkpoint = write.checkpoint();
        let key = |key: VectorKey| {
            DataKey::Data {
                scope: DataScope::LegacyUnscoped,
                kind: DataKeyKind::Vector(key),
            }
            .to_bytes()
        };
        write
            .put(key(VectorKey::SimHash(VectorSimHashKey::new(80, 1))), b"s")
            .unwrap();
        write
            .delete(key(VectorKey::UpperVector(VectorUpperVectorKey::new(
                80, 2,
            ))))
            .unwrap();
        write
            .put(
                key(VectorKey::UpperNeighbors(VectorUpperNeighborsKey::new(
                    80, 3, 4,
                ))),
                b"n",
            )
            .unwrap();
        write
            .put(
                key(VectorKey::Layer0Neighbors(VectorLayer0NeighborsKey::new(
                    80, 5,
                ))),
                b"l",
            )
            .unwrap();
        write
            .put(
                key(VectorKey::IndexMetadata(VectorIndexMetadataKey::new(80))),
                b"m",
            )
            .unwrap();
        write
            .put(key(VectorKey::SimHash(VectorSimHashKey::new(81, 6))), b"o")
            .unwrap();
        let plan = write.plan_since(checkpoint).unwrap();

        let writes = VectorCacheWriteSet::default();
        writes
            .record_planned(&physical_handle(DataScope::LegacyUnscoped, 80), &plan)
            .unwrap();
        let [entry] = &writes.entries()[..] else {
            panic!("one namespace was recorded");
        };
        let rows = entry.dirty_rows().expect("recorded rows are evicted");
        let mut nodes = rows.dirty_nodes();
        nodes.sort_unstable();
        assert_eq!(nodes, [1, 2], "SimHash and upper-vector rows");
        assert_eq!(rows.dirty_upper_neighbors(), [(3, 4)]);

        let tenant = DataScope::Tenant(crate::encoding::v2::keys::scope::TenantId::from_u128(1));
        assert!(
            matches!(
                VectorCacheWriteSet::default().record_planned(&physical_handle(tenant, 80), &plan),
                Err(HelixDbError::InvariantViolation(_))
            ),
            "a write outside the handle's scope fails closed"
        );
        let checkpoint = write.checkpoint();
        write.put(b"not a vector key", b"x").unwrap();
        assert!(matches!(
            VectorCacheWriteSet::default().record_planned(
                &physical_handle(DataScope::LegacyUnscoped, 80),
                &write.plan_since(checkpoint).unwrap()
            ),
            Err(HelixDbError::InvariantViolation(_))
        ));
        drop(transaction);
        db.close().await.unwrap();
    }

    /// One writer with a commit-fenced registry whose resident store caches nodes 7 and 8.
    struct FencedWriter {
        gate: Arc<GatedWalStore>,
        db: slatedb::Db,
        registry: VectorCacheRegistry,
        handle: ValidatedVectorGenerationHandle,
        resident: Arc<VectorMemoryStore>,
    }

    impl FencedWriter {
        async fn open(name: &str) -> Self {
            let gate = Arc::new(GatedWalStore::default());
            let db = slatedb::Db::builder(name, Arc::clone(&gate) as Arc<dyn ObjectStore>)
                .build()
                .await
                .unwrap();
            let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
            let handle = handle(1);
            let mut builder = VectorMemoryStoreBuilder::new(
                DataScope::LegacyUnscoped,
                handle.physical_index_id(),
                db.snapshot().unwrap().seq(),
            );
            builder.insert_upper_vector(7, Bytes::from_static(b"stale"));
            builder.insert_upper_vector(8, Bytes::from_static(b"untouched"));
            assert!(registry.publish_hydrated(&handle, builder.build()).await);
            let resident = Arc::clone(registry.resident_guard_for(&handle).unwrap().store());
            Self {
                gate,
                db,
                registry,
                handle,
                resident,
            }
        }

        /// Stages one storage write whose vector write set dirties node 7.
        async fn fenced_transaction(&self) -> (DbTransaction, Vec<VectorCachePendingCommit>) {
            let writes = VectorCacheWriteSet::default();
            writes.dirty_rows_for(&self.handle).mark_node_dirty(7);
            let fences = writes
                .entries()
                .iter()
                .filter_map(|write| self.registry.prepare_commit(write))
                .collect::<Vec<_>>();
            let transaction = self.db.begin(IsolationLevel::Snapshot).unwrap();
            transaction
                .put(b"fenced-key", Bytes::from_static(b"committed"))
                .unwrap();
            (transaction, fences)
        }

        /// Returns whether the identity's fence still counts an unresolved commit.
        fn commit_pending(&self) -> bool {
            self.registry
                .resident_guard_for(&self.handle)
                .unwrap()
                .pending_dirty()
                .has_pending_commits()
        }
    }

    #[tokio::test]
    async fn fenced_commit_without_fences_commits_inline() {
        let writer = FencedWriter::open("fenced-commit-inline").await;
        let transaction = writer.db.begin(IsolationLevel::Snapshot).unwrap();
        transaction
            .put(b"inline-key", Bytes::from_static(b"value"))
            .unwrap();

        assert!(applied::commit(transaction, VectorCacheFences::default())
            .await
            .unwrap()
            .is_some());
        assert!(writer.resident.get_upper_vector(7).is_some());
        writer.db.close().await.unwrap();
    }

    #[tokio::test]
    async fn fenced_commit_resolves_once_applied_and_returns_once_durable() {
        let writer = FencedWriter::open("fenced-commit-durable").await;
        let (transaction, fences) = writer.fenced_transaction().await;
        writer.gate.hold();
        let mut commit = Box::pin(applied::commit(transaction, VectorCacheFences(fences)));
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                tokio::select! {
                    biased;
                    result = &mut commit => panic!("a held WAL upload cannot finish: {result:?}"),
                    () = tokio::time::sleep(std::time::Duration::from_millis(5)) => {}
                }
                if !writer.commit_pending() {
                    break;
                }
            }
        })
        .await
        .expect("the fence resolves while the WAL upload is still held");
        let applied_seq = writer.db.snapshot().unwrap().seq();

        assert!(writer.db.get(b"fenced-key").await.unwrap().is_some());
        let guard = writer
            .registry
            .read_guard_for(&writer.handle, applied_seq)
            .expect("the evicted store is current for the applied snapshot");
        assert!(guard.store().get_upper_vector(7).is_none());
        assert!(guard.store().get_upper_vector(8).is_some());
        drop(guard);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), &mut commit)
                .await
                .is_err(),
            "the caller still waits for the write to become durable"
        );

        writer.gate.release();
        assert!(commit.await.unwrap().is_some());
        writer.db.close().await.unwrap();
    }

    #[tokio::test]
    async fn cancelled_fenced_commit_still_resolves_its_fence_on_the_detached_task() {
        let writer = FencedWriter::open("fenced-commit-cancelled").await;
        let (transaction, fences) = writer.fenced_transaction().await;
        writer.gate.hold();
        let mut commit = Box::pin(applied::commit(transaction, VectorCacheFences(fences)));
        assert!(futures::poll!(commit.as_mut()).is_pending());
        drop(commit);

        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while writer.commit_pending() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the detached commit resolves its fence after the caller is gone");
        let applied_seq = writer.db.snapshot().unwrap().seq();
        let guard = writer
            .registry
            .read_guard_for(&writer.handle, applied_seq)
            .expect("the evicted store is current for the applied snapshot");
        assert!(guard.store().get_upper_vector(7).is_none());
        assert!(guard.store().get_upper_vector(8).is_some());
        drop(guard);

        writer.gate.release();
        writer.db.close().await.unwrap();
    }

    #[tokio::test]
    async fn fenced_commit_evicts_when_storage_fails_after_applying_the_batch() {
        let writer = FencedWriter::open("fenced-commit-post-apply-error").await;
        let (transaction, fences) = writer.fenced_transaction().await;
        writer.gate.fail();

        let error = applied::commit(transaction, VectorCacheFences(fences))
            .await
            .unwrap_err();

        assert_ne!(error.kind(), slatedb::ErrorKind::Transaction);
        assert!(!writer.commit_pending());
        assert!(
            writer.resident.get_upper_vector(7).is_none(),
            "an error after apply may hide a visible write, so its rows are evicted"
        );
        assert!(writer.resident.get_upper_vector(8).is_some());
        assert!(writer
            .registry
            .read_guard_for(&writer.handle, u64::MAX)
            .is_ok());
    }

    #[tokio::test]
    async fn fenced_commit_conflict_releases_its_fence_without_eviction() {
        let writer = FencedWriter::open("fenced-commit-conflict").await;
        let (transaction, fences) = writer.fenced_transaction().await;
        writer
            .db
            .put(b"fenced-key", Bytes::from_static(b"competing"))
            .await
            .unwrap();

        let error = applied::commit(transaction, VectorCacheFences(fences))
            .await
            .unwrap_err();

        assert_eq!(error.kind(), slatedb::ErrorKind::Transaction);
        assert!(!writer.commit_pending());
        assert!(writer.resident.get_upper_vector(7).is_some());
        let guard = writer
            .registry
            .read_guard_for(&writer.handle, u64::MAX)
            .expect("a rejected commit leaves the store current");
        assert_eq!(
            guard.pending_dirty().generation(),
            0,
            "a rejected batch changes no row"
        );
        drop(guard);
        writer.db.close().await.unwrap();
    }

    /// What a fenced commit's apply observer saw: whether the fence still
    /// counted an unresolved commit, then the applied sequence, if any.
    type Observed = Arc<Mutex<Option<(bool, Option<u64>)>>>;

    /// An apply participant that records what it saw into its slot.
    struct Observer {
        fence: Arc<VectorMemoryPendingDirtyRows>,
        slot: Observed,
    }

    impl applied::Participant for Observer {
        fn settling(&self) -> applied::Settling {
            applied::Settling::Inline
        }

        async fn resolve(self, outcome: applied::ApplyOutcome) {
            let sequence = match outcome {
                applied::ApplyOutcome::Applied(sequence) => Some(sequence),
                applied::ApplyOutcome::Rejected | applied::ApplyOutcome::Uncertain => None,
            };
            *self.slot.lock() = Some((self.fence.has_pending_commits(), sequence));
        }
    }

    impl FencedWriter {
        /// An apply observer recording what it saw into the returned slot.
        fn observer(&self) -> (Observed, Observer) {
            let observed = Observed::default();
            let fence = Arc::clone(
                self.registry
                    .resident_guard_for(&self.handle)
                    .unwrap()
                    .pending_dirty(),
            );
            let slot = Arc::clone(&observed);
            (observed, Observer { fence, slot })
        }
    }

    /// The apply observer runs once every fence resolved and before the
    /// durability wait ends; the caller returns the handle it saw.
    #[tokio::test]
    async fn fenced_commit_observes_the_apply_after_its_fences_and_before_durability() {
        let writer = FencedWriter::open("fenced-commit-observed").await;
        let (transaction, fences) = writer.fenced_transaction().await;
        let (observed, observer) = writer.observer();
        writer.gate.hold();
        let mut commit = Box::pin(applied::commit(
            transaction,
            (VectorCacheFences(fences), observer),
        ));
        let seen = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                tokio::select! {
                    biased;
                    result = &mut commit => panic!("a held WAL upload cannot finish: {result:?}"),
                    () = tokio::time::sleep(std::time::Duration::from_millis(5)) => {}
                }
                if let Some(seen) = *observed.lock() {
                    break seen;
                }
            }
        })
        .await
        .expect("the observer runs while the WAL upload is still held");
        let applied_seq = writer.db.snapshot().unwrap().seq();
        assert_eq!(seen, (false, Some(applied_seq)));
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), &mut commit)
                .await
                .is_err(),
            "the caller still waits for the write to become durable"
        );
        writer.gate.release();
        let handle = commit
            .await
            .unwrap()
            .expect("a batch with writes has a handle");
        assert_eq!(handle.seqnum(), applied_seq);
        writer.db.close().await.unwrap();
    }

    /// A caller that drops a fenced commit still has its apply observed, on
    /// the detached task that resolves the fences.
    #[tokio::test]
    async fn cancelled_fenced_commit_still_observes_its_apply() {
        let writer = FencedWriter::open("fenced-commit-cancelled-observed").await;
        let (transaction, fences) = writer.fenced_transaction().await;
        let (observed, observer) = writer.observer();
        writer.gate.hold();
        let mut commit = Box::pin(applied::commit(
            transaction,
            (VectorCacheFences(fences), observer),
        ));
        assert!(futures::poll!(commit.as_mut()).is_pending());
        drop(commit);

        let seen = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                if let Some(seen) = *observed.lock() {
                    break seen;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the detached commit observes its apply after the caller is gone");
        assert_eq!(seen, (false, Some(writer.db.snapshot().unwrap().seq())));
        writer.gate.release();
        writer.db.close().await.unwrap();
    }

    /// A fenced transaction with nothing to write applies nothing: no
    /// handle, its fences released without eviction, and the observer told
    /// nothing applied.
    #[tokio::test]
    async fn empty_fenced_commit_releases_its_fences_without_eviction() {
        let writer = FencedWriter::open("fenced-commit-empty").await;
        let writes = VectorCacheWriteSet::default();
        writes.dirty_rows_for(&writer.handle).mark_node_dirty(7);
        let fences = writes
            .entries()
            .iter()
            .filter_map(|write| writer.registry.prepare_commit(write))
            .collect::<Vec<_>>();
        assert_eq!(fences.len(), 1);
        let transaction = writer.db.begin(IsolationLevel::Snapshot).unwrap();
        let (observed, observer) = writer.observer();

        assert!(
            applied::commit(transaction, (VectorCacheFences(fences), observer))
                .await
                .unwrap()
                .is_none()
        );

        assert_eq!(*observed.lock(), Some((false, None)));
        assert!(writer.resident.get_upper_vector(7).is_some());
        let guard = writer
            .registry
            .read_guard_for(&writer.handle, u64::MAX)
            .expect("an empty commit leaves the store current");
        assert_eq!(guard.pending_dirty().generation(), 0);
        drop(guard);
        writer.db.close().await.unwrap();
    }

    /// A conflict applies nothing: the observer is told so once the fences
    /// are released.
    #[tokio::test]
    async fn conflicting_fenced_commit_observes_nothing_applied() {
        let writer = FencedWriter::open("fenced-commit-conflict-observed").await;
        let (transaction, fences) = writer.fenced_transaction().await;
        writer
            .db
            .put(b"fenced-key", Bytes::from_static(b"competing"))
            .await
            .unwrap();
        let (observed, observer) = writer.observer();

        let error = applied::commit(transaction, (VectorCacheFences(fences), observer))
            .await
            .unwrap_err();

        assert_eq!(error.kind(), slatedb::ErrorKind::Transaction);
        assert_eq!(*observed.lock(), Some((false, None)));
        assert!(writer.resident.get_upper_vector(7).is_some());
        writer.db.close().await.unwrap();
    }

    #[test]
    fn retirement_replaces_dirty_eviction_for_one_exact_generation() {
        let writes = VectorCacheWriteSet::default();
        let retired = handle(1);
        writes.dirty_rows_for(&retired).mark_node_dirty(7);
        writes.retire_after_commit(&retired);

        let entries = writes.entries();
        let [entry] = entries.as_slice() else {
            panic!("one exact cache effect remains")
        };
        assert!(entry.dirty_rows().is_none());
        assert_eq!(entry.retirement(), Some(&retired));
    }
}
