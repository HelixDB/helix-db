use std::num::NonZeroU64;

use bytes::Bytes;
use slatedb::object_store::ObjectStore;
use slatedb::{DbTransaction, IsolationLevel};

use super::super::registry::{VectorCacheRegistry, VectorCacheVisibility};
use super::super::store::VectorMemoryStore;
use super::gated_wal::{GatedWalStore, WalUploads};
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
fn physical_handle(scope: DataScope, physical_index_id: u64) -> ValidatedVectorGenerationHandle {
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
        let gate = Arc::new(GatedWalStore::new());
        let db = slatedb::Db::builder(name, Arc::clone(&gate) as Arc<dyn ObjectStore>)
            .build()
            .await
            .unwrap();
        let registry = VectorCacheRegistry::new(VectorCacheVisibility::CommitFenced);
        let handle = handle(1);
        let resident = Arc::new(VectorMemoryStore::new(
            DataScope::LegacyUnscoped,
            handle.physical_index_id(),
            db.snapshot().unwrap().seq(),
        ));
        resident.insert_upper_vector(7, Bytes::from_static(b"stale"));
        resident.insert_upper_vector(8, Bytes::from_static(b"untouched"));
        let (entry, owns_hydration) = registry.entry_for(&handle);
        assert!(owns_hydration);
        assert!(entry.finish_hydration(Arc::clone(&resident)));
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

    assert!(commit_fenced(transaction, Vec::new(), |_| {})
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
    writer.gate.uploads.send_replace(WalUploads::Held);
    let mut commit = Box::pin(commit_fenced(transaction, fences, |_| {}));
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

    writer.gate.uploads.send_replace(WalUploads::Open);
    assert!(commit.await.unwrap().is_some());
    writer.db.close().await.unwrap();
}

#[tokio::test]
async fn cancelled_fenced_commit_still_resolves_its_fence_on_the_detached_task() {
    let writer = FencedWriter::open("fenced-commit-cancelled").await;
    let (transaction, fences) = writer.fenced_transaction().await;
    writer.gate.uploads.send_replace(WalUploads::Held);
    let mut commit = Box::pin(commit_fenced(transaction, fences, |_| {}));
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

    writer.gate.uploads.send_replace(WalUploads::Open);
    writer.db.close().await.unwrap();
}

#[tokio::test]
async fn fenced_commit_evicts_when_storage_fails_after_applying_the_batch() {
    let writer = FencedWriter::open("fenced-commit-post-apply-error").await;
    let (transaction, fences) = writer.fenced_transaction().await;
    writer.gate.uploads.send_replace(WalUploads::Failing);

    let error = commit_fenced(transaction, fences, |_| {})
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

    let error = commit_fenced(transaction, fences, |_| {})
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
