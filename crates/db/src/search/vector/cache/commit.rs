//! Transaction-owned vector cache mutation tracking.
//!
//! [`VectorCacheWriteSet`] groups the one post-commit cache effect for each
//! complete validated generation identity. Ordinary writes track dirty rows;
//! physical partition reclamation replaces that effect with exact retirement.
//! The set itself performs no shared-cache mutation. [`commit_fenced`] commits
//! storage and resolves the dirty-row fences from the storage outcome, while
//! abort drops the set.

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex;

use super::registry::{VectorCacheCommitOutcome, VectorCacheIdentity, VectorCachePendingCommit};
use super::store::VectorMemoryDirtyRows;
use crate::encoding::v2::keys::indexes::vector::VectorKey;
use crate::error::HelixDbError;
use crate::search::vector::{PlannedVectorMutation, ValidatedVectorGenerationHandle};

/// Commits one storage transaction and resolves its vector cache fences.
///
/// SlateDB applies a batch it has accepted even when the caller drops the
/// commit future, so a commit carrying fences runs on a detached task that
/// keeps them pending until the storage outcome is known. A definite pre-apply
/// rejection (a transaction conflict or an empty batch) releases them
/// unchanged; every other outcome, including an error returned after the batch
/// may have been applied, evicts their dirty rows. Commits without fences run
/// inline.
///
/// The fences resolve as soon as the batch is applied and visible, before its
/// WAL upload is durable: request snapshots read the memtable, so holding the
/// fence through the flush would only detach the store from every newer
/// snapshot for that long. The caller still returns only once the write is
/// durable, and a durability failure after the fences resolved is reported
/// like any other post-apply error, whose rows were already evicted.
///
/// `on_applied` sees the apply outcome right after the fences resolve and
/// before the durability wait, on the same task, so the publisher records its
/// acknowledgement in the shared search views
/// ([`crate::index_lifecycle::queue::shared`]) at the moment snapshots can
/// see it. A commit without fences runs it inline; dropping that commit
/// future drops it unrun.
pub(crate) async fn commit_fenced(
    transaction: slatedb::DbTransaction,
    fences: Vec<VectorCachePendingCommit>,
    on_applied: impl FnOnce(&Result<Option<slatedb::WriteHandle>, slatedb::Error>) + Send + 'static,
) -> Result<Option<slatedb::WriteHandle>, slatedb::Error> {
    let fenced = !fences.is_empty();
    let commit = async move {
        let applied = transaction
            .commit_with_options(&slatedb::config::WriteOptions {
                await_durable: false,
                ..slatedb::config::WriteOptions::default()
            })
            .await;
        let outcome = match &applied {
            Ok(Some(_)) => VectorCacheCommitOutcome::MaybeApplied,
            Ok(None) => VectorCacheCommitOutcome::Rejected,
            Err(error) if error.kind() == slatedb::ErrorKind::Transaction => {
                VectorCacheCommitOutcome::Rejected
            }
            Err(_) => VectorCacheCommitOutcome::MaybeApplied,
        };
        for fence in fences {
            fence.resolve(outcome).await;
        }
        on_applied(&applied);
        let Ok(Some(handle)) = applied else {
            return applied;
        };
        handle.await_durable().await.map(|()| Some(handle))
    };
    if !fenced {
        return commit.await;
    }
    let commit = tokio::spawn(commit);
    match commit.await {
        Ok(committed) => committed,
        Err(error) => match error.try_into_panic() {
            Ok(panic) => std::panic::resume_unwind(panic),
            Err(error) => Err(slatedb::Error::internal(format!(
                "vector cache commit task stopped before resolving its fences: {error}"
            ))),
        },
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
        plan: &PlannedVectorMutation,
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
}

/// Object store that holds or fails WAL uploads, shared by fenced-commit tests.
#[cfg(test)]
pub(crate) mod gated_wal {
    use std::sync::Arc;

    use futures::stream::BoxStream;
    use slatedb::object_store::memory::InMemory;
    use slatedb::object_store::{
        path::Path, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
        ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult,
        Result as ObjectStoreResult,
    };
    use tokio::sync::watch;

    /// How the gated object store treats WAL uploads.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum WalUploads {
        /// Uploads pass through.
        Open,
        /// Uploads wait until the policy changes.
        Held,
        /// Uploads fail, as an unavailable object store would.
        Failing,
    }

    /// In-memory object store that can hold or fail WAL uploads, which lets a
    /// test observe a batch that reached the memtable but is not yet durable.
    #[derive(Debug)]
    pub(crate) struct GatedWalStore {
        inner: Arc<InMemory>,
        /// Current WAL upload policy; tests switch it with `send_replace`.
        pub(crate) uploads: watch::Sender<WalUploads>,
    }

    impl GatedWalStore {
        /// Creates an empty store whose WAL uploads are open.
        pub(crate) fn new() -> Self {
            Self {
                inner: Arc::new(InMemory::new()),
                uploads: watch::Sender::new(WalUploads::Open),
            }
        }

        /// A store over `memory`'s objects whose WAL uploads are open.
        pub(crate) fn from_memory(memory: InMemory) -> Self {
            Self {
                inner: Arc::new(memory),
                uploads: watch::Sender::new(WalUploads::Open),
            }
        }

        /// The same objects as a restarted process sees them, with open
        /// uploads. Uploads this store holds never land, so a database it
        /// served loses its WAL tail as a crash would.
        pub(crate) fn restarted(&self) -> Self {
            Self {
                inner: Arc::clone(&self.inner),
                uploads: watch::Sender::new(WalUploads::Open),
            }
        }
    }

    impl std::fmt::Display for GatedWalStore {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("gated-wal-memory")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for GatedWalStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            options: PutOptions,
        ) -> ObjectStoreResult<PutResult> {
            if location.as_ref().contains("/wal/") {
                let uploads = *self
                    .uploads
                    .subscribe()
                    .wait_for(|uploads| *uploads != WalUploads::Held)
                    .await
                    .expect("the gate outlives its store");
                if uploads == WalUploads::Failing {
                    return Err(slatedb::object_store::Error::NotImplemented {
                        operation: "put".to_string(),
                        implementer: self.to_string(),
                    });
                }
            }
            self.inner.put_opts(location, payload, options).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            options: PutMultipartOptions,
        ) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, options).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> ObjectStoreResult<GetResult> {
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, ObjectStoreResult<Path>>,
        ) -> BoxStream<'static, ObjectStoreResult<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> ObjectStoreResult<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> ObjectStoreResult<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }
}

#[cfg(test)]
mod tests;
