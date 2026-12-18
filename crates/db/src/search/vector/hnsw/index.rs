//! Public vector-index façade and transaction delegation.
//!
//! `VectorIndex` binds one physical row namespace, validated dimension,
//! projection identity, randomness policy, and closed memory-access capability.
//! Public create/drop/metadata/search/insert/delete calls begin or receive the
//! transaction boundary and delegate graph algorithms to `search` and
//! `mutation`, persisted row work to `storage`, and shared-cache hydration to
//! `memory_store`.
//!
//! Two coordination contracts stay on the handle, in child modules that share
//! its private fields. Canonical deployed vector rows are addressed by a
//! SimHash-derived token, so resolving that token (`canonical_key`) must
//! combine dirty-aware memory hydration with typed storage without exposing
//! raw keys. Mutation-local item caching (`mutation_loads`) similarly bridges
//! decoded items into a `MutationOpCache` while the mutation module owns graph
//! decisions. Keeping those cross-contract joins on the façade avoids broad
//! traits; their component I/O and policies remain independently tested.

mod canonical_key;
mod mutation_loads;

#[cfg(test)]
use std::collections::BTreeMap;
#[cfg(test)]
use std::collections::BTreeSet;
use std::marker::PhantomData;
use std::sync::{Arc, OnceLock};

#[cfg(test)]
use bytes::Bytes;
#[cfg(test)]
use slatedb::DbTransaction;
#[cfg(test)]
use slatedb::IsolationLevel;

use crate::encoding::keys::scope::DataScope;
#[cfg(test)]
use crate::encoding::v2::keys::indexes::vector::VectorKey;
#[cfg(test)]
use crate::encoding::v2::keys::indexes::vector::{
    VectorEntryCandidateKey, VectorEntryCandidateNodeKey, VectorIndexMetadataKey,
    VectorL0PrefixKey, VectorLayer0NeighborsKey, VectorMemoryPrefixKey, VectorReverseEdgeKey,
    VectorReverseEdgePrefixKey, VectorSimHashKey, VectorUpperVectorKey,
};
#[cfg(test)]
use crate::encoding::v2::legacy::vector::transaction_guard::LegacyVectorTxnGuardKey as VectorTxnGuardKey;
use crate::encoding::NodeId;
use crate::error::HelixDbError;
#[cfg(test)]
use crate::search::vector::unaligned_vector::UnalignedVector;
use slatedb::DbReadOps;

#[cfg(test)]
use super::model::Candidate;
#[cfg(test)]
use super::mutation::MutationScratch;
#[cfg(test)]
use super::mutation::{ItemBatch, MutationOpCache};
#[cfg(test)]
use super::randomness::ScriptedLayerSelectorError;
use super::search::{SearchObserver, SearchSession};
#[cfg(test)]
use crate::encoding::v2::keys::indexes::vector::names::index_id_from_name;
#[cfg(test)]
use crate::encoding::v2::values::indexes::vector::metadata::encode_metadata;
use crate::search::vector::cache::store::{
    VectorMemoryAccess, VectorMemoryPendingDirtyRows, VectorMemoryStore,
};
use crate::search::vector::configuration::ProvenVectorMetadata;
use crate::search::vector::distance::Distance;
use crate::search::vector::item::Item;
use crate::search::vector::simhash::SimHashCache;
use crate::search::vector::storage::{VectorRowKeyspace, VectorRows, VectorWriteRows};
use crate::search::vector::{
    decode_item, MeasuredVectorTransaction, SearchParams, SearchResult, VectorIndexConfig,
    VectorIndexMetadata,
};
#[cfg(test)]
use crate::search::vector::{encode_item, SimHashMode};

/// Read accounting for one canonical vector payload lookup.
#[derive(Debug, Default, Clone, Copy)]
pub(in crate::search::vector) struct VectorFetchReadStats {
    /// SimHash rows consulted to derive the canonical payload key.
    pub(in crate::search::vector) simhash_reads: usize,
    /// Canonical payload rows consulted after key derivation.
    pub(in crate::search::vector) vector_reads: usize,
    /// Physical batch calls used for SimHash derivation.
    pub(in crate::search::vector) simhash_multi_get_calls: usize,
    /// Time spent fetching the SimHash derivation rows.
    pub(in crate::search::vector) simhash_fetch_ns: u64,
}

impl VectorFetchReadStats {
    /// Returns the combined logical read count for diagnostics.
    #[inline]
    pub(in crate::search::vector) fn total_reads(self) -> usize {
        self.simhash_reads.saturating_add(self.vector_reads)
    }
}

/// A vector index for ANN (Approximate Nearest Neighbor) search
///
/// This struct manages a HNSW-based vector index stored in the database.
/// Each index is independent and can have its own configuration.
/// The generic parameter D specifies the distance metric.
///
/// A handle is made from one validated generation and nothing else, so its
/// namespace, dimension, projection identity and routing layout are fixed
/// when it is made and cannot disagree with each other.
pub(crate) struct VectorIndex<D: Distance> {
    /// Complete physical identity and tenant namespace for every persisted row.
    rows: VectorRowKeyspace,
    /// The generation this handle serves. It keys reusable build sessions and
    /// carries the dimension every row of the generation is decoded under.
    generation: crate::search::vector::VectorGenerationIdentity,
    /// The database's bounded owner of projection tables. The registry holds
    /// no handle, so sharing it cannot keep a handle or the database alive.
    simhasher_registry: Arc<crate::search::vector::SimHasherRegistry>,
    /// The projection identity the generation's descriptor fixes.
    simhash: crate::search::vector::simhash::SimHashIdentity,
    /// Whether the generation keeps a directory row for every vector.
    simhash_directory_enabled: bool,
    /// The row helper for `simhash`, kept after the registry first admits it.
    ///
    /// This is a memo, not state: there is one value it can ever hold. It is
    /// filled on first use because admission takes the registry's lock, may
    /// build a projection table and can be refused, which a handle that never
    /// hashes a vector must not pay for or fail on. Keeping it spares that
    /// lock on every later search or staged vector of the same handle.
    simhash_cache: OnceLock<SimHashCache>,
    /// Complete shared-cache capability for this handle.
    memory_access: VectorMemoryAccess,
    /// Where a test scripts this handle's insertion layers and search seeds;
    /// unarmed, layers are drawn and seeds derived from each query.
    seam: crate::search::vector::seam::VectorSeam,
    /// Phantom data to hold the distance type
    _phantom: PhantomData<D>,
}

impl<D: Distance> VectorIndex<D> {
    /// Makes the handle of one validated generation.
    ///
    /// `simhasher_registry` is the registry of the database the generation
    /// lives in. Nothing is read: the generation's metadata row is opened
    /// separately, by whoever needs it proven.
    pub(crate) fn from_generation(
        handle: &crate::search::vector::ValidatedVectorGenerationHandle,
        simhasher_registry: Arc<crate::search::vector::SimHasherRegistry>,
    ) -> Self {
        Self {
            rows: handle.row_keyspace(),
            generation: handle.identity().clone(),
            simhasher_registry,
            simhash: handle.simhash_identity(),
            simhash_directory_enabled: handle.has_simhash_directory(),
            simhash_cache: OnceLock::new(),
            memory_access: VectorMemoryAccess::uncached(),
            seam: crate::search::vector::seam::VectorSeam::default(),
            _phantom: PhantomData,
        }
    }

    /// Selects how this handle's row batches are fetched from storage.
    pub(crate) fn with_batch_reads(mut self, batch_reads: crate::batch_reads::BatchReads) -> Self {
        self.rows = self.rows.with_batch_reads(batch_reads);
        self
    }

    /// Enables directory maintenance for generation-capability tests.
    #[cfg(test)]
    pub(crate) fn with_simhash_directory(mut self) -> Self {
        self.simhash_directory_enabled = true;
        self
    }

    /// Returns the SimHash row helper of this handle's generation.
    ///
    /// `dimension` is the dimension the caller read from stored metadata; one
    /// that is not the generation's is refused before anything is hashed. The
    /// first call admits the projection identity through the bounded
    /// registry, and later calls borrow the same helper without its lock.
    pub(in crate::search::vector) fn simhash_cache(
        &self,
        dimension: usize,
    ) -> Result<&SimHashCache, HelixDbError> {
        if self.simhash.dimension().get() != dimension {
            return Err(HelixDbError::InvariantViolation(format!(
                "descriptor SimHash dimension {} disagrees with metadata dimension {dimension}",
                self.simhash.dimension().get()
            )));
        }
        if let Some(cache) = self.simhash_cache.get() {
            return Ok(cache);
        }
        let cache = SimHashCache::try_new_scoped_with_identity(
            self.id(),
            self.scope(),
            self.simhash,
            &self.simhasher_registry,
        )
        .map_err(|error| HelixDbError::Config(error.to_string()))?;
        Ok(self.simhash_cache.get_or_init(|| cache))
    }

    /// Selects the HNSW layer for one mutation when no replay layer was supplied.
    ///
    /// Draws from the process RNG unless a test scripted the handle's layers.
    /// The mutation module owns graph insertion; keeping selection behind
    /// this method avoids exposing randomness state across the boundary.
    pub(in crate::search::vector) fn select_mutation_layer(&self, level_multiplier: f32) -> u16 {
        self.seam.scripted_layer().unwrap_or_else(|| {
            crate::search::vector::select_layer(level_multiplier, &mut rand::rng())
        })
    }

    /// Starts isolated sampling state for one layer-zero search.
    ///
    /// Seeded from the query unless a test fixed the handle's seed, while
    /// `search.rs` owns all mutable query-local randomness and traversal
    /// decisions.
    pub(in crate::search::vector) fn start_search_randomness(
        &self,
        query_simhash: &crate::search::vector::simhash::SimHash,
        entry_point: NodeId,
        ef: usize,
    ) -> super::randomness::SearchSession {
        match self.seam.search_seed() {
            Some(seed) => super::randomness::SearchSession::seeded(seed),
            None => super::randomness::SearchSession::for_query(query_simhash, entry_point, ef),
        }
    }

    #[cfg(test)]
    /// Installs deterministic non-empty layer choices for cross-module tests.
    pub(crate) fn with_scripted_layers(
        mut self,
        layers: Vec<u16>,
    ) -> Result<Self, ScriptedLayerSelectorError> {
        if layers.is_empty() {
            return Err(ScriptedLayerSelectorError::Empty);
        }
        self.seam = self.seam.arm();
        self.seam.script_layers(layers.into());
        Ok(self)
    }

    #[cfg(test)]
    /// Installs a query-independent seed so complete search choices can replay.
    fn with_search_seed(mut self, seed: u64) -> Self {
        self.seam = self.seam.arm();
        self.seam.seed_searches(seed);
        self
    }

    /// Returns the stable ID bound to every persisted row for this handle.
    pub(in crate::search::vector) const fn id(&self) -> u64 {
        self.rows.index_id()
    }

    /// Returns the current compact namespace to the opt-in scale fixture.
    #[cfg(test)]
    const fn scale_index_id(&self) -> u64 {
        self.id()
    }

    /// Returns the descriptor-bound typed row namespace used by session owners.
    pub(crate) const fn row_keyspace(&self) -> &VectorRowKeyspace {
        &self.rows
    }

    /// Returns the generation identity a reusable build session is keyed by.
    pub(in crate::search::vector) const fn build_session_identity(
        &self,
    ) -> &crate::search::vector::VectorGenerationIdentity {
        &self.generation
    }

    /// Returns the dimension every row of this handle's generation has.
    pub(in crate::search::vector) const fn dimension(
        &self,
    ) -> crate::search::vector::VectorDimension {
        self.generation.dimension()
    }

    /// Returns the tenant namespace bound to every persisted row for this handle.
    const fn scope(&self) -> DataScope {
        self.rows.scope()
    }

    /// Delegates typed row-key encoding to the bound storage namespace.
    #[inline]
    #[cfg(test)]
    fn vector_key(&self, key: VectorKey) -> Bytes {
        self.rows.key(key)
    }

    /// Delegates scan-key validation and tenant-prefix removal to storage.
    #[inline]
    #[cfg(test)]
    fn strip_physical_key<'a>(&self, key: &'a [u8]) -> Result<&'a [u8], HelixDbError> {
        self.rows.strip_physical_key(key)
    }

    /// Binds an identity-checked managed read cache and commit-window fences.
    pub(in crate::search::vector) fn with_managed_read_cache(
        mut self,
        store: Arc<VectorMemoryStore>,
        pending_rows: Arc<VectorMemoryPendingDirtyRows>,
    ) -> Result<Self, crate::search::vector::VectorGenerationValidationError> {
        self.validate_memory_store_identity(&store)?;
        self.memory_access = VectorMemoryAccess::read_snapshot(store, pending_rows);
        Ok(self)
    }

    /// Rejects cache attachment when scope or physical index identity differs.
    fn validate_memory_store_identity(
        &self,
        store: &VectorMemoryStore,
    ) -> Result<(), crate::search::vector::VectorGenerationValidationError> {
        if store.scope() != self.scope() || store.index_id() != self.id() {
            return Err(
                crate::search::vector::VectorGenerationValidationError::CacheIdentityMismatch,
            );
        }
        Ok(())
    }

    #[inline]
    #[cfg(test)]
    fn is_memory_node_dirty(&self, node_id: NodeId) -> bool {
        self.memory_access.is_node_dirty(node_id)
    }

    #[inline]
    #[cfg(test)]
    fn is_memory_upper_neighbors_dirty(&self, layer: u16, node_id: NodeId) -> bool {
        self.memory_access.is_upper_neighbors_dirty(layer, node_id)
    }

    /// Get the index name
    pub fn name(&self) -> &str {
        self.rows.physical_name()
    }

    /// Refuses metadata of another dimension than this handle's generation.
    ///
    /// A handle never writes metadata it could not decode rows under, so no
    /// row can be read under two dimensions.
    pub(in crate::search::vector) fn require_dimension(
        &self,
        dimension: usize,
    ) -> Result<(), HelixDbError> {
        if dimension != self.dimension().get() {
            return Err(HelixDbError::InvariantViolation(format!(
                "vector index '{}' dimension changed within one handle: {} -> {}",
                self.name(),
                self.dimension().get(),
                dimension
            )));
        }
        Ok(())
    }

    // =========================================================================
    // Index Management
    // =========================================================================

    /// Stages current-format empty metadata through a shared measured write set.
    ///
    /// A bounded lifecycle planner uses this when it discovers a physical
    /// partition for the first time. Keeping creation inside the same recorder
    /// as the first HNSW insertion ensures admission includes metadata without
    /// changing its deployed encoding. No generation-wide mutation sentinel is
    /// written: unrelated same-index writes must not serialize on one hot key.
    pub(crate) async fn stage_create(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        config: VectorIndexConfig,
    ) -> Result<(), HelixDbError> {
        config.validate()?;
        if config.index_name != self.name() {
            return Err(HelixDbError::Config(format!(
                "Vector index name mismatch: handle='{}', config='{}'",
                self.name(),
                config.index_name
            )));
        }

        // Check if index already exists
        let rows = VectorWriteRows::new(txn, &self.rows);
        if rows.metadata_exists().await? {
            return Err(HelixDbError::IndexAlreadyExists(self.name().to_string()));
        }

        self.require_dimension(config.dimension)?;
        // Create metadata
        let metadata = VectorIndexMetadata::new(config);
        // Store metadata
        rows.put_metadata(&metadata)?;

        Ok(())
    }

    /// Drop (delete) a vector index from the database
    ///
    /// This removes all data associated with the index including metadata,
    /// vectors, and HNSW graph structure.
    ///
    /// # Arguments
    /// * `txn` - Database transaction
    #[cfg(test)]
    pub async fn drop(&self, txn: &DbTransaction) -> Result<(), HelixDbError> {
        let txn = MeasuredVectorTransaction::new(txn);
        VectorWriteRows::new(&txn, &self.rows).delete_all().await
    }

    /// Get the metadata for this index
    ///
    /// Returns None if the index does not exist.
    pub async fn get_metadata(
        &self,
        txn: &(impl DbReadOps + Send + Sync),
    ) -> Result<Option<VectorIndexMetadata>, HelixDbError> {
        VectorRows::new(txn, &self.rows).metadata().await
    }

    /// Measures the exact current metadata point-read key/value bytes.
    ///
    /// Lifecycle activation uses this after semantic validation so fixed input
    /// admission includes the unchanged current-format metadata row. Absence
    /// still charges the complete typed key lookup; this method neither stages
    /// writes nor changes the metadata codec.
    #[cfg(test)]
    pub(crate) async fn measure_metadata_input(
        &self,
        txn: &(impl DbReadOps + Send + Sync),
    ) -> Result<u64, HelixDbError> {
        VectorRows::new(txn, &self.rows)
            .metadata_input_bytes()
            .await
    }

    // =========================================================================
    // Vector Operations
    // =========================================================================

    // =========================================================================
    // HNSW Algorithm Helper Methods
    // =========================================================================

    /// Load upper-layer neighbors.
    pub(in crate::search::vector) async fn load_upper_neighbors(
        &self,
        txn: &(impl DbReadOps + Send + Sync),
        layer: u16,
        node_id: NodeId,
    ) -> Result<Option<Vec<NodeId>>, HelixDbError> {
        self.memory_access
            .read_upper_neighbors(txn, &self.rows, layer, node_id)
            .await
    }

    /// Returns the descriptor-bound directory capability for this generation.
    pub(in crate::search::vector) const fn simhash_directory_enabled(&self) -> bool {
        self.simhash_directory_enabled
    }

    /// Get an item (vector + header) from the index
    ///
    /// Returns None if the item does not exist.
    pub async fn get_item(
        &self,
        txn: &(impl DbReadOps + Send + Sync),
        node_id: NodeId,
    ) -> Result<Option<Item<'static, D>>, HelixDbError> {
        let (vec_key_opt, _) = self
            .resolve_canonical_vector_key_counted::<true>(
                txn,
                node_id,
                "resolving canonical vector key",
            )
            .await?;
        let Some(vec_key) = vec_key_opt else {
            return Ok(None);
        };

        match VectorRows::new(txn, &self.rows)
            .canonical_vector_row(&vec_key)
            .await?
        {
            Some(data) => {
                let item = decode_item::<D>(&data, self.dimension())?;
                Ok(Some(item))
            }
            None => Ok(None),
        }
    }

    /// Returns canonical vector bytes plus transactional read counts.
    pub(in crate::search::vector) async fn get_canonical_vector_bytes_counted<
        const COLLECT_TIMING: bool,
    >(
        &self,
        txn: &(impl DbReadOps + Send + Sync),
        node_id: NodeId,
    ) -> Result<(Option<bytes::Bytes>, VectorFetchReadStats), HelixDbError> {
        let (vec_key_opt, key_stats) = self
            .resolve_canonical_vector_key_counted::<COLLECT_TIMING>(
                txn,
                node_id,
                "resolving canonical vector key",
            )
            .await?;
        let mut reads = VectorFetchReadStats {
            simhash_reads: key_stats.reads,
            vector_reads: 0,
            simhash_multi_get_calls: key_stats.multi_get_calls,
            simhash_fetch_ns: key_stats.fetch_ns,
        };
        let Some(vec_key) = vec_key_opt else {
            return Ok((None, reads));
        };
        reads.vector_reads = reads.vector_reads.saturating_add(1);
        let result = VectorRows::new(txn, &self.rows)
            .canonical_vector_row(&vec_key)
            .await?;
        Ok((result, reads))
    }

    /// Get an item from upper-layer vector hot cache.
    async fn get_item_upper_hot(
        &self,
        txn: &(impl DbReadOps + Send + Sync),
        node_id: NodeId,
    ) -> Result<Option<Item<'static, D>>, HelixDbError> {
        let Some(data) = self
            .memory_access
            .read_upper_vector_row(txn, &self.rows, node_id)
            .await?
        else {
            return Ok(None);
        };
        let item = decode_item::<D>(&data, self.dimension())?;
        Ok(Some(item))
    }

    /// Get an item for traversal at the requested layer.
    ///
    /// Upper layers try memory-hot vector cache first, then fall back to persistent vectors.
    pub(in crate::search::vector) async fn get_item_for_layer(
        &self,
        txn: &(impl DbReadOps + Send + Sync),
        layer: u16,
        node_id: NodeId,
    ) -> Result<Option<Item<'static, D>>, HelixDbError> {
        if layer > 0
            && let Some(item) = self.get_item_upper_hot(txn, node_id).await?
        {
            return Ok(Some(item));
        }

        self.get_item(txn, node_id).await
    }

    // =========================================================================
    // Search Operations
    // =========================================================================

    /// Returns the `k` nearest neighbors, nearest first.
    ///
    /// `metadata` is this index's metadata row as opened through `read`: the
    /// search runs against that proven row and does not read it again. An
    /// empty index yields no results.
    ///
    /// # Errors
    /// Fails when the query has another dimension or a value its metric
    /// refuses, and when a row the graph references is missing or malformed.
    pub(crate) async fn search_proven(
        &self,
        read: &(impl DbReadOps + Send + Sync),
        metadata: &ProvenVectorMetadata,
        query: &[f32],
        params: &SearchParams,
    ) -> Result<Vec<SearchResult>, HelixDbError> {
        SearchSession::new(self, read, SearchObserver::disabled())
            .run_proven(metadata, query, params)
            .await
    }
}

/// Projects the current raw result identity for the cross-revision scale fixture.
#[cfg(test)]
const fn scale_result_id(result: &SearchResult) -> NodeId {
    result.entity_id()
}

#[cfg(test)]
#[path = "../../../../tests/unit/vector/index.rs"]
mod contract_tests;

#[cfg(test)]
#[path = "scale_contracts.rs"]
mod scale_contracts;

#[cfg(test)]
mod tests;
