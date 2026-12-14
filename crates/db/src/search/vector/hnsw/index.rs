//! Public vector-index façade and transaction delegation.
//!
//! `VectorIndex` binds one physical row namespace, validated dimension,
//! projection identity, randomness policy, and closed memory-access capability.
//! Metadata, search, and staged mutation calls begin or receive the
//! transaction boundary and delegate graph algorithms to `search` and
//! `mutation`, persisted row work to `storage`, and shared-cache hydration to
//! `memory_store`. The direct create/insert/delete calls exist only for tests
//! and benchmark fixtures; production mutates through the staged
//! `*_with_session` entry points.
//!
//! Two coordination contracts intentionally remain here. Canonical deployed
//! vector rows are addressed by a SimHash-derived token, so resolving that token
//! must combine dirty-aware memory hydration with typed storage without exposing
//! raw keys. Mutation-local item caching similarly bridges decoded items into a
//! `MutationOpCache` while the mutation module owns graph decisions. Keeping
//! those cross-contract joins on the façade avoids broad traits or one-line
//! helper modules; their component I/O and policies remain independently tested.

#[cfg(test)]
use std::collections::BTreeMap;
#[cfg(test)]
use std::collections::BTreeSet;
use std::collections::{HashMap, HashSet};
use std::marker::PhantomData;
use std::sync::{Arc, OnceLock};

#[cfg(test)]
use bytes::Bytes;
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
use super::mutation::NeighborRowValue;
use super::mutation::{ItemBatch, MutationOpCache, VectorBuildSession, VectorInsertContract};
#[cfg(test)]
use super::neighbor_set::{NeighborDegreeLimit, NeighborSet};
#[cfg(any(test, feature = "bench-internals"))]
use super::randomness::ScriptedLayerSelectorError;
use super::randomness::{LayerSelector, SearchRandomness};
#[cfg(test)]
use super::search;
use super::search::{SearchObserver, SearchSession};
use crate::search::vector::cache::store::{
    SimHashReadStats, VectorMemoryAccess, VectorMemoryPendingDirtyRows, VectorMemoryStore,
};
use crate::search::vector::distance::{ActiveVectorSemantics, Distance};
use crate::search::vector::item::Item;
use crate::search::vector::simhash::{order_code_from_simhash_bits, SimHashCache};
use crate::search::vector::storage::{
    CanonicalVectorDirectoryBackfillOutcome, CanonicalVectorRowKey, LegacyVectorMigrationRead,
    LegacyVectorValidationOutcome, LegacyVectorValidationPass, SimHashDirectoryValidationMode,
    SimHashDirectoryValidationOutcome, VectorCleanupFrom, VectorCleanupRow, VectorCleanupScan,
    VectorRowKeyspace, VectorRows, VectorSimHashDirectoryCleanupScan, VectorWriteRows,
};
use crate::search::vector::{
    decode_item, MeasuredVectorTransaction, SearchParams, SearchResult, VectorIndexConfig,
    VectorIndexMetadata, VectorWriteMeasurement,
};
#[cfg(test)]
use crate::search::vector::{encode_item, encode_metadata, index_id_from_name, SimHashMode};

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
pub(crate) struct VectorIndex<D: Distance> {
    /// Complete physical identity and tenant namespace for every persisted row.
    rows: VectorRowKeyspace,
    /// Complete managed-generation identity used only by build-session caches.
    generation_identity: Option<crate::search::vector::VectorGenerationIdentity>,
    /// Bounded owner for deterministic projection tables used by this handle.
    simhasher_registry: Arc<crate::search::vector::SimHasherRegistry>,
    /// Descriptor-proven projection identity for managed generations.
    simhash_identity: Option<crate::search::vector::SimHashIdentity>,
    /// Complete-generation proof that every vector has a directory row.
    simhash_directory_enabled: bool,
    /// Identity-bound row helper retained after the registry's first admission.
    ///
    /// The handle's write-once dimension and immutable descriptor identity make
    /// a second cache state unrepresentable. Retaining the helper here avoids a
    /// registry mutex acquisition on every search while the registry continues
    /// to own bounded projection-table admission across handles.
    simhash_cache: OnceLock<SimHashCache>,
    /// Complete shared-cache capability for this handle.
    memory_access: VectorMemoryAccess,
    /// Layer policy owned by this index handle.
    layer_selector: LayerSelector,
    /// Factory for query-local sampling state.
    search_randomness: SearchRandomness,
    /// Authoritative dimension loaded from validated metadata for this handle.
    ///
    /// This is write-once because a handle must never decode rows under two
    /// incompatible schemas. Generation publication will supply the same proof
    /// through its validated generation handle without changing item row bytes.
    dimension: OnceLock<crate::search::vector::VectorDimension>,
    /// Phantom data to hold the distance type
    _phantom: PhantomData<D>,
}

impl<D: Distance> VectorIndex<D> {
    /// Create a new vector index handle
    ///
    /// This does not create the index in the database. Use `create` for that.
    #[cfg(any(test, feature = "bench-internals"))]
    pub fn new(name: impl Into<String>) -> Self {
        Self::new_scoped(name, DataScope::LegacyUnscoped)
    }

    /// Create a new tenant-scoped vector index handle.
    ///
    /// This does not create the index in the database. Use `create` for that.
    #[cfg(any(test, feature = "bench-internals"))]
    pub(crate) fn new_scoped(name: impl Into<String>, tenant_scope: DataScope) -> Self {
        let name = name.into();
        Self {
            rows: VectorRowKeyspace::new(name, tenant_scope),
            generation_identity: None,
            simhasher_registry: Arc::new(crate::search::vector::SimHasherRegistry::default()),
            simhash_identity: None,
            simhash_directory_enabled: false,
            simhash_cache: OnceLock::new(),
            memory_access: VectorMemoryAccess::uncached(),
            layer_selector: LayerSelector::random(),
            search_randomness: SearchRandomness::QueryDerived,
            dimension: OnceLock::new(),
            _phantom: PhantomData,
        }
    }

    /// Opens a persisted pre-V2 physical namespace only while its exact legacy
    /// catalog row is still present. Callers must establish that catalog proof
    /// before constructing this handle.
    pub(crate) fn for_legacy_migration(name: impl Into<String>, tenant_scope: DataScope) -> Self {
        let name = name.into();
        Self {
            rows: VectorRowKeyspace::from_legacy_name(name, tenant_scope),
            generation_identity: None,
            simhasher_registry: Arc::new(crate::search::vector::SimHasherRegistry::default()),
            simhash_identity: None,
            simhash_directory_enabled: false,
            simhash_cache: OnceLock::new(),
            memory_access: VectorMemoryAccess::uncached(),
            layer_selector: LayerSelector::random(),
            search_randomness: SearchRandomness::QueryDerived,
            dimension: OnceLock::new(),
            _phantom: PhantomData,
        }
    }

    /// Creates a descriptor-bound handle using its allocated physical ID.
    pub(crate) fn from_generation(
        handle: &crate::search::vector::ValidatedVectorGenerationHandle,
    ) -> Self {
        Self {
            rows: VectorRowKeyspace::from_allocated(
                handle.physical_name().to_string(),
                handle.identity().physical_index_id(),
                handle.scope(),
            ),
            generation_identity: Some(handle.identity().clone()),
            simhasher_registry: Arc::new(crate::search::vector::SimHasherRegistry::default()),
            simhash_identity: Some(handle.simhash_identity()),
            simhash_directory_enabled: handle.has_simhash_directory(),
            simhash_cache: OnceLock::new(),
            memory_access: VectorMemoryAccess::uncached(),
            layer_selector: LayerSelector::random(),
            search_randomness: SearchRandomness::QueryDerived,
            dimension: OnceLock::new(),
            _phantom: PhantomData,
        }
    }

    /// Rebinds projection retention to the registry owned by the database runtime.
    ///
    /// Production factories use this before any vector operation. Standalone
    /// public handles retain a private bounded owner for API compatibility.
    pub(crate) fn with_simhasher_registry(
        mut self,
        registry: Arc<crate::search::vector::SimHasherRegistry>,
    ) -> Self {
        self.simhasher_registry = registry;
        self.simhash_cache = OnceLock::new();
        self
    }

    /// Opens a typed scan for bounded lifecycle cleanup from `from`.
    pub(crate) async fn cleanup_scan(
        &self,
        reader: &(impl DbReadOps + Send + Sync),
        from: VectorCleanupFrom<'_>,
    ) -> Result<VectorCleanupScan, HelixDbError> {
        VectorRows::new(reader, &self.rows).cleanup_scan(from).await
    }

    /// Returns whether `row` is a cleanup token of this physical namespace.
    pub(crate) fn owns_cleanup_row(&self, row: &VectorCleanupRow) -> bool {
        row.belongs_to(&self.rows)
    }

    /// Opens cleanup over only this generation's typed SimHash-directory prefix.
    pub(crate) async fn simhash_directory_cleanup_scan(
        &self,
        reader: &(impl DbReadOps + Send + Sync),
    ) -> Result<VectorSimHashDirectoryCleanupScan, HelixDbError> {
        VectorRows::new(reader, &self.rows)
            .simhash_directory_cleanup_scan()
            .await
    }

    /// Validates one bounded page of this proven legacy namespace without writes.
    pub(crate) async fn validate_legacy_physical(
        &self,
        reader: &(impl DbReadOps + Send + Sync),
        pass: LegacyVectorValidationPass,
        cursor: Option<&[u8]>,
        definition: &crate::index_lifecycle::ValidatedVectorIndexDefinition,
        max_entities: usize,
        max_input_bytes: u64,
    ) -> Result<LegacyVectorValidationOutcome, HelixDbError> {
        VectorRows::new(reader, &self.rows)
            .validate_legacy_physical::<D>(
                pass.lane(),
                cursor,
                definition,
                pass.mode(),
                max_entities,
                max_input_bytes,
            )
            .await
    }

    /// Validates one bounded page of only this generation's compact directory.
    pub(crate) async fn validate_simhash_directory(
        &self,
        reader: &(impl DbReadOps + Send + Sync),
        cursor: Option<&[u8]>,
        definition: &crate::index_lifecycle::ValidatedVectorIndexDefinition,
        mode: SimHashDirectoryValidationMode,
        max_entities: usize,
        max_input_bytes: u64,
    ) -> Result<SimHashDirectoryValidationOutcome, HelixDbError> {
        VectorRows::new(reader, &self.rows)
            .validate_simhash_directory::<D>(
                cursor,
                definition,
                mode,
                max_entities,
                max_input_bytes,
            )
            .await
    }

    /// Scans canonical payloads exactly once and emits only missing marker tokens.
    pub(crate) async fn backfill_missing_simhash_directory(
        &self,
        reader: &(impl DbReadOps + Send + Sync),
        cursor: Option<&[u8]>,
        definition: &crate::index_lifecycle::ValidatedVectorIndexDefinition,
        limits: crate::config::SearchIndexBatchLimits,
    ) -> Result<CanonicalVectorDirectoryBackfillOutcome, HelixDbError> {
        VectorRows::new(reader, &self.rows)
            .backfill_missing_simhash_directory::<D>(
                cursor,
                definition,
                limits.max_entities().get(),
                limits.max_input_bytes().get(),
                limits.max_output_operations(),
                limits.max_output_bytes(),
            )
            .await
    }

    /// Stages one opaque canonical-row token as a measured directory marker.
    pub(crate) fn stage_simhash_directory_entry(
        &self,
        transaction: &MeasuredVectorTransaction<'_>,
        entry: &CanonicalVectorRowKey,
    ) -> Result<(), HelixDbError> {
        VectorWriteRows::new(transaction, &self.rows).put_simhash_directory_entry(entry)
    }

    /// Revalidates and rewrites only the legacy metadata row into current form.
    pub(crate) async fn transcode_legacy_metadata(
        &self,
        transaction: &DbTransaction,
        definition: &crate::index_lifecycle::ValidatedVectorIndexDefinition,
        canonical_physical_name: &str,
    ) -> Result<VectorWriteMeasurement, HelixDbError> {
        let Some(mut metadata) = VectorRows::new(transaction, &self.rows)
            .legacy_metadata()
            .await?
        else {
            return Err(HelixDbError::InvariantViolation(
                "legacy vector metadata disappeared before adoption activation".to_string(),
            ));
        };
        let expected_legacy =
            VectorIndexConfig::from_v2_definition(definition, self.rows.physical_name());
        if !metadata.config.has_same_physical_contract(&expected_legacy) {
            return Err(HelixDbError::InvariantViolation(
                "legacy vector metadata changed before adoption activation".to_string(),
            ));
        }
        metadata.config.index_name = canonical_physical_name.to_string();
        let expected_current =
            VectorIndexConfig::from_v2_definition(definition, canonical_physical_name);
        if !metadata
            .config
            .has_same_physical_contract(&expected_current)
        {
            return Err(HelixDbError::InvariantViolation(
                "transcoded vector metadata differs from the canonical descriptor".to_string(),
            ));
        }
        let recorder = crate::search::vector::VectorWriteRecorder::new();
        let write = recorder.bind(transaction);
        VectorWriteRows::new(&write, &self.rows).put_metadata(&metadata)?;
        match write.measurement() {
            Ok(measurement) => Ok(measurement),
            Err(error) => Err(HelixDbError::InvariantViolation(format!(
                "vector metadata transcode measurement failed: {error}"
            ))),
        }
    }

    /// Validates the frozen legacy metadata against one persisted definition.
    pub(crate) async fn validate_legacy_metadata_contract(
        &self,
        reader: &(impl DbReadOps + Send + Sync),
        definition: &crate::index_lifecycle::ValidatedVectorIndexDefinition,
    ) -> Result<(), HelixDbError> {
        let Some(metadata) = VectorRows::new(reader, &self.rows)
            .legacy_metadata()
            .await?
        else {
            return Err(HelixDbError::IndexCatalogCorruption(
                "persisted legacy vector definition has no physical metadata".to_string(),
            ));
        };
        let expected = VectorIndexConfig::from_v2_definition(definition, self.rows.physical_name());
        if !metadata.config.has_same_physical_contract(&expected) {
            return Err(HelixDbError::IndexCatalogCorruption(
                "legacy vector metadata conflicts with its persisted definition".to_string(),
            ));
        }
        Ok(())
    }

    /// Stages one keyspace-checked cleanup token in the measured transaction.
    pub(crate) fn stage_cleanup_row(
        &self,
        transaction: &MeasuredVectorTransaction<'_>,
        row: &VectorCleanupRow,
    ) -> Result<(), HelixDbError> {
        VectorWriteRows::new(transaction, &self.rows).delete_cleanup_row(row)
    }

    /// Binds managed projection semantics to an already validated descriptor.
    pub(in crate::search::vector) fn with_simhash_identity(
        mut self,
        identity: crate::search::vector::SimHashIdentity,
    ) -> Self {
        self.simhash_identity = Some(identity);
        self.simhash_cache = OnceLock::new();
        self
    }

    /// Selects how this handle's row batches are fetched from storage.
    pub(crate) fn with_batch_reads(mut self, batch_reads: crate::batch_reads::BatchReads) -> Self {
        self.rows = self.rows.with_batch_reads(batch_reads);
        self
    }

    /// Enables directory maintenance for generation-capability tests.
    #[cfg(any(test, feature = "bench-internals"))]
    pub(crate) fn with_simhash_directory(mut self) -> Self {
        self.simhash_directory_enabled = true;
        self
    }

    /// Returns the handle-retained SimHash row helper for validated metadata.
    ///
    /// The first call binds the write-once handle dimension and admits the
    /// descriptor identity through the bounded registry. Later calls borrow the
    /// same helper without reacquiring the registry mutex. Legacy handles derive
    /// the deployed current identity from metadata, preserving existing rows.
    pub(in crate::search::vector) fn simhash_cache(
        &self,
        dimension: usize,
    ) -> Result<&SimHashCache, HelixDbError> {
        match self.simhash_identity {
            Some(identity) if identity.dimension().get() != dimension => {
                return Err(HelixDbError::InvariantViolation(format!(
                    "descriptor SimHash dimension {} disagrees with metadata dimension {dimension}",
                    identity.dimension().get()
                )));
            }
            Some(_) | None => {}
        }
        self.remember_dimension(dimension)?;
        if let Some(cache) = self.simhash_cache.get() {
            return Ok(cache);
        }

        let cache = match self.simhash_identity {
            Some(identity) => SimHashCache::try_new_scoped_with_identity(
                self.id(),
                self.scope(),
                identity,
                &self.simhasher_registry,
            ),
            None => SimHashCache::try_new_scoped_in(
                self.id(),
                dimension,
                self.scope(),
                &self.simhasher_registry,
            ),
        }
        .map_err(|error| HelixDbError::Config(error.to_string()))?;
        let _ = self.simhash_cache.set(cache);
        Ok(self
            .simhash_cache
            .get()
            .expect("this call or a concurrent call initialized the SimHash cache"))
    }

    /// Selects the HNSW layer for one mutation when no replay layer was supplied.
    ///
    /// The façade owns the configured selector, while the mutation module owns
    /// graph insertion. Keeping selection behind this method avoids exposing
    /// mutable randomness state across the module boundary.
    pub(in crate::search::vector) fn select_mutation_layer(&self, level_multiplier: f32) -> u16 {
        self.layer_selector.select(level_multiplier)
    }

    /// Starts isolated sampling state for one layer-zero search.
    ///
    /// The handle retains the configured seed policy while `search.rs` owns all
    /// mutable query-local randomness and traversal decisions.
    pub(in crate::search::vector) fn start_search_randomness(
        &self,
        query_simhash: &crate::search::vector::SimHash,
        entry_point: NodeId,
        ef: usize,
    ) -> super::randomness::SearchSession {
        self.search_randomness.start(query_simhash, entry_point, ef)
    }

    #[cfg(any(test, feature = "bench-internals"))]
    /// Installs deterministic non-empty layer choices for cross-module tests.
    pub(crate) fn with_scripted_layers(
        mut self,
        layers: Vec<u16>,
    ) -> Result<Self, ScriptedLayerSelectorError> {
        self.layer_selector = LayerSelector::scripted(layers)?;
        Ok(self)
    }

    /// Installs the deterministic Active-row shape used by the batch benchmark.
    #[cfg(feature = "bench-internals")]
    pub(crate) fn with_batch_benchmark_contract(
        self,
        layers: Vec<u16>,
    ) -> Result<Self, ScriptedLayerSelectorError> {
        self.with_scripted_layers(layers)
            .map(Self::with_simhash_directory)
    }

    #[cfg(test)]
    /// Installs a query-independent seed so complete search choices can replay.
    fn with_search_seed(mut self, seed: u64) -> Self {
        self.search_randomness = SearchRandomness::Seeded(seed);
        self
    }

    /// Returns the stable ID bound to every persisted row for this handle.
    pub(in crate::search::vector) const fn id(&self) -> u64 {
        self.rows.index_id()
    }

    /// Returns the descriptor-bound typed row namespace used by session owners.
    pub(in crate::search::vector) const fn row_keyspace(&self) -> &VectorRowKeyspace {
        &self.rows
    }

    /// Returns the complete managed identity required by a reusable build session.
    pub(in crate::search::vector) fn build_session_identity(
        &self,
    ) -> Result<&crate::search::vector::VectorGenerationIdentity, HelixDbError> {
        self.generation_identity.as_ref().ok_or_else(|| {
            HelixDbError::InvariantViolation(
                "vector build session requires a validated managed generation".to_string(),
            )
        })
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

    /// Binds this handle to the dimension of validated index metadata.
    ///
    /// Repeating the same binding is idempotent. Observing another dimension on
    /// the same handle is an invariant violation rather than a mutable schema
    /// transition, so no row can be decoded under ambiguous dimensions.
    pub(in crate::search::vector) fn remember_dimension(
        &self,
        dimension: usize,
    ) -> Result<crate::search::vector::VectorDimension, HelixDbError> {
        let dimension =
            crate::search::vector::VectorDimension::try_new(dimension).map_err(|error| {
                HelixDbError::InvalidVectorConfig(
                    crate::search::vector::VectorConfigError::Dimension(error),
                )
            })?;
        if let Some(remembered) = self.dimension.get() {
            if *remembered != dimension {
                return Err(HelixDbError::InvariantViolation(format!(
                    "vector index '{}' dimension changed within one handle: {} -> {}",
                    self.name(),
                    remembered.get(),
                    dimension.get()
                )));
            }
            return Ok(*remembered);
        }
        let _ = self.dimension.set(dimension);
        Ok(*self
            .dimension
            .get()
            .expect("dimension is initialized by this method"))
    }

    /// Returns the dimension proof required by the item decoder.
    ///
    /// The first call validates and loads metadata; later calls are lock-free
    /// reads from the write-once binding. Callers processing multiple rows should
    /// obtain this once per operation and reuse it throughout the loop.
    pub(in crate::search::vector) async fn expected_dimension(
        &self,
        txn: &(impl DbReadOps + Send + Sync),
    ) -> Result<crate::search::vector::VectorDimension, HelixDbError> {
        if let Some(dimension) = self.dimension.get() {
            return Ok(*dimension);
        }
        self.get_metadata(txn)
            .await?
            .ok_or_else(|| HelixDbError::IndexNotFound(self.name().to_string()))?;
        Ok(*self
            .dimension
            .get()
            .expect("validated metadata initializes the dimension"))
    }

    // =========================================================================
    // Index Management
    // =========================================================================

    /// Create a new vector index in the database
    ///
    /// # Arguments
    /// * `txn` - Database transaction
    /// * `config` - Index configuration including dimension, metric, and HNSW parameters
    ///
    /// # Errors
    /// Returns an error if an index with the same name already exists
    #[cfg(any(test, feature = "bench-internals"))]
    pub async fn create(
        &self,
        txn: &DbTransaction,
        config: VectorIndexConfig,
    ) -> Result<(), HelixDbError> {
        let txn = MeasuredVectorTransaction::new(txn);
        self.stage_create(&txn, config).await
    }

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
        let Some(_semantics) = ActiveVectorSemantics::for_distance::<D>() else {
            return Err(HelixDbError::Config(format!(
                "vector distance '{}' has no stable durable semantic identity",
                D::name()
            )));
        };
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

        self.remember_dimension(config.dimension)?;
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
        let metadata = VectorRows::new(txn, &self.rows).metadata().await?;
        if let Some(metadata) = &metadata {
            self.remember_dimension(metadata.config.dimension)?;
        }
        Ok(metadata)
    }

    /// Loads one exact legacy vector plus all physical input bytes.
    pub(crate) async fn legacy_vector_for_migration(
        &self,
        transaction: &(impl DbReadOps + Send + Sync),
        entity_id: NodeId,
        definition: &crate::index_lifecycle::ValidatedVectorIndexDefinition,
    ) -> Result<LegacyVectorMigrationRead, HelixDbError> {
        let read = VectorRows::new(transaction, &self.rows)
            .legacy_vector_for_migration::<D>(entity_id, definition)
            .await?;
        self.remember_dimension(definition.dimension() as usize)?;
        Ok(read)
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

    /// Insert a vector into the index
    ///
    /// # Arguments
    /// * `txn` - Database transaction
    /// * `node_id` - The node ID to associate with this vector
    /// * `vector` - The vector data (must match index dimension)
    /// # Errors
    /// Returns error if:
    /// - Index does not exist
    /// - Vector dimension doesn't match index dimension
    /// - HNSW insertion fails
    #[cfg(any(test, feature = "bench-internals"))]
    pub async fn insert(
        &self,
        txn: &impl crate::transaction::Mutation,
        node_id: NodeId,
        vector: &[f32],
    ) -> Result<(), HelixDbError> {
        self.insert_with_contract(txn, node_id, vector, VectorInsertContract::Upsert)
            .await
    }

    /// Executes the façade-selected insertion contract in one measured write set.
    #[cfg(any(test, feature = "bench-internals"))]
    async fn insert_with_contract(
        &self,
        txn: &impl crate::transaction::Mutation,
        node_id: NodeId,
        vector: &[f32],
        contract: VectorInsertContract,
    ) -> Result<(), HelixDbError> {
        self.insert_with_contract_at_layer(txn, node_id, vector, contract, None)
            .await
            .map(|_| ())
    }

    /// Stages one known-fresh insertion at an already selected HNSW layer and
    /// returns its exact final transaction write set.
    ///
    /// A bounded lifecycle builder first calls this in an uncommitted planning
    /// transaction, admits the returned complete measurement, and then applies
    /// its captured final writes in the commit transaction. The physical
    /// generation must remain exclusively builder-owned between those
    /// transactions. Supplying the layer explicitly prevents random layer
    /// selection from changing the measured graph invariant. Planning must use
    /// a write cache-disabled index handle so an aborted planning transaction
    /// cannot affect a resident runtime snapshot.
    #[cfg(test)]
    async fn insert_known_fresh_at_layer_measured(
        &self,
        txn: &DbTransaction,
        node_id: NodeId,
        vector: &[f32],
        node_layer: u16,
    ) -> Result<VectorWriteMeasurement, HelixDbError> {
        let measured = MeasuredVectorTransaction::new(txn);
        self.stage_known_fresh_at_layer(
            &measured,
            node_id,
            vector,
            node_layer,
            super::mutation::FreshVectorBuildProof::for_test(),
        )
        .await?;
        measured
            .measurement()
            .map_err(|error| HelixDbError::InvariantViolation(error.to_string()))
    }

    /// Stages one known-fresh insertion into a shared measured batch transaction.
    ///
    /// Text/vector backfill owns the wrapper across successive source entities,
    /// captures a write checkpoint before this call, and then reads both the
    /// atomic `plan_since(checkpoint)` measurement and cumulative `measurement()`. The
    /// closed memory-access ADT has no resident-store mutation mode, so
    /// abandoned planning work cannot change shared runtime snapshot state.
    #[cfg(test)]
    pub(crate) async fn stage_known_fresh_at_layer(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        node_id: NodeId,
        vector: &[f32],
        node_layer: u16,
        proof: super::mutation::FreshVectorBuildProof,
    ) -> Result<(), HelixDbError> {
        self.insert_with_measured_transaction(
            txn,
            node_id,
            vector,
            VectorInsertContract::ProvenFresh(proof),
            Some(node_layer),
        )
        .await
    }

    /// Stages one builder-exclusive insertion through a reusable planning session.
    pub(crate) async fn stage_known_fresh_at_layer_with_session(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        node_id: NodeId,
        vector: &[f32],
        node_layer: u16,
        proof: super::mutation::FreshVectorBuildProof,
        session: &mut VectorBuildSession<D>,
    ) -> Result<(), HelixDbError> {
        self.insert_with_build_session(
            txn,
            node_id,
            vector,
            VectorInsertContract::ProvenFresh(proof),
            Some(node_layer),
            session,
        )
        .await
    }

    /// Stages a deterministic upsert in a caller-owned measured write set.
    ///
    /// An upsert that changes the node's vector bytes or layer deletes the
    /// node, then inserts `vector` at `node_layer`. A node that already holds
    /// `vector` at `node_layer` stages nothing. Queued publication plans the
    /// same upsert through [`Self::stage_upsert_at_layer_with_session`].
    #[cfg(test)]
    pub(crate) async fn stage_upsert_at_layer(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        node_id: NodeId,
        vector: &[f32],
        node_layer: u16,
    ) -> Result<(), HelixDbError> {
        self.insert_with_measured_transaction(
            txn,
            node_id,
            vector,
            VectorInsertContract::Upsert,
            Some(node_layer),
        )
        .await
    }

    /// Stages one builder-exclusive replacement through a reusable planning session.
    ///
    /// A node that already holds `vector` at `node_layer` stages nothing and
    /// keeps its links, as a queued replay of an indexed value needs.
    pub(crate) async fn stage_upsert_at_layer_with_session(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        node_id: NodeId,
        vector: &[f32],
        node_layer: u16,
        session: &mut VectorBuildSession<D>,
    ) -> Result<(), HelixDbError> {
        self.insert_with_build_session(
            txn,
            node_id,
            vector,
            VectorInsertContract::Upsert,
            Some(node_layer),
            session,
        )
        .await
    }

    /// Executes insertion through the measured vector-write boundary.
    #[cfg(any(test, feature = "bench-internals"))]
    async fn insert_with_contract_at_layer(
        &self,
        txn: &impl crate::transaction::Mutation,
        node_id: NodeId,
        vector: &[f32],
        contract: VectorInsertContract,
        selected_layer: Option<u16>,
    ) -> Result<VectorWriteMeasurement, HelixDbError> {
        let txn = MeasuredVectorTransaction::new(txn);
        self.insert_with_measured_transaction(&txn, node_id, vector, contract, selected_layer)
            .await?;
        match txn.measurement() {
            Ok(measurement) => Ok(measurement),
            Err(error) => Err(HelixDbError::InvariantViolation(error.to_string())),
        }
    }

    // =========================================================================
    // HNSW Algorithm Helper Methods
    // =========================================================================

    /// Loads one layer-specific item through the bounded mutation-local cache.
    ///
    /// Cached absence remains authoritative for the operation. Reaching the
    /// item limit clears only this disposable operation cache; persisted and
    /// shared memory state are not changed. A miss uses the same batched
    /// resolver as multi-item loads, so a cached SimHash avoids its row read.
    pub(in crate::search::vector) async fn get_item_for_layer_cached(
        &self,
        txn: &(impl DbReadOps + Send + Sync),
        layer: u16,
        node_id: NodeId,
        mutation_cache: &mut MutationOpCache<D>,
    ) -> Result<Option<Arc<Item<'static, D>>>, HelixDbError> {
        while mutation_cache.enforces_local_limits()
            && mutation_cache.item_count() > super::mutation::VECTOR_BUILD_ITEM_CACHE_LIMIT
        {
            if !mutation_cache.evict_oldest_item() {
                break;
            }
        }
        if let Some(cached) = mutation_cache.item(layer, node_id) {
            return Ok(cached);
        }
        let mut loaded = foldhash::HashMap::default();
        self.load_uncached_items_for_layer(
            txn,
            layer,
            core::slice::from_ref(&node_id),
            mutation_cache,
            &mut loaded,
        )
        .await?;
        Ok(loaded.remove(&node_id))
    }

    /// Batch-loads layer-specific items without overwriting staged cache state.
    ///
    /// Clears `batch`, then fills it with the item of each requested node in
    /// request order, none for an absent node, deduplicating physical reads.
    /// Upper layers may use validated hot rows, while layer zero resolves
    /// opaque canonical payload tokens through typed storage. A caller reusing
    /// one batch across lookups allocates only when a lookup outgrows it.
    pub(in crate::search::vector) async fn get_items_for_layer_cached_batch(
        &self,
        txn: &(impl DbReadOps + Send + Sync),
        layer: u16,
        node_ids: &[NodeId],
        mutation_cache: &mut MutationOpCache<D>,
        batch: &mut ItemBatch<D>,
    ) -> Result<(), HelixDbError> {
        batch.clear();
        if node_ids.is_empty() {
            return Ok(());
        }
        while mutation_cache.enforces_local_limits()
            && mutation_cache.item_count() > super::mutation::VECTOR_BUILD_ITEM_CACHE_LIMIT
        {
            if !mutation_cache.evict_oldest_item() {
                break;
            }
        }

        for &node_id in node_ids {
            match mutation_cache.item(layer, node_id) {
                Some(item) => batch.found.push(item),
                None => {
                    batch.found.push(None);
                    if batch.seen_missing.insert(node_id) {
                        batch.missing.push(node_id);
                    }
                }
            }
        }
        if batch.missing.is_empty() {
            return Ok(());
        }
        self.load_uncached_items_for_layer(
            txn,
            layer,
            &batch.missing,
            mutation_cache,
            &mut batch.loaded,
        )
        .await?;
        // Only a cache miss can have been read, and a cached item is never
        // none where its node was read.
        for (found, node_id) in batch.found.iter_mut().zip(node_ids) {
            if found.is_none() {
                *found = batch.loaded.get(node_id).cloned();
            }
        }
        Ok(())
    }

    /// Reads unique cache-missed items with one bounded I/O chain and caches them.
    ///
    /// Upper layers try hot rows before canonical payloads. Canonical keys are
    /// resolved through cached SimHash state, and absent nodes are cached as
    /// authoritative negative lookups. Present items are inserted in `result`.
    async fn load_uncached_items_for_layer(
        &self,
        txn: &(impl DbReadOps + Send + Sync),
        layer: u16,
        missing: &[NodeId],
        mutation_cache: &mut MutationOpCache<D>,
        result: &mut foldhash::HashMap<NodeId, Arc<Item<'static, D>>>,
    ) -> Result<(), HelixDbError> {
        if missing.is_empty() {
            return Ok(());
        }
        let expected_dimension = self.expected_dimension(txn).await?;

        let mut layer_zero_fallback = Vec::new();
        let missing = if layer > 0 {
            let upper_rows = self
                .memory_access
                .read_upper_vector_rows(txn, &self.rows, missing)
                .await?;
            for (&node_id, maybe_row) in missing.iter().zip(upper_rows) {
                let Some(data) = maybe_row else {
                    layer_zero_fallback.push(node_id);
                    continue;
                };
                let payload_bytes = data.len();
                let item = decode_item::<D>(&data, expected_dimension)?;
                let item = Arc::new(item);
                while mutation_cache.enforces_local_limits()
                    && mutation_cache.item_count() >= super::mutation::VECTOR_BUILD_ITEM_CACHE_LIMIT
                {
                    if !mutation_cache.evict_oldest_item() {
                        break;
                    }
                }
                mutation_cache.put_item(layer, node_id, Some(item.clone()), payload_bytes);
                result.insert(node_id, item);
            }
            if layer_zero_fallback.is_empty() {
                return Ok(());
            }
            layer_zero_fallback.as_slice()
        } else {
            missing
        };

        let (canonical_keys, _) = self
            .resolve_canonical_vector_keys_batch_cached(
                txn,
                missing,
                mutation_cache,
                "resolving canonical vector key",
            )
            .await?;

        let mut missing_simhash_ids = Vec::new();
        let mut vector_fetches = Vec::new();
        for (node_id, maybe_key) in missing.iter().copied().zip(canonical_keys) {
            match maybe_key {
                Some(key) => vector_fetches.push((node_id, key)),
                None => missing_simhash_ids.push(node_id),
            }
        }

        if !missing_simhash_ids.is_empty() {
            let layer0_rows_exist = VectorRows::new(txn, &self.rows)
                .layer0_rows_exist(&missing_simhash_ids)
                .await?;
            for (node_id, row_exists) in missing_simhash_ids.into_iter().zip(layer0_rows_exist) {
                if row_exists {
                    return Err(
                        self.missing_simhash_error(node_id, "resolving canonical vector key")
                    );
                }
                while mutation_cache.enforces_local_limits()
                    && mutation_cache.item_count() >= super::mutation::VECTOR_BUILD_ITEM_CACHE_LIMIT
                {
                    if !mutation_cache.evict_oldest_item() {
                        break;
                    }
                }
                mutation_cache.put_item(layer, node_id, None, 0);
            }
        }

        vector_fetches.sort_by(|a, b| a.1.physical_order(&b.1));
        if vector_fetches.is_empty() {
            return Ok(());
        }
        let vector_keys = vector_fetches
            .iter()
            .map(|(_, key)| key.clone())
            .collect::<Vec<_>>();
        let vector_rows = VectorRows::new(txn, &self.rows)
            .canonical_vector_rows(&vector_keys)
            .await?;

        for ((node_id, _), maybe_row) in vector_fetches.into_iter().zip(vector_rows) {
            match maybe_row {
                Some(data) => {
                    let payload_bytes = data.len();
                    let item = decode_item::<D>(&data, expected_dimension)?;
                    let item = Arc::new(item);
                    while mutation_cache.enforces_local_limits()
                        && mutation_cache.item_count()
                            >= super::mutation::VECTOR_BUILD_ITEM_CACHE_LIMIT
                    {
                        if !mutation_cache.evict_oldest_item() {
                            break;
                        }
                    }
                    mutation_cache.put_item(layer, node_id, Some(item.clone()), payload_bytes);
                    result.insert(node_id, item);
                }
                None => {
                    while mutation_cache.enforces_local_limits()
                        && mutation_cache.item_count()
                            >= super::mutation::VECTOR_BUILD_ITEM_CACHE_LIMIT
                    {
                        if !mutation_cache.evict_oldest_item() {
                            break;
                        }
                    }
                    mutation_cache.put_item(layer, node_id, None, 0);
                }
            }
        }
        Ok(())
    }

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

    /// Delete a vector from the index
    ///
    /// # Arguments
    /// * `txn` - Database transaction
    /// * `node_id` - The node ID whose vector should be removed
    /// # Algorithm
    /// Implements Algorithm 2 from LSM-VEC paper:
    /// 1. For each layer where node exists in memory (layers 1+):
    ///    - Get neighbors of node
    ///    - Remove bidirectional edges
    ///    - Collect candidates from neighbors' neighbors
    ///    - Relink each neighbor to new connections
    /// 2. For disk layer (layer 0):
    ///    - Same relinking process
    /// 3. Remove vector data and update metadata
    #[cfg(test)]
    pub async fn delete(&self, txn: &DbTransaction, node_id: NodeId) -> Result<(), HelixDbError> {
        let txn = MeasuredVectorTransaction::new(txn);
        self.stage_delete(&txn, node_id).await
    }

    #[inline]
    /// Binds a node and SimHash to its opaque deployed payload-row token.
    pub(in crate::search::vector) fn canonical_vector_key_from_simhash(
        &self,
        node_id: NodeId,
        simhash: crate::search::vector::SimHash,
    ) -> CanonicalVectorRowKey {
        let order_code = order_code_from_simhash_bits(simhash.bits());
        self.rows.canonical_vector_row_key(node_id, order_code)
    }

    /// Returns the descriptor-bound directory capability for this generation.
    pub(in crate::search::vector) const fn simhash_directory_enabled(&self) -> bool {
        self.simhash_directory_enabled
    }

    #[inline]
    /// Builds the invariant error used when canonical key derivation lacks SimHash state.
    pub(in crate::search::vector) fn missing_simhash_error(
        &self,
        node_id: NodeId,
        context: &str,
    ) -> HelixDbError {
        HelixDbError::InvariantViolation(format!(
            "missing simhash for node {node_id} in index {} while {context}",
            self.id()
        ))
    }

    /// Fills an operation-local SimHash cache and returns exact physical read costs.
    ///
    /// Shared memory is consulted only when the row is not transaction-dirty;
    /// typed storage distinguishes missing, valid, and corrupt deployed rows.
    /// `COLLECT_TIMING` controls only wall-clock diagnostics; logical read counts
    /// and all cache behavior are identical in both specializations.
    pub(in crate::search::vector) async fn fill_simhash_cache_for_nodes_counted<
        const COLLECT_TIMING: bool,
    >(
        &self,
        txn: &(impl DbReadOps + Send + Sync),
        node_ids: &[NodeId],
        simhash_local_cache: &mut HashMap<NodeId, Option<crate::search::vector::SimHash>>,
        context: &'static str,
    ) -> Result<SimHashReadStats, HelixDbError> {
        self.memory_access
            .fill_simhash_cache::<COLLECT_TIMING, _>(
                txn,
                &self.rows,
                node_ids,
                simhash_local_cache,
                context,
            )
            .await
    }

    /// Resolves a caller-ordered node batch to optional canonical payload tokens.
    ///
    /// Mutation cleanup uses absence to represent a node with neither SimHash nor
    /// layer-zero state. Search uses
    /// [`Self::resolve_required_canonical_vector_keys_batch_counted`] so an
    /// unresolved key cannot cross its boundary.
    pub(in crate::search::vector) async fn resolve_canonical_vector_keys_batch_counted<
        const COLLECT_TIMING: bool,
    >(
        &self,
        txn: &(impl DbReadOps + Send + Sync),
        node_ids: &[NodeId],
        simhash_local_cache: &mut HashMap<NodeId, Option<crate::search::vector::SimHash>>,
        context: &'static str,
    ) -> Result<(Vec<Option<CanonicalVectorRowKey>>, SimHashReadStats), HelixDbError> {
        let stats = self
            .fill_simhash_cache_for_nodes_counted::<COLLECT_TIMING>(
                txn,
                node_ids,
                simhash_local_cache,
                context,
            )
            .await?;

        let keys = node_ids
            .iter()
            .map(|&node_id| {
                simhash_local_cache
                    .get(&node_id)
                    .copied()
                    .flatten()
                    .map(|hash| self.canonical_vector_key_from_simhash(node_id, hash))
            })
            .collect();

        Ok((keys, stats))
    }

    /// Resolves canonical payload tokens through the reusable mutation cache.
    async fn resolve_canonical_vector_keys_batch_cached(
        &self,
        txn: &(impl DbReadOps + Send + Sync),
        node_ids: &[NodeId],
        mutation_cache: &mut MutationOpCache<D>,
        context: &'static str,
    ) -> Result<(Vec<Option<CanonicalVectorRowKey>>, SimHashReadStats), HelixDbError> {
        let mut missing = Vec::new();
        let mut seen = HashSet::new();
        for &node_id in node_ids {
            if !seen.insert(node_id) {
                continue;
            }
            match mutation_cache.simhash(node_id) {
                Some(_) => {}
                None => missing.push(node_id),
            }
        }
        let (loaded, stats) = self
            .memory_access
            .read_simhash_rows_counted::<true, _>(txn, &self.rows, &missing, context)
            .await?;
        for (node_id, value) in missing.into_iter().zip(loaded) {
            while mutation_cache.enforces_local_limits()
                && mutation_cache.simhash_count()
                    >= super::mutation::VECTOR_BUILD_SIMHASH_CACHE_LIMIT
            {
                if !mutation_cache.evict_oldest_simhash() {
                    break;
                }
            }
            mutation_cache.put_simhash(node_id, value);
        }
        let keys = node_ids
            .iter()
            .map(|&node_id| {
                mutation_cache
                    .simhash(node_id)
                    .flatten()
                    .map(|hash| self.canonical_vector_key_from_simhash(node_id, hash))
            })
            .collect();
        Ok((keys, stats))
    }

    /// Resolves one optional canonical token through reusable SimHash state.
    pub(in crate::search::vector) async fn resolve_canonical_vector_key_cached(
        &self,
        txn: &(impl DbReadOps + Send + Sync),
        node_id: NodeId,
        mutation_cache: &mut MutationOpCache<D>,
        context: &'static str,
    ) -> Result<(Option<CanonicalVectorRowKey>, SimHashReadStats), HelixDbError> {
        let (mut keys, mut stats) = self
            .resolve_canonical_vector_keys_batch_cached(txn, &[node_id], mutation_cache, context)
            .await?;
        let key = keys.pop().unwrap_or(None);
        if key.is_none() {
            stats.reads = stats.reads.saturating_add(1);
            if VectorRows::new(txn, &self.rows)
                .layer0_row_exists(node_id)
                .await?
            {
                return Err(self.missing_simhash_error(node_id, context));
            }
        }
        Ok((key, stats))
    }

    /// Resolves a caller-ordered node batch to complete canonical payload tokens.
    ///
    /// The non-optional result is the search boundary: a missing SimHash fails
    /// before vector-row I/O, so callers cannot accidentally handle a strict
    /// resolution as though absence were permitted.
    pub(in crate::search::vector) async fn resolve_required_canonical_vector_keys_batch_counted<
        const COLLECT_TIMING: bool,
    >(
        &self,
        txn: &(impl DbReadOps + Send + Sync),
        node_ids: &[NodeId],
        simhash_local_cache: &mut HashMap<NodeId, Option<crate::search::vector::SimHash>>,
        context: &'static str,
    ) -> Result<(Vec<CanonicalVectorRowKey>, SimHashReadStats), HelixDbError> {
        let stats = self
            .fill_simhash_cache_for_nodes_counted::<COLLECT_TIMING>(
                txn,
                node_ids,
                simhash_local_cache,
                context,
            )
            .await?;
        let keys = node_ids
            .iter()
            .map(|&node_id| {
                let Some(hash) = simhash_local_cache.get(&node_id).copied().flatten() else {
                    return Err(self.missing_simhash_error(node_id, context));
                };
                Ok(self.canonical_vector_key_from_simhash(node_id, hash))
            })
            .collect::<Result<Vec<_>, HelixDbError>>()?;
        Ok((keys, stats))
    }

    /// Resolves one canonical payload token and returns its exact SimHash reads.
    ///
    /// Mutation deletion permits absence only when both the SimHash and
    /// layer-zero row are absent. Strict callers use the required batch boundary.
    pub(in crate::search::vector) async fn resolve_canonical_vector_key_counted<
        const COLLECT_TIMING: bool,
    >(
        &self,
        txn: &(impl DbReadOps + Send + Sync),
        node_id: NodeId,
        context: &'static str,
    ) -> Result<(Option<CanonicalVectorRowKey>, SimHashReadStats), HelixDbError> {
        let mut simhash_local_cache = HashMap::new();
        let (mut keys, mut stats) = self
            .resolve_canonical_vector_keys_batch_counted::<COLLECT_TIMING>(
                txn,
                &[node_id],
                &mut simhash_local_cache,
                context,
            )
            .await?;

        let key = keys.pop().unwrap_or(None);
        if key.is_none() {
            stats.reads = stats.reads.saturating_add(1);
            if VectorRows::new(txn, &self.rows)
                .layer0_row_exists(node_id)
                .await?
            {
                return Err(self.missing_simhash_error(node_id, context));
            }
        }

        Ok((key, stats))
    }

    /// Resolves one required canonical payload token with exact SimHash reads.
    ///
    /// Search and corruption fixtures use this boundary when absence is itself
    /// an invariant violation. The return type cannot represent a missing key.
    #[cfg(test)]
    pub(in crate::search::vector) async fn resolve_required_canonical_vector_key_counted(
        &self,
        txn: &(impl DbReadOps + Send + Sync),
        node_id: NodeId,
        context: &'static str,
    ) -> Result<(CanonicalVectorRowKey, SimHashReadStats), HelixDbError> {
        let mut simhash_local_cache = HashMap::new();
        let stats = self
            .fill_simhash_cache_for_nodes_counted::<true>(
                txn,
                &[node_id],
                &mut simhash_local_cache,
                context,
            )
            .await?;
        let Some(hash) = simhash_local_cache.remove(&node_id).flatten() else {
            return Err(self.missing_simhash_error(node_id, context));
        };
        Ok((self.canonical_vector_key_from_simhash(node_id, hash), stats))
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
                let item = decode_item::<D>(&data, self.expected_dimension(txn).await?)?;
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
        let item = decode_item::<D>(&data, self.expected_dimension(txn).await?)?;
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

    /// Search for k nearest neighbors
    ///
    /// # Arguments
    /// * `txn` - Read backend snapshot/transaction
    /// * `query` - Query vector (must match index dimension)
    /// * `params` - Search parameters (k, ef)
    ///
    /// # Returns
    /// Vector of search results ordered by distance (nearest first)
    ///
    /// # Errors
    /// Returns error if:
    /// - Index does not exist
    /// - Query dimension doesn't match index dimension
    /// - Index is empty
    pub async fn search(
        &self,
        txn: &(impl DbReadOps + Send + Sync),
        query: &[f32],
        params: &SearchParams,
    ) -> Result<Vec<SearchResult>, HelixDbError> {
        SearchSession::new(self, txn, SearchObserver::disabled())
            .run(query, params)
            .await
    }

    /// Runs the same traversal while collecting crate-internal diagnostics.
    #[cfg(test)]
    pub(crate) async fn search_with_stats(
        &self,
        txn: &(impl DbReadOps + Send + Sync),
        query: &[f32],
        params: &SearchParams,
    ) -> Result<(Vec<SearchResult>, crate::search::vector::SearchStats), HelixDbError> {
        let mut stats = crate::search::vector::SearchStats::default();
        let results = {
            SearchSession::new(self, txn, SearchObserver::collecting(&mut stats))
                .run(query, params)
                .await?
        };
        Ok((results, stats))
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/vector/index.rs"]
mod contract_tests;

#[cfg(test)]
#[path = "scale_contracts.rs"]
mod scale_contracts;

#[cfg(test)]
mod tests;
