//! Test fixtures that write vectors the way the lifecycle driver does.
//!
//! The driver plans every entity through a [`VectorBuildSession`]: it stages
//! the change, flushes the session's dirty neighbor rows, bounds the session,
//! and admits the entity. Each write here is that sequence for one entity in
//! a session of its own.

#[path = "../../../tests/unit/vector/magnitude_oracle.rs"]
pub(crate) mod magnitude_oracle;
#[path = "../../../tests/unit/vector/read_fault.rs"]
pub(crate) mod read_fault;

use std::num::NonZeroU64;
use std::sync::Arc;

use slatedb::object_store::memory::InMemory;
use slatedb::{DbReadOps, IsolationLevel};

use crate::encoding::keys::scope::DataScope;
use crate::encoding::v2::keys::indexes::vector::names::index_id_from_name;
use crate::encoding::NodeId;
use crate::error::HelixDbError;
use crate::index_lifecycle::IndexElementKind;
use crate::search::vector::configuration::ProvenVectorMetadata;
use crate::search::vector::distance::{Cosine, Distance};
use crate::search::vector::hnsw::layer0::SearchStats;
use crate::search::vector::hnsw::mutation::{FreshVectorBuildProof, VectorInsertContract};
use crate::search::vector::hnsw::restricted::{RestrictedSearchStats, FILTERED_BEAM_PERCENT};
use crate::search::vector::{
    generation, MeasuredVectorTransaction, RestrictedVectorCandidates, SearchParams, SearchResult,
    ValidatedVectorGenerationHandle, VectorBuildSession, VectorDimension, VectorGenerationIdentity,
    VectorIndex, VectorIndexConfig, VectorMetadataOpen,
};

/// Retained bytes no test graph reaches, so a session never evicts.
const SESSION_BYTES: NonZeroU64 = NonZeroU64::new(1 << 34).unwrap();

/// A stored configuration field and one change to it.
pub(crate) type ContractFieldChange = (&'static str, fn(&mut VectorIndexConfig));

/// One change to each stored configuration field other than the index name.
///
/// Applied to a configuration with the default parameters, each change
/// leaves it valid and makes it another physical contract, so a site that
/// compares stored metadata with its definition must refuse every one. The
/// index name is left out because a metadata read refuses a foreign name
/// before any comparison.
pub(crate) const CONTRACT_FIELD_CHANGES: [ContractFieldChange; 10] = [
    ("property_name", |config| {
        config.property_name.push_str("_other")
    }),
    ("dimension", |config| config.dimension += 1),
    ("m", |config| config.m -= 1),
    ("m0", |config| config.m0 += 1),
    ("ef_construction", |config| config.ef_construction += 1),
    ("ml", |config| {
        config.ml = f32::from_bits(config.ml.to_bits() + 1)
    }),
    ("simhash_threshold", |config| config.simhash_threshold -= 1),
    ("sampling_ratio", |config| config.sampling_ratio /= 2.0),
    ("adaptive_enabled", |config| {
        config.adaptive_enabled = !config.adaptive_enabled
    }),
    ("adaptive_failure_prob", |config| {
        config.adaptive_failure_prob /= 2.0
    }),
];

/// Makes the capability of an adopted generation of `dimension` components
/// in the namespace `name` hashes to within `scope`. It keeps no SimHash
/// directory.
pub(crate) fn handle<D: Distance>(
    name: impl Into<String>,
    scope: DataScope,
    dimension: usize,
) -> ValidatedVectorGenerationHandle {
    let name = name.into();
    let identity = VectorGenerationIdentity::try_new(
        scope,
        1,
        name.clone(),
        index_id_from_name(&name),
        NonZeroU64::MIN,
        1,
        IndexElementKind::Node,
        VectorDimension::try_new(dimension).expect("test index dimension is valid"),
    )
    .expect("test generation identity is valid");
    generation::test_support::adopted::<D>(identity)
}

/// Opens the unscoped namespace `name` hashes to as an adopted generation of
/// `dimension` components, with a projection registry of its own.
///
/// A build session plans only in a generation's namespace. Every handle made
/// for one name addresses the same rows, so each reads what another writes.
pub(crate) fn index<D: Distance>(name: impl Into<String>, dimension: usize) -> VectorIndex<D> {
    VectorIndex::from_generation(
        &handle::<D>(name, DataScope::LegacyUnscoped, dimension),
        Default::default(),
    )
}

/// [`index`], kept together with its handle so a test can search it.
pub(crate) fn searchable_index<D: Distance>(
    name: impl Into<String>,
    dimension: usize,
) -> TestVectorIndex<D> {
    TestVectorIndex::new(handle::<D>(name, DataScope::LegacyUnscoped, dimension))
}

/// Gives `handle` the definition `configure` makes of the default one, for a
/// test that stores metadata with other settings.
pub(crate) fn configured<D: Distance>(
    handle: ValidatedVectorGenerationHandle,
    configure: impl FnOnce(
        crate::config::VectorIndexDefinition,
    ) -> crate::config::ConfigResult<crate::config::VectorIndexDefinition>,
) -> ValidatedVectorGenerationHandle {
    assert_eq!(
        handle.identity().entity_kind(),
        IndexElementKind::Node,
        "configured test definitions are made for node generations"
    );
    let definition = crate::config::VectorIndexDefinition::new_node(
        "TestVector",
        "embedding",
        handle.dimension().get(),
        D::SEMANTICS.metric(),
    )
    .and_then(configure)
    .expect("test vector settings are valid");
    generation::test_support::with_definition(
        handle,
        crate::index_lifecycle::ValidatedVectorIndexDefinition::try_from_runtime(&definition)
            .expect("test vector settings satisfy V2 validation"),
    )
}

/// [`configured`] with every HNSW setting of `config`, for a test that stores
/// the metadata row `config` describes.
pub(crate) fn configured_like<D: Distance>(
    handle: ValidatedVectorGenerationHandle,
    config: &VectorIndexConfig,
) -> ValidatedVectorGenerationHandle {
    assert_eq!(
        config.index_name,
        handle.physical_name(),
        "a test row names its own generation"
    );
    configured::<D>(handle, |definition| {
        definition
            .with_m(config.m)?
            .with_m0(config.m0)?
            .with_ef_construction(config.ef_construction)?
            .with_ml(config.ml)?
            .with_simhash_threshold(config.simhash_threshold)?
            .with_sampling_ratio(config.sampling_ratio)?
            .with_adaptive_enabled(config.adaptive_enabled)
            .with_adaptive_failure_prob(config.adaptive_failure_prob)
    })
}

/// A test index together with the generation handle it was made from.
///
/// It dereferences to the index. Its searches open the generation's metadata
/// row through the handle, the one path that proves a row against its
/// generation's definition, and then run the production search against that
/// proof, exactly as request execution does. A row the handle's definition
/// does not describe is refused, so a test that stores other HNSW settings
/// gives its handle a definition carrying them
/// ([`generation::test_support::with_definition`]).
pub(crate) struct TestVectorIndex<D: Distance> {
    handle: ValidatedVectorGenerationHandle,
    index: VectorIndex<D>,
}

impl<D: Distance> std::ops::Deref for TestVectorIndex<D> {
    type Target = VectorIndex<D>;

    fn deref(&self) -> &VectorIndex<D> {
        &self.index
    }
}

impl<D: Distance> TestVectorIndex<D> {
    /// Makes the index of `handle`, with a projection registry of its own
    /// and an armed seam, so its searches can be observed.
    pub(crate) fn new(handle: ValidatedVectorGenerationHandle) -> Self {
        let index = VectorIndex::from_generation(&handle, Default::default()).with_armed_seam();
        Self { handle, index }
    }

    /// Applies an option that consumes the index, such as a scripted layer
    /// policy or a read cache.
    pub(crate) fn map(self, option: impl FnOnce(VectorIndex<D>) -> VectorIndex<D>) -> Self {
        Self {
            index: option(self.index),
            handle: self.handle,
        }
    }

    /// Opens the metadata row through `read` as a search does. A missing
    /// row is `IndexNotFound`.
    pub(crate) async fn open(
        &self,
        read: &(impl DbReadOps + Send + Sync),
    ) -> Result<ProvenVectorMetadata, HelixDbError> {
        match self.handle.open(read).await? {
            VectorMetadataOpen::Proven(metadata) => Ok(metadata),
            VectorMetadataOpen::Missing => Err(HelixDbError::IndexNotFound(
                self.handle.physical_name().to_string(),
            )),
            VectorMetadataOpen::AnotherContract { .. } => Err(HelixDbError::InvariantViolation(
                "test vector metadata stores another contract than its handle's definition"
                    .to_string(),
            )),
        }
    }

    /// Opens the row and runs [`VectorIndex::search_proven`].
    pub(crate) async fn search(
        &self,
        read: &(impl DbReadOps + Send + Sync),
        query: &[f32],
        params: &SearchParams,
    ) -> Result<Vec<SearchResult>, HelixDbError> {
        let metadata = self.open(read).await?;
        self.index
            .search_proven(read, &metadata, query, params)
            .await
    }

    /// Opens the row and runs [`VectorIndex::search_proven`] while the
    /// index seam observes it, returning the counters of its layer-0 pass.
    /// A search with no layer-0 pass returns the empty snapshot.
    pub(crate) async fn search_with_stats(
        &self,
        read: &(impl DbReadOps + Send + Sync),
        query: &[f32],
        params: &SearchParams,
    ) -> Result<(Vec<SearchResult>, SearchStats), HelixDbError> {
        let metadata = self.open(read).await?;
        self.index.seam().observe_searches();
        let results = self
            .index
            .search_proven(read, &metadata, query, params)
            .await;
        let stats = self.index.seam().take_search_stats();
        Ok((results?, stats))
    }

    /// Opens the row and runs [`VectorIndex::search_restricted_proven`].
    pub(crate) async fn search_restricted(
        &self,
        read: &(impl DbReadOps + Send + Sync),
        query: &[f32],
        params: &SearchParams,
        allowed: &RestrictedVectorCandidates,
    ) -> Result<Vec<SearchResult>, HelixDbError> {
        let metadata = self.open(read).await?;
        self.index
            .search_restricted_proven(read, &metadata, query, params, allowed)
            .await
    }

    /// Opens the row and runs the production restricted search at a
    /// request's beam, returning the statistics it gathered.
    pub(crate) async fn search_restricted_with_stats(
        &self,
        read: &(impl DbReadOps + Send + Sync),
        query: &[f32],
        params: &SearchParams,
        allowed: &RestrictedVectorCandidates,
    ) -> Result<(Vec<SearchResult>, RestrictedSearchStats), HelixDbError> {
        let metadata = self.open(read).await?;
        self.index
            .search_restricted_proven_with_beam_percent(
                read,
                &metadata,
                query,
                params,
                allowed,
                FILTERED_BEAM_PERCENT,
            )
            .await
    }
}

/// Plans one upsert of `node_id` as one entity. Without a `layer` the index
/// handle selects one, and an exact replay is replaced rather than kept.
pub(crate) async fn upsert<D: Distance>(
    index: &VectorIndex<D>,
    txn: &MeasuredVectorTransaction<'_>,
    node_id: NodeId,
    vector: &[f32],
    layer: Option<u16>,
) -> Result<(), HelixDbError> {
    let mut session = VectorBuildSession::new(SESSION_BYTES);
    let mut staging = session.begin_entity(None);
    staging
        .insert(
            index,
            txn,
            node_id,
            vector,
            VectorInsertContract::Upsert,
            layer,
        )
        .await?;
    staging.flush(txn)?.enforce_limits(txn)?.admit();
    Ok(())
}

/// Plans one insert of a `node_id` the index does not hold as one entity,
/// the way a build inserts each scanned entity.
pub(in crate::search::vector) async fn insert_fresh<D: Distance>(
    index: &VectorIndex<D>,
    txn: &MeasuredVectorTransaction<'_>,
    node_id: NodeId,
    vector: &[f32],
    layer: Option<u16>,
) -> Result<(), HelixDbError> {
    let mut session = VectorBuildSession::new(SESSION_BYTES);
    let mut staging = session.begin_entity(None);
    staging
        .insert(
            index,
            txn,
            node_id,
            vector,
            VectorInsertContract::ProvenFresh(FreshVectorBuildProof::for_test()),
            layer,
        )
        .await?;
    staging.flush(txn)?.enforce_limits(txn)?.admit();
    Ok(())
}

/// Creates the index `config` describes and inserts `nodes`, each an ID, a
/// vector and a layer, in order through one session, as a serial build does.
pub(in crate::search::vector) async fn build_serially<'a, D: Distance>(
    index: &VectorIndex<D>,
    txn: &MeasuredVectorTransaction<'_>,
    config: VectorIndexConfig,
    nodes: impl IntoIterator<Item = &'a (NodeId, Vec<f32>, u16)>,
) -> Result<(), HelixDbError> {
    index.stage_create(txn, config).await?;
    let mut session = VectorBuildSession::new(SESSION_BYTES);
    for (node_id, vector, layer) in nodes {
        let mut staging = session.begin_entity(None);
        staging
            .insert_known_fresh_at_layer(
                index,
                txn,
                *node_id,
                vector,
                *layer,
                FreshVectorBuildProof::for_test(),
            )
            .await?;
        staging.flush(txn)?.enforce_limits(txn)?.admit();
    }
    Ok(())
}

/// Plans one delete of `node_id` as one entity.
pub(crate) async fn delete<D: Distance>(
    index: &VectorIndex<D>,
    txn: &MeasuredVectorTransaction<'_>,
    node_id: NodeId,
) -> Result<(), HelixDbError> {
    let mut session = VectorBuildSession::new(SESSION_BYTES);
    let mut staging = session.begin_entity(None);
    staging.delete(index, txn, node_id).await?;
    staging.flush(txn)?.enforce_limits(txn)?.admit();
    Ok(())
}

/// Advances a SplitMix64 state and returns its next output: a
/// dependency-free generator, so a seed replays the same fixture.
pub(crate) fn splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut mixed = *state;
    mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    mixed ^ (mixed >> 31)
}

/// Opens an empty database on an in-memory object store.
pub(crate) async fn memory_db(name: &str) -> slatedb::Db {
    slatedb::Db::open(name, Arc::new(InMemory::new()))
        .await
        .expect("in-memory test database opens")
}

pub(crate) async fn test_inner_db(name: &str) -> Arc<slatedb::Db> {
    Arc::new(memory_db(name).await)
}

pub(crate) async fn create_test_vector_index(
    db: &Arc<slatedb::Db>,
    index_name: &str,
) -> TestVectorIndex<Cosine> {
    let index = searchable_index::<Cosine>(index_name, 2);
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index
        .stage_create(
            &MeasuredVectorTransaction::new(&txn),
            VectorIndexConfig::new(index_name, "embedding", 2),
        )
        .await
        .unwrap();
    txn.commit().await.unwrap();
    index
}
