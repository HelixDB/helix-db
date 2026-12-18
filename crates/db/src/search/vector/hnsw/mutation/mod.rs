//! Operation-local state for vector graph mutations.
//!
//! This module owns mutable state that exists only while one insert, upsert, or
//! delete repairs the HNSW graph. Keeping that state outside the public index
//! façade makes the later mutation-session boundary explicit without changing
//! transaction timing, persisted rows, cache limits, or graph algorithms. The
//! cache stores each loaded row in one closed state ADT, so absence, cleanliness,
//! the first storage snapshot, and the latest staged value cannot disagree
//! across parallel collections.
//!
//! Flushing a cached row is the only way a neighbor row or its reverse
//! locators reach the transaction: each flush stages the row's transition
//! from the value the transaction holds to its current value, locators
//! included. Inserts, deletes, relinks, and a delete followed by a reinsert
//! of the same node therefore leave exactly one locator per link.
//!
//! One file per job: `insert`, `delete`, `entry_point` (metadata and
//! entry-candidate rows), `neighbor_row`, `cache` over `recency`, `session`
//! and `presearch`. This file holds the types they share and the entry
//! points a build session calls.

use crate::encoding::NodeId;
use crate::error::HelixDbError;
use crate::search::vector::distance::Distance;
use crate::search::vector::hnsw::index::VectorIndex;
use crate::search::vector::item::Item;
use crate::search::vector::seam;
use crate::search::vector::unaligned_vector::UnalignedVector;
use crate::search::vector::{
    Connections, MeasuredVectorTransaction, ValidatedMetricVector, VectorDimension,
    VectorIndexConfig, VectorIndexMetadata,
};
use crate::vector_model::parameters::Layer0Connections;

mod cache;
mod delete;
mod entry_point;
mod insert;
mod neighbor_row;
mod presearch;
mod recency;
mod session;

pub(in crate::search::vector) use cache::{ItemBatch, MutationOpCache, MutationScratch};
pub(in crate::search::vector) use insert::InsertDescent;
#[cfg(test)]
pub(in crate::search::vector) use neighbor_row::NeighborRowValue;
use presearch::BeamDistances;
pub(crate) use presearch::{default_presearch_workers, DistanceMemo, PresearchJob, PresearchRun};
pub(crate) use session::{
    shrink_off_executor, EntityStaging, VectorBuildSession, VectorBuildSessionStats,
};

/// Capability proving a vector insertion targets a fresh node in a build-owned generation.
///
/// Construction remains private to the vector module. The V2 lifecycle driver
/// obtains it only after validating durable generation ownership and checking
/// that its source cursor has not already produced applied state for the node.
/// Consequently the node's payload, graph, SimHash, and entry-candidate rows
/// are all absent and mutation code may skip existence reads for those rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FreshVectorBuildProof {
    _private: (),
}

impl FreshVectorBuildProof {
    /// Issues freshness only after the generation module validates durable
    /// `Building` ownership for the exact operation and physical namespace.
    pub(in crate::search::vector) const fn for_building_generation() -> Self {
        Self { _private: () }
    }

    #[cfg(test)]
    pub(in crate::search::vector) const fn for_test() -> Self {
        Self { _private: () }
    }
}

/// Internal mutation contract selected by the public or generation façade.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::search::vector) enum VectorInsertContract {
    /// Remove an existing graph row before inserting its replacement, unless
    /// the row already holds exactly the replacement at its selected layer.
    Upsert,
    /// Insert after consuming lifecycle-owned proof that the target is fresh.
    ProvenFresh(FreshVectorBuildProof),
}

/// Validated upper- and layer-zero degree limits shared by graph mutations.
#[derive(Debug, Clone, Copy)]
pub(in crate::search::vector) struct MutationDegreeLimits {
    pub(in crate::search::vector) upper: Connections,
    conventional_layer0: Layer0Connections,
    pub(in crate::search::vector) layer0: Layer0Connections,
}

impl MutationDegreeLimits {
    /// Returns the beam width of a mutation search at `layer`.
    pub(in crate::search::vector) fn search_width(
        self,
        layer: u16,
        ef_construction: usize,
    ) -> usize {
        ef_construction.max(if layer == 0 {
            self.layer0.get()
        } else {
            self.conventional_layer0.get()
        })
    }

    /// Returns how many nodes an insert's beam on one layer starts from: the
    /// nearest this many (the upper degree) that the search of the layer above
    /// found. A node on layer 0 alone searches layer 1 with a beam this wide
    /// instead of the greedy walk that serves the layers above it.
    ///
    /// Starting layer 0 from one node confines the beam to that node's
    /// layer-0 component. Pruning can leave none of the links between two
    /// clusters of nodes, and a node linked into the cluster its descent
    /// happened to reach is then out of reach of every search that descends
    /// into the other one, its own vector included. Seeds spread over the
    /// nearest layer-1 nodes reach both clusters where they meet, so inserts
    /// there keep linking them.
    pub(in crate::search::vector) fn seed_width(self) -> usize {
        self.upper.get()
    }

    /// Validates persisted degree settings and retains the conventional doubled floor.
    fn try_from_metadata(metadata: &VectorIndexMetadata) -> Result<Self, HelixDbError> {
        Self::try_from_config(&metadata.config)
    }

    /// Validates the degree settings of an index configuration.
    pub(in crate::search::vector) fn try_from_config(
        config: &VectorIndexConfig,
    ) -> Result<Self, HelixDbError> {
        let upper = Connections::try_new(config.m)
            .map_err(|error| HelixDbError::InvalidVectorConfig(error.into()))?;
        let doubled_layer0 = upper
            .checked_double()
            .map_err(|error| HelixDbError::InvalidVectorConfig(error.into()))?;
        let configured_layer0 = Layer0Connections::try_new(config.m0, upper)
            .map_err(|error| HelixDbError::InvalidVectorConfig(error.into()))?;
        let layer0 = if configured_layer0.get() >= doubled_layer0.get() {
            configured_layer0
        } else {
            doubled_layer0
        };
        Ok(Self {
            upper,
            conventional_layer0: doubled_layer0,
            layer0,
        })
    }
}

/// Validates `vector` for an index of `D` whose vectors have `dimension`
/// components, as every insert does before it searches or stages a row.
pub(in crate::search::vector) fn validated_insert_vector<D: Distance>(
    dimension: usize,
    vector: &[f32],
) -> Result<ValidatedMetricVector<'_>, HelixDbError> {
    let dimension = VectorDimension::try_new(dimension)
        .map_err(|error| HelixDbError::InvariantViolation(error.to_string()))?;
    ValidatedMetricVector::try_new(
        UnalignedVector::from_slice(vector),
        D::SEMANTICS.metric(),
        dimension,
    )
    .map_err(HelixDbError::from)
}

/// One node an insert stages: its validated vector, the contract it is
/// staged under, its layer when the caller chose one, and what an upsert
/// does with a node already holding exactly that state.
struct NodeInsert<'v> {
    node_id: NodeId,
    vector: &'v ValidatedMetricVector<'v>,
    contract: VectorInsertContract,
    selected_layer: Option<u16>,
    exact_replay: seam::ExactReplay,
}

/// Complete input for insertion into one already-populated HNSW graph.
struct PopulatedHnswInsertion<'item, 'vector, D: Distance> {
    node_id: NodeId,
    item: &'item Item<'vector, D>,
    node_layer: u16,
    entry_point: NodeId,
    metadata: &'item VectorIndexMetadata,
}

/// The node an insert links, and the item it searches for.
///
/// Searches never return `node_id`: its item is staged before they run, and
/// a row may still link it, so admitting it would select the node as its own
/// neighbor.
pub(in crate::search::vector) struct InsertQuery<'q, D: Distance> {
    pub(in crate::search::vector) node_id: NodeId,
    pub(in crate::search::vector) item: &'q Item<'q, D>,
}

// Written out: a derive would bound `D: Clone` and `D: Copy`.
impl<D: Distance> Clone for InsertQuery<'_, D> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<D: Distance> Copy for InsertQuery<'_, D> {}

/// The transaction, operation cache, and traversal buffers one graph
/// mutation threads through every search and link it stages.
pub(in crate::search::vector) struct MutationContext<'c, 't, D: Distance> {
    pub(in crate::search::vector) txn: &'c MeasuredVectorTransaction<'t>,
    pub(in crate::search::vector) cache: &'c mut MutationOpCache<D>,
    pub(in crate::search::vector) scratch: &'c mut MutationScratch<D>,
}

impl<D: Distance> VectorIndex<D> {
    /// Reuses one generation-qualified build cache across successive entities.
    async fn insert_with_build_session(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        node_id: NodeId,
        vector: &[f32],
        contract: VectorInsertContract,
        selected_layer: Option<u16>,
        session: &mut VectorBuildSession<D>,
    ) -> Result<(), HelixDbError> {
        let Some(mut metadata) = self.get_metadata(txn).await? else {
            return Err(HelixDbError::IndexNotFound(self.name().to_string()));
        };
        let vector = validated_insert_vector::<D>(metadata.config.dimension, vector)?;
        let degree_limits = MutationDegreeLimits::try_from_metadata(&metadata)?;
        let identity = self.build_session_identity().clone();
        let mut mutation_cache = session.take_cache(
            &identity,
            degree_limits.layer0.get(),
            degree_limits.upper.get(),
        )?;
        mutation_cache.begin_entity();
        if let Some(memo) = session.next_memo.take() {
            assert_eq!(
                memo.node_id(),
                node_id,
                "a distance memo serves only the insert it was searched for"
            );
            mutation_cache.scratch.beam_distances = BeamDistances::Replay {
                memo,
                lookups: [0, 0],
            };
        }
        let result = self
            .insert_with_mutation_cache(
                txn,
                NodeInsert {
                    node_id,
                    vector: &vector,
                    contract,
                    selected_layer,
                    exact_replay: session.seam.exact_replay(),
                },
                &mut metadata,
                &mut mutation_cache,
            )
            .await;
        let changed = mutation_cache.finish_entity_changes();
        session.restore_cache(identity.clone(), mutation_cache);
        session.record_entity_changes(&identity, node_id, changed);
        result
    }

    /// Stages one builder-exclusive insertion through a reusable planning session.
    async fn stage_known_fresh_at_layer_with_session(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        node_id: NodeId,
        vector: &[f32],
        node_layer: u16,
        proof: FreshVectorBuildProof,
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

    /// Stages one builder-exclusive replacement through a reusable planning session.
    ///
    /// A node that already holds `vector` at `node_layer` stages nothing and
    /// keeps its links, as a queued replay of an indexed value needs.
    async fn stage_upsert_at_layer_with_session(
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

    /// Reuses generation-qualified cache state for one builder-owned deletion.
    async fn stage_delete_with_build_session(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        node_id: NodeId,
        session: &mut VectorBuildSession<D>,
    ) -> Result<(), HelixDbError> {
        let Some(mut metadata) = self.get_metadata(txn).await? else {
            return Err(HelixDbError::IndexNotFound(self.name().to_string()));
        };
        let degree_limits = MutationDegreeLimits::try_from_metadata(&metadata)?;
        let identity = self.build_session_identity().clone();
        let mut mutation_cache = session.take_cache(
            &identity,
            degree_limits.layer0.get(),
            degree_limits.upper.get(),
        )?;
        mutation_cache.begin_entity();
        let result = self
            .stage_delete_with_metadata(txn, node_id, &mut metadata, &mut mutation_cache)
            .await
            .map(|_| ());
        let changed = mutation_cache.finish_entity_changes();
        session.restore_cache(identity.clone(), mutation_cache);
        session.record_entity_changes(&identity, node_id, changed);
        result
    }
}

#[cfg(test)]
#[path = "../../../../../tests/unit/vector/mutation.rs"]
mod contract_tests;

#[cfg(test)]
mod golden_tests;
#[cfg(test)]
mod locator_tests;
#[cfg(test)]
mod test_fixtures;
