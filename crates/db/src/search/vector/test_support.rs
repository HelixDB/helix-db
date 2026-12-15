//! Test fixtures that write vectors the way the lifecycle driver does.
//!
//! The driver plans every entity through a [`VectorBuildSession`]: it stages
//! the change, flushes the session's dirty neighbor rows, bounds the session,
//! and admits the entity. Each write here is that sequence for one entity in
//! a session of its own.

use std::num::NonZeroU64;

use crate::encoding::keys::scope::DataScope;
use crate::encoding::v2::keys::indexes::vector::names::index_id_from_name;
use crate::encoding::NodeId;
use crate::error::HelixDbError;
use crate::index_lifecycle::IndexElementKind;
use crate::search::vector::distance::Distance;
use crate::search::vector::hnsw::mutation::{FreshVectorBuildProof, VectorInsertContract};
use crate::search::vector::{
    generation, MeasuredVectorTransaction, ValidatedVectorGenerationHandle, VectorBuildSession,
    VectorDimension, VectorGenerationIdentity, VectorIndex, VectorIndexConfig,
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
    index
        .insert_with_build_session(
            txn,
            node_id,
            vector,
            VectorInsertContract::Upsert,
            layer,
            &mut session,
        )
        .await?;
    session.flush_all(txn)?;
    session.enforce_limits(txn)?;
    session.admit_entity();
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
    index
        .insert_with_build_session(
            txn,
            node_id,
            vector,
            VectorInsertContract::ProvenFresh(FreshVectorBuildProof::for_test()),
            layer,
            &mut session,
        )
        .await?;
    session.flush_all(txn)?;
    session.enforce_limits(txn)?;
    session.admit_entity();
    Ok(())
}

/// Plans one delete of `node_id` as one entity.
pub(crate) async fn delete<D: Distance>(
    index: &VectorIndex<D>,
    txn: &MeasuredVectorTransaction<'_>,
    node_id: NodeId,
) -> Result<(), HelixDbError> {
    let mut session = VectorBuildSession::new(SESSION_BYTES);
    index
        .stage_delete_with_build_session(txn, node_id, &mut session)
        .await?;
    session.flush_all(txn)?;
    session.enforce_limits(txn)?;
    session.admit_entity();
    Ok(())
}
