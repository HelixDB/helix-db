//! Transactional access to the dedicated SimHash rows.
//!
//! SimHash values are persisted as dedicated vector-hot key rows
//! (`VectorSimHashKey` in `crate::encoding::v2::keys::indexes::vector`).
//! This keeps lookup and refresh paths independent from layer-0 edge rows.
use slatedb::DbTransaction;
#[cfg(test)]
use std::num::{NonZeroU16, NonZeroUsize};
use std::sync::Arc;

use crate::encoding::keys::{scope::DataScope, DataKey, DataKeyKind};
use crate::encoding::v2::keys::indexes::vector::{VectorKey, VectorSimHashKey};
use crate::encoding::v2::values::indexes::vector::simhash::{decode_simhash, encode_simhash};
#[cfg(test)]
use crate::encoding::v2::values::indexes::vector::simhash::{
    CURRENT_SIMHASH_ALGORITHM_VERSION, CURRENT_SIMHASH_SEED,
};
use crate::encoding::NodeId;
use crate::error::HelixDbError;
use crate::search::vector::MeasuredVectorTransaction;
use crate::search::vector::{
    ValidatedMetricVector, VectorDimensionMismatch, VectorValidationError,
};
use crate::transaction::Mutation;

use super::registry::{SimHashIdentity, SimHasherRegistry, SimHasherRegistryError};
use super::{SimHash, SimHashError, SimHasher};

/// Transactional cache for dedicated SimHash rows.
///
/// SimHash codes are stored in vector-hot keyspace (`0xF0`) which provides:
/// - Independent key-range scanning for fast in-memory refresh
/// - Transaction isolation (uncommitted SimHash only visible to owning transaction)
/// - Automatic rollback on transaction abort
/// - Small memory footprint (8 bytes per vector)
/// - Full ACID guarantees (persisted via WAL)
///
/// While persisted, SimHash codes can be safely recomputed from vectors on demand.
pub struct SimHashCache {
    /// Stable index id for key namespacing
    index_id: u64,
    /// Tenant namespace used for physical SimHash keys.
    tenant_scope: DataScope,
    /// SimHasher for computing hashes
    simhasher: Arc<SimHasher>,
}

/// Resolves the current descriptor-bound identity through one bounded owner.
fn shared_simhasher(
    registry: &SimHasherRegistry,
    identity: SimHashIdentity,
) -> Result<Arc<SimHasher>, SimHasherRegistryError> {
    registry.get(identity)
}

/// Creates the deployed compatibility identity for legacy vector metadata.
#[cfg(test)]
fn current_simhash_identity(dimension: usize) -> Result<SimHashIdentity, SimHasherRegistryError> {
    let Some(dimension) = NonZeroUsize::new(dimension) else {
        return Err(SimHasherRegistryError::ZeroDimension);
    };
    let algorithm_version = NonZeroU16::new(CURRENT_SIMHASH_ALGORITHM_VERSION)
        .expect("current SimHash algorithm version is non-zero");
    Ok(SimHashIdentity::new(
        dimension,
        CURRENT_SIMHASH_SEED,
        algorithm_version,
    ))
}

impl SimHashCache {
    /// Constructs a cache through the registry owned by the calling runtime.
    #[cfg(test)]
    pub(crate) fn try_new_scoped_in(
        index_id: u64,
        dimension: usize,
        tenant_scope: DataScope,
        registry: &SimHasherRegistry,
    ) -> Result<Self, SimHasherRegistryError> {
        Self::try_new_scoped_with_identity(
            index_id,
            tenant_scope,
            current_simhash_identity(dimension)?,
            registry,
        )
    }

    /// Constructs a cache from the exact identity proven by a managed descriptor.
    pub(crate) fn try_new_scoped_with_identity(
        index_id: u64,
        tenant_scope: DataScope,
        identity: SimHashIdentity,
        registry: &SimHasherRegistry,
    ) -> Result<Self, SimHasherRegistryError> {
        Ok(Self {
            index_id,
            tenant_scope,
            simhasher: shared_simhasher(registry, identity)?,
        })
    }

    /// Generate key for dedicated SimHash row.
    ///
    /// Format: `[0xF0][index_id:8][kind:simhash][node_id:8]`
    fn make_simhash_key(&self, node_id: NodeId) -> bytes::Bytes {
        DataKey::Data {
            scope: self.tenant_scope,
            kind: DataKeyKind::Vector(VectorKey::SimHash(VectorSimHashKey::new(
                self.index_id,
                node_id,
            ))),
        }
        .to_bytes()
    }

    /// Get SimHash and return read count.
    pub async fn get_counted(
        &self,
        txn: &DbTransaction,
        node_id: NodeId,
    ) -> Result<(Option<SimHash>, usize), HelixDbError> {
        let key = self.make_simhash_key(node_id);

        match txn.get(&key).await? {
            Some(bytes) => {
                let simhash = SimHash::from_bits(decode_simhash(&bytes)?);
                Ok((Some(simhash), 1))
            }
            None => Ok((None, 1)),
        }
    }

    /// Get SimHash from dedicated key.
    ///
    /// Returns None if the SimHash hasn't been computed yet for this node.
    pub async fn get(
        &self,
        txn: &DbTransaction,
        node_id: NodeId,
    ) -> Result<Option<SimHash>, HelixDbError> {
        let (simhash, _) = self.get_counted(txn, node_id).await?;
        Ok(simhash)
    }

    /// Set SimHash in dedicated key.
    ///
    /// This operation is transaction-aware with full ACID guarantees:
    /// - Will be rolled back if the transaction aborts
    /// - Protected by SSI conflict detection
    /// - Durable after commit (persisted via WAL)
    pub fn set(
        &self,
        txn: &DbTransaction,
        node_id: NodeId,
        simhash: SimHash,
    ) -> Result<(), HelixDbError> {
        let key = self.make_simhash_key(node_id);
        Mutation::put(txn, key, encode_simhash(simhash.bits()))?;
        Ok(())
    }

    /// Compute SimHash from vector and cache it
    ///
    /// This is the primary method used during vector insertion.
    /// Computes the SimHash and stores it in transactional memory.
    pub fn compute_and_cache(
        &self,
        txn: &DbTransaction,
        node_id: NodeId,
        vector: &[f32],
    ) -> Result<SimHash, HelixDbError> {
        let simhash = self.simhasher.hash_from_slice(vector).map_err(
            |SimHashError::DimensionMismatch { expected, actual }| {
                VectorValidationError::from(VectorDimensionMismatch { expected, actual })
            },
        )?;
        self.set(txn, node_id, simhash)?;
        Ok(simhash)
    }

    /// Computes and stages SimHash through the measured vector-write boundary.
    ///
    /// HNSW insertion uses this variant so the dedicated current-format SimHash
    /// row is included in the exact final transaction capacity calculation.
    pub(crate) fn compute_and_cache_measured(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        node_id: NodeId,
        vector: &ValidatedMetricVector<'_>,
    ) -> Result<SimHash, HelixDbError> {
        let simhash = vector.values().compute_simhash(&self.simhasher).map_err(
            |SimHashError::DimensionMismatch { expected, actual }| {
                VectorValidationError::from(VectorDimensionMismatch { expected, actual })
            },
        )?;
        let key = self.make_simhash_key(node_id);
        txn.put(key, encode_simhash(simhash.bits()))?;
        Ok(simhash)
    }

    /// Get the SimHasher (for direct use by codecs)
    pub fn simhasher(&self) -> &SimHasher {
        &self.simhasher
    }

    /// Delete SimHash for a node.
    pub fn delete(&self, txn: &DbTransaction, node_id: NodeId) -> Result<(), HelixDbError> {
        let key = self.make_simhash_key(node_id);
        txn.delete(key)?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/vector/simhash.rs"]
mod tests;
