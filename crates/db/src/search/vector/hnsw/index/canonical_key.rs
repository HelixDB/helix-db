//! Canonical payload-row tokens of one handle: a node and its SimHash bind
//! the token, resolved through shared memory when the row is not
//! transaction-dirty and through typed storage otherwise. Search, restricted
//! search, mutation and bulk build resolve tokens here.

use std::collections::HashMap;

use slatedb::DbReadOps;

use crate::encoding::v2::keys::indexes::vector::order_code_from_simhash_bits;
use crate::encoding::NodeId;
use crate::error::HelixDbError;
use crate::search::vector::cache::store::SimHashReadStats;
use crate::search::vector::distance::Distance;
use crate::search::vector::storage::{CanonicalVectorRowKey, VectorRows};

use super::VectorIndex;

impl<D: Distance> VectorIndex<D> {
    #[inline]
    /// Binds a node and SimHash to its opaque deployed payload-row token.
    pub(in crate::search::vector) fn canonical_vector_key_from_simhash(
        &self,
        node_id: NodeId,
        simhash: crate::search::vector::simhash::SimHash,
    ) -> CanonicalVectorRowKey {
        let order_code = order_code_from_simhash_bits(simhash.bits());
        self.rows.canonical_vector_row_key(node_id, order_code)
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
        simhash_local_cache: &mut HashMap<NodeId, Option<crate::search::vector::simhash::SimHash>>,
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
        simhash_local_cache: &mut HashMap<NodeId, Option<crate::search::vector::simhash::SimHash>>,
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
        simhash_local_cache: &mut HashMap<NodeId, Option<crate::search::vector::simhash::SimHash>>,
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
}
