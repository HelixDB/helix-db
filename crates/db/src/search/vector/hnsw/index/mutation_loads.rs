//! Item and canonical-token loads through a mutation's `MutationOpCache`:
//! a cached item or SimHash, present or absent, stands for the operation;
//! a miss is read once and cached.

use std::collections::HashSet;
use std::sync::Arc;

use slatedb::DbReadOps;

use crate::encoding::NodeId;
use crate::error::HelixDbError;
use crate::search::vector::cache::store::SimHashReadStats;
use crate::search::vector::decode_item;
use crate::search::vector::distance::Distance;
use crate::search::vector::item::Item;
use crate::search::vector::storage::{CanonicalVectorRowKey, VectorRows};

use super::super::mutation::{ItemBatch, MutationOpCache};
use super::VectorIndex;

impl<D: Distance> VectorIndex<D> {
    /// Loads one layer-specific item through the mutation cache.
    ///
    /// Cached absence remains authoritative for the operation. A miss uses the
    /// same batched resolver as multi-item loads, so a cached SimHash avoids
    /// its row read.
    pub(in crate::search::vector) async fn get_item_for_layer_cached(
        &self,
        txn: &(impl DbReadOps + Send + Sync),
        layer: u16,
        node_id: NodeId,
        mutation_cache: &mut MutationOpCache<D>,
    ) -> Result<Option<Arc<Item<'static, D>>>, HelixDbError> {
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
        let expected_dimension = self.dimension();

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
                    mutation_cache.put_item(layer, node_id, Some(item.clone()), payload_bytes);
                    result.insert(node_id, item);
                }
                None => {
                    mutation_cache.put_item(layer, node_id, None, 0);
                }
            }
        }
        Ok(())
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
}
