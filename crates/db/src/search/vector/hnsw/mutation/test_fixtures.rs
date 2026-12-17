//! Fixtures the mutation module's tests share.

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::sync::Arc;

use slatedb::object_store::memory::InMemory;

use super::cache::MutationOpCache;
use super::neighbor_row::NeighborRowValue;
use super::recency::{CacheSequence, RecencyMap, Touched};
use crate::encoding::NodeId;
use crate::search::vector::distance::Distance;
use crate::search::vector::hnsw::neighbor_set::{NeighborDegreeLimit, NeighborSet};
use crate::search::vector::VectorGenerationIdentity;

pub(super) fn session_identity(
    scope: crate::encoding::v2::keys::scope::DataScope,
    physical_index_id: u64,
) -> VectorGenerationIdentity {
    VectorGenerationIdentity::try_new(
        scope,
        7,
        format!("vector-session-{physical_index_id}"),
        physical_index_id,
        NonZeroU64::new(3).unwrap(),
        11,
        crate::index_lifecycle::IndexElementKind::Node,
        crate::search::vector::VectorDimension::try_new(2).unwrap(),
    )
    .unwrap()
}

pub(super) async fn session_test_db(name: &str) -> Arc<slatedb::Db> {
    Arc::new(
        slatedb::Db::open(name, Arc::new(InMemory::new()))
            .await
            .unwrap(),
    )
}

/// Builds a canonical present-row value for concise transition fixtures.
pub(super) fn neighbors(owner: NodeId, nodes: Vec<NodeId>) -> NeighborRowValue {
    let limit = NeighborDegreeLimit::try_new(8).unwrap();
    NeighborRowValue::Present(NeighborSet::try_from_canonical(owner, limit, nodes).unwrap())
}

/// Returns every value of `map` at its touch, least recently used first,
/// after asserting that the order agrees with them.
///
/// The order sorts, starts current, lists every value exactly once among
/// its current entries and the values newer than every entry it lists,
/// and stays within its compaction and allocation bounds.
pub(super) fn lru_entries<K: Copy + Ord + core::hash::Hash + core::fmt::Debug, V: Touched>(
    map: &RecencyMap<K, V>,
) -> Vec<(CacheSequence, K)> {
    assert!(map
        .order
        .iter()
        .zip(map.order.iter().skip(1))
        .all(|(older, newer)| older < newer));
    assert!(map.order.len() <= 2 * map.len());
    assert!(map.order.capacity() <= 4 * map.len().max(1));
    let mut entries = map
        .iter()
        .map(|(key, value)| (value.last_touch(), *key))
        .collect::<Vec<_>>();
    entries.sort_unstable();
    for entry in &entries {
        assert_ne!(
            map.order.binary_search(entry).is_ok(),
            map.order.back().is_none_or(|newest| entry > newest),
            "{entry:?} is listed or newer than every listed entry, never both"
        );
    }
    assert_eq!(map.oldest(), entries.first().copied());
    entries
}

/// Asserts that every recency order of `cache` agrees with its values,
/// as [`lru_entries`] checks it, and that the dirty set holds exactly the
/// dirty rows at their recency.
pub(super) fn assert_recency_is_consistent<D: Distance>(cache: &MutationOpCache<D>) {
    lru_entries(&cache.items);
    lru_entries(&cache.neighbor_rows);
    lru_entries(&cache.simhashes);
    let dirty = cache
        .neighbor_rows
        .iter()
        .filter(|(_, cached)| cached.is_dirty())
        .map(|(row, cached)| (cached.last_touch(), *row))
        .collect::<BTreeSet<_>>();
    assert_eq!(cache.dirty_neighbor_recency, dirty);
}
