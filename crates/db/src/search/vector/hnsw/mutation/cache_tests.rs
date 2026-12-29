use std::collections::HashMap;

use proptest::prelude::*;

use super::super::test_fixtures::{assert_recency_is_consistent, neighbors};
use super::*;

/// Minimal independent state used to check the production cache transition table.
#[derive(Debug, Clone)]
struct ReferenceNeighbor {
    original: Option<NeighborRowValue>,
    current: NeighborRowValue,
    last_touch: u64,
}

impl ReferenceNeighbor {
    /// Creates the reference equivalent of one storage-proven clean row.
    fn clean(current: NeighborRowValue, last_touch: u64) -> Self {
        Self {
            original: None,
            current,
            last_touch,
        }
    }

    /// Applies the reference first-stage/restage rule.
    fn stage(&mut self, staged: NeighborRowValue, last_touch: u64) {
        if self.original.is_none() {
            self.original = Some(self.current.clone());
        }
        self.current = staged;
        self.last_touch = last_touch;
    }

    /// Applies the reference successful-flush transition.
    fn mark_flushed(&mut self) {
        self.original = None;
    }

    /// Reports whether the reference row requires a flush.
    fn is_dirty(&self) -> bool {
        self.original.is_some()
    }
}

/// Maps a compact generated token to a valid absent or present row value.
fn generated_value(owner: NodeId, token: u8) -> NeighborRowValue {
    if token == 0 {
        return NeighborRowValue::KnownAbsent;
    }
    neighbors(owner, vec![NodeId::from(token) + 100])
}

/// Compares every observable production row and eviction choice with the model.
fn assert_matches_reference(
    cache: &MutationOpCache<crate::search::vector::distance::Cosine>,
    rows: &HashMap<NodeId, ReferenceNeighbor>,
) {
    assert_eq!(cache.neighbor_count(), rows.len());
    assert_recency_is_consistent(cache);
    let expected_payload: usize = rows
        .values()
        .map(|cached| {
            neighbor_payload_bytes(0, &cached.current).unwrap()
                + cached
                    .original
                    .as_ref()
                    .map(|original| neighbor_payload_bytes(0, original).unwrap())
                    .unwrap_or(0)
        })
        .sum();
    assert_eq!(cache.retained_payload_bytes().unwrap(), expected_payload);
    for node_id in 1..=4 {
        let row =
            MutationOpCache::<crate::search::vector::distance::Cosine>::node_row_id(0, node_id);
        match (cache.neighbor(row), rows.get(&node_id)) {
            (Some(actual), Some(expected)) => {
                assert_eq!(actual.current(), &expected.current);
                assert_eq!(actual.original(), expected.original.as_ref());
                assert_eq!(actual.is_dirty(), expected.is_dirty());
                assert_eq!(actual.last_touch(), CacheSequence(expected.last_touch));
            }
            (None, None) => {}
            (actual, expected) => panic!(
                "production/reference cache presence differs: {actual:?} versus {expected:?}"
            ),
        }
    }
    assert_eq!(
        cache.oldest_dirty_neighbor(),
        rows.iter()
            .filter(|(_, cached)| cached.is_dirty())
            .min_by_key(|(node_id, cached)| (cached.last_touch, **node_id))
            .map(|(node_id, _)| {
                MutationOpCache::<crate::search::vector::distance::Cosine>::node_row_id(0, *node_id)
            })
    );
    assert_eq!(
        cache.neighbor_rows.oldest().map(|(_, row)| row),
        rows.iter()
            .min_by_key(|(node_id, cached)| (cached.last_touch, **node_id))
            .map(|(node_id, _)| {
                MutationOpCache::<crate::search::vector::distance::Cosine>::node_row_id(0, *node_id)
            }),
        "session eviction takes the least recent row, clean or dirty"
    );
}

#[test]
fn oldest_selection_uses_recency_and_state() {
    let mut cache = MutationOpCache::<crate::search::vector::distance::Cosine>::default();
    let first = MutationOpCache::<crate::search::vector::distance::Cosine>::node_row_id(0, 1);
    let second = MutationOpCache::<crate::search::vector::distance::Cosine>::node_row_id(0, 2);
    let third = MutationOpCache::<crate::search::vector::distance::Cosine>::node_row_id(0, 3);
    cache.install_loaded_neighbor(first, neighbors(1, vec![4]));
    cache.install_loaded_neighbor(second, neighbors(2, vec![4]));
    cache
        .stage_loaded_neighbor(first, neighbors(1, vec![5]))
        .unwrap();
    cache.install_loaded_neighbor(third, neighbors(3, vec![4]));
    cache
        .stage_loaded_neighbor(third, neighbors(3, vec![5]))
        .unwrap();

    assert_eq!(
        cache.neighbor_rows.oldest().map(|(_, row)| row),
        Some(second)
    );
    assert_eq!(cache.oldest_dirty_neighbor(), Some(first));
}

/// The touch sequence never wraps: at its end the cache stops rather than
/// reorder recency.
#[test]
#[should_panic(expected = "a vector build session takes fewer than 2^64 cache touches")]
fn an_exhausted_touch_sequence_panics_instead_of_wrapping() {
    let mut cache = MutationOpCache::<crate::search::vector::distance::Cosine>::default();
    cache.put_simhash(1, None);
    cache.next_touch = CacheSequence(u64::MAX - 1);
    cache.put_simhash(2, None);
    assert_eq!(cache.next_touch, CacheSequence(u64::MAX));
    assert_eq!(cache.simhashes.oldest(), Some((CacheSequence(0), 1)));
    cache.put_simhash(3, None);
}

#[test]
fn neighbor_state_transitions_do_not_mutate_the_item_cache() {
    let mut cache = MutationOpCache::<crate::search::vector::distance::Cosine>::default();
    let row = MutationOpCache::<crate::search::vector::distance::Cosine>::node_row_id(0, 1);
    cache.put_item(0, 1, None, 0);

    cache.install_loaded_neighbor(row, neighbors(1, vec![2]));
    cache
        .stage_loaded_neighbor(row, neighbors(1, vec![3]))
        .unwrap();
    cache.mark_neighbor_flushed(row);
    cache.remove_neighbor(row);

    assert!(cache.item_is_known_absent(0, 1));
    assert_eq!(cache.item_count(), 1);
}

#[test]
fn retained_payload_accounting_tracks_replacement_flush_and_invalidation() {
    let mut cache = MutationOpCache::<crate::search::vector::distance::Cosine>::default();
    let row = MutationOpCache::<crate::search::vector::distance::Cosine>::node_row_id(0, 1);
    let present = neighbors(1, vec![2]);
    let neighbor_bytes = neighbor_payload_bytes(0, &present).unwrap();

    cache.put_item(0, 1, None, 11);
    cache.put_item(0, 1, None, 7);
    cache.put_simhash(
        1,
        Some(crate::search::vector::simhash::SimHash::from_bits(9)),
    );
    assert_eq!(
        cache.retained_payload_bytes().unwrap(),
        7 + core::mem::size_of::<u64>()
    );

    cache.install_loaded_neighbor(row, NeighborRowValue::KnownAbsent);
    cache.stage_loaded_neighbor(row, present).unwrap();
    assert_eq!(
        cache.retained_payload_bytes().unwrap(),
        7 + core::mem::size_of::<u64>() + neighbor_bytes
    );
    cache.mark_neighbor_flushed(row);
    assert_eq!(
        cache.retained_payload_bytes().unwrap(),
        7 + core::mem::size_of::<u64>() + neighbor_bytes
    );

    cache.put_simhash(1, None);
    cache.remove_neighbor(row);
    cache.remove_item(0, 1);
    assert_eq!(cache.retained_payload_bytes().unwrap(), 0);
}

#[test]
fn targeted_invalidation_removes_every_layer_of_exactly_one_node() {
    type Cache = MutationOpCache<crate::search::vector::distance::Cosine>;
    let mut cache = Cache::default();
    for (layer, node_id) in [(0, 1), (3, 1), (5, 1), (0, 2), (5, 2), (3, 3)] {
        cache.put_item(layer, node_id, None, 8);
        cache.install_loaded_neighbor(
            Cache::node_row_id(layer, node_id),
            NeighborRowValue::KnownAbsent,
        );
    }
    cache.record_neighbor_change(Cache::node_row_id(3, 1));
    cache.record_neighbor_change(Cache::node_row_id(0, 2));

    cache.invalidate_items(1);
    cache.invalidate_neighbors(1);

    for layer in 0..=5 {
        assert!(!cache.items.contains_key(&(layer, 1)));
        assert!(!cache.contains_neighbor(Cache::node_row_id(layer, 1)));
    }
    for (layer, node_id) in [(0, 2), (5, 2), (3, 3)] {
        assert!(cache.item_is_known_absent(layer, node_id));
        assert!(cache.contains_neighbor(Cache::node_row_id(layer, node_id)));
    }
    assert_eq!(cache.item_count(), 3);
    assert_eq!(cache.neighbor_count(), 3);
    assert_recency_is_consistent(&cache);
    assert_eq!(cache.retained_payload_bytes().unwrap(), 3 * 8);
    assert_eq!(
        cache
            .finish_entity_changes()
            .into_iter()
            .collect::<Vec<_>>(),
        vec![Cache::node_row_id(0, 2)]
    );
}

proptest! {
    #[test]
    fn targeted_invalidation_matches_a_full_scan_model(
        entries in prop::collection::vec((0_u16..6, 1_u64..6, any::<bool>()), 0..48),
        victim in 1_u64..6,
    ) {
        type Cache = MutationOpCache<crate::search::vector::distance::Cosine>;
        let mut cache = Cache::default();
        let mut items = BTreeSet::new();
        let mut rows = BTreeSet::new();
        for (layer, node_id, neighbor) in entries {
            if neighbor {
                cache.install_loaded_neighbor(
                    Cache::node_row_id(layer, node_id),
                    NeighborRowValue::KnownAbsent,
                );
                rows.insert((layer, node_id));
            } else {
                cache.put_item(layer, node_id, None, 1);
                items.insert((layer, node_id));
            }
        }
        cache.invalidate_items(victim);
        cache.invalidate_neighbors(victim);
        items.retain(|(_, node_id)| *node_id != victim);
        rows.retain(|(_, node_id)| *node_id != victim);
        for layer in 0..6 {
            for node_id in 1..6 {
                prop_assert_eq!(
                    cache.items.contains_key(&(layer, node_id)),
                    items.contains(&(layer, node_id))
                );
                prop_assert_eq!(
                    cache.contains_neighbor(Cache::node_row_id(layer, node_id)),
                    rows.contains(&(layer, node_id))
                );
            }
        }
        prop_assert_eq!(cache.item_count(), items.len());
        prop_assert_eq!(cache.neighbor_count(), rows.len());
        assert_recency_is_consistent(&cache);
        prop_assert_eq!(cache.retained_payload_bytes().unwrap(), items.len());
    }
}

proptest! {
    #[test]
    fn random_neighbor_operations_match_the_reference_model(
        operations in prop::collection::vec((0_u8..6, 1_u64..=4, 0_u8..=8), 0..128),
    ) {
        let mut cache = MutationOpCache::<crate::search::vector::distance::Cosine>::default();
        let mut reference = HashMap::<NodeId, ReferenceNeighbor>::new();
        let mut next_touch = 0_u64;

        for (operation, node_id, value_token) in operations {
            let row = MutationOpCache::<crate::search::vector::distance::Cosine>::node_row_id(
                0,
                node_id,
            );
            let value = generated_value(node_id, value_token);
            match operation {
                0 => {
                    let installed = cache.install_loaded_neighbor(row, value.clone());
                    let expected = match reference.entry(node_id) {
                        std::collections::hash_map::Entry::Vacant(entry) => {
                            entry.insert(ReferenceNeighbor::clean(value, next_touch));
                            next_touch += 1;
                            true
                        }
                        std::collections::hash_map::Entry::Occupied(_) => false,
                    };
                    prop_assert_eq!(installed, expected);
                }
                1 => {
                    let result = cache.stage_loaded_neighbor(row, value.clone());
                    let Some(cached) = reference.get_mut(&node_id) else {
                        prop_assert!(result.is_err());
                        next_touch += 1;
                        assert_matches_reference(&cache, &reference);
                        continue;
                    };
                    prop_assert!(result.is_ok());
                    cached.stage(value, next_touch);
                    next_touch += 1;
                }
                2 => {
                    cache.mark_neighbor_flushed(row);
                    reference
                        .get_mut(&node_id)
                        .into_iter()
                        .for_each(ReferenceNeighbor::mark_flushed);
                }
                3 => {
                    prop_assert_eq!(
                        cache.remove_neighbor(row).is_some(),
                        reference.remove(&node_id).is_some(),
                    );
                }
                4 => match cache.prove_new_neighbor_row(row) {
                    Ok(proof) => {
                        prop_assert!(!reference.contains_key(&node_id));
                        cache.stage_new_neighbor(proof, value.clone());
                        let mut cached = ReferenceNeighbor::clean(
                            NeighborRowValue::KnownAbsent,
                            next_touch,
                        );
                        cached.stage(value, next_touch);
                        reference.insert(node_id, cached);
                        next_touch += 1;
                    }
                    Err(_) => prop_assert!(reference.contains_key(&node_id)),
                },
                5 => {
                    let touched = cache.touched_neighbor(row).map(CachedNeighbor::current);
                    let expected = reference.get_mut(&node_id).map(|cached| {
                        cached.last_touch = next_touch;
                        next_touch += 1;
                        &cached.current
                    });
                    prop_assert_eq!(touched, expected);
                }
                _ => unreachable!("generated operation is in the closed 0..6 range"),
            }
            assert_matches_reference(&cache, &reference);
        }
    }
}

#[test]
fn hits_and_replacements_defer_eviction() {
    let mut cache = MutationOpCache::<crate::search::vector::distance::Cosine>::default();
    for node_id in 1..=3 {
        cache.put_item(0, node_id, None, 1);
        cache.put_simhash(node_id, None);
    }
    assert!(matches!(cache.item(0, 1), Some(None)));
    cache.put_item(0, 2, None, 1);
    assert_eq!(cache.simhash(2), Some(None));
    assert_eq!(cache.simhash(1), Some(None));
    assert_recency_is_consistent(&cache);

    let evicted_items = std::iter::from_fn(|| {
        let (_, (_, node_id)) = cache.items.oldest()?;
        assert!(cache.evict_oldest_item());
        Some(node_id)
    })
    .collect::<Vec<_>>();
    assert_eq!(evicted_items, [3, 1, 2]);
    // A session evicts a SimHash by invalidating its oldest.
    let evicted_simhashes = std::iter::from_fn(|| {
        let (_, node_id) = cache.simhashes.oldest()?;
        cache.invalidate_simhash(node_id);
        Some(node_id)
    })
    .collect::<Vec<_>>();
    assert_eq!(evicted_simhashes, [3, 2, 1]);
    assert!(!cache.evict_oldest_item());
    assert_eq!(cache.retained_payload_bytes().unwrap(), 0);
    assert_eq!(cache.stats.item_evictions, 3);
    assert!(cache.items.order.is_empty() && cache.simhashes.order.is_empty());
}
