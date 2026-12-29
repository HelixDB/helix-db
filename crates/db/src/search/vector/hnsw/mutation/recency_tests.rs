use std::collections::{BTreeMap, BTreeSet};

use proptest::prelude::*;

use super::super::cache::CachedSimHash;
use super::super::test_fixtures::lru_entries;
use super::*;
use crate::encoding::NodeId;

/// One transition of a [`RecencyMap`] and its ordered-set model.
#[derive(Debug, Clone)]
enum RecencyOp {
    /// Caches a key at a touch newer than every other.
    Insert(NodeId),
    /// Touches a key, if cached, at a touch newer than every other.
    Touch(NodeId),
    Remove(NodeId),
    /// Changes a cached key's value in place, restamping it newer than
    /// every other, as staging a neighbor row does.
    Restamp(NodeId),
    /// Changes a cached key's value in place without restamping it, as
    /// marking a neighbor row flushed does.
    Rewrite(NodeId),
}

#[test]
#[should_panic(expected = "a modified recency-map value is cached")]
fn recency_map_refuses_to_modify_an_uncached_value() {
    RecencyMap::<NodeId, CachedSimHash>::default().modify(&7, |_| {});
}

#[test]
#[should_panic(expected = "a recency-map replacement records a fresh touch")]
fn recency_map_refuses_a_replacement_at_the_replaced_touch() {
    let mut map = RecencyMap::<NodeId, CachedSimHash>::default();
    let cached = CachedSimHash {
        value: None,
        last_touch: CacheSequence(3),
    };
    assert!(map.insert(7, cached).is_none());
    map.insert(7, cached);
}

fn recency_op() -> impl Strategy<Value = RecencyOp> {
    prop_oneof![
        (0_u64..24).prop_map(RecencyOp::Insert),
        (0_u64..24).prop_map(RecencyOp::Touch),
        (0_u64..24).prop_map(RecencyOp::Remove),
        (0_u64..24).prop_map(RecencyOp::Restamp),
        (0_u64..24).prop_map(RecencyOp::Rewrite),
    ]
}

proptest! {
    /// The lazily settled order reports exactly what an ordered set of
    /// `(touch, key)` reports, and stays within its compaction and
    /// allocation bounds.
    #[test]
    fn recency_map_orders_values_like_an_ordered_set(
        ops in prop::collection::vec(recency_op(), 0..400),
    ) {
        let mut map = RecencyMap::<NodeId, CachedSimHash>::default();
        let mut model = BTreeMap::<NodeId, CacheSequence>::new();
        let mut newer = 1_u64;
        let simhash = |last_touch| CachedSimHash { value: None, last_touch };
        for op in ops {
            match op {
                RecencyOp::Insert(key) => {
                    let touch = CacheSequence(newer);
                    newer += 1;
                    map.insert(key, simhash(touch));
                    model.insert(key, touch);
                }
                RecencyOp::Touch(key) => {
                    let touch = CacheSequence(newer);
                    newer += 1;
                    let touched = map.touch(key, touch).map(|cached| cached.last_touch);
                    let expected = model.get_mut(&key).map(|last_touch| {
                        *last_touch = touch;
                        touch
                    });
                    prop_assert_eq!(touched, expected);
                }
                RecencyOp::Remove(key) => {
                    prop_assert_eq!(map.remove(&key).is_some(), model.remove(&key).is_some());
                }
                RecencyOp::Restamp(key) => {
                    let touch = CacheSequence(newer);
                    newer += 1;
                    if let Some(last_touch) = model.get_mut(&key) {
                        *last_touch = touch;
                        map.modify(&key, |cached| {
                            cached.value =
                                Some(crate::search::vector::simhash::SimHash::from_bits(key));
                            cached.last_touch = touch;
                        });
                        prop_assert_eq!(
                            map.get(&key).unwrap().value,
                            Some(crate::search::vector::simhash::SimHash::from_bits(key))
                        );
                    }
                }
                RecencyOp::Rewrite(key) => {
                    if model.contains_key(&key) {
                        map.modify(&key, |cached| cached.value = None);
                        prop_assert_eq!(map.get(&key).unwrap().value, None);
                    }
                }
            }
            let expected = model
                .iter()
                .map(|(key, touch)| (*touch, *key))
                .collect::<BTreeSet<_>>();
            prop_assert_eq!(lru_entries(&map), expected.into_iter().collect::<Vec<_>>());
            prop_assert_eq!(map.len(), model.len());
        }
    }
}

/// Touches record nothing until the settled entries run out, when the
/// order rebuilds from the values.
#[test]
fn recency_order_settles_lazily() {
    let simhash = |touch| CachedSimHash {
        value: None,
        last_touch: CacheSequence(touch),
    };
    let entries = |map: &RecencyMap<NodeId, CachedSimHash>| VecDeque::from(lru_entries(map));
    let settled = |entries: &[(u64, NodeId)]| {
        entries
            .iter()
            .map(|&(touch, key)| (CacheSequence(touch), key))
            .collect::<VecDeque<_>>()
    };
    let mut map = RecencyMap::<NodeId, CachedSimHash>::default();
    for (key, touch) in [(1, 10), (2, 20), (3, 30)] {
        map.insert(key, simhash(touch));
    }
    assert_eq!(map.order, settled(&[(10, 1)]));
    assert!(map.touch(3, CacheSequence(40)).is_some());
    assert!(map.touch(2, CacheSequence(50)).is_some());
    assert_eq!(map.order, settled(&[(10, 1)]));
    assert_eq!(entries(&map), settled(&[(10, 1), (40, 3), (50, 2)]));

    assert!(map.touch(1, CacheSequence(60)).is_some());
    assert_eq!(map.order, settled(&[(40, 3), (50, 2), (60, 1)]));
    assert_eq!(map.oldest(), Some((CacheSequence(40), 3)));

    assert!(map.touch(2, CacheSequence(70)).is_some());
    assert_eq!(map.order, settled(&[(40, 3), (50, 2), (60, 1)]));
    assert_eq!(entries(&map), settled(&[(40, 3), (60, 1), (70, 2)]));
    assert!(map.touch(3, CacheSequence(80)).is_some());
    assert_eq!(map.order, settled(&[(60, 1)]));
    assert_eq!(entries(&map), settled(&[(60, 1), (70, 2), (80, 3)]));
    assert!(map.remove(&1).is_some());
    assert_eq!(map.order, settled(&[(70, 2), (80, 3)]));
    assert!(map.remove(&2).is_some());
    assert_eq!(map.order, settled(&[(80, 3)]));
    assert!(map.remove(&3).is_some());
    assert!(map.order.is_empty() && map.oldest().is_none());
}

/// Random touches keep the order's allocation within four entries per
/// value without reallocating each rebuild, and evicting to a tenth,
/// then to empty, shrinks it with the values while it keeps LRU order.
#[test]
fn recency_order_allocation_follows_its_values() {
    let within_bound =
        |map: &RecencyMap<NodeId, CachedSimHash>| map.order.capacity() <= 4 * map.len().max(1);
    for values in [1, 3, 512, 4_096] {
        let mut map = RecencyMap::<NodeId, CachedSimHash>::default();
        let mut model = BTreeMap::<NodeId, CacheSequence>::new();
        let mut sequence = 0_u64;
        let mut stamp = || {
            sequence += 1;
            CacheSequence(sequence)
        };
        for node_id in 0..values {
            let touch = stamp();
            map.insert(
                node_id,
                CachedSimHash {
                    value: None,
                    last_touch: touch,
                },
            );
            model.insert(node_id, touch);
            assert!(within_bound(&map));
        }
        let mut random = 0x9E37_79B9_7F4A_7C15_u64;
        let mut capacity = map.order.capacity();
        let mut reallocations = 0;
        for _ in 0..16 * values {
            random = random
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            let (node_id, touch) = ((random >> 33) % values, stamp());
            assert!(map.touch(node_id, touch).is_some());
            model.insert(node_id, touch);
            assert!(within_bound(&map), "{values} values");
            if map.order.capacity() != capacity {
                capacity = map.order.capacity();
                reallocations += 1;
            }
        }
        assert!(
            reallocations <= 4,
            "{values} values reallocated {reallocations} times"
        );
        for retained in [(values / 10).max(1), 0] {
            while map.len() as u64 > retained {
                let (touch, oldest) = map.oldest().unwrap();
                assert_eq!(model.remove(&oldest), Some(touch));
                assert!(map.remove(&oldest).is_some());
                assert!(
                    within_bound(&map),
                    "{values} values evicted to {}",
                    map.len()
                );
            }
            let mut expected = model
                .iter()
                .map(|(node_id, touch)| (*touch, *node_id))
                .collect::<Vec<_>>();
            expected.sort_unstable();
            assert_eq!(lru_entries(&map), expected);
        }
        assert!(map.order.is_empty());
    }
}
