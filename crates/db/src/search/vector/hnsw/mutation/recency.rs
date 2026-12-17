//! Cached values ordered by the touch that last used them.

use std::collections::VecDeque;

/// Monotonic operation-local recency assigned on every cache touch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::search::vector) struct CacheSequence(pub(super) u64);

impl CacheSequence {
    /// Creates the first sequence in a new operation-local cache.
    pub(in crate::search::vector) const fn initial() -> Self {
        Self(0)
    }
}

/// A cached value stamped with the touch that last used it.
pub(super) trait Touched {
    /// Returns the touch that last used this value.
    fn last_touch(&self) -> CacheSequence;

    /// Stamps this value as used by `touch`.
    fn set_last_touch(&mut self, touch: CacheSequence);
}

/// Cached values of one kind, ordered from least to most recently used.
///
/// Every touch a map records is newer than every touch it recorded before:
/// a session's sequence only grows. The order is settled lazily. `order`
/// lists `(touch, key)` sorted, as of the last time it was rebuilt from the
/// values, so a later touch only stamps its value: the value's earlier entry
/// goes stale, an entry being current exactly while its value still records
/// `touch`, and its new place is implied, since every current entry outside
/// `order` sorts after every entry in it. The front of `order` stays current,
/// so [`Self::oldest`] returns what the first element of an ordered set of
/// current entries would. When the front goes stale, stale entries leave
/// until a current one leads, and once none is left the order is rebuilt by
/// sorting every value. A rebuild follows at least as many touches,
/// insertions, and removals as it sorts values, so a touch costs one hash
/// update and an amortized `O(log n)` share of that sort, instead of an
/// ordered-set removal and insertion. `order` holds at most two entries per
/// value in an allocation of at most four per value (four while empty).
///
/// This trades the plain ordered set for mutable bookkeeping on purpose: the
/// serial vector build touches a value for every vector it reads.
#[derive(Debug)]
pub(super) struct RecencyMap<K, V> {
    values: foldhash::HashMap<K, V>,
    pub(super) order: VecDeque<(CacheSequence, K)>,
}

impl<K, V> Default for RecencyMap<K, V> {
    fn default() -> Self {
        Self {
            values: foldhash::HashMap::default(),
            order: VecDeque::new(),
        }
    }
}

impl<K: Copy + Ord + core::hash::Hash, V: Touched> RecencyMap<K, V> {
    /// Returns a cached value without touching it.
    pub(super) fn get(&self, key: &K) -> Option<&V> {
        self.values.get(key)
    }

    /// Returns whether `key` is cached.
    pub(super) fn contains_key(&self, key: &K) -> bool {
        self.values.contains_key(key)
    }

    /// Returns the number of cached values.
    pub(super) fn len(&self) -> usize {
        self.values.len()
    }

    /// Returns every cached value in arbitrary order.
    pub(super) fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.values.iter()
    }

    /// Returns the least recently used key and its touch.
    pub(super) fn oldest(&self) -> Option<(CacheSequence, K)> {
        self.order.front().copied()
    }

    /// Stamps the cached value of `key` with `touch`, newer than every touch
    /// recorded before, and returns it.
    pub(super) fn touch(&mut self, key: K, touch: CacheSequence) -> Option<&V> {
        debug_assert!(
            self.order.back().is_none_or(|(newest, _)| touch >= *newest),
            "a recency-map touch is never older than one it recorded"
        );
        if self.unsettles(key) {
            let value = self.values.get_mut(&key)?;
            if value.last_touch() != touch {
                value.set_last_touch(touch);
                self.settle(key);
            }
            return self.values.get(&key);
        }
        // The common touch: `key` is not the least recently used, so stamping
        // the value is all there is to do.
        let value = self.values.get_mut(&key)?;
        value.set_last_touch(touch);
        Some(value)
    }

    /// Caches `value` at the touch it records, newer than every touch recorded
    /// before, returning the value it replaces.
    ///
    /// # Panics
    ///
    /// When the replaced value records the same touch: every insertion takes a
    /// fresh touch, and a change that keeps its place goes through
    /// [`Self::modify`].
    pub(super) fn insert(&mut self, key: K, value: V) -> Option<V> {
        let touch = value.last_touch();
        let replaced = self.values.insert(key, value);
        assert!(
            replaced
                .as_ref()
                .is_none_or(|replaced| replaced.last_touch() != touch),
            "a recency-map replacement records a fresh touch"
        );
        debug_assert!(
            self.order.back().is_none_or(|(newest, _)| touch > *newest),
            "a recency-map insertion is newer than every touch it recorded"
        );
        if self.unsettles(key) {
            self.settle(key);
        }
        replaced
    }

    /// Removes the cached value of `key`.
    pub(super) fn remove(&mut self, key: &K) -> Option<V> {
        let removed = self.values.remove(key)?;
        self.settle(*key);
        Some(removed)
    }

    /// Changes the cached value of `key` in place.
    ///
    /// A change that restamps the value orders it at its new touch, as
    /// [`Self::insert`] would; one that keeps its touch keeps its place.
    ///
    /// # Panics
    ///
    /// When `key` is not cached: callers change only a value they just read.
    pub(super) fn modify(&mut self, key: &K, change: impl FnOnce(&mut V)) {
        let value = self
            .values
            .get_mut(key)
            .expect("a modified recency-map value is cached");
        let touch = value.last_touch();
        change(value);
        if value.last_touch() != touch && self.unsettles(*key) {
            self.settle(*key);
        }
    }

    /// Returns whether giving the value of `key` a new touch leaves `order`
    /// short of its invariants: `key` leads it, or it lists nothing.
    fn unsettles(&self, key: K) -> bool {
        self.order.front().is_none_or(|(_, oldest)| *oldest == key)
    }

    /// Restores the order's invariants after `key` was touched or removed.
    ///
    /// Only entries of `key` went stale, so a front of another key is current.
    /// Compaction looks up each entry once, and only once stale entries
    /// outnumber current ones or removals left the allocation above four
    /// entries per value. It then shrinks an oversized allocation to twice the
    /// values plus one. Either takes about half the values removed, so
    /// settling costs `O(1)` amortized next to the rebuild.
    fn settle(&mut self, key: K) {
        let capacity_bound = self.values.len().max(1).saturating_mul(4);
        if self.order.len() > self.values.len().saturating_mul(2)
            || self.order.capacity() > capacity_bound
        {
            let values = &self.values;
            self.order.retain(|(touch, key)| {
                values
                    .get(key)
                    .is_some_and(|value| value.last_touch() == *touch)
            });
            if self.order.capacity() > capacity_bound {
                self.order
                    .shrink_to(self.values.len().saturating_mul(2).saturating_add(1));
            }
        } else if self.order.front().is_some_and(|(_, oldest)| *oldest == key) {
            while let Some((touch, oldest)) = self.order.front() {
                if self
                    .values
                    .get(oldest)
                    .is_some_and(|value| value.last_touch() == *touch)
                {
                    return;
                }
                self.order.pop_front();
            }
        }
        if self.order.is_empty() && !self.values.is_empty() {
            self.rebuild();
        }
    }

    /// Lists every value in `order`.
    fn rebuild(&mut self) {
        self.order.clear();
        self.order.extend(
            self.values
                .iter()
                .map(|(key, value)| (value.last_touch(), *key)),
        );
        self.order.make_contiguous().sort_unstable();
    }
}

#[cfg(test)]
#[path = "recency_tests.rs"]
mod tests;
