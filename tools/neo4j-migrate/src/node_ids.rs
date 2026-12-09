//! Helix ids of the nodes this run created, by Neo4j internal id.
//!
//! Relationship batches need the Helix id of both endpoints. Looking them up
//! by `(label, _neo4j_id)` costs Helix an index seek plus a full node-row read
//! per endpoint, which was about 40% of its CPU during the relationship
//! snapshot. Node creates return their new ids instead, and this table keeps
//! them, so a relationship batch only looks up endpoints it misses.
//!
//! Contract:
//! - An entry is recorded only from the response of a committed create, and
//!   holds the Helix label it was created under. A lookup must name the label
//!   the endpoint has now, so an internal id Neo4j reused for a node of
//!   another label is a miss, never the old node.
//! - Missing entries are never wrong, only slower: callers fall back to the
//!   index lookup. The table starts empty in every process, so a resumed run
//!   behaves like a run without it.
//! - Nothing deletes Helix nodes before the relationship snapshot ends (replay
//!   runs after it). A range whose creates a Helix restart lost is re-run in
//!   reconcile mode before relationships start, and that re-run first
//!   [forgets](NodeIds::forget) the range: a lost node that Neo4j deleted
//!   meanwhile is not re-created, and its stale entry could otherwise name a
//!   Helix id reused for another node. So every entry names a live node while
//!   relationships are copied.
//!
//! Memory is 8 bytes per internal id below the snapshot's id end, capped at
//! [`MAX_IDS`] ids (512 MiB); higher ids fall back to lookups. A process that
//! starts after the node snapshot allocates an empty table.

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

/// Most internal ids a table covers.
pub const MAX_IDS: u64 = 1 << 26;

/// Helix ids at or above this are not cached (the top 16 bits hold the label).
const ID_LIMIT: u64 = 1 << 48;

/// Packed `(label index + 1) << 48 | helix id` per Neo4j internal id; 0 is empty.
///
/// ```
/// use helix_neo4j_migrate::node_ids::NodeIds;
/// let ids = NodeIds::new(10, ["Doc".to_string(), "Person".to_string()]);
/// ids.record(3, "Person", 42);
/// assert_eq!(ids.get(3, "Person"), Some(42));
/// assert_eq!(ids.get(3, "Doc"), None); // reused id, other label
/// assert_eq!(ids.get(4, "Person"), None);
/// ids.record(99, "Person", 7); // beyond the id end: ignored
/// assert_eq!(ids.get(99, "Person"), None);
/// ```
#[derive(Debug)]
pub struct NodeIds {
    slots: Box<[AtomicU64]>,
    /// Sorted, so a label's index is a binary search.
    labels: Vec<String>,
}

impl NodeIds {
    /// A table for internal ids below `id_end` (at most [`MAX_IDS`]), for
    /// nodes under `labels`.
    pub fn new(id_end: u64, labels: impl IntoIterator<Item = String>) -> Self {
        let mut labels: Vec<String> = labels.into_iter().collect();
        labels.sort();
        labels.dedup();
        Self {
            slots: (0..id_end.min(MAX_IDS))
                .map(|_| AtomicU64::new(0))
                .collect(),
            labels,
        }
    }

    fn tag(&self, label: &str) -> Option<u64> {
        let index = self
            .labels
            .binary_search_by(|l| l.as_str().cmp(label))
            .ok()?;
        // Index 0xFFFF would need a 17th bit once shifted by one.
        (index < 0xFFFF).then_some((index as u64 + 1) << 48)
    }

    /// Remember that `internal_id` was created as `helix_id` under `label`.
    /// Ids outside the table, unknown labels and ids too large to pack are
    /// skipped: their lookups fall back to the index.
    pub fn record(&self, internal_id: u64, label: &str, helix_id: u64) {
        let (Some(slot), Some(tag)) = (self.slots.get(internal_id as usize), self.tag(label))
        else {
            return;
        };
        if helix_id < ID_LIMIT {
            slot.store(tag | helix_id, Relaxed);
        }
    }

    /// Drop the entries of internal ids in `[lo, hi)`.
    pub fn forget(&self, lo: u64, hi: u64) {
        let len = self.slots.len() as u64;
        self.slots[lo.min(len) as usize..hi.min(len) as usize]
            .iter()
            .for_each(|slot| slot.store(0, Relaxed));
    }

    /// The Helix id recorded for `internal_id`, if it was created under `label`.
    pub fn get(&self, internal_id: u64, label: &str) -> Option<u64> {
        let packed = self.slots.get(internal_id as usize)?.load(Relaxed);
        (packed != 0 && packed & !(ID_LIMIT - 1) == self.tag(label)?)
            .then_some(packed & (ID_LIMIT - 1))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn later_records_win() {
        let ids = NodeIds::new(4, ["A".to_string()]);
        ids.record(1, "A", 5);
        ids.record(1, "A", 6);
        assert_eq!(ids.get(1, "A"), Some(6));
    }

    #[test]
    fn unknown_labels_and_huge_ids_are_not_cached() {
        let ids = NodeIds::new(4, ["A".to_string()]);
        ids.record(1, "B", 5);
        assert_eq!(ids.get(1, "B"), None);
        ids.record(2, "A", ID_LIMIT);
        assert_eq!(ids.get(2, "A"), None);
        ids.record(3, "A", 0);
        assert_eq!(ids.get(3, "A"), Some(0));
    }

    #[test]
    fn forgotten_ranges_miss() {
        let ids = NodeIds::new(8, ["A".to_string()]);
        (0..8).for_each(|i| ids.record(i, "A", i + 100));
        ids.forget(2, 5);
        ids.forget(6, 1000);
        ids.forget(1000, 2000);
        let kept: Vec<_> = (0..8).filter_map(|i| ids.get(i, "A")).collect();
        assert_eq!(kept, vec![100, 101, 105]);
    }

    #[test]
    fn tables_cap_their_size() {
        let ids = NodeIds::new(u64::MAX, ["A".to_string()]);
        assert_eq!(ids.slots.len() as u64, MAX_IDS);
        ids.record(MAX_IDS, "A", 1);
        assert_eq!(ids.get(MAX_IDS, "A"), None);
        ids.record(MAX_IDS - 1, "A", 1);
        assert_eq!(ids.get(MAX_IDS - 1, "A"), Some(1));
    }

    #[test]
    fn empty_tables_miss() {
        let ids = NodeIds::new(0, Vec::<String>::new());
        assert_eq!(ids.get(0, "A"), None);
        ids.record(0, "A", 1);
    }

    proptest! {
        #[test]
        fn lookups_match_a_plain_map(
            writes in proptest::collection::vec((0u64..64, 0usize..3, 0u64..1 << 50), 0..200),
        ) {
            let labels = ["A", "B", "C"];
            let ids = NodeIds::new(48, labels.iter().map(|l| l.to_string()));
            let mut model = std::collections::HashMap::new();
            for (internal, label, helix) in writes {
                ids.record(internal, labels[label], helix);
                if internal < 48 && helix < ID_LIMIT {
                    model.insert(internal, (label, helix));
                }
            }
            for internal in 0..64 {
                for (index, label) in labels.iter().enumerate() {
                    let expected = model
                        .get(&internal)
                        .filter(|(l, _)| *l == index)
                        .map(|(_, helix)| *helix);
                    prop_assert_eq!(ids.get(internal, label), expected);
                }
            }
        }
    }
}
