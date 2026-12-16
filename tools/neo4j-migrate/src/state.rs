//! The migration checkpoint, stored in the target Helix database itself.
//!
//! Keeping state next to the data makes the migrator container stateless: it
//! can be killed and rescheduled anywhere (a laptop, a Kubernetes Job) and
//! resumes from the last checkpoint.
//!
//! Contract:
//! - A range index is in `done` only after every write of that range was
//!   acknowledged *before* a durable checkpoint write. Helix uploads its WAL
//!   in order, so that durable write makes every earlier write durable too.
//! - Every range index below `dispatched` may have partially committed and is
//!   re-run in reconcile mode (skip what exists). Ranges at or above it were
//!   never started and take the fast path.
//! - The CDC cursor is not part of this document: each replay batch moves it
//!   in the same transaction as its data (see `requests::replay`).

use std::num::NonZeroU64;

use helix_ast::prelude::IndexSpec;
use serde::{Deserialize, Serialize};

/// Half-open intervals `[start, end)` of range indices, sorted and merged.
///
/// ```
/// use helix_neo4j_migrate::state::RangeSet;
/// let mut set = RangeSet::default();
/// set.insert(3);
/// set.insert(1);
/// set.insert(2);
/// assert_eq!(set.intervals(), &[(1, 4)]);
/// assert!(set.contains(2) && !set.contains(4));
/// assert_eq!(set.len(), 3);
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeSet(Vec<(u64, u64)>);

impl RangeSet {
    pub fn insert(&mut self, index: u64) {
        let pos = self.0.partition_point(|&(_, end)| end < index);
        match self.0.get(pos).copied() {
            Some((start, end)) if start <= index && index < end => {}
            Some((start, end)) if end == index => {
                self.0[pos] = (start, end + 1);
                if let Some(&(next_start, next_end)) = self.0.get(pos + 1)
                    && next_start == end + 1
                {
                    self.0[pos] = (start, next_end);
                    self.0.remove(pos + 1);
                }
            }
            Some((start, end)) if start == index + 1 => self.0[pos] = (index, end),
            _ => self.0.insert(pos, (index, index + 1)),
        }
    }

    pub fn contains(&self, index: u64) -> bool {
        let pos = self.0.partition_point(|&(_, end)| end <= index);
        self.0.get(pos).is_some_and(|&(start, _)| start <= index)
    }

    pub fn len(&self) -> u64 {
        self.0.iter().map(|(start, end)| end - start).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn intervals(&self) -> &[(u64, u64)] {
        &self.0
    }
}

/// Progress through the node id space: nodes by their own id, relationships
/// by their start node's id.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeProgress {
    /// Number of ranges: `ceil(id_end / range_size)`.
    pub total: u64,
    /// Ranges whose writes are durable.
    pub done: RangeSet,
    /// Ranges below this index may have been started.
    pub dispatched: u64,
}

impl RangeProgress {
    pub fn new(id_end: u64, range_size: NonZeroU64) -> Self {
        Self {
            total: id_end.div_ceil(range_size.get()),
            done: RangeSet::default(),
            dispatched: 0,
        }
    }

    pub fn complete(&self) -> bool {
        self.done.len() == self.total
    }
}

/// Where the migration is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Nodes,
    Relationships,
    /// Snapshot finished; replaying CDC (or done, in snapshot-only mode).
    Cdc,
}

/// How changes made during the snapshot reach Helix.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChangeCapture {
    /// Replay Neo4j CDC from this cursor, captured before the snapshot began.
    Cdc { start: String },
    /// No CDC: the source must not change during the migration.
    None,
}

/// One mirrored index build a run started.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MirroredBuild {
    pub index: IndexSpec,
    pub operation_id: String,
}

/// Whether the source's own indexes were mirrored into Helix.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IndexMirror {
    /// Not yet: mirroring starts once replay first catches up.
    Pending,
    /// Catch-up finished with an explicit --no-mirror-indexes.
    Disabled,
    /// Mirroring is disabled, but these submitted operations still need a
    /// watcher. A blocked build can fill its write queue and stall CDC.
    DisabledWithBuilds {
        builds: Vec<MirroredBuild>,
        /// Older targets cannot look up a build by definition. Retry just
        /// those lookups on resume, without submitting any creates.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        unresolved: Vec<IndexSpec>,
    },
    /// Durable intent written before any create. Recover existing receipts
    /// by exact definition, then reconcile with Neo4j after catch-up.
    Starting { specs: Vec<IndexSpec> },
    /// Mirroring was requested. `builds` records operations for indexes
    /// that were not already active. Each run checks those IDs again,
    /// including builds that may have been aborted before a restart.
    Started { builds: Vec<MirroredBuild> },
}

/// The checkpoint document.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigrationState {
    pub format: u32,
    pub source_database_id: String,
    pub capture: ChangeCapture,
    pub range_size: NonZeroU64,
    pub phase: Phase,
    pub nodes: RangeProgress,
    pub rels: RangeProgress,
    pub indexes: IndexMirror,
    /// How nodes get their single Helix label; fixed for the whole migration.
    pub labels: crate::model::LabelPolicy,
    /// Which float lists become f32 vectors (including properties a Neo4j
    /// vector index covered at the start); fixed for the whole migration, so
    /// every resume and `verify` converts the same way.
    pub vectors: crate::value::VectorPolicy,
}

/// Version of [`MigrationState`]'s layout.
pub const FORMAT: u32 = 4;

impl MigrationState {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("state always serializes")
    }

    pub fn from_json(text: &str) -> anyhow::Result<Self> {
        let state: Self = serde_json::from_str(text)?;
        anyhow::ensure!(
            state.format == FORMAT,
            "checkpoint format {} is not {FORMAT}; start a fresh migration",
            state.format
        );
        Ok(state)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn ranges_round_up() {
        let ten = NonZeroU64::new(10).unwrap();
        assert_eq!(RangeProgress::new(0, ten).total, 0);
        assert_eq!(RangeProgress::new(10, ten).total, 1);
        assert_eq!(RangeProgress::new(11, ten).total, 2);
        assert!(RangeProgress::new(0, ten).complete());
    }

    #[test]
    fn state_round_trips() {
        let mut state = MigrationState {
            format: FORMAT,
            source_database_id: "db".into(),
            capture: ChangeCapture::Cdc { start: "C0".into() },
            range_size: NonZeroU64::new(1000).unwrap(),
            phase: Phase::Relationships,
            nodes: RangeProgress::new(5000, NonZeroU64::new(1000).unwrap()),
            rels: RangeProgress::new(9000, NonZeroU64::new(1000).unwrap()),
            indexes: IndexMirror::Started {
                builds: vec![MirroredBuild {
                    index: IndexSpec::NodeEquality {
                        label: "A".into(),
                        property: "k".into(),
                        unique: false,
                    },
                    operation_id: "op".into(),
                }],
            },
            labels: crate::model::LabelPolicy::new(vec!["A".into()], "Node".into()),
            vectors: {
                let mut vectors = crate::value::VectorPolicy::new(0);
                vectors.force("Doc".into(), "embedding".into());
                vectors
            },
        };
        state.nodes.done.insert(0);
        state.nodes.dispatched = 3;
        assert_eq!(MigrationState::from_json(&state.to_json()).unwrap(), state);
    }

    #[test]
    fn other_formats_are_refused() {
        let text = r#"{"format":99,"source_database_id":"","capture":"none","range_size":1,
            "phase":"nodes","nodes":{"total":0,"done":[],"dispatched":0},
            "rels":{"total":0,"done":[],"dispatched":0},"indexes":"pending",
            "labels":{"priority":[],"unlabeled":"Node"},
            "vectors":{"min_dims":0,"forced":[]}}"#;
        assert!(MigrationState::from_json(text).is_err());
    }

    #[test]
    fn a_zero_range_size_is_refused() {
        let text = r#"{"format":4,"source_database_id":"","capture":"none","range_size":0,
            "phase":"nodes","nodes":{"total":0,"done":[],"dispatched":0},
            "rels":{"total":0,"done":[],"dispatched":0},"indexes":"pending",
            "labels":{"priority":[],"unlabeled":"Node"},
            "vectors":{"min_dims":0,"forced":[]}}"#;
        assert!(MigrationState::from_json(text).is_err());
        assert!(
            MigrationState::from_json(&text.replace(r#""range_size":0"#, r#""range_size":1"#))
                .is_ok()
        );
    }

    proptest! {
        #[test]
        fn range_set_matches_a_plain_set(indices in proptest::collection::vec(0u64..200, 0..300)) {
            let mut set = RangeSet::default();
            let mut model = std::collections::BTreeSet::new();
            for index in indices {
                set.insert(index);
                model.insert(index);
            }
            prop_assert_eq!(set.len(), model.len() as u64);
            for index in 0..201 {
                prop_assert_eq!(set.contains(index), model.contains(&index));
            }
            // Intervals are sorted, non-empty and never touch.
            for pair in set.intervals().windows(2) {
                prop_assert!(pair[0].1 < pair[1].0);
            }
            for &(start, end) in set.intervals() {
                prop_assert!(start < end);
            }
        }
    }
}
