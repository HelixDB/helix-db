use std::collections::BTreeSet;

use serde::de::Error as DeError;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::AtLeast;

/// Invalid concrete element ID payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ElementIdsError {
    /// More than one entry referenced the same ID.
    DuplicateId {
        /// Duplicate concrete element ID.
        id: u64,
    },
}

/// Non-empty concrete element IDs with no duplicates.
///
/// ```
/// use helix_planner::ir::{AtLeast, ElementIds, ElementIdsError};
///
/// let ids = ElementIds::new(AtLeast::<_, 1>::from_one_and_rest(7, vec![9])).unwrap();
/// assert_eq!(serde_json::to_string(&ids).unwrap(), "[7,9]");
/// assert_eq!(
///     ElementIds::new(AtLeast::<_, 1>::from_one_and_rest(7, vec![7])),
///     Err(ElementIdsError::DuplicateId { id: 7 })
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ElementIds {
    ids: AtLeast<u64, 1>,
}

impl ElementIds {
    /// Most IDs an element-ID filter (`$id == v`, `$id IN [...]`, Cypher
    /// `id(n) IN ...`) may list and still be served by point reads in place
    /// of the scan or index plan it filters: one record batch
    /// ([`crate::cost::RECORD_BATCH_ROWS`]), so the read is one multi-get
    /// whatever the size of the graph.
    ///
    /// A longer list could read far more than a small label or a selective
    /// index holds, so it keeps the scan or index plan, with the ID test as
    /// its residual. A longer Cypher list the statement writes, rather than
    /// a list parameter, stays one candidate that cost weighs against them.
    ///
    /// ```
    /// use helix_planner::{cost, ir::ElementIds};
    ///
    /// assert_eq!(
    ///     ElementIds::MAX_FILTER_POINT_READS as u64,
    ///     cost::RECORD_BATCH_ROWS
    /// );
    /// ```
    pub const MAX_FILTER_POINT_READS: usize = crate::cost::RECORD_BATCH_ROWS as usize;

    /// Most IDs a DSL element-ID filter may list and still drive point reads
    /// when a property index serves another of its conjuncts: the reads one
    /// operator keeps in flight at once ([`crate::cost::MAX_PARALLEL_KV_READS`]).
    ///
    /// So few point reads cost about what the index's own read does, whatever
    /// the index holds. A longer list may read far more records than a
    /// selective index names (`$id IN [256 IDs] AND city == "X"` beside an
    /// index holding three such users), so the index drives, with the ID test
    /// as its residual.
    ///
    /// ```
    /// use helix_planner::{cost, ir::ElementIds};
    ///
    /// assert_eq!(
    ///     ElementIds::MAX_POINT_READS_BESIDE_INDEX,
    ///     cost::MAX_PARALLEL_KV_READS.get()
    /// );
    /// assert!(ElementIds::MAX_POINT_READS_BESIDE_INDEX < ElementIds::MAX_FILTER_POINT_READS);
    /// ```
    pub const MAX_POINT_READS_BESIDE_INDEX: usize = crate::cost::MAX_PARALLEL_KV_READS.get();

    /// Build concrete element IDs, returning an error for duplicate IDs.
    pub fn new(ids: AtLeast<u64, 1>) -> Result<Self, ElementIdsError> {
        let mut seen = BTreeSet::new();
        for id in &ids {
            if !seen.insert(*id) {
                return Err(ElementIdsError::DuplicateId { id: *id });
            }
        }
        Ok(Self { ids })
    }

    /// Borrow concrete IDs with their non-empty invariant preserved.
    pub const fn as_at_least(&self) -> &AtLeast<u64, 1> {
        &self.ids
    }
}

impl AsRef<[u64]> for ElementIds {
    fn as_ref(&self) -> &[u64] {
        self.ids.as_ref()
    }
}

impl Serialize for ElementIds {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        self.ids.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for ElementIds {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let ids = AtLeast::<u64, 1>::deserialize(deserializer)?;
        Self::new(ids).map_err(|err| match err {
            ElementIdsError::DuplicateId { id } => {
                D::Error::custom(format!("duplicate element id {id}"))
            }
        })
    }
}
