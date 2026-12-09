use std::collections::BTreeMap;

use super::super::root::SelectableRunRoot;
use super::selected::SelectedRunRoot;
use crate::{digest, ir, logical};

pub(in crate::planning::selected) struct PendingSelectedRunRoot {
    pub(in crate::planning::selected) logical_root: SelectableRunRoot,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::planning::selected) struct PendingSelectedRunRootIndex {
    index: usize,
}

impl PendingSelectedRunRootIndex {
    fn new(index: usize) -> Self {
        Self { index }
    }

    pub(super) fn get(self) -> usize {
        self.index
    }
}

/// Selected root usage planned by a parent/root draft.
pub(in crate::planning::selected) enum SelectedRunRootUse {
    Ready(SelectedRunRoot),
    Pending(PendingSelectedRunRootIndex),
}

/// Ordered pending selected roots with digest-bucketed duplicate detection.
///
/// Pending roots keep first-seen order: a draft names a pending root by its
/// index, and `optimize_independent` returns every root, paired with its memo
/// group, in seed order, so each optimized root keeps that index. Duplicate
/// detection uses the same digest/equality contract as the selected-root
/// cache, avoiding a linear scan over every pending root as batches grow.
#[derive(Default)]
pub(in crate::planning::selected) struct PendingSelectedRunRoots {
    entries: Vec<PendingSelectedRunRoot>,
    by_digest: BTreeMap<digest::PlanDigest, Vec<usize>>,
}

impl PendingSelectedRunRoots {
    pub(in crate::planning::selected) fn push_or_reuse(
        &mut self,
        logical_root: SelectableRunRoot,
    ) -> SelectedRunRootUse {
        let digest = logical_root.digest();
        if let Some(index) = self.by_digest.get(&digest).and_then(|indexes| {
            indexes.iter().copied().find(|index| {
                self.entries
                    .get(*index)
                    .is_some_and(|entry| entry.logical_root == logical_root)
            })
        }) {
            return SelectedRunRootUse::Pending(PendingSelectedRunRootIndex::new(index));
        }

        let index = self.entries.len();
        self.entries.push(PendingSelectedRunRoot { logical_root });
        self.by_digest.entry(digest).or_default().push(index);
        SelectedRunRootUse::Pending(PendingSelectedRunRootIndex::new(index))
    }

    /// Pair every pending root with its logical expression, in first-seen
    /// order, for one shared optimizer request; `None` when nothing is
    /// pending.
    pub(in crate::planning::selected) fn into_optimizer_batch(
        self,
    ) -> Option<ir::AtLeast<(PendingSelectedRunRoot, logical::LogicalExpr), 1>> {
        ir::AtLeast::<_, 1>::try_from_vec(
            self.entries
                .into_iter()
                .map(|entry| {
                    let expr = entry.logical_root.expr().clone();
                    (entry, expr)
                })
                .collect(),
        )
    }
}
