//! Request-scoped cache of resolved index membership sets.

use std::sync::Arc;

use super::filter::{LabelDependency, OutsideMatches, PreparedIndexMembership};
use super::*;

/// Memberships resolved in one request, reused by later executions.
///
/// Branch bodies run their pipeline once per parent row and `ForEach` bodies
/// once per item, so the same set can resolve many times per request. Entries
/// are keyed by the membership set alone (its secondary set, label, and
/// outside-label policy), since that is all resolving reads: the predicate
/// and residual are evaluated per row against whichever plan decides the
/// row. Plans that differ only in a predicate or residual, such as statements
/// probing one set with different residual constants, share one entry.
///
/// An entry depends on:
///
/// * its set;
/// * the request snapshot or write transaction, and the Active catalog loaded
///   with it, which decides whether an index still serves the set;
/// * the parameters its set reads while resolving, which are only those of
///   `DynamicEquality` and `DynamicMembership` leaves. Predicates and
///   residuals read their parameters per row, never from the entry;
/// * the node indexes it read: the `$label` bitmaps of a `Labels` set, and
///   for an `Index` set the secondary indexes of its label's properties plus,
///   under the `Evaluate` policy, that label's `$label` bitmap.
///
/// In a write transaction the `$label` bitmaps are read without their
/// conflict dependency, and each node they decide marks its own row when it
/// is decided (see [`LabelDependency`](super::filter::LabelDependency)), so a
/// reused entry still marks every node a later execution decides. The label
/// bitmap an `Index` set under the `Evaluate` policy reads there is also kept
/// per label, apart from the set entries, and every later such set of the
/// label reuses it: a `ForEach` whose set reads a frame parameter resolves
/// one set per frame, but reads its label's row once. `Labels` sets neither
/// use nor fill it. A label is forgotten on the writes that forget a `Labels`
/// set of it, and by [`Self::clear`].
///
/// An entry is therefore forgotten exactly when one of them may change:
///
/// * a `ForEach` frame binds, replaces, or restores a parameter its set reads
///   ([`Self::forget_params`]);
/// * a request-transaction write reaches its footprint
///   ([`Self::forget_writes`]);
/// * index DDL, an isolated mutation scope, the request transaction opening,
///   committing, or aborting, and any failed operation forget every entry
///   ([`Self::clear`]).
///
/// Entries that fell back to per-row evaluation follow the same rules. They
/// read no index, so keeping them is always exact.
///
/// Set equality is reflexive, so every stored set can be found again: a
/// predicate may hold a NaN constant, but executable set leaves hold only
/// index values that reject NaN (`ExecIndexedEqualityValue` and range
/// literals), parameter names, and labels. At most [`Self::MAX_ENTRIES`] sets are
/// held; storing another evicts the oldest, which only costs a later re-read.
///
/// The cache is per step context. Parallel step contexts start empty, and
/// never resolve a membership: only serial steps run membership and count
/// operators.
///
/// Cost: a set resolves on its first node row, with no per-row prefix for
/// short streams, so a `ForEach` whose set reads a frame parameter reads one
/// index set per frame (and, outside a write transaction, one label row),
/// and a write that creates, deletes, or relabels a node of the set's label,
/// or changes a property the set reads, forces the next statement to read
/// the whole set again. Lookups scan at most [`Self::MAX_ENTRIES`] sets, and
/// as many labels.
#[derive(Debug, Default)]
pub(in crate::execution::interpreter) struct PreparedMemberships {
    sets: Vec<(exec::ExecNodeMembershipSet, Arc<PreparedIndexMembership>)>,
    /// Label bitmaps write-transaction sets read, shared by every set of the
    /// label.
    labels: Vec<(
        ir::NonEmptyString,
        Arc<crate::query_resources::bitmap::Bitmap>,
    )>,
}

impl PreparedMemberships {
    /// Sets one request holds at once.
    ///
    /// Each entry holds up to two label-sized bitmaps (the set and, under the
    /// `Evaluate` policy, the label domain), so this bounds a request's cache
    /// memory and lookup scan. Requests rarely execute more distinct sets than
    /// this; ones that do re-read the evicted sets they execute again. Label
    /// bitmaps a write transaction shares between sets are bounded alike.
    pub(in crate::execution::interpreter) const MAX_ENTRIES: usize = 64;

    /// Forget every resolved set before the state they were read from changes.
    pub(in crate::execution::interpreter) fn clear(&mut self) {
        self.sets.clear();
        self.labels.clear();
    }

    pub(super) fn get(
        &self,
        set: &exec::ExecNodeMembershipSet,
    ) -> Option<Arc<PreparedIndexMembership>> {
        self.sets
            .iter()
            .find(|(cached, _)| cached == set)
            .map(|(_, prepared)| Arc::clone(prepared))
    }

    /// Store the membership resolved for `set`, which has no entry yet,
    /// evicting the oldest entry when the cache is full.
    ///
    /// The label bitmap of a write transaction's `Index` set under the
    /// `Evaluate` policy is kept for later sets of the label as well.
    pub(super) fn insert(
        &mut self,
        set: &exec::ExecNodeMembershipSet,
        prepared: Arc<PreparedIndexMembership>,
    ) {
        self.keep_label_nodes(set, &prepared);
        if self.sets.len() == Self::MAX_ENTRIES {
            self.sets.remove(0);
        }
        self.sets.push((set.clone(), prepared));
    }

    fn keep_label_nodes(
        &mut self,
        set: &exec::ExecNodeMembershipSet,
        prepared: &PreparedIndexMembership,
    ) {
        let (
            exec::ExecNodeMembershipSet::Index { label, .. },
            PreparedIndexMembership::Indexed {
                outside: OutsideMatches::Evaluate { label_nodes },
                label_dependency: LabelDependency::CandidateRows(_),
                ..
            },
        ) = (set, prepared)
        else {
            return;
        };
        self.labels.retain(|(known, _)| known != label);
        if self.labels.len() == Self::MAX_ENTRIES {
            self.labels.remove(0);
        }
        self.labels.push((label.clone(), Arc::clone(label_nodes)));
    }

    /// The bitmap of `label` a write-transaction set read earlier, if kept.
    pub(super) fn label_nodes(
        &self,
        label: &ir::NonEmptyString,
    ) -> Option<Arc<crate::query_resources::bitmap::Bitmap>> {
        self.labels
            .iter()
            .find(|(known, _)| known == label)
            .map(|(_, nodes)| Arc::clone(nodes))
    }

    /// Forget every set that reads a parameter `rebound` names.
    ///
    /// `ForEach` calls this when a frame binds its fields and again when it
    /// restores them, so no set outlives the bindings it was resolved from.
    pub(in crate::execution::interpreter) fn forget_params(
        &mut self,
        rebound: impl Fn(&ir::NonEmptyString) -> bool,
    ) {
        self.sets.retain(|(set, _)| match set {
            exec::ExecNodeMembershipSet::Index { set, .. } => !reads_param(set, &rebound),
            exec::ExecNodeMembershipSet::Labels(_) => true,
        });
    }

    /// Forget every set whose footprint `writes` reached.
    ///
    /// A `Labels` set reads the `$label` bitmaps of its labels, which change
    /// only when a node of one of them is created, deleted, or relabelled. An
    /// `Index` set reads its label's secondary indexes on the properties of
    /// its leaves, and under the `Evaluate` policy the label's `$label`
    /// bitmap, so it survives writes that only change other properties of its
    /// label. A kept label bitmap likewise survives only those.
    pub(in crate::execution::interpreter) fn forget_writes(
        &mut self,
        writes: &mutation::NodeIndexWrites,
    ) {
        self.labels.retain(|(label, _)| {
            !matches!(
                writes.label(label.as_ref()),
                Some(mutation::LabelWrites::Nodes)
            )
        });
        self.sets.retain(|(set, _)| match set {
            exec::ExecNodeMembershipSet::Labels(labels) => !labels.iter().any(|label| {
                matches!(
                    writes.label(label.as_ref()),
                    Some(mutation::LabelWrites::Nodes)
                )
            }),
            exec::ExecNodeMembershipSet::Index { set, label, .. } => {
                match writes.label(label.as_ref()) {
                    None => true,
                    Some(mutation::LabelWrites::Nodes) => false,
                    Some(mutation::LabelWrites::Properties(changed)) => {
                        !reads_property(set, &|property| changed.contains(property.as_ref()))
                    }
                }
            }
        });
    }

    #[cfg(test)]
    pub(in crate::execution::interpreter) fn len(&self) -> usize {
        self.sets.len()
    }
}

/// Whether resolving `set` reads a parameter `rebound` names.
///
/// Only runtime equality leaves read a parameter while the set resolves.
/// Literal leaves read none, and sets with a range or scan fall back to
/// per-row evaluation before any parameter is read.
fn reads_param(
    set: &exec::ExecNodeSecondarySetPlan,
    rebound: &impl Fn(&ir::NonEmptyString) -> bool,
) -> bool {
    match set {
        exec::ExecNodeSecondarySetPlan::DynamicEquality { param, .. } => rebound(param),
        exec::ExecNodeSecondarySetPlan::DynamicMembership { values, .. } => rebound(values.param()),
        exec::ExecNodeSecondarySetPlan::Intersect { driver, rest }
        | exec::ExecNodeSecondarySetPlan::Union { driver, rest } => {
            core::iter::once(driver.as_ref())
                .chain(rest.iter())
                .any(|child| reads_param(child, rebound))
        }
        exec::ExecNodeSecondarySetPlan::Empty
        | exec::ExecNodeSecondarySetPlan::Bitmap(_)
        | exec::ExecNodeSecondarySetPlan::UniqueUnion { .. }
        | exec::ExecNodeSecondarySetPlan::Unique { .. }
        | exec::ExecNodeSecondarySetPlan::AuthoritativeScan(_)
        | exec::ExecNodeSecondarySetPlan::Range(_)
        | exec::ExecNodeSecondarySetPlan::OrderedIntersect { .. } => false,
    }
}

/// Whether resolving `set` may read the index of a label property `changed`
/// names.
///
/// Every leaf of a membership set is scoped to the set's label, and a unique
/// lookup verifies only its owner's value of the same property, so a point
/// leaf reads exactly its key's property. Shapes validated membership plans
/// never carry (empty sets, and sets with a range, scan, or bitmap program)
/// are classified conservatively as reading every property, so any write to
/// the label forgets them; ranges and scans resolve per row, so that costs at
/// most a re-check.
fn reads_property(
    set: &exec::ExecNodeSecondarySetPlan,
    changed: &impl Fn(&ir::NonEmptyString) -> bool,
) -> bool {
    match set {
        exec::ExecNodeSecondarySetPlan::Bitmap(
            exec::ExecNodeBitmapExpr::PointRead { key, .. }
            | exec::ExecNodeBitmapExpr::BatchedUnionRead { key, .. },
        )
        | exec::ExecNodeSecondarySetPlan::UniqueUnion { key, .. }
        | exec::ExecNodeSecondarySetPlan::Unique {
            lookup: exec::ExecNodeUniqueOwnerReadPlan { key, .. },
            ..
        }
        | exec::ExecNodeSecondarySetPlan::DynamicEquality { key, .. }
        | exec::ExecNodeSecondarySetPlan::DynamicMembership { key, .. } => changed(&key.property),
        exec::ExecNodeSecondarySetPlan::Intersect { driver, rest }
        | exec::ExecNodeSecondarySetPlan::Union { driver, rest } => {
            core::iter::once(driver.as_ref())
                .chain(rest.iter())
                .any(|child| reads_property(child, changed))
        }
        exec::ExecNodeSecondarySetPlan::Empty
        | exec::ExecNodeSecondarySetPlan::Bitmap(
            exec::ExecNodeBitmapExpr::Union { .. } | exec::ExecNodeBitmapExpr::Intersect { .. },
        )
        | exec::ExecNodeSecondarySetPlan::AuthoritativeScan(_)
        | exec::ExecNodeSecondarySetPlan::Range(_)
        | exec::ExecNodeSecondarySetPlan::OrderedIntersect { .. } => true,
    }
}

#[cfg(test)]
mod tests;
