//! V2-aware managed secondary-index ID-set execution.
//!
//! The planner supplies logical identities only. This module resolves them
//! through the request-authorized Active catalog, combines verified IDs, and
//! preserves an ordered range driver until all filters have been applied.
//!
//! Every `Intersect`, `Union` and `OrderedIntersect` reads its children
//! concurrently through one bounded stream that yields their results in plan
//! order, so the combined IDs and the first error in plan order are exactly
//! those of a sequential read. An empty child does not end the read early.
//! One resolved set keeps at most [`PARALLEL_INDEX_READS`] leaf index reads in
//! flight at any nesting depth: each composite splits its budget over the
//! children it reads at once, and `width * floor(reads / width) <= reads`, so a
//! `Union` nested in an `Intersect` cannot multiply the concurrency. An ordered
//! range driver still runs only after all of its filters are resolved.
//!
//! Every child read beyond the first of a composite also takes one of the
//! request's [`SharedIndexReads`], which every step context of the request
//! shares, parallel steps included. A composite that finds none free reads
//! its children one at a time, as it did before reads were concurrent. So one
//! request keeps at most
//!
//! ```text
//! concurrent resolves + PARALLEL_INDEX_READS - 1
//! ```
//!
//! index reads in flight, where a concurrent resolve is one set read by one
//! step at a time (a membership with an `Evaluate` policy counts twice: its
//! set and its label bitmap). A lone set still reaches the full per-set bound.

use core::num::NonZeroUsize;
use core::sync::atomic::{AtomicUsize, Ordering};

use futures::future::BoxFuture;
use futures::{future, stream, FutureExt, Stream, StreamExt, TryStreamExt};
use helix_planner::{catalog, exec, ir, properties};
use roaring::RoaringTreemap;

use super::super::ExecutionContext;
use crate::encoding::v2::values::property::{equality_index_value, property_value::PropertyValue};
use crate::error::Result;
use crate::query_resources::{self, bitmap};

/// Concurrent child reads one secondary-index set keeps in flight.
///
/// This is [`helix_planner::cost::MAX_PARALLEL_KV_READS`], the default of the
/// planner's `max_parallel_kv_reads`, so pricing and execution share one bound.
pub(in crate::execution::interpreter) const PARALLEL_INDEX_READS: NonZeroUsize =
    helix_planner::cost::MAX_PARALLEL_KV_READS;

/// Concurrent child reads one request may add beyond one read per set it is
/// resolving, shared by every step context of the request.
///
/// A composite takes what is free when it starts reading and returns it when
/// its read ends; taking never waits, so no set can block on another.
#[derive(Debug)]
pub(in crate::execution::interpreter) struct SharedIndexReads(AtomicUsize);

impl Default for SharedIndexReads {
    fn default() -> Self {
        Self(AtomicUsize::new(PARALLEL_INDEX_READS.get() - 1))
    }
}

impl SharedIndexReads {
    /// Take up to `wanted` extra reads, as many as are free now.
    pub(super) fn take(&self, wanted: usize) -> ExtraIndexReads<'_> {
        let (Ok(free) | Err(free)) =
            self.0
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |free| {
                    Some(free - free.min(wanted))
                });
        ExtraIndexReads {
            pool: self,
            taken: free.min(wanted),
        }
    }
}

/// Extra reads one composite holds until its read ends.
pub(super) struct ExtraIndexReads<'a> {
    pool: &'a SharedIndexReads,
    /// Reads taken, at most the number wanted.
    pub(super) taken: usize,
}

impl Drop for ExtraIndexReads<'_> {
    fn drop(&mut self) {
        self.pool.0.fetch_add(self.taken, Ordering::SeqCst);
    }
}

/// The filters of an ordered intersection, resolved for its range driver.
#[derive(Default)]
pub(in crate::execution::interpreter) struct OrderedFilters {
    /// Sets every accepted driver row is in: none, or one intersected set.
    pub(in crate::execution::interpreter) membership: Vec<bitmap::Bitmap>,
    /// Checks every accepted driver row's record passes.
    pub(in crate::execution::interpreter) residual: Vec<OrderedResidual>,
}

/// A filter of an ordered intersection checked on each driver row's record.
pub(in crate::execution::interpreter) enum OrderedResidual {
    /// A range filter.
    Range {
        /// Boxed, as a range check is several times the size of an equality.
        range: Box<crate::index_lifecycle::secondary::ResidualRange>,
        /// The filter's own index, which the driver scan
        /// [races](exec::RangeFilterRead::Raced), resolved in the scan's view.
        raced: Option<crate::index_lifecycle::IndexIdentity>,
    },
    /// A runtime equality whose value no index holds.
    Equality(crate::index_lifecycle::secondary::ResidualEquality),
}

/// Intersect `children` in the order they arrive.
///
/// The first error ends the fold and is returned. No children intersect to
/// the empty set.
pub(in crate::execution::interpreter) async fn intersection(
    children: impl Stream<Item = Result<bitmap::Bitmap>>,
    budget: Option<&query_resources::Budget>,
) -> Result<bitmap::Bitmap> {
    let ids = children
        .try_fold(None, |ids: Option<bitmap::Bitmap>, child| {
            future::ready(match ids {
                None => Ok(Some(child)),
                Some(ids) => ids.intersect(child).map(Some),
            })
        })
        .await?;
    ids.map_or_else(|| bitmap::Bitmap::empty(budget), Ok)
}

/// Unite `children` in the order they arrive.
///
/// The first error ends the fold and is returned.
pub(in crate::execution::interpreter) async fn union(
    children: impl Stream<Item = Result<bitmap::Bitmap>>,
    budget: Option<&query_resources::Budget>,
) -> Result<bitmap::Bitmap> {
    let ids = children
        .try_fold(None, |ids: Option<bitmap::Bitmap>, child| {
            future::ready(match ids {
                None => Ok(Some(child)),
                Some(ids) => ids.union(child).map(Some),
            })
        })
        .await?;
    ids.map_or_else(|| bitmap::Bitmap::empty(budget), Ok)
}

/// One set child counted in the database's in-flight test counters from its
/// creation until it finishes or is dropped.
#[cfg(test)]
pub(super) struct InFlightChild<'a>(&'a crate::HelixDBInner);

#[cfg(test)]
impl<'a> InFlightChild<'a> {
    pub(super) fn start(db: &'a crate::HelixDBInner) -> Self {
        let in_flight = db
            .index_child_reads_in_flight
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            + 1;
        db.peak_index_child_reads
            .fetch_max(in_flight, std::sync::atomic::Ordering::SeqCst);
        Self(db)
    }
}

#[cfg(test)]
impl Drop for InFlightChild<'_> {
    fn drop(&mut self) {
        self.0
            .index_child_reads_in_flight
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

enum SecondaryIds {
    Unordered(bitmap::Bitmap),
    Ordered(Vec<u64>),
}

/// A set leaf whose rows are found by verifying the label's records outside
/// the equality lane: null equality, and a runtime equality or domain that
/// binds null or a value no lane can hold.
///
/// Such a leaf reads the label bitmap, scans the lane and reads records, so
/// an intersection reads it after its other children and verifies only the
/// rows they keep (see [`ExecutionContext::label_verified_intersection`]).
pub(in crate::execution::interpreter) enum LabelVerifiedLeaf<'a> {
    /// The property is null or missing.
    Null(&'a catalog::ScopedPropertyKey),
    /// The property equals a runtime value no lane holds.
    Equality(&'a catalog::ScopedPropertyKey, PropertyValue),
    /// The property is in a runtime domain with a member no lane holds.
    Membership(&'a catalog::ScopedPropertyKey, &'a ir::RuntimeEqualitySet),
}

impl SecondaryIds {
    fn into_bitmap(self, budget: Option<&query_resources::Budget>) -> Result<bitmap::Bitmap> {
        match self {
            Self::Unordered(ids) => Ok(ids),
            Self::Ordered(ids) => {
                bitmap::Bitmap::retain_legacy(RoaringTreemap::from_iter(ids), budget)
            }
        }
    }

    fn into_vec(self, limit: Option<properties::PositiveUsize>) -> Vec<u64> {
        let limit = limit.map_or(usize::MAX, properties::PositiveUsize::get);
        match self {
            Self::Unordered(ids) => ids.into_iter().take(limit).collect(),
            Self::Ordered(ids) => ids.into_iter().take(limit).collect(),
        }
    }
}

impl<'db> ExecutionContext<'db> {
    /// Read `children` concurrently and yield their results in plan order.
    ///
    /// At most `width = min(children, reads)` children are read at once, and
    /// each child gets `reads / width` (at least 1) of the budget for its own
    /// children. A nested set therefore never keeps more than `reads` leaf
    /// reads in flight at any depth. Every child beyond the first also needs
    /// one of the request's [`SharedIndexReads`], taken once when the stream
    /// is created, so a busy request narrows `width`, down to one child at a
    /// time. Results, and so the first error, arrive in plan order. Later
    /// children may already be in flight, and they are dropped when an
    /// earlier child fails.
    pub(in crate::execution::interpreter) fn read_children<'a, C: ?Sized + 'a, T: 'a, F>(
        &'a self,
        children: Vec<&'a C>,
        reads: NonZeroUsize,
        read: impl Fn(&'a C, NonZeroUsize) -> F + 'a,
    ) -> impl Stream<Item = Result<T>> + 'a
    where
        F: core::future::Future<Output = Result<T>> + Send + 'a,
    {
        // `buffered(0)` would never poll a child, so an empty list keeps width 1.
        let extra = self
            .shared_index_reads
            .take(children.len().clamp(1, reads.get()) - 1);
        let width = 1 + extra.taken;
        let budget = NonZeroUsize::new(reads.get() / width).unwrap_or(NonZeroUsize::MIN);
        stream::iter(children)
            .map(move |child| {
                // The closure owns the extra reads, so they return to the
                // request when the stream is dropped.
                let _extra = &extra;
                let child = read(child, budget);
                // Tests count the child from its creation until it finishes.
                #[cfg(test)]
                let child = {
                    let in_flight = InFlightChild::start(&self.db.inner);
                    async move {
                        let _in_flight = in_flight;
                        child.await
                    }
                    .boxed()
                };
                child
            })
            .buffered(width)
    }

    /// The [`LabelVerifiedLeaf`] of a runtime equality on `key`, or `None`
    /// when its parameter binds an indexed or non-reflexive value, or is not
    /// bound (its own read then reports the error).
    pub(in crate::execution::interpreter) fn label_verified_equality<'a>(
        &self,
        key: &'a catalog::ScopedPropertyKey,
        param: &ir::NonEmptyString,
    ) -> Option<LabelVerifiedLeaf<'a>> {
        let value = self.param_value(param).ok()?;
        match equality_index_value::project_equality_value(&value) {
            equality_index_value::EqualityValueProjection::Indexed(_)
            | equality_index_value::EqualityValueProjection::NonReflexive => None,
            equality_index_value::EqualityValueProjection::AuthoritativeNull
            | equality_index_value::EqualityValueProjection::Unsupported(_)
            | equality_index_value::EqualityValueProjection::Oversized { .. } => {
                Some(LabelVerifiedLeaf::Equality(key, value))
            }
        }
    }

    /// The [`LabelVerifiedLeaf`] of a runtime domain on `key`, or `None` when
    /// every member is indexed or the parameter is not bound.
    pub(in crate::execution::interpreter) fn label_verified_membership<'a>(
        &self,
        key: &'a catalog::ScopedPropertyKey,
        values: &'a ir::RuntimeEqualitySet,
    ) -> Option<LabelVerifiedLeaf<'a>> {
        matches!(
            self.runtime_equality_domain(values).ok()?,
            super::membership::RuntimeEqualityDomain::WithUnindexed { .. }
        )
        .then_some(LabelVerifiedLeaf::Membership(key, values))
    }

    /// `ids` (every row when `None`) narrowed by each label-verified leaf in
    /// turn: each leaf verifies only the rows still kept, and an empty set
    /// ends the read.
    ///
    /// Every leaf's rows are a subset of the `within` it is given, so the
    /// result is the intersection of `ids` and every leaf.
    pub(in crate::execution::interpreter) async fn label_verified_intersection(
        &self,
        kind: crate::index_lifecycle::IndexElementKind,
        leaves: Vec<LabelVerifiedLeaf<'_>>,
        mut ids: Option<bitmap::Bitmap>,
        reads: NonZeroUsize,
    ) -> Result<bitmap::Bitmap> {
        for leaf in leaves {
            if ids.as_deref().is_some_and(RoaringTreemap::is_empty) {
                break;
            }
            let within = ids.as_deref();
            ids = Some(match leaf {
                LabelVerifiedLeaf::Null(key) => self.null_equality_rows(kind, key, within).await?,
                LabelVerifiedLeaf::Equality(key, value) => {
                    self.unindexed_label_rows(
                        kind,
                        key,
                        |stored| stored.unwrap_or(&PropertyValue::Null).eq_value(&value),
                        within,
                    )
                    .await?
                }
                LabelVerifiedLeaf::Membership(key, values) => {
                    self.dynamic_membership_ids(kind, key, values, reads, within)
                        .await?
                }
            });
        }
        ids.map_or_else(|| bitmap::Bitmap::empty(self.row_memory.as_ref()), Ok)
    }

    fn node_label_verified_leaf<'a>(
        &self,
        set: &'a exec::ExecNodeSecondarySetPlan,
    ) -> Option<LabelVerifiedLeaf<'a>> {
        match set {
            exec::ExecNodeSecondarySetPlan::AuthoritativeScan(
                exec::ExecNodeAuthoritativeScanPredicate::NullEquality { key },
            ) => Some(LabelVerifiedLeaf::Null(key)),
            exec::ExecNodeSecondarySetPlan::DynamicEquality { key, param, .. } => {
                self.label_verified_equality(key, param)
            }
            exec::ExecNodeSecondarySetPlan::DynamicMembership { key, values, .. } => {
                self.label_verified_membership(key, values)
            }
            exec::ExecNodeSecondarySetPlan::Empty
            | exec::ExecNodeSecondarySetPlan::Bitmap(_)
            | exec::ExecNodeSecondarySetPlan::UniqueUnion { .. }
            | exec::ExecNodeSecondarySetPlan::Unique { .. }
            | exec::ExecNodeSecondarySetPlan::AuthoritativeScan(
                exec::ExecNodeAuthoritativeScanPredicate::Predicate(_),
            )
            | exec::ExecNodeSecondarySetPlan::Range(_)
            | exec::ExecNodeSecondarySetPlan::Intersect { .. }
            | exec::ExecNodeSecondarySetPlan::Union { .. }
            | exec::ExecNodeSecondarySetPlan::OrderedIntersect { .. } => None,
        }
    }

    fn edge_label_verified_leaf<'a>(
        &self,
        set: &'a exec::ExecEdgeSecondarySetPlan,
    ) -> Option<LabelVerifiedLeaf<'a>> {
        match set {
            exec::ExecEdgeSecondarySetPlan::AuthoritativeScan(
                exec::ExecEdgeAuthoritativeScanPredicate::NullEquality { key },
            ) => Some(LabelVerifiedLeaf::Null(key)),
            exec::ExecEdgeSecondarySetPlan::DynamicEquality { key, param, .. } => {
                self.label_verified_equality(key, param)
            }
            exec::ExecEdgeSecondarySetPlan::DynamicMembership { key, values, .. } => {
                self.label_verified_membership(key, values)
            }
            exec::ExecEdgeSecondarySetPlan::Empty
            | exec::ExecEdgeSecondarySetPlan::Bitmap(_)
            | exec::ExecEdgeSecondarySetPlan::UniqueUnion { .. }
            | exec::ExecEdgeSecondarySetPlan::Unique { .. }
            | exec::ExecEdgeSecondarySetPlan::AuthoritativeScan(
                exec::ExecEdgeAuthoritativeScanPredicate::Predicate(_),
            )
            | exec::ExecEdgeSecondarySetPlan::Range(_)
            | exec::ExecEdgeSecondarySetPlan::Intersect { .. }
            | exec::ExecEdgeSecondarySetPlan::Union { .. }
            | exec::ExecEdgeSecondarySetPlan::OrderedIntersect { .. } => None,
        }
    }

    /// Resolve the filters of an ordered node intersection for its range
    /// `driver`, `limited` when a limit bounds the driver.
    ///
    /// A range filter read [per driver row or raced] becomes a residual check
    /// made on the record read that verifies each driver entry, so it costs
    /// no record read of its own; a raced one also has its index read in step
    /// with the driver's, so an unlimited scan reads the records of the
    /// smaller of the two.
    ///
    /// A runtime equality whose value no index holds, such as a null, becomes
    /// a residual check too, never raced: read as a set, it would read every
    /// row of the label outside the index, however few rows the driver keeps.
    /// Checked on each driver row's record instead, it reads the records of
    /// every driver row the other filters keep, until a limit stops the scan.
    /// A value the index cannot encode matches no row while the index is
    /// Active, so it makes the intersection empty without reading it.
    ///
    /// The other filters are read concurrently, in plan order, and
    /// intersected into the one bitmap the driver checks.
    /// Intersecting before the driver runs keeps one bitmap no larger than
    /// the smallest filter alive for the scan, one probe per driver entry,
    /// and lets disjoint non-empty filters skip the range scan entirely.
    ///
    /// [per driver row or raced]: exec::ExecNodeSecondaryRangePlan::read_as_filter
    pub(in crate::execution::interpreter) async fn node_ordered_filters<'f>(
        &self,
        driver: &exec::ExecNodeSecondaryRangePlan,
        filters: &'f [exec::ExecNodeSecondarySetPlan],
        limited: bool,
        reads: NonZeroUsize,
    ) -> Result<OrderedFilters> {
        let residual = |filter: &'f exec::ExecNodeSecondarySetPlan| {
            let exec::ExecNodeSecondarySetPlan::Range(range) = filter else {
                return None;
            };
            match range.read_as_filter(driver, limited) {
                exec::RangeFilterRead::Set => None,
                read @ (exec::RangeFilterRead::PerDriverRow | exec::RangeFilterRead::Raced) => {
                    Some((&range.key, &range.range, read))
                }
            }
        };
        // Each runtime equality's value is read and projected once. An
        // unbound one stays a set, whose read reports it.
        let equalities = filters
            .iter()
            .map(|filter| {
                let exec::ExecNodeSecondarySetPlan::DynamicEquality { key, param, .. } = filter
                else {
                    return None;
                };
                debug_assert_eq!(
                    key.label, driver.key.label,
                    "an ordered intersection's filters share its driver's label"
                );
                let equality = crate::index_lifecycle::secondary::ResidualEquality::new(
                    key.property.as_ref(),
                    self.param_value(param).ok()?,
                )?;
                Some((key, equality))
            })
            .collect::<Vec<_>>();
        let sets = filters
            .iter()
            .zip(&equalities)
            .filter(|&(filter, equality)| residual(filter).is_none() && equality.is_none())
            .map(|(filter, _)| filter)
            .collect::<Vec<_>>();
        self.ordered_filters(
            crate::index_lifecycle::IndexElementKind::Node,
            filters.iter().filter_map(residual),
            equalities.into_iter().flatten(),
            (!sets.is_empty()).then(|| {
                intersection(
                    self.read_children(sets, reads, |filter, reads| {
                        self.node_secondary_ids(filter, None, reads)
                    })
                    .and_then(|ids| future::ready(ids.into_bitmap(self.row_memory.as_ref()))),
                    self.row_memory.as_ref(),
                )
            }),
        )
        .await
    }

    /// The edge counterpart of [`Self::node_ordered_filters`].
    pub(in crate::execution::interpreter) async fn edge_ordered_filters<'f>(
        &self,
        driver: &exec::ExecEdgeSecondaryRangePlan,
        filters: &'f [exec::ExecEdgeSecondarySetPlan],
        limited: bool,
        reads: NonZeroUsize,
    ) -> Result<OrderedFilters> {
        let residual = |filter: &'f exec::ExecEdgeSecondarySetPlan| {
            let exec::ExecEdgeSecondarySetPlan::Range(range) = filter else {
                return None;
            };
            match range.read_as_filter(driver, limited) {
                exec::RangeFilterRead::Set => None,
                read @ (exec::RangeFilterRead::PerDriverRow | exec::RangeFilterRead::Raced) => {
                    Some((&range.key, &range.range, read))
                }
            }
        };
        // Each runtime equality's value is read and projected once. An
        // unbound one stays a set, whose read reports it.
        let equalities = filters
            .iter()
            .map(|filter| {
                let exec::ExecEdgeSecondarySetPlan::DynamicEquality { key, param, .. } = filter
                else {
                    return None;
                };
                debug_assert_eq!(
                    key.label, driver.key.label,
                    "an ordered intersection's filters share its driver's label"
                );
                let equality = crate::index_lifecycle::secondary::ResidualEquality::new(
                    key.property.as_ref(),
                    self.param_value(param).ok()?,
                )?;
                Some((key, equality))
            })
            .collect::<Vec<_>>();
        let sets = filters
            .iter()
            .zip(&equalities)
            .filter(|&(filter, equality)| residual(filter).is_none() && equality.is_none())
            .map(|(filter, _)| filter)
            .collect::<Vec<_>>();
        self.ordered_filters(
            crate::index_lifecycle::IndexElementKind::Edge,
            filters.iter().filter_map(residual),
            equalities.into_iter().flatten(),
            (!sets.is_empty()).then(|| {
                intersection(
                    self.read_children(sets, reads, |filter, reads| {
                        self.edge_secondary_ids(filter, None, reads)
                    })
                    .and_then(|ids| future::ready(ids.into_bitmap(self.row_memory.as_ref()))),
                    self.row_memory.as_ref(),
                )
            }),
        )
        .await
    }

    /// Resolves the membership bitmap, so its errors surface as before, then
    /// builds the residual checks: each range, raced when it is read so, then
    /// each equality whose value no index holds. A residual range no row can
    /// satisfy, or an equality whose value the Active index rejects on write,
    /// makes the whole intersection empty.
    async fn ordered_filters<'k>(
        &self,
        element_kind: crate::index_lifecycle::IndexElementKind,
        residual: impl Iterator<
            Item = (
                &'k catalog::ScopedPropertyDirectionKey,
                &'k ir::IndexRange,
                exec::RangeFilterRead,
            ),
        >,
        equality: impl Iterator<
            Item = (
                &'k catalog::ScopedPropertyKey,
                crate::index_lifecycle::secondary::ResidualEquality,
            ),
        >,
        membership: Option<impl core::future::Future<Output = Result<bitmap::Bitmap>>>,
    ) -> Result<OrderedFilters> {
        let membership = match membership {
            Some(membership) => vec![membership.await?],
            None => Vec::new(),
        };
        let residual = residual
            .map(|(key, range, read)| {
                let Some(range) = self.residual_range(key, range)? else {
                    return Ok(None);
                };
                Ok(Some(OrderedResidual::Range {
                    range: Box::new(range),
                    raced: (read == exec::RangeFilterRead::Raced)
                        .then(|| {
                            super::range::secondary_range_identity(
                                element_kind,
                                key.label.as_ref(),
                                key.property.as_ref(),
                            )
                        })
                        .transpose()?,
                }))
            })
            .collect::<Result<Option<Vec<_>>>>()?;
        let equality = equality.collect::<Vec<_>>();
        // A residual range no row satisfies already empties the intersection.
        let mut rejected = residual.is_none();
        for (key, equality) in &equality {
            // A loop, as each check may await its index record; once the
            // intersection is empty, the rest are not checked.
            rejected = rejected
                || (equality.rejected_by_index()
                    && self.equality_index_is_active(element_kind, key).await?);
        }
        let Some(residual) = residual.filter(|_| !rejected) else {
            return Ok(OrderedFilters {
                membership: vec![bitmap::Bitmap::empty(self.row_memory.as_ref())?],
                residual: Vec::new(),
            });
        };
        Ok(OrderedFilters {
            membership,
            residual: residual
                .into_iter()
                .chain(
                    equality
                        .into_iter()
                        .map(|(_, equality)| OrderedResidual::Equality(equality)),
                )
                .collect(),
        })
    }

    pub(in crate::execution::interpreter) async fn node_secondary_set_ids(
        &self,
        set: &exec::ExecNodeSecondarySetPlan,
        limit: Option<properties::PositiveUsize>,
    ) -> Result<Vec<u64>> {
        self.node_secondary_ids(set, limit, PARALLEL_INDEX_READS)
            .await
            .map(|ids| ids.into_vec(limit))
    }

    /// Resolve a node secondary set to an unordered ID bitmap for native
    /// operators, which run without a row budget.
    pub(in crate::execution::interpreter) async fn node_secondary_set_bitmap(
        &self,
        set: &exec::ExecNodeSecondarySetPlan,
    ) -> Result<RoaringTreemap> {
        self.node_secondary_bitmap(set)
            .await
            .map(bitmap::Bitmap::into_unbudgeted)
    }

    /// Whether `set` resolves from index reads alone in this request.
    ///
    /// Literal null equality, and runtime parameters or domains that bind null
    /// or values without an exact index encoding, verify the label rows
    /// outside the equality lane record by record, so they return `false`. A
    /// runtime domain of indexed values is index-served at any size.
    /// Range scans verify every in-range record of the label with its own
    /// authoritative read, and runtime bounds may have no range encoding at
    /// all, so any set with a range scan returns `false` as well.
    ///
    /// An unbound runtime parameter also returns `false`: the per-row filter
    /// reads a parameter only for rows that reach it, so the request must fail
    /// only when such a row exists, not when the set is resolved up front.
    pub(in crate::execution::interpreter) fn node_secondary_set_is_index_served(
        &self,
        set: &exec::ExecNodeSecondarySetPlan,
    ) -> Result<bool> {
        match set {
            exec::ExecNodeSecondarySetPlan::Empty
            | exec::ExecNodeSecondarySetPlan::Bitmap(_)
            | exec::ExecNodeSecondarySetPlan::UniqueUnion { .. }
            | exec::ExecNodeSecondarySetPlan::Unique { .. } => Ok(true),
            exec::ExecNodeSecondarySetPlan::AuthoritativeScan(_)
            | exec::ExecNodeSecondarySetPlan::Range(_)
            | exec::ExecNodeSecondarySetPlan::OrderedIntersect { .. } => Ok(false),
            exec::ExecNodeSecondarySetPlan::DynamicEquality { param, .. } => {
                let Ok(value) = self.param_value(param) else {
                    return Ok(false);
                };
                Ok(matches!(
                    equality_index_value::project_equality_value(&value),
                    equality_index_value::EqualityValueProjection::Indexed(_)
                        | equality_index_value::EqualityValueProjection::NonReflexive
                ))
            }
            exec::ExecNodeSecondarySetPlan::DynamicMembership { values, .. } => {
                let Ok(domain) = self.runtime_equality_domain(values) else {
                    return Ok(false);
                };
                Ok(matches!(
                    domain,
                    super::membership::RuntimeEqualityDomain::Indexed(_)
                ))
            }
            exec::ExecNodeSecondarySetPlan::Intersect { driver, rest }
            | exec::ExecNodeSecondarySetPlan::Union { driver, rest } => {
                core::iter::once(driver.as_ref())
                    .chain(rest.iter())
                    .try_fold(true, |served, child| {
                        Ok(served && self.node_secondary_set_is_index_served(child)?)
                    })
            }
        }
    }

    pub(in crate::execution::interpreter) async fn edge_secondary_set_ids(
        &self,
        set: &exec::ExecEdgeSecondarySetPlan,
        limit: Option<properties::PositiveUsize>,
    ) -> Result<Vec<u64>> {
        self.edge_secondary_ids(set, limit, PARALLEL_INDEX_READS)
            .await
            .map(|ids| ids.into_vec(limit))
    }

    pub(in crate::execution::interpreter) async fn node_secondary_bitmap(
        &self,
        set: &exec::ExecNodeSecondarySetPlan,
    ) -> Result<bitmap::Bitmap> {
        self.node_secondary_ids(set, None, PARALLEL_INDEX_READS)
            .await?
            .into_bitmap(self.row_memory.as_ref())
    }

    /// Resolve an edge secondary set to one ID bitmap.
    pub(in crate::execution::interpreter) async fn edge_secondary_bitmap(
        &self,
        set: &exec::ExecEdgeSecondarySetPlan,
    ) -> Result<bitmap::Bitmap> {
        self.edge_secondary_ids(set, None, PARALLEL_INDEX_READS)
            .await?
            .into_bitmap(self.row_memory.as_ref())
    }

    fn node_secondary_ids<'a>(
        &'a self,
        set: &'a exec::ExecNodeSecondarySetPlan,
        range_limit: Option<properties::PositiveUsize>,
        reads: NonZeroUsize,
    ) -> BoxFuture<'a, Result<SecondaryIds>> {
        async move {
            self.check_execution_deadline()?;
            match set {
                exec::ExecNodeSecondarySetPlan::Empty => Ok(SecondaryIds::Unordered(
                    bitmap::Bitmap::empty(self.row_memory.as_ref())?,
                )),
                exec::ExecNodeSecondarySetPlan::Bitmap(bitmap) => self
                    .node_bitmap(bitmap, reads)
                    .await
                    .map(SecondaryIds::Unordered),
                exec::ExecNodeSecondarySetPlan::UniqueUnion { index, key, values } => {
                    super::super::count::validate_node_equality_index(
                        &index.metadata().index_id,
                        key,
                    )?;
                    let values = super::super::count::literal::Batch::new(
                        values.as_ref(),
                        self.row_memory.as_ref(),
                    )?;
                    let ids = self
                        .lookup_managed_equality_batch(
                            crate::index_lifecycle::IndexElementKind::Node,
                            key,
                            &values,
                            true,
                        )
                        .await?;
                    self.check_execution_deadline()?;
                    Ok(SecondaryIds::Unordered(ids))
                }
                exec::ExecNodeSecondarySetPlan::Unique {
                    lookup,
                    verification,
                } => {
                    let read = self.verified_node_unique_owner(lookup, verification);
                    Ok(SecondaryIds::Unordered(match read.await? {
                        Some(id) => bitmap::Bitmap::singleton(id, self.row_memory.as_ref())?,
                        None => bitmap::Bitmap::empty(self.row_memory.as_ref())?,
                    }))
                }
                exec::ExecNodeSecondarySetPlan::AuthoritativeScan(
                    exec::ExecNodeAuthoritativeScanPredicate::NullEquality { key },
                ) => self
                    .null_equality_rows(crate::index_lifecycle::IndexElementKind::Node, key, None)
                    .await
                    .map(SecondaryIds::Unordered),
                exec::ExecNodeSecondarySetPlan::AuthoritativeScan(
                    exec::ExecNodeAuthoritativeScanPredicate::Predicate(predicate),
                ) => {
                    let read = self.scan_element_ids(exec::ElementKeyspace::NodeProperty, None);
                    let ids = read.await?;
                    let mut matches = bitmap::Builder::new(self.row_memory.as_ref())?;
                    for id in ids {
                        let row =
                            super::super::ExecutionRow::current(super::super::ElementRef::Node(id));
                        if self.eval_predicate_plan(&row, predicate).await? {
                            matches.insert(id)?;
                        }
                    }
                    Ok(SecondaryIds::Unordered(matches.finish()))
                }
                exec::ExecNodeSecondarySetPlan::DynamicEquality { index, key, param } => {
                    super::super::count::validate_node_equality_index(&index.index_id, key)?;
                    let value =
                        self.index_value(&helix_planner::ir::IndexValue::Param(param.clone()))?;
                    self.lookup_managed_equality_union(
                        crate::index_lifecycle::IndexElementKind::Node,
                        key,
                        core::slice::from_ref(&value),
                    )
                    .await
                    .map(SecondaryIds::Unordered)
                }
                exec::ExecNodeSecondarySetPlan::DynamicMembership { index, key, values } => {
                    super::super::count::validate_node_equality_index(&index.index_id, key)?;
                    self.dynamic_membership_ids(
                        crate::index_lifecycle::IndexElementKind::Node,
                        key,
                        values,
                        reads,
                        None,
                    )
                    .await
                    .map(SecondaryIds::Unordered)
                }
                exec::ExecNodeSecondarySetPlan::Range(range) => self
                    .range_index_ids(
                        crate::index_lifecycle::IndexElementKind::Node,
                        &range.key,
                        &range.range,
                        range.iteration,
                        &[],
                        &[],
                        range_limit,
                    )
                    .await
                    .map(SecondaryIds::Ordered),
                exec::ExecNodeSecondarySetPlan::Intersect { driver, rest } => {
                    // Leaves that verify label records read only the rows the
                    // other children keep, so those children are read first.
                    let (late, others): (Vec<_>, Vec<_>) = core::iter::once(driver.as_ref())
                        .chain(rest.iter())
                        .map(|child| (self.node_label_verified_leaf(child), child))
                        .partition(|(leaf, _)| leaf.is_some());
                    let ids = match others.is_empty() {
                        true => None,
                        false => Some(
                            intersection(
                                self.read_children(
                                    others.into_iter().map(|(_, child)| child).collect(),
                                    reads,
                                    |child, reads| self.node_secondary_ids(child, None, reads),
                                )
                                .and_then(|ids| {
                                    future::ready(ids.into_bitmap(self.row_memory.as_ref()))
                                }),
                                self.row_memory.as_ref(),
                            )
                            .await?,
                        ),
                    };
                    self.label_verified_intersection(
                        crate::index_lifecycle::IndexElementKind::Node,
                        late.into_iter().filter_map(|(leaf, _)| leaf).collect(),
                        ids,
                        reads,
                    )
                    .await
                    .map(SecondaryIds::Unordered)
                }
                exec::ExecNodeSecondarySetPlan::Union { driver, rest } => union(
                    self.read_children(
                        core::iter::once(driver.as_ref())
                            .chain(rest.iter())
                            .collect(),
                        reads,
                        |child, reads| self.node_secondary_ids(child, None, reads),
                    )
                    .and_then(|ids| future::ready(ids.into_bitmap(self.row_memory.as_ref()))),
                    self.row_memory.as_ref(),
                )
                .await
                .map(SecondaryIds::Unordered),
                exec::ExecNodeSecondarySetPlan::OrderedIntersect { driver, filters } => {
                    let filters = self
                        .node_ordered_filters(driver, filters, range_limit.is_some(), reads)
                        .await?;
                    self.range_index_ids(
                        crate::index_lifecycle::IndexElementKind::Node,
                        &driver.key,
                        &driver.range,
                        driver.iteration,
                        &filters
                            .membership
                            .iter()
                            .map(|bitmap| &**bitmap)
                            .collect::<Vec<_>>(),
                        &filters.residual,
                        range_limit,
                    )
                    .await
                    .map(SecondaryIds::Ordered)
                }
            }
        }
        .boxed()
    }

    fn edge_secondary_ids<'a>(
        &'a self,
        set: &'a exec::ExecEdgeSecondarySetPlan,
        range_limit: Option<properties::PositiveUsize>,
        reads: NonZeroUsize,
    ) -> BoxFuture<'a, Result<SecondaryIds>> {
        async move {
            self.check_execution_deadline()?;
            match set {
                exec::ExecEdgeSecondarySetPlan::Empty => Ok(SecondaryIds::Unordered(
                    bitmap::Bitmap::empty(self.row_memory.as_ref())?,
                )),
                exec::ExecEdgeSecondarySetPlan::Bitmap(bitmap) => self
                    .edge_bitmap(bitmap, reads)
                    .await
                    .map(SecondaryIds::Unordered),
                exec::ExecEdgeSecondarySetPlan::UniqueUnion { index, key, values } => {
                    super::super::count::validate_edge_equality_index(
                        &index.metadata().index_id,
                        key,
                    )?;
                    let values = super::super::count::literal::Batch::new(
                        values.as_ref(),
                        self.row_memory.as_ref(),
                    )?;
                    let ids = self
                        .lookup_managed_equality_batch(
                            crate::index_lifecycle::IndexElementKind::Edge,
                            key,
                            &values,
                            true,
                        )
                        .await?;
                    self.check_execution_deadline()?;
                    Ok(SecondaryIds::Unordered(ids))
                }
                exec::ExecEdgeSecondarySetPlan::Unique {
                    lookup,
                    verification,
                } => {
                    let read = self.verified_edge_unique_owner(lookup, verification);
                    Ok(SecondaryIds::Unordered(match read.await? {
                        Some(id) => bitmap::Bitmap::singleton(id, self.row_memory.as_ref())?,
                        None => bitmap::Bitmap::empty(self.row_memory.as_ref())?,
                    }))
                }
                exec::ExecEdgeSecondarySetPlan::AuthoritativeScan(
                    exec::ExecEdgeAuthoritativeScanPredicate::NullEquality { key },
                ) => self
                    .null_equality_rows(crate::index_lifecycle::IndexElementKind::Edge, key, None)
                    .await
                    .map(SecondaryIds::Unordered),
                exec::ExecEdgeSecondarySetPlan::AuthoritativeScan(
                    exec::ExecEdgeAuthoritativeScanPredicate::Predicate(predicate),
                ) => {
                    let read = self.scan_element_ids(exec::ElementKeyspace::EdgeEndpoints, None);
                    let ids = read.await?;
                    let mut matches = bitmap::Builder::new(self.row_memory.as_ref())?;
                    for id in ids {
                        let row =
                            super::super::ExecutionRow::current(super::super::ElementRef::Edge(id));
                        if self.eval_predicate_plan(&row, predicate).await? {
                            matches.insert(id)?;
                        }
                    }
                    Ok(SecondaryIds::Unordered(matches.finish()))
                }
                exec::ExecEdgeSecondarySetPlan::DynamicEquality { index, key, param } => {
                    super::super::count::validate_edge_equality_index(&index.index_id, key)?;
                    let value =
                        self.index_value(&helix_planner::ir::IndexValue::Param(param.clone()))?;
                    self.lookup_managed_equality_union(
                        crate::index_lifecycle::IndexElementKind::Edge,
                        key,
                        core::slice::from_ref(&value),
                    )
                    .await
                    .map(SecondaryIds::Unordered)
                }
                exec::ExecEdgeSecondarySetPlan::DynamicMembership { index, key, values } => {
                    super::super::count::validate_edge_equality_index(&index.index_id, key)?;
                    self.dynamic_membership_ids(
                        crate::index_lifecycle::IndexElementKind::Edge,
                        key,
                        values,
                        reads,
                        None,
                    )
                    .await
                    .map(SecondaryIds::Unordered)
                }
                exec::ExecEdgeSecondarySetPlan::Range(range) => self
                    .range_index_ids(
                        crate::index_lifecycle::IndexElementKind::Edge,
                        &range.key,
                        &range.range,
                        range.iteration,
                        &[],
                        &[],
                        range_limit,
                    )
                    .await
                    .map(SecondaryIds::Ordered),
                exec::ExecEdgeSecondarySetPlan::Intersect { driver, rest } => {
                    // Leaves that verify label records read only the rows the
                    // other children keep, so those children are read first.
                    let (late, others): (Vec<_>, Vec<_>) = core::iter::once(driver.as_ref())
                        .chain(rest.iter())
                        .map(|child| (self.edge_label_verified_leaf(child), child))
                        .partition(|(leaf, _)| leaf.is_some());
                    let ids = match others.is_empty() {
                        true => None,
                        false => Some(
                            intersection(
                                self.read_children(
                                    others.into_iter().map(|(_, child)| child).collect(),
                                    reads,
                                    |child, reads| self.edge_secondary_ids(child, None, reads),
                                )
                                .and_then(|ids| {
                                    future::ready(ids.into_bitmap(self.row_memory.as_ref()))
                                }),
                                self.row_memory.as_ref(),
                            )
                            .await?,
                        ),
                    };
                    self.label_verified_intersection(
                        crate::index_lifecycle::IndexElementKind::Edge,
                        late.into_iter().filter_map(|(leaf, _)| leaf).collect(),
                        ids,
                        reads,
                    )
                    .await
                    .map(SecondaryIds::Unordered)
                }
                exec::ExecEdgeSecondarySetPlan::Union { driver, rest } => union(
                    self.read_children(
                        core::iter::once(driver.as_ref())
                            .chain(rest.iter())
                            .collect(),
                        reads,
                        |child, reads| self.edge_secondary_ids(child, None, reads),
                    )
                    .and_then(|ids| future::ready(ids.into_bitmap(self.row_memory.as_ref()))),
                    self.row_memory.as_ref(),
                )
                .await
                .map(SecondaryIds::Unordered),
                exec::ExecEdgeSecondarySetPlan::OrderedIntersect { driver, filters } => {
                    let filters = self
                        .edge_ordered_filters(driver, filters, range_limit.is_some(), reads)
                        .await?;
                    self.range_index_ids(
                        crate::index_lifecycle::IndexElementKind::Edge,
                        &driver.key,
                        &driver.range,
                        driver.iteration,
                        &filters
                            .membership
                            .iter()
                            .map(|bitmap| &**bitmap)
                            .collect::<Vec<_>>(),
                        &filters.residual,
                        range_limit,
                    )
                    .await
                    .map(SecondaryIds::Ordered)
                }
            }
        }
        .boxed()
    }
}
