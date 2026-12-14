//! Bounded tally of the planner insights of recently executed queries.
//!
//! Each recorded execution adds the missing-index and unbounded-scan insights
//! of its selected plan ([`PlannerInsight`]). An unbounded scan that a missing
//! index of the same plan would bound (same element and label, with the
//! index's property among the scan's predicate properties) is counted under
//! that missing index only, so creating the index answers both. Deep
//! traversals describe query shape rather than an access path and are not
//! tallied.
//!
//! The tally holds at most [`MAX_TALLIED_INSIGHTS`] distinct insights. It
//! forgets an insight [`INSIGHT_WINDOW`] after it was last seen, and a new
//! insight arriving while it is full evicts the least recently seen one.
//! Insights carry label and property names only, never values, and the
//! names any client sends are bounded without changing them: an insight
//! naming a label or property longer than [`MAX_TALLIED_NAME_BYTES`] is
//! counted in [`InsightSnapshot::untallied_insights`] rather than tallied,
//! so every tallied name is exact, and a scan keeps its first
//! [`MAX_TALLIED_PROPERTIES`] predicate properties. Recording takes one
//! short lock, and only for executions with tallied insights.
//!
//! # Examples
//!
//! ```
//! use db::query_service::insight_tally::{InsightTally, TalliedInsight};
//! use helix_planner::catalog::{ElementKind, IndexCatalogSnapshot, ScopedPropertyKey};
//! use helix_planner::diagnostics::{
//!     MissingIndexInsight, PlannerDiagnostics, PlannerInsight, SecondaryIndexKind,
//! };
//! use helix_planner::ir::NonEmptyString;
//!
//! let name = |value: &str| NonEmptyString::new(value).unwrap();
//! let diagnostics = PlannerDiagnostics {
//!     insights: vec![PlannerInsight::MissingIndex(MissingIndexInsight {
//!         element: ElementKind::Node,
//!         label: name("User"),
//!         property: name("email"),
//!         index_kind: SecondaryIndexKind::Equality,
//!         occurrences: 1,
//!     })],
//!     ..PlannerDiagnostics::default()
//! };
//! let tally = InsightTally::default();
//! tally.record(&diagnostics);
//! tally.record(&diagnostics);
//!
//! let snapshot = tally.snapshot(&IndexCatalogSnapshot::default());
//! assert_eq!(snapshot.analyzed_queries, 2);
//! assert_eq!(snapshot.insights[0].queries, 2);
//! assert!(matches!(
//!     &snapshot.insights[0].insight,
//!     TalliedInsight::MissingIndex { property, .. } if property.as_ref() == "email"
//! ));
//!
//! // Once the recommended index is active, the insight is answered.
//! let indexed = IndexCatalogSnapshot::default()
//!     .with_node_eq(ScopedPropertyKey::try_new("User", "email").unwrap());
//! assert!(tally.snapshot(&indexed).insights.is_empty());
//! ```

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use helix_ast::index::RangeIndexDirection;
use helix_planner::catalog::{
    ElementKind, IndexCatalogSnapshot, ScopedPropertyDirectionKey, ScopedPropertyKey,
};
use helix_planner::diagnostics::{
    PlannerDiagnostics, PlannerInsight, PredicatePropertySet, SecondaryIndexKind,
    UnboundedScanInsight,
};
use helix_planner::ir::NonEmptyString;

/// Most distinct insights the tally holds at once.
pub const MAX_TALLIED_INSIGHTS: usize = 128;

/// How long after it was last seen the tally forgets an insight.
pub const INSIGHT_WINDOW: Duration = Duration::from_secs(24 * 60 * 60);

/// Longest label or property name the tally keeps, in bytes. An insight
/// with a longer name is counted, not tallied.
pub const MAX_TALLIED_NAME_BYTES: usize = 1024;

/// Most predicate properties a tallied unbounded scan keeps, in name order.
pub const MAX_TALLIED_PROPERTIES: usize = 8;

/// One distinct tallied insight.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum TalliedInsight {
    /// Queries filtered `label.property` without the secondary index the
    /// planner recommends for it.
    MissingIndex {
        /// Node or edge index family.
        element: ElementKind,
        /// Label the index is scoped to.
        label: NonEmptyString,
        /// Property the index covers.
        property: NonEmptyString,
        /// Equality or range index family.
        index_kind: SecondaryIndexKind,
    },
    /// Queries read every element of a label, or every element, and no
    /// missing index of theirs would bound the read.
    UnboundedScan {
        /// Node or edge scan.
        element: ElementKind,
        /// Scanned label, when the scan is label-scoped.
        label: Option<NonEmptyString>,
        /// Properties the scanned elements were filtered on.
        predicate_properties: PredicatePropertySet,
    },
}

impl TalliedInsight {
    /// Whether an active index in `catalog` answers this insight: the
    /// missing index exists, in either range direction for a range index.
    /// Unbounded scans have no index that answers them.
    pub fn is_answered_by(&self, catalog: &IndexCatalogSnapshot) -> bool {
        match self {
            Self::MissingIndex {
                element,
                label,
                property,
                index_kind,
            } => {
                let key = ScopedPropertyKey::new(label.clone(), property.clone());
                let ranged = |direction| {
                    ScopedPropertyDirectionKey::new(label.clone(), property.clone(), direction)
                };
                match (element, index_kind) {
                    (ElementKind::Node, SecondaryIndexKind::Equality) => {
                        catalog.node_eq.contains_key(&key)
                    }
                    (ElementKind::Edge, SecondaryIndexKind::Equality) => {
                        catalog.edge_eq.contains_key(&key)
                    }
                    (ElementKind::Node, SecondaryIndexKind::Range) => {
                        [RangeIndexDirection::Asc, RangeIndexDirection::Desc]
                            .into_iter()
                            .any(|direction| catalog.node_range.contains_key(&ranged(direction)))
                    }
                    (ElementKind::Edge, SecondaryIndexKind::Range) => {
                        [RangeIndexDirection::Asc, RangeIndexDirection::Desc]
                            .into_iter()
                            .any(|direction| catalog.edge_range.contains_key(&ranged(direction)))
                    }
                }
            }
            Self::UnboundedScan { .. } => false,
        }
    }
}

/// How often one tallied insight was raised.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InsightCount {
    /// The insight.
    pub insight: TalliedInsight,
    /// Executions that raised it since it last entered the tally.
    pub queries: u64,
    /// Time since an execution last raised it.
    pub last_seen_ago: Duration,
}

/// Point-in-time view of an [`InsightTally`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InsightSnapshot {
    /// Executions recorded, with or without insights.
    pub analyzed_queries: u64,
    /// Unanswered insights last seen within [`INSIGHT_WINDOW`], most queries
    /// first, then most recently seen.
    pub insights: Vec<InsightCount>,
    /// Distinct insights evicted because the tally was full.
    pub evicted_insights: u64,
    /// Insights not tallied because they named a label or property longer
    /// than [`MAX_TALLIED_NAME_BYTES`].
    pub untallied_insights: u64,
}

/// Bounded, recent tally of planner insights; see the [module docs](self).
#[derive(Debug, Default)]
pub struct InsightTally {
    analyzed_queries: AtomicU64,
    untallied_insights: AtomicU64,
    state: Mutex<TallyState>,
}

#[derive(Debug, Default)]
struct TallyState {
    seen: BTreeMap<TalliedInsight, Sightings>,
    evicted: u64,
}

#[derive(Debug, Clone, Copy)]
struct Sightings {
    queries: u64,
    last: Instant,
}

impl InsightTally {
    /// Adds one execution and the insights of its selected plan.
    ///
    /// Executions without tallied insights touch only an atomic counter.
    pub fn record(&self, diagnostics: &PlannerDiagnostics) {
        self.record_at(diagnostics, Instant::now());
    }

    fn record_at(&self, diagnostics: &PlannerDiagnostics, now: Instant) {
        self.analyzed_queries.fetch_add(1, Ordering::Relaxed);
        let fits = |name: &NonEmptyString| name.as_ref().len() <= MAX_TALLIED_NAME_BYTES;
        let mut untallied = 0_u64;
        let tallied = diagnostics
            .insights
            .iter()
            .filter_map(|insight| match insight {
                PlannerInsight::MissingIndex(missing)
                    if fits(&missing.label) && fits(&missing.property) =>
                {
                    Some(TalliedInsight::MissingIndex {
                        element: missing.element,
                        label: missing.label.clone(),
                        property: missing.property.clone(),
                        index_kind: missing.index_kind,
                    })
                }
                PlannerInsight::UnboundedScan(scan)
                    if !bounded_by_missing_index(scan, &diagnostics.insights) =>
                {
                    let properties = scan
                        .predicate_properties
                        .iter()
                        .take(MAX_TALLIED_PROPERTIES)
                        .collect::<Vec<_>>();
                    if !scan
                        .label
                        .iter()
                        .chain(properties.iter().copied())
                        .all(fits)
                    {
                        untallied += 1;
                        return None;
                    }
                    Some(TalliedInsight::UnboundedScan {
                        element: scan.element,
                        label: scan.label.clone(),
                        predicate_properties: PredicatePropertySet::new(
                            properties.into_iter().cloned(),
                        ),
                    })
                }
                PlannerInsight::MissingIndex(_) => {
                    untallied += 1;
                    None
                }
                PlannerInsight::UnboundedScan(_) | PlannerInsight::DeepTraversal(_) => None,
            })
            .collect::<Vec<_>>();
        if untallied > 0 {
            self.untallied_insights
                .fetch_add(untallied, Ordering::Relaxed);
        }
        if tallied.is_empty() {
            return;
        }
        let mut state = self
            .state
            .lock()
            .expect("insight tally lock is not poisoned");
        tallied
            .into_iter()
            .for_each(|insight| state.sighted(insight, now));
    }

    /// Returns the insights last seen within [`INSIGHT_WINDOW`] that no
    /// active index in `catalog` answers yet.
    pub fn snapshot(&self, catalog: &IndexCatalogSnapshot) -> InsightSnapshot {
        self.snapshot_at(catalog, Instant::now())
    }

    fn snapshot_at(&self, catalog: &IndexCatalogSnapshot, now: Instant) -> InsightSnapshot {
        // Copy under the lock; filter and sort after releasing it.
        let (seen, evicted_insights) = {
            let state = self
                .state
                .lock()
                .expect("insight tally lock is not poisoned");
            let seen = state
                .seen
                .iter()
                .map(|(insight, sightings)| (insight.clone(), *sightings))
                .collect::<Vec<_>>();
            (seen, state.evicted)
        };
        let mut insights = seen
            .into_iter()
            .map(|(insight, sightings)| InsightCount {
                insight,
                queries: sightings.queries,
                last_seen_ago: now.saturating_duration_since(sightings.last),
            })
            .filter(|count| count.last_seen_ago <= INSIGHT_WINDOW)
            .filter(|count| !count.insight.is_answered_by(catalog))
            .collect::<Vec<_>>();
        // Stable, so equal counts keep the tally's key order.
        insights.sort_by(|left, right| {
            right
                .queries
                .cmp(&left.queries)
                .then(left.last_seen_ago.cmp(&right.last_seen_ago))
        });
        InsightSnapshot {
            analyzed_queries: self.analyzed_queries.load(Ordering::Relaxed),
            insights,
            evicted_insights,
            untallied_insights: self.untallied_insights.load(Ordering::Relaxed),
        }
    }
}

impl TallyState {
    /// Counts one sighting, restarting an insight the window had expired and
    /// making room for a new one when full.
    fn sighted(&mut self, insight: TalliedInsight, now: Instant) {
        let expired =
            |sightings: &Sightings| now.saturating_duration_since(sightings.last) > INSIGHT_WINDOW;
        let Some(sightings) = self.seen.get_mut(&insight) else {
            if self.seen.len() >= MAX_TALLIED_INSIGHTS {
                self.seen.retain(|_, sightings| !expired(sightings));
            }
            if self.seen.len() >= MAX_TALLIED_INSIGHTS {
                let oldest = self
                    .seen
                    .iter()
                    .min_by_key(|(_, sightings)| sightings.last)
                    .map(|(insight, _)| insight.clone())
                    .expect("a full tally has an oldest insight");
                self.seen.remove(&oldest);
                self.evicted = self.evicted.saturating_add(1);
            }
            self.seen.insert(
                insight,
                Sightings {
                    queries: 1,
                    last: now,
                },
            );
            return;
        };
        *sightings = Sightings {
            queries: if expired(sightings) {
                1
            } else {
                sightings.queries.saturating_add(1)
            },
            last: now,
        };
    }
}

/// Whether a missing index of the same plan would bound `scan`.
fn bounded_by_missing_index(scan: &UnboundedScanInsight, insights: &[PlannerInsight]) -> bool {
    insights.iter().any(|insight| match insight {
        PlannerInsight::MissingIndex(missing) => {
            missing.element == scan.element
                && scan.label.as_ref() == Some(&missing.label)
                && scan
                    .predicate_properties
                    .iter()
                    .any(|property| *property == missing.property)
        }
        PlannerInsight::UnboundedScan(_) | PlannerInsight::DeepTraversal(_) => false,
    })
}

#[cfg(test)]
mod tests;
