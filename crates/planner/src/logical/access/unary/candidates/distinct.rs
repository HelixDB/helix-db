//! Access-distinct scheduler predicates.

use super::super::AccessDistinct;
use crate::logical;

/// Whether the source family can be duplicate-free, so access-distinct
/// exploration should run.
///
/// This only screens by family: point IDs, scans, equality and range lookups
/// and intersections can yield each element at most once, and the rule itself
/// decides on the exact source (a scan that filters as it reads keeps its
/// distinct). A hybrid search fuses its arms by ID, so it is screened in too.
/// Parameter, variable, single search and union sources are only screened in
/// when their hard bound is at most one row.
pub(in crate::logical::access::unary) fn distinct_has_noop_candidate(
    distinct: &AccessDistinct,
) -> bool {
    distinct
        .access()
        .hard_cardinality_upper_bound()
        .is_some_and(|upper| upper <= 1)
        || matches!(
            distinct.access().source_kind(),
            logical::AccessSourceKind::Empty
                | logical::AccessSourceKind::PointIds
                | logical::AccessSourceKind::Scan
                | logical::AccessSourceKind::Equality
                | logical::AccessSourceKind::Range
                | logical::AccessSourceKind::Intersection
        )
        || distinct.access().reads_hybrid_search()
}
