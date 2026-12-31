//! Search read-limit composition contracts.

use helix_planner::{catalog, error, ir, properties};

use super::*;

#[derive(Debug, Clone, Copy)]
pub(in crate::execution::interpreter) struct SearchReadLimit<'a> {
    pub(in crate::execution::interpreter::access::search) search_limit: &'a ir::SearchLimitPlan,
    pub(in crate::execution::interpreter::access::search) access_limit:
        Option<properties::PositiveUsize>,
}

impl<'a> SearchReadLimit<'a> {
    pub(in crate::execution::interpreter) const fn new(
        search_limit: &'a ir::SearchLimitPlan,
        access_limit: Option<properties::PositiveUsize>,
    ) -> Self {
        Self {
            search_limit,
            access_limit,
        }
    }
}

impl<'db> ExecutionContext<'db> {
    /// Effective `k` for search that has no reject-based ceiling of its own:
    /// unrestricted vector search, and text search in either scope. Tightens by
    /// `access_limit` first, then applies `DEFAULT_MAX_SEARCH_RESULT_COUNT`.
    pub(in crate::execution::interpreter::access::search) async fn effective_search_limit(
        &self,
        kind: catalog::SearchIndexKind,
        limit: SearchReadLimit<'_>,
    ) -> Result<usize> {
        Ok(limited_search_k(
            self.search_limit(limit.search_limit, |error| {
                error::PlannerError::search_result_count(kind, error)
            })
            .await?
            .get(),
            limit.access_limit,
        ))
    }

    /// Effective `k` for restricted vector search specifically.
    ///
    /// Restricted vector search already enforces its own hard ceiling on the
    /// *effective* result count (`RestrictedResultCount::try_new`, which computes
    /// `min(requested, candidate_count)` and rejects — rather than clamps — if
    /// that exceeds `MAX_RESTRICTED_RESULT_COUNT`). Routing it through
    /// `effective_search_limit` instead would clamp an over-budget `k` down to
    /// `DEFAULT_MAX_SEARCH_RESULT_COUNT` before that check ever ran, turning what
    /// should be a rejected request into one that silently succeeds with fewer
    /// results than asked for. It would also reject a `k` that only looks
    /// oversized before being intersected with a small candidate set — a
    /// `k = 10_000` request against 5 candidates is entirely legitimate.
    /// So this applies only the schema-level `access_limit`, exactly what
    /// `effective_search_limit` did before `DEFAULT_MAX_SEARCH_RESULT_COUNT`
    /// existed, and leaves the restricted-path ceiling to keep doing its own,
    /// stricter, candidate-count-aware check downstream.
    pub(in crate::execution::interpreter::access::search) async fn effective_restricted_vector_search_limit(
        &self,
        limit: SearchReadLimit<'_>,
    ) -> Result<usize> {
        Ok(access_limited_k(
            self.search_limit(limit.search_limit, |error| {
                error::PlannerError::search_result_count(catalog::SearchIndexKind::Vector, error)
            })
            .await?
            .get(),
            limit.access_limit,
        ))
    }

    /// [`MAX_SUPPRESSED_SEARCH_RESULTS`] for this database.
    ///
    /// Test builds read a lower limit when the database's queue tuning sets
    /// one (`with_max_suppressed_search_results_for_tests`), so overlay tests
    /// cross it with a handful of documents rather than 800. Every other
    /// build reads the constant.
    pub(in crate::execution::interpreter::access::search) fn max_suppressed_search_results(
        &self,
    ) -> usize {
        #[cfg(test)]
        let limit = self
            .db
            .config()
            .db()
            .index_operation_queue()
            .max_suppressed_search_results_for_tests()
            .unwrap_or(MAX_SUPPRESSED_SEARCH_RESULTS);
        #[cfg(not(test))]
        let limit = MAX_SUPPRESSED_SEARCH_RESULTS;
        limit
    }
}

/// Hard ceiling applied to every search result count that has no narrower
/// schema-level `access_limit`.
///
/// A client-supplied `k` otherwise passes straight into `SearchParams`/the
/// text-manifest search with no upper bound: `ResultCount::try_new` only
/// rejects zero, and `effective_search_limit` only tightens `k` when the
/// index definition happens to configure an `access_limit`. For vector
/// search this drives the HNSW beam width directly (one and a quarter `k`, see
/// `SearchParams::new`, so 1,000 at this ceiling), letting an unauthenticated
/// caller force a full frontier expansion over the entire index with a single
/// large `k`. It is the planner's shared [`ir::MAX_SEARCH_RESULT_COUNT`], which
/// the restricted vector-search path (`MAX_RESTRICTED_RESULT_COUNT`) and hybrid
/// search arms also enforce.
const DEFAULT_MAX_SEARCH_RESULT_COUNT: usize = ir::MAX_SEARCH_RESULT_COUNT;

/// Most physical results superseded by committed but unpublished work that
/// one overlaid search may skip.
///
/// A search suppresses the physical rows of pending entities and widens its
/// physical request past them, which costs like a larger `k`. The widening is
/// bounded like `k` itself instead of growing its beam with the backlog. A
/// strong search whose answer lies behind more such rows than this fails with
/// retryable index backpressure until publication catches up; an eventual
/// search instead overlays only its oldest this-many pending entities and
/// serves the rest as published. Rows superseded by the searching write
/// transaction's own changes are not counted: no publication clears them, so
/// the search widens past every one, bounded by the transaction itself.
pub(in crate::execution::interpreter::access::search) const MAX_SUPPRESSED_SEARCH_RESULTS: usize =
    DEFAULT_MAX_SEARCH_RESULT_COUNT;

pub(in crate::execution::interpreter::access) fn limited_search_k(
    k: usize,
    limit: Option<properties::PositiveUsize>,
) -> usize {
    access_limited_k(k.min(DEFAULT_MAX_SEARCH_RESULT_COUNT), limit)
}

fn access_limited_k(k: usize, limit: Option<properties::PositiveUsize>) -> usize {
    limit.map(|limit| k.min(limit.get())).unwrap_or(k)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn search_read_limit_preserves_search_limit_and_optional_access_cap() {
        let search_limit = ir::SearchLimitPlan::new(helix_ast::expr::StreamBound::Literal(10))
            .expect("positive search limit");
        let access_limit = properties::PositiveUsize::new(3);
        let limit = SearchReadLimit::new(&search_limit, access_limit);

        assert!(std::ptr::eq(limit.search_limit, &search_limit));
        assert_eq!(limit.access_limit.map(|value| value.get()), Some(3));
    }

    #[test]
    fn limited_search_k_tightens_only_when_access_cap_is_lower() {
        assert_eq!(limited_search_k(10, None), 10);
        assert_eq!(limited_search_k(10, properties::PositiveUsize::new(3)), 3);
        assert_eq!(limited_search_k(3, properties::PositiveUsize::new(10)), 3);
        assert_eq!(
            limited_search_k(1_000, properties::PositiveUsize::new(800)),
            800
        );
    }

    #[test]
    fn limited_search_k_applies_the_default_ceiling_with_no_access_limit() {
        assert_eq!(
            limited_search_k(DEFAULT_MAX_SEARCH_RESULT_COUNT, None),
            DEFAULT_MAX_SEARCH_RESULT_COUNT
        );
        assert_eq!(
            limited_search_k(DEFAULT_MAX_SEARCH_RESULT_COUNT + 1, None),
            DEFAULT_MAX_SEARCH_RESULT_COUNT
        );
        assert_eq!(
            limited_search_k(usize::MAX, None),
            DEFAULT_MAX_SEARCH_RESULT_COUNT
        );
    }

    #[test]
    fn limited_search_k_lets_a_narrower_access_limit_still_win_under_the_default_ceiling() {
        let narrower = properties::PositiveUsize::new(DEFAULT_MAX_SEARCH_RESULT_COUNT - 1)
            .expect("nonzero access limit");
        assert_eq!(
            limited_search_k(usize::MAX, Some(narrower)),
            DEFAULT_MAX_SEARCH_RESULT_COUNT - 1
        );
    }

    #[test]
    fn limited_search_k_ignores_an_access_limit_looser_than_the_default_ceiling() {
        let looser = properties::PositiveUsize::new(DEFAULT_MAX_SEARCH_RESULT_COUNT * 10)
            .expect("nonzero access limit");
        assert_eq!(
            limited_search_k(usize::MAX, Some(looser)),
            DEFAULT_MAX_SEARCH_RESULT_COUNT
        );
    }
}
