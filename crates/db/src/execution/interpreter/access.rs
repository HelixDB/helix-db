mod dispatch;
mod edge_candidates;
pub(super) mod expand;
pub(in crate::execution::interpreter) use edge_candidates::Cursor as EdgeCursor;
pub(in crate::execution::interpreter) use edge_candidates::IdBatch as EdgeIdBatch;
mod indexes;
pub(super) mod kv;
mod membership;
mod params;
mod range;
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the hybrid search executor calls it from the next layer"
    )
)]
mod rank_fusion;
mod restricted_text;
mod restricted_vector;
mod rows;
mod search;
mod secondary_set;
mod substring;

pub(in crate::execution::interpreter) use restricted_vector::IdSetVectorSearch;
pub(in crate::execution::interpreter) use search::{run_blocking, PendingSets, SearchReadLimit};
pub(in crate::execution::interpreter) use secondary_set::{
    intersection, union, LabelVerifiedLeaf, OrderedFilters, OrderedResidual, SharedIndexReads,
    PARALLEL_INDEX_READS,
};
#[cfg(test)]
pub(crate) use substring::SubstringCandidateSource;
pub(in crate::execution::interpreter) use substring::{SubstringRows, SubstringTimingCells};

#[cfg(test)]
pub(in crate::execution::interpreter) mod tests;
