//! The rules a vector build applies to each source row and each planned
//! entity, the same in its serial scan ([`super::scan::scan_source`]) and in every
//! pass of a bulk build ([`super::bulk`]).
//!
//! A step blocks only while it has staged nothing (see
//! [`crate::index_lifecycle::outbox::IndexOperationStepResult::Blocked`]): a
//! row or an entity that would block a step behind admitted ones ends that
//! step instead, and the next step, which starts at it, blocks on it.
//!
//! [`input_bytes`] is also what every other row a vector step reads, in
//! validation and cleanup, charges against the step's input limit.

use crate::encoding::v2::values::property::view;
use crate::index_lifecycle::vector::{stored_vector_document, VectorIndexedDocument};
use crate::index_lifecycle::{
    IndexElementKind, IndexEntityId, IndexOperationBlocker, OperationCounters, PrefixScanProgress,
    ValidatedVectorIndexDefinition, VectorBuildStage,
};
use crate::transaction::recording;

use super::planner::VectorBatchAccounting;

/// Bytes a row that a step reads charges against the step's input limit: its
/// key and its value.
#[inline]
pub(super) fn input_bytes(key: &[u8], value: &[u8]) -> u64 {
    key.len().saturating_add(value.len()) as u64
}

/// The vector document of the source row of `entity_id`, whose stored value
/// is `value` and whose [`input_bytes`] are `input_bytes`, or the blocker the
/// row gives a step that has read nothing.
///
/// A row larger than `input_room`, the input bytes the step may still read,
/// is [`IndexOperationBlocker::OversizedEntity`] and is not decoded; a row
/// that does not decode to what `definition` requires is
/// [`IndexOperationBlocker::InvalidSourceData`]. `input_room` is the whole
/// input limit for a step that has read nothing, the only step a row blocks,
/// so that is the limit the blocker names. `Ok(None)` is a row the index
/// does not hold.
#[inline]
pub(super) fn document(
    definition: &ValidatedVectorIndexDefinition,
    input_room: u64,
    entity_id: IndexEntityId,
    input_bytes: u64,
    value: &[u8],
    scratch: &mut view::Scratch,
) -> Result<Option<VectorIndexedDocument>, IndexOperationBlocker> {
    let entity_kind = definition.element_kind();
    if input_bytes > input_room {
        return Err(IndexOperationBlocker::OversizedEntity {
            entity_kind,
            entity_id,
            observed: input_bytes,
            limit: input_room,
        });
    }
    stored_vector_document(definition, value, scratch).map_err(|_| {
        IndexOperationBlocker::InvalidSourceData {
            entity_kind,
            entity_id,
        }
    })
}

/// What a step does with an entity it has planned.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Admission {
    /// The plan fits beside what the step staged.
    Admit,
    /// The plan does not fit beside what the step staged: the step ends
    /// before the entity.
    BatchFull,
    /// No step can admit the plan, and this one staged nothing.
    Blocked(IndexOperationBlocker),
}

/// The admission of the entity `entity_id` of `entity_kind` whose plan writes
/// `entity_bytes`, into a step whose vector writes with the plan come to
/// `cumulative`, and which stages `lifecycle_operations` and
/// `lifecycle_bytes` of lifecycle rows beside it.
///
/// A plan over the single-vector limit fits no step. Otherwise the step's
/// output with the plan must fit the output limits, operations and bytes; a
/// step that staged nothing blocks on what does not, naming its bytes even
/// where operations are what ran out.
pub(super) fn admission(
    accounting: &VectorBatchAccounting,
    entity_kind: IndexElementKind,
    entity_id: IndexEntityId,
    entity_bytes: u64,
    cumulative: recording::WriteMeasurement,
    lifecycle_operations: u64,
    lifecycle_bytes: u64,
) -> Admission {
    let limits = accounting.limits;
    let (observed, limit) = if entity_bytes > limits.max_single_vector_output_bytes().get() {
        (entity_bytes, limits.max_single_vector_output_bytes().get())
    } else if !accounting.can_admit_output(cumulative, lifecycle_operations, lifecycle_bytes) {
        (
            cumulative
                .encoded_bytes()
                .saturating_add(accounting.lifecycle_bytes)
                .saturating_add(lifecycle_bytes),
            limits.max_output_bytes().get(),
        )
    } else {
        return Admission::Admit;
    };
    if !accounting.nothing_staged() {
        return Admission::BatchFull;
    }
    Admission::Blocked(IndexOperationBlocker::OversizedEntity {
        entity_kind,
        entity_id,
        observed,
        limit,
    })
}

/// The stage a build's scan stores once it has read its whole source:
/// validation from the start, with the scan's `counters`.
pub(super) fn scan_finished(counters: OperationCounters) -> VectorBuildStage {
    VectorBuildStage::ValidateDescriptor(PrefixScanProgress {
        cursor: None,
        counters,
    })
}
