//! The substring source scan of a text-lifecycle build.
//!
//! A substring generation stages only kind-`0x0C` entity state: no
//! statistics rows (0x10, 0x11, 0x12) and no builder applied state (0x04).
//! Every indexed entity starts live, unpartitioned and at the initial
//! logical version; the partition scan builds its document at that version
//! from the graph row it reads again (see `scan_partition_documents`).

use super::*;

/// Stages one bounded authoritative graph scan as substring entity state.
///
/// Reads follow the ranked source scan: graph rows come from `source`, a
/// snapshot outside the step's serializable `transaction`, and the graph
/// row of any durable blocker is read through `transaction`, so a write
/// repairing it fails this commit. Writes are staged only after every
/// admitted row validates.
///
/// A row is indexed when its source projects to text
/// ([`super::super::substring::project`]); a value over the per-value limit
/// blocks the build as an oversized entity until the row is repaired.
///
/// Writes bound each indexed value, not the row, so a row of any size that
/// writes accept must build: a step admits its first row whatever its size,
/// and ends before any later row that would take it past the batch input.
#[allow(
    clippy::too_many_arguments,
    reason = "a source scan binds its snapshot, transaction, operation, definition, cursor, budget, and tuning"
)]
pub(super) async fn scan_source(
    source: &DbTransaction,
    transaction: &DbTransaction,
    scope: DataScope,
    operation: &IndexOperationRecord,
    definition: &crate::index_lifecycle::ValidatedSubstringIndexDefinition,
    progress: &SourceScanProgress,
    limits: SearchIndexBatchLimits,
    scan_tuning: IndexLifecycleScanTuning,
) -> Result<IndexOperationStepExecution> {
    let Some(mut rows) = crate::index_lifecycle::label_source::LabelSource::open(
        source,
        scope,
        definition.element_kind(),
        definition.label().as_str(),
        progress,
        limits,
        scan_tuning,
    )
    .await?
    else {
        return Ok(IndexOperationStepExecution::new(progressed_build(
            TextBuildStage::ScanPartitions(initial_partition_scan(
                operation,
                scope,
                progress.counters,
            )?),
        )));
    };
    let mut batch_entities = 0_u64;
    let mut batch_input_bytes = 0_u64;
    let mut batch_source_bytes_read = 0_u64;
    let mut batch_output_operations = 0_u64;
    let mut batch_output_bytes = 0_u64;
    let mut cursor = progress.cursor.clone();
    let mut writes = Vec::new();
    let mut exhausted = true;
    let mut scratch = property::view::Scratch::new();
    let with_source_bytes = |result, source_bytes_read| {
        IndexOperationStepExecution::new(result).with_resources(StepResourceUsage {
            source_bytes_read,
            ..StepResourceUsage::default()
        })
    };
    let blocked = |entity_id, observed, limit, source_bytes_read| {
        with_source_bytes(
            IndexOperationStepResult::Blocked(IndexOperationBlocker::OversizedEntity {
                entity_kind: definition.element_kind(),
                entity_id,
                observed,
                limit,
            }),
            source_bytes_read,
        )
    };

    loop {
        let row = match rows.next().await? {
            crate::index_lifecycle::label_source::LabelRead::Row(row) => row,
            crate::index_lifecycle::label_source::LabelRead::Exhausted => break,
            crate::index_lifecycle::label_source::LabelRead::Paused(paused) => {
                cursor = Some(paused);
                exhausted = false;
                break;
            }
        };
        let entity_id = row.entity_id;
        let graph_input_bytes =
            u64::try_from(row.key.len().saturating_add(row.value.len())).unwrap_or(u64::MAX);
        batch_source_bytes_read = batch_source_bytes_read.saturating_add(graph_input_bytes);
        let admitted_input_bytes = batch_input_bytes.saturating_add(graph_input_bytes);
        if batch_entities > 0 && admitted_input_bytes > limits.max_input_bytes().get() {
            exhausted = false;
            break;
        }
        let complete_cursor = IndexCursor::try_new(row.key.clone()).map_err(operation_error)?;
        let Ok(properties) =
            super::super::substring::decode_source(definition, &row.value, &mut scratch)
        else {
            transaction.get(&row.key).await?;
            return Ok(with_source_bytes(
                IndexOperationStepResult::Blocked(IndexOperationBlocker::InvalidSourceData {
                    entity_kind: definition.element_kind(),
                    entity_id,
                }),
                batch_source_bytes_read,
            ));
        };
        let largest_value = super::super::substring::largest_value_bytes(definition, &properties);
        let staged = match largest_value {
            None => None,
            Some(observed) if observed > super::super::substring::MAX_VALUE_BYTES => {
                transaction.get(&row.key).await?;
                return Ok(blocked(
                    entity_id,
                    observed,
                    super::super::substring::MAX_VALUE_BYTES,
                    batch_source_bytes_read,
                ));
            }
            Some(_) => {
                let entity = IndexEntity {
                    kind: definition.element_kind(),
                    id: entity_id,
                };
                let key = scoped_index_key(
                    scope,
                    ScopedKey::TextEntityState(TextEntityStateKey {
                        root: TextManifestRootKey {
                            index_id: operation.index_id(),
                            generation: operation.generation(),
                            partition: TextPartition::Unpartitioned.fingerprint(),
                        },
                        entity,
                    }),
                );
                if transaction.get(&key).await?.is_some() {
                    return Err(corruption(
                        "substring source checkpoint has pre-existing entity state",
                    ));
                }
                let value = encode_text_entity_state(&TextEntityStateValue {
                    index_id: operation.index_id(),
                    generation: operation.generation(),
                    partition: TextPartition::Unpartitioned,
                    entity_kind: definition.element_kind(),
                    entity_id,
                    logical_version: TextLogicalVersion::initial(),
                    live: true,
                });
                let output_bytes =
                    u64::try_from(key.len().saturating_add(value.len())).unwrap_or(u64::MAX);
                let output_operations = batch_output_operations.saturating_add(1);
                let admitted_output_bytes = batch_output_bytes.saturating_add(output_bytes);
                let over_limit = [
                    (output_operations, 1, limits.max_output_operations().get()),
                    (
                        admitted_output_bytes,
                        output_bytes,
                        limits.max_output_bytes().get(),
                    ),
                ]
                .into_iter()
                .find(|(admitted, _, limit)| admitted > limit);
                match over_limit {
                    Some((_, observed, limit)) if batch_entities == 0 => {
                        transaction.get(&row.key).await?;
                        return Ok(blocked(entity_id, observed, limit, batch_source_bytes_read));
                    }
                    Some(_) => {
                        exhausted = false;
                        break;
                    }
                    None => {}
                }
                batch_output_operations = output_operations;
                batch_output_bytes = admitted_output_bytes;
                Some((key, value))
            }
        };
        writes.extend(staged);
        batch_entities = batch_entities
            .checked_add(1)
            .ok_or_else(|| corruption("substring batch entity count overflowed"))?;
        batch_input_bytes = admitted_input_bytes;
        cursor = Some(complete_cursor);
    }
    let counters = OperationCounters {
        entities: checked_add(
            progress.counters.entities,
            batch_entities,
            "cumulative entities",
        )?,
        input_bytes: checked_add(
            progress.counters.input_bytes,
            batch_input_bytes,
            "cumulative input bytes",
        )?,
        output_operations: checked_add(
            progress.counters.output_operations,
            batch_output_operations,
            "cumulative output operations",
        )?,
        output_bytes: checked_add(
            progress.counters.output_bytes,
            batch_output_bytes,
            "cumulative output bytes",
        )?,
    };
    let next = if exhausted {
        TextBuildStage::ScanPartitions(initial_partition_scan(operation, scope, counters)?)
    } else {
        TextBuildStage::ScanSource(SourceScanProgress {
            inclusive_upper_bound: progress.inclusive_upper_bound.clone(),
            cursor,
            counters,
        })
    };
    for (key, value) in writes {
        Mutation::put(transaction, key, value)?;
    }
    Ok(with_source_bytes(
        progressed_build(next),
        batch_source_bytes_read,
    ))
}
