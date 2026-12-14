//! Literal secondary-index primitives selected by executable plans.

use super::*;
use crate::encoding::v2::values::property::equality_index_value as equality;
use crate::query_resources::{self, bitmap};

mod unique;
pub(crate) use unique::lookup_active_unique_equality_batch_admitted;

mod dynamic;
#[cfg(any(test, feature = "index-lifecycle-testing"))]
pub(super) use dynamic::lookup_active_equality_generation_admitted;
pub(crate) use dynamic::lookup_active_equality_generations_admitted;

mod ordered;
pub(crate) use ordered::{
    scan_active_range_generation_ordered, ExactRangeScanProgress, OrderedRangeCursor,
    UnobservedRangeScan,
};

#[async_trait]
trait ExactRangeRows {
    async fn next_exact(
        &mut self,
    ) -> std::result::Result<Option<slatedb::KeyValue>, slatedb::Error>;
}

#[async_trait]
impl ExactRangeRows for slatedb::DbIterator {
    async fn next_exact(
        &mut self,
    ) -> std::result::Result<Option<slatedb::KeyValue>, slatedb::Error> {
        self.next().await
    }
}

/// Records one authoritative graph read requested by an exact equality plan.
#[inline]
pub(crate) fn record_equality_graph_read() {
    #[cfg(any(test, feature = "bench-internals"))]
    record(ReadKind::Graph);
}

/// Executes one planner-selected indexed equality point read without choosing
/// or performing authoritative verification.
#[cfg(test)]
pub(crate) async fn lookup_active_equality_point_literal(
    reader: &(impl DbReadOps + Sync),
    handle: &ActiveIndexHandle,
    value: &PropertyValue,
) -> Result<roaring::RoaringTreemap> {
    lookup_active_equality_point_literal_with_compatibility(
        reader,
        handle,
        value,
        ReaderStorageCompatibility::Current,
    )
    .await
}

#[cfg(test)]
async fn lookup_active_equality_point_literal_with_compatibility(
    reader: &(impl DbReadOps + Sync),
    handle: &ActiveIndexHandle,
    value: &PropertyValue,
    compatibility: ReaderStorageCompatibility,
) -> Result<roaring::RoaringTreemap> {
    lookup_active_equality_point_admitted(reader, handle, value, compatibility, None)
        .await
        .map(bitmap::Bitmap::into_unbudgeted)
}

pub(crate) async fn lookup_active_equality_point_admitted(
    reader: &(impl DbReadOps + Sync),
    handle: &ActiveIndexHandle,
    value: &PropertyValue,
    compatibility: ReaderStorageCompatibility,
    budget: Option<&query_resources::Budget>,
) -> Result<bitmap::Bitmap> {
    let Some(definition) = handle.secondary_definition() else {
        return Err(corruption(
            "literal equality point read received a non-secondary Active handle",
        ));
    };
    if !matches!(
        definition,
        ValidatedSecondaryIndexDefinition::NodeEquality { .. }
            | ValidatedSecondaryIndexDefinition::EdgeEquality { .. }
    ) {
        return Err(corruption(
            "literal equality point read received a range definition",
        ));
    }
    let prepared = match equality::prepare_equality_value(value) {
        EqualityValueProjection::Indexed(value) => value,
        EqualityValueProjection::Oversized {
            encoded_len,
            maximum,
        } => {
            return Err(SecondaryIndexValueError::EncodedKeyTooLarge {
                encoded_len,
                maximum,
            }
            .into());
        }
        EqualityValueProjection::AuthoritativeNull
        | EqualityValueProjection::NonReflexive
        | EqualityValueProjection::Unsupported(_) => {
            return Err(corruption(
                "literal equality point read received a non-indexed value",
            ));
        }
    };
    // Canonical payload and Bytes sharing metadata remain owned across legacy
    // compatibility reads. Admission precedes both encoding and the first clone.
    let _canonical_memory = budget
        .map(|budget| {
            budget.reserve(
                prepared
                    .encoded_len()
                    .saturating_add(2 * size_of::<equality::CanonicalEqualityValue>()),
            )
        })
        .transpose()?;
    let value = prepared.encode();
    let lane = definition_lane(definition);
    let legacy_value = value.clone();
    let key = prepare_secondary_entry_key(
        handle.scope(),
        handle.index_id(),
        handle.generation(),
        definition,
        CanonicalSecondaryValue::equality(value),
        IndexEntityId::initial(),
    )
    .expect("validated indexed equality values always fit their physical key");
    let _key_memory = budget
        .map(|budget| budget.reserve(key.encoded_len()))
        .transpose()?;
    let key = key.to_bytes();
    record_equality_point_read();
    if let Some(budget) = budget {
        budget.record_reads(query_resources::StorageReadUsage {
            point_gets: 1,
            ..Default::default()
        });
    }
    if lane.is_unique() {
        let Some(bytes) = reader.get(key).await? else {
            return bitmap::Bitmap::empty(budget);
        };
        let _raw = budget
            .map(|budget| budget.reserve(bytes.len()))
            .transpose()?;
        let owner =
            decode_secondary_entry_value(handle.index_id(), handle.generation(), lane, &bytes)?;
        return bitmap::Bitmap::singleton(owner.get(), budget);
    }
    let owners = reader
        .get(key)
        .await?
        .map(|bytes| {
            let _raw = budget
                .map(|budget| budget.reserve(bytes.len()))
                .transpose()?;
            bitmap::Bitmap::decode(&bytes, budget)
        })
        .transpose()?;
    let mut owners = match owners {
        Some(owners) => owners,
        None => bitmap::Bitmap::empty(budget)?,
    };
    if compatibility == ReaderStorageCompatibility::LegacyEqualityUnion {
        owners = owners.union(
            lookup_legacy_equality_entries_admitted(reader, handle, lane, &legacy_value, budget)
                .await?,
        )?;
    }
    Ok(owners)
}

/// Executes one planner-selected literal bitmap multi-get.
///
/// Duplicate physical keys are preserved and the primitive issues one
/// `multi_get` per [`helix_planner::cost::RECORD_BATCH_ROWS`] keys, so a
/// literal set of any size holds one batch of bitmaps at a time; executable
/// validation owns the at-least-two invariant.
#[cfg(test)]
pub(crate) async fn lookup_active_equality_literal_batch(
    reader: &(impl DbReadOps + Sync),
    handle: &ActiveIndexHandle,
    values: &[PropertyValue],
) -> Result<roaring::RoaringTreemap> {
    lookup_active_equality_literal_batch_with_compatibility(
        reader,
        handle,
        values,
        ReaderStorageCompatibility::Current,
    )
    .await
}

#[cfg(test)]
async fn lookup_active_equality_literal_batch_with_compatibility(
    reader: &(impl DbReadOps + Sync),
    handle: &ActiveIndexHandle,
    values: &[PropertyValue],
    compatibility: ReaderStorageCompatibility,
) -> Result<roaring::RoaringTreemap> {
    lookup_active_equality_batch_admitted(reader, handle, values, compatibility, None)
        .await
        .map(bitmap::Bitmap::into_unbudgeted)
}

pub(crate) async fn lookup_active_equality_batch_admitted(
    reader: &(impl DbReadOps + Sync),
    handle: &ActiveIndexHandle,
    values: &[PropertyValue],
    compatibility: ReaderStorageCompatibility,
    budget: Option<&query_resources::Budget>,
) -> Result<bitmap::Bitmap> {
    if values.len() < 2 {
        return Err(corruption(
            "literal equality bitmap batch contained fewer than two values",
        ));
    }
    let Some(definition) = handle.secondary_definition() else {
        return Err(corruption(
            "literal equality bitmap batch received a non-secondary Active handle",
        ));
    };
    if !definition_uses_equality_bitmap(definition) {
        return Err(corruption(
            "literal equality bitmap batch received a non-bitmap definition",
        ));
    }
    if compatibility == ReaderStorageCompatibility::LegacyEqualityUnion {
        let mut owners = bitmap::Bitmap::empty(budget)?;
        for value in values {
            owners = owners.union(
                lookup_active_equality_point_admitted(reader, handle, value, compatibility, budget)
                    .await?,
            )?;
        }
        return Ok(owners);
    }
    lookup_equality_keys_admitted(
        reader,
        handle,
        definition,
        values,
        budget,
        EqualityRead::LiteralBatch,
    )
    .await
}

#[derive(Clone, Copy)]
enum EqualityRead {
    LiteralBatch,
    DistinctSet,
}

async fn lookup_equality_keys_admitted(
    reader: &(impl DbReadOps + Sync),
    handle: &ActiveIndexHandle,
    definition: &ValidatedSecondaryIndexDefinition,
    values: &[impl std::borrow::Borrow<PropertyValue>],
    budget: Option<&query_resources::Budget>,
    primitive: EqualityRead,
) -> Result<bitmap::Bitmap> {
    let mut key_bytes = values.len().saturating_mul(size_of::<Bytes>());
    let mut key_memory = budget.map(|budget| budget.reserve(key_bytes)).transpose()?;
    let mut keys = Vec::with_capacity(values.len());
    for value in values {
        let prepared = match equality::prepare_equality_value(value.borrow()) {
            EqualityValueProjection::Indexed(value) => value,
            EqualityValueProjection::Oversized {
                encoded_len,
                maximum,
            } => {
                return Err(SecondaryIndexValueError::EncodedKeyTooLarge {
                    encoded_len,
                    maximum,
                }
                .into());
            }
            EqualityValueProjection::AuthoritativeNull
            | EqualityValueProjection::NonReflexive
            | EqualityValueProjection::Unsupported(_) => {
                return Err(corruption(
                    "literal equality bitmap batch received a non-indexed value",
                ));
            }
        };
        let _canonical_memory = budget
            .map(|budget| {
                budget.reserve(
                    prepared
                        .encoded_len()
                        .saturating_add(2 * size_of::<equality::CanonicalEqualityValue>()),
                )
            })
            .transpose()?;
        let key = prepare_secondary_entry_key(
            handle.scope(),
            handle.index_id(),
            handle.generation(),
            definition,
            CanonicalSecondaryValue::equality(prepared.encode()),
            IndexEntityId::initial(),
        )?;
        key_bytes = key_bytes.saturating_add(key.encoded_len());
        key_memory
            .as_mut()
            .map(|memory| memory.resize(key_bytes))
            .transpose()?;
        keys.push(key.to_bytes());
    }
    if matches!(primitive, EqualityRead::DistinctSet) {
        keys.sort_unstable();
        keys.dedup();
    }
    keys.iter().for_each(|_| record_equality_point_read());
    // One batch of bitmaps is held at a time, so a set of any size reads them
    // `RECORD_BATCH_ROWS` keys per multi-get. A distinct set reads a lone
    // key with one point read; a literal batch keeps its batch primitive.
    let mut owners = bitmap::Bitmap::empty(budget)?;
    for keys in keys.chunks(helix_planner::cost::RECORD_BATCH_ROWS as usize) {
        let values = match (primitive, keys) {
            (EqualityRead::DistinctSet, [key]) => {
                if let Some(budget) = budget {
                    budget.record_reads(query_resources::StorageReadUsage {
                        point_gets: 1,
                        ..Default::default()
                    });
                }
                vec![reader.get(key).await?]
            }
            (EqualityRead::DistinctSet | EqualityRead::LiteralBatch, keys) => {
                #[cfg(any(test, feature = "bench-internals"))]
                record(ReadKind::MultiGet);
                if let Some(budget) = budget {
                    budget.record_reads(query_resources::StorageReadUsage {
                        multi_get_batches: 1,
                        multi_get_keys: keys.len(),
                        ..Default::default()
                    });
                }
                reader.multi_get(keys).await?
            }
        };
        let _raw = budget
            .map(|budget| {
                budget.reserve(values.iter().flatten().fold(
                    values.capacity().saturating_mul(size_of::<Option<Bytes>>()),
                    |total, bytes| total.saturating_add(bytes.len()),
                ))
            })
            .transpose()?;
        for bytes in values.into_iter().flatten() {
            owners = owners.union(bitmap::Bitmap::decode(&bytes, budget)?)?;
        }
    }
    Ok(owners)
}

async fn lookup_legacy_equality_entries_admitted(
    reader: &(impl DbReadOps + Sync),
    handle: &ActiveIndexHandle,
    lane: SecondaryEntryLane,
    value: &crate::encoding::v2::values::property::equality_index_value::CanonicalEqualityValue,
    budget: Option<&query_resources::Budget>,
) -> Result<bitmap::Bitmap> {
    let logical_prefix = ScopedKey::secondary_equality_entry_value_prefix(
        handle.index_id(),
        handle.generation(),
        lane,
        value,
    )?;
    let copies = if handle.scope().is_unscoped() { 1 } else { 2 };
    let _prefix_memory = budget
        .map(|budget| {
            budget.reserve(
                logical_prefix
                    .encoded_len()
                    .saturating_mul(copies)
                    .saturating_add(handle.scope().encoded_len()),
            )
        })
        .transpose()?;
    let prefix = IndexKey::data_prefix(handle.scope(), logical_prefix.to_bytes());
    let mut rows = reader.scan_prefix(prefix, ..).await?;
    if let Some(budget) = budget {
        budget.record_reads(query_resources::StorageReadUsage {
            scans: 1,
            ..Default::default()
        });
    }
    let mut owners = bitmap::SortedBuilder::new(budget)?;
    while let Some(row) = rows.next().await? {
        let _raw = budget
            .map(|budget| {
                budget.record_reads(query_resources::StorageReadUsage {
                    scan_rows: 1,
                    ..Default::default()
                });
                budget.reserve(row.key.len().saturating_add(row.value.len()))
            })
            .transpose()?;
        let key_owner = logical_prefix.parse_owner(handle.scope(), &row.key)?;
        let value_owner =
            decode_secondary_entry_value(handle.index_id(), handle.generation(), lane, &row.value)?;
        if key_owner != value_owner {
            return Err(corruption(
                "V3 non-unique equality key and value owners disagree",
            ));
        }
        owners.push(key_owner.get())?;
    }
    Ok(owners.finish())
}

trait ExactRangeAccumulator {
    type Output;

    fn accepted(&self) -> usize;
    fn accept(&mut self, owner: u64);
    fn finish(self) -> Self::Output;
}

#[cfg(any(test, feature = "index-lifecycle-testing"))]
#[derive(Default)]
struct ExactRangeOwners(Vec<u64>);

#[cfg(any(test, feature = "index-lifecycle-testing"))]
impl ExactRangeAccumulator for ExactRangeOwners {
    type Output = Vec<u64>;

    fn accepted(&self) -> usize {
        self.0.len()
    }

    fn accept(&mut self, owner: u64) {
        self.0.push(owner);
    }

    fn finish(self) -> Self::Output {
        self.0
    }
}

#[derive(Default)]
struct ExactRangeCount(usize);

impl ExactRangeAccumulator for ExactRangeCount {
    type Output = usize;

    fn accepted(&self) -> usize {
        self.0
    }

    fn accept(&mut self, _owner: u64) {
        self.0 = self.0.saturating_add(1);
    }

    fn finish(self) -> Self::Output {
        self.0
    }
}

/// Scans an exact range generation and returns planner-accepted owners.
///
/// Bitmap membership is evaluated in executable-plan order and `limit` is an
/// accepted-owner threshold, not a storage-row limit.
#[cfg(any(test, feature = "index-lifecycle-testing"))]
pub(crate) async fn scan_active_range_generation_with_membership(
    reader: &(impl DbReadOps + Sync),
    handle: &ActiveIndexHandle,
    query: Option<&SecondaryRangeQuery>,
    limit: Option<usize>,
    membership: &[&roaring::RoaringTreemap],
) -> Result<Vec<u64>> {
    execute_active_range_generation_with_membership(
        reader,
        handle,
        query,
        limit,
        membership,
        ExactRangeOwners::default(),
    )
    .await
}

/// Counts an exact range generation without materializing accepted owners.
///
/// Bitmap membership is evaluated in executable-plan order and `limit` is an
/// accepted-owner threshold, so a bounded physical count stops as soon as the
/// planner-selected count window has enough verified matches.
pub(crate) async fn count_active_range_generation_with_membership(
    reader: &(impl DbReadOps + Sync),
    handle: &ActiveIndexHandle,
    query: Option<&SecondaryRangeQuery>,
    limit: Option<usize>,
    membership: &[&roaring::RoaringTreemap],
) -> Result<usize> {
    execute_active_range_generation_with_membership(
        reader,
        handle,
        query,
        limit,
        membership,
        ExactRangeCount::default(),
    )
    .await
}

async fn execute_active_range_generation_with_membership<A: ExactRangeAccumulator>(
    reader: &(impl DbReadOps + Sync),
    handle: &ActiveIndexHandle,
    query: Option<&SecondaryRangeQuery>,
    limit: Option<usize>,
    membership: &[&roaring::RoaringTreemap],
    accumulator: A,
) -> Result<A::Output> {
    let Some(definition) = handle.secondary_definition() else {
        return Err(corruption(
            "secondary range serving received a non-secondary Active handle",
        ));
    };
    if !matches!(
        definition,
        ValidatedSecondaryIndexDefinition::NodeRange { .. }
            | ValidatedSecondaryIndexDefinition::EdgeRange { .. }
    ) {
        return Err(corruption(
            "secondary range serving received an equality definition",
        ));
    }

    let direction = match definition.direction() {
        RangeIndexDirection::Asc => StorageRangeIndexDirection::Asc,
        RangeIndexDirection::Desc => StorageRangeIndexDirection::Desc,
    };
    let lane = definition_lane(definition);
    let bounds = match query {
        Some(query) => match secondary_range_scan_bounds(direction, query)? {
            Some(bounds) => bounds,
            None => return Ok(accumulator.finish()),
        },
        None => (Bound::Unbounded, Bound::Unbounded),
    };
    if limit == Some(0) {
        return Ok(accumulator.finish());
    }
    let prefix = IndexKey::data_prefix(
        handle.scope(),
        ScopedKey::secondary_lane_prefix(handle.index_id(), handle.generation(), lane),
    );
    let rows = reader.scan_prefix(&prefix, bounds).await?;
    consume_active_range_rows(
        reader,
        handle,
        definition,
        direction,
        lane,
        rows,
        query,
        limit,
        membership,
        accumulator,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn consume_active_range_rows<A: ExactRangeAccumulator>(
    reader: &(impl DbReadOps + Sync),
    handle: &ActiveIndexHandle,
    definition: &ValidatedSecondaryIndexDefinition,
    direction: StorageRangeIndexDirection,
    lane: SecondaryEntryLane,
    mut rows: impl ExactRangeRows,
    query: Option<&SecondaryRangeQuery>,
    limit: Option<usize>,
    membership: &[&roaring::RoaringTreemap],
    mut accumulator: A,
) -> Result<A::Output> {
    while let Some(row) = rows.next_exact().await? {
        let IndexKey::Data {
            kind: ScopedKey::SecondaryEntry(key),
            ..
        } = IndexKey::parse_from_slice(handle.scope(), &row.key)?
        else {
            return Err(corruption(
                "secondary range prefix yielded another key kind",
            ));
        };
        if key.index_id() != handle.index_id()
            || key.generation() != handle.generation()
            || key.lane() != lane
        {
            return Err(corruption(
                "secondary range entry escaped its exact serving prefix",
            ));
        }
        let key_owner = key
            .entity_id()
            .expect("the validated range lane always carries its key owner");
        let value_owner =
            decode_secondary_entry_value(handle.index_id(), handle.generation(), lane, &row.value)?;
        if key_owner != value_owner {
            return Err(corruption(
                "secondary range entry key/value owners disagree",
            ));
        }
        let key_value = key
            .range_value()
            .expect("the validated range lane always carries a range value");
        if !membership
            .iter()
            .all(|bitmap| bitmap.contains(value_owner.get()))
        {
            continue;
        }
        if !authoritative_range_matches(
            reader,
            handle.scope(),
            definition,
            value_owner,
            direction,
            key_value,
            query,
            &UnobservedRangeScan,
        )
        .await?
        {
            continue;
        }
        accumulator.accept(value_owner.get());
        if limit.is_some_and(|limit| accumulator.accepted() >= limit) {
            break;
        }
    }
    Ok(accumulator.finish())
}

#[cfg(test)]
#[path = "../../../tests/unit/secondary_exact_storage.rs"]
mod storage_contract_tests;

#[cfg(test)]
pub(crate) use ordered::RangeScanCounters;

#[cfg(test)]
mod tests;
