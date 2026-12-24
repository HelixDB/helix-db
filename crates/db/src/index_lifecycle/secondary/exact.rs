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

mod equality_lane;
pub(super) use equality_lane::equality_lane_rows;
pub(crate) use equality_lane::EqualityLane;

mod ordered;
#[cfg(any(test, feature = "index-lifecycle-testing"))]
pub(crate) use ordered::UnobservedRangeScan;
pub(crate) use ordered::{
    scan_active_range_generation_ordered, ExactRangeScanProgress, OrderedRangeCursor,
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
pub(crate) async fn lookup_active_equality_point_literal_with_compatibility(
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
pub(crate) async fn lookup_active_equality_literal_batch_with_compatibility(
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
        &UnobservedRangeScan,
    )
    .await
}

/// Counts an exact range generation without materializing accepted owners.
///
/// Bitmap membership is evaluated in executable-plan order and `limit` is an
/// accepted-owner threshold, so a bounded physical count stops as soon as the
/// planner-selected count window has enough verified matches. `progress` checks
/// the deadline before each entry and observes the reads.
pub(crate) async fn count_active_range_generation_with_membership(
    reader: &(impl DbReadOps + Sync),
    handle: &ActiveIndexHandle,
    query: Option<&SecondaryRangeQuery>,
    limit: Option<usize>,
    membership: &[&roaring::RoaringTreemap],
    progress: &dyn ExactRangeScanProgress,
) -> Result<usize> {
    execute_active_range_generation_with_membership(
        reader,
        handle,
        query,
        limit,
        membership,
        ExactRangeCount::default(),
        progress,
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
    progress: &dyn ExactRangeScanProgress,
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
    if let Some(budget) = progress.budget() {
        budget.record_reads(query_resources::StorageReadUsage {
            scans: 1,
            ..Default::default()
        });
    }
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
        progress,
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
    progress: &dyn ExactRangeScanProgress,
) -> Result<A::Output> {
    loop {
        // Check before each storage read, including long runs of non-members.
        progress.checkpoint()?;
        let Some(row) = rows.next_exact().await? else {
            break;
        };
        progress.entry_visited();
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
        progress.checkpoint()?;
        progress.authoritative_reads(1);
        let record = reader
            .get(authoritative_property_key(
                handle.scope(),
                IndexEntity {
                    kind: definition.element_kind(),
                    id: value_owner,
                },
            ))
            .await?;
        let check = authoritative_range_matches(
            definition,
            record.as_ref(),
            direction,
            key_value,
            query,
            &[],
            progress,
        )?;
        if check != RecordCheck::Admitted {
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
mod tests {
    use super::*;

    #[tokio::test]
    async fn equality_key_admission_precedes_large_allocations_and_storage_reads() {
        let db = super::super::tests::test_db("secondary-key-admission").await;
        let value = PropertyValue::String("x".repeat(64 * 1024));
        let values = [value.clone(), value.clone()];
        let definitions = [
            crate::config::SecondaryIndexDefinition::node_equality("User", "value").unwrap(),
            crate::config::SecondaryIndexDefinition::node_unique_equality("User", "unique")
                .unwrap(),
            crate::config::SecondaryIndexDefinition::edge_equality("KNOWS", "value").unwrap(),
        ];
        for definition in definitions {
            let handle = super::super::tests::active_read_handle(&db, definition).await;
            for compatibility in [
                ReaderStorageCompatibility::Current,
                ReaderStorageCompatibility::LegacyEqualityUnion,
            ] {
                let budget = query_resources::Budget::new(1024);
                let mut future = std::pin::pin!(lookup_active_equality_point_admitted(
                    &db,
                    &handle,
                    &value,
                    compatibility,
                    Some(&budget)
                ));
                let mut context = std::task::Context::from_waker(futures::task::noop_waker_ref());
                let (result, allocations) = crate::allocation_testing::observe(|| {
                    std::future::Future::poll(future.as_mut(), &mut context)
                });
                assert!(matches!(
                    result,
                    std::task::Poll::Ready(Err(HelixDbError::QueryMemoryLimitExceeded))
                ));
                assert_eq!(
                    allocations.allocations, 0,
                    "the rejected canonical buffer was never constructed"
                );
                assert_eq!(budget.available(), 1024);
                assert_eq!(budget.reads(), query_resources::StorageReadUsage::default());

                if !definition_uses_equality_bitmap(handle.secondary_definition().unwrap()) {
                    continue;
                }
                let mut future = std::pin::pin!(lookup_active_equality_batch_admitted(
                    &db,
                    &handle,
                    &values,
                    compatibility,
                    Some(&budget)
                ));
                let (result, allocations) = crate::allocation_testing::observe(|| {
                    std::future::Future::poll(future.as_mut(), &mut context)
                });
                assert!(matches!(
                    result,
                    std::task::Poll::Ready(Err(HelixDbError::QueryMemoryLimitExceeded))
                ));
                // Current batches may admit their small output vector before
                // encountering a rejected canonical member; legacy uses points.
                assert!(allocations.bytes <= values.len() * size_of::<Bytes>());
                assert_eq!(budget.available(), 1024);
                assert_eq!(budget.reads(), query_resources::StorageReadUsage::default());
            }
            let budget = query_resources::Budget::new(512 * 1024);
            let ids = lookup_active_equality_point_admitted(
                &db,
                &handle,
                &value,
                ReaderStorageCompatibility::Current,
                Some(&budget),
            )
            .await
            .unwrap();
            assert!(ids.is_empty());
            assert_eq!(budget.reads().point_gets, 1);
            drop(ids);
            assert_eq!(budget.available(), 512 * 1024);
        }
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn admitted_reads_bound_decoding_and_keep_guards_through_compatibility_and_iteration() {
        let db = super::super::tests::test_db("secondary-admitted-bitmap").await;
        let handle = super::super::tests::active_read_handle(
            &db,
            crate::config::SecondaryIndexDefinition::node_equality("User", "value").unwrap(),
        )
        .await;
        put_v4_equality_bitmap(&db, &handle, "dense", 0..20000).await;
        put_v4_equality_bitmap(&db, &handle, "small", [1, 3]).await;
        put_v3_equality_entry(&db, &handle, "small", 0).await;
        put_v3_equality_entry(&db, &handle, "small", 2).await;
        let dense = PropertyValue::String("dense".into());
        let small = PropertyValue::String("small".into());
        let missing = PropertyValue::String("missing".into());
        for limit in [1, 9000] {
            let budget = query_resources::Budget::new(limit);
            assert!(matches!(
                lookup_active_equality_point_admitted(
                    &db,
                    &handle,
                    &dense,
                    ReaderStorageCompatibility::Current,
                    Some(&budget)
                )
                .await,
                Err(HelixDbError::QueryMemoryLimitExceeded)
            ));
            assert_eq!(budget.available(), limit);
            // A one-byte budget now rejects canonical/key construction before
            // storage I/O; the larger budget reaches bitmap decoding.
            assert_eq!(budget.reads().point_gets, usize::from(limit > 1));
            assert!(matches!(
                lookup_active_equality_batch_admitted(
                    &db,
                    &handle,
                    &[small.clone(), dense.clone()],
                    ReaderStorageCompatibility::Current,
                    Some(&budget)
                )
                .await,
                Err(HelixDbError::QueryMemoryLimitExceeded)
            ));
            assert_eq!(budget.available(), limit);
            assert_eq!(budget.reads().multi_get_batches, usize::from(limit > 1));
            assert_eq!(budget.reads().multi_get_keys, if limit > 1 { 2 } else { 0 });
        }
        for compatibility in [
            ReaderStorageCompatibility::Current,
            ReaderStorageCompatibility::LegacyEqualityUnion,
        ] {
            let budget = query_resources::Budget::new(1_000_000);
            let expected = if compatibility == ReaderStorageCompatibility::Current {
                vec![1, 3]
            } else {
                vec![0, 1, 2, 3]
            };
            let ids = lookup_active_equality_point_admitted(
                &db,
                &handle,
                &small,
                compatibility,
                Some(&budget),
            )
            .await
            .unwrap();
            let retained = budget.available();
            assert!(retained < 1_000_000);
            let mut cursor = ids.into_iter();
            assert_eq!(cursor.next(), Some(expected[0]));
            assert_eq!(budget.available(), retained);
            drop(cursor);
            assert_eq!(budget.available(), 1_000_000);
            let ids = lookup_active_equality_batch_admitted(
                &db,
                &handle,
                &[small.clone(), missing.clone()],
                compatibility,
                Some(&budget),
            )
            .await
            .unwrap();
            assert_eq!(ids.into_iter().collect::<Vec<_>>(), expected);
            assert_eq!(budget.available(), 1_000_000);
            if compatibility == ReaderStorageCompatibility::LegacyEqualityUnion {
                assert_eq!(budget.reads().scans, 3);
                assert_eq!(budget.reads().scan_rows, 4);
            }
        }
        let unique = super::super::tests::active_read_handle(
            &db,
            crate::config::SecondaryIndexDefinition::node_unique_equality("User", "unique")
                .unwrap(),
        )
        .await;
        super::super::tests::put_read_entry(&db, &unique, "small", 42).await;
        let budget = query_resources::Budget::new(1_000_000);
        for (value, expected) in [(small, vec![42]), (missing, vec![])] {
            let ids = lookup_active_equality_point_admitted(
                &db,
                &unique,
                &value,
                ReaderStorageCompatibility::Current,
                Some(&budget),
            )
            .await
            .unwrap();
            assert_eq!(ids.into_iter().collect::<Vec<_>>(), expected);
            assert_eq!(budget.available(), 1_000_000);
        }
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn unique_batch_rejects_wrong_lanes_invalid_literals_and_short_batches() {
        let db = super::super::tests::test_db("unique-batch-invalid-contracts").await;
        let unique = super::super::tests::active_read_handle(
            &db,
            crate::config::SecondaryIndexDefinition::node_unique_equality("Fixture", "key")
                .unwrap(),
        )
        .await;
        let values = [
            PropertyValue::String("missing".into()),
            PropertyValue::String("absent".into()),
        ];
        assert!(lookup_active_unique_equality_batch(&db, &unique, &values)
            .await
            .unwrap()
            .is_empty());
        for values in [&[][..], &values[..1]] {
            assert!(lookup_active_unique_equality_batch(&db, &unique, values)
                .await
                .is_err());
        }
        for invalid in [PropertyValue::Null, PropertyValue::F64(f64::NAN),
            PropertyValue::Array(vec![PropertyValue::Null]), PropertyValue::String("x".repeat(
                crate::encoding::v2::values::property::equality_index_value::MAX_EQUALITY_CANONICAL_LEN + 1))] {
            assert!(lookup_active_unique_equality_batch(&db, &unique, &[values[0].clone(), invalid]).await.is_err());
        }
        for definition in [
            crate::config::SecondaryIndexDefinition::node_equality("Other", "key").unwrap(),
            crate::config::SecondaryIndexDefinition::node_range("Other", "rank").unwrap(),
        ] {
            let handle = super::super::tests::active_read_handle(&db, definition).await;
            assert!(lookup_active_unique_equality_batch(&db, &handle, &values)
                .await
                .is_err());
        }
        db.close().await.unwrap();
    }

    pub(super) async fn put_v3_equality_entry(
        db: &slatedb::Db,
        handle: &ActiveIndexHandle,
        value: &str,
        entity_id: u64,
    ) {
        let definition = handle.secondary_definition().unwrap();
        let lane = definition_lane(definition);
        let entity_id = IndexEntityId::new(entity_id);
        let EqualityValueProjection::Indexed(value) =
            project_equality_value(&PropertyValue::String(value.to_string()))
        else {
            unreachable!("string fixture is indexable")
        };
        let key = IndexKey::Data {
            scope: handle.scope(),
            kind: ScopedKey::SecondaryEntry(
                SecondaryEntryKey::try_new(
                    handle.index_id(),
                    handle.generation(),
                    lane,
                    CanonicalSecondaryValue::equality(value),
                    Some(entity_id),
                )
                .unwrap(),
            ),
        }
        .to_bytes();
        db.put(
            key,
            encode_secondary_entry(&SecondaryEntryValue {
                index_id: handle.index_id(),
                generation: handle.generation(),
                lane,
                entity_id,
            }),
        )
        .await
        .unwrap();
    }

    async fn put_v4_equality_bitmap(
        db: &slatedb::Db,
        handle: &ActiveIndexHandle,
        value: &str,
        entity_ids: impl IntoIterator<Item = u64>,
    ) {
        let definition = handle.secondary_definition().unwrap();
        let EqualityValueProjection::Indexed(value) =
            project_equality_value(&PropertyValue::String(value.to_string()))
        else {
            unreachable!("string fixture is indexable")
        };
        let key = secondary_entry_key(
            handle.scope(),
            handle.index_id(),
            handle.generation(),
            definition,
            CanonicalSecondaryValue::equality(value),
            IndexEntityId::initial(),
        )
        .unwrap();
        db.put(
            key,
            SecondaryEqualityBitmapValue::new(roaring::RoaringTreemap::from_iter(entity_ids))
                .encode(),
        )
        .await
        .unwrap();
    }

    struct FailingRows;

    #[tokio::test]
    async fn legacy_equality_union_null_candidates_include_v3_entries() {
        crate::index_lifecycle::secondary::EqualityReadObserver::default()
            .scope(async {
                let db = super::super::tests::test_db("secondary-legacy-null-candidates").await;
                let handle = super::super::tests::active_read_handle(
                    &db,
                    crate::config::SecondaryIndexDefinition::node_equality("User", "email")
                        .unwrap(),
                )
                .await;
                // Entities 1 and 2 are held only by deployed V3 entries, 3 by a V4
                // bitmap; 4 and 5 carry the label and no lane entry.
                put_v3_equality_entry(&db, &handle, "shared", 1).await;
                put_v3_equality_entry(&db, &handle, "other", 2).await;
                put_v4_equality_bitmap(&db, &handle, "shared", [3]).await;
                // The label row as a current store files it, and as a V2/V3
                // store does: the `$label` equality row.
                db.put(
                    DataKey::Data {
                        scope: handle.scope(),
                        kind: DataKeyKind::PropertyIndex(
                            crate::encoding::indexes::PropertyIndexKey::NodeLabel(
                                crate::encoding::indexes::label::NodeLabelKey::new(
                                    crate::encoding::indexes::label::LabelIdentity::new("User")
                                        .unwrap(),
                                ),
                            ),
                        ),
                    }
                    .to_bytes(),
                    crate::search::encode_roaring_treemap(&roaring::RoaringTreemap::from_iter(
                        1..=5,
                    )),
                )
                .await
                .unwrap();
                let transaction = db.begin(slatedb::IsolationLevel::Snapshot).unwrap();
                for id in 1..=5 {
                    crate::search::add_to_legacy_node_label_index_scoped(
                        &transaction,
                        "User",
                        id,
                        handle.scope(),
                    )
                    .unwrap();
                }
                transaction.commit().await.unwrap();
                let label = UnindexedLabel {
                    scope: handle.scope(),
                    kind: IndexElementKind::Node,
                    label: "User",
                    property: "email",
                };

                for reads in [LabelLaneReads::Concurrent, LabelLaneReads::Sequential] {
                    reset_equality_read_metrics();
                    assert_eq!(
                        unindexed_label_rows(
                            &db,
                            label,
                            ReaderStorageCompatibility::LegacyEqualityUnion,
                            Some(&handle),
                            None,
                            reads,
                            &|| Ok(()),
                        )
                        .await
                        .unwrap(),
                        roaring::RoaringTreemap::from_iter([4, 5])
                    );
                    // The V4 bitmaps and the V3 entries are one scan each.
                    assert_eq!(equality_read_metrics().scans, 2);
                }
                assert_eq!(
                    unindexed_label_rows(
                        &db,
                        label,
                        ReaderStorageCompatibility::Current,
                        Some(&handle),
                        None,
                        LabelLaneReads::Concurrent,
                        &|| Ok(()),
                    )
                    .await
                    .unwrap(),
                    roaring::RoaringTreemap::from_iter([1, 2, 4, 5])
                );
                // A wide `within` narrows the label rows outside the lane.
                let wide =
                    roaring::RoaringTreemap::from_iter(2..=DIRECT_UNINDEXED_VERIFICATION_ROWS + 2);
                assert_eq!(
                    unindexed_label_rows(
                        &db,
                        label,
                        ReaderStorageCompatibility::LegacyEqualityUnion,
                        Some(&handle),
                        Some(&wide),
                        LabelLaneReads::Concurrent,
                        &|| Ok(()),
                    )
                    .await
                    .unwrap(),
                    roaring::RoaringTreemap::from_iter([4, 5])
                );
                // A small `within` is every candidate as it is: neither the label
                // nor the lane is read, and verification drops what does not match.
                reset_equality_read_metrics();
                let small = roaring::RoaringTreemap::from_iter([2, 4, 9]);
                assert_eq!(
                    unindexed_label_rows(
                        &db,
                        label,
                        ReaderStorageCompatibility::LegacyEqualityUnion,
                        Some(&handle),
                        Some(&small),
                        LabelLaneReads::Concurrent,
                        &|| Ok(()),
                    )
                    .await
                    .unwrap(),
                    small
                );
                assert_eq!(
                    equality_read_metrics(),
                    SecondaryEqualityReadMetrics::default()
                );
                assert_eq!(
                    unindexed_label_rows(
                        &db,
                        label,
                        ReaderStorageCompatibility::Current,
                        None,
                        None,
                        LabelLaneReads::Concurrent,
                        &|| Ok(()),
                    )
                    .await
                    .unwrap(),
                    roaring::RoaringTreemap::from_iter(1..=5)
                );

                // An expired request stops the lane scan before its first row, and
                // verification before its next record batch.
                let expired = || Err(crate::HelixDbError::QueryDeadlineExceeded);
                assert!(matches!(
                    unindexed_label_rows(
                        &db,
                        label,
                        ReaderStorageCompatibility::LegacyEqualityUnion,
                        Some(&handle),
                        None,
                        LabelLaneReads::Sequential,
                        &expired,
                    )
                    .await,
                    Err(crate::HelixDbError::QueryDeadlineExceeded)
                ));
                let checks = core::sync::atomic::AtomicUsize::new(0);
                let one_batch = || match checks.fetch_add(1, core::sync::atomic::Ordering::Relaxed)
                {
                    0 => Ok(()),
                    _ => Err(crate::HelixDbError::QueryDeadlineExceeded),
                };
                reset_equality_read_metrics();
                let three_batches = roaring::RoaringTreemap::from_iter(
                    1..=2 * helix_planner::cost::RECORD_BATCH_ROWS + 1,
                );
                assert!(matches!(
                    verified_unindexed_rows(&db, label, three_batches, |_| true, &one_batch, None)
                        .await,
                    Err(crate::HelixDbError::QueryDeadlineExceeded)
                ));
                assert_eq!(
                    equality_read_metrics().graph_reads,
                    helix_planner::cost::RECORD_BATCH_ROWS
                );
                db.close().await.unwrap();
            })
            .await;
    }

    #[tokio::test]
    async fn legacy_equality_reads_union_v3_entries_and_v4_bitmaps_without_duplicates() {
        let db = super::super::tests::test_db("secondary-exact-legacy-equality-union").await;
        let handle = super::super::tests::active_read_handle(
            &db,
            crate::config::SecondaryIndexDefinition::node_equality("User", "email").unwrap(),
        )
        .await;
        put_v3_equality_entry(&db, &handle, "shared", 1).await;
        put_v3_equality_entry(&db, &handle, "shared", 2).await;
        put_v3_equality_entry(&db, &handle, "other", 4).await;
        put_v4_equality_bitmap(&db, &handle, "shared", [2, 3]).await;

        let shared = PropertyValue::String("shared".to_string());
        assert_eq!(
            lookup_active_equality_point_literal_with_compatibility(
                &db,
                &handle,
                &shared,
                ReaderStorageCompatibility::LegacyEqualityUnion,
            )
            .await
            .unwrap(),
            roaring::RoaringTreemap::from_iter([1, 2, 3])
        );
        assert_eq!(
            lookup_active_equality_point_literal_with_compatibility(
                &db,
                &handle,
                &shared,
                ReaderStorageCompatibility::Current,
            )
            .await
            .unwrap(),
            roaring::RoaringTreemap::from_iter([2, 3])
        );
        assert_eq!(
            lookup_active_equality_literal_batch_with_compatibility(
                &db,
                &handle,
                &[shared, PropertyValue::String("other".to_string())],
                ReaderStorageCompatibility::LegacyEqualityUnion,
            )
            .await
            .unwrap(),
            roaring::RoaringTreemap::from_iter([1, 2, 3, 4])
        );
        db.close().await.unwrap();
    }

    #[async_trait]
    impl ExactRangeRows for FailingRows {
        async fn next_exact(
            &mut self,
        ) -> std::result::Result<Option<slatedb::KeyValue>, slatedb::Error> {
            Err(slatedb::Error::unavailable(
                "injected exact iterator failure".to_string(),
            ))
        }
    }

    #[tokio::test]
    async fn exact_range_row_contract_propagates_iterator_failure() {
        let db = super::super::tests::test_db("secondary-exact-iterator-error").await;
        let handle = super::super::tests::active_read_handle(
            &db,
            crate::config::SecondaryIndexDefinition::node_range("User", "rank").unwrap(),
        )
        .await;
        let definition = handle.secondary_definition().unwrap();
        assert!(consume_active_range_rows(
            &db,
            &handle,
            definition,
            StorageRangeIndexDirection::Asc,
            definition_lane(definition),
            FailingRows,
            None,
            None,
            &[],
            ExactRangeOwners::default(),
            &UnobservedRangeScan,
        )
        .await
        .is_err());
        assert!(consume_active_range_rows(
            &db,
            &handle,
            definition,
            StorageRangeIndexDirection::Asc,
            definition_lane(definition),
            FailingRows,
            None,
            None,
            &[],
            ExactRangeCount::default(),
            &UnobservedRangeScan,
        )
        .await
        .is_err());
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn exact_equality_literals_reject_non_indexed_values_and_preserve_size_errors() {
        let db = super::super::tests::test_db("secondary-exact-equality-values").await;
        let handle = super::super::tests::active_read_handle(
            &db,
            crate::config::SecondaryIndexDefinition::node_equality("User", "value").unwrap(),
        )
        .await;

        for value in [
            PropertyValue::Null,
            PropertyValue::F64(f64::NAN),
            PropertyValue::Array(Vec::new()),
        ] {
            assert!(matches!(
                lookup_active_equality_point_literal(&db, &handle, &value).await,
                Err(HelixDbError::IndexCatalogCorruption(_))
            ));
            assert!(matches!(
                lookup_active_equality_literal_batch(
                    &db,
                    &handle,
                    &[PropertyValue::String("indexed".to_string()), value],
                )
                .await,
                Err(HelixDbError::IndexCatalogCorruption(_))
            ));
        }

        let oversized = PropertyValue::String("x".repeat(
            crate::encoding::v2::values::property::equality_index_value::MAX_EQUALITY_CANONICAL_LEN
                + 1,
        ));
        assert!(matches!(
            lookup_active_equality_point_literal(&db, &handle, &oversized).await,
            Err(HelixDbError::SecondaryIndexValue(
                SecondaryIndexValueError::EncodedKeyTooLarge { .. }
            ))
        ));
        assert!(matches!(
            lookup_active_equality_literal_batch(
                &db,
                &handle,
                &[PropertyValue::String("indexed".to_string()), oversized],
            )
            .await,
            Err(HelixDbError::SecondaryIndexValue(
                SecondaryIndexValueError::EncodedKeyTooLarge { .. }
            ))
        ));
        db.close().await.unwrap();
    }
}
