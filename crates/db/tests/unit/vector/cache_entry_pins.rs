//! Pins of the vector cache entry lifecycle through the registry's stable surface.
//!
//! Every scenario drives the registry only through hydration passes, held
//! hydration reservations, read guards, commit fences and retirement, and reads
//! the lifecycle back through resident guards. The pins therefore hold however
//! the entry state machine is represented inside the registry.

use std::sync::Arc;

use bytes::Bytes;
use slatedb::object_store::memory::InMemory;
use slatedb::Db;

use crate::config::VectorIndexDefinition;
use crate::encoding::v2::keys::indexes::vector::{
    VectorKey, VectorMemoryPrefixKey, VectorSimHashKey, VectorUpperVectorKey,
};
use crate::encoding::v2::keys::scope::DataScope;
use crate::encoding::v2::keys::{DataKey, DataKeyKind};
use crate::encoding::v2::values::indexes::vector::simhash::encode_simhash;
use crate::error::Result;
use crate::index_lifecycle::{
    ActiveIndexHandle, IndexGenerationId, IndexId, IndexOperationId, IndexRecordV2, IndexRevision,
    IndexStateTransition, PhysicalGeneration, ValidatedDynamicIndexDefinition,
    VectorGenerationDescriptor, VectorPhysicalIndexId, VectorPhysicalLayout,
};
use crate::search::vector::cache::commit::VectorCacheWriteSet;
use crate::search::vector::cache::hydration::{
    hydrate_active_generations, VectorCacheHydrationBudget, VectorCacheHydrationOutcome,
    VectorCacheSnapshotSource,
};
use crate::search::vector::cache::registry::{
    VectorCacheCommitOutcome, VectorCacheLifecycle, VectorCacheReadGuardError, VectorCacheRegistry,
    VectorCacheRetirement,
};
use crate::search::vector::cache::store::VectorMemoryAdmissionBudget;
use crate::search::vector::{ValidatedVectorGenerationHandle, VectorDistanceMetric};

const SCOPE: DataScope = DataScope::LegacyUnscoped;

async fn raw_db(name: &str) -> Db {
    Db::builder(name, Arc::new(InMemory::new()))
        .build()
        .await
        .expect("pin database opens")
}

/// Matching Active and physical handles of one unpartitioned generation.
fn active_vector(
    index_id: u64,
    physical_index_id: u64,
) -> (ActiveIndexHandle, ValidatedVectorGenerationHandle) {
    let definition = ValidatedDynamicIndexDefinition::try_from(
        VectorIndexDefinition::new_node(
            "Document",
            "embedding",
            3,
            VectorDistanceMetric::Euclidean,
        )
        .expect("pin definition validates"),
    )
    .expect("pin definition converts to V2");
    let ValidatedDynamicIndexDefinition::Vector(vector) = &definition else {
        panic!("pin fixture constructs a vector definition");
    };
    let physical_index_id =
        VectorPhysicalIndexId::new(physical_index_id).expect("pin physical ID is non-zero");
    let descriptor = VectorGenerationDescriptor::for_definition(vector);
    let record = IndexRecordV2::building(
        IndexId::new(index_id).expect("pin index ID is non-zero"),
        definition,
        IndexRevision::initial(),
        PhysicalGeneration::Vector {
            generation: IndexGenerationId::initial(),
            layout: VectorPhysicalLayout::Unpartitioned { physical_index_id },
            descriptor,
        },
        IndexOperationId::new_v4(),
    )
    .expect("pin building record validates")
    .transition(IndexStateTransition::Activate)
    .expect("pin record activates");
    let active = ActiveIndexHandle::try_from_record(SCOPE, &record).expect("pin handle validates");
    let physical =
        ValidatedVectorGenerationHandle::try_from_active_current(&active, physical_index_id)
            .expect("pin physical handle matches its Active descriptor");
    (active, physical)
}

async fn put_upper_vector(db: &Db, physical_index_id: u64, node_id: u64, value: &'static [u8]) {
    let key = DataKey::Data {
        scope: SCOPE,
        kind: DataKeyKind::Vector(VectorKey::UpperVector(VectorUpperVectorKey::new(
            physical_index_id,
            node_id,
        ))),
    }
    .to_bytes();
    db.put(key, Bytes::from_static(value))
        .await
        .expect("pin row writes");
}

async fn hydrate(
    db: &Db,
    registry: &VectorCacheRegistry,
    active: Vec<ActiveIndexHandle>,
) -> Result<VectorCacheHydrationOutcome> {
    hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(db),
        SCOPE,
        active,
        registry,
        VectorCacheHydrationBudget::Unbounded,
        None,
    )
    .await
}

/// The identity's lifecycle as a resident guard reports it; `None` is absent.
fn lifecycle(
    registry: &VectorCacheRegistry,
    handle: &ValidatedVectorGenerationHandle,
) -> Option<VectorCacheLifecycle> {
    match registry.resident_guard_for(handle) {
        Ok(_) => Some(VectorCacheLifecycle::Ready),
        Err(VectorCacheReadGuardError::Absent) => None,
        Err(VectorCacheReadGuardError::Unavailable(lifecycle)) => Some(lifecycle),
        Err(error) => panic!("a resident guard skips currency checks: {error}"),
    }
}

fn reserve(registry: &VectorCacheRegistry, handle: &ValidatedVectorGenerationHandle) -> impl Sized {
    registry.prepare_hydration(handle, VectorMemoryAdmissionBudget::Unbounded)
}

#[tokio::test]
async fn a_held_reservation_makes_passes_skip_its_identity() {
    let db = raw_db("cache-entry-pins-reservations").await;
    let registry = VectorCacheRegistry::default();
    let (active, handle) = active_vector(1, 11);
    put_upper_vector(&db, 11, 1, b"first").await;
    assert_eq!(lifecycle(&registry, &handle), None);
    assert_eq!(registry.estimated_bytes(), 0);

    let initial = reserve(&registry, &handle);
    assert_eq!(
        lifecycle(&registry, &handle),
        Some(VectorCacheLifecycle::Hydrating)
    );
    let duplicate = reserve(&registry, &handle);
    assert_eq!(
        hydrate(&db, &registry, vec![active.clone()]).await.unwrap(),
        VectorCacheHydrationOutcome::Settled
    );
    assert_eq!(
        lifecycle(&registry, &handle),
        Some(VectorCacheLifecycle::Hydrating),
        "a pass never hydrates an identity another owner reserved"
    );
    assert_eq!(registry.estimated_bytes(), 0);
    drop(duplicate);
    assert_eq!(
        lifecycle(&registry, &handle),
        Some(VectorCacheLifecycle::Hydrating),
        "a refused reservation releases nothing"
    );
    drop(initial);
    assert_eq!(
        lifecycle(&registry, &handle),
        Some(VectorCacheLifecycle::Vacant)
    );

    assert_eq!(
        hydrate(&db, &registry, vec![active.clone()]).await.unwrap(),
        VectorCacheHydrationOutcome::Settled
    );
    let first = registry.resident_guard_for(&handle).unwrap();
    assert_eq!(
        first.store().get_upper_vector(1).as_deref(),
        Some(b"first".as_slice())
    );
    assert!(first.store().estimated_bytes() > 0);
    assert_eq!(registry.estimated_bytes(), first.store().estimated_bytes());

    put_upper_vector(&db, 11, 2, b"second").await;
    let refresh = reserve(&registry, &handle);
    assert_eq!(
        lifecycle(&registry, &handle),
        Some(VectorCacheLifecycle::Ready),
        "a reserved refresh keeps the published store readable"
    );
    hydrate(&db, &registry, vec![active.clone()]).await.unwrap();
    assert!(
        Arc::ptr_eq(
            first.store(),
            registry.resident_guard_for(&handle).unwrap().store()
        ),
        "a pass skips an identity whose refresh is reserved elsewhere"
    );
    drop(refresh);
    hydrate(&db, &registry, vec![active]).await.unwrap();
    let second = registry.resident_guard_for(&handle).unwrap();
    assert!(!Arc::ptr_eq(first.store(), second.store()));
    assert!(second.store().get_upper_vector(2).is_some());
    assert!(
        first.store().get_upper_vector(2).is_none(),
        "a retained guard keeps its immutable store"
    );
}

#[tokio::test]
async fn retirement_drains_the_reservation_and_every_reader_then_tombstones() {
    let db = raw_db("cache-entry-pins-retirement").await;
    let registry = VectorCacheRegistry::default();
    let (active, handle) = active_vector(2, 21);
    put_upper_vector(&db, 21, 1, b"cached").await;
    hydrate(&db, &registry, vec![active.clone()]).await.unwrap();
    let reader = registry.resident_guard_for(&handle).unwrap();
    let store = Arc::clone(reader.store());
    let refresh = reserve(&registry, &handle);

    let mut retirement = Box::pin(registry.retire(&handle));
    assert!(futures::poll!(&mut retirement).is_pending());
    assert_eq!(
        lifecycle(&registry, &handle),
        Some(VectorCacheLifecycle::Retiring)
    );
    assert!(matches!(
        registry.read_guard_for(&handle, u64::MAX),
        Err(VectorCacheReadGuardError::Unavailable(
            VectorCacheLifecycle::Retiring
        ))
    ));
    assert_eq!(
        registry.estimated_bytes(),
        0,
        "a retiring store no longer counts as resident"
    );
    assert!(reader.store().get_upper_vector(1).is_some());
    hydrate(&db, &registry, vec![active.clone()]).await.unwrap();
    assert_eq!(
        lifecycle(&registry, &handle),
        Some(VectorCacheLifecycle::Retiring),
        "retirement refuses new reservations"
    );

    drop(reader);
    assert!(
        futures::poll!(&mut retirement).is_pending(),
        "retirement still waits for the reserved refresh"
    );
    drop(refresh);
    assert_eq!(retirement.await, VectorCacheRetirement::ClosedResident);
    assert_eq!(
        lifecycle(&registry, &handle),
        Some(VectorCacheLifecycle::Closed)
    );
    assert_eq!(store.estimated_bytes(), 0, "closing clears the store");
    assert!(store.get_upper_vector(1).is_none());

    hydrate(&db, &registry, vec![active.clone()]).await.unwrap();
    assert_eq!(
        lifecycle(&registry, &handle),
        Some(VectorCacheLifecycle::Closed),
        "the tombstone blocks hydration until it is forgotten"
    );
    assert_eq!(
        registry.retire(&handle).await,
        VectorCacheRetirement::ClosedResident
    );
    assert!(registry.forget_validated_closed(&handle));
    assert_eq!(lifecycle(&registry, &handle), None);
    hydrate(&db, &registry, vec![active]).await.unwrap();
    assert_eq!(
        lifecycle(&registry, &handle),
        Some(VectorCacheLifecycle::Ready)
    );
}

#[tokio::test]
async fn retirement_waits_for_readers_after_the_reservation_drains() {
    let db = raw_db("cache-entry-pins-retirement-order").await;
    let registry = VectorCacheRegistry::default();
    let (active, handle) = active_vector(3, 31);
    put_upper_vector(&db, 31, 1, b"cached").await;
    hydrate(&db, &registry, vec![active]).await.unwrap();
    let reader = registry.resident_guard_for(&handle).unwrap();
    let refresh = reserve(&registry, &handle);

    let mut retirement = Box::pin(registry.retire(&handle));
    assert!(futures::poll!(&mut retirement).is_pending());
    drop(refresh);
    assert!(
        futures::poll!(&mut retirement).is_pending(),
        "retirement still waits for the reader"
    );
    drop(reader);
    assert_eq!(retirement.await, VectorCacheRetirement::ClosedResident);
    assert_eq!(
        lifecycle(&registry, &handle),
        Some(VectorCacheLifecycle::Closed)
    );
}

#[tokio::test]
async fn a_cancelled_retirement_stays_retiring_and_a_retry_closes() {
    let db = raw_db("cache-entry-pins-cancelled-retirement").await;
    let registry = VectorCacheRegistry::default();
    let (active, handle) = active_vector(4, 41);
    put_upper_vector(&db, 41, 1, b"cached").await;
    hydrate(&db, &registry, vec![active.clone()]).await.unwrap();
    let reader = registry.resident_guard_for(&handle).unwrap();

    let mut retirement = Box::pin(registry.retire(&handle));
    assert!(futures::poll!(&mut retirement).is_pending());
    drop(retirement);
    assert_eq!(
        lifecycle(&registry, &handle),
        Some(VectorCacheLifecycle::Retiring),
        "cancellation never reopens the entry"
    );
    hydrate(&db, &registry, vec![active]).await.unwrap();
    assert_eq!(
        lifecycle(&registry, &handle),
        Some(VectorCacheLifecycle::Retiring)
    );
    assert!(reader.store().get_upper_vector(1).is_some());

    drop(reader);
    assert_eq!(
        registry.retire(&handle).await,
        VectorCacheRetirement::ClosedResident
    );
    assert_eq!(
        lifecycle(&registry, &handle),
        Some(VectorCacheLifecycle::Closed)
    );
}

#[tokio::test]
async fn concurrent_retirements_both_close_once_the_reader_drains() {
    let db = raw_db("cache-entry-pins-concurrent-retirement").await;
    let registry = VectorCacheRegistry::default();
    let (active, handle) = active_vector(5, 51);
    put_upper_vector(&db, 51, 1, b"cached").await;
    hydrate(&db, &registry, vec![active]).await.unwrap();
    let reader = registry.resident_guard_for(&handle).unwrap();

    let mut first = Box::pin(registry.retire(&handle));
    let mut second = Box::pin(registry.retire(&handle));
    assert!(futures::poll!(&mut first).is_pending());
    assert!(futures::poll!(&mut second).is_pending());
    drop(reader);
    assert_eq!(
        tokio::join!(first, second),
        (
            VectorCacheRetirement::ClosedResident,
            VectorCacheRetirement::ClosedResident
        )
    );
    assert_eq!(
        lifecycle(&registry, &handle),
        Some(VectorCacheLifecycle::Closed)
    );
}

#[tokio::test]
async fn a_retiring_store_still_evicts_resolved_commits() {
    let db = raw_db("cache-entry-pins-retiring-eviction").await;
    let registry = VectorCacheRegistry::default();
    let (active, handle) = active_vector(6, 61);
    put_upper_vector(&db, 61, 7, b"dirty").await;
    put_upper_vector(&db, 61, 8, b"clean").await;
    hydrate(&db, &registry, vec![active]).await.unwrap();
    let reader = registry.resident_guard_for(&handle).unwrap();
    let writes = VectorCacheWriteSet::default();
    writes.dirty_rows_for(&handle).mark_node_dirty(7);
    let pending = registry
        .prepare_commit(&writes.entries().pop().unwrap())
        .expect("a dirty write set is fenced");

    let mut retirement = Box::pin(registry.retire(&handle));
    assert!(futures::poll!(&mut retirement).is_pending());
    pending
        .resolve(VectorCacheCommitOutcome::MaybeApplied)
        .await;
    assert!(reader.store().get_upper_vector(7).is_none());
    assert!(reader.store().get_upper_vector(8).is_some());
    let store = Arc::clone(reader.store());
    drop(reader);
    assert_eq!(retirement.await, VectorCacheRetirement::ClosedResident);
    assert!(store.get_upper_vector(8).is_none());
}

#[tokio::test]
async fn vacant_hydrating_and_unseen_identities_retire() {
    let registry = VectorCacheRegistry::default();

    let (_, hydrating) = active_vector(7, 71);
    let initial = reserve(&registry, &hydrating);
    let mut retirement = Box::pin(registry.retire(&hydrating));
    assert!(futures::poll!(&mut retirement).is_pending());
    assert_eq!(
        lifecycle(&registry, &hydrating),
        Some(VectorCacheLifecycle::Retiring)
    );
    drop(initial);
    assert_eq!(retirement.await, VectorCacheRetirement::ClosedResident);
    assert_eq!(
        lifecycle(&registry, &hydrating),
        Some(VectorCacheLifecycle::Closed)
    );

    let (_, vacant) = active_vector(8, 81);
    drop(reserve(&registry, &vacant));
    assert_eq!(
        lifecycle(&registry, &vacant),
        Some(VectorCacheLifecycle::Vacant)
    );
    assert_eq!(
        registry.retire(&vacant).await,
        VectorCacheRetirement::ClosedResident
    );
    assert_eq!(
        lifecycle(&registry, &vacant),
        Some(VectorCacheLifecycle::Closed)
    );

    let (_, unseen) = active_vector(9, 91);
    assert_eq!(
        registry.retire(&unseen).await,
        VectorCacheRetirement::ClosedEmpty
    );
    assert_eq!(
        lifecycle(&registry, &unseen),
        Some(VectorCacheLifecycle::Closed)
    );
}

/// A load charges each row's bytes, an index entry per node and SimHash, and a
/// handle per slab chunk it opens: rows sharing a chunk, a row longer than a
/// chunk, an empty row that occupies none, and a row after a full chunk. A
/// bounded pass admits the longest scan prefix (SimHashes first) that fits.
#[tokio::test]
async fn a_load_charges_rows_index_entries_and_opened_chunks() {
    let db = raw_db("cache-entry-pins-charges").await;
    let (active, handle) = active_vector(12, 121);
    let simhash = DataKey::Data {
        scope: SCOPE,
        kind: DataKeyKind::Vector(VectorKey::SimHash(VectorSimHashKey::new(121, 1))),
    }
    .to_bytes();
    db.put(simhash, Bytes::copy_from_slice(&encode_simhash(0x5EED)))
        .await
        .unwrap();
    put_upper_vector(&db, 121, 1, &[1; 10]).await;
    put_upper_vector(&db, 121, 2, &[2; 20_000]).await;
    put_upper_vector(&db, 121, 3, b"").await;
    put_upper_vector(&db, 121, 4, &[4; 5]).await;

    let registry = VectorCacheRegistry::default();
    hydrate(&db, &registry, vec![active.clone()]).await.unwrap();
    assert_eq!(registry.estimated_bytes(), 20_838);
    let guard = registry.resident_guard_for(&handle).unwrap();
    let store = guard.store();
    assert_eq!(store.estimated_bytes(), 20_838);
    assert_eq!(store.get_simhash(1).map(|hash| hash.bits()), Some(0x5EED));
    assert_eq!(store.get_upper_vector(1).as_deref(), Some(&[1; 10][..]));
    assert_eq!(store.get_upper_vector(2).as_deref(), Some(&[2; 20_000][..]));
    assert_eq!(store.get_upper_vector(3).as_deref(), Some(&[][..]));
    assert_eq!(store.get_upper_vector(4).as_deref(), Some(&[4; 5][..]));
    assert_eq!(store.get_upper_vector(5), None);

    let bounded = VectorCacheRegistry::default();
    hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        SCOPE,
        vec![active],
        &bounded,
        VectorCacheHydrationBudget::Bounded(20_608),
        None,
    )
    .await
    .unwrap();
    assert_eq!(bounded.estimated_bytes(), 20_497);
    let guard = bounded.resident_guard_for(&handle).unwrap();
    assert!(guard.store().get_upper_vector(2).is_some());
    assert_eq!(
        guard.store().get_upper_vector(3),
        None,
        "the next row's index entry no longer fits"
    );
    assert_eq!(guard.store().get_upper_vector(4), None);
}

/// The registry keeps no reference to a store it replaced or retired, so the
/// last outside holder frees it.
#[tokio::test]
async fn replaced_and_retired_stores_are_released_by_the_registry() {
    let db = raw_db("cache-entry-pins-release").await;
    let registry = VectorCacheRegistry::default();
    let (active, handle) = active_vector(13, 131);
    put_upper_vector(&db, 131, 1, b"first").await;
    hydrate(&db, &registry, vec![active.clone()]).await.unwrap();
    let replaced = Arc::clone(registry.resident_guard_for(&handle).unwrap().store());

    put_upper_vector(&db, 131, 2, b"second").await;
    hydrate(&db, &registry, vec![active]).await.unwrap();
    let current = Arc::clone(registry.resident_guard_for(&handle).unwrap().store());
    assert!(!Arc::ptr_eq(&replaced, &current));
    assert_eq!(Arc::strong_count(&replaced), 1);
    assert!(
        replaced.get_upper_vector(1).is_some(),
        "a replaced store is never emptied in place"
    );

    registry.retire(&handle).await;
    assert_eq!(Arc::strong_count(&current), 1);
}

/// Kept as found: one target's load error ends the whole pass, so targets
/// sorted after it are not hydrated in that pass.
#[tokio::test]
async fn a_load_error_ends_the_pass_before_later_targets() {
    let db = raw_db("cache-entry-pins-load-error").await;
    let registry = VectorCacheRegistry::default();
    let (corrupt_active, corrupt) = active_vector(10, 101);
    let (later_active, later) = active_vector(11, 111);
    let mut malformed = DataKey::Data {
        scope: SCOPE,
        kind: DataKeyKind::Vector(VectorKey::MemoryPrefix(VectorMemoryPrefixKey::new(101))),
    }
    .to_bytes()
    .to_vec();
    malformed.push(0xFE);
    db.put(malformed, Bytes::from_static(b"malformed"))
        .await
        .unwrap();
    put_upper_vector(&db, 111, 1, b"valid").await;

    assert!(hydrate(
        &db,
        &registry,
        vec![later_active.clone(), corrupt_active.clone()]
    )
    .await
    .is_err());
    assert_eq!(
        lifecycle(&registry, &corrupt),
        Some(VectorCacheLifecycle::Vacant),
        "the failed load releases its reservation unpublished"
    );
    assert_eq!(
        lifecycle(&registry, &later),
        None,
        "the pass ends before the later target"
    );
}
