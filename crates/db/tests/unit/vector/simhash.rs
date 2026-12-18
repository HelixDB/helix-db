//! Production contracts for transactional SimHash rows.
//!
//! This child module exercises compatibility and scoped cache
//! construction, descriptor-bound registry admission, current f32 hashing,
//! measured writes, typed reads, corruption rejection, and deletion. It uses
//! the deployed dedicated SimHash key and value codecs without adding a format.

use std::num::{NonZeroU16, NonZeroUsize};
use std::sync::Arc;

use bytes::Bytes;
use slatedb::object_store::memory::InMemory;
use slatedb::{Db, IsolationLevel};

use super::*;
use crate::encoding::keys::scope::{DataScope, TenantId};
use crate::encoding::v2::keys::indexes::vector::{VectorKey, VectorSimHashKey};
use crate::search::vector;
use crate::search::vector::simhash::SimHasherRegistryLimits;
use crate::search::vector::{VectorDimension, VectorDistanceMetric};

/// Verifies every fallible cache-construction and descriptor-identity boundary.
#[test]
fn constructor_contracts() {
    let registry = SimHasherRegistry::default();
    assert!(matches!(
        SimHashCache::try_new_scoped_in(1, 0, DataScope::LegacyUnscoped, &registry),
        Err(SimHasherRegistryError::ZeroDimension)
    ));
    let legacy =
        SimHashCache::try_new_scoped_in(1, 3, DataScope::LegacyUnscoped, &registry).unwrap();
    assert!(legacy.simhasher().hash_from_slice(&[1.0, 2.0, 3.0]).is_ok());

    let tenant = TenantId::from_u128(7);
    let scoped =
        SimHashCache::try_new_scoped_in(2, 3, DataScope::Tenant(tenant), &registry).unwrap();
    assert!(scoped.simhasher().hash_from_slice(&[1.0, 2.0, 3.0]).is_ok());

    let bytes = SimHasher::allocation_bytes(3).unwrap();
    let constrained = SimHasherRegistry::new(
        SimHasherRegistryLimits::try_new(bytes.saturating_sub(1), 1).unwrap(),
    );
    assert!(matches!(
        SimHashCache::try_new_scoped_in(4, 3, DataScope::LegacyUnscoped, &constrained),
        Err(SimHasherRegistryError::CandidateExceedsByteLimit { .. })
    ));

    let unknown_version = CURRENT_SIMHASH_ALGORITHM_VERSION + 1;
    let unknown = SimHashIdentity::new(
        NonZeroUsize::new(3).unwrap(),
        CURRENT_SIMHASH_SEED,
        NonZeroU16::new(unknown_version).unwrap(),
    );
    assert!(matches!(
        SimHashCache::try_new_scoped_with_identity(
            5,
            DataScope::LegacyUnscoped,
            unknown,
            &SimHasherRegistry::default(),
        ),
        Err(SimHasherRegistryError::UnsupportedAlgorithmVersion(version))
            if version == unknown_version
    ));

    let degenerate = SimHasher::try_new_with_projection_source(3, || 0.0).unwrap();
    assert!(degenerate
        .hyperplanes()
        .iter()
        .all(|component| *component == 0.0));
    assert_eq!(
        degenerate.hash_from_slice(&[1.0, 2.0, 3.0]).unwrap(),
        SimHash::from_bits(0)
    );
}

/// Verifies missing, present, corrupt, measured, and deleted row transitions.
#[tokio::test]
async fn transaction_contracts() {
    let db = Db::open(
        "production-vector-simhash-contracts",
        Arc::new(InMemory::new()),
    )
    .await
    .unwrap();
    let cache = SimHashCache::try_new_scoped_in(
        11,
        3,
        DataScope::LegacyUnscoped,
        &SimHasherRegistry::default(),
    )
    .unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    assert_eq!(cache.get_counted(&txn, 1).await.unwrap(), (None, 1));
    assert_eq!(cache.get(&txn, 1).await.unwrap(), None);
    let explicit = SimHash::from_bits(0x1234);
    cache.set(&txn, 1, explicit).unwrap();
    assert_eq!(
        cache.get_counted(&txn, 1).await.unwrap(),
        (Some(explicit), 1)
    );

    let computed = cache.compute_and_cache(&txn, 2, &[1.0, 2.0, 3.0]).unwrap();
    assert_eq!(cache.get(&txn, 2).await.unwrap(), Some(computed));
    assert!(matches!(
        cache.compute_and_cache(&txn, 3, &[1.0, 2.0]),
        Err(HelixDbError::InvalidVector(
            vector::VectorValidationError::DimensionMismatch(vector::VectorDimensionMismatch {
                expected: 3,
                actual: 2,
            })
        ))
    ));
    let short = cache.compute_and_cache(&txn, 3, &[1.0, 2.0]).unwrap_err();
    assert_eq!(
        short.to_string(),
        "Invalid vector dimension: expected 3, got 2"
    );
    assert_eq!(short.error_code().as_str(), "invalid_vector_dimension");
    cache.delete(&txn, 1).unwrap();
    assert_eq!(cache.get(&txn, 1).await.unwrap(), None);
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::with_hooks(
        &txn,
        crate::search::vector::seam::VectorSeam::armed(),
    );
    let values = [3.0, 2.0, 1.0];
    let validated = ValidatedMetricVector::try_from_slice(
        &values,
        VectorDistanceMetric::Cosine,
        VectorDimension::try_new(values.len()).unwrap(),
    )
    .unwrap();
    measured.fail_next_write();
    assert!(cache
        .compute_and_cache_measured(&measured, 4, &validated)
        .is_err());
    let measured_hash = cache
        .compute_and_cache_measured(&measured, 4, &validated)
        .unwrap();
    assert_eq!(cache.get(&txn, 4).await.unwrap(), Some(measured_hash));
    let short_values = [3.0, 2.0];
    let validated_short = ValidatedMetricVector::try_from_slice(
        &short_values,
        VectorDistanceMetric::Cosine,
        VectorDimension::try_new(short_values.len()).unwrap(),
    )
    .unwrap();
    assert!(matches!(
        cache.compute_and_cache_measured(&measured, 5, &validated_short),
        Err(HelixDbError::InvalidVector(
            vector::VectorValidationError::DimensionMismatch(vector::VectorDimensionMismatch {
                expected: 3,
                actual: 2,
            })
        ))
    ));
    let short = cache
        .compute_and_cache_measured(&measured, 5, &validated_short)
        .unwrap_err();
    assert_eq!(
        short.to_string(),
        "Invalid vector dimension: expected 3, got 2"
    );
    assert_eq!(short.error_code().as_str(), "invalid_vector_dimension");
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    txn.put(cache.make_simhash_key(6), Bytes::from_static(b"corrupt"))
        .unwrap();
    assert!(matches!(
        cache.get(&txn, 6).await,
        Err(HelixDbError::Encoding(_))
    ));
    txn.rollback();
}

async fn test_db(name: &str) -> Arc<Db> {
    Arc::new(
        Db::open(name, Arc::new(InMemory::new()))
            .await
            .expect("test db should open"),
    )
}

#[test]
fn simhash_cache_reuses_shared_hasher_per_dimension() {
    let registry = SimHasherRegistry::default();
    let [first, second, third] = [(1, 3), (2, 3), (3, 4)].map(|(index_id, dimension)| {
        SimHashCache::try_new_scoped_in(index_id, dimension, DataScope::LegacyUnscoped, &registry)
            .unwrap()
    });
    assert!(Arc::ptr_eq(&first.simhasher, &second.simhasher));
    assert!(!Arc::ptr_eq(&first.simhasher, &third.simhasher));
    assert!(std::ptr::eq(first.simhasher(), first.simhasher.as_ref()));
}

#[test]
fn simhash_cache_builds_legacy_and_tenant_scoped_keys() {
    let registry = SimHasherRegistry::default();
    let legacy =
        SimHashCache::try_new_scoped_in(7, 3, DataScope::LegacyUnscoped, &registry).unwrap();
    let legacy_key = legacy.make_simhash_key(42);
    assert_eq!(
        VectorKey::parse_from_slice(&legacy_key).expect("legacy vector key"),
        VectorKey::SimHash(VectorSimHashKey::new(7, 42))
    );

    let tenant = TenantId::from_ulid_str("0000000000000000000000000A").expect("valid tenant");
    let scoped =
        SimHashCache::try_new_scoped_in(7, 3, DataScope::Tenant(tenant), &registry).unwrap();
    let scoped_key = scoped.make_simhash_key(42);
    assert_eq!(
        DataScope::Tenant(tenant).strip_key(&scoped_key),
        Some(legacy_key.as_ref())
    );
    assert_ne!(scoped_key.as_ref(), legacy_key.as_ref());
}

#[tokio::test]
async fn simhash_cache_computes_reads_and_deletes_transactional_rows() {
    let db = test_db("simhash_cache_lifecycle").await;
    let txn = db
        .begin(IsolationLevel::Snapshot)
        .expect("transaction should open");
    let cache = SimHashCache::try_new_scoped_in(
        7,
        3,
        DataScope::LegacyUnscoped,
        &SimHasherRegistry::default(),
    )
    .unwrap();
    let vector = [0.25, -0.5, 1.0];

    assert_eq!(cache.get_counted(&txn, 42).await.unwrap(), (None, 1));

    let expected = cache.simhasher().hash_from_slice(&vector).unwrap();
    assert_eq!(
        cache.compute_and_cache(&txn, 42, &vector).unwrap(),
        expected
    );
    assert_eq!(
        cache.get_counted(&txn, 42).await.unwrap(),
        (Some(expected), 1)
    );
    assert_eq!(cache.get(&txn, 42).await.unwrap(), Some(expected));
    cache.delete(&txn, 42).unwrap();
    assert_eq!(cache.get(&txn, 42).await.unwrap(), None);
}

#[tokio::test]
async fn simhash_cache_rejects_malformed_persisted_values() {
    let db = test_db("simhash_cache_malformed_value").await;
    let txn = db
        .begin(IsolationLevel::Snapshot)
        .expect("transaction should open");
    let cache = SimHashCache::try_new_scoped_in(
        7,
        3,
        DataScope::LegacyUnscoped,
        &SimHasherRegistry::default(),
    )
    .unwrap();

    txn.put(
        cache.make_simhash_key(42),
        bytes::Bytes::from_static(&[0; 7]),
    )
    .expect("malformed test row should stage");

    assert!(matches!(
        cache.get_counted(&txn, 42).await,
        Err(HelixDbError::Encoding(
            crate::encoding::error::EncodingError::BufferTooShort {
                expected: 8,
                actual: 7,
            }
        ))
    ));
}
