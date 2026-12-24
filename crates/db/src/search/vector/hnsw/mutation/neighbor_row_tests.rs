use slatedb::IsolationLevel;

use super::super::test_fixtures::{
    cached_current_neighbors, cached_original_neighbors, install_clean_test_neighbors,
    install_dirty_test_neighbors, neighbors,
};
use super::*;
use crate::search::vector::distance::Cosine;
use crate::search::vector::test_support;
use crate::search::vector::test_support::{create_test_vector_index, test_inner_db};

#[test]
fn row_identity_preserves_closed_components() {
    let row = NeighborRowId::new(HnswLayer::from_deployed(3), VectorEntityId::Node(42));
    assert_eq!(row.layer().number(), 3);
    assert_eq!(row.entity(), VectorEntityId::Node(42));
}

#[test]
fn staging_and_flushing_preserve_the_first_original() {
    let (first, second, third) = (CacheSequence(0), CacheSequence(1), CacheSequence(2));
    let original = neighbors(1, vec![2]);
    let restaged = neighbors(1, vec![3, 4]);
    let mut cached = CachedNeighbor::clean(original.clone(), first);

    cached.stage(NeighborRowValue::KnownAbsent, second);
    assert_eq!(cached.original(), Some(&original));
    assert_eq!(cached.current(), &NeighborRowValue::KnownAbsent);

    cached.stage(restaged.clone(), third);
    assert_eq!(cached.original(), Some(&original));
    assert_eq!(cached.current(), &restaged);
    assert_eq!(cached.last_touch(), third);

    cached.mark_flushed();
    assert_eq!(cached.original(), None);
    assert_eq!(cached.current(), &restaged);
}

#[test]
fn known_absent_is_distinct_from_an_empty_present_row() {
    let empty = neighbors(7, Vec::new());
    assert_ne!(NeighborRowValue::KnownAbsent, empty);
}

#[test]
fn test_layer0_neighbor_deltas_detects_adds_and_removals() {
    let degree_limit = NeighborDegreeLimit::try_new(3).unwrap();
    let old_neighbors = NeighborSet::try_from_canonical(99, degree_limit, vec![2, 4, 8]).unwrap();
    let new_neighbors = NeighborSet::try_from_canonical(99, degree_limit, vec![4, 8, 16]).unwrap();

    let (removed, added) = VectorIndex::<Cosine>::neighbor_deltas(&old_neighbors, &new_neighbors)
        .unwrap()
        .into_parts();

    assert_eq!(removed, vec![2]);
    assert_eq!(added, vec![16]);
}

#[test]
fn test_stage_neighbors_preserves_first_original_snapshot() {
    let index = test_support::index::<Cosine>("embeddings", 2);
    let key = (0, 42);
    let mut mutation_cache = MutationOpCache::<Cosine>::default();
    install_clean_test_neighbors(&mut mutation_cache, key.0, key.1, vec![1, 2]);

    index
        .stage_neighbors_for_mutation(key.0, key.1, &[1, 2, 3], &mut mutation_cache)
        .unwrap();
    index
        .stage_neighbors_for_mutation(key.0, key.1, &[3, 4], &mut mutation_cache)
        .unwrap();

    assert_eq!(
        cached_original_neighbors(&mutation_cache, key.0, key.1),
        Some([1, 2].as_slice())
    );
    assert_eq!(
        cached_current_neighbors(&mutation_cache, key.0, key.1),
        Some([3, 4].as_slice())
    );
}

#[tokio::test]
async fn staging_neighbors_canonicalizes_order_and_rejects_invalid_sets_without_writes() {
    let db = test_inner_db("stage_neighbors_validates_canonical_set").await;
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let index = test_support::index::<Cosine>("embeddings", 2);
    let mut mutation_cache = MutationOpCache::<Cosine>::with_degree_limits(2, 1).unwrap();

    let unloaded = index
        .stage_neighbors_for_mutation(0, 42, &[3, 2], &mut mutation_cache)
        .unwrap_err();
    assert!(
        matches!(unloaded, HelixDbError::InvariantViolation(message) if message.contains("unloaded"))
    );

    index
        .stage_new_neighbors_for_mutation(0, 42, &[3, 2], &mut mutation_cache)
        .unwrap();
    assert_eq!(
        cached_current_neighbors(&mutation_cache, 0, 42),
        Some([2, 3].as_slice())
    );

    for (layer, owner, invalid) in [(0, 42, vec![2, 2]), (0, 42, vec![42]), (1, 42, vec![2, 3])] {
        let error = index
            .stage_neighbors_for_mutation(layer, owner, &invalid, &mut mutation_cache)
            .unwrap_err();
        assert!(matches!(error, HelixDbError::InvariantViolation(_)));
    }

    assert_eq!(measured.measurement().unwrap().operations(), 0);
    assert_eq!(measured.measurement().unwrap().encoded_bytes(), 0);
}

#[tokio::test]
async fn test_layer0_neighbor_prefetch_loads_missing_rows_into_mutation_cache() {
    let db = test_inner_db("layer0_neighbor_prefetch_loads_rows").await;
    let index = create_test_vector_index(&db, "layer0_neighbor_prefetch_loads_rows_idx").await;

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    {
        let measured = MeasuredVectorTransaction::new(&txn);
        index
            .store_neighbors_layer0(&measured, 3, &[30, 31])
            .await
            .unwrap();
        index
            .store_neighbors_layer0(&measured, 1, &[10])
            .await
            .unwrap();
    }
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let mut mutation_cache = MutationOpCache::<Cosine>::default();
    let fetched = index
        .prefetch_layer0_neighbors_for_mutation(&measured, &[3, 2, 1, 3], &mut mutation_cache)
        .await
        .unwrap();

    assert_eq!(fetched, 3);
    assert_eq!(
        cached_current_neighbors(&mutation_cache, 0, 1),
        Some([10].as_slice())
    );
    assert_eq!(
        cached_current_neighbors(&mutation_cache, 0, 2),
        Some([].as_slice())
    );
    assert!(matches!(
        mutation_cache
            .neighbor(MutationOpCache::<Cosine>::node_row_id(0, 2))
            .map(|cached| cached.current()),
        Some(NeighborRowValue::KnownAbsent)
    ));
    assert_eq!(
        cached_current_neighbors(&mutation_cache, 0, 3),
        Some([30, 31].as_slice())
    );
    assert_eq!(cached_original_neighbors(&mutation_cache, 0, 3), None);

    index
        .stage_neighbors_for_mutation(0, 3, &[30, 31, 32], &mut mutation_cache)
        .unwrap();
    assert_eq!(
        cached_original_neighbors(&mutation_cache, 0, 3),
        Some([30, 31].as_slice())
    );
    assert_eq!(
        cached_current_neighbors(&mutation_cache, 0, 3),
        Some([30, 31, 32].as_slice())
    );
}

#[tokio::test]
async fn test_layer0_neighbor_prefetch_does_not_overwrite_staged_rows() {
    let db = test_inner_db("layer0_neighbor_prefetch_preserves_staged").await;
    let index =
        create_test_vector_index(&db, "layer0_neighbor_prefetch_preserves_staged_idx").await;

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    {
        let measured = MeasuredVectorTransaction::new(&txn);
        index
            .store_neighbors_layer0(&measured, 1, &[10])
            .await
            .unwrap();
        index
            .store_neighbors_layer0(&measured, 2, &[20])
            .await
            .unwrap();
    }
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let mut mutation_cache = MutationOpCache::<Cosine>::default();
    install_dirty_test_neighbors(&mut mutation_cache, 0, 1, vec![98], vec![99]);
    install_dirty_test_neighbors(&mut mutation_cache, 0, 2, vec![87], vec![88]);

    let fetched = index
        .prefetch_layer0_neighbors_for_mutation(&measured, &[1, 2, 3], &mut mutation_cache)
        .await
        .unwrap();

    assert_eq!(fetched, 1);
    assert_eq!(
        cached_current_neighbors(&mutation_cache, 0, 1),
        Some([99].as_slice())
    );
    assert_eq!(
        cached_original_neighbors(&mutation_cache, 0, 1),
        Some([98].as_slice())
    );
    assert_eq!(
        cached_current_neighbors(&mutation_cache, 0, 2),
        Some([88].as_slice())
    );
    assert_eq!(
        cached_original_neighbors(&mutation_cache, 0, 2),
        Some([87].as_slice())
    );
    assert_eq!(
        cached_current_neighbors(&mutation_cache, 0, 3),
        Some([].as_slice())
    );
    assert_eq!(cached_original_neighbors(&mutation_cache, 0, 3), None);
}
