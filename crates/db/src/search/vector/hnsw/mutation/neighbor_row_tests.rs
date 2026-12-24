use super::super::test_fixtures::neighbors;
use super::*;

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
