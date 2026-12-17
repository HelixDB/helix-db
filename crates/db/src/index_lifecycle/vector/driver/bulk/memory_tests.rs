use super::*;

/// A build reserves its vectors, the fixed allowance and its write
/// allowance, and a sum past `u64` is the largest request there is.
#[test]
fn a_build_reserves_its_vectors_and_allowances() {
    assert_eq!(build_bytes(700, 0, 0), FIXED_ALLOWANCE_BYTES);
    assert_eq!(build_bytes(700, 10, 5), FIXED_ALLOWANCE_BYTES + 7_005);
    assert_eq!(build_bytes(700, u64::MAX, 5), u64::MAX);
    assert_eq!(build_bytes(700, 10, u64::MAX), u64::MAX);
    assert_eq!(build_bytes(u64::MAX, 2, 0), u64::MAX);
}
