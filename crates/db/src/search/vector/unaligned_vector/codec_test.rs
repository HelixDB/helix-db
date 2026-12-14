use std::borrow::Borrow;

use proptest::collection::vec;
use proptest::prelude::*;

use super::*;

// ── A. from_bytes error paths (SizeMismatch) ────────────────────────────

#[test]
fn f32_from_bytes_size_mismatch() {
    // Invalid: not multiples of 4
    for n in [1, 2, 3, 5, 6, 7, 9] {
        let bytes = vec![0u8; n];
        assert!(
            UnalignedVector::<f32>::from_bytes(&bytes).is_err(),
            "expected SizeMismatch for {n} bytes"
        );
    }
    // Valid: multiples of 4
    for n in [0, 4, 8, 12, 16] {
        let bytes = vec![0u8; n];
        assert!(
            UnalignedVector::<f32>::from_bytes(&bytes).is_ok(),
            "expected Ok for {n} bytes"
        );
    }
}

// ── B. f32 codec edge cases ─────────────────────────────────────────────

#[test]
fn f32_roundtrip_special_values() {
    let specials = [
        f32::NAN,
        f32::INFINITY,
        f32::NEG_INFINITY,
        0.0_f32,
        -0.0_f32,
        f32::MIN_POSITIVE, // smallest positive subnormal
        -f32::MIN_POSITIVE,
    ];
    let encoded = UnalignedVector::<f32>::from_slice(&specials);
    let decoded = encoded.to_vec();

    assert_eq!(specials.len(), decoded.len());
    for (orig, dec) in specials.iter().zip(&decoded) {
        assert_eq!(orig.to_bits(), dec.to_bits(), "bitwise mismatch for {orig}");
    }
}

#[test]
fn f32_roundtrip_empty() {
    let empty: &[f32] = &[];
    let encoded = UnalignedVector::<f32>::from_slice(empty);
    assert_eq!(encoded.len(), 0);
    assert!(encoded.is_empty());
    assert_eq!(encoded.to_vec(), Vec::<f32>::new());
}

// ── D. is_zero tests ────────────────────────────────────────────────────

#[test]
fn f32_is_zero() {
    // All zeros
    let v = UnalignedVector::<f32>::from_slice(&[0.0, 0.0, 0.0]);
    assert!(v.is_zero());

    // -0.0 treated as zero (IEEE 754: -0.0 == 0.0)
    let v = UnalignedVector::<f32>::from_slice(&[-0.0, 0.0, -0.0]);
    assert!(v.is_zero());

    // Non-zero
    let v = UnalignedVector::<f32>::from_slice(&[0.0, 1.0, 0.0]);
    assert!(!v.is_zero());

    // Empty
    let v = UnalignedVector::<f32>::from_slice(&[]);
    assert!(v.is_zero());
}

// ── E. is_empty tests ──────────────────────────────────────────────────

#[test]
fn is_empty_f32() {
    let f32_v = UnalignedVector::<f32>::from_bytes(&[]).unwrap();
    assert!(f32_v.is_empty());
}

// ── G. from_vec equivalence ─────────────────────────────────────────────

#[test]
fn from_vec_equals_from_slice() {
    let data = vec![1.0_f32, -2.0, 3.0, 0.0, -0.5];

    let from_slice = f32::from_slice(&data);
    let from_vec = f32::from_vec(data.clone());
    assert_eq!(from_slice.as_bytes(), from_vec.as_bytes());
}

// ── H. ToOwned / Borrow roundtrip ──────────────────────────────────────

#[test]
fn to_owned_borrow_roundtrip_f32() {
    let original = vec![1.0_f32, -2.5, core::f32::consts::PI, 0.0];
    let encoded = UnalignedVector::<f32>::from_slice(&original);
    let owned: Vec<u8> = (*encoded).to_owned();
    let borrowed: &UnalignedVector<f32> = owned.borrow();
    assert_eq!(encoded.to_vec(), borrowed.to_vec());
}

// ── I. word_size() values ───────────────────────────────────────────────

#[test]
fn word_size_values() {
    assert_eq!(f32::word_size(), 1);
}

// ── K. Property-based tests ────────────────────────────────────────────

proptest! {
    #[test]
    fn f32_roundtrip_arbitrary(
        original in vec(proptest::num::f32::ANY, 0..128)
    ) {
        let encoded = UnalignedVector::<f32>::from_slice(&original);
        let decoded = encoded.to_vec();
        assert_eq!(original.len(), decoded.len());
        for (orig, dec) in original.iter().zip(&decoded) {
            assert_eq!(orig.to_bits(), dec.to_bits(), "bitwise mismatch");
        }
    }

    #[test]
    fn f32_iter_equals_to_vec(
        original in vec(proptest::num::f32::ANY, 0..128)
    ) {
        let encoded = UnalignedVector::<f32>::from_slice(&original);
        let from_iter: Vec<f32> = encoded.iter().collect();
        let from_to_vec = encoded.to_vec();
        assert_eq!(from_iter.len(), from_to_vec.len());
        for (a, b) in from_iter.iter().zip(&from_to_vec) {
            assert_eq!(a.to_bits(), b.to_bits());
        }
    }

    #[test]
    fn f32_from_bytes_from_slice_equivalence(
        original in vec(proptest::num::f32::ANY, 0..128)
    ) {
        let from_slice = UnalignedVector::<f32>::from_slice(&original);
        let bytes = from_slice.as_bytes();
        let from_bytes = UnalignedVector::<f32>::from_bytes(bytes).unwrap();
        assert_eq!(from_slice.to_vec().len(), from_bytes.to_vec().len());
        for (a, b) in from_slice.to_vec().iter().zip(&from_bytes.to_vec()) {
            assert_eq!(a.to_bits(), b.to_bits());
        }
    }
}
