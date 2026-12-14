//! Numerically stable cosine distance implementation for validated vectors.

use std::fmt;

use bytemuck::{Pod, Zeroable};

use crate::search::vector::{
    distance::Distance, item::Item, spaces::simple, unaligned_vector::UnalignedVector,
};

/// Relative half-width per component of the interval [`fast_norm`] proves
/// contains the reference norm: `16 * 2^-53 = 2^-49`. Derived in [`fast_norm`].
const NORM_TOLERANCE_PER_COMPONENT: f64 = 8.0 * f64::EPSILON;

/// Computes an L2 norm without overflowing or underflowing the sum of squares.
///
/// This is the reference norm: its rounded value is stored in every cosine row
/// header and re-derived on decode, so [`Cosine::norm_no_header`] must return
/// exactly `scaled_l2_norm(v).min(f64::from(f32::MAX)) as f32` for every input.
fn scaled_l2_norm(vector: &UnalignedVector<f32>) -> f64 {
    let mut scale = 0.0f64;
    let mut scaled_sum = 1.0f64;

    for component in vector.iter() {
        let magnitude = f64::from(component.abs());
        if magnitude == 0.0 {
            continue;
        }
        if scale < magnitude {
            let ratio = scale / magnitude;
            scaled_sum = 1.0 + scaled_sum * ratio * ratio;
            scale = magnitude;
        } else {
            let ratio = magnitude / scale;
            scaled_sum += ratio * ratio;
        }
    }

    if scale == 0.0 {
        0.0
    } else {
        scale * scaled_sum.sqrt()
    }
}

/// Return the reference norm's f32 bits from the vectorised f64 sum of
/// squares, or `None` when the fast result cannot prove which f32 the
/// reference rounds to.
///
/// Let `u = 2^-53`, `n` the component count, `R` the exact norm, and
/// `f(x) = x.min(f32::MAX as f64) as f32`. `f` is monotone non-decreasing
/// (`min` and round-to-nearest both are), so if `f(low)` and `f(high)` have the
/// same bits and the reference value lies in `[low, high]`, the reference
/// rounds to those bits too. This also covers the `f32::MAX` clamp and the
/// subnormal f32 range without special cases.
///
/// Neither computation can overflow or underflow for finite input: f32 squares
/// lie in `[2^-298, 2^256]`, partial sums stay below `n * 2^256`, and the
/// reference's ratios stay at or above `2^-277`, all inside the normal f64
/// range. Every rounding is therefore a relative factor in `[1 - u, 1 + u]`,
/// and because every term is non-negative, per-term factors bound the total:
///
/// * Fast: squares are exact and each term passes through at most `n - 1`
///   additions in any grouping (so every SIMD kernel is covered); `sqrt` halves
///   that and rounds once: `fast = R * (1 + u)^±((n + 1) / 2)`.
/// * Reference: a term costs at most 4 roundings to form (`ratio` twice through
///   the square, `ratio * ratio`, the add) and at most 5 per later component (a
///   rescale's ratio twice, two multiplies and the `1.0 +`; a plain step's add),
///   so the scaled sum carries `(1 + u)^±(5n - 1)`; `sqrt` and the multiply by
///   the exact `scale` give `R * (1 + u)^±((5n + 3) / 2)`.
///
/// So `reference / fast` lies in `[((1 - u) / (1 + u))^k, ((1 + u) / (1 - u))^k]`
/// with `k = 3n + 2 <= 3(n + 1)`, i.e. within `[1 - 2ku, exp(2ku / (1 - u))]`.
/// While `y = 2ku / (1 - u) <= 1`, `exp(y) - 1 <= (e - 1) y`, so the reference
/// is within a relative `10.6 (n + 1) u` of `fast`. The tolerance
/// `T = 16 (n + 1) u` leaves more than `5 (n + 1) u` of slack for the roundings
/// in forming `fast * T` and `fast ± tolerance`. Once `y > 1`, `T > 2.6`,
/// `fast - tolerance` is negative and its f32 carries the sign bit while
/// `high` does not, so the guard rejects; the proof holds for every `n`.
/// In practice `T` is about `2.7e-12` at 1536 dimensions against an f32
/// relative spacing of at least `6e-8`, so rejection is rare.
///
/// Non-finite input yields a non-finite `fast` and is rejected rather than
/// reasoned about. A zero vector gives `fast = tolerance = +0.0`, matching the
/// reference's `+0.0`.
fn fast_norm(vector: &UnalignedVector<f32>) -> Option<f32> {
    let clamp_to_f32 = |norm: f64| norm.min(f64::from(f32::MAX)) as f32;
    let fast = simple::squared_l2_norm(vector).sqrt();
    let tolerance = fast * (vector.len() as f64 + 1.0) * NORM_TOLERANCE_PER_COMPONENT;
    let low = clamp_to_f32(fast - tolerance);
    let high = clamp_to_f32(fast + tolerance);
    (fast.is_finite() && low.to_bits() == high.to_bits()).then_some(low)
}

/// Computes the fallback cosine score in f64 when the f32 fast path is unsafe.
fn stable_half_cosine(p: &UnalignedVector<f32>, q: &UnalignedVector<f32>) -> f32 {
    assert_eq!(
        p.len(),
        q.len(),
        "cosine distance requires equal vector dimensions"
    );

    let p_norm = scaled_l2_norm(p);
    let q_norm = scaled_l2_norm(q);
    if p_norm == 0.0 || q_norm == 0.0 {
        return f32::NAN;
    }

    let dot = p
        .iter()
        .zip(q.iter())
        .map(|(left, right)| f64::from(left) * f64::from(right))
        .sum::<f64>();
    let cosine = (dot / (p_norm * q_norm)).clamp(-1.0, 1.0);
    ((1.0 - cosine) * 0.5) as f32
}

/// The Cosine similarity is a measure of similarity between two
/// non-zero vectors defined in an inner product space. Cosine similarity
/// is the cosine of the angle between the vectors.
#[derive(Debug, Clone)]
pub enum Cosine {}

/// The header of Cosine item nodes.
#[repr(C)]
#[derive(Pod, Zeroable, Clone, Copy)]
pub struct NodeHeaderCosine {
    norm: f32,
}
impl fmt::Debug for NodeHeaderCosine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NodeHeaderCosine")
            .field("norm", &format!("{:.4}", self.norm))
            .finish()
    }
}

impl Distance for Cosine {
    type Header = NodeHeaderCosine;
    type VectorCodec = f32;

    fn name() -> &'static str {
        "cosine"
    }

    fn new_header(vector: &UnalignedVector<Self::VectorCodec>) -> Self::Header {
        NodeHeaderCosine {
            norm: Self::norm_no_header(vector),
        }
    }

    #[inline(always)]
    fn distance(p: &Item<Self>, q: &Item<Self>) -> f32 {
        let pn = p.header.norm;
        let qn = q.header.norm;
        let pq = simple::dot_product(&p.vector, &q.vector);
        let pnqn = pn * qn;
        if pn > 0.0
            && qn > 0.0
            && pn != f32::MAX
            && qn != f32::MAX
            && pnqn.is_normal()
            && pq.is_finite()
        {
            let cos = pq / pnqn;
            let cos = cos.clamp(-1.0, 1.0);
            // cos is [-1; 1]
            // cos =  0. -> 0.5
            // cos = -1. -> 1.0
            // cos =  1. -> 0.0
            (1.0 - cos) / 2.0
        } else {
            stable_half_cosine(&p.vector, &q.vector)
        }
    }

    /// Return the stored cosine norm, bit-identical to the reference
    /// `scaled_l2_norm(v).min(f64::from(f32::MAX)) as f32`.
    ///
    /// The vectorised [`fast_norm`] answers almost every vector; the few whose
    /// norm sits within its proven error bound of an f32 rounding boundary fall
    /// back to the reference loop.
    ///
    /// ```
    /// use db::search::vector::distance::{Cosine, Distance};
    /// use db::search::vector::unaligned_vector::UnalignedVector;
    ///
    /// let vector = UnalignedVector::from_slice(&[3.0_f32, 4.0]);
    /// assert_eq!(Cosine::norm_no_header(&vector), 5.0);
    /// let huge = UnalignedVector::from_slice(&[f32::MAX, f32::MAX]);
    /// assert_eq!(Cosine::norm_no_header(&huge), f32::MAX);
    /// ```
    fn norm_no_header(v: &UnalignedVector<Self::VectorCodec>) -> f32 {
        fast_norm(v).unwrap_or_else(|| scaled_l2_norm(v).min(f64::from(f32::MAX)) as f32)
    }
}

#[cfg(test)]
mod tests;
