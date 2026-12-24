//! Which neighbors a cosine layer-0 search leaves unread.
//!
//! Reading and scoring a vector costs far more than looking at its SimHash.
//! Before reading a neighbor the search already knows the neighbor's hash,
//! and the score and hash of the expanded node that named it. The cut
//! predicts the neighbor's score as a linear function of those three, fitted
//! by least squares to the vectors the same query has read so far. It skips
//! the neighbor when even that prediction, lowered by [`SPREADS`] residual
//! deviations, is worse than everything the beam holds.
//!
//! The fit is made inside each query, so nothing depends on the data set and
//! nothing is stored or configured. Data whose hashes say little gives a
//! large residual deviation, and the cut then skips little.
//!
//! The fit and its deviation describe the vectors read so far and nothing
//! else. A search that has only seen one tight group knows neither the slope
//! nor the error outside it, and the only link to a better group looks like
//! nothing in the samples. So a neighbor whose terms lie more than
//! [`FAMILIAR`] deviations from theirs is read, whatever its prediction.
//!
//! SimHash signs a vector's projections on random hyperplanes, which says how
//! small its angle to the query is and nothing about its length. So a cut
//! exists only for cosine: [`FittedCut::for_query`] is its one constructor
//! and gives `None` for every other metric.

use std::marker::PhantomData;

use crate::error::HelixDbError;
use crate::search::vector::distance::Distance;
use crate::search::vector::kernel;
use crate::search::vector::simhash::{SimHash, SimHasher};
use crate::search::vector::unaligned_vector::UnalignedVector;
use crate::search::vector::VectorDistanceMetric;

/// Vectors read before predictions are trusted: eight for each fitted term.
const MIN_SAMPLES: f64 = 32.0;
/// Residual deviations a prediction is lowered by before it is compared.
///
/// A trade between speed and recall, set on real embeddings: a larger
/// allowance reads more vectors and finds slightly more true neighbors.
const SPREADS: f64 = 1.75;
/// Deviations of the samples a neighbor's terms may lie from their mean and
/// still be judged by them. Few neighbors of real embeddings lie further, so
/// reading those costs little.
const FAMILIAR: f64 = 5.0;
/// Added to the diagonal per sample. It keeps the system solvable when terms
/// repeat, as when every neighbor so far was named by one node.
const RIDGE: f64 = 1e-6;
/// Terms of one prediction: a constant, the neighbor's hash, the naming
/// node's score and the naming node's hash.
const TERMS: usize = 4;

/// What a search knows about a neighbor before reading its vector.
#[derive(Debug, Clone, Copy)]
pub(super) struct Naming {
    /// The neighbor's hash.
    pub hash: SimHash,
    /// The hash of the expanded node whose list names the neighbor.
    pub from_hash: SimHash,
    /// The score of that node.
    pub from_score: f32,
}

/// The score prediction of one cosine query, refitted as it reads vectors.
pub(super) struct FittedCut<D> {
    /// For each byte of a hash and each value of it, the sum of the query's
    /// eight projections on that byte's hyperplanes, each negated where the
    /// hash bit is unset. The projections are scaled so that the eight sums of
    /// a hash add up to at most one in magnitude.
    agreement: Box<[[f32; 256]; 8]>,
    /// Scores are fitted relative to the entry's.
    origin: f64,
    /// Running sums over the vectors read: their count, the products of every
    /// two terms, the products of each term with the score, and the squared
    /// scores.
    samples: f64,
    products: [[f64; TERMS]; TERMS],
    targets: [f64; TERMS],
    target_square: f64,
    _metric: PhantomData<D>,
}

impl<D: Distance> FittedCut<D> {
    /// The cut of `query`, whose layer-0 search starts from a node scored
    /// `entry_score`, or `None` when hashes cannot predict its scores.
    ///
    /// That is every metric but cosine, for which `hasher` is never asked,
    /// and a query so large that projecting it overflows.
    ///
    /// # Errors
    /// Passes on the failure of `hasher`.
    pub(super) fn for_query<'hasher>(
        hasher: impl FnOnce() -> Result<&'hasher SimHasher, HelixDbError>,
        query: &UnalignedVector,
        entry_score: f32,
    ) -> Result<Option<Self>, HelixDbError> {
        match D::SEMANTICS.metric() {
            VectorDistanceMetric::Cosine => {}
            VectorDistanceMetric::Euclidean | VectorDistanceMetric::Manhattan => return Ok(None),
        }
        let hasher = hasher()?;
        let projections = hasher
            .hyperplanes()
            .chunks_exact(hasher.dimension())
            .map(|plane| {
                f64::from(kernel::dot_product(
                    &UnalignedVector::from_slice(plane),
                    query,
                ))
            })
            .collect::<Vec<_>>();
        let norm = projections
            .iter()
            .map(|projection| projection * projection)
            .sum::<f64>()
            .sqrt();
        if !norm.is_normal() {
            return Ok(None);
        }
        // The absolute values of 64 numbers of unit norm add up to at most
        // eight.
        let scale = 1.0 / (8.0 * norm);
        let mut agreement = Box::new([[0.0_f32; 256]; 8]);
        for (sums, projections) in agreement.iter_mut().zip(projections.chunks_exact(8)) {
            for (byte, sum) in sums.iter_mut().enumerate() {
                *sum = projections
                    .iter()
                    .enumerate()
                    .map(|(bit, projection)| {
                        let signed = if byte >> bit & 1 == 1 {
                            *projection
                        } else {
                            -projection
                        };
                        (signed * scale) as f32
                    })
                    .sum();
            }
        }
        Ok(Some(Self {
            agreement,
            origin: f64::from(entry_score),
            samples: 0.0,
            products: [[0.0; TERMS]; TERMS],
            targets: [0.0; TERMS],
            target_square: 0.0,
            _metric: PhantomData,
        }))
    }

    fn terms(&self, naming: &Naming) -> [f64; TERMS] {
        let agreement = |hash: SimHash| {
            f64::from(
                self.agreement
                    .iter()
                    .zip(hash.bits().to_le_bytes())
                    .map(|(sums, byte)| sums[usize::from(byte)])
                    .sum::<f32>(),
            )
        };
        [
            1.0,
            agreement(naming.hash),
            f64::from(naming.from_score) - self.origin,
            agreement(naming.from_hash),
        ]
    }

    /// Learns from one neighbor whose vector was read and scored.
    pub(super) fn observe(&mut self, naming: &Naming, score: f32) {
        let terms = self.terms(naming);
        let target = f64::from(score) - self.origin;
        self.samples += 1.0;
        self.target_square += target * target;
        for (row, left) in terms.iter().enumerate() {
            self.targets[row] += left * target;
            for (column, right) in terms.iter().enumerate() {
                self.products[row][column] += left * right;
            }
        }
    }

    /// The rule that judges neighbors against a full beam whose worst entry
    /// scores `worst`, or `None` until enough vectors were read to fit it.
    pub(super) fn rule(&self, worst: f32) -> Option<CutRule<'_, D>> {
        if self.samples < MIN_SAMPLES {
            return None;
        }
        // Gauss-Jordan elimination, which turns the identity beside the
        // products into their inverse. The products are a Gram matrix and the
        // ridge makes it positive definite, so no pivot is zero and every
        // weight is finite, whatever the vectors were.
        let mut system = [[0.0_f64; 2 * TERMS]; TERMS];
        for (row, equation) in system.iter_mut().enumerate() {
            equation[..TERMS].copy_from_slice(&self.products[row]);
            equation[row] += RIDGE * self.samples;
            equation[TERMS + row] = 1.0;
        }
        for pivot in 0..TERMS {
            let pivot_row = system[pivot];
            for (row, equation) in system.iter_mut().enumerate() {
                if row == pivot {
                    continue;
                }
                let factor = equation[pivot] / pivot_row[pivot];
                for (value, pivot_value) in equation.iter_mut().zip(&pivot_row).skip(pivot) {
                    *value -= factor * pivot_value;
                }
            }
        }
        let inverse: [[f64; TERMS]; TERMS] = std::array::from_fn(|row| {
            std::array::from_fn(|column| system[row][TERMS + column] / system[row][row])
        });
        let weights = inverse.map(|row| dot(&row, &self.targets));
        debug_assert!(weights.iter().all(|weight| weight.is_finite()));
        // Rounding can take a perfect fit a hair below zero.
        let residual = (self.target_square - dot(&weights, &self.targets)).max(0.0);
        let spread = (residual / (self.samples - TERMS as f64)).sqrt();
        Some(CutRule {
            cut: self,
            weights,
            inverse,
            base: self.origin - SPREADS * spread,
            worst,
        })
    }
}

fn dot(left: &[f64; TERMS], right: &[f64; TERMS]) -> f64 {
    left.iter()
        .zip(right)
        .map(|(left, right)| left * right)
        .sum()
}

/// One fitted prediction, judging the neighbors of one step.
pub(super) struct CutRule<'cut, D> {
    cut: &'cut FittedCut<D>,
    weights: [f64; TERMS],
    /// The inverse of the samples' summed products.
    inverse: [[f64; TERMS]; TERMS],
    /// Added to the weighted terms: the origin less the allowance for error.
    base: f64,
    worst: f32,
}

impl<D: Distance> CutRule<'_, D> {
    /// Whether the neighbor would almost surely not enter the beam.
    pub(super) fn skips(&self, naming: &Naming) -> bool {
        let terms = self.cut.terms(naming);
        // Scores are `f32`, so a prediction is compared as one: a difference
        // no score can hold does not count as worse.
        let lowest = (dot(&self.weights, &terms) + self.base) as f32;
        lowest > self.worst && self.squared_distance(&terms) <= FAMILIAR * FAMILIAR
    }

    /// How far `terms` lie from the samples' mean, in squared deviations of
    /// the samples: their squared Mahalanobis distance.
    fn squared_distance(&self, terms: &[f64; TERMS]) -> f64 {
        // The constant term adds one for every neighbor.
        self.cut.samples * dot(terms, &self.inverse.map(|row| dot(&row, terms))) - 1.0
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/vector/cut.rs"]
mod tests;
