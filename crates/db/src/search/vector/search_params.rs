//! Query-time parameters of one k-NN search.

use crate::vector_model::parameters::{ResultCount, SearchBeamWidth, VectorParameterError};

/// How many neighbors a k-NN search returns and how widely it looks.
#[derive(Debug, Clone)]
pub struct SearchParams {
    k: ResultCount,
    /// At least `k`.
    ef: SearchBeamWidth,
}

impl SearchParams {
    /// Parameters for the `k` nearest neighbors, with a beam of one and a
    /// quarter `k`, rounded up, and at least 100.
    ///
    /// A beam of exactly `k` loses the last few: the search ends as soon as
    /// its `k` entries look settled.
    ///
    /// # Errors
    /// Fails when `k` is zero.
    pub fn new(k: usize) -> Result<Self, VectorParameterError> {
        let k = ResultCount::try_new(k)?;
        Ok(Self {
            k,
            ef: SearchBeamWidth::try_new(k.get().saturating_add(k.get().div_ceil(4)).max(100), k)?,
        })
    }

    pub const fn k(&self) -> usize {
        self.k.get()
    }

    /// The nearest vectors a search keeps while it looks, always at least
    /// `k`. A wider beam finds more of the true neighbors and reads more
    /// vectors.
    pub const fn ef(&self) -> usize {
        self.ef.get()
    }

    /// Sets the beam to exactly `ef`.
    ///
    /// # Errors
    /// Fails when `ef` is less than `k`.
    pub fn with_ef(mut self, ef: usize) -> Result<Self, VectorParameterError> {
        self.ef = SearchBeamWidth::try_new(ef, self.k)?;
        Ok(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_default_beam_is_one_and_a_quarter_k_and_at_least_a_hundred() {
        for (k, ef) in [
            (1, 100),
            (10, 100),
            (80, 100),
            (81, 102),
            (100, 125),
            (101, 127),
            (1_000, 1_250),
            (usize::MAX, usize::MAX),
        ] {
            let params = SearchParams::new(k).unwrap();
            assert_eq!((params.k(), params.ef()), (k, ef));
        }
        assert!(SearchParams::new(0).is_err());
    }

    #[test]
    fn an_explicit_beam_is_used_as_given() {
        for ef in [10, 11, 99, 100, 5_000] {
            assert_eq!(SearchParams::new(10).unwrap().with_ef(ef).unwrap().ef(), ef);
        }
        assert_eq!(
            SearchParams::new(100).unwrap().with_ef(100).unwrap().ef(),
            100
        );
        assert!(SearchParams::new(100).unwrap().with_ef(99).is_err());
    }
}
