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
    /// Parameters for the `k` nearest neighbors, with a beam of the larger of
    /// 100 and `k`.
    ///
    /// # Errors
    /// Fails when `k` is zero.
    pub fn new(k: usize) -> Result<Self, VectorParameterError> {
        let k = ResultCount::try_new(k)?;
        Ok(Self {
            k,
            ef: SearchBeamWidth::try_new(k.get().max(100), k)?,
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
    fn test_search_params() {
        let params = SearchParams::new(10).unwrap().with_ef(100).unwrap();
        assert_eq!(params.k(), 10);
        assert_eq!(params.ef(), 100);

        assert!(SearchParams::new(0).is_err());
        assert!(SearchParams::new(100).unwrap().with_ef(50).is_err());
    }
}
