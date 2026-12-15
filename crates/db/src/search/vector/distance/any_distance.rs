//! One value per distance kernel, with the kernel chosen at run time.
//!
//! Code that runs a kernel is generic over [`Distance`], and state that
//! outlives such a call cannot be. It is kept as an [`AnyDistance`], whose
//! variant is the kernel.

use super::{Cosine, Distance, Euclidean, Manhattan};

/// A type with one form per distance kernel, such as "the build session of `D`".
pub trait DistanceFamily {
    /// The family's type for kernel `D`.
    type Of<D: Distance>;
}

/// One value of the family `F`, of whichever kernel its variant names.
///
/// A value held for one kernel cannot be read as another's:
/// [`Self::into_kernel`] gives it back only to the kernel that [`Self::new`]
/// held it for.
///
/// ```text
/// struct Names;
/// impl DistanceFamily for Names {
///     type Of<D: Distance> = &'static str;
/// }
/// let held = AnyDistance::<Names>::new::<Cosine>(Cosine::SEMANTICS.metric().as_str());
/// assert_eq!(held.into_kernel::<Cosine>(), Some("cosine"));
/// ```
///
/// `any_distance_gives_a_value_back_only_to_its_kernel` compiles and runs
/// that example for every pair of kernels.
pub enum AnyDistance<F: DistanceFamily> {
    Cosine(F::Of<Cosine>),
    Euclidean(F::Of<Euclidean>),
    Manhattan(F::Of<Manhattan>),
}

impl<F: DistanceFamily> AnyDistance<F> {
    /// Holds `value` as kernel `D`'s.
    pub(crate) fn new<D: Distance>(value: F::Of<D>) -> Self {
        <D as super::sealed::Sealed>::into_any(value)
    }

    /// Returns the value when it is held as kernel `D`'s.
    pub(crate) fn into_kernel<D: Distance>(self) -> Option<F::Of<D>> {
        <D as super::sealed::Sealed>::from_any(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn any_distance_gives_a_value_back_only_to_its_kernel() {
        struct Names;
        impl DistanceFamily for Names {
            type Of<D: Distance> = &'static str;
        }
        fn held<D: Distance>() -> AnyDistance<Names> {
            AnyDistance::new::<D>(D::SEMANTICS.metric().as_str())
        }
        fn kernels(held: fn() -> AnyDistance<Names>) -> [Option<&'static str>; 3] {
            [
                held().into_kernel::<Cosine>(),
                held().into_kernel::<Euclidean>(),
                held().into_kernel::<Manhattan>(),
            ]
        }

        assert_eq!(kernels(held::<Cosine>), [Some("cosine"), None, None]);
        assert_eq!(kernels(held::<Euclidean>), [None, Some("euclidean"), None]);
        assert_eq!(kernels(held::<Manhattan>), [None, None, Some("manhattan")]);
        assert!(matches!(held::<Cosine>(), AnyDistance::Cosine("cosine")));
        assert!(matches!(
            held::<Euclidean>(),
            AnyDistance::Euclidean("euclidean")
        ));
        assert!(matches!(
            held::<Manhattan>(),
            AnyDistance::Manhattan("manhattan")
        ));
    }
}
