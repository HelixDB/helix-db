//! SimHash: the 64-bit locality-sensitive code that is part of every vector's
//! key, and from which a cosine search predicts scores before it loads vectors.
//!
//! - `hasher`: the [`SimHash`] value, the [`SimHasher`] projections and the
//!   hash loop.
//! - `registry`: the bounded registry that shares one [`SimHasher`] per
//!   identity.
//! - `rows`: [`SimHashCache`], transactional access to the dedicated rows.
//!
//! The stored row, seed, algorithm version and hyperplane derivation are
//! defined in `crate::encoding::v2::values::indexes::vector::simhash`.

mod hasher;
pub(crate) mod registry;
mod rows;

pub use crate::vector_model::parameters::DEFAULT_SIMHASH_COLLISION_THRESHOLD;
pub use hasher::{SimHash, SimHashError, SimHasher};
pub(crate) use registry::{SimHashIdentity, SimHasherRegistry, SimHasherRegistryLimits};
pub use rows::SimHashCache;
