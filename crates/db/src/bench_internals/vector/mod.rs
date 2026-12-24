//! Vector benchmark fixtures and the counters the batch benchmark reads.
//!
//! The batch fixture and its counters compile only with `bench-internals`;
//! the memory fixture also compiles in test builds for its own test.

#[cfg(feature = "bench-internals")]
mod batch;
mod memory;
#[cfg(feature = "bench-internals")]
pub(crate) mod telemetry;

#[cfg(feature = "bench-internals")]
pub use batch::{
    VectorBatchBenchmarkCacheLimits, VectorBatchBenchmarkCase, VectorBatchBenchmarkFixture,
    VectorBatchBenchmarkSample, VectorBatchBenchmarkWorkload,
};
pub use memory::{
    VectorMemoryBenchmarkFixture, VectorMemoryBenchmarkShape, VectorMemoryBenchmarkStore,
};
