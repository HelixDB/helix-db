//! Internal fixtures driven by the `db` benchmarks.
//!
//! Benchmarks are separate crates and cannot reach `cfg(test)` code, so the
//! `bench-internals` feature exposes exactly the fixtures they measure. It is
//! not part of the supported API and no production build enables it. Test
//! builds compile the vector memory fixture too, so its own test runs with
//! the library's.

pub(crate) mod vector;

#[cfg(all(feature = "bench-internals", feature = "index-lifecycle-testing"))]
pub use crate::execution::interpreter::text_transaction_benchmark::{
    run_text_transaction_batch_benchmark_sample, TextTransactionBatchBenchmarkCase,
    TextTransactionBatchBenchmarkSample,
};
#[cfg(feature = "bench-internals")]
pub use crate::index_lifecycle::secondary::hot_path_benchmark::{
    benchmark_million_sequential_id_bitmap, SecondaryEqualityHotPathFixture,
    SecondaryEqualityInsertMode, SecondaryEqualityInsertSample, SecondaryEqualityInspection,
    SecondaryEqualityLookupInspection, SecondaryEqualityMillionBitmapSample,
    SecondaryEqualityReadMode, SecondaryEqualityReadSample,
};
#[cfg(feature = "bench-internals")]
pub use crate::search::text::{
    FtsPrefilterBenchmarkCase, FtsPrefilterBenchmarkFixture, FtsPrefilterBenchmarkLayout,
    FtsPrefilterBenchmarkSample, FtsPrefilterBenchmarkStrategy,
};
#[cfg(feature = "bench-internals")]
pub use vector::{
    VectorBatchBenchmarkCacheLimits, VectorBatchBenchmarkCase, VectorBatchBenchmarkFixture,
    VectorBatchBenchmarkSample, VectorBatchBenchmarkWorkload,
};
pub use vector::{
    VectorMemoryBenchmarkFixture, VectorMemoryBenchmarkShape, VectorMemoryBenchmarkStore,
};
