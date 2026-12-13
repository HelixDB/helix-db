//! Retired text-index storage formats.

pub(crate) mod live_state;
pub(crate) mod manifest;
pub(crate) mod storage_keys;
#[cfg(any(test, feature = "fuzzing"))]
pub(crate) mod version_counter;
