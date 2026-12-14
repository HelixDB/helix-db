//! Test-only fixtures shared by unit tests and integration test binaries.

// Test-only allocator observation delegates unchanged operations to System.
// Production planner code continues to deny unsafe code.
#[allow(unsafe_code)]
pub(crate) mod allocations;
