//! Planner catalog contracts.
//!
//! Catalog inputs are immutable snapshots consumed by planning rules. The
//! modules are layered from primitive typed keys through metadata and finally
//! the snapshot builder API:
//!
//! - `element`: node/edge and search-kind enums.
//! - `property`: typed `(label, property)` keys for equality/range indexes.
//! - `search`: typed search-index keys and tenant scoping.
//! - `substring`: typed substring-index keys, sources and metadata.
//! - `metadata`: physical index metadata stored in the snapshot.
//! - `snapshot`: the immutable index catalog seen by the optimizer.
//!
//! The public surface is re-exported from this module so callers can continue
//! to depend on `helix_planner::catalog`.

mod element;
mod metadata;
mod property;
mod search;
pub(crate) mod serde_hash_map;
mod snapshot;
mod substring;

pub use element::{ElementKind, SearchIndexKind};
pub use metadata::{
    EdgeEqualityIndexMeta, EdgeRangeIndexMeta, IndexUniqueness, NodeEqualityIndexMeta,
    NodeRangeIndexMeta, TextIndexMeta, VectorIndexMeta,
};
pub use property::{
    ScopedPropertyDirectionKey, ScopedPropertyDirectionKeyView, ScopedPropertyKey,
    ScopedPropertyKeyView,
};
pub use search::{EdgeSearchIndexKey, NodeSearchIndexKey, SearchIndexKey, SearchIndexScope};
pub use snapshot::IndexCatalogSnapshot;
pub use substring::{SubstringIndexKey, SubstringIndexMeta, SubstringSource, ALL_STRINGS_PROPERTY};

#[cfg(test)]
mod tests;
