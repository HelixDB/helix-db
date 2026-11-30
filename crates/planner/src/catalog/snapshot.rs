use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use crate::ir::NonEmptyString;

use super::metadata::{
    EdgeEqualityIndexMeta, EdgeRangeIndexMeta, NodeEqualityIndexMeta, NodeRangeIndexMeta,
    TextIndexMeta, VectorIndexMeta,
};
use super::property::{ScopedPropertyDirectionKey, ScopedPropertyKey};
use super::search::{SearchIndexKey, SearchIndexScope};
use super::substring::{SubstringIndexKey, SubstringIndexMeta};

/// Snapshot of known indexes.
///
/// Builder methods accept typed keys and scopes so empty labels, properties,
/// and tenant properties are rejected before the catalog boundary.
///
/// # Examples
///
/// ```
/// use helix_planner::catalog::{
///     ElementKind, IndexCatalogSnapshot, ScopedPropertyKey, SearchIndexKey,
///     SearchIndexScope,
/// };
///
/// let email = ScopedPropertyKey::try_new("User", "email").unwrap();
/// let embedding = SearchIndexKey::try_new(ElementKind::Node, "Doc", "embedding").unwrap();
///
/// let catalog = IndexCatalogSnapshot::default()
///     .with_node_eq(email.clone())
///     .with_vector(embedding.clone(), SearchIndexScope::Unscoped);
///
/// assert!(catalog.node_eq.contains_key(&email));
/// assert_eq!(catalog.vector[&embedding].scope, SearchIndexScope::Unscoped);
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexCatalogSnapshot {
    /// Node equality indexes keyed by `(label, property)`.
    #[serde(with = "super::serde_hash_map")]
    pub node_eq: HashMap<ScopedPropertyKey, NodeEqualityIndexMeta>,
    /// Node range indexes keyed by `(label, property, direction)`.
    #[serde(with = "super::serde_hash_map")]
    pub node_range: HashMap<ScopedPropertyDirectionKey, NodeRangeIndexMeta>,
    /// Edge equality indexes keyed by `(label, property)`.
    #[serde(with = "super::serde_hash_map")]
    pub edge_eq: HashMap<ScopedPropertyKey, EdgeEqualityIndexMeta>,
    /// Edge range indexes keyed by `(label, property, direction)`.
    #[serde(with = "super::serde_hash_map")]
    pub edge_range: HashMap<ScopedPropertyDirectionKey, EdgeRangeIndexMeta>,
    /// Vector indexes.
    #[serde(with = "super::serde_hash_map")]
    pub vector: HashMap<SearchIndexKey, VectorIndexMeta>,
    /// Text indexes.
    #[serde(with = "super::serde_hash_map")]
    pub text: HashMap<SearchIndexKey, TextIndexMeta>,
    /// Substring indexes. A separate map, so text search never binds one.
    #[serde(with = "super::serde_hash_map")]
    pub substring: HashMap<SubstringIndexKey, SubstringIndexMeta>,
}

impl IndexCatalogSnapshot {
    /// Add a node equality index.
    pub fn with_node_eq(mut self, key: ScopedPropertyKey) -> Self {
        self.node_eq.insert(
            key.clone(),
            NodeEqualityIndexMeta::new(NonEmptyString::from_prefixed_display("node_eq:", key)),
        );
        self
    }

    /// Add a node range index.
    pub fn with_node_range(mut self, key: ScopedPropertyDirectionKey) -> Self {
        self.node_range.insert(
            key.clone(),
            NodeRangeIndexMeta::new(NonEmptyString::from_prefixed_display("node_range:", key)),
        );
        self
    }

    /// Add an edge equality index.
    pub fn with_edge_eq(mut self, key: ScopedPropertyKey) -> Self {
        self.edge_eq.insert(
            key.clone(),
            EdgeEqualityIndexMeta::new(NonEmptyString::from_prefixed_display("edge_eq:", key)),
        );
        self
    }

    /// Add an edge range index.
    pub fn with_edge_range(mut self, key: ScopedPropertyDirectionKey) -> Self {
        self.edge_range.insert(
            key.clone(),
            EdgeRangeIndexMeta::new(NonEmptyString::from_prefixed_display("edge_range:", key)),
        );
        self
    }

    /// Add a vector index.
    pub fn with_vector(mut self, key: SearchIndexKey, scope: SearchIndexScope) -> Self {
        self.vector.insert(
            key.clone(),
            VectorIndexMeta::new(NonEmptyString::from_prefixed_display("vector:", key), scope),
        );
        self
    }

    /// Add a text index.
    pub fn with_text(mut self, key: SearchIndexKey, scope: SearchIndexScope) -> Self {
        self.text.insert(
            key.clone(),
            TextIndexMeta::new(NonEmptyString::from_prefixed_display("text:", key), scope),
        );
        self
    }

    /// Add a substring index built with gram scheme V1.
    ///
    /// ```
    /// use helix_planner::catalog::{ElementKind, IndexCatalogSnapshot, SubstringIndexKey};
    ///
    /// let key = SubstringIndexKey::property(ElementKind::Node, "Resource", "payload").unwrap();
    /// let catalog = IndexCatalogSnapshot::default().with_substring(key.clone());
    /// assert_eq!(
    ///     catalog.substring[&key].index_id.as_ref(),
    ///     "substring:node:Resource:payload"
    /// );
    /// assert!(catalog.text.is_empty());
    /// ```
    pub fn with_substring(mut self, key: SubstringIndexKey) -> Self {
        self.substring.insert(
            key.clone(),
            SubstringIndexMeta::new(
                NonEmptyString::from_prefixed_display("substring:", key),
                helix_grep::gram::Scheme::V1,
            ),
        );
        self
    }
}
