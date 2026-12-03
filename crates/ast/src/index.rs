use helix_ast_arena_derive::ArenaMirror;
use serde::{Deserialize, Serialize};
use std::num::NonZeroUsize;

/// Physical direction for range indexes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default, ArenaMirror)]
#[serde(rename_all = "snake_case")]
pub enum RangeIndexDirection {
    /// Ascending.
    #[default]
    Asc,
    /// Descending.
    Desc,
}

/// Vector distance metric for vector index creation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ArenaMirror)]
#[serde(rename_all = "snake_case")]
pub enum VectorDistanceMetric {
    /// Cosine similarity.
    Cosine,
    /// Euclidean/L2 distance.
    Euclidean,
    /// Manhattan/L1 distance.
    Manhattan,
}

/// Text a substring index covers.
///
/// Serialized as `{"property": "<name>"}` or `"all_strings"`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, ArenaMirror)]
#[serde(rename_all = "snake_case")]
pub enum SubstringIndexSource {
    /// The String value of one property.
    Property(String),
    /// Every String property, joined with newlines: one index serves
    /// substring filters on any String property of the label.
    AllStrings,
}

/// Dynamic index declaration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ArenaMirror)]
#[serde(rename_all = "snake_case")]
pub enum IndexSpec {
    /// Node equality index.
    NodeEquality {
        /// Label scope.
        label: String,
        /// Indexed property.
        property: String,
        /// Unique index.
        #[serde(default)]
        unique: bool,
    },
    /// Node range index.
    NodeRange {
        /// Label scope.
        label: String,
        /// Indexed property.
        property: String,
        /// Direction.
        #[serde(default)]
        direction: RangeIndexDirection,
    },
    /// Edge equality index.
    EdgeEquality {
        /// Label scope.
        label: String,
        /// Indexed property.
        property: String,
        /// Unique index: at most one edge of the label holds each value.
        #[serde(default)]
        unique: bool,
    },
    /// Edge range index.
    EdgeRange {
        /// Label scope.
        label: String,
        /// Indexed property.
        property: String,
        /// Direction.
        #[serde(default)]
        direction: RangeIndexDirection,
    },
    /// Node vector index.
    NodeVector {
        /// Label scope.
        label: String,
        /// Indexed property.
        property: String,
        /// Vector dimension.
        dimension: NonZeroUsize,
        /// Distance metric.
        metric: VectorDistanceMetric,
        /// Optional tenant property.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tenant_property: Option<String>,
    },
    /// Node text index.
    NodeText {
        /// Label scope.
        label: String,
        /// Indexed property.
        property: String,
        /// Optional tenant property.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tenant_property: Option<String>,
    },
    /// Edge vector index.
    EdgeVector {
        /// Label scope.
        label: String,
        /// Indexed property.
        property: String,
        /// Vector dimension.
        dimension: NonZeroUsize,
        /// Distance metric.
        metric: VectorDistanceMetric,
        /// Optional tenant property.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tenant_property: Option<String>,
    },
    /// Edge text index.
    EdgeText {
        /// Label scope.
        label: String,
        /// Indexed property.
        property: String,
        /// Optional tenant property.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tenant_property: Option<String>,
    },
    /// Node substring index: exact substring, grep and regex candidates.
    NodeSubstring {
        /// Label scope.
        label: String,
        /// Indexed text.
        source: SubstringIndexSource,
    },
    /// Edge substring index: exact substring, grep and regex candidates.
    EdgeSubstring {
        /// Label scope.
        label: String,
        /// Indexed text.
        source: SubstringIndexSource,
    },
}

impl IndexSpec {
    /// Node equality index.
    pub fn node_equality(label: impl Into<String>, property: impl Into<String>) -> Self {
        Self::NodeEquality {
            label: label.into(),
            property: property.into(),
            unique: false,
        }
    }

    /// Unique node equality index.
    pub fn node_unique_equality(label: impl Into<String>, property: impl Into<String>) -> Self {
        Self::NodeEquality {
            label: label.into(),
            property: property.into(),
            unique: true,
        }
    }

    /// Node range index.
    pub fn node_range(label: impl Into<String>, property: impl Into<String>) -> Self {
        Self::node_range_with_direction(label, property, RangeIndexDirection::Asc)
    }

    /// Descending node range index.
    pub fn node_range_desc(label: impl Into<String>, property: impl Into<String>) -> Self {
        Self::node_range_with_direction(label, property, RangeIndexDirection::Desc)
    }

    /// Node range index with direction.
    pub fn node_range_with_direction(
        label: impl Into<String>,
        property: impl Into<String>,
        direction: RangeIndexDirection,
    ) -> Self {
        Self::NodeRange {
            label: label.into(),
            property: property.into(),
            direction,
        }
    }

    /// Edge equality index.
    pub fn edge_equality(label: impl Into<String>, property: impl Into<String>) -> Self {
        Self::EdgeEquality {
            label: label.into(),
            property: property.into(),
            unique: false,
        }
    }

    /// Unique edge equality index: at most one edge of the label holds each
    /// non-null value of the property, across every pair of endpoints.
    ///
    /// ```
    /// use helix_ast::index::IndexSpec;
    ///
    /// let spec = IndexSpec::edge_unique_equality("PAID", "event_id");
    /// assert_eq!(
    ///     serde_json::to_value(&spec).unwrap(),
    ///     serde_json::json!({
    ///         "edge_equality": {"label": "PAID", "property": "event_id", "unique": true}
    ///     })
    /// );
    /// // `unique` defaults to false when absent.
    /// let plain: IndexSpec = serde_json::from_value(serde_json::json!({
    ///     "edge_equality": {"label": "PAID", "property": "event_id"}
    /// }))
    /// .unwrap();
    /// assert_eq!(plain, IndexSpec::edge_equality("PAID", "event_id"));
    /// ```
    pub fn edge_unique_equality(label: impl Into<String>, property: impl Into<String>) -> Self {
        Self::EdgeEquality {
            label: label.into(),
            property: property.into(),
            unique: true,
        }
    }

    /// Edge range index.
    pub fn edge_range(label: impl Into<String>, property: impl Into<String>) -> Self {
        Self::edge_range_with_direction(label, property, RangeIndexDirection::Asc)
    }

    /// Descending edge range index.
    pub fn edge_range_desc(label: impl Into<String>, property: impl Into<String>) -> Self {
        Self::edge_range_with_direction(label, property, RangeIndexDirection::Desc)
    }

    /// Edge range index with direction.
    pub fn edge_range_with_direction(
        label: impl Into<String>,
        property: impl Into<String>,
        direction: RangeIndexDirection,
    ) -> Self {
        Self::EdgeRange {
            label: label.into(),
            property: property.into(),
            direction,
        }
    }

    /// Node vector index.
    pub fn node_vector(
        label: impl Into<String>,
        property: impl Into<String>,
        dimension: NonZeroUsize,
        metric: VectorDistanceMetric,
        tenant_property: Option<impl Into<String>>,
    ) -> Self {
        Self::NodeVector {
            label: label.into(),
            property: property.into(),
            dimension,
            metric,
            tenant_property: tenant_property.map(Into::into),
        }
    }

    /// Node text index.
    pub fn node_text(
        label: impl Into<String>,
        property: impl Into<String>,
        tenant_property: Option<impl Into<String>>,
    ) -> Self {
        Self::NodeText {
            label: label.into(),
            property: property.into(),
            tenant_property: tenant_property.map(Into::into),
        }
    }

    /// Edge vector index.
    pub fn edge_vector(
        label: impl Into<String>,
        property: impl Into<String>,
        dimension: NonZeroUsize,
        metric: VectorDistanceMetric,
        tenant_property: Option<impl Into<String>>,
    ) -> Self {
        Self::EdgeVector {
            label: label.into(),
            property: property.into(),
            dimension,
            metric,
            tenant_property: tenant_property.map(Into::into),
        }
    }

    /// Node substring index over one String property.
    ///
    /// ```
    /// use helix_ast::index::IndexSpec;
    ///
    /// let spec = IndexSpec::node_substring("Resource", "payload");
    /// assert_eq!(
    ///     serde_json::to_value(&spec).unwrap(),
    ///     serde_json::json!({
    ///         "node_substring": {"label": "Resource", "source": {"property": "payload"}}
    ///     })
    /// );
    /// ```
    pub fn node_substring(label: impl Into<String>, property: impl Into<String>) -> Self {
        Self::NodeSubstring {
            label: label.into(),
            source: SubstringIndexSource::Property(property.into()),
        }
    }

    /// Edge substring index over one String property.
    pub fn edge_substring(label: impl Into<String>, property: impl Into<String>) -> Self {
        Self::EdgeSubstring {
            label: label.into(),
            source: SubstringIndexSource::Property(property.into()),
        }
    }

    /// Node substring index over every String property of a label.
    ///
    /// ```
    /// use helix_ast::index::IndexSpec;
    ///
    /// let spec = IndexSpec::node_substring_all_strings("Resource");
    /// assert_eq!(
    ///     serde_json::to_value(&spec).unwrap(),
    ///     serde_json::json!({
    ///         "node_substring": {"label": "Resource", "source": "all_strings"}
    ///     })
    /// );
    /// ```
    pub fn node_substring_all_strings(label: impl Into<String>) -> Self {
        Self::NodeSubstring {
            label: label.into(),
            source: SubstringIndexSource::AllStrings,
        }
    }

    /// Edge substring index over every String property of a label.
    ///
    /// ```
    /// use helix_ast::index::IndexSpec;
    ///
    /// let spec = IndexSpec::edge_substring_all_strings("CALLS");
    /// assert_eq!(
    ///     serde_json::to_value(&spec).unwrap(),
    ///     serde_json::json!({
    ///         "edge_substring": {"label": "CALLS", "source": "all_strings"}
    ///     })
    /// );
    /// ```
    pub fn edge_substring_all_strings(label: impl Into<String>) -> Self {
        Self::EdgeSubstring {
            label: label.into(),
            source: SubstringIndexSource::AllStrings,
        }
    }

    /// Edge text index.
    pub fn edge_text(
        label: impl Into<String>,
        property: impl Into<String>,
        tenant_property: Option<impl Into<String>>,
    ) -> Self {
        Self::EdgeText {
            label: label.into(),
            property: property.into(),
            tenant_property: tenant_property.map(Into::into),
        }
    }
}
