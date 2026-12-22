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

/// Text analyzer preset for text index creation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default, ArenaMirror)]
#[serde(rename_all = "snake_case")]
pub enum TextAnalyzerKind {
    /// Simple tokenization with lowercase normalization.
    #[default]
    Standard,
    /// Simple tokenization with lowercase normalization and English stemming.
    StandardStemEn,
    /// Whitespace tokenization with lowercase normalization.
    WhitespaceLowercase,
}

impl TextAnalyzerKind {
    fn is_standard(&self) -> bool {
        matches!(self, Self::Standard)
    }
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
///
/// Every variant rejects fields it does not declare, so a spec never loses a
/// setting it was sent: `{"edge_equality": {.., "unique": true}}` fails with
/// "unknown field" instead of creating a non-unique index. Each index shape
/// has one spelling, and a shape added later is a new variant, which servers
/// that predate it refuse as an unknown variant rather than reading it as an
/// older shape.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ArenaMirror)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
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
    },
    /// Unique edge equality index: at most one edge of the label holds each
    /// non-null value of the property, across every pair of endpoints.
    EdgeUniqueEquality {
        /// Label scope.
        label: String,
        /// Indexed property.
        property: String,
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
        /// Text analyzer preset.
        #[serde(default, skip_serializing_if = "TextAnalyzerKind::is_standard")]
        analyzer: TextAnalyzerKind,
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
        /// Text analyzer preset.
        #[serde(default, skip_serializing_if = "TextAnalyzerKind::is_standard")]
        analyzer: TextAnalyzerKind,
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
        }
    }

    /// Unique edge equality index: at most one edge of the label holds each
    /// non-null value of the property, across every pair of endpoints.
    ///
    /// It is its own variant, so a server that predates it rejects it as an
    /// unknown variant instead of building a non-unique index, and
    /// `edge_equality` takes no `unique` field.
    ///
    /// ```
    /// use helix_ast::index::IndexSpec;
    ///
    /// let spec = IndexSpec::edge_unique_equality("PAID", "event_id");
    /// assert_eq!(
    ///     serde_json::to_value(&spec).unwrap(),
    ///     serde_json::json!({
    ///         "edge_unique_equality": {"label": "PAID", "property": "event_id"}
    ///     })
    /// );
    /// let error = serde_json::from_value::<IndexSpec>(serde_json::json!({
    ///     "edge_equality": {"label": "PAID", "property": "event_id", "unique": true}
    /// }))
    /// .unwrap_err();
    /// assert_eq!(
    ///     error.to_string(),
    ///     "unknown field `unique`, expected `label` or `property`"
    /// );
    /// ```
    pub fn edge_unique_equality(label: impl Into<String>, property: impl Into<String>) -> Self {
        Self::EdgeUniqueEquality {
            label: label.into(),
            property: property.into(),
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
        Self::node_text_with_analyzer(label, property, tenant_property, TextAnalyzerKind::Standard)
    }

    /// Node text index with an explicit analyzer preset.
    pub fn node_text_with_analyzer(
        label: impl Into<String>,
        property: impl Into<String>,
        tenant_property: Option<impl Into<String>>,
        analyzer: TextAnalyzerKind,
    ) -> Self {
        Self::NodeText {
            label: label.into(),
            property: property.into(),
            tenant_property: tenant_property.map(Into::into),
            analyzer,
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
        Self::edge_text_with_analyzer(label, property, tenant_property, TextAnalyzerKind::Standard)
    }

    /// Edge text index with an explicit analyzer preset.
    pub fn edge_text_with_analyzer(
        label: impl Into<String>,
        property: impl Into<String>,
        tenant_property: Option<impl Into<String>>,
        analyzer: TextAnalyzerKind,
    ) -> Self {
        Self::EdgeText {
            label: label.into(),
            property: property.into(),
            tenant_property: tenant_property.map(Into::into),
            analyzer,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        IndexSpec, RangeIndexDirection, SubstringIndexSource, TextAnalyzerKind,
        VectorDistanceMetric,
    };
    use serde::Deserialize;
    use std::num::NonZeroUsize;

    /// `IndexSpec` as servers released before unique edge indexes decode it:
    /// no `EdgeUniqueEquality`, and unknown fields ignored.
    #[allow(dead_code)]
    #[derive(Debug, Deserialize)]
    #[serde(rename_all = "snake_case")]
    enum ReleasedIndexSpec {
        NodeEquality {
            label: String,
            property: String,
            #[serde(default)]
            unique: bool,
        },
        NodeRange {
            label: String,
            property: String,
            #[serde(default)]
            direction: RangeIndexDirection,
        },
        EdgeEquality {
            label: String,
            property: String,
        },
        EdgeRange {
            label: String,
            property: String,
            #[serde(default)]
            direction: RangeIndexDirection,
        },
        NodeVector {
            label: String,
            property: String,
            dimension: NonZeroUsize,
            metric: VectorDistanceMetric,
            #[serde(default)]
            tenant_property: Option<String>,
        },
        NodeText {
            label: String,
            property: String,
            #[serde(default)]
            tenant_property: Option<String>,
        },
        EdgeVector {
            label: String,
            property: String,
            dimension: NonZeroUsize,
            metric: VectorDistanceMetric,
            #[serde(default)]
            tenant_property: Option<String>,
        },
        EdgeText {
            label: String,
            property: String,
            #[serde(default)]
            tenant_property: Option<String>,
        },
        NodeSubstring {
            label: String,
            source: SubstringIndexSource,
        },
        EdgeSubstring {
            label: String,
            source: SubstringIndexSource,
        },
    }

    /// A released server refuses a unique edge spec instead of building a
    /// non-unique index, and still reads every other spec as before. Had
    /// uniqueness been a field of `edge_equality`, it would have dropped it.
    #[test]
    fn released_servers_refuse_unique_edge_specs_and_read_every_other_spec() {
        let decode = |spec: &IndexSpec| {
            serde_json::from_value::<ReleasedIndexSpec>(serde_json::to_value(spec).unwrap())
        };
        let (unique_edge, others): (Vec<_>, Vec<_>) = crate::testing::index_specs()
            .into_iter()
            .partition(|spec| matches!(spec, IndexSpec::EdgeUniqueEquality { .. }));
        assert_eq!(unique_edge.len(), 1);
        let error = decode(&unique_edge[0]).unwrap_err().to_string();
        assert!(
            error.starts_with("unknown variant `edge_unique_equality`"),
            "{error}"
        );
        others.iter().for_each(|spec| {
            decode(spec).unwrap_or_else(|error| panic!("{spec:?}: {error}"));
        });
        let silently_plain = serde_json::from_value::<ReleasedIndexSpec>(serde_json::json!({
            "edge_equality": {"label": "PAID", "property": "eventId", "unique": true}
        }));
        assert!(matches!(
            silently_plain,
            Ok(ReleasedIndexSpec::EdgeEquality { .. })
        ));
    }

    /// Every variant rejects a field it does not declare, so uniqueness on an
    /// edge has one spelling and a misspelt setting is never dropped.
    #[test]
    fn every_spec_rejects_undeclared_fields() {
        for unique in [true, false] {
            let error = serde_json::from_value::<IndexSpec>(serde_json::json!({
                "edge_equality": {"label": "PAID", "property": "eventId", "unique": unique}
            }))
            .unwrap_err();
            assert_eq!(
                error.to_string(),
                "unknown field `unique`, expected `label` or `property`"
            );
        }
        let error = serde_json::from_value::<IndexSpec>(serde_json::json!({
            "edge_unique_equality": {"label": "PAID", "property": "eventId", "unique": true}
        }))
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "unknown field `unique`, expected `label` or `property`"
        );
        for spec in crate::testing::index_specs() {
            let mut value = serde_json::to_value(&spec).unwrap();
            assert_eq!(
                serde_json::from_value::<IndexSpec>(value.clone()).unwrap(),
                spec
            );
            let fields = value
                .as_object_mut()
                .and_then(|tagged| tagged.values_mut().next())
                .and_then(serde_json::Value::as_object_mut)
                .expect("every spec is a struct variant");
            fields.insert(String::from("setting"), serde_json::Value::Bool(true));
            let error = serde_json::from_value::<IndexSpec>(value)
                .unwrap_err()
                .to_string();
            assert!(error.starts_with("unknown field `setting`"), "{error}");
        }
    }

    /// Nodes spell uniqueness as a `unique` flag and edges as their own
    /// variant, and a plain edge spec keeps its released shape.
    #[test]
    fn unique_constructors_pick_their_wire_shapes() {
        assert_eq!(
            serde_json::to_value(IndexSpec::node_unique_equality("User", "email")).unwrap(),
            serde_json::json!({"node_equality": {"label": "User", "property": "email", "unique": true}})
        );
        assert_eq!(
            serde_json::to_value(IndexSpec::edge_equality("PAID", "eventId")).unwrap(),
            serde_json::json!({"edge_equality": {"label": "PAID", "property": "eventId"}})
        );
        assert_eq!(
            serde_json::from_value::<IndexSpec>(serde_json::json!({
                "edge_unique_equality": {"label": "PAID", "property": "eventId"}
            }))
            .unwrap(),
            IndexSpec::edge_unique_equality("PAID", "eventId")
        );
    }

    #[test]
    fn text_analyzer_defaults_to_standard_and_serializes_non_default_presets() {
        assert_eq!(
            serde_json::to_value(IndexSpec::node_text("Doc", "body", None::<&str>)).unwrap(),
            serde_json::json!({"node_text": {"label": "Doc", "property": "body"}})
        );
        assert_eq!(
            serde_json::to_value(IndexSpec::node_text_with_analyzer(
                "Doc",
                "body",
                None::<&str>,
                TextAnalyzerKind::Standard,
            ))
            .unwrap(),
            serde_json::json!({"node_text": {"label": "Doc", "property": "body"}})
        );
        assert_eq!(
            serde_json::from_value::<IndexSpec>(serde_json::json!({
                "node_text": {"label": "Doc", "property": "body"}
            }))
            .unwrap(),
            IndexSpec::node_text("Doc", "body", None::<&str>)
        );
        assert_eq!(
            serde_json::from_value::<IndexSpec>(serde_json::json!({
                "node_text": {"label": "Doc", "property": "body", "analyzer": "standard"}
            }))
            .unwrap(),
            IndexSpec::node_text("Doc", "body", None::<&str>)
        );
        assert_eq!(
            serde_json::to_value(IndexSpec::node_text_with_analyzer(
                "Doc",
                "body",
                Some("tenant"),
                TextAnalyzerKind::StandardStemEn,
            ))
            .unwrap(),
            serde_json::json!({
                "node_text": {
                    "label": "Doc",
                    "property": "body",
                    "tenant_property": "tenant",
                    "analyzer": "standard_stem_en"
                }
            })
        );
        assert_eq!(
            serde_json::to_value(IndexSpec::edge_text_with_analyzer(
                "CITES",
                "code",
                None::<&str>,
                TextAnalyzerKind::WhitespaceLowercase,
            ))
            .unwrap(),
            serde_json::json!({
                "edge_text": {
                    "label": "CITES",
                    "property": "code",
                    "analyzer": "whitespace_lowercase"
                }
            })
        );
        assert!(serde_json::from_value::<IndexSpec>(serde_json::json!({
            "node_text": {"label": "Doc", "property": "body", "analyzer": "unknown"}
        }))
        .is_err());
    }
}
