use helix_grep::gram;
use serde::{Deserialize, Serialize};

use crate::ir::NonEmptyString;

use super::element::ElementKind;

/// Property name an all-strings substring index uses in its index id. A
/// property source never names it.
pub const ALL_STRINGS_PROPERTY: &str = "$strings";

/// Text a substring index covers.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum SubstringSource {
    /// The String value of one property.
    Property(NonEmptyString),
    /// Every String user property, joined with newlines.
    AllStrings,
}

impl std::fmt::Display for SubstringSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Property(property) => write!(f, "{property}"),
            Self::AllStrings => f.write_str(ALL_STRINGS_PROPERTY),
        }
    }
}

/// Substring index key: one index per element kind, label and source.
///
/// It is a separate key space from [`super::SearchIndexKey`], so a text
/// search never binds a substring index and the reverse.
///
/// ```
/// use helix_planner::catalog::{ElementKind, SubstringIndexKey, SubstringSource};
///
/// let key = SubstringIndexKey::property(ElementKind::Node, "Resource", "payload").unwrap();
/// assert_eq!(key.to_string(), "node:Resource:payload");
/// let all = SubstringIndexKey::try_new(ElementKind::Edge, "CALLS", SubstringSource::AllStrings);
/// assert_eq!(all.unwrap().to_string(), "edge:CALLS:$strings");
/// assert!(SubstringIndexKey::property(ElementKind::Node, "", "payload").is_none());
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubstringIndexKey {
    /// Node or edge.
    pub element: ElementKind,
    /// Label scope.
    pub label: NonEmptyString,
    /// Indexed text.
    pub source: SubstringSource,
}

impl SubstringIndexKey {
    /// Build a key from validated components.
    pub fn new(element: ElementKind, label: NonEmptyString, source: SubstringSource) -> Self {
        Self {
            element,
            label,
            source,
        }
    }

    /// Try to build a key from a raw label.
    pub fn try_new(
        element: ElementKind,
        label: impl Into<String>,
        source: SubstringSource,
    ) -> Option<Self> {
        Some(Self::new(element, NonEmptyString::new(label)?, source))
    }

    /// Try to build a key over one property from raw strings.
    pub fn property(
        element: ElementKind,
        label: impl Into<String>,
        property: impl Into<String>,
    ) -> Option<Self> {
        Self::try_new(
            element,
            label,
            SubstringSource::Property(NonEmptyString::new(property)?),
        )
    }
}

impl std::fmt::Display for SubstringIndexKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}:{}", self.element, self.label, self.source)
    }
}

/// Substring index metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubstringIndexMeta {
    /// Physical/logical index identifier.
    pub index_id: NonEmptyString,
    /// Gram scheme the index was built with.
    pub scheme: gram::Scheme,
}

impl SubstringIndexMeta {
    /// Build substring index metadata from validated parts.
    pub fn new(index_id: NonEmptyString, scheme: gram::Scheme) -> Self {
        Self { index_id, scheme }
    }
}
