//! Validated configured-index definitions and runtime catalog projection.

#![deny(missing_docs)]

use std::collections::{HashMap, HashSet};

use helix_ast::index::RangeIndexDirection as PlannerRangeIndexDirection;
use helix_planner::{catalog, ir};
use serde::{Deserialize, Serialize};

use super::utils::{ConfigError, ConfigResult};
use crate::encoding::v2::values::indexes::vector::simhash::SIMHASH_BIT_WIDTH;
use crate::index_lifecycle::{
    SubstringSource, ValidatedDynamicIndexDefinition, ValidatedSubstringIndexDefinition,
};
use crate::vector_model::{parameters, VectorDimension, VectorDistanceMetric};

const SECONDARY_INDEX_SCOPE_SEPARATOR: char = '\x1f';

fn parse_index_component(kind: &'static str, value: impl Into<String>) -> ConfigResult<String> {
    let value = value.into();
    if value.trim().is_empty() {
        return Err(ConfigError::new(format!("{kind} is required")));
    }
    if value.contains(SECONDARY_INDEX_SCOPE_SEPARATOR) {
        return Err(ConfigError::new(format!(
            "{kind} cannot contain the internal secondary-index scope separator"
        )));
    }
    Ok(value)
}

fn parse_index_tenant_property(value: impl Into<String>) -> ConfigResult<String> {
    parse_index_component("index tenant property", value)
}

fn planner_range_direction(direction: RangeIndexDirection) -> PlannerRangeIndexDirection {
    match direction {
        RangeIndexDirection::Asc => PlannerRangeIndexDirection::Asc,
        RangeIndexDirection::Desc => PlannerRangeIndexDirection::Desc,
    }
}

fn scoped_property_key(
    label: impl Into<String>,
    property: impl Into<String>,
) -> ConfigResult<catalog::ScopedPropertyKey> {
    let label = parse_index_component("secondary index label", label)?;
    let property = parse_index_component("secondary index property", property)?;
    catalog::ScopedPropertyKey::try_new(label, property)
        .ok_or_else(|| ConfigError::new("secondary index label and property are required"))
}

fn scoped_property_direction_key(
    label: impl Into<String>,
    property: impl Into<String>,
    direction: RangeIndexDirection,
) -> ConfigResult<catalog::ScopedPropertyDirectionKey> {
    let label = parse_index_component("secondary index label", label)?;
    let property = parse_index_component("secondary index property", property)?;
    catalog::ScopedPropertyDirectionKey::try_new(
        label,
        property,
        planner_range_direction(direction),
    )
    .ok_or_else(|| ConfigError::new("secondary index label and property are required"))
}

#[cfg(test)]
fn scoped_property_key_from_storage(property: &str) -> Option<catalog::ScopedPropertyKey> {
    let (label, property) = split_scoped_secondary_index_property(property)?;
    catalog::ScopedPropertyKey::try_new(label, property)
}

/// Vector index element type
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum VectorElementType {
    /// Vector index on nodes
    Node,
    /// Vector index on edges
    Edge,
}

/// Text index element type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TextElementType {
    /// Text index on nodes.
    Node,
    /// Text index on edges.
    Edge,
}

/// Supported Tantivy analyzer presets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TextAnalyzerKind {
    /// Simple tokenization with lowercase normalization.
    Standard,
    /// Simple tokenization with lowercase normalization and English stemming.
    StandardStemEn,
    /// Whitespace tokenization with lowercase normalization.
    WhitespaceLowercase,
}

impl TextAnalyzerKind {
    /// Stable analyzer name used in persisted metadata.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Standard => "standard",
            Self::StandardStemEn => "standard_stem_en",
            Self::WhitespaceLowercase => "whitespace_lowercase",
        }
    }
}

/// Text index definition for automatic creation on open.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TextIndexDefinition {
    element_type: TextElementType,
    label: String,
    property: String,
    tenant_property: Option<String>,
    analyzer: TextAnalyzerKind,
    positions_enabled: bool,
}

impl TextIndexDefinition {
    /// Element type (node or edge).
    pub const fn element_type(&self) -> TextElementType {
        self.element_type
    }

    /// Label to scope the index.
    pub fn label(&self) -> &str {
        &self.label
    }

    /// Property name containing indexed text.
    pub fn property(&self) -> &str {
        &self.property
    }

    /// Optional multitenant partition property.
    pub fn tenant_property(&self) -> Option<&str> {
        self.tenant_property.as_deref()
    }

    /// Analyzer preset.
    pub const fn analyzer(&self) -> TextAnalyzerKind {
        self.analyzer
    }

    /// Whether to record positions.
    pub const fn positions_enabled(&self) -> bool {
        self.positions_enabled
    }

    /// Return the lookup key for this definition.
    pub fn key(&self) -> (TextElementType, String, String) {
        (self.element_type, self.label.clone(), self.property.clone())
    }

    /// Create a new node text index definition.
    pub fn new_node(label: impl Into<String>, property: impl Into<String>) -> ConfigResult<Self> {
        Self::new(TextElementType::Node, label, property)
    }

    /// Create a new edge text index definition.
    pub fn new_edge(label: impl Into<String>, property: impl Into<String>) -> ConfigResult<Self> {
        Self::new(TextElementType::Edge, label, property)
    }

    fn new(
        element_type: TextElementType,
        label: impl Into<String>,
        property: impl Into<String>,
    ) -> ConfigResult<Self> {
        Ok(Self {
            element_type,
            label: parse_index_component("text index label", label)?,
            property: parse_index_component("text index property", property)?,
            tenant_property: None,
            analyzer: TextAnalyzerKind::Standard,
            positions_enabled: false,
        })
    }

    /// Set the multitenant partition property.
    pub fn with_tenant_property(
        mut self,
        tenant_property: impl Into<String>,
    ) -> ConfigResult<Self> {
        self.tenant_property = Some(parse_index_tenant_property(tenant_property)?);
        Ok(self)
    }

    /// Replace the multitenant partition property.
    pub fn with_tenant_property_option(
        mut self,
        tenant_property: Option<impl Into<String>>,
    ) -> ConfigResult<Self> {
        self.tenant_property = tenant_property
            .map(parse_index_tenant_property)
            .transpose()?;
        Ok(self)
    }

    /// Set the analyzer preset.
    pub fn with_analyzer(mut self, analyzer: TextAnalyzerKind) -> Self {
        self.analyzer = analyzer;
        self
    }

    /// Enable or disable term positions.
    pub fn with_positions_enabled(mut self, enabled: bool) -> Self {
        self.positions_enabled = enabled;
        self
    }
}

/// Vector index definition for automatic creation on open
#[derive(Debug, Clone, PartialEq)]
pub struct VectorIndexDefinition {
    element_type: VectorElementType,
    label: String,
    property: String,
    tenant_property: Option<String>,
    dimension: VectorDimension,
    /// Distance metric (must be explicit)
    metric: VectorDistanceMetric,
    /// HNSW parameter: max connections per node per layer
    m: parameters::Connections,
    /// HNSW parameter: max connections for layer 0
    m0: parameters::Layer0Connections,
    /// HNSW parameter: candidate list size during construction
    ef_construction: parameters::ConstructionBeamWidth,
    /// HNSW level multiplier controlling layer selection
    ///
    /// Default: `1.0 / ln(m)` (for default `m=16`, approx `0.36`).
    ml: parameters::LayerMultiplier,
    // Search reads none of the four settings below: it fits what it skips to
    // each query. They are still validated, stored and compared as part of
    // the index definition.
    /// SimHash bits that must match, from zero to 64.
    simhash_threshold: parameters::CollisionThreshold,
    /// Sampling ratio for layer 0 neighbors, from zero to one.
    sampling_ratio: parameters::UnitInterval,
    /// Whether the two settings above adapt (default: true).
    adaptive_enabled: bool,
    /// Failure probability of that adaptation, strictly between zero and one
    /// (default: 0.1).
    adaptive_failure_prob: parameters::FailureProbability,
}

impl VectorIndexDefinition {
    /// Element type (node or edge)
    pub const fn element_type(&self) -> VectorElementType {
        self.element_type
    }

    /// Label to scope the index
    pub fn label(&self) -> &str {
        &self.label
    }

    /// Property name containing the vectors
    pub fn property(&self) -> &str {
        &self.property
    }

    /// Optional multitenant partition property.
    pub fn tenant_property(&self) -> Option<&str> {
        self.tenant_property.as_deref()
    }

    /// Vector dimension
    pub const fn dimension(&self) -> usize {
        self.dimension.get()
    }

    /// Distance metric.
    pub const fn metric(&self) -> VectorDistanceMetric {
        self.metric
    }

    /// HNSW parameter: max connections per node per layer.
    pub const fn m(&self) -> usize {
        self.m.get()
    }

    /// HNSW parameter: max connections for layer 0.
    pub const fn m0(&self) -> usize {
        self.m0.get()
    }

    /// HNSW parameter: candidate list size during construction.
    pub const fn ef_construction(&self) -> usize {
        self.ef_construction.get()
    }

    /// HNSW level multiplier controlling layer selection.
    pub const fn ml(&self) -> f32 {
        self.ml.get()
    }

    /// SimHash collision threshold. Stored with the index; search does not
    /// read it.
    pub const fn simhash_threshold(&self) -> usize {
        self.simhash_threshold.get()
    }

    /// Sampling ratio for layer 0 neighbors. Stored with the index; search
    /// does not read it.
    pub const fn sampling_ratio(&self) -> f32 {
        self.sampling_ratio.get()
    }

    /// Whether the threshold and sampling ratio adapt. Stored with the index;
    /// search does not read it.
    pub const fn adaptive_enabled(&self) -> bool {
        self.adaptive_enabled
    }

    /// Failure probability of that adaptation. Stored with the index; search
    /// does not read it.
    pub const fn adaptive_failure_prob(&self) -> f32 {
        self.adaptive_failure_prob.get()
    }

    /// Return the lookup key for this definition
    pub fn key(&self) -> (VectorElementType, String, String) {
        (self.element_type, self.label.clone(), self.property.clone())
    }

    /// Create a new node vector index definition
    pub fn new_node(
        label: impl Into<String>,
        property: impl Into<String>,
        dimension: usize,
        metric: VectorDistanceMetric,
    ) -> ConfigResult<Self> {
        Self::new(VectorElementType::Node, label, property, dimension, metric)
    }

    /// Create a new edge vector index definition
    pub fn new_edge(
        label: impl Into<String>,
        property: impl Into<String>,
        dimension: usize,
        metric: VectorDistanceMetric,
    ) -> ConfigResult<Self> {
        Self::new(VectorElementType::Edge, label, property, dimension, metric)
    }

    fn new(
        element_type: VectorElementType,
        label: impl Into<String>,
        property: impl Into<String>,
        dimension: usize,
        metric: VectorDistanceMetric,
    ) -> ConfigResult<Self> {
        let m =
            parameters::Connections::try_new(16).expect("default vector connections are nonzero");
        Ok(Self {
            element_type,
            label: parse_index_component("vector index label", label)?,
            property: parse_index_component("vector index property", property)?,
            tenant_property: None,
            // The dimension type words a zero differently, so this message is
            // written here.
            dimension: VectorDimension::try_new(dimension)
                .map_err(|_| ConfigError::new("vector index dimension must be positive"))?,
            metric,
            m,
            m0: m.checked_double()?,
            ef_construction: parameters::ConstructionBeamWidth::try_new(200, m)?,
            ml: parameters::LayerMultiplier::try_new(parameters::default_ml_for_m(m.get()))?,
            simhash_threshold: parameters::CollisionThreshold::try_new(
                parameters::DEFAULT_SIMHASH_COLLISION_THRESHOLD,
                SIMHASH_BIT_WIDTH,
            )?,
            sampling_ratio: parameters::UnitInterval::try_new(0.8)?,
            adaptive_enabled: true,
            adaptive_failure_prob: parameters::FailureProbability::try_new(0.1)?,
        })
    }

    /// Builds the runtime definition of a stored one from settings that were
    /// validated together.
    ///
    /// The parameter types carry every numeric rule, and the caller passes an
    /// `m0` and `ef_construction` that were validated against this `m`. Only
    /// the label, property and tenant property are checked here.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn from_validated_settings(
        element_type: VectorElementType,
        label: &str,
        property: &str,
        tenant_property: Option<&str>,
        dimension: VectorDimension,
        metric: VectorDistanceMetric,
        m: parameters::Connections,
        m0: parameters::Layer0Connections,
        ef_construction: parameters::ConstructionBeamWidth,
        ml: parameters::LayerMultiplier,
        simhash_threshold: parameters::CollisionThreshold,
        sampling_ratio: parameters::UnitInterval,
        adaptive_enabled: bool,
        adaptive_failure_prob: parameters::FailureProbability,
    ) -> ConfigResult<Self> {
        Ok(Self {
            element_type,
            label: parse_index_component("vector index label", label)?,
            property: parse_index_component("vector index property", property)?,
            tenant_property: tenant_property
                .map(parse_index_tenant_property)
                .transpose()?,
            dimension,
            metric,
            m,
            m0,
            ef_construction,
            ml,
            simhash_threshold,
            sampling_ratio,
            adaptive_enabled,
            adaptive_failure_prob,
        })
    }

    /// Set HNSW M and reject values that contradict dependent tuning.
    pub fn with_m(mut self, m: usize) -> ConfigResult<Self> {
        let m = parameters::Connections::try_new(m)?;
        let m0 = parameters::Layer0Connections::try_new(self.m0.get(), m)?;
        let ef_construction =
            parameters::ConstructionBeamWidth::try_new(self.ef_construction.get(), m)?;
        self.m = m;
        self.m0 = m0;
        self.ef_construction = ef_construction;
        self.ml = parameters::LayerMultiplier::try_new(parameters::default_ml_for_m(m.get()))?;
        Ok(self)
    }

    /// Set optional multitenant partition property.
    pub fn with_tenant_property(
        mut self,
        tenant_property: impl Into<String>,
    ) -> ConfigResult<Self> {
        self.tenant_property = Some(parse_index_tenant_property(tenant_property)?);
        Ok(self)
    }

    /// Replace the multitenant partition property.
    pub fn with_tenant_property_option(
        mut self,
        tenant_property: Option<impl Into<String>>,
    ) -> ConfigResult<Self> {
        self.tenant_property = tenant_property
            .map(parse_index_tenant_property)
            .transpose()?;
        Ok(self)
    }

    /// Set HNSW level multiplier `ml`.
    ///
    /// Values must be finite and greater than zero.
    pub fn with_ml(mut self, ml: f32) -> ConfigResult<Self> {
        self.ml = parameters::LayerMultiplier::try_new(ml)?;
        Ok(self)
    }

    /// Set HNSW M0 parameter (layer 0 max connections)
    pub fn with_m0(mut self, m0: usize) -> ConfigResult<Self> {
        self.m0 = parameters::Layer0Connections::try_new(m0, self.m)?;
        Ok(self)
    }

    /// Set HNSW ef_construction parameter
    pub fn with_ef_construction(mut self, ef_construction: usize) -> ConfigResult<Self> {
        self.ef_construction = parameters::ConstructionBeamWidth::try_new(ef_construction, self.m)?;
        Ok(self)
    }

    /// Set the SimHash threshold (number of matching bits, at most 64).
    ///
    /// It is part of the stored definition and changes no search.
    pub fn with_simhash_threshold(mut self, threshold: usize) -> ConfigResult<Self> {
        self.simhash_threshold =
            parameters::CollisionThreshold::try_new(threshold, SIMHASH_BIT_WIDTH)?;
        Ok(self)
    }

    /// Set the sampling ratio for layer 0 neighbors, from zero to one.
    ///
    /// It is part of the stored definition and changes no search.
    pub fn with_sampling_ratio(mut self, ratio: f32) -> ConfigResult<Self> {
        self.sampling_ratio = parameters::UnitInterval::try_new(ratio)?;
        Ok(self)
    }

    /// Set whether the threshold and sampling ratio adapt.
    ///
    /// It is part of the stored definition and changes no search.
    pub fn with_adaptive_enabled(mut self, enabled: bool) -> Self {
        self.adaptive_enabled = enabled;
        self
    }

    /// Set the failure probability of that adaptation, finite and strictly
    /// between zero and one.
    ///
    /// It is part of the stored definition and changes no search.
    pub fn with_adaptive_failure_prob(mut self, failure_prob: f32) -> ConfigResult<Self> {
        self.adaptive_failure_prob = parameters::FailureProbability::try_new(failure_prob)?;
        Ok(self)
    }
}

/// Secondary index element type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SecondaryIndexElementType {
    /// Index over node properties.
    Node,
    /// Index over edge properties.
    Edge,
}

/// Secondary index kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SecondaryIndexKind {
    /// Equality index.
    Equality,
    /// Range index.
    Range,
}

/// Physical direction for range-index storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
pub enum RangeIndexDirection {
    /// Store range keys in ascending value order.
    #[default]
    Asc,
    /// Store range keys in descending value order.
    Desc,
}

/// Dynamic secondary index definition.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum SecondaryIndexDefinition {
    /// Node equality index, optionally unique.
    NodeEquality {
        /// Node label whose property values are indexed.
        label: String,
        /// Property name indexed for equality.
        property: String,
        /// Whether one value may belong to at most one node of the label.
        unique: bool,
    },
    /// Node range index.
    NodeRange {
        /// Node label whose property values are indexed.
        label: String,
        /// Property name indexed for ordered range access.
        property: String,
        /// Physical ordering used by range rows.
        direction: RangeIndexDirection,
    },
    /// Edge equality index, optionally unique.
    EdgeEquality {
        /// Edge label whose property values are indexed.
        label: String,
        /// Property name indexed for equality.
        property: String,
        /// Whether one value may belong to at most one edge of the label,
        /// across every pair of endpoints.
        unique: bool,
    },
    /// Edge range index.
    EdgeRange {
        /// Edge label whose property values are indexed.
        label: String,
        /// Property name indexed for ordered range access.
        property: String,
        /// Physical ordering used by range rows.
        direction: RangeIndexDirection,
    },
}

impl SecondaryIndexDefinition {
    /// Create a node equality index definition.
    pub fn node_equality(
        label: impl Into<String>,
        property: impl Into<String>,
    ) -> ConfigResult<Self> {
        Ok(Self::NodeEquality {
            label: parse_index_component("secondary index label", label)?,
            property: parse_index_component("secondary index property", property)?,
            unique: false,
        })
    }

    /// Create a unique node equality index definition.
    pub fn node_unique_equality(
        label: impl Into<String>,
        property: impl Into<String>,
    ) -> ConfigResult<Self> {
        Ok(Self::NodeEquality {
            label: parse_index_component("secondary index label", label)?,
            property: parse_index_component("secondary index property", property)?,
            unique: true,
        })
    }

    /// Create a node range index definition.
    pub fn node_range(label: impl Into<String>, property: impl Into<String>) -> ConfigResult<Self> {
        Self::node_range_with_direction(label, property, RangeIndexDirection::Asc)
    }

    /// Create a descending node range index definition.
    pub fn node_range_desc(
        label: impl Into<String>,
        property: impl Into<String>,
    ) -> ConfigResult<Self> {
        Self::node_range_with_direction(label, property, RangeIndexDirection::Desc)
    }

    /// Create a node range index definition with explicit direction.
    pub fn node_range_with_direction(
        label: impl Into<String>,
        property: impl Into<String>,
        direction: RangeIndexDirection,
    ) -> ConfigResult<Self> {
        Ok(Self::NodeRange {
            label: parse_index_component("secondary index label", label)?,
            property: parse_index_component("secondary index property", property)?,
            direction,
        })
    }

    /// Create an edge equality index definition.
    pub fn edge_equality(
        label: impl Into<String>,
        property: impl Into<String>,
    ) -> ConfigResult<Self> {
        Ok(Self::EdgeEquality {
            label: parse_index_component("secondary index label", label)?,
            property: parse_index_component("secondary index property", property)?,
            unique: false,
        })
    }

    /// Create a unique edge equality index definition.
    ///
    /// ```
    /// use db::config::SecondaryIndexDefinition;
    ///
    /// let definition = SecondaryIndexDefinition::edge_unique_equality("PAID", "event_id").unwrap();
    /// assert!(definition.unique());
    /// assert!(definition.is_edge());
    /// assert!(!SecondaryIndexDefinition::edge_equality("PAID", "event_id").unwrap().unique());
    /// ```
    pub fn edge_unique_equality(
        label: impl Into<String>,
        property: impl Into<String>,
    ) -> ConfigResult<Self> {
        Ok(Self::EdgeEquality {
            label: parse_index_component("secondary index label", label)?,
            property: parse_index_component("secondary index property", property)?,
            unique: true,
        })
    }

    /// Create an edge range index definition.
    pub fn edge_range(label: impl Into<String>, property: impl Into<String>) -> ConfigResult<Self> {
        Self::edge_range_with_direction(label, property, RangeIndexDirection::Asc)
    }

    /// Create a descending edge range index definition.
    pub fn edge_range_desc(
        label: impl Into<String>,
        property: impl Into<String>,
    ) -> ConfigResult<Self> {
        Self::edge_range_with_direction(label, property, RangeIndexDirection::Desc)
    }

    /// Create an edge range index definition with explicit direction.
    pub fn edge_range_with_direction(
        label: impl Into<String>,
        property: impl Into<String>,
        direction: RangeIndexDirection,
    ) -> ConfigResult<Self> {
        Ok(Self::EdgeRange {
            label: parse_index_component("secondary index label", label)?,
            property: parse_index_component("secondary index property", property)?,
            direction,
        })
    }

    /// Whether the index applies to nodes or edges.
    pub const fn element_type(&self) -> SecondaryIndexElementType {
        match self {
            Self::NodeEquality { .. } | Self::NodeRange { .. } => SecondaryIndexElementType::Node,
            Self::EdgeEquality { .. } | Self::EdgeRange { .. } => SecondaryIndexElementType::Edge,
        }
    }

    /// Whether the index is equality or range.
    pub const fn kind(&self) -> SecondaryIndexKind {
        match self {
            Self::NodeEquality { .. } | Self::EdgeEquality { .. } => SecondaryIndexKind::Equality,
            Self::NodeRange { .. } | Self::EdgeRange { .. } => SecondaryIndexKind::Range,
        }
    }

    /// Label scope for the indexed element.
    pub fn label(&self) -> &str {
        match self {
            Self::NodeEquality { label, .. }
            | Self::NodeRange { label, .. }
            | Self::EdgeEquality { label, .. }
            | Self::EdgeRange { label, .. } => label,
        }
    }

    /// Indexed property name.
    pub fn property(&self) -> &str {
        match self {
            Self::NodeEquality { property, .. }
            | Self::NodeRange { property, .. }
            | Self::EdgeEquality { property, .. }
            | Self::EdgeRange { property, .. } => property,
        }
    }

    /// Whether this equality index enforces uniqueness for supported non-null values.
    pub const fn unique(&self) -> bool {
        match self {
            Self::NodeEquality { unique, .. } | Self::EdgeEquality { unique, .. } => *unique,
            Self::NodeRange { .. } | Self::EdgeRange { .. } => false,
        }
    }

    /// Physical range-index ordering. Equality indexes always use `Asc`.
    pub const fn direction(&self) -> RangeIndexDirection {
        match self {
            Self::NodeRange { direction, .. } | Self::EdgeRange { direction, .. } => *direction,
            Self::NodeEquality { .. } | Self::EdgeEquality { .. } => RangeIndexDirection::Asc,
        }
    }

    /// Return the internal scoped property key used by secondary-index storage.
    pub fn scoped_property(&self) -> String {
        scoped_secondary_index_property(self.label(), self.property())
    }

    /// Return a human-readable name for the scoped property.
    pub fn display_scope(&self) -> String {
        format!("{}.{}", self.label(), self.property())
    }

    /// Whether this definition applies to node properties.
    pub fn is_node(&self) -> bool {
        self.element_type() == SecondaryIndexElementType::Node
    }

    /// Whether this definition applies to edge properties.
    pub fn is_edge(&self) -> bool {
        self.element_type() == SecondaryIndexElementType::Edge
    }
}

/// Build the internal property key used for label-scoped secondary indexes.
pub fn scoped_secondary_index_property(label: &str, property: &str) -> String {
    let mut scoped = String::with_capacity(label.len() + property.len() + 1);
    scoped.push_str(label);
    scoped.push(SECONDARY_INDEX_SCOPE_SEPARATOR);
    scoped.push_str(property);
    scoped
}

/// Split an internal label-scoped secondary-index key into label and property.
pub fn split_scoped_secondary_index_property(property: &str) -> Option<(&str, &str)> {
    let (label, property) = property.split_once(SECONDARY_INDEX_SCOPE_SEPARATOR)?;
    if label.is_empty() || property.is_empty() {
        return None;
    }

    Some((label, property))
}

/// Check whether an internal secondary-index key is label scoped.
pub fn is_scoped_secondary_index_property(property: &str) -> bool {
    split_scoped_secondary_index_property(property).is_some()
}

/// Effective runtime projection of canonical V2 `Active` definitions.
///
/// This is not a TOML/user-settings type and cannot be supplied by callers.
/// It is rebuilt from persisted canonical metadata during database open and
/// refresh, then projected into planner-facing snapshots.
#[derive(Debug, Clone)]
pub(crate) struct RuntimeIndexCatalog {
    /// Node equality indexes keyed by `(label, property)`.
    node_equality: HashMap<catalog::ScopedPropertyKey, catalog::IndexUniqueness>,

    /// Node range indexes keyed by `(label, property, direction)`.
    node_range: HashSet<catalog::ScopedPropertyDirectionKey>,

    /// Edge equality indexes keyed by `(label, property)`.
    edge_equality: HashMap<catalog::ScopedPropertyKey, catalog::IndexUniqueness>,

    /// Edge range indexes keyed by `(label, property, direction)`.
    edge_range: HashSet<catalog::ScopedPropertyDirectionKey>,

    /// Runtime vector indexes.
    vector_indexes: Vec<VectorIndexDefinition>,

    /// Runtime text indexes.
    text_indexes: Vec<TextIndexDefinition>,

    /// Substring indexes, one per identity.
    substring_indexes: Vec<ValidatedSubstringIndexDefinition>,
}

impl RuntimeIndexCatalog {
    /// Creates an empty projection before canonical records are loaded.
    pub(crate) fn new() -> Self {
        Self {
            node_equality: HashMap::new(),
            node_range: HashSet::new(),
            edge_equality: HashMap::new(),
            edge_range: HashSet::new(),
            vector_indexes: Vec::new(),
            text_indexes: Vec::new(),
            substring_indexes: Vec::new(),
        }
    }
}

impl Default for RuntimeIndexCatalog {
    fn default() -> Self {
        Self::new()
    }
}

impl RuntimeIndexCatalog {
    fn insert_vector_definition(&mut self, definition: VectorIndexDefinition) {
        if self.vector_indexes.iter().any(|existing| {
            existing.element_type() == definition.element_type()
                && existing.label() == definition.label()
                && existing.property() == definition.property()
        }) {
            return;
        }
        self.vector_indexes.push(definition);
    }

    fn insert_text_definition(&mut self, definition: TextIndexDefinition) {
        if self.text_indexes.iter().any(|existing| {
            existing.element_type() == definition.element_type()
                && existing.label() == definition.label()
                && existing.property() == definition.property()
        }) {
            return;
        }
        self.text_indexes.push(definition);
    }

    /// Add a dynamic index loaded from metadata or created by DDL.
    pub(crate) fn insert_dynamic_index(&mut self, definition: &ValidatedDynamicIndexDefinition) {
        match definition {
            ValidatedDynamicIndexDefinition::Secondary(definition) => {
                let definition = definition.to_runtime();
                let uniqueness = if definition.unique() {
                    catalog::IndexUniqueness::Unique
                } else {
                    catalog::IndexUniqueness::NonUnique
                };
                match (
                    definition.element_type(),
                    definition.kind(),
                    definition.direction(),
                ) {
                    (
                        SecondaryIndexElementType::Node,
                        SecondaryIndexKind::Equality,
                        RangeIndexDirection::Asc,
                    ) => {
                        let key = scoped_property_key(definition.label(), definition.property())
                            .expect("validated node equality index has a typed key");
                        self.node_equality.insert(key, uniqueness);
                    }
                    (SecondaryIndexElementType::Node, SecondaryIndexKind::Range, direction) => {
                        let key = scoped_property_direction_key(
                            definition.label(),
                            definition.property(),
                            direction,
                        )
                        .expect("validated node range index has a typed key");
                        self.node_range.insert(key);
                    }
                    (
                        SecondaryIndexElementType::Edge,
                        SecondaryIndexKind::Equality,
                        RangeIndexDirection::Asc,
                    ) => {
                        let key = scoped_property_key(definition.label(), definition.property())
                            .expect("validated edge equality index has a typed key");
                        self.edge_equality.insert(key, uniqueness);
                    }
                    (SecondaryIndexElementType::Edge, SecondaryIndexKind::Range, direction) => {
                        let key = scoped_property_direction_key(
                            definition.label(),
                            definition.property(),
                            direction,
                        )
                        .expect("validated edge range index has a typed key");
                        self.edge_range.insert(key);
                    }
                    (_, SecondaryIndexKind::Equality, RangeIndexDirection::Desc) => {
                        unreachable!("secondary equality indexes always use ascending direction")
                    }
                }
            }
            ValidatedDynamicIndexDefinition::Vector(definition) => {
                self.insert_vector_definition(definition.to_runtime());
            }
            ValidatedDynamicIndexDefinition::Text(definition) => {
                self.insert_text_definition(definition.to_runtime());
            }
            ValidatedDynamicIndexDefinition::Substring(definition) => {
                if self
                    .substring_indexes
                    .iter()
                    .all(|existing| existing.identity() != definition.identity())
                {
                    self.substring_indexes.push(definition.clone());
                }
            }
        }
    }

    /// Build the planner-visible index snapshot from the DB runtime catalog.
    pub(crate) fn planner_snapshot(&self) -> catalog::IndexCatalogSnapshot {
        let mut snapshot = catalog::IndexCatalogSnapshot::default();
        snapshot
            .node_eq
            .extend(self.node_equality.iter().map(|(key, uniqueness)| {
                (
                    key.clone(),
                    catalog::NodeEqualityIndexMeta::new(ir::NonEmptyString::from_prefixed_display(
                        "node_eq:", key,
                    ))
                    .with_uniqueness(*uniqueness),
                )
            }));
        snapshot
            .node_range
            .extend(self.node_range.iter().map(|key| {
                (
                    key.clone(),
                    catalog::NodeRangeIndexMeta::new(ir::NonEmptyString::from_prefixed_display(
                        "node_range:",
                        key,
                    )),
                )
            }));
        snapshot
            .edge_eq
            .extend(self.edge_equality.iter().map(|(key, uniqueness)| {
                (
                    key.clone(),
                    catalog::EdgeEqualityIndexMeta::new(ir::NonEmptyString::from_prefixed_display(
                        "edge_eq:", key,
                    ))
                    .with_uniqueness(*uniqueness),
                )
            }));
        snapshot
            .edge_range
            .extend(self.edge_range.iter().map(|key| {
                (
                    key.clone(),
                    catalog::EdgeRangeIndexMeta::new(ir::NonEmptyString::from_prefixed_display(
                        "edge_range:",
                        key,
                    )),
                )
            }));
        snapshot
            .vector
            .extend(self.vector_indexes.iter().filter_map(|definition| {
                let key = catalog::SearchIndexKey::try_new(
                    match definition.element_type() {
                        VectorElementType::Node => catalog::ElementKind::Node,
                        VectorElementType::Edge => catalog::ElementKind::Edge,
                    },
                    definition.label(),
                    definition.property(),
                )?;
                let scope = catalog::SearchIndexScope::try_new(definition.tenant_property())?;
                Some((
                    key.clone(),
                    catalog::VectorIndexMeta::new(
                        ir::NonEmptyString::from_prefixed_display("vector:", key),
                        scope,
                    ),
                ))
            }));
        snapshot
            .text
            .extend(self.text_indexes.iter().filter_map(|definition| {
                let key = catalog::SearchIndexKey::try_new(
                    match definition.element_type() {
                        TextElementType::Node => catalog::ElementKind::Node,
                        TextElementType::Edge => catalog::ElementKind::Edge,
                    },
                    definition.label(),
                    definition.property(),
                )?;
                let scope = catalog::SearchIndexScope::try_new(definition.tenant_property())?;
                Some((
                    key.clone(),
                    catalog::TextIndexMeta::new(
                        ir::NonEmptyString::from_prefixed_display("text:", key),
                        scope,
                    ),
                ))
            }));
        snapshot
            .substring
            .extend(self.substring_indexes.iter().filter_map(|definition| {
                let key = catalog::SubstringIndexKey::try_new(
                    definition.element_kind().into(),
                    definition.label().as_str(),
                    match definition.source() {
                        SubstringSource::Property(property) => catalog::SubstringSource::Property(
                            ir::NonEmptyString::new(property.as_str())?,
                        ),
                        SubstringSource::AllStrings => catalog::SubstringSource::AllStrings,
                    },
                )?;
                Some((
                    key.clone(),
                    catalog::SubstringIndexMeta::new(
                        ir::NonEmptyString::from_prefixed_display("substring:", key),
                        definition.scheme(),
                    ),
                ))
            }));
        snapshot
    }

    /// Iterate runtime vector index definitions.
    pub fn vector_indexes(&self) -> impl Iterator<Item = &VectorIndexDefinition> {
        self.vector_indexes.iter()
    }

    /// Iterate runtime text index definitions.
    pub fn text_indexes(&self) -> impl Iterator<Item = &TextIndexDefinition> {
        self.text_indexes.iter()
    }

    /// Iterate substring index definitions.
    pub fn substring_indexes(&self) -> impl Iterator<Item = &ValidatedSubstringIndexDefinition> {
        self.substring_indexes.iter()
    }

    /// Check an already-scoped node equality key.
    #[cfg(test)]
    pub fn contains_node_equality_scoped(&self, scoped: &str) -> bool {
        let Some(key) = scoped_property_key_from_storage(scoped) else {
            return false;
        };
        self.node_equality.contains_key(&key)
    }

    /// Check if a label-scoped node property has an equality index.
    #[cfg(test)]
    pub fn has_scoped_equality_index(&self, label: &str, property: &str) -> bool {
        let Some(key) = catalog::ScopedPropertyKey::try_new(label, property) else {
            return false;
        };
        self.node_equality.contains_key(&key)
    }
}
