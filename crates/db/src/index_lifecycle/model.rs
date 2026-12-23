//! Valid-by-construction logical records for the V2 index namespace.

use std::fmt;
use std::num::NonZeroU64;

use helix_grep::gram;
use uuid::Uuid;

use crate::config::{
    RangeIndexDirection, SecondaryIndexDefinition, TextAnalyzerKind, TextElementType,
    TextIndexDefinition, VectorElementType, VectorIndexDefinition,
};
use crate::encoding::v2::values::indexes::vector as vector_values;
use crate::encoding::v2::values::indexes::vector::simhash::SIMHASH_BIT_WIDTH;
use crate::search::vector::distance::{self, Distance};
use crate::vector_model::{parameters, VectorDimension, VectorDistanceMetric};

/// Maximum UTF-8 byte length of an index label, property, or tenant property.
pub const INDEX_COMPONENT_MAX_LEN: usize = u16::MAX as usize;

/// Failure to construct or transition a canonical V2 model value.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum IndexV2ModelError {
    /// A logical component is empty.
    #[error("index {kind} must not be empty")]
    EmptyComponent {
        /// Component role used in diagnostics.
        kind: &'static str,
    },
    /// A logical component exceeds the frozen V2 bound.
    #[error("index {kind} is {actual} bytes; maximum is {maximum}")]
    OversizedComponent {
        /// Component role used in diagnostics.
        kind: &'static str,
        /// Encoded UTF-8 byte length.
        actual: usize,
        /// Frozen maximum.
        maximum: usize,
    },
    /// A numeric identity or revision is zero.
    #[error("{kind} must be non-zero")]
    ZeroIdentifier {
        /// Numeric type name.
        kind: &'static str,
    },
    /// A checked numeric increment exhausted its durable domain.
    #[error("{kind} is exhausted")]
    IdentifierExhausted {
        /// Numeric type name.
        kind: &'static str,
    },
    /// A UUID-backed identity is nil.
    #[error("{kind} must be a non-nil UUID")]
    NilUuid {
        /// UUID type name.
        kind: &'static str,
    },
    /// A vector setting is outside its strict V2 domain.
    #[error("invalid V2 vector setting {field}: {reason}")]
    InvalidVectorSetting {
        /// Setting name.
        field: &'static str,
        /// Stable validation reason.
        reason: &'static str,
    },
    /// A platform-sized runtime setting cannot fit the frozen V2 integer.
    #[error("V2 vector setting {field} exceeds u32")]
    VectorSettingOverflow {
        /// Setting name.
        field: &'static str,
    },
    /// The logical identity does not match the definition.
    #[error("index identity does not match its validated definition")]
    IdentityDefinitionMismatch,
    /// The physical generation family does not match the definition family.
    #[error("physical generation family does not match the index definition")]
    PhysicalDefinitionMismatch,
    /// A vector descriptor does not match its validated definition.
    #[error("vector physical descriptor does not match its validated definition")]
    VectorDescriptorMismatch,
    /// A vector physical layout does not match its tenant-partition setting.
    #[error("vector physical layout does not match its validated definition")]
    VectorLayoutMismatch,
    /// A substring index names the property its all-strings identity uses.
    #[error("substring index property must not be `{ALL_STRINGS_PROPERTY}`")]
    ReservedSubstringProperty,
    /// The requested state transition is illegal.
    #[error("illegal index state transition from {from} using {transition}")]
    IllegalStateTransition {
        /// Current state name.
        from: &'static str,
        /// Requested transition name.
        transition: &'static str,
    },
}

/// Non-empty bounded UTF-8 component shared by V2 identities and definitions.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct IndexComponent(String);

impl IndexComponent {
    /// Validates one label/property component against the frozen V2 bound.
    pub fn try_new(
        kind: &'static str,
        value: impl Into<String>,
    ) -> Result<Self, IndexV2ModelError> {
        let value = value.into();
        if value.is_empty() {
            return Err(IndexV2ModelError::EmptyComponent { kind });
        }
        if value.len() > INDEX_COMPONENT_MAX_LEN {
            return Err(IndexV2ModelError::OversizedComponent {
                kind,
                actual: value.len(),
                maximum: INDEX_COMPONENT_MAX_LEN,
            });
        }
        Ok(Self(value))
    }

    /// Borrows the validated UTF-8 value.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for IndexComponent {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

macro_rules! non_zero_u64_type {
    ($name:ident, $kind:literal) => {
        #[doc = concat!("Validated non-zero ", $kind, ".")]
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name(NonZeroU64);

        impl $name {
            #[doc = concat!("Constructs a validated ", $kind, ".")]
            pub fn new(value: u64) -> Result<Self, IndexV2ModelError> {
                NonZeroU64::new(value)
                    .map(Self)
                    .ok_or(IndexV2ModelError::ZeroIdentifier { kind: $kind })
            }

            #[doc = concat!("Returns the raw ", $kind, ".")]
            pub const fn get(self) -> u64 {
                self.0.get()
            }

            #[doc = concat!("Returns the initial ", $kind, " value.")]
            pub const fn initial() -> Self {
                Self(NonZeroU64::MIN)
            }

            #[doc = concat!("Checked-increments this ", $kind, ".")]
            pub fn checked_next(self) -> Result<Self, IndexV2ModelError> {
                let Some(next) = self.get().checked_add(1) else {
                    return Err(IndexV2ModelError::IdentifierExhausted { kind: $kind });
                };
                Self::new(next)
            }
        }
    };
}

non_zero_u64_type!(IndexId, "index ID");
non_zero_u64_type!(IndexRevision, "index revision");
non_zero_u64_type!(IndexOperationRevision, "index operation revision");
non_zero_u64_type!(IndexGenerationId, "index generation ID");
non_zero_u64_type!(VectorPhysicalIndexId, "vector physical index ID");
non_zero_u64_type!(TextManifestRevision, "text manifest revision");
non_zero_u64_type!(TextLogicalVersion, "text logical version");

/// Graph entity identity retained by lifecycle work.
///
/// Unlike lifecycle IDs and revisions, graph node and edge allocators start at
/// zero. This wrapper therefore accepts the complete `u64` graph-ID domain
/// while still preventing entity IDs from being confused with index IDs.
///
/// ```
/// use db::index_lifecycle::IndexEntityId;
///
/// let first_graph_entity = IndexEntityId::new(0);
/// assert_eq!(first_graph_entity.get(), 0);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct IndexEntityId(u64);

impl IndexEntityId {
    /// Wraps one graph node or edge ID, including the valid first ID `0`.
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Returns the graph ID encoded in V2 keys and values.
    pub const fn get(self) -> u64 {
        self.0
    }

    /// Returns the first graph entity ID.
    pub const fn initial() -> Self {
        Self(0)
    }
}

macro_rules! non_nil_uuid_type {
    ($name:ident, $kind:literal) => {
        #[doc = concat!("Validated non-nil ", $kind, ".")]
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name(Uuid);

        impl $name {
            #[doc = concat!("Constructs a validated ", $kind, ".")]
            pub fn new(value: Uuid) -> Result<Self, IndexV2ModelError> {
                if value.is_nil() {
                    return Err(IndexV2ModelError::NilUuid { kind: $kind });
                }
                Ok(Self(value))
            }

            #[doc = concat!("Generates a random version-4 ", $kind, ".")]
            pub fn new_v4() -> Self {
                Self(Uuid::new_v4())
            }

            #[doc = concat!("Decodes the raw bytes of a ", $kind, ".")]
            pub fn from_bytes(bytes: [u8; 16]) -> Result<Self, IndexV2ModelError> {
                Self::new(Uuid::from_bytes(bytes))
            }

            #[doc = concat!("Returns the raw bytes of this ", $kind, ".")]
            pub const fn as_bytes(&self) -> &[u8; 16] {
                self.0.as_bytes()
            }

            #[doc = concat!("Returns the UUID backing this ", $kind, ".")]
            pub const fn as_uuid(self) -> Uuid {
                self.0
            }
        }
    };
}

non_nil_uuid_type!(IndexOperationId, "index operation ID");
non_nil_uuid_type!(WriterEpoch, "writer epoch");

/// Element family owned by an index.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum IndexElementKind {
    /// Node-backed index.
    Node = 0x01,
    /// Edge-backed index.
    Edge = 0x02,
}

impl From<IndexElementKind> for helix_planner::catalog::ElementKind {
    fn from(kind: IndexElementKind) -> Self {
        match kind {
            IndexElementKind::Node => Self::Node,
            IndexElementKind::Edge => Self::Edge,
        }
    }
}

/// Logical identity lane. Full settings remain in the validated definition.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum IndexIdentityFamily {
    /// Secondary equality lane.
    SecondaryEquality = 0x01,
    /// Secondary range lane.
    SecondaryRange = 0x02,
    /// Vector lane.
    Vector = 0x03,
    /// Text lane.
    Text = 0x04,
    /// Substring lane.
    Substring = 0x05,
}

/// Scoped logical identity used by the canonical index-record key and value.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct IndexIdentity {
    family: IndexIdentityFamily,
    element_kind: IndexElementKind,
    label: IndexComponent,
    property: IndexComponent,
}

impl IndexIdentity {
    /// Constructs a logical identity from already validated components.
    pub const fn new(
        family: IndexIdentityFamily,
        element_kind: IndexElementKind,
        label: IndexComponent,
        property: IndexComponent,
    ) -> Self {
        Self {
            family,
            element_kind,
            label,
            property,
        }
    }

    /// Returns the logical family lane.
    pub const fn family(&self) -> IndexIdentityFamily {
        self.family
    }

    /// Returns the node/edge kind.
    pub const fn element_kind(&self) -> IndexElementKind {
        self.element_kind
    }

    /// Returns the validated label.
    pub const fn label(&self) -> &IndexComponent {
        &self.label
    }

    /// Returns the validated property.
    pub const fn property(&self) -> &IndexComponent {
        &self.property
    }
}

/// Canonical V2 secondary-index definition.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ValidatedSecondaryIndexDefinition {
    /// Node equality lane, optionally unique.
    NodeEquality {
        /// Label scope.
        label: IndexComponent,
        /// Indexed property.
        property: IndexComponent,
        /// Whether values must be unique.
        unique: bool,
    },
    /// Node range lane.
    NodeRange {
        /// Label scope.
        label: IndexComponent,
        /// Indexed property.
        property: IndexComponent,
        /// Physical ordering.
        direction: RangeIndexDirection,
    },
    /// Edge equality lane, optionally unique.
    EdgeEquality {
        /// Label scope.
        label: IndexComponent,
        /// Indexed property.
        property: IndexComponent,
        /// Whether values must be unique across every edge of the label.
        unique: bool,
    },
    /// Edge range lane.
    EdgeRange {
        /// Label scope.
        label: IndexComponent,
        /// Indexed property.
        property: IndexComponent,
        /// Physical ordering.
        direction: RangeIndexDirection,
    },
}

impl ValidatedSecondaryIndexDefinition {
    /// Returns the canonical logical identity.
    pub fn identity(&self) -> IndexIdentity {
        let (family, element_kind, label, property) = match self {
            Self::NodeEquality {
                label, property, ..
            } => (
                IndexIdentityFamily::SecondaryEquality,
                IndexElementKind::Node,
                label,
                property,
            ),
            Self::NodeRange {
                label, property, ..
            } => (
                IndexIdentityFamily::SecondaryRange,
                IndexElementKind::Node,
                label,
                property,
            ),
            Self::EdgeEquality {
                label, property, ..
            } => (
                IndexIdentityFamily::SecondaryEquality,
                IndexElementKind::Edge,
                label,
                property,
            ),
            Self::EdgeRange {
                label, property, ..
            } => (
                IndexIdentityFamily::SecondaryRange,
                IndexElementKind::Edge,
                label,
                property,
            ),
        };
        IndexIdentity::new(family, element_kind, label.clone(), property.clone())
    }

    /// Returns the node/edge kind.
    pub const fn element_kind(&self) -> IndexElementKind {
        match self {
            Self::NodeEquality { .. } | Self::NodeRange { .. } => IndexElementKind::Node,
            Self::EdgeEquality { .. } | Self::EdgeRange { .. } => IndexElementKind::Edge,
        }
    }

    /// Returns the logical equality/range family lane.
    pub const fn identity_family(&self) -> IndexIdentityFamily {
        match self {
            Self::NodeEquality { .. } | Self::EdgeEquality { .. } => {
                IndexIdentityFamily::SecondaryEquality
            }
            Self::NodeRange { .. } | Self::EdgeRange { .. } => IndexIdentityFamily::SecondaryRange,
        }
    }

    /// Returns the validated label.
    pub const fn label(&self) -> &IndexComponent {
        match self {
            Self::NodeEquality { label, .. }
            | Self::NodeRange { label, .. }
            | Self::EdgeEquality { label, .. }
            | Self::EdgeRange { label, .. } => label,
        }
    }

    /// Returns the validated property.
    pub const fn property(&self) -> &IndexComponent {
        match self {
            Self::NodeEquality { property, .. }
            | Self::NodeRange { property, .. }
            | Self::EdgeEquality { property, .. }
            | Self::EdgeRange { property, .. } => property,
        }
    }

    /// Returns whether this is a unique node- or edge-equality definition.
    pub const fn unique(&self) -> bool {
        match self {
            Self::NodeEquality { unique, .. } | Self::EdgeEquality { unique, .. } => *unique,
            Self::NodeRange { .. } | Self::EdgeRange { .. } => false,
        }
    }

    /// Returns range ordering; equality definitions have canonical ascending ordering.
    pub const fn direction(&self) -> RangeIndexDirection {
        match self {
            Self::NodeRange { direction, .. } | Self::EdgeRange { direction, .. } => *direction,
            Self::NodeEquality { .. } | Self::EdgeEquality { .. } => RangeIndexDirection::Asc,
        }
    }

    /// Converts the durable semantic value into the non-persisted runtime adapter.
    pub fn to_runtime(&self) -> SecondaryIndexDefinition {
        match self {
            Self::NodeEquality {
                label,
                property,
                unique: false,
            } => SecondaryIndexDefinition::node_equality(label.as_str(), property.as_str())
                .expect("V2 components satisfy runtime validation"),
            Self::NodeEquality {
                label,
                property,
                unique: true,
            } => SecondaryIndexDefinition::node_unique_equality(label.as_str(), property.as_str())
                .expect("V2 components satisfy runtime validation"),
            Self::NodeRange {
                label,
                property,
                direction,
            } => SecondaryIndexDefinition::node_range_with_direction(
                label.as_str(),
                property.as_str(),
                *direction,
            )
            .expect("V2 components satisfy runtime validation"),
            Self::EdgeEquality {
                label,
                property,
                unique: false,
            } => SecondaryIndexDefinition::edge_equality(label.as_str(), property.as_str())
                .expect("V2 components satisfy runtime validation"),
            Self::EdgeEquality {
                label,
                property,
                unique: true,
            } => SecondaryIndexDefinition::edge_unique_equality(label.as_str(), property.as_str())
                .expect("V2 components satisfy runtime validation"),
            Self::EdgeRange {
                label,
                property,
                direction,
            } => SecondaryIndexDefinition::edge_range_with_direction(
                label.as_str(),
                property.as_str(),
                *direction,
            )
            .expect("V2 components satisfy runtime validation"),
        }
    }
}

impl TryFrom<SecondaryIndexDefinition> for ValidatedSecondaryIndexDefinition {
    type Error = IndexV2ModelError;

    fn try_from(value: SecondaryIndexDefinition) -> Result<Self, Self::Error> {
        Ok(match value {
            SecondaryIndexDefinition::NodeEquality {
                label,
                property,
                unique,
            } => Self::NodeEquality {
                label: IndexComponent::try_new("label", label)?,
                property: IndexComponent::try_new("property", property)?,
                unique,
            },
            SecondaryIndexDefinition::NodeRange {
                label,
                property,
                direction,
            } => Self::NodeRange {
                label: IndexComponent::try_new("label", label)?,
                property: IndexComponent::try_new("property", property)?,
                direction,
            },
            SecondaryIndexDefinition::EdgeEquality {
                label,
                property,
                unique,
            } => Self::EdgeEquality {
                label: IndexComponent::try_new("label", label)?,
                property: IndexComponent::try_new("property", property)?,
                unique,
            },
            SecondaryIndexDefinition::EdgeRange {
                label,
                property,
                direction,
            } => Self::EdgeRange {
                label: IndexComponent::try_new("label", label)?,
                property: IndexComponent::try_new("property", property)?,
                direction,
            },
        })
    }
}

/// Predicate-agnostic routing rows available to one vector generation.
///
/// This is generation metadata rather than a best-effort row probe: a search
/// may use the directory only when the complete generation was built with it.
///
/// It is stored as the tag of the vector physical generation, which
/// `encoding::v2::values::codec` writes and reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum VectorRoutingLayoutV2 {
    /// Historical and adopted physical generations contain no routing directory.
    LegacyHnsw,
    /// Every canonical vector row has one SimHash-ordered directory marker.
    SimHashDirectoryV1,
}

/// Strict canonical V2 vector-index definition.
///
/// The settings are held in the parameter types of the runtime
/// [`VectorIndexDefinition`], so the settings of every stored definition are
/// settings the runtime accepts: `m0` and `ef_construction` are at least
/// `m`, and each number is inside its parameter's range.
///
/// [`Self::try_new`] is the only constructor and takes each count as a
/// `u32`, the width the record stores, so the accessors return that width
/// without loss.
///
/// ```
/// use db::index_lifecycle::{IndexElementKind, ValidatedVectorIndexDefinition};
/// use db::search::vector::VectorDistanceMetric;
///
/// let definition = |m, m0, ef_construction| {
///     ValidatedVectorIndexDefinition::try_new(
///         IndexElementKind::Node,
///         "Doc",
///         "embedding",
///         None::<&str>,
///         3,
///         VectorDistanceMetric::Cosine,
///         m,
///         m0,
///         ef_construction,
///         0.5,
///         43,
///         0.8,
///         true,
///         0.1,
///     )
/// };
/// let stored = definition(4, 8, 12)?;
/// let runtime = stored.to_runtime();
/// assert_eq!((runtime.m(), runtime.m0(), runtime.ef_construction()), (4, 8, 12));
/// assert_eq!(ValidatedVectorIndexDefinition::try_from_runtime(&runtime)?, stored);
///
/// assert!(definition(16, 15, 200).is_err());
/// assert!(definition(16, 32, 15).is_err());
/// # Ok::<(), db::index_lifecycle::IndexV2ModelError>(())
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct ValidatedVectorIndexDefinition {
    element_kind: IndexElementKind,
    label: IndexComponent,
    property: IndexComponent,
    tenant_property: Option<IndexComponent>,
    dimension: VectorDimension,
    metric: VectorDistanceMetric,
    codec: vector_values::ActiveVectorCodec,
    m: parameters::Connections,
    m0: parameters::Layer0Connections,
    ef_construction: parameters::ConstructionBeamWidth,
    ml: parameters::LayerMultiplier,
    // This setting and the three below are part of the definition's identity;
    // search reads none of them.
    simhash_threshold: parameters::CollisionThreshold,
    sampling_ratio: parameters::UnitInterval,
    adaptive_enabled: bool,
    adaptive_failure_probability: parameters::FailureProbability,
}

// Every floating-point field is finite by construction, so structural equality
// is reflexive and the definition satisfies `Eq`'s contract.
impl Eq for ValidatedVectorIndexDefinition {}

impl ValidatedVectorIndexDefinition {
    /// Strictly validates a runtime vector definition without clamping fields.
    pub fn try_from_runtime(value: &VectorIndexDefinition) -> Result<Self, IndexV2ModelError> {
        let dimension = u32::try_from(value.dimension())
            .map_err(|_| IndexV2ModelError::VectorSettingOverflow { field: "dimension" })?;
        let m = u32::try_from(value.m())
            .map_err(|_| IndexV2ModelError::VectorSettingOverflow { field: "m" })?;
        let m0 = u32::try_from(value.m0())
            .map_err(|_| IndexV2ModelError::VectorSettingOverflow { field: "m0" })?;
        let ef_construction = u32::try_from(value.ef_construction()).map_err(|_| {
            IndexV2ModelError::VectorSettingOverflow {
                field: "ef_construction",
            }
        })?;
        let simhash_threshold = u32::try_from(value.simhash_threshold()).map_err(|_| {
            IndexV2ModelError::VectorSettingOverflow {
                field: "simhash_threshold",
            }
        })?;
        Self::try_new(
            match value.element_type() {
                VectorElementType::Node => IndexElementKind::Node,
                VectorElementType::Edge => IndexElementKind::Edge,
            },
            value.label(),
            value.property(),
            value.tenant_property(),
            dimension,
            value.metric(),
            m,
            m0,
            ef_construction,
            value.ml(),
            simhash_threshold,
            value.sampling_ratio(),
            value.adaptive_enabled(),
            value.adaptive_failure_prob(),
        )
    }

    /// Constructs a strict f32 V2 vector definition from the numbers a record
    /// stores.
    ///
    /// Every setting must satisfy its runtime parameter type: counts are
    /// non-zero, `m0` and `ef_construction` are at least `m`, `ml` is finite
    /// and positive, the SimHash threshold is at most the SimHash width and
    /// the sampling ratio is within `[0, 1]`. The failure probability is
    /// further limited to `[1e-6, 0.999999]`.
    #[allow(clippy::too_many_arguments)]
    pub fn try_new(
        element_kind: IndexElementKind,
        label: impl Into<String>,
        property: impl Into<String>,
        tenant_property: Option<impl Into<String>>,
        dimension: u32,
        metric: VectorDistanceMetric,
        m: u32,
        m0: u32,
        ef_construction: u32,
        ml: f32,
        simhash_threshold: u32,
        sampling_ratio: f32,
        adaptive_enabled: bool,
        adaptive_failure_probability: f32,
    ) -> Result<Self, IndexV2ModelError> {
        let dimension = VectorDimension::try_new(dimension as usize).map_err(|_| {
            IndexV2ModelError::InvalidVectorSetting {
                field: "dimension",
                reason: "must be non-zero",
            }
        })?;
        let m = parameters::Connections::try_new(m as usize).map_err(|_| {
            IndexV2ModelError::InvalidVectorSetting {
                field: "m",
                reason: "must be non-zero",
            }
        })?;
        let m0 = parameters::Layer0Connections::try_new(m0 as usize, m).map_err(|error| {
            IndexV2ModelError::InvalidVectorSetting {
                field: "m0",
                reason: if matches!(error, parameters::VectorParameterError::Zero { .. }) {
                    "must be non-zero"
                } else {
                    "must be at least m"
                },
            }
        })?;
        let ef_construction =
            parameters::ConstructionBeamWidth::try_new(ef_construction as usize, m).map_err(
                |error| IndexV2ModelError::InvalidVectorSetting {
                    field: "ef_construction",
                    reason: if matches!(error, parameters::VectorParameterError::Zero { .. }) {
                        "must be non-zero"
                    } else {
                        "must be at least m"
                    },
                },
            )?;
        let ml = parameters::LayerMultiplier::try_new(ml).map_err(|_| {
            IndexV2ModelError::InvalidVectorSetting {
                field: "ml",
                reason: "must be finite and positive",
            }
        })?;
        let simhash_threshold =
            parameters::CollisionThreshold::try_new(simhash_threshold as usize, SIMHASH_BIT_WIDTH)
                .map_err(|_| IndexV2ModelError::InvalidVectorSetting {
                    field: "simhash_threshold",
                    reason: "exceeds SimHash bit width",
                })?;
        let sampling_ratio = parameters::UnitInterval::try_new(sampling_ratio).map_err(|_| {
            IndexV2ModelError::InvalidVectorSetting {
                field: "sampling_ratio",
                reason: "must be finite and within [0, 1]",
            }
        })?;
        // The stored range is narrower than the open interval the parameter
        // type allows, and stays that way so that no record holds a value an
        // earlier release refuses to decode.
        let adaptive_failure_probability =
            parameters::FailureProbability::try_new(adaptive_failure_probability)
                .ok()
                .filter(|probability| (1e-6..=0.999_999).contains(&probability.get()))
                .ok_or(IndexV2ModelError::InvalidVectorSetting {
                    field: "adaptive_failure_probability",
                    reason: "must be finite and within [1e-6, 0.999999]",
                })?;
        Ok(Self {
            element_kind,
            label: IndexComponent::try_new("label", label)?,
            property: IndexComponent::try_new("property", property)?,
            tenant_property: tenant_property
                .map(|property| IndexComponent::try_new("tenant property", property))
                .transpose()?,
            dimension,
            metric,
            codec: vector_values::ActiveVectorCodec::F32V1,
            m,
            m0,
            ef_construction,
            ml,
            simhash_threshold,
            sampling_ratio,
            adaptive_enabled,
            adaptive_failure_probability,
        })
    }

    /// Returns the canonical logical identity.
    pub fn identity(&self) -> IndexIdentity {
        IndexIdentity::new(
            IndexIdentityFamily::Vector,
            self.element_kind,
            self.label.clone(),
            self.property.clone(),
        )
    }

    /// Returns the node/edge kind.
    pub const fn element_kind(&self) -> IndexElementKind {
        self.element_kind
    }

    /// Returns the validated label.
    pub const fn label(&self) -> &IndexComponent {
        &self.label
    }

    /// Returns the validated property.
    pub const fn property(&self) -> &IndexComponent {
        &self.property
    }

    /// Returns the optional tenant partition property.
    pub fn tenant_property(&self) -> Option<&IndexComponent> {
        self.tenant_property.as_ref()
    }

    /// Returns the non-zero dimension.
    pub const fn dimension(&self) -> u32 {
        self.dimension.get() as u32
    }

    /// Returns the distance metric.
    pub const fn metric(&self) -> VectorDistanceMetric {
        self.metric
    }

    /// Returns the only active production codec.
    pub const fn codec(&self) -> vector_values::ActiveVectorCodec {
        self.codec
    }

    /// Returns HNSW M.
    pub const fn m(&self) -> u32 {
        self.m.get() as u32
    }

    /// Returns HNSW M0, which is at least M.
    pub const fn m0(&self) -> u32 {
        self.m0.get() as u32
    }

    /// Returns the construction beam width, which is at least M.
    pub const fn ef_construction(&self) -> u32 {
        self.ef_construction.get() as u32
    }

    /// Returns the level multiplier.
    pub const fn ml(&self) -> f32 {
        self.ml.get()
    }

    /// Returns the SimHash collision threshold.
    pub const fn simhash_threshold(&self) -> u32 {
        self.simhash_threshold.get() as u32
    }

    /// Returns the layer-zero sampling ratio.
    pub const fn sampling_ratio(&self) -> f32 {
        self.sampling_ratio.get()
    }

    /// Returns whether adaptive traversal is active.
    pub const fn adaptive_enabled(&self) -> bool {
        self.adaptive_enabled
    }

    /// Returns the adaptive failure probability.
    pub const fn adaptive_failure_probability(&self) -> f32 {
        self.adaptive_failure_probability.get()
    }

    /// Converts the durable semantic value into the non-persisted runtime adapter.
    ///
    /// The settings are already the runtime's parameter types and are handed
    /// over as they are. Only the label, property and tenant property are
    /// checked again, because the runtime also refuses a blank name and the
    /// internal scope separator.
    pub fn to_runtime(&self) -> VectorIndexDefinition {
        VectorIndexDefinition::from_validated_settings(
            match self.element_kind {
                IndexElementKind::Node => VectorElementType::Node,
                IndexElementKind::Edge => VectorElementType::Edge,
            },
            self.label.as_str(),
            self.property.as_str(),
            self.tenant_property.as_ref().map(IndexComponent::as_str),
            self.dimension,
            self.metric,
            self.m,
            self.m0,
            self.ef_construction,
            self.ml,
            self.simhash_threshold,
            self.sampling_ratio,
            self.adaptive_enabled,
            self.adaptive_failure_probability,
        )
        .expect("V2 vector components satisfy runtime validation")
    }
}

/// Canonical V2 text-index definition.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ValidatedTextIndexDefinition {
    element_kind: IndexElementKind,
    label: IndexComponent,
    property: IndexComponent,
    tenant_property: Option<IndexComponent>,
    analyzer: TextAnalyzerKind,
    positions_enabled: bool,
}

impl ValidatedTextIndexDefinition {
    /// Strictly validates a runtime text definition.
    pub fn try_from_runtime(value: &TextIndexDefinition) -> Result<Self, IndexV2ModelError> {
        Ok(Self {
            element_kind: match value.element_type() {
                TextElementType::Node => IndexElementKind::Node,
                TextElementType::Edge => IndexElementKind::Edge,
            },
            label: IndexComponent::try_new("label", value.label())?,
            property: IndexComponent::try_new("property", value.property())?,
            tenant_property: value
                .tenant_property()
                .map(|property| IndexComponent::try_new("tenant property", property))
                .transpose()?,
            analyzer: value.analyzer(),
            positions_enabled: value.positions_enabled(),
        })
    }

    /// Constructs a strict V2 text definition.
    pub fn try_new(
        element_kind: IndexElementKind,
        label: impl Into<String>,
        property: impl Into<String>,
        tenant_property: Option<impl Into<String>>,
        analyzer: TextAnalyzerKind,
        positions_enabled: bool,
    ) -> Result<Self, IndexV2ModelError> {
        Ok(Self {
            element_kind,
            label: IndexComponent::try_new("label", label)?,
            property: IndexComponent::try_new("property", property)?,
            tenant_property: tenant_property
                .map(|property| IndexComponent::try_new("tenant property", property))
                .transpose()?,
            analyzer,
            positions_enabled,
        })
    }

    /// Returns the canonical logical identity.
    pub fn identity(&self) -> IndexIdentity {
        IndexIdentity::new(
            IndexIdentityFamily::Text,
            self.element_kind,
            self.label.clone(),
            self.property.clone(),
        )
    }

    /// Returns the node/edge kind.
    pub const fn element_kind(&self) -> IndexElementKind {
        self.element_kind
    }

    /// Returns the validated label.
    pub const fn label(&self) -> &IndexComponent {
        &self.label
    }

    /// Returns the validated property.
    pub const fn property(&self) -> &IndexComponent {
        &self.property
    }

    /// Returns the optional tenant property.
    pub fn tenant_property(&self) -> Option<&IndexComponent> {
        self.tenant_property.as_ref()
    }

    /// Returns the analyzer preset.
    pub const fn analyzer(&self) -> TextAnalyzerKind {
        self.analyzer
    }

    /// Returns whether positions are recorded.
    pub const fn positions_enabled(&self) -> bool {
        self.positions_enabled
    }

    /// Converts the durable semantic value into the non-persisted runtime adapter.
    pub fn to_runtime(&self) -> TextIndexDefinition {
        let definition = match self.element_kind {
            IndexElementKind::Node => {
                TextIndexDefinition::new_node(self.label.as_str(), self.property.as_str())
            }
            IndexElementKind::Edge => {
                TextIndexDefinition::new_edge(self.label.as_str(), self.property.as_str())
            }
        }
        .expect("V2 text components satisfy runtime validation")
        .with_analyzer(self.analyzer)
        .with_positions_enabled(self.positions_enabled);
        definition
            .with_tenant_property_option(
                self.tenant_property
                    .as_ref()
                    .map(|property| property.as_str()),
            )
            .expect("V2 tenant property satisfies runtime validation")
    }
}

/// Property component of the identity of an [`SubstringSource::AllStrings`]
/// substring index. A [`SubstringSource::Property`] source never names it,
/// so the two sources never share an identity.
pub const ALL_STRINGS_PROPERTY: &str = "$strings";

/// Text a substring index covers.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum SubstringSource {
    /// The String value of one property.
    Property(IndexComponent),
    /// Every String user property, in stored order, joined with `\n`.
    AllStrings,
}

/// Canonical V2 substring-index definition.
///
/// A substring index is a logical kind carried on the text physical lifecycle:
/// its generations are [`PhysicalGeneration::Text`] and its operations are
/// text operations, while its identity lane is
/// [`IndexIdentityFamily::Substring`].
///
/// ```
/// use db::index_lifecycle::{
///     IndexElementKind, IndexIdentityFamily, IndexV2ModelError, SubstringSource,
///     ValidatedSubstringIndexDefinition, ALL_STRINGS_PROPERTY,
/// };
/// use helix_grep::gram::Scheme;
///
/// let all = ValidatedSubstringIndexDefinition::try_new(
///     IndexElementKind::Node,
///     "Resource",
///     SubstringSource::AllStrings,
///     Scheme::V1,
/// )
/// .unwrap();
/// assert_eq!(all.identity().family(), IndexIdentityFamily::Substring);
/// assert_eq!(all.identity().property().as_str(), ALL_STRINGS_PROPERTY);
///
/// let reserved = ValidatedSubstringIndexDefinition::property(
///     IndexElementKind::Node,
///     "Resource",
///     ALL_STRINGS_PROPERTY,
///     Scheme::V1,
/// );
/// assert_eq!(reserved, Err(IndexV2ModelError::ReservedSubstringProperty));
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ValidatedSubstringIndexDefinition {
    element_kind: IndexElementKind,
    label: IndexComponent,
    source: SubstringSource,
    scheme: gram::Scheme,
}

impl ValidatedSubstringIndexDefinition {
    /// Constructs a strict V2 substring definition. A property source must
    /// not name [`ALL_STRINGS_PROPERTY`].
    pub fn try_new(
        element_kind: IndexElementKind,
        label: impl Into<String>,
        source: SubstringSource,
        scheme: gram::Scheme,
    ) -> Result<Self, IndexV2ModelError> {
        if matches!(&source, SubstringSource::Property(property) if property.as_str() == ALL_STRINGS_PROPERTY)
        {
            return Err(IndexV2ModelError::ReservedSubstringProperty);
        }
        Ok(Self {
            element_kind,
            label: IndexComponent::try_new("label", label)?,
            source,
            scheme,
        })
    }

    /// Constructs a strict V2 substring definition over one property.
    pub fn property(
        element_kind: IndexElementKind,
        label: impl Into<String>,
        property: impl Into<String>,
        scheme: gram::Scheme,
    ) -> Result<Self, IndexV2ModelError> {
        Self::try_new(
            element_kind,
            label,
            SubstringSource::Property(IndexComponent::try_new("property", property)?),
            scheme,
        )
    }

    /// Returns the canonical logical identity: the property, or
    /// [`ALL_STRINGS_PROPERTY`] for an all-strings source.
    pub fn identity(&self) -> IndexIdentity {
        IndexIdentity::new(
            IndexIdentityFamily::Substring,
            self.element_kind,
            self.label.clone(),
            match &self.source {
                SubstringSource::Property(property) => property.clone(),
                SubstringSource::AllStrings => IndexComponent(ALL_STRINGS_PROPERTY.to_owned()),
            },
        )
    }

    /// Returns the node/edge kind.
    pub const fn element_kind(&self) -> IndexElementKind {
        self.element_kind
    }

    /// Returns the validated label.
    pub const fn label(&self) -> &IndexComponent {
        &self.label
    }

    /// Returns the indexed text source.
    pub const fn source(&self) -> &SubstringSource {
        &self.source
    }

    /// Returns the frozen gram scheme.
    pub const fn scheme(&self) -> gram::Scheme {
        self.scheme
    }
}

/// Only definitions accepted by canonical V2 persistence.
#[derive(Debug, Clone, PartialEq)]
pub enum ValidatedDynamicIndexDefinition {
    /// Secondary equality/range definition.
    Secondary(ValidatedSecondaryIndexDefinition),
    /// Strict f32 vector definition.
    Vector(ValidatedVectorIndexDefinition),
    /// Text definition.
    Text(ValidatedTextIndexDefinition),
    /// Substring definition, carried on the text physical lifecycle.
    Substring(ValidatedSubstringIndexDefinition),
}

impl ValidatedDynamicIndexDefinition {
    /// Returns the canonical identity derived from the definition itself.
    pub fn identity(&self) -> IndexIdentity {
        match self {
            Self::Secondary(definition) => definition.identity(),
            Self::Vector(definition) => definition.identity(),
            Self::Text(definition) => definition.identity(),
            Self::Substring(definition) => definition.identity(),
        }
    }

    /// Returns the family of the physical generation this definition requires.
    pub const fn family(&self) -> IndexDefinitionFamily {
        match self {
            Self::Secondary(_) => IndexDefinitionFamily::Secondary,
            Self::Vector(_) => IndexDefinitionFamily::Vector,
            Self::Text(_) | Self::Substring(_) => IndexDefinitionFamily::Text,
        }
    }
}

impl TryFrom<SecondaryIndexDefinition> for ValidatedDynamicIndexDefinition {
    type Error = IndexV2ModelError;

    fn try_from(value: SecondaryIndexDefinition) -> Result<Self, Self::Error> {
        Ok(Self::Secondary(value.try_into()?))
    }
}

impl TryFrom<VectorIndexDefinition> for ValidatedDynamicIndexDefinition {
    type Error = IndexV2ModelError;

    fn try_from(value: VectorIndexDefinition) -> Result<Self, Self::Error> {
        Ok(Self::Vector(
            ValidatedVectorIndexDefinition::try_from_runtime(&value)?,
        ))
    }
}

impl TryFrom<TextIndexDefinition> for ValidatedDynamicIndexDefinition {
    type Error = IndexV2ModelError;

    fn try_from(value: TextIndexDefinition) -> Result<Self, Self::Error> {
        Ok(Self::Text(ValidatedTextIndexDefinition::try_from_runtime(
            &value,
        )?))
    }
}

/// Three physical index families.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum IndexDefinitionFamily {
    /// Secondary physical rows.
    Secondary = 0x01,
    /// Vector physical rows.
    Vector = 0x02,
    /// Text physical rows.
    Text = 0x03,
}

/// Exact metric/codec/score contract of one vector physical generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct VectorGenerationDescriptor {
    dimension: VectorDimension,
    metric: VectorDistanceMetric,
    codec: vector_values::ActiveVectorCodec,
    score_semantic: vector_values::ActiveScoreSemantic,
    cosine_norm_policy: vector_values::CosineNormPolicyId,
    routing_layout: VectorRoutingLayoutV2,
}

impl VectorGenerationDescriptor {
    /// Derives the only legal active descriptor for a validated definition.
    ///
    /// The score semantic and cosine norm policy are those of the metric's
    /// distance kernel.
    pub fn for_definition(definition: &ValidatedVectorIndexDefinition) -> Self {
        let semantics = distance::with_distance!(definition.metric(), D => D::SEMANTICS);
        Self {
            dimension: definition.dimension,
            metric: definition.metric(),
            codec: definition.codec(),
            score_semantic: semantics.score(),
            cosine_norm_policy: semantics.cosine_norm(),
            routing_layout: VectorRoutingLayoutV2::SimHashDirectoryV1,
        }
    }

    /// Derives the descriptor for a byte-compatible pre-directory generation.
    pub fn legacy_for_definition(definition: &ValidatedVectorIndexDefinition) -> Self {
        Self {
            routing_layout: VectorRoutingLayoutV2::LegacyHnsw,
            ..Self::for_definition(definition)
        }
    }

    /// Validates a decoded descriptor tuple without accepting future codecs.
    pub fn try_new(
        dimension: u32,
        metric: VectorDistanceMetric,
        codec: vector_values::ActiveVectorCodec,
        score_semantic: vector_values::ActiveScoreSemantic,
        cosine_norm_policy: vector_values::CosineNormPolicyId,
    ) -> Result<Self, IndexV2ModelError> {
        Self::try_new_with_routing(
            dimension,
            metric,
            codec,
            score_semantic,
            cosine_norm_policy,
            VectorRoutingLayoutV2::SimHashDirectoryV1,
        )
    }

    /// Validates a decoded descriptor tuple and its routing capability.
    pub fn try_new_with_routing(
        dimension: u32,
        metric: VectorDistanceMetric,
        codec: vector_values::ActiveVectorCodec,
        score_semantic: vector_values::ActiveScoreSemantic,
        cosine_norm_policy: vector_values::CosineNormPolicyId,
        routing_layout: VectorRoutingLayoutV2,
    ) -> Result<Self, IndexV2ModelError> {
        let dimension = VectorDimension::try_new(dimension as usize).map_err(|_| {
            IndexV2ModelError::InvalidVectorSetting {
                field: "descriptor dimension",
                reason: "must be non-zero",
            }
        })?;
        let semantics = distance::with_distance!(metric, D => D::SEMANTICS);
        if score_semantic != semantics.score() || cosine_norm_policy != semantics.cosine_norm() {
            return Err(IndexV2ModelError::VectorDescriptorMismatch);
        }
        Ok(Self {
            dimension,
            metric,
            codec,
            score_semantic,
            cosine_norm_policy,
            routing_layout,
        })
    }

    /// Returns the dimension, which was read from a `u32`.
    pub const fn dimension(self) -> u32 {
        self.dimension.get() as u32
    }

    /// Returns the metric.
    pub const fn metric(self) -> VectorDistanceMetric {
        self.metric
    }

    /// Returns the codec.
    pub const fn codec(self) -> vector_values::ActiveVectorCodec {
        self.codec
    }

    /// Returns the stable score meaning.
    pub const fn score_semantic(self) -> vector_values::ActiveScoreSemantic {
        self.score_semantic
    }

    /// Returns the cosine norm policy.
    pub const fn cosine_norm_policy(self) -> vector_values::CosineNormPolicyId {
        self.cosine_norm_policy
    }

    /// Returns the exact predicate-agnostic routing layout.
    pub const fn routing_layout(self) -> VectorRoutingLayoutV2 {
        self.routing_layout
    }

    /// Checks semantic compatibility with a canonical definition.
    ///
    /// Both routing layouts are legal for the same vector semantics; the
    /// layout controls only which restricted-search accelerators may be used.
    pub fn matches_definition(self, definition: &ValidatedVectorIndexDefinition) -> bool {
        let current = Self::for_definition(definition);
        self.dimension == current.dimension
            && self.metric == current.metric
            && self.codec == current.codec
            && self.score_semantic == current.score_semantic
            && self.cosine_norm_policy == current.cosine_norm_policy
    }
}

/// Closed physical generation descriptor.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum PhysicalGeneration {
    /// Generation-qualified secondary rows.
    Secondary {
        /// Logical generation.
        generation: IndexGenerationId,
    },
    /// Generation-qualified vector rows with closed physical ownership.
    Vector {
        /// Logical generation.
        generation: IndexGenerationId,
        /// Unpartitioned or tenant-partitioned physical ownership.
        layout: VectorPhysicalLayout,
        /// Exact vector semantics.
        descriptor: VectorGenerationDescriptor,
    },
    /// Generation-qualified text rows.
    Text {
        /// Logical generation.
        generation: IndexGenerationId,
    },
}

/// Physical ownership allowed by a validated vector definition.
///
/// Unpartitioned generations own one namespace directly. Partitioned
/// generations resolve each canonical tenant value through a durable V2
/// mapping, so no meaningless generation-wide namespace can be constructed.
///
/// ```
/// use db::index_lifecycle::{VectorPhysicalIndexId, VectorPhysicalLayout};
///
/// let layout = VectorPhysicalLayout::Unpartitioned {
///     physical_index_id: VectorPhysicalIndexId::initial(),
/// };
/// assert_eq!(layout.physical_index_id(), Some(VectorPhysicalIndexId::initial()));
/// assert_eq!(VectorPhysicalLayout::Partitioned.physical_index_id(), None);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum VectorPhysicalLayout {
    /// One physical HNSW namespace owned by the complete generation.
    Unpartitioned {
        /// Fresh collision-free vector row namespace.
        physical_index_id: VectorPhysicalIndexId,
    },
    /// One durable mapping and physical namespace per canonical tenant value.
    Partitioned,
}

impl VectorPhysicalLayout {
    /// Returns the directly owned namespace only for an unpartitioned layout.
    pub const fn physical_index_id(self) -> Option<VectorPhysicalIndexId> {
        match self {
            Self::Unpartitioned { physical_index_id } => Some(physical_index_id),
            Self::Partitioned => None,
        }
    }
}

impl PhysicalGeneration {
    /// Returns the logical generation.
    pub const fn generation(&self) -> IndexGenerationId {
        match self {
            Self::Secondary { generation }
            | Self::Vector { generation, .. }
            | Self::Text { generation } => *generation,
        }
    }

    /// Returns the physical family.
    pub const fn family(&self) -> IndexDefinitionFamily {
        match self {
            Self::Secondary { .. } => IndexDefinitionFamily::Secondary,
            Self::Vector { .. } => IndexDefinitionFamily::Vector,
            Self::Text { .. } => IndexDefinitionFamily::Text,
        }
    }
}

/// Canonical persisted lifecycle state.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum IndexStateV2 {
    /// Hidden physical construction is in progress.
    Building {
        /// Candidate generation.
        physical: PhysicalGeneration,
        /// Owning build operation.
        build_operation_id: IndexOperationId,
    },
    /// The exact physical generation is planner-visible.
    Active {
        /// Active generation.
        physical: PhysicalGeneration,
        /// Retained completed build operation.
        completed_build_operation_id: IndexOperationId,
    },
    /// A build is being rolled back.
    Aborting {
        /// Candidate generation being removed.
        physical: PhysicalGeneration,
        /// Original build operation, now executing abort progress.
        build_operation_id: IndexOperationId,
    },
    /// An active generation is draining and being removed.
    Dropping {
        /// Active generation being removed.
        physical: PhysicalGeneration,
        /// Owning drop operation.
        drop_operation_id: IndexOperationId,
    },
    /// No physical generation is visible or retained.
    Dropped {
        /// Last generation, retained for checked recreation.
        last_generation: IndexGenerationId,
        /// Completed abort/drop operation.
        completed_operation_id: IndexOperationId,
    },
}

impl IndexStateV2 {
    /// Returns a stable state name for diagnostics.
    pub const fn name(&self) -> &'static str {
        match self {
            Self::Building { .. } => "building",
            Self::Active { .. } => "active",
            Self::Aborting { .. } => "aborting",
            Self::Dropping { .. } => "dropping",
            Self::Dropped { .. } => "dropped",
        }
    }

    /// Returns the current or last logical generation.
    pub const fn generation(&self) -> IndexGenerationId {
        match self {
            Self::Building { physical, .. }
            | Self::Active { physical, .. }
            | Self::Aborting { physical, .. }
            | Self::Dropping { physical, .. } => physical.generation(),
            Self::Dropped {
                last_generation, ..
            } => *last_generation,
        }
    }

    /// Returns the physical generation when one still exists.
    pub const fn physical(&self) -> Option<&PhysicalGeneration> {
        match self {
            Self::Building { physical, .. }
            | Self::Active { physical, .. }
            | Self::Aborting { physical, .. }
            | Self::Dropping { physical, .. } => Some(physical),
            Self::Dropped { .. } => None,
        }
    }
}

/// Explicit legal state transition request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IndexStateTransition {
    /// Publish a successfully built generation.
    Activate,
    /// Publish the directory routing capability for one unchanged active vector generation.
    PublishSimHashDirectoryV1,
    /// Convert build progress into abort cleanup.
    BeginAbort,
    /// Complete build-abort cleanup.
    CompleteAbort,
    /// Begin dropping an active generation.
    BeginDrop {
        /// Newly allocated drop operation.
        drop_operation_id: IndexOperationId,
    },
    /// Complete drop cleanup.
    CompleteDrop,
    /// Recreate a dropped logical index with the next generation.
    Recreate {
        /// Newly constructed physical generation.
        physical: PhysicalGeneration,
        /// Newly allocated build operation.
        build_operation_id: IndexOperationId,
    },
}

impl IndexStateTransition {
    const fn name(&self) -> &'static str {
        match self {
            Self::Activate => "activate",
            Self::PublishSimHashDirectoryV1 => "publish_simhash_directory_v1",
            Self::BeginAbort => "begin_abort",
            Self::CompleteAbort => "complete_abort",
            Self::BeginDrop { .. } => "begin_drop",
            Self::CompleteDrop => "complete_drop",
            Self::Recreate { .. } => "recreate",
        }
    }
}

/// The only canonical persisted logical index record.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexRecordV2 {
    index_id: IndexId,
    identity: IndexIdentity,
    definition: ValidatedDynamicIndexDefinition,
    revision: IndexRevision,
    state: IndexStateV2,
}

impl IndexRecordV2 {
    /// Constructs a hidden generation and derives its identity from the definition.
    pub fn building(
        index_id: IndexId,
        definition: ValidatedDynamicIndexDefinition,
        revision: IndexRevision,
        physical: PhysicalGeneration,
        build_operation_id: IndexOperationId,
    ) -> Result<Self, IndexV2ModelError> {
        let identity = definition.identity();
        Self::try_new(
            index_id,
            identity,
            definition,
            revision,
            IndexStateV2::Building {
                physical,
                build_operation_id,
            },
        )
    }

    /// Validates a fully decoded canonical record.
    pub fn try_new(
        index_id: IndexId,
        identity: IndexIdentity,
        definition: ValidatedDynamicIndexDefinition,
        revision: IndexRevision,
        state: IndexStateV2,
    ) -> Result<Self, IndexV2ModelError> {
        if identity != definition.identity() {
            return Err(IndexV2ModelError::IdentityDefinitionMismatch);
        }
        let Some(physical) = state.physical() else {
            return Ok(Self {
                index_id,
                identity,
                definition,
                revision,
                state,
            });
        };
        if physical.family() != definition.family() {
            return Err(IndexV2ModelError::PhysicalDefinitionMismatch);
        }
        let vector = match (&definition, physical) {
            (
                ValidatedDynamicIndexDefinition::Vector(definition),
                PhysicalGeneration::Vector {
                    layout, descriptor, ..
                },
            ) => Some((definition, layout, descriptor)),
            _ => None,
        };
        let Some((vector_definition, layout, descriptor)) = vector else {
            return Ok(Self {
                index_id,
                identity,
                definition,
                revision,
                state,
            });
        };
        let layout_matches = matches!(
            (vector_definition.tenant_property(), layout),
            (None, VectorPhysicalLayout::Unpartitioned { .. })
                | (Some(_), VectorPhysicalLayout::Partitioned)
        );
        if !layout_matches {
            return Err(IndexV2ModelError::VectorLayoutMismatch);
        }
        if !descriptor.matches_definition(vector_definition) {
            return Err(IndexV2ModelError::VectorDescriptorMismatch);
        }
        Ok(Self {
            index_id,
            identity,
            definition,
            revision,
            state,
        })
    }

    /// Returns the logical index ID.
    pub const fn index_id(&self) -> IndexId {
        self.index_id
    }

    /// Returns the logical identity.
    pub const fn identity(&self) -> &IndexIdentity {
        &self.identity
    }

    /// Returns the validated full definition.
    pub const fn definition(&self) -> &ValidatedDynamicIndexDefinition {
        &self.definition
    }

    /// Returns the compare-and-swap revision.
    pub const fn revision(&self) -> IndexRevision {
        self.revision
    }

    /// Returns the lifecycle state.
    pub const fn state(&self) -> &IndexStateV2 {
        &self.state
    }

    /// Applies one legal transition and checked-increments the record revision.
    pub fn transition(&self, transition: IndexStateTransition) -> Result<Self, IndexV2ModelError> {
        let next_state = match (&self.state, &transition) {
            (
                IndexStateV2::Building {
                    physical,
                    build_operation_id,
                },
                IndexStateTransition::Activate,
            ) => IndexStateV2::Active {
                physical: physical.clone(),
                completed_build_operation_id: *build_operation_id,
            },
            (
                IndexStateV2::Active {
                    physical:
                        PhysicalGeneration::Vector {
                            generation,
                            layout: VectorPhysicalLayout::Unpartitioned { physical_index_id },
                            descriptor,
                        },
                    completed_build_operation_id,
                },
                IndexStateTransition::PublishSimHashDirectoryV1,
            ) if descriptor.routing_layout() == VectorRoutingLayoutV2::LegacyHnsw => {
                let ValidatedDynamicIndexDefinition::Vector(definition) = &self.definition else {
                    return Err(IndexV2ModelError::PhysicalDefinitionMismatch);
                };
                IndexStateV2::Active {
                    physical: PhysicalGeneration::Vector {
                        generation: *generation,
                        layout: VectorPhysicalLayout::Unpartitioned {
                            physical_index_id: *physical_index_id,
                        },
                        descriptor: VectorGenerationDescriptor::for_definition(definition),
                    },
                    completed_build_operation_id: *completed_build_operation_id,
                }
            }
            (
                IndexStateV2::Building {
                    physical,
                    build_operation_id,
                },
                IndexStateTransition::BeginAbort,
            ) => IndexStateV2::Aborting {
                physical: physical.clone(),
                build_operation_id: *build_operation_id,
            },
            (
                IndexStateV2::Aborting {
                    physical,
                    build_operation_id,
                },
                IndexStateTransition::CompleteAbort,
            ) => IndexStateV2::Dropped {
                last_generation: physical.generation(),
                completed_operation_id: *build_operation_id,
            },
            (
                IndexStateV2::Active { physical, .. },
                IndexStateTransition::BeginDrop { drop_operation_id },
            ) => IndexStateV2::Dropping {
                physical: physical.clone(),
                drop_operation_id: *drop_operation_id,
            },
            (
                IndexStateV2::Dropping {
                    physical,
                    drop_operation_id,
                },
                IndexStateTransition::CompleteDrop,
            ) => IndexStateV2::Dropped {
                last_generation: physical.generation(),
                completed_operation_id: *drop_operation_id,
            },
            (
                IndexStateV2::Dropped {
                    last_generation, ..
                },
                IndexStateTransition::Recreate {
                    physical,
                    build_operation_id,
                },
                // Later, not next: a recreated index skips the generations a
                // dropped-generation entry names.
            ) if physical.generation() > *last_generation => IndexStateV2::Building {
                physical: physical.clone(),
                build_operation_id: *build_operation_id,
            },
            _ => {
                return Err(IndexV2ModelError::IllegalStateTransition {
                    from: self.state.name(),
                    transition: transition.name(),
                });
            }
        };
        Self::try_new(
            self.index_id,
            self.identity.clone(),
            self.definition.clone(),
            self.revision.checked_next()?,
            next_state,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::encoding::v2::values::indexes::vector::simhash::SIMHASH_BITS;

    fn secondary_definition() -> ValidatedDynamicIndexDefinition {
        SecondaryIndexDefinition::node_equality("User", "email")
            .unwrap()
            .try_into()
            .unwrap()
    }

    fn building_record() -> IndexRecordV2 {
        IndexRecordV2::building(
            IndexId::initial(),
            secondary_definition(),
            IndexRevision::initial(),
            PhysicalGeneration::Secondary {
                generation: IndexGenerationId::initial(),
            },
            IndexOperationId::from_bytes([1; 16]).unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn identifiers_reject_zero_nil_and_checked_exhaustion() {
        assert!(matches!(
            IndexId::new(0),
            Err(IndexV2ModelError::ZeroIdentifier { .. })
        ));
        assert!(matches!(
            IndexRevision::new(u64::MAX).unwrap().checked_next(),
            Err(IndexV2ModelError::IdentifierExhausted { .. })
        ));
        assert!(matches!(
            IndexOperationId::from_bytes([0; 16]),
            Err(IndexV2ModelError::NilUuid { .. })
        ));
    }

    #[test]
    fn components_enforce_non_empty_and_frozen_byte_bound() {
        assert!(matches!(
            IndexComponent::try_new("label", ""),
            Err(IndexV2ModelError::EmptyComponent { .. })
        ));
        assert!(IndexComponent::try_new("label", "x".repeat(INDEX_COMPONENT_MAX_LEN)).is_ok());
        assert!(matches!(
            IndexComponent::try_new("label", "x".repeat(INDEX_COMPONENT_MAX_LEN + 1)),
            Err(IndexV2ModelError::OversizedComponent { .. })
        ));
    }

    #[test]
    fn vector_validation_rejects_instead_of_clamping() {
        let error = ValidatedVectorIndexDefinition::try_new(
            IndexElementKind::Node,
            "Doc",
            "embedding",
            None::<String>,
            3,
            VectorDistanceMetric::Cosine,
            16,
            32,
            200,
            0.36,
            SIMHASH_BITS as u32 + 1,
            0.8,
            true,
            0.1,
        )
        .unwrap_err();
        assert!(matches!(
            error,
            IndexV2ModelError::InvalidVectorSetting {
                field: "simhash_threshold",
                ..
            }
        ));
    }

    /// Proves every runtime `usize` field that can exceed the V2 `u32` domain
    /// fails before a canonical definition is constructed.
    #[cfg(target_pointer_width = "64")]
    #[test]
    fn runtime_vector_projection_rejects_every_reachable_u32_overflow() {
        let overflow = u32::MAX as usize + 1;
        let definition = VectorIndexDefinition::new_node(
            "Doc",
            "embedding",
            overflow,
            VectorDistanceMetric::Cosine,
        )
        .unwrap();
        assert_eq!(
            ValidatedVectorIndexDefinition::try_from_runtime(&definition),
            Err(IndexV2ModelError::VectorSettingOverflow { field: "dimension" })
        );

        let definition =
            VectorIndexDefinition::new_node("Doc", "embedding", 3, VectorDistanceMetric::Cosine)
                .unwrap()
                .with_m0(overflow)
                .unwrap();
        assert_eq!(
            ValidatedVectorIndexDefinition::try_from_runtime(&definition),
            Err(IndexV2ModelError::VectorSettingOverflow { field: "m0" })
        );

        let definition =
            VectorIndexDefinition::new_node("Doc", "embedding", 3, VectorDistanceMetric::Cosine)
                .unwrap()
                .with_ef_construction(overflow)
                .unwrap();
        assert_eq!(
            ValidatedVectorIndexDefinition::try_from_runtime(&definition),
            Err(IndexV2ModelError::VectorSettingOverflow {
                field: "ef_construction"
            })
        );

        let definition =
            VectorIndexDefinition::new_node("Doc", "embedding", 3, VectorDistanceMetric::Cosine)
                .unwrap()
                .with_m0(overflow)
                .unwrap()
                .with_ef_construction(overflow)
                .unwrap()
                .with_m(overflow)
                .unwrap();
        assert_eq!(
            ValidatedVectorIndexDefinition::try_from_runtime(&definition),
            Err(IndexV2ModelError::VectorSettingOverflow { field: "m" })
        );
    }

    /// The numbers of a stored vector definition, as the record decoder
    /// hands them to [`ValidatedVectorIndexDefinition::try_new`].
    #[derive(Debug, Clone, Copy)]
    struct StoredVectorSettings {
        dimension: u32,
        m: u32,
        m0: u32,
        ef_construction: u32,
        ml: f32,
        simhash_threshold: u32,
        sampling_ratio: f32,
        adaptive_failure_probability: f32,
    }

    impl StoredVectorSettings {
        const VALID: Self = Self {
            dimension: 3,
            m: 16,
            m0: 32,
            ef_construction: 200,
            ml: 0.36,
            simhash_threshold: 43,
            sampling_ratio: 0.8,
            adaptive_failure_probability: 0.1,
        };

        fn definition(self) -> Result<ValidatedVectorIndexDefinition, IndexV2ModelError> {
            ValidatedVectorIndexDefinition::try_new(
                IndexElementKind::Node,
                "Doc",
                "embedding",
                None::<String>,
                self.dimension,
                VectorDistanceMetric::Cosine,
                self.m,
                self.m0,
                self.ef_construction,
                self.ml,
                self.simhash_threshold,
                self.sampling_ratio,
                true,
                self.adaptive_failure_probability,
            )
        }
    }

    #[test]
    fn stored_vector_settings_are_accepted_up_to_each_boundary() {
        let valid = StoredVectorSettings::VALID;
        for settings in [
            valid,
            StoredVectorSettings {
                dimension: 1,
                ..valid
            },
            StoredVectorSettings {
                dimension: u32::MAX,
                ..valid
            },
            StoredVectorSettings {
                m: 1,
                m0: 1,
                ef_construction: 1,
                ..valid
            },
            StoredVectorSettings {
                m: u32::MAX,
                m0: u32::MAX,
                ef_construction: u32::MAX,
                ..valid
            },
            StoredVectorSettings {
                m0: valid.m,
                ef_construction: valid.m,
                ..valid
            },
            StoredVectorSettings {
                ml: f32::from_bits(1),
                ..valid
            },
            StoredVectorSettings {
                ml: f32::MAX,
                ..valid
            },
            StoredVectorSettings {
                simhash_threshold: 0,
                ..valid
            },
            StoredVectorSettings {
                simhash_threshold: SIMHASH_BITS as u32,
                ..valid
            },
            StoredVectorSettings {
                sampling_ratio: 0.0,
                ..valid
            },
            StoredVectorSettings {
                sampling_ratio: 1.0,
                ..valid
            },
            StoredVectorSettings {
                adaptive_failure_probability: 1e-6,
                ..valid
            },
            StoredVectorSettings {
                adaptive_failure_probability: 0.999_999,
                ..valid
            },
        ] {
            let definition = settings.definition().unwrap();
            assert_eq!(definition.dimension(), settings.dimension);
            assert_eq!(definition.m(), settings.m);
            assert_eq!(definition.m0(), settings.m0);
            assert_eq!(definition.ef_construction(), settings.ef_construction);
            assert_eq!(definition.ml().to_bits(), settings.ml.to_bits());
            assert_eq!(definition.simhash_threshold(), settings.simhash_threshold);
            assert_eq!(
                definition.sampling_ratio().to_bits(),
                settings.sampling_ratio.to_bits()
            );
            assert_eq!(
                definition.adaptive_failure_probability().to_bits(),
                settings.adaptive_failure_probability.to_bits()
            );
        }
    }

    #[test]
    fn stored_vector_settings_are_rejected_past_each_boundary() {
        let valid = StoredVectorSettings::VALID;
        let non_zero = "must be non-zero";
        let layer_multiplier = "must be finite and positive";
        let sampling_ratio = "must be finite and within [0, 1]";
        let failure_probability = "must be finite and within [1e-6, 0.999999]";
        for (settings, field, reason) in [
            (
                StoredVectorSettings {
                    dimension: 0,
                    ..valid
                },
                "dimension",
                non_zero,
            ),
            (StoredVectorSettings { m: 0, ..valid }, "m", non_zero),
            (StoredVectorSettings { m0: 0, ..valid }, "m0", non_zero),
            (
                StoredVectorSettings {
                    ef_construction: 0,
                    ..valid
                },
                "ef_construction",
                non_zero,
            ),
        ]
        .into_iter()
        .chain(
            [f32::NAN, f32::INFINITY, f32::NEG_INFINITY, 0.0, -0.0, -0.36]
                .map(|ml| (StoredVectorSettings { ml, ..valid }, "ml", layer_multiplier)),
        )
        .chain(
            [SIMHASH_BITS as u32 + 1, u32::MAX].map(|simhash_threshold| {
                (
                    StoredVectorSettings {
                        simhash_threshold,
                        ..valid
                    },
                    "simhash_threshold",
                    "exceeds SimHash bit width",
                )
            }),
        )
        .chain(
            [
                f32::NAN,
                f32::INFINITY,
                f32::NEG_INFINITY,
                -f32::from_bits(1),
                f32::from_bits(1.0_f32.to_bits() + 1),
            ]
            .map(|ratio| {
                (
                    StoredVectorSettings {
                        sampling_ratio: ratio,
                        ..valid
                    },
                    "sampling_ratio",
                    sampling_ratio,
                )
            }),
        )
        .chain(
            [
                f32::NAN,
                f32::INFINITY,
                0.0,
                1.0,
                -0.1,
                f32::from_bits(1e-6_f32.to_bits() - 1),
                f32::from_bits(0.999_999_f32.to_bits() + 1),
            ]
            .map(|probability| {
                (
                    StoredVectorSettings {
                        adaptive_failure_probability: probability,
                        ..valid
                    },
                    "adaptive_failure_probability",
                    failure_probability,
                )
            }),
        ) {
            assert_eq!(
                settings.definition(),
                Err(IndexV2ModelError::InvalidVectorSetting { field, reason }),
                "{settings:?}"
            );
        }
    }

    #[test]
    fn stored_vector_components_are_bounded_like_every_index_component() {
        let definition = |label: String, property: String, tenant_property: Option<String>| {
            ValidatedVectorIndexDefinition::try_new(
                IndexElementKind::Node,
                label,
                property,
                tenant_property,
                3,
                VectorDistanceMetric::Cosine,
                16,
                32,
                200,
                0.36,
                43,
                0.8,
                true,
                0.1,
            )
        };
        let longest = "x".repeat(INDEX_COMPONENT_MAX_LEN);
        let too_long = "x".repeat(INDEX_COMPONENT_MAX_LEN + 1);
        assert!(definition(longest.clone(), longest.clone(), Some(longest.clone())).is_ok());
        for (label, property, tenant_property, kind) in [
            (&too_long, &longest, None, "label"),
            (&longest, &too_long, None, "property"),
            (&longest, &longest, Some(&too_long), "tenant property"),
        ] {
            assert_eq!(
                definition(label.clone(), property.clone(), tenant_property.cloned()),
                Err(IndexV2ModelError::OversizedComponent {
                    kind,
                    actual: INDEX_COMPONENT_MAX_LEN + 1,
                    maximum: INDEX_COMPONENT_MAX_LEN,
                })
            );
        }
        for (label, property, tenant_property, kind) in [
            ("", "embedding", None, "label"),
            ("Doc", "", None, "property"),
            ("Doc", "embedding", Some(""), "tenant property"),
        ] {
            assert_eq!(
                definition(
                    label.to_string(),
                    property.to_string(),
                    tenant_property.map(str::to_string)
                ),
                Err(IndexV2ModelError::EmptyComponent { kind })
            );
        }
    }

    /// When several settings are invalid the first one in stored order is
    /// reported, and a setting is reported before a component.
    #[test]
    fn stored_vector_settings_report_the_first_invalid_field() {
        let invalid = ValidatedVectorIndexDefinition::try_new(
            IndexElementKind::Node,
            "",
            "",
            Some(""),
            3,
            VectorDistanceMetric::Cosine,
            16,
            32,
            200,
            f32::NAN,
            u32::MAX,
            f32::NAN,
            true,
            f32::NAN,
        );
        assert_eq!(
            invalid,
            Err(IndexV2ModelError::InvalidVectorSetting {
                field: "ml",
                reason: "must be finite and positive",
            })
        );
        let invalid = ValidatedVectorIndexDefinition::try_new(
            IndexElementKind::Node,
            "",
            "",
            Some(""),
            3,
            VectorDistanceMetric::Cosine,
            16,
            32,
            200,
            0.36,
            43,
            0.8,
            true,
            f32::NAN,
        );
        assert_eq!(
            invalid,
            Err(IndexV2ModelError::InvalidVectorSetting {
                field: "adaptive_failure_probability",
                reason: "must be finite and within [1e-6, 0.999999]",
            })
        );
    }

    /// Layer-0 connections and a construction beam below `m` are refused, as
    /// the runtime builders refuse them, so every stored definition has a
    /// runtime form.
    #[test]
    fn stored_vector_settings_refuse_dependent_limits_below_m() {
        let valid = StoredVectorSettings::VALID;
        for (settings, field) in [
            (
                StoredVectorSettings {
                    m0: valid.m - 1,
                    ..valid
                },
                "m0",
            ),
            (
                StoredVectorSettings {
                    m: valid.m0 + 1,
                    ..valid
                },
                "m0",
            ),
            (
                StoredVectorSettings {
                    ef_construction: valid.m - 1,
                    ..valid
                },
                "ef_construction",
            ),
            (
                StoredVectorSettings {
                    m: valid.ef_construction + 1,
                    m0: valid.ef_construction + 1,
                    ..valid
                },
                "ef_construction",
            ),
        ] {
            assert_eq!(
                settings.definition(),
                Err(IndexV2ModelError::InvalidVectorSetting {
                    field,
                    reason: "must be at least m",
                }),
                "{settings:?}"
            );
        }
    }

    /// A stored negative-zero sampling ratio reads as zero, the one zero the
    /// runtime's ratio type holds.
    #[test]
    fn a_stored_negative_zero_sampling_ratio_is_zero_at_runtime() {
        let definition = StoredVectorSettings {
            sampling_ratio: -0.0,
            ..StoredVectorSettings::VALID
        }
        .definition()
        .unwrap();
        assert_eq!(definition.sampling_ratio().to_bits(), 0.0_f32.to_bits());
        assert_eq!(
            definition.to_runtime().sampling_ratio().to_bits(),
            0.0_f32.to_bits()
        );
    }

    #[test]
    fn runtime_vector_definitions_survive_the_stored_definition_unchanged() {
        let node = || {
            VectorIndexDefinition::new_node("Doc", "embedding", 3, VectorDistanceMetric::Cosine)
                .unwrap()
        };
        for runtime in [
            node(),
            VectorIndexDefinition::new_edge(
                "MENTIONS",
                "vector",
                1536,
                VectorDistanceMetric::Manhattan,
            )
            .unwrap()
            .with_tenant_property("org")
            .unwrap()
            .with_m(18)
            .unwrap()
            .with_m0(30)
            .unwrap()
            .with_ef_construction(150)
            .unwrap()
            .with_ml(0.25)
            .unwrap()
            .with_simhash_threshold(31)
            .unwrap()
            .with_sampling_ratio(0.5)
            .unwrap()
            .with_adaptive_enabled(false)
            .with_adaptive_failure_prob(0.2)
            .unwrap(),
            VectorIndexDefinition::new_node("Doc", "embedding", 1, VectorDistanceMetric::Euclidean)
                .unwrap()
                .with_m0(128)
                .unwrap()
                .with_m(64)
                .unwrap()
                .with_ef_construction(64)
                .unwrap()
                .with_simhash_threshold(0)
                .unwrap()
                .with_sampling_ratio(0.0)
                .unwrap()
                .with_adaptive_failure_prob(1e-6)
                .unwrap(),
            // Limits below the default `m` of 16.
            node().with_m(4).unwrap().with_m0(8).unwrap(),
            node().with_m(4).unwrap().with_ef_construction(12).unwrap(),
            node()
                .with_m(1)
                .unwrap()
                .with_m0(1)
                .unwrap()
                .with_ef_construction(1)
                .unwrap(),
            node()
                .with_m(16)
                .unwrap()
                .with_m0(16)
                .unwrap()
                .with_ef_construction(16)
                .unwrap()
                .with_simhash_threshold(SIMHASH_BITS)
                .unwrap()
                .with_sampling_ratio(1.0)
                .unwrap()
                .with_adaptive_failure_prob(0.999_999)
                .unwrap(),
        ] {
            let stored = ValidatedVectorIndexDefinition::try_from_runtime(&runtime).unwrap();
            assert_eq!(stored.to_runtime(), runtime);
            assert_eq!(
                ValidatedVectorIndexDefinition::try_from_runtime(&stored.to_runtime()),
                Ok(stored)
            );
        }
    }

    /// A runtime failure probability outside the stored range is refused when
    /// the definition is stored, with the message a client sees.
    #[test]
    fn runtime_failure_probabilities_outside_the_stored_range_are_refused() {
        for probability in [
            f32::from_bits(1e-6_f32.to_bits() - 1),
            f32::from_bits(0.999_999_f32.to_bits() + 1),
        ] {
            let runtime = VectorIndexDefinition::new_node(
                "Doc",
                "embedding",
                3,
                VectorDistanceMetric::Cosine,
            )
            .unwrap()
            .with_adaptive_failure_prob(probability)
            .unwrap();
            let error = ValidatedVectorIndexDefinition::try_from_runtime(&runtime).unwrap_err();
            assert_eq!(
                error.to_string(),
                "invalid V2 vector setting adaptive_failure_probability: \
                 must be finite and within [1e-6, 0.999999]"
            );
            assert_eq!(
                crate::error::HelixDbError::from(error).to_string(),
                "Invalid V2 index model: invalid V2 vector setting \
                 adaptive_failure_probability: must be finite and within [1e-6, 0.999999]"
            );
        }
    }

    #[test]
    fn vector_descriptor_only_accepts_metric_specific_score_and_norm_tuple() {
        assert!(VectorGenerationDescriptor::try_new(
            3,
            VectorDistanceMetric::Cosine,
            vector_values::ActiveVectorCodec::F32V1,
            vector_values::ActiveScoreSemantic::CosineHalfF32V1,
            vector_values::CosineNormPolicyId::RejectZeroScaledL2V1,
        )
        .is_ok());
        assert!(matches!(
            VectorGenerationDescriptor::try_new(
                3,
                VectorDistanceMetric::Cosine,
                vector_values::ActiveVectorCodec::F32V1,
                vector_values::ActiveScoreSemantic::CosineHalfF32V1,
                vector_values::CosineNormPolicyId::NotApplicable,
            ),
            Err(IndexV2ModelError::VectorDescriptorMismatch)
        ));

        let definition = ValidatedVectorIndexDefinition::try_new(
            IndexElementKind::Node,
            "Doc",
            "embedding",
            None::<String>,
            3,
            VectorDistanceMetric::Cosine,
            16,
            32,
            64,
            0.5,
            4,
            0.75,
            false,
            0.25,
        )
        .unwrap();
        let current = VectorGenerationDescriptor::for_definition(&definition);
        let legacy = VectorGenerationDescriptor::legacy_for_definition(&definition);

        assert_eq!(
            current.routing_layout(),
            VectorRoutingLayoutV2::SimHashDirectoryV1
        );
        assert_eq!(legacy.routing_layout(), VectorRoutingLayoutV2::LegacyHnsw);
        assert!(current.matches_definition(&definition));
        assert!(legacy.matches_definition(&definition));
    }

    /// Pins the stored score semantic and cosine norm policy of each metric,
    /// and that a decoded descriptor carrying any other pairing is rejected.
    #[test]
    fn vector_descriptor_score_and_norm_are_frozen_for_every_metric() {
        let frozen = [
            (
                VectorDistanceMetric::Cosine,
                vector_values::ActiveScoreSemantic::CosineHalfF32V1,
                vector_values::CosineNormPolicyId::RejectZeroScaledL2V1,
            ),
            (
                VectorDistanceMetric::Euclidean,
                vector_values::ActiveScoreSemantic::SquaredEuclideanF32V1,
                vector_values::CosineNormPolicyId::NotApplicable,
            ),
            (
                VectorDistanceMetric::Manhattan,
                vector_values::ActiveScoreSemantic::ManhattanF32V1,
                vector_values::CosineNormPolicyId::NotApplicable,
            ),
        ];
        for (metric, score, norm) in frozen {
            let definition = ValidatedVectorIndexDefinition::try_new(
                IndexElementKind::Node,
                "Doc",
                "embedding",
                None::<String>,
                3,
                metric,
                16,
                32,
                64,
                0.5,
                4,
                0.75,
                false,
                0.25,
            )
            .unwrap();
            let descriptor = VectorGenerationDescriptor::for_definition(&definition);
            assert_eq!(
                (
                    descriptor.metric(),
                    descriptor.score_semantic(),
                    descriptor.cosine_norm_policy()
                ),
                (metric, score, norm)
            );
        }
        for (metric, _, _) in frozen {
            for (_, score, _) in frozen {
                for norm in [
                    vector_values::CosineNormPolicyId::NotApplicable,
                    vector_values::CosineNormPolicyId::RejectZeroScaledL2V1,
                ] {
                    let decoded = VectorGenerationDescriptor::try_new(
                        3,
                        metric,
                        vector_values::ActiveVectorCodec::F32V1,
                        score,
                        norm,
                    );
                    if frozen.contains(&(metric, score, norm)) {
                        assert!(decoded.is_ok(), "{metric:?} {score:?} {norm:?}");
                    } else {
                        assert_eq!(
                            decoded,
                            Err(IndexV2ModelError::VectorDescriptorMismatch),
                            "{metric:?} {score:?} {norm:?}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn active_legacy_vector_directory_publication_changes_only_routing_and_revision() {
        let definition = ValidatedVectorIndexDefinition::try_new(
            IndexElementKind::Node,
            "Doc",
            "embedding",
            None::<String>,
            3,
            VectorDistanceMetric::Cosine,
            16,
            32,
            64,
            0.5,
            4,
            0.75,
            false,
            0.25,
        )
        .unwrap();
        let index_id = IndexId::new(7).unwrap();
        let generation = IndexGenerationId::new(11).unwrap();
        let physical_index_id = VectorPhysicalIndexId::new(13).unwrap();
        let operation_id = IndexOperationId::from_bytes([17; 16]).unwrap();
        let active = IndexRecordV2::building(
            index_id,
            ValidatedDynamicIndexDefinition::Vector(definition.clone()),
            IndexRevision::initial(),
            PhysicalGeneration::Vector {
                generation,
                layout: VectorPhysicalLayout::Unpartitioned { physical_index_id },
                descriptor: VectorGenerationDescriptor::legacy_for_definition(&definition),
            },
            operation_id,
        )
        .unwrap()
        .transition(IndexStateTransition::Activate)
        .unwrap();

        let published = active
            .transition(IndexStateTransition::PublishSimHashDirectoryV1)
            .unwrap();
        assert_eq!(published.index_id(), index_id);
        assert_eq!(published.definition(), active.definition());
        assert_eq!(
            published.revision(),
            active.revision().checked_next().unwrap()
        );
        let IndexStateV2::Active {
            physical:
                PhysicalGeneration::Vector {
                    generation: published_generation,
                    layout:
                        VectorPhysicalLayout::Unpartitioned {
                            physical_index_id: published_physical_index_id,
                        },
                    descriptor,
                },
            completed_build_operation_id,
        } = published.state()
        else {
            panic!("published vector remains active and unpartitioned")
        };
        assert_eq!(*published_generation, generation);
        assert_eq!(*published_physical_index_id, physical_index_id);
        assert_eq!(*completed_build_operation_id, operation_id);
        assert_eq!(
            descriptor.routing_layout(),
            VectorRoutingLayoutV2::SimHashDirectoryV1
        );
        assert!(matches!(
            published.transition(IndexStateTransition::PublishSimHashDirectoryV1),
            Err(IndexV2ModelError::IllegalStateTransition { .. })
        ));
    }

    #[test]
    fn vector_layout_must_match_the_validated_tenant_partition_setting() {
        let definition = |tenant_property: Option<&str>| {
            ValidatedVectorIndexDefinition::try_new(
                IndexElementKind::Node,
                "Doc",
                "embedding",
                tenant_property,
                3,
                VectorDistanceMetric::Cosine,
                16,
                32,
                64,
                0.5,
                4,
                0.75,
                false,
                0.25,
            )
            .unwrap()
        };
        let unpartitioned = definition(None);
        let partitioned = definition(Some("tenant_id"));
        let physical =
            |definition: &ValidatedVectorIndexDefinition, layout| PhysicalGeneration::Vector {
                generation: IndexGenerationId::initial(),
                layout,
                descriptor: VectorGenerationDescriptor::for_definition(definition),
            };
        let record = |definition: ValidatedVectorIndexDefinition, physical| {
            IndexRecordV2::building(
                IndexId::initial(),
                ValidatedDynamicIndexDefinition::Vector(definition),
                IndexRevision::initial(),
                physical,
                IndexOperationId::from_bytes([9; 16]).unwrap(),
            )
        };

        assert!(record(
            unpartitioned.clone(),
            physical(&unpartitioned, VectorPhysicalLayout::Partitioned),
        )
        .is_err_and(|error| error == IndexV2ModelError::VectorLayoutMismatch));
        assert!(record(
            partitioned.clone(),
            physical(
                &partitioned,
                VectorPhysicalLayout::Unpartitioned {
                    physical_index_id: VectorPhysicalIndexId::initial(),
                },
            ),
        )
        .is_err_and(|error| error == IndexV2ModelError::VectorLayoutMismatch));
        assert!(record(
            unpartitioned.clone(),
            physical(
                &unpartitioned,
                VectorPhysicalLayout::Unpartitioned {
                    physical_index_id: VectorPhysicalIndexId::initial(),
                },
            ),
        )
        .is_ok());
        assert!(record(
            partitioned.clone(),
            physical(&partitioned, VectorPhysicalLayout::Partitioned),
        )
        .is_ok());
    }

    #[test]
    fn every_legal_state_transition_is_exhaustive_and_revisioned() {
        let building = building_record();
        let active = building.transition(IndexStateTransition::Activate).unwrap();
        let dropping = active
            .transition(IndexStateTransition::BeginDrop {
                drop_operation_id: IndexOperationId::from_bytes([2; 16]).unwrap(),
            })
            .unwrap();
        let dropped = dropping
            .transition(IndexStateTransition::CompleteDrop)
            .unwrap();
        let recreated = dropped
            .transition(IndexStateTransition::Recreate {
                physical: PhysicalGeneration::Secondary {
                    generation: IndexGenerationId::new(2).unwrap(),
                },
                build_operation_id: IndexOperationId::from_bytes([3; 16]).unwrap(),
            })
            .unwrap();
        assert!(matches!(recreated.state(), IndexStateV2::Building { .. }));
        assert_eq!(recreated.revision().get(), 5);

        let aborting = building
            .transition(IndexStateTransition::BeginAbort)
            .unwrap();
        let aborted = aborting
            .transition(IndexStateTransition::CompleteAbort)
            .unwrap();
        assert!(matches!(aborted.state(), IndexStateV2::Dropped { .. }));
    }

    #[test]
    fn a_recreated_index_builds_a_later_generation_and_never_an_earlier_one() {
        let building = building_record();
        assert!(matches!(
            building.transition(IndexStateTransition::CompleteDrop),
            Err(IndexV2ModelError::IllegalStateTransition { .. })
        ));
        let dropped = building
            .transition(IndexStateTransition::BeginAbort)
            .unwrap()
            .transition(IndexStateTransition::CompleteAbort)
            .unwrap();
        let IndexStateV2::Dropped {
            last_generation, ..
        } = dropped.state()
        else {
            panic!("an aborted build is dropped");
        };
        let last = last_generation.get();
        let recreate = |generation: u64| {
            dropped.transition(IndexStateTransition::Recreate {
                physical: PhysicalGeneration::Secondary {
                    generation: IndexGenerationId::new(generation).unwrap(),
                },
                build_operation_id: IndexOperationId::from_bytes([4; 16]).unwrap(),
            })
        };
        // The last generation's rows may still be stored, so it is never
        // built again; nor is any before it.
        for generation in 1..=last {
            assert!(
                matches!(
                    recreate(generation),
                    Err(IndexV2ModelError::IllegalStateTransition { .. })
                ),
                "generation {generation}"
            );
        }
        // The next is, and so is a later one: a recreated index skips the
        // generations a dropped-generation entry names.
        for generation in [last + 1, last + 2, last + 9] {
            let recreated = recreate(generation).unwrap();
            let IndexStateV2::Building { physical, .. } = recreated.state() else {
                panic!("a recreated index is building");
            };
            assert_eq!(physical.generation().get(), generation);
        }
    }

    #[test]
    fn substring_definitions_ride_the_text_physical_lifecycle() {
        let property = ValidatedSubstringIndexDefinition::property(
            IndexElementKind::Edge,
            "CALLS",
            "body",
            gram::Scheme::V1,
        )
        .unwrap();
        assert_eq!(
            property.identity(),
            IndexIdentity::new(
                IndexIdentityFamily::Substring,
                IndexElementKind::Edge,
                IndexComponent::try_new("label", "CALLS").unwrap(),
                IndexComponent::try_new("property", "body").unwrap(),
            )
        );
        assert_eq!(
            property.source(),
            &SubstringSource::Property(IndexComponent::try_new("property", "body").unwrap())
        );
        assert_eq!(property.scheme(), gram::Scheme::V1);
        assert_eq!(property.label().as_str(), "CALLS");
        assert_eq!(property.element_kind(), IndexElementKind::Edge);
        assert!(matches!(
            ValidatedSubstringIndexDefinition::property(
                IndexElementKind::Node,
                "",
                "body",
                gram::Scheme::V1
            ),
            Err(IndexV2ModelError::EmptyComponent { kind: "label" })
        ));
        assert!(matches!(
            ValidatedSubstringIndexDefinition::property(
                IndexElementKind::Node,
                "Doc",
                "",
                gram::Scheme::V1
            ),
            Err(IndexV2ModelError::EmptyComponent { kind: "property" })
        ));
        assert_eq!(
            ValidatedSubstringIndexDefinition::try_new(
                IndexElementKind::Node,
                "Doc",
                SubstringSource::Property(
                    IndexComponent::try_new("property", ALL_STRINGS_PROPERTY).unwrap()
                ),
                gram::Scheme::V1,
            ),
            Err(IndexV2ModelError::ReservedSubstringProperty)
        );

        let dynamic = ValidatedDynamicIndexDefinition::Substring(property);
        assert_eq!(dynamic.family(), IndexDefinitionFamily::Text);
        let operation_id = IndexOperationId::from_bytes([4; 16]).unwrap();
        assert!(IndexRecordV2::building(
            IndexId::initial(),
            dynamic.clone(),
            IndexRevision::initial(),
            PhysicalGeneration::Text {
                generation: IndexGenerationId::initial(),
            },
            operation_id,
        )
        .is_ok());
        assert_eq!(
            IndexRecordV2::building(
                IndexId::initial(),
                dynamic,
                IndexRevision::initial(),
                PhysicalGeneration::Secondary {
                    generation: IndexGenerationId::initial(),
                },
                operation_id,
            )
            .unwrap_err(),
            IndexV2ModelError::PhysicalDefinitionMismatch
        );
    }

    #[test]
    fn model_projection_and_validation_boundaries_are_exhaustive() {
        let component = IndexComponent::try_new("label", "User").unwrap();
        assert_eq!(component.to_string(), "User");

        let vector = |dimension, m, m0, ef_construction, ml, sampling_ratio, failure| {
            ValidatedVectorIndexDefinition::try_new(
                IndexElementKind::Node,
                "Doc",
                "embedding",
                None::<String>,
                dimension,
                VectorDistanceMetric::Cosine,
                m,
                m0,
                ef_construction,
                ml,
                4,
                sampling_ratio,
                true,
                failure,
            )
        };
        for result in [
            vector(0, 16, 32, 64, 0.5, 0.75, 0.25),
            vector(3, 0, 32, 64, 0.5, 0.75, 0.25),
            vector(3, 16, 0, 64, 0.5, 0.75, 0.25),
            vector(3, 16, 32, 0, 0.5, 0.75, 0.25),
            vector(3, 16, 32, 64, 0.0, 0.75, 0.25),
            vector(3, 16, 32, 64, 0.5, f32::NAN, 0.25),
            vector(3, 16, 32, 64, 0.5, 0.75, 1.0),
        ] {
            assert!(matches!(
                result,
                Err(IndexV2ModelError::InvalidVectorSetting { .. })
            ));
        }
        assert!(matches!(
            VectorGenerationDescriptor::try_new(
                0,
                VectorDistanceMetric::Cosine,
                vector_values::ActiveVectorCodec::F32V1,
                vector_values::ActiveScoreSemantic::CosineHalfF32V1,
                vector_values::CosineNormPolicyId::RejectZeroScaledL2V1,
            ),
            Err(IndexV2ModelError::InvalidVectorSetting { .. })
        ));

        assert_eq!(
            VectorPhysicalLayout::Unpartitioned {
                physical_index_id: VectorPhysicalIndexId::initial(),
            }
            .physical_index_id(),
            Some(VectorPhysicalIndexId::initial())
        );
        assert_eq!(VectorPhysicalLayout::Partitioned.physical_index_id(), None);

        let building = building_record();
        let active = building.transition(IndexStateTransition::Activate).unwrap();
        assert_eq!(active.state().name(), "active");
        for transition in [
            IndexStateTransition::Activate,
            IndexStateTransition::BeginAbort,
            IndexStateTransition::CompleteAbort,
            IndexStateTransition::BeginDrop {
                drop_operation_id: IndexOperationId::from_bytes([7; 16]).unwrap(),
            },
            IndexStateTransition::CompleteDrop,
            IndexStateTransition::Recreate {
                physical: PhysicalGeneration::Secondary {
                    generation: IndexGenerationId::new(2).unwrap(),
                },
                build_operation_id: IndexOperationId::from_bytes([8; 16]).unwrap(),
            },
        ] {
            assert!(!transition.name().is_empty());
        }

        let definition = secondary_definition();
        let mismatched_identity = IndexIdentity::new(
            IndexIdentityFamily::SecondaryRange,
            IndexElementKind::Node,
            IndexComponent::try_new("label", "User").unwrap(),
            IndexComponent::try_new("property", "email").unwrap(),
        );
        assert!(matches!(
            IndexRecordV2::try_new(
                IndexId::initial(),
                mismatched_identity,
                definition.clone(),
                IndexRevision::initial(),
                building.state().clone(),
            ),
            Err(IndexV2ModelError::IdentityDefinitionMismatch)
        ));
        assert!(matches!(
            IndexRecordV2::try_new(
                IndexId::initial(),
                definition.identity(),
                definition,
                IndexRevision::initial(),
                IndexStateV2::Building {
                    physical: PhysicalGeneration::Text {
                        generation: IndexGenerationId::initial(),
                    },
                    build_operation_id: IndexOperationId::from_bytes([9; 16]).unwrap(),
                },
            ),
            Err(IndexV2ModelError::PhysicalDefinitionMismatch)
        ));

        let vector_definition = ValidatedVectorIndexDefinition::try_new(
            IndexElementKind::Node,
            "Doc",
            "embedding",
            None::<String>,
            3,
            VectorDistanceMetric::Cosine,
            16,
            32,
            64,
            0.5,
            4,
            0.75,
            true,
            0.25,
        )
        .unwrap();
        let dynamic = ValidatedDynamicIndexDefinition::Vector(vector_definition);
        assert!(matches!(
            IndexRecordV2::building(
                IndexId::initial(),
                dynamic,
                IndexRevision::initial(),
                PhysicalGeneration::Vector {
                    generation: IndexGenerationId::initial(),
                    layout: VectorPhysicalLayout::Unpartitioned {
                        physical_index_id: VectorPhysicalIndexId::initial(),
                    },
                    descriptor: VectorGenerationDescriptor::try_new(
                        3,
                        VectorDistanceMetric::Euclidean,
                        vector_values::ActiveVectorCodec::F32V1,
                        vector_values::ActiveScoreSemantic::SquaredEuclideanF32V1,
                        vector_values::CosineNormPolicyId::NotApplicable,
                    )
                    .unwrap(),
                },
                IndexOperationId::from_bytes([10; 16]).unwrap(),
            ),
            Err(IndexV2ModelError::VectorDescriptorMismatch)
        ));
    }
}
