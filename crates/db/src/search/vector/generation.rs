//! Canonical V2 vector-generation capabilities.
//!
//! A handle binds row construction, distance semantics, SimHash identity, and
//! cache identity to the same scope, logical index, generation, physical ID,
//! and record revision. No physical namespace is derived from a display name.
//!
//! Lifecycle projects every capability from the canonical record state that
//! authorizes it (its `vector::generation` module) and hands the record's
//! facts over as [`VectorGenerationParts`]. This module checks those facts
//! against each other and against a distance kernel; it reads no lifecycle
//! state.

#[cfg(any(test, feature = "bench-internals"))]
use std::num::NonZeroU64;
use std::num::{NonZeroU16, NonZeroUsize};

use slatedb::DbReadOps;

use crate::encoding::keys::scope::DataScope;
use crate::encoding::v2::values::indexes::vector::simhash::{
    CURRENT_SIMHASH_ALGORITHM_VERSION, CURRENT_SIMHASH_SEED,
};
use crate::error::HelixDbError;
use crate::index_lifecycle::{
    IndexElementKind, IndexGenerationId, IndexId, IndexRevision, ValidatedVectorIndexDefinition,
    VectorGenerationDescriptor, VectorPhysicalIndexId, VectorPhysicalLayout, VectorRoutingLayoutV2,
};
use crate::search::vector::distance::Distance;
use crate::search::vector::simhash::SimHashIdentity;
use crate::search::vector::storage::{
    VectorMetadataEncoding, VectorMetadataOpen, VectorRowKeyspace, VectorRows,
};
use crate::search::vector::{VectorDimension, VectorDimensionError, VectorDistanceMetric};

/// What one canonical record states about a vector generation.
///
/// Lifecycle reads these facts from the record state that authorizes access
/// and hands them over unchecked; every capability constructor here checks
/// the descriptor against the definition and both against its kernel.
#[derive(Debug, Clone, Copy)]
pub(crate) struct VectorGenerationParts<'a> {
    /// Storage scope of the record.
    pub(crate) scope: DataScope,
    /// Stable logical index.
    pub(crate) index_id: IndexId,
    /// Generation the record's physical state names.
    pub(crate) generation: IndexGenerationId,
    /// Revision of the record that authorizes access.
    pub(crate) record_revision: IndexRevision,
    /// Physical layout of the generation.
    pub(crate) layout: VectorPhysicalLayout,
    /// Metric, codec, and routing contract of the generation.
    pub(crate) descriptor: VectorGenerationDescriptor,
    /// Canonical definition of the index.
    pub(crate) definition: &'a ValidatedVectorIndexDefinition,
}

impl VectorGenerationParts<'_> {
    /// Checks that the descriptor matches the definition and kernel `D`, and
    /// returns the dimension the descriptor states.
    fn checked_dimension<D: Distance>(
        &self,
    ) -> Result<VectorDimension, VectorGenerationValidationError> {
        if !self.descriptor.matches_definition(self.definition) {
            return Err(VectorGenerationValidationError::DescriptorMismatch);
        }
        let semantics = D::SEMANTICS;
        if semantics.metric() != self.descriptor.metric()
            || semantics.codec() != self.descriptor.codec()
            || semantics.score() != self.descriptor.score_semantic()
            || semantics.cosine_norm() != self.descriptor.cosine_norm_policy()
        {
            return Err(VectorGenerationValidationError::MetricMismatch);
        }
        Ok(VectorDimension::try_new(
            self.descriptor.dimension() as usize
        )?)
    }
}

/// Complete expected identity supplied by a canonical lifecycle record.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct VectorGenerationIdentity {
    scope: DataScope,
    index_id: IndexId,
    generation: IndexGenerationId,
    physical_index_id: VectorPhysicalIndexId,
    record_revision: IndexRevision,
    physical_name: String,
    entity_kind: IndexElementKind,
    dimension: VectorDimension,
}

impl VectorGenerationIdentity {
    /// Constructs an exact identity for cache and factory contract tests.
    ///
    /// Every independent identity axis is explicit so tests cannot silently
    /// inherit a default and miss cache-aliasing regressions.
    #[cfg(any(test, feature = "bench-internals"))]
    #[allow(
        clippy::too_many_arguments,
        reason = "the test contract must expose every independent generation identity axis"
    )]
    pub(crate) fn try_new(
        scope: DataScope,
        index_id: u64,
        physical_name: String,
        physical_index_id: u64,
        generation: NonZeroU64,
        record_revision: u64,
        entity_kind: IndexElementKind,
        dimension: VectorDimension,
    ) -> Result<Self, VectorGenerationValidationError> {
        if physical_name.is_empty() {
            return Err(VectorGenerationValidationError::EmptyPhysicalName);
        }
        Ok(Self {
            scope,
            index_id: IndexId::new(index_id)?,
            generation: IndexGenerationId::new(generation.get())?,
            physical_index_id: VectorPhysicalIndexId::new(physical_index_id)?,
            record_revision: IndexRevision::new(record_revision)?,
            physical_name,
            entity_kind,
            dimension,
        })
    }

    /// Returns the storage scope.
    pub(crate) const fn scope(&self) -> DataScope {
        self.scope
    }

    /// Returns the stable logical index ID.
    pub(crate) const fn index_id(&self) -> IndexId {
        self.index_id
    }

    /// Returns the complete physical name.
    pub(crate) fn physical_name(&self) -> &str {
        &self.physical_name
    }

    /// Returns the compact physical namespace.
    pub(crate) const fn physical_index_id(&self) -> VectorPhysicalIndexId {
        self.physical_index_id
    }

    /// Returns the non-zero generation.
    pub(crate) const fn generation(&self) -> IndexGenerationId {
        self.generation
    }

    /// Returns the exact active record revision authorizing physical access.
    pub(crate) const fn record_revision(&self) -> IndexRevision {
        self.record_revision
    }

    /// Returns the entity kind used by test-only capability construction.
    #[cfg(any(test, feature = "bench-internals"))]
    pub(crate) const fn entity_kind(&self) -> IndexElementKind {
        self.entity_kind
    }

    /// Returns the validated vector dimension.
    pub(crate) const fn dimension(&self) -> VectorDimension {
        self.dimension
    }
}

/// Physical row authority over one namespace of a vector generation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ValidatedVectorGenerationHandle {
    identity: VectorGenerationIdentity,
    metric: VectorDistanceMetric,
    definition: ValidatedVectorIndexDefinition,
    routing_layout: VectorRoutingLayoutV2,
}

/// Hidden-generation capability issued only to the matching build operation.
///
/// This type couples physical row authority with the proof that lets the HNSW
/// mutation core skip an unnecessary delete before its first source-scan
/// insertion. Lifecycle never projects it from `Active`, `Dropping`, or
/// another build operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ValidatedVectorBuildGenerationHandle {
    generation: ValidatedVectorGenerationHandle,
    fresh_insert: super::hnsw::mutation::FreshVectorBuildProof,
}

/// Canonical authority for one vector generation already committed to cleanup.
///
/// The authority is generation-wide because partitioned cleanup must retire
/// every cache identity before it enumerates physical partition mappings. A
/// concrete HNSW namespace can be projected only by supplying its allocated
/// physical ID through [`Self::physical_generation`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ValidatedVectorCleanupAuthority {
    scope: DataScope,
    index_id: IndexId,
    generation: IndexGenerationId,
    record_revision: IndexRevision,
    layout: VectorPhysicalLayout,
    descriptor: VectorGenerationDescriptor,
    definition: ValidatedVectorIndexDefinition,
}

impl ValidatedVectorCleanupAuthority {
    /// Authority over every namespace of the generation `parts` describe,
    /// checked against kernel `D`.
    ///
    /// Lifecycle calls this only for a generation its own aborting or
    /// dropping operation owns.
    pub(crate) fn try_from_parts<D: Distance>(
        parts: VectorGenerationParts<'_>,
    ) -> Result<Self, VectorGenerationValidationError> {
        parts.checked_dimension::<D>()?;
        Ok(Self {
            scope: parts.scope,
            index_id: parts.index_id,
            generation: parts.generation,
            record_revision: parts.record_revision,
            layout: parts.layout,
            descriptor: parts.descriptor,
            definition: parts.definition.clone(),
        })
    }

    /// Returns the exact storage scope covered by the cleanup fence.
    pub(crate) const fn scope(&self) -> DataScope {
        self.scope
    }

    /// Returns the stable logical index covered by the cleanup fence.
    pub(crate) const fn index_id(&self) -> IndexId {
        self.index_id
    }

    /// Returns the exact generation covered by the cleanup fence.
    pub(crate) const fn generation(&self) -> IndexGenerationId {
        self.generation
    }

    /// Returns the physical layout whose namespaces cleanup may enumerate.
    pub(crate) const fn layout(&self) -> VectorPhysicalLayout {
        self.layout
    }

    /// Projects one concrete HNSW namespace under this cleanup authority.
    pub(crate) fn physical_generation<D: Distance>(
        &self,
        physical_index_id: VectorPhysicalIndexId,
    ) -> Result<ValidatedVectorGenerationHandle, VectorGenerationValidationError> {
        ValidatedVectorGenerationHandle::try_from_parts::<D>(
            VectorGenerationParts {
                scope: self.scope,
                index_id: self.index_id,
                generation: self.generation,
                record_revision: self.record_revision,
                layout: self.layout,
                descriptor: self.descriptor,
                definition: &self.definition,
            },
            physical_index_id,
        )
    }
}

impl ValidatedVectorBuildGenerationHandle {
    /// Pairs `generation` with the proof that it holds no rows yet.
    ///
    /// Lifecycle calls this only for the generation of the build operation's
    /// own `Building` record, which no writer but that build reaches.
    pub(crate) fn for_building(generation: ValidatedVectorGenerationHandle) -> Self {
        Self {
            generation,
            fresh_insert: super::hnsw::mutation::FreshVectorBuildProof::for_building_generation(),
        }
    }

    /// Borrows the descriptor-bound physical generation capability.
    pub(crate) const fn generation(&self) -> &ValidatedVectorGenerationHandle {
        &self.generation
    }

    /// Returns the freshness proof consumed by deterministic source scanning.
    pub(crate) const fn fresh_insert_proof(&self) -> super::hnsw::mutation::FreshVectorBuildProof {
        self.fresh_insert
    }
}

impl ValidatedVectorGenerationHandle {
    /// Binds one physical namespace of the generation `parts` describe to
    /// kernel `D`.
    ///
    /// An unpartitioned layout authorizes only its embedded physical ID; a
    /// partitioned caller supplies the ID its checked partition mapping
    /// returned.
    pub(crate) fn try_from_parts<D: Distance>(
        parts: VectorGenerationParts<'_>,
        physical_index_id: VectorPhysicalIndexId,
    ) -> Result<Self, VectorGenerationValidationError> {
        if parts
            .layout
            .physical_index_id()
            .is_some_and(|authorized| authorized != physical_index_id)
        {
            return Err(VectorGenerationValidationError::PhysicalIndexMismatch);
        }
        let dimension = parts.checked_dimension::<D>()?;
        Ok(Self {
            identity: VectorGenerationIdentity {
                scope: parts.scope,
                index_id: parts.index_id,
                generation: parts.generation,
                physical_index_id,
                record_revision: parts.record_revision,
                physical_name: format!(
                    "v2-vector-{}-{}-{}",
                    parts.index_id.get(),
                    parts.generation.get(),
                    physical_index_id.get()
                ),
                entity_kind: parts.definition.element_kind(),
                dimension,
            },
            metric: D::SEMANTICS.metric(),
            definition: parts.definition.clone(),
            routing_layout: parts.descriptor.routing_layout(),
        })
    }

    /// Constructs a current f32 capability from canonical generation state.
    #[cfg(any(test, feature = "bench-internals"))]
    pub(crate) fn create_current<D: Distance>(
        identity: VectorGenerationIdentity,
    ) -> Result<Self, VectorGenerationValidationError> {
        let metric = D::SEMANTICS.metric();
        let definition = match identity.entity_kind() {
            IndexElementKind::Node => crate::config::VectorIndexDefinition::new_node(
                "TestVector",
                "embedding",
                identity.dimension().get(),
                metric,
            ),
            IndexElementKind::Edge => crate::config::VectorIndexDefinition::new_edge(
                "TestVector",
                "embedding",
                identity.dimension().get(),
                metric,
            ),
        }
        .expect("test vector identity has a valid dimension");
        let definition = ValidatedVectorIndexDefinition::try_from_runtime(&definition)
            .expect("default test vector definition satisfies V2 validation");
        Ok(Self {
            identity,
            metric,
            definition,
            routing_layout: VectorRoutingLayoutV2::SimHashDirectoryV1,
        })
    }

    /// Rechecks that the capability belongs to distance kernel `D`.
    pub(crate) fn validate_distance<D: Distance>(
        &self,
    ) -> Result<(), VectorGenerationValidationError> {
        if D::SEMANTICS.metric() != self.metric {
            return Err(VectorGenerationValidationError::MetricMismatch);
        }
        Ok(())
    }

    /// Returns the complete identity for cache-key projection.
    pub(crate) const fn identity(&self) -> &VectorGenerationIdentity {
        &self.identity
    }

    /// Returns the exact canonical physical configuration for this generation.
    pub(crate) const fn definition(&self) -> &ValidatedVectorIndexDefinition {
        &self.definition
    }

    /// Returns whether this complete generation owns the SimHash directory.
    pub(crate) const fn has_simhash_directory(&self) -> bool {
        matches!(
            self.routing_layout,
            VectorRoutingLayoutV2::SimHashDirectoryV1
        )
    }

    /// Returns the storage scope.
    pub(crate) const fn scope(&self) -> DataScope {
        self.identity.scope()
    }

    /// Returns the proven dimension.
    pub(crate) const fn dimension(&self) -> VectorDimension {
        self.identity.dimension()
    }

    /// Returns the complete physical name.
    pub(crate) fn physical_name(&self) -> &str {
        self.identity.physical_name()
    }

    /// Returns the compact physical namespace.
    pub(crate) const fn physical_index_id(&self) -> u64 {
        self.identity.physical_index_id().get()
    }

    /// Returns the namespace every row of this generation is stored in.
    pub(crate) fn row_keyspace(&self) -> VectorRowKeyspace {
        VectorRowKeyspace::from_allocated(
            self.identity.physical_name().to_string(),
            self.identity.physical_index_id(),
            self.identity.scope(),
        )
    }

    /// Opens this generation's metadata row as `read` sees it.
    ///
    /// The generation supplies both the namespace and the definition, so the
    /// row cannot be proven against a definition of another generation.
    pub(crate) async fn open(
        &self,
        read: &(impl DbReadOps + Send + Sync),
    ) -> Result<VectorMetadataOpen, HelixDbError> {
        VectorRows::new(read, &self.row_keyspace())
            .open(self.definition(), VectorMetadataEncoding::Current)
            .await
    }

    /// Returns the deterministic SimHash projection identity.
    pub(crate) fn simhash_identity(&self) -> SimHashIdentity {
        SimHashIdentity::new(
            NonZeroUsize::new(self.dimension().get())
                .expect("validated vector dimensions are non-zero"),
            CURRENT_SIMHASH_SEED,
            NonZeroU16::new(CURRENT_SIMHASH_ALGORITHM_VERSION)
                .expect("current SimHash algorithm version is nonzero"),
        )
    }
}

/// Failure to establish a vector generation capability.
#[derive(Debug, thiserror::Error)]
pub(crate) enum VectorGenerationValidationError {
    /// Test-constructed physical names are never empty.
    #[cfg(any(test, feature = "bench-internals"))]
    #[error("physical vector generation name must not be empty")]
    EmptyPhysicalName,
    /// A non-vector active handle cannot authorize vector rows.
    #[error("active index handle does not describe a vector generation")]
    NotVectorHandle,
    /// A hidden builder capability requires an exact vector `Building` record.
    #[error("canonical index record is not a building vector generation")]
    NotBuildingVectorRecord,
    /// A cleanup capability requires an exact aborting or dropping vector record.
    #[error("canonical index record is not cleaning a vector generation")]
    NotCleaningVectorRecord,
    /// The requested builder does not own the canonical hidden generation.
    #[error("vector build operation does not own the canonical generation")]
    BuildOperationMismatch,
    /// The requested cleaner does not own the canonical generation.
    #[error("vector cleanup operation does not own the canonical generation")]
    CleanupOperationMismatch,
    /// An unpartitioned handle supplied a different physical vector ID.
    #[error("physical vector ID does not match the active generation")]
    PhysicalIndexMismatch,
    /// The selected runtime kernel does not match the capability semantics.
    #[error("vector generation semantics do not match the runtime distance kernel")]
    MetricMismatch,
    /// The canonical definition and generation descriptor disagree.
    #[error("vector generation descriptor does not match its canonical definition")]
    DescriptorMismatch,
    /// A resident cache belongs to another scope or physical index.
    #[error("vector memory store identity does not match the bound row keyspace")]
    CacheIdentityMismatch,
    /// A test identity contained a zero or exhausted V2 identifier.
    #[cfg(any(test, feature = "bench-internals"))]
    #[error(transparent)]
    InvalidIdentity(#[from] crate::index_lifecycle::IndexV2ModelError),
    /// A canonical descriptor dimension could not enter the vector core.
    #[error(transparent)]
    InvalidDimension(#[from] VectorDimensionError),
}

/// Test fixtures that set this module's private capability fields.
#[cfg(test)]
pub(crate) mod test_support {
    use super::*;

    /// Builds the capability of an adopted generation: the current semantics
    /// of `D` and no SimHash directory.
    pub(crate) fn adopted<D: Distance>(
        identity: VectorGenerationIdentity,
    ) -> ValidatedVectorGenerationHandle {
        ValidatedVectorGenerationHandle {
            routing_layout: VectorRoutingLayoutV2::LegacyHnsw,
            ..ValidatedVectorGenerationHandle::create_current::<D>(identity)
                .expect("test distance has current semantics")
        }
    }

    /// Gives `handle` the definition of a test that stores HNSW settings
    /// other than the defaults, so its metadata row is proven against them.
    pub(crate) fn with_definition(
        handle: ValidatedVectorGenerationHandle,
        definition: ValidatedVectorIndexDefinition,
    ) -> ValidatedVectorGenerationHandle {
        assert_eq!(
            definition.dimension() as usize,
            handle.dimension().get(),
            "a test definition keeps its generation's dimension"
        );
        assert_eq!(
            definition.metric(),
            handle.metric,
            "a test definition keeps its generation's metric"
        );
        ValidatedVectorGenerationHandle {
            definition,
            ..handle
        }
    }
}
