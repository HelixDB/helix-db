//! Loaded V2 catalog and active-generation handles.
//!
//! A loaded catalog is the only planner-facing projection of durable V2 state.
//! It contains only canonical records in `Active`; every
//! physical index access must retain and revalidate its family-typed handle.

use std::collections::HashMap;

use crate::config::RuntimeIndexCatalog;
use crate::encoding::v2::keys::scope::DataScope;

use super::{
    IndexGenerationId, IndexId, IndexIdentity, IndexRecordV2, IndexRevision, IndexStateV2,
    PhysicalGeneration, ValidatedDynamicIndexDefinition, VectorGenerationDescriptor,
    VectorPhysicalLayout,
};

/// Exact durable generation authorization retained by runtime index users.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ActiveIndexHandle {
    /// Generation-qualified secondary rows.
    Secondary {
        scope: DataScope,
        identity: IndexIdentity,
        index_id: IndexId,
        generation: IndexGenerationId,
        record_revision: IndexRevision,
        definition: Box<super::ValidatedSecondaryIndexDefinition>,
    },
    /// HNSW rows under unpartitioned or mapped partition ownership.
    Vector {
        scope: DataScope,
        identity: IndexIdentity,
        index_id: IndexId,
        generation: IndexGenerationId,
        record_revision: IndexRevision,
        definition: Box<super::ValidatedVectorIndexDefinition>,
        layout: VectorPhysicalLayout,
        descriptor: VectorGenerationDescriptor,
    },
    /// Generation-qualified text manifests and entity state.
    Text {
        scope: DataScope,
        identity: IndexIdentity,
        index_id: IndexId,
        generation: IndexGenerationId,
        record_revision: IndexRevision,
        definition: Box<super::ValidatedTextIndexDefinition>,
    },
    /// Substring grams on the text physical lifecycle: one unpartitioned
    /// manifest root and kind-`0x0C` entity state, no statistics rows.
    Substring {
        scope: DataScope,
        identity: IndexIdentity,
        index_id: IndexId,
        generation: IndexGenerationId,
        record_revision: IndexRevision,
        definition: Box<super::ValidatedSubstringIndexDefinition>,
    },
}

impl ActiveIndexHandle {
    /// Projects a handle only from an exact canonical `Active` record.
    pub(crate) fn try_from_record(scope: DataScope, record: &IndexRecordV2) -> Option<Self> {
        let IndexStateV2::Active { physical, .. } = record.state() else {
            return None;
        };
        let common = (
            scope,
            record.identity().clone(),
            record.index_id(),
            physical.generation(),
            record.revision(),
        );
        Some(match physical {
            PhysicalGeneration::Secondary { .. } => {
                let ValidatedDynamicIndexDefinition::Secondary(definition) = record.definition()
                else {
                    return None;
                };
                Self::Secondary {
                    scope: common.0,
                    identity: common.1,
                    index_id: common.2,
                    generation: common.3,
                    record_revision: common.4,
                    definition: Box::new(definition.clone()),
                }
            }
            PhysicalGeneration::Vector {
                layout, descriptor, ..
            } => {
                let ValidatedDynamicIndexDefinition::Vector(definition) = record.definition()
                else {
                    return None;
                };
                Self::Vector {
                    scope: common.0,
                    identity: common.1,
                    index_id: common.2,
                    generation: common.3,
                    record_revision: common.4,
                    definition: Box::new(definition.clone()),
                    layout: *layout,
                    descriptor: *descriptor,
                }
            }
            PhysicalGeneration::Text { .. } => match record.definition() {
                ValidatedDynamicIndexDefinition::Text(definition) => Self::Text {
                    scope: common.0,
                    identity: common.1,
                    index_id: common.2,
                    generation: common.3,
                    record_revision: common.4,
                    definition: Box::new(definition.clone()),
                },
                ValidatedDynamicIndexDefinition::Substring(definition) => Self::Substring {
                    scope: common.0,
                    identity: common.1,
                    index_id: common.2,
                    generation: common.3,
                    record_revision: common.4,
                    definition: Box::new(definition.clone()),
                },
                ValidatedDynamicIndexDefinition::Secondary(_)
                | ValidatedDynamicIndexDefinition::Vector(_) => return None,
            },
        })
    }

    /// Returns the logical data scope whose durable record authorized this handle.
    pub(crate) const fn scope(&self) -> DataScope {
        match self {
            Self::Secondary { scope, .. }
            | Self::Vector { scope, .. }
            | Self::Text { scope, .. }
            | Self::Substring { scope, .. } => *scope,
        }
    }

    /// Returns the stable logical index ID bound into the physical authorization.
    pub(crate) const fn index_id(&self) -> IndexId {
        match self {
            Self::Secondary { index_id, .. }
            | Self::Vector { index_id, .. }
            | Self::Text { index_id, .. }
            | Self::Substring { index_id, .. } => *index_id,
        }
    }

    /// Returns the generation that qualifies every physical row reached through this handle.
    pub(crate) const fn generation(&self) -> IndexGenerationId {
        match self {
            Self::Secondary { generation, .. }
            | Self::Vector { generation, .. }
            | Self::Text { generation, .. }
            | Self::Substring { generation, .. } => *generation,
        }
    }

    /// Returns the canonical record revision that must still be active before physical access.
    pub(crate) const fn record_revision(&self) -> IndexRevision {
        match self {
            Self::Secondary {
                record_revision, ..
            }
            | Self::Vector {
                record_revision, ..
            }
            | Self::Text {
                record_revision, ..
            }
            | Self::Substring {
                record_revision, ..
            } => *record_revision,
        }
    }

    /// Returns the logical identity used to point-read the canonical index record.
    pub(crate) fn identity(&self) -> &IndexIdentity {
        match self {
            Self::Secondary { identity, .. }
            | Self::Vector { identity, .. }
            | Self::Text { identity, .. }
            | Self::Substring { identity, .. } => identity,
        }
    }

    /// Returns the validated definition carried by an Active text handle.
    ///
    /// Keeping semantic routing data inside the canonical-generation
    /// capability lets mutation code derive label, property, and tenant
    /// effects without trusting a second caller-supplied definition.
    pub(crate) const fn text_definition(&self) -> Option<&super::ValidatedTextIndexDefinition> {
        match self {
            Self::Text { definition, .. } => Some(definition),
            Self::Secondary { .. } | Self::Vector { .. } | Self::Substring { .. } => None,
        }
    }

    /// Returns the validated definition carried by an Active substring handle.
    ///
    /// A substring generation shares the text physical lifecycle but never
    /// its BM25 analysis, statistics or scoring, so it is never a
    /// [`Self::text_definition`].
    pub(crate) const fn substring_definition(
        &self,
    ) -> Option<&super::ValidatedSubstringIndexDefinition> {
        match self {
            Self::Substring { definition, .. } => Some(definition),
            Self::Secondary { .. } | Self::Vector { .. } | Self::Text { .. } => None,
        }
    }

    /// Returns the validated definition carried by an Active secondary handle.
    ///
    /// Equality uniqueness and range direction select different physical lanes,
    /// so serving must retain these canonical settings beside the generation.
    pub(crate) const fn secondary_definition(
        &self,
    ) -> Option<&super::ValidatedSecondaryIndexDefinition> {
        match self {
            Self::Secondary { definition, .. } => Some(definition),
            Self::Vector { .. } | Self::Text { .. } | Self::Substring { .. } => None,
        }
    }

    /// Returns whether a freshly decoded record grants this exact handle.
    pub(crate) fn matches_record(&self, scope: DataScope, record: &IndexRecordV2) -> bool {
        Self::try_from_record(scope, record).as_ref() == Some(self)
    }

    /// Returns the public family for production boundary contracts.
    #[cfg(test)]
    pub(crate) const fn family(&self) -> crate::error::IndexFamily {
        match self {
            Self::Secondary { .. } => crate::error::IndexFamily::Secondary,
            Self::Vector { .. } => crate::error::IndexFamily::Vector,
            Self::Text { .. } | Self::Substring { .. } => crate::error::IndexFamily::Text,
        }
    }
}

/// Planner catalog plus exact active handles loaded for one scope.
#[derive(Debug, Clone)]
pub(crate) struct LoadedV2ScopeCatalog {
    scope: DataScope,
    runtime: RuntimeIndexCatalog,
    active: HashMap<IndexIdentity, ActiveIndexHandle>,
}

impl LoadedV2ScopeCatalog {
    /// Starts an empty loaded scope before canonical active records are projected.
    pub(crate) fn new(scope: DataScope) -> Self {
        Self {
            scope,
            runtime: RuntimeIndexCatalog::new(),
            active: HashMap::new(),
        }
    }

    /// Adds one canonical active record to both runtime projections.
    pub(crate) fn insert_active(
        &mut self,
        record: &IndexRecordV2,
    ) -> Result<(), crate::error::HelixDbError> {
        let Some(handle) = ActiveIndexHandle::try_from_record(self.scope, record) else {
            return Ok(());
        };
        if self.active.contains_key(record.identity()) {
            return Err(crate::error::HelixDbError::IndexCatalogCorruption(
                "duplicate canonical V2 index identity in one scope".to_string(),
            ));
        }
        self.runtime.insert_dynamic_index(record.definition());
        self.active.insert(record.identity().clone(), handle);
        Ok(())
    }

    /// Returns whether two loads project exactly the same Active handles.
    #[cfg(test)]
    pub(crate) fn same_active_handles(&self, other: &Self) -> bool {
        self.scope == other.scope && self.active == other.active
    }

    /// Returns the one scope covered by this complete catalog load.
    pub(crate) const fn scope(&self) -> DataScope {
        self.scope
    }

    /// Borrows the planner-facing active-dynamic projection.
    pub(crate) const fn runtime(&self) -> &RuntimeIndexCatalog {
        &self.runtime
    }

    /// Returns the exact active-generation authorization for one logical identity.
    pub(crate) fn handle(&self, identity: &IndexIdentity) -> Option<&ActiveIndexHandle> {
        self.active.get(identity)
    }

    /// Iterates every active handle whose canonical key must join mutation conflict tracking.
    pub(crate) fn active_handles(&self) -> impl Iterator<Item = &ActiveIndexHandle> {
        self.active.values()
    }
}

#[cfg(test)]
mod tests {
    use crate::config::{SecondaryIndexDefinition, TextAnalyzerKind};

    use super::*;
    use crate::index_lifecycle::{
        IndexElementKind, IndexOperationId, PhysicalGeneration, ValidatedTextIndexDefinition,
    };

    #[test]
    fn only_active_records_enter_the_loaded_catalog() {
        let definition = ValidatedDynamicIndexDefinition::try_from(
            SecondaryIndexDefinition::node_equality("User", "email").unwrap(),
        )
        .unwrap();
        let operation_id = IndexOperationId::new_v4();
        let building = IndexRecordV2::building(
            IndexId::initial(),
            definition.clone(),
            IndexRevision::initial(),
            PhysicalGeneration::Secondary {
                generation: IndexGenerationId::initial(),
            },
            operation_id,
        )
        .unwrap();
        let active = building
            .transition(crate::index_lifecycle::IndexStateTransition::Activate)
            .unwrap();
        let mut catalog = LoadedV2ScopeCatalog::new(DataScope::LegacyUnscoped);

        catalog.insert_active(&building).unwrap();
        assert!(catalog.handle(building.identity()).is_none());
        catalog.insert_active(&active).unwrap();
        let handle = catalog.handle(active.identity()).unwrap();
        assert!(handle.text_definition().is_none());
        assert!(handle.secondary_definition().is_some());
        assert!(matches!(
            catalog.insert_active(&active),
            Err(crate::error::HelixDbError::IndexCatalogCorruption(reason))
                if reason == "duplicate canonical V2 index identity in one scope"
        ));
        let key = crate::config::scoped_secondary_index_property("User", "email");
        assert!(catalog.runtime().contains_node_equality_scoped(&key));
    }

    #[test]
    fn active_text_handle_carries_its_exact_validated_definition() {
        let definition = ValidatedTextIndexDefinition::try_new(
            IndexElementKind::Node,
            "Document",
            "body",
            Some("tenant"),
            TextAnalyzerKind::Standard,
            false,
        )
        .unwrap();
        let building = IndexRecordV2::building(
            IndexId::initial(),
            ValidatedDynamicIndexDefinition::Text(definition.clone()),
            IndexRevision::initial(),
            PhysicalGeneration::Text {
                generation: IndexGenerationId::initial(),
            },
            IndexOperationId::new_v4(),
        )
        .unwrap();
        let active = building
            .transition(crate::index_lifecycle::IndexStateTransition::Activate)
            .unwrap();
        let handle = ActiveIndexHandle::try_from_record(DataScope::LegacyUnscoped, &active)
            .expect("an Active text record projects its exact handle");

        assert_eq!(handle.text_definition(), Some(&definition));
        assert!(handle.secondary_definition().is_none());
        assert_eq!(handle.identity(), &definition.identity());
    }

    /// An Active substring record projects a substring handle, never a
    /// ranked text one, and reaches the planner's substring catalog; a
    /// Building one stays invisible.
    #[test]
    fn active_substring_records_reach_the_handle_set_and_planner_catalog() {
        let definition = crate::index_lifecycle::ValidatedSubstringIndexDefinition::property(
            IndexElementKind::Edge,
            "Request",
            "payload",
            helix_grep::gram::Scheme::V1,
        )
        .unwrap();
        let building = IndexRecordV2::building(
            IndexId::initial(),
            ValidatedDynamicIndexDefinition::Substring(definition.clone()),
            IndexRevision::initial(),
            PhysicalGeneration::Text {
                generation: IndexGenerationId::initial(),
            },
            IndexOperationId::new_v4(),
        )
        .unwrap();
        let active = building
            .transition(crate::index_lifecycle::IndexStateTransition::Activate)
            .unwrap();
        let mut catalog = LoadedV2ScopeCatalog::new(DataScope::LegacyUnscoped);
        catalog.insert_active(&building).unwrap();
        assert!(catalog.handle(building.identity()).is_none());
        assert!(catalog.runtime().planner_snapshot().substring.is_empty());

        catalog.insert_active(&active).unwrap();
        let handle = catalog.handle(active.identity()).unwrap();
        assert_eq!(handle.substring_definition(), Some(&definition));
        assert!(handle.text_definition().is_none());
        assert!(handle.secondary_definition().is_none());
        assert_eq!(handle.family(), crate::error::IndexFamily::Text);
        assert_eq!(handle.identity(), &definition.identity());
        let planner = catalog.runtime().planner_snapshot();
        let (key, meta) = planner.substring.iter().next().unwrap();
        assert_eq!(planner.substring.len(), 1);
        assert_eq!(key.label, "Request");
        assert_eq!(meta.scheme, helix_grep::gram::Scheme::V1);
    }
}
