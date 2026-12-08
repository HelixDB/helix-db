//! Typed V2 storage marker, allocator, and global queue-pointer values.

use crate::encoding::v2::keys::scope::DataScope;

use super::{
    IndexGenerationId, IndexId, IndexOperationId, IndexOperationRevision, VectorPhysicalIndexId,
};

/// Canonical V2 index format number written by this implementation.
///
/// Version 5 marks stores that may hold asynchronous index-operation queues
/// (`0x14`). It re-encodes nothing: a version-4 store is upgraded by rewriting
/// only this marker, which fences binaries that support at most version 4 out
/// of stores whose queued index work they would ignore.
///
/// Version 6 marks stores whose hash-keyed label index rows are being copied
/// to exact label keys while the writer serves. Readers still read the hash
/// rows; every graph write files its label rows under both keys, so the copy
/// only has to cover rows written before it began. Binaries that support at
/// most version 5, which would keep only the hash rows current, refuse it.
///
/// Version 7 marks stores whose label index rows are keyed by the exact label
/// rather than its 64-bit hash: the copy published, and readers switched to
/// the exact rows at once.
///
/// Version 8 marks stores that may hold dropped-generation entries (global
/// key kind `0x0D`), whose rows compaction discards instead of the drop
/// deleting them. It re-encodes nothing: a version-7 store is upgraded by
/// rewriting only this marker. Binaries that support at most version 7 fail
/// on the unknown global key kind, and would also leave a dropped
/// generation's rows behind, so they refuse it.
///
/// Version 9 ([`IndexStorageVersion::SUBSTRING_INDEXES`]) marks stores that
/// may hold substring indexes: identity family `0x05`, definition tag
/// `0x04`, queue family `0x03` and substring split blobs. It is never written
/// at bootstrap: the transaction that creates the first substring index
/// writes it, so a store without one stays at version 8 and can roll back.
/// Binaries that support at most version 8 refuse it.
///
/// Version 10 ([`IndexStorageVersion::EDGE_UNIQUE_EQUALITY`]) marks stores
/// that may hold unique edge equality indexes: definition tag `0x05` and
/// secondary lane `0x08`, in both entry keys and entry values. It is never
/// written at bootstrap: the transaction that creates the first unique edge
/// equality index writes it, so a store without one stays at version 8 or 9
/// and can roll back. It includes version 9. Binaries that support at most
/// version 9 refuse it.
pub(crate) const CURRENT_INDEX_STORAGE_VERSION: u16 = 0x0008;

/// Decoded non-zero index storage format.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct IndexStorageVersion(u16);

impl IndexStorageVersion {
    /// The version bootstrap and the automatic moves write.
    pub(crate) const CURRENT: Self = Self::DROPPED_GENERATIONS;
    /// The newest version this binary reads and writes.
    pub(crate) const MAX_SUPPORTED: Self = Self::EDGE_UNIQUE_EQUALITY;
    /// First version with equality bitmaps and the V4 cleanup marker. Older
    /// stores need the equality-bitmap migration; this and later versions
    /// share one equality layout.
    pub(crate) const EQUALITY_BITMAPS: Self = Self(0x0004);
    /// First version that may hold asynchronous index-operation queues, and
    /// the last whose writers file label rows under their hash keys only.
    pub(crate) const OPERATION_QUEUES: Self = Self(0x0005);
    /// The label identity copy is running: label rows are read under their
    /// hash keys and written under both their hash and exact keys.
    pub(crate) const LABEL_COPY: Self = Self(0x0006);
    /// First version whose label index rows are read under the exact label.
    pub(crate) const LABEL_IDENTITY: Self = Self(0x0007);
    /// First version that may hold dropped-generation entries. Below it a
    /// drop deletes its rows itself and writes no entry.
    pub(crate) const DROPPED_GENERATIONS: Self = Self(CURRENT_INDEX_STORAGE_VERSION);
    /// First version that may hold substring indexes. Only the creation of
    /// the first substring index writes it, in that index's transaction.
    pub(crate) const SUBSTRING_INDEXES: Self = Self(0x0009);
    /// First version that may hold unique edge equality indexes. Only the
    /// creation of the first one writes it, in that index's transaction.
    pub(crate) const EDGE_UNIQUE_EQUALITY: Self = Self(0x000A);

    pub(crate) fn new(value: u16) -> Result<Self, crate::encoding::error::EncodingError> {
        if value == 0 {
            return Err(crate::encoding::error::EncodingError::Custom(
                "index storage version must be non-zero".to_string(),
            ));
        }
        Ok(Self(value))
    }

    pub(crate) const fn get(self) -> u16 {
        self.0
    }
}

/// Typed next logical index ID watermark.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct LogicalIndexIdWatermark {
    pub(crate) next_id: IndexId,
}

/// Typed next vector physical ID watermark.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct VectorPhysicalIdWatermark {
    pub(crate) next_id: VectorPhysicalIndexId,
}

impl VectorPhysicalIdWatermark {
    /// Returns an adoptable pre-V2 physical ID only when it is non-zero and
    /// has never fallen below the V2 allocator watermark.
    pub(crate) fn eligible_legacy_source(
        self,
        raw_physical_id: u64,
    ) -> Option<VectorPhysicalIndexId> {
        let physical_index_id = VectorPhysicalIndexId::new(raw_physical_id).ok()?;
        (physical_index_id >= self.next_id).then_some(physical_index_id)
    }
}

/// Durable ownership state for one hash-derived pre-V2 vector namespace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum LegacyVectorPhysicalReservation {
    /// The physical rows remain owned exclusively by a persisted legacy definition.
    LegacySource,
    /// A hidden V2 generation is validating the unchanged legacy rows.
    AdoptionBuilding {
        index_id: IndexId,
        generation: IndexGenerationId,
        operation_id: IndexOperationId,
    },
    /// The exact active V2 generation owns the imported physical rows.
    AdoptedActive {
        index_id: IndexId,
        generation: IndexGenerationId,
    },
    /// A blocking migration owns deletion of the legacy-only namespace.
    RetiringSource {
        index_id: IndexId,
        generation: IndexGenerationId,
    },
}

impl LegacyVectorPhysicalReservation {
    pub(crate) const fn begin_adoption(
        self,
        index_id: IndexId,
        generation: IndexGenerationId,
        operation_id: IndexOperationId,
    ) -> Option<Self> {
        match self {
            Self::LegacySource => Some(Self::AdoptionBuilding {
                index_id,
                generation,
                operation_id,
            }),
            Self::AdoptionBuilding { .. }
            | Self::AdoptedActive { .. }
            | Self::RetiringSource { .. } => None,
        }
    }

    /// Fences a legacy source for cleanup after its exact V2 generation is active.
    pub(crate) const fn begin_retirement(
        self,
        index_id: IndexId,
        generation: IndexGenerationId,
    ) -> Option<Self> {
        match self {
            Self::LegacySource => Some(Self::RetiringSource {
                index_id,
                generation,
            }),
            Self::AdoptionBuilding { .. }
            | Self::AdoptedActive { .. }
            | Self::RetiringSource { .. } => None,
        }
    }

    pub(crate) fn activate(
        self,
        index_id: IndexId,
        generation: IndexGenerationId,
        operation_id: IndexOperationId,
    ) -> Option<Self> {
        match self {
            Self::AdoptionBuilding {
                index_id: owner,
                generation: owner_generation,
                operation_id: owner_operation,
            } if owner == index_id
                && owner_generation == generation
                && owner_operation == operation_id =>
            {
                Some(Self::AdoptedActive {
                    index_id,
                    generation,
                })
            }
            Self::LegacySource
            | Self::AdoptionBuilding { .. }
            | Self::AdoptedActive { .. }
            | Self::RetiringSource { .. } => None,
        }
    }

    pub(crate) fn abort(
        self,
        index_id: IndexId,
        generation: IndexGenerationId,
        operation_id: IndexOperationId,
    ) -> Option<Self> {
        match self {
            Self::AdoptionBuilding {
                index_id: owner,
                generation: owner_generation,
                operation_id: owner_operation,
            } if owner == index_id
                && owner_generation == generation
                && owner_operation == operation_id =>
            {
                Some(Self::LegacySource)
            }
            Self::LegacySource
            | Self::AdoptionBuilding { .. }
            | Self::AdoptedActive { .. }
            | Self::RetiringSource { .. } => None,
        }
    }

    pub(crate) fn is_owned_by(self, index_id: IndexId, generation: IndexGenerationId) -> bool {
        matches!(
            self,
            Self::AdoptedActive {
                index_id: owner,
                generation: owner_generation,
            } if owner == index_id && owner_generation == generation
        )
    }
}

/// Global operation pointer value cross-checked with its scoped operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct OperationQueuePointerValue {
    pub(crate) scope: DataScope,
    pub(crate) index_id: IndexId,
    pub(crate) generation: IndexGenerationId,
    pub(crate) record_revision: IndexOperationRevision,
}

/// Manifest revision observed when one Active compaction pointer was staged.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct TextCompactionPointerValue {
    pub(crate) revision: super::TextManifestRevision,
}

/// Family and physical layout of a dropped generation: together with the
/// key's index id and generation they name every row compaction may discard.
///
/// Stored as a family byte ([`super::IndexDefinitionFamily`]) followed by a
/// layout byte; the enum admits only the pairs that exist.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum DroppedGenerationRows {
    /// Unpartitioned vector generation: the hot and layer-0 rows of one
    /// physical id, plus the rows keyed by the generation.
    UnpartitionedVector {
        physical_index_id: VectorPhysicalIndexId,
    },
    /// Partitioned vector generation: its partition-mapping rows, which stay
    /// until the entry is deleted, list the physical ids.
    PartitionedVector,
    /// Secondary generation: every row is keyed by the generation.
    Secondary,
    /// Text generation: every row is keyed by the generation.
    Text,
}

/// Value of one dropped-generation entry.
///
/// The value holds no sequence. A writer that arms the entry reads it through
/// a snapshot and takes that snapshot's sequence, at or after the entry's
/// commit, as the entry's gate: a compaction may discard the generation's
/// rows only once no snapshot older than the gate can still read them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct DroppedGenerationValue {
    pub(crate) scope: DataScope,
    pub(crate) rows: DroppedGenerationRows,
}

/// Values used only under the global V2 keyspace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum IndexV2MetadataValue {
    StorageVersion(IndexStorageVersion),
    LogicalIndexIdWatermark(LogicalIndexIdWatermark),
    VectorPhysicalIdWatermark(VectorPhysicalIdWatermark),
    OperationQueuePointer(OperationQueuePointerValue),
    LegacyVectorPhysicalReservation(LegacyVectorPhysicalReservation),
    TextCompactionPointer(TextCompactionPointerValue),
    DroppedGeneration(DroppedGenerationValue),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_vector_reservation_allows_only_exact_owner_transitions() {
        let index_id = IndexId::initial();
        let generation = IndexGenerationId::initial();
        let operation_id = IndexOperationId::new_v4();
        let other_operation = IndexOperationId::new_v4();

        let building = LegacyVectorPhysicalReservation::LegacySource
            .begin_adoption(index_id, generation, operation_id)
            .expect("legacy source begins one adoption");
        assert!(building
            .activate(index_id, generation, other_operation)
            .is_none());
        assert_eq!(
            building.abort(index_id, generation, operation_id),
            Some(LegacyVectorPhysicalReservation::LegacySource)
        );
        let active = building
            .activate(index_id, generation, operation_id)
            .expect("exact building owner activates");
        assert!(active.is_owned_by(index_id, generation));
        assert!(active.abort(index_id, generation, operation_id).is_none());
        let retiring = LegacyVectorPhysicalReservation::LegacySource
            .begin_retirement(index_id, generation)
            .expect("legacy source begins one retirement");
        assert_eq!(
            retiring,
            LegacyVectorPhysicalReservation::RetiringSource {
                index_id,
                generation,
            }
        );
        assert!(retiring
            .begin_adoption(index_id, generation, operation_id)
            .is_none());
    }

    #[test]
    fn legacy_vector_adoption_eligibility_excludes_zero_and_consumed_ids() {
        let watermark = VectorPhysicalIdWatermark {
            next_id: VectorPhysicalIndexId::new(5).unwrap(),
        };
        assert_eq!(watermark.eligible_legacy_source(0), None);
        assert_eq!(watermark.eligible_legacy_source(4), None);
        assert_eq!(
            watermark.eligible_legacy_source(5),
            Some(VectorPhysicalIndexId::new(5).unwrap())
        );
        assert_eq!(
            watermark.eligible_legacy_source(u64::MAX),
            Some(VectorPhysicalIndexId::new(u64::MAX).unwrap())
        );
    }
}
