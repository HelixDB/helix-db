//! The pagers legacy adoption and the SimHash-directory migrations read a
//! vector namespace through: bounded, measured validation and backfill
//! pages over frozen and current rows, and the one legacy payload lookup.
//! They read through [`VectorRows`] and never hold a physical key outside
//! the storage boundary.

use std::num::NonZeroU64;
use std::ops::Bound;

use bytes::Bytes;
use slatedb::{DbReadOps, DbTransaction};

use crate::transaction::recording;

use crate::encoding::error::EncodingError;
use crate::encoding::v2::keys::indexes::vector::{
    order_code_from_simhash_bits, VectorIndexMetadataKey, VectorItemKey, VectorItemPrefixKey,
    VectorKey, VectorLayer0NeighborsKey, VectorSimHashDirectoryKey,
    VectorSimHashDirectoryPrefixKey, VectorSimHashKey, VectorStorageLane,
};
use crate::encoding::v2::legacy::vector::{
    metadata::decode_legacy_metadata, transaction_guard::decode_active_txn_guard,
};
use crate::encoding::v2::values::indexes::vector::{
    decode_layer0_neighbors,
    entry_candidate::decode_entry_candidate_layer,
    markers::{
        decode_empty_marker, decode_simhash_directory_marker_v1, encode_simhash_directory_marker_v1,
    },
    metadata::decode_metadata,
    neighbors::decode_upper_neighbors,
    simhash::decode_simhash,
};
use crate::encoding::NodeId;
use crate::error::HelixDbError;
use crate::index_lifecycle::ValidatedVectorIndexDefinition;

// Legacy item validation delegates metric semantics to the central decoder.
use super::super::configuration::VectorMetadataContractError;
use super::super::item::decode_item_borrowed;
use super::super::{Distance, VectorDimension};
use super::{
    CanonicalVectorRowKey, VectorMetadataEncoding, VectorMetadataOpen, VectorRows, VectorWriteRows,
};

/// One migration-only legacy payload lookup with exact physical input cost.
///
/// Absence and presence are distinct states because both consume typed point
/// reads, while only a present payload can restore a graph property. Keeping
/// the byte count inside each variant prevents callers from dropping the I/O
/// cost when no HNSW item exists.
#[derive(Debug)]
pub(crate) enum LegacyVectorMigrationRead {
    /// Metadata or the canonical payload is absent after all required probes.
    Absent { input_bytes: u64 },
    /// A validated canonical f32 payload was read from the legacy namespace.
    Present { vector: Vec<f32>, input_bytes: u64 },
}

impl LegacyVectorMigrationRead {
    /// Returns every typed key and present value byte read for this lookup.
    pub(crate) const fn input_bytes(&self) -> u64 {
        match self {
            Self::Absent { input_bytes } | Self::Present { input_bytes, .. } => *input_bytes,
        }
    }

    /// Consumes the lookup while preserving physical absence.
    pub(crate) fn into_vector(self) -> Option<Vec<f32>> {
        match self {
            Self::Absent { .. } => None,
            Self::Present { vector, .. } => Some(vector),
        }
    }
}

/// One bounded result from structurally validating an unchanged legacy namespace.
pub(crate) enum LegacyVectorValidationOutcome {
    /// Every admitted row decoded under the expected physical contract.
    Valid {
        /// Last complete physical key validated in this lane.
        last_key: Option<Bytes>,
        /// Exact row count admitted by this step.
        rows: u64,
        /// Exact physical key-plus-value bytes admitted by this step.
        input_bytes: u64,
        /// Whether this lane and its terminal point proofs are complete.
        exhausted: bool,
        /// Opaque canonical-row tokens admitted for directory writes.
        directory_entries: Vec<CanonicalVectorRowKey>,
        /// Exact typed marker-write measurement predicted for these tokens.
        predicted_directory_writes: recording::WriteMeasurement,
    },
    /// One physical row exceeds the configured atomic input bound.
    Oversized {
        /// Exact physical key-plus-value bytes observed.
        observed: u64,
        /// Configured per-step input bound.
        limit: u64,
    },
    /// A key, value, metadata contract, or entry-point proof is invalid.
    Invalid {
        /// Non-contractual diagnostic retained only for logs.
        reason: String,
    },
}

/// Output policy for one bounded legacy-vector validation page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LegacyVectorValidationMode {
    /// Preserve the frozen behavior of already-persisted `LegacyHnsw` adoptions.
    ReadOnly,
    /// Emit one bounded marker token per canonical layer-zero vector row.
    BackfillSimHashDirectory {
        /// Maximum marker operations admitted in this page.
        max_output_operations: NonZeroU64,
        /// Maximum encoded marker bytes admitted in this page.
        max_output_bytes: NonZeroU64,
    },
}

/// One bounded result from validating only compact SimHash-directory rows.
pub(crate) enum SimHashDirectoryValidationOutcome {
    /// Every admitted marker decoded and remained inside the typed prefix.
    Valid {
        /// Last complete physical marker key validated.
        last_key: Option<Bytes>,
        /// Exact marker count admitted by this step.
        markers: u64,
        /// Exact physical key-plus-value bytes admitted by this step.
        input_bytes: u64,
        /// Whether the directory and entry-point proof are complete.
        exhausted: bool,
    },
    /// One marker exceeds the configured atomic input bound.
    Oversized {
        /// Exact physical key-plus-value bytes observed.
        observed: u64,
        /// Configured per-step input bound.
        limit: u64,
    },
    /// A key, marker, metadata contract, or entry-point proof is invalid.
    Invalid {
        /// Non-contractual diagnostic retained only for logs.
        reason: String,
    },
}

/// Proof required while scanning one compact SimHash directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SimHashDirectoryValidationMode {
    /// Prove every pre-existing marker resolves to its canonical vector.
    PreflightCanonicalCorrespondence,
    /// Validate compact markers against frozen legacy metadata before adoption.
    FinalLegacyWithEntryPoint,
    /// Validate compact markers against current metadata for an active generation.
    FinalCurrentWithEntryPoint,
}

/// One bounded result from the canonical-vector-only active-generation pass.
pub(crate) enum CanonicalVectorDirectoryBackfillOutcome {
    /// Every admitted payload and present marker decoded under the expected contract.
    Valid {
        /// Last complete canonical vector key admitted.
        last_key: Option<Bytes>,
        /// Exact canonical vector count admitted by this step.
        canonical_vectors: u64,
        /// Exact pre-existing marker count observed for admitted vectors.
        existing_markers: u64,
        /// Exact key-plus-value bytes read by this step.
        input_bytes: u64,
        /// Missing-marker tokens admitted for measured writes.
        directory_entries: Vec<CanonicalVectorRowKey>,
        /// Exact typed marker-write measurement predicted for these tokens.
        predicted_directory_writes: recording::WriteMeasurement,
        /// Whether the canonical-vector prefix is complete.
        exhausted: bool,
    },
    /// One canonical vector plus its marker lookup exceeds an atomic bound.
    Oversized {
        /// Exact input or output bytes observed.
        observed: u64,
        /// Configured bound for that resource.
        limit: u64,
    },
    /// A key, payload, or present marker is invalid.
    Invalid {
        /// Non-contractual diagnostic retained only for logs.
        reason: String,
    },
}

pub(super) fn validate_legacy_row<D: Distance>(
    key: &VectorKey,
    value: &[u8],
    definition: &ValidatedVectorIndexDefinition,
    physical_name: &str,
    dimension: VectorDimension,
) -> Result<(), String> {
    match key {
        VectorKey::IndexMetadata(_) => {
            let metadata = decode_legacy_metadata(value)
                .map_err(|error| format!("legacy vector metadata is malformed: {error}"))?;
            metadata
                .prove_contract(definition, physical_name)
                .map_err(|error| match error {
                    VectorMetadataContractError::InvalidState(error) => {
                        format!("legacy vector metadata state is invalid: {error}")
                    }
                    VectorMetadataContractError::AnotherContract { .. } => {
                        "legacy vector metadata differs from its persisted definition".to_string()
                    }
                })?;
        }
        VectorKey::TxnGuard(_) => decode_active_txn_guard(value)
            .map_err(|error| format!("legacy vector transaction guard is malformed: {error}"))?,
        VectorKey::Layer0Neighbors(_) => {
            decode_layer0_neighbors(value).map_err(|error| {
                format!("legacy vector layer-0 neighbors are malformed: {error}")
            })?;
        }
        VectorKey::UpperNeighbors(_) => {
            decode_upper_neighbors(value)
                .map_err(|error| format!("legacy vector upper neighbors are malformed: {error}"))?;
        }
        VectorKey::SimHash(_) => {
            decode_simhash(value)
                .map_err(|error| format!("legacy vector SimHash is malformed: {error}"))?;
        }
        VectorKey::UpperVector(_) | VectorKey::Vector(_) => {
            match decode_item_borrowed::<D>(value, dimension) {
                Ok(_) => {}
                Err(super::super::VectorItemDecodeError::InvalidVector(
                    super::super::VectorValidationError::ZeroNormCosineVector,
                )) => {
                    return Err("legacy cosine vector payload has zero norm".to_string());
                }
                Err(error) => {
                    return Err(format!("legacy vector payload is malformed: {error}"));
                }
            }
        }
        VectorKey::EntryCandidateSorted(_) | VectorKey::ReverseEdge(_) => {
            decode_empty_marker(value)
                .map_err(|error| format!("legacy vector marker is malformed: {error}"))?;
        }
        VectorKey::SimHashDirectory(_) => {
            decode_simhash_directory_marker_v1(value).map_err(|error| {
                format!("legacy vector SimHash directory marker is malformed: {error}")
            })?;
        }
        VectorKey::EntryCandidateNode(_) => {
            decode_entry_candidate_layer(value).map_err(|error| {
                format!("legacy vector entry-candidate layer is malformed: {error}")
            })?;
        }
        VectorKey::IndexPrefix(_)
        | VectorKey::VectorPrefix(_)
        | VectorKey::EntryCandidatePrefix(_)
        | VectorKey::MemoryPrefix(_)
        | VectorKey::L0Prefix(_)
        | VectorKey::SimHashDirectoryPrefix(_)
        | VectorKey::ReverseEdgePrefix(_) => {
            return Err("legacy vector prefix key was persisted as a physical row".to_string());
        }
    }
    Ok(())
}

impl VectorRows<'_, DbTransaction> {
    /// Rewrites this legacy namespace's metadata row in the current encoding
    /// under `canonical_physical_name`, and measures the write.
    ///
    /// The row is opened under `definition` first, so only metadata proven to
    /// be the definition's is carried over. Nothing but the encoding and the
    /// name changes.
    pub(crate) async fn transcode_legacy_metadata(
        &self,
        definition: &ValidatedVectorIndexDefinition,
        canonical_physical_name: &str,
    ) -> Result<recording::WriteMeasurement, HelixDbError> {
        let mut metadata = match self
            .open(definition, VectorMetadataEncoding::Legacy)
            .await?
        {
            VectorMetadataOpen::Proven(metadata) => metadata.into_metadata(),
            VectorMetadataOpen::Missing => {
                return Err(HelixDbError::InvariantViolation(
                    "legacy vector metadata disappeared before adoption activation".to_string(),
                ));
            }
            VectorMetadataOpen::AnotherContract { .. } => {
                return Err(HelixDbError::InvariantViolation(
                    "legacy vector metadata changed before adoption activation".to_string(),
                ));
            }
        };
        metadata.config.index_name = canonical_physical_name.to_string();
        // Only the name changed, so the renamed row is the canonical
        // namespace's by construction; proving it keeps unproven metadata
        // from ever being written.
        let metadata = match metadata.prove_contract(definition, canonical_physical_name) {
            Ok(metadata) => metadata,
            Err(VectorMetadataContractError::InvalidState(error)) => return Err(error.into()),
            Err(VectorMetadataContractError::AnotherContract { .. }) => {
                return Err(HelixDbError::InvariantViolation(
                    "transcoded vector metadata differs from the canonical descriptor".to_string(),
                ));
            }
        };
        let recorder = super::super::VectorWriteRecorder::new();
        let write = recorder.bind(self.read);
        VectorWriteRows::new(&write, self.keyspace).put_metadata(metadata.metadata())?;
        match write.measurement() {
            Ok(measurement) => Ok(measurement),
            Err(error) => Err(HelixDbError::InvariantViolation(format!(
                "vector metadata transcode measurement failed: {error}"
            ))),
        }
    }
}

impl<R> VectorRows<'_, R>
where
    R: DbReadOps + Send + Sync + ?Sized,
{
    /// Reads one legacy payload and accounts every typed point-read byte.
    ///
    /// This is the only migration boundary that combines frozen legacy
    /// metadata, SimHash-derived canonical addressing, and payload decoding.
    /// A missing SimHash with a surviving layer-zero row remains corruption;
    /// complete physical absence is returned as an explicit state.
    pub(crate) async fn legacy_vector_for_migration<D: Distance>(
        &self,
        entity_id: NodeId,
        definition: &ValidatedVectorIndexDefinition,
    ) -> Result<LegacyVectorMigrationRead, HelixDbError> {
        let metadata_key =
            self.keyspace
                .key(VectorKey::IndexMetadata(VectorIndexMetadataKey::new(
                    self.keyspace.index_id(),
                )));
        let metadata_value = self.read.get(&metadata_key).await?;
        let mut input_bytes = u64::try_from(metadata_key.len())
            .ok()
            .and_then(|bytes| {
                bytes.checked_add(
                    metadata_value
                        .as_ref()
                        .map_or(0, |value| u64::try_from(value.len()).unwrap_or(u64::MAX)),
                )
            })
            .ok_or_else(|| {
                HelixDbError::InvariantViolation(
                    "legacy vector migration metadata bytes overflowed u64".to_string(),
                )
            })?;
        let Some(metadata_value) = metadata_value else {
            return Ok(LegacyVectorMigrationRead::Absent { input_bytes });
        };
        // A row of another name is reported as a conflict here, not as an id
        // collision: this read never compared names on their own.
        match decode_legacy_metadata(&metadata_value)
            .map_err(HelixDbError::Encoding)?
            .prove_contract(definition, self.keyspace.physical_name())
        {
            Ok(_) => {}
            Err(VectorMetadataContractError::InvalidState(error)) => return Err(error.into()),
            Err(VectorMetadataContractError::AnotherContract { .. }) => {
                return Err(HelixDbError::IndexCatalogCorruption(format!(
                    "legacy vector metadata for '{}' conflicts with its persisted definition",
                    self.keyspace.physical_name()
                )));
            }
        }

        let simhash_key = self.keyspace.key(VectorKey::SimHash(VectorSimHashKey::new(
            self.keyspace.index_id(),
            entity_id,
        )));
        let simhash_value = self.read.get(&simhash_key).await?;
        input_bytes = input_bytes
            .checked_add(u64::try_from(simhash_key.len()).unwrap_or(u64::MAX))
            .and_then(|bytes| {
                bytes.checked_add(
                    simhash_value
                        .as_ref()
                        .map_or(0, |value| u64::try_from(value.len()).unwrap_or(u64::MAX)),
                )
            })
            .ok_or_else(|| {
                HelixDbError::InvariantViolation(
                    "legacy vector migration SimHash bytes overflowed u64".to_string(),
                )
            })?;
        let Some(simhash_value) = simhash_value else {
            let layer0_key =
                self.keyspace
                    .key(VectorKey::Layer0Neighbors(VectorLayer0NeighborsKey::new(
                        self.keyspace.index_id(),
                        entity_id,
                    )));
            let layer0_value = self.read.get(&layer0_key).await?;
            input_bytes = input_bytes
                .checked_add(u64::try_from(layer0_key.len()).unwrap_or(u64::MAX))
                .and_then(|bytes| {
                    bytes.checked_add(
                        layer0_value
                            .as_ref()
                            .map_or(0, |value| u64::try_from(value.len()).unwrap_or(u64::MAX)),
                    )
                })
                .ok_or_else(|| {
                    HelixDbError::InvariantViolation(
                        "legacy vector migration layer-zero bytes overflowed u64".to_string(),
                    )
                })?;
            if layer0_value.is_some() {
                return Err(HelixDbError::InvariantViolation(format!(
                    "missing simhash for node {entity_id} in index {} while materializing a legacy vector property",
                    self.keyspace.index_id()
                )));
            }
            return Ok(LegacyVectorMigrationRead::Absent { input_bytes });
        };
        let simhash_bits = decode_simhash(&simhash_value)?;
        let vector_key = self.keyspace.key(VectorKey::Vector(VectorItemKey::new(
            self.keyspace.index_id(),
            order_code_from_simhash_bits(simhash_bits),
            entity_id,
        )));
        let vector_value = self.read.get(&vector_key).await?;
        input_bytes = input_bytes
            .checked_add(u64::try_from(vector_key.len()).unwrap_or(u64::MAX))
            .and_then(|bytes| {
                bytes.checked_add(
                    vector_value
                        .as_ref()
                        .map_or(0, |value| u64::try_from(value.len()).unwrap_or(u64::MAX)),
                )
            })
            .ok_or_else(|| {
                HelixDbError::InvariantViolation(
                    "legacy vector migration payload bytes overflowed u64".to_string(),
                )
            })?;
        let Some(vector_value) = vector_value else {
            return Ok(LegacyVectorMigrationRead::Absent { input_bytes });
        };
        let dimension = VectorDimension::try_new(definition.dimension() as usize)
            .map_err(|error| HelixDbError::Config(error.to_string()))?;
        let item = decode_item_borrowed::<D>(&vector_value, dimension)?;
        Ok(LegacyVectorMigrationRead::Present {
            vector: item.vector.to_vec(),
            input_bytes,
        })
    }

    /// Validates one bounded page of a frozen pre-V2 physical lane.
    ///
    /// This is intentionally read-only. It parses every key through `encoding/v2`,
    /// decodes every value through the owning vector codec, and performs terminal
    /// metadata and entry-point proofs without checking graph-wide neighbor links.
    pub(crate) async fn validate_legacy_physical<D: Distance>(
        &self,
        lane: VectorStorageLane,
        cursor: Option<&[u8]>,
        definition: &ValidatedVectorIndexDefinition,
        mode: LegacyVectorValidationMode,
        max_entities: usize,
        max_input_bytes: u64,
    ) -> Result<LegacyVectorValidationOutcome, HelixDbError> {
        let prefix = self.keyspace.key(lane.prefix_key(self.keyspace.index_id()));
        let start = match cursor {
            None => Bound::Unbounded,
            Some(cursor) => {
                let Some(suffix) = cursor.strip_prefix(prefix.as_ref()) else {
                    return Ok(LegacyVectorValidationOutcome::Invalid {
                        reason: "legacy vector validation cursor escaped its physical lane"
                            .to_string(),
                    });
                };
                Bound::Excluded(Bytes::copy_from_slice(suffix))
            }
        };
        let dimension = match VectorDimension::try_new(definition.dimension() as usize) {
            Ok(dimension) => dimension,
            Err(error) => {
                return Ok(LegacyVectorValidationOutcome::Invalid {
                    reason: format!("legacy vector dimension is invalid: {error}"),
                });
            }
        };
        let mut rows = self
            .read
            .scan_prefix(&prefix, (start, Bound::<Bytes>::Unbounded))
            .await?;
        let mut validated_rows = 0_usize;
        let mut input_bytes = 0_u64;
        let mut last_key = None;
        let mut exhausted = true;
        let mut directory_entries = Vec::new();
        let mut predicted_directory_operations = 0_u64;
        let mut predicted_directory_bytes = 0_u64;
        while validated_rows < max_entities {
            let Some(row) = rows.next().await? else {
                break;
            };
            let row_bytes = match row
                .key
                .len()
                .checked_add(row.value.len())
                .and_then(|bytes| u64::try_from(bytes).ok())
            {
                Some(row_bytes) => row_bytes,
                None => {
                    return Ok(LegacyVectorValidationOutcome::Invalid {
                        reason: "legacy vector validation byte count overflowed u64".to_string(),
                    });
                }
            };
            let Some(next_input_bytes) = input_bytes.checked_add(row_bytes) else {
                return Ok(LegacyVectorValidationOutcome::Invalid {
                    reason: "legacy vector validation cumulative bytes overflowed u64".to_string(),
                });
            };
            if next_input_bytes > max_input_bytes {
                if validated_rows == 0 {
                    return Ok(LegacyVectorValidationOutcome::Oversized {
                        observed: row_bytes,
                        limit: max_input_bytes,
                    });
                }
                exhausted = false;
                break;
            }
            let logical = match self.keyspace.strip_physical_key(&row.key) {
                Ok(logical) => logical,
                Err(error) => {
                    return Ok(LegacyVectorValidationOutcome::Invalid {
                        reason: error.to_string(),
                    });
                }
            };
            let key = match VectorKey::parse_from_slice(logical) {
                Ok(key) => key,
                Err(error) => {
                    return Ok(LegacyVectorValidationOutcome::Invalid {
                        reason: format!("malformed legacy vector key: {error}"),
                    });
                }
            };
            if key.index_id() != self.keyspace.index_id() || key.storage_lane() != lane {
                return Ok(LegacyVectorValidationOutcome::Invalid {
                    reason: "legacy vector scan escaped its reserved namespace".to_string(),
                });
            }
            if let Err(error) = validate_legacy_row::<D>(
                &key,
                &row.value,
                definition,
                self.keyspace.physical_name(),
                dimension,
            ) {
                return Ok(LegacyVectorValidationOutcome::Invalid { reason: error });
            }
            let directory_entry = match (mode, &key) {
                (
                    LegacyVectorValidationMode::BackfillSimHashDirectory {
                        max_output_operations,
                        max_output_bytes,
                    },
                    VectorKey::Vector(item_key),
                ) => {
                    let token = CanonicalVectorRowKey {
                        scope: self.keyspace.scope(),
                        index_id: item_key.index_id(),
                        order_code: item_key.order_code(),
                        node_id: item_key.node_id(),
                        physical_key: row.key.clone(),
                    };
                    let marker_key = self.keyspace.key(VectorKey::SimHashDirectory(
                        VectorSimHashDirectoryKey::new(
                            item_key.index_id(),
                            item_key.order_code(),
                            item_key.node_id(),
                        ),
                    ));
                    let marker_bytes = match marker_key
                        .len()
                        .checked_add(encode_simhash_directory_marker_v1().len())
                        .and_then(|bytes| u64::try_from(bytes).ok())
                    {
                        Some(marker_bytes) => marker_bytes,
                        None => {
                            return Ok(LegacyVectorValidationOutcome::Invalid {
                                reason: "legacy vector directory output bytes overflowed u64"
                                    .to_string(),
                            });
                        }
                    };
                    let Some(next_operations) = predicted_directory_operations.checked_add(1)
                    else {
                        return Ok(LegacyVectorValidationOutcome::Invalid {
                            reason: "legacy vector directory operations overflowed u64".to_string(),
                        });
                    };
                    let Some(next_bytes) = predicted_directory_bytes.checked_add(marker_bytes)
                    else {
                        return Ok(LegacyVectorValidationOutcome::Invalid {
                            reason: "legacy vector directory cumulative bytes overflowed u64"
                                .to_string(),
                        });
                    };
                    if next_operations > max_output_operations.get()
                        || next_bytes > max_output_bytes.get()
                    {
                        if validated_rows == 0 {
                            return Ok(LegacyVectorValidationOutcome::Oversized {
                                observed: marker_bytes,
                                limit: max_output_bytes.get(),
                            });
                        }
                        exhausted = false;
                        break;
                    }
                    predicted_directory_operations = next_operations;
                    predicted_directory_bytes = next_bytes;
                    Some(token)
                }
                (LegacyVectorValidationMode::ReadOnly, _)
                | (LegacyVectorValidationMode::BackfillSimHashDirectory { .. }, _) => None,
            };
            validated_rows += 1;
            input_bytes = next_input_bytes;
            last_key = Some(row.key);
            if let Some(directory_entry) = directory_entry {
                directory_entries.push(directory_entry);
            }
        }
        if validated_rows == max_entities {
            exhausted = false;
        }
        if exhausted {
            let metadata = match self.open(definition, VectorMetadataEncoding::Legacy).await {
                Ok(VectorMetadataOpen::Proven(metadata)) => metadata,
                Ok(VectorMetadataOpen::Missing) => {
                    return Ok(LegacyVectorValidationOutcome::Invalid {
                        reason: "legacy vector metadata row is missing".to_string(),
                    });
                }
                Ok(VectorMetadataOpen::AnotherContract { .. }) => {
                    return Ok(LegacyVectorValidationOutcome::Invalid {
                        reason: "legacy vector metadata differs from its persisted definition"
                            .to_string(),
                    });
                }
                Err(error) => {
                    return Ok(LegacyVectorValidationOutcome::Invalid {
                        reason: format!("legacy vector metadata is invalid: {error}"),
                    });
                }
            };
            if lane == VectorStorageLane::Layer0
                && let Some(entry_point) = metadata.metadata().entry_point
            {
                let simhash_key = self.keyspace.key(VectorKey::SimHash(VectorSimHashKey::new(
                    self.keyspace.index_id(),
                    entry_point,
                )));
                let Some(simhash_value) = self.read.get(simhash_key).await? else {
                    return Ok(LegacyVectorValidationOutcome::Invalid {
                        reason: "legacy vector entry point has no SimHash row".to_string(),
                    });
                };
                let bits = match decode_simhash(&simhash_value) {
                    Ok(bits) => bits,
                    Err(error) => {
                        return Ok(LegacyVectorValidationOutcome::Invalid {
                            reason: format!(
                                "legacy vector entry-point SimHash is invalid: {error}"
                            ),
                        });
                    }
                };
                let item_key = self.keyspace.key(VectorKey::Vector(VectorItemKey::new(
                    self.keyspace.index_id(),
                    order_code_from_simhash_bits(bits),
                    entry_point,
                )));
                let Some(item_value) = self.read.get(item_key).await? else {
                    return Ok(LegacyVectorValidationOutcome::Invalid {
                        reason: "legacy vector entry point does not resolve to a payload row"
                            .to_string(),
                    });
                };
                if let Err(error) = decode_item_borrowed::<D>(&item_value, dimension) {
                    return Ok(LegacyVectorValidationOutcome::Invalid {
                        reason: format!("legacy vector entry-point payload is invalid: {error}"),
                    });
                }
            }
        }
        Ok(LegacyVectorValidationOutcome::Valid {
            last_key,
            rows: validated_rows as u64,
            input_bytes,
            exhausted,
            directory_entries,
            predicted_directory_writes: recording::WriteMeasurement::from_exact_parts(
                predicted_directory_operations,
                predicted_directory_bytes,
            ),
        })
    }

    /// Validates one bounded page of compact directory rows and its terminal entry point.
    pub(crate) async fn validate_simhash_directory<D: Distance>(
        &self,
        cursor: Option<&[u8]>,
        definition: &ValidatedVectorIndexDefinition,
        mode: SimHashDirectoryValidationMode,
        max_entities: usize,
        max_input_bytes: u64,
    ) -> Result<SimHashDirectoryValidationOutcome, HelixDbError> {
        let prefix = self.keyspace.key(VectorKey::SimHashDirectoryPrefix(
            VectorSimHashDirectoryPrefixKey::new(self.keyspace.index_id()),
        ));
        let start = match cursor {
            None => Bound::Unbounded,
            Some(cursor) => {
                let Some(suffix) = cursor.strip_prefix(prefix.as_ref()) else {
                    return Ok(SimHashDirectoryValidationOutcome::Invalid {
                        reason: "SimHash directory cursor escaped its typed prefix".to_string(),
                    });
                };
                Bound::Excluded(Bytes::copy_from_slice(suffix))
            }
        };
        let mut rows = self
            .read
            .scan_prefix(&prefix, (start, Bound::<Bytes>::Unbounded))
            .await?;
        let mut markers = 0_usize;
        let mut input_bytes = 0_u64;
        let mut last_key = None;
        let mut exhausted = true;
        while markers < max_entities {
            let Some(row) = rows.next().await? else {
                break;
            };
            let row_bytes = match row
                .key
                .len()
                .checked_add(row.value.len())
                .and_then(|bytes| u64::try_from(bytes).ok())
            {
                Some(row_bytes) => row_bytes,
                None => {
                    return Ok(SimHashDirectoryValidationOutcome::Invalid {
                        reason: "SimHash directory input bytes overflowed u64".to_string(),
                    });
                }
            };
            let Some(next_input_bytes) = input_bytes.checked_add(row_bytes) else {
                return Ok(SimHashDirectoryValidationOutcome::Invalid {
                    reason: "SimHash directory cumulative bytes overflowed u64".to_string(),
                });
            };
            if next_input_bytes > max_input_bytes {
                if markers == 0 {
                    return Ok(SimHashDirectoryValidationOutcome::Oversized {
                        observed: row_bytes,
                        limit: max_input_bytes,
                    });
                }
                exhausted = false;
                break;
            }
            let logical = match self.keyspace.strip_physical_key(&row.key) {
                Ok(logical) => logical,
                Err(error) => {
                    return Ok(SimHashDirectoryValidationOutcome::Invalid {
                        reason: error.to_string(),
                    });
                }
            };
            let key = match VectorKey::parse_from_slice(logical) {
                Ok(VectorKey::SimHashDirectory(key)) => key,
                Ok(_) => {
                    return Ok(SimHashDirectoryValidationOutcome::Invalid {
                        reason: "SimHash directory scan returned a non-directory key".to_string(),
                    });
                }
                Err(error) => {
                    return Ok(SimHashDirectoryValidationOutcome::Invalid {
                        reason: format!("malformed SimHash directory key: {error}"),
                    });
                }
            };
            if key.index_id() != self.keyspace.index_id() {
                return Ok(SimHashDirectoryValidationOutcome::Invalid {
                    reason: "SimHash directory scan escaped its physical index".to_string(),
                });
            }
            if let Err(error) = decode_simhash_directory_marker_v1(&row.value) {
                return Ok(SimHashDirectoryValidationOutcome::Invalid {
                    reason: format!("invalid SimHash directory marker: {error}"),
                });
            }
            if mode == SimHashDirectoryValidationMode::PreflightCanonicalCorrespondence {
                let canonical_key = self.keyspace.key(VectorKey::Vector(VectorItemKey::new(
                    key.index_id(),
                    key.order_code(),
                    key.node_id(),
                )));
                let canonical_value = self.read.get(&canonical_key).await?;
                let canonical_input_bytes = canonical_key
                    .len()
                    .checked_add(canonical_value.as_ref().map_or(0, Bytes::len))
                    .and_then(|bytes| u64::try_from(bytes).ok());
                let Some(canonical_input_bytes) = canonical_input_bytes else {
                    return Ok(SimHashDirectoryValidationOutcome::Invalid {
                        reason: "canonical marker proof bytes overflowed u64".to_string(),
                    });
                };
                let Some(with_canonical_bytes) =
                    next_input_bytes.checked_add(canonical_input_bytes)
                else {
                    return Ok(SimHashDirectoryValidationOutcome::Invalid {
                        reason: "directory preflight cumulative bytes overflowed u64".to_string(),
                    });
                };
                if with_canonical_bytes > max_input_bytes {
                    if markers == 0 {
                        return Ok(SimHashDirectoryValidationOutcome::Oversized {
                            observed: row_bytes.saturating_add(canonical_input_bytes),
                            limit: max_input_bytes,
                        });
                    }
                    exhausted = false;
                    break;
                }
                let Some(canonical_value) = canonical_value else {
                    return Ok(SimHashDirectoryValidationOutcome::Invalid {
                        reason: "SimHash directory marker has no canonical vector".to_string(),
                    });
                };
                let dimension = match VectorDimension::try_new(definition.dimension() as usize) {
                    Ok(dimension) => dimension,
                    Err(error) => {
                        return Ok(SimHashDirectoryValidationOutcome::Invalid {
                            reason: format!("legacy vector dimension is invalid: {error}"),
                        });
                    }
                };
                if let Err(error) = decode_item_borrowed::<D>(&canonical_value, dimension) {
                    return Ok(SimHashDirectoryValidationOutcome::Invalid {
                        reason: format!("SimHash directory canonical payload is invalid: {error}"),
                    });
                }
                input_bytes = with_canonical_bytes;
            } else {
                input_bytes = next_input_bytes;
            }
            markers += 1;
            last_key = Some(row.key);
        }
        if markers == max_entities {
            exhausted = false;
        }
        if exhausted && mode != SimHashDirectoryValidationMode::PreflightCanonicalCorrespondence {
            let metadata_key =
                self.keyspace
                    .key(VectorKey::IndexMetadata(VectorIndexMetadataKey::new(
                        self.keyspace.index_id(),
                    )));
            let metadata_value = self.read.get(&metadata_key).await?;
            let metadata_input_bytes = metadata_key
                .len()
                .checked_add(metadata_value.as_ref().map_or(0, Bytes::len))
                .and_then(|bytes| u64::try_from(bytes).ok());
            let Some(metadata_input_bytes) = metadata_input_bytes else {
                return Ok(SimHashDirectoryValidationOutcome::Invalid {
                    reason: "vector metadata proof bytes overflowed u64".to_string(),
                });
            };
            let Some(with_metadata_bytes) = input_bytes.checked_add(metadata_input_bytes) else {
                return Ok(SimHashDirectoryValidationOutcome::Invalid {
                    reason: "directory proof cumulative bytes overflowed u64".to_string(),
                });
            };
            if with_metadata_bytes > max_input_bytes {
                if markers == 0 {
                    return Ok(SimHashDirectoryValidationOutcome::Oversized {
                        observed: metadata_input_bytes,
                        limit: max_input_bytes,
                    });
                }
                return Ok(SimHashDirectoryValidationOutcome::Valid {
                    last_key,
                    markers: markers as u64,
                    input_bytes,
                    exhausted: false,
                });
            }
            let Some(metadata_value) = metadata_value else {
                return Ok(SimHashDirectoryValidationOutcome::Invalid {
                    reason: "vector metadata row is missing".to_string(),
                });
            };
            let metadata = match mode {
                SimHashDirectoryValidationMode::FinalLegacyWithEntryPoint => {
                    decode_legacy_metadata(&metadata_value).map_err(HelixDbError::Encoding)
                }
                SimHashDirectoryValidationMode::FinalCurrentWithEntryPoint => {
                    decode_metadata(&metadata_value).map_err(|error| {
                        HelixDbError::Encoding(EncodingError::Rkyv(error.to_string()))
                    })
                }
                SimHashDirectoryValidationMode::PreflightCanonicalCorrespondence => unreachable!(),
            };
            let metadata = match metadata {
                Ok(metadata) => metadata,
                Err(error) => {
                    return Ok(SimHashDirectoryValidationOutcome::Invalid {
                        reason: format!("vector metadata is invalid: {error}"),
                    });
                }
            };
            let metadata = match metadata.prove_contract(definition, self.keyspace.physical_name())
            {
                Ok(metadata) => metadata,
                Err(VectorMetadataContractError::InvalidState(error)) => {
                    return Ok(SimHashDirectoryValidationOutcome::Invalid {
                        reason: format!("vector metadata state is invalid: {error}"),
                    });
                }
                Err(VectorMetadataContractError::AnotherContract { metadata, .. }) => {
                    return Ok(SimHashDirectoryValidationOutcome::Invalid {
                        reason: if metadata.config.index_name != self.keyspace.physical_name() {
                            "vector metadata physical name differs from its namespace"
                        } else {
                            "legacy vector metadata differs from its persisted definition"
                        }
                        .to_string(),
                    });
                }
            };
            input_bytes = with_metadata_bytes;
            if let Some(entry_point) = metadata.metadata().entry_point {
                let simhash_key = self.keyspace.key(VectorKey::SimHash(VectorSimHashKey::new(
                    self.keyspace.index_id(),
                    entry_point,
                )));
                let simhash_value = self.read.get(&simhash_key).await?;
                let simhash_input_bytes = simhash_key
                    .len()
                    .checked_add(simhash_value.as_ref().map_or(0, Bytes::len))
                    .and_then(|bytes| u64::try_from(bytes).ok());
                let Some(simhash_input_bytes) = simhash_input_bytes else {
                    return Ok(SimHashDirectoryValidationOutcome::Invalid {
                        reason: "entry-point SimHash proof bytes overflowed u64".to_string(),
                    });
                };
                let Some(with_simhash_bytes) = input_bytes.checked_add(simhash_input_bytes) else {
                    return Ok(SimHashDirectoryValidationOutcome::Invalid {
                        reason: "entry-point proof cumulative bytes overflowed u64".to_string(),
                    });
                };
                if with_simhash_bytes > max_input_bytes {
                    if markers == 0 {
                        return Ok(SimHashDirectoryValidationOutcome::Oversized {
                            observed: metadata_input_bytes.saturating_add(simhash_input_bytes),
                            limit: max_input_bytes,
                        });
                    }
                    return Ok(SimHashDirectoryValidationOutcome::Valid {
                        last_key,
                        markers: markers as u64,
                        input_bytes: input_bytes.saturating_sub(metadata_input_bytes),
                        exhausted: false,
                    });
                }
                let Some(simhash_value) = simhash_value else {
                    return Ok(SimHashDirectoryValidationOutcome::Invalid {
                        reason: "legacy vector entry point has no SimHash row".to_string(),
                    });
                };
                let bits = match decode_simhash(&simhash_value) {
                    Ok(bits) => bits,
                    Err(error) => {
                        return Ok(SimHashDirectoryValidationOutcome::Invalid {
                            reason: format!(
                                "legacy vector entry-point SimHash is invalid: {error}"
                            ),
                        });
                    }
                };
                let marker_key =
                    self.keyspace
                        .key(VectorKey::SimHashDirectory(VectorSimHashDirectoryKey::new(
                            self.keyspace.index_id(),
                            order_code_from_simhash_bits(bits),
                            entry_point,
                        )));
                let marker_value = self.read.get(&marker_key).await?;
                let marker_input_bytes = marker_key
                    .len()
                    .checked_add(marker_value.as_ref().map_or(0, Bytes::len))
                    .and_then(|bytes| u64::try_from(bytes).ok());
                let Some(marker_input_bytes) = marker_input_bytes else {
                    return Ok(SimHashDirectoryValidationOutcome::Invalid {
                        reason: "entry-point marker proof bytes overflowed u64".to_string(),
                    });
                };
                let Some(with_marker_bytes) = with_simhash_bytes.checked_add(marker_input_bytes)
                else {
                    return Ok(SimHashDirectoryValidationOutcome::Invalid {
                        reason: "entry-point proof cumulative bytes overflowed u64".to_string(),
                    });
                };
                if with_marker_bytes > max_input_bytes {
                    if markers == 0 {
                        return Ok(SimHashDirectoryValidationOutcome::Oversized {
                            observed: metadata_input_bytes
                                .saturating_add(simhash_input_bytes)
                                .saturating_add(marker_input_bytes),
                            limit: max_input_bytes,
                        });
                    }
                    return Ok(SimHashDirectoryValidationOutcome::Valid {
                        last_key,
                        markers: markers as u64,
                        input_bytes: input_bytes.saturating_sub(metadata_input_bytes),
                        exhausted: false,
                    });
                }
                let Some(marker_value) = marker_value else {
                    return Ok(SimHashDirectoryValidationOutcome::Invalid {
                        reason: "legacy vector entry point has no SimHash directory marker"
                            .to_string(),
                    });
                };
                if let Err(error) = decode_simhash_directory_marker_v1(&marker_value) {
                    return Ok(SimHashDirectoryValidationOutcome::Invalid {
                        reason: format!(
                            "legacy vector entry-point directory marker is invalid: {error}"
                        ),
                    });
                }
                input_bytes = with_marker_bytes;
            }
        }
        Ok(SimHashDirectoryValidationOutcome::Valid {
            last_key,
            markers: markers as u64,
            input_bytes,
            exhausted,
        })
    }

    /// Scans canonical vector payloads exactly once and emits only missing marker tokens.
    pub(crate) async fn backfill_missing_simhash_directory<D: Distance>(
        &self,
        cursor: Option<&[u8]>,
        definition: &ValidatedVectorIndexDefinition,
        max_entities: usize,
        max_input_bytes: u64,
        max_output_operations: NonZeroU64,
        max_output_bytes: NonZeroU64,
    ) -> Result<CanonicalVectorDirectoryBackfillOutcome, HelixDbError> {
        let prefix = self
            .keyspace
            .key(VectorKey::VectorPrefix(VectorItemPrefixKey::new(
                self.keyspace.index_id(),
            )));
        let start = match cursor {
            None => Bound::Unbounded,
            Some(cursor) => {
                let Some(suffix) = cursor.strip_prefix(prefix.as_ref()) else {
                    return Ok(CanonicalVectorDirectoryBackfillOutcome::Invalid {
                        reason: "canonical vector cursor escaped its typed prefix".to_string(),
                    });
                };
                Bound::Excluded(Bytes::copy_from_slice(suffix))
            }
        };
        let dimension = match VectorDimension::try_new(definition.dimension() as usize) {
            Ok(dimension) => dimension,
            Err(error) => {
                return Ok(CanonicalVectorDirectoryBackfillOutcome::Invalid {
                    reason: format!("legacy vector dimension is invalid: {error}"),
                });
            }
        };
        let mut rows = self
            .read
            .scan_prefix(&prefix, (start, Bound::<Bytes>::Unbounded))
            .await?;
        let mut canonical_vectors = 0_usize;
        let mut existing_markers = 0_u64;
        let mut input_bytes = 0_u64;
        let mut directory_entries = Vec::new();
        let mut predicted_operations = 0_u64;
        let mut predicted_bytes = 0_u64;
        let mut last_key = None;
        let mut exhausted = true;
        while canonical_vectors < max_entities {
            let Some(row) = rows.next().await? else {
                break;
            };
            let logical = match self.keyspace.strip_physical_key(&row.key) {
                Ok(logical) => logical,
                Err(error) => {
                    return Ok(CanonicalVectorDirectoryBackfillOutcome::Invalid {
                        reason: error.to_string(),
                    });
                }
            };
            let item_key = match VectorKey::parse_from_slice(logical) {
                Ok(VectorKey::Vector(item_key)) => item_key,
                Ok(_) => {
                    return Ok(CanonicalVectorDirectoryBackfillOutcome::Invalid {
                        reason: "canonical vector scan returned another key kind".to_string(),
                    });
                }
                Err(error) => {
                    return Ok(CanonicalVectorDirectoryBackfillOutcome::Invalid {
                        reason: format!("malformed canonical vector key: {error}"),
                    });
                }
            };
            if item_key.index_id() != self.keyspace.index_id() {
                return Ok(CanonicalVectorDirectoryBackfillOutcome::Invalid {
                    reason: "canonical vector scan escaped its physical index".to_string(),
                });
            }
            if let Err(error) = decode_item_borrowed::<D>(&row.value, dimension) {
                return Ok(CanonicalVectorDirectoryBackfillOutcome::Invalid {
                    reason: format!("canonical vector payload is invalid: {error}"),
                });
            }
            let marker_key =
                self.keyspace
                    .key(VectorKey::SimHashDirectory(VectorSimHashDirectoryKey::new(
                        item_key.index_id(),
                        item_key.order_code(),
                        item_key.node_id(),
                    )));
            let marker_value = self.read.get(&marker_key).await?;
            if let Some(marker_value) = &marker_value
                && let Err(error) = decode_simhash_directory_marker_v1(marker_value)
            {
                return Ok(CanonicalVectorDirectoryBackfillOutcome::Invalid {
                    reason: format!("existing SimHash directory marker is invalid: {error}"),
                });
            }
            let row_input_bytes = row
                .key
                .len()
                .checked_add(row.value.len())
                .and_then(|bytes| bytes.checked_add(marker_key.len()))
                .and_then(|bytes| bytes.checked_add(marker_value.as_ref().map_or(0, Bytes::len)))
                .and_then(|bytes| u64::try_from(bytes).ok());
            let Some(row_input_bytes) = row_input_bytes else {
                return Ok(CanonicalVectorDirectoryBackfillOutcome::Invalid {
                    reason: "canonical vector backfill input bytes overflowed u64".to_string(),
                });
            };
            let Some(next_input_bytes) = input_bytes.checked_add(row_input_bytes) else {
                return Ok(CanonicalVectorDirectoryBackfillOutcome::Invalid {
                    reason: "canonical vector backfill cumulative bytes overflowed u64".to_string(),
                });
            };
            let marker_output_bytes = if marker_value.is_none() {
                marker_key
                    .len()
                    .checked_add(encode_simhash_directory_marker_v1().len())
                    .and_then(|bytes| u64::try_from(bytes).ok())
            } else {
                Some(0)
            };
            let Some(marker_output_bytes) = marker_output_bytes else {
                return Ok(CanonicalVectorDirectoryBackfillOutcome::Invalid {
                    reason: "canonical vector marker bytes overflowed u64".to_string(),
                });
            };
            let next_operations =
                predicted_operations.saturating_add(u64::from(marker_value.is_none()));
            let next_output_bytes = predicted_bytes.saturating_add(marker_output_bytes);
            if next_input_bytes > max_input_bytes
                || next_operations > max_output_operations.get()
                || next_output_bytes > max_output_bytes.get()
            {
                if canonical_vectors == 0 {
                    return Ok(CanonicalVectorDirectoryBackfillOutcome::Oversized {
                        observed: row_input_bytes.max(marker_output_bytes),
                        limit: max_input_bytes.min(max_output_bytes.get()),
                    });
                }
                exhausted = false;
                break;
            }
            if marker_value.is_none() {
                directory_entries.push(CanonicalVectorRowKey {
                    scope: self.keyspace.scope(),
                    index_id: item_key.index_id(),
                    order_code: item_key.order_code(),
                    node_id: item_key.node_id(),
                    physical_key: row.key.clone(),
                });
            } else {
                existing_markers = existing_markers.saturating_add(1);
            }
            canonical_vectors += 1;
            input_bytes = next_input_bytes;
            predicted_operations = next_operations;
            predicted_bytes = next_output_bytes;
            last_key = Some(row.key);
        }
        if canonical_vectors == max_entities {
            exhausted = false;
        }
        Ok(CanonicalVectorDirectoryBackfillOutcome::Valid {
            last_key,
            canonical_vectors: canonical_vectors as u64,
            existing_markers,
            input_bytes,
            directory_entries,
            predicted_directory_writes: recording::WriteMeasurement::from_exact_parts(
                predicted_operations,
                predicted_bytes,
            ),
            exhausted,
        })
    }
}

#[cfg(test)]
#[path = "migration_tests.rs"]
mod tests;
