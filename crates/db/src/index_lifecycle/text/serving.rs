//! Lease-adjacent serving reads for Active V2 text generations.
//!
//! The interpreter owns the request lease and calls these boundaries only
//! inside an admitted physical batch. This module point-loads the exact
//! partition root, loads bounded manifest pages, and resolves candidate live
//! state from generation-qualified kind-`0x0C` rows. Every
//! decoded value is cross-checked against its typed key before it can reach
//! Tantivy or object storage.

use std::collections::BTreeMap;

use futures::{StreamExt, TryStreamExt};
use slatedb::DbReadOps;

use crate::encoding::v2::keys as index_keys;
use crate::encoding::v2::keys::scope::DataScope;
use crate::encoding::v2::keys::ManagedIndexKey;
use crate::encoding::v2::values as index_values;
use crate::error::{HelixDbError, Result};
use crate::index_lifecycle::work;
use crate::index_lifecycle::{
    ActiveIndexHandle, IndexElementKind, IndexEntityId, IndexGenerationId, IndexId,
    TextLogicalVersion, TextManifestRevision, ValidatedSubstringIndexDefinition,
    ValidatedTextIndexDefinition,
};

/// Family-refined Active authority retained after lease acquisition.
///
/// Private fields make a secondary/vector generation or mismatched definition
/// impossible to pass into text manifest serving.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ActiveTextServingAuthority {
    scope: DataScope,
    index_id: IndexId,
    generation: IndexGenerationId,
    definition: Box<ValidatedTextIndexDefinition>,
}

impl ActiveTextServingAuthority {
    /// Refines the family-wide Active handle into exact text authority.
    pub(crate) fn try_from_active(handle: &ActiveIndexHandle) -> Result<Self> {
        let ActiveIndexHandle::Text {
            scope,
            index_id,
            generation,
            definition,
            ..
        } = handle
        else {
            return Err(corruption(
                "text serving authority received another Active family",
            ));
        };
        Ok(Self {
            scope: *scope,
            index_id: *index_id,
            generation: *generation,
            definition: definition.clone(),
        })
    }

    /// Returns the data scope containing this generation.
    pub(crate) const fn scope(&self) -> DataScope {
        self.scope
    }

    /// Returns the stable logical index owner.
    pub(crate) const fn index_id(&self) -> IndexId {
        self.index_id
    }

    /// Returns the exact physical generation owner.
    pub(crate) const fn generation(&self) -> IndexGenerationId {
        self.generation
    }

    /// Borrows the canonical settings used by page-backed Tantivy reads.
    pub(crate) const fn definition(&self) -> &ValidatedTextIndexDefinition {
        &self.definition
    }
}

/// Family-refined Active authority of a substring generation.
///
/// Private fields make a ranked, secondary or vector generation impossible
/// to pass into substring manifest serving.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ActiveSubstringServingAuthority {
    scope: DataScope,
    index_id: IndexId,
    generation: IndexGenerationId,
    definition: Box<ValidatedSubstringIndexDefinition>,
}

impl ActiveSubstringServingAuthority {
    /// Refines the family-wide Active handle into exact substring authority.
    pub(crate) fn try_from_active(handle: &ActiveIndexHandle) -> Result<Self> {
        let ActiveIndexHandle::Substring {
            scope,
            index_id,
            generation,
            definition,
            ..
        } = handle
        else {
            return Err(corruption(
                "substring serving authority received another Active family",
            ));
        };
        Ok(Self {
            scope: *scope,
            index_id: *index_id,
            generation: *generation,
            definition: definition.clone(),
        })
    }

    /// Returns the data scope containing this generation.
    pub(crate) const fn scope(&self) -> DataScope {
        self.scope
    }

    /// Returns the stable logical index owner.
    pub(crate) const fn index_id(&self) -> IndexId {
        self.index_id
    }

    /// Returns the exact physical generation owner.
    pub(crate) const fn generation(&self) -> IndexGenerationId {
        self.generation
    }

    /// Borrows the canonical definition whose source and scheme a plan must
    /// equal before it reads this generation.
    pub(crate) const fn definition(&self) -> &ValidatedSubstringIndexDefinition {
        &self.definition
    }
}

/// Validated root authority for one Active text partition.
///
/// This value contains no lease itself. Callers must retain the lease paired
/// with the Active handle from which the root was loaded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ValidatedActiveTextManifestRoot {
    scope: DataScope,
    key: index_keys::TextManifestRootKey,
    partition: work::TextPartition,
    revision: TextManifestRevision,
    page_count: u32,
    split_count: u64,
    element_kind: IndexElementKind,
}

impl ValidatedActiveTextManifestRoot {
    /// Returns the stable logical index owner.
    pub(crate) const fn index_id(&self) -> IndexId {
        self.key.index_id
    }

    /// Returns the exact physical generation owner.
    pub(crate) const fn generation(&self) -> IndexGenerationId {
        self.key.generation
    }

    /// Returns the canonical partition represented by the root fingerprint.
    pub(crate) const fn partition(&self) -> &work::TextPartition {
        &self.partition
    }

    /// Returns the number of contiguous non-empty pages starting at zero.
    pub(crate) const fn page_count(&self) -> u32 {
        self.page_count
    }

    /// Returns the exact split total declared across every page.
    pub(crate) const fn split_count(&self) -> u64 {
        self.split_count
    }
}

/// Minimal checked live-state projection consumed by text candidate filtering.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ActiveTextEntityState {
    logical_version: TextLogicalVersion,
    live: bool,
}

impl ActiveTextEntityState {
    /// Returns the document version that may remain visible in a split.
    pub(crate) const fn logical_version(self) -> u64 {
        self.logical_version.get()
    }

    /// Returns whether the exact version remains live.
    pub(crate) const fn is_live(self) -> bool {
        self.live
    }
}

#[cfg(test)]
tokio::task_local! {
    static MANIFEST_ROOT_LOADS: std::sync::Arc<std::sync::atomic::AtomicUsize>;
}

/// Runs `future`, counting the manifest roots it loads.
///
/// Every physical text search loads its partition root first, so a count of
/// zero shows that `future` ran none.
#[cfg(test)]
pub(crate) async fn observe_manifest_root_loads<F: std::future::Future>(
    future: F,
) -> (F::Output, usize) {
    let loads = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let output = MANIFEST_ROOT_LOADS
        .scope(std::sync::Arc::clone(&loads), future)
        .await;
    (output, loads.load(std::sync::atomic::Ordering::Relaxed))
}

/// Loads the exact partition root authorized by an Active text handle.
///
/// A missing tenant partition is an empty result. An unpartitioned Active
/// generation must retain its canonical root even when it contains no splits,
/// so absence in that shape is corruption.
pub(crate) async fn load_active_manifest_root(
    reader: &(impl DbReadOps + Sync),
    authority: &ActiveTextServingAuthority,
    partition: &work::TextPartition,
) -> Result<Option<ValidatedActiveTextManifestRoot>> {
    #[cfg(test)]
    let _ = MANIFEST_ROOT_LOADS.try_with(|loads| {
        loads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    });
    let definition = authority.definition();
    let partition_mode_matches = matches!(
        (definition.tenant_property(), partition),
        (None, work::TextPartition::Unpartitioned) | (Some(_), work::TextPartition::TenantValue(_))
    );
    if !partition_mode_matches {
        return Err(corruption(
            "text manifest partition shape disagrees with its Active definition",
        ));
    }

    let typed_key = index_keys::TextManifestRootKey {
        index_id: authority.index_id(),
        generation: authority.generation(),
        partition: partition.fingerprint(),
    };
    let key = scoped_key(
        authority.scope(),
        index_keys::ScopedKey::TextManifestRoot(typed_key),
    );
    let Some(value) = reader.get(key).await? else {
        return match partition {
            work::TextPartition::TenantValue(_) => Ok(None),
            work::TextPartition::Unpartitioned => Err(corruption(
                "Active unpartitioned text generation has no manifest root",
            )),
        };
    };
    let root = crate::index_lifecycle::expect_typed_value(
        index_values::decode_manifest_root(&value),
        "text manifest root key contains another typed value kind",
    )?;
    if root.index_id() != authority.index_id()
        || root.generation() != authority.generation()
        || root.partition() != partition
        || typed_key.partition != root.partition().fingerprint()
    {
        return Err(corruption(
            "text manifest root key/value ownership mismatch",
        ));
    }
    let revision_is_valid = if root.page_count() == 0 {
        root.split_count() == 0
    } else {
        root.revision().get() >= u64::from(root.page_count()).saturating_add(1)
            && root.split_count() != 0
    };
    if !revision_is_valid {
        return Err(corruption(
            "Active text manifest root has invalid page, split, or revision state",
        ));
    }
    let corpus_key = super::statistics::corpus_key(
        authority.scope(),
        authority.index_id(),
        authority.generation(),
        partition,
    );
    let corpus_value = reader.get(corpus_key).await?;
    super::statistics::validate_manifest_corpus(
        corpus_value.as_deref(),
        authority.index_id(),
        authority.generation(),
        partition,
        root.split_count(),
    )?;

    Ok(Some(ValidatedActiveTextManifestRoot {
        scope: authority.scope(),
        key: typed_key,
        partition: partition.clone(),
        revision: root.revision(),
        page_count: root.page_count(),
        split_count: root.split_count(),
        element_kind: definition.element_kind(),
    }))
}

/// Loads the one unpartitioned root of an Active substring generation.
///
/// The root must exist, even with no splits, and the generation must hold no
/// corpus statistics row: a statistics row under a substring generation is
/// corruption (stored format S6), never a reason to serve an empty result.
/// Pages then load through [`load_active_manifest_page`].
pub(crate) async fn load_active_substring_manifest_root(
    reader: &(impl DbReadOps + Sync),
    authority: &ActiveSubstringServingAuthority,
) -> Result<ValidatedActiveTextManifestRoot> {
    let partition = work::TextPartition::Unpartitioned;
    let typed_key = index_keys::TextManifestRootKey {
        index_id: authority.index_id(),
        generation: authority.generation(),
        partition: partition.fingerprint(),
    };
    let key = scoped_key(
        authority.scope(),
        index_keys::ScopedKey::TextManifestRoot(typed_key),
    );
    let corpus_key = super::statistics::corpus_key(
        authority.scope(),
        authority.index_id(),
        authority.generation(),
        &partition,
    );
    let (value, corpus) = futures::try_join!(reader.get(key), reader.get(corpus_key))?;
    let Some(value) = value else {
        return Err(corruption(
            "Active substring generation has no manifest root",
        ));
    };
    if corpus.is_some() {
        return Err(corruption(
            "Active substring generation holds a corpus statistics row",
        ));
    }
    let root = crate::index_lifecycle::expect_typed_value(
        index_values::decode_manifest_root(&value),
        "text manifest root key contains another typed value kind",
    )?;
    let revision_is_valid = if root.page_count() == 0 {
        root.split_count() == 0
    } else {
        root.revision().get() >= u64::from(root.page_count()).saturating_add(1)
            && root.split_count() != 0
    };
    if root.index_id() != authority.index_id()
        || root.generation() != authority.generation()
        || root.partition() != &partition
        || !revision_is_valid
    {
        return Err(corruption(
            "Active substring manifest root has invalid ownership, page, split, or revision state",
        ));
    }
    Ok(ValidatedActiveTextManifestRoot {
        scope: authority.scope(),
        key: typed_key,
        partition,
        revision: root.revision(),
        page_count: root.page_count(),
        split_count: root.split_count(),
        element_kind: authority.definition().element_kind(),
    })
}

/// Enumerates and validates every current partition root for one exact Active
/// text generation. This is the startup-warming counterpart to point loading;
/// serving still resolves its request partition directly.
pub(crate) async fn load_active_manifest_roots(
    reader: &(impl DbReadOps + Sync),
    authority: &ActiveTextServingAuthority,
) -> Result<Vec<ValidatedActiveTextManifestRoot>> {
    let logical_prefix = index_keys::ScopedKey::generation_prefix(
        index_keys::RecordKind::TextManifestRoot,
        authority.index_id(),
        authority.generation(),
    );
    let prefix = ManagedIndexKey::data_prefix(authority.scope(), logical_prefix);
    let mut rows = reader.scan_prefix(&prefix, ..).await?;
    let mut roots = Vec::new();
    while let Some(row) = rows.next().await? {
        let ManagedIndexKey::Data {
            kind: index_keys::ScopedKey::TextManifestRoot(key),
            ..
        } = ManagedIndexKey::parse_from_slice(authority.scope(), &row.key)?
        else {
            return Err(corruption(
                "text manifest-root prefix yielded another typed key",
            ));
        };
        let root = crate::index_lifecycle::expect_typed_value(
            index_values::decode_manifest_root(&row.value),
            "text manifest root key contains another typed value kind",
        )?;
        if key.index_id != authority.index_id()
            || key.generation != authority.generation()
            || root.index_id() != authority.index_id()
            || root.generation() != authority.generation()
            || key.partition != root.partition().fingerprint()
        {
            return Err(corruption(
                "text manifest-root key/value ownership mismatch",
            ));
        }
        let partition_mode_matches = matches!(
            (authority.definition().tenant_property(), root.partition()),
            (None, work::TextPartition::Unpartitioned)
                | (Some(_), work::TextPartition::TenantValue(_))
        );
        if !partition_mode_matches {
            return Err(corruption(
                "text manifest-root partition disagrees with its Active definition",
            ));
        }
        let revision_is_valid = if root.page_count() == 0 {
            root.split_count() == 0
        } else {
            root.revision().get() >= u64::from(root.page_count()).saturating_add(1)
                && root.split_count() != 0
        };
        if !revision_is_valid {
            return Err(corruption(
                "Active text manifest root has invalid page, split, or revision state",
            ));
        }
        let corpus_key = super::statistics::corpus_key(
            authority.scope(),
            authority.index_id(),
            authority.generation(),
            root.partition(),
        );
        let corpus_value = reader.get(corpus_key).await?;
        super::statistics::validate_manifest_corpus(
            corpus_value.as_deref(),
            authority.index_id(),
            authority.generation(),
            root.partition(),
            root.split_count(),
        )?;
        roots.push(ValidatedActiveTextManifestRoot {
            scope: authority.scope(),
            key,
            partition: root.partition().clone(),
            revision: root.revision(),
            page_count: root.page_count(),
            split_count: root.split_count(),
            element_kind: authority.definition().element_kind(),
        });
    }
    if roots.is_empty() && authority.definition().tenant_property().is_none() {
        return Err(corruption(
            "Active unpartitioned text generation has no manifest root",
        ));
    }
    Ok(roots)
}

/// Loads and validates one contiguous non-empty page under a checked root.
pub(crate) async fn load_active_manifest_page(
    reader: &(impl DbReadOps + Sync),
    root: &ValidatedActiveTextManifestRoot,
    page: u32,
) -> Result<Vec<work::SplitRef>> {
    if page >= root.page_count {
        return Err(corruption(
            "text serving requested a page outside the manifest root",
        ));
    }
    let typed_key = index_keys::TextManifestPageKey {
        root: root.key,
        page,
    };
    let key = scoped_key(
        root.scope,
        index_keys::ScopedKey::TextManifestPage(typed_key),
    );
    let Some(value) = reader.get(key).await? else {
        return Err(corruption(
            "Active text manifest root references a missing page",
        ));
    };
    let value = crate::index_lifecycle::expect_typed_value(
        index_values::decode_manifest_page(&value),
        "text manifest page key contains another typed value kind",
    )?;
    if value.index_id() != root.index_id()
        || value.generation() != root.generation()
        || value.partition() != root.partition()
        || value.page() != page
        || typed_key.root.partition != value.partition().fingerprint()
    {
        return Err(corruption(
            "text manifest page key/value ownership mismatch",
        ));
    }
    Ok(value.entries().to_vec())
}

/// Point-loads the exact V2 state used to accept or reject one split
/// candidate and, when it is live, validates its statistics marker as a
/// served hit's is.
///
/// Missing state is corruption for a V2 candidate: unlike configured-static
/// manifests, every document admitted to a V2 split has a canonical
/// generation-qualified state row.
#[cfg(test)]
pub(crate) async fn load_active_entity_state(
    reader: &(impl DbReadOps + Send + Sync),
    root: &ValidatedActiveTextManifestRoot,
    entity_id: u64,
) -> Result<ActiveTextEntityState> {
    let state = load_active_entity_states(reader, root, &[entity_id])
        .await?
        .remove(&entity_id)
        .expect("a validated requested entity has one returned state");
    if state.live {
        validate_live_entity_contributions(reader, root, &[entity_id]).await?;
    }
    Ok(state)
}

/// Batch-loads up to 512 exact V2 states with one `multi_get`.
///
/// Statistics markers are not read here: a search resolves many candidates
/// it never serves, so it validates only the markers of the live hits it
/// serves with [`validate_live_entity_contributions`].
pub(crate) async fn load_active_entity_states(
    reader: &(impl DbReadOps + Send + Sync),
    root: &ValidatedActiveTextManifestRoot,
    entity_ids: &[u64],
) -> Result<BTreeMap<u64, ActiveTextEntityState>> {
    const MAX_STATE_BATCH: usize = 512;
    if entity_ids.len() > MAX_STATE_BATCH {
        return Err(HelixDbError::InvariantViolation(format!(
            "text entity-state batch has {} entries; maximum is {MAX_STATE_BATCH}",
            entity_ids.len()
        )));
    }
    let entities = entity_ids
        .iter()
        .copied()
        .map(|entity_id| index_keys::IndexEntity {
            kind: root.element_kind,
            id: IndexEntityId::new(entity_id),
        })
        .collect::<Vec<_>>();
    let keys = entities
        .iter()
        .copied()
        .map(|entity| {
            scoped_key(
                root.scope,
                index_keys::ScopedKey::TextEntityState(index_keys::TextEntityStateKey {
                    root: root.key,
                    entity,
                }),
            )
        })
        .collect::<Vec<_>>();
    let values = reader.multi_get(&keys).await?;
    let mut states = BTreeMap::new();
    for ((entity, key), value) in entities.into_iter().zip(keys).zip(values) {
        let Some(value) = value else {
            return Err(corruption(
                "Active V2 text split candidate has no entity state",
            ));
        };
        let state = crate::index_lifecycle::expect_typed_value(
            index_values::decode_text_entity_state(&value),
            "text entity-state key contains another typed value kind",
        )?;
        let typed_key = index_keys::TextEntityStateKey {
            root: root.key,
            entity,
        };
        if key
            != scoped_key(
                root.scope,
                index_keys::ScopedKey::TextEntityState(typed_key),
            )
            || state.index_id != root.index_id()
            || state.generation != root.generation()
            || state.partition != root.partition
            || state.entity_kind != entity.kind
            || state.entity_id != entity.id
            || typed_key.root.partition != state.partition.fingerprint()
            || state.logical_version.get() > root.revision.get()
        {
            return Err(corruption(
                "text entity-state key/value ownership or revision mismatch",
            ));
        }
        states.insert(
            entity.id.get(),
            ActiveTextEntityState {
                logical_version: state.logical_version,
                live: state.live,
            },
        );
    }
    Ok(states)
}

/// Checks that every entity in `entity_ids`, each live under `root`, has a
/// statistics marker present in the root's partition.
///
/// A missing marker, or one that is absent or names another partition, is
/// corruption: the entity's document would not be counted in the BM25
/// statistics that scored it. Markers are point-read eight at a time.
pub(crate) async fn validate_live_entity_contributions(
    reader: &(impl DbReadOps + Send + Sync),
    root: &ValidatedActiveTextManifestRoot,
    entity_ids: &[u64],
) -> Result<()> {
    const CONTRIBUTION_READ_CONCURRENCY: usize = 8;
    let entities = entity_ids
        .iter()
        .map(|entity_id| index_keys::IndexEntity {
            kind: root.element_kind,
            id: IndexEntityId::new(*entity_id),
        })
        .collect::<Vec<_>>();
    futures::stream::iter(entities)
        .map(|entity| async move {
            let Some(contribution) = super::statistics::load_entity_contribution(
                reader,
                root.scope,
                root.index_id(),
                root.generation(),
                entity,
            )
            .await?
            else {
                return Err(corruption(
                    "live Active text entity has no statistics marker",
                ));
            };
            if !matches!(
                contribution,
                work::TextStatisticsContribution::Present { partition, .. }
                    if partition == root.partition
            ) {
                return Err(corruption(
                    "live Active text entity disagrees with its statistics marker",
                ));
            }
            Ok(())
        })
        .buffer_unordered(CONTRIBUTION_READ_CONCURRENCY)
        .try_collect::<Vec<_>>()
        .await?;
    Ok(())
}

/// Encodes one typed V2 data key in its exact scope.
fn scoped_key(scope: DataScope, key: index_keys::ScopedKey) -> bytes::Bytes {
    ManagedIndexKey::Data { scope, kind: key }.to_bytes()
}

/// Classifies malformed or cross-owned persisted text rows consistently.
fn corruption(message: impl Into<String>) -> HelixDbError {
    HelixDbError::IndexCatalogCorruption(message.into())
}

#[cfg(test)]
#[path = "../../../tests/unit/index_lifecycle_text_serving.rs"]
mod contract_tests;

#[cfg(test)]
mod tests;
