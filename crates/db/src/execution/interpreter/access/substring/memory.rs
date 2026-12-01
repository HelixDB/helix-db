//! An in-memory [`SubstringCandidateSource`] for tests: Active generations
//! whose splits are built by the stored-format builder
//! ([`crate::search::substring::split::build_split`]) and opened from their
//! bundle bytes, as the lifecycle would open them from blob storage.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use helix_grep::gram;
use helix_planner::catalog;
use roaring::RoaringTreemap;

use super::{SubstringCandidateSource, SubstringGeneration, SubstringRequest, SubstringSplit};
use crate::error::Result;
use crate::search::substring::split::{build_split, SubstringSplitDocument};

/// Active generations by substring index key.
#[derive(Default)]
pub(crate) struct MemorySubstringSource {
    active:
        parking_lot::Mutex<BTreeMap<String, (catalog::SubstringIndexMeta, Arc<MemoryGeneration>)>>,
}

impl MemorySubstringSource {
    /// Serve `generation` as the Active generation of `key`, with exactly the
    /// definition `index`.
    pub(crate) fn activate(
        &self,
        key: &catalog::SubstringIndexKey,
        index: catalog::SubstringIndexMeta,
        generation: Arc<MemoryGeneration>,
    ) {
        self.active
            .lock()
            .insert(key.to_string(), (index, generation));
    }

    /// Leave `key` without an Active generation.
    pub(crate) fn deactivate(&self, key: &catalog::SubstringIndexKey) {
        self.active.lock().remove(&key.to_string());
    }
}

#[async_trait::async_trait]
impl SubstringCandidateSource for MemorySubstringSource {
    async fn generation(
        &self,
        _request: SubstringRequest<'_, '_>,
        key: &catalog::SubstringIndexKey,
        index: &catalog::SubstringIndexMeta,
    ) -> Result<Option<Arc<dyn SubstringGeneration>>> {
        Ok(self
            .active
            .lock()
            .get(&key.to_string())
            .filter(|(active, _)| active == index)
            .map(|(_, generation)| Arc::clone(generation) as Arc<dyn SubstringGeneration>))
    }
}

/// One generation: published splits and queued entities.
pub(crate) struct MemoryGeneration {
    splits: Vec<Arc<dyn SubstringSplit>>,
    pending: Arc<RoaringTreemap>,
    /// How often a request opened the splits.
    pub(crate) opens: AtomicUsize,
}

impl MemoryGeneration {
    /// One split per batch of `(entity, logical version, text)` documents,
    /// built with `scheme`, and the queued `pending` entities.
    pub(crate) fn build(
        scheme: gram::Scheme,
        splits: Vec<Vec<(u64, u64, String)>>,
        pending: impl IntoIterator<Item = u64>,
    ) -> Arc<Self> {
        Self::with_splits(
            splits
                .into_iter()
                .filter_map(|documents| {
                    let built = build_split(
                        scheme,
                        documents
                            .into_iter()
                            .map(
                                |(entity_id, logical_version, text)| SubstringSplitDocument {
                                    entity_id,
                                    logical_version,
                                    grams: gram::index_grams(&text),
                                },
                            ),
                    )
                    .expect("substring split builds")?;
                    Some(Arc::new(MemorySplit::open(built.bytes)) as Arc<dyn SubstringSplit>)
                })
                .collect(),
            pending,
        )
    }

    /// A generation over already opened splits.
    pub(crate) fn with_splits(
        splits: Vec<Arc<dyn SubstringSplit>>,
        pending: impl IntoIterator<Item = u64>,
    ) -> Arc<Self> {
        Arc::new(Self {
            splits,
            pending: Arc::new(pending.into_iter().collect()),
            opens: AtomicUsize::new(0),
        })
    }
}

#[async_trait::async_trait]
impl SubstringGeneration for MemoryGeneration {
    fn split_count(&self) -> usize {
        self.splits.len()
    }

    async fn pending(&self, _request: SubstringRequest<'_, '_>) -> Result<Arc<RoaringTreemap>> {
        Ok(Arc::clone(&self.pending))
    }

    async fn open_splits(
        &self,
        _request: SubstringRequest<'_, '_>,
    ) -> Result<Vec<Arc<dyn SubstringSplit>>> {
        self.opens.fetch_add(1, Ordering::Relaxed);
        Ok(self.splits.clone())
    }
}

/// A split opened from its bundle bytes.
pub(crate) struct MemorySplit {
    searcher: tantivy::Searcher,
}

impl MemorySplit {
    /// Open a split bundle.
    pub(crate) fn open(bytes: Vec<u8>) -> Self {
        let index = tantivy::Index::open(
            crate::search::text::open_split_directory_from_bytes(bytes)
                .expect("split bundle opens"),
        )
        .expect("split index opens");
        Self::from_index(&index)
    }

    /// A split over any index, a foreign schema included.
    pub(crate) fn from_index(index: &tantivy::Index) -> Self {
        Self {
            searcher: index
                .reader_builder()
                .reload_policy(tantivy::ReloadPolicy::Manual)
                .try_into()
                .expect("split reader opens")
                .searcher(),
        }
    }
}

#[async_trait::async_trait]
impl SubstringSplit for MemorySplit {
    fn searcher(&self) -> tantivy::Searcher {
        self.searcher.clone()
    }

    async fn warm(&self, _grams: &BTreeSet<gram::Gram>) -> Result<()> {
        Ok(())
    }

    async fn served(&self) {}
}
