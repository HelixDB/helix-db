//! Opened substring splits for candidate generation.
//!
//! A split is opened through the FTS cache when the database has one, else
//! straight from the object store, and its schema must be exactly its gram
//! scheme's (see [`super::split::SubstringSplitFields::of`]). Split byte
//! ranges are read lazily: [`OpenedSubstringSplit::warm`] loads what a
//! search of some grams reads, after which the split's synchronous Tantivy
//! reads of those grams are served from memory.
//!
//! ```text
//! open(split, scheme) -> OpenedSubstringSplit
//!   .warm(grams)      -> term entries + postings of each gram, entity_id column
//!   .searcher()       -> TermQuery / BooleanQuery over gram_exact / gram_folded
//!   .fields()         -> entity_id, logical_version, gram_exact, gram_folded
//! ```

// The substring access node, built on another track, is the only caller.
#![cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the substring access node opens splits through this module"
    )
)]

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use helix_grep::gram;
use slatedb::object_store::ObjectStore;
use tantivy::{IndexReader, Searcher, Term};

use super::split::SubstringSplitFields;
use crate::error::HelixDbError;
use crate::search::text::{
    FastFieldWarmupInfo, FtsCache, OpenedTextSplit, TextSplitRef, WarmupInfo,
};

/// One open substring split.
pub(crate) struct OpenedSubstringSplit {
    reader: SplitReader,
    fields: SubstringSplitFields,
}

/// Where an open split's reader lives.
enum SplitReader {
    /// Shared with every search through the FTS cache.
    Cached(Arc<OpenedTextSplit>),
    /// Opened for this search alone.
    Direct(IndexReader),
}

impl OpenedSubstringSplit {
    /// Opens `split` of a generation whose gram scheme is `scheme`.
    ///
    /// A split whose schema is not exactly the scheme's, a BM25 split among
    /// them, is corruption; so is a missing blob or a bundle that disagrees
    /// with `split`.
    pub(crate) async fn open(
        cache: Option<&Arc<FtsCache>>,
        store: &Arc<dyn ObjectStore>,
        db_path: &str,
        split: &TextSplitRef,
        scheme: gram::Scheme,
    ) -> Result<Self, HelixDbError> {
        match cache {
            Some(cache) => {
                let opened = cache.get_or_open_substring_split(split, scheme).await?;
                let (_, fields) = opened.substring_reader()?;
                Ok(Self {
                    reader: SplitReader::Cached(opened),
                    fields,
                })
            }
            None => {
                let index =
                    crate::search::text::open_remote_split_index(store, db_path, split).await?;
                let fields = SubstringSplitFields::of(&index.schema(), scheme)?;
                Ok(Self {
                    reader: SplitReader::Direct(crate::search::text::build_reader(&index)?),
                    fields,
                })
            }
        }
    }

    fn index_reader(&self) -> &IndexReader {
        match &self.reader {
            SplitReader::Cached(opened) => opened
                .substring_reader()
                .map(|(reader, _)| reader)
                .expect("a cached substring split was checked when it opened"),
            SplitReader::Direct(reader) => reader,
        }
    }

    /// The split's searcher. A split is one segment, so it has one segment
    /// reader.
    pub(crate) fn searcher(&self) -> Searcher {
        self.index_reader().searcher()
    }

    /// The split's fields.
    pub(crate) const fn fields(&self) -> SubstringSplitFields {
        self.fields
    }

    /// Loads what a search of `grams` reads: each gram's term entry and
    /// postings in its field, and the `entity_id` column a collector reads.
    /// A gram the split does not hold costs its term-dictionary lookup.
    pub(crate) async fn warm(&self, grams: &BTreeSet<gram::Gram>) -> Result<(), HelixDbError> {
        let mut terms = HashMap::<_, HashMap<Term, bool>>::new();
        for gram in grams {
            let field = match gram.field() {
                gram::GramField::Exact => self.fields.gram_exact,
                gram::GramField::Folded => self.fields.gram_folded,
            };
            terms
                .entry(field)
                .or_default()
                .insert(Term::from_field_u64(field, gram.code()), false);
        }
        let mut warmup = WarmupInfo {
            terms_grouped_by_field: terms,
            ..WarmupInfo::default()
        };
        warmup.fast_fields.insert(FastFieldWarmupInfo::new(
            super::split::ENTITY_ID_FIELD,
            false,
        ));
        crate::search::text::execute_warmup(self.index_reader(), warmup).await
    }
}

#[cfg(test)]
mod tests {
    use slatedb::object_store::memory::InMemory;
    use tantivy::collector::DocSetCollector;
    use tantivy::query::TermQuery;
    use tantivy::schema::IndexRecordOption;

    use super::*;
    use crate::search::substring::split::{build_split, SubstringSplitDocument};

    async fn uploaded(store: &Arc<dyn ObjectStore>, texts: &[&str]) -> TextSplitRef {
        let built = build_split(
            gram::Scheme::V1,
            texts
                .iter()
                .zip(1_u64..)
                .map(|(text, entity_id)| SubstringSplitDocument {
                    entity_id,
                    logical_version: 1,
                    grams: gram::index_grams(text),
                }),
        )
        .unwrap()
        .unwrap();
        let blob = crate::search::text::upload_blob(store, "db", &built.bytes)
            .await
            .unwrap();
        TextSplitRef {
            blob,
            footer_offset: built.footer_offset,
            footer_len: built.footer_len,
            hotcache_len: built.hotcache_len,
            total_size_bytes: built.total_size_bytes,
        }
    }

    fn holders(split: &OpenedSubstringSplit, gram: gram::Gram) -> Vec<u64> {
        let field = match gram.field() {
            gram::GramField::Exact => split.fields().gram_exact,
            gram::GramField::Folded => split.fields().gram_folded,
        };
        let searcher = split.searcher();
        let mut entities = searcher
            .search(
                &TermQuery::new(
                    Term::from_field_u64(field, gram.code()),
                    IndexRecordOption::Basic,
                ),
                &DocSetCollector,
            )
            .unwrap()
            .into_iter()
            .map(|address| {
                searcher
                    .segment_reader(address.segment_ord)
                    .fast_fields()
                    .u64(super::super::split::ENTITY_ID_FIELD)
                    .unwrap()
                    .first(address.doc_id)
                    .unwrap()
            })
            .collect::<Vec<_>>();
        entities.sort_unstable();
        entities
    }

    /// A split opens with and without the FTS cache, serves the grams it
    /// warmed, and refuses a BM25 split as corruption.
    #[tokio::test]
    async fn substring_splits_open_warm_and_serve_their_grams() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let split = uploaded(&store, &["trial NCT01234567", "Hazard Ratio", "nct lower"]).await;
        let cache = Arc::new(
            FtsCache::new(
                "db",
                Arc::clone(&store),
                crate::search::text::FtsCacheConfig::Memory(
                    crate::config::FtsMemoryCacheConfig::default(),
                ),
            )
            .unwrap(),
        );
        let wanted = [
            gram::Gram::exact(['N', 'C', 'T']),
            gram::Gram::folded(['n', 'c', 't']),
            gram::Gram::exact(['z', 'z', 'z']),
        ]
        .into_iter()
        .collect::<BTreeSet<_>>();
        for cache in [Some(&cache), None] {
            let opened = OpenedSubstringSplit::open(cache, &store, "db", &split, gram::Scheme::V1)
                .await
                .unwrap();
            opened.warm(&wanted).await.unwrap();
            assert_eq!(holders(&opened, gram::Gram::exact(['N', 'C', 'T'])), [1]);
            assert_eq!(
                holders(&opened, gram::Gram::folded(['n', 'c', 't'])),
                [1, 3]
            );
            assert!(holders(&opened, gram::Gram::exact(['z', 'z', 'z'])).is_empty());
            assert_eq!(opened.searcher().segment_readers().len(), 1);
        }

        // A BM25 split is never a substring split.
        let definition = crate::config::TextIndexDefinition::new_node("Doc", "body").unwrap();
        let ranked = crate::search::text::build_documents_as_split(
            &definition,
            &[crate::search::text::TextDocumentInput::new(
                1,
                "ranked text",
            )],
        )
        .unwrap()
        .unwrap();
        let (payload, ranked, _) = ranked.into_parts();
        crate::search::text::upload_blob(&store, "db", &payload)
            .await
            .unwrap();
        for cache in [Some(&cache), None] {
            assert!(matches!(
                OpenedSubstringSplit::open(cache, &store, "db", &ranked, gram::Scheme::V1).await,
                Err(HelixDbError::IndexCatalogCorruption(_))
            ));
        }
        // Once open as a substring split, a blob never serves BM25.
        assert!(matches!(
            cache.get_or_open_split(&split).await,
            Err(HelixDbError::IndexCatalogCorruption(_))
        ));
    }
}
