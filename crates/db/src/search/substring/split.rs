//! The substring split format (stored format S8).
//!
//! A substring split is the text split bundle (Tantivy files, footer, hotcache
//! and the `HLXSPT01` trailer, stored at `{db}/fts/blobs/{sha256}`) over
//! exactly one Tantivy segment with this schema, frozen per gram scheme:
//!
//! | field             | type | options               |
//! |-------------------|------|-----------------------|
//! | `entity_id`       | u64  | indexed, fast         |
//! | `logical_version` | u64  | indexed, fast         |
//! | `gram_exact`      | u64  | indexed (doc ids only) |
//! | `gram_folded`     | u64  | indexed (doc ids only) |
//!
//! There is no stored field, no field norm and no text field. A document's
//! terms are its distinct gram codes ([`gram::index_grams`]); the packing and
//! the fold are frozen by [`gram::Scheme::V1`] (byte `0x01`).
//!
//! Contract:
//!
//! - [`build_segment`] writes one segment however many documents it is
//!   given; so does [`SubstringSegment::merge`], however many segments it
//!   merges. [`SubstringSegment::bundle`] makes it a split.
//! - [`SubstringSplitFields::of`] accepts only the exact schema of the
//!   generation's scheme. Any other schema, a BM25 text split's included, is
//!   corruption, never an empty result.
//!
//! ```text
//! entity 10: "trial NCT01234567"  -> gram_exact  {"tri", "ria", ..., "NCT", ...}
//!                                  -> gram_folded {"TRI", ..., "NCT", "CT0", "T00", ...}
//! ```

use helix_grep::gram;
use tantivy::directory::RamDirectory;
use tantivy::schema::{Field, NumericOptions, Schema};
use tantivy::{Index, IndexSettings, SingleSegmentIndexWriter, TantivyDocument};

use crate::error::HelixDbError;
use crate::search::text::{build_split_bundle_from_directory, BuiltTextSplit};

/// The fast field every substring collector reads.
pub(crate) const ENTITY_ID_FIELD: &str = "entity_id";
const LOGICAL_VERSION_FIELD: &str = "logical_version";
const GRAM_EXACT_FIELD: &str = "gram_exact";
const GRAM_FOLDED_FIELD: &str = "gram_folded";
const META_JSON_FILE: &str = "meta.json";
const MANAGED_JSON_FILE: &str = ".managed.json";
/// Sizes the writer's initial term table only: a single-segment writer never
/// flushes, so a batch larger than this still lands in one segment.
const WRITER_MEMORY_BUDGET: usize = 15_000_000;

/// The fields of a substring split.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SubstringSplitFields {
    pub(crate) entity_id: Field,
    pub(crate) logical_version: Field,
    pub(crate) gram_exact: Field,
    pub(crate) gram_folded: Field,
}

impl SubstringSplitFields {
    /// The schema of a split built with `scheme`, and its fields.
    pub(crate) fn schema(scheme: gram::Scheme) -> (Schema, Self) {
        match scheme {
            gram::Scheme::V1 => {
                let mut builder = Schema::builder();
                let identity = NumericOptions::default().set_indexed().set_fast();
                let gram = NumericOptions::default().set_indexed();
                let fields = Self {
                    entity_id: builder.add_u64_field(ENTITY_ID_FIELD, identity.clone()),
                    logical_version: builder.add_u64_field(LOGICAL_VERSION_FIELD, identity),
                    gram_exact: builder.add_u64_field(GRAM_EXACT_FIELD, gram.clone()),
                    gram_folded: builder.add_u64_field(GRAM_FOLDED_FIELD, gram),
                };
                (builder.build(), fields)
            }
        }
    }

    /// The fields of an opened split whose generation uses `scheme`. Its
    /// schema must be exactly the one `scheme` builds.
    pub(crate) fn of(schema: &Schema, scheme: gram::Scheme) -> Result<Self, HelixDbError> {
        let (expected, fields) = Self::schema(scheme);
        if *schema != expected {
            return Err(HelixDbError::IndexCatalogCorruption(format!(
                "substring split schema does not match gram scheme {:#04x}",
                scheme.byte()
            )));
        }
        Ok(fields)
    }
}

/// One document of a substring split: an entity at one logical version and
/// the grams of its indexed text.
#[derive(Debug, Clone)]
pub(crate) struct SubstringSplitDocument {
    pub(crate) entity_id: u64,
    pub(crate) logical_version: u64,
    pub(crate) grams: gram::DocumentGrams,
}

/// One single-segment substring index in memory, not yet bundled.
pub(crate) struct SubstringSegment {
    index: Index,
    directory: RamDirectory,
}

impl SubstringSegment {
    /// Merges segments built with one scheme into one segment holding every
    /// document of each.
    pub(crate) fn merge(segments: Vec<Self>) -> Result<Self, HelixDbError> {
        let indices = segments
            .into_iter()
            .map(|segment| segment.index)
            .collect::<Vec<_>>();
        let directory = RamDirectory::create();
        let index = tantivy::indexer::merge_indices(&indices, directory.clone())
            .map_err(|error| tantivy_error("merge substring split segments", error))?;
        Ok(Self { index, directory })
    }

    /// Bundles the segment as a split.
    pub(crate) fn bundle(self) -> Result<BuiltTextSplit, HelixDbError> {
        let mut file_names = self.index.directory().list_managed_files();
        file_names.insert(META_JSON_FILE.into());
        file_names.insert(MANAGED_JSON_FILE.into());
        build_split_bundle_from_directory(&self.directory, file_names)
    }
}

/// Builds one substring segment in memory, or `None` for no documents.
pub(crate) fn build_segment(
    scheme: gram::Scheme,
    documents: impl IntoIterator<Item = SubstringSplitDocument>,
) -> Result<Option<SubstringSegment>, HelixDbError> {
    let mut documents = documents.into_iter().peekable();
    if documents.peek().is_none() {
        return Ok(None);
    }
    let directory = RamDirectory::create();
    let (schema, fields) = SubstringSplitFields::schema(scheme);
    let index = Index::create(directory.clone(), schema, IndexSettings::default())
        .map_err(|error| tantivy_error("create the substring split index", error))?;
    let mut writer = SingleSegmentIndexWriter::<TantivyDocument>::new(index, WRITER_MEMORY_BUDGET)
        .map_err(|error| tantivy_error("open the substring split writer", error))?;
    documents.try_for_each(|document| {
        let mut tantivy_document = TantivyDocument::default();
        tantivy_document.add_u64(fields.entity_id, document.entity_id);
        tantivy_document.add_u64(fields.logical_version, document.logical_version);
        document
            .grams
            .exact()
            .iter()
            .for_each(|code| tantivy_document.add_u64(fields.gram_exact, *code));
        document
            .grams
            .folded()
            .iter()
            .for_each(|code| tantivy_document.add_u64(fields.gram_folded, *code));
        writer
            .add_document(tantivy_document)
            .map_err(|error| tantivy_error("add a substring split document", error))
    })?;
    let index = writer
        .finalize()
        .map_err(|error| tantivy_error("finalize the substring split segment", error))?;
    Ok(Some(SubstringSegment { index, directory }))
}

/// Builds one single-segment substring split, or `None` for no documents.
#[cfg(test)]
pub(crate) fn build_split(
    scheme: gram::Scheme,
    documents: impl IntoIterator<Item = SubstringSplitDocument>,
) -> Result<Option<BuiltTextSplit>, HelixDbError> {
    build_segment(scheme, documents)?
        .map(SubstringSegment::bundle)
        .transpose()
}

fn tantivy_error(action: &str, error: tantivy::TantivyError) -> HelixDbError {
    HelixDbError::Config(format!("failed to {action}: {error}"))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use tantivy::collector::DocSetCollector;
    use tantivy::query::TermQuery;
    use tantivy::schema::{IndexRecordOption, TextOptions};
    use tantivy::{ReloadPolicy, Term};

    use super::*;
    use crate::search::text::open_split_directory_from_bytes;

    fn document(entity_id: u64, text: &str) -> SubstringSplitDocument {
        SubstringSplitDocument {
            entity_id,
            logical_version: entity_id + 100,
            grams: gram::index_grams(text),
        }
    }

    fn open(built: BuiltTextSplit) -> (Index, SubstringSplitFields) {
        let index = Index::open(open_split_directory_from_bytes(built.bytes).unwrap()).unwrap();
        let fields = SubstringSplitFields::of(&index.schema(), gram::Scheme::V1).unwrap();
        (index, fields)
    }

    fn searcher(index: &Index) -> tantivy::Searcher {
        index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()
            .unwrap()
            .searcher()
    }

    /// Entity ids of the documents holding `code` in `field`.
    fn entities(index: &Index, field: Field, code: u64) -> BTreeSet<u64> {
        let searcher = searcher(index);
        let query = TermQuery::new(Term::from_field_u64(field, code), IndexRecordOption::Basic);
        searcher
            .search(&query, &DocSetCollector)
            .unwrap()
            .into_iter()
            .map(|address| {
                searcher
                    .segment_reader(address.segment_ord)
                    .fast_fields()
                    .u64(ENTITY_ID_FIELD)
                    .unwrap()
                    .first(address.doc_id)
                    .unwrap()
            })
            .collect()
    }

    #[test]
    fn splits_index_both_gram_fields_of_every_document() {
        let texts = [
            (10, "trial NCT01234567 registered"),
            (11, "Hazard Ratio 0.82"),
            (12, "no trial identifier here"),
        ];
        let built = build_split(
            gram::Scheme::V1,
            texts.iter().map(|(entity, text)| document(*entity, text)),
        )
        .unwrap()
        .expect("three documents build a split");
        let (index, fields) = open(built);
        assert_eq!(index.searchable_segment_ids().unwrap().len(), 1);
        assert_eq!(searcher(&index).num_docs(), 3);

        let exact = |chars| gram::Gram::exact(chars).code();
        let folded = |chars| gram::Gram::folded(chars).code();
        assert_eq!(
            entities(&index, fields.gram_exact, exact(['N', 'C', 'T'])),
            BTreeSet::from([10])
        );
        assert_eq!(
            entities(&index, fields.gram_exact, exact(['t', 'r', 'i'])),
            BTreeSet::from([10, 12])
        );
        // `Haz` and `haz` share one folded gram; only the exact field tells
        // them apart.
        assert_eq!(
            entities(&index, fields.gram_folded, folded(['h', 'a', 'z'])),
            BTreeSet::from([11])
        );
        assert!(entities(&index, fields.gram_exact, exact(['h', 'a', 'z'])).is_empty());
        // Digits fold to `0`, so every digit trigram shares one folded gram.
        assert_eq!(
            entities(&index, fields.gram_folded, folded(['9', '9', '9'])),
            BTreeSet::from([10])
        );
        // Each document's every gram is a term of that document.
        for (entity, text) in texts {
            let grams = gram::index_grams(text);
            for code in grams.exact() {
                assert!(entities(&index, fields.gram_exact, *code).contains(&entity));
            }
            for code in grams.folded() {
                assert!(entities(&index, fields.gram_folded, *code).contains(&entity));
            }
        }
        // Identity fields are fast fields of every document.
        let searcher = searcher(&index);
        let versions = searcher
            .segment_reader(0)
            .fast_fields()
            .u64(LOGICAL_VERSION_FIELD)
            .unwrap();
        assert_eq!(
            (0..3)
                .filter_map(|doc| versions.first(doc))
                .collect::<BTreeSet<_>>(),
            BTreeSet::from([110, 111, 112])
        );
    }

    #[test]
    fn a_batch_past_the_writer_budget_stays_one_segment() {
        // Distinct pseudo-random words make every document carry thousands
        // of distinct grams, far past the writer's 15 MB initial budget.
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        let mut word = || {
            (0..8)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    char::from_u32(0x4E00 + u32::try_from(state % 2_000).unwrap()).unwrap()
                })
                .collect::<String>()
        };
        let documents = (0..1_000_u64)
            .map(|entity| {
                let text = (0..160).map(|_| word()).collect::<Vec<_>>().join(" ");
                document(entity, &text)
            })
            .collect::<Vec<_>>();
        let postings = documents
            .iter()
            .map(|document| document.grams.exact().len() + document.grams.folded().len())
            .sum::<usize>();
        assert!(postings > 2_000_000, "{postings}");
        let (index, _) = open(build_split(gram::Scheme::V1, documents).unwrap().unwrap());
        assert_eq!(index.searchable_segment_ids().unwrap().len(), 1);
        assert_eq!(searcher(&index).num_docs(), 1_000);
    }

    #[test]
    fn no_documents_build_no_split() {
        assert!(build_split(gram::Scheme::V1, Vec::new()).unwrap().is_none());
    }

    #[test]
    fn any_other_schema_is_corruption() {
        let (expected, fields) = SubstringSplitFields::schema(gram::Scheme::V1);
        assert_eq!(
            SubstringSplitFields::of(&expected, gram::Scheme::V1).unwrap(),
            fields
        );
        let schema = |build: &dyn Fn(&mut tantivy::schema::SchemaBuilder)| {
            let mut builder = Schema::builder();
            build(&mut builder);
            builder.build()
        };
        let identity = NumericOptions::default().set_indexed().set_fast();
        let gram = NumericOptions::default().set_indexed();
        let others = [
            // A BM25 text split.
            schema(&|builder| {
                builder.add_u64_field(ENTITY_ID_FIELD, identity.clone());
                builder.add_u64_field(LOGICAL_VERSION_FIELD, identity.clone());
                builder.add_text_field("body", TextOptions::default());
            }),
            // A missing gram field.
            schema(&|builder| {
                builder.add_u64_field(ENTITY_ID_FIELD, identity.clone());
                builder.add_u64_field(LOGICAL_VERSION_FIELD, identity.clone());
                builder.add_u64_field(GRAM_EXACT_FIELD, gram.clone());
            }),
            // A gram field with other options.
            schema(&|builder| {
                builder.add_u64_field(ENTITY_ID_FIELD, identity.clone());
                builder.add_u64_field(LOGICAL_VERSION_FIELD, identity.clone());
                builder.add_u64_field(GRAM_EXACT_FIELD, identity.clone());
                builder.add_u64_field(GRAM_FOLDED_FIELD, gram.clone());
            }),
            // The fields in another order.
            schema(&|builder| {
                builder.add_u64_field(ENTITY_ID_FIELD, identity.clone());
                builder.add_u64_field(LOGICAL_VERSION_FIELD, identity.clone());
                builder.add_u64_field(GRAM_FOLDED_FIELD, gram.clone());
                builder.add_u64_field(GRAM_EXACT_FIELD, gram.clone());
            }),
            // An extra field.
            schema(&|builder| {
                builder.add_u64_field(ENTITY_ID_FIELD, identity.clone());
                builder.add_u64_field(LOGICAL_VERSION_FIELD, identity.clone());
                builder.add_u64_field(GRAM_EXACT_FIELD, gram.clone());
                builder.add_u64_field(GRAM_FOLDED_FIELD, gram.clone());
                builder.add_u64_field("extra", gram.clone());
            }),
        ];
        for other in others {
            assert!(matches!(
                SubstringSplitFields::of(&other, gram::Scheme::V1),
                Err(HelixDbError::IndexCatalogCorruption(_))
            ));
        }
    }
}
