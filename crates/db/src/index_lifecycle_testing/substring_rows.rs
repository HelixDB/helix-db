//! Observers of substring generations for lifecycle contracts.
//!
//! A contract compares what an Active substring generation holds with what
//! its source rows project. [`substring_index_documents`] reads the
//! generation through the serving boundary (root, pages, split objects) and
//! the kind-`0x0C` live versions; [`expected_substring_documents`] projects
//! the current source rows. Equal maps prove that every indexed entity's
//! live version is in exactly one split with every gram of its current text,
//! so no query can miss it.

use std::collections::BTreeMap;
use std::ops::Bound;

use bytes::Bytes;
use helix_grep::gram;
use slatedb::object_store::ObjectStoreExt;
use tantivy::schema::IndexRecordOption;
use tantivy::{DocSet, TERMINATED};

use crate::encoding::v2::keys as index_keys;
use crate::encoding::v2::keys::scope::DataScope;
use crate::encoding::v2::keys::ManagedIndexKey;
use crate::encoding::v2::values as index_values;
use crate::index_lifecycle::{
    ActiveIndexHandle, IndexElementKind, IndexIdentity, ValidatedSubstringIndexDefinition,
};
use crate::HelixDB;

/// The grams one indexed document holds, as sorted distinct codes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SubstringDocumentGrams {
    /// Codes of the `gram_exact` field.
    pub(crate) exact: Vec<u64>,
    /// Codes of the `gram_folded` field.
    pub(crate) folded: Vec<u64>,
}

impl SubstringDocumentGrams {
    fn of(text: &str) -> Self {
        let grams = gram::index_grams(text);
        Self {
            exact: grams.exact().to_vec(),
            folded: grams.folded().to_vec(),
        }
    }
}

/// Every live document of the Active generation of `identity`, by entity
/// id, with the grams its split holds for the entity's live version, and
/// the generation's split count.
///
/// Panics when a live version is in no split or in two, when a split
/// document has no state, or when serving refuses the generation (a
/// statistics row, a missing root or page).
pub(crate) async fn substring_index_documents(
    db: &HelixDB,
    scope: DataScope,
    identity: &IndexIdentity,
) -> (BTreeMap<u64, SubstringDocumentGrams>, u64) {
    let writer = db
        .lifecycle_test_writer_db()
        .expect("substring observers need writer storage");
    let record = crate::index_lifecycle::repository::load_index_record(writer, scope, identity)
        .await
        .expect("the substring record decodes")
        .expect("the substring record exists");
    let handle = ActiveIndexHandle::try_from_record(scope, &record)
        .expect("the substring generation is Active");
    let authority =
        crate::index_lifecycle::text::serving::ActiveSubstringServingAuthority::try_from_active(
            &handle,
        )
        .expect("an Active substring handle refines to serving authority");
    let root = crate::index_lifecycle::text::serving::load_active_substring_manifest_root(
        writer, &authority,
    )
    .await
    .expect("the substring root serves");
    let mut splits = Vec::new();
    for page in 0..root.page_count() {
        splits.extend(
            crate::index_lifecycle::text::serving::load_active_manifest_page(writer, &root, page)
                .await
                .expect("a substring page serves"),
        );
    }
    assert_eq!(
        u64::try_from(splits.len()).unwrap(),
        root.split_count(),
        "the root counts every page entry"
    );

    let live = live_versions(writer, scope, &handle).await;
    let mut documents = BTreeMap::new();
    for split in &splits {
        let bytes = db
            .object_store()
            .get(&crate::search::text::blob_object_store_path(
                db.path(),
                *split.blob().hash(),
            ))
            .await
            .expect("a referenced split object exists")
            .bytes()
            .await
            .expect("a split object reads");
        assert_eq!(u64::try_from(bytes.len()).unwrap(), split.blob().size());
        for (entity_id, logical_version, grams) in split_documents(bytes, authority.definition()) {
            let Some(live_version) = live.get(&entity_id) else {
                continue;
            };
            if *live_version != logical_version {
                continue;
            }
            assert!(
                documents.insert(entity_id, grams).is_none(),
                "entity {entity_id} holds its live version in two splits"
            );
        }
    }
    for entity_id in live.keys() {
        assert!(
            documents.contains_key(entity_id),
            "live entity {entity_id} is in no split"
        );
    }
    (documents, root.split_count())
}

/// What the substring generation of `definition` must hold for the current
/// rows of `entity_ids`: every one whose source projects to text.
pub(crate) async fn expected_substring_documents(
    db: &HelixDB,
    scope: DataScope,
    definition: &ValidatedSubstringIndexDefinition,
    entity_ids: impl IntoIterator<Item = u64>,
) -> BTreeMap<u64, SubstringDocumentGrams> {
    let writer = db
        .lifecycle_test_writer_db()
        .expect("substring observers need writer storage");
    let mut expected = BTreeMap::new();
    for entity_id in entity_ids {
        let kind = match definition.element_kind() {
            IndexElementKind::Node => {
                index_keys::DataKeyKind::NodeProperty(index_keys::NodePropertyKey::new(entity_id))
            }
            IndexElementKind::Edge => index_keys::DataKeyKind::EdgePropertyById(
                index_keys::EdgePropertyByIdKey::new(entity_id),
            ),
        };
        let Some(row) = writer
            .get(index_keys::DataKey::Data { scope, kind }.to_bytes())
            .await
            .expect("a source row reads")
        else {
            continue;
        };
        let properties =
            crate::encoding::property::decode_properties(&row).expect("a source row decodes");
        expected.extend(
            crate::index_lifecycle::text::substring::project(definition, &properties)
                .map(|text| (entity_id, SubstringDocumentGrams::of(&text))),
        );
    }
    expected
}

/// The live logical version of every live entity state of the generation.
async fn live_versions(
    writer: &slatedb::Db,
    scope: DataScope,
    handle: &ActiveIndexHandle,
) -> BTreeMap<u64, u64> {
    let prefix = ManagedIndexKey::data_prefix(
        scope,
        index_keys::ScopedKey::generation_prefix(
            index_keys::RecordKind::TextEntityState,
            handle.index_id(),
            handle.generation(),
        ),
    );
    let mut rows = writer
        .scan_prefix(&prefix, (Bound::Unbounded, Bound::<Bytes>::Unbounded))
        .await
        .expect("entity states are readable");
    let mut live = BTreeMap::new();
    while let Some(row) = rows.next().await.expect("entity-state scan succeeds") {
        let state = index_values::decode_text_entity_state(&row.value).expect("a state decodes");
        if state.live {
            live.insert(state.entity_id.get(), state.logical_version.get());
        }
    }
    live
}

/// Every document of one split object with the grams it holds.
fn split_documents(
    bytes: Bytes,
    definition: &ValidatedSubstringIndexDefinition,
) -> Vec<(u64, u64, SubstringDocumentGrams)> {
    let index = tantivy::Index::open(
        crate::search::text::open_split_directory_from_bytes(bytes.to_vec())
            .expect("a split object opens"),
    )
    .expect("a split index opens");
    let fields = crate::search::substring::split::SubstringSplitFields::of(
        &index.schema(),
        definition.scheme(),
    )
    .expect("a substring split has the substring schema");
    assert_eq!(
        index.searchable_segment_ids().unwrap().len(),
        1,
        "a substring split is one segment"
    );
    let reader = index.reader().expect("a split reader opens");
    let searcher = reader.searcher();
    searcher
        .segment_readers()
        .iter()
        .flat_map(|segment| {
            let max_doc = usize::try_from(segment.max_doc()).unwrap();
            let mut grams = vec![(Vec::new(), Vec::new()); max_doc];
            for (field, folded) in [(fields.gram_exact, false), (fields.gram_folded, true)] {
                let inverted = segment.inverted_index(field).expect("a gram field indexes");
                let mut terms = inverted.terms().stream().expect("gram terms stream");
                while terms.advance() {
                    let code = u64::from_be_bytes(
                        terms.key().try_into().expect("a u64 term is eight bytes"),
                    );
                    let mut postings = inverted
                        .read_postings_from_terminfo(terms.value(), IndexRecordOption::Basic)
                        .expect("gram postings read");
                    let mut doc = postings.doc();
                    while doc != TERMINATED {
                        let slot = &mut grams[usize::try_from(doc).unwrap()];
                        match folded {
                            false => slot.0.push(code),
                            true => slot.1.push(code),
                        }
                        doc = postings.advance();
                    }
                }
            }
            let ids = segment.fast_fields().u64("entity_id").unwrap();
            let versions = segment.fast_fields().u64("logical_version").unwrap();
            let alive = segment.alive_bitset().cloned();
            grams
                .into_iter()
                .enumerate()
                .filter(move |(doc, _)| {
                    alive
                        .as_ref()
                        .is_none_or(|bitset| bitset.is_alive(u32::try_from(*doc).unwrap()))
                })
                .map(move |(doc, (mut exact, mut folded))| {
                    let doc = u32::try_from(doc).unwrap();
                    exact.sort_unstable();
                    folded.sort_unstable();
                    (
                        ids.first(doc).unwrap(),
                        versions.first(doc).unwrap(),
                        SubstringDocumentGrams { exact, folded },
                    )
                })
                .collect::<Vec<_>>()
        })
        .collect()
}
