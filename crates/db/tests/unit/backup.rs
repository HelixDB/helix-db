//! Contracts of `db::backup` that need the crate's own row codecs: which rows
//! name blobs, the tenant skip-scan, the storage version row and the merge
//! operator a raw reader resolves merge rows with.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use helix_ast::graph::NodeRef;
use helix_ast::index::IndexSpec;
use helix_ast::query::QueryRequest;
use helix_ast::value::{PropertyInput, PropertyValue};
use helix_ast::{batch, traversal};
use proptest::prelude::*;
use slatedb::object_store::memory::InMemory;
use slatedb::object_store::path::Path as ObjectStorePath;
use slatedb::object_store::{ObjectStore, ObjectStoreExt as _};
use slatedb::{Db, DbReader, DbReaderMode, ValueDeletable};

use super::{
    referenced_text_blobs, storage_version, text_blob_key, text_blob_refs, StorageVersion,
};
use crate::config::TextIndexDefinition;
use crate::encoding::v2::keys::scope::{DataScope, TenantId, TENANT_KEY_PREFIX};
use crate::encoding::v2::keys::{
    GlobalKey, ManagedIndexKey, PartitionFingerprint, RecordKind, ScopedKey, TextBuildArtifactKey,
    TextManifestPageKey, TextManifestRootKey, HASH_LEN,
};
use crate::encoding::v2::values::{
    encode_build_artifact, encode_manifest_page, INDEX_V2_VALUE_VERSION,
    INDEX_V3_SPLIT_VALUE_VERSION,
};
use crate::error::HelixDbError;
use crate::index_lifecycle::work::{
    SplitPruning, SplitRef, TextBuildArtifactValue, TextManifestPageValue, TextPartition,
};
use crate::index_lifecycle::{BlobRef, IndexGenerationId, IndexId};
use crate::search::text::{
    persist_documents_as_manifest, TextBlobRef, TextDocumentInput, TextIndexGenerationManifest,
    TextSplitRef,
};
use crate::{HelixDB, HelixDbSource, HelixStorage};

const DATABASE: &str = "db";

/// The two value framings a text page or artifact row may carry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ValueVersion {
    /// `0x01`: splits without a pruning tag.
    Index,
    /// `0x02`: splits with a pruning tag.
    Split,
}

fn blob(seed: u8, size: u64) -> BlobRef {
    BlobRef::new([seed; 32], size)
}

fn split(blob: BlobRef, pruning: SplitPruning) -> SplitRef {
    SplitRef::try_new(blob, 0, 1, 0, blob.size(), pruning).expect("valid split")
}

fn root(index: u64, generation: u64, partition: u8) -> TextManifestRootKey {
    TextManifestRootKey {
        index_id: IndexId::new(index).expect("non-zero index"),
        generation: IndexGenerationId::new(generation).expect("non-zero generation"),
        partition: PartitionFingerprint::new([partition; HASH_LEN]),
    }
}

fn physical(scope: DataScope, kind: ScopedKey) -> Bytes {
    ManagedIndexKey::Data { scope, kind }.to_bytes()
}

fn page_key(scope: DataScope, root: TextManifestRootKey, page: u32) -> Bytes {
    physical(
        scope,
        ScopedKey::TextManifestPage(TextManifestPageKey { root, page }),
    )
}

fn artifact_key(scope: DataScope, root: TextManifestRootKey, ordinal: u32) -> Bytes {
    physical(
        scope,
        ScopedKey::TextBuildArtifact(TextBuildArtifactKey { root, ordinal }),
    )
}

fn page(root: TextManifestRootKey, entries: Vec<SplitRef>) -> TextManifestPageValue {
    TextManifestPageValue::try_new(
        root.index_id,
        root.generation,
        TextPartition::Unpartitioned,
        0,
        entries,
    )
    .expect("non-empty page")
}

/// A manifest page value naming `blobs`, in `version`'s framing. Version
/// `0x01` is the `0x02` encoding of untagged splits without each split's
/// trailing pruning tag, the framing older writers left.
fn page_value(root: TextManifestRootKey, blobs: &[BlobRef], version: ValueVersion) -> Bytes {
    match version {
        ValueVersion::Split => {
            let entries = blobs
                .iter()
                .enumerate()
                .map(|(position, blob)| match position % 2 {
                    0 => split(*blob, SplitPruning::Unavailable),
                    _ => split(*blob, SplitPruning::from_terms([b"term".as_slice()])),
                })
                .collect();
            let encoded = encode_manifest_page(&page(root, entries));
            assert_eq!(encoded[0], INDEX_V3_SPLIT_VALUE_VERSION);
            encoded
        }
        ValueVersion::Index => {
            let untagged = |blobs: &[BlobRef]| {
                encode_manifest_page(&page(
                    root,
                    blobs
                        .iter()
                        .map(|blob| split(*blob, SplitPruning::Unavailable))
                        .collect(),
                ))
            };
            let entry_len = untagged(&[blobs[0], blobs[0]]).len() - untagged(&blobs[..1]).len();
            let encoded = untagged(blobs);
            let header_len = encoded.len() - blobs.len() * entry_len;
            let mut legacy = vec![INDEX_V2_VALUE_VERSION];
            legacy.extend_from_slice(&encoded[1..header_len]);
            for entry in encoded[header_len..].chunks(entry_len) {
                let (tag, split) = entry.split_last().expect("entries are not empty");
                assert_eq!(*tag, 0x00, "untagged splits end with the Unavailable tag");
                legacy.extend_from_slice(split);
            }
            Bytes::from(legacy)
        }
    }
}

fn artifact_value(root: TextManifestRootKey, blob: BlobRef, version: ValueVersion) -> Bytes {
    let pruning = match version {
        ValueVersion::Index => SplitPruning::Unavailable,
        ValueVersion::Split => SplitPruning::from_terms([b"term".as_slice()]),
    };
    let encoded = encode_build_artifact(&TextBuildArtifactValue {
        index_id: root.index_id,
        generation: root.generation,
        partition: TextPartition::Unpartitioned,
        artifact_ordinal: 0,
        split: split(blob, pruning),
    });
    match version {
        ValueVersion::Split => encoded,
        ValueVersion::Index => {
            let mut legacy = encoded.to_vec();
            legacy[0] = INDEX_V2_VALUE_VERSION;
            assert_eq!(legacy.pop(), Some(0x00), "untagged split ends with its tag");
            Bytes::from(legacy)
        }
    }
}

fn legacy_manifest(name: &str, blobs: &[BlobRef]) -> Bytes {
    let text_split = |blob: &BlobRef| TextSplitRef {
        blob: TextBlobRef {
            sha256: *blob.hash(),
            size_bytes: blob.size(),
        },
        footer_offset: 0,
        footer_len: 1,
        hotcache_len: 0,
        total_size_bytes: blob.size(),
    };
    let mut manifest = TextIndexGenerationManifest::new_split(
        name,
        "generation",
        crate::config::TextAnalyzerKind::Standard,
        false,
        text_split(&blobs[0]),
    );
    manifest.splits.extend(blobs[1..].iter().map(text_split));
    crate::encoding::v2::legacy::text::manifest::encode_for_contract(&manifest)
        .expect("legacy manifest encodes")
}

fn value(bytes: Bytes) -> ValueDeletable {
    ValueDeletable::Value(bytes)
}

fn scopes() -> [DataScope; 4] {
    [
        DataScope::LegacyUnscoped,
        DataScope::Tenant(TenantId::from_u128(1)),
        DataScope::Tenant(TenantId::from_u128(
            0x0123_4567_89ab_cdef_0123_4567_89ab_cdef,
        )),
        DataScope::Tenant(TenantId::from_u128(u128::MAX)),
    ]
}

fn is_corruption(result: crate::error::Result<Vec<BlobRef>>) -> bool {
    matches!(result, Err(HelixDbError::IndexCatalogCorruption(_)))
}

#[test]
fn text_blob_refs_reads_both_row_kinds_in_both_value_versions_in_every_scope() {
    for scope in scopes() {
        for version in [ValueVersion::Index, ValueVersion::Split] {
            let blobs = [blob(1, 10), blob(2, 20), blob(3, 30)];
            let root = root(7, 3, 9);
            let page = page_value(root, &blobs, version);
            assert_eq!(page[0], version_byte(version));
            assert_eq!(
                text_blob_refs(&page_key(scope, root, 4), &value(page)).unwrap(),
                blobs,
                "{scope:?} {version:?} page"
            );
            let artifact = artifact_value(root, blobs[1], version);
            assert_eq!(artifact[0], version_byte(version));
            assert_eq!(
                text_blob_refs(&artifact_key(scope, root, 5), &value(artifact)).unwrap(),
                [blobs[1]],
                "{scope:?} {version:?} artifact"
            );
        }
    }
}

fn version_byte(version: ValueVersion) -> u8 {
    match version {
        ValueVersion::Index => INDEX_V2_VALUE_VERSION,
        ValueVersion::Split => INDEX_V3_SPLIT_VALUE_VERSION,
    }
}

#[test]
fn text_blob_refs_ignores_tombstones_and_rows_that_name_no_blob() {
    let root = root(1, 1, 1);
    let row = value(Bytes::from_static(b"not a text value"));
    let merge = ValueDeletable::Merge(Bytes::from_static(b"operand"));
    for scope in scopes() {
        for key in [page_key(scope, root, 0), artifact_key(scope, root, 0)] {
            assert_eq!(
                text_blob_refs(&key, &ValueDeletable::Tombstone).unwrap(),
                []
            );
        }
        // Every other managed record kind, including the text root, entity
        // and statistics rows beside the page and artifact rows.
        let manifest_root = physical(scope, ScopedKey::TextManifestRoot(root));
        assert_eq!(text_blob_refs(&manifest_root, &row).unwrap(), []);
        assert_eq!(text_blob_refs(&manifest_root, &merge).unwrap(), []);
        for kind in [
            RecordKind::IndexRecord,
            RecordKind::Operation,
            RecordKind::BuildDelta,
            RecordKind::AppliedState,
            RecordKind::SecondaryEntry,
            RecordKind::TextEntityState,
            RecordKind::VectorPartitionMapping,
            RecordKind::TextCorpusStatistics,
            RecordKind::TextTermStatistics,
            RecordKind::TextStatisticsEntity,
            RecordKind::SecondaryEqualityBitmap,
            RecordKind::IndexOperationQueue,
            RecordKind::IndexOperationRow,
        ] {
            let key = ManagedIndexKey::data_prefix(
                scope,
                Bytes::from(vec![ScopedKey::key_prefix(), kind.as_u8(), 0, 1, 2]),
            );
            assert_eq!(text_blob_refs(&key, &row).unwrap(), [], "{kind:?}");
            assert_eq!(text_blob_refs(&key, &merge).unwrap(), [], "{kind:?}");
        }
        // Graph, vector, metadata and global rows: every other first byte.
        for prefix in (0..=u8::MAX)
            .filter(|prefix| *prefix != ScopedKey::key_prefix() && *prefix != TENANT_KEY_PREFIX)
        {
            let key = ManagedIndexKey::data_prefix(
                scope,
                Bytes::from(vec![
                    prefix,
                    RecordKind::TextManifestPage.as_u8(),
                    0xAA,
                    0xBB,
                ]),
            );
            assert_eq!(text_blob_refs(&key, &row).unwrap(), [], "{prefix:#04x}");
            assert_eq!(text_blob_refs(&key, &merge).unwrap(), [], "{prefix:#04x}");
        }
        // The bare data prefix.
        let key = ManagedIndexKey::data_prefix(scope, Bytes::from(vec![ScopedKey::key_prefix()]));
        assert_eq!(text_blob_refs(&key, &row).unwrap(), []);
    }
    // A key too short to hold the tenant envelope it opens is no data key.
    for key in [vec![TENANT_KEY_PREFIX], vec![TENANT_KEY_PREFIX, 0x06, 0x07]] {
        assert_eq!(text_blob_refs(&key, &row).unwrap(), []);
    }
    assert_eq!(text_blob_refs(&[], &row).unwrap(), []);
}

#[test]
fn text_blob_refs_rejects_merge_operands_and_malformed_text_rows() {
    let root = root(2, 2, 2);
    let blobs = [blob(4, 40)];
    for scope in scopes() {
        let page_key = page_key(scope, root, 1);
        let artifact_key = artifact_key(scope, root, 1);
        for key in [&page_key, &artifact_key] {
            let operand = ValueDeletable::Merge(page_value(root, &blobs, ValueVersion::Split));
            assert!(is_corruption(text_blob_refs(key, &operand)), "{scope:?}");
            let garbage = value(Bytes::from_static(&[0xFF, 0xFF, 0xFF]));
            assert!(is_corruption(text_blob_refs(key, &garbage)), "{scope:?}");
            assert!(is_corruption(text_blob_refs(key, &value(Bytes::new()))));
        }
        // Each kind's value under the other kind's key.
        let artifact = artifact_value(root, blobs[0], ValueVersion::Split);
        assert!(is_corruption(text_blob_refs(&page_key, &value(artifact))));
        let page = page_value(root, &blobs, ValueVersion::Split);
        assert!(is_corruption(text_blob_refs(
            &artifact_key,
            &value(page.clone())
        )));
        // An unknown value version.
        let mut future = page.to_vec();
        future[0] = INDEX_V3_SPLIT_VALUE_VERSION + 1;
        assert!(is_corruption(text_blob_refs(
            &page_key,
            &value(Bytes::from(future))
        )));
        // A text key with a truncated or extended body, even on a tombstone.
        for malformed in [
            page_key[..page_key.len() - 1].to_vec(),
            [page_key.as_ref(), &[0]].concat(),
            artifact_key[..artifact_key.len() - 1].to_vec(),
        ] {
            assert!(is_corruption(text_blob_refs(
                &malformed,
                &ValueDeletable::Tombstone
            )));
            assert!(is_corruption(text_blob_refs(
                &malformed,
                &value(page.clone())
            )));
        }
    }
}

#[test]
fn text_blob_refs_reads_legacy_manifests_in_every_scope() {
    let blobs = [blob(5, 50), blob(6, 60), blob(7, 70)];
    let name = "fts:n:Doc:body";
    let manifest = legacy_manifest(name, &blobs);
    for scope in scopes() {
        let key = crate::search::make_text_index_manifest_key_scoped(scope, name);
        assert_eq!(
            text_blob_refs(&key, &value(manifest.clone())).unwrap(),
            blobs,
            "{scope:?}"
        );
        assert_eq!(
            text_blob_refs(&key, &ValueDeletable::Tombstone).unwrap(),
            []
        );
        let operand = ValueDeletable::Merge(manifest.clone());
        assert!(is_corruption(text_blob_refs(&key, &operand)), "{scope:?}");
        for garbage in [&b"garbage"[..], b"", b"{}"] {
            let garbage = value(Bytes::copy_from_slice(garbage));
            assert!(is_corruption(text_blob_refs(&key, &garbage)), "{scope:?}");
        }
        // The bare manifest prefix is a manifest key with an empty name.
        let bare = crate::search::make_text_index_manifest_scan_prefix_scoped(scope);
        assert_eq!(
            text_blob_refs(&bare, &value(manifest.clone())).unwrap(),
            blobs
        );
        // Other legacy text metadata rows, and a metadata name one byte short
        // of the manifest prefix, name no blob whatever their value.
        let short = &bare[..bare.len() - 1];
        let others = [
            crate::encoding::v2::legacy::text::storage_keys::transaction_guard_key(scope, name),
            crate::encoding::v2::legacy::text::storage_keys::version_counter_key(scope, name),
            crate::encoding::v2::legacy::text::storage_keys::live_state_key(scope, name, 9),
            Bytes::copy_from_slice(short),
        ];
        for other in others {
            assert_eq!(
                text_blob_refs(&other, &value(manifest.clone())).unwrap(),
                [],
                "{other:02x?}"
            );
            assert_eq!(text_blob_refs(&other, &value(Bytes::new())).unwrap(), []);
        }
    }
}

/// One row the skip-scan property writes into one scope.
#[derive(Debug, Clone)]
enum RowSpec {
    Page {
        index: u64,
        generation: u64,
        partition: u8,
        page: u32,
        blobs: Vec<(u8, u64)>,
        version: ValueVersion,
    },
    Artifact {
        index: u64,
        generation: u64,
        partition: u8,
        ordinal: u32,
        blob: (u8, u64),
        version: ValueVersion,
    },
    /// A managed row of a kind that names no blob.
    OtherManaged {
        kind: u8,
        suffix: Vec<u8>,
    },
    /// A graph row.
    Graph {
        prefix: u8,
        suffix: Vec<u8>,
    },
    LegacyManifest {
        name: u8,
        blobs: Vec<(u8, u64)>,
    },
}

impl RowSpec {
    fn row(&self, scope: DataScope) -> (Bytes, Bytes) {
        let blob_ref = |(seed, size): (u8, u64)| blob(seed, size);
        match self {
            Self::Page {
                index,
                generation,
                partition,
                page,
                blobs,
                version,
            } => {
                let root = root(*index, *generation, *partition);
                let blobs = blobs.iter().copied().map(blob_ref).collect::<Vec<_>>();
                (
                    page_key(scope, root, *page),
                    page_value(root, &blobs, *version),
                )
            }
            Self::Artifact {
                index,
                generation,
                partition,
                ordinal,
                blob,
                version,
            } => {
                let root = root(*index, *generation, *partition);
                (
                    artifact_key(scope, root, *ordinal),
                    artifact_value(root, blob_ref(*blob), *version),
                )
            }
            Self::OtherManaged { kind, suffix } => {
                let mut logical = vec![ScopedKey::key_prefix(), *kind];
                logical.extend_from_slice(suffix);
                (
                    ManagedIndexKey::data_prefix(scope, Bytes::from(logical)),
                    Bytes::from_static(b"other"),
                )
            }
            Self::Graph { prefix, suffix } => {
                let mut logical = vec![*prefix];
                logical.extend_from_slice(suffix);
                (
                    ManagedIndexKey::data_prefix(scope, Bytes::from(logical)),
                    Bytes::from_static(b"graph"),
                )
            }
            Self::LegacyManifest { name, blobs } => {
                let name = format!("fts:n:Doc{name}:body");
                let blobs = blobs.iter().copied().map(blob_ref).collect::<Vec<_>>();
                (
                    crate::search::make_text_index_manifest_key_scoped(scope, &name),
                    legacy_manifest(&name, &blobs),
                )
            }
        }
    }
}

fn blob_spec() -> impl Strategy<Value = (u8, u64)> {
    (any::<u8>(), 1..64_u64)
}

fn version_spec() -> impl Strategy<Value = ValueVersion> {
    prop_oneof![Just(ValueVersion::Index), Just(ValueVersion::Split)]
}

fn row_spec() -> impl Strategy<Value = RowSpec> {
    let suffix = || proptest::collection::vec(any::<u8>(), 0..6);
    prop_oneof![
        (
            1..4_u64,
            1..4_u64,
            0..3_u8,
            0..3_u32,
            proptest::collection::vec(blob_spec(), 1..4),
            version_spec()
        )
            .prop_map(|(index, generation, partition, page, blobs, version)| {
                RowSpec::Page {
                    index,
                    generation,
                    partition,
                    page,
                    blobs,
                    version,
                }
            }),
        (
            1..4_u64,
            1..4_u64,
            0..3_u8,
            0..3_u32,
            blob_spec(),
            version_spec()
        )
            .prop_map(|(index, generation, partition, ordinal, blob, version)| {
                RowSpec::Artifact {
                    index,
                    generation,
                    partition,
                    ordinal,
                    blob,
                    version,
                }
            }),
        (
            prop_oneof![
                Just(RecordKind::IndexRecord),
                Just(RecordKind::TextManifestRoot),
                Just(RecordKind::TextEntityState),
                Just(RecordKind::SecondaryEqualityBitmap),
                Just(RecordKind::IndexOperationQueue),
            ],
            suffix()
        )
            .prop_map(|(kind, suffix)| RowSpec::OtherManaged {
                kind: kind.as_u8(),
                suffix,
            }),
        // Graph prefixes; 0x05 holds the legacy metadata rows written below.
        (0..5_u8, suffix()).prop_map(|(prefix, suffix)| RowSpec::Graph { prefix, suffix }),
        (0..3_u8, proptest::collection::vec(blob_spec(), 1..4))
            .prop_map(|(name, blobs)| RowSpec::LegacyManifest { name, blobs }),
    ]
}

fn tenant_spec() -> impl Strategy<Value = u128> {
    prop_oneof![
        any::<u128>(),
        Just(0),
        Just(1),
        Just(2),
        Just(u128::MAX - 1),
        Just(u128::MAX),
    ]
}

/// The blobs a full scan finds: every row through `text_blob_refs`.
async fn brute_force_blobs(store: &Db) -> BTreeSet<BlobRef> {
    let mut blobs = BTreeSet::new();
    let mut rows = store.scan(..).await.unwrap();
    while let Some(row) = rows.next().await.unwrap() {
        blobs.extend(text_blob_refs(&row.key, &value(row.value)).unwrap());
    }
    blobs
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("test runtime builds")
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 48, ..ProptestConfig::default() })]

    #[test]
    fn referenced_text_blobs_skip_scan_matches_a_full_scan(
        tenants in proptest::collection::btree_map(
            tenant_spec(),
            proptest::collection::vec(row_spec(), 0..6),
            0..5,
        ),
        unscoped in proptest::collection::vec(row_spec(), 0..6),
    ) {
        runtime().block_on(async {
            let store = Db::open(DATABASE, Arc::new(InMemory::new())).await.unwrap();
            let scoped = tenants
                .iter()
                .map(|(tenant, rows)| (DataScope::Tenant(TenantId::from_u128(*tenant)), rows))
                .chain(std::iter::once((DataScope::LegacyUnscoped, &unscoped)));
            let rows = scoped
                .flat_map(|(scope, rows)| rows.iter().map(move |spec| spec.row(scope)))
                .collect::<Vec<_>>();
            if !rows.is_empty() {
                let mut batch = slatedb::WriteBatch::new();
                rows.into_iter().for_each(|(key, value)| batch.put(key, value));
                store.write(batch).await.unwrap();
            }
            let expected = brute_force_blobs(&store).await;
            let found = referenced_text_blobs(&store).await.unwrap();
            store.close().await.unwrap();
            assert_eq!(found, expected);
        });
    }
}

#[tokio::test]
async fn referenced_text_blobs_reads_legacy_manifests_the_migration_fixtures_write() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let definition = TextIndexDefinition::new_node("LegacyDoc", "body")
        .expect("valid definition")
        .with_tenant_property_option(Some("tenant_id"))
        .expect("valid tenant property");
    let raw = Db::open(DATABASE, Arc::clone(&store)).await.unwrap();
    let mut written = BTreeMap::new();
    for (scope, text) in [
        (DataScope::LegacyUnscoped, "legacy unscoped text"),
        (
            DataScope::Tenant(TenantId::from_u128(42)),
            "legacy tenant text",
        ),
    ] {
        let name = format!("fts:legacy:{text}");
        let manifest = persist_documents_as_manifest(
            &store,
            DATABASE,
            &definition,
            &name,
            &[TextDocumentInput::new(1, text)],
        )
        .await
        .unwrap()
        .expect("a non-empty fixture produces a manifest");
        let key = crate::search::make_text_index_manifest_key_scoped(scope, &name);
        raw.put(
            &key,
            crate::encoding::v2::legacy::text::manifest::encode_for_contract(&manifest).unwrap(),
        )
        .await
        .unwrap();
        let split = manifest.primary_split_ref();
        written.insert(
            scope,
            BlobRef::new(split.blob.sha256, split.blob.size_bytes),
        );
    }
    let found = referenced_text_blobs(&raw).await.unwrap();
    raw.close().await.unwrap();
    assert_eq!(found, written.values().copied().collect());
    for blob in found {
        let meta = store
            .head(&text_blob_key(DATABASE, &blob))
            .await
            .expect("every referenced blob lives at its key");
        assert_eq!(meta.size, blob.size());
    }
}

#[tokio::test]
async fn referenced_text_blobs_rejects_a_key_too_short_for_its_tenant_envelope() {
    let raw = Db::open(DATABASE, Arc::new(InMemory::new())).await.unwrap();
    raw.put([TENANT_KEY_PREFIX, 1, 2], b"short").await.unwrap();
    let result = referenced_text_blobs(&raw).await;
    raw.close().await.unwrap();
    assert!(
        matches!(result, Err(HelixDbError::IndexCatalogCorruption(_))),
        "{result:?}"
    );
}

#[tokio::test]
async fn referenced_text_blobs_rejects_an_undecodable_page_or_legacy_manifest_in_any_scope() {
    let rows = scopes().into_iter().flat_map(|scope| {
        [
            (scope, page_key(scope, root(1, 1, 1), 0)),
            (
                scope,
                crate::search::make_text_index_manifest_key_scoped(scope, "fts:garbage"),
            ),
        ]
    });
    for (scope, key) in rows {
        let raw = Db::open(DATABASE, Arc::new(InMemory::new())).await.unwrap();
        raw.put(&key, b"garbage").await.unwrap();
        let result = referenced_text_blobs(&raw).await;
        raw.close().await.unwrap();
        assert!(
            matches!(result, Err(HelixDbError::IndexCatalogCorruption(_))),
            "{scope:?} {key:02x?}: {result:?}"
        );
    }
}

fn source(store: &Arc<dyn ObjectStore>) -> HelixDbSource {
    HelixDbSource::ObjectStore {
        database: DATABASE.to_string(),
        store: Arc::clone(store),
    }
}

async fn write<S: traversal::TraversalState>(
    db: &HelixDB,
    scope: DataScope,
    statement: traversal::Traversal<S, traversal::WriteEnabled>,
) -> serde_json::Value {
    let request = QueryRequest::write(
        batch::write_batch()
            .var_as("out", statement)
            .returning(["out"]),
    );
    Box::pin(db.query_scoped(request, scope))
        .await
        .expect("write lands")
}

/// Creates an index in `scope` and waits for its operation to succeed.
async fn create_index(db: &HelixDB, scope: DataScope, spec: IndexSpec) {
    let receipt = write(db, scope, traversal::g().create_index_if_not_exists(spec)).await;
    let operation = receipt["out"]["operation_id"]
        .as_str()
        .expect("DDL returns its operation")
        .to_owned();
    tokio::time::timeout(Duration::from_secs(120), async {
        loop {
            let request = QueryRequest::read(
                batch::read_batch()
                    .var_as("status", traversal::g().get_index_operation(&operation))
                    .returning(["status"]),
            );
            let status = Box::pin(db.query_scoped(request, scope))
                .await
                .expect("status reads");
            match status["status"]["status"].as_str() {
                Some("queued" | "running") => tokio::time::sleep(Duration::from_millis(10)).await,
                Some("succeeded") => break,
                other => panic!("index operation ended {other:?}: {status}"),
            }
        }
    })
    .await
    .expect("index operation finishes");
}

async fn add_node(
    db: &HelixDB,
    scope: DataScope,
    label: &str,
    properties: Vec<(&str, PropertyInput)>,
) -> u64 {
    let created = write(db, scope, traversal::g().add_n(label, properties).id()).await;
    created["out"][0].as_u64().expect("node ID")
}

async fn checkpoint_reader(
    store: &Arc<dyn ObjectStore>,
    merge_operator: Option<Arc<dyn slatedb::MergeOperator + Send + Sync>>,
) -> DbReader {
    let checkpoint = slatedb::admin::Admin::builder(DATABASE, Arc::clone(store))
        .build()
        .create_detached_checkpoint(&slatedb::config::CheckpointOptions::default())
        .await
        .expect("checkpoint");
    let builder = DbReader::builder(DATABASE, Arc::clone(store))
        .with_reader_mode(DbReaderMode::Checkpoint(checkpoint.id));
    let builder = match merge_operator {
        Some(merge_operator) => builder.with_merge_operator(merge_operator),
        None => builder,
    };
    builder.build().await.expect("checkpoint reader opens")
}

async fn all_rows(
    read: &(impl slatedb::DbReadOps + Sync),
) -> Result<Vec<(Bytes, Bytes)>, slatedb::Error> {
    let mut rows = read.scan(..).await?;
    let mut all = Vec::new();
    while let Some(row) = rows.next().await? {
        all.push((row.key, row.value));
    }
    Ok(all)
}

#[tokio::test(flavor = "multi_thread")]
async fn backup_merge_operator_reads_a_checkpoint_as_a_helix_reader_does() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db = HelixDB::open(source(&store)).await.unwrap();
    create_index(
        &db,
        DataScope::LegacyUnscoped,
        IndexSpec::node_equality("Account", "tier"),
    )
    .await;
    let mut accounts = Vec::new();
    for position in 0..24_u64 {
        let tier = PropertyInput::from(format!("tier-{}", position % 3));
        accounts.push(
            add_node(
                &db,
                DataScope::LegacyUnscoped,
                "Account",
                vec![("tier", tier)],
            )
            .await,
        );
    }
    for pair in accounts.windows(2) {
        write(
            &db,
            DataScope::LegacyUnscoped,
            traversal::g()
                .n(NodeRef::id(pair[0]))
                .add_e(
                    "KNOWS",
                    NodeRef::id(pair[1]),
                    Vec::<(&str, PropertyInput)>::new(),
                )
                .id(),
        )
        .await;
    }
    db.flush_writer_memtable().await.unwrap();
    create_index(
        &db,
        DataScope::LegacyUnscoped,
        IndexSpec::node_text("Doc", "body", None::<String>),
    )
    .await;
    db.close().await.unwrap();
    // With publication paused, text writes leave their queue rows behind,
    // beside the edge and bitmap operands still in the WAL.
    let paused = crate::DbConfig::new().with_index_operation_queue_tuning(
        crate::config::IndexOperationQueueTuning::default().with_publication_paused_for_tests(),
    );
    let db = HelixDB::open_with_config(source(&store), paused)
        .await
        .unwrap();
    for text in ["queued alpha", "queued beta"] {
        add_node(
            &db,
            DataScope::LegacyUnscoped,
            "Doc",
            vec![("body", PropertyInput::from(text))],
        )
        .await;
    }
    for pair in accounts[..4].windows(2) {
        write(
            &db,
            DataScope::LegacyUnscoped,
            traversal::g()
                .n(NodeRef::id(pair[1]))
                .add_e(
                    "KNOWS",
                    NodeRef::id(pair[0]),
                    Vec::<(&str, PropertyInput)>::new(),
                )
                .id(),
        )
        .await;
    }
    db.close().await.unwrap();

    let helix = HelixDB::open_reader(source(&store)).await.unwrap();
    let HelixStorage::Reader(helix_reader) = helix.storage() else {
        panic!("open_reader opens a reader");
    };
    let expected = all_rows(helix_reader.as_ref()).await.unwrap();
    helix.close().await.unwrap();

    let raw = checkpoint_reader(&store, Some(super::merge_operator())).await;
    let found = all_rows(&raw).await.unwrap();
    raw.close().await.unwrap();
    assert_eq!(found.len(), expected.len());
    assert!(
        found == expected,
        "the checkpoint reads every row as Helix does"
    );

    // The store holds every kind of merge row, so the parity is not vacuous:
    // edges, label bitmaps, counters, equality bitmaps and queue rows.
    let logical_prefixes = found
        .iter()
        .filter_map(|(key, _)| {
            let (_, logical) = DataScope::split_physical_key(key).ok()?;
            Some(logical.iter().take(2).copied().collect::<Vec<_>>())
        })
        .collect::<BTreeSet<_>>();
    let has = |prefix: &[u8]| logical_prefixes.iter().any(|seen| seen.starts_with(prefix));
    for (what, prefix) in [
        ("edges", vec![0x00]),
        ("label bitmaps", vec![0x03]),
        ("counters", vec![0x05]),
        (
            "equality bitmaps",
            vec![
                ScopedKey::key_prefix(),
                RecordKind::SecondaryEqualityBitmap.as_u8(),
            ],
        ),
        (
            "queue rows",
            vec![
                ScopedKey::key_prefix(),
                RecordKind::IndexOperationQueue.as_u8(),
            ],
        ),
    ] {
        assert!(has(&prefix), "the store holds {what}: {logical_prefixes:?}");
    }
    // And a reader without the operator cannot resolve them.
    let bare = checkpoint_reader(&store, None).await;
    let unresolved = all_rows(&bare).await;
    bare.close().await.unwrap();
    assert!(
        unresolved.is_err(),
        "merge rows need the operator to resolve"
    );
}

/// One text search: in `scope`, the `label` nodes whose body matches `word`,
/// within the tenant property value `tenant` if the index has one.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Search {
    scope: DataScope,
    label: &'static str,
    word: &'static str,
    tenant: Option<&'static str>,
}

/// IDs of the nodes `search` matches, or the error the search failed with.
async fn text_hits(db: &HelixDB, search: &Search) -> Result<Vec<u64>, String> {
    let request = QueryRequest::read(
        batch::read_batch()
            .var_as(
                "ids",
                traversal::g()
                    .text_search_nodes(
                        search.label,
                        "body",
                        search.word,
                        32,
                        search.tenant.map(PropertyValue::from),
                    )
                    .id(),
            )
            .returning(["ids"]),
    );
    let response = Box::pin(db.query_scoped(request, search.scope))
        .await
        .map_err(|error| error.to_string())?;
    let mut ids = response["ids"]
        .as_array()
        .ok_or_else(|| format!("no ID array: {response}"))?
        .iter()
        .map(|id| id.as_u64().ok_or_else(|| format!("not an ID: {id}")))
        .collect::<Result<Vec<_>, _>>()?;
    ids.sort_unstable();
    Ok(ids)
}

/// A copy of every object in `store` except the text blobs not in `keep`.
async fn restore_copy(
    store: &Arc<dyn ObjectStore>,
    keep: &BTreeSet<BlobRef>,
) -> Arc<dyn ObjectStore> {
    use futures::TryStreamExt as _;
    let blob_dir = format!("{DATABASE}/fts/blobs/");
    let kept = keep
        .iter()
        .map(|blob| text_blob_key(DATABASE, blob))
        .collect::<BTreeSet<_>>();
    let objects: Vec<_> = store.list(None).try_collect().await.unwrap();
    let restored: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    for object in objects {
        if object.location.as_ref().starts_with(&blob_dir) && !kept.contains(&object.location) {
            continue;
        }
        let bytes = store
            .get(&object.location)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        restored.put(&object.location, bytes.into()).await.unwrap();
    }
    restored
}

/// The direction that loses data: a restore that copies the store's rows and
/// only the blobs `referenced_text_blobs` names must answer every text search
/// as the source did. The source has an unscoped index, a property-tenant
/// index (unscoped namespace) and the same index in two physical tenant
/// namespaces (rows under tenant envelopes, found by the skip-scan), with
/// documents from the build and from Active mutations after it (each uploads
/// its own split). A blob-bearing row kind or a tenant namespace the function
/// missed would leave a restored search failing or short.
#[tokio::test(flavor = "multi_thread")]
async fn referenced_text_blobs_are_all_a_restore_needs_to_answer_every_text_search() {
    use futures::TryStreamExt as _;
    const UNSCOPED: DataScope = DataScope::LegacyUnscoped;
    let tenants = ["01HZX3K7Q5M8N2P4R6T8V0W2Y4", "01JA9B7C5D3E1F0G2H4J6K8M0N"]
        .map(|ulid| DataScope::Tenant(TenantId::from_ulid_str(ulid).expect("valid ULID")));
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db = HelixDB::open(source(&store)).await.unwrap();
    let mut expected = BTreeMap::<Search, Vec<u64>>::new();
    // Writes one document and records the search that must find it.
    let mut add = async |search: Search| {
        let mut properties = vec![("body", PropertyInput::from(search.word))];
        properties.extend(
            search
                .tenant
                .map(|tenant| ("tenant", PropertyInput::from(tenant))),
        );
        let id = add_node(&db, search.scope, search.label, properties).await;
        expected.entry(search).or_default().push(id);
    };
    let doc = |word| Search {
        scope: UNSCOPED,
        label: "Doc",
        word,
        tenant: None,
    };
    let note = |word, tenant| Search {
        scope: UNSCOPED,
        label: "Note",
        word,
        tenant: Some(tenant),
    };
    let page = |scope, word| Search {
        scope,
        label: "Page",
        word,
        tenant: None,
    };
    for search in [
        doc("alpha"),
        doc("beta"),
        doc("gamma"),
        note("iota", "t1"),
        note("kappa", "t2"),
        page(tenants[0], "rho"),
        page(tenants[0], "omega"),
        page(tenants[1], "sigma"),
        page(tenants[1], "omega"),
    ] {
        add(search).await;
    }
    create_index(
        &db,
        UNSCOPED,
        IndexSpec::node_text("Doc", "body", None::<String>),
    )
    .await;
    create_index(
        &db,
        UNSCOPED,
        IndexSpec::node_text("Note", "body", Some("tenant")),
    )
    .await;
    for tenant in tenants {
        create_index(
            &db,
            tenant,
            IndexSpec::node_text("Page", "body", None::<String>),
        )
        .await;
    }
    let built: BTreeSet<_> = store
        .list(Some(&ObjectStorePath::from(format!(
            "{DATABASE}/fts/blobs"
        ))))
        .map_ok(|object| object.location)
        .try_collect()
        .await
        .unwrap();
    for search in [
        doc("delta"),
        doc("epsilon"),
        doc("zeta"),
        doc("eta"),
        doc("theta"),
        note("lambda", "t1"),
        note("mu", "t2"),
        note("nu", "t1"),
        page(tenants[0], "tau"),
        page(tenants[0], "psi"),
        page(tenants[1], "upsilon"),
        page(tenants[1], "psi"),
    ] {
        add(search).await;
    }
    // Each tenant namespace sees only its own documents: the other tenant's
    // words find nothing, and shared words only the namespace's own document.
    for (scope, word) in tenants
        .into_iter()
        .flat_map(|scope| ["rho", "sigma", "tau", "upsilon"].map(|word| (scope, word)))
    {
        expected.entry(page(scope, word)).or_default();
    }
    for (search, ids) in &expected {
        assert_eq!(&text_hits(&db, search).await.unwrap(), ids, "{search:?}");
    }
    db.close().await.unwrap();
    let uploaded: BTreeMap<_, _> = store
        .list(Some(&ObjectStorePath::from(format!(
            "{DATABASE}/fts/blobs"
        ))))
        .map_ok(|object| (object.location, object.size))
        .try_collect()
        .await
        .unwrap();
    assert!(
        uploaded.keys().any(|location| !built.contains(location)),
        "Active mutations after the build upload splits of their own"
    );

    let reader = DbReader::builder(DATABASE, Arc::clone(&store))
        .with_merge_operator(super::merge_operator())
        .build()
        .await
        .unwrap();
    let blobs = referenced_text_blobs(&reader).await.unwrap();
    // The blobs rows under tenant envelopes name: the skip-scan's share.
    let mut tenant_rows = reader
        .scan([TENANT_KEY_PREFIX]..[TENANT_KEY_PREFIX + 1])
        .await
        .unwrap();
    let mut tenant_blobs = BTreeMap::<DataScope, BTreeSet<BlobRef>>::new();
    while let Some(row) = tenant_rows.next().await.unwrap() {
        let (scope, _) = DataScope::split_physical_key(&row.key).unwrap();
        let refs = text_blob_refs(&row.key, &value(row.value)).unwrap();
        tenant_blobs.entry(scope).or_default().extend(refs);
    }
    reader.close().await.unwrap();
    for tenant in tenants {
        let own = tenant_blobs.get(&tenant).map_or(0, BTreeSet::len);
        assert!(own >= 2, "{tenant:?} holds its build and mutation splits");
    }
    let tenant_blobs = tenant_blobs
        .into_values()
        .flatten()
        .collect::<BTreeSet<_>>();
    assert!(tenant_blobs.is_subset(&blobs));
    for blob in &blobs {
        assert_eq!(
            uploaded.get(&text_blob_key(DATABASE, blob)),
            Some(&blob.size()),
            "{blob:?} was uploaded at its key with its size"
        );
    }

    let restored = HelixDB::open_reader(source(&restore_copy(&store, &blobs).await))
        .await
        .unwrap();
    for (search, ids) in &expected {
        assert_eq!(
            text_hits(&restored, search).await.as_ref(),
            Ok(ids),
            "{search:?} after a restore of the referenced blobs"
        );
    }
    restored.close().await.unwrap();

    // Controls: the searches do read blobs, so a restore without them fails,
    // and the tenant namespaces' searches need the blobs only their rows name.
    let found = |search: &Search| !expected[search].is_empty();
    let unscoped_blobs = blobs
        .difference(&tenant_blobs)
        .copied()
        .collect::<BTreeSet<_>>();
    for (keep, scopes) in [
        (BTreeSet::new(), vec![UNSCOPED, tenants[0], tenants[1]]),
        (unscoped_blobs, vec![tenants[0], tenants[1]]),
    ] {
        let partial = HelixDB::open_reader(source(&restore_copy(&store, &keep).await))
            .await
            .unwrap();
        for (search, ids) in expected
            .iter()
            .filter(|(search, _)| found(search) && scopes.contains(&search.scope))
        {
            assert_ne!(
                text_hits(&partial, search).await.as_ref(),
                Ok(ids),
                "{search:?} needs its blob ({} kept)",
                keep.len()
            );
        }
        partial.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn storage_version_tracks_bootstrap_and_unique_edge_indexes() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let empty = Db::open(DATABASE, Arc::clone(&store)).await.unwrap();
    assert_eq!(storage_version(&empty).await.unwrap(), None);
    empty.close().await.unwrap();

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db = HelixDB::open(source(&store)).await.unwrap();
    let HelixStorage::Writer(writer) = db.storage() else {
        panic!("open opens a writer");
    };
    assert_eq!(
        storage_version(writer.db.as_ref()).await.unwrap(),
        Some(StorageVersion::CURRENT)
    );
    create_index(
        &db,
        DataScope::LegacyUnscoped,
        IndexSpec::edge_unique_equality("PAID", "eventId"),
    )
    .await;
    db.close().await.unwrap();
    let reader = DbReader::builder(DATABASE, Arc::clone(&store))
        .with_merge_operator(super::merge_operator())
        .build()
        .await
        .unwrap();
    let version = storage_version(&reader).await.unwrap();
    reader.close().await.unwrap();
    assert_eq!(version, Some(StorageVersion::MAX_SUPPORTED));
    assert_eq!(version.map(|version| version.get().get()), Some(0x000A));
}

#[tokio::test]
async fn storage_version_rejects_a_corrupt_row() {
    let key = ManagedIndexKey::Global {
        kind: GlobalKey::StorageVersion,
    }
    .to_bytes();
    let wrong_kind = ManagedIndexKey::Global {
        kind: GlobalKey::LogicalIndexIdWatermark,
    }
    .to_bytes();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db = HelixDB::open(source(&store)).await.unwrap();
    let HelixStorage::Writer(writer) = db.storage() else {
        panic!("open opens a writer");
    };
    // Another global row's value: decodes, but is not a storage version.
    let other = writer
        .db
        .get(&wrong_kind)
        .await
        .unwrap()
        .expect("bootstrap writes the index ID watermark");
    db.close().await.unwrap();

    for corrupt in [Bytes::from_static(b"\xFF\xFF"), Bytes::new(), other] {
        let raw = Db::open(DATABASE, Arc::clone(&store)).await.unwrap();
        raw.put(&key, &corrupt).await.unwrap();
        let result = storage_version(&raw).await;
        raw.close().await.unwrap();
        assert!(result.is_err(), "{corrupt:02x?}: {result:?}");
    }
}
