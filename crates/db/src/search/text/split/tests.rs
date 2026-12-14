use super::*;

#[test]
fn split_reference_layout_counts_the_complete_frozen_trailer() {
    assert!(split_reference_layout_is_exact(80, 16, 4, 128));
    assert!(!split_reference_layout_is_exact(80, 16, 4, 127));
    assert!(!split_reference_layout_is_exact(80, 16, 4, 116));
    assert!(!split_reference_layout_is_exact(
        u64::MAX,
        u32::MAX,
        u32::MAX,
        u64::MAX,
    ));
}
use crate::search::text::{TextBlobRef, TextSplitRef};
use std::panic::{catch_unwind, AssertUnwindSafe};
use tantivy::schema::{IndexRecordOption, NumericOptions, Schema, TextFieldIndexing, TextOptions};
use tantivy::{doc, Index};

fn synthetic_split_bytes(
    body: &[u8],
    footer: TextSplitFooterData,
    hotcache: &[u8],
) -> (Vec<u8>, TextSplitRef) {
    let footer_bytes = serde_json::to_vec(&footer).expect("encode footer");
    let footer_len = u32::try_from(footer_bytes.len()).expect("footer fits");
    let hotcache_len = u32::try_from(hotcache.len()).expect("hotcache fits");
    let footer_offset = body.len() as u64;
    let mut bytes = body.to_vec();
    bytes.extend_from_slice(&footer_bytes);
    bytes.extend_from_slice(&footer_len.to_le_bytes());
    bytes.extend_from_slice(hotcache);
    bytes.extend_from_slice(&hotcache_len.to_le_bytes());
    bytes.extend_from_slice(&SPLIT_TRAILER_MAGIC);
    bytes.extend_from_slice(&SPLIT_TRAILER_VERSION.to_le_bytes());
    bytes.extend_from_slice(&footer_offset.to_le_bytes());

    let total_size_bytes = bytes.len() as u64;
    (
        bytes,
        TextSplitRef {
            blob: TextBlobRef {
                sha256: [7u8; 32],
                size_bytes: total_size_bytes,
            },
            footer_offset,
            footer_len,
            hotcache_len,
            total_size_bytes,
        },
    )
}

fn synthetic_footer() -> TextSplitFooterData {
    TextSplitFooterData {
        version: SPLIT_TRAILER_VERSION,
        files: BTreeMap::from([
            (
                META_JSON_FILE.to_string(),
                TextSplitFooterEntry {
                    start: 0,
                    end: 4,
                    size_bytes: 4,
                },
            ),
            (
                "segment.term".to_string(),
                TextSplitFooterEntry {
                    start: 4,
                    end: 8,
                    size_bytes: 4,
                },
            ),
        ]),
    }
}

fn build_valid_tantivy_dir(dir: &Path) {
    let mut schema_builder = Schema::builder();
    let entity_id = schema_builder.add_u64_field("entity_id", NumericOptions::default().set_fast());
    let body = schema_builder.add_text_field(
        "body",
        TextOptions::default().set_indexing_options(
            TextFieldIndexing::default()
                .set_tokenizer("default")
                .set_index_option(IndexRecordOption::WithFreqs),
        ),
    );
    let schema = schema_builder.build();
    let index = Index::create_in_dir(dir, schema).expect("create index");
    let mut writer = index.writer(15_000_000).expect("writer");
    writer
        .add_document(doc!(entity_id => 1u64, body => "hello split"))
        .expect("add doc");
    writer.commit().expect("commit");
}

#[test]
fn split_bundle_roundtrips_internal_files() {
    let dir = tempfile::tempdir().expect("tempdir");
    build_valid_tantivy_dir(dir.path());

    let built = build_split_bundle(dir.path()).expect("build split");
    let split = open_split_directory_from_bytes(built.bytes).expect("open split dir");

    assert!(split
        .exists(Path::new(META_JSON_FILE))
        .expect("meta exists"));
    assert!(!split
        .atomic_read(Path::new(META_JSON_FILE))
        .expect("read meta")
        .is_empty());
}

#[test]
fn split_bundle_build_reports_directory_file_and_index_errors() {
    let missing = tempfile::tempdir().unwrap().path().join("missing");
    assert!(build_split_bundle(&missing)
        .err()
        .expect("missing directory fails")
        .to_string()
        .contains("failed to list Tantivy files"));

    let invalid_file = tempfile::NamedTempFile::new().unwrap();
    assert!(build_split_bundle(invalid_file.path())
        .err()
        .expect("file path fails")
        .to_string()
        .contains("failed to list Tantivy files"));

    let unreadable = tempfile::tempdir().unwrap();
    std::fs::write(unreadable.path().join(META_JSON_FILE), b"{}").unwrap();
    std::fs::create_dir(unreadable.path().join("invalid.term")).unwrap();
    assert!(build_split_bundle(unreadable.path())
        .err()
        .expect("directory entry fails")
        .to_string()
        .contains("failed to read Tantivy file 'invalid.term'"));

    let not_an_index = tempfile::tempdir().unwrap();
    std::fs::write(not_an_index.path().join(META_JSON_FILE), b"{}").unwrap();
    assert!(build_split_bundle(not_an_index.path())
        .err()
        .expect("non-index directory fails")
        .to_string()
        .contains("failed to open Tantivy index"));
}

#[test]
fn split_bundle_file_roundtrips_internal_files() {
    let dir = tempfile::tempdir().expect("tempdir");
    build_valid_tantivy_dir(dir.path());

    assert!(open_split_directory_from_file(&dir.path().join("missing"))
        .expect_err("missing split fails")
        .to_string()
        .contains("failed to open text split bundle"));

    let built = build_split_bundle(dir.path()).expect("build split");
    let split_path = dir.path().join("generation.split");
    std::fs::write(&split_path, built.bytes).expect("write split file");

    let split = open_split_directory_from_file(&split_path).expect("open split dir");
    assert!(!split
        .atomic_read(Path::new(META_JSON_FILE))
        .expect("read meta")
        .is_empty());

    // A mapped bundle reads exactly the same files.
    let mapped = map_split_directory_from_file(&split_path).expect("map split dir");
    assert_eq!(
        mapped
            .atomic_read(Path::new(META_JSON_FILE))
            .expect("read meta"),
        split
            .atomic_read(Path::new(META_JSON_FILE))
            .expect("read meta")
    );
    let index = tantivy::Index::open(mapped).expect("open mapped index");
    assert_eq!(
        index.searchable_segment_ids().expect("segments"),
        tantivy::Index::open(split)
            .expect("open index")
            .searchable_segment_ids()
            .expect("segments")
    );
    assert!(map_split_directory_from_file(&dir.path().join("missing"))
        .expect_err("missing split fails")
        .to_string()
        .contains("failed to open text split bundle"));
}

#[test]
fn decode_split_footer_rejects_malformed_and_unsupported_payloads() {
    let malformed = decode_split_footer_bytes(b"{").expect_err("malformed footer");
    assert!(malformed
        .to_string()
        .contains("failed to decode text split footer"));

    let unsupported = serde_json::to_vec(&TextSplitFooterData {
        version: SPLIT_TRAILER_VERSION + 1,
        files: BTreeMap::new(),
    })
    .expect("encode footer");
    let err = decode_split_footer_bytes(&unsupported).expect_err("unsupported version");
    assert!(err
        .to_string()
        .contains("unsupported text split footer version"));
}

#[test]
fn split_metadata_rejects_invalid_trailers_and_offsets() {
    let (bytes, _) = synthetic_split_bytes(b"metaterm", synthetic_footer(), b"hot");

    let too_small =
        open_split_directory_from_bytes(vec![0; SPLIT_TRAILER_LEN]).expect_err("too small");
    assert!(too_small.to_string().contains("too small"));

    let mut bad_magic = bytes.clone();
    let magic_start = bad_magic.len() - SPLIT_TRAILER_LEN;
    bad_magic[magic_start] = b'X';
    let err = open_split_directory_from_bytes(bad_magic).expect_err("bad magic");
    assert!(err.to_string().contains("trailer magic mismatch"));

    let mut bad_version = bytes.clone();
    let version_start = bad_version.len() - SPLIT_TRAILER_LEN + SPLIT_TRAILER_MAGIC.len();
    bad_version[version_start..version_start + std::mem::size_of::<u32>()]
        .copy_from_slice(&(SPLIT_TRAILER_VERSION + 1).to_le_bytes());
    let err = open_split_directory_from_bytes(bad_version).expect_err("bad version");
    assert!(err
        .to_string()
        .contains("unsupported text split trailer version"));

    let mut bad_footer_offset = bytes;
    let footer_offset_start = bad_footer_offset.len() - std::mem::size_of::<u64>();
    bad_footer_offset[footer_offset_start..footer_offset_start + std::mem::size_of::<u64>()]
        .copy_from_slice(&99u64.to_le_bytes());
    let err = open_split_directory_from_bytes(bad_footer_offset).expect_err("bad footer offset");
    assert!(err
        .to_string()
        .contains("does not match computed footer start"));

    let (bytes, _) = synthetic_split_bytes(b"metaterm", synthetic_footer(), b"hot");
    let mut excessive_hotcache = bytes.clone();
    let hotcache_len_start =
        excessive_hotcache.len() - SPLIT_TRAILER_LEN - std::mem::size_of::<u32>();
    excessive_hotcache[hotcache_len_start..hotcache_len_start + std::mem::size_of::<u32>()]
        .copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(open_split_directory_from_bytes(excessive_hotcache)
        .unwrap_err()
        .to_string()
        .contains("hotcache exceeds file size"));

    let mut excessive_footer = bytes;
    let hotcache_len_start =
        excessive_footer.len() - SPLIT_TRAILER_LEN - std::mem::size_of::<u32>();
    let footer_len_start = hotcache_len_start - 3 - std::mem::size_of::<u32>();
    excessive_footer[footer_len_start..footer_len_start + std::mem::size_of::<u32>()]
        .copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(open_split_directory_from_bytes(excessive_footer)
        .unwrap_err()
        .to_string()
        .contains("footer exceeds file size"));
}

#[test]
fn footer_cache_entry_decodes_and_validates_payload_metadata() {
    let (bytes, split_ref) = synthetic_split_bytes(b"metaterm", synthetic_footer(), b"hot");
    let payload = &bytes[split_ref.footer_offset as usize..split_ref.total_size_bytes as usize];
    let decoded =
        decode_footer_cache_entry_bytes(payload, &split_ref).expect("decode footer cache");

    assert_eq!(decoded.hotcache_bytes.as_ref(), b"hot");
    assert!(decoded.footer.files.contains_key(META_JSON_FILE));

    let wrong_len_ref = TextSplitRef {
        footer_len: split_ref.footer_len + 1,
        ..split_ref.clone()
    };
    let err = decode_footer_cache_entry_bytes(payload, &wrong_len_ref)
        .err()
        .expect("wrong payload length");
    assert!(err.to_string().contains("payload has length"));

    let mut wrong_stored_footer_len = payload.to_vec();
    wrong_stored_footer_len
        [split_ref.footer_len as usize..split_ref.footer_len as usize + std::mem::size_of::<u32>()]
        .copy_from_slice(&(split_ref.footer_len + 1).to_le_bytes());
    let err = decode_footer_cache_entry_bytes(&wrong_stored_footer_len, &split_ref)
        .err()
        .expect("wrong stored footer length");
    assert!(err.to_string().contains("stored footer length"));

    let mut wrong_trailer_offset = payload.to_vec();
    let offset_start = wrong_trailer_offset.len() - std::mem::size_of::<u64>();
    wrong_trailer_offset[offset_start..offset_start + std::mem::size_of::<u64>()]
        .copy_from_slice(&(split_ref.footer_offset + 1).to_le_bytes());
    let err = decode_footer_cache_entry_bytes(&wrong_trailer_offset, &split_ref)
        .err()
        .expect("wrong trailer footer offset");
    assert!(err.to_string().contains("trailer footer offset"));

    let hotcache_start = split_ref.footer_len as usize + std::mem::size_of::<u32>();
    let hotcache_end = hotcache_start + split_ref.hotcache_len as usize;
    let mut wrong_stored_hotcache_len = payload.to_vec();
    wrong_stored_hotcache_len[hotcache_end..hotcache_end + std::mem::size_of::<u32>()]
        .copy_from_slice(&(split_ref.hotcache_len + 1).to_le_bytes());
    assert!(
        decode_footer_cache_entry_bytes(&wrong_stored_hotcache_len, &split_ref)
            .err()
            .expect("wrong stored hotcache length fails")
            .to_string()
            .contains("stored hotcache length")
    );

    let trailer_start = hotcache_end + std::mem::size_of::<u32>();
    let mut wrong_magic = payload.to_vec();
    wrong_magic[trailer_start] = b'X';
    assert!(decode_footer_cache_entry_bytes(&wrong_magic, &split_ref)
        .err()
        .expect("wrong footer cache magic fails")
        .to_string()
        .contains("trailer magic mismatch"));

    let mut wrong_version = payload.to_vec();
    let version_start = trailer_start + SPLIT_TRAILER_MAGIC.len();
    wrong_version[version_start..version_start + std::mem::size_of::<u32>()]
        .copy_from_slice(&(SPLIT_TRAILER_VERSION + 1).to_le_bytes());
    assert!(decode_footer_cache_entry_bytes(&wrong_version, &split_ref)
        .err()
        .expect("wrong footer cache version fails")
        .to_string()
        .contains("unsupported text split trailer version"));
}

#[tokio::test]
async fn local_split_file_handle_enforces_range_bounds() {
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), b"abcd").unwrap();
    let file = File::open(file.path()).unwrap();

    assert_eq!(read_local_range(&file, 2..2).unwrap(), Vec::<u8>::new());
    assert_eq!(read_local_range(&file, 1..3).unwrap(), b"bc");
    assert!(read_local_range(&file, 0..5).is_err());

    let handle = LocalSplitFileHandle::new(file).unwrap();
    assert_eq!(handle.len(), 4);
    assert_eq!(handle.read_bytes(1..3).unwrap().as_slice(), b"bc");
    assert_eq!(
        handle.read_bytes_async(2..4).await.unwrap().as_slice(),
        b"cd"
    );
    assert_eq!(
        handle.read_bytes(0..5).unwrap_err().kind(),
        io::ErrorKind::UnexpectedEof
    );
}

#[test]
fn text_split_directory_exposes_files_and_read_only_methods() {
    let (bytes, _) = synthetic_split_bytes(b"metaterm", synthetic_footer(), b"hot");
    let split = open_split_directory_from_bytes(bytes).expect("open split");

    assert!(split.exists(Path::new(META_JSON_FILE)).expect("exists"));
    assert!(!split.exists(Path::new("missing")).expect("missing"));
    assert_eq!(
        split
            .atomic_read(Path::new("segment.term"))
            .expect("read segment"),
        b"term"
    );
    assert!(matches!(
        split.open_read(Path::new("missing")),
        Err(OpenReadError::FileDoesNotExist(_))
    ));
    assert_eq!(
        split
            .get_file_handle(Path::new("segment.term"))
            .unwrap()
            .read_bytes(1..3)
            .unwrap()
            .as_slice(),
        b"er"
    );

    let _watch = split
        .watch(tantivy::directory::WatchCallback::new(|| {}))
        .expect("watch");
    let lock = tantivy::directory::Lock {
        filepath: Path::new("split.lock").to_path_buf(),
        is_blocking: false,
    };
    let _guard = split.acquire_lock(&lock).expect("lock");

    assert!(catch_unwind(AssertUnwindSafe(|| {
        let _ = split.delete(Path::new("segment.term"));
    }))
    .is_err());
    assert!(catch_unwind(AssertUnwindSafe(|| {
        let _ = split.open_write(Path::new("segment.term"));
    }))
    .is_err());
    assert!(catch_unwind(AssertUnwindSafe(|| {
        let _ = split.atomic_write(Path::new("segment.term"), b"new");
    }))
    .is_err());
    assert!(catch_unwind(AssertUnwindSafe(|| {
        let _ = split.sync_directory();
    }))
    .is_err());
}
