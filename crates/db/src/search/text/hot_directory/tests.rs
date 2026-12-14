use super::{
    write_hotcache, HotDirectory, HotDirectoryMeta, SliceCacheIndex, SliceCacheIndexEntry,
    StaticDirectoryCache, StaticDirectoryCacheBuilder, StaticSliceCache, StaticSliceCacheBuilder,
};
use crate::error::HelixDbError;
use std::collections::HashMap;
use std::io::{self, Write};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tantivy::directory::{MmapDirectory, OwnedBytes, RamDirectory, WatchCallback};
use tantivy::schema::{IndexRecordOption, NumericOptions, Schema, TextFieldIndexing, TextOptions};
use tantivy::{doc, Directory, Index};

struct FailingWriter {
    writes_before_error: usize,
    fail_flush: bool,
}

impl Write for FailingWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.writes_before_error == 0 {
            return Err(io::Error::other("injected write failure"));
        }
        self.writes_before_error -= 1;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.fail_flush {
            Err(io::Error::other("injected flush failure"))
        } else {
            Ok(())
        }
    }
}

#[test]
fn static_slice_cache_supports_subranges() -> Result<(), HelixDbError> {
    let mut builder = StaticSliceCacheBuilder::new(10);
    builder.add_bytes(b"abc", 2);
    builder.add_bytes(b"def", 5);
    let cache = super::StaticSliceCache::open(OwnedBytes::new(builder.flush()?))?;
    assert_eq!(cache.try_read_bytes(3..7).unwrap().as_slice(), b"bcde");
    Ok(())
}

#[test]
fn hot_directory_uses_cached_file_bytes() -> Result<(), HelixDbError> {
    let directory = RamDirectory::default();
    directory
        .atomic_write(Path::new("meta.json"), b"meta")
        .map_err(|err| HelixDbError::Config(err.to_string()))?;
    let mut cache_builder = super::StaticDirectoryCacheBuilder::default();
    cache_builder
        .add_file(Path::new("meta.json"), 4)
        .add_bytes(b"meta", 0);
    let mut hotcache = Vec::new();
    cache_builder.write(&mut hotcache)?;
    let hot_directory = HotDirectory::open(Arc::new(directory), &hotcache)?;
    assert_eq!(
        hot_directory.atomic_read(Path::new("meta.json")).unwrap(),
        b"meta"
    );
    Ok(())
}

#[test]
fn hotcache_open_and_builder_reject_malformed_payloads() {
    assert!(
        super::StaticDirectoryCache::open(OwnedBytes::new(vec![1, 2, 3]))
            .expect_err("short directory payload")
            .to_string()
            .contains("hotcache payload is too short")
    );
    assert!(
        super::StaticSliceCache::open(OwnedBytes::new(vec![1, 2, 3]))
            .expect_err("short slice payload")
            .to_string()
            .contains("hotcache slice payload is too short")
    );

    let mut builder = StaticSliceCacheBuilder::new(10);
    builder.add_bytes(b"abc", 0);
    builder.add_bytes(b"def", 2);
    assert!(builder
        .flush()
        .expect_err("overlapping slices fail")
        .to_string()
        .contains("overlapping slices"));

    assert!(
        StaticDirectoryCache::open(OwnedBytes::new(vec![1, 0, 0, 0]))
            .expect_err("metadata beyond payload fails")
            .to_string()
            .contains("metadata exceeds payload size")
    );
    assert!(
        StaticDirectoryCache::open(OwnedBytes::new(vec![1, 0, 0, 0, 0xff]))
            .expect_err("invalid metadata fails")
            .to_string()
            .contains("failed to decode hotcache meta")
    );

    let mut invalid_payload_len = vec![0; std::mem::size_of::<u64>()];
    invalid_payload_len.copy_from_slice(&1_u64.to_le_bytes());
    assert!(StaticSliceCache::open(OwnedBytes::new(invalid_payload_len))
        .expect_err("invalid payload length fails")
        .to_string()
        .contains("payload length is invalid"));
    let mut invalid_index = vec![0xff];
    invalid_index.extend_from_slice(&0_u64.to_le_bytes());
    assert!(StaticSliceCache::open(OwnedBytes::new(invalid_index))
        .expect_err("invalid index fails")
        .to_string()
        .contains("failed to decode hotcache slice index"));

    let meta = HotDirectoryMeta {
        file_lengths: HashMap::from([(PathBuf::from("segment.term"), 3)]),
        slice_offsets: vec![(PathBuf::from("segment.term"), 0)],
    };
    let meta_bytes = bincode::serialize(&meta).unwrap();
    let mut invalid_nested_cache = (meta_bytes.len() as u32).to_le_bytes().to_vec();
    invalid_nested_cache.extend_from_slice(&meta_bytes);
    invalid_nested_cache.extend_from_slice(&[1, 2, 3]);
    assert!(
        StaticDirectoryCache::open(OwnedBytes::new(invalid_nested_cache))
            .expect_err("invalid nested slice fails")
            .to_string()
            .contains("hotcache slice payload is too short")
    );
}

#[test]
fn static_cache_indexes_cover_empty_missing_and_disjoint_ranges() {
    let index = SliceCacheIndex {
        total_len: 12,
        slices: vec![
            SliceCacheIndexEntry {
                start: 2,
                stop: 5,
                addr: 0,
            },
            SliceCacheIndexEntry {
                start: 8,
                stop: 10,
                addr: 3,
            },
        ],
    };
    assert!(!index.is_complete());
    assert_eq!(index.get(2..5), Some(0));
    assert_eq!(index.get(3..5), Some(1));
    assert_eq!(index.get(0..1), None);
    assert_eq!(index.get(4..6), None);

    let mut builder = StaticSliceCacheBuilder::new(12);
    builder.add_bytes(b"abc", 2);
    builder.add_bytes(b"de", 8);
    let cache = StaticSliceCache::open(OwnedBytes::new(builder.flush().unwrap())).unwrap();
    assert_eq!(cache.try_read_bytes(4..4).unwrap().as_slice(), b"");
    assert!(cache.try_read_bytes(5..8).is_none());
    assert!(cache.try_read_all().is_none());

    let directory_cache = StaticDirectoryCache {
        file_lengths: HashMap::new(),
        slices: HashMap::new(),
    };
    assert_eq!(
        directory_cache
            .get_slice(Path::new("missing"))
            .try_read_bytes(0..0)
            .unwrap()
            .as_slice(),
        b""
    );
}

#[test]
fn hotcache_builder_maps_each_output_failure() {
    for (writes_before_error, expected) in [
        (0, "failed to write hotcache meta len"),
        (1, "failed to write hotcache meta"),
        (2, "failed to write hotcache payload"),
    ] {
        let mut builder = StaticDirectoryCacheBuilder::default();
        builder
            .add_file(Path::new("segment.term"), 3)
            .add_bytes(b"abc", 0);
        let mut writer = FailingWriter {
            writes_before_error,
            fail_flush: false,
        };
        assert!(builder
            .write(&mut writer)
            .unwrap_err()
            .to_string()
            .contains(expected));
    }

    let mut builder = StaticDirectoryCacheBuilder::default();
    builder
        .add_file(Path::new("segment.term"), 3)
        .add_bytes(b"abc", 0);
    let mut writer = FailingWriter {
        writes_before_error: 3,
        fail_flush: true,
    };
    assert!(builder
        .write(&mut writer)
        .unwrap_err()
        .to_string()
        .contains("failed to flush hotcache bytes"));
}

#[test]
fn write_hotcache_roundtrips_a_real_tantivy_index() {
    let dir = tempfile::tempdir().unwrap();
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
    let index = Index::create_in_dir(dir.path(), schema_builder.build()).unwrap();
    let mut writer = index.writer(15_000_000).unwrap();
    writer
        .add_document(doc!(entity_id => 1_u64, body => "hello hotcache"))
        .unwrap();
    writer.commit().unwrap();
    drop(writer);
    drop(index);

    let directory = MmapDirectory::open(dir.path()).unwrap();
    let mut hotcache = Vec::new();
    write_hotcache(directory.clone(), &mut hotcache).unwrap();
    assert!(!hotcache.is_empty());

    let hot_directory = HotDirectory::open(Arc::new(directory), &hotcache).unwrap();
    let index = Index::open(hot_directory).unwrap();
    let reader = index.reader().unwrap();
    assert_eq!(reader.searcher().num_docs(), 1);
}

#[test]
fn write_hotcache_rejects_a_non_index_directory() {
    let error = write_hotcache(RamDirectory::default(), &mut Vec::new()).unwrap_err();
    assert!(error.to_string().contains("failed to open Tantivy index"));
}

#[tokio::test]
async fn hot_directory_falls_back_for_uncached_ranges_and_supports_directory_methods(
) -> Result<(), Box<dyn std::error::Error>> {
    let directory = RamDirectory::default();
    directory.atomic_write(Path::new("segment.term"), b"abcdefghij")?;
    let mut cache_builder = super::StaticDirectoryCacheBuilder::default();
    cache_builder
        .add_file(Path::new("segment.term"), 10)
        .add_bytes(b"cde", 2);
    let mut hotcache = Vec::new();
    cache_builder.write(&mut hotcache)?;
    let hot_directory = HotDirectory::open(Arc::new(directory), &hotcache)?;

    assert!(hot_directory.exists(Path::new("segment.term"))?);
    assert!(!hot_directory.exists(Path::new("missing"))?);
    assert!(matches!(
        hot_directory.get_file_handle(Path::new("missing")),
        Err(tantivy::directory::error::OpenReadError::FileDoesNotExist(
            _
        ))
    ));

    let handle = hot_directory.get_file_handle(Path::new("segment.term"))?;
    assert_eq!(handle.len(), 10);
    assert_eq!(handle.read_bytes(2..5)?.as_slice(), b"cde");
    assert_eq!(handle.read_bytes(4..4)?.as_slice(), b"");
    assert_eq!(handle.read_bytes(0..2)?.as_slice(), b"ab");
    assert_eq!(handle.read_bytes_async(4..4).await?.as_slice(), b"");
    assert_eq!(handle.read_bytes_async(5..8).await?.as_slice(), b"fgh");
    assert_eq!(
        hot_directory
            .open_read(Path::new("segment.term"))?
            .read_bytes()?
            .as_slice(),
        b"abcdefghij"
    );
    assert_eq!(
        hot_directory
            .atomic_read(Path::new("segment.term"))?
            .as_slice(),
        b"abcdefghij"
    );

    let _watch = hot_directory
        .watch(WatchCallback::new(|| {}))
        .expect("watch succeeds");
    let lock = tantivy::directory::Lock {
        filepath: Path::new("hot.lock").to_path_buf(),
        is_blocking: false,
    };
    let _guard = hot_directory.acquire_lock(&lock).expect("lock succeeds");

    assert!(catch_unwind(AssertUnwindSafe(|| {
        let _ = hot_directory.delete(Path::new("segment.term"));
    }))
    .is_err());
    assert!(catch_unwind(AssertUnwindSafe(|| {
        let _ = hot_directory.open_write(Path::new("segment.term"));
    }))
    .is_err());
    assert!(catch_unwind(AssertUnwindSafe(|| {
        let _ = hot_directory.atomic_write(Path::new("segment.term"), b"new");
    }))
    .is_err());
    assert!(catch_unwind(AssertUnwindSafe(|| {
        let _ = hot_directory.sync_directory();
    }))
    .is_err());
    Ok(())
}
