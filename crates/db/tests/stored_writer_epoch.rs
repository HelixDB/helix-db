//! `HelixDbSource::stored_writer_epoch_reader`: the newest manifest's writer
//! epoch, read without a handle. Fresh storage reads `None` and gains no
//! object; a live writer's claim, and every later claim, is read beside open
//! writers and readers; a reader keeps the store it was built with; a store
//! that cannot be built or refuses requests is an error.

use std::fmt;
use std::num::NonZeroU64;
use std::sync::Arc;

use db::{DbConfig, HelixDB, HelixDbSource, ManagedWriterOpenIntent, ProcessLocalDatabaseToken};
use futures::stream::{self, BoxStream};
use futures::{StreamExt as _, TryStreamExt as _};
use slatedb::object_store::memory::InMemory;
use slatedb::object_store::path::Path;
use slatedb::object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};

const DATABASE: &str = "db";

fn epoch(value: u64) -> NonZeroU64 {
    NonZeroU64::new(value).unwrap()
}

async fn managed_writer(
    source: HelixDbSource,
    writer_epoch: u64,
    intent: ManagedWriterOpenIntent,
) -> HelixDB {
    HelixDB::open_managed_writer_with_config(source, DbConfig::new(), epoch(writer_epoch), intent)
        .await
        .expect("managed writer opens")
}

async fn read(source: HelixDbSource) -> Option<NonZeroU64> {
    source
        .stored_writer_epoch_reader()
        .expect("the store builds")
        .read()
        .await
        .expect("the manifest reads")
}

async fn object_count(store: &Arc<dyn ObjectStore>) -> usize {
    store
        .list(None)
        .try_collect::<Vec<_>>()
        .await
        .expect("list the store")
        .len()
}

#[tokio::test]
async fn fresh_storage_reads_no_epoch_and_gains_no_object() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let source = HelixDbSource::ObjectStore {
        database: DATABASE.to_string(),
        store: Arc::clone(&store),
    };

    assert_eq!(read(source).await, None);
    assert_eq!(object_count(&store).await, 0, "a read creates nothing");

    let memory = HelixDbSource::InMemory {
        database: DATABASE.to_string(),
    };
    assert_eq!(read(memory).await, None);
}

#[tokio::test]
async fn reads_every_claim_beside_live_writers_and_readers() {
    let token = ProcessLocalDatabaseToken::new(DATABASE).unwrap();
    let source = || HelixDbSource::InMemoryToken {
        token: token.clone(),
    };

    let polled = source().stored_writer_epoch_reader().unwrap();
    let first = managed_writer(source(), 11, ManagedWriterOpenIntent::Bootstrap).await;
    assert_eq!(read(source()).await, Some(epoch(11)));
    assert_eq!(polled.read().await.unwrap(), Some(epoch(11)));

    let reader = HelixDB::open_reader(source()).await.expect("reader opens");
    assert_eq!(reader.storage_writer_epoch(), Some(epoch(11)));

    // A failover claim fences the first writer; the handleless read sees it
    // at once, whatever manifest the open reader still holds.
    let second = managed_writer(source(), 12, ManagedWriterOpenIntent::Failover).await;
    assert_eq!(read(source()).await, Some(epoch(12)));
    assert_eq!(polled.read().await.unwrap(), Some(epoch(12)));

    first.close().await.expect("fenced writer closes");
    second.close().await.expect("second writer closes");
    reader.close().await.expect("reader closes");
    // The epoch is in the manifest, not in any handle.
    assert_eq!(read(source()).await, Some(epoch(12)));
    assert_eq!(polled.read().await.unwrap(), Some(epoch(12)));
}

#[tokio::test]
async fn disk_storage_reads_its_writer_epoch_and_a_missing_root_is_an_error() {
    let root = tempfile::tempdir().expect("temp dir");
    let source = || HelixDbSource::Disk {
        root: root.path().to_path_buf(),
        database: DATABASE.to_string(),
    };
    assert_eq!(read(source()).await, None);

    let writer = HelixDB::open(source())
        .await
        .expect("embedded writer opens");
    let claimed = writer.storage_writer_epoch();
    assert!(claimed.is_some(), "an embedded open claims an epoch");
    writer.close().await.expect("writer closes");
    assert_eq!(read(source()).await, claimed);

    let missing = HelixDbSource::Disk {
        root: root.path().join("missing"),
        database: DATABASE.to_string(),
    };
    missing
        .stored_writer_epoch_reader()
        .expect_err("a root that does not exist cannot be read");
}

/// A reader builds its store once and reuses it for every read: a disk
/// root is resolved when the reader is built, so repointing a symlinked
/// root afterwards changes what a new reader reads, never what an existing
/// one reads. A reader that rebuilt its store per read (a new client, and
/// for S3 a new credential fetch and connection, each time) would follow it.
#[cfg(unix)]
#[tokio::test]
async fn a_reader_reuses_the_store_it_was_built_with() {
    let dir = tempfile::tempdir().expect("temp dir");
    for (name, writer_epoch) in [("five", 5), ("nine", 9)] {
        let root = dir.path().join(name);
        std::fs::create_dir(&root).expect("writer root");
        managed_writer(
            HelixDbSource::Disk {
                root,
                database: DATABASE.to_string(),
            },
            writer_epoch,
            ManagedWriterOpenIntent::Bootstrap,
        )
        .await
        .close()
        .await
        .expect("writer closes");
    }
    let link = dir.path().join("root");
    std::os::unix::fs::symlink(dir.path().join("five"), &link).expect("symlink");
    let source = || HelixDbSource::Disk {
        root: link.clone(),
        database: DATABASE.to_string(),
    };
    let reader = source().stored_writer_epoch_reader().unwrap();
    assert_eq!(reader.read().await.unwrap(), Some(epoch(5)));

    std::fs::remove_file(&link).expect("remove symlink");
    std::os::unix::fs::symlink(dir.path().join("nine"), &link).expect("repoint symlink");
    assert_eq!(read(source()).await, Some(epoch(9)), "a new reader follows");
    assert_eq!(
        reader.read().await.unwrap(),
        Some(epoch(5)),
        "the existing reader keeps its store"
    );
}

#[tokio::test]
async fn a_store_that_refuses_requests_is_an_error() {
    let source = HelixDbSource::ObjectStore {
        database: DATABASE.to_string(),
        store: Arc::new(RefusingStore),
    };
    let error = source
        .stored_writer_epoch_reader()
        .expect("a caller-built store needs no building")
        .read()
        .await
        .expect_err("a refused LIST fails the read");
    assert!(
        error.to_string().contains("refused"),
        "the store's error surfaces: {error}"
    );
}

/// Refuses every request with a permanent error, which `SlateDB` does not
/// retry.
#[derive(Debug)]
struct RefusingStore;

impl fmt::Display for RefusingStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("refusing")
    }
}

fn refused() -> slatedb::object_store::Error {
    slatedb::object_store::Error::NotSupported {
        source: "store refused the request".into(),
    }
}

#[async_trait::async_trait]
impl ObjectStore for RefusingStore {
    async fn put_opts(
        &self,
        _location: &Path,
        _payload: PutPayload,
        _options: PutOptions,
    ) -> slatedb::object_store::Result<PutResult> {
        Err(refused())
    }

    async fn put_multipart_opts(
        &self,
        _location: &Path,
        _options: PutMultipartOptions,
    ) -> slatedb::object_store::Result<Box<dyn MultipartUpload>> {
        Err(refused())
    }

    async fn get_opts(
        &self,
        _location: &Path,
        _options: GetOptions,
    ) -> slatedb::object_store::Result<GetResult> {
        Err(refused())
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, slatedb::object_store::Result<Path>>,
    ) -> BoxStream<'static, slatedb::object_store::Result<Path>> {
        locations.map(|_| Err(refused())).boxed()
    }

    fn list(
        &self,
        _prefix: Option<&Path>,
    ) -> BoxStream<'static, slatedb::object_store::Result<ObjectMeta>> {
        stream::once(async { Err(refused()) }).boxed()
    }

    async fn list_with_delimiter(
        &self,
        _prefix: Option<&Path>,
    ) -> slatedb::object_store::Result<ListResult> {
        Err(refused())
    }

    async fn copy_opts(
        &self,
        _from: &Path,
        _to: &Path,
        _options: CopyOptions,
    ) -> slatedb::object_store::Result<()> {
        Err(refused())
    }
}
