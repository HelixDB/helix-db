//! Proof, against real S3, GCS and Azure Blob Storage, that each object
//! storage service HelixDB supports keeps the storage contract SlateDB and
//! HelixDB rely on.
//!
//! SlateDB fences an older writer with create-only puts, advances GC boundary
//! files with version-matched overwrites and revalidates them with
//! conditional GETs, verifies a retried put through custom metadata, and lists
//! strongly consistently. The first four contracts check each primitive (the
//! first through [`db::object_store_check`], the same check a server runs at
//! install and start); the last two open SlateDB and HelixDB on the service
//! end to end. Every service runs the same six contracts, in its own module.
//!
//! Every test is ignored by default because it needs a real bucket or
//! container and credentials (see [`db::ObjectStorageBucket`]). Run one
//! service's module with its variables set:
//!
//! ```text
//! HELIX_TEST_S3_BUCKET=<bucket> AWS_REGION=<region> \
//!     cargo test -p db --test object_storage_contract -- --ignored s3::
//! # An S3-compatible server such as MinIO:
//! HELIX_TEST_S3_BUCKET=<bucket> AWS_REGION=<region> \
//!     AWS_ENDPOINT_URL_S3=http://localhost:9000 AWS_ALLOW_HTTP=true \
//!     cargo test -p db --test object_storage_contract -- --ignored s3::
//! HELIX_TEST_GCS_BUCKET=<bucket> GOOGLE_SERVICE_ACCOUNT=<key file> \
//!     cargo test -p db --test object_storage_contract -- --ignored gcs::
//! HELIX_TEST_AZURE_CONTAINER=<container> AZURE_STORAGE_ACCOUNT_NAME=<account> \
//!     AZURE_STORAGE_ACCOUNT_KEY=<key> \
//!     cargo test -p db --test object_storage_contract -- --ignored azure::
//! ```
//!
//! Each test writes under its own random prefix and deletes it once it passes.

use std::sync::Arc;

use db::{object_store_check, HelixDB, HelixDbSource, ObjectStorageBucket};
use futures::{StreamExt as _, TryStreamExt as _};
use helix_ast::query::QueryRequest;
use helix_ast::value::PropertyInput;
use helix_ast::{batch, traversal};
use serde_json::json;
use slatedb::object_store::{self, ObjectStore, ObjectStoreExt as _};
use slatedb::{CloseReason, Db, ErrorKind, IsolationLevel};

/// S3 and GCS multipart uploads need every part but the last to be at least
/// 5 MiB; Azure has no minimum.
const PART_BYTES: usize = 5 * 1024 * 1024;

/// An object storage service under test.
#[derive(Clone, Copy, Debug)]
enum Service {
    S3,
    Gcs,
    Azure,
}

fn variable(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("set {name}"))
}

impl Service {
    /// The bucket or container under test, as HelixDB opens it.
    fn bucket(self) -> ObjectStorageBucket {
        match self {
            Self::S3 => ObjectStorageBucket::S3 {
                name: variable("HELIX_TEST_S3_BUCKET"),
                region: variable("AWS_REGION"),
                endpoint: std::env::var("AWS_ENDPOINT_URL_S3").ok(),
                allow_http: std::env::var("AWS_ALLOW_HTTP")
                    .is_ok_and(|value| value.eq_ignore_ascii_case("true") || value == "1"),
            },
            Self::Gcs => ObjectStorageBucket::Gcs {
                name: variable("HELIX_TEST_GCS_BUCKET"),
            },
            Self::Azure => ObjectStorageBucket::Azure {
                account: variable("AZURE_STORAGE_ACCOUNT_NAME"),
                container: variable("HELIX_TEST_AZURE_CONTAINER"),
            },
        }
    }

    /// A client for the bucket under test and a fresh prefix inside it.
    fn scratch(self) -> (Arc<dyn ObjectStore>, String) {
        (
            self.bucket().object_store().expect("the client builds"),
            format!("helix-object-storage-contract/{}", uuid::Uuid::new_v4()),
        )
    }
}

/// Deletes every object under `prefix`.
async fn remove(store: &dyn ObjectStore, prefix: &str) {
    let locations = store
        .list(Some(&object_store::path::Path::from(prefix)))
        .map_ok(|meta| meta.location)
        .boxed();
    store
        .delete_stream(locations)
        .try_collect::<Vec<_>>()
        .await
        .expect("scratch prefix deletes");
}

/// The put-ID metadata SlateDB stamps on every conditional put.
fn put_id(value: &'static str) -> object_store::Attributes {
    let mut attributes = object_store::Attributes::new();
    attributes.insert(
        object_store::Attribute::Metadata("slatedbputid".into()),
        value.into(),
    );
    attributes
}

/// The store passes every check in [`db::object_store_check`]: create-only
/// puts, version-matched overwrites (stale and of a missing key), racing
/// creates with one winner, metadata, read-after-write and clock skew. The
/// writer fence and the GC boundary file both rest on these.
async fn object_store_check_passes(service: Service) {
    let (store, prefix) = service.scratch();
    let report = object_store_check::run(
        Arc::clone(&store),
        &object_store::path::Path::from(prefix.as_str()),
        object_store_check::CheckOptions::default(),
    )
    .await
    .expect("the check runs");
    let json = serde_json::to_string_pretty(&report).expect("the report serialises");
    assert!(report.passed(), "{json}");
    assert!(!report.prefix_has_data, "{json}");

    remove(store.as_ref(), &prefix).await;
}

/// A GET conditioned on the current ETag reports the object unchanged, and one
/// conditioned on a stale ETag returns the new bytes: SlateDB revalidates GC
/// boundary files this way.
async fn conditional_gets_compare_etags(service: Service) {
    let (store, prefix) = service.scratch();
    let path = object_store::path::Path::from(format!("{prefix}/boundary"));

    let created = store
        .put_opts(&path, "1".into(), object_store::PutMode::Create.into())
        .await
        .expect("create-only put of a new object");
    let updated = store
        .put_opts(
            &path,
            "2".into(),
            object_store::PutMode::Update(object_store::UpdateVersion {
                e_tag: created.e_tag.clone(),
                version: created.version,
            })
            .into(),
        )
        .await
        .expect("overwrite matching the current version");

    let unchanged = store
        .get_opts(
            &path,
            object_store::GetOptions {
                if_none_match: updated.e_tag.clone(),
                ..Default::default()
            },
        )
        .await
        .expect_err("GET conditioned on the current ETag");
    assert!(
        matches!(unchanged, object_store::Error::NotModified { .. }),
        "{unchanged:?}"
    );
    let changed = store
        .get_opts(
            &path,
            object_store::GetOptions {
                if_none_match: created.e_tag,
                ..Default::default()
            },
        )
        .await
        .expect("GET conditioned on a stale ETag");
    assert_eq!(changed.bytes().await.unwrap(), "2");

    remove(store.as_ref(), &prefix).await;
}

/// SlateDB proves a timed-out put landed by reading back its put ID, so the
/// ID must survive both single and multipart uploads.
async fn put_metadata_survives_single_and_multipart_uploads(service: Service) {
    let (store, prefix) = service.scratch();
    let head = object_store::GetOptions {
        head: true,
        ..Default::default()
    };
    let key = object_store::Attribute::Metadata("slatedbputid".into());

    let single = object_store::path::Path::from(format!("{prefix}/single"));
    store
        .put_opts(
            &single,
            "wal".into(),
            object_store::PutOptions {
                mode: object_store::PutMode::Create,
                attributes: put_id("single-put"),
                ..Default::default()
            },
        )
        .await
        .expect("put with metadata");
    let read = store.get_opts(&single, head.clone()).await.unwrap();
    assert_eq!(
        read.attributes.get(&key).map(AsRef::as_ref),
        Some("single-put")
    );

    let multipart = object_store::path::Path::from(format!("{prefix}/multipart"));
    let mut upload = store
        .put_multipart_opts(
            &multipart,
            object_store::PutMultipartOptions {
                attributes: put_id("multipart-put"),
                ..Default::default()
            },
        )
        .await
        .expect("multipart upload starts");
    upload
        .put_part(vec![1; PART_BYTES].into())
        .await
        .expect("first part uploads");
    upload
        .put_part(vec![2; 1024].into())
        .await
        .expect("last part uploads");
    upload.complete().await.expect("multipart upload completes");
    let read = store.get_opts(&multipart, head).await.unwrap();
    assert_eq!(read.meta.size, (PART_BYTES + 1024) as u64);
    assert_eq!(
        read.attributes.get(&key).map(AsRef::as_ref),
        Some("multipart-put")
    );

    remove(store.as_ref(), &prefix).await;
}

/// A listing sees every object written before it, and an offset listing
/// returns only the keys after the offset.
async fn listings_are_consistent_and_honour_offsets(service: Service) {
    let (store, prefix) = service.scratch();
    let names = ["a", "b", "c"];
    for name in names {
        store
            .put(
                &object_store::path::Path::from(format!("{prefix}/{name}")),
                name.into(),
            )
            .await
            .unwrap();
    }
    let listed = |metas: Vec<object_store::ObjectMeta>| {
        let mut names = metas
            .into_iter()
            .map(|meta| meta.location.filename().unwrap().to_owned())
            .collect::<Vec<_>>();
        names.sort();
        names
    };

    let root = object_store::path::Path::from(prefix.as_str());
    let all = store.list(Some(&root)).try_collect().await.unwrap();
    assert_eq!(listed(all), names);
    let after_a = store
        .list_with_offset(
            Some(&root),
            &object_store::path::Path::from(format!("{prefix}/a")),
        )
        .try_collect()
        .await
        .unwrap();
    assert_eq!(listed(after_a), ["b", "c"]);

    remove(store.as_ref(), &prefix).await;
}

/// SlateDB's single-writer epoch holds on the service: a newer writer's open
/// fences a transaction the older writer already began (see
/// `writer_fence_contract`).
#[allow(clippy::disallowed_methods)] // Raw backend writes are the subject here.
async fn newer_slatedb_writer_fences_an_older_one(service: Service) {
    let (store, prefix) = service.scratch();

    let old_writer = Db::open(prefix.as_str(), Arc::clone(&store))
        .await
        .expect("old writer opens");
    let old_transaction = old_writer
        .begin(IsolationLevel::Snapshot)
        .expect("old transaction begins before the fence");
    old_transaction
        .put(b"old-writer", b"must-not-commit")
        .expect("old transaction stages a write");

    let new_writer = Db::open(prefix.as_str(), Arc::clone(&store))
        .await
        .expect("new writer claims its epoch before open returns");
    let new_transaction = new_writer
        .begin(IsolationLevel::Snapshot)
        .expect("new writer can transact after claiming the epoch");
    new_transaction
        .put(b"new-writer", b"committed")
        .expect("new transaction stages a write");
    new_transaction
        .commit()
        .await
        .expect("new writer commits after its open fence");

    let error = old_transaction
        .commit()
        .await
        .expect_err("the old transaction must not commit after the newer writer opens");
    assert_eq!(error.kind(), ErrorKind::Closed(CloseReason::Fenced));
    assert_eq!(
        new_writer.get(b"new-writer").await.unwrap().as_deref(),
        Some(&b"committed"[..])
    );
    assert_eq!(new_writer.get(b"old-writer").await.unwrap(), None);

    new_writer.close().await.expect("new writer closes cleanly");
    remove(store.as_ref(), &prefix).await;
}

/// HelixDB opened through the service's [`ObjectStorageBucket`]: a second
/// writer fences the first, which can no longer commit, and a reader sees
/// exactly what the surviving writer committed.
async fn helix_db_writes_fences_and_reads_through_its_source(service: Service) {
    let (store, prefix) = service.scratch();
    let source = || HelixDbSource::ObjectStorage {
        database: prefix.clone(),
        bucket: service.bucket(),
    };
    let add = |name: &str| {
        QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "added",
                    traversal::g()
                        .add_n("Item", vec![("name", PropertyInput::from(name))])
                        .count(),
                )
                .returning(["added"]),
        )
    };

    let old = HelixDB::open(source()).await.expect("first writer opens");
    old.query(add("old")).await.expect("first writer commits");
    let new = HelixDB::open(source())
        .await
        .expect("second writer opens and fences the first");
    old.query(add("stale"))
        .await
        .expect_err("a fenced writer cannot commit");
    new.query(add("new")).await.expect("second writer commits");
    new.close().await.expect("second writer closes");
    // The fenced writer may report its fence again while closing.
    let _ = old.close().await;

    let reader = HelixDB::open_reader(source()).await.expect("reader opens");
    let read = reader
        .query(QueryRequest::read(
            batch::read_batch()
                .var_as("count", traversal::g().n_with_label("Item").count())
                .var_as(
                    "names",
                    traversal::g()
                        .n_with_label("Item")
                        .value_map(Some(vec!["name"])),
                )
                .returning(["count", "names"]),
        ))
        .await
        .expect("reader reads");
    assert_eq!(read["count"], json!(2), "{read}");
    let mut names = read["names"]
        .as_array()
        .expect("value maps")
        .iter()
        .map(|row| row["name"].as_str().expect("name").to_owned())
        .collect::<Vec<_>>();
    names.sort();
    assert_eq!(names, ["new", "old"]);
    reader.close().await.expect("reader closes");

    remove(store.as_ref(), &prefix).await;
}

/// One module per service, each running every contract above.
macro_rules! contracts {
    ($module:ident, $service:expr, $needs:literal) => {
        mod $module {
            #[tokio::test]
            #[ignore = $needs]
            async fn object_store_check_passes() {
                super::object_store_check_passes($service).await;
            }

            #[tokio::test]
            #[ignore = $needs]
            async fn conditional_gets_compare_etags() {
                super::conditional_gets_compare_etags($service).await;
            }

            #[tokio::test]
            #[ignore = $needs]
            async fn put_metadata_survives_single_and_multipart_uploads() {
                super::put_metadata_survives_single_and_multipart_uploads($service).await;
            }

            #[tokio::test]
            #[ignore = $needs]
            async fn listings_are_consistent_and_honour_offsets() {
                super::listings_are_consistent_and_honour_offsets($service).await;
            }

            #[tokio::test]
            #[ignore = $needs]
            async fn newer_slatedb_writer_fences_an_older_one() {
                super::newer_slatedb_writer_fences_an_older_one($service).await;
            }

            #[tokio::test]
            #[ignore = $needs]
            async fn helix_db_writes_fences_and_reads_through_its_source() {
                super::helix_db_writes_fences_and_reads_through_its_source($service).await;
            }
        }
    };
}

contracts!(
    s3,
    super::Service::S3,
    "needs an S3 bucket in HELIX_TEST_S3_BUCKET"
);
contracts!(
    gcs,
    super::Service::Gcs,
    "needs a GCS bucket in HELIX_TEST_GCS_BUCKET"
);
contracts!(
    azure,
    super::Service::Azure,
    "needs an Azure container in HELIX_TEST_AZURE_CONTAINER"
);
