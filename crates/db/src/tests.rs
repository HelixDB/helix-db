use super::*;
use crate::encoding::keys::scope::TenantId;
use helix_ast::batch::{read_batch, write_batch};
use helix_ast::graph::NodeRef;
use helix_ast::query::QueryRequest;
use helix_ast::traversal::g;
use helix_ast::value::PropertyInput;

fn tenant_scope(value: &str) -> DataScope {
    DataScope::Tenant(TenantId::from_ulid_str(value).expect("valid tenant"))
}

/// A writer dropped without `close()` leaves its storage writing for
/// whoever still holds it, as background tasks do: the thread that applies
/// its commits runs until the database itself is gone.
#[tokio::test]
async fn storage_outliving_an_unclosed_writer_still_commits() {
    let db = HelixDB::open(HelixDbSource::InMemory {
        database: "unclosed-writer-storage-commits".to_string(),
    })
    .await
    .expect("writer opens");
    let storage = db.inner_db();
    drop(db);
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        storage.put(b"after-drop", b"applied"),
    )
    .await
    .expect("the batch writer still applies commits")
    .expect("the write commits");
    storage.close().await.expect("storage closes");
}

/// The object-store warm runs only when the tier enables it, whether or
/// not the tier caches written SSTs: memory caches and a tier left at
/// [`config::VectorPartWarm::Off`] start no warm. A started warm is
/// waited for by `wait_for_startup_cache_warm` without being taken from
/// `close()`, which stops it.
#[tokio::test]
async fn object_store_warm_starts_only_when_the_tier_enables_it() {
    use crate::config::{
        ObjectStoreWarmLevel, SlateHybridCacheConfig, SlateObjectStoreCacheSettings,
        SlateWarmConfig, VectorPartWarm,
    };

    let hybrid = |root: &std::path::Path, cache_puts: bool, warm: VectorPartWarm| {
        DbConfig::new().with_cache(config::CacheConfig::new(
            config::VectorMemorySettings::default(),
            CacheMode::Hybrid {
                slate_db: SlateHybridCacheConfig::try_new(
                    1024 * 1024,
                    root.join("foyer"),
                    16 * 1024 * 1024,
                )
                .expect("valid Slate hybrid cache"),
                object_store: SlateObjectStoreCacheSettings::try_new(
                    root.join("object-store"),
                    Some(16 * 1024 * 1024),
                    4096,
                    cache_puts,
                    ObjectStoreWarmLevel::Off,
                    None,
                    8,
                )
                .expect("valid object-store cache")
                .with_vector_part_warm(warm),
                slate_warm: SlateWarmConfig::Off,
                fts: None,
            },
        ))
    };
    let warm_started = |db: &HelixDB| {
        db.inner
            .caches
            .startup_tasks
            .vector_parts
            .try_lock()
            .expect("no one holds the warm slot")
            .is_some()
    };
    let root = tempfile::tempdir().expect("temporary cache root");
    for (config, started) in [
        (DbConfig::new(), false),
        (
            hybrid(&root.path().join("local"), false, VectorPartWarm::Off),
            false,
        ),
        (
            hybrid(&root.path().join("remote-off"), true, VectorPartWarm::Off),
            false,
        ),
        (
            hybrid(
                &root.path().join("remote"),
                true,
                VectorPartWarm::Background,
            ),
            true,
        ),
        (
            hybrid(
                &root.path().join("local-on"),
                false,
                VectorPartWarm::Background,
            ),
            true,
        ),
    ] {
        let db = HelixDB::open_with_object_store_and_config(
            "object-store-warm-gate",
            Arc::new(InMemory::new()),
            config,
        )
        .await
        .expect("writer opens");
        assert_eq!(warm_started(&db), started);
        db.wait_for_startup_cache_warm().await;
        assert_eq!(
            warm_started(&db),
            started,
            "waiting leaves the warm to close()"
        );
        db.close().await.expect("writer closes");
        assert!(!warm_started(&db), "close() stops the warm");
    }

    // close() stops a warm that has not finished, without waiting for it.
    let db = HelixDB::open_with_object_store_and_config(
        "object-store-warm-close",
        Arc::new(InMemory::new()),
        hybrid(
            &root.path().join("closing"),
            true,
            VectorPartWarm::Background,
        ),
    )
    .await
    .expect("writer opens");
    tokio::time::timeout(Duration::from_secs(10), db.close())
        .await
        .expect("close() does not wait for the warm")
        .expect("writer closes");
}

#[tokio::test]
async fn slate_hybrid_cache_uses_bounded_foyer_partitions() {
    use crate::config::{
        ObjectStoreWarmLevel, SlateHybridCacheConfig, SlateObjectStoreCacheSettings,
        SlateWarmConfig,
    };

    let root = tempfile::tempdir().expect("temporary cache root");
    let foyer_root = root.path().join("foyer");
    let slate_db = SlateHybridCacheConfig::try_new(1024 * 1024, &foyer_root, 16 * 1024 * 1024)
        .expect("valid Slate hybrid cache");
    let expected_partitions = slate_db.disk_partitions();
    let mode = CacheMode::Hybrid {
        slate_db,
        object_store: SlateObjectStoreCacheSettings::try_new(
            root.path().join("object-store"),
            Some(1024 * 1024),
            4096,
            false,
            ObjectStoreWarmLevel::Off,
            None,
            1,
        )
        .expect("valid object-store cache"),
        slate_warm: SlateWarmConfig::Off,
        fts: None,
    };

    build_slate_db_cache(&mode)
        .await
        .expect("Foyer cache builds")
        .expect("hybrid mode enables Foyer");
    let partition_count = std::fs::read_dir(&foyer_root)
        .expect("Foyer cache directory exists")
        .filter_map(std::result::Result::ok)
        .filter(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .starts_with(slate_cache::FOYER_PARTITION_FILE_PREFIX)
        })
        .count();
    assert_eq!(partition_count, expected_partitions);
}

/// A root a larger budget used, in an earlier process, keeps only the
/// partitions the new device owns.
#[tokio::test]
async fn slate_hybrid_cache_removes_partitions_beyond_a_smaller_budget() {
    use crate::config::{
        ObjectStoreWarmLevel, SlateHybridCacheConfig, SlateObjectStoreCacheSettings,
        SlateWarmConfig,
    };

    let root = tempfile::tempdir().expect("temporary cache root");
    let foyer_root = root.path().join("foyer");
    let earlier = SlateHybridCacheConfig::try_new(1024 * 1024, &foyer_root, 16 * 1024 * 1024)
        .expect("valid Slate hybrid cache");
    std::fs::create_dir_all(&foyer_root).expect("cache root");
    for index in 0..earlier.disk_partitions() {
        std::fs::File::create(foyer_root.join(format!(
            "{}{index:08}",
            slate_cache::FOYER_PARTITION_FILE_PREFIX
        )))
        .and_then(|file| file.set_len(earlier.disk_block_bytes() as u64))
        .expect("earlier partition file");
    }

    let slate_db = SlateHybridCacheConfig::try_new(1024 * 1024, &foyer_root, 8 * 1024 * 1024)
        .expect("valid Slate hybrid cache");
    assert_eq!(slate_db.disk_block_bytes(), earlier.disk_block_bytes());
    let partitions = slate_db.disk_partitions();
    let mode = CacheMode::Hybrid {
        slate_db,
        object_store: SlateObjectStoreCacheSettings::try_new(
            root.path().join("object-store"),
            Some(1024 * 1024),
            4096,
            false,
            ObjectStoreWarmLevel::Off,
            None,
            1,
        )
        .expect("valid object-store cache"),
        slate_warm: SlateWarmConfig::Off,
        fts: None,
    };
    build_slate_db_cache(&mode)
        .await
        .expect("Foyer cache builds")
        .expect("hybrid mode enables Foyer");
    let mut indexes = std::fs::read_dir(&foyer_root)
        .expect("Foyer cache directory exists")
        .map(|entry| {
            entry
                .expect("readable cache entry")
                .file_name()
                .to_string_lossy()
                .strip_prefix(slate_cache::FOYER_PARTITION_FILE_PREFIX)
                .expect("only partition files")
                .parse::<usize>()
                .expect("numbered partition")
        })
        .collect::<Vec<_>>();
    indexes.sort_unstable();
    assert_eq!(indexes, (0..partitions).collect::<Vec<_>>());
}

#[test]
fn embedded_sources_select_bounded_local_defaults() {
    for (source, flush_interval, block_bytes, metadata_bytes) in [
        (
            HelixDbSource::InMemory {
                database: "memory-defaults".to_string(),
            },
            Duration::from_millis(1),
            16 * 1024 * 1024,
            8 * 1024 * 1024,
        ),
        (
            HelixDbSource::Disk {
                root: PathBuf::from("/tmp/helix-embedded-default-contract"),
                database: "disk-defaults".to_string(),
            },
            Duration::from_millis(3),
            48 * 1024 * 1024,
            16 * 1024 * 1024,
        ),
    ] {
        let config = source.embedded_default_config();
        let slate = config.slate().to_writer_settings(None);
        assert_eq!(slate.flush_interval, Some(flush_interval));
        assert_eq!(slate.l0_sst_size_bytes, 16 * 1024 * 1024);
        assert_eq!(slate.max_unflushed_bytes, 64 * 1024 * 1024);
        assert_eq!(
            config.cache().vector_memory().budget().bytes(),
            Some(64 * 1024 * 1024)
        );
        assert_eq!(
            config.cache().vector_memory().simhasher_cache().bytes(),
            8 * 1024 * 1024
        );
        let CacheMode::Memory {
            slate_db,
            slate_warm,
            fts: Some(fts),
        } = config.cache().mode()
        else {
            panic!("embedded local defaults must use bounded memory caches");
        };
        assert_eq!(slate_db.block_bytes(), block_bytes);
        assert_eq!(slate_db.metadata_bytes(), metadata_bytes);
        assert_eq!(slate_warm, &crate::config::SlateWarmConfig::Off);
        assert_eq!(fts.memory_bytes(), 16 * 1024 * 1024);
        assert_eq!(fts.warm(), &crate::config::FtsWarmConfig::Off);
    }

    let object_storage = HelixDbSource::ObjectStorage {
        database: "remote-defaults".to_string(),
        bucket: ObjectStorageBucket::S3 {
            name: "bucket".to_string(),
            region: "region".to_string(),
            endpoint: None,
            allow_http: false,
        },
    }
    .embedded_default_config();
    let gcs = HelixDbSource::ObjectStorage {
        database: "remote-defaults".to_string(),
        bucket: ObjectStorageBucket::Gcs {
            name: "bucket".to_string(),
        },
    }
    .embedded_default_config();
    let azure = HelixDbSource::ObjectStorage {
        database: "remote-defaults".to_string(),
        bucket: ObjectStorageBucket::Azure {
            account: "account".to_string(),
            container: "container".to_string(),
        },
    }
    .embedded_default_config();
    // Every object storage service keeps the remote profile.
    for config in [&gcs, &azure] {
        assert_eq!(
            config.slate().to_writer_settings(None).flush_interval,
            Some(Duration::from_millis(100))
        );
        assert_eq!(
            config.cache().vector_memory().budget().bytes(),
            Some(256 * 1024 * 1024)
        );
    }
    assert_eq!(
        object_storage
            .slate()
            .to_writer_settings(None)
            .flush_interval,
        Some(Duration::from_millis(100))
    );
    assert_eq!(
        object_storage.cache().vector_memory().budget().bytes(),
        Some(256 * 1024 * 1024)
    );
    let CacheMode::Memory { slate_db, .. } = object_storage.cache().mode() else {
        panic!("object storage retains the general memory-cache profile");
    };
    assert_eq!(slate_db.block_bytes(), 512 * 1024 * 1024);
    assert_eq!(slate_db.metadata_bytes(), 128 * 1024 * 1024);
}

#[test]
fn disk_source_fsyncs_every_write() {
    let root = tempfile::tempdir().expect("disk root");
    let (database, object_store, _) = HelixDbSource::Disk {
        root: root.path().to_path_buf(),
        database: "disk-fsync".to_owned(),
    }
    .into_parts()
    .expect("disk object store");
    assert_eq!(database, "disk-fsync");
    // LocalFileSystem shows its fsync setting only through Debug.
    assert!(format!("{object_store:?}").contains("fsync: true"));
}

#[test]
fn only_disk_writers_collect_garbage_without_boundary_files() {
    let root = tempfile::tempdir().expect("disk root");
    let boundary_files = |source: HelixDbSource, config: &DbConfig| {
        let (_, _, gc_boundary_files) = source.into_parts().expect("source builds");
        gc_boundary_files
            .writer_settings(config)
            .garbage_collector_options
            .map(|gc| gc.boundary_files_enabled)
    };
    let disk = || HelixDbSource::Disk {
        root: root.path().to_path_buf(),
        database: "disk-gc".to_owned(),
    };
    let object_storage = || HelixDbSource::ObjectStorage {
        database: "object-storage-gc".to_owned(),
        bucket: ObjectStorageBucket::S3 {
            name: "test-bucket".to_owned(),
            region: "us-east-1".to_owned(),
            endpoint: Some("http://127.0.0.1:9000".to_owned()),
            allow_http: true,
        },
    };
    let gcs = || HelixDbSource::ObjectStorage {
        database: "gcs-gc".to_owned(),
        bucket: ObjectStorageBucket::Gcs {
            name: "test-bucket".to_owned(),
        },
    };
    let azure = || HelixDbSource::ObjectStorage {
        database: "azure-gc".to_owned(),
        bucket: ObjectStorageBucket::Azure {
            account: "testaccount".to_owned(),
            container: "test-container".to_owned(),
        },
    };
    let memory = || HelixDbSource::InMemory {
        database: "memory-gc".to_owned(),
    };

    // LocalFileSystem cannot advance a boundary file; object storage can,
    // and keeps SlateDB's default.
    let defaults = DbConfig::new();
    assert_eq!(boundary_files(disk(), &defaults), Some(false));
    assert_eq!(boundary_files(object_storage(), &defaults), Some(true));
    assert_eq!(boundary_files(gcs(), &defaults), Some(true));
    assert_eq!(boundary_files(azure(), &defaults), Some(true));
    assert_eq!(boundary_files(memory(), &defaults), Some(true));
    let embedded_disk = disk().embedded_default_config();
    assert_eq!(boundary_files(disk(), &embedded_disk), Some(false));

    // Disk turns them off even where the settings ask for them, and
    // object storage keeps settings that turned them off.
    let gc_config = |boundary_files_enabled| {
        DbConfig::new().with_slate_settings(slatedb::Settings {
            garbage_collector_options: Some(slatedb::config::GarbageCollectorOptions {
                boundary_files_enabled,
                ..slatedb::config::GarbageCollectorOptions::default()
            }),
            ..slatedb::Settings::default()
        })
    };
    assert_eq!(boundary_files(disk(), &gc_config(true)), Some(false));
    assert_eq!(
        boundary_files(object_storage(), &gc_config(false)),
        Some(false)
    );
    assert_eq!(boundary_files(gcs(), &gc_config(false)), Some(false));
    assert_eq!(boundary_files(azure(), &gc_config(false)), Some(false));

    // Without a garbage collector there is nothing to turn off.
    let no_gc = DbConfig::new().with_slate_settings(slatedb::Settings {
        garbage_collector_options: None,
        ..slatedb::Settings::default()
    });
    assert_eq!(boundary_files(disk(), &no_gc), None);

    // Only the boundary setting changes: the rest is the configuration's.
    let settings = GcBoundaryFiles::Off.writer_settings(&embedded_disk);
    assert_eq!(settings.flush_interval, Some(Duration::from_millis(3)));
    assert_eq!(settings.l0_sst_size_bytes, 16 * 1024 * 1024);
    let gc = settings
        .garbage_collector_options
        .expect("writers collect garbage by default");
    let gc_defaults = slatedb::config::GarbageCollectorOptions::default();
    assert_eq!(
        format!("{gc:?}"),
        format!(
            "{:?}",
            slatedb::config::GarbageCollectorOptions {
                boundary_files_enabled: false,
                ..gc_defaults
            }
        )
    );
}

#[tokio::test]
async fn cache_stats_are_publishable_without_cache_io() {
    let db = HelixDB::open(HelixDbSource::InMemory {
        database: "cache-stats-contract".to_owned(),
    })
    .await
    .expect("open database");

    let snapshot = db.cache_stats();
    assert!([
        snapshot.slate_memory,
        snapshot.slate_object_store_disk,
        snapshot.foyer_hybrid_disk,
        snapshot.fts_memory,
        snapshot.fts_disk,
        snapshot.vector_memory,
    ]
    .iter()
    .all(|tier| tier.state != CacheTierState::Unavailable));
    assert_eq!(
        snapshot.foyer_hybrid_disk,
        CacheTierSnapshot::disabled(CacheUsageSemantics::AllocatedBlocks)
    );
    assert!(matches!(
        snapshot.slate_memory.state,
        CacheTierState::Ready {
            capacity_bytes: Some(25_165_824),
            ..
        }
    ));
    assert!(matches!(
        snapshot.fts_memory.state,
        CacheTierState::Ready {
            used_bytes: 0,
            capacity_bytes: Some(16_777_216),
        }
    ));
    assert!(matches!(
        snapshot.vector_memory.state,
        CacheTierState::Ready {
            used_bytes: 0,
            capacity_bytes: Some(67_108_864),
        }
    ));
    db.close().await.expect("close database");

    let root = tempfile::tempdir().expect("disk cache-stats root");
    let db = HelixDB::open(HelixDbSource::Disk {
        root: root.path().to_path_buf(),
        database: "disk-cache-stats-contract".to_string(),
    })
    .await
    .expect("open disk database");
    assert!(matches!(
        db.cache_stats().slate_memory.state,
        CacheTierState::Ready {
            capacity_bytes: Some(67_108_864),
            ..
        }
    ));
    db.close().await.expect("close disk database");
}

#[tokio::test]
async fn embedded_query_entrypoints_emit_exactly_once() {
    use helix_metrics::query::{transport, InstallationId, OssIdentity};
    use helix_metrics::telemetry;

    let db = HelixDB::open(HelixDbSource::InMemory {
        database: "embedded-query-metrics".to_owned(),
    })
    .await
    .expect("open database");
    let identity = OssIdentity::new(InstallationId::now(), None);
    let started = transport::start(
        telemetry::Source::Embedded,
        "test",
        &identity,
        "http://127.0.0.1:9",
    )
    .expect("test metrics config");
    let recorder = started.recorder.clone();
    db.set_embedded_query_metrics_for_tests(recorder.clone());

    let request = QueryRequest::read(
        read_batch()
            .var_as("count", g().n(NodeRef::id(999)).count())
            .returning(["count"]),
    );
    db.query(request.clone()).await.expect("query");
    db.query_scoped(request.clone(), DataScope::LegacyUnscoped)
        .await
        .expect("scoped query");
    let encoded = simd_json::to_vec(&request).expect("encode request");
    db.query_json(&encoded).await.expect("JSON query");
    db.query_json_scoped(&encoded, DataScope::LegacyUnscoped)
        .await
        .expect("scoped JSON query");

    assert_eq!(recorder.counters().emitted_events, 4);
    drop(started.runtime);
    db.close().await.expect("close database");
}

#[test]
fn object_storage_source_is_constructed_without_io() {
    let (path, store, _) = HelixDbSource::ObjectStorage {
        database: "facade-object-storage".into(),
        bucket: ObjectStorageBucket::S3 {
            name: "test-bucket".into(),
            region: "us-east-1".into(),
            endpoint: Some("http://127.0.0.1:9000".into()),
            allow_http: true,
        },
    }
    .into_parts()
    .expect("object storage source builds without a request");
    assert_eq!(path, "facade-object-storage");
    assert_eq!(store.to_string(), "AmazonS3(test-bucket)");

    // The GCS client resolves credentials on its first request, so it
    // builds without any in the environment.
    let (path, store, _) = HelixDbSource::ObjectStorage {
        database: "facade-gcs".into(),
        bucket: ObjectStorageBucket::Gcs {
            name: "test-bucket".into(),
        },
    }
    .into_parts()
    .expect("GCS source builds without a request");
    assert_eq!(path, "facade-gcs");
    assert_eq!(store.to_string(), "GoogleCloudStorage(test-bucket)");

    // Without credentials in the environment the Azure client falls back
    // to the managed identity, which it also asks on its first request.
    let (path, store, _) = HelixDbSource::ObjectStorage {
        database: "facade-azure".into(),
        bucket: ObjectStorageBucket::Azure {
            account: "testaccount".into(),
            container: "test-container".into(),
        },
    }
    .into_parts()
    .expect("Azure source builds without a request");
    assert_eq!(path, "facade-azure");
    assert_eq!(
        store.to_string(),
        "MicrosoftAzure { account: testaccount, container: test-container }"
    );
}

#[tokio::test]
async fn default_cache_warm_tasks_are_owned_and_observable() {
    let db = HelixDB::open(HelixDbSource::InMemory {
        database: "facade-default-cache-warm".to_string(),
    })
    .await
    .expect("writer opens");

    db.wait_for_startup_cache_warm().await;
    let fts = db.fts_cache_state().await.expect("FTS cache state");
    assert!(fts.enabled);
    assert_eq!(fts.resolved_memory_budget_bytes, 16 * 1024 * 1024);
    assert_eq!(
        db.config()
            .db()
            .cache()
            .slate_warm()
            .map(config::SlateWarmConfig::mode),
        Some(config::CacheWarmMode::Off)
    );
    assert_eq!(
        db.warm_fts_cache()
            .await
            .expect("empty FTS warm succeeds")
            .generation_count,
        0
    );

    db.close().await.expect("writer closes");
}
#[tokio::test]
async fn process_local_token_routes_share_one_in_memory_store() {
    let token = ProcessLocalDatabaseToken::new("facade-process-local-token").unwrap();
    let expected_store = token.object_store();

    let writer = HelixDB::open(HelixDbSource::InMemoryToken {
        token: token.clone(),
    })
    .await
    .unwrap();
    assert!(Arc::ptr_eq(writer.object_store(), &expected_store,));
    writer.close().await.unwrap();

    let reader = HelixDB::open_reader(HelixDbSource::InMemoryToken { token })
        .await
        .unwrap();
    assert!(Arc::ptr_eq(reader.object_store(), &expected_store,));
    reader.close().await.unwrap();
}

#[test]
fn managed_migration_authorization_rejects_incomplete_identity() {
    assert!(matches!(
        ManagedMigrationAuthorization::new(
            "   ",
            "v2",
            NonZeroU32::new(MANAGED_STORAGE_SCHEMA_VERSION).unwrap(),
        ),
        Err(HelixDbError::Config(_))
    ));
    assert!(matches!(
        ManagedMigrationAuthorization::new(
            " migration-a",
            "v2",
            NonZeroU32::new(MANAGED_STORAGE_SCHEMA_VERSION).unwrap(),
        ),
        Err(HelixDbError::Config(_))
    ));
    assert!(matches!(
        ManagedMigrationAuthorization::new(
            "migration-a",
            " ",
            NonZeroU32::new(MANAGED_STORAGE_SCHEMA_VERSION).unwrap(),
        ),
        Err(HelixDbError::Config(_))
    ));
}

#[tokio::test]
async fn managed_bootstrap_is_explicit_and_failover_is_recovery_only() {
    let token = ProcessLocalDatabaseToken::new("facade-managed-open-intents").unwrap();
    let source = || HelixDbSource::InMemoryToken {
        token: token.clone(),
    };

    let Err(error) = HelixDB::open_managed_writer_with_config(
        source(),
        DbConfig::new(),
        NonZeroU64::new(1).unwrap(),
        ManagedWriterOpenIntent::Failover,
    )
    .await
    else {
        panic!("failover must not initialize pristine storage")
    };
    assert!(matches!(
        error,
        HelixDbError::WriterMigrationRequired {
            requirement: crate::error::WriterMigrationRequirement::IncompleteStorageSchema,
        }
    ));

    let bootstrap = HelixDB::open_managed_writer_with_config(
        source(),
        DbConfig::new(),
        NonZeroU64::new(2).unwrap(),
        ManagedWriterOpenIntent::Bootstrap,
    )
    .await
    .expect("explicit bootstrap initializes current storage");
    // A pristine managed store starts at the current storage version:
    // it has no rows of any earlier layout to move.
    assert_eq!(
        migrations::startup::storage_version(bootstrap.inner_db().as_ref())
            .await
            .expect("the storage version reads"),
        index_lifecycle::IndexStorageVersion::CURRENT
    );
    let prefix = migrations::migration_job_scan_prefix_scoped(DataScope::LegacyUnscoped);
    let mut jobs = bootstrap
        .inner_db()
        .scan_prefix(prefix.clone(), ..)
        .await
        .unwrap();
    assert!(jobs.next().await.unwrap().is_none());
    bootstrap.close().await.expect("bootstrap writer closes");

    let recovered = HelixDB::open_managed_writer_with_config(
        source(),
        DbConfig::new(),
        NonZeroU64::new(3).unwrap(),
        ManagedWriterOpenIntent::Failover,
    )
    .await
    .expect("current storage recovers without migration");
    assert_eq!(
        migrations::startup::storage_version(recovered.inner_db().as_ref())
            .await
            .expect("the storage version reads"),
        index_lifecycle::IndexStorageVersion::CURRENT
    );
    let mut jobs = recovered.inner_db().scan_prefix(prefix, ..).await.unwrap();
    assert!(jobs.next().await.unwrap().is_none());
    recovered.close().await.expect("recovered writer closes");
}

#[tokio::test]
async fn managed_failover_does_not_repair_incomplete_storage() {
    let token = ProcessLocalDatabaseToken::new("facade-managed-incomplete-failover").unwrap();
    let source = || HelixDbSource::InMemoryToken {
        token: token.clone(),
    };
    let bootstrap = HelixDB::open_managed_writer_with_config(
        source(),
        DbConfig::new(),
        NonZeroU64::new(1).unwrap(),
        ManagedWriterOpenIntent::Bootstrap,
    )
    .await
    .expect("managed bootstrap succeeds");
    bootstrap
        .inner_db()
        .delete(migrations::storage_schema_complete_key_for_tests(
            DataScope::LegacyUnscoped,
        ))
        .await
        .expect("schema completion marker is removed");
    bootstrap.close().await.expect("bootstrap closes");

    let Err(error) = HelixDB::open_managed_writer_with_config(
        source(),
        DbConfig::new(),
        NonZeroU64::new(2).unwrap(),
        ManagedWriterOpenIntent::Failover,
    )
    .await
    else {
        panic!("failover must fail closed on incomplete storage")
    };
    assert!(matches!(
        error,
        HelixDbError::WriterMigrationRequired {
            requirement: crate::error::WriterMigrationRequirement::IncompleteStorageSchema,
        }
    ));

    let raw = DbReader::builder(token.database().to_string(), token.object_store())
        .with_merge_operator(Arc::new(merge_operator::HelixMergeOperator::new()))
        .build()
        .await
        .expect("raw reader opens");
    assert!(
        raw.get(migrations::storage_schema_complete_key_for_tests(
            DataScope::LegacyUnscoped,
        ))
        .await
        .unwrap()
        .is_none(),
        "recovery-only failover must not publish migration markers"
    );
    raw.close().await.expect("raw reader closes");
}

#[test]
fn storage_version_four_reopens_without_membership_activation() {
    // Public cascade queries have large debug futures. Use the same dedicated
    // stack as the production deletion contracts; do not change runtime limits.
    std::thread::Builder::new()
        .name("default-membership-reopen".to_string())
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    use crate::encoding::v2::{keys, values};
                    use crate::index_lifecycle::{IndexStorageVersion, IndexV2MetadataValue};

                    let token =
                        ProcessLocalDatabaseToken::new("facade-default-membership").unwrap();
                    let write = || {
                        QueryRequest::write(
                            write_batch()
                                .var_as(
                                    "created",
                                    g().add_n("User", vec![("name", PropertyInput::from("Ada"))])
                                        .count(),
                                )
                                .returning(["created"]),
                        )
                    };
                    let read = || {
                        QueryRequest::read(
                            read_batch()
                                .var_as("users", g().n_with_label("User").count())
                                .returning(["users"]),
                        )
                    };
                    let version_key = keys::ManagedIndexKey::Global {
                        kind: keys::GlobalKey::StorageVersion,
                    }
                    .to_bytes();
                    let writer = HelixDB::open(HelixDbSource::InMemoryToken {
                        token: token.clone(),
                    })
                    .await
                    .unwrap();
                    writer.query(write()).await.unwrap();
                    writer.query(write()).await.unwrap();
                    assert_eq!(writer.query(read()).await.unwrap()["users"], 2);
                    assert_eq!(
                        values::decode_metadata_value(
                            &writer.inner_db().get(&version_key).await.unwrap().unwrap()
                        )
                        .unwrap(),
                        IndexV2MetadataValue::StorageVersion(IndexStorageVersion::CURRENT)
                    );
                    writer.inner_db().flush().await.unwrap();
                    writer.close().await.unwrap();

                    let reader = HelixDB::open_reader(HelixDbSource::InMemoryToken {
                        token: token.clone(),
                    })
                    .await
                    .expect("a reader accepts default storage without activation");
                    assert_eq!(reader.query(read()).await.unwrap()["users"], 2);
                    reader.close().await.unwrap();

                    let writer = HelixDB::open(HelixDbSource::InMemoryToken {
                        token: token.clone(),
                    })
                    .await
                    .expect("a writer reopens without format activation");
                    assert_eq!(writer.query(read()).await.unwrap()["users"], 2);
                    writer.query(write()).await.unwrap();
                    assert_eq!(writer.query(read()).await.unwrap()["users"], 3);
                    writer.flush_writer().await.unwrap();
                    let reader = HelixDB::open_reader(HelixDbSource::InMemoryToken {
                        token: token.clone(),
                    })
                    .await
                    .unwrap();
                    assert_eq!(reader.query(read()).await.unwrap()["users"], 3);
                    // Keep the ordinary reader open while the membership row becomes empty
                    // and is recreated. Allow three default manifest polling intervals.
                    for expected in [0, 1] {
                        if expected == 0 {
                            writer
                                .query(QueryRequest::write(
                                    write_batch()
                                        .var_as("deleted", g().n_with_label("User").drop())
                                        .returning(Vec::<String>::new()),
                                ))
                                .await
                                .unwrap();
                        } else {
                            writer.query(write()).await.unwrap();
                        }
                        assert_eq!(writer.query(read()).await.unwrap()["users"], expected);
                        let published = writer.flush_writer().await.unwrap();
                        let replay = tokio::time::timeout(Duration::from_secs(30), async {
                            while reader.visible_sequence().await.unwrap() < published {
                                tokio::time::sleep(Duration::from_millis(10)).await;
                            }
                        })
                        .await;
                        assert!(
                            replay.is_ok(),
                            "reader sequence {:?}, published {:?}, rows {:?}",
                            reader.visible_sequence().await.unwrap(),
                            published,
                            reader.query(read()).await.unwrap()
                        );
                        assert_eq!(reader.query(read()).await.unwrap()["users"], expected);
                    }
                    reader.close().await.unwrap();
                    assert_eq!(
                        values::decode_metadata_value(
                            &writer.inner_db().get(&version_key).await.unwrap().unwrap()
                        )
                        .unwrap(),
                        IndexV2MetadataValue::StorageVersion(IndexStorageVersion::CURRENT)
                    );
                    writer.close().await.unwrap();
                    let reopened = HelixDB::open(HelixDbSource::InMemoryToken { token })
                        .await
                        .unwrap();
                    assert_eq!(reopened.query(read()).await.unwrap()["users"], 1);
                    reopened.close().await.unwrap();
                });
        })
        .unwrap()
        .join()
        .unwrap();
}

#[tokio::test]
async fn storage_version_after_max_supported_is_rejected_without_downgrade() {
    use crate::encoding::v2::{keys, values};
    use crate::index_lifecycle::{IndexStorageVersion, IndexV2MetadataValue};

    // Exercise each public startup role against its own persisted store.
    for role in [
        "reader",
        "embedded",
        "managed-bootstrap",
        "managed-failover",
    ] {
        let token = ProcessLocalDatabaseToken::new(format!("reject-next-version-{role}")).unwrap();
        let source = || HelixDbSource::InMemoryToken {
            token: token.clone(),
        };
        let writer = HelixDB::open(source()).await.unwrap();
        let key = keys::ManagedIndexKey::Global {
            kind: keys::GlobalKey::StorageVersion,
        }
        .to_bytes();
        let marker = values::encode_metadata_value(&IndexV2MetadataValue::StorageVersion(
            IndexStorageVersion::new(IndexStorageVersion::MAX_SUPPORTED.get() + 1).unwrap(),
        ));
        writer.inner_db().put(&key, marker.clone()).await.unwrap();
        writer.inner_db().flush().await.unwrap();
        writer.close().await.unwrap();

        let result = match role {
            "reader" => HelixDB::open_reader(source()).await,
            "embedded" => HelixDB::open(source()).await,
            "managed-bootstrap" | "managed-failover" => {
                HelixDB::open_managed_writer_with_config(
                    source(),
                    DbConfig::new(),
                    NonZeroU64::new(10).unwrap(),
                    if role == "managed-bootstrap" {
                        ManagedWriterOpenIntent::Bootstrap
                    } else {
                        ManagedWriterOpenIntent::Failover
                    },
                )
                .await
            }
            _ => unreachable!("all startup roles are listed above"),
        };
        let Err(error) = result else {
            panic!("{role} accepted a version after the supported maximum");
        };
        if role == "managed-bootstrap" {
            // Bootstrap is only valid for a pristine store, regardless of its version.
            assert!(
                matches!(
                    error,
                    HelixDbError::WriterMigrationRequired {
                        requirement:
                            crate::error::WriterMigrationRequirement::IncompleteStorageSchema,
                    }
                ),
                "{error}"
            );
        } else {
            assert!(
                matches!(
                    error,
                    HelixDbError::UnsupportedIndexStorageVersion {
                        found: 11,
                        supported: 10,
                    }
                ),
                "{role}: {error}"
            );
        }
        let raw = DbReader::builder(token.database().to_string(), token.object_store())
            .with_merge_operator(Arc::new(merge_operator::HelixMergeOperator::new()))
            .build()
            .await
            .unwrap();
        assert_eq!(
            raw.get(&key).await.unwrap(),
            Some(marker),
            "{role} changed the marker"
        );
        raw.close().await.unwrap();
    }
}

#[tokio::test]
async fn version_four_store_upgrades_by_rewriting_only_its_marker() {
    use crate::encoding::v2::{keys, values};
    use crate::index_lifecycle::{IndexStorageVersion, IndexV2MetadataValue};

    async fn raw_rows(token: &ProcessLocalDatabaseToken) -> Vec<(bytes::Bytes, bytes::Bytes)> {
        let raw = DbReader::builder(token.database().to_string(), token.object_store())
            .with_merge_operator(Arc::new(merge_operator::HelixMergeOperator::new()))
            .build()
            .await
            .unwrap();
        let mut rows = raw.scan(..).await.unwrap();
        let mut collected = Vec::new();
        while let Some(row) = rows.next().await.unwrap() {
            collected.push((row.key, row.value));
        }
        raw.close().await.unwrap();
        collected
    }

    let token = ProcessLocalDatabaseToken::new("upgrade-version-four").unwrap();
    let source = || HelixDbSource::InMemoryToken {
        token: token.clone(),
    };
    let key = keys::ManagedIndexKey::Global {
        kind: keys::GlobalKey::StorageVersion,
    }
    .to_bytes();
    let marker = |version: IndexStorageVersion| {
        values::encode_metadata_value(&IndexV2MetadataValue::StorageVersion(version))
    };
    // Without the background worker, whose steps record their own
    // progress later, only the startup migrations write.
    let embedded = || {
        HelixDB::open_with_config(
            source(),
            DbConfig::new().with_migration_tuning(
                config::MigrationTuning::default()
                    .with_worker_mode(config::MigrationWorkerMode::Disabled),
            ),
        )
    };

    // A store as the last version-4 release leaves it: fully initialized,
    // with the V4 cleanup and tenant-envelope markers set.
    let writer = embedded().await.unwrap();
    writer
        .inner_db()
        .put(&key, marker(IndexStorageVersion::EQUALITY_BITMAPS))
        .await
        .unwrap();
    writer.inner_db().flush().await.unwrap();
    writer.close().await.unwrap();
    let before = raw_rows(&token).await;

    // Readers serve it before its writer upgrades.
    let reader = HelixDB::open_reader(source()).await.unwrap();
    reader.close().await.unwrap();

    // Recovery-only managed failover never migrates.
    let Err(error) = HelixDB::open_managed_writer_with_config(
        source(),
        DbConfig::new(),
        NonZeroU64::new(10).unwrap(),
        ManagedWriterOpenIntent::Failover,
    )
    .await
    else {
        panic!("managed failover upgraded a version-four store");
    };
    assert!(
        matches!(
            error,
            HelixDbError::WriterMigrationRequired {
                requirement: crate::error::WriterMigrationRequirement::StorageVersion {
                    found: 4,
                    target: 8,
                },
            }
        ),
        "{error}"
    );
    assert_eq!(raw_rows(&token).await, before, "failover changed storage");

    // An embedded writer publishes the current marker and nothing else.
    let writer = embedded().await.unwrap();
    writer.close().await.unwrap();
    let after = raw_rows(&token).await;
    let expected = before
        .iter()
        .map(|(row_key, value)| {
            if row_key.as_ref() == key.as_ref() {
                (row_key.clone(), marker(IndexStorageVersion::CURRENT))
            } else {
                (row_key.clone(), value.clone())
            }
        })
        .collect::<Vec<_>>();
    assert_eq!(after, expected);

    // Reopening a current store rewrites nothing.
    let writer = embedded().await.unwrap();
    writer.close().await.unwrap();
    assert_eq!(raw_rows(&token).await, after);
}

#[tokio::test]
async fn managed_writer_epoch_rejects_equal_and_lower_claims() {
    let token = ProcessLocalDatabaseToken::new("facade-managed-writer-stale-claims").unwrap();
    let source = || HelixDbSource::InMemoryToken {
        token: token.clone(),
    };

    let writer = HelixDB::open_managed_writer_with_config(
        source(),
        DbConfig::new(),
        NonZeroU64::new(11).unwrap(),
        ManagedWriterOpenIntent::Bootstrap,
    )
    .await
    .expect("epoch 11 writer opens");
    assert_eq!(writer.storage_writer_epoch().map(NonZeroU64::get), Some(11));

    for stale_epoch in [10, 11] {
        let Err(error) = HelixDB::open_managed_writer_with_config(
            source(),
            DbConfig::new(),
            NonZeroU64::new(stale_epoch).unwrap(),
            ManagedWriterOpenIntent::Failover,
        )
        .await
        else {
            panic!("equal and lower epochs must be rejected")
        };
        let HelixDbError::Storage(error) = error else {
            panic!("stale epoch must fail at the SlateDB fence boundary")
        };
        assert_eq!(
            error.kind(),
            slatedb::ErrorKind::Closed(slatedb::CloseReason::Fenced)
        );
        assert_eq!(writer.storage_writer_epoch().map(NonZeroU64::get), Some(11));
    }

    let transaction = writer
        .inner_db()
        .begin(slatedb::IsolationLevel::Snapshot)
        .expect("current writer remains open after rejected claims");
    transaction
        .put(b"current-writer", b"still-authoritative")
        .expect("current writer stages after rejected claims");
    transaction
        .commit()
        .await
        .expect("rejected stale claims do not fence the current writer");
    writer.close().await.expect("epoch 11 writer closes");
}

#[tokio::test]
async fn managed_writer_epoch_fences_an_inflight_old_transaction() {
    let token = ProcessLocalDatabaseToken::new("facade-managed-writer-inflight-fence").unwrap();
    let source = || HelixDbSource::InMemoryToken {
        token: token.clone(),
    };

    let old_writer = HelixDB::open_managed_writer_with_config(
        source(),
        DbConfig::new(),
        NonZeroU64::new(20).unwrap(),
        ManagedWriterOpenIntent::Bootstrap,
    )
    .await
    .expect("epoch 20 writer opens");
    let old_transaction = old_writer
        .inner_db()
        .begin(slatedb::IsolationLevel::Snapshot)
        .expect("old transaction begins before fencing");
    old_transaction
        .put(b"old-writer", b"must-not-commit")
        .expect("old transaction stages before fencing");

    let new_writer = HelixDB::open_managed_writer_with_config(
        source(),
        DbConfig::new(),
        NonZeroU64::new(21).unwrap(),
        ManagedWriterOpenIntent::Failover,
    )
    .await
    .expect("epoch 21 writer fences epoch 20");
    let new_transaction = new_writer
        .inner_db()
        .begin(slatedb::IsolationLevel::Snapshot)
        .expect("new writer transaction begins");
    new_transaction
        .put(b"new-writer", b"committed")
        .expect("new writer stages a write");
    new_transaction
        .commit()
        .await
        .expect("new writer commits after its fence");

    let old_error = old_transaction
        .commit()
        .await
        .expect_err("old transaction must not commit after epoch 21 opens");
    assert_eq!(
        old_error.kind(),
        slatedb::ErrorKind::Closed(slatedb::CloseReason::Fenced)
    );
    assert!(matches!(
        HelixDbError::from_storage_commit(old_error),
        HelixDbError::WriterFencedCommitOutcomeUnknown
    ));

    let Err(delayed) = HelixDB::open_managed_writer_with_config(
        source(),
        DbConfig::new(),
        NonZeroU64::new(20).unwrap(),
        ManagedWriterOpenIntent::Failover,
    )
    .await
    else {
        panic!("delayed epoch 20 open cannot fence epoch 21")
    };
    let HelixDbError::Storage(delayed) = delayed else {
        panic!("delayed stale open must fail at the SlateDB fence boundary")
    };
    assert_eq!(
        delayed.kind(),
        slatedb::ErrorKind::Closed(slatedb::CloseReason::Fenced)
    );

    new_writer
        .flush_writer()
        .await
        .expect("new writer publishes committed data");
    new_writer.close().await.expect("epoch 21 writer closes");
    old_writer
        .close()
        .await
        .expect("fenced old writer closes idempotently");

    let reader = HelixDB::open_reader(source())
        .await
        .expect("reader observes latest epoch");
    assert_eq!(reader.storage_writer_epoch().map(NonZeroU64::get), Some(21));
    let HelixStorage::Reader(raw_reader) = reader.storage() else {
        panic!("reader open returns reader storage")
    };
    assert_eq!(
        raw_reader.get(b"new-writer").await.unwrap().as_deref(),
        Some(b"committed".as_slice())
    );
    assert_eq!(raw_reader.get(b"old-writer").await.unwrap(), None);
    reader.close().await.expect("reader closes");
}

/// A writer that flushes its memtable before a handoff leaves the next
/// writer only the WAL written after the flush and keeps every committed
/// row. A reader cannot flush at all.
#[tokio::test]
async fn flushing_the_writer_memtable_moves_the_replay_point_past_its_rows() {
    let token = ProcessLocalDatabaseToken::new("facade-flush-writer-memtable").unwrap();
    let source = || HelixDbSource::InMemoryToken {
        token: token.clone(),
    };
    let old_writer = HelixDB::open_managed_writer_with_config(
        source(),
        DbConfig::new(),
        NonZeroU64::new(1).unwrap(),
        ManagedWriterOpenIntent::Bootstrap,
    )
    .await
    .expect("epoch 1 writer opens");
    let storage = old_writer.inner_db();
    for index in 0..3_u8 {
        let transaction = storage
            .begin(slatedb::IsolationLevel::Snapshot)
            .expect("writer begins");
        transaction
            .put([b'k', index], b"committed")
            .expect("writer stages");
        transaction.commit().await.expect("writer commits");
        old_writer
            .flush_writer()
            .await
            .expect("each commit gets a WAL");
    }
    let before = storage.manifest();
    assert!(before.l0().is_empty(), "the commits are only in the WAL");

    old_writer
        .flush_writer_memtable()
        .await
        .expect("an open writer flushes its memtable");
    let after = storage.manifest();
    assert!(
        after.replay_after_wal_id() >= before.replay_after_wal_id() + 3,
        "the replay point moves past the WAL of every commit: {} then {}",
        before.replay_after_wal_id(),
        after.replay_after_wal_id()
    );
    assert!(!after.l0().is_empty(), "the memtable became an L0 table");

    let new_writer = HelixDB::open_managed_writer_with_config(
        source(),
        DbConfig::new(),
        NonZeroU64::new(2).unwrap(),
        ManagedWriterOpenIntent::Failover,
    )
    .await
    .expect("epoch 2 writer fences the flushed writer");
    assert_eq!(
        new_writer.inner_db().manifest().replay_after_wal_id(),
        after.replay_after_wal_id(),
        "the new writer replays only the WAL written after the flush"
    );
    for index in 0..3_u8 {
        assert_eq!(
            new_writer
                .inner_db()
                .get([b'k', index])
                .await
                .unwrap()
                .as_deref(),
            Some(b"committed".as_slice())
        );
    }

    new_writer.close().await.expect("epoch 2 writer closes");
    old_writer.close().await.expect("fenced writer closes");

    let reader = HelixDB::open_reader(source()).await.expect("reader opens");
    assert!(matches!(
        reader.flush_writer_memtable().await,
        Err(HelixDbError::WriterModeRequired { .. })
    ));
    reader.close().await.expect("reader closes");
}

#[tokio::test]
async fn concurrent_managed_writer_epoch_claim_has_one_winner() {
    let token = ProcessLocalDatabaseToken::new("facade-managed-writer-concurrent-claim").unwrap();
    let source = || HelixDbSource::InMemoryToken {
        token: token.clone(),
    };
    let epoch = NonZeroU64::new(30).unwrap();

    let (left, right) = tokio::join!(
        HelixDB::open_managed_writer_with_config(
            source(),
            DbConfig::new(),
            epoch,
            ManagedWriterOpenIntent::Bootstrap,
        ),
        HelixDB::open_managed_writer_with_config(
            source(),
            DbConfig::new(),
            epoch,
            ManagedWriterOpenIntent::Bootstrap,
        ),
    );
    let (writer, error) = match (left, right) {
        (Ok(writer), Err(error)) | (Err(error), Ok(writer)) => (writer, error),
        (Ok(_), Ok(_)) => panic!("equal concurrent epochs cannot both open"),
        (Err(_), Err(_)) => panic!("one exact epoch claimant must win"),
    };
    let HelixDbError::Storage(error) = error else {
        panic!("losing equal claim must fail at the SlateDB fence boundary")
    };
    assert_eq!(
        error.kind(),
        slatedb::ErrorKind::Closed(slatedb::CloseReason::Fenced)
    );
    assert_eq!(writer.storage_writer_epoch().map(NonZeroU64::get), Some(30));
    writer.close().await.expect("winning writer closes");
}

/// The managed writer runs the equality-bitmap migration, whose failpoints
/// other tests arm process-wide, so this contract runs in its own process.
#[test]
fn old_storage_reader_stays_available_until_managed_writer_migrates() {
    crate::test_isolation::in_own_process(|| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("contract runtime builds")
            .block_on(old_storage_reader_contract());
    });
}

async fn old_storage_reader_contract() {
    let token = ProcessLocalDatabaseToken::new("facade-reader-before-writer-migration").unwrap();
    let source = || HelixDbSource::InMemoryToken {
        token: token.clone(),
    };
    let fixture = HelixDB::open(source()).await.expect("fixture writer opens");
    crate::migrations::make_legacy_equality_fixture(&fixture.inner_db(), 2)
        .await
        .expect("fixture becomes exact storage version two");
    fixture
        .inner_db()
        .delete(b"\xFFkv_migration_ready:index_storage_v4_cleanup")
        .await
        .expect("version four cleanup marker is removed");
    fixture.close().await.expect("fixture writer closes");

    let reader = HelixDB::open_reader(source())
        .await
        .expect("compatible old storage remains readable");
    assert_eq!(reader.mode(), HelixDbMode::ReadOnly);
    reader.close().await.expect("old-storage reader closes");

    let Err(error) = HelixDB::open_managed_writer_with_config(
        source(),
        DbConfig::new(),
        NonZeroU64::new(2).unwrap(),
        ManagedWriterOpenIntent::Failover,
    )
    .await
    else {
        panic!("recovery-only failover must not migrate old storage")
    };
    assert!(matches!(
        error,
        HelixDbError::WriterMigrationRequired {
            requirement: crate::error::WriterMigrationRequirement::StorageVersion {
                found: 2,
                target: 8,
            },
        }
    ));

    let authorization = ManagedMigrationAuthorization::new(
        "controlled-v2-to-v4",
        "v2",
        NonZeroU32::new(MANAGED_STORAGE_SCHEMA_VERSION).unwrap(),
    )
    .expect("valid controlled migration authorization");
    let writer = HelixDB::open_managed_writer_with_config(
        source(),
        DbConfig::new(),
        NonZeroU64::new(3).unwrap(),
        ManagedWriterOpenIntent::ControlledMigration(authorization),
    )
    .await
    .expect("authorized managed writer owns and completes migration");
    writer.close().await.expect("migrated writer closes");
    let reader = HelixDB::open_reader(source())
        .await
        .expect("reader reopens after migration");
    reader.close().await.expect("migrated reader closes");
}

#[tokio::test]
async fn incomplete_tenant_envelope_rejects_production_and_test_reader_opens() {
    let token = ProcessLocalDatabaseToken::new("facade-incomplete-tenant-reader").unwrap();
    let source = || HelixDbSource::InMemoryToken {
        token: token.clone(),
    };
    let writer = HelixDB::open(source()).await.expect("fixture writer opens");
    writer
        .inner_db()
        .delete(b"\xFFkv_migration_ready:tenant_key_envelope_v1")
        .await
        .expect("tenant readiness marker is removed");
    writer
        .inner_db()
        .flush()
        .await
        .expect("incomplete migration state becomes reader-visible");
    writer.close().await.expect("fixture writer closes");

    for result in [
        HelixDB::open_reader(source()).await,
        HelixDB::open_reader_with_object_store_for_tests(
            token.database().to_string(),
            token.object_store(),
        )
        .await,
    ] {
        assert!(matches!(
            result,
            Err(HelixDbError::WriterMigrationRequired {
                requirement: crate::error::WriterMigrationRequirement::IncompleteStorageSchema,
            })
        ));
    }
}

#[tokio::test]
async fn reader_catalog_refresh_observes_remote_activation_and_drop_without_reopen() {
    let token = ProcessLocalDatabaseToken::new("facade-catalog-refresh").unwrap();
    let writer = HelixDB::open(HelixDbSource::InMemoryToken {
        token: token.clone(),
    })
    .await
    .expect("writer opens");
    writer
        .inner_db()
        .flush()
        .await
        .expect("bootstrap becomes reader-visible");
    let reader = HelixDB::open_reader(HelixDbSource::InMemoryToken {
        token: token.clone(),
    })
    .await
    .expect("reader opens before lifecycle changes");
    let scope = DataScope::LegacyUnscoped;
    let key = helix_planner::catalog::ScopedPropertyKey::try_new("User", "email")
        .expect("valid index key");
    let receipt = writer
        .enqueue_index_create(
            scope,
            &ir::IndexDdlCreateSpec::NodeEquality {
                key: key.clone(),
                uniqueness: helix_planner::catalog::IndexUniqueness::NonUnique,
            },
            ir::IndexCreateMode::ErrorIfExists,
        )
        .await
        .expect("create is enqueued");
    let index_lifecycle::IndexDdlReceipt::Accepted {
        operation_id: create_operation,
        ..
    } = receipt
    else {
        panic!("new CREATE must return an accepted receipt");
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match writer
                .get_index_operation(scope, create_operation)
                .await
                .expect("create status loads")
            {
                index_lifecycle::IndexOperationStatus::Succeeded { .. } => break,
                index_lifecycle::IndexOperationStatus::Blocked { .. }
                | index_lifecycle::IndexOperationStatus::Aborted { .. } => {
                    panic!("empty secondary build must succeed")
                }
                index_lifecycle::IndexOperationStatus::Queued { .. }
                | index_lifecycle::IndexOperationStatus::Running { .. } => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        }
    })
    .await
    .expect("create worker converges");
    writer
        .inner_db()
        .flush()
        .await
        .expect("activation becomes reader-visible");
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match reader.refresh_runtime_catalog(scope).await {
                Ok(())
                    if reader
                        .runtime_config_snapshot_loaded(scope)
                        .has_scoped_equality_index("User", "email") =>
                {
                    break;
                }
                Ok(()) | Err(HelixDbError::RequestReadViewChanged) => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(error) => panic!("reader activation refresh failed: {error}"),
            }
        }
    })
    .await
    .expect("already-open reader observes activation");

    let receipt = writer
        .enqueue_index_drop(
            scope,
            &ir::IndexDdlDropSpec::NodeEquality {
                key,
                uniqueness: helix_planner::catalog::IndexUniqueness::NonUnique,
            },
        )
        .await
        .expect("drop is enqueued");
    let index_lifecycle::IndexDdlReceipt::Accepted {
        operation_id: drop_operation,
        ..
    } = receipt
    else {
        panic!("new DROP must return an accepted receipt");
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match writer
                .get_index_operation(scope, drop_operation)
                .await
                .expect("drop status loads")
            {
                index_lifecycle::IndexOperationStatus::Succeeded { .. } => break,
                index_lifecycle::IndexOperationStatus::Blocked { .. }
                | index_lifecycle::IndexOperationStatus::Aborted { .. } => {
                    panic!("unleased empty secondary drop must succeed")
                }
                index_lifecycle::IndexOperationStatus::Queued { .. }
                | index_lifecycle::IndexOperationStatus::Running { .. } => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        }
    })
    .await
    .expect("drop worker converges");
    writer
        .inner_db()
        .flush()
        .await
        .expect("drop becomes reader-visible");
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match reader.refresh_runtime_catalog(scope).await {
                Ok(())
                    if !reader
                        .runtime_config_snapshot_loaded(scope)
                        .has_scoped_equality_index("User", "email") =>
                {
                    break;
                }
                Ok(()) | Err(HelixDbError::RequestReadViewChanged) => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(error) => panic!("reader drop refresh failed: {error}"),
            }
        }
    })
    .await
    .expect("already-open reader observes drop");

    reader.close().await.expect("reader closes");
    writer.close().await.expect("writer closes");
}
#[test]
fn vector_runtime_owns_configured_simhasher_limits() {
    let settings = config::VectorMemorySettings::default().with_simhasher_cache(
        config::SimHasherCacheSettings::try_new(3 * 64 * core::mem::size_of::<f32>(), 2).unwrap(),
    );
    let cache = VectorMemoryCache::new(
        settings,
        search::vector::VectorCacheVisibility::ExactSequence,
    );
    assert!(cache.simhasher_registry.validate_dimension(3).is_ok());
    assert!(cache.simhasher_registry.validate_dimension(4).is_err());
}

#[tokio::test]
async fn public_vector_refresh_hydrates_the_canonical_active_generation() {
    use bytes::Bytes;
    use slatedb::IsolationLevel;

    use crate::encoding::v2::keys::indexes::vector::{VectorKey, VectorUpperVectorKey};
    use crate::encoding::v2::keys::ScopedKey;
    use crate::encoding::v2::keys::{DataKey, DataKeyKind};
    use crate::encoding::v2::values::encode_index_record;

    let db = HelixDB::open(HelixDbSource::InMemory {
        database: "facade-canonical-vector-hydration".to_string(),
    })
    .await
    .expect("writer opens");
    let refresh_task = db
        .inner
        .caches
        .vector_memory
        .refresh_task
        .lock()
        .await
        .take()
        .expect("writer owns the refresh task");
    refresh_task.stop().await;

    let scope = DataScope::LegacyUnscoped;
    let definition = ValidatedDynamicIndexDefinition::try_from(
        config::VectorIndexDefinition::new_node(
            "Document",
            "embedding",
            3,
            search::vector::VectorDistanceMetric::Euclidean,
        )
        .unwrap(),
    )
    .unwrap();
    let ValidatedDynamicIndexDefinition::Vector(vector) = &definition else {
        unreachable!("the fixture constructs a vector definition")
    };
    let descriptor = index_lifecycle::VectorGenerationDescriptor::for_definition(vector);
    let physical_index_id = index_lifecycle::VectorPhysicalIndexId::new(707).unwrap();
    let record = index_lifecycle::IndexRecordV2::building(
        index_lifecycle::IndexId::new(70).unwrap(),
        definition,
        index_lifecycle::IndexRevision::initial(),
        index_lifecycle::PhysicalGeneration::Vector {
            generation: index_lifecycle::IndexGenerationId::initial(),
            layout: index_lifecycle::VectorPhysicalLayout::Unpartitioned { physical_index_id },
            descriptor,
        },
        index_lifecycle::IndexOperationId::new_v4(),
    )
    .unwrap()
    .transition(index_lifecycle::IndexStateTransition::Activate)
    .unwrap();
    let active = index_lifecycle::ActiveIndexHandle::try_from_record(scope, &record).unwrap();
    let generation = search::vector::ValidatedVectorGenerationHandle::try_from_active_current(
        &active,
        physical_index_id,
    )
    .unwrap();
    let record_key = crate::encoding::v2::keys::ManagedIndexKey::Data {
        scope,
        kind: ScopedKey::index_record(record.identity().clone()),
    }
    .to_bytes();
    let vector_key = DataKey::Data {
        scope,
        kind: DataKeyKind::Vector(VectorKey::UpperVector(VectorUpperVectorKey::new(
            physical_index_id.get(),
            7,
        ))),
    }
    .to_bytes();
    let HelixStorage::Writer(writer) = db.storage() else {
        unreachable!("the fixture opens writer storage")
    };
    let transaction = writer.db().begin(IsolationLevel::Snapshot).unwrap();
    transaction
        .put(record_key, encode_index_record(&record))
        .unwrap();
    transaction
        .put(vector_key, Bytes::from_static(b"canonical"))
        .unwrap();
    transaction.commit().await.unwrap();

    db.refresh_vector_memory_cache().await.unwrap();

    let guard = db
        .vector_cache_registry()
        .resident_guard_for(&generation)
        .unwrap();
    assert_eq!(
        guard.store().get_upper_vector(7).as_deref(),
        Some(b"canonical".as_slice())
    );
    drop(guard);
    db.close().await.unwrap();
}

/// A planning load from older canonical rows never replaces a newer
/// cached load, but still serves the request that made it.
#[test]
fn planning_publication_never_replaces_a_newer_observation() {
    let scope = tenant_scope("0000000000000000000000000F");
    let mut state = HelixRuntimeState::new(
        DataScope::LegacyUnscoped,
        index_lifecycle::LoadedV2ScopeCatalog::new(DataScope::LegacyUnscoped),
    );
    let catalog = || index_lifecycle::LoadedV2ScopeCatalog::new(scope);
    let newer = CatalogObservation::ReaderSequence(12);
    let older = CatalogObservation::ReaderSequence(10);

    let published = state.publish_planning_catalog(scope, catalog(), newer);
    let generation = state.generation(scope);
    let unpublished = state.publish_planning_catalog(scope, catalog(), older);
    assert!(!Arc::ptr_eq(&published, &unpublished));
    assert_eq!(
        state.generation(scope),
        generation,
        "the older load is not cached"
    );
    assert!(state.reusable_catalog(scope, newer).is_some());
    assert!(state.reusable_catalog(scope, older).is_none());

    state.publish_planning_catalog(scope, catalog(), newer);
    assert_eq!(
        state.generation(scope),
        generation.next(),
        "an equal observation replaces the cached load"
    );
    state.replace_catalog(scope, catalog(), CatalogObservation::Unverified);
    state.publish_planning_catalog(scope, catalog(), older);
    assert!(
        state.reusable_catalog(scope, older).is_some(),
        "an unverified load is never newer than a planning load"
    );
    assert!(!CatalogObservation::Unverified.supersedes(older));
    assert!(!older.supersedes(CatalogObservation::Unverified));
}

#[test]
fn runtime_state_tracks_loaded_catalogs_per_scope() {
    let scope = tenant_scope("0000000000000000000000000A");
    let mut state = HelixRuntimeState::new(
        DataScope::LegacyUnscoped,
        index_lifecycle::LoadedV2ScopeCatalog::new(DataScope::LegacyUnscoped),
    );
    assert_eq!(
        state.generation(DataScope::LegacyUnscoped),
        CatalogGeneration::INITIAL
    );
    state.replace_catalog(
        scope,
        index_lifecycle::LoadedV2ScopeCatalog::new(scope),
        CatalogObservation::Unverified,
    );
    assert_eq!(state.generation(scope), CatalogGeneration::INITIAL);
    state.replace_catalog(
        scope,
        index_lifecycle::LoadedV2ScopeCatalog::new(scope),
        CatalogObservation::Unverified,
    );
    assert_eq!(state.generation(scope), CatalogGeneration::INITIAL.next());
    let _ = state.planner_snapshot(scope);
    assert_eq!(
        state.loaded_scopes(),
        vec![DataScope::LegacyUnscoped, scope]
    );
}

#[test]
fn runtime_catalog_replacement_removes_stale_dynamic_rows() {
    let scope = DataScope::LegacyUnscoped;
    let definition = ValidatedDynamicIndexDefinition::try_from(
        config::SecondaryIndexDefinition::node_equality("User", "email")
            .expect("dynamic index is valid"),
    )
    .expect("dynamic definition validates");
    let building = index_lifecycle::IndexRecordV2::building(
        index_lifecycle::IndexId::initial(),
        definition.clone(),
        index_lifecycle::IndexRevision::initial(),
        index_lifecycle::PhysicalGeneration::Secondary {
            generation: index_lifecycle::IndexGenerationId::initial(),
        },
        index_lifecycle::IndexOperationId::new_v4(),
    )
    .expect("building record is valid");
    let active = building
        .transition(index_lifecycle::IndexStateTransition::Activate)
        .expect("building record activates");
    let mut loaded = index_lifecycle::LoadedV2ScopeCatalog::new(scope);
    loaded
        .insert_active(&active)
        .expect("active row enters initial catalog");
    let mut state = HelixRuntimeState::new(scope, loaded);

    assert!(state
        .catalog(scope)
        .has_scoped_equality_index("User", "email"));
    state.replace_catalog(
        scope,
        index_lifecycle::LoadedV2ScopeCatalog::new(scope),
        CatalogObservation::Unverified,
    );
    assert!(!state
        .catalog(scope)
        .has_scoped_equality_index("User", "email"));
}

#[tokio::test]
async fn writer_facade_exposes_storage_cache_and_scoped_runtime_contracts() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db = HelixDB::open_with_object_store("facade-writer", Arc::clone(&store))
        .await
        .expect("writer opens");
    assert_eq!(db.mode(), HelixDbMode::Writer);
    assert_eq!(db.mode().as_str(), "writer");
    assert!(db.is_writer_mode());
    assert!(!db.is_reader_mode());
    assert_eq!(db.path(), "facade-writer");
    assert!(Arc::ptr_eq(db.object_store(), &store));
    let _ = db.config();
    let _ = db.index_catalog_snapshot();
    let _ = db.planner_context(ParamBindings::default());
    let scope = tenant_scope("0000000000000000000000000A");
    let _ = db
        .planner_context_scoped(ParamBindings::default(), scope)
        .await
        .expect("scoped planner context");
    assert_eq!(
        db.runtime_config_snapshot_loaded(scope)
            .vector_indexes()
            .count(),
        0
    );
    let _ = db.runtime_catalog_snapshot();
    let _ = db
        .runtime_catalog_snapshot_scoped(scope)
        .await
        .expect("scoped catalog");

    let HelixStorage::Writer(writer) = db.storage() else {
        panic!("writer handle expected");
    };
    let _ = writer.db();
    let first_node = writer.node_ids().allocate().await.expect("node id");
    let first_edge = writer.edge_ids().allocate().await.expect("edge id");
    assert_eq!(first_node, 0);
    assert_eq!(first_edge, 0);
    assert_eq!(
        db.inner_db().as_ref() as *const Db,
        writer.db() as *const Db
    );
    db.refresh_vector_memory_cache()
        .await
        .expect("empty vector refresh");

    let request = QueryRequest::read(
        read_batch()
            .var_as("nodes", g().n_with_label("Missing").count())
            .returning(["nodes"]),
    );
    assert_eq!(
        db.query(request.clone()).await.expect("query").get("nodes"),
        Some(&serde_json::json!(0))
    );
    assert_eq!(
        db.query_scoped(request, scope)
            .await
            .expect("scoped query")
            .get("nodes"),
        Some(&serde_json::json!(0))
    );
    assert!(db.query_json(b"not-json").await.is_err());
    db.close().await.expect("writer closes");
}

#[tokio::test]
async fn open_with_config_applies_lease_size_to_both_id_allocators() {
    let config = DbConfig::new()
        .try_with_id_lease_size(7)
        .expect("nonzero lease size is valid")
        .with_id_lease_refill_threshold(3);
    let db = HelixDB::open_with_config(
        HelixDbSource::InMemory {
            database: "configured-id-lease-size".to_string(),
        },
        config,
    )
    .await
    .expect("writer opens with custom ID leasing");
    let HelixStorage::Writer(writer) = db.storage() else {
        panic!("writer handle expected")
    };

    assert_eq!(writer.node_ids().allocate().await.unwrap(), 0);
    assert_eq!(writer.edge_ids().allocate().await.unwrap(), 0);
    assert_eq!(writer.node_ids().remaining_in_lease(), 6);
    assert_eq!(writer.edge_ids().remaining_in_lease(), 6);

    db.close().await.expect("writer closes");
}

#[tokio::test]
async fn concurrent_close_joins_one_writer_worker_and_is_idempotent() {
    let db = Arc::new(
        HelixDB::open(HelixDbSource::InMemory {
            database: "concurrent-close-worker".to_string(),
        })
        .await
        .expect("writer opens"),
    );
    assert!(db.inner.index_worker.lock().await.is_some());

    let (first, second, third) = tokio::join!(db.close(), db.close(), db.close());
    first.expect("first close succeeds");
    second.expect("concurrent close succeeds");
    third.expect("concurrent close succeeds");
    db.close().await.expect("later close remains idempotent");

    assert!(db.inner.index_worker.lock().await.is_none());
    assert!(matches!(
        *db.inner.close_state.lock().await,
        CloseState::Closed
    ));
}

#[tokio::test]
async fn disabled_secondary_public_steps_survive_concurrency_close_and_reopen() {
    let token = ProcessLocalDatabaseToken::new("disabled-secondary-public-steps").unwrap();
    let disabled_config = || {
        DbConfig::new().with_secondary_index_lifecycle_tuning(
            config::SecondaryIndexLifecycleTuning::default()
                .with_worker_mode(config::SecondaryIndexLifecycleWorkerMode::Disabled),
        )
    };
    let db = HelixDB::open_with_config(
        HelixDbSource::InMemoryToken {
            token: token.clone(),
        },
        disabled_config(),
    )
    .await
    .expect("Disabled-mode writer opens");
    assert!(!db
        .process_secondary_index_lifecycle_once()
        .await
        .expect("empty queue scan succeeds"));

    let scope = DataScope::LegacyUnscoped;
    let key = helix_planner::catalog::ScopedPropertyKey::try_new("User", "email")
        .expect("valid secondary key");
    let receipt = db
        .enqueue_index_create(
            scope,
            &ir::IndexDdlCreateSpec::NodeEquality {
                key: key.clone(),
                uniqueness: helix_planner::catalog::IndexUniqueness::NonUnique,
            },
            ir::IndexCreateMode::ErrorIfExists,
        )
        .await
        .expect("CREATE is durably accepted");
    let index_lifecycle::IndexDdlReceipt::Accepted { operation_id, .. } = receipt else {
        panic!("fresh CREATE must enqueue");
    };

    let (first, second) = tokio::join!(
        db.process_secondary_index_lifecycle_once(),
        db.process_secondary_index_lifecycle_once()
    );
    assert!(first.expect("first serialized step succeeds"));
    assert!(second.expect("second serialized step succeeds"));
    db.close().await.expect("partially built writer closes");

    let reopened = HelixDB::open_with_config(
        HelixDbSource::InMemoryToken {
            token: token.clone(),
        },
        disabled_config(),
    )
    .await
    .expect("queued build reopens");
    for _ in 0..16 {
        match reopened
            .get_index_operation(scope, operation_id)
            .await
            .expect("CREATE status remains readable")
        {
            index_lifecycle::IndexOperationStatus::Succeeded { .. } => break,
            index_lifecycle::IndexOperationStatus::Blocked { .. }
            | index_lifecycle::IndexOperationStatus::Aborted { .. } => {
                panic!("empty CREATE must succeed")
            }
            index_lifecycle::IndexOperationStatus::Queued { .. }
            | index_lifecycle::IndexOperationStatus::Running { .. } => {
                assert!(reopened
                    .process_secondary_index_lifecycle_once()
                    .await
                    .expect("reopened CREATE step succeeds"));
            }
        }
    }
    assert!(matches!(
        reopened
            .get_index_operation(scope, operation_id)
            .await
            .expect("terminal CREATE reads"),
        index_lifecycle::IndexOperationStatus::Succeeded { .. }
    ));

    let receipt = reopened
        .enqueue_index_drop(
            scope,
            &ir::IndexDdlDropSpec::NodeEquality {
                key,
                uniqueness: helix_planner::catalog::IndexUniqueness::NonUnique,
            },
        )
        .await
        .expect("DROP is durably accepted");
    let index_lifecycle::IndexDdlReceipt::Accepted { operation_id, .. } = receipt else {
        panic!("fresh DROP must enqueue");
    };
    for _ in 0..16 {
        match reopened
            .get_index_operation(scope, operation_id)
            .await
            .expect("DROP status remains readable")
        {
            index_lifecycle::IndexOperationStatus::Succeeded { .. } => break,
            index_lifecycle::IndexOperationStatus::Blocked { .. }
            | index_lifecycle::IndexOperationStatus::Aborted { .. } => {
                panic!("empty DROP must succeed")
            }
            index_lifecycle::IndexOperationStatus::Queued { .. }
            | index_lifecycle::IndexOperationStatus::Running { .. } => {
                assert!(reopened
                    .process_secondary_index_lifecycle_once()
                    .await
                    .expect("DROP step succeeds"));
            }
        }
    }
    assert!(matches!(
        reopened
            .get_index_operation(scope, operation_id)
            .await
            .expect("terminal DROP reads"),
        index_lifecycle::IndexOperationStatus::Succeeded { .. }
    ));
    assert!(!reopened
        .process_secondary_index_lifecycle_once()
        .await
        .expect("drained queue scan succeeds"));
    reopened.close().await.expect("reopened writer closes");

    let reader = HelixDB::open_reader(HelixDbSource::InMemoryToken { token })
        .await
        .expect("reader opens");
    assert!(matches!(
        reader.process_secondary_index_lifecycle_once().await,
        Err(HelixDbError::WriterModeRequired { .. })
    ));
    reader.close().await.expect("reader closes");

    let enabled = HelixDB::open(HelixDbSource::InMemory {
        database: "enabled-secondary-public-step-rejection".to_string(),
    })
    .await
    .expect("Enabled-mode writer opens");
    assert!(matches!(
        enabled.process_secondary_index_lifecycle_once().await,
        Err(HelixDbError::SecondaryLifecycleSteppingRequiresDisabledMode)
    ));
    enabled.close().await.expect("Enabled-mode writer closes");
}

/// The worker ends each claim slice by uploading its steps, so a build
/// whose WAL upload is held stops within about one slice instead of
/// running ahead of durability for as long as the upload stays held.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_build_runs_at_most_one_slice_ahead_of_its_upload() {
    use crate::search::vector::gated_wal::{GatedWalStore, WalUploads};

    let scope = DataScope::LegacyUnscoped;
    let store = Arc::new(GatedWalStore::new());
    // One entity per step keeps the build running for many slices.
    let config = DbConfig::new().with_secondary_index_lifecycle_tuning(
        config::SecondaryIndexLifecycleTuning::default().with_batch_rows(
            config::SecondaryIndexLifecycleBatchRows::new(1).expect("one row is positive"),
        ),
    );
    let db = HelixDB::open_with_object_store_and_config(
        "build-bounded-by-its-upload",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        config,
    )
    .await
    .expect("writer opens");
    db.cypher(cypher::Request::new(
        "UNWIND range(0, 49999) AS rank CREATE (:User {rank: rank})",
    ))
    .await
    .expect("users load");
    let created = db
        .query(QueryRequest::write(
            write_batch()
                .var_as(
                    "index",
                    g().create_index_if_not_exists(helix_ast::index::IndexSpec::node_equality(
                        "User", "rank",
                    )),
                )
                .returning(["index"]),
        ))
        .await
        .expect("the build enqueues");
    let operation_id = index_lifecycle::IndexOperationId::new(
        uuid::Uuid::parse_str(
            created["index"]["operation_id"]
                .as_str()
                .expect("the receipt names its operation"),
        )
        .expect("operation ids are uuids"),
    )
    .expect("operation ids are not nil");
    let entities = || async {
        db.get_index_operation(scope, operation_id)
            .await
            .expect("status reads")
            .common()
            .progress
            .entities
    };
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while entities().await == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the build runs its steps");

    store.uploads.send_replace(WalUploads::Held);
    // A slice is one second; by then the task waits for its upload.
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    let stalled = entities().await;
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    assert_eq!(
        entities().await,
        stalled,
        "the build stops while its upload is held"
    );
    assert!(
        stalled < 50_000,
        "the build must still be scanning when it stops"
    );
    store.uploads.send_replace(WalUploads::Open);
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while entities().await == stalled {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the build continues once its upload lands");
    db.close().await.expect("writer closes");
}

/// A running build's retained steps rewrite its operation back to back,
/// with no claim transaction or WAL wait between them, so an abort or a
/// DROP that read the operation often loses the serializable conflict to
/// the next step. Both retry against the new state and land.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn abort_and_drop_land_between_retained_build_steps() {
    const TRIALS: usize = 8;
    let scope = DataScope::LegacyUnscoped;
    let spec = helix_ast::index::IndexSpec::node_equality("User", "rank");
    // One entity per step keeps the build's steps short and back to back.
    let config = DbConfig::new().with_secondary_index_lifecycle_tuning(
        config::SecondaryIndexLifecycleTuning::default().with_batch_rows(
            config::SecondaryIndexLifecycleBatchRows::new(1).expect("one row is positive"),
        ),
    );
    for trial in 0..TRIALS {
        let db = HelixDB::open_with_config(
            HelixDbSource::InMemory {
                database: format!("ddl-between-retained-steps-{trial}"),
            },
            config.clone(),
        )
        .await
        .expect("writer opens");
        db.cypher(cypher::Request::new(
            "UNWIND range(0, 1999) AS rank CREATE (:User {rank: rank})",
        ))
        .await
        .expect("users load");
        let created = db
            .query(QueryRequest::write(
                write_batch()
                    .var_as("index", g().create_index_if_not_exists(spec.clone()))
                    .returning(["index"]),
            ))
            .await
            .expect("the build enqueues");
        let operation_id = index_lifecycle::IndexOperationId::new(
            uuid::Uuid::parse_str(
                created["index"]["operation_id"]
                    .as_str()
                    .expect("the receipt names its operation"),
            )
            .expect("operation ids are uuids"),
        )
        .expect("operation ids are not nil");
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            loop {
                let status = db
                    .get_index_operation(scope, operation_id)
                    .await
                    .expect("status reads");
                if matches!(
                    status,
                    index_lifecycle::IndexOperationStatus::Running { .. }
                ) && status.common().progress.entities > 0
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the build runs its steps");
        if trial % 2 == 0 {
            db.abort_index_operation(scope, operation_id)
                .await
                .expect("the abort lands between steps");
        } else {
            db.query(QueryRequest::write(
                write_batch()
                    .var_as("dropped", g().drop_index(spec.clone()))
                    .returning(["dropped"]),
            ))
            .await
            .expect("the DROP lands between steps");
        }
        db.close().await.expect("writer closes");
    }
}

#[tokio::test]
async fn lifecycle_control_facade_and_dsl_use_the_exact_request_scope() {
    use crate::encoding::v2::keys::{DataKey, DataKeyKind, NodePropertyKey};

    // Compare request scopes and exact checkpoints without a worker advancing them.
    let db = HelixDB::open_with_config(
        HelixDbSource::InMemory {
            database: "lifecycle-control-facade".to_string(),
        },
        manual_secondary_lifecycle_config(),
    )
    .await
    .expect("writer opens");
    let scope = DataScope::LegacyUnscoped;
    let definition = ValidatedDynamicIndexDefinition::try_from(
        config::SecondaryIndexDefinition::node_equality("User", "email")
            .expect("secondary definition"),
    )
    .expect("validated secondary definition");
    let cursor = index_lifecycle::IndexCursor::try_new(
        DataKey::Data {
            scope,
            kind: DataKeyKind::NodeProperty(NodePropertyKey::new(42)),
        }
        .to_bytes(),
    )
    .expect("typed source cursor");
    let HelixStorage::Writer(writer) = db.storage() else {
        panic!("writer handle expected");
    };
    let receipt = index_lifecycle::lifecycle::create_index_operation(
        writer.db(),
        scope,
        definition,
        ir::IndexCreateMode::ErrorIfExists,
        index_lifecycle::lifecycle::InitialBuildProgress::secondary(cursor),
    )
    .await
    .expect("build operation is accepted");
    let index_lifecycle::IndexDdlReceipt::Accepted { operation_id, .. } = receipt else {
        panic!("new operation must return accepted receipt");
    };
    let operation_id_string = operation_id.as_uuid().to_string();

    assert!(matches!(
        db.get_index_operation(scope, operation_id)
            .await
            .expect("direct status lookup"),
        index_lifecycle::IndexOperationStatus::Queued { .. }
    ));
    let get_request = QueryRequest::read(
        read_batch()
            .var_as(
                "status",
                g().get_index_operation(operation_id_string.clone()),
            )
            .returning(["status"]),
    );
    let get_result = db.query(get_request).await.expect("DSL status lookup");
    assert_eq!(get_result["status"]["status"], "queued");
    assert_eq!(get_result["status"]["operation_id"], operation_id_string);

    let abort_request = QueryRequest::write(
        write_batch()
            .var_as(
                "status",
                g().abort_index_operation(operation_id_string.clone()),
            )
            .returning(["status"]),
    );
    let abort_result = db.query(abort_request).await.expect("DSL abort");
    assert_eq!(abort_result["status"]["status"], "queued");
    assert_eq!(abort_result["status"]["stage"], "aborting_delete_entries");

    let retry_request = QueryRequest::write(
        write_batch()
            .var_as(
                "status",
                g().retry_index_operation(operation_id_string.clone()),
            )
            .returning(["status"]),
    );
    let retry_result = db
        .query(retry_request)
        .await
        .expect("DSL retry convergence");
    assert_eq!(retry_result, abort_result);

    let wrong_scope = tenant_scope("0000000000000000000000000A");
    assert!(matches!(
        db.get_index_operation(wrong_scope, operation_id).await,
        Err(HelixDbError::IndexOperationNotFound { .. })
    ));
    assert!(matches!(
        db.retry_index_operation(wrong_scope, operation_id).await,
        Err(HelixDbError::IndexOperationNotFound { .. })
    ));
    assert!(matches!(
        db.abort_index_operation(wrong_scope, operation_id).await,
        Err(HelixDbError::IndexOperationNotFound { .. })
    ));
    db.close().await.expect("writer closes");
}

#[tokio::test]
async fn disk_source_reopens_as_reader() {
    use crate::encoding::v2::keys::{DataKey, DataKeyKind, NodePropertyKey};

    let root = tempfile::tempdir().expect("disk root");
    let database = "facade-disk".to_string();
    let writer = HelixDB::open(HelixDbSource::Disk {
        root: root.path().to_path_buf(),
        database: database.clone(),
    })
    .await
    .expect("disk writer opens");
    let scope = DataScope::LegacyUnscoped;
    let definition = ValidatedDynamicIndexDefinition::try_from(
        config::SecondaryIndexDefinition::node_equality("User", "email")
            .expect("secondary definition"),
    )
    .expect("validated secondary definition");
    let cursor = index_lifecycle::IndexCursor::try_new(
        DataKey::Data {
            scope,
            kind: DataKeyKind::NodeProperty(NodePropertyKey::new(42)),
        }
        .to_bytes(),
    )
    .expect("typed source cursor");
    let HelixStorage::Writer(storage) = writer.storage() else {
        panic!("writer handle expected");
    };
    let receipt = index_lifecycle::lifecycle::create_index_operation(
        storage.db(),
        scope,
        definition,
        ir::IndexCreateMode::ErrorIfExists,
        index_lifecycle::lifecycle::InitialBuildProgress::secondary(cursor),
    )
    .await
    .expect("reader fixture operation is accepted");
    let index_lifecycle::IndexDdlReceipt::Accepted { operation_id, .. } = receipt else {
        panic!("new operation must return accepted receipt");
    };
    writer.close().await.expect("disk writer closes");

    let reader = HelixDB::open_reader(HelixDbSource::Disk {
        root: root.path().to_path_buf(),
        database,
    })
    .await
    .expect("disk reader opens");
    assert_eq!(reader.mode(), HelixDbMode::ReadOnly);
    assert_eq!(reader.mode().as_str(), "reader");
    assert!(reader.is_reader_mode());
    assert!(!reader.is_writer_mode());
    assert_eq!(
        reader.index_runtime_readiness(),
        IndexRuntimeReadiness::Ready
    );
    let HelixStorage::Reader(_) = reader.storage() else {
        panic!("reader handle expected");
    };
    assert!(matches!(
        reader
            .get_index_operation(scope, operation_id)
            .await
            .expect("reader can point-read lifecycle status"),
        index_lifecycle::IndexOperationStatus::Queued { .. }
    ));
    assert!(matches!(
        reader.retry_index_operation(scope, operation_id).await,
        Err(HelixDbError::WriterModeRequired { .. })
    ));
    assert!(matches!(
        reader.abort_index_operation(scope, operation_id).await,
        Err(HelixDbError::WriterModeRequired { .. })
    ));
    reader
        .refresh_vector_memory_cache()
        .await
        .expect("reader vector refresh");
    reader.close().await.expect("reader closes");
}

#[tokio::test]
async fn disk_and_shared_object_store_run_core_index_lifecycles_without_dependencies() {
    async fn exercise(db: HelixDB) {
        assert_eq!(db.index_runtime_readiness(), IndexRuntimeReadiness::Ready);
        let definitions = [
            ValidatedDynamicIndexDefinition::try_from(
                config::SecondaryIndexDefinition::node_equality("CoreIndex", "value")
                    .expect("core secondary definition validates"),
            )
            .expect("core secondary definition converts"),
            ValidatedDynamicIndexDefinition::try_from(
                config::VectorIndexDefinition::new_node(
                    "CoreVector",
                    "value",
                    3,
                    search::vector::VectorDistanceMetric::Cosine,
                )
                .expect("core vector definition validates"),
            )
            .expect("core vector definition converts"),
            ValidatedDynamicIndexDefinition::try_from(
                config::TextIndexDefinition::new_node("CoreText", "value")
                    .expect("core text definition validates"),
            )
            .expect("core text definition converts"),
        ];
        for definition in definitions {
            db.install_index_for_tests(definition.clone())
                .await
                .expect("core index activates without runtime dependencies");
            let before = index_lifecycle::repository::load_index_record(
                db.inner_db().as_ref(),
                DataScope::LegacyUnscoped,
                &definition.identity(),
            )
            .await
            .expect("active core index decodes")
            .expect("active core index exists");
            let receipt = index_lifecycle::lifecycle::drop_index_operation(
                db.inner_db().as_ref(),
                DataScope::LegacyUnscoped,
                &definition,
            )
            .await
            .expect("core index DROP enqueues without runtime dependencies");
            let index_lifecycle::IndexDdlReceipt::Accepted { operation_id, .. } = receipt else {
                panic!("first core index DROP must be accepted");
            };
            db.wake_index_worker().await;
            tokio::time::timeout(Duration::from_secs(30), async {
                loop {
                    match db
                        .get_index_operation(DataScope::LegacyUnscoped, operation_id)
                        .await
                        .expect("core index DROP status loads")
                    {
                        index_lifecycle::IndexOperationStatus::Succeeded { .. } => break,
                        index_lifecycle::IndexOperationStatus::Blocked { .. }
                        | index_lifecycle::IndexOperationStatus::Aborted { .. } => {
                            panic!("core index DROP must succeed")
                        }
                        index_lifecycle::IndexOperationStatus::Queued { .. }
                        | index_lifecycle::IndexOperationStatus::Running { .. } => {
                            tokio::task::yield_now().await;
                        }
                    }
                }
            })
            .await
            .expect("core index DROP converges");
            db.install_index_for_tests(definition.clone())
                .await
                .expect("core index recreates without runtime dependencies");
            let recreated = index_lifecycle::repository::load_index_record(
                db.inner_db().as_ref(),
                DataScope::LegacyUnscoped,
                &definition.identity(),
            )
            .await
            .expect("recreated core index decodes")
            .expect("recreated core index exists");
            assert_eq!(
                recreated.state().generation().get(),
                before.state().generation().get() + 1
            );
        }
        db.close().await.expect("core lifecycle database closes");
    }

    let disk_root = tempfile::tempdir().expect("core lifecycle disk root");
    exercise(
        HelixDB::open(HelixDbSource::Disk {
            root: disk_root.path().to_path_buf(),
            database: "core-index-lifecycle-disk".to_string(),
        })
        .await
        .expect("disk database opens without runtime dependencies"),
    )
    .await;
    exercise(
        HelixDB::open_with_object_store(
            "core-index-lifecycle-object-store",
            Arc::new(InMemory::new()),
        )
        .await
        .expect("shared object-store database opens without runtime dependencies"),
    )
    .await;
}

#[tokio::test]
async fn query_json_scoped_isolates_requests_by_data_scope() {
    let db = HelixDB::open(HelixDbSource::InMemory {
        database: "query-json-scoped-isolation".to_string(),
    })
    .await
    .expect("db opens");
    let scope_a = tenant_scope("0000000000000000000000000A");
    let scope_b = tenant_scope("0000000000000000000000000B");
    let write = QueryRequest::write(
        write_batch()
            .var_as(
                "created",
                g().add_n("User", vec![("name", PropertyInput::from("Ada"))])
                    .count(),
            )
            .returning(["created"]),
    )
    .to_json_bytes()
    .expect("write request should serialize");
    let read = QueryRequest::read(
        read_batch()
            .var_as("users", g().n_with_label("User").count())
            .returning(["users"]),
    )
    .to_json_bytes()
    .expect("read request should serialize");

    db.query_json_scoped(&write, scope_a)
        .await
        .expect("tenant a write succeeds");
    db.query_json_scoped(&write, scope_b)
        .await
        .expect("tenant b write succeeds");
    db.query_json_scoped(&write, scope_b)
        .await
        .expect("tenant b second write succeeds");

    let tenant_a_json: serde_json::Value = simd_json::from_reader(
        &db.query_json_scoped(&read, scope_a)
            .await
            .expect("tenant a read succeeds")[..],
    )
    .expect("tenant a response decodes");
    let tenant_b_json: serde_json::Value = simd_json::from_reader(
        &db.query_json_scoped(&read, scope_b)
            .await
            .expect("tenant b read succeeds")[..],
    )
    .expect("tenant b response decodes");
    let legacy_json: serde_json::Value =
        simd_json::from_reader(&db.query_json(&read).await.expect("legacy read succeeds")[..])
            .expect("legacy response decodes");

    assert_eq!(tenant_a_json.get("users"), Some(&serde_json::json!(1)));
    assert_eq!(tenant_b_json.get("users"), Some(&serde_json::json!(2)));
    assert_eq!(legacy_json.get("users"), Some(&serde_json::json!(0)));
}

async fn wait_for_index_operation(
    db: &HelixDB,
    scope: DataScope,
    operation_id: index_lifecycle::IndexOperationId,
) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match db
                .get_index_operation(scope, operation_id)
                .await
                .expect("operation status loads")
            {
                index_lifecycle::IndexOperationStatus::Succeeded { .. } => break,
                index_lifecycle::IndexOperationStatus::Blocked { .. }
                | index_lifecycle::IndexOperationStatus::Aborted { .. } => {
                    panic!("index operation must succeed")
                }
                index_lifecycle::IndexOperationStatus::Queued { .. }
                | index_lifecycle::IndexOperationStatus::Running { .. } => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        }
    })
    .await
    .expect("index operation converges");
}

fn accepted_operation(
    receipt: index_lifecycle::IndexDdlReceipt,
) -> index_lifecycle::IndexOperationId {
    let index_lifecycle::IndexDdlReceipt::Accepted { operation_id, .. } = receipt else {
        panic!("new DDL must return an accepted receipt");
    };
    operation_id
}

fn plans_user_email_index(prepared: &PreparedPlannerContext) -> bool {
    prepared
        .proof
        .catalog
        .runtime()
        .has_scoped_equality_index("User", "email")
}

/// Planning reloads canonical records only once its scope's catalog
/// version moves, and never trusts a load made outside planning authority.
#[tokio::test]
async fn writer_planning_reuses_its_catalog_until_the_scope_version_moves() {
    let db = HelixDB::open(HelixDbSource::InMemory {
        database: "planning-catalog-reuse".to_string(),
    })
    .await
    .expect("writer opens");
    db.wait_for_startup_cache_warm().await;
    let scope = tenant_scope("0000000000000000000000000B");
    let plan = || db.planner_context_scoped_prepared(ParamBindings::default(), scope);

    drop(plan().await.expect("first planning loads the scope"));
    let loaded = db.runtime_catalog_generation_for_tests(scope);
    for _ in 0..3 {
        drop(plan().await.expect("planning reuses the cached catalog"));
    }
    assert_eq!(
        db.runtime_catalog_generation_for_tests(scope),
        loaded,
        "an unchanged version reuses the cached load"
    );

    drop(
        db.inner
            .index_scope_gates
            .catalog_change_permit(DataScope::LegacyUnscoped)
            .await,
    );
    drop(plan().await.expect("planning after another scope's change"));
    assert_eq!(
        db.runtime_catalog_generation_for_tests(scope),
        loaded,
        "another scope's catalog change never invalidates this scope"
    );

    drop(
        db.inner
            .index_scope_gates
            .catalog_change_permit(scope)
            .await,
    );
    drop(
        plan()
            .await
            .expect("planning after a catalog change reloads"),
    );
    drop(plan().await.expect("planning reuses that reload"));
    assert_eq!(db.runtime_catalog_generation_for_tests(scope), loaded + 1);

    drop(db.inner.index_scope_gates.lifecycle_permit(scope).await);
    drop(
        plan()
            .await
            .expect("planning after a lifecycle step reloads"),
    );
    assert_eq!(db.runtime_catalog_generation_for_tests(scope), loaded + 2);

    db.refresh_runtime_catalog(scope)
        .await
        .expect("explicit refresh succeeds");
    drop(
        plan()
            .await
            .expect("planning after an explicit refresh reloads"),
    );
    assert_eq!(
        db.runtime_catalog_generation_for_tests(scope),
        loaded + 4,
        "an explicit refresh is never reused by planning"
    );
    db.close().await.expect("writer closes");
}

/// Activation and DROP both invalidate a cached catalog: an activated
/// index plans at once, and a dropped one stops planning as soon as the
/// drop is accepted, before its cleanup finishes.
#[tokio::test]
async fn cached_planning_catalog_follows_activation_and_drop() {
    let db = HelixDB::open(HelixDbSource::InMemory {
        database: "planning-catalog-lifecycle".to_string(),
    })
    .await
    .expect("writer opens");
    db.wait_for_startup_cache_warm().await;
    let scope = DataScope::LegacyUnscoped;
    let key = helix_planner::catalog::ScopedPropertyKey::try_new("User", "email")
        .expect("valid index key");
    let plan = || db.planner_context_scoped_prepared(ParamBindings::default(), scope);
    assert!(!plans_user_email_index(
        &plan().await.expect("planning before create")
    ));
    assert!(!plans_user_email_index(
        &plan().await.expect("cached planning before create")
    ));

    let create = accepted_operation(
        db.enqueue_index_create(
            scope,
            &ir::IndexDdlCreateSpec::NodeEquality {
                key: key.clone(),
                uniqueness: helix_planner::catalog::IndexUniqueness::NonUnique,
            },
            ir::IndexCreateMode::ErrorIfExists,
        )
        .await
        .expect("create is enqueued"),
    );
    wait_for_index_operation(&db, scope, create).await;
    assert!(
        plans_user_email_index(&plan().await.expect("planning after activation")),
        "activation invalidates the cached catalog"
    );
    assert!(plans_user_email_index(
        &plan().await.expect("cached planning after activation")
    ));

    let drop_operation = accepted_operation(
        db.enqueue_index_drop(
            scope,
            &ir::IndexDdlDropSpec::NodeEquality {
                key,
                uniqueness: helix_planner::catalog::IndexUniqueness::NonUnique,
            },
        )
        .await
        .expect("drop is enqueued"),
    );
    assert!(
        !plans_user_email_index(&plan().await.expect("planning after drop acceptance")),
        "an accepted drop is never planned from a cached catalog"
    );
    wait_for_index_operation(&db, scope, drop_operation).await;
    assert!(!plans_user_email_index(
        &plan().await.expect("planning after drop cleanup")
    ));
    db.close().await.expect("writer closes");
}

async fn open_with_user_email_index(database: &str) -> Arc<HelixDB> {
    let db = Arc::new(
        HelixDB::open(HelixDbSource::InMemory {
            database: database.to_string(),
        })
        .await
        .expect("writer opens"),
    );
    db.wait_for_startup_cache_warm().await;
    let create = accepted_operation(
        db.enqueue_index_create(
            DataScope::LegacyUnscoped,
            &ir::IndexDdlCreateSpec::NodeEquality {
                key: helix_planner::catalog::ScopedPropertyKey::try_new("User", "email")
                    .expect("valid index key"),
                uniqueness: helix_planner::catalog::IndexUniqueness::NonUnique,
            },
            ir::IndexCreateMode::ErrorIfExists,
        )
        .await
        .expect("create is enqueued"),
    );
    wait_for_index_operation(&db, DataScope::LegacyUnscoped, create).await;
    db
}

fn user_email_drop() -> ir::IndexDdlDropSpec {
    ir::IndexDdlDropSpec::NodeEquality {
        key: helix_planner::catalog::ScopedPropertyKey::try_new("User", "email")
            .expect("valid index key"),
        uniqueness: helix_planner::catalog::IndexUniqueness::NonUnique,
    }
}

async fn close_shared(db: Arc<HelixDB>) {
    Arc::try_unwrap(db)
        .unwrap_or_else(|_| panic!("test owns the only database handle"))
        .close()
        .await
        .expect("writer closes");
}

/// A DROP cancelled while it still waits for its exclusive permit, here
/// queued behind planning, drops nothing.
#[tokio::test]
async fn drop_cancelled_while_queued_drops_nothing() {
    let db = open_with_user_email_index("planning-catalog-queued-drop").await;
    let scope = DataScope::LegacyUnscoped;
    let planning = db.inner.index_scope_gates.catalog_permit(scope).await;
    let caller = {
        let db = Arc::clone(&db);
        tokio::spawn(async move { db.enqueue_index_drop(scope, &user_email_drop()).await })
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        while db.inner.index_scope_gates.catalog_permit_holders(scope) < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the drop queues behind the planning permit");
    caller.abort();
    assert!(caller
        .await
        .expect_err("the caller was cancelled")
        .is_cancelled());
    drop(planning);

    let prepared = db
        .planner_context_scoped_prepared(ParamBindings::default(), scope)
        .await
        .expect("planning after the cancelled drop");
    assert!(
        plans_user_email_index(&prepared),
        "a drop cancelled before taking its permit leaves the index Active"
    );
    drop(prepared);
    close_shared(db).await;
}

/// Once a DROP holds its exclusive permit, cancelling its caller cannot
/// abandon it: it finishes in the background, invalidates planning, and
/// wakes the worker to finish cleanup.
#[tokio::test]
async fn drop_cancelled_after_taking_its_permit_still_finishes() {
    let db = open_with_user_email_index("planning-catalog-in-flight-drop").await;
    let scope = DataScope::LegacyUnscoped;
    let spec = user_email_drop();
    let mut caller = Box::pin(db.enqueue_index_drop(scope, &spec));
    let mut polls = 0;
    loop {
        let std::task::Poll::Pending = futures::poll!(caller.as_mut()) else {
            panic!("the drop must wait on storage after taking its permit");
        };
        polls += 1;
        if db.inner.index_scope_gates.catalog_permit_holders(scope) == 1 {
            break;
        }
        assert!(polls < 1000, "the drop takes its permit");
    }
    drop(caller);

    let plan = || db.planner_context_scoped_prepared(ParamBindings::default(), scope);
    tokio::time::timeout(Duration::from_secs(10), async {
        while plans_user_email_index(&plan().await.expect("planning during the drop")) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the cancelled caller's drop still commits and invalidates planning");
    let HelixStorage::Writer(writer) = db.storage() else {
        panic!("the test database is a writer");
    };
    let identity = index_lifecycle::ValidatedDynamicIndexDefinition::try_from(
        crate::config::SecondaryIndexDefinition::node_equality("User", "email")
            .expect("secondary definition validates"),
    )
    .expect("secondary definition enters V2")
    .identity();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let record =
                index_lifecycle::repository::load_index_record(writer.db(), scope, &identity)
                    .await
                    .expect("index record reads")
                    .expect("dropped indexes keep their record");
            if matches!(
                record.state(),
                index_lifecycle::IndexStateV2::Dropped { .. }
            ) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the detached drop wakes the worker, which finishes cleanup");
    close_shared(db).await;
}

fn manual_secondary_lifecycle_config() -> DbConfig {
    DbConfig::new().with_secondary_index_lifecycle_tuning(
        config::SecondaryIndexLifecycleTuning::default()
            .with_worker_mode(config::SecondaryIndexLifecycleWorkerMode::Disabled),
    )
}

fn is_pending_secondary_activation(operation: &index_lifecycle::IndexOperationRecord) -> bool {
    matches!(
        operation.progress(),
        index_lifecycle::IndexOperationProgress::SecondaryBuild(
            index_lifecycle::SecondaryBuildProgress::Constructing(
                index_lifecycle::SecondaryBuildStage::Activate(_)
            )
        )
    )
}

async fn read_manual_operation(
    db: &HelixDB,
    operation_id: index_lifecycle::IndexOperationId,
) -> index_lifecycle::IndexOperationRecord {
    let HelixStorage::Writer(writer) = db.storage() else {
        panic!("the test database is a writer");
    };
    let (_, operation) = index_lifecycle::outbox::read_queued_operation(writer.db(), operation_id)
        .await
        .expect("operation reads")
        .expect("the build stays queued until it succeeds");
    operation
}

/// Opens a manual-stepping writer whose `User.email` build is one step from
/// activation, with the pre-activation catalog already cached.
async fn open_with_pending_manual_activation(
    token: &ProcessLocalDatabaseToken,
) -> (HelixDB, index_lifecycle::IndexOperationId) {
    let db = HelixDB::open_with_config(
        HelixDbSource::InMemoryToken {
            token: token.clone(),
        },
        manual_secondary_lifecycle_config(),
    )
    .await
    .expect("manual-stepping writer opens");
    db.wait_for_startup_cache_warm().await;
    let scope = DataScope::LegacyUnscoped;
    let operation_id = accepted_operation(
        db.enqueue_index_create(
            scope,
            &ir::IndexDdlCreateSpec::NodeEquality {
                key: helix_planner::catalog::ScopedPropertyKey::try_new("User", "email")
                    .expect("valid index key"),
                uniqueness: helix_planner::catalog::IndexUniqueness::NonUnique,
            },
            ir::IndexCreateMode::ErrorIfExists,
        )
        .await
        .expect("create is enqueued"),
    );
    for step in 0.. {
        if is_pending_secondary_activation(&read_manual_operation(&db, operation_id).await) {
            break;
        }
        assert!(step < 32, "an empty build reaches activation");
        assert!(db
            .process_secondary_index_lifecycle_once()
            .await
            .expect("build step succeeds"));
    }
    let prepared = db
        .planner_context_scoped_prepared(ParamBindings::default(), scope)
        .await
        .expect("planning before activation");
    assert!(
        !plans_user_email_index(&prepared),
        "a building index is not planned"
    );
    (db, operation_id)
}

/// Polls a manual step until it holds the scope's exclusive lifecycle
/// permit, then `extra_polls` more times. Returns its result if it finished
/// in place first.
async fn poll_manual_step_past_its_permit(
    db: &HelixDB,
    step: &mut std::pin::Pin<Box<impl std::future::Future<Output = Result<bool>>>>,
    extra_polls: usize,
) -> Option<Result<bool>> {
    let scope = DataScope::LegacyUnscoped;
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut polls_holding_permit = 0;
    loop {
        match futures::poll!(step.as_mut()) {
            std::task::Poll::Ready(result) => return Some(result),
            std::task::Poll::Pending => {}
        }
        if db.inner.index_scope_gates.catalog_permit_holders(scope) == 1 {
            if polls_holding_permit == extra_polls {
                return None;
            }
            polls_holding_permit += 1;
        }
        assert!(Instant::now() < deadline, "activation takes its permit");
        // The step's claim commits wait for storage tasks and the WAL
        // flush timer, which only run while this test sleeps. The step
        // itself advances only when polled here.
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

async fn finish_manual_build(db: &HelixDB, operation_id: index_lifecycle::IndexOperationId) {
    for step in 0.. {
        match db
            .get_index_operation(DataScope::LegacyUnscoped, operation_id)
            .await
            .expect("operation status loads")
        {
            index_lifecycle::IndexOperationStatus::Succeeded { .. } => return,
            index_lifecycle::IndexOperationStatus::Blocked { .. }
            | index_lifecycle::IndexOperationStatus::Aborted { .. } => {
                panic!("an empty build succeeds")
            }
            index_lifecycle::IndexOperationStatus::Queued { .. }
            | index_lifecycle::IndexOperationStatus::Running { .. } => {
                assert!(step < 16, "an activated build finishes");
                assert!(db
                    .process_secondary_index_lifecycle_once()
                    .await
                    .expect("remaining build step succeeds"));
            }
        }
    }
}

/// A manual activation cancelled at any point after it takes the lifecycle
/// permit still commits. Planning waits for it instead of caching the
/// pre-activation catalog under the version the permit's release advances.
#[tokio::test]
async fn manual_activation_cancelled_after_taking_its_permit_still_publishes() {
    let scope = DataScope::LegacyUnscoped;
    for extra_polls in 0..8 {
        let token =
            ProcessLocalDatabaseToken::new(format!("manual-activation-cancel-{extra_polls}"))
                .expect("token is valid");
        let (db, operation_id) = open_with_pending_manual_activation(&token).await;
        let mut caller = Box::pin(db.process_secondary_index_lifecycle_once());
        let finished_in_place =
            poll_manual_step_past_its_permit(&db, &mut caller, extra_polls).await;
        drop(caller);
        assert!(
            finished_in_place
                .unwrap_or(Ok(true))
                .expect("an activation that finished in place succeeds"),
            "the activation step made progress"
        );

        let plan = || db.planner_context_scoped_prepared(ParamBindings::default(), scope);
        let prepared = tokio::time::timeout(Duration::from_secs(10), plan())
            .await
            .expect("planning waits only for the detached activation")
            .expect("planning after the cancelled activation");
        assert!(
            plans_user_email_index(&prepared),
            "the cancelled activation committed before planning read the catalog \
                 (extra polls: {extra_polls})"
        );
        drop(prepared);
        // A cache hit re-checks the cached catalog against storage in tests.
        assert!(plans_user_email_index(
            &plan().await.expect("planning from the cached catalog")
        ));
        finish_manual_build(&db, operation_id).await;
        db.close().await.expect("writer closes");
    }
}

/// A manual step cancelled while it waits behind another runs nothing.
#[tokio::test]
async fn manual_step_cancelled_while_queued_runs_nothing() {
    let token = ProcessLocalDatabaseToken::new("manual-step-cancel-queued").unwrap();
    let (db, operation_id) = open_with_pending_manual_activation(&token).await;
    let db = Arc::new(db);
    let scope = DataScope::LegacyUnscoped;
    let running = Arc::clone(&db.inner.secondary_lifecycle_step)
        .lock_owned()
        .await;
    let caller = {
        let db = Arc::clone(&db);
        tokio::spawn(async move { db.process_secondary_index_lifecycle_once().await })
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        while Arc::strong_count(&db.inner.secondary_lifecycle_step) < 3 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the step queues behind the running one");
    caller.abort();
    assert!(caller
        .await
        .expect_err("the caller was cancelled")
        .is_cancelled());
    drop(running);

    assert!(
        is_pending_secondary_activation(&read_manual_operation(&db, operation_id).await),
        "the cancelled step did not run"
    );
    assert!(!plans_user_email_index(
        &db.planner_context_scoped_prepared(ParamBindings::default(), scope)
            .await
            .expect("planning after the cancelled step")
    ));
    close_shared(db).await;
}

/// close() waits for a manual step its cancelled caller left running, then
/// rejects further manual steps; the step's commit survives a reopen.
#[tokio::test]
async fn close_finishes_a_manual_step_its_caller_cancelled() {
    let token = ProcessLocalDatabaseToken::new("manual-step-cancel-close").unwrap();
    let scope = DataScope::LegacyUnscoped;
    let (db, _) = open_with_pending_manual_activation(&token).await;
    let mut caller = Box::pin(db.process_secondary_index_lifecycle_once());
    let finished_in_place = poll_manual_step_past_its_permit(&db, &mut caller, 0).await;
    assert!(
        finished_in_place.is_none(),
        "activation waits on storage after taking its permit"
    );
    drop(caller);

    db.close().await.expect("close waits for the detached step");
    assert!(matches!(
        db.process_secondary_index_lifecycle_once().await,
        Err(HelixDbError::DatabaseClosed)
    ));

    let reopened = HelixDB::open_with_config(
        HelixDbSource::InMemoryToken { token },
        manual_secondary_lifecycle_config(),
    )
    .await
    .expect("writer reopens");
    assert!(
        plans_user_email_index(
            &reopened
                .planner_context_scoped_prepared(ParamBindings::default(), scope)
                .await
                .expect("planning after reopen")
        ),
        "the detached activation committed before close returned"
    );
    reopened.close().await.expect("reopened writer closes");
}

/// Search execution resolves index definitions from the catalog its plan
/// was built from, so a catalog published since cannot hide them.
#[tokio::test]
async fn prepared_search_resolves_definitions_from_its_planned_catalog() {
    let db = HelixDB::open(HelixDbSource::InMemory {
        database: "planning-catalog-search-definitions".to_string(),
    })
    .await
    .expect("writer opens");
    db.wait_for_startup_cache_warm().await;
    let scope = DataScope::LegacyUnscoped;
    db.query(QueryRequest::write(write_batch().var_as(
        "created",
        g().add_n(
            "Document",
            vec![("body", PropertyInput::from("needle in a haystack"))],
        ),
    )))
    .await
    .expect("document writes");
    let create = accepted_operation(
        db.enqueue_index_create(
            scope,
            &ir::IndexDdlCreateSpec::NodeText {
                key: helix_planner::catalog::ScopedPropertyKey::try_new("Document", "body")
                    .expect("valid index key"),
                scope: helix_planner::catalog::SearchIndexScope::Unscoped,
            },
            ir::IndexCreateMode::ErrorIfExists,
        )
        .await
        .expect("text create is enqueued"),
    );
    wait_for_index_operation(&db, scope, create).await;

    let batch = read_batch()
        .var_as(
            "hits",
            g().n(NodeRef::all())
                .text_search("Document", "body", "needle", 10, None)
                .id(),
        )
        .returning(["hits"]);
    let prepared = db
        .planner_context_scoped_prepared(ParamBindings::default(), scope)
        .await
        .expect("search plans");
    let plan = helix_planner::planning::plan_read_batch(&batch, prepared.context())
        .expect("text search plans");
    // Another request publishes a catalog without the text index, as an
    // older reader snapshot or a drop would.
    db.inner
        .runtime_state
        .write()
        .expect("runtime state lock is not poisoned")
        .replace_catalog(
            scope,
            index_lifecycle::LoadedV2ScopeCatalog::new(scope),
            CatalogObservation::Unverified,
        );

    let (params, proof) = prepared.into_execution_inputs();
    let result = db
        .execute_prepared_scoped_controlled(
            &plan,
            params,
            scope,
            execution_control::ExecutionControl::unlimited(),
            proof,
            helix_ast::query::SearchConsistency::Strong,
            crate::transaction::CommitDurability::Durable,
        )
        .await
        .expect("the planned catalog still holds the text index");
    let response: serde_json::Value = serde_json::from_slice(
        query_service::QueryResponse::from_execution_result(result)
            .expect("search response converts")
            .json_bytes(),
    )
    .expect("the response is JSON");
    assert_eq!(
        response["hits"].as_array().expect("hits are a list").len(),
        1
    );
    db.close().await.expect("writer closes");
}

/// Text activation publishes under the exclusive lifecycle permit like
/// every other family, so a cached catalog plans a text index as soon as
/// its build succeeds.
#[tokio::test]
async fn cached_planning_catalog_follows_text_activation() {
    let db = HelixDB::open(HelixDbSource::InMemory {
        database: "planning-catalog-text-activation".to_string(),
    })
    .await
    .expect("writer opens");
    db.wait_for_startup_cache_warm().await;
    let scope = DataScope::LegacyUnscoped;
    let plans_text_index = |prepared: &PreparedPlannerContext| {
        prepared
            .proof
            .catalog
            .runtime()
            .text_indexes()
            .any(|index| index.label() == "Document" && index.property() == "body")
    };
    let plan = || db.planner_context_scoped_prepared(ParamBindings::default(), scope);
    assert!(!plans_text_index(
        &plan().await.expect("planning before create")
    ));
    let before = db
        .inner
        .index_scope_gates
        .catalog_permit(scope)
        .await
        .version();

    let create = accepted_operation(
        db.enqueue_index_create(
            scope,
            &ir::IndexDdlCreateSpec::NodeText {
                key: helix_planner::catalog::ScopedPropertyKey::try_new("Document", "body")
                    .expect("valid index key"),
                scope: helix_planner::catalog::SearchIndexScope::Unscoped,
            },
            ir::IndexCreateMode::ErrorIfExists,
        )
        .await
        .expect("text create is enqueued"),
    );
    wait_for_index_operation(&db, scope, create).await;
    assert_ne!(
        db.inner
            .index_scope_gates
            .catalog_permit(scope)
            .await
            .version(),
        before,
        "text activation advances the scope's catalog version"
    );
    assert!(
        plans_text_index(&plan().await.expect("planning after activation")),
        "a cached catalog plans the activated text index"
    );
    db.close().await.expect("writer closes");
}

/// A reader audits one snapshot: while the writer adds and deletes
/// labelled nodes, and the reader follows it, no audit reports a row
/// missing from its label's bitmap.
#[tokio::test]
async fn a_reader_audits_one_snapshot_while_the_writer_moves_on() {
    let token = ProcessLocalDatabaseToken::new("label-audit-reader").unwrap();
    let writer = HelixDB::open(HelixDbSource::InMemoryToken {
        token: token.clone(),
    })
    .await
    .expect("writer opens");
    let add = || {
        QueryRequest::write(
            write_batch()
                .var_as(
                    "added",
                    g().add_n("User", vec![("n", PropertyInput::from(1_i64))]),
                )
                .returning(["added"]),
        )
    };
    for _ in 0..30 {
        writer.query(add()).await.expect("node is added");
    }
    writer
        .inner_db()
        .flush()
        .await
        .expect("writes become visible");
    let reader = HelixDB::open_reader_with_object_store_for_tests(
        token.database().to_string(),
        token.object_store(),
    )
    .await
    .expect("reader opens");
    let scope = DataScope::LegacyUnscoped;
    let users = |audit: &index_lifecycle::LabelBitmapAudit| {
        audit
            .findings
            .iter()
            .find(|finding| finding.label == "User")
            .map_or(0, |finding| finding.rows)
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        while users(
            &reader
                .audit_label_bitmaps(scope)
                .await
                .expect("reader audits"),
        ) < 30
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the reader sees the writer's nodes");

    let writes = async {
        for _ in 0..10 {
            for _ in 0..3 {
                writer.query(add()).await.expect("node is added");
            }
            writer
                .query(QueryRequest::write(
                    write_batch()
                        .var_as(
                            "gone",
                            g().n_with_label("User").limit(2_usize).drop().count(),
                        )
                        .returning(["gone"]),
                ))
                .await
                .expect("nodes are deleted");
            writer
                .inner_db()
                .flush()
                .await
                .expect("writes become visible");
        }
    };
    let audits = async {
        for _ in 0..20 {
            let audit = reader
                .audit_label_bitmaps(scope)
                .await
                .expect("reader audits");
            assert!(audit.is_complete(), "{audit:?}");
            tokio::task::yield_now().await;
        }
    };
    tokio::join!(writes, audits);
    assert!(writer
        .audit_label_bitmaps(scope)
        .await
        .expect("writer audits")
        .is_complete());
    reader.close().await.expect("reader closes");
    writer.close().await.expect("writer closes");
}

/// A reader reuses a catalog only for the snapshot sequence it was loaded
/// at, and still follows remote activation and drop without reopening.
#[tokio::test]
async fn reader_planning_reuses_a_catalog_per_snapshot_sequence() {
    let token = ProcessLocalDatabaseToken::new("planning-reader-catalog").unwrap();
    let writer = HelixDB::open(HelixDbSource::InMemoryToken {
        token: token.clone(),
    })
    .await
    .expect("writer opens");
    writer
        .inner_db()
        .flush()
        .await
        .expect("bootstrap becomes reader-visible");
    let reader = HelixDB::open_reader_with_object_store_for_tests(
        token.database().to_string(),
        token.object_store(),
    )
    .await
    .expect("reader opens");
    let scope = DataScope::LegacyUnscoped;
    let plan = || reader.planner_context_scoped_prepared(ParamBindings::default(), scope);
    let sequence =
        |prepared: &PreparedPlannerContext| prepared.proof.read_view.comparable_sequence();

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let first = plan().await.expect("reader plans");
            let first_generation = reader.runtime_catalog_generation_for_tests(scope);
            let second = plan().await.expect("reader plans again");
            if sequence(&first) == sequence(&second) {
                assert_eq!(
                    reader.runtime_catalog_generation_for_tests(scope),
                    first_generation,
                    "one snapshot sequence loads the catalog once"
                );
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("an idle reader converges on one sequence");

    let key = helix_planner::catalog::ScopedPropertyKey::try_new("User", "email")
        .expect("valid index key");
    let create = accepted_operation(
        writer
            .enqueue_index_create(
                scope,
                &ir::IndexDdlCreateSpec::NodeEquality {
                    key: key.clone(),
                    uniqueness: helix_planner::catalog::IndexUniqueness::NonUnique,
                },
                ir::IndexCreateMode::ErrorIfExists,
            )
            .await
            .expect("create is enqueued"),
    );
    wait_for_index_operation(&writer, scope, create).await;
    writer
        .inner_db()
        .flush()
        .await
        .expect("activation becomes reader-visible");
    tokio::time::timeout(Duration::from_secs(10), async {
        while !plans_user_email_index(&plan().await.expect("reader plans")) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("an open reader plans a remote activation");

    accepted_operation(
        writer
            .enqueue_index_drop(
                scope,
                &ir::IndexDdlDropSpec::NodeEquality {
                    key,
                    uniqueness: helix_planner::catalog::IndexUniqueness::NonUnique,
                },
            )
            .await
            .expect("drop is enqueued"),
    );
    writer
        .inner_db()
        .flush()
        .await
        .expect("drop becomes reader-visible");
    tokio::time::timeout(Duration::from_secs(10), async {
        while plans_user_email_index(&plan().await.expect("reader plans")) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("an open reader stops planning a remote drop");

    reader.close().await.expect("reader closes");
    writer.close().await.expect("writer closes");
}

/// The first planning in a scope requeues obsolete reader-coordination
/// blockers; later planning, reloads, and explicit refreshes never rescan.
#[tokio::test]
async fn planning_repairs_obsolete_reader_blockers_once_per_scope() {
    let db = HelixDB::open(HelixDbSource::InMemory {
        database: "planning-legacy-blocker-repair".to_string(),
    })
    .await
    .expect("writer opens");
    db.wait_for_startup_cache_warm().await;
    let scope = tenant_scope("0000000000000000000000000D");
    let other_scope = tenant_scope("0000000000000000000000000E");

    let definition = index_lifecycle::ValidatedDynamicIndexDefinition::try_from(
        crate::config::SecondaryIndexDefinition::node_equality("User", "email")
            .expect("secondary definition validates"),
    )
    .expect("secondary definition enters V2");
    let operation_id =
        index_lifecycle::IndexOperationId::from_bytes([0x5D; 16]).expect("operation id is valid");
    let index = index_lifecycle::IndexRecordV2::building(
        index_lifecycle::IndexId::initial(),
        definition,
        index_lifecycle::IndexRevision::initial(),
        index_lifecycle::PhysicalGeneration::Secondary {
            generation: index_lifecycle::IndexGenerationId::initial(),
        },
        operation_id,
    )
    .expect("building index record");
    let blocked = index_lifecycle::IndexOperationRecord::try_new(
        operation_id,
        index.index_id(),
        index.identity().clone(),
        index.state().generation(),
        index.revision(),
        index_lifecycle::IndexOperationRevision::initial(),
        index_lifecycle::IndexOperationKind::Build,
        index_lifecycle::IndexOperationFamily::Secondary,
        index_lifecycle::IndexOperationProgress::SecondaryBuild(
            index_lifecycle::SecondaryBuildProgress::Constructing(
                index_lifecycle::SecondaryBuildStage::Activate(index_lifecycle::NoCursorProgress {
                    counters: index_lifecycle::OperationCounters::default(),
                }),
            ),
        ),
        0,
        index_lifecycle::IndexOperationExecutionState::Queued {
            not_before_unix_millis: None,
        },
    )
    .expect("queued build operation")
    .claim(index_lifecycle::OperationClaim {
        writer_epoch: index_lifecycle::WriterEpoch::from_bytes([0x5E; 16])
            .expect("writer epoch is valid"),
        sequence: index_lifecycle::ClaimSequence::new(1).expect("claim sequence is valid"),
    })
    .expect("operation claims")
    .block(index_lifecycle::IndexOperationBlocker::InvariantViolation)
    .expect("operation blocks");
    let mut legacy = encoding::v2::values::encode_operation_record(&blocked).to_vec();
    const CURRENT_INVARIANT_BLOCKER_TAG: u8 = 0x07;
    const LEGACY_READER_BLOCKER_TAG: u8 = 0x05;
    assert_eq!(legacy.last(), Some(&CURRENT_INVARIANT_BLOCKER_TAG));
    *legacy.last_mut().expect("blocker tag is last") = LEGACY_READER_BLOCKER_TAG;
    let operation_key = encoding::v2::keys::ManagedIndexKey::Data {
        scope,
        kind: encoding::v2::keys::ScopedKey::operation(operation_id),
    }
    .to_bytes();
    db.inner_db()
        .put(
            encoding::v2::keys::ManagedIndexKey::Data {
                scope,
                kind: encoding::v2::keys::ScopedKey::index_record(index.identity().clone()),
            }
            .to_bytes(),
            encoding::v2::values::encode_index_record(&index),
        )
        .await
        .expect("index record is seeded");
    db.inner_db()
        .put(&operation_key, legacy)
        .await
        .expect("legacy blocked operation is seeded");

    let passes = || {
        db.inner
            .legacy_blocker_repair_passes
            .load(std::sync::atomic::Ordering::Relaxed)
    };
    let plan = |scope| db.planner_context_scoped_prepared(ParamBindings::default(), scope);
    let before = passes();
    drop(plan(scope).await.expect("first planning repairs the scope"));
    assert_eq!(passes(), before + 1);
    let stored = db
        .inner_db()
        .get(&operation_key)
        .await
        .expect("operation reads")
        .expect("operation persists");
    let (_, still_legacy) =
        encoding::v2::values::decode_operation_record_with_compatibility(&stored)
            .expect("operation decodes");
    assert!(!still_legacy, "the obsolete blocker is requeued");

    drop(plan(scope).await.expect("cached planning"));
    drop(
        db.inner
            .index_scope_gates
            .catalog_change_permit(scope)
            .await,
    );
    drop(plan(scope).await.expect("planning after a version change"));
    db.refresh_runtime_catalog(scope)
        .await
        .expect("explicit refresh succeeds");
    assert_eq!(passes(), before + 1, "a scope is repaired once per process");

    let concurrent_first = futures::future::join_all((0..8).map(|_| plan(other_scope))).await;
    for prepared in concurrent_first {
        drop(prepared.expect("another scope's concurrent first planning"));
    }
    drop(
        plan(other_scope)
            .await
            .expect("another scope's cached planning"),
    );
    assert_eq!(
        passes(),
        before + 2,
        "concurrent first requests in a scope run one repair pass"
    );
    db.close().await.expect("writer closes");
}
