use std::collections::BTreeMap;

use super::*;

const MIB: usize = 1024 * 1024;

#[test]
fn absent_environment_uses_memory_and_documented_addresses() {
    let config = ServerConfig::from_lookup(|_| None).unwrap();
    assert_eq!(
        config.http_addr,
        "0.0.0.0:8080".parse::<SocketAddr>().unwrap()
    );
    assert_eq!(
        config.grpc_addr,
        "0.0.0.0:8081".parse::<SocketAddr>().unwrap()
    );
    assert_eq!(config.db_path, "db/");
    assert_eq!(config.storage, StorageConfig::Memory);
    assert_eq!(config.db_config().cache(), db::DbConfig::new().cache());
    assert_eq!(
        config.db_config().index_operation_queue(),
        db::config::IndexOperationQueueTuning::default()
    );
    assert_eq!(config.required_open_files(), None);
}

/// The interval is whole milliseconds from 1 to a minute, parsed before
/// storage creates a cache directory, and unset keeps SlateDB's 100 ms.
#[test]
fn the_wal_flush_interval_is_a_bounded_millisecond_count() {
    const VARIABLE: &str = "HELIX_WAL_FLUSH_INTERVAL_MS";
    let uploads_every = |config: &ServerConfig| {
        config
            .db_config()
            .slate()
            .to_writer_settings(None)
            .flush_interval
    };

    let unset = ServerConfig::from_lookup(|_| None).unwrap();
    assert_eq!(unset.wal_flush_interval_ms, None);
    assert_eq!(
        uploads_every(&unset),
        Some(std::time::Duration::from_millis(100))
    );

    for millis in [1, 20, MAX_WAL_FLUSH_INTERVAL_MS] {
        let config = ServerConfig::from_lookup(|name| {
            (name == VARIABLE).then(|| OsString::from(millis.to_string()))
        })
        .unwrap();
        assert_eq!(config.wal_flush_interval_ms, NonZeroU64::new(millis));
        assert_eq!(
            uploads_every(&config),
            Some(std::time::Duration::from_millis(millis))
        );
    }

    for value in ["0", "-1", "", "20ms", "60001", "18446744073709551616"] {
        let cache_root = tempfile::tempdir().unwrap().path().join("never-created");
        let error = ServerConfig::from_lookup(|name| match name {
            VARIABLE => Some(OsString::from(value)),
            "S3_BUCKET" => Some(OsString::from("bucket")),
            "HELIX_DISK_CACHE_DIR" => Some(cache_root.clone().into_os_string()),
            _ => None,
        })
        .unwrap_err();
        assert!(
            matches!(
                &error,
                ServerConfigError::WalFlushInterval { value: raw, maximum }
                    if raw == value && *maximum == MAX_WAL_FLUSH_INTERVAL_MS
            ),
            "{VARIABLE}={value:?} produced {error:?}"
        );
        assert!(!cache_root.exists(), "{value:?} created a cache directory");
    }
}

/// Every storage kind takes the interval and keeps its own cache.
#[test]
fn the_wal_flush_interval_applies_to_every_storage_kind() {
    let directory = tempfile::tempdir().unwrap();
    let cache = HybridCache::try_new(
        directory.path().join("cache"),
        DEFAULT_CACHE_MEMORY_BYTES,
        NonZeroUsize::new(MIN_CACHE_DISK_BYTES).unwrap(),
    )
    .unwrap();
    let root = directory.path().join("data");
    for storage in [
        StorageConfig::Memory,
        StorageConfig::Disk {
            root: root.clone(),
            cache: CacheConfig::Memory,
        },
        StorageConfig::Disk {
            root,
            cache: CacheConfig::Hybrid(Box::new(cache.clone())),
        },
        StorageConfig::ObjectStorage {
            bucket: db::ObjectStorageBucket::S3 {
                name: "bucket".to_string(),
                region: "us-east-1".to_string(),
                endpoint: None,
                allow_http: false,
            },
            cache: Box::new(cache.clone()),
        },
        StorageConfig::ObjectStorage {
            bucket: db::ObjectStorageBucket::Gcs {
                name: "bucket".to_string(),
            },
            cache: Box::new(cache.clone()),
        },
        StorageConfig::ObjectStorage {
            bucket: db::ObjectStorageBucket::Azure {
                account: "account".to_string(),
                container: "container".to_string(),
            },
            cache: Box::new(cache),
        },
    ] {
        let mut config = ServerConfig {
            http_addr: "127.0.0.1:0".parse().unwrap(),
            grpc_addr: "127.0.0.1:0".parse().unwrap(),
            db_path: "db/".to_string(),
            storage,
            index_operation_queue: db::config::IndexOperationQueueTuning::default(),
            wal_flush_interval_ms: None,
            sst_compression: db::config::SstCompression::default(),
            vector_bulk_build_memory: db::config::VectorBulkBuildMemory::default(),
        };
        let default_cache = config.db_config().cache().clone();

        config.wal_flush_interval_ms = NonZeroU64::new(20);

        let db_config = config.db_config();
        assert_eq!(
            db_config.slate().to_writer_settings(None).flush_interval,
            Some(std::time::Duration::from_millis(20)),
            "{:?}",
            config.storage
        );
        assert_eq!(db_config.cache(), &default_cache);
    }
}

/// Bulk builds are off unless `HELIX_VECTOR_BULK_BUILD_MEMORY_BYTES`
/// turns them on: `auto` in any case for the automatic budget, a byte
/// count for exactly that much. Zero keeps them off, and anything else
/// is rejected before storage creates a cache directory.
#[test]
fn bulk_builds_are_off_unless_their_memory_is_set() {
    use db::config::VectorBulkBuildMemory as Memory;
    const VARIABLE: &str = "HELIX_VECTOR_BULK_BUILD_MEMORY_BYTES";
    let memory = |config: &ServerConfig| {
        config
            .db_config()
            .index_lifecycle_throughput()
            .vector_bulk_build()
            .memory()
    };
    let unset = ServerConfig::from_lookup(|_| None).unwrap();
    assert_eq!(unset.vector_bulk_build_memory, Memory::Off);
    assert_eq!(memory(&unset), Memory::Off);
    for (raw, expected) in [
        ("0", Memory::Off),
        ("auto", Memory::Automatic),
        ("AUTO", Memory::Automatic),
        ("Auto", Memory::Automatic),
        ("1", Memory::Bytes(NonZeroU64::MIN)),
        (
            "8589934592",
            Memory::Bytes(NonZeroU64::new(8 << 30).unwrap()),
        ),
        ("18446744073709551615", Memory::Bytes(NonZeroU64::MAX)),
    ] {
        let config =
            ServerConfig::from_lookup(|name| (name == VARIABLE).then(|| OsString::from(raw)))
                .unwrap();
        assert_eq!(
            config.vector_bulk_build_memory, expected,
            "{VARIABLE}={raw}"
        );
        assert_eq!(memory(&config), expected, "{VARIABLE}={raw}");
        // The setting changes nothing else of the build policy.
        let (set, default) = (
            config.db_config().index_lifecycle_throughput(),
            unset.db_config().index_lifecycle_throughput(),
        );
        assert_eq!(set.scan(), default.scan());
        assert_eq!(set.concurrency(), default.concurrency());
        assert_eq!(
            set.vector_bulk_build(),
            default.vector_bulk_build().with_memory(expected)
        );
    }
    let directory = tempfile::tempdir().unwrap();
    let cache_root = directory.path().join("cache");
    for value in [
        "",
        "off",
        "automatic",
        "auto ",
        "-1",
        "1.5",
        "4GiB",
        "18446744073709551616",
    ] {
        let error = ServerConfig::from_lookup(|name| match name {
            VARIABLE => Some(OsString::from(value)),
            "S3_BUCKET" => Some(OsString::from("bucket")),
            "HELIX_DISK_CACHE_DIR" => Some(cache_root.clone().into_os_string()),
            _ => None,
        })
        .unwrap_err();
        assert!(
            matches!(
                &error,
                ServerConfigError::VectorBulkBuildMemory { value: raw, .. } if raw == value
            ),
            "{VARIABLE}={value:?} produced {error:?}"
        );
        assert_eq!(
            error.to_string(),
            format!(
                "invalid {VARIABLE} `{value}`: expected `auto`, a byte count, or 0 to keep bulk builds off"
            )
        );
        assert!(!cache_root.exists(), "{value:?} created a cache directory");
    }
}

/// Each strong search bound is a positive byte count, parsed before
/// storage creates a cache directory, and both apply together.
#[test]
fn the_strong_search_bounds_are_positive_byte_counts() {
    type Tuning = db::config::IndexOperationQueueTuning;
    type WithBound = fn(Tuning, NonZeroU64) -> Tuning;
    const VECTOR: &str = "HELIX_STRONG_VECTOR_SEARCH_MAX_PENDING_BYTES";
    const TEXT: &str = "HELIX_STRONG_TEXT_SEARCH_MAX_ANALYSIS_BYTES";
    let bounds: [(&str, WithBound); 2] = [
        (VECTOR, Tuning::with_strong_vector_search_max_pending_bytes),
        (TEXT, Tuning::with_strong_text_search_max_analysis_bytes),
    ];
    for (variable, bounded) in bounds {
        for (raw, bytes) in [
            ("1", 1),
            ("2147483648", 1 << 31),
            ("18446744073709551615", u64::MAX),
        ] {
            let config =
                ServerConfig::from_lookup(|name| (name == variable).then(|| OsString::from(raw)))
                    .unwrap();
            let expected = bounded(Tuning::default(), NonZeroU64::new(bytes).unwrap());
            assert_eq!(config.index_operation_queue, expected, "{variable}={raw}");
            assert_eq!(
                config.db_config().index_operation_queue(),
                expected,
                "{variable}={raw}"
            );
        }

        for value in ["0", "-1", "", "512MiB", "18446744073709551616"] {
            let error =
                ServerConfig::from_lookup(|name| (name == variable).then(|| OsString::from(value)))
                    .unwrap_err();
            assert!(
                matches!(
                    &error,
                    ServerConfigError::IndexQueueBytes { variable: reported, value: raw, .. }
                        if *reported == variable && raw == value
                ),
                "{variable}={value:?} produced {error:?}"
            );
            assert_eq!(
                error.to_string(),
                format!("invalid {variable} `{value}`: expected a positive byte count")
            );
        }
        // Rejected before storage creates a cache directory.
        let error = ServerConfig::from_lookup(|name| match name {
            "S3_BUCKET" => Some(OsString::from("bucket")),
            "HELIX_DISK_CACHE_DIR" => Some(OsString::from("")),
            _ => (name == variable).then(|| OsString::from("0")),
        })
        .unwrap_err();
        assert!(
            matches!(error, ServerConfigError::IndexQueueBytes { .. }),
            "{variable}: {error:?}"
        );
    }

    let config = ServerConfig::from_lookup(|name| match name {
        VECTOR => Some(OsString::from("1048576")),
        TEXT => Some(OsString::from("2097152")),
        _ => None,
    })
    .unwrap();
    assert_eq!(
        config.index_operation_queue,
        Tuning::default()
            .with_strong_vector_search_max_pending_bytes(NonZeroU64::new(1 << 20).unwrap())
            .with_strong_text_search_max_analysis_bytes(NonZeroU64::new(2 << 20).unwrap())
    );
}

/// Set only in the child process [`from_env_reads_the_process_environment`]
/// launches.
const FROM_ENV_PROBE: &str = "HELIX_SERVER_FROM_ENV_PROBE";

/// The environment is process-global, so instead of mutating it under
/// concurrently running tests, this re-runs the test binary as a child
/// whose environment is set from startup; the child checks `from_env`.
#[test]
fn from_env_reads_the_process_environment() {
    let status = std::process::Command::new(env::current_exe().unwrap())
        .args(["--exact", "config::tests::from_env_probe", "--nocapture"])
        .env(FROM_ENV_PROBE, "1")
        .env("HELIX_HTTP_ADDR", "127.0.0.1:9100")
        .env("HELIX_GRPC_ADDR", "127.0.0.1:9101")
        .env("DB_PATH", "env/db")
        .env("HELIX_DATA_DIR", "/var/lib/helix")
        .env_remove("S3_BUCKET")
        .env_remove("HELIX_DISK_CACHE_DIR")
        .env_remove("HELIX_DISK_CACHE_MEMORY_BYTES")
        .env_remove("HELIX_DISK_CACHE_BYTES")
        .status()
        .unwrap();
    assert!(status.success(), "the from_env probe process succeeds");
}

#[test]
fn from_env_probe() {
    if env::var_os(FROM_ENV_PROBE).is_none() {
        return;
    }
    let config = ServerConfig::from_env().unwrap();
    assert_eq!(
        config.http_addr,
        "127.0.0.1:9100".parse::<SocketAddr>().unwrap()
    );
    assert_eq!(
        config.grpc_addr,
        "127.0.0.1:9101".parse::<SocketAddr>().unwrap()
    );
    assert_eq!(config.db_path, "env/db");
    assert_eq!(
        config.storage,
        StorageConfig::Disk {
            root: PathBuf::from("/var/lib/helix"),
            cache: CacheConfig::Memory,
        }
    );
}

#[test]
fn canonical_addresses_override_fallbacks_and_invalid_values_are_typed() {
    let values = BTreeMap::from([
        ("HELIX_HTTP_ADDR", "127.0.0.1:9000"),
        ("HTTP_ADDR", "127.0.0.1:9001"),
        ("GRPC_ADDR", "127.0.0.1:9002"),
        ("DB_PATH", "tenant/db"),
    ]);
    let config = ServerConfig::from_lookup(|name| values.get(name).map(OsString::from)).unwrap();
    assert_eq!(
        config.http_addr,
        "127.0.0.1:9000".parse::<SocketAddr>().unwrap()
    );
    assert_eq!(
        config.grpc_addr,
        "127.0.0.1:9002".parse::<SocketAddr>().unwrap()
    );
    assert_eq!(config.db_path, "tenant/db");

    for variable in ["HELIX_HTTP_ADDR", "HTTP_ADDR", "GRPC_ADDR"] {
        let error = ServerConfig::from_lookup(|name| {
            (name == variable).then(|| OsString::from("not-an-address"))
        })
        .unwrap_err();
        assert!(matches!(
            &error,
            ServerConfigError::Addr { variable: found, value, .. }
                if *found == variable && value == "not-an-address"
        ));
        assert!(error
            .to_string()
            .starts_with(&format!("invalid {variable}")));
    }
}

#[test]
fn s3_environment_uses_closed_fallback_order_and_boolean_policy() {
    let directory = tempfile::tempdir().unwrap();
    let cache_root = directory.path().join("cache");
    let values = BTreeMap::from([
        ("S3_BUCKET", OsString::from("launch-bucket")),
        ("AWS_REGION", "eu-west-2".into()),
        ("AWS_DEFAULT_REGION", "ignored".into()),
        ("AWS_ENDPOINT_URL_S3", "http://seaweedfs:8333".into()),
        ("AWS_ALLOW_HTTP", "TRUE".into()),
        ("HELIX_DISK_CACHE_DIR", cache_root.clone().into_os_string()),
        (
            "HELIX_DISK_CACHE_BYTES",
            MIN_CACHE_DISK_BYTES.to_string().into(),
        ),
    ]);
    let config = ServerConfig::from_lookup(|name| values.get(name).cloned()).unwrap();
    assert_eq!(
        config.storage,
        StorageConfig::ObjectStorage {
            bucket: db::ObjectStorageBucket::S3 {
                name: "launch-bucket".to_string(),
                region: "eu-west-2".to_string(),
                endpoint: Some("http://seaweedfs:8333".to_string()),
                allow_http: true,
            },
            cache: Box::new(
                HybridCache::try_new(
                    &cache_root,
                    DEFAULT_CACHE_MEMORY_BYTES,
                    NonZeroUsize::new(MIN_CACHE_DISK_BYTES).unwrap()
                )
                .unwrap()
            ),
        }
    );

    let default_region = ServerConfig::from_lookup(|name| match name {
        "S3_BUCKET" => Some("launch-bucket".into()),
        "HELIX_DISK_CACHE_DIR" => Some(cache_root.clone().into_os_string()),
        "HELIX_DISK_CACHE_BYTES" => Some(MIN_CACHE_DISK_BYTES.to_string().into()),
        _ => None,
    })
    .unwrap();
    assert!(matches!(
        default_region.storage,
        StorageConfig::ObjectStorage {
            bucket: db::ObjectStorageBucket::S3 {
                region,
                endpoint: None,
                allow_http: false,
                ..
            },
            ..
        } if region == "us-east-1"
    ));
}

#[test]
fn data_directory_selects_disk_storage() {
    let values = BTreeMap::from([
        ("HELIX_DATA_DIR", "/var/lib/helix"),
        ("DB_PATH", "tenant/db"),
    ]);
    let config = ServerConfig::from_lookup(|name| values.get(name).map(OsString::from)).unwrap();
    assert_eq!(
        config.storage,
        StorageConfig::Disk {
            root: PathBuf::from("/var/lib/helix"),
            cache: CacheConfig::Memory,
        }
    );
    assert!(matches!(
        config.db_source(),
        HelixDbSource::Disk { root, database }
            if root == *"/var/lib/helix" && database == "tenant/db"
    ));
    assert_eq!(config.db_config().cache(), db::DbConfig::new().cache());
    assert_eq!(config.required_open_files(), None);
}

/// `GCS_BUCKET` selects GCS whatever S3 variables are set, and maps to
/// a GCS source for `DB_PATH`.
#[test]
fn gcs_bucket_selects_gcs_storage() {
    let directory = tempfile::tempdir().unwrap();
    let cache_root = directory.path().join("cache");
    let values = BTreeMap::from([
        ("GCS_BUCKET", OsString::from("launch-bucket")),
        ("DB_PATH", "tenant/db".into()),
        ("S3_REGION", "ignored".into()),
        ("AWS_ENDPOINT", "http://ignored:8333".into()),
        ("HELIX_DISK_CACHE_DIR", cache_root.clone().into_os_string()),
        (
            "HELIX_DISK_CACHE_BYTES",
            MIN_CACHE_DISK_BYTES.to_string().into(),
        ),
    ]);
    let config = ServerConfig::from_lookup(|name| values.get(name).cloned()).unwrap();
    let gcs = db::ObjectStorageBucket::Gcs {
        name: "launch-bucket".to_string(),
    };
    assert_eq!(
        config.storage,
        StorageConfig::ObjectStorage {
            bucket: gcs.clone(),
            cache: Box::new(
                HybridCache::try_new(
                    &cache_root,
                    DEFAULT_CACHE_MEMORY_BYTES,
                    NonZeroUsize::new(MIN_CACHE_DISK_BYTES).unwrap()
                )
                .unwrap()
            ),
        }
    );
    assert!(matches!(
        config.db_source(),
        HelixDbSource::ObjectStorage { database, bucket }
            if database == "tenant/db" && bucket == gcs
    ));
}

/// `AZURE_CONTAINER_NAME` selects Azure Blob Storage in the account
/// `AZURE_STORAGE_ACCOUNT_NAME` names, whatever S3 variables are set, and
/// maps to an Azure source for `DB_PATH`.
#[test]
fn azure_container_selects_azure_storage() {
    let directory = tempfile::tempdir().unwrap();
    let cache_root = directory.path().join("cache");
    let values = BTreeMap::from([
        ("AZURE_CONTAINER_NAME", OsString::from("launch-container")),
        ("AZURE_STORAGE_ACCOUNT_NAME", "launchaccount".into()),
        ("DB_PATH", "tenant/db".into()),
        ("S3_REGION", "ignored".into()),
        ("AWS_ENDPOINT", "http://ignored:8333".into()),
        ("HELIX_DISK_CACHE_DIR", cache_root.clone().into_os_string()),
        (
            "HELIX_DISK_CACHE_BYTES",
            MIN_CACHE_DISK_BYTES.to_string().into(),
        ),
    ]);
    let config = ServerConfig::from_lookup(|name| values.get(name).cloned()).unwrap();
    let azure = db::ObjectStorageBucket::Azure {
        account: "launchaccount".to_string(),
        container: "launch-container".to_string(),
    };
    assert_eq!(
        config.storage,
        StorageConfig::ObjectStorage {
            bucket: azure.clone(),
            cache: Box::new(
                HybridCache::try_new(
                    &cache_root,
                    DEFAULT_CACHE_MEMORY_BYTES,
                    NonZeroUsize::new(MIN_CACHE_DISK_BYTES).unwrap()
                )
                .unwrap()
            ),
        }
    );
    assert!(matches!(
        config.db_source(),
        HelixDbSource::ObjectStorage { database, bucket }
            if database == "tenant/db" && bucket == azure
    ));
}

/// An Azure container without its account fails startup naming both
/// variables, before a cache directory is created; an account alone
/// selects nothing.
#[test]
fn azure_container_requires_its_storage_account() {
    let cache_root = tempfile::tempdir().unwrap().path().join("never-created");
    let values = BTreeMap::from([
        ("AZURE_CONTAINER_NAME", OsString::from("container")),
        ("HELIX_DISK_CACHE_DIR", cache_root.clone().into_os_string()),
    ]);
    let error = ServerConfig::from_lookup(|name| values.get(name).cloned()).unwrap_err();
    assert!(
        matches!(error, ServerConfigError::AzureAccountMissing),
        "{error:?}"
    );
    assert_eq!(
        error.to_string(),
        "AZURE_CONTAINER_NAME requires AZURE_STORAGE_ACCOUNT_NAME"
    );
    assert!(!cache_root.exists());

    let account_only =
        |name: &str| (name == "AZURE_STORAGE_ACCOUNT_NAME").then(|| OsString::from("account"));
    assert_eq!(
        ServerConfig::from_lookup(account_only).unwrap().storage,
        StorageConfig::Memory
    );
}

/// Every combination of two or more durable backends is rejected before
/// a cache directory is created, and before an Azure container's account
/// is required.
#[test]
fn durable_storage_backends_are_mutually_exclusive() {
    let backends = [
        "HELIX_DATA_DIR",
        "S3_BUCKET",
        "GCS_BUCKET",
        "AZURE_CONTAINER_NAME",
    ];
    let sets = (0_u32..1 << backends.len())
        .filter(|mask| mask.count_ones() >= 2)
        .map(|mask| {
            (0..backends.len())
                .filter(|bit| mask & (1 << bit) != 0)
                .map(|bit| backends[bit])
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(sets.len(), 11);
    for set in sets {
        let cache_root = tempfile::tempdir().unwrap().path().join("never-created");
        let error = ServerConfig::from_lookup(|name| {
            if name == "HELIX_DISK_CACHE_DIR" {
                return Some(cache_root.clone().into_os_string());
            }
            set.contains(&name).then(|| OsString::from("value"))
        })
        .unwrap_err();
        assert!(
            matches!(error, ServerConfigError::ConflictingStorageConfiguration),
            "{set:?} produced {error:?}"
        );
        assert!(!cache_root.exists(), "{set:?} created a cache directory");
    }
}

/// The default disk budget is set explicitly, so the split it documents
/// does not depend on the free space the default itself must fit.
#[test]
fn cache_directory_enables_hybrid_tiers_with_documented_defaults() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("nested").join("cache");
    let values = BTreeMap::from([
        ("S3_BUCKET", OsString::from("bucket")),
        ("HELIX_DISK_CACHE_DIR", root.clone().into_os_string()),
        (
            "HELIX_DISK_CACHE_BYTES",
            DEFAULT_CACHE_DISK_BYTES.to_string().into(),
        ),
    ]);
    let config = ServerConfig::from_lookup(|name| values.get(name).cloned()).unwrap();

    assert!(matches!(
        &config.storage,
        StorageConfig::ObjectStorage { cache, .. } if cache.root() == root
    ));
    // Each tier is a directory (`read_dir` succeeds) left empty by the
    // removed write probe.
    let mut tiers = std::fs::read_dir(&root)
        .unwrap()
        .map(|entry| {
            let path = entry.unwrap().path();
            (
                path.file_name().unwrap().to_owned(),
                std::fs::read_dir(&path).map(Iterator::count).ok(),
            )
        })
        .collect::<Vec<_>>();
    tiers.sort();
    assert_eq!(
        tiers,
        [
            (OsString::from("fts"), Some(0)),
            (OsString::from("object-store"), Some(0)),
            (OsString::from("slate"), Some(0)),
        ]
    );

    let db::config::CacheMode::Hybrid {
        slate_db,
        object_store,
        slate_warm,
        fts: Some(fts),
    } = config.db_config().cache().mode().clone()
    else {
        panic!("hybrid cache builds hybrid SlateDB and FTS tiers");
    };
    assert_eq!(slate_db.memory_bytes(), 640 * MIB);
    assert_eq!(slate_db.disk().root(), root.join("slate"));
    assert_eq!(slate_db.disk().bytes(), 3 * 1024 * MIB);
    assert_eq!(slate_db.disk_block_bytes(), 128 * 1024);
    assert_eq!(slate_db.disk_partitions(), 24_576);
    assert_eq!(object_store.root(), root.join("object-store"));
    assert_eq!(object_store.warm(), db::config::ObjectStoreWarmLevel::Off);
    assert_eq!(object_store.max_cache_size_bytes(), Some(4 * 1024 * MIB));
    assert_eq!(object_store.part_size_bytes(), 4 * MIB);
    assert_eq!(object_store.max_open_file_handles(), 1000);
    assert!(object_store.cache_puts());
    assert_eq!(
        object_store.vector_part_warm(),
        db::config::VectorPartWarm::Background
    );
    assert_eq!(slate_warm, db::config::SlateWarmConfig::default());
    assert_eq!(fts.disk_root(), root.join("fts"));
    assert_eq!(fts.disk_bytes(), 1024 * 1024 * 1024);
    assert_eq!(
        fts.warm_mode(),
        db::config::CacheWarmMode::Off,
        "startup never downloads splits into the full-text disk tier"
    );
    assert_eq!(
        fts.generation_grace_period(),
        std::time::Duration::from_secs(1),
        "only splits used in the last second may exceed the full-text share"
    );
    assert_eq!(
        fts.memory_bytes(),
        db::config::FtsMemoryCacheConfig::default().memory_bytes()
    );
    assert_eq!(
        config.db_config().cache().vector_memory(),
        db::DbConfig::new().cache().vector_memory()
    );
    assert_eq!(config.required_open_files(), Some(24_576 + 1000 + 1024));
}

#[test]
fn cache_size_overrides_split_the_whole_disk_budget_across_tiers() {
    let directory = tempfile::tempdir().unwrap();
    let disk_bytes = 1024 * MIB + 7;
    let values = BTreeMap::from([
        (
            "HELIX_DATA_DIR",
            directory.path().join("data").into_os_string(),
        ),
        (
            "HELIX_DISK_CACHE_DIR",
            directory.path().join("cache").into_os_string(),
        ),
        (
            "HELIX_DISK_CACHE_MEMORY_BYTES",
            (128 * MIB).to_string().into(),
        ),
        ("HELIX_DISK_CACHE_BYTES", disk_bytes.to_string().into()),
    ]);
    let config = ServerConfig::from_lookup(|name| values.get(name).cloned()).unwrap();
    assert!(matches!(
        config.storage,
        StorageConfig::Disk {
            cache: CacheConfig::Hybrid(_),
            ..
        }
    ));
    let db::config::CacheMode::Hybrid {
        slate_db,
        object_store,
        fts: Some(fts),
        ..
    } = config.db_config().cache().mode().clone()
    else {
        panic!("hybrid cache builds hybrid SlateDB and FTS tiers");
    };
    let object_store_bytes = object_store.max_cache_size_bytes().unwrap();
    assert_eq!(slate_db.memory_bytes(), 128 * MIB);
    assert_eq!(object_store_bytes, disk_bytes / 2);
    assert!(
        !object_store.cache_puts(),
        "SSTs written to HELIX_DATA_DIR are not copied into the cache"
    );
    assert_eq!(slate_db.disk().bytes(), 384 * MIB);
    assert_eq!(
        object_store_bytes + slate_db.disk().bytes() + fts.disk_bytes() as usize,
        disk_bytes,
        "the remainder goes to the FTS tier"
    );
    assert_eq!(
        config.required_open_files(),
        Some(slate_db.disk_partitions() as u64 + 1000 + 1024)
    );

    for (label, bytes) in [
        ("minimum", MIN_CACHE_DISK_BYTES),
        ("maximum", MAX_CACHE_DISK_BYTES),
    ] {
        let values = BTreeMap::from([
            ("S3_BUCKET", OsString::from("bucket")),
            (
                "HELIX_DISK_CACHE_DIR",
                directory.path().join(label).into_os_string(),
            ),
            ("HELIX_DISK_CACHE_BYTES", bytes.to_string().into()),
        ]);
        let config = ServerConfig::from_lookup(|name| values.get(name).cloned()).unwrap();
        assert!(
            config
                .required_open_files()
                .is_some_and(|files| files <= 32_768 + 1000 + 1024),
            "the block cache stays within 32Ki partitions at the {label} budget"
        );
    }
}

#[test]
fn small_budgets_split_the_object_store_tier_into_smaller_parts() {
    let directory = tempfile::tempdir().unwrap();
    for (disk_bytes, part_bytes) in [
        (MIN_CACHE_DISK_BYTES, 128 * 1024),
        (MIN_CACHE_DISK_BYTES * 3 / 2, 128 * 1024),
        (1024 * MIB, 2 * MIB),
        (2048 * MIB, 4 * MIB),
        (MAX_CACHE_DISK_BYTES, 4 * MIB),
    ] {
        let object_store = HybridCache::try_new(
            directory.path().join(disk_bytes.to_string()),
            NonZeroUsize::new(MIB).unwrap(),
            NonZeroUsize::new(disk_bytes).unwrap(),
        )
        .unwrap()
        .object_store;
        assert_eq!(object_store.part_size_bytes(), part_bytes, "{disk_bytes}");
        assert!(
            object_store.max_cache_size_bytes().unwrap() / part_bytes >= OBJECT_STORE_MIN_PARTS,
            "a {disk_bytes}-byte budget leaves the tier at least {OBJECT_STORE_MIN_PARTS} parts"
        );
    }
}

#[test]
fn invalid_cache_sizes_name_the_variable() {
    let directory = tempfile::tempdir().unwrap();
    for (variable, value) in [
        ("HELIX_DISK_CACHE_MEMORY_BYTES", "0"),
        ("HELIX_DISK_CACHE_MEMORY_BYTES", "-1"),
        ("HELIX_DISK_CACHE_MEMORY_BYTES", "64MiB"),
        ("HELIX_DISK_CACHE_BYTES", "0"),
        ("HELIX_DISK_CACHE_BYTES", ""),
        ("HELIX_DISK_CACHE_BYTES", "99999999999999999999999"),
    ] {
        let values = BTreeMap::from([
            ("S3_BUCKET", OsString::from("bucket")),
            ("HELIX_DISK_CACHE_DIR", directory.path().into()),
            (variable, value.into()),
        ]);
        let error = ServerConfig::from_lookup(|name| values.get(name).cloned()).unwrap_err();
        assert!(
            matches!(
                &error,
                ServerConfigError::CacheBytes { variable: found, value: raw, .. }
                    if *found == variable && raw == value
            ),
            "{variable}={value} produced {error:?}"
        );
        assert!(error
            .to_string()
            .starts_with(&format!("invalid {variable}")));
    }

    for bytes in [MIN_CACHE_DISK_BYTES - 1, MAX_CACHE_DISK_BYTES + 1] {
        let values = BTreeMap::from([
            ("S3_BUCKET", OsString::from("bucket")),
            ("HELIX_DISK_CACHE_DIR", directory.path().into()),
            ("HELIX_DISK_CACHE_BYTES", bytes.to_string().into()),
        ]);
        let error = ServerConfig::from_lookup(|name| values.get(name).cloned()).unwrap_err();
        assert!(matches!(
            error,
            ServerConfigError::CacheDiskOutOfRange { bytes: found, minimum, maximum }
                if found == bytes
                    && minimum == MIN_CACHE_DISK_BYTES
                    && maximum == MAX_CACHE_DISK_BYTES
        ));
        assert!(error.to_string().starts_with("HELIX_DISK_CACHE_BYTES"));
    }
}

#[test]
fn empty_or_uncreatable_cache_directory_fails_startup() {
    let empty = BTreeMap::from([
        ("S3_BUCKET", OsString::from("bucket")),
        ("HELIX_DISK_CACHE_DIR", OsString::new()),
    ]);
    let error = ServerConfig::from_lookup(|name| empty.get(name).cloned()).unwrap_err();
    assert!(matches!(error, ServerConfigError::EmptyCacheDirectory));
    assert!(error.to_string().starts_with("HELIX_DISK_CACHE_DIR"));

    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("not-a-directory");
    std::fs::write(&file, b"occupied").unwrap();
    for root in [file.clone(), file.join("cache")] {
        let values = BTreeMap::from([
            ("HELIX_DATA_DIR", directory.path().as_os_str().to_owned()),
            ("HELIX_DISK_CACHE_DIR", root.clone().into_os_string()),
        ]);
        let error = ServerConfig::from_lookup(|name| values.get(name).cloned()).unwrap_err();
        assert!(
            matches!(&error, ServerConfigError::CacheDirectory { path, .. } if *path == root),
            "{root:?} produced {error:?}"
        );
        assert_eq!(
            error.to_string(),
            format!(
                "HELIX_DISK_CACHE_DIR: `{}` is not a writable directory; mount a writable volume there or set HELIX_DISK_CACHE_DIR to a writable directory",
                root.display()
            )
        );
    }
}

/// Covers the write probe itself: the directories exist, so creating
/// them succeeds and only the write fails. Root bypasses permissions.
#[cfg(unix)]
#[test]
fn read_only_cache_or_tier_directory_fails_the_write_probe() {
    use std::os::unix::fs::PermissionsExt;

    if rustix::process::geteuid().is_root() {
        return;
    }
    for read_only in ["", "slate", "object-store", "fts"] {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("cache");
        let target = root.join(read_only);
        std::fs::create_dir_all(&target).unwrap();
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o555)).unwrap();
        let values = BTreeMap::from([
            ("S3_BUCKET", OsString::from("bucket")),
            ("HELIX_DISK_CACHE_DIR", root.clone().into_os_string()),
        ]);

        let error = ServerConfig::from_lookup(|name| values.get(name).cloned()).unwrap_err();
        assert!(
            matches!(
                &error,
                ServerConfigError::CacheDirectory { path, source }
                    if *path == target
                        && source.kind() == std::io::ErrorKind::PermissionDenied
            ),
            "{target:?} produced {error:?}"
        );
        assert!(error.to_string().starts_with("HELIX_DISK_CACHE_DIR"));
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
}

#[test]
fn caches_validated_together_keep_their_own_write_probes() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("cache");
    let validate = || {
        HybridCache::try_new(
            &root,
            NonZeroUsize::new(MIB).unwrap(),
            NonZeroUsize::new(MIN_CACHE_DISK_BYTES).unwrap(),
        )
    };
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                for _ in 0..50 {
                    validate().unwrap();
                }
            });
        }
    });
    let mut entries = std::fs::read_dir(&root)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect::<Vec<_>>();
    entries.sort();
    assert_eq!(
        entries,
        ["fts", "object-store", "slate"].map(OsString::from),
        "every probe was removed by the thread that wrote it"
    );
}

#[test]
fn cache_lock_admits_one_holder_until_dropped() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("cache");
    let cache = HybridCache::try_new(
        &root,
        NonZeroUsize::new(MIB).unwrap(),
        NonZeroUsize::new(MIN_CACHE_DISK_BYTES).unwrap(),
    )
    .unwrap();

    let held = cache.claim().unwrap();
    let error = cache.claim().unwrap_err();
    assert!(matches!(
        &error,
        ServerConfigError::CacheDirectoryInUse { path } if *path == root
    ));
    assert!(error.to_string().starts_with("HELIX_DISK_CACHE_DIR"));
    drop(held);
    drop(cache.claim().unwrap());

    std::fs::remove_dir_all(&root).unwrap();
    let error = cache.claim().unwrap_err();
    assert!(matches!(
        &error,
        ServerConfigError::CacheDirectoryLock { path, source }
            if *path == root && source.kind() == std::io::ErrorKind::NotFound
    ));
    assert_eq!(
        error.to_string(),
        format!("HELIX_DISK_CACHE_DIR: could not lock `{}`", root.display())
    );
}

#[cfg(unix)]
#[test]
fn allocated_bytes_count_written_blocks_below_the_root_but_not_sparse_lengths() {
    use std::io::Write;
    use std::os::unix::fs::MetadataExt;

    let directory = tempfile::tempdir().unwrap();
    let nested = directory.path().join("object-store").join("db");
    std::fs::create_dir_all(&nested).unwrap();
    // Random bytes, so filesystems that compress (ZFS, btrfs) still
    // allocate blocks for them.
    let incompressible = (0..MIB / 16)
        .flat_map(|_| uuid::Uuid::new_v4().into_bytes())
        .collect::<Vec<_>>();
    let files = [
        directory.path().join("written"),
        nested.join("written"),
        directory.path().join("sparse"),
    ];
    for path in &files[..2] {
        let mut file = std::fs::File::create(path).unwrap();
        file.write_all(&incompressible).unwrap();
        file.sync_all().unwrap();
    }
    let sparse = std::fs::File::create(&files[2]).unwrap();
    sparse.set_len(64 * MIB as u64).unwrap();
    sparse.sync_all().unwrap();

    // Some filesystems account written blocks lazily, so compare with
    // each file's own block count, which only grows, around the walk.
    let blocks = |path: &PathBuf| std::fs::metadata(path).unwrap().blocks() * 512;
    let before = files.iter().map(blocks).sum::<u64>();
    let allocated = allocated_bytes(directory.path()).unwrap();
    let after = files.iter().map(blocks).sum::<u64>();
    assert!(
        (before..=after).contains(&allocated),
        "{allocated} is the sum of every file's blocks, {before}..={after}"
    );
    assert!(
        (blocks(&files[2]) + 1..64 * MIB as u64).contains(&allocated),
        "written blocks count, a 64 MiB sparse length does not: {allocated}"
    );
    assert!(allocated_bytes(&directory.path().join("missing")).is_err());
}

#[cfg(unix)]
#[test]
fn disk_budget_shortfall_is_what_exceeds_free_space_plus_the_cache() {
    let directory = tempfile::tempdir().unwrap();
    let mut cache = HybridCache::try_new(
        directory.path().join("cache"),
        NonZeroUsize::new(MIB).unwrap(),
        NonZeroUsize::new(MIN_CACHE_DISK_BYTES).unwrap(),
    )
    .unwrap();
    assert_eq!(
        cache.disk_shortfall().unwrap(),
        None,
        "the minimum budget fits the test filesystem"
    );
    cache.warn_on_disk_shortfall();

    cache.disk_bytes = usize::MAX;
    let filesystem = rustix::fs::statvfs(cache.root()).unwrap();
    let shortfall = cache.disk_shortfall().unwrap().unwrap();
    assert!(
        shortfall >= usize::MAX as u64 - filesystem.f_blocks * filesystem.f_frsize,
        "no filesystem leaves room for the whole address space"
    );
    cache.warn_on_disk_shortfall();

    std::fs::remove_dir_all(cache.root()).unwrap();
    assert!(cache.disk_shortfall().is_err());
    cache.warn_on_disk_shortfall();
}

/// An unreadable tier makes the walk fail, which shows that a budget
/// free space covers never walks. Root bypasses permissions.
#[cfg(unix)]
#[test]
fn disk_budget_within_free_space_skips_walking_the_cache() {
    use std::os::unix::fs::PermissionsExt;

    if rustix::process::geteuid().is_root() {
        return;
    }
    let directory = tempfile::tempdir().unwrap();
    let mut cache = HybridCache::try_new(
        directory.path().join("cache"),
        NonZeroUsize::new(MIB).unwrap(),
        NonZeroUsize::new(MIN_CACHE_DISK_BYTES).unwrap(),
    )
    .unwrap();
    let unreadable = cache.root().join("slate");
    std::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o000)).unwrap();

    let fits = cache.disk_shortfall();
    cache.disk_bytes = usize::MAX;
    let walked = cache.disk_shortfall();
    std::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(fits.unwrap(), None);
    assert_eq!(
        walked.unwrap_err().kind(),
        std::io::ErrorKind::PermissionDenied
    );
}

/// A default budget fails startup where the cache's filesystem cannot
/// hold it, and the message names the variable that sets another.
#[cfg(unix)]
#[test]
fn default_disk_budget_must_fit_the_cache_filesystem() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("cache");
    let mut cache = HybridCache::try_new(
        &root,
        NonZeroUsize::new(MIB).unwrap(),
        NonZeroUsize::new(MIN_CACHE_DISK_BYTES).unwrap(),
    )
    .unwrap();
    assert_eq!(
        cache.clone().fit_default_budget().unwrap(),
        cache,
        "the minimum budget fits the test filesystem"
    );

    cache.disk_bytes = usize::MAX;
    let error = cache.clone().fit_default_budget().unwrap_err();
    assert!(
        matches!(
            &error,
            ServerConfigError::DefaultCacheDiskTooLarge { path, budget: usize::MAX, shortfall }
                if *path == root && *shortfall > 0
        ),
        "{error:?}"
    );
    let message = error.to_string();
    assert!(
        message.starts_with(&format!(
            "HELIX_DISK_CACHE_BYTES is unset and its {}-byte default exceeds the space free for the disk cache at `{}` by ",
            usize::MAX,
            root.display()
        )) && message.ends_with(
            " bytes; set HELIX_DISK_CACHE_BYTES to a budget that fits, or mount a larger volume there"
        ),
        "{message}"
    );

    std::fs::remove_dir_all(&root).unwrap();
    let error = cache.fit_default_budget().unwrap_err();
    assert!(
        matches!(
            &error,
            ServerConfigError::DefaultCacheDiskUnmeasured { path, source }
                if *path == root && source.kind() == std::io::ErrorKind::NotFound
        ),
        "{error:?}"
    );
    assert_eq!(
        error.to_string(),
        format!(
            "HELIX_DISK_CACHE_BYTES is unset and the space free for its default at `{}` could not be measured; set HELIX_DISK_CACHE_BYTES",
            root.display()
        )
    );
}

/// An unset `HELIX_DISK_CACHE_BYTES` takes the default where it fits and
/// fails startup where it does not, while a set budget is kept whatever
/// the free space. Which outcome the default gets depends on the test
/// filesystem, so both are asserted without branching on it.
#[cfg(unix)]
#[test]
fn unset_disk_budget_defaults_only_where_it_fits() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("cache");
    let default =
        HybridCache::try_new(&root, DEFAULT_CACHE_MEMORY_BYTES, DEFAULT_CACHE_DISK_BYTES).unwrap();
    let fits = default.disk_shortfall().unwrap().is_none();
    let values = BTreeMap::from([
        ("S3_BUCKET", OsString::from("bucket")),
        ("HELIX_DISK_CACHE_DIR", root.clone().into_os_string()),
    ]);
    let unset = ServerConfig::from_lookup(|name| values.get(name).cloned());
    assert_eq!(
        unset.as_ref().ok().and_then(ServerConfig::hybrid_cache),
        fits.then_some(&default)
    );
    let too_large = ServerConfigError::DefaultCacheDiskTooLarge {
        path: root.clone(),
        budget: DEFAULT_CACHE_DISK_BYTES.get(),
        shortfall: 1,
    };
    assert_eq!(
        unset.as_ref().err().map(std::mem::discriminant),
        (!fits).then_some(std::mem::discriminant(&too_large))
    );

    // The 1 TiB maximum exceeds most test filesystems, yet only warns.
    let set = BTreeMap::from([
        ("S3_BUCKET", OsString::from("bucket")),
        ("HELIX_DISK_CACHE_DIR", root.clone().into_os_string()),
        (
            "HELIX_DISK_CACHE_BYTES",
            MAX_CACHE_DISK_BYTES.to_string().into(),
        ),
    ]);
    assert!(ServerConfig::from_lookup(|name| set.get(name).cloned()).is_ok());
}

/// `HELIX_DISK_CACHE_WARM` switches both startup warms, in any case and
/// with surrounding whitespace, and unset means on. Only object storage
/// warms vector rows into the object-store tier.
#[test]
fn disk_cache_warm_switches_both_startup_warms() {
    use db::config::{SlateWarmConfig, VectorPartWarm};

    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("cache").into_os_string();
    let warms = |storage: (&'static str, &str), warm: Option<&str>| {
        let mut values = BTreeMap::from([
            (storage.0, OsString::from(storage.1)),
            // Read only when Azure is the storage.
            ("AZURE_STORAGE_ACCOUNT_NAME", OsString::from("account")),
            ("HELIX_DISK_CACHE_DIR", root.clone()),
            (
                "HELIX_DISK_CACHE_BYTES",
                MIN_CACHE_DISK_BYTES.to_string().into(),
            ),
        ]);
        values.extend(warm.map(|value| ("HELIX_DISK_CACHE_WARM", OsString::from(value))));
        let config = ServerConfig::from_lookup(|name| values.get(name).cloned())
            .unwrap()
            .db_config();
        let cache = config.cache();
        (
            cache
                .slate_warm()
                .cloned()
                .expect("a disk cache has a SlateDB warm policy"),
            cache
                .object_store_cache()
                .expect("a disk cache has an object-store tier")
                .vector_part_warm(),
        )
    };
    let s3 = ("S3_BUCKET", "bucket");
    let gcs = ("GCS_BUCKET", "bucket");
    let azure = ("AZURE_CONTAINER_NAME", "container");
    let disk = ("HELIX_DATA_DIR", "/var/lib/helix");
    let on = SlateWarmConfig::default;
    for (storage, warm, expected) in [
        (s3, None, (on(), VectorPartWarm::Background)),
        (s3, Some("on"), (on(), VectorPartWarm::Background)),
        (s3, Some(" ON\n"), (on(), VectorPartWarm::Background)),
        (s3, Some("off"), (SlateWarmConfig::Off, VectorPartWarm::Off)),
        (s3, Some("Off"), (SlateWarmConfig::Off, VectorPartWarm::Off)),
        (gcs, None, (on(), VectorPartWarm::Background)),
        (
            gcs,
            Some("off"),
            (SlateWarmConfig::Off, VectorPartWarm::Off),
        ),
        (azure, None, (on(), VectorPartWarm::Background)),
        (
            azure,
            Some("off"),
            (SlateWarmConfig::Off, VectorPartWarm::Off),
        ),
        (disk, None, (on(), VectorPartWarm::Off)),
        (disk, Some("on"), (on(), VectorPartWarm::Off)),
        (
            disk,
            Some("off"),
            (SlateWarmConfig::Off, VectorPartWarm::Off),
        ),
    ] {
        assert_eq!(
            warms(storage, warm),
            expected,
            "{storage:?} with HELIX_DISK_CACHE_WARM={warm:?}"
        );
    }
}

/// Any other value fails startup naming the variable, before the cache
/// directory is created.
#[test]
fn invalid_disk_cache_warm_names_the_variable() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("cache");
    for value in ["", "true", "1", "background", "blocking", "o n"] {
        let values = BTreeMap::from([
            ("S3_BUCKET", OsString::from("bucket")),
            ("HELIX_DISK_CACHE_DIR", root.clone().into_os_string()),
            ("HELIX_DISK_CACHE_WARM", OsString::from(value)),
        ]);
        let error = ServerConfig::from_lookup(|name| values.get(name).cloned()).unwrap_err();
        assert!(
            matches!(&error, ServerConfigError::CacheWarm { value: raw } if raw == value),
            "{value:?} produced {error:?}"
        );
        assert_eq!(
            error.to_string(),
            format!("invalid HELIX_DISK_CACHE_WARM `{value}`: expected on or off")
        );
    }
    assert!(
        !root.exists(),
        "the warm switch is read before the cache directory"
    );
}

/// `HELIX_SST_COMPRESSION` sets the writer's SST codec on every storage
/// and cache combination, in any case and with surrounding whitespace;
/// unset means none.
#[test]
fn sst_compression_sets_the_writer_codec_for_every_storage() {
    use db::config::SstCompression;
    use slatedb::config::CompressionCodec;

    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("cache").into_os_string();
    let cache = [
        ("HELIX_DISK_CACHE_DIR", root),
        (
            "HELIX_DISK_CACHE_BYTES",
            MIN_CACHE_DISK_BYTES.to_string().into(),
        ),
    ];
    let data = ("HELIX_DATA_DIR", OsString::from("/var/lib/helix"));
    let storages = [
        ("memory", vec![]),
        ("disk", vec![data.clone()]),
        ("disk with cache", [vec![data], cache.to_vec()].concat()),
        (
            "s3",
            [
                vec![("S3_BUCKET", OsString::from("bucket"))],
                cache.to_vec(),
            ]
            .concat(),
        ),
        (
            "gcs",
            [
                vec![("GCS_BUCKET", OsString::from("bucket"))],
                cache.to_vec(),
            ]
            .concat(),
        ),
        (
            "azure",
            [
                vec![
                    ("AZURE_CONTAINER_NAME", OsString::from("container")),
                    ("AZURE_STORAGE_ACCOUNT_NAME", OsString::from("account")),
                ],
                cache.to_vec(),
            ]
            .concat(),
        ),
    ];
    for (storage, values) in storages {
        for (raw, compression, codec) in [
            (None, SstCompression::None, None),
            (
                Some("zstd"),
                SstCompression::Zstd,
                Some(CompressionCodec::Zstd),
            ),
            (
                Some(" ZSTD\n"),
                SstCompression::Zstd,
                Some(CompressionCodec::Zstd),
            ),
            (Some("none"), SstCompression::None, None),
            (Some("None"), SstCompression::None, None),
        ] {
            let mut values = BTreeMap::from_iter(values.clone());
            values.extend(raw.map(|raw| ("HELIX_SST_COMPRESSION", OsString::from(raw))));
            let config = ServerConfig::from_lookup(|name| values.get(name).cloned()).unwrap();
            assert_eq!(config.sst_compression, compression, "{storage} {raw:?}");
            assert_eq!(
                config
                    .db_config()
                    .slate()
                    .to_writer_settings(None)
                    .compression_codec,
                codec,
                "{storage} {raw:?}"
            );
        }
    }
}

/// Any other value fails startup naming the variable, before the cache
/// directory is created.
#[test]
fn invalid_sst_compression_names_the_variable() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("cache");
    for value in ["", "off", "false", "lz4", "snappy", "zst d"] {
        let values = BTreeMap::from([
            ("S3_BUCKET", OsString::from("bucket")),
            ("HELIX_DISK_CACHE_DIR", root.clone().into_os_string()),
            ("HELIX_SST_COMPRESSION", OsString::from(value)),
        ]);
        let error = ServerConfig::from_lookup(|name| values.get(name).cloned()).unwrap_err();
        assert!(
            matches!(&error, ServerConfigError::SstCompression { value: raw } if raw == value),
            "{value:?} produced {error:?}"
        );
        assert_eq!(
            error.to_string(),
            format!("invalid HELIX_SST_COMPRESSION `{value}`: expected zstd or none")
        );
    }
    assert!(
        !root.exists(),
        "the codec is read before the cache directory"
    );
}

#[test]
fn disk_storage_rejects_cache_settings_without_a_cache_directory() {
    for (variable, value) in [
        ("HELIX_DISK_CACHE_MEMORY_BYTES", (128 * MIB).to_string()),
        ("HELIX_DISK_CACHE_BYTES", (128 * MIB).to_string()),
        ("HELIX_DISK_CACHE_WARM", "off".to_string()),
    ] {
        let values = BTreeMap::from([
            ("HELIX_DATA_DIR", OsString::from("/var/lib/helix")),
            (variable, value.into()),
        ]);
        let error = ServerConfig::from_lookup(|name| values.get(name).cloned()).unwrap_err();
        assert!(matches!(
            error,
            ServerConfigError::CacheSettingWithoutDirectory { variable: found }
                if found == variable
        ));
        assert_eq!(
            error.to_string(),
            format!("{variable} requires HELIX_DISK_CACHE_DIR with HELIX_DATA_DIR storage")
        );
    }
}

/// Object storage reads the budgets without `HELIX_DISK_CACHE_DIR`, and
/// validates them before the default directory is touched.
#[test]
fn object_storage_reads_cache_sizes_without_a_cache_directory() {
    for (bucket, variable, value) in [
        ("S3_BUCKET", "HELIX_DISK_CACHE_MEMORY_BYTES", "0"),
        ("S3_BUCKET", "HELIX_DISK_CACHE_BYTES", "not-a-number"),
        ("GCS_BUCKET", "HELIX_DISK_CACHE_MEMORY_BYTES", "0"),
        ("GCS_BUCKET", "HELIX_DISK_CACHE_BYTES", "not-a-number"),
        ("AZURE_CONTAINER_NAME", "HELIX_DISK_CACHE_MEMORY_BYTES", "0"),
        (
            "AZURE_CONTAINER_NAME",
            "HELIX_DISK_CACHE_BYTES",
            "not-a-number",
        ),
    ] {
        let values = BTreeMap::from([
            (bucket, "bucket"),
            ("AZURE_STORAGE_ACCOUNT_NAME", "account"),
            (variable, value),
        ]);
        let error =
            ServerConfig::from_lookup(|name| values.get(name).map(OsString::from)).unwrap_err();
        assert!(
            matches!(
                &error,
                ServerConfigError::CacheBytes { variable: found, value: raw, .. }
                    if *found == variable && raw == value
            ),
            "{bucket} with {variable}={value} produced {error:?}"
        );
    }

    let values = BTreeMap::from([
        ("S3_BUCKET", "bucket".to_string()),
        (
            "HELIX_DISK_CACHE_BYTES",
            (MIN_CACHE_DISK_BYTES - 1).to_string(),
        ),
    ]);
    let error = ServerConfig::from_lookup(|name| values.get(name).map(OsString::from)).unwrap_err();
    assert!(matches!(
        error,
        ServerConfigError::CacheDiskOutOfRange { bytes, .. } if bytes == MIN_CACHE_DISK_BYTES - 1
    ));
}

/// Without `HELIX_DISK_CACHE_DIR`, object storage caches in the image's
/// directory, which outside the image a non-root user cannot create, so
/// startup fails naming the variable to set. The test never creates the
/// directory: it skips root, and a machine that already has one.
#[cfg(unix)]
#[test]
fn object_storage_defaults_the_cache_directory_and_names_the_variable_when_unwritable() {
    if rustix::process::geteuid().is_root() || Path::new(DEFAULT_OBJECT_STORAGE_CACHE_DIR).exists()
    {
        return;
    }
    for bucket in ["S3_BUCKET", "GCS_BUCKET", "AZURE_CONTAINER_NAME"] {
        let values = BTreeMap::from([
            (bucket, "bucket".to_string()),
            ("AZURE_STORAGE_ACCOUNT_NAME", "account".to_string()),
            ("HELIX_DISK_CACHE_BYTES", MIN_CACHE_DISK_BYTES.to_string()),
        ]);
        let error =
            ServerConfig::from_lookup(|name| values.get(name).map(OsString::from)).unwrap_err();
        assert!(
            matches!(
                &error,
                ServerConfigError::CacheDirectory { path, .. }
                    if path == Path::new(DEFAULT_OBJECT_STORAGE_CACHE_DIR)
            ),
            "{bucket}: {error:?}"
        );
        assert_eq!(
            error.to_string(),
            "HELIX_DISK_CACHE_DIR: `/var/cache/helix` is not a writable directory; mount a writable volume there or set HELIX_DISK_CACHE_DIR to a writable directory"
        );
    }
}

#[test]
fn memory_storage_rejects_cache_settings_without_touching_the_filesystem() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("cache");
    for (variable, value) in [
        ("HELIX_DISK_CACHE_DIR", root.clone().into_os_string()),
        (
            "HELIX_DISK_CACHE_MEMORY_BYTES",
            (128 * MIB).to_string().into(),
        ),
        ("HELIX_DISK_CACHE_BYTES", "not-a-number".into()),
        ("HELIX_DISK_CACHE_WARM", "off".into()),
    ] {
        let values = BTreeMap::from([(variable, value)]);
        let error = ServerConfig::from_lookup(|name| values.get(name).cloned()).unwrap_err();
        assert!(matches!(
            error,
            ServerConfigError::CacheWithMemoryStorage { variable: found } if found == variable
        ));
        assert!(error.to_string().starts_with(variable));
    }
    assert!(
        !root.exists(),
        "memory storage never creates a cache directory"
    );
}

#[cfg(unix)]
#[test]
fn non_utf8_values_are_rejected_by_name_or_kept_as_paths() {
    use std::os::unix::ffi::OsStringExt;

    let latin1 = || OsString::from_vec(b"caf\xe9".to_vec());
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("cache");
    for (storage, variable) in [
        ("HELIX_DATA_DIR", "HELIX_DISK_CACHE_BYTES"),
        ("HELIX_DATA_DIR", "HELIX_DISK_CACHE_MEMORY_BYTES"),
        ("S3_BUCKET", "S3_BUCKET"),
        ("S3_BUCKET", "S3_REGION"),
        ("S3_BUCKET", "AWS_ALLOW_HTTP"),
        ("S3_BUCKET", "HELIX_DISK_CACHE_WARM"),
        ("GCS_BUCKET", "GCS_BUCKET"),
        ("GCS_BUCKET", "HELIX_DISK_CACHE_WARM"),
        ("AZURE_CONTAINER_NAME", "AZURE_CONTAINER_NAME"),
        ("AZURE_CONTAINER_NAME", "AZURE_STORAGE_ACCOUNT_NAME"),
        ("AZURE_CONTAINER_NAME", "HELIX_DISK_CACHE_WARM"),
        ("HELIX_DATA_DIR", "HELIX_DISK_CACHE_WARM"),
        ("DB_PATH", "HELIX_HTTP_ADDR"),
    ] {
        let values = BTreeMap::from([
            (storage, OsString::from("value")),
            ("AZURE_STORAGE_ACCOUNT_NAME", OsString::from("account")),
            ("HELIX_DISK_CACHE_DIR", root.clone().into_os_string()),
            (variable, latin1()),
        ]);
        let error = ServerConfig::from_lookup(|name| values.get(name).cloned()).unwrap_err();
        assert!(
            matches!(error, ServerConfigError::NotUnicode { variable: found } if found == variable),
            "{variable} produced {error:?}"
        );
        assert_eq!(error.to_string(), format!("{variable} is not valid UTF-8"));
        // Every other variable is read before the cache directory.
        assert!(!root.exists(), "{variable} created the cache directory");
    }

    let memory = BTreeMap::from([("HELIX_DISK_CACHE_DIR", latin1())]);
    assert!(matches!(
        ServerConfig::from_lookup(|name| memory.get(name).cloned()).unwrap_err(),
        ServerConfigError::CacheWithMemoryStorage {
            variable: "HELIX_DISK_CACHE_DIR"
        }
    ));
}

/// Linux filesystems accept any path bytes; macOS APFS requires UTF-8.
#[cfg(target_os = "linux")]
#[test]
fn non_utf8_cache_directory_is_used_verbatim() {
    use std::os::unix::ffi::OsStringExt;

    let directory = tempfile::tempdir().unwrap();
    let mut root = directory.path().as_os_str().to_owned().into_vec();
    root.extend_from_slice(b"/caf\xe9");
    let root = PathBuf::from(OsString::from_vec(root));
    let values = BTreeMap::from([
        ("S3_BUCKET", OsString::from("bucket")),
        ("HELIX_DISK_CACHE_DIR", root.clone().into_os_string()),
        (
            "HELIX_DISK_CACHE_BYTES",
            MIN_CACHE_DISK_BYTES.to_string().into(),
        ),
    ]);
    let config = ServerConfig::from_lookup(|name| values.get(name).cloned()).unwrap();
    assert!(matches!(
        &config.storage,
        StorageConfig::ObjectStorage { cache, .. } if cache.root() == root
    ));
    assert!(root.join("slate").is_dir());
}
