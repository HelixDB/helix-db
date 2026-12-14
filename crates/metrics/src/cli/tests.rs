use std::fs;
use std::sync::atomic::AtomicBool;

use tokio::io::AsyncReadExt as _;
use tokio::net::TcpListener;

use super::*;

fn queued(event: Event) -> QueuedEvent {
    QueuedEvent {
        event_id: Uuid::now_v7().to_string(),
        occurred_at: telemetry::timestamp_now(),
        event,
    }
}

fn operation() -> OperationEvent {
    OperationEvent {
        cluster_id: "cluster-1".to_owned(),
        queries_string: "QUERY FindUser() =>\n    user <- N<User>\n    RETURN user".to_owned(),
        query_count: 1,
        duration_seconds: 2,
        outcome: EventOutcome::Succeeded,
    }
}

async fn hanging_endpoint() -> (String, oneshot::Receiver<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("address");
    let (observed_tx, observed_rx) = oneshot::channel();
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept");
        let mut request = vec![0_u8; 64 * 1024];
        let _ = stream.read(&mut request).await;
        let _ = observed_tx.send(());
        std::future::pending::<()>().await;
    });
    (format!("http://{address}/v1/events"), observed_rx)
}

fn pending_envelopes(root: &std::path::Path) -> Vec<telemetry::Envelope> {
    fs::read_dir(root.join("metrics").join("spool"))
        .expect("read spool")
        .filter_map(Result::ok)
        .map(|entry| fs::read(entry.path()).expect("read envelope"))
        .map(|bytes| telemetry::Envelope::from_slice(&bytes).expect("valid envelope"))
        .collect()
}

#[test]
fn exact_cli_envelope_never_contains_email() {
    let config = MetricsConfig {
        level: MetricsLevel::Full,
        user_id: Some("user-1".to_owned()),
        email: Some("user@example.com".to_owned()),
        ..MetricsConfig::default()
    };
    let event = QueuedEvent {
        event_id: "018f6f1e-0000-7000-8000-000000000001".to_owned(),
        occurred_at: "2026-07-28T12:00:00Z".to_owned(),
        event: Event::CliInstall,
    }
    .into_telemetry()
    .expect("CLI event");
    let client = telemetry_client(&config, "3.3.0").expect("client");
    assert_eq!(client.version, "3.3.0");
    assert_eq!(
        Some(client.installation_id.as_str()),
        config.installation_id.as_deref()
    );
    assert_eq!(client.user_id.as_deref(), Some("user-1"));
    assert!(client.session_id.is_some() && client.environment.is_some());
    let envelope = telemetry::Envelope::with_sent_at(
        telemetry::Source::Cli,
        "2026-07-28T12:00:01Z",
        client.clone(),
        vec![event],
    )
    .expect("envelope");
    let encoded = String::from_utf8(envelope.to_vec().expect("encode")).expect("UTF-8");
    assert_eq!(
        encoded,
        format!(
            r#"{{"schema_version":1,"source":"helix-cli","sent_at":"2026-07-28T12:00:01Z","client":{},"events":[{{"event_id":"018f6f1e-0000-7000-8000-000000000001","name":"cli.install","occurred_at":"2026-07-28T12:00:00Z","properties":{{}}}}]}}"#,
            serde_json::to_string(&client).expect("client JSON"),
        )
    );
    assert!(!encoded.contains("email"));
    assert!(!encoded.contains("user@example.com"));
}

#[tokio::test]
async fn sender_is_non_blocking_when_disabled_or_disconnected() {
    let sender = MetricsSender::disabled();
    assert!(!sender.send_event(Event::CliInstall));
    sender.shutdown().await.expect("disabled shutdown");

    let (tx, rx) = flume::bounded(1);
    drop(rx);
    let install_event_queued = Arc::new(AtomicBool::new(false));
    let sender = MetricsSender {
        tx: Some(tx),
        handle: None,
        install_event_queued: Some(Arc::clone(&install_event_queued)),
    };
    assert!(!sender.send_event(Event::CliInstall));
    sender.send_cli_install_event_if_first_time();
    assert!(!install_event_queued.load(Ordering::Acquire));
}

#[test]
fn sender_preserves_event_kinds_and_rejects_queue_pressure() {
    let (tx, rx) = flume::bounded(6);
    let sender = MetricsSender {
        tx: Some(tx),
        handle: None,
        install_event_queued: Some(Arc::new(AtomicBool::new(false))),
    };
    sender.send_compile_event(
        "cluster-1".to_owned(),
        "compile".to_owned(),
        1,
        1,
        true,
        None,
    );
    sender.send_deploy_local_event(
        "cluster-1".to_owned(),
        "deploy local".to_owned(),
        1,
        2,
        false,
        Some("failed".to_owned()),
    );
    sender.send_deploy_cloud_event(
        "cluster-1".to_owned(),
        "deploy cloud".to_owned(),
        1,
        3,
        true,
        None,
    );
    sender.send_redeploy_local_event(
        "cluster-1".to_owned(),
        "redeploy".to_owned(),
        1,
        4,
        true,
        None,
    );
    sender.send_test_event("cluster-1".to_owned(), "test".to_owned(), 1, 5, true, None);
    sender.send_chef_event(ChefEvent {
        run_id: "run-1".to_owned(),
        phase: ChefPhase::Completed,
        duration_seconds: Some(6),
        setup_mode: Some(ChefSetupMode::Automatic),
        has_custom_intent: true,
        agent: Some("codex".to_owned()),
        overview_size_bytes: Some(7),
        project_snapshot_size_bytes: Some(8),
        outcome: EventOutcome::Succeeded,
    });
    assert!(!sender.send_event(Event::CliInstall));

    let events = rx
        .try_iter()
        .map(|message| {
            let MetricsMessage::Event(event) = message else {
                panic!("event message");
            };
            event.event
        })
        .collect::<Vec<_>>();
    assert!(matches!(events[0], Event::Compile(_)));
    assert!(matches!(events[1], Event::DeployLocal(_)));
    assert!(matches!(events[2], Event::DeployCloud(_)));
    assert!(matches!(events[3], Event::RedeployLocal(_)));
    assert!(matches!(events[4], Event::Test(_)));
    assert!(matches!(events[5], Event::Chef(_)));
}

#[test]
fn failed_persistence_keeps_events_and_install_marker_retryable() {
    let parent = tempfile::tempdir().expect("parent");
    let root = parent.path().join("not-a-directory");
    fs::write(&root, b"file").expect("blocking file");
    let mut config = MetricsConfig::default();
    let client = telemetry_client(&config, "9.9.9").expect("client");
    let (delivery_tx, delivery_rx) = flume::bounded(1);
    let mut events = vec![queued(Event::CliInstall)];

    assert!(flush_events(&root, &client, &mut config, &delivery_tx, &mut events).is_err());
    assert_eq!(events.len(), 1);
    assert!(!config.install_event_sent);

    fs::remove_file(&root).expect("remove blocking file");
    flush_events(&root, &client, &mut config, &delivery_tx, &mut events)
        .expect("retry persistence");
    assert!(events.is_empty());
    assert!(config.install_event_sent);
    assert!(delivery_rx.try_recv().is_ok());
    assert!(
        config::load_metrics_config_from(&root)
            .expect("saved config")
            .install_event_sent
    );
}

#[test]
fn install_marker_preserves_preferences_changed_after_worker_start() {
    let root = tempfile::tempdir().expect("root");
    let mut worker_config = MetricsConfig::default();
    config::save_metrics_config_to(root.path(), &worker_config).expect("startup config");
    let updated = MetricsConfig {
        level: MetricsLevel::Full,
        email: Some("user@example.com".to_owned()),
        ..worker_config.clone()
    };
    config::save_metrics_config_to(root.path(), &updated).expect("updated preferences");
    let client = telemetry_client(&worker_config, "9.9.9").expect("client");
    let (delivery_tx, _delivery_rx) = flume::bounded(1);
    let mut events = vec![queued(Event::CliInstall)];

    flush_events(
        root.path(),
        &client,
        &mut worker_config,
        &delivery_tx,
        &mut events,
    )
    .expect("flush install event");

    let saved = config::load_metrics_config_from(root.path()).expect("saved config");
    assert_eq!(saved.level, MetricsLevel::Full);
    assert_eq!(saved.email.as_deref(), Some("user@example.com"));
    assert!(saved.install_event_sent);
    assert_eq!(worker_config, saved);
}

#[test]
fn invalid_events_are_discarded_without_blocking_valid_events() {
    let root = tempfile::tempdir().expect("root");
    let mut config = MetricsConfig::default();
    let client = telemetry_client(&config, "9.9.9").expect("client");
    let (delivery_tx, _delivery_rx) = flume::bounded(1);
    let mut events = vec![
        queued(Event::Compile(OperationEvent {
            cluster_id: String::new(),
            ..operation()
        })),
        queued(Event::CliInstall),
    ];

    flush_events(root.path(), &client, &mut config, &delivery_tx, &mut events)
        .expect("flush valid event");
    let envelopes = pending_envelopes(root.path());
    assert_eq!(envelopes.len(), 1);
    assert_eq!(envelopes[0].events.len(), 1);
    assert_eq!(envelopes[0].events[0].name, "cli.install");
}

#[tokio::test]
async fn hanging_delivery_never_blocks_durable_shutdown() {
    let root = tempfile::tempdir().expect("root");
    let config = MetricsConfig::default();
    let client = telemetry_client(&config, "9.9.9").expect("client");
    spool::persist_events(
        root.path(),
        &client,
        vec![telemetry::Event::new("cli.test", serde_json::json!({})).expect("old event")],
    )
    .expect("old spool");
    let (endpoint, request_observed) = hanging_endpoint().await;
    let sender = MetricsSender::configured_with_delivery_timeout(
        root.path().to_path_buf(),
        endpoint,
        config,
        "9.9.9",
        Duration::from_millis(100),
    );
    request_observed.await.expect("startup delivery request");

    sender.send_cli_install_event_if_first_time();
    sender.send_cli_install_event_if_first_time();
    assert!(sender.send_event(Event::Compile(operation())));
    sender.shutdown().await.expect("durable shutdown");

    let envelopes = pending_envelopes(root.path());
    let names = envelopes
        .iter()
        .flat_map(|envelope| envelope.events.iter())
        .map(|event| event.name.as_str())
        .collect::<Vec<_>>();
    assert_eq!(
        names.iter().filter(|name| **name == "cli.install").count(),
        1
    );
    assert!(names.contains(&"cli.compile"));
    assert!(
        config::load_metrics_config_from(root.path())
            .expect("config")
            .install_event_sent
    );
}

#[tokio::test]
async fn shutdown_reports_a_stopped_worker() {
    let (tx, rx) = flume::bounded(1);
    drop(rx);
    let sender = MetricsSender {
        tx: Some(tx),
        handle: Some(tokio::spawn(async {})),
        install_event_queued: Some(Arc::new(AtomicBool::new(false))),
    };
    assert!(matches!(
        sender.shutdown().await,
        Err(CliMetricsError::WorkerStopped)
    ));
}

#[test]
fn event_validation_covers_outcomes_and_chef_enums() {
    assert_eq!(
        ChefPhase::try_from("started").expect("started"),
        ChefPhase::Started
    );
    assert_eq!(
        ChefPhase::try_from("auth_failed").expect("auth failed"),
        ChefPhase::AuthFailed
    );
    assert_eq!(
        ChefPhase::try_from("upload_failed").expect("upload failed"),
        ChefPhase::UploadFailed
    );
    assert!(ChefPhase::try_from("unknown").is_err());
    assert!(validate_outcome(&EventOutcome::Succeeded).is_ok());
    assert!(validate_outcome(&EventOutcome::Failed {
        stage: Some(" ".to_owned()),
        message: "failed".to_owned(),
    })
    .is_err());
    assert!(validate_outcome(&EventOutcome::Failed {
        stage: None,
        message: String::new(),
    })
    .is_err());
}
