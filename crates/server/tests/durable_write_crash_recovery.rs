//! End-to-end crash-recovery verification for low-latency local-disk durable
//! writes: sends acknowledged writes over HTTP to the standalone server binary,
//! abruptly terminates it with SIGKILL, reopens the same `HELIX_DATA_DIR`, and
//! verifies every acknowledged write survived.

use std::net::TcpListener;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use helix_ast::prelude::*;
use helix_ast::query::QueryRequest;

const INHERITED_ENV_TO_CLEAR: &[&str] = &[
    "HELIX_DATA_DIR",
    "S3_BUCKET",
    "GCS_BUCKET",
    "AZURE_CONTAINER_NAME",
    "AZURE_STORAGE_ACCOUNT_NAME",
    "S3_REGION",
    "AWS_REGION",
    "AWS_DEFAULT_REGION",
    "AWS_ENDPOINT",
    "AWS_ENDPOINT_URL_S3",
    "AWS_ALLOW_HTTP",
    "DB_PATH",
    "HELIX_DISK_CACHE_DIR",
    "HELIX_DISK_CACHE_BYTES",
    "HELIX_DISK_CACHE_MEMORY_BYTES",
    "HELIX_DISK_CACHE_WARM",
    "HELIX_WAL_FLUSH_INTERVAL_MS",
    "HELIX_WAL_FLUSH_MODE",
    "HELIX_SST_COMPRESSION",
    "HELIX_VECTOR_BULK_BUILD_MEMORY_BYTES",
];

struct ServerProcess {
    child: Child,
    http_url: String,
}

impl ServerProcess {
    fn spawn(data_dir: &Path, extra_env: &[(&str, &str)]) -> Self {
        let http_port = reserve_loopback_port();
        let grpc_port = reserve_loopback_port();
        let http_addr = format!("127.0.0.1:{http_port}");
        let grpc_addr = format!("127.0.0.1:{grpc_port}");
        let mut command = Command::new(env!("CARGO_BIN_EXE_server"));
        for key in INHERITED_ENV_TO_CLEAR {
            command.env_remove(key);
        }
        command
            .env("HELIX_HTTP_ADDR", &http_addr)
            .env("HELIX_GRPC_ADDR", &grpc_addr)
            .env("HELIX_DATA_DIR", data_dir)
            .env("HELIX_TELEMETRY_LEVEL", "off")
            .env("DO_NOT_TRACK", "1")
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        for (key, value) in extra_env {
            command.env(key, value);
        }
        let child = command.spawn().expect("standalone server binary spawns");
        Self {
            child,
            http_url: format!("http://{http_addr}"),
        }
    }

    async fn wait_ready(&mut self, client: &reqwest::Client) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(status) = self.child.try_wait().expect("poll child status") {
                panic!("server exited before becoming ready: {status}");
            }
            if let Ok(resp) = client.get(format!("{}/readyz", self.http_url)).send().await
                && resp.status().is_success()
            {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for server at {} to become ready",
                self.http_url
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    fn kill_abruptly(mut self) {
        self.child.kill().expect("SIGKILL child server");
        let _ = self.child.wait();
    }
}

impl Drop for ServerProcess {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn reserve_loopback_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral loopback port");
    listener.local_addr().expect("read local addr").port()
}

fn write_node_request(seq: i64, tag: &str) -> QueryRequest {
    QueryRequest::write(
        write_batch()
            .var_as(
                "node",
                g().add_n(
                    "CrashSafeNode",
                    vec![
                        ("seq", PropertyInput::from(seq)),
                        ("tag", PropertyInput::from(tag)),
                    ],
                ),
            )
            .returning(["node"]),
    )
}

fn read_nodes_count_request(tag: &str) -> QueryRequest {
    QueryRequest::read(
        read_batch()
            .var_as(
                "count",
                g().n_with_label("CrashSafeNode").has("tag", tag).count(),
            )
            .returning(["count"]),
    )
}

async fn post_query(
    client: &reqwest::Client,
    base_url: &str,
    request: &QueryRequest,
) -> (serde_json::Value, String) {
    let body = serde_json::to_vec(request).expect("request serializes");
    let response = client
        .post(format!("{base_url}/v2/query"))
        .header("content-type", "application/json")
        .body(body)
        .send()
        .await
        .expect("HTTP request succeeds");
    let status = response.status();
    let timing = response
        .headers()
        .get("server-timing")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_string();
    let bytes = response.bytes().await.expect("response body reads");
    assert!(
        status.is_success(),
        "query failed with {status}: {}",
        String::from_utf8_lossy(&bytes)
    );
    let json = serde_json::from_slice(&bytes).expect("response is valid JSON");
    (json, timing)
}

async fn verify_survives_sigkill(profile_tag: &str, env: &[(&str, &str)]) {
    let data_dir = tempfile::tempdir().expect("temp data dir");
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("HTTP client builds");

    let mut first = ServerProcess::spawn(data_dir.path(), env);
    first.wait_ready(&client).await;

    post_query(
        &client,
        &first.http_url,
        &write_node_request(-1, profile_tag),
    )
    .await;

    let write_count = 10_i64;
    for seq in 0..write_count {
        let (_, timing) = post_query(
            &client,
            &first.http_url,
            &write_node_request(seq, profile_tag),
        )
        .await;
        assert!(
            timing.contains("durable;dur="),
            "expected durable Server-Timing metric for {profile_tag}, got `{timing}`"
        );
    }

    first.kill_abruptly();

    let mut reopened = ServerProcess::spawn(data_dir.path(), env);
    reopened.wait_ready(&client).await;

    let (body, _) = post_query(
        &client,
        &reopened.http_url,
        &read_nodes_count_request(profile_tag),
    )
    .await;
    let recovered = body["results"]["count"]
        .as_i64()
        .or_else(|| body["count"].as_i64())
        .unwrap_or_else(|| panic!("expected integer count in {body}"));
    assert_eq!(
        recovered,
        write_count + 1,
        "all {} acknowledged writes must survive SIGKILL for {profile_tag}",
        write_count + 1
    );

    reopened.kill_abruptly();
}

#[tokio::test]
async fn acknowledged_writes_survive_sigkill_under_coalesced_foreground_flush() {
    verify_survives_sigkill("coalesced", &[("HELIX_WAL_FLUSH_MODE", "coalesced")]).await;
}

#[tokio::test]
async fn acknowledged_writes_survive_sigkill_under_low_interval_profile() {
    verify_survives_sigkill("interval-20ms", &[("HELIX_WAL_FLUSH_INTERVAL_MS", "20")]).await;
}
