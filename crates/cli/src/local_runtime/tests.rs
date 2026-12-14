use super::*;

fn runtime_for(project_name: &str) -> LocalRuntime {
    LocalRuntime {
        runtime: ContainerRuntime::Docker,
        project_name: project_name.to_string(),
    }
}

#[test]
fn container_name_keeps_legacy_names_byte_identical() {
    assert_eq!(runtime_for("demo").container_name("dev"), "helix-demo-dev");
    assert_eq!(
        compose_resource_name("demo-my-dev", "5:demo/my dev", false),
        "helix-demo-my-dev"
    );
}

#[test]
fn suffixed_names_carry_a_sha256_of_the_length_delimited_identity() {
    assert_eq!(
        runtime_for("My Project").container_name("dev"),
        "helix-My-Project-dev-028ad0a3ea24fa42ed85d7f07ce24d71"
    );
    assert_eq!(
        runtime_for("a b").container_name("dev"),
        "helix-a-b-dev-14527b3cbdf37376ceb9eda41d2afac4"
    );
    assert_eq!(
        runtime_for("hélix (wörld)!").container_name("dev"),
        "helix-h-lix--w-rld---dev-9d350e8e981617b49c69ea2afed0cfcb"
    );
}

#[test]
fn hash_suffixed_legacy_names_are_displaced_only_when_not_adopted() {
    let identity = "4:demo/dev-14527b3cbdf37376ceb9eda41d2afac4";
    assert_eq!(
        compose_resource_name("demo-dev-14527b3cbdf37376ceb9eda41d2afac4", identity, false),
        "helix-demo-dev-14527b3cbdf37376ceb9eda41d2afac4-9333c32b4742394d43c85929472329bf"
    );
    assert_eq!(
        compose_resource_name("demo-dev-14527b3cbdf37376ceb9eda41d2afac4", identity, true),
        "helix-demo-dev-14527b3cbdf37376ceb9eda41d2afac4"
    );
}

#[test]
fn crafted_valid_names_do_not_collide_with_suffixed_names() {
    let suffixed = compose_resource_name("a b-dev", "3:a b/dev", false);
    let crafted = suffixed.strip_prefix("helix-a-b-").unwrap();
    assert_ne!(
        suffixed,
        compose_resource_name(crafted, &format!("3:a-b/{crafted}"), false)
    );
}

#[test]
fn container_name_stays_valid_when_every_character_is_rejected() {
    assert!(runtime_for("!!!")
        .container_name("dev")
        .starts_with("helix-----dev-"));
}

#[test]
fn disk_resources_inherit_the_sanitized_base_name() {
    let base = runtime_for("My Project").container_name("dev");
    let resources = runtime_for("My Project").disk_resources("dev");
    assert_eq!(resources.seaweedfs_container, format!("{base}-seaweedfs"));
    assert_eq!(resources.network, format!("{base}-net"));
    assert_eq!(resources.volume, format!("{base}-seaweedfs-data"));
    assert_eq!(resources.legacy_minio_container, format!("{base}-minio"));
    assert_eq!(resources.legacy_minio_volume, format!("{base}-minio-data"));
}

/// The launcher table and the advisory must never disagree about which
/// runtime is in play. Before this was wired to `runtime_start_command`, a
/// Podman user was told to run `open -a Docker` and `systemctl start docker`,
/// neither of which starts Podman.
#[test]
fn unavailable_hint_names_the_detected_runtime_not_another_one() {
    let podman_macos = runtime_unavailable_hint_for("macos", ContainerRuntime::Podman, None);
    assert!(podman_macos.contains("podman machine start"));
    assert!(!podman_macos.to_lowercase().contains("docker"));
    assert!(!podman_macos.to_lowercase().contains("colima"));

    let docker_linux = runtime_unavailable_hint_for("linux", ContainerRuntime::Docker, None);
    assert!(docker_linux.contains("systemctl start docker"));
    assert!(!docker_linux.to_lowercase().contains("podman"));

    let docker_macos_colima = runtime_unavailable_hint_for(
        "macos",
        ContainerRuntime::Docker,
        Some(DockerBackend::Colima),
    );
    assert!(docker_macos_colima.contains("colima start"));
}

/// Colima, Docker Desktop and OrbStack can all be installed at once, so the
/// advisory has to follow the endpoint that actually failed. Picking by
/// executable presence names a backend the caller was never on.
#[test]
fn unavailable_hint_follows_the_active_backend_not_what_is_installed() {
    let launchers = ["colima start", "open -a Docker", "open -a OrbStack"];
    for (backend, launcher) in [
        (DockerBackend::Colima, "colima start"),
        (DockerBackend::DockerDesktop, "open -a Docker"),
        (DockerBackend::OrbStack, "open -a OrbStack"),
    ] {
        let hint = runtime_unavailable_hint_for("macos", ContainerRuntime::Docker, Some(backend));
        assert!(hint.contains(launcher), "{backend:?} gave {hint}");
        for other in launchers {
            assert!(
                other == launcher || !hint.contains(other),
                "{backend:?} also named {other}"
            );
        }
    }
}

/// An unknown or custom context proves nothing. The advisory then names no
/// launcher at all rather than guessing one of the three, so neither
/// auto-start nor `helix init` can switch the caller's backend.
#[test]
fn unavailable_hint_stays_neutral_when_the_backend_is_unproven() {
    let hint = runtime_unavailable_hint_for("macos", ContainerRuntime::Docker, None);
    assert!(hint.contains("docker info"));
    assert!(!hint.contains("Start it"));
    for named in ["colima", "Docker Desktop", "OrbStack", "open -a"] {
        assert!(!hint.contains(named), "unproven hint named {named}: {hint}");
    }
}

/// The message this replaced told Linux users to run `sudo systemctl start
/// docker`. Routing it through the launcher table must not quietly drop the
/// `sudo`, or the suggested command fails on a stock install.
#[test]
fn linux_docker_hint_keeps_the_sudo_the_old_message_had() {
    let hint = runtime_unavailable_hint_for("linux", ContainerRuntime::Docker, None);
    assert!(hint.contains("systemctl start docker"));
    assert!(hint.contains("sudo"), "linux hint lost sudo: {hint}");
}

/// Context names are user-editable, and `default` and `/var/run/docker.sock`
/// are shared by every backend, so only a backend-specific socket counts as
/// proof. Anything else classifies as unknown and fails closed.
#[test]
fn docker_endpoints_classify_only_when_the_socket_proves_it() {
    assert_eq!(
        classify_docker_endpoint("unix:///Users/me/.colima/default/docker.sock"),
        Some(DockerBackend::Colima)
    );
    assert_eq!(
        classify_docker_endpoint("unix:///Users/me/.orbstack/run/docker.sock"),
        Some(DockerBackend::OrbStack)
    );
    assert_eq!(
        classify_docker_endpoint("unix:///Users/me/.docker/run/docker.sock"),
        Some(DockerBackend::DockerDesktop)
    );

    for ambiguous in ["unix:///var/run/docker.sock", "tcp://192.168.1.10:2375", ""] {
        assert_eq!(
            classify_docker_endpoint(ambiguous),
            None,
            "{ambiguous} should not prove a backend"
        );
    }
}

/// Podman on Linux is daemonless, so there is nothing to start. The advisory
/// has to say what to check rather than name a daemon that does not exist.
#[test]
fn unavailable_hint_does_not_invent_a_daemon_when_there_is_none() {
    let hint = runtime_unavailable_hint_for("linux", ContainerRuntime::Podman, None);
    assert!(hint.contains("podman info"));
    assert!(!hint.contains("Start it"));
    assert!(!hint.to_lowercase().contains("docker"));
}

#[test]
fn explicit_docker_context_wins_over_docker_host() {
    let desktop = "unix:///Users/me/.docker/run/docker.sock";
    let colima = "unix:///Users/me/.colima/default/docker.sock";
    assert_eq!(
        select_docker_backend(Some(Some(desktop)), Some(colima), None),
        Some(DockerBackend::DockerDesktop)
    );
    assert_eq!(
        select_docker_backend(Some(Some(colima)), Some(desktop), None),
        Some(DockerBackend::Colima)
    );
}

#[test]
fn docker_host_wins_over_configured_context_without_explicit_context() {
    let colima = "unix:///Users/me/.colima/default/docker.sock";
    let desktop = "unix:///Users/me/.docker/run/docker.sock";
    assert_eq!(
        select_docker_backend(None, Some(colima), Some(desktop)),
        Some(DockerBackend::Colima)
    );
    assert_eq!(
        select_docker_backend(None, None, Some(desktop)),
        Some(DockerBackend::DockerDesktop)
    );
}

#[test]
fn unknown_explicit_context_stays_neutral_instead_of_using_host() {
    let colima = "unix:///Users/me/.colima/default/docker.sock";
    assert_eq!(
        select_docker_backend(
            Some(Some("unix:///var/run/docker.sock")),
            Some(colima),
            None
        ),
        None
    );
}

/// A context that fails inspection is still authoritative. Docker errors on
/// a missing context rather than falling back to DOCKER_HOST, so auto-start
/// must not launch the host's backend either.
#[test]
fn unresolved_explicit_context_stays_neutral_instead_of_using_host() {
    let colima = "unix:///Users/me/.colima/default/docker.sock";
    assert_eq!(
        select_docker_backend(Some(None), Some(colima), Some(colima)),
        None
    );
}

#[test]
fn daemon_failure_path_uses_runtime_aware_hint_and_keeps_stderr() {
    let unknown_docker =
        daemon_not_running_error_for("macos", ContainerRuntime::Docker, "boom", None);
    let hint = unknown_docker.hint.expect("hint should be set");
    assert!(hint.contains("docker info"));
    for named in ["colima", "open -a"] {
        assert!(!hint.contains(named), "unproven hint named {named}: {hint}");
    }
    assert_eq!(unknown_docker.context.as_deref(), Some("boom"));

    let linux_podman =
        daemon_not_running_error_for("linux", ContainerRuntime::Podman, "boom", None);
    let hint = linux_podman.hint.expect("hint should be set");
    assert!(hint.contains("podman info"));
    assert!(!hint.to_lowercase().contains("docker"));
    assert!(!hint.contains("colima"));
    assert_eq!(linux_podman.context.as_deref(), Some("boom"));
}
#[cfg(unix)]
#[test]
fn status_command_timeout_kills_a_wedged_probe() {
    let mut command = Command::new("sh");
    command.args(["-c", "while :; do :; done"]);
    let started = Instant::now();

    assert!(!command_succeeds_within(
        &mut command,
        Duration::from_millis(40)
    ));
    assert!(started.elapsed() < Duration::from_secs(1));
}

#[cfg(unix)]
#[test]
fn status_command_reports_success_and_failure() {
    let mut success = Command::new("sh");
    success.args(["-c", "exit 0"]);
    assert!(command_succeeds_within(
        &mut success,
        Duration::from_secs(1)
    ));

    let mut failure = Command::new("sh");
    failure.args(["-c", "exit 7"]);
    assert!(!command_succeeds_within(
        &mut failure,
        Duration::from_secs(1)
    ));
}

#[test]
fn readiness_accepts_http_success_status_lines() {
    assert!(successful_http_status_line("HTTP/1.1 200 OK\r\n"));
    assert!(successful_http_status_line("HTTP/1.0 204 No Content\r\n"));
}

#[test]
fn readiness_rejects_errors_and_malformed_status_lines() {
    assert!(!successful_http_status_line(
        "HTTP/1.1 503 Service Unavailable\r\n"
    ));
    assert!(!successful_http_status_line("HTTP/2 200 OK\r\n"));
    assert!(!successful_http_status_line("HTTP/1.1 2 OK\r\n"));
    assert!(!successful_http_status_line("not HTTP\r\n"));
}

fn disk_resources() -> DiskRuntimeResources {
    DiskRuntimeResources {
        seaweedfs_container: "helix-demo-dev-seaweedfs".to_string(),
        network: "helix-demo-dev-net".to_string(),
        volume: "helix-demo-dev-seaweedfs-data".to_string(),
        legacy_minio_container: "helix-demo-dev-minio".to_string(),
        legacy_minio_volume: "helix-demo-dev-minio-data".to_string(),
    }
}

fn has_pair(args: &[String], key: &str, value: &str) -> bool {
    args.windows(2)
        .any(|window| window[0] == key && window[1] == value)
}

#[test]
fn memory_helix_args_match_existing_run_shape() {
    let args = helix_run_args(
        "helix-demo-dev",
        "ghcr.io/helixdb/helixdb:v0.0.22",
        9090,
        true,
        &HelixStorage::Memory,
        &[],
        "4:demo/dev",
    );

    assert_eq!(
        args,
        vec![
            "run",
            "-d",
            "--restart",
            "unless-stopped",
            "--name",
            "helix-demo-dev",
            "-p",
            "9090:8080",
            "--label",
            "helixdb.identity=4:demo/dev",
            "ghcr.io/helixdb/helixdb:v0.0.22",
        ]
        .into_iter()
        .map(String::from)
        .collect::<Vec<_>>()
    );
}

#[test]
fn explorer_names_extend_the_instance_container_name() {
    assert_eq!(
        runtime_for("demo").explorer_container_name("dev"),
        "helix-demo-dev.explorer"
    );
    let hashed = runtime_for("My Project");
    assert_eq!(
        hashed.explorer_container_name("dev"),
        format!("{}.explorer", hashed.container_name("dev"))
    );
}

/// An instance named after another's Explorer keeps its own container:
/// stopping or exploring `dev` must never touch `dev-explorer`.
#[test]
fn no_instance_container_is_named_like_an_explorer() {
    for project in ["demo", "My Project"] {
        let runtime = runtime_for(project);
        for instance in ["dev-explorer", "dev_explorer", "explorer", "dev"] {
            let container = runtime.container_name(instance);
            assert!(
                !container.ends_with(EXPLORER_NAME_SUFFIX),
                "{project}/{instance}: {container}"
            );
        }
        assert_ne!(
            runtime.explorer_container_name("dev"),
            runtime.container_name("dev-explorer")
        );
    }
}

#[test]
fn explorer_reaches_the_instance_through_each_runtimes_host_name() {
    let podman = LocalRuntime {
        runtime: ContainerRuntime::Podman,
        project_name: "demo".to_string(),
    };
    assert_eq!(
        runtime_for("demo").explorer_helix_url(6969),
        "http://host.docker.internal:6969"
    );
    assert_eq!(
        podman.explorer_helix_url(7000),
        "http://host.containers.internal:7000"
    );
}

#[test]
fn docker_explorer_args_map_the_host_gateway_and_publish_on_loopback() {
    let launch = ExplorerLaunch {
        image: "ghcr.io/helixdb/helix-explorer:latest".to_string(),
        port: 6970,
        helix_url: "http://host.docker.internal:6969".to_string(),
    };
    assert_eq!(
        explorer_run_args(
            ContainerRuntime::Docker,
            "helix-demo-dev.explorer",
            &launch,
            "dev",
            "4:demo/dev",
        ),
        vec![
            "run",
            "-d",
            "--rm",
            "--name",
            "helix-demo-dev.explorer",
            "--label",
            "helixdb.identity=4:demo/dev",
            "--label",
            "helixdb.role=explorer",
            "--add-host",
            "host.docker.internal:host-gateway",
            "-e",
            "HELIX_URL=http://host.docker.internal:6969",
            "-e",
            "HELIX_INSTANCE_NAME=dev",
            "-p",
            "127.0.0.1:6970:3000",
            "ghcr.io/helixdb/helix-explorer:latest",
        ]
        .into_iter()
        .map(String::from)
        .collect::<Vec<_>>()
    );
}

/// `podman machine` cannot resolve `host-gateway`, so Podman relies on
/// the `host.containers.internal` name it provides itself.
#[test]
fn podman_explorer_args_skip_the_host_gateway_mapping() {
    let launch = ExplorerLaunch {
        image: "helix-explorer:local".to_string(),
        port: 7001,
        helix_url: "http://host.containers.internal:6969".to_string(),
    };
    let args = explorer_run_args(
        ContainerRuntime::Podman,
        "helix-demo-qa.explorer",
        &launch,
        "qa",
        "4:demo/qa",
    );
    assert!(!args.contains(&"--add-host".to_string()), "{args:?}");
    assert!(has_pair(
        &args,
        "-e",
        "HELIX_URL=http://host.containers.internal:6969"
    ));
    assert!(has_pair(&args, "-e", "HELIX_INSTANCE_NAME=qa"));
    assert!(has_pair(&args, "--label", "helixdb.role=explorer"));
    assert!(has_pair(&args, "-p", "127.0.0.1:7001:3000"));
    assert_eq!(
        args.last().map(String::as_str),
        Some("helix-explorer:local")
    );
}

#[test]
fn published_ports_parse_from_the_first_runtime_line() {
    assert_eq!(
        parse_published_port("0.0.0.0:6969\n[::]:6969\n"),
        Some(6969)
    );
    assert_eq!(parse_published_port("[::]:7000"), Some(7000));
    assert_eq!(parse_published_port("127.0.0.1:6970\r\n"), Some(6970));
    for invalid in [
        "",
        "\n",
        "garbage",
        "127.0.0.1:0",
        "127.0.0.1:65536",
        "x:abc",
    ] {
        assert_eq!(parse_published_port(invalid), None, "{invalid:?}");
    }
}

#[test]
fn explorer_inspection_reads_labels_image_and_helix_url() {
    let inspection = parse_explorer_inspection(
        "4:demo/dev\nexplorer\nsha256:abc\nhelix-explorer:local\nPATH=/usr/bin\n\
             HELIX_URL=http://host.docker.internal:6969\nHELIX_INSTANCE_NAME=dev\n",
    );
    assert_eq!(
        inspection,
        ExplorerInspection {
            identity: "4:demo/dev".to_string(),
            role: "explorer".to_string(),
            image_id: Some("sha256:abc".to_string()),
            image: Some("helix-explorer:local".to_string()),
            helix_url: Some("http://host.docker.internal:6969".to_string()),
        }
    );
    assert!(inspection.belongs_to("4:demo/dev"));
    assert!(!inspection.belongs_to("4:demo/qa"));
    assert_eq!(parse_explorer_inspection(""), ExplorerInspection::default());
}

/// The instance container carries the same identity label, and an
/// unlabelled container may hold the name, so neither is an Explorer.
#[test]
fn only_a_container_with_the_explorer_role_is_the_explorer() {
    let instance = parse_explorer_inspection(
        "4:demo/dev\n\nsha256:abc\nghcr.io/helixdb/helixdb:v0.0.22\nPATH=/bin\n",
    );
    assert_eq!(instance.role, "");
    assert_eq!(
        instance.image.as_deref(),
        Some("ghcr.io/helixdb/helixdb:v0.0.22")
    );
    assert!(!instance.belongs_to("4:demo/dev"));
    let unlabelled = parse_explorer_inspection("\n\nsha256:def\nnginx\n");
    assert!(!unlabelled.belongs_to("4:demo/dev"));
    assert!(!unlabelled.belongs_to(""));
}

#[test]
fn disk_helix_args_include_network_and_s3_env() {
    let resources = disk_resources();
    let storage = HelixStorage::ObjectStore {
        network: Some(resources.network),
        cache_volume: runtime_for("demo").cache_volume("dev"),
        env: disk_env(),
    };
    let args = helix_run_args(
        "helix-demo-dev",
        "ghcr.io/helixdb/helixdb:v0.0.22",
        8080,
        true,
        &storage,
        &[ContainerEnv::Literal(
            "HELIX_TELEMETRY_LEVEL",
            "off".to_string(),
        )],
        "4:demo/dev",
    );

    assert!(has_pair(&args, "--network", "helix-demo-dev-net"));
    assert!(args.contains(&"S3_BUCKET=helix-db".to_string()));
    assert!(args.contains(&"S3_REGION=us-east-1".to_string()));
    assert!(args.contains(&"DB_PATH=db/".to_string()));
    assert!(args.contains(&"AWS_ACCESS_KEY_ID=helix".to_string()));
    assert!(args.contains(&"AWS_SECRET_ACCESS_KEY=helix-local-secret".to_string()));
    assert!(args.contains(&"AWS_ENDPOINT=http://seaweedfs:8333".to_string()));
    assert!(args.contains(&"AWS_ALLOW_HTTP=true".to_string()));
    // SeaweedFS keeps the data on this machine, so the disk cache in
    // front of it gets the server's minimum budget, on its own volume.
    assert!(has_pair(
        &args,
        "-v",
        "helix-demo-dev-cache:/var/cache/helix"
    ));
    assert!(has_pair(
        &args,
        "-e",
        "HELIX_DISK_CACHE_DIR=/var/cache/helix"
    ));
    assert!(has_pair(&args, "-e", "HELIX_DISK_CACHE_BYTES=67108864"));
    assert!(has_pair(&args, "-e", "HELIX_TELEMETRY_LEVEL=off"));
    assert_eq!(
        args.last().map(String::as_str),
        Some("ghcr.io/helixdb/helixdb:v0.0.22")
    );
}

/// Helix resolves its S3 endpoint host as one DNS label, and resolvers
/// reject labels over 63 bytes before sending a query. This project and
/// instance get a hash-suffixed base name whose sidecar container name is
/// far past that limit, so the endpoint must name the sidecar's network
/// alias, which stays short whatever the project is called.
#[test]
fn seaweedfs_endpoint_is_a_short_alias_the_sidecar_answers_to() {
    let resources = runtime_for("My Helix Project").disk_resources("production");
    assert!(
        resources.seaweedfs_container.len() > 63,
        "{}",
        resources.seaweedfs_container
    );
    let storage = HelixStorage::ObjectStore {
        network: Some(resources.network.clone()),
        cache_volume: runtime_for("My Helix Project").cache_volume("production"),
        env: disk_env(),
    };
    let args = helix_run_args(
        "helix-my-helix-project-production",
        "ghcr.io/helixdb/helixdb:v0.0.22",
        8080,
        true,
        &storage,
        &[],
        "16:My Helix Project/production",
    );

    let Some(endpoint) = args
        .iter()
        .find_map(|arg| arg.strip_prefix("AWS_ENDPOINT=http://"))
    else {
        panic!("disk mode must set an http AWS_ENDPOINT: {args:?}");
    };
    let Some((host, port)) = endpoint.split_once(':') else {
        panic!("the endpoint must name a port: {endpoint}");
    };
    assert_eq!(port, "8333");
    assert!(
        (1..=63).contains(&host.len()) && !host.contains('.'),
        "{host}"
    );
    let sidecar = seaweedfs_run_args(&resources, "sha256:seaweedfs", "id");
    assert!(
        has_pair(&sidecar, "--network", &resources.network)
            && has_pair(&sidecar, "--network-alias", host),
        "the sidecar must answer to {host} on the instance network: {sidecar:?}"
    );
}

#[test]
fn s3_helix_args_include_object_store_env_without_network() {
    let config = LocalInstanceConfig {
        storage: crate::config::LocalStorageMode::S3,
        s3: Some(crate::config::S3StorageConfig {
            bucket: "customer-bucket".to_string(),
            prefix: "tenant-a/".to_string(),
            region: "eu-west-2".to_string(),
            endpoint_url: Some("https://s3.example.com".to_string()),
            allow_http: false,
        }),
        ..LocalInstanceConfig::default()
    };
    let storage = HelixStorage::ObjectStore {
        network: None,
        cache_volume: runtime_for("demo").cache_volume("dev"),
        env: s3_env(&config).unwrap(),
    };
    let args = helix_run_args(
        "helix-demo-dev",
        "ghcr.io/helixdb/helixdb:v0.0.22",
        8080,
        true,
        &storage,
        &[],
        "4:demo/dev",
    );

    assert!(!args.contains(&"--network".to_string()));
    assert!(args.contains(&"S3_BUCKET=customer-bucket".to_string()));
    assert!(args.contains(&"S3_REGION=eu-west-2".to_string()));
    assert!(args.contains(&"DB_PATH=tenant-a/".to_string()));
    assert!(args.contains(&"AWS_ENDPOINT=https://s3.example.com".to_string()));
    assert!(!args.contains(&"AWS_ALLOW_HTTP=true".to_string()));
    // A bucket gets a 1 GiB development cache instead of the server's
    // 8 GiB default.
    assert!(has_pair(
        &args,
        "-v",
        "helix-demo-dev-cache:/var/cache/helix"
    ));
    assert!(has_pair(
        &args,
        "-e",
        "HELIX_DISK_CACHE_DIR=/var/cache/helix"
    ));
    assert!(has_pair(&args, "-e", "HELIX_DISK_CACHE_BYTES=1073741824"));
}

#[test]
fn s3_env_allows_http_endpoint() {
    let config = LocalInstanceConfig {
        storage: crate::config::LocalStorageMode::S3,
        s3: Some(crate::config::S3StorageConfig {
            bucket: "customer-bucket".to_string(),
            prefix: "tenant-a/".to_string(),
            region: "us-east-1".to_string(),
            endpoint_url: Some("http://localhost:9000".to_string()),
            allow_http: false,
        }),
        ..LocalInstanceConfig::default()
    };

    let env = s3_env(&config).unwrap();
    assert!(env.contains(&ContainerEnv::Literal("AWS_ALLOW_HTTP", "true".to_string())));
}

#[test]
fn telemetry_env_propagates_only_permitted_identity() {
    let installation_id = helix_metrics::query::InstallationId::now().to_string();
    let basic = MetricsConfig {
        installation_id: Some(installation_id.clone()),
        user_id: Some("user-1".to_owned()),
        email: Some("secret@example.com".to_owned()),
        ..MetricsConfig::default()
    };
    let basic_env = telemetry_env_for(&basic, None, |_| false);
    assert!(basic_env.contains(&ContainerEnv::Literal(
        "HELIX_TELEMETRY_INSTALLATION_ID",
        installation_id.clone(),
    )));
    assert!(!basic_env
        .iter()
        .any(|value| value.to_docker_arg().contains("user-1")));
    assert!(!basic_env
        .iter()
        .any(|value| value.to_docker_arg().contains("secret@example.com")));

    let full_env = telemetry_env_for(
        &MetricsConfig {
            level: MetricsLevel::Full,
            ..basic.clone()
        },
        None,
        |_| false,
    );
    assert!(full_env.contains(&ContainerEnv::Literal(
        "HELIX_TELEMETRY_USER_ID",
        "user-1".to_owned(),
    )));
    assert!(!full_env
        .iter()
        .any(|value| matches!(value, ContainerEnv::Host(_))));

    let project_id = attribution::ProjectId::from_repository_url("git@github.com:owner/repo.git")
        .expect("project id");
    let ci_env = telemetry_env_for(&basic, Some(&project_id), |name| {
        matches!(name, "GITHUB_ACTIONS" | "HELIX_DEPLOYMENT_ID" | "HOME")
    });
    assert!(ci_env.contains(&ContainerEnv::Literal(
        attribution::PROJECT_ID_ENV,
        project_id.as_str().to_owned(),
    )));
    assert!(ci_env.contains(&ContainerEnv::Host("GITHUB_ACTIONS")));
    assert!(ci_env.contains(&ContainerEnv::Host(attribution::DEPLOYMENT_ID_ENV)));
    assert!(!ci_env.contains(&ContainerEnv::Host("HOME")));
    assert!(!ci_env.contains(&ContainerEnv::Host("GITLAB_CI")));

    let off_env = telemetry_env_for(
        &MetricsConfig {
            level: MetricsLevel::Off,
            ..basic
        },
        Some(&project_id),
        |_| true,
    );
    assert_eq!(
        off_env,
        [ContainerEnv::Literal(
            "HELIX_TELEMETRY_LEVEL",
            "off".to_owned()
        )]
    );
}

#[test]
fn seaweedfs_args_run_only_s3_on_the_persistent_volume() {
    let resources = disk_resources();
    let args = seaweedfs_run_args(&resources, "sha256:seaweedfs", "4:demo/dev");

    assert_eq!(
        args,
        vec![
            "run",
            "-d",
            "--restart",
            "unless-stopped",
            "--name",
            "helix-demo-dev-seaweedfs",
            "--label",
            "helixdb.identity=4:demo/dev",
            "--network",
            "helix-demo-dev-net",
            "--network-alias",
            "seaweedfs",
            "-e",
            "AWS_ACCESS_KEY_ID=helix",
            "-e",
            "AWS_SECRET_ACCESS_KEY=helix-local-secret",
            "-v",
            "helix-demo-dev-seaweedfs-data:/data",
            "sha256:seaweedfs",
            "mini",
            "-dir=/data",
            "-bucket=helix-db",
            "-s3.port=8333",
            "-master.telemetry=false",
            "-admin.ui=false",
            "-webdav=false",
            "-s3.port.iceberg=0",
            "-s3.port.lance=0",
        ]
        .into_iter()
        .map(String::from)
        .collect::<Vec<_>>()
    );
    assert!(
        !args.iter().any(|arg| arg.contains("minio")),
        "legacy MinIO resources must never be mounted: {args:?}"
    );
}

#[test]
fn seaweedfs_ready_probe_is_one_signed_curl_inside_the_sidecar() {
    let args = seaweedfs_ready_args(&disk_resources());

    assert_eq!(
        args,
        vec![
            "exec",
            "helix-demo-dev-seaweedfs",
            "curl",
            "-fsS",
            "-o",
            "/dev/null",
            "-I",
            "--max-time",
            "2",
            "--retry",
            "60",
            "--retry-delay",
            "1",
            "--retry-max-time",
            "60",
            "--retry-all-errors",
            "--aws-sigv4",
            "aws:amz:us-east-1:s3",
            "--user",
            "helix:helix-local-secret",
            "http://127.0.0.1:8333/helix-db",
        ]
        .into_iter()
        .map(String::from)
        .collect::<Vec<_>>()
    );
}

/// A gateway that accepts connections but never answers makes every
/// attempt run to `--max-time`. Retries end once the budget has elapsed,
/// not after a number of attempts, so the wait still finishes one delay
/// and one attempt after the budget however long each attempt hangs.
#[test]
fn seaweedfs_ready_probe_is_bounded_by_elapsed_time_not_attempts() {
    let args = seaweedfs_ready_args(&disk_resources());
    let seconds = |flag: &str| -> u64 {
        let Some(position) = args.iter().position(|arg| arg == flag) else {
            panic!("{flag} is missing: {args:?}");
        };
        args[position + 1]
            .parse()
            .expect("a whole number of seconds")
    };
    let budget = SEAWEEDFS_READY_TIMEOUT.as_secs();

    assert!(args.contains(&"--retry-all-errors".to_string()), "{args:?}");
    assert_eq!(seconds("--retry-max-time"), budget);
    assert!(
        seconds("--retry") * seconds("--retry-delay") >= budget,
        "the retry count must not end the wait before the budget: {args:?}"
    );
    assert!(
        seconds("--retry-max-time") + seconds("--retry-delay") + seconds("--max-time")
            <= budget + 5,
        "{args:?}"
    );
}

/// Runs the probe's curl arguments with the host's curl against a local
/// bucket that answers 404 once, as SeaweedFS does before `-bucket` has
/// created it, and then 200.
#[cfg(unix)]
#[test]
fn seaweedfs_ready_probe_retries_a_missing_bucket_with_signed_heads() {
    use std::io::Read;

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = thread::spawn(move || {
        ["404 Not Found", "200 OK"].map(|status| {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = Vec::new();
            let mut byte = [0; 1];
            while !request.ends_with(b"\r\n\r\n") {
                stream.read_exact(&mut byte).unwrap();
                request.push(byte[0]);
            }
            write!(
                stream,
                "HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            )
            .unwrap();
            String::from_utf8(request).unwrap()
        })
    });

    let args = seaweedfs_ready_args(&disk_resources());
    assert_eq!(args[..3], ["exec", "helix-demo-dev-seaweedfs", "curl"]);
    let output = Command::new("curl")
        .arg("-q")
        .args(&args[3..])
        .args(["--noproxy", "*", "--connect-to"])
        .arg(format!("127.0.0.1:8333:127.0.0.1:{port}"))
        .output()
        .expect("run the host's curl");

    assert!(output.status.success(), "{output:?}");
    for request in server.join().unwrap() {
        assert!(
            request.starts_with("HEAD /helix-db HTTP/1.1\r\n"),
            "{request}"
        );
        assert!(
            request.lines().any(|line| {
                line.starts_with("Authorization: AWS4-HMAC-SHA256 Credential=helix/")
                    && line.contains("/us-east-1/s3/aws4_request")
            }),
            "{request}"
        );
    }
}

fn start_cmd(
    os: &str,
    runtime: ContainerRuntime,
    docker_backend: Option<DockerBackend>,
) -> Option<(String, Vec<String>)> {
    runtime_start_command(os, runtime, docker_backend).map(|c| {
        (
            c.program.to_string(),
            c.args.iter().map(|a| a.to_string()).collect(),
        )
    })
}

/// `try_start_runtime` runs whatever this returns, so a wrong answer here
/// boots a VM the caller was not using rather than merely misadvising them.
#[test]
fn macos_docker_starts_only_the_backend_the_endpoint_proves() {
    assert_eq!(
        start_cmd(
            "macos",
            ContainerRuntime::Docker,
            Some(DockerBackend::Colima)
        ),
        Some(("colima".to_string(), vec!["start".to_string()]))
    );
    assert_eq!(
        start_cmd(
            "macos",
            ContainerRuntime::Docker,
            Some(DockerBackend::DockerDesktop)
        ),
        Some((
            "open".to_string(),
            vec!["-a".to_string(), "Docker".to_string()]
        ))
    );
    assert_eq!(
        start_cmd(
            "macos",
            ContainerRuntime::Docker,
            Some(DockerBackend::OrbStack)
        ),
        Some((
            "open".to_string(),
            vec!["-a".to_string(), "OrbStack".to_string()]
        ))
    );
}

#[test]
fn macos_docker_has_no_launcher_when_the_backend_is_unproven() {
    assert_eq!(start_cmd("macos", ContainerRuntime::Docker, None), None);
}

#[test]
fn macos_podman_starts_machine() {
    assert_eq!(
        start_cmd("macos", ContainerRuntime::Podman, None),
        Some((
            "podman".to_string(),
            vec!["machine".to_string(), "start".to_string()]
        ))
    );
}

#[test]
fn linux_docker_uses_systemctl() {
    assert_eq!(
        start_cmd("linux", ContainerRuntime::Docker, None),
        Some((
            "systemctl".to_string(),
            vec!["start".to_string(), "docker".to_string()]
        ))
    );
}

#[test]
fn no_launcher_for_linux_podman_or_unknown_os() {
    assert_eq!(start_cmd("linux", ContainerRuntime::Podman, None), None);
    assert_eq!(start_cmd("windows", ContainerRuntime::Docker, None), None);
}

#[test]
fn not_installed_error_suggests_other_runtime_when_present() {
    let err = not_installed_error(ContainerRuntime::Docker, "spawn failed", |bin| {
        bin == "podman"
    });

    assert!(err.message.contains("Docker is not installed"));
    let hint = err.hint.expect("hint should be set");
    assert!(hint.contains("container_runtime = \"podman\""));
}

#[test]
fn not_installed_error_gives_install_commands_when_nothing_present() {
    let err = not_installed_error(ContainerRuntime::Podman, "spawn failed", |_| false);

    assert!(err.message.contains("Podman is not installed"));
    let hint = err.hint.expect("hint should be set");
    assert!(hint.contains("get.docker.com"));
    assert!(hint.contains("sandboxes"));
}
