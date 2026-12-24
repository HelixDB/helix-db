//! `helix-neo4j-migrate`: live Neo4j to HelixDB migration.

use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::{Args, Parser, Subcommand};
use helix_neo4j_migrate::cdc::ReplayConfig;
use helix_neo4j_migrate::indexes;
use helix_neo4j_migrate::migrate::{self, IndexMode, Options, Outcome};
use helix_neo4j_migrate::model::LabelPolicy;
use helix_neo4j_migrate::sink::{Sink, SinkConfig};
use helix_neo4j_migrate::snapshot::Tuning;
use helix_neo4j_migrate::source::{Source, SourceConfig};
use helix_neo4j_migrate::stats::{self, Stats};
use helix_neo4j_migrate::value::VectorPolicy;
use helix_neo4j_migrate::verify;

#[derive(Parser)]
#[command(
    version,
    about = "Migrate a live Neo4j database into HelixDB (snapshot + CDC)"
)]
struct Cli {
    #[command(flatten)]
    conn: Conn,
    #[command(subcommand)]
    command: Command,
}

#[derive(Args)]
struct Conn {
    /// Neo4j Bolt address, e.g. neo4j://host:7687 or host:7687.
    #[arg(
        long,
        env = "NEO4J_URI",
        default_value = "127.0.0.1:7687",
        global = true
    )]
    neo4j_uri: String,
    #[arg(long, env = "NEO4J_USER", default_value = "neo4j", global = true)]
    neo4j_user: String,
    #[arg(
        long,
        env = "NEO4J_PASSWORD",
        default_value = "",
        global = true,
        hide_env_values = true
    )]
    neo4j_password: String,
    #[arg(long, env = "NEO4J_DATABASE", default_value = "neo4j", global = true)]
    neo4j_database: String,
    /// Helix base URL (self-hosted server or Helix Cloud gateway).
    #[arg(
        long,
        env = "HELIX_URL",
        default_value = "http://127.0.0.1:8080",
        global = true
    )]
    helix_url: String,
    /// Helix Cloud API key.
    #[arg(long, env = "HELIX_API_KEY", global = true, hide_env_values = true)]
    helix_api_key: Option<String>,
    /// Helix Cloud database id.
    #[arg(long, env = "HELIX_DATABASE_ID", global = true)]
    helix_database_id: Option<String>,
    /// Gzip request bodies (Helix Cloud).
    #[arg(long, env = "HELIX_GZIP", global = true)]
    gzip: bool,
    /// Name of this migration's checkpoint in Helix.
    #[arg(
        long,
        env = "MIGRATION_STATE_KEY",
        default_value = "neo4j",
        global = true
    )]
    state_key: String,
    /// Labels preferred as a node's single Helix label, in order.
    #[arg(long, env = "LABEL_PRIORITY", value_delimiter = ',', global = true)]
    label_priority: Vec<String>,
    /// Helix label for Neo4j nodes without labels.
    #[arg(long, env = "UNLABELED_LABEL", default_value = "Node", global = true)]
    unlabeled_label: String,
    /// Float lists at least this long are stored as f32 vectors (0 = off).
    /// Off by default: properties a Neo4j vector index covers, and
    /// `--vector-properties`, are vectors anyway. Fixed by the checkpoint.
    #[arg(long, env = "VECTOR_MIN_DIMS", default_value_t = 0, global = true)]
    vector_min_dims: usize,
    /// `Label.property` pairs always stored as f32 vectors (Neo4j vector
    /// indexes are added automatically). Fixed by the checkpoint.
    #[arg(long, env = "VECTOR_PROPERTIES", value_delimiter = ',', global = true)]
    vector_properties: Vec<String>,
    /// Neo4j rows pulled per round trip. Each Bolt float costs about 56 bytes
    /// in memory, so with embeddings, memory is about fetch-size x vector
    /// size x 56 B x concurrency.
    #[arg(long, env = "NEO4J_FETCH_SIZE", default_value = "200", global = true)]
    fetch_size: NonZeroUsize,
    /// Seconds for mirrored index creation and waits per run or finalize (excludes CDC replay).
    #[arg(
        long,
        env = "INDEX_WAIT_TIMEOUT_SECS",
        default_value = "21600",
        global = true
    )]
    index_wait_timeout_secs: NonZeroU32,
    /// Emit JSON logs.
    #[arg(long, env = "LOG_JSON", global = true)]
    log_json: bool,
}

#[derive(Subcommand)]
enum Command {
    /// Snapshot, catch up on CDC, mirror indexes, and optionally keep tailing.
    Run(RunArgs),
    /// Compare counts and a sample of entities between Neo4j and Helix.
    Verify {
        #[arg(long, default_value_t = 1000)]
        sample: usize,
        /// Compare every node and relationship instead of a sample.
        #[arg(long)]
        full: bool,
    },
    /// Print the stored checkpoint.
    Status,
    /// After cutover (source read-only, replay stopped): wait for mirrored
    /// index builds, then make mirrored uniqueness constraints unique in Helix.
    Finalize,
}

#[derive(Args)]
struct RunArgs {
    /// Parallel id ranges (and Neo4j sessions).
    #[arg(long, env = "CONCURRENCY", default_value = "16")]
    concurrency: NonZeroUsize,
    /// Internal ids per range.
    #[arg(long, env = "RANGE_SIZE", default_value = "20000")]
    range_size: NonZeroU64,
    /// Target request size in bytes (keep under 2 MiB for Helix Cloud).
    #[arg(long, env = "BATCH_BYTES", default_value = "8388608")]
    batch_bytes: NonZeroUsize,
    /// Most rows per request.
    #[arg(long, env = "BATCH_ROWS", default_value = "2000")]
    batch_rows: NonZeroUsize,
    /// Skip waiting for WAL durability on snapshot writes (self-hosted only;
    /// checkpoints stay correct across Helix crashes). Replay is always durable.
    #[arg(long, env = "FAST_BULK")]
    fast_bulk: bool,
    /// Offline mode: no CDC; the source must not change during the run.
    #[arg(long, env = "NO_CDC")]
    no_cdc: bool,
    /// Keep replaying CDC after catching up, until SIGTERM / ctrl-c.
    #[arg(long, env = "FOLLOW")]
    follow: bool,
    /// Most CDC events per replay transaction.
    #[arg(long, env = "CDC_BATCH_EVENTS", default_value = "5000")]
    cdc_batch_events: NonZeroUsize,
    /// Start a new checkpoint into a Helix database that already holds
    /// migrated data (every range is reconciled instead of blindly written).
    #[arg(long, env = "ALLOW_EXISTING_DATA")]
    allow_existing_data: bool,
    /// Skip mirroring new or interrupted indexes for this run. A plain run opts back in.
    #[arg(long, env = "NO_MIRROR_INDEXES")]
    no_mirror_indexes: bool,
    /// Retry failed builds using the current Neo4j index definitions.
    #[arg(long)]
    retry_indexes: bool,
}

impl RunArgs {
    // Clap also considers NO_MIRROR_INDEXES=false present. Validate the
    // parsed values so only a real opt-out conflicts with a retry.
    fn index_mode(&self) -> Result<IndexMode, clap::Error> {
        match (self.no_mirror_indexes, self.retry_indexes) {
            (false, false) => Ok(IndexMode::Mirror),
            (true, false) => Ok(IndexMode::Skip),
            (false, true) => Ok(IndexMode::Retry),
            (true, true) => Err(<Cli as clap::CommandFactory>::command().error(
                clap::error::ErrorKind::ArgumentConflict,
                "--retry-indexes cannot be used with --no-mirror-indexes",
            )),
        }
    }
}

/// Exit status of a `run` stopped before the migration finished, so a
/// Kubernetes Job restarts it instead of marking it complete.
const EXIT_STOPPED: u8 = 75;

#[tokio::main]
async fn main() -> anyhow::Result<ExitCode> {
    exit_status(execute(Cli::parse()).await)
}

fn exit_status(result: anyhow::Result<ExitCode>) -> anyhow::Result<ExitCode> {
    let Err(err) = result else {
        return result;
    };
    let status = match err.downcast_ref::<indexes::BuildError>() {
        Some(indexes::BuildError::Timeout(_)) => 3,
        Some(indexes::BuildError::Incomplete(_)) => 4,
        None => return Err(err),
    };
    eprintln!("{err:#}");
    Ok(ExitCode::from(status))
}

async fn execute(cli: Cli) -> anyhow::Result<ExitCode> {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,neo4rs=warn"));
    match cli.conn.log_json {
        true => tracing_subscriber::fmt()
            .json()
            .with_env_filter(filter)
            .init(),
        false => tracing_subscriber::fmt().with_env_filter(filter).init(),
    }
    let conn = &cli.conn;
    let index_wait_timeout = Duration::from_secs(conn.index_wait_timeout_secs.get().into());
    let concurrency = match &cli.command {
        Command::Run(args) => args.concurrency.get(),
        Command::Verify { .. } | Command::Status | Command::Finalize => 4,
    };
    let sink = Sink::new(SinkConfig {
        url: conn.helix_url.clone(),
        api_key: conn.helix_api_key.clone(),
        database_id: conn.helix_database_id.clone(),
        gzip: conn.gzip,
        timeout: helix_neo4j_migrate::lease::REQUEST_TIMEOUT,
        retry_budget: Duration::from_secs(600),
    })?;
    let policy = LabelPolicy::new(conn.label_priority.clone(), conn.unlabeled_label.clone());
    let vectors = conn.vector_properties.iter().try_fold(
        VectorPolicy::new(conn.vector_min_dims),
        |mut policy, pair| {
            let Some((label, property)) = pair.split_once('.') else {
                anyhow::bail!("--vector-properties takes Label.property, got `{pair}`");
            };
            policy.force(label.to_string(), property.to_string());
            Ok(policy)
        },
    )?;
    let source = || {
        Source::connect(
            SourceConfig {
                uri: conn.neo4j_uri.clone(),
                user: conn.neo4j_user.clone(),
                password: conn.neo4j_password.clone(),
                database: conn.neo4j_database.clone(),
                fetch_size: conn.fetch_size,
                max_connections: concurrency + 4,
            },
            vectors.clone(),
        )
    };
    match cli.command {
        Command::Run(args) => {
            // Install on the startup path so registration errors fail the
            // command before it connects to Neo4j or acquires a lease.
            let signal = shutdown_signal()?;
            let stats = Arc::new(Stats::default());
            let phase = Arc::new(std::sync::Mutex::new("starting"));
            let reporter =
                stats::spawn_reporter(stats.clone(), phase.clone(), Duration::from_secs(10));
            let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
            tokio::spawn(async move {
                let Some(signal) = signal.await else {
                    tracing::error!("shutdown signal streams closed without a stop request");
                    stop_tx.closed().await;
                    return;
                };
                tracing::info!(signal, "stop requested; finishing the current batch");
                let _ = stop_tx.send(true);
            });
            let options = Options {
                state_key: conn.state_key.clone(),
                cdc: !args.no_cdc,
                range_size: args.range_size,
                tuning: Tuning {
                    concurrency: args.concurrency,
                    batch_bytes: args.batch_bytes,
                    batch_rows: args.batch_rows,
                    durable: !args.fast_bulk,
                    checkpoint_every: Duration::from_secs(5),
                },
                replay: ReplayConfig {
                    batch_events: args.cdc_batch_events,
                    batch_bytes: args.batch_bytes,
                    poll_interval: Duration::from_millis(200),
                    follow: args.follow,
                },
                index_mode: args.index_mode().unwrap_or_else(|err| err.exit()),
                index_wait_timeout,
                allow_existing_data: args.allow_existing_data,
            };
            let started = std::time::Instant::now();
            let mut stopping = stop_rx.clone();
            let source = tokio::select! {
                biased;
                Ok(_) = stopping.wait_for(|stop| *stop) => return Ok(ExitCode::from(EXIT_STOPPED)),
                result = source() => result?,
            };
            let result = migrate::run(
                source,
                sink,
                policy,
                options,
                stats.clone(),
                phase.clone(),
                stop_rx,
            )
            .await;
            stats.report("final", &mut (started, [0; 7]));
            reporter.abort();
            match result? {
                Outcome::Finished => Ok(ExitCode::SUCCESS),
                Outcome::Stopped => {
                    tracing::warn!(
                        status = EXIT_STOPPED,
                        "stopped before the migration finished; run again to resume"
                    );
                    Ok(ExitCode::from(EXIT_STOPPED))
                }
            }
        }
        Command::Verify { sample, full } => {
            let mut source = source().await?;
            // Convert exactly as the migration did: the checkpoint's policies,
            // else what a new run would store.
            let policy = match migrate::load_state(&sink, &conn.state_key).await? {
                Some((state, _)) => {
                    source.set_vectors(state.vectors);
                    state.labels
                }
                None => {
                    source.force_index_vectors(&source.discover().await?.indexes);
                    policy
                }
            };
            let node_id_end = source.node_id_end().await?;
            let scope = match full {
                true => verify::Scope::Full,
                false => verify::Scope::Sample(sample),
            };
            let report = verify::run(&source, &sink, &policy, node_id_end, scope).await?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            anyhow::ensure!(report.ok(), "verification found differences");
            Ok(ExitCode::SUCCESS)
        }
        Command::Finalize => {
            // Mirrored builds still running at cutover finish first (one
            // blocked by source data is aborted): a building index cannot
            // be dropped, and the app should not meet a blocked build.
            let Some(state) =
                migrate::prepare_cutover(&sink, &conn.state_key, index_wait_timeout).await?
            else {
                tracing::info!("skipping uniqueness conversion because mirroring is disabled");
                return Ok(ExitCode::SUCCESS);
            };
            let schema = source().await?.discover().await?;
            anyhow::ensure!(
                state.source_database_id == schema.database_id,
                "checkpoint belongs to a different Neo4j database; check --state-key"
            );
            let deadline = tokio::time::Instant::now() + index_wait_timeout;
            let mut builds = indexes::Builds::new(&state.indexes);
            builds
                .wait(&sink, index_wait_timeout, indexes::WATCH_EVERY)
                .await?;
            indexes::finalize(&sink, &builds, &schema.indexes, deadline).await?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Status => {
            let lease = sink
                .send(
                    &helix_neo4j_migrate::requests::read_lease(&conn.state_key),
                    false,
                )
                .await?;
            let dead_letters = sink
                .send(
                    &helix_neo4j_migrate::requests::count_nodes(
                        helix_neo4j_migrate::requests::REJECTED_LABEL,
                    ),
                    false,
                )
                .await?["count"]
                .clone();
            let Some((state, cursor)) = migrate::load_state(&sink, &conn.state_key).await? else {
                println!("no migration checkpoint `{}`", conn.state_key);
                return Ok(ExitCode::SUCCESS);
            };
            // Exact replay lag: CDC events after the stored cursor (capped).
            let pending = match &cursor {
                Some(cursor) => Some(source().await?.cdc_pending(cursor, 1_000_000).await?),
                None => None,
            };
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "state": state,
                    "cdc_cursor": cursor,
                    "pending_cdc_events": pending,
                    "owner": lease["lease"][0]["owner"],
                    "heartbeat_ms": lease["heartbeat"][0]["heartbeat_ms"],
                    "dead_letters": dead_letters,
                }))?
            );
            Ok(ExitCode::SUCCESS)
        }
    }
}

/// Register all listeners synchronously. Only a delivered event requests a
/// graceful stop. The OS may still force termination during host shutdown.
#[cfg(unix)]
fn shutdown_signal() -> anyhow::Result<impl Future<Output = Option<&'static str>>> {
    use anyhow::Context as _;
    use tokio::signal::unix::{signal, SignalKind};

    let mut interrupt = signal(SignalKind::interrupt()).context("installing the SIGINT handler")?;
    let mut terminate =
        signal(SignalKind::terminate()).context("installing the SIGTERM handler")?;
    Ok(async move {
        tokio::select! {
            Some(()) = interrupt.recv() => Some("SIGINT"),
            Some(()) = terminate.recv() => Some("SIGTERM"),
            else => None,
        }
    })
}

#[cfg(windows)]
fn shutdown_signal() -> anyhow::Result<impl Future<Output = Option<&'static str>>> {
    use anyhow::Context as _;
    use tokio::signal::windows;

    let mut interrupt = windows::ctrl_c().context("installing the Ctrl+C handler")?;
    let mut ctrl_break = windows::ctrl_break().context("installing the Ctrl+Break handler")?;
    let mut close = windows::ctrl_close().context("installing the console close handler")?;
    let mut shutdown = windows::ctrl_shutdown().context("installing the shutdown handler")?;
    Ok(async move {
        tokio::select! {
            Some(()) = interrupt.recv() => Some("Ctrl+C"),
            Some(()) = ctrl_break.recv() => Some("Ctrl+Break"),
            Some(()) = close.recv() => Some("console close"),
            Some(()) = shutdown.recv() => Some("system shutdown"),
            else => None,
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_cli_is_well_formed() {
        <Cli as clap::CommandFactory>::command().debug_assert();
    }

    #[tokio::test]
    async fn installing_listeners_does_not_request_a_stop() {
        let signal = shutdown_signal().unwrap();
        assert!(tokio::time::timeout(Duration::from_millis(20), signal)
            .await
            .is_err());
    }

    #[test]
    fn tuning_defaults_parse() {
        let Command::Run(args) = Cli::try_parse_from(["migrate", "run"]).unwrap().command else {
            panic!("parsed another command");
        };
        assert_eq!(args.concurrency.get(), 16);
        assert_eq!(args.range_size.get(), 20_000);
        assert_eq!(args.batch_bytes.get(), 8 << 20);
        assert_eq!(args.batch_rows.get(), 2_000);
        assert_eq!(args.cdc_batch_events.get(), 5_000);
        let cli = Cli::try_parse_from(["migrate", "run", "--fetch-size", "1"]).unwrap();
        assert_eq!(cli.conn.fetch_size.get(), 1);
    }

    #[test]
    fn index_wait_options_and_exit_codes() {
        let cli = Cli::try_parse_from(["migrate", "finalize", "--index-wait-timeout-secs", "12"])
            .unwrap();
        assert_eq!(cli.conn.index_wait_timeout_secs.get(), 12);
        let Command::Run(mut args) =
            Cli::try_parse_from(["migrate", "run", "--retry-indexes", "--no-mirror-indexes"])
                .unwrap()
                .command
        else {
            panic!("expected run")
        };
        assert_eq!(
            args.index_mode().unwrap_err().kind(),
            clap::error::ErrorKind::ArgumentConflict
        );
        args.no_mirror_indexes = false;
        assert_eq!(args.index_mode().unwrap(), IndexMode::Retry);
        let timeout = indexes::BuildError::Timeout("op1".into());
        let incomplete = indexes::BuildError::Incomplete("op2".into());
        assert_eq!(exit_status(Err(timeout.into())).unwrap(), ExitCode::from(3));
        assert_eq!(
            exit_status(Err(incomplete.into())).unwrap(),
            ExitCode::from(4)
        );
        assert!(exit_status(Err(anyhow::anyhow!("unrelated"))).is_err());
        for status in [ExitCode::SUCCESS, ExitCode::from(EXIT_STOPPED)] {
            assert_eq!(exit_status(Ok(status)).unwrap(), status);
        }
    }

    #[test]
    fn zero_or_negative_tuning_values_are_refused_at_parse() {
        for flag in [
            "--concurrency",
            "--range-size",
            "--batch-bytes",
            "--batch-rows",
            "--cdc-batch-events",
            "--fetch-size",
            "--index-wait-timeout-secs",
        ] {
            for value in ["0", "-1", "x"] {
                let parsed = Cli::try_parse_from(["migrate", "run", &format!("{flag}={value}")]);
                let Err(err) = parsed else {
                    panic!("{flag} {value} parsed");
                };
                assert_eq!(
                    err.kind(),
                    clap::error::ErrorKind::ValueValidation,
                    "{flag} {value}: {err}"
                );
            }
            assert!(Cli::try_parse_from(["migrate", "run", flag, "1"]).is_ok());
        }
    }
}
