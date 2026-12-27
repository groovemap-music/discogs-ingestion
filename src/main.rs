use anyhow::Result;
use clap::Parser;
use discogs_ingestion::discogs::rules;
use discogs_ingestion::discogs::rules::RulesConfig;
use discogs_ingestion::{config::ExtractorConfig, discogs, health::HealthServer, logging::EnvironmentJson, runtime, telemetry};
use std::sync::Arc;
use tokio::signal;
use tokio::sync::Mutex;
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

/// GrooveMap catalog ingestion for Discogs.
#[derive(Parser, Debug)]
#[clap(author, version, about, long_about = None, after_help = discogs_ingestion::config::env_help())]
struct Args {
    /// Force reprocess all files
    #[clap(short, long, env = "FORCE_REPROCESS", value_parser = clap::builder::BoolishValueParser::new(), default_value_t = false)]
    force_reprocess: bool,

    /// Path to data quality rules YAML file
    #[clap(long, env = "DATA_QUALITY_RULES")]
    data_quality_rules: Option<std::path::PathBuf>,

    /// Process a versioned local smoke manifest once, without public dump acquisition
    #[clap(long, env = "LOCAL_MANIFEST")]
    local_manifest: Option<std::path::PathBuf>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();

    // Initialize tracing with LOG_LEVEL environment variable
    // Supports: DEBUG, INFO, WARNING, ERROR, CRITICAL (maps to Rust's debug, info, warn, error; any other value means info)
    let log_level = std::env::var("LOG_LEVEL").unwrap_or_else(|_| "INFO".to_string());
    let filter = build_tracing_filter(&log_level);

    // The traces bootstrap has to run BEFORE the subscriber is installed, because the
    // OpenTelemetry layer it produces is part of that subscriber. It logs nothing that
    // survives this ordering, so the resolved state is reported below instead. Returns None
    // (and never fails startup) when traces are disabled or no endpoint is configured.
    let trace_provider = telemetry::init_traces(telemetry::DEFAULT_SERVICE_NAME);

    tracing_subscriber::registry()
        .with(tracing_subscriber::EnvFilter::new(filter))
        .with(tracing_subscriber::fmt::layer().json().event_format(EnvironmentJson::new(std::env::var("ENVIRONMENT").ok())))
        // `Option<Layer>` is itself a layer: `None` costs nothing per span, so a disabled
        // trace pipeline leaves the logging path exactly as it was.
        .with(trace_provider.as_ref().map(telemetry::trace_layer))
        .init();

    if trace_provider.is_some() {
        info!("🧵 OpenTelemetry traces exporting over OTLP/HTTP-protobuf");
    } else {
        info!("📉 OpenTelemetry traces disabled (no OTLP endpoint, or OTEL_TRACES_EXPORTER=none)");
    }

    // Telemetry bootstrap. Must precede any instrumented code path: the instruments bind
    // once to whatever MeterProvider is global when they are first touched. Returns None
    // (and logs once) when no OTLP endpoint is configured — never fails startup.
    let meter_provider = telemetry::init_metrics(telemetry::DEFAULT_SERVICE_NAME);

    // Display ASCII art
    print_ascii_art();

    // Load configuration from environment (drop-in replacement for extractor)
    let mut config = match ExtractorConfig::from_env() {
        Ok(c) => c,
        Err(e) => {
            error!("❌ Configuration error: {:#}", e);
            std::process::exit(1);
        }
    };

    // CLI arg takes precedence over env var for rules path
    if args.data_quality_rules.is_some() {
        config.data_quality_rules = args.data_quality_rules;
    }

    info!("{}", startup_banner_message());

    // Every metric carries `source`; this service extracts exactly one provider, so it is
    // set once here rather than threaded through every call site.
    telemetry::set_source(telemetry::SOURCE_DISCOGS);

    // Load and compile data quality rules if configured
    let compiled_rules = if let Some(ref rules_path) = config.data_quality_rules {
        info!("📋 Loading data quality rules from {:?}", rules_path);
        match RulesConfig::load(rules_path) {
            // nosemgrep: rust.actix.path-traversal.tainted-path.tainted-path
            Ok(rules_config) => match rules::CompiledRulesConfig::compile(rules_config) {
                Ok(compiled) => {
                    info!("✅ Data quality rules loaded and compiled successfully");
                    Some(Arc::new(compiled))
                }
                Err(e) => {
                    error!("❌ Failed to compile data quality rules: {:#}", e);
                    std::process::exit(1);
                }
            },
            Err(e) => {
                error!("❌ Failed to load data quality rules: {:#}", e);
                std::process::exit(1);
            }
        }
    } else {
        None
    };

    let config = Arc::new(config);

    // Initialize shared state
    let state = Arc::new(RwLock::new(runtime::ExtractorState::default()));
    let trigger = Arc::new(Mutex::new(None::<bool>));

    // A manifest run is one-shot and serves no /health, so it binds no port. The service binds
    // its control port before it does anything else and stops with an error when it cannot:
    // running on without /health would leave an orchestrator nothing to probe.
    let one_shot = args.local_manifest.is_some();
    let health_handle = if one_shot {
        None
    } else {
        let health_server = HealthServer::new(config.health_port, state.clone(), trigger.clone())
            .with_bind(config.health_bind)
            .with_trigger_token(config.trigger_token.clone());
        let listener = match health_server.bind_listener().await {
            Ok(listener) => listener,
            Err(e) => {
                error!("❌ Health server: {:#}", e);
                telemetry::shutdown_metrics(meter_provider).await;
                telemetry::shutdown_traces(trace_provider).await;
                std::process::exit(1);
            }
        };
        Some(tokio::spawn(async move {
            if let Err(e) = health_server.serve(listener).await {
                error!("❌ Health server error: {:#}", e);
            }
        }))
    };

    // Set up signal handlers
    let shutdown = setup_shutdown_handler();

    // Create factory for message queue connections
    let mq_factory: Arc<dyn runtime::MessageQueueFactory> = Arc::new(runtime::DefaultMessageQueueFactory::default());

    let extraction_result = discogs::run_extraction_loop(
        config.clone(),
        state.clone(),
        shutdown.notify.clone(),
        args.force_reprocess,
        mq_factory,
        trigger.clone(),
        compiled_rules,
        args.local_manifest,
    )
    .await;

    // Cleanup
    info!("🛑 Shutting down discogs-ingestion...");
    if let Some(handle) = health_handle {
        handle.abort();
    }

    // Flush the final metric export and the last spans before the process goes away, on
    // BOTH exit paths — the failure path below ends in process::exit, which runs no
    // destructors.
    telemetry::shutdown_metrics(meter_provider).await;
    telemetry::shutdown_traces(trace_provider).await;

    match extraction_result {
        Ok(_) => {
            info!("✅ discogs-ingestion service shutdown complete");
            Ok(())
        }
        Err(e) => {
            let cooldown_env = std::env::var("FAILURE_COOLDOWN_SECS").ok();
            let cooldown = FailureCooldown { env_value: cooldown_env.as_deref(), one_shot, shutdown: &shutdown.token };
            report_extraction_failure(&e, cooldown).await;
            std::process::exit(1);
        }
    }
}

/// Log a failed extraction run, then sleep the failure cooldown before the caller exits.
///
/// These events are emitted from the binary crate (`discogs_ingestion`), so they only reach
/// the log output when [`build_tracing_filter`] enables that target.
async fn report_extraction_failure(err: &anyhow::Error, cooldown: FailureCooldown<'_>) {
    error!("❌ discogs-ingestion failed: {:#}", err);
    // Sleep before exiting so docker-compose's `restart: on-failure`
    // policy can't flap us through a rate-limit window. The polite
    // client already absorbs single Retry-After cooldowns up to 2h;
    // this cooldown is a backstop for the residual case where the
    // failure cause is something the client can't retry past
    // (cap exceeded, network error, etc.).
    apply_failure_cooldown(cooldown).await;
}

/// Default cooldown applied before the extractor exits with a non-zero status.
const DEFAULT_FAILURE_COOLDOWN_SECS: u64 = 600;

/// Everything that decides whether, and for how long, a failed run waits before it exits.
#[derive(Clone, Copy)]
struct FailureCooldown<'a> {
    /// Raw `FAILURE_COOLDOWN_SECS` value, if set.
    env_value: Option<&'a str>,
    /// A `--local-manifest` run: one-shot, never restarted by a supervisor, so there is no
    /// restart loop for the cooldown to damp.
    one_shot: bool,
    /// Cancelled by the first SIGTERM/SIGINT, before or during the cooldown.
    shutdown: &'a CancellationToken,
}

/// Parse the `FAILURE_COOLDOWN_SECS` env-var value into a number of seconds.
/// Garbage / missing values fall back to [`DEFAULT_FAILURE_COOLDOWN_SECS`].
/// Pure function — extracted so the env→duration mapping is unit-testable
/// without invoking `process::exit`.
fn parse_failure_cooldown(env_value: Option<&str>) -> u64 {
    env_value.and_then(|s| s.parse::<u64>().ok()).unwrap_or(DEFAULT_FAILURE_COOLDOWN_SECS)
}

/// Sleep the configured failure cooldown before the caller exits, unless the run is one-shot or
/// a shutdown has been requested. A SIGTERM/SIGINT that arrives during the sleep ends it at once:
/// the operator (or the container runtime) has asked the process to stop, and a restart loop is
/// no longer the risk.
async fn apply_failure_cooldown(cooldown: FailureCooldown<'_>) {
    if cooldown.one_shot {
        info!("⏭️ One-shot --local-manifest run: exiting without the failure cooldown");
        return;
    }
    let secs = parse_failure_cooldown(cooldown.env_value);
    if secs == 0 {
        return;
    }
    if cooldown.shutdown.is_cancelled() {
        info!("🛑 Shutdown already requested: exiting without the failure cooldown");
        return;
    }
    error!("😴 Sleeping {}s before exiting to avoid restart-loop flapping (override with FAILURE_COOLDOWN_SECS=0)", secs);
    tokio::select! {
        _ = tokio::time::sleep(std::time::Duration::from_secs(secs)) => {}
        _ = cooldown.shutdown.cancelled() => {
            info!("🛑 Shutdown requested: cutting the failure cooldown short");
        }
    }
}

/// Startup banner text.
fn startup_banner_message() -> &'static str {
    "🚀 Starting GrooveMap discogs-ingestion"
}

fn print_ascii_art() {
    println!("{}", ascii_art());
}

fn ascii_art() -> &'static str {
    r#"
         _        _               _                  _   _
 __ __ _| |_ __ _| |___  __ _ ___(_)_ _  __ _ ___ __| |_(_)___ _ _
/ _/ _` |  _/ _` | / _ \/ _` |___| | ' \/ _` / -_|_-<  _| / _ \ ' \
\__\__,_|\__\__,_|_\___/\__, |   |_|_||_\__, \___/__/\__|_\___/_||_|
                        |___/           |___/
                          discogs-ingestion
"#
}

/// A process signal that asks the service to stop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ShutdownSignal {
    Interrupt,
    Terminate,
}

impl ShutdownSignal {
    fn name(self) -> &'static str {
        match self {
            ShutdownSignal::Interrupt => "SIGINT (Ctrl+C)",
            ShutdownSignal::Terminate => "SIGTERM",
        }
    }

    /// Shell convention for a process ended by this signal: 128 + the signal number.
    fn exit_code(self) -> i32 {
        match self {
            ShutdownSignal::Interrupt => 130,
            ShutdownSignal::Terminate => 143,
        }
    }
}

/// The shutdown request, handed to everything that has to react to it.
struct Shutdown {
    /// Wakes the extraction loop's waiters (`run_extraction_loop` turns it into a flag).
    notify: Arc<tokio::sync::Notify>,
    /// Durable record of the request: unlike `Notify::notify_waiters`, which wakes only tasks
    /// already parked, it is still visible to code that checks or waits after the signal arrived
    /// (the failure cooldown in `main`).
    token: CancellationToken,
}

/// Install the SIGTERM/SIGINT handlers. The first signal starts a graceful shutdown; a second one
/// exits at once, so a stop is never swallowed while the service is busy or wedged.
///
/// Installing a tokio handler replaces the default "terminate" action for the life of the
/// process, so the handler must keep listening after the first signal: the old one stopped
/// listening, and every later Ctrl+C or SIGTERM was ignored until SIGKILL.
fn setup_shutdown_handler() -> Shutdown {
    let shutdown = Shutdown { notify: Arc::new(tokio::sync::Notify::new()), token: CancellationToken::new() };
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    spawn_signal_listener(tx);

    let notify = shutdown.notify.clone();
    let token = shutdown.token.clone();
    tokio::spawn(async move {
        if let Some(signal) = relay_shutdown_signals(&mut rx, &notify, &token).await {
            std::process::exit(signal.exit_code());
        }
    });

    shutdown
}

/// Forward every SIGTERM/SIGINT the process receives, for as long as it runs.
fn spawn_signal_listener(tx: tokio::sync::mpsc::UnboundedSender<ShutdownSignal>) {
    tokio::spawn(async move {
        #[cfg(unix)]
        {
            use signal::unix::{SignalKind, signal};
            // Signal streams, not `ctrl_c()`: a stream also records a signal that arrives while
            // the loop body runs, so none is lost between iterations.
            let mut sigint = signal(SignalKind::interrupt()).expect("failed to install SIGINT handler");
            let mut sigterm = signal(SignalKind::terminate()).expect("failed to install SIGTERM handler");
            loop {
                let received = tokio::select! {
                    Some(()) = sigint.recv() => ShutdownSignal::Interrupt,
                    Some(()) = sigterm.recv() => ShutdownSignal::Terminate,
                    else => break,
                };
                if tx.send(received).is_err() {
                    break;
                }
            }
        }
        #[cfg(not(unix))]
        {
            while signal::ctrl_c().await.is_ok() {
                if tx.send(ShutdownSignal::Interrupt).is_err() {
                    break;
                }
            }
        }
    });
}

/// Turn received signals into the shutdown request. The first one cancels `token` and wakes the
/// `notify` waiters; the function then returns the second one, which the caller turns into an
/// immediate exit. Returns `None` if the signal source closes first.
async fn relay_shutdown_signals(
    signals: &mut tokio::sync::mpsc::UnboundedReceiver<ShutdownSignal>,
    notify: &tokio::sync::Notify,
    token: &CancellationToken,
) -> Option<ShutdownSignal> {
    let first = signals.recv().await?;
    info!("🛑 Received {}: shutting down (send it again to exit at once)", first.name());
    token.cancel();
    notify.notify_waiters();

    let second = signals.recv().await?;
    warn!("🛑 Received {} again during shutdown: exiting now", second.name());
    Some(second)
}

/// Tracing target of this binary's own events (its crate name, `discogs-ingestion` with `-` as `_`).
/// The library and `main.rs` share this crate-name target, so one directive covers both.
const BINARY_TARGET: &str = "discogs_ingestion";

/// Build tracing filter string from Python-style log level
fn build_tracing_filter(log_level: &str) -> String {
    let rust_level = match log_level.to_uppercase().as_str() {
        "DEBUG" => "debug",
        "INFO" => "info",
        "WARNING" | "WARN" => "warn",
        "ERROR" => "error",
        "CRITICAL" => "error",
        _ => "info",
    };
    let lapin_level = if rust_level == "debug" { "info" } else { "warn" };
    format!("{BINARY_TARGET}={0},lapin={1}", rust_level, lapin_level)
}

#[cfg(test)]
#[path = "tests/main_tests.rs"]
mod tests;

// The same capture helper the library's tests use.
#[cfg(test)]
#[path = "test_logging.rs"]
mod test_logging;
