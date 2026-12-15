use super::*;

#[test]
fn local_manifest_mode_is_explicit_and_defaults_off() {
    let production = Args::try_parse_from(["discogs-ingestion"]).unwrap();
    assert!(production.local_manifest.is_none());

    let smoke = Args::try_parse_from(["discogs-ingestion", "--local-manifest", "/fixtures/manifest.json"]).unwrap();
    assert_eq!(smoke.local_manifest, Some(std::path::PathBuf::from("/fixtures/manifest.json")));
}

#[test]
fn test_build_tracing_filter_debug() {
    let filter = build_tracing_filter("debug");
    assert_eq!(filter, "extractor=debug,discogs_ingestion=debug,lapin=info");
}

#[test]
fn test_build_tracing_filter_info() {
    let filter = build_tracing_filter("info");
    assert_eq!(filter, "extractor=info,discogs_ingestion=info,lapin=warn");
}

#[test]
fn test_build_tracing_filter_warn() {
    let filter = build_tracing_filter("warn");
    assert_eq!(filter, "extractor=warn,discogs_ingestion=warn,lapin=warn");
}

#[test]
fn test_build_tracing_filter_error() {
    let filter = build_tracing_filter("error");
    assert_eq!(filter, "extractor=error,discogs_ingestion=error,lapin=warn");
}

#[test]
fn test_build_tracing_filter_python_levels() {
    assert_eq!(build_tracing_filter("DEBUG"), "extractor=debug,discogs_ingestion=debug,lapin=info");
    assert_eq!(build_tracing_filter("INFO"), "extractor=info,discogs_ingestion=info,lapin=warn");
    assert_eq!(build_tracing_filter("WARNING"), "extractor=warn,discogs_ingestion=warn,lapin=warn");
    assert_eq!(build_tracing_filter("CRITICAL"), "extractor=error,discogs_ingestion=error,lapin=warn");
    assert_eq!(build_tracing_filter("INVALID"), "extractor=info,discogs_ingestion=info,lapin=warn");
    assert_eq!(build_tracing_filter(""), "extractor=info,discogs_ingestion=info,lapin=warn");
}

#[test]
fn test_binary_target_matches_crate_name() {
    // `BINARY_TARGET` must be this crate's module path root, or the filter silently drops main.rs.
    assert_eq!(BINARY_TARGET, module_path!().split("::").next().unwrap());
}

/// Captures formatted log output from a subscriber installed for one test.
#[derive(Clone, Default)]
struct LogCapture(Arc<std::sync::Mutex<Vec<u8>>>);

impl LogCapture {
    fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

impl std::io::Write for LogCapture {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogCapture {
    type Writer = LogCapture;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// A subscriber wired exactly as `main` wires it: the real `build_tracing_filter` output,
/// with ANSI off so the captured lines are plain text.
fn main_filtered_subscriber(log_level: &str, capture: &LogCapture) -> impl tracing::Subscriber + Send + Sync {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::new(build_tracing_filter(log_level)))
        .with_writer(capture.clone())
        .with_ansi(false)
        .finish()
}

#[test]
fn test_binary_crate_events_pass_configured_filter() {
    // Regression: the filter listed only `extractor=`, so every event from main.rs was dropped.
    let capture = LogCapture::default();
    let subscriber = main_filtered_subscriber("INFO", &capture);
    tracing::subscriber::with_default(subscriber, || {
        tracing::error!(target: BINARY_TARGET, "binary error event");
        tracing::info!(target: BINARY_TARGET, "binary info event");
        tracing::debug!(target: BINARY_TARGET, "binary debug event (below INFO)");
    });
    let out = capture.text();
    assert!(out.contains("binary error event"), "binary-crate error dropped by filter: {out}");
    assert!(out.contains("binary info event"), "binary-crate info at configured INFO dropped: {out}");
    assert!(!out.contains("binary debug event"), "binary-crate debug leaked above configured INFO: {out}");
}

#[tokio::test(start_paused = true)]
async fn test_failed_initial_run_emits_error_event_through_filter() {
    // The initial run's failure surfaces here as an Err; the helper must log it at ERROR and
    // announce the cooldown through the same filter, or the restart-loop backstop is invisible.
    let capture = LogCapture::default();
    let subscriber = main_filtered_subscriber("INFO", &capture);
    let _guard = tracing::subscriber::set_default(subscriber);

    let err = anyhow::anyhow!("initial Discogs run failed");
    let token = CancellationToken::new();
    report_extraction_failure(&err, cooldown(Some("60"), false, &token)).await;

    let out = capture.text();
    let failed = out.lines().find(|l| l.contains("discogs-ingestion failed")).unwrap_or_else(|| panic!("no failure event logged: {out}"));
    assert!(failed.contains("ERROR"), "failure event not at ERROR: {failed}");
    assert!(failed.contains("initial Discogs run failed"), "failure event lost its cause: {failed}");
    let sleep = out.lines().find(|l| l.contains("Sleeping 60s")).unwrap_or_else(|| panic!("cooldown sleep not logged: {out}"));
    assert!(sleep.contains("ERROR"), "cooldown event not at ERROR: {sleep}");
}

#[tokio::test(start_paused = true)]
async fn test_failure_event_logs_the_root_cause_not_only_the_outer_context() {
    // Regression (gm-discogs-ingestion-za3): the event printed only the outermost anyhow context,
    // so an unwritable data volume surfaced as a bare "Failed to download Discogs data" with the
    // actual "Permission denied" cause dropped. The whole chain must reach the log.
    let capture = LogCapture::default();
    let subscriber = main_filtered_subscriber("INFO", &capture);
    let _guard = tracing::subscriber::set_default(subscriber);

    let err = anyhow::Error::new(std::io::Error::from(std::io::ErrorKind::PermissionDenied))
        .context("Failed to stage local manifest input: discogs_20000101_releases.xml.gz")
        .context("Failed to download Discogs data");
    let token = CancellationToken::new();
    report_extraction_failure(&err, cooldown(Some("0"), false, &token)).await;

    let out = capture.text();
    let failed = out.lines().find(|l| l.contains("discogs-ingestion failed")).unwrap_or_else(|| panic!("no failure event logged: {out}"));
    assert!(failed.contains("Failed to download Discogs data"), "outer context missing: {failed}");
    assert!(failed.contains("Failed to stage local manifest input"), "middle context missing: {failed}");
    assert!(failed.contains("permission denied"), "root cause missing: {failed}");
}

#[tokio::test]
async fn test_setup_shutdown_handler() {
    let shutdown = setup_shutdown_handler();
    assert!(Arc::strong_count(&shutdown.notify) >= 1);
    assert!(!shutdown.token.is_cancelled(), "no signal yet, so no shutdown request");
}

#[test]
fn test_ascii_art_display_discogs() {
    print_ascii_art();
}

#[test]
fn test_startup_banner_message_reflects_repository() {
    assert_eq!(startup_banner_message(), "🚀 Starting GrooveMap discogs-ingestion");
}

#[test]
fn test_ascii_art_uses_repository_identity() {
    let banner = ascii_art();
    assert!(banner.contains("discogs-ingestion"));
    assert!(!banner.contains("rust-extractor"));
}

// ── failure-cooldown parser ───────────────────────────────────────────

#[test]
fn test_parse_failure_cooldown_default_when_missing() {
    assert_eq!(parse_failure_cooldown(None), DEFAULT_FAILURE_COOLDOWN_SECS);
}

#[test]
fn test_parse_failure_cooldown_default_when_garbage() {
    assert_eq!(parse_failure_cooldown(Some("not-a-number")), DEFAULT_FAILURE_COOLDOWN_SECS);
    assert_eq!(parse_failure_cooldown(Some("")), DEFAULT_FAILURE_COOLDOWN_SECS);
    assert_eq!(parse_failure_cooldown(Some("-1")), DEFAULT_FAILURE_COOLDOWN_SECS);
}

#[test]
fn test_parse_failure_cooldown_explicit_value() {
    assert_eq!(parse_failure_cooldown(Some("0")), 0);
    assert_eq!(parse_failure_cooldown(Some("1")), 1);
    assert_eq!(parse_failure_cooldown(Some("3600")), 3600);
}

#[tokio::test(start_paused = true)]
async fn test_apply_failure_cooldown_zero_returns_immediately() {
    // FAILURE_COOLDOWN_SECS=0 must not sleep at all — under start_paused this
    // would otherwise hang forever waiting on virtual time to advance.
    let start = tokio::time::Instant::now();
    let token = CancellationToken::new();
    apply_failure_cooldown(cooldown(Some("0"), false, &token)).await;
    assert!(start.elapsed() < std::time::Duration::from_millis(5));
}

#[tokio::test(start_paused = true)]
async fn test_apply_failure_cooldown_advances_virtual_clock() {
    // Verify a non-zero value actually requests a sleep of that duration.
    let start = tokio::time::Instant::now();
    let token = CancellationToken::new();
    apply_failure_cooldown(cooldown(Some("60"), false, &token)).await;
    let elapsed = start.elapsed();
    assert!(elapsed >= std::time::Duration::from_secs(60), "expected ≥60s virtual sleep, got {:?}", elapsed);
}

fn cooldown<'a>(env_value: Option<&'a str>, one_shot: bool, shutdown: &'a CancellationToken) -> FailureCooldown<'a> {
    FailureCooldown { env_value, one_shot, shutdown }
}

// ── failure cooldown vs. shutdown (gm-discogs-ingestion-kjy) ─────────

#[tokio::test(start_paused = true)]
async fn test_failure_cooldown_ends_when_shutdown_is_requested_mid_sleep() {
    // Regression: the cooldown was a plain sleep, so a SIGTERM/Ctrl+C during it was logged and
    // ignored for the full 600s, and a container stop always ended in SIGKILL.
    let token = CancellationToken::new();
    let signal = token.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        signal.cancel();
    });

    let start = tokio::time::Instant::now();
    apply_failure_cooldown(cooldown(Some("600"), false, &token)).await;
    let elapsed = start.elapsed();
    assert!(elapsed >= std::time::Duration::from_secs(5), "cooldown ended before the signal: {elapsed:?}");
    assert!(elapsed < std::time::Duration::from_secs(6), "cooldown ignored the shutdown request: slept {elapsed:?}");
}

#[tokio::test(start_paused = true)]
async fn test_failure_cooldown_skipped_when_shutdown_was_already_requested() {
    // A signal that arrived before the failure (nothing was waiting for it then) must still stop
    // the cooldown from starting.
    let capture = LogCapture::default();
    let _guard = tracing::subscriber::set_default(main_filtered_subscriber("INFO", &capture));
    let token = CancellationToken::new();
    token.cancel();

    let start = tokio::time::Instant::now();
    apply_failure_cooldown(cooldown(Some("600"), false, &token)).await;
    assert!(start.elapsed() < std::time::Duration::from_secs(1), "slept {:?} after shutdown was requested", start.elapsed());
    let out = capture.text();
    assert!(!out.contains("Sleeping"), "announced a cooldown it must not take: {out}");
    assert!(out.contains("without the failure cooldown"), "skip not logged: {out}");
}

#[tokio::test(start_paused = true)]
async fn test_failure_cooldown_skipped_for_one_shot_local_manifest_run() {
    // A --local-manifest run is one-shot and never restarted by a supervisor, so the restart-loop
    // backstop has nothing to protect: a failed smoke must give the prompt back at once.
    let capture = LogCapture::default();
    let _guard = tracing::subscriber::set_default(main_filtered_subscriber("INFO", &capture));
    let token = CancellationToken::new();

    let start = tokio::time::Instant::now();
    apply_failure_cooldown(cooldown(None, true, &token)).await;
    apply_failure_cooldown(cooldown(Some("600"), true, &token)).await;
    assert!(start.elapsed() < std::time::Duration::from_secs(1), "one-shot run slept {:?}", start.elapsed());
    let out = capture.text();
    assert!(!out.contains("Sleeping"), "one-shot run announced a cooldown: {out}");
    assert!(out.contains("One-shot --local-manifest run"), "skip not logged: {out}");
}

// ── signal relay ──────────────────────────────────────────────────────

#[tokio::test]
async fn test_first_signal_requests_shutdown_durably_and_wakes_waiters() {
    let notify = Arc::new(tokio::sync::Notify::new());
    let token = CancellationToken::new();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();

    // Created before the signal, so notify_waiters() must complete it.
    let registered = notify.clone().notified_owned();
    let waiter = tokio::spawn(registered);
    let relay = {
        let (notify, token) = (notify.clone(), token.clone());
        tokio::spawn(async move { relay_shutdown_signals(&mut rx, &notify, &token).await })
    };

    tx.send(ShutdownSignal::Terminate).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), waiter).await.expect("parked waiter not woken").unwrap();
    // The old handler only called notify_waiters(): code that looked AFTER the signal (the
    // failure cooldown) never saw it. The token keeps the request.
    assert!(token.is_cancelled(), "first signal did not record the shutdown request");
    tokio::time::timeout(std::time::Duration::from_secs(5), token.cancelled()).await.expect("late waiter missed the signal");
    assert!(!relay.is_finished(), "relay stopped listening after the first signal");
    drop(tx);
    assert_eq!(relay.await.unwrap(), None, "a closed signal source is not a second signal");
}

#[tokio::test]
async fn test_second_signal_is_returned_for_an_immediate_exit() {
    // Regression: after the first signal the handler task ended while tokio's handler stayed
    // installed, so a second SIGTERM or Ctrl+C was swallowed and only SIGKILL stopped the process.
    let notify = tokio::sync::Notify::new();
    let token = CancellationToken::new();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    tx.send(ShutdownSignal::Terminate).unwrap();
    tx.send(ShutdownSignal::Interrupt).unwrap();

    let second = tokio::time::timeout(std::time::Duration::from_secs(5), relay_shutdown_signals(&mut rx, &notify, &token))
        .await
        .expect("second signal not acted on");
    assert_eq!(second, Some(ShutdownSignal::Interrupt));
    assert!(token.is_cancelled());
}

#[test]
fn test_forced_exit_codes_follow_the_signal_convention() {
    assert_eq!(ShutdownSignal::Interrupt.exit_code(), 128 + 2);
    assert_eq!(ShutdownSignal::Terminate.exit_code(), 128 + 15);
    assert_eq!(ShutdownSignal::Terminate.name(), "SIGTERM");
}
