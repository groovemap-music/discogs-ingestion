//! End to end: the real binary, a real failure, real signals (gm-discogs-ingestion-kjy).
//!
//! A failed run used to sleep a 600s cooldown that no signal could interrupt: the process logged
//! "Received SIGTERM" and kept running, and a second SIGTERM or Ctrl+C did nothing, so only
//! SIGKILL got the terminal back. These tests replay that with the shipped binary. Neither needs
//! a network or a broker: each run fails before it would open either.
#![cfg(unix)]

use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc::{Receiver, RecvTimeoutError, channel};
use std::time::{Duration, Instant};

const BINARY: &str = env!("CARGO_BIN_EXE_discogs-ingestion");
const STARTUP_LIMIT: Duration = Duration::from_secs(60);
/// Far below the 600s cooldown, so passing means the cooldown was cut short or skipped.
const EXIT_LIMIT: Duration = Duration::from_secs(20);

/// The service with a clean environment: nothing inherited (an OTLP endpoint, `LOCAL_MANIFEST`,
/// a short `FAILURE_COOLDOWN_SECS`) can change what the test exercises.
fn service(data: &Path) -> Command {
    let mut cmd = Command::new(BINARY);
    cmd.env_clear()
        .env("DISCOGS_ROOT", data)
        .env("HEALTH_PORT", "0")
        .env("RABBITMQ_HOST", "127.0.0.1")
        .env("LOG_LEVEL", "INFO")
        .env("FAILURE_COOLDOWN_SECS", "600")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    cmd
}

/// A running service whose combined output is read line by line on background threads.
struct Running {
    child: Child,
    lines: Receiver<String>,
    seen: Vec<String>,
}

impl Running {
    fn start(mut cmd: Command) -> Self {
        let mut child = cmd.spawn().expect("failed to start discogs-ingestion");
        let (tx, lines) = channel();
        let stdout = child.stdout.take().unwrap();
        let stderr = child.stderr.take().unwrap();
        let tx_err = tx.clone();
        std::thread::spawn(move || BufReader::new(stdout).lines().map_while(Result::ok).for_each(|l| drop(tx.send(l))));
        std::thread::spawn(move || BufReader::new(stderr).lines().map_while(Result::ok).for_each(|l| drop(tx_err.send(l))));
        Self { child, lines, seen: Vec::new() }
    }

    fn log(&self) -> String {
        self.seen.join("\n")
    }

    /// Wait for a log line containing `needle`.
    fn wait_for_line(&mut self, needle: &str) {
        let deadline = Instant::now() + STARTUP_LIMIT;
        loop {
            match self.lines.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
                Ok(line) => {
                    let hit = line.contains(needle);
                    self.seen.push(line);
                    if hit {
                        return;
                    }
                }
                Err(RecvTimeoutError::Timeout | RecvTimeoutError::Disconnected) => {
                    let _ = self.child.kill();
                    panic!("never logged {needle:?}:\n{}", self.log());
                }
            }
        }
    }

    fn signal(&self, name: &str) {
        let status = Command::new("kill").arg(format!("-{name}")).arg(self.child.id().to_string()).status().expect("failed to run kill");
        assert!(status.success(), "kill -{name} failed");
    }

    /// Wait for the process to exit, killing it (and failing) if it outlives `EXIT_LIMIT`.
    fn wait_for_exit(&mut self) -> ExitStatus {
        let deadline = Instant::now() + EXIT_LIMIT;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                // The pipes close at exit; collect the tail of the output for the assertions.
                while let Ok(line) = self.lines.recv_timeout(Duration::from_secs(2)) {
                    self.seen.push(line);
                }
                return status;
            }
            if Instant::now() >= deadline {
                let _ = self.child.kill();
                let _ = self.child.wait();
                panic!("still running {EXIT_LIMIT:?} after it should have exited (it needed SIGKILL):\n{}", self.log());
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// A data directory where `.discogs_metadata.json` is a directory, so the downloader fails to
/// read it and the initial run fails before any network access.
fn failing_data_root() -> tempfile::TempDir {
    let data = tempfile::tempdir().unwrap();
    std::fs::create_dir(data.path().join(".discogs_metadata.json")).unwrap();
    data
}

#[test]
fn sigterm_during_the_failure_cooldown_stops_the_process() {
    let data = failing_data_root();
    let mut run = Running::start(service(data.path()));
    run.wait_for_line("Sleeping 600s before exiting");

    run.signal("TERM");
    let status = run.wait_for_exit();

    assert_eq!(status.code(), Some(1), "a failed run still exits 1 when stopped:\n{}", run.log());
    assert!(run.log().contains("cutting the failure cooldown short"), "cooldown end not logged:\n{}", run.log());
}

#[test]
fn ctrl_c_during_the_failure_cooldown_stops_the_process() {
    let data = failing_data_root();
    let mut run = Running::start(service(data.path()));
    run.wait_for_line("Sleeping 600s before exiting");

    run.signal("INT");
    let status = run.wait_for_exit();

    assert_eq!(status.code(), Some(1), "{}", run.log());
}

#[test]
fn failed_local_manifest_run_exits_without_the_cooldown() {
    let data = tempfile::tempdir().unwrap();
    let mut cmd = service(data.path());
    cmd.arg("--local-manifest").arg(data.path().join("missing-manifest.json"));
    let mut run = Running::start(cmd);

    let status = run.wait_for_exit();

    assert_eq!(status.code(), Some(1), "{}", run.log());
    let log = run.log();
    assert!(log.contains("Local manifest does not exist"), "did not fail the way the test intends:\n{log}");
    assert!(!log.contains("Sleeping"), "a one-shot run took the failure cooldown:\n{log}");
}
