//! Discogs-owned acquisition, XML transformation, and orchestration.
//!
//! The public operations are the provider capability consumed by the binary
//! composition root. Dependencies point inward to the provider-neutral runtime.

pub mod companies;
pub mod downloader;
pub mod high_water;
pub mod identifiers;
pub mod local_manifest;
pub mod media;
pub mod normalize;
pub mod parser;
pub mod retention;
pub mod rules;
pub mod utf8;

use anyhow::{Context, Result};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;
use tokio::sync::{RwLock, mpsc};
use tokio::time::{Duration, sleep};
use tracing::{Instrument, debug, error, info, warn};

use crate::config::ExtractorConfig;
use crate::message_queue::{ExtractionSkips, FileSkips, MessagePublisher};
use crate::runtime::{
    BatcherConfig, CheckSchedule, ExtractionStatus, ExtractorState, MessageQueueFactory, initial_run_outcome, message_batcher, message_publisher,
    progress_reporter, reset_status_after_failed_check, spawn_shutdown_flag_monitor, until_shutdown, wait_for_trigger,
};
use crate::state_marker::{PhaseStatus, ProcessingDecision, StateMarker};
use crate::telemetry;
use crate::types::{DataMessage, DataType, ExtractionProgress, calculate_content_hash};

use crate::state_marker::CheckedCounts;

use self::downloader::{DataSource, Downloader};
use self::parser::{PARSER_VERSION, ParseSummary, XmlParser, is_file_defect};
use self::rules::{CompiledRulesConfig, FlaggedRecordWriter, QualityReport, Severity, apply_filters, evaluate_rules, should_skip_record};

/// What started a run, beyond the dump it reads.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RunRequest {
    /// Start the version over with a fresh state marker.
    pub force_reprocess: bool,
    /// An operator asked for this run (`POST /trigger`). Every file it processes is read in
    /// full again, even one whose bytes a recorded check refused.
    pub operator_triggered: bool,
}

#[allow(clippy::too_many_arguments)]
pub async fn process_discogs_data(
    config: Arc<ExtractorConfig>,
    state: Arc<RwLock<ExtractorState>>,
    shutdown: Arc<tokio::sync::Notify>,
    shutdown_flag: Arc<AtomicBool>,
    force_reprocess: bool,
    downloader: &mut dyn DataSource,
    mq_factory: Arc<dyn MessageQueueFactory>,
    compiled_rules: Option<Arc<CompiledRulesConfig>>,
) -> Result<bool> {
    let request = RunRequest { force_reprocess, operator_triggered: false };
    process_discogs_run(config, state, shutdown, shutdown_flag, request, downloader, mq_factory, compiled_rules).await
}

/// [`process_discogs_data`], for a run started as `request` describes.
#[allow(clippy::too_many_arguments)]
pub async fn process_discogs_run(
    config: Arc<ExtractorConfig>,
    state: Arc<RwLock<ExtractorState>>,
    shutdown: Arc<tokio::sync::Notify>,
    // Pollable shutdown flag (set by the loop's monitor task on SIGTERM/SIGINT). Checked between
    // files so a signal delivered mid-run stops starting new files instead of being lost.
    shutdown_flag: Arc<AtomicBool>,
    request: RunRequest,
    downloader: &mut dyn DataSource,
    mq_factory: Arc<dyn MessageQueueFactory>,
    compiled_rules: Option<Arc<CompiledRulesConfig>>,
) -> Result<bool> {
    let force_reprocess = request.force_reprocess;
    // Record extraction start time for consumer cleanup coordination
    let extraction_started_at = chrono::Utc::now();

    // Never begin a new run (status Running, dump listing,
    // multi-GB downloads) when shutdown has already been requested.
    if shutdown_flag.load(Ordering::SeqCst) {
        info!("🛑 Shutdown requested, not starting Discogs extraction");
        return Ok(false);
    }

    // Reset progress for new run
    {
        let mut s = state.write().await;
        s.extraction_progress = ExtractionProgress::default();
        s.last_extraction_time.clear();
        s.completed_files.clear();
        s.active_connections.clear();
        s.error_count = 0;
        s.malformed_records = ExtractionProgress::default();
        s.empty_records = ExtractionProgress::default();
        s.records_without_id = ExtractionProgress::default();
        s.records_with_replaced_bytes = ExtractionProgress::default();
        s.checking_files.clear();
        s.refused_files.clear();
        s.extraction_status = ExtractionStatus::Running;
    }

    // Get file list to determine version
    let Some(listed) = until_shutdown(&shutdown_flag, downloader.list_dump_files()).await else {
        info!("🛑 Shutdown requested while listing the dumps, stopping before anything is downloaded");
        return Ok(false);
    };
    let available_files = listed.context("Failed to list dump files")?;
    let latest_files = downloader.get_latest_monthly_files(&available_files)?;

    if latest_files.is_empty() {
        // Nothing to process is a failed check, never a success: a source that yields no
        // files has stopped delivering (for the public listing, the page markup changed).
        error!("❌ No data files found: the source listed no complete dump set");
        let mut s = state.write().await;
        s.extraction_status = ExtractionStatus::Failed;
        return Err(anyhow::anyhow!("No complete Discogs dump set found: the source listed no data files"));
    }

    // Extract version from first filename
    // `latest_files[0].name` is a path scraped from the Discogs data page — operator-controlled, not user input.
    let first_filename = Path::new(&latest_files[0].name) // nosemgrep: rust.actix.path-traversal.tainted-path.tainted-path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| anyhow::anyhow!("Invalid filename"))?;
    let version = extract_version_from_filename(first_filename).ok_or_else(|| anyhow::anyhow!("Could not extract version from filename"))?;

    info!("📋 Detected Discogs data version: {}", version);

    // Never go back to an older dump. The source offers an older version than one already
    // started when the newest version's listing is briefly unreadable or short of files;
    // processing it would publish that older dump as the current one, and its
    // extraction_complete would make consumers purge everything the newer dump added. The
    // check fails instead, so the loop retries it with backoff and resumes the newer version
    // once it is listed again. Only an explicit DISCOGS_RELOAD_VERSION goes back on purpose.
    if let Err(e) = refuse_older_version(&config, &version).await {
        error!("❌ {:#}", e);
        state.write().await.extraction_status = ExtractionStatus::Failed;
        return Err(e);
    }

    // Load or create state marker
    let marker_path = StateMarker::file_path(&config.discogs_root, &version);
    let mut state_marker = if force_reprocess {
        info!("🔄 Force reprocess requested, creating new state marker");
        StateMarker::new(version.clone())
    } else {
        StateMarker::load(&marker_path).await?.unwrap_or_else(|| StateMarker::new(version.clone()))
    };

    // An operator's trigger reads every file again, including one a recorded check refused:
    // the operator may have fixed what the check could not see, and it is the way to make a
    // parser change that keeps its release number read a refused file again.
    if request.operator_triggered {
        let forgotten = state_marker.forget_file_checks();
        if forgotten > 0 {
            info!("🔄 Triggered run: forgetting {} recorded file check(s), so every file is read in full again", forgotten);
        }
    }

    // Check what to do based on state marker
    let decision = state_marker.should_process();

    // A completed marker only covers the files it processed. When this run brings a file of
    // the same version that the marker has not completed (one-shot manifest runs for the four
    // types share one data directory and one version), reopen the marker and process just that
    // file instead of skipping the whole version. A true re-run of processed files still skips.
    //
    // The marker keys files by base name, while a listing names them by their full key
    // (`data/2026/discogs_...`), so the comparison is on base names: comparing the full keys
    // made every completed version look unprocessed, and every restart and check hashed all
    // four dumps again and re-sent extraction_complete.
    let decision = if decision == ProcessingDecision::Skip {
        let candidates: Vec<String> = latest_files.iter().map(|f| base_name(&f.name).to_string()).filter(|name| !name.contains("CHECKSUM")).collect();
        if state_marker.has_unprocessed_file(&candidates) {
            info!("🔄 Version {} is complete for its earlier files but has unprocessed input, will process it", version);
            state_marker.reopen_for_new_files();
            ProcessingDecision::Continue
        } else {
            // Discogs can re-upload a file under the same version. Its published checksum then
            // differs from the one of the bytes this version was processed from, and only then
            // is the version reopened: the download pass re-downloads that file, which drops
            // its processed status, and the file is processed and announced again. Nothing on
            // disk is hashed to find out, only the small CHECKSUM file is fetched.
            let Some(published) = until_shutdown(&shutdown_flag, downloader.published_checksums(&available_files, &latest_files)).await else {
                info!("🛑 Shutdown requested while reading the published checksums, stopping");
                return Ok(false);
            };
            let published = published.with_context(|| {
                format!("Version {version} is complete, but its published CHECKSUM could not be read to rule out a re-uploaded file")
            })?;
            let reuploaded = published.map(|published| reuploaded_files(&state_marker, &published, &candidates)).unwrap_or_default();
            if reuploaded.is_empty() {
                decision
            } else {
                warn!(
                    "⚠️ Version {} was re-uploaded since it was processed ({}), will process the changed files again",
                    version,
                    reuploaded.join(", ")
                );
                state_marker.reopen_for_new_files();
                ProcessingDecision::Continue
            }
        }
    } else {
        decision
    };

    match decision {
        ProcessingDecision::Skip => {
            info!("✅ Version {} already processed, skipping", version);
            apply_retention(&config, &version).await;
            let mut s = state.write().await;
            s.extraction_status = ExtractionStatus::Completed;
            return Ok(true);
        }
        ProcessingDecision::Reprocess => {
            // Safe to discard the marker: should_process() only returns Reprocess when no
            // file has finished processing (otherwise it returns Continue, so an
            // interrupted download-verification pass cannot wipe processing progress).
            warn!("⚠️ Will re-download and re-process version {}", version);
            state_marker = StateMarker::new(version.clone());
        }
        ProcessingDecision::Continue => {
            info!("🔄 Will continue processing version {}", version);
        }
    }

    // Pass state marker to downloader for tracking download progress
    downloader.set_state_marker(state_marker, marker_path.clone());

    // Download latest data (this will now track timestamps properly)
    let Some(downloaded) = until_shutdown(&shutdown_flag, downloader.download_discogs_data()).await else {
        info!("🛑 Shutdown requested during the download, stopping; the next start resumes it");
        return Ok(false);
    };
    let data_files = downloaded.context("Failed to download Discogs data")?;

    // Get state marker back from downloader
    let mut state_marker = downloader.take_state_marker().ok_or_else(|| anyhow::anyhow!("State marker missing after download"))?;

    // Filter out checksum files
    let data_files: Vec<_> = data_files.into_iter().filter(|f| !f.contains("CHECKSUM")).collect();

    if data_files.is_empty() {
        warn!("⚠️ No data files to process");
        let mut s = state.write().await;
        s.extraction_status = ExtractionStatus::Completed;
        return Ok(true);
    }

    // Start processing phase
    if state_marker.processing_phase.status == PhaseStatus::Pending {
        state_marker.start_processing(data_files.len());
        state_marker.save(&marker_path).await?;
        info!("🚀 Starting processing phase: {} total files", data_files.len());
    } else if state_marker.processing_phase.status == PhaseStatus::InProgress {
        // Resume: update total count but do not reset progress counters
        state_marker.processing_phase.files_total = data_files.len();
        state_marker.save(&marker_path).await?;
        info!("🔄 Resuming processing phase: {} total files, {} already completed", data_files.len(), state_marker.processing_phase.files_processed);

        // Rehydrate the per-run progress counters from the persisted per-file progress so the
        // /health endpoint reports true totals for types already completed before the crash.
        // Those files are skipped (pending_files) and never re-incremented this run, so without
        // this they would surface as 0 on the dashboard.
        {
            let mut s = state.write().await;
            for (file_name, file_state) in &state_marker.processing_phase.progress_by_file {
                if file_state.status == PhaseStatus::Completed
                    && let Some(dt) = extract_data_type(file_name)
                {
                    s.extraction_progress.add(dt, file_state.records_extracted);
                    s.malformed_records.add(dt, file_state.malformed_records);
                }
            }
        }
    }

    // Records that earlier runs of this version already extracted (rehydrated above). The final
    // statistics count only what this run extracted.
    let carried_records = state.read().await.extraction_progress.total();

    // Use the ORIGINAL processing start time persisted in the state marker for the
    // extraction_complete signal — NOT this (possibly resumed) process's start time.
    // On a resumed run, files already completed in an earlier session are not re-sent,
    // so their rows retain updated_at from that earlier session. Broadcasting the
    // resumed process's now() would make the downstream stale-row purge delete every
    // row written before the restart (mass data loss). start_processing() sets this on
    // the first run and it is preserved (never reset) across InProgress resumes.
    let processing_started_at = state_marker.processing_phase.started_at.unwrap_or(extraction_started_at);

    // Get list of files that still need processing
    let pending_files = state_marker.pending_files(&data_files);

    if pending_files.is_empty() {
        info!("✅ All files already processed");

        // Tracks whether this path still owes a successful extraction_complete
        // broadcast. Stays true when there is nothing to send (the version is
        // already fully Completed from an earlier cycle).
        let mut broadcast_ok = true;

        // Only send extraction_complete on the first completion, not on
        // subsequent periodic checks where the version is already complete.
        if state_marker.summary.overall_status != PhaseStatus::Completed {
            // Mark processing (files are genuinely all done) but NOT extraction yet —
            // extraction is only "complete" once the extraction_complete broadcast lands.
            // Committing the marker fully Completed here (before the AMQP send) is a
            // split-commit ordering bug: a single AMQP failure would flip the marker to
            // Completed, every later cycle would Skip, and the completion signal would be
            // lost forever. Mirror the normal completion path: send first, finalize on
            // success, and on failure leave overall_status non-Completed so the next
            // cycle re-enters via Continue and retries.
            state_marker.complete_processing();
            state_marker.save(&marker_path).await?;

            // Build the counts from the persisted per-file progress, keyed by data type name
            // (e.g., "artists") — consistent with the normal completion path.
            let data_types = extracted_data_types(&data_files);
            let mut sent = false;
            match completion_counts(&state_marker, &data_types) {
                Err(e) => error!("❌ Not sending extraction_complete: {:#}", e),
                Ok(counts) => match mq_factory.create(&config.amqp_connection, &config.discogs_exchange_prefix).await {
                    Ok(mq) => {
                        match mq
                            .send_extraction_complete(
                                &version,
                                processing_started_at,
                                counts.records,
                                ExtractionSkips { lines: counts.skipped_lines, rules: counts.rule_skipped },
                                &data_types,
                            )
                            .await
                        {
                            Ok(_) => sent = true,
                            Err(e) => error!("❌ Failed to send extraction_complete message: {:#}", e),
                        }
                        let _ = mq.close().await;
                    }
                    Err(e) => {
                        error!("❌ Failed to connect to AMQP for extraction_complete: {:#}", e);
                    }
                },
            }

            if sent {
                // Broadcast succeeded — now it is safe to durably mark extraction complete.
                state_marker.complete_extraction();
                state_marker.save(&marker_path).await?;
            } else {
                // Leave overall_status non-Completed so should_process() returns Continue and
                // the next cycle retries the broadcast instead of Skipping forever.
                error!("❌ extraction_complete not sent — leaving version incomplete to retry on next cycle");
                // ...and report the failure out of band too. Reporting Ok(true)/Completed
                // here deferred the retry to the next PERIODIC_CHECK_DAYS sleep (15 days by
                // default) while the health endpoint, dashboard, and logs all claimed
                // success. The normal completion path treats the identical failure as a
                // failure, which escalates to the cooldown-restart on the initial run and
                // retries within minutes.
                broadcast_ok = false;
            }
        }

        if broadcast_ok {
            apply_retention(&config, &version).await;
        }
        let mut s = state.write().await;
        s.extraction_status = if broadcast_ok {
            ExtractionStatus::Completed
        } else {
            ExtractionStatus::Failed
        };
        return Ok(broadcast_ok);
    }

    info!("📋 Files to process: total={}, pending={}, completed={}", data_files.len(), pending_files.len(), data_files.len() - pending_files.len());

    debug!("📋 Pending files list: {:?}", pending_files);

    // Process files concurrently
    let semaphore = Arc::new(tokio::sync::Semaphore::new(config.max_workers)); // Limit concurrent files
    let mut tasks = Vec::new();
    let state_marker_arc = Arc::new(tokio::sync::Mutex::new(state_marker));
    let declared_counts: HashMap<String, u64> = pending_files
        .iter()
        .filter_map(|file| downloader.declared_record_count(file).map(|count| (file.clone(), count)))
        .collect();

    for (idx, file) in pending_files.iter().enumerate() {
        debug!("📋 Spawning task {} for file: {}", idx, file);
        let file = file.clone(); // Clone the filename string
        let config = config.clone();
        let state = state.clone();
        let semaphore = semaphore.clone();
        let marker_path = marker_path.clone();
        let state_marker_arc = state_marker_arc.clone();
        let mq_factory = mq_factory.clone();
        let compiled_rules = compiled_rules.clone();
        let shutdown_flag = shutdown_flag.clone();
        let declared = declared_counts.get(&file).copied();
        let check_shutdown = shutdown_flag.clone();

        let task: tokio::task::JoinHandle<Result<()>> = tokio::spawn(async move {
            let _permit = semaphore.acquire().await?;
            // Graceful shutdown: stop starting new files once a SIGTERM/SIGINT arrives. Files
            // already past this guard run to completion; skipped files never call
            // start_file_processing, so they stay pending in the state marker and a restart
            // resumes them.
            if shutdown_flag.load(Ordering::SeqCst) {
                info!("🛑 Shutdown requested — skipping not-yet-started file: {}", file);
                telemetry::record_file_outcome(telemetry::FileOutcome::Skipped);
                return Ok(());
            }
            let mq = mq_factory
                .create(&config.amqp_connection, &config.discogs_exchange_prefix)
                .await
                .context("Failed to connect to message queue")?;

            let expectations = FileExpectations { declared_records: declared, shutdown_flag: Some(check_shutdown) };
            process_file(&file, config, state, state_marker_arc.clone(), marker_path.clone(), mq, compiled_rules, expectations).await?;

            info!("✅ Completed processing: {}", file);
            Ok(())
        });

        tasks.push(task);
    }

    info!("📋 Spawned {} tasks for processing", tasks.len());

    // Start progress reporter
    let reporter_state = state.clone();
    let reporter_shutdown = shutdown.clone();
    let reporter = tokio::spawn(async move {
        progress_reporter(reporter_state, reporter_shutdown).await;
    });

    // Wait for all tasks
    let mut success = true;
    let mut failed_files: Vec<String> = Vec::new();
    for (i, task) in tasks.into_iter().enumerate() {
        let file = pending_files.get(i).cloned().unwrap_or_else(|| format!("task {i}"));
        match task.await {
            Ok(Ok(_)) => {}
            Ok(Err(e)) => {
                error!("❌ File processing failed: {:#}", e);
                failed_files.push(file);
                success = false;
            }
            Err(e) => {
                error!("❌ Task {} panicked: {:#}", i, e);
                failed_files.push(file);
                success = false;
            }
        }
    }

    reporter.abort();

    // A shutdown signal delivered mid-run is a graceful stop, not a processing failure: in-flight
    // files (already past the per-task guard) finish, but files skipped by that guard stay pending.
    // Fold it into `success` so the completion/broadcast/status logic below does NOT finalize the
    // run — while logging it as a shutdown rather than an error.
    let shutdown_requested = shutdown_flag.load(Ordering::SeqCst);
    if shutdown_requested {
        warn!("🛑 Shutdown requested during Discogs processing — saving progress for resume, not finalizing this run");
        success = false;
    }

    // Only mark processing as complete if all tasks succeeded
    {
        let mut state_marker = state_marker_arc.lock().await;
        if success {
            state_marker.complete_processing();
            // Don't mark extraction complete yet — wait until extraction_complete is sent
            state_marker.save(&marker_path).await?;
            info!("✅ Processing phase completed: version {}", state_marker.current_version);
        } else {
            // Save current progress without marking complete — allows restart to resume
            state_marker.save(&marker_path).await?;
            if shutdown_requested {
                info!("🛑 Processing interrupted by shutdown — progress saved for resume, not marking complete");
            } else {
                error!("❌ Processing phase finished with errors — not marking complete");
            }
        }
    } // Drop state_marker lock before re-acquiring below

    // Log completion and send extraction_complete only if all tasks succeeded
    {
        let s = state.read().await;
        if success {
            // Build per-type record counts from the PERSISTED per-file progress, NOT the
            // per-run ExtractionProgress. That counter is reset at the top of every
            // process_discogs_data call and only tallies files processed in THIS run, so
            // after a crash-and-resume the types completed in an earlier session (skipped
            // via pending_files) would report 0. progress_by_file holds the true totals for
            // every completed file — matching the all-files-already-processed early path.
            drop(s); // Release read lock before locking the state marker / async MQ operations
            let data_types = extracted_data_types(&data_files);
            let counts = completion_counts(&*state_marker_arc.lock().await, &data_types);

            // Send extraction_complete to all consumer queues
            match counts {
                Err(e) => {
                    error!("❌ Not sending extraction_complete: {:#}", e);
                    success = false;
                }
                Ok(counts) => match mq_factory.create(&config.amqp_connection, &config.discogs_exchange_prefix).await {
                    Ok(mq) => {
                        if let Err(e) = mq
                            .send_extraction_complete(
                                &version,
                                processing_started_at,
                                counts.records,
                                ExtractionSkips { lines: counts.skipped_lines, rules: counts.rule_skipped },
                                &data_types,
                            )
                            .await
                        {
                            error!("❌ Failed to send extraction_complete message: {:#}", e);
                            success = false;
                        }
                        let _ = mq.close().await;
                    }
                    Err(e) => {
                        error!("❌ Failed to connect to AMQP for extraction_complete: {:#}", e);
                        success = false;
                    }
                },
            }
        } else {
            drop(s);
            if shutdown_requested {
                info!("🛑 Skipping extraction_complete broadcast — shutdown in progress");
            } else {
                error!("❌ Skipping extraction_complete broadcast — processing had failures");
            }
        }
    }

    // Summarise only now: a failed extraction_complete broadcast above also flips `success`.
    {
        let s = state.read().await;
        log_run_summary(
            success,
            shutdown_requested,
            &failed_files,
            &s.completed_files,
            s.extraction_progress.total().saturating_sub(carried_records),
        );
    }

    // Mark extraction complete in state marker only after extraction_complete was sent
    if success {
        let mut sm = state_marker_arc.lock().await;
        sm.complete_extraction();
        sm.save(&marker_path).await?;
        drop(sm);
        apply_retention(&config, &version).await;
    }

    // Update extraction status based on result
    {
        let mut s = state.write().await;
        s.extraction_status = if success { ExtractionStatus::Completed } else { ExtractionStatus::Failed };
    }

    Ok(success)
}

/// Names joined for a log line, sorted, or `none` when empty (a bare `{}` reads as a bug).
fn describe_files<'a>(files: impl IntoIterator<Item = &'a String>) -> String {
    let mut names: Vec<&str> = files.into_iter().map(String::as_str).collect();
    names.sort_unstable();
    if names.is_empty() { "none".to_string() } else { names.join(", ") }
}

/// End-of-processing summary. The success lines are logged only for a run that succeeded; a
/// failed or interrupted run logs one error/warn summary instead, so the log tail never claims
/// completion right after errors.
fn log_run_summary(success: bool, shutdown_requested: bool, failed_files: &[String], finished: &HashSet<String>, records: u64) {
    if success {
        info!("🎉 All processing complete! Finished files: {}", describe_files(finished));
        info!("📊 Final statistics: {} records extracted in this run", records);
    } else if shutdown_requested {
        warn!("🛑 Run interrupted: finished files: {}; records extracted so far: {}", describe_files(finished), records);
    } else {
        error!(
            "❌ Run failed: failed files: {}; finished files: {}; records extracted so far: {}",
            describe_files(failed_files),
            describe_files(finished),
            records
        );
    }
}

/// The file name part of a listing key such as `data/2026/discogs_20260101_artists.xml.gz`.
fn base_name(name: &str) -> &str {
    Path::new(name).file_name().and_then(|n| n.to_str()).unwrap_or(name)
}

/// Fail when `version` is older than the newest version `DISCOGS_ROOT` ever started, unless it
/// is the version `DISCOGS_RELOAD_VERSION` names. Otherwise record `version` as started, so the
/// mark holds even after retention deletes every file that names it.
async fn refuse_older_version(config: &ExtractorConfig, version: &str) -> Result<()> {
    if let Some(newest) = high_water::newest_started(&config.discogs_root).await?
        && version < newest.as_str()
    {
        if config.reload_version.as_deref() == Some(version) {
            warn!("⚠️ Reloading Discogs version {} on purpose (DISCOGS_RELOAD_VERSION), although version {} was already started", version, newest);
        } else {
            anyhow::bail!(
                "Refusing to process Discogs version {version}: version {newest} was already started in {}, and publishing an older dump \
                 would replace the newer one downstream. The listing probably lacks version {newest} for now; the check is retried. \
                 To reload {version} on purpose, set DISCOGS_RELOAD_VERSION={version}",
                config.discogs_root.display()
            );
        }
    }
    high_water::record_started(&config.discogs_root, version).await
}

/// The files among `files` whose published checksum differs from the checksum of the bytes the
/// marker processed them from. A file with no recorded checksum (a marker older than the
/// provenance fields) cannot be compared and is not counted.
fn reuploaded_files(marker: &StateMarker, published: &HashMap<String, String>, files: &[String]) -> Vec<String> {
    let mut changed = Vec::new();
    for file in files {
        let processed_from = marker
            .processing_phase
            .progress_by_file
            .get(file)
            .and_then(|status| status.source_checksum.clone())
            .or_else(|| marker.download_phase.downloads_by_file.get(file).and_then(|status| status.checksum.clone()));
        match (processed_from, published.get(file)) {
            (Some(processed), Some(published)) if !processed.eq_ignore_ascii_case(published) => changed.push(file.clone()),
            (None, Some(_)) => warn!("⚠️ No checksum is recorded for {} in the state marker, so a re-upload of it cannot be detected", file),
            _ => {}
        }
    }
    changed
}

/// Delete dump versions older than the newest `DISCOGS_KEEP_VERSIONS` complete ones. A failure
/// is logged and never fails the extraction: the data was already published.
async fn apply_retention(config: &ExtractorConfig, version: &str) {
    if let Err(e) = retention::prune_old_versions(&config.discogs_root, config.keep_versions, version).await {
        warn!("⚠️ Discogs retention failed: {:#}", e);
    }
}

/// Process a single file
pub async fn process_single_file(
    file_name: &str,
    config: Arc<ExtractorConfig>,
    state: Arc<RwLock<ExtractorState>>,
    state_marker: Arc<tokio::sync::Mutex<StateMarker>>,
    marker_path: PathBuf,
    mq: Arc<dyn MessagePublisher>,
    compiled_rules: Option<Arc<CompiledRulesConfig>>,
) -> Result<()> {
    process_single_file_expecting(file_name, config, state, state_marker, marker_path, mq, compiled_rules, None).await
}

/// The mismatch message when a file's record count differs from its manifest's declared
/// count, or `None` when they agree.
///
/// The declared count is the number of records in the dump file. A record the parser read is
/// counted whether or not it was published afterwards: records dropped on purpose by the
/// `DATA_QUALITY_RULES` skip rules still count as parsed (the parser counts them before the
/// rules run), and a record the parser had to drop (malformed, empty or without an id) counts
/// as present in the file (the separate `DISCOGS_MAX_MALFORMED_RECORDS` limit governs
/// malformed ones). So the check is `records + dropped == declared`.
pub(crate) fn declared_count_mismatch(file_name: &str, declared: u64, counts: &CheckedCounts) -> Option<String> {
    let parsed = counts.records_in_file();
    (parsed != declared).then(|| {
        format!(
            "{file_name}: manifest declares {declared} record(s) but {parsed} were parsed ({} well-formed, {} malformed, {} with no fields, {} with no id)",
            counts.records, counts.malformed_records, counts.empty_records, counts.records_without_id
        )
    })
}

/// The counts of a parse, as a file check records them.
pub(crate) fn checked_counts(summary: &ParseSummary) -> CheckedCounts {
    CheckedCounts {
        records: summary.records,
        malformed_records: summary.malformed_records,
        empty_records: summary.empty_records,
        records_without_id: summary.records_without_id,
        records_with_replaced_bytes: summary.records_with_replaced_bytes,
    }
}

/// Why a file whose whole content is `counts` must not be published, or `None` when it may.
///
/// Only malformed records count against `max_malformed_records`. Records with no fields or no
/// id are dropped and reported, but never refuse a file on their own: no real dump has been
/// checked for them, and under the default limit of 0 a single one would stop a dump that
/// loads today. They still count as present in the file for the declared count.
pub(crate) fn refusal_for_counts(file_name: &str, counts: &CheckedCounts, max_malformed_records: u64, declared: Option<u64>) -> Option<String> {
    if counts.malformed_records > max_malformed_records {
        return Some(format!(
            "{file_name}: {} malformed record(s) skipped, more than DISCOGS_MAX_MALFORMED_RECORDS={max_malformed_records}",
            counts.malformed_records
        ));
    }
    declared.and_then(|declared| declared_count_mismatch(file_name, declared, counts))
}

/// What a file must match, besides its own content, before it is published.
#[derive(Debug, Clone, Default)]
pub struct FileExpectations {
    /// The record count the input's manifest declares.
    pub declared_records: Option<u64>,
    /// Stops the check pass early when set (a shutdown).
    pub shutdown_flag: Option<Arc<AtomicBool>>,
}

/// A file that passed its check, and whether it was read for it in this run.
struct CheckedFile {
    counts: CheckedCounts,
    read_now: bool,
}

/// How an operator gets a refused file read again, for the log line that refuses it.
const REREAD_HINT: &str = "It is read again when its bytes change (a new download), on POST /trigger, on a forced reprocess, or under another \
                           release of discogs-ingestion; DISCOGS_MAX_MALFORMED_RECORDS and a manifest's declared count are applied to the \
                           recorded counts on every run";

/// Read `file_name` end to end without publishing any of it, and refuse it unless the whole
/// file passes: root element, gzip trailer, malformed-record limit and declared count.
///
/// The result is recorded in the state marker against the file's checksum and the parser's
/// release, and reused while both are unchanged: a refused file is refused again without
/// being read, and a file that passed is not checked twice (a resumed publish does not repeat
/// the check). A failure that does not come from the bytes (the file cannot be opened, a
/// shutdown) is not recorded, so the next run checks again.
#[allow(clippy::too_many_arguments)]
async fn check_before_publishing(
    file_name: &str,
    file_path: &Path,
    data_type: DataType,
    config: &ExtractorConfig,
    state: &RwLock<ExtractorState>,
    state_marker: &tokio::sync::Mutex<StateMarker>,
    marker_path: &Path,
    expectations: &FileExpectations,
) -> Result<CheckedFile> {
    let recorded = state_marker.lock().await.current_file_check(file_name, PARSER_VERSION).cloned();
    let (counts, defect, summary, read_now) = match recorded {
        Some(check) => {
            info!(
                "🔎 {} was checked on {} with these bytes (sha256 {}) by this release of the parser ({}); not reading it again",
                file_name, check.checked_at, check.checksum, check.parser_version
            );
            (check.counts, check.defect, None, false)
        }
        None => {
            state.write().await.checking_files.insert(file_name.to_string());
            info!("🔎 Checking {} end to end before publishing any of it", file_name);
            let started = Instant::now();
            let result = XmlParser::checker(data_type, expectations.shutdown_flag.clone())
                .parse_file(file_path)
                .instrument(telemetry::parse_span())
                .await;
            state.write().await.checking_files.remove(file_name);
            let (counts, defect, summary) = match result {
                Ok(summary) => {
                    info!(
                        "🔎 Checked {} in {:.1?}: {} record(s), {} malformed, {} with no fields, {} with no id, {} with replaced bytes",
                        file_name,
                        started.elapsed(),
                        summary.records,
                        summary.malformed_records,
                        summary.empty_records,
                        summary.records_without_id,
                        summary.records_with_replaced_bytes
                    );
                    (Some(checked_counts(&summary)), None, Some(summary))
                }
                Err(e) if is_file_defect(&e) => (None, Some(format!("{e:#}")), None),
                Err(e) => return Err(e.context(format!("Failed to check {file_name} before publishing it"))),
            };
            let mut marker = state_marker.lock().await;
            if !marker.record_file_check(file_name, PARSER_VERSION, counts, defect.clone()) {
                warn!("⚠️ No verified checksum is recorded for {}, so this check cannot be reused and the file is checked again next run", file_name);
            }
            marker.save(marker_path).await?;
            (counts, defect, summary, true)
        }
    };

    let refusal = defect
        .or_else(|| counts.and_then(|counts| refusal_for_counts(file_name, &counts, config.max_malformed_records, expectations.declared_records)));
    let Some(reason) = refusal else {
        let counts = counts.context("a file check that found no defect recorded no counts")?;
        return Ok(CheckedFile { counts, read_now });
    };

    {
        let mut marker = state_marker.lock().await;
        marker.refuse_file(file_name, &reason, read_now);
        if let Some(counts) = &counts {
            let positions = match &summary {
                Some(summary) => summary.first_malformed_positions.clone(),
                None => marker.processing_phase.progress_by_file.get(file_name).map(|s| s.first_malformed_positions.clone()).unwrap_or_default(),
            };
            marker.record_malformed_records(file_name, counts.malformed_records, &positions);
            marker.record_dropped_and_damaged(file_name, counts);
        }
        marker.save(marker_path).await?;
    }
    {
        let mut s = state.write().await;
        if let Some(counts) = &counts {
            add_record_counts(&mut s, data_type, counts);
        }
        s.refused_files.insert(file_name.to_string(), reason.clone());
    }
    if read_now {
        error!("❌ Refusing Discogs {} file {}, nothing of it was published: {}. {}", data_type, file_name, reason, REREAD_HINT);
    } else {
        error!(
            "❌ Refusing Discogs {} file {} again without reading it, as its recorded check found: {}. {}",
            data_type, file_name, reason, REREAD_HINT
        );
    }
    anyhow::bail!("Refused {file_name}: {reason}")
}

/// Add a file's dropped and damaged records to this run's per-type counters.
fn add_record_counts(s: &mut ExtractorState, data_type: DataType, counts: &CheckedCounts) {
    s.malformed_records.add(data_type, counts.malformed_records);
    s.empty_records.add(data_type, counts.empty_records);
    s.records_without_id.add(data_type, counts.records_without_id);
    s.records_with_replaced_bytes.add(data_type, counts.records_with_replaced_bytes);
}

/// [`process_single_file`], also checking the parsed record count against the count the input's
/// manifest declared (`expected_records`) before any record is published.
#[allow(clippy::too_many_arguments)]
pub async fn process_single_file_expecting(
    file_name: &str,
    config: Arc<ExtractorConfig>,
    state: Arc<RwLock<ExtractorState>>,
    state_marker: Arc<tokio::sync::Mutex<StateMarker>>,
    marker_path: PathBuf,
    mq: Arc<dyn MessagePublisher>,
    compiled_rules: Option<Arc<CompiledRulesConfig>>,
    expected_records: Option<u64>,
) -> Result<()> {
    let expectations = FileExpectations { declared_records: expected_records, shutdown_flag: None };
    process_file(file_name, config, state, state_marker, marker_path, mq, compiled_rules, expectations).await
}

/// Check one file end to end, then publish it: no record is published unless the whole file
/// passed (see [`check_before_publishing`]).
#[allow(clippy::too_many_arguments)]
pub async fn process_file(
    file_name: &str,
    config: Arc<ExtractorConfig>,
    state: Arc<RwLock<ExtractorState>>,
    state_marker: Arc<tokio::sync::Mutex<StateMarker>>,
    marker_path: PathBuf,
    mq: Arc<dyn MessagePublisher>,
    compiled_rules: Option<Arc<CompiledRulesConfig>>,
    expectations: FileExpectations,
) -> Result<()> {
    // Extract data type from filename
    let data_type = extract_data_type(file_name).ok_or_else(|| anyhow::anyhow!("Invalid file format: {}", file_name))?;

    info!("🚀 Starting extraction of {} from {}", data_type, file_name);

    // The marker names the run's dump version — the one `extraction_complete` broadcasts —
    // which every record is stamped with.
    let dump_version = state_marker.lock().await.current_version.clone();

    // The INTERNAL root span for this file's processing. `parse` and every
    // `publish {destination}` below hang off it, and it stays alive until the whole pipeline
    // has drained so its duration is the file's, not the spawn's.
    let extract_span = telemetry::extract_span(data_type.as_str());

    // Declare fanout exchange for this data type
    mq.setup_exchange(data_type).await?;

    // Track active connection
    {
        let mut s = state.write().await;
        s.active_connections.insert(data_type, file_name.to_string());
    }

    // The pipeline below is wrapped so that the two pieces of non-RAII state acquired above
    // — the `active_connections` entry and the per-file AMQP connection — are released on
    // EVERY exit path, not just the success tail. Straight-line `?` propagation used to skip
    // both on any error, leaving a phantom active connection in /metrics until the next run's
    // state reset (periodic_check_days away) and tearing the broker connection down abruptly.
    let pipeline_result: Result<u64> = async {
        // Nothing of the file is published before the whole file passed its check.
        let file_path = config.discogs_root.join(file_name); // nosemgrep: rust.actix.path-traversal.tainted-path.tainted-path
        let checked = check_before_publishing(file_name, &file_path, data_type, &config, &state, &state_marker, &marker_path, &expectations).await?;

        // Mark file processing as started in state marker.
        {
            let mut marker = state_marker.lock().await;
            marker.start_file_processing(file_name);
            marker.save(&marker_path).await?;
            info!("📋 Started file processing in state marker: {}", file_name);
        }
        // The check pass already logged this file's dropped and damaged records.
        let quiet = checked.read_now;

        // Create channels for processing pipeline
        let (parse_sender, parse_receiver) = mpsc::channel::<DataMessage>(config.queue_size);
        let (batch_sender, batch_receiver) = mpsc::channel::<Vec<DataMessage>>(100);

        // Start workers — with optional validator stage between parser and batcher
        let file_base_name = Path::new(file_name).file_name().and_then(|n| n.to_str()).unwrap_or(file_name); // nosemgrep: rust.actix.path-traversal.tainted-path.tainted-path
        let version = extract_version_from_filename(file_base_name).unwrap_or_else(|| "unknown".to_string());

        // Always-on normalization/hashing stage sits between the (optional) validator / parser and
        // the batcher, so published records carry the normalized shape and a real sha256 in BOTH the
        // rules and no-rules pipelines.
        let (normalized_sender, normalized_receiver) = mpsc::channel::<DataMessage>(config.queue_size);

        let (summary, rule_skipped) = if let Some(rules) = compiled_rules {
            let (validated_sender, validated_receiver) = mpsc::channel::<DataMessage>(config.queue_size);
            let rules = rules.clone();
            let discogs_root = config.discogs_root.clone();
            let version_clone = version.clone();
            let data_type_str = data_type.as_str().to_string();

            let handle = tokio::spawn(async move {
                message_validator(parse_receiver, validated_sender, rules, &data_type_str, &discogs_root, &version_clone).await
            });

            // parser -> validator (skip/filter/rules) -> normalizer (normalize + hash) -> batcher
            let normalizer_handle =
                tokio::spawn(async move { message_normalizer(validated_receiver, normalized_sender, data_type, dump_version).await });

            let batcher_config = BatcherConfig {
                batch_size: config.batch_size,
                data_type,
                state: state.clone(),
                state_marker: state_marker.clone(),
                marker_path: marker_path.clone(),
                file_name: file_name.to_string(),
                state_save_interval: config.state_save_interval,
            };
            let batcher_handle = tokio::spawn(async move { message_batcher(normalized_receiver, batch_sender, batcher_config).await });

            let parser_handle = tokio::spawn({
                let parse_shutdown = expectations.shutdown_flag.clone();
                let file_path = config.discogs_root.join(file_name); // nosemgrep: rust.actix.path-traversal.tainted-path.tainted-path
                // Built here, while the root span is current, so it becomes its child; then
                // carried across the spawn boundary, which `tracing` does not do on its own.
                let parse_span = telemetry::parse_span();
                async move {
                    let parser = XmlParser::with_options(data_type, parse_sender, true).with_shutdown(parse_shutdown);
                    let parser = if quiet { parser.quiet() } else { parser };
                    parser.parse_file(&file_path).await
                }
                .instrument(parse_span)
            });

            let publisher_handle = tokio::spawn({
                let mq = mq.clone();
                let state = state.clone();
                // The publisher task runs under the root span so each batch's PRODUCER span
                // is a child of this file's `extract`, not a detached root.
                let span = extract_span.clone();
                async move { message_publisher(batch_receiver, mq, data_type, state).await }.instrument(span)
            });

            let (parser_result, validator_result, normalizer_result, batcher_result, publisher_result) =
                tokio::try_join!(parser_handle, handle, normalizer_handle, batcher_handle, publisher_handle)?;
            let summary = parser_result?;
            let report: QualityReport = validator_result?;
            normalizer_result?;
            batcher_result?;
            publisher_result?;

            if report.has_violations() {
                // file_name comes from the dump file listing (operator-controlled, not user input)
                let version_for_report = extract_version_from_filename(
                    Path::new(file_name).file_name().and_then(|n| n.to_str()).unwrap_or(""), // nosemgrep: rust.actix.path-traversal.tainted-path.tainted-path
                )
                .unwrap_or_default();
                info!("{}", report.format_summary(&version_for_report));
            }

            let rule_skipped = report.skipped.get(data_type.as_str()).map_or(0, |skipped| skipped.len() as u64);
            (summary, rule_skipped)
        } else {
            // parser -> normalizer (normalize + hash) -> batcher — no validator, but normalization
            // and hashing still happen so consumers receive the same shape as the rules path.
            let parser_handle = tokio::spawn({
                let parse_shutdown = expectations.shutdown_flag.clone();
                let file_path = config.discogs_root.join(file_name);
                let parse_span = telemetry::parse_span();
                async move {
                    let parser = XmlParser::new(data_type, parse_sender).with_shutdown(parse_shutdown);
                    let parser = if quiet { parser.quiet() } else { parser };
                    parser.parse_file(&file_path).await
                }
                .instrument(parse_span)
            });

            let normalizer_handle = tokio::spawn(async move { message_normalizer(parse_receiver, normalized_sender, data_type, dump_version).await });

            let batcher_config = BatcherConfig {
                batch_size: config.batch_size,
                data_type,
                state: state.clone(),
                state_marker: state_marker.clone(),
                marker_path: marker_path.clone(),
                file_name: file_name.to_string(),
                state_save_interval: config.state_save_interval,
            };
            let batcher_handle = tokio::spawn(async move { message_batcher(normalized_receiver, batch_sender, batcher_config).await });

            let publisher_handle = tokio::spawn({
                let mq = mq.clone();
                let state = state.clone();
                let span = extract_span.clone();
                async move { message_publisher(batch_receiver, mq, data_type, state).await }.instrument(span)
            });

            // Join every stage before looking at any result, parser first. A parser that
            // stopped on a shutdown must not return while the batcher has yet to save the
            // marker and the publisher has yet to send what was read.
            let (parser_result, normalizer_result, batcher_result, publisher_result) =
                tokio::try_join!(parser_handle, normalizer_handle, batcher_handle, publisher_handle)?;
            let summary = parser_result?;
            normalizer_result?;
            batcher_result?;
            publisher_result?;

            (summary, 0)
        };

        // `summary.records` is what the parser handed on; the skip rules then dropped some.
        // The contract counts only the records sent, so the rule-skipped ones are announced
        // apart from `total_processed`.
        let total_count = summary
            .records
            .checked_sub(rule_skipped)
            .with_context(|| format!("{file_name}: the skip rules dropped {rule_skipped} records, more than the {} parsed", summary.records))?;
        let counts = checked_counts(&summary);

        // The publishing pass read what the check read, or the file or the parser changed in
        // between. The records are already out by now; the file is not announced complete,
        // and its recorded check is dropped so the next run checks it again.
        if counts != checked.counts {
            let reason = format!(
                "{file_name}: publishing read {counts:?}, but the check before it read {:?}; the file changed while it was processed",
                checked.counts
            );
            let mut marker = state_marker.lock().await;
            marker.processing_phase.file_checks.remove(file_name);
            marker.processing_phase.errors.push(reason.clone());
            marker.save(&marker_path).await?;
            error!("❌ Failing Discogs {} extraction: {}", data_type, reason);
            anyhow::bail!(reason);
        }

        // A malformed, empty or id-less record is a record that was never published. Each is
        // counted for every file, in the marker and on /health, and announced as skipped.
        add_record_counts(&mut *state.write().await, data_type, &counts);
        {
            let mut marker = state_marker.lock().await;
            marker.record_malformed_records(file_name, summary.malformed_records, &summary.first_malformed_positions);
            marker.record_dropped_and_damaged(file_name, &counts);
            marker.record_rule_skipped(file_name, rule_skipped);
        }
        let skipped_records = counts.dropped_records();

        // Send the file completion message BEFORE marking the file Completed in
        // the state marker. If this AMQP send fails, the marker stays NOT
        // Completed, so pending_files() on the next run still includes this file
        // and send_file_complete is retried — instead of the signal being
        // silently and permanently dropped (the previous "marker first" ordering
        // let an AMQP failure land in the window after the marker was already
        // durably Completed, so a retry would skip the file and never resend).
        mq.send_file_complete(data_type, file_name, total_count, FileSkips { lines: skipped_records, rules: rule_skipped })
            .await?;

        // Now that the completion signal has been durably handed off to the
        // broker, mark the file as completed in the state marker.
        {
            let mut marker = state_marker.lock().await;
            marker.complete_file_processing(file_name, total_count);
            marker.save(&marker_path).await?;
            info!(
                "✅ Completed file processing in state marker: {} ({} records sent, {} dropped, {} skipped by rules)",
                file_name, total_count, skipped_records, rule_skipped
            );
        }

        Ok(total_count)
    }
    .instrument(extract_span.clone())
    .await;

    // Update state. Only `completed_files` is success-conditional; the active-connection
    // entry must be dropped whether the pipeline succeeded or failed.
    {
        let mut s = state.write().await;
        if pipeline_result.is_ok() {
            s.completed_files.insert(file_name.to_string());
        }
        s.active_connections.remove(&data_type);
    }

    telemetry::record_file_outcome(if pipeline_result.is_ok() {
        telemetry::FileOutcome::Completed
    } else {
        telemetry::FileOutcome::Failed
    });

    // Clean up — best-effort, and unconditional. On the success path a cleanup failure is
    // purely cosmetic (the completion signal was already sent and the marker already
    // committed above), so it must not flip an otherwise fully-successful file to Failed
    // and trigger the failure cooldown. On the failure path this replaces an abrupt
    // connection drop (which RabbitMQ logs as 'client unexpectedly closed TCP connection')
    // with a graceful close.
    if let Err(e) = mq.close().await {
        warn!("⚠️ Failed to cleanly close per-file MQ connection for {}: {:#}", file_name, e);
    }

    let total_count = pipeline_result?;

    info!("✅ Completed processing {} with {} records", file_name, total_count);
    Ok(())
}

/// Validate Discogs messages against optional data-quality rules.
/// All non-skipped messages are forwarded downstream.
pub async fn message_validator(
    mut receiver: mpsc::Receiver<DataMessage>,
    sender: mpsc::Sender<DataMessage>,
    rules: Arc<CompiledRulesConfig>,
    data_type: &str,
    discogs_root: &Path,
    version: &str,
) -> Result<QualityReport> {
    let mut report = QualityReport::new();
    let mut writer = FlaggedRecordWriter::new(discogs_root, version);

    while let Some(mut message) = receiver.recv().await {
        report.increment_total(data_type);

        // Skip check — records matching skip conditions are not forwarded
        if let Some(skip_info) = should_skip_record(&rules, data_type, &message.data) {
            info!("⏭️ Skipping record {} ({}): {}", message.id, data_type, skip_info.reason);
            report.record_skip(data_type, &message.id, &skip_info.reason);
            writer.write_skip(data_type, &message.id, &skip_info, message.raw_xml.as_deref(), &message.data);
            continue;
        }

        // Apply filters — mutate message data in-place before validation
        let filter_actions = apply_filters(&rules, data_type, &mut message.data);
        report.record_filter_actions(data_type, &filter_actions);
        for action in &filter_actions {
            info!(
                "🔧 Filtered {} value(s) from {} in {} {}: removed {:?}, reason: {}",
                action.removed_count, action.field, data_type, message.id, action.removed_values, action.reason
            );
        }

        // Evaluate rules on XML-shaped (pre-normalization) data — rules use dot-notation
        // paths like "genres.genre" that match the raw XML structure. Normalization and
        // content hashing are NOT done here anymore: they run unconditionally in
        // `message_normalizer`, downstream of this optional stage, so they happen even when
        // DATA_QUALITY_RULES is unset and this validator never runs.
        let violations = evaluate_rules(&rules, data_type, &message.data);

        for violation in &violations {
            report.record_violation(data_type, &violation.rule_name, &violation.severity);
            let capture_files = matches!(violation.severity, Severity::Error | Severity::Warning);
            writer.write_violation(data_type, &message.id, violation, message.raw_xml.as_deref(), &message.data, capture_files);
        }
        if sender.send(message).await.is_err() {
            warn!("⚠️ Validator: downstream receiver dropped");
            break;
        }
    }

    writer.flush();
    writer.write_report(&report, version);
    Ok(report)
}

/// Normalize XML-shaped records into the flat, consumer-ready shape and compute the content
/// hash — UNCONDITIONALLY, as an always-on pipeline stage between the parser/validator and the
/// batcher.
///
/// Previously `normalize_record` + `calculate_content_hash` ran only inside `message_validator`,
/// which is spawned only when DATA_QUALITY_RULES is set. Without that env var the no-rules
/// pipeline published raw xmltodict-shaped records (`@`-prefixed keys, `{"name": [...]}`
/// container wrappers) with an empty `sha256`. That crashed graphinator (AttributeError iterating
/// container dicts) and defeated change detection (`"" == ""` skips every future update). Running
/// this stage in both branches keeps the published shape identical regardless of rules config.
///
/// For the same reason this is where each record is stamped with `dump_version`.
pub async fn message_normalizer(
    mut receiver: mpsc::Receiver<DataMessage>,
    sender: mpsc::Sender<DataMessage>,
    data_type: DataType,
    dump_version: String,
) -> Result<()> {
    let data_type_str = data_type.as_str();
    while let Some(mut message) = receiver.recv().await {
        // Normalize the XML-shaped JSON into the flat, consumer-ready format, then compute the
        // content hash from the post-normalization data so consumers detect real changes.
        self::normalize::normalize_record(data_type_str, &mut message.data);
        // Releases additionally carry the canonical media block (ADR 0007), computed here —
        // once, at the producer's normalization boundary — from the normalized `formats`
        // list, which stays untouched as the provenance record. It is attached before the
        // hash so the hash covers it and consumers detect a vocabulary-driven change.
        // Releases additionally carry the canonical identifiers and companies blocks
        // (ADR 0011), computed from the same normalized lists and attached the same way,
        // so the hash covers a changed marking or a changed manufacturing credit too.
        if matches!(data_type, DataType::Releases) {
            self::media::attach_media_block(&mut message.data);
            self::identifiers::attach_identifiers_block(&mut message.data);
            self::companies::attach_companies_block(&mut message.data);
        }
        message.sha256 = calculate_content_hash(&message.data);
        message.dump_version.clone_from(&dump_version);
        if sender.send(message).await.is_err() {
            warn!("⚠️ Normalizer: downstream receiver dropped");
            break;
        }
    }
    Ok(())
}

/// The per-type counts an `extraction_complete` broadcast carries.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct CompletionCounts {
    /// `record_counts`: records sent, per data type name.
    pub records: HashMap<String, u64>,
    /// `skipped_line_counts`: malformed records dropped, per data type name.
    pub skipped_lines: HashMap<String, u64>,
    /// `rule_skipped_record_counts`: records the skip rules dropped, per data type name.
    pub rule_skipped: HashMap<String, u64>,
}

/// Build the `extraction_complete` counts from the marker's persisted per-file progress.
///
/// Uses the persisted progress, not the per-run counters, so types completed in an earlier
/// session of a resumed run still report their true totals.
///
/// Fails when a type in `data_types` has no count or a count of 0. A consumer reads a type's
/// `extraction_complete` as "every current record has been sent" and purges the rows it did
/// not see, so announcing 0 records would wipe the whole type. No completed file has 0
/// records (the parser fails a dump without any), so this only fires on a marker that
/// recorded such a file before that rule existed, or on a bug; the run then fails instead.
pub(crate) fn completion_counts(state_marker: &StateMarker, data_types: &[DataType]) -> Result<CompletionCounts> {
    let mut counts = CompletionCounts::default();
    for (file_name, file_state) in &state_marker.processing_phase.progress_by_file {
        if let Some(dt) = extract_data_type(file_name) {
            counts.records.insert(dt.to_string(), file_state.records_extracted);
            counts.skipped_lines.insert(dt.to_string(), file_state.dropped_records());
            counts.rule_skipped.insert(dt.to_string(), file_state.rule_skipped_records);
        }
    }
    let empty: Vec<String> = data_types.iter().map(|dt| dt.to_string()).filter(|dt| counts.records.get(dt).copied().unwrap_or(0) == 0).collect();
    if !empty.is_empty() {
        anyhow::bail!(
            "no records were extracted for {} in version {}; a zero count would make consumers purge every row of that type (reprocess the version with force_reprocess)",
            empty.join(", "),
            state_marker.current_version
        );
    }
    Ok(counts)
}

/// The Discogs data types a run extracted, in canonical order, for the `extraction_complete`
/// broadcast.
///
/// Only these exchanges receive the signal. A consumer starts its stale-row purge for a type
/// when that type's `extraction_complete` lands, so broadcasting to a type this run never
/// touched would purge rows it did not refresh. A full run lists all four types and still
/// broadcasts to all four.
pub(crate) fn extracted_data_types(data_files: &[String]) -> Vec<DataType> {
    let extracted: Vec<DataType> = data_files.iter().filter_map(|file| extract_data_type(file)).collect();
    DataType::discogs().into_iter().filter(|data_type| extracted.contains(data_type)).collect()
}

/// Extract a Discogs data type from its dump filename.
pub(crate) fn extract_data_type(filename: &str) -> Option<DataType> {
    // Format: discogs_YYYYMMDD_datatype.xml.gz
    let parts: Vec<&str> = filename.split('_').collect();
    if parts.len() >= 3 {
        let type_part = parts[2].split('.').next()?;
        DataType::from_str(type_part).ok()
    } else {
        None
    }
}

/// Extract version from filename (e.g., "discogs_20260101_artists.xml.gz" -> "20260101")
fn extract_version_from_filename(filename: &str) -> Option<String> {
    let parts: Vec<&str> = filename.split('_').collect();
    if parts.len() >= 2 { Some(parts[1].to_string()) } else { None }
}

/// Run the Discogs initial extraction and periodic/triggered checks.
pub async fn run_extraction_loop(
    config: Arc<ExtractorConfig>,
    state: Arc<RwLock<ExtractorState>>,
    shutdown: Arc<tokio::sync::Notify>,
    force_reprocess: bool,
    mq_factory: Arc<dyn MessageQueueFactory>,
    trigger: Arc<tokio::sync::Mutex<Option<bool>>>,
    compiled_rules: Option<Arc<CompiledRulesConfig>>,
    local_manifest: Option<PathBuf>,
) -> Result<()> {
    info!("📥 Starting initial data processing...");

    // Convert the one-shot shutdown Notify into a pollable flag. Without this a SIGTERM delivered
    // during process_discogs_data (hours of multi-GB XML) is lost: notify_waiters() wakes only
    // currently-parked waiters and stores no permit, so the periodic loop's fresh shutdown arm
    // never fires and the process enters the multi-day sleep, unstoppable.
    let shutdown_flag = spawn_shutdown_flag_monitor(shutdown.clone());

    // Local manifests are an explicit operator/test-only, one-shot input seam. They still
    // enter the production processing function below, but never construct the public HTTP
    // downloader and never enter the periodic acquisition loop.
    if let Some(manifest_path) = local_manifest {
        info!("📦 Running one-shot local manifest: {}", manifest_path.display());
        let mut source = local_manifest::LocalManifestSource::from_manifest(&manifest_path, config.discogs_root.clone()).await?;
        let success =
            process_discogs_data(config, state, shutdown, shutdown_flag.clone(), force_reprocess, &mut source, mq_factory, compiled_rules).await?;
        initial_run_outcome(success, shutdown_flag.load(Ordering::SeqCst), "Discogs local manifest")?;
        info!("✅ One-shot local manifest completed successfully");
        return Ok(());
    }

    // Process initial data
    let mut downloader = Downloader::new(config.discogs_root.clone()).await?.with_reload_version(config.reload_version.clone());
    let success = process_discogs_data(
        config.clone(),
        state.clone(),
        shutdown.clone(),
        shutdown_flag.clone(),
        force_reprocess,
        &mut downloader,
        mq_factory.clone(),
        compiled_rules.clone(),
    )
    .await?;

    // A shutdown during the initial run is a clean exit, not a failure — returning Err would send
    // main into the failure cooldown + non-zero exit. Short-circuit shutdown to Ok.
    initial_run_outcome(success, shutdown_flag.load(Ordering::SeqCst), "Discogs")?;

    info!("✅ Initial data processing completed successfully");

    // Start periodic check loop. Each check builds a fresh downloader and runs the same
    // processing function as the initial run.
    let check = {
        let (config, state, shutdown, shutdown_flag) = (config.clone(), state.clone(), shutdown.clone(), shutdown_flag.clone());
        move |request: RunRequest| {
            let (config, state, shutdown, shutdown_flag) = (config.clone(), state.clone(), shutdown.clone(), shutdown_flag.clone());
            let (mq_factory, compiled_rules) = (mq_factory.clone(), compiled_rules.clone());
            async move {
                // A downloader that cannot be built fails the check like any other error: the
                // loop marks the status Failed and schedules a retry. For a trigger this matters
                // twice over, because wait_for_trigger has already consumed the request.
                let mut downloader = Downloader::new(config.discogs_root.clone())
                    .await
                    .context("Failed to create downloader")?
                    .with_reload_version(config.reload_version.clone());
                process_discogs_run(config, state, shutdown, shutdown_flag, request, &mut downloader, mq_factory, compiled_rules).await
            }
        }
    };
    let periodic = Duration::from_secs(config.periodic_check_days * 24 * 60 * 60);
    periodic_check_loop(periodic, state, shutdown, shutdown_flag, trigger, check).await;

    Ok(())
}

/// Run checks on the periodic schedule and on `/trigger`, retrying a failed check with backoff.
///
/// `run_check(request)` runs one check. A trigger's request is `operator_triggered`; a
/// periodic check's and a retry's are not, so a retry does not discard what the failed check
/// recorded. After a success the loop waits the full
/// `periodic` interval; after a failure (`Ok(false)` or `Err`) it marks the status `Failed` and
/// retries after the backoff from [`CheckSchedule`] (minutes, growing to hours), so a broker
/// blip during a monthly check delays the dump by minutes rather than a whole interval. The
/// retry repeats the failed request, including its `force_reprocess` flag, so a forced
/// reprocess that failed before writing its fresh state marker is not quietly downgraded to a
/// resume of the old, completed marker. A trigger still starts a check at once, retry pending
/// or not, and its outcome resets or advances the backoff like any other check.
///
/// Returns when shutdown is requested.
pub(crate) async fn periodic_check_loop<F, Fut>(
    periodic: Duration,
    state: Arc<RwLock<ExtractorState>>,
    shutdown: Arc<tokio::sync::Notify>,
    shutdown_flag: Arc<AtomicBool>,
    trigger: Arc<tokio::sync::Mutex<Option<bool>>>,
    mut run_check: F,
) where
    F: FnMut(RunRequest) -> Fut,
    Fut: std::future::Future<Output = Result<bool>>,
{
    let mut schedule = CheckSchedule::new(periodic);
    // The force flag of the last failed check, repeated by its retry.
    let mut retry_force = false;

    loop {
        // If a shutdown arrived during processing (or between iterations), stop before sleeping.
        // The select! below also has a shutdown arm for signals that arrive mid-sleep, but this
        // poll catches signals delivered while a check was running.
        if shutdown_flag.load(Ordering::SeqCst) {
            info!("🛑 Shutdown detected, exiting Discogs periodic check loop");
            break;
        }

        // Transition Completed → Waiting before sleeping so downstream observers
        // (admin dashboard tracker) can tell the difference between "just finished" and
        // "on periodic schedule". Failed is preserved to keep the failure signal visible
        // (and /health unhealthy) until the next attempt.
        {
            let mut s = state.write().await;
            if s.extraction_status == ExtractionStatus::Completed {
                s.extraction_status = ExtractionStatus::Waiting;
            }
        }

        let wait = schedule.next_wait();
        if schedule.consecutive_failures() == 0 {
            info!("⏰ Waiting {} days before next check...", wait.as_secs() / (24 * 60 * 60));
        } else {
            warn!("🔁 Retrying the failed check in {} minutes (consecutive failures: {})", wait.as_secs() / 60, schedule.consecutive_failures());
        }

        let (label, request) = tokio::select! {
            _ = sleep(wait) => {
                if schedule.consecutive_failures() == 0 {
                    info!("🔄 Starting periodic check for new or updated Discogs files...");
                    ("Periodic check", RunRequest::default())
                } else {
                    info!("🔄 Retrying failed Discogs check (force_reprocess={})...", retry_force);
                    ("Retried check", RunRequest { force_reprocess: retry_force, operator_triggered: false })
                }
            }
            force = wait_for_trigger(&trigger) => {
                info!("🔄 Extraction triggered via API (force_reprocess={})...", force);
                ("Triggered extraction", RunRequest { force_reprocess: force, operator_triggered: true })
            }
            _ = shutdown.notified() => {
                info!("🛑 Shutdown requested, stopping periodic checks");
                break;
            }
        };

        let start = Instant::now();
        let force = request.force_reprocess;
        let succeeded = match run_check(request).await {
            Ok(true) => {
                info!("✅ {} completed successfully in {:?}", label, start.elapsed());
                true
            }
            Ok(false) if shutdown_flag.load(Ordering::SeqCst) => {
                // Interrupted by shutdown, not failed; the top of the loop exits.
                continue;
            }
            Ok(false) => {
                error!("❌ {} completed with errors", label);
                // process_discogs_data records Failed on its own tail; repeat it so every
                // failed check leaves the same status whatever path it took.
                reset_status_after_failed_check(&state).await;
                false
            }
            Err(e) => {
                error!("❌ {} failed: {:#}", label, e);
                // Backstop: an early `?` in process_discogs_data leaves status at Running, and a
                // check that never started (no downloader) leaves it at Waiting, which the API's
                // extraction tracker reads as success. Record Failed so /trigger is not wedged,
                // /health reports the failed run, and the retry is scheduled.
                reset_status_after_failed_check(&state).await;
                false
            }
        };
        schedule.record(succeeded);
        retry_force = !succeeded && force;
    }
}

#[cfg(test)]
#[path = "discogs_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "tests/version_guard_tests.rs"]
mod version_guard_tests;
