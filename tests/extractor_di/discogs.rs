//! Discogs orchestration and publication-boundary integration tests.

use discogs_ingestion::config::ExtractorConfig;
use discogs_ingestion::discogs_downloader::MockDataSource;
use discogs_ingestion::extractor::DefaultMessageQueueFactory;
use discogs_ingestion::extractor::{
    ExtractionStatus, ExtractorState, message_publisher, process_discogs_data, process_single_file, process_single_file_expecting,
};
use discogs_ingestion::message_queue::MockMessagePublisher;
use discogs_ingestion::rules::{CompiledRulesConfig, RulesConfig};
use discogs_ingestion::state_marker::{PhaseStatus, ProcessingDecision, StateMarker};
use discogs_ingestion::types::S3FileInfo;
use discogs_ingestion::types::{DataMessage, DataType};
use flate2::Compression;
use flate2::write::GzEncoder;
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use tempfile::TempDir;
use tokio::sync::{Mutex, RwLock};

use super::mock_helpers::MockMqFactory;

/// Helper to create a test config with all required fields.
fn test_config(root: &std::path::Path) -> ExtractorConfig {
    ExtractorConfig {
        amqp_connection: "amqp://localhost:5672/%2F".to_string(),
        discogs_root: root.to_path_buf(),
        periodic_check_days: 1,
        health_port: 0,
        health_bind: std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
        trigger_token: None,
        max_workers: 2,
        batch_size: 100,
        queue_size: 100,
        progress_log_interval: 1000,
        state_save_interval: 1000,
        data_quality_rules: None,
        discogs_exchange_prefix: "groovemap-discogs".to_string(),
        max_malformed_records: 0,
        keep_versions: 2,
        reload_version: None,
    }
}

#[tokio::test]

async fn test_process_single_file_mq_setup_called() {
    let temp_dir = TempDir::new().unwrap();
    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let state_marker = Arc::new(Mutex::new(StateMarker::new("20260101".to_string())));
    let marker_path = temp_dir.path().join("marker.json");

    let mut mock_mq = MockMessagePublisher::new();
    mock_mq.expect_setup_exchange().withf(|dt| *dt == DataType::Artists).times(1).returning(|_| Ok(()));
    mock_mq.expect_close().times(..).returning(|| Ok(()));
    mock_mq.expect_publish_batch().returning(|_, _| Ok(()));
    mock_mq.expect_send_file_complete().returning(|_, _, _, _| Ok(()));

    let mq: Arc<dyn discogs_ingestion::message_queue::MessagePublisher> = Arc::new(mock_mq);

    let result = process_single_file("discogs_20260101_artists.xml.gz", config, state, state_marker, marker_path, mq, None).await;

    // Error expected — file doesn't exist on disk
    assert!(result.is_err());
}

/// Write a minimal valid gzip-compressed artists dump (one record) so process_single_file
/// can run its full pipeline to a real success. A dump with no records is rejected by the
/// parser, so this needs at least one.
fn write_minimal_artists_gz(path: &std::path::Path) {
    let xml_content = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<artists>\n<artist><id>1</id><name>Solo</name></artist>\n</artists>";
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(xml_content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    std::fs::write(path, compressed).unwrap();
}

#[tokio::test]
async fn test_process_single_file_amqp_failure_at_send_file_complete_leaves_marker_not_completed() {
    // Regression: a send_file_complete failure must leave the
    // state marker NOT Completed for this file, so pending_files() still includes it
    // on the next run and the signal is retried — instead of the marker already
    // claiming the file done (the old "marker first" ordering) and the signal being
    // silently and permanently dropped.
    let temp_dir = TempDir::new().unwrap();
    let file_name = "discogs_20260101_artists.xml.gz";
    write_minimal_artists_gz(&temp_dir.path().join(file_name));

    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let state_marker = Arc::new(Mutex::new(StateMarker::new("20260101".to_string())));
    let marker_path = temp_dir.path().join("marker.json");

    let mut mock_mq = MockMessagePublisher::new();
    mock_mq.expect_setup_exchange().returning(|_| Ok(()));
    mock_mq.expect_publish_batch().returning(|_, _| Ok(()));
    mock_mq.expect_send_file_complete().times(1).returning(|_, _, _, _| Err(anyhow::anyhow!("AMQP connection dropped")));
    mock_mq.expect_close().times(..).returning(|| Ok(()));

    let mq: Arc<dyn discogs_ingestion::message_queue::MessagePublisher> = Arc::new(mock_mq);

    let result = process_single_file(file_name, config, state, state_marker.clone(), marker_path, mq, None).await;

    assert!(result.is_err(), "a send_file_complete failure must propagate as an error");

    let marker = state_marker.lock().await;
    let file_status = marker.processing_phase.progress_by_file.get(file_name);
    assert_ne!(
        file_status.map(|s| s.status),
        Some(discogs_ingestion::state_marker::PhaseStatus::Completed),
        "the file must NOT be marked Completed when send_file_complete failed — otherwise \
         pending_files() would skip it on the next run and the signal would never be retried"
    );
}

#[tokio::test]
async fn test_process_single_file_close_failure_does_not_fail_the_run() {
    // Regression: a cleanup (mq.close()) failure is purely
    // cosmetic — the completion signal was already sent and the marker already
    // committed — so it must not flip an otherwise fully-successful file to Failed.
    let temp_dir = TempDir::new().unwrap();
    let file_name = "discogs_20260101_artists.xml.gz";
    write_minimal_artists_gz(&temp_dir.path().join(file_name));

    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let state_marker = Arc::new(Mutex::new(StateMarker::new("20260101".to_string())));
    let marker_path = temp_dir.path().join("marker.json");

    let mut mock_mq = MockMessagePublisher::new();
    mock_mq.expect_setup_exchange().returning(|_| Ok(()));
    mock_mq.expect_publish_batch().returning(|_, _| Ok(()));
    mock_mq.expect_send_file_complete().times(1).returning(|_, _, _, _| Ok(()));
    mock_mq.expect_close().times(1).returning(|| Err(anyhow::anyhow!("channel already closed")));

    let mq: Arc<dyn discogs_ingestion::message_queue::MessagePublisher> = Arc::new(mock_mq);

    let result = process_single_file(file_name, config, state, state_marker.clone(), marker_path, mq, None).await;

    assert!(result.is_ok(), "a cosmetic close() failure must not fail an otherwise successful file: {:?}", result.err());

    let marker = state_marker.lock().await;
    let file_status = marker.processing_phase.progress_by_file.get(file_name);
    assert_eq!(file_status.map(|s| s.status), Some(discogs_ingestion::state_marker::PhaseStatus::Completed));
}

#[tokio::test]
async fn test_single_file_amqp_failure_clears_active_connection() {
    // Regression: every error exit of process_single_file must drop
    // the active_connections entry and gracefully close the per-file AMQP connection.
    // Previously both sat on the success tail only, so a failed file left a phantom
    // connection in /metrics until the next run's state reset — periodic_check_days away.
    let temp_dir = TempDir::new().unwrap();
    let file_name = "discogs_20260101_artists.xml.gz";
    write_minimal_artists_gz(&temp_dir.path().join(file_name));

    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let state_marker = Arc::new(Mutex::new(StateMarker::new("20260101".to_string())));
    let marker_path = temp_dir.path().join("marker.json");

    let mut mock_mq = MockMessagePublisher::new();
    mock_mq.expect_setup_exchange().returning(|_| Ok(()));
    mock_mq.expect_publish_batch().returning(|_, _| Ok(()));
    mock_mq.expect_send_file_complete().times(1).returning(|_, _, _, _| Err(anyhow::anyhow!("AMQP connection dropped")));
    // close() must still be called exactly once on the failure path.
    mock_mq.expect_close().times(1).returning(|| Ok(()));

    let mq: Arc<dyn discogs_ingestion::message_queue::MessagePublisher> = Arc::new(mock_mq);

    let result = process_single_file(file_name, config, state.clone(), state_marker, marker_path, mq, None).await;
    assert!(result.is_err(), "a send_file_complete failure must propagate as an error");

    let s = state.read().await;
    assert!(s.active_connections.is_empty(), "failed file must not leave a phantom active connection: {:?}", s.active_connections);
    assert!(!s.completed_files.contains(file_name), "a failed file must not be recorded as completed");
}

#[tokio::test]
async fn test_single_file_parse_failure_clears_active_connection() {
    // Same contract for a failure raised inside the pipeline itself (missing dump file)
    // rather than at the AMQP handoff.
    let temp_dir = TempDir::new().unwrap();
    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let state_marker = Arc::new(Mutex::new(StateMarker::new("20260101".to_string())));
    let marker_path = temp_dir.path().join("marker.json");

    let mut mock_mq = MockMessagePublisher::new();
    mock_mq.expect_setup_exchange().returning(|_| Ok(()));
    mock_mq.expect_publish_batch().returning(|_, _| Ok(()));
    mock_mq.expect_send_file_complete().times(0).returning(|_, _, _, _| Ok(()));
    mock_mq.expect_close().times(1).returning(|| Ok(()));

    let mq: Arc<dyn discogs_ingestion::message_queue::MessagePublisher> = Arc::new(mock_mq);

    let result = process_single_file("discogs_20260101_artists.xml.gz", config, state.clone(), state_marker, marker_path, mq, None).await;
    assert!(result.is_err(), "a missing dump file must fail the pipeline");

    let s = state.read().await;
    assert!(s.active_connections.is_empty(), "failed file must not leave a phantom active connection: {:?}", s.active_connections);
}

#[tokio::test]
async fn test_truncated_dump_never_reaches_file_complete() {
    // Regression (F2): a dump cut short mid-download used to parse to Ok with the records
    // read so far, and the pipeline then sent file_complete and marked the file Completed —
    // telling consumers a partial file was the whole month. It must fail the file instead.
    let temp_dir = TempDir::new().unwrap();
    let file_name = "discogs_20260101_artists.xml.gz";
    let mut xml_content = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<artists>\n");
    for i in 0..2000 {
        xml_content.push_str(&format!("<artist><id>{i}</id><name>Artist {i} {}</name></artist>\n", i * 7919 % 104_729));
    }
    xml_content.push_str("</artists>");
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(xml_content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    std::fs::write(temp_dir.path().join(file_name), &compressed[..compressed.len() / 2]).unwrap();

    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let state_marker = Arc::new(Mutex::new(StateMarker::new("20260101".to_string())));
    let marker_path = temp_dir.path().join("marker.json");

    let mut mock_mq = MockMessagePublisher::new();
    mock_mq.expect_setup_exchange().returning(|_| Ok(()));
    mock_mq.expect_publish_batch().returning(|_, _| Ok(()));
    mock_mq.expect_send_file_complete().times(0).returning(|_, _, _, _| Ok(()));
    mock_mq.expect_close().times(..).returning(|| Ok(()));

    let mq: Arc<dyn discogs_ingestion::message_queue::MessagePublisher> = Arc::new(mock_mq);

    let result = process_single_file(file_name, config, state.clone(), state_marker.clone(), marker_path, mq, None).await;
    assert!(result.is_err(), "a truncated dump must fail the file, not complete it");

    let marker = state_marker.lock().await;
    let file_status = marker.processing_phase.progress_by_file.get(file_name);
    assert_ne!(
        file_status.map(|s| s.status),
        Some(discogs_ingestion::state_marker::PhaseStatus::Completed),
        "a truncated dump must not be marked Completed"
    );
    assert!(!state.read().await.completed_files.contains(file_name), "a truncated dump must not be recorded as completed");
}

#[tokio::test]
async fn test_message_publisher_increments_error_count_on_failure() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));

    let mut mock_mq = MockMessagePublisher::new();
    mock_mq.expect_publish_batch().times(1).returning(|_, _| Err(anyhow::anyhow!("AMQP connection lost")));

    let mq: Arc<dyn discogs_ingestion::message_queue::MessagePublisher> = Arc::new(mock_mq);
    let (sender, receiver) = tokio::sync::mpsc::channel::<Vec<DataMessage>>(10);

    sender.send(vec![]).await.unwrap();
    drop(sender);

    let result = message_publisher(receiver, mq, DataType::Artists, state.clone()).await;

    assert!(result.is_err());
    let s = state.read().await;
    assert_eq!(s.error_count, 1);
}

#[tokio::test]
async fn test_message_publisher_success_path() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));

    let mut mock_mq = MockMessagePublisher::new();
    mock_mq.expect_publish_batch().times(3).returning(|_, _| Ok(()));

    let mq: Arc<dyn discogs_ingestion::message_queue::MessagePublisher> = Arc::new(mock_mq);
    let (sender, receiver) = tokio::sync::mpsc::channel::<Vec<DataMessage>>(10);

    for _ in 0..3 {
        sender.send(vec![]).await.unwrap();
    }
    drop(sender);

    let result = message_publisher(receiver, mq, DataType::Artists, state.clone()).await;

    assert!(result.is_ok());
    let s = state.read().await;
    assert_eq!(s.error_count, 0);
}

#[tokio::test]
async fn test_process_discogs_data_empty_files() {
    let temp_dir = TempDir::new().unwrap();
    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let shutdown = Arc::new(tokio::sync::Notify::new());

    let mut mock_dl = MockDataSource::new();
    mock_dl.expect_declared_record_count().returning(|_| None);
    mock_dl.expect_list_dump_files().times(1).returning(|| Ok(vec![]));
    mock_dl.expect_get_latest_monthly_files().times(1).returning(|_| Ok(vec![]));

    let mock_mq = MockMessagePublisher::new();
    let factory = Arc::new(MockMqFactory { publisher: Arc::new(mock_mq) });

    let result = discogs_ingestion::extractor::process_discogs_data(
        config,
        state.clone(),
        shutdown,
        Arc::new(AtomicBool::new(false)),
        false,
        &mut mock_dl,
        factory,
        None,
    )
    .await;

    // No files is a failed run, visible in /health, not a successful one.
    assert!(result.is_err());
    assert_eq!(state.read().await.extraction_status, ExtractionStatus::Failed);
}

#[tokio::test]
async fn test_process_discogs_data_skip_when_already_complete() {
    let temp_dir = TempDir::new().unwrap();
    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let shutdown = Arc::new(tokio::sync::Notify::new());

    // Create a fully completed state marker
    // A real completed marker records every file it processed; a version is only skipped when
    // none of the offered files is missing from that record.
    let mut marker = StateMarker::new("20260101".to_string());
    marker.start_processing(4);
    for data_type in ["artists", "labels", "masters", "releases"] {
        let file = format!("discogs_20260101_{data_type}.xml.gz");
        marker.start_file_processing(&file);
        marker.complete_file_processing(&file, 1);
    }
    marker.complete_processing();
    marker.complete_extraction();
    let marker_path = StateMarker::file_path(temp_dir.path(), "20260101");
    marker.save(&marker_path).await.unwrap();

    let mut mock_dl = MockDataSource::new();
    mock_dl.expect_declared_record_count().returning(|_| None);
    mock_dl.expect_list_dump_files().returning(|| {
        Ok(vec![
            S3FileInfo { name: "data/discogs_20260101_artists.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "data/discogs_20260101_labels.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "data/discogs_20260101_masters.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "data/discogs_20260101_releases.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "data/discogs_20260101_CHECKSUM.txt".to_string(), size: 100 },
        ])
    });
    mock_dl.expect_get_latest_monthly_files().returning(|_| {
        Ok(vec![
            S3FileInfo { name: "discogs_20260101_artists.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "discogs_20260101_labels.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "discogs_20260101_masters.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "discogs_20260101_releases.xml.gz".to_string(), size: 1000 },
        ])
    });
    // A completed version asks the source for its published checksums once, to rule out a
    // re-upload; a source that publishes none is taken at its marker.
    mock_dl.expect_published_checksums().times(1).returning(|_, _| Ok(None));

    let mock_mq = MockMessagePublisher::new();
    let factory = Arc::new(MockMqFactory { publisher: Arc::new(mock_mq) });

    let result = discogs_ingestion::extractor::process_discogs_data(
        config,
        state,
        shutdown,
        Arc::new(AtomicBool::new(false)),
        false,
        &mut mock_dl,
        factory,
        None,
    )
    .await;

    assert!(result.is_ok());
    assert!(result.unwrap());
}

#[tokio::test]
async fn test_process_discogs_data_force_reprocess_bypasses_skip() {
    let temp_dir = TempDir::new().unwrap();
    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let shutdown = Arc::new(tokio::sync::Notify::new());

    // Create a fully completed state marker — force_reprocess should ignore it
    let mut marker = StateMarker::new("20260101".to_string());
    marker.complete_processing();
    marker.complete_extraction();
    let marker_path = StateMarker::file_path(temp_dir.path(), "20260101");
    marker.save(&marker_path).await.unwrap();

    let mut mock_dl = MockDataSource::new();
    mock_dl.expect_declared_record_count().returning(|_| None);
    mock_dl.expect_list_dump_files().returning(|| {
        Ok(vec![
            S3FileInfo { name: "data/discogs_20260101_artists.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "data/discogs_20260101_labels.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "data/discogs_20260101_masters.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "data/discogs_20260101_releases.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "data/discogs_20260101_CHECKSUM.txt".to_string(), size: 100 },
        ])
    });
    mock_dl.expect_get_latest_monthly_files().returning(|_| {
        Ok(vec![
            S3FileInfo { name: "discogs_20260101_artists.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "discogs_20260101_labels.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "discogs_20260101_masters.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "discogs_20260101_releases.xml.gz".to_string(), size: 1000 },
        ])
    });
    mock_dl.expect_set_state_marker().times(1).returning(|_, _| ());
    mock_dl.expect_download_discogs_data().times(1).returning(|| {
        Ok(vec![
            "discogs_20260101_artists.xml.gz".to_string(),
            "discogs_20260101_labels.xml.gz".to_string(),
            "discogs_20260101_masters.xml.gz".to_string(),
            "discogs_20260101_releases.xml.gz".to_string(),
        ])
    });
    mock_dl.expect_take_state_marker().times(1).returning(|| Some(StateMarker::new("20260101".to_string())));

    let mut mock_mq = MockMessagePublisher::new();
    mock_mq.expect_setup_exchange().returning(|_| Ok(()));
    mock_mq.expect_publish_batch().returning(|_, _| Ok(()));
    mock_mq.expect_send_file_complete().returning(|_, _, _, _| Ok(()));
    mock_mq.expect_send_extraction_complete().returning(|_, _, _, _, _| Ok(()));
    mock_mq.expect_close().returning(|| Ok(()));

    let factory = Arc::new(MockMqFactory { publisher: Arc::new(mock_mq) });

    let result = discogs_ingestion::extractor::process_discogs_data(
        config,
        state,
        shutdown,
        Arc::new(AtomicBool::new(false)),
        true,
        &mut mock_dl,
        factory,
        None,
    )
    .await;

    // Result may be Ok or Err — key assertion is download_discogs_data was called (verified by mock times(1))
    let _ = result;
}

#[tokio::test]
async fn test_default_mq_factory_create_fails_without_broker() {
    use discogs_ingestion::extractor::MessageQueueFactory;

    let factory = DefaultMessageQueueFactory::default();
    // Invalid port so connection fails fast
    let result: anyhow::Result<Arc<dyn discogs_ingestion::message_queue::MessagePublisher>> =
        factory.create("amqp://localhost:59999", "groovemap").await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_process_discogs_data_take_state_marker_none() {
    let temp_dir = TempDir::new().unwrap();
    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let shutdown = Arc::new(tokio::sync::Notify::new());

    let mut mock_dl = MockDataSource::new();
    mock_dl.expect_declared_record_count().returning(|_| None);
    mock_dl.expect_list_dump_files().returning(|| {
        Ok(vec![
            S3FileInfo { name: "data/discogs_20260101_artists.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "data/discogs_20260101_labels.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "data/discogs_20260101_masters.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "data/discogs_20260101_releases.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "data/discogs_20260101_CHECKSUM.txt".to_string(), size: 100 },
        ])
    });
    mock_dl.expect_get_latest_monthly_files().returning(|_| {
        Ok(vec![
            S3FileInfo { name: "discogs_20260101_artists.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "discogs_20260101_labels.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "discogs_20260101_masters.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "discogs_20260101_releases.xml.gz".to_string(), size: 1000 },
        ])
    });
    mock_dl.expect_set_state_marker().times(1).returning(|_, _| ());
    mock_dl.expect_download_discogs_data().times(1).returning(|| Ok(vec!["discogs_20260101_artists.xml.gz".to_string()]));
    // Return None to trigger the "State marker missing after download" error
    mock_dl.expect_take_state_marker().times(1).returning(|| None);

    let mock_mq = MockMessagePublisher::new();
    let factory = Arc::new(MockMqFactory { publisher: Arc::new(mock_mq) });

    let result = discogs_ingestion::extractor::process_discogs_data(
        config,
        state,
        shutdown,
        Arc::new(AtomicBool::new(false)),
        true,
        &mut mock_dl,
        factory,
        None,
    )
    .await;

    assert!(result.is_err());
    let err_msg = format!("{}", result.err().unwrap());
    assert!(err_msg.contains("State marker missing after download"), "Unexpected error: {}", err_msg);
}

#[tokio::test]
async fn test_process_discogs_data_no_data_files() {
    let temp_dir = TempDir::new().unwrap();
    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let shutdown = Arc::new(tokio::sync::Notify::new());

    let mut mock_dl = MockDataSource::new();
    mock_dl.expect_declared_record_count().returning(|_| None);
    mock_dl.expect_list_dump_files().returning(|| {
        Ok(vec![
            S3FileInfo { name: "data/discogs_20260101_artists.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "data/discogs_20260101_labels.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "data/discogs_20260101_masters.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "data/discogs_20260101_releases.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "data/discogs_20260101_CHECKSUM.txt".to_string(), size: 100 },
        ])
    });
    mock_dl.expect_get_latest_monthly_files().returning(|_| {
        Ok(vec![
            S3FileInfo { name: "discogs_20260101_artists.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "discogs_20260101_labels.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "discogs_20260101_masters.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "discogs_20260101_releases.xml.gz".to_string(), size: 1000 },
        ])
    });
    mock_dl.expect_set_state_marker().times(1).returning(|_, _| ());
    // Return only CHECKSUM — all get filtered out
    mock_dl.expect_download_discogs_data().times(1).returning(|| Ok(vec!["discogs_20260101_CHECKSUM.txt".to_string()]));
    mock_dl.expect_take_state_marker().times(1).returning(|| Some(StateMarker::new("20260101".to_string())));

    let mock_mq = MockMessagePublisher::new();
    let factory = Arc::new(MockMqFactory { publisher: Arc::new(mock_mq) });

    let result = discogs_ingestion::extractor::process_discogs_data(
        config,
        state,
        shutdown,
        Arc::new(AtomicBool::new(false)),
        true,
        &mut mock_dl,
        factory,
        None,
    )
    .await;

    // Should return Ok(true) — "No data files to process"
    assert!(result.is_ok());
    assert!(result.unwrap());
}

#[tokio::test]
async fn test_process_discogs_data_all_files_already_processed() {
    let temp_dir = TempDir::new().unwrap();
    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let shutdown = Arc::new(tokio::sync::Notify::new());

    // Create a state marker where processing is started but all files are complete
    let mut marker = StateMarker::new("20260101".to_string());
    marker.start_processing(1);
    marker.start_file_processing("discogs_20260101_artists.xml.gz");
    marker.complete_file_processing("discogs_20260101_artists.xml.gz", 1000);

    let mut mock_dl = MockDataSource::new();
    mock_dl.expect_declared_record_count().returning(|_| None);
    mock_dl.expect_list_dump_files().returning(|| {
        Ok(vec![
            S3FileInfo { name: "data/discogs_20260101_artists.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "data/discogs_20260101_labels.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "data/discogs_20260101_masters.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "data/discogs_20260101_releases.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "data/discogs_20260101_CHECKSUM.txt".to_string(), size: 100 },
        ])
    });
    mock_dl.expect_get_latest_monthly_files().returning(|_| {
        Ok(vec![
            S3FileInfo { name: "discogs_20260101_artists.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "discogs_20260101_labels.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "discogs_20260101_masters.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "discogs_20260101_releases.xml.gz".to_string(), size: 1000 },
        ])
    });
    mock_dl.expect_set_state_marker().times(1).returning(|_, _| ());
    mock_dl.expect_download_discogs_data().times(1).returning(|| Ok(vec!["discogs_20260101_artists.xml.gz".to_string()]));
    mock_dl.expect_take_state_marker().times(1).returning(move || Some(marker.clone()));

    let mut mock_mq = MockMessagePublisher::new();
    mock_mq.expect_send_extraction_complete().returning(|_, _, _, _, _| Ok(()));
    mock_mq.expect_close().returning(|| Ok(()));

    let factory = Arc::new(MockMqFactory { publisher: Arc::new(mock_mq) });

    let marker_path = StateMarker::file_path(temp_dir.path(), "20260101");
    let result = discogs_ingestion::extractor::process_discogs_data(
        config,
        state.clone(),
        shutdown,
        Arc::new(AtomicBool::new(false)),
        true,
        &mut mock_dl,
        factory,
        None,
    )
    .await;

    assert!(result.is_ok());
    assert!(result.unwrap());
    // The success side of the same branch — a landed broadcast still
    // reports success, marks the extraction durably complete, and sets health Completed.
    assert_eq!(state.read().await.extraction_status, ExtractionStatus::Completed);
    let persisted = StateMarker::load(&marker_path).await.unwrap().unwrap();
    assert_eq!(persisted.summary.overall_status, PhaseStatus::Completed);
}

#[tokio::test]
async fn test_process_discogs_data_mq_factory_create_fails_on_all_processed() {
    let temp_dir = TempDir::new().unwrap();
    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let shutdown = Arc::new(tokio::sync::Notify::new());

    let mut marker = StateMarker::new("20260101".to_string());
    marker.start_processing(1);
    marker.start_file_processing("discogs_20260101_artists.xml.gz");
    marker.complete_file_processing("discogs_20260101_artists.xml.gz", 1000);

    let mut mock_dl = MockDataSource::new();
    mock_dl.expect_declared_record_count().returning(|_| None);
    mock_dl.expect_list_dump_files().returning(|| {
        Ok(vec![
            S3FileInfo { name: "data/discogs_20260101_artists.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "data/discogs_20260101_labels.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "data/discogs_20260101_masters.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "data/discogs_20260101_releases.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "data/discogs_20260101_CHECKSUM.txt".to_string(), size: 100 },
        ])
    });
    mock_dl.expect_get_latest_monthly_files().returning(|_| {
        Ok(vec![
            S3FileInfo { name: "discogs_20260101_artists.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "discogs_20260101_labels.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "discogs_20260101_masters.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "discogs_20260101_releases.xml.gz".to_string(), size: 1000 },
        ])
    });
    mock_dl.expect_set_state_marker().times(1).returning(|_, _| ());
    mock_dl.expect_download_discogs_data().times(1).returning(|| Ok(vec!["discogs_20260101_artists.xml.gz".to_string()]));
    mock_dl.expect_take_state_marker().times(1).returning(move || Some(marker.clone()));

    // Factory that fails to create MQ connection — exercises the error path
    use discogs_ingestion::extractor::MessageQueueFactory;
    struct FailingMqFactory;
    #[async_trait::async_trait]
    impl MessageQueueFactory for FailingMqFactory {
        async fn create(&self, _url: &str, _exchange_prefix: &str) -> anyhow::Result<Arc<dyn discogs_ingestion::message_queue::MessagePublisher>> {
            Err(anyhow::anyhow!("AMQP connection refused"))
        }
    }
    let factory = Arc::new(FailingMqFactory);

    let result = discogs_ingestion::extractor::process_discogs_data(
        config,
        state.clone(),
        shutdown,
        Arc::new(AtomicBool::new(false)),
        true,
        &mut mock_dl,
        factory,
        None,
    )
    .await;

    // An unsent extraction_complete is a FAILURE, exactly as in the
    // normal completion path. Reporting Ok(true)/Completed here deferred the retry to the
    // next periodic sleep (15 days by default) while health, dashboard, and logs all
    // claimed the run had completed.
    assert!(result.is_ok());
    assert!(!result.unwrap(), "a failed extraction_complete broadcast must not report success");
    assert_eq!(state.read().await.extraction_status, ExtractionStatus::Failed);
}

/// Build a MockDataSource for the resumed all-files-already-processed Discogs path that
/// hands `marker` back after the (no-op) download. Mirrors the fixtures used by the
/// all-files-already-processed tests above.
fn mock_dl_returning_marker(marker: StateMarker) -> MockDataSource {
    let mut mock_dl = MockDataSource::new();
    mock_dl.expect_declared_record_count().returning(|_| None);
    mock_dl.expect_list_dump_files().returning(|| {
        Ok(vec![
            S3FileInfo { name: "data/discogs_20260101_artists.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "data/discogs_20260101_labels.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "data/discogs_20260101_masters.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "data/discogs_20260101_releases.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "data/discogs_20260101_CHECKSUM.txt".to_string(), size: 100 },
        ])
    });
    mock_dl.expect_get_latest_monthly_files().returning(|_| {
        Ok(vec![
            S3FileInfo { name: "discogs_20260101_artists.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "discogs_20260101_labels.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "discogs_20260101_masters.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "discogs_20260101_releases.xml.gz".to_string(), size: 1000 },
        ])
    });
    mock_dl.expect_set_state_marker().times(1).returning(|_, _| ());
    mock_dl.expect_download_discogs_data().times(1).returning(|| Ok(vec!["discogs_20260101_artists.xml.gz".to_string()]));
    mock_dl.expect_take_state_marker().times(1).returning(move || Some(marker.clone()));
    mock_dl
}

/// Regression: on the resumed all-files-already-processed
/// completion path, a failed extraction_complete broadcast must NOT flip the state marker
/// to fully Completed — otherwise should_process() returns Skip forever and the completion
/// signal is permanently lost. The marker must stay retryable, and a later successful send
/// must then finalize it.
#[tokio::test]
async fn test_process_discogs_data_resumed_completion_amqp_failure_stays_retryable() {
    let temp_dir = TempDir::new().unwrap();
    let config = Arc::new(test_config(temp_dir.path()));
    let shutdown = Arc::new(tokio::sync::Notify::new());
    let marker_path = StateMarker::file_path(&config.discogs_root, "20260101");

    // Marker: processing started, the single file complete → resumed-empty branch,
    // overall_status still InProgress (extraction not yet broadcast).
    let mut marker = StateMarker::new("20260101".to_string());
    marker.start_processing(1);
    marker.start_file_processing("discogs_20260101_artists.xml.gz");
    marker.complete_file_processing("discogs_20260101_artists.xml.gz", 1000);
    assert_ne!(marker.summary.overall_status, PhaseStatus::Completed);

    // Phase 1: AMQP broadcast fails (RabbitMQ restarting).
    struct FailingMqFactory;
    #[async_trait::async_trait]
    impl discogs_ingestion::extractor::MessageQueueFactory for FailingMqFactory {
        async fn create(&self, _url: &str, _prefix: &str) -> anyhow::Result<Arc<dyn discogs_ingestion::message_queue::MessagePublisher>> {
            Err(anyhow::anyhow!("AMQP connection refused"))
        }
    }
    let mut mock_dl = mock_dl_returning_marker(marker.clone());
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let result = discogs_ingestion::extractor::process_discogs_data(
        config.clone(),
        state,
        shutdown.clone(),
        Arc::new(AtomicBool::new(false)),
        false,
        &mut mock_dl,
        Arc::new(FailingMqFactory),
        None,
    )
    .await;
    assert!(result.is_ok(), "a send failure is logged, not fatal");

    let persisted = StateMarker::load(&marker_path).await.unwrap().expect("marker must be persisted");
    assert_ne!(
        persisted.summary.overall_status,
        PhaseStatus::Completed,
        "must not mark Completed when extraction_complete failed to send — it would Skip forever"
    );
    assert!(matches!(persisted.should_process(), ProcessingDecision::Continue), "unsent completion must remain retryable (Continue), not Skip");

    // Phase 2: next cycle, RabbitMQ is back — the broadcast succeeds and finalizes the marker.
    let mut mock_ok = MockMessagePublisher::new();
    mock_ok.expect_send_extraction_complete().times(1).returning(|_, _, _, _, _| Ok(()));
    mock_ok.expect_close().returning(|| Ok(()));
    let ok_factory = Arc::new(MockMqFactory { publisher: Arc::new(mock_ok) });

    let mut mock_dl2 = mock_dl_returning_marker(persisted);
    let state2 = Arc::new(RwLock::new(ExtractorState::default()));
    let result2 = discogs_ingestion::extractor::process_discogs_data(
        config.clone(),
        state2,
        shutdown,
        Arc::new(AtomicBool::new(false)),
        false,
        &mut mock_dl2,
        ok_factory,
        None,
    )
    .await;
    assert!(result2.is_ok() && result2.unwrap());

    let finalized = StateMarker::load(&marker_path).await.unwrap().expect("marker must be persisted");
    assert_eq!(finalized.summary.overall_status, PhaseStatus::Completed, "a successful retry broadcast must finalize the marker as Completed");
}

/// Regression: after a crash-and-resume, extraction_complete's
/// record_counts must carry the TRUE per-type totals for types completed in an earlier
/// session — not 0. The per-run ExtractionProgress is reset each run, so counts must come
/// from the persisted progress_by_file. This also verifies the /health rehydration: the
/// resumed run's ExtractionProgress reflects the pre-crash totals rather than 0.
#[tokio::test]
async fn test_process_discogs_data_resumed_record_counts_from_persisted_progress() {
    use std::collections::HashMap;
    use std::sync::Mutex as StdMutex;

    let temp_dir = TempDir::new().unwrap();
    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let shutdown = Arc::new(tokio::sync::Notify::new());

    // Marker from an earlier session: artists + labels completed (real counts), processing
    // still InProgress (complete_processing was never reached before the crash).
    let mut marker = StateMarker::new("20260101".to_string());
    marker.start_processing(2);
    marker.start_file_processing("discogs_20260101_artists.xml.gz");
    marker.complete_file_processing("discogs_20260101_artists.xml.gz", 1000);
    marker.start_file_processing("discogs_20260101_labels.xml.gz");
    marker.complete_file_processing("discogs_20260101_labels.xml.gz", 2000);
    assert_eq!(marker.processing_phase.status, PhaseStatus::InProgress);

    let mut mock_dl = MockDataSource::new();
    mock_dl.expect_declared_record_count().returning(|_| None);
    mock_dl.expect_list_dump_files().returning(|| {
        Ok(vec![
            S3FileInfo { name: "data/discogs_20260101_artists.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "data/discogs_20260101_labels.xml.gz".to_string(), size: 1000 },
        ])
    });
    mock_dl.expect_get_latest_monthly_files().returning(|_| {
        Ok(vec![
            S3FileInfo { name: "discogs_20260101_artists.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "discogs_20260101_labels.xml.gz".to_string(), size: 1000 },
        ])
    });
    mock_dl.expect_set_state_marker().times(1).returning(|_, _| ());
    mock_dl
        .expect_download_discogs_data()
        .times(1)
        .returning(|| Ok(vec!["discogs_20260101_artists.xml.gz".to_string(), "discogs_20260101_labels.xml.gz".to_string()]));
    mock_dl.expect_take_state_marker().times(1).returning(move || Some(marker.clone()));

    // Capture the record_counts actually broadcast.
    let captured: Arc<StdMutex<Option<HashMap<String, u64>>>> = Arc::new(StdMutex::new(None));
    let captured_clone = captured.clone();
    let mut mock_mq = MockMessagePublisher::new();
    mock_mq.expect_send_extraction_complete().times(1).returning(move |_version, _started, counts, _skipped, _types| {
        *captured_clone.lock().unwrap() = Some(counts);
        Ok(())
    });
    mock_mq.expect_close().returning(|| Ok(()));
    let factory = Arc::new(MockMqFactory { publisher: Arc::new(mock_mq) });

    let result = discogs_ingestion::extractor::process_discogs_data(
        config,
        state.clone(),
        shutdown,
        Arc::new(AtomicBool::new(false)),
        false,
        &mut mock_dl,
        factory,
        None,
    )
    .await;
    assert!(result.is_ok() && result.unwrap());

    // The broadcast must report the true pre-crash totals, NOT 0.
    let counts = captured.lock().unwrap().clone().expect("extraction_complete must have been sent");
    assert_eq!(counts.get("artists").copied(), Some(1000), "artists count must come from persisted progress, not the reset per-run counter");
    assert_eq!(counts.get("labels").copied(), Some(2000), "labels count must come from persisted progress, not the reset per-run counter");

    // /health rehydration: the resumed run's ExtractionProgress reflects the pre-crash totals.
    let s = state.read().await;
    assert_eq!(s.extraction_progress.artists, 1000, "resume must rehydrate artists progress for /health");
    assert_eq!(s.extraction_progress.labels, 2000, "resume must rehydrate labels progress for /health");
}

// ──────────────────────────────────────────────────────────────────────────────

// ──────────────────────────────────────────────────────────────────────────────
// process_discogs_data — all files processed, extraction_complete send fails
// (covers extractor.rs line 177)
// ──────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_process_discogs_data_all_processed_extraction_complete_send_fails() {
    let temp_dir = TempDir::new().unwrap();
    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let shutdown = Arc::new(tokio::sync::Notify::new());

    // State marker where processing is started and file is already completed
    let mut marker = StateMarker::new("20260101".to_string());
    marker.start_processing(1);
    marker.start_file_processing("discogs_20260101_artists.xml.gz");
    marker.complete_file_processing("discogs_20260101_artists.xml.gz", 1000);

    let mut mock_dl = MockDataSource::new();
    mock_dl.expect_declared_record_count().returning(|_| None);
    mock_dl
        .expect_list_dump_files()
        .returning(|| Ok(vec![S3FileInfo { name: "data/discogs_20260101_artists.xml.gz".to_string(), size: 1000 }]));
    mock_dl
        .expect_get_latest_monthly_files()
        .returning(|_| Ok(vec![S3FileInfo { name: "discogs_20260101_artists.xml.gz".to_string(), size: 1000 }]));
    mock_dl.expect_set_state_marker().times(1).returning(|_, _| ());
    mock_dl.expect_download_discogs_data().times(1).returning(|| Ok(vec!["discogs_20260101_artists.xml.gz".to_string()]));
    mock_dl.expect_take_state_marker().times(1).returning(move || Some(marker.clone()));

    // MQ that fails on send_extraction_complete
    let mut mock_mq = MockMessagePublisher::new();
    mock_mq
        .expect_send_extraction_complete()
        .returning(|_, _, _, _, _| Err(anyhow::anyhow!("extraction_complete send failed")));
    mock_mq.expect_close().returning(|| Ok(()));

    let factory = Arc::new(MockMqFactory { publisher: Arc::new(mock_mq) });

    let result = process_discogs_data(config, state.clone(), shutdown, Arc::new(AtomicBool::new(false)), true, &mut mock_dl, factory, None).await;

    // The send failed, so the version still owes a broadcast. The
    // early path must report that out of band (Ok(false) + ExtractionStatus::Failed) so the
    // initial-run promotion to Err / cooldown-restart retries within minutes, instead of
    // claiming success and sleeping out a whole periodic cycle.
    assert!(result.is_ok());
    assert!(!result.unwrap(), "a failed extraction_complete broadcast must not report success");
    assert_eq!(state.read().await.extraction_status, ExtractionStatus::Failed);
}

// ──────────────────────────────────────────────────────────────────────────────
// ExtractionStatus as_str coverage
// ──────────────────────────────────────────────────────────────────────────────

#[test]
fn test_extraction_status_as_str_all_variants() {
    assert_eq!(ExtractionStatus::Idle.as_str(), "idle");
    assert_eq!(ExtractionStatus::Running.as_str(), "running");
    assert_eq!(ExtractionStatus::Completed.as_str(), "completed");
    assert_eq!(ExtractionStatus::Waiting.as_str(), "waiting");
    assert_eq!(ExtractionStatus::Failed.as_str(), "failed");
}

// ──────────────────────────────────────────────────────────────────────────────
// Helper: create a gzipped XML file on disk for process_single_file tests
// ──────────────────────────────────────────────────────────────────────────────

fn create_gzipped_xml_file(dir: &std::path::Path, filename: &str, xml_content: &str) {
    let file_path = dir.join(filename);
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(xml_content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    std::fs::write(file_path, compressed).unwrap();
}

fn compile_test_rules(yaml: &str) -> Arc<CompiledRulesConfig> {
    let config: RulesConfig = serde_saphyr::from_str(yaml).unwrap();
    Arc::new(CompiledRulesConfig::compile(config).unwrap())
}

// ──────────────────────────────────────────────────────────────────────────────
// process_single_file — with rules/validator path (covers extractor.rs 344-395)
// ──────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_process_single_file_with_rules_no_violations() {
    let temp_dir = TempDir::new().unwrap();

    let xml_content = r#"<?xml version="1.0" encoding="UTF-8"?>
<artists>
    <artist id="1">
        <name>Test Artist</name>
        <profile>Some profile</profile>
    </artist>
    <artist id="2">
        <name>Another Artist</name>
    </artist>
</artists>"#;

    let filename = "discogs_20260101_artists.xml.gz";
    create_gzipped_xml_file(temp_dir.path(), filename, xml_content);

    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let state_marker = Arc::new(Mutex::new(StateMarker::new("20260101".to_string())));
    let marker_path = temp_dir.path().join("marker.json");

    let mut mock_mq = MockMessagePublisher::new();
    mock_mq.expect_setup_exchange().returning(|_| Ok(()));
    mock_mq.expect_publish_batch().times(1..).returning(|messages, _| {
        assert!(messages.iter().all(|message| message.dump_version == "20260101"), "the rules pipeline stamps the run's dump version");
        for message in messages {
            let wire = serde_json::to_value(discogs_ingestion::types::Message::Data(message)).unwrap();
            assert_eq!(wire["dump_version"], "20260101", "the rules pipeline publishes the run's dump version");
        }
        Ok(())
    });
    mock_mq.expect_send_file_complete().returning(|_, _, _, _| Ok(()));
    mock_mq.expect_close().returning(|| Ok(()));

    let mq: Arc<dyn discogs_ingestion::message_queue::MessagePublisher> = Arc::new(mock_mq);

    let rules = compile_test_rules(
        r#"
rules:
  artists:
    - name: name_required
      field: name
      condition: {type: required}
      severity: error
"#,
    );

    let result = process_single_file(filename, config, state.clone(), state_marker, marker_path, mq, Some(rules)).await;

    assert!(result.is_ok(), "process_single_file with rules should succeed: {:?}", result);

    let s = state.read().await;
    assert!(s.completed_files.contains(filename));
    assert_eq!(s.extraction_progress.artists, 2);
}

#[tokio::test]
async fn test_process_single_file_with_rules_and_violations() {
    let temp_dir = TempDir::new().unwrap();

    // One artist has name, one doesn't — triggers violation
    let xml_content = r#"<?xml version="1.0" encoding="UTF-8"?>
<artists>
    <artist id="1">
        <name>Good Artist</name>
    </artist>
    <artist id="2">
        <profile>Missing name</profile>
    </artist>
</artists>"#;

    let filename = "discogs_20260101_artists.xml.gz";
    create_gzipped_xml_file(temp_dir.path(), filename, xml_content);

    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let state_marker = Arc::new(Mutex::new(StateMarker::new("20260101".to_string())));
    let marker_path = temp_dir.path().join("marker.json");

    let mut mock_mq = MockMessagePublisher::new();
    mock_mq.expect_setup_exchange().returning(|_| Ok(()));
    mock_mq.expect_publish_batch().returning(|_, _| Ok(()));
    mock_mq.expect_send_file_complete().returning(|_, _, _, _| Ok(()));
    mock_mq.expect_close().returning(|| Ok(()));

    let mq: Arc<dyn discogs_ingestion::message_queue::MessagePublisher> = Arc::new(mock_mq);

    let rules = compile_test_rules(
        r#"
rules:
  artists:
    - name: name_required
      field: name
      condition: {type: required}
      severity: error
"#,
    );

    let result = process_single_file(filename, config, state.clone(), state_marker, marker_path, mq, Some(rules)).await;

    assert!(result.is_ok(), "process_single_file with violations should still succeed: {:?}", result);

    let s = state.read().await;
    assert!(s.completed_files.contains(filename));
    assert_eq!(s.extraction_progress.artists, 2);

    // Check that flagged files were written
    let flagged_dir = temp_dir.path().join("flagged").join("20260101").join("artists");
    assert!(flagged_dir.exists(), "Flagged directory should be created for violations");
}

#[tokio::test]
async fn test_process_single_file_without_rules() {
    let temp_dir = TempDir::new().unwrap();

    let xml_content = r#"<?xml version="1.0" encoding="UTF-8"?>
<labels>
    <label>
        <id>1</id>
        <name>Test Label</name>
    </label>
</labels>"#;

    let filename = "discogs_20260101_labels.xml.gz";
    create_gzipped_xml_file(temp_dir.path(), filename, xml_content);

    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let state_marker = Arc::new(Mutex::new(StateMarker::new("20260101".to_string())));
    let marker_path = temp_dir.path().join("marker.json");

    let mut mock_mq = MockMessagePublisher::new();
    mock_mq.expect_setup_exchange().returning(|_| Ok(()));
    mock_mq.expect_publish_batch().times(1..).returning(|messages, _| {
        assert!(messages.iter().all(|message| message.dump_version == "20260101"), "the no-rules pipeline stamps the run's dump version");
        for message in messages {
            let wire = serde_json::to_value(discogs_ingestion::types::Message::Data(message)).unwrap();
            assert_eq!(wire["dump_version"], "20260101", "the no-rules pipeline publishes the run's dump version");
        }
        Ok(())
    });
    mock_mq.expect_send_file_complete().returning(|_, _, _, _| Ok(()));
    mock_mq.expect_close().returning(|| Ok(()));

    let mq: Arc<dyn discogs_ingestion::message_queue::MessagePublisher> = Arc::new(mock_mq);

    let result = process_single_file(filename, config, state.clone(), state_marker, marker_path, mq, None).await;

    assert!(result.is_ok(), "process_single_file without rules should succeed: {:?}", result);

    let s = state.read().await;
    assert!(s.completed_files.contains(filename));
    assert_eq!(s.extraction_progress.labels, 1);
}

// ──────────────────────────────────────────────────────────────────────────────
// process_discogs_data — Reprocess decision path (covers extractor.rs 131-132)
// ──────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_process_discogs_data_reprocess_decision() {
    let temp_dir = TempDir::new().unwrap();
    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let shutdown = Arc::new(tokio::sync::Notify::new());

    // Create a state marker with a failed download phase — triggers Reprocess
    let mut marker = StateMarker::new("20260101".to_string());
    marker.download_phase.status = discogs_ingestion::state_marker::PhaseStatus::Failed;
    let marker_path = StateMarker::file_path(temp_dir.path(), "20260101");
    marker.save(&marker_path).await.unwrap();

    let mut mock_dl = MockDataSource::new();
    mock_dl.expect_declared_record_count().returning(|_| None);
    mock_dl
        .expect_list_dump_files()
        .returning(|| Ok(vec![S3FileInfo { name: "data/discogs_20260101_artists.xml.gz".to_string(), size: 1000 }]));
    mock_dl
        .expect_get_latest_monthly_files()
        .returning(|_| Ok(vec![S3FileInfo { name: "discogs_20260101_artists.xml.gz".to_string(), size: 1000 }]));
    mock_dl.expect_set_state_marker().times(1).returning(|_, _| ());
    mock_dl.expect_download_discogs_data().times(1).returning(|| Ok(vec!["discogs_20260101_artists.xml.gz".to_string()]));
    mock_dl.expect_take_state_marker().times(1).returning(|| Some(StateMarker::new("20260101".to_string())));

    let mut mock_mq = MockMessagePublisher::new();
    mock_mq.expect_setup_exchange().returning(|_| Ok(()));
    mock_mq.expect_publish_batch().returning(|_, _| Ok(()));
    mock_mq.expect_send_file_complete().returning(|_, _, _, _| Ok(()));
    mock_mq.expect_send_extraction_complete().returning(|_, _, _, _, _| Ok(()));
    mock_mq.expect_close().returning(|| Ok(()));

    let factory = Arc::new(MockMqFactory { publisher: Arc::new(mock_mq) });

    let result = process_discogs_data(config, state, shutdown, Arc::new(AtomicBool::new(false)), false, &mut mock_dl, factory, None).await;

    // Key assertion: download_discogs_data was called (Reprocess path taken)
    let _ = result;
}

// ──────────────────────────────────────────────────────────────────────────────
// process_discogs_data — end-to-end with actual file processing
// (covers lines 218-258, 283-290 in extractor.rs)
// ──────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_process_discogs_data_end_to_end_success() {
    let temp_dir = TempDir::new().unwrap();

    // Create actual gzipped XML files on disk
    let xml_content = r#"<?xml version="1.0" encoding="UTF-8"?>
<artists>
    <artist id="1">
        <name>Test Artist</name>
    </artist>
</artists>"#;
    create_gzipped_xml_file(temp_dir.path(), "discogs_20260101_artists.xml.gz", xml_content);

    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let shutdown = Arc::new(tokio::sync::Notify::new());

    let mut mock_dl = MockDataSource::new();
    mock_dl.expect_declared_record_count().returning(|_| None);
    mock_dl
        .expect_list_dump_files()
        .returning(|| Ok(vec![S3FileInfo { name: "data/discogs_20260101_artists.xml.gz".to_string(), size: 1000 }]));
    mock_dl
        .expect_get_latest_monthly_files()
        .returning(|_| Ok(vec![S3FileInfo { name: "discogs_20260101_artists.xml.gz".to_string(), size: 1000 }]));
    mock_dl.expect_set_state_marker().times(1).returning(|_, _| ());
    mock_dl.expect_download_discogs_data().times(1).returning(|| Ok(vec!["discogs_20260101_artists.xml.gz".to_string()]));
    mock_dl.expect_take_state_marker().times(1).returning(|| Some(StateMarker::new("20260101".to_string())));

    let mut mock_mq = MockMessagePublisher::new();
    mock_mq.expect_setup_exchange().returning(|_| Ok(()));
    mock_mq.expect_publish_batch().returning(|_, _| Ok(()));
    mock_mq.expect_send_file_complete().returning(|_, _, _, _| Ok(()));
    mock_mq.expect_send_extraction_complete().returning(|_, _, _, _, _| Ok(()));
    mock_mq.expect_close().returning(|| Ok(()));

    let factory = Arc::new(MockMqFactory { publisher: Arc::new(mock_mq) });

    let result = process_discogs_data(config, state.clone(), shutdown, Arc::new(AtomicBool::new(false)), false, &mut mock_dl, factory, None).await;

    assert!(result.is_ok(), "End-to-end processing should succeed: {:?}", result);
    assert!(result.unwrap(), "Should return true for successful processing");

    let s = state.read().await;
    assert_eq!(s.extraction_status, ExtractionStatus::Completed);
    assert!(s.completed_files.contains("discogs_20260101_artists.xml.gz"));
    assert_eq!(s.extraction_progress.artists, 1);
}

/// Regression: a shutdown flag already set when process_discogs_data reaches the file
/// loop must stop it from starting (and therefore finalizing) the run. The not-yet-started file is
/// skipped so it stays pending in the state marker for a clean resume, the run is NOT marked
/// Completed, and it returns Ok(false) — never Err (which would send main into the failure
/// cooldown). Mirrors test_process_discogs_data_end_to_end_success but with the flag pre-set.
#[tokio::test]
async fn test_process_discogs_data_shutdown_before_files_does_not_finalize() {
    let temp_dir = TempDir::new().unwrap();

    let xml_content = r#"<?xml version="1.0" encoding="UTF-8"?>
<artists>
    <artist id="1">
        <name>Test Artist</name>
    </artist>
</artists>"#;
    create_gzipped_xml_file(temp_dir.path(), "discogs_20260101_artists.xml.gz", xml_content);

    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let shutdown = Arc::new(tokio::sync::Notify::new());

    // Shutdown already requested when the run is entered.
    let shutdown_flag = Arc::new(AtomicBool::new(true));

    // The run bails out before touching the downloader at all:
    // starting a multi-GB download under shutdown guarantees a SIGKILL mid-transfer.
    let mut mock_dl = MockDataSource::new();
    mock_dl.expect_declared_record_count().returning(|_| None);
    mock_dl
        .expect_list_dump_files()
        .times(0)
        .returning(|| Ok(vec![S3FileInfo { name: "data/discogs_20260101_artists.xml.gz".to_string(), size: 1000 }]));
    mock_dl
        .expect_get_latest_monthly_files()
        .times(0)
        .returning(|_| Ok(vec![S3FileInfo { name: "discogs_20260101_artists.xml.gz".to_string(), size: 1000 }]));
    mock_dl.expect_set_state_marker().times(0).returning(|_, _| ());
    mock_dl.expect_download_discogs_data().times(0).returning(|| Ok(vec!["discogs_20260101_artists.xml.gz".to_string()]));
    mock_dl.expect_take_state_marker().times(0).returning(|| Some(StateMarker::new("20260101".to_string())));

    let mut mock_mq = MockMessagePublisher::new();
    mock_mq.expect_setup_exchange().returning(|_| Ok(()));
    mock_mq.expect_publish_batch().returning(|_, _| Ok(()));
    mock_mq.expect_send_file_complete().returning(|_, _, _, _| Ok(()));
    mock_mq.expect_send_extraction_complete().returning(|_, _, _, _, _| Ok(()));
    mock_mq.expect_close().returning(|| Ok(()));

    let factory = Arc::new(MockMqFactory { publisher: Arc::new(mock_mq) });

    let result = process_discogs_data(config, state.clone(), shutdown, shutdown_flag, false, &mut mock_dl, factory, None).await;

    // Not promoted to Err — a graceful shutdown must not trip main's failure cooldown.
    assert!(result.is_ok(), "shutdown must not surface as Err: {:?}", result);
    assert!(!result.unwrap(), "a shutdown-interrupted run must return false (not complete)");

    let s = state.read().await;
    // Nothing completed, and the run never even flipped the status to Running.
    assert_ne!(s.extraction_status, ExtractionStatus::Completed, "an interrupted run must not report Completed");
    assert_ne!(s.extraction_status, ExtractionStatus::Running, "a run entered under shutdown must not announce itself as Running");
    assert!(!s.completed_files.contains("discogs_20260101_artists.xml.gz"), "skipped file must not be marked completed");
}

#[tokio::test]
async fn test_process_discogs_data_end_to_end_with_rules() {
    let temp_dir = TempDir::new().unwrap();

    let xml_content = r#"<?xml version="1.0" encoding="UTF-8"?>
<artists>
    <artist id="1">
        <name>Valid Artist</name>
    </artist>
    <artist id="2">
        <profile>No name here</profile>
    </artist>
</artists>"#;
    create_gzipped_xml_file(temp_dir.path(), "discogs_20260101_artists.xml.gz", xml_content);

    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let shutdown = Arc::new(tokio::sync::Notify::new());

    let mut mock_dl = MockDataSource::new();
    mock_dl.expect_declared_record_count().returning(|_| None);
    mock_dl
        .expect_list_dump_files()
        .returning(|| Ok(vec![S3FileInfo { name: "data/discogs_20260101_artists.xml.gz".to_string(), size: 1000 }]));
    mock_dl
        .expect_get_latest_monthly_files()
        .returning(|_| Ok(vec![S3FileInfo { name: "discogs_20260101_artists.xml.gz".to_string(), size: 1000 }]));
    mock_dl.expect_set_state_marker().times(1).returning(|_, _| ());
    mock_dl.expect_download_discogs_data().times(1).returning(|| Ok(vec!["discogs_20260101_artists.xml.gz".to_string()]));
    mock_dl.expect_take_state_marker().times(1).returning(|| Some(StateMarker::new("20260101".to_string())));

    let mut mock_mq = MockMessagePublisher::new();
    mock_mq.expect_setup_exchange().returning(|_| Ok(()));
    mock_mq.expect_publish_batch().returning(|_, _| Ok(()));
    mock_mq.expect_send_file_complete().returning(|_, _, _, _| Ok(()));
    mock_mq.expect_send_extraction_complete().returning(|_, _, _, _, _| Ok(()));
    mock_mq.expect_close().returning(|| Ok(()));

    let factory = Arc::new(MockMqFactory { publisher: Arc::new(mock_mq) });

    let rules = compile_test_rules(
        r#"
rules:
  artists:
    - name: name_required
      field: name
      condition: {type: required}
      severity: error
"#,
    );

    let result =
        process_discogs_data(config, state.clone(), shutdown, Arc::new(AtomicBool::new(false)), false, &mut mock_dl, factory, Some(rules)).await;

    assert!(result.is_ok(), "End-to-end with rules should succeed: {:?}", result);
    assert!(result.unwrap());

    let s = state.read().await;
    assert_eq!(s.extraction_status, ExtractionStatus::Completed);
    assert_eq!(s.extraction_progress.artists, 2);
}

// ──────────────────────────────────────────────────────────────────────────────
// process_discogs_data — send_extraction_complete failure path
// (covers extractor.rs lines 283-284)
// ──────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_process_discogs_data_extraction_complete_failure() {
    let temp_dir = TempDir::new().unwrap();

    let xml_content = r#"<?xml version="1.0" encoding="UTF-8"?>
<artists>
    <artist id="1">
        <name>Test Artist</name>
    </artist>
</artists>"#;
    create_gzipped_xml_file(temp_dir.path(), "discogs_20260101_artists.xml.gz", xml_content);

    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let shutdown = Arc::new(tokio::sync::Notify::new());

    let mut mock_dl = MockDataSource::new();
    mock_dl.expect_declared_record_count().returning(|_| None);
    mock_dl
        .expect_list_dump_files()
        .returning(|| Ok(vec![S3FileInfo { name: "data/discogs_20260101_artists.xml.gz".to_string(), size: 1000 }]));
    mock_dl
        .expect_get_latest_monthly_files()
        .returning(|_| Ok(vec![S3FileInfo { name: "discogs_20260101_artists.xml.gz".to_string(), size: 1000 }]));
    mock_dl.expect_set_state_marker().times(1).returning(|_, _| ());
    mock_dl.expect_download_discogs_data().times(1).returning(|| Ok(vec!["discogs_20260101_artists.xml.gz".to_string()]));
    mock_dl.expect_take_state_marker().times(1).returning(|| Some(StateMarker::new("20260101".to_string())));

    // MQ that fails on send_extraction_complete
    let mut mock_mq = MockMessagePublisher::new();
    mock_mq.expect_setup_exchange().returning(|_| Ok(()));
    mock_mq.expect_publish_batch().returning(|_, _| Ok(()));
    mock_mq.expect_send_file_complete().returning(|_, _, _, _| Ok(()));
    mock_mq.expect_send_extraction_complete().returning(|_, _, _, _, _| Err(anyhow::anyhow!("AMQP send failed")));
    mock_mq.expect_close().returning(|| Ok(()));

    let factory = Arc::new(MockMqFactory { publisher: Arc::new(mock_mq) });

    let result = process_discogs_data(config, state.clone(), shutdown, Arc::new(AtomicBool::new(false)), false, &mut mock_dl, factory, None).await;

    // Should return Ok(false) — extraction_complete failure makes success=false
    assert!(result.is_ok());
    assert!(!result.unwrap(), "Should return false when extraction_complete fails");

    let s = state.read().await;
    assert_eq!(s.extraction_status, ExtractionStatus::Failed);
}

// ──────────────────────────────────────────────────────────────────────────────
// process_discogs_data — mq_factory.create failure at final extraction_complete
// (covers extractor.rs lines 288-290)
// ──────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_process_discogs_data_mq_factory_create_fails_at_extraction_complete() {
    let temp_dir = TempDir::new().unwrap();

    let xml_content = r#"<?xml version="1.0" encoding="UTF-8"?>
<artists>
    <artist id="1">
        <name>Test Artist</name>
    </artist>
</artists>"#;
    create_gzipped_xml_file(temp_dir.path(), "discogs_20260101_artists.xml.gz", xml_content);

    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let shutdown = Arc::new(tokio::sync::Notify::new());

    let mut mock_dl = MockDataSource::new();
    mock_dl.expect_declared_record_count().returning(|_| None);
    mock_dl
        .expect_list_dump_files()
        .returning(|| Ok(vec![S3FileInfo { name: "data/discogs_20260101_artists.xml.gz".to_string(), size: 1000 }]));
    mock_dl
        .expect_get_latest_monthly_files()
        .returning(|_| Ok(vec![S3FileInfo { name: "discogs_20260101_artists.xml.gz".to_string(), size: 1000 }]));
    mock_dl.expect_set_state_marker().times(1).returning(|_, _| ());
    mock_dl.expect_download_discogs_data().times(1).returning(|| Ok(vec!["discogs_20260101_artists.xml.gz".to_string()]));
    mock_dl.expect_take_state_marker().times(1).returning(|| Some(StateMarker::new("20260101".to_string())));

    // Factory that succeeds for per-file MQ but fails for the final extraction_complete MQ
    use std::sync::atomic::AtomicUsize;
    let call_count = Arc::new(AtomicUsize::new(0));

    struct CountingMqFactory {
        publisher: Arc<dyn discogs_ingestion::message_queue::MessagePublisher>,
        call_count: Arc<AtomicUsize>,
    }
    #[async_trait::async_trait]
    impl discogs_ingestion::extractor::MessageQueueFactory for CountingMqFactory {
        async fn create(&self, _url: &str, _exchange_prefix: &str) -> anyhow::Result<Arc<dyn discogs_ingestion::message_queue::MessagePublisher>> {
            let count = self.call_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if count == 0 {
                Ok(self.publisher.clone())
            } else {
                Err(anyhow::anyhow!("AMQP connection refused"))
            }
        }
    }

    let mut mock_mq = MockMessagePublisher::new();
    mock_mq.expect_setup_exchange().returning(|_| Ok(()));
    mock_mq.expect_publish_batch().returning(|_, _| Ok(()));
    mock_mq.expect_send_file_complete().returning(|_, _, _, _| Ok(()));
    mock_mq.expect_close().returning(|| Ok(()));

    let factory = Arc::new(CountingMqFactory { publisher: Arc::new(mock_mq), call_count });

    let result = process_discogs_data(config, state.clone(), shutdown, Arc::new(AtomicBool::new(false)), false, &mut mock_dl, factory, None).await;

    // Should return Ok(false) — extraction_complete MQ connection failure
    assert!(result.is_ok());
    assert!(!result.unwrap(), "Should return false when final MQ create fails");

    let s = state.read().await;
    assert_eq!(s.extraction_status, ExtractionStatus::Failed);
}

// ──────────────────────────────────────────────────────────────────────────────
// process_discogs_data — multiple files end-to-end
// ──────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_process_discogs_data_multiple_files() {
    let temp_dir = TempDir::new().unwrap();

    let artists_xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<artists>
    <artist id="1"><name>Artist 1</name></artist>
</artists>"#;
    let labels_xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<labels>
    <label><id>1</id><name>Label 1</name></label>
</labels>"#;

    create_gzipped_xml_file(temp_dir.path(), "discogs_20260101_artists.xml.gz", artists_xml);
    create_gzipped_xml_file(temp_dir.path(), "discogs_20260101_labels.xml.gz", labels_xml);

    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let shutdown = Arc::new(tokio::sync::Notify::new());

    let mut mock_dl = MockDataSource::new();
    mock_dl.expect_declared_record_count().returning(|_| None);
    mock_dl.expect_list_dump_files().returning(|| {
        Ok(vec![
            S3FileInfo { name: "data/discogs_20260101_artists.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "data/discogs_20260101_labels.xml.gz".to_string(), size: 1000 },
        ])
    });
    mock_dl.expect_get_latest_monthly_files().returning(|_| {
        Ok(vec![
            S3FileInfo { name: "discogs_20260101_artists.xml.gz".to_string(), size: 1000 },
            S3FileInfo { name: "discogs_20260101_labels.xml.gz".to_string(), size: 1000 },
        ])
    });
    mock_dl.expect_set_state_marker().times(1).returning(|_, _| ());
    mock_dl
        .expect_download_discogs_data()
        .times(1)
        .returning(|| Ok(vec!["discogs_20260101_artists.xml.gz".to_string(), "discogs_20260101_labels.xml.gz".to_string()]));
    mock_dl.expect_take_state_marker().times(1).returning(|| Some(StateMarker::new("20260101".to_string())));

    let mut mock_mq = MockMessagePublisher::new();
    mock_mq.expect_setup_exchange().returning(|_| Ok(()));
    mock_mq.expect_publish_batch().returning(|_, _| Ok(()));
    mock_mq.expect_send_file_complete().returning(|_, _, _, _| Ok(()));
    mock_mq.expect_send_extraction_complete().returning(|_, _, _, _, _| Ok(()));
    mock_mq.expect_close().returning(|| Ok(()));

    let factory = Arc::new(MockMqFactory { publisher: Arc::new(mock_mq) });

    let result = process_discogs_data(config, state.clone(), shutdown, Arc::new(AtomicBool::new(false)), false, &mut mock_dl, factory, None).await;

    assert!(result.is_ok());
    assert!(result.unwrap());

    let s = state.read().await;
    assert_eq!(s.extraction_status, ExtractionStatus::Completed);
    assert_eq!(s.completed_files.len(), 2);
    assert_eq!(s.extraction_progress.artists, 1);
    assert_eq!(s.extraction_progress.labels, 1);
}

// ──────────────────────────────────────────────────────────────────────────────
// process_discogs_data — version extraction failure
// ──────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_process_discogs_data_version_extraction_failure() {
    let temp_dir = TempDir::new().unwrap();
    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let shutdown = Arc::new(tokio::sync::Notify::new());

    let mut mock_dl = MockDataSource::new();
    mock_dl.expect_declared_record_count().returning(|_| None);
    mock_dl
        .expect_list_dump_files()
        .returning(|| Ok(vec![S3FileInfo { name: "data/invalidfilename".to_string(), size: 1000 }]));
    mock_dl
        .expect_get_latest_monthly_files()
        .returning(|_| Ok(vec![S3FileInfo { name: "invalidfilename".to_string(), size: 1000 }]));

    let mock_mq = MockMessagePublisher::new();
    let factory = Arc::new(MockMqFactory { publisher: Arc::new(mock_mq) });

    let result = process_discogs_data(config, state, shutdown, Arc::new(AtomicBool::new(false)), false, &mut mock_dl, factory, None).await;

    assert!(result.is_err());
}

// ──────────────────────────────────────────────────────────────────────────────
// process_discogs_data — list_dump_files failure
// ──────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_process_discogs_data_list_dump_files_failure() {
    let temp_dir = TempDir::new().unwrap();
    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let shutdown = Arc::new(tokio::sync::Notify::new());

    let mut mock_dl = MockDataSource::new();
    mock_dl.expect_declared_record_count().returning(|_| None);
    mock_dl.expect_list_dump_files().returning(|| Err(anyhow::anyhow!("HTTP timeout")));

    let mock_mq = MockMessagePublisher::new();
    let factory = Arc::new(MockMqFactory { publisher: Arc::new(mock_mq) });

    let result = process_discogs_data(config, state, shutdown, Arc::new(AtomicBool::new(false)), false, &mut mock_dl, factory, None).await;

    assert!(result.is_err());
}

// ──────────────────────────────────────────────────────────────────────────────
// process_discogs_data — download_discogs_data failure
// ──────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_process_discogs_data_download_failure() {
    let temp_dir = TempDir::new().unwrap();
    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let shutdown = Arc::new(tokio::sync::Notify::new());

    let mut mock_dl = MockDataSource::new();
    mock_dl.expect_declared_record_count().returning(|_| None);
    mock_dl
        .expect_list_dump_files()
        .returning(|| Ok(vec![S3FileInfo { name: "data/discogs_20260101_artists.xml.gz".to_string(), size: 1000 }]));
    mock_dl
        .expect_get_latest_monthly_files()
        .returning(|_| Ok(vec![S3FileInfo { name: "discogs_20260101_artists.xml.gz".to_string(), size: 1000 }]));
    mock_dl.expect_set_state_marker().returning(|_, _| ());
    mock_dl.expect_download_discogs_data().returning(|| Err(anyhow::anyhow!("Download failed")));

    let mock_mq = MockMessagePublisher::new();
    let factory = Arc::new(MockMqFactory { publisher: Arc::new(mock_mq) });

    let result = process_discogs_data(config, state, shutdown, Arc::new(AtomicBool::new(false)), false, &mut mock_dl, factory, None).await;

    assert!(result.is_err());
}

// ──────────────────────────────────────────────────────────────────────────────
// Malformed records (F4). A malformed record is dropped and never published. Before the fix
// the drop was only logged and counted in an OTel counter that exists only with OTLP set:
// the file still completed with the sent-record count, and file_complete, extraction_complete,
// the state marker and /metrics never mentioned it. Each test below fails on that behaviour.
// ──────────────────────────────────────────────────────────────────────────────

const MALFORMED_ARTISTS_FILE: &str = "discogs_20260101_artists.xml.gz";

/// An artists dump of three records whose middle one holds an XML error.
const ONE_MALFORMED_ARTIST: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<artists>
<artist><id>1</id><name>Good One</name></artist>
<artist><id>2</id><name>Poison</nome></artist>
<artist><id>3</id><name>Good Three</name></artist>
</artists>"#;

fn malformed_mock_mq() -> MockMessagePublisher {
    let mut mock_mq = MockMessagePublisher::new();
    mock_mq.expect_setup_exchange().returning(|_| Ok(()));
    mock_mq.expect_publish_batch().returning(|_, _| Ok(()));
    mock_mq.expect_close().times(..).returning(|| Ok(()));
    mock_mq
}

#[tokio::test]
async fn test_malformed_record_fails_the_file_under_the_default_limit() {
    let temp_dir = TempDir::new().unwrap();
    create_gzipped_xml_file(temp_dir.path(), MALFORMED_ARTISTS_FILE, ONE_MALFORMED_ARTIST);

    let config = Arc::new(test_config(temp_dir.path()));
    assert_eq!(config.max_malformed_records, 0);
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let state_marker = Arc::new(Mutex::new(StateMarker::new("20260101".to_string())));
    let marker_path = temp_dir.path().join("marker.json");

    let mut mock_mq = malformed_mock_mq();
    mock_mq.expect_send_file_complete().times(0).returning(|_, _, _, _| Ok(()));
    let mq: Arc<dyn discogs_ingestion::message_queue::MessagePublisher> = Arc::new(mock_mq);

    let result = process_single_file(MALFORMED_ARTISTS_FILE, config, state.clone(), state_marker.clone(), marker_path.clone(), mq, None).await;

    let err = result.expect_err("a file with a malformed record must fail under DISCOGS_MAX_MALFORMED_RECORDS=0");
    assert!(format!("{err:#}").contains("1 malformed record(s)"), "unexpected error: {err:#}");
    assert!(format!("{err:#}").contains("DISCOGS_MAX_MALFORMED_RECORDS=0"), "unexpected error: {err:#}");

    // The marker keeps the file pending and says why, in memory and on disk.
    let saved = StateMarker::load(&marker_path).await.unwrap().expect("the failure must be saved to the marker");
    for marker in [&*state_marker.lock().await, &saved] {
        let status = &marker.processing_phase.progress_by_file[MALFORMED_ARTISTS_FILE];
        assert_ne!(status.status, PhaseStatus::Completed, "a file over the limit must not be marked done");
        assert_eq!(status.malformed_records, 1);
        assert_eq!(status.first_malformed_positions.len(), 1);
        assert_eq!(marker.processing_phase.malformed_records, 1);
        assert!(
            marker
                .processing_phase
                .errors
                .iter()
                .any(|e| e.contains(MALFORMED_ARTISTS_FILE) && e.contains("DISCOGS_MAX_MALFORMED_RECORDS")),
            "the reason must be recorded in processing_phase.errors: {:?}",
            marker.processing_phase.errors
        );
    }

    let s = state.read().await;
    assert_eq!(s.malformed_records.artists, 1, "/health and /metrics read this counter");
    assert!(!s.completed_files.contains(MALFORMED_ARTISTS_FILE));
}

#[tokio::test]
async fn test_malformed_records_within_a_raised_limit_are_reported_in_file_complete() {
    let temp_dir = TempDir::new().unwrap();
    create_gzipped_xml_file(temp_dir.path(), MALFORMED_ARTISTS_FILE, ONE_MALFORMED_ARTIST);

    let config = Arc::new(ExtractorConfig { max_malformed_records: 1, ..test_config(temp_dir.path()) });
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let state_marker = Arc::new(Mutex::new(StateMarker::new("20260101".to_string())));
    let marker_path = temp_dir.path().join("marker.json");

    let mut mock_mq = malformed_mock_mq();
    mock_mq
        .expect_send_file_complete()
        .withf(|data_type, file, total_processed, skipped_lines| {
            *data_type == DataType::Artists && file == MALFORMED_ARTISTS_FILE && *total_processed == 2 && skipped_lines.lines == 1
        })
        .times(1)
        .returning(|_, _, _, _| Ok(()));
    let mq: Arc<dyn discogs_ingestion::message_queue::MessagePublisher> = Arc::new(mock_mq);

    process_single_file(MALFORMED_ARTISTS_FILE, config, state.clone(), state_marker.clone(), marker_path, mq, None)
        .await
        .expect("a malformed count within the operator's limit completes the file");

    let marker = state_marker.lock().await;
    let status = &marker.processing_phase.progress_by_file[MALFORMED_ARTISTS_FILE];
    assert_eq!(status.status, PhaseStatus::Completed);
    assert_eq!((status.records_extracted, status.malformed_records), (2, 1));
    assert!(marker.processing_phase.errors.is_empty());
    assert_eq!(state.read().await.malformed_records.artists, 1);
}

#[tokio::test]
async fn test_clean_file_reports_zero_skipped_lines() {
    let temp_dir = TempDir::new().unwrap();
    write_minimal_artists_gz(&temp_dir.path().join(MALFORMED_ARTISTS_FILE));

    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let state_marker = Arc::new(Mutex::new(StateMarker::new("20260101".to_string())));
    let marker_path = temp_dir.path().join("marker.json");

    let mut mock_mq = malformed_mock_mq();
    mock_mq
        .expect_send_file_complete()
        .withf(|_, _, total, skipped| *total == 1 && skipped.lines == 0 && skipped.rules == 0)
        .times(1)
        .returning(|_, _, _, _| Ok(()));
    let mq: Arc<dyn discogs_ingestion::message_queue::MessagePublisher> = Arc::new(mock_mq);

    process_single_file(MALFORMED_ARTISTS_FILE, config, state, state_marker, marker_path, mq, None).await.unwrap();
}

/// Run `process_discogs_data` over `files` (already on disk under `root`) and return the result
/// and the `(record_counts, skipped_line_counts)` of every extraction_complete it sent.
#[allow(clippy::type_complexity)]
async fn run_discogs(
    config: ExtractorConfig,
    state: Arc<RwLock<ExtractorState>>,
    files: &[&str],
    marker: StateMarker,
) -> (anyhow::Result<bool>, Vec<(std::collections::HashMap<String, u64>, std::collections::HashMap<String, u64>)>) {
    use std::sync::Mutex as StdMutex;

    let listed: Vec<S3FileInfo> = files.iter().map(|f| S3FileInfo { name: f.to_string(), size: 1000 }).collect();
    let names: Vec<String> = files.iter().map(|f| f.to_string()).collect();
    let mut mock_dl = MockDataSource::new();
    mock_dl.expect_declared_record_count().returning(|_| None);
    let listed_clone = listed.clone();
    mock_dl.expect_list_dump_files().returning(move || Ok(listed_clone.clone()));
    mock_dl.expect_get_latest_monthly_files().returning(move |_| Ok(listed.clone()));
    mock_dl.expect_set_state_marker().returning(|_, _| ());
    mock_dl.expect_download_discogs_data().returning(move || Ok(names.clone()));
    mock_dl.expect_take_state_marker().times(1).returning(move || Some(marker.clone()));

    let sent = Arc::new(StdMutex::new(Vec::new()));
    let sent_clone = sent.clone();
    let mut mock_mq = malformed_mock_mq();
    mock_mq.expect_send_file_complete().returning(|_, _, _, _| Ok(()));
    mock_mq.expect_send_extraction_complete().returning(move |_version, _started, records, skipped, _types| {
        sent_clone.lock().unwrap().push((records, skipped.lines));
        Ok(())
    });
    let factory = Arc::new(MockMqFactory { publisher: Arc::new(mock_mq) });

    let result = process_discogs_data(
        Arc::new(config),
        state,
        Arc::new(tokio::sync::Notify::new()),
        Arc::new(AtomicBool::new(false)),
        false,
        &mut mock_dl,
        factory,
        None,
    )
    .await;
    let sent = sent.lock().unwrap().clone();
    (result, sent)
}

#[tokio::test]
async fn test_malformed_record_blocks_extraction_complete_under_the_default_limit() {
    let temp_dir = TempDir::new().unwrap();
    create_gzipped_xml_file(temp_dir.path(), MALFORMED_ARTISTS_FILE, ONE_MALFORMED_ARTIST);
    let state = Arc::new(RwLock::new(ExtractorState::default()));

    let (result, sent) =
        run_discogs(test_config(temp_dir.path()), state.clone(), &[MALFORMED_ARTISTS_FILE], StateMarker::new("20260101".to_string())).await;

    assert!(!result.unwrap(), "the run must report failure");
    assert!(sent.is_empty(), "no extraction_complete may announce a file that dropped records: {sent:?}");
    assert_eq!(state.read().await.extraction_status, ExtractionStatus::Failed);
}

#[tokio::test]
async fn test_extraction_complete_carries_skipped_line_counts() {
    let temp_dir = TempDir::new().unwrap();
    create_gzipped_xml_file(temp_dir.path(), MALFORMED_ARTISTS_FILE, ONE_MALFORMED_ARTIST);
    let labels = "discogs_20260101_labels.xml.gz";
    create_gzipped_xml_file(temp_dir.path(), labels, "<labels><label><id>1</id><name>L</name></label></labels>");
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let config = ExtractorConfig { max_malformed_records: 1, ..test_config(temp_dir.path()) };

    let (result, sent) = run_discogs(config, state.clone(), &[MALFORMED_ARTISTS_FILE, labels], StateMarker::new("20260101".to_string())).await;

    assert!(result.unwrap());
    assert_eq!(sent.len(), 1);
    let (records, skipped) = &sent[0];
    assert_eq!(records.get("artists").copied(), Some(2));
    assert_eq!(records.get("labels").copied(), Some(1));
    assert_eq!(skipped.get("artists").copied(), Some(1), "skipped_line_counts must carry the dropped artist");
    assert_eq!(skipped.get("labels").copied(), Some(0));
}

#[tokio::test]
async fn test_resumed_extraction_complete_carries_persisted_skipped_line_counts() {
    // All files completed in an earlier session: the counts come from the marker, and /health
    // is rehydrated from it too.
    let temp_dir = TempDir::new().unwrap();
    let mut marker = StateMarker::new("20260101".to_string());
    marker.start_processing(1);
    marker.start_file_processing(MALFORMED_ARTISTS_FILE);
    marker.record_malformed_records(MALFORMED_ARTISTS_FILE, 3, &[10, 20, 30]);
    marker.complete_file_processing(MALFORMED_ARTISTS_FILE, 1000);
    let state = Arc::new(RwLock::new(ExtractorState::default()));

    let config = ExtractorConfig { max_malformed_records: 5, ..test_config(temp_dir.path()) };
    let (result, sent) = run_discogs(config, state.clone(), &[MALFORMED_ARTISTS_FILE], marker).await;

    assert!(result.unwrap());
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].0.get("artists").copied(), Some(1000));
    assert_eq!(sent[0].1.get("artists").copied(), Some(3));
}

#[tokio::test]
async fn test_extraction_complete_is_never_sent_with_a_zero_count() {
    // A marker written before empty dumps failed can hold a completed file with 0 records.
    // Announcing artists=0 would make consumers purge every artist row, so the run fails
    // instead and says how to recover.
    let temp_dir = TempDir::new().unwrap();
    let mut marker = StateMarker::new("20260101".to_string());
    marker.start_processing(1);
    marker.start_file_processing(MALFORMED_ARTISTS_FILE);
    marker.complete_file_processing(MALFORMED_ARTISTS_FILE, 0);
    let state = Arc::new(RwLock::new(ExtractorState::default()));

    let (result, sent) = run_discogs(test_config(temp_dir.path()), state.clone(), &[MALFORMED_ARTISTS_FILE], marker).await;

    assert!(!result.unwrap(), "the run must report failure");
    assert!(sent.is_empty(), "extraction_complete must not carry a zero count: {sent:?}");
    assert_eq!(state.read().await.extraction_status, ExtractionStatus::Failed);
}

// ── Manifest declared record count ───────────────────────────────────────────

const TWO_ARTISTS_FILE: &str = "discogs_20260101_artists.xml.gz";
const TWO_ARTISTS: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<artists>
    <artist id="1"><name>Kept</name></artist>
    <artist id="2"><name>Dropped by rule</name></artist>
</artists>"#;

/// Run a two-record file with `declared` as the manifest's count; returns the result, the
/// marker and how many `send_file_complete` calls were made.
async fn run_with_declared(declared: Option<u64>, rules: Option<Arc<CompiledRulesConfig>>) -> (anyhow::Result<()>, StateMarker, usize) {
    let temp_dir = TempDir::new().unwrap();
    create_gzipped_xml_file(temp_dir.path(), TWO_ARTISTS_FILE, TWO_ARTISTS);
    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let state_marker = Arc::new(Mutex::new(StateMarker::new("20260101".to_string())));
    let marker_path = temp_dir.path().join("marker.json");

    let sent = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = sent.clone();
    let mut mock_mq = MockMessagePublisher::new();
    mock_mq.expect_setup_exchange().returning(|_| Ok(()));
    mock_mq.expect_publish_batch().returning(|_, _| Ok(()));
    mock_mq.expect_send_file_complete().returning(move |_, _, _, _| {
        counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    });
    mock_mq.expect_close().returning(|| Ok(()));
    let mq: Arc<dyn discogs_ingestion::message_queue::MessagePublisher> = Arc::new(mock_mq);

    let result = process_single_file_expecting(TWO_ARTISTS_FILE, config, state, state_marker.clone(), marker_path.clone(), mq, rules, declared).await;
    let saved = StateMarker::load(&marker_path).await.unwrap().expect("marker saved");
    drop(state_marker);
    (result, saved, sent.load(std::sync::atomic::Ordering::SeqCst))
}

#[tokio::test]
async fn test_declared_count_above_parsed_fails_before_file_complete() {
    let (result, marker, sent) = run_with_declared(Some(5), None).await;
    let err = format!("{:#}", result.expect_err("declared 5 / parsed 2 must fail"));
    assert!(err.contains(TWO_ARTISTS_FILE) && err.contains("declares 5") && err.contains("2 were parsed"), "unexpected error: {err}");
    assert_eq!(sent, 0, "file_complete must not be sent for a mismatched file");
    assert_ne!(marker.processing_phase.progress_by_file[TWO_ARTISTS_FILE].status, PhaseStatus::Completed);
    assert!(marker.processing_phase.errors.iter().any(|e| e.contains("declares 5")), "{:?}", marker.processing_phase.errors);
}

#[tokio::test]
async fn test_declared_count_below_parsed_fails() {
    let (result, _, sent) = run_with_declared(Some(1), None).await;
    assert!(result.is_err());
    assert_eq!(sent, 0);
}

#[tokio::test]
async fn test_declared_count_equal_to_parsed_passes() {
    let (result, marker, sent) = run_with_declared(Some(2), None).await;
    result.unwrap();
    assert_eq!(sent, 1);
    assert_eq!(marker.processing_phase.progress_by_file[TWO_ARTISTS_FILE].status, PhaseStatus::Completed);
}

#[tokio::test]
async fn test_no_declared_count_is_unchecked() {
    let (result, _, sent) = run_with_declared(None, None).await;
    result.unwrap();
    assert_eq!(sent, 1);
}

/// A record dropped on purpose by a skip rule was still parsed, so it counts toward the
/// declared total: declared 2 passes although only 1 record is published.
#[tokio::test]
async fn test_records_skipped_by_rules_count_as_parsed() {
    let rules = compile_test_rules(
        r#"
skip_records:
  artists:
    - field: name
      contains: "dropped by rule"
      reason: test skip
"#,
    );
    let (result, _, sent) = run_with_declared(Some(2), Some(rules.clone())).await;
    result.unwrap();
    assert_eq!(sent, 1);
    let (result, _, _) = run_with_declared(Some(1), Some(rules)).await;
    assert!(result.is_err(), "the skipped record is still parsed, so declaring 1 must fail");
}

// ──────────────────────────────────────────────────────────────────────────────
// Records the skip rules drop (F4 of the 2026-12-26 re-judge). `total_processed` and
// `record_counts` hold the records sent, as the contract says; the skipped ones are
// announced in `rule_skipped_records` and `rule_skipped_record_counts`.
// ──────────────────────────────────────────────────────────────────────────────

const RULED_ARTISTS: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<artists>
<artist><id>1</id><name>One</name><profile>fine</profile></artist>
<artist><id>2</id><name>Two</name><profile>DO NOT USE</profile></artist>
<artist><id>3</id><name>Three</name><profile>fine</profile></artist>
<artist><id>4</id><name>Four</name><profile>DO NOT USE</profile></artist>
<artist><id>5</id><name>Five</name><profile>fine</profile></artist>
</artists>"#;

#[tokio::test]
async fn test_announced_counts_equal_published_records_when_skip_rules_drop_some() {
    use std::sync::Mutex as StdMutex;

    let temp_dir = TempDir::new().unwrap();
    create_gzipped_xml_file(temp_dir.path(), MALFORMED_ARTISTS_FILE, RULED_ARTISTS);
    let rules_path = temp_dir.path().join("rules.yaml");
    std::fs::write(&rules_path, "skip_records:\n  artists:\n    - field: profile\n      contains: \"DO NOT USE\"\n      reason: junk\n").unwrap();
    let rules = Arc::new(CompiledRulesConfig::compile(RulesConfig::load(&rules_path).unwrap()).unwrap());

    let config = Arc::new(test_config(temp_dir.path()));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let state_marker = Arc::new(Mutex::new(StateMarker::new("20260101".to_string())));
    let marker_path = temp_dir.path().join("marker.json");

    let published = Arc::new(StdMutex::new(0u64));
    let announced = Arc::new(StdMutex::new(None));
    let mut mock_mq = MockMessagePublisher::new();
    mock_mq.expect_setup_exchange().returning(|_| Ok(()));
    let published_clone = published.clone();
    mock_mq.expect_publish_batch().returning(move |batch, _| {
        *published_clone.lock().unwrap() += batch.len() as u64;
        Ok(())
    });
    let announced_clone = announced.clone();
    mock_mq.expect_send_file_complete().times(1).returning(move |_, _, total, skipped| {
        *announced_clone.lock().unwrap() = Some((total, skipped));
        Ok(())
    });
    mock_mq.expect_close().times(..).returning(|| Ok(()));
    let mq: Arc<dyn discogs_ingestion::message_queue::MessagePublisher> = Arc::new(mock_mq);

    process_single_file(MALFORMED_ARTISTS_FILE, config, state, state_marker.clone(), marker_path, mq, Some(rules))
        .await
        .unwrap();

    let (total, skipped) = announced.lock().unwrap().expect("file_complete was sent");
    assert_eq!(*published.lock().unwrap(), 3, "three records pass the rules");
    assert_eq!(total, *published.lock().unwrap(), "total_processed equals the records published");
    assert_eq!((skipped.lines, skipped.rules), (0, 2), "the rule-skipped records are reported in a field of their own");

    // The extraction_complete counts come from the marker: they must agree too.
    let marker = state_marker.lock().await;
    let status = &marker.processing_phase.progress_by_file[MALFORMED_ARTISTS_FILE];
    assert_eq!((status.records_extracted, status.rule_skipped_records), (3, 2));
}
