use anyhow::Result;
use async_trait::async_trait;
use chrono::Utc;
use discogs_ingestion::config::ExtractorConfig;
use discogs_ingestion::discogs::local_manifest::LocalManifestSource;
use discogs_ingestion::extractor::{ExtractorState, MessageQueueFactory, process_discogs_data};
use discogs_ingestion::message_queue::{ExtractionSkips, FileSkips, MessagePublisher};
use discogs_ingestion::types::{DataMessage, DataType, ExtractionCompleteMessage, FileCompleteMessage, Message};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use tempfile::TempDir;
use tokio::sync::RwLock;

#[path = "support/wire_keys.rs"]
mod wire_keys;

const CONTRACT_ROOT: &str = "contracts/extractor-smoke/v1";

#[derive(Default)]
struct CapturingPublisher {
    payloads: Mutex<Vec<Vec<u8>>>,
    exchanges: Mutex<Vec<DataType>>,
    completions: Mutex<Vec<(String, Vec<DataType>)>>,
}

impl CapturingPublisher {
    fn push(&self, message: &Message) -> Result<()> {
        self.payloads.lock().unwrap().push(serde_json::to_vec(message)?);
        Ok(())
    }

    fn exchanges(&self) -> Vec<DataType> {
        self.exchanges.lock().unwrap().clone()
    }

    fn completions(&self) -> Vec<(String, Vec<DataType>)> {
        self.completions.lock().unwrap().clone()
    }

    /// The published events, each checked first as bytes: parsing into a `Value` would hide a
    /// repeated key, which a strict consumer rejects.
    fn events(&self) -> Vec<Value> {
        let payloads = self.payloads.lock().unwrap();
        payloads.iter().for_each(|payload| wire_keys::assert_clean_wire_keys(payload));
        payloads.iter().map(|payload| serde_json::from_slice(payload).unwrap()).collect()
    }
}

#[async_trait]
impl MessagePublisher for CapturingPublisher {
    async fn setup_exchange(&self, data_type: DataType) -> Result<()> {
        self.exchanges.lock().unwrap().push(data_type);
        Ok(())
    }

    async fn publish(&self, message: Message, data_type: DataType) -> Result<()> {
        self.exchanges.lock().unwrap().push(data_type);
        self.push(&message)
    }

    async fn publish_batch(&self, messages: Vec<DataMessage>, data_type: DataType) -> Result<()> {
        self.exchanges.lock().unwrap().push(data_type);
        for message in messages {
            self.push(&Message::Data(message))?;
        }
        Ok(())
    }

    async fn send_file_complete(&self, data_type: DataType, file_name: &str, total_processed: u64, skipped: FileSkips) -> Result<()> {
        self.push(&Message::FileComplete(FileCompleteMessage {
            data_type: data_type.to_string(),
            timestamp: Utc::now(),
            total_processed,
            file: file_name.to_string(),
            skipped_lines: skipped.lines,
            rule_skipped_records: skipped.rules,
        }))
    }

    async fn send_extraction_complete(
        &self,
        version: &str,
        started_at: chrono::DateTime<Utc>,
        record_counts: HashMap<String, u64>,
        skipped: ExtractionSkips,
        data_types: &[DataType],
    ) -> Result<()> {
        self.completions.lock().unwrap().push((version.to_string(), data_types.to_vec()));
        self.push(&Message::ExtractionComplete(ExtractionCompleteMessage {
            version: version.to_string(),
            timestamp: Utc::now(),
            started_at,
            record_counts,
            skipped_line_counts: skipped.lines,
            rule_skipped_record_counts: skipped.rules,
        }))
    }

    async fn close(&self) -> Result<()> {
        Ok(())
    }
}

struct CapturingFactory {
    publisher: Arc<CapturingPublisher>,
}

#[async_trait]
impl MessageQueueFactory for CapturingFactory {
    async fn create(&self, _url: &str, _exchange_prefix: &str) -> Result<Arc<dyn MessagePublisher>> {
        Ok(self.publisher.clone())
    }
}

fn sha256(path: &Path) -> String {
    let bytes = std::fs::read(path).unwrap();
    hex::encode(Sha256::digest(bytes))
}

fn expected_events(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn normalize_dynamic_fields(events: &mut [Value], manifest: &Value) {
    let fixed_timestamp = manifest["semantic_normalizer"]["replace"]["file_complete.timestamp"].clone();
    for event in events {
        if event["type"] == "file_complete" {
            event["timestamp"] = fixed_timestamp.clone();
        }
    }
}

fn test_config(root: &Path) -> ExtractorConfig {
    ExtractorConfig {
        amqp_connection: "amqp://localhost:5672/%2F".to_string(),
        discogs_root: root.to_path_buf(),
        periodic_check_days: 1,
        health_port: 0,
        health_bind: std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
        trigger_token: None,
        max_workers: 1,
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

/// Run a manifest's input through the production path, as `--local-manifest` does.
async fn run_production(manifest_path: &Path, manifest: &Value, data_dir: &Path) -> (Arc<RwLock<ExtractorState>>, Arc<CapturingPublisher>) {
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let publisher = Arc::new(CapturingPublisher::default());
    let factory = Arc::new(CapturingFactory { publisher: publisher.clone() });
    let mut source = LocalManifestSource::from_manifest(manifest_path, data_dir.to_path_buf()).await.unwrap();
    let succeeded = process_discogs_data(
        Arc::new(test_config(data_dir)),
        state.clone(),
        Arc::new(tokio::sync::Notify::new()),
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
        false,
        &mut source,
        factory,
        None,
    )
    .await
    .unwrap();
    assert!(succeeded);
    assert!(data_dir.join(manifest["input"]["path"].as_str().unwrap()).is_file());
    (state, publisher)
}

/// Everything one local-manifest run produced, in publication order.
struct Run {
    manifest: Value,
    expected: Vec<Value>,
    actual: Vec<Value>,
    exchanges: Vec<DataType>,
    completions: Vec<(String, Vec<DataType>)>,
    progress: u64,
}

/// Check the manifest's pinned hashes, then run its input through the production path.
async fn run_manifest(manifest_name: &str, data_type: DataType, data_dir: &Path) -> Run {
    let repository = Path::new(env!("CARGO_MANIFEST_DIR"));
    let contract_root = repository.join(CONTRACT_ROOT);
    let manifest_path = contract_root.join(manifest_name);
    let manifest: Value = serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();

    assert_eq!(manifest["contract"], "groovemap.discogs-extractor-smoke");
    assert_eq!(manifest["version"], 1);
    assert_eq!(manifest["scope"], "single_file");
    assert_eq!(manifest["license"], "MIT");
    assert_eq!(manifest["data_origin"], "synthetic");
    assert_eq!(manifest["catalog_event_contract"]["name"], "groovemap.catalog-events");
    assert_eq!(manifest["catalog_event_contract"]["version"], 1);
    assert_eq!(manifest["semantic_normalizer"]["version"], 1);
    assert_eq!(manifest["input"]["data_type"], data_type.to_string());
    assert_eq!(manifest["input"]["records"], 1);
    assert_eq!(manifest["expected_event_stream"]["exchange"], format!("groovemap-discogs-{data_type}"));

    let input_path = contract_root.join(manifest["input"]["path"].as_str().unwrap());
    let expected_path = contract_root.join(manifest["expected_event_stream"]["path"].as_str().unwrap());
    let schema_path = contract_root.join(manifest["catalog_event_contract"]["schema"].as_str().unwrap());

    assert_eq!(sha256(&input_path), manifest["input"]["sha256"]);
    assert_eq!(sha256(&schema_path), manifest["catalog_event_contract"]["schema_sha256"]);

    let (state, publisher) = run_production(&manifest_path, &manifest, data_dir).await;

    let progress = {
        let state = state.read().await;
        match data_type {
            DataType::Artists => state.extraction_progress.artists,
            DataType::Labels => state.extraction_progress.labels,
            DataType::Masters => state.extraction_progress.masters,
            DataType::Releases => state.extraction_progress.releases,
        }
    };

    let mut actual = publisher.events();
    assert_eq!(sha256(&expected_path), manifest["expected_event_stream"]["sha256"]);
    let expected = expected_events(&expected_path);
    assert_eq!(expected.len() as u64, manifest["expected_event_stream"]["events"].as_u64().unwrap());
    for event in &expected {
        serde_json::from_value::<Message>(event.clone()).expect("every expected line must match a runtime catalog event type");
    }
    assert_eq!(actual.len(), expected.len() + 1, "the whole production run also emits extraction_complete");
    normalize_dynamic_fields(&mut actual[..expected.len()], &manifest);

    let version = actual.last().unwrap()["version"].clone();
    let data: Vec<&Value> = actual.iter().filter(|event| event["type"] == "data").collect();
    assert_eq!(data.len(), 1, "{manifest_name} publishes its one record");
    for event in data {
        assert_eq!(event["dump_version"], "20000101", "{manifest_name} stamps the dump version");
        assert_eq!(event["dump_version"], version, "{manifest_name} matches extraction_complete.version");
    }

    Run { manifest, expected, actual, exchanges: publisher.exchanges(), completions: publisher.completions(), progress }
}

#[tokio::test]
async fn versioned_tiny_dump_produces_the_pinned_rabbitmq_event_stream() {
    let data_dir = TempDir::new().unwrap();
    let run = run_manifest("manifest.json", DataType::Releases, data_dir.path()).await;
    assert_eq!(run.progress, 1);
    assert_eq!(&run.actual[..run.expected.len()], run.expected);
    let complete = &run.actual[run.expected.len()];
    assert_eq!(complete["type"], "extraction_complete");
    assert_eq!(complete["version"], "20000101");
    assert_eq!(complete["record_counts"]["releases"], 1);
    assert!(run.exchanges.iter().all(|exchange| *exchange == DataType::Releases), "a releases run touches only the releases exchange");
    assert_eq!(run.manifest["expected_event_stream"]["exchange"], "groovemap-discogs-releases");
}

/// Four local-manifest runs of the packaged fixtures form one complete dump: each type is
/// completed exactly once, for exactly its own exchange, and all four share the dump version.
#[tokio::test]
async fn four_manifest_runs_complete_every_discogs_type_exactly_once() {
    let runs = [
        ("manifest-artists.json", DataType::Artists),
        ("manifest-labels.json", DataType::Labels),
        ("manifest-masters.json", DataType::Masters),
        ("manifest.json", DataType::Releases),
    ];

    // Deployment runs all four against one shared data volume, so share one directory: the
    // version's state marker lives there and must not make later runs skip their own input.
    let data_dir = TempDir::new().unwrap();
    let mut completed: Vec<(String, DataType)> = Vec::new();
    for (manifest_name, data_type) in runs {
        let run = run_manifest(manifest_name, data_type, data_dir.path()).await;
        assert_eq!(run.progress, 1, "{manifest_name} extracts its one record");
        assert_eq!(&run.actual[..run.expected.len()], run.expected, "{manifest_name} publishes its pinned event stream");
        assert!(run.exchanges.iter().all(|exchange| *exchange == data_type), "{manifest_name} must not touch another type's exchange");

        let complete = &run.actual[run.expected.len()];
        assert_eq!(complete["type"], "extraction_complete");
        assert_eq!(complete["record_counts"][data_type.to_string()], 1);
        assert_eq!(run.completions.len(), 1, "{manifest_name} signals completion once");
        let (version, data_types) = &run.completions[0];
        assert_eq!(data_types, &vec![data_type], "{manifest_name} completes only the type it extracted");
        completed.extend(data_types.iter().map(|data_type| (version.clone(), *data_type)));
    }

    assert_eq!(completed.len(), 4);
    assert!(completed.iter().all(|(version, _)| version == "20000101"), "all four runs share the dump version");
    let mut types: Vec<String> = completed.iter().map(|(_, data_type)| data_type.to_string()).collect();
    types.sort();
    assert_eq!(types, ["artists", "labels", "masters", "releases"]);
}

/// A true re-run of an already processed input still skips: nothing is published again.
#[tokio::test]
async fn rerunning_a_processed_manifest_in_the_shared_directory_is_skipped() {
    let data_dir = TempDir::new().unwrap();
    for (manifest_name, data_type) in [("manifest-artists.json", DataType::Artists), ("manifest.json", DataType::Releases)] {
        run_manifest(manifest_name, data_type, data_dir.path()).await;
    }

    let publisher = Arc::new(CapturingPublisher::default());
    let factory = Arc::new(CapturingFactory { publisher: publisher.clone() });
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR")).join(CONTRACT_ROOT).join("manifest.json");
    let mut source = LocalManifestSource::from_manifest(&manifest, data_dir.path().to_path_buf()).await.unwrap();
    let succeeded = process_discogs_data(
        Arc::new(test_config(data_dir.path())),
        Arc::new(RwLock::new(ExtractorState::default())),
        Arc::new(tokio::sync::Notify::new()),
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
        false,
        &mut source,
        factory,
        None,
    )
    .await
    .unwrap();
    assert!(succeeded);
    assert!(publisher.events().is_empty(), "an already processed file must not be republished");
    assert!(publisher.completions().is_empty());
}

/// Set to rewrite the pinned event streams; see [`bless_the_pinned_event_streams`].
const BLESS_ENV: &str = "DISCOGS_SMOKE_BLESS";

/// Rewrites each manifest's expected event stream from what the production path publishes now,
/// normalized as the contract's semantic normalizer says, one key-sorted JSON object per line.
/// `just smoke-fixtures` runs it and then `scripts/refresh_smoke_manifests.py`, which pins the
/// new digests and counts in the manifests. Review the diff: it is the event contract changing.
#[tokio::test]
#[ignore = "rewrites the pinned streams; run it with `just smoke-fixtures`"]
async fn bless_the_pinned_event_streams() {
    // A bless accepts whatever the code emits, so it only ever runs by hand: CI and `just check`
    // compare the pinned streams and never rewrite them.
    assert!(std::env::var_os("CI").is_none(), "refusing to rewrite the pinned streams in CI");
    assert!(std::env::var_os(BLESS_ENV).is_some(), "set {BLESS_ENV}=1 to rewrite the pinned streams (or run `just smoke-fixtures`)");
    let contract_root = Path::new(env!("CARGO_MANIFEST_DIR")).join(CONTRACT_ROOT);
    for manifest_name in ["manifest-artists.json", "manifest-labels.json", "manifest-masters.json", "manifest.json"] {
        let manifest_path = contract_root.join(manifest_name);
        let manifest: Value = serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
        let data_dir = TempDir::new().unwrap();
        let (_, publisher) = run_production(&manifest_path, &manifest, data_dir.path()).await;

        // The single-file stream ends before the run-level extraction_complete.
        let mut events = publisher.events();
        assert_eq!(events.pop().map(|event| event["type"].clone()), Some(Value::from("extraction_complete")));
        normalize_dynamic_fields(&mut events, &manifest);
        let stream: String = events.iter().map(|event| format!("{}\n", serde_json::to_string(event).unwrap())).collect();
        std::fs::write(contract_root.join(manifest["expected_event_stream"]["path"].as_str().unwrap()), stream).unwrap();
    }
}
