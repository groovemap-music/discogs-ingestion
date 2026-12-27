use super::rules::{CompiledRulesConfig, RulesConfig};
use super::*;

#[test]
fn test_extract_data_type() {
    assert_eq!(extract_data_type("discogs_20241201_artists.xml.gz"), Some(DataType::Artists));
    assert_eq!(extract_data_type("discogs_20241201_labels.xml.gz"), Some(DataType::Labels));
    assert_eq!(extract_data_type("invalid_format.xml"), None);
}

#[test]
fn test_extract_data_type_all_types() {
    assert_eq!(extract_data_type("discogs_20241201_artists.xml.gz"), Some(DataType::Artists));
    assert_eq!(extract_data_type("discogs_20241201_labels.xml.gz"), Some(DataType::Labels));
    assert_eq!(extract_data_type("discogs_20241201_masters.xml.gz"), Some(DataType::Masters));
    assert_eq!(extract_data_type("discogs_20241201_releases.xml.gz"), Some(DataType::Releases));
}

#[test]
fn test_extract_data_type_invalid_formats() {
    assert_eq!(extract_data_type("invalid_format.xml"), None);
    assert_eq!(extract_data_type("no_underscores.xml.gz"), None);
    assert_eq!(extract_data_type("discogs_20241201.xml.gz"), None);
    assert_eq!(extract_data_type("discogs_20241201_unknown.xml.gz"), None);
}

// Deprecated ProcessingState tests removed - replaced by StateMarker integration tests below

#[test]
fn test_extract_version_from_filename() {
    assert_eq!(extract_version_from_filename("discogs_20260101_artists.xml.gz"), Some("20260101".to_string()));
    assert_eq!(extract_version_from_filename("discogs_20241201_labels.xml.gz"), Some("20241201".to_string()));
    assert_eq!(extract_version_from_filename("discogs_20230615_masters.xml.gz"), Some("20230615".to_string()));
}

#[test]
fn test_extract_version_from_filename_invalid() {
    // No underscores
    assert_eq!(extract_version_from_filename("nounderscore"), None);
    // Single part with no underscore
    assert_eq!(extract_version_from_filename("singlepart"), None);
    // Empty string
    assert_eq!(extract_version_from_filename(""), None);
    // Single underscore should still work (parts.len() == 2)
    assert_eq!(extract_version_from_filename("discogs_20260101"), Some("20260101".to_string()));
}

#[test]
fn test_extract_data_type_with_path_prefix() {
    // Filenames with path components - the split on '_' still works because
    // the path prefix becomes part of parts[0]
    assert_eq!(extract_data_type("2026/discogs_20260101_artists.xml.gz"), Some(DataType::Artists));
    assert_eq!(extract_data_type("data/discogs_20260101_releases.xml.gz"), Some(DataType::Releases));
    assert_eq!(extract_data_type("some/deep/path/discogs_20260101_masters.xml.gz"), Some(DataType::Masters));
}

#[test]
fn test_extract_data_type_empty_string() {
    assert_eq!(extract_data_type(""), None);
}

#[test]
fn test_extract_data_type_checksum_file() {
    // CHECKSUM is not a valid DataType, so extract_data_type should return None
    assert_eq!(extract_data_type("discogs_20260101_CHECKSUM.txt"), None);
}

fn compile_test_rules(yaml: &str) -> Arc<CompiledRulesConfig> {
    let config: RulesConfig = serde_saphyr::from_str(yaml).unwrap();
    Arc::new(CompiledRulesConfig::compile(config).unwrap())
}

#[tokio::test]
async fn test_message_validator_no_violations() {
    use tempfile::TempDir;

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

    let temp_dir = TempDir::new().unwrap();
    let (parse_sender, parse_receiver) = mpsc::channel::<DataMessage>(10);
    let (validated_sender, mut validated_receiver) = mpsc::channel::<DataMessage>(10);

    // Send a valid message (has name field)
    let msg = DataMessage {
        id: "1".to_string(),
        sha256: "abc".to_string(),
        data: serde_json::json!({"name": "Aphex Twin"}),
        dump_version: String::new(),
        raw_xml: None,
    };
    parse_sender.send(msg).await.unwrap();
    drop(parse_sender);

    let report = message_validator(parse_receiver, validated_sender, rules, "artists", temp_dir.path(), "20260301").await.unwrap();

    // Message should be forwarded downstream
    let received = validated_receiver.recv().await.unwrap();
    assert_eq!(received.id, "1");

    // No more messages
    assert!(validated_receiver.recv().await.is_none());

    // Report should have no violations
    assert!(!report.has_violations());
    assert_eq!(report.total_records["artists"], 1);
}

#[tokio::test]
async fn test_message_validator_with_violations() {
    use tempfile::TempDir;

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

    let temp_dir = TempDir::new().unwrap();
    let (parse_sender, parse_receiver) = mpsc::channel::<DataMessage>(10);
    let (validated_sender, mut validated_receiver) = mpsc::channel::<DataMessage>(10);

    // Send a message missing the required name field
    let msg = DataMessage {
        id: "42".to_string(),
        sha256: "def".to_string(),
        data: serde_json::json!({"profile": "test"}),
        dump_version: String::new(),
        raw_xml: None,
    };
    parse_sender.send(msg).await.unwrap();
    drop(parse_sender);

    let report = message_validator(parse_receiver, validated_sender, rules, "artists", temp_dir.path(), "20260301").await.unwrap();

    // Message should STILL be forwarded (validator doesn't filter)
    let received = validated_receiver.recv().await.unwrap();
    assert_eq!(received.id, "42");
    assert!(validated_receiver.recv().await.is_none());

    // Report should show violation
    assert!(report.has_violations());
    assert_eq!(report.total_records["artists"], 1);
    let rule_counts = &report.counts["artists"]["name_required"];
    assert_eq!(rule_counts.errors, 1);
}

#[tokio::test]
async fn test_message_validator_multiple_messages() {
    use tempfile::TempDir;

    let rules = compile_test_rules(
        r#"
rules:
  releases:
    - name: title_required
      field: title
      condition: {type: required}
      severity: error
    - name: year_range
      field: year
      condition: {type: range, min: 1900, max: 2100}
      severity: warning
"#,
    );

    let temp_dir = TempDir::new().unwrap();
    let (parse_sender, parse_receiver) = mpsc::channel::<DataMessage>(10);
    let (validated_sender, mut validated_receiver) = mpsc::channel::<DataMessage>(10);

    // Message 1: valid
    let msg1 = DataMessage {
        id: "1".to_string(),
        sha256: "a".to_string(),
        data: serde_json::json!({"title": "Good Album", "year": "2000"}),
        dump_version: String::new(),
        raw_xml: None,
    };
    // Message 2: missing title (error) + year out of range (warning)
    let msg2 = DataMessage {
        id: "2".to_string(),
        sha256: "b".to_string(),
        data: serde_json::json!({"year": "1800"}),
        dump_version: String::new(),
        raw_xml: None,
    };
    // Message 3: has title, year ok
    let msg3 = DataMessage {
        id: "3".to_string(),
        sha256: "c".to_string(),
        data: serde_json::json!({"title": "Another Album", "year": "1999"}),
        dump_version: String::new(),
        raw_xml: None,
    };

    parse_sender.send(msg1).await.unwrap();
    parse_sender.send(msg2).await.unwrap();
    parse_sender.send(msg3).await.unwrap();
    drop(parse_sender);

    let report = message_validator(parse_receiver, validated_sender, rules, "releases", temp_dir.path(), "20260301").await.unwrap();

    // All 3 messages forwarded
    let mut count = 0;
    while validated_receiver.recv().await.is_some() {
        count += 1;
    }
    assert_eq!(count, 3);

    // Check report
    assert_eq!(report.total_records["releases"], 3);
    assert!(report.has_violations());
    assert_eq!(report.counts["releases"]["title_required"].errors, 1);
    assert_eq!(report.counts["releases"]["year_range"].warnings, 1);
}

#[tokio::test]
async fn test_message_validator_writes_flagged_files() {
    use tempfile::TempDir;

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

    let temp_dir = TempDir::new().unwrap();
    let (parse_sender, parse_receiver) = mpsc::channel::<DataMessage>(10);
    let (validated_sender, mut validated_receiver) = mpsc::channel::<DataMessage>(10);

    let raw_xml = b"<artist><profile>test</profile></artist>".to_vec();
    let msg = DataMessage {
        id: "77".to_string(),
        sha256: "xyz".to_string(),
        data: serde_json::json!({"profile": "test"}),
        dump_version: String::new(),
        raw_xml: Some(raw_xml),
    };
    parse_sender.send(msg).await.unwrap();
    drop(parse_sender);

    let report = message_validator(parse_receiver, validated_sender, rules, "artists", temp_dir.path(), "20260301").await.unwrap();

    // Consume forwarded messages
    while validated_receiver.recv().await.is_some() {}

    assert!(report.has_violations());

    // Check flagged files were written
    let flagged_dir = temp_dir.path().join("flagged").join("20260301").join("artists");
    assert!(flagged_dir.join("77.xml").exists(), "Flagged XML should be written");
    assert!(flagged_dir.join("77.json").exists(), "Flagged JSON should be written");
    assert!(flagged_dir.join("violations.jsonl").exists(), "Violations JSONL should be written");

    // Check report file — now scoped to the data type's subdir so concurrent
    // per-file validators no longer overwrite a shared report.
    let report_path = temp_dir.path().join("flagged").join("20260301").join("artists").join("report.txt");
    assert!(report_path.exists(), "Per-type report file should be written");
}

#[tokio::test]
async fn test_message_validator_downstream_dropped() {
    use tempfile::TempDir;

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

    let temp_dir = TempDir::new().unwrap();
    let (parse_sender, parse_receiver) = mpsc::channel::<DataMessage>(10);
    let (validated_sender, validated_receiver) = mpsc::channel::<DataMessage>(1);

    // Drop receiver before sending messages
    drop(validated_receiver);

    // Send multiple messages — validator should detect dropped receiver and break
    for i in 0..5 {
        let msg = DataMessage {
            id: i.to_string(),
            sha256: format!("hash{}", i),
            data: serde_json::json!({"name": format!("Artist {}", i)}),
            dump_version: String::new(),
            raw_xml: None,
        };
        parse_sender.send(msg).await.unwrap();
    }
    drop(parse_sender);

    let report = message_validator(parse_receiver, validated_sender, rules, "artists", temp_dir.path(), "20260301").await.unwrap();

    // Should have processed at least 1 but potentially not all (downstream dropped)
    assert!(*report.total_records.get("artists").unwrap_or(&0) >= 1);
}

#[tokio::test]
async fn test_message_validator_no_rules_for_data_type() {
    use tempfile::TempDir;

    // Rules only for "releases", but we validate "artists"
    let rules = compile_test_rules(
        r#"
rules:
  releases:
    - name: title_required
      field: title
      condition: {type: required}
      severity: error
"#,
    );

    let temp_dir = TempDir::new().unwrap();
    let (parse_sender, parse_receiver) = mpsc::channel::<DataMessage>(10);
    let (validated_sender, mut validated_receiver) = mpsc::channel::<DataMessage>(10);

    let msg = DataMessage { id: "1".to_string(), sha256: "a".to_string(), data: serde_json::json!({}), dump_version: String::new(), raw_xml: None };
    parse_sender.send(msg).await.unwrap();
    drop(parse_sender);

    let report = message_validator(parse_receiver, validated_sender, rules, "artists", temp_dir.path(), "20260301").await.unwrap();

    // Message forwarded
    assert!(validated_receiver.recv().await.is_some());
    assert!(validated_receiver.recv().await.is_none());

    // No violations (no rules for artists)
    assert!(!report.has_violations());
    assert_eq!(report.total_records["artists"], 1);
}

// ── message_normalizer tests ───────────────────────────────

/// Regression: normalization + hashing must run unconditionally, not only inside
/// the optional validator stage. Feeds the normalizer the raw xmltodict shape the parser emits
/// (container-wrapped `members`, `@`-prefixed keys, empty sha256) and asserts the output carries
/// the flat consumer-ready shape and a populated content hash — the exact guarantees the no-rules
/// (else-branch) pipeline previously dropped.
#[tokio::test]
async fn test_message_normalizer_normalizes_and_hashes_without_rules() {
    let (in_sender, in_receiver) = mpsc::channel::<DataMessage>(10);
    let (out_sender, mut out_receiver) = mpsc::channel::<DataMessage>(10);

    let msg = DataMessage {
        id: "1".to_string(),
        sha256: String::new(), // parser emits an empty hash — normalizer must fill it in
        data: serde_json::json!({
            "id": "1",
            "name": "Aphex Twin",
            "members": {"name": [{"@id": "7", "#text": "Richard D. James"}]}
        }),
        dump_version: String::new(),
        raw_xml: None,
    };
    in_sender.send(msg).await.unwrap();
    drop(in_sender);

    message_normalizer(in_receiver, out_sender, DataType::Artists, "20260101".to_string()).await.unwrap();

    let got = out_receiver.recv().await.unwrap();

    // Content hash is now populated so downstream change detection works.
    assert!(!got.sha256.is_empty(), "normalizer must populate sha256");
    assert_eq!(got.dump_version, "20260101", "normalizer must stamp the dump version");

    // members is unwrapped into a flat array of objects with `@`/`#text` keys stripped —
    // the shape graphinator's `[m for m in members if m.get('id')]` requires.
    let members = got.data.get("members").expect("members present").as_array().expect("members is array");
    assert_eq!(members.len(), 1);
    assert_eq!(members[0].get("id").unwrap(), "7");
    assert_eq!(members[0].get("name").unwrap(), "Richard D. James");
    assert!(members[0].get("@id").is_none(), "@-prefixed keys must be stripped");

    // No more messages.
    assert!(out_receiver.recv().await.is_none());
}

/// The normalizer must produce byte-identical output regardless of which upstream stage feeds it,
/// so the rules and no-rules pipelines converge on the same published record + hash.
#[tokio::test]
async fn test_message_normalizer_hash_is_deterministic() {
    async fn normalize_one(record: serde_json::Value) -> DataMessage {
        let (in_sender, in_receiver) = mpsc::channel::<DataMessage>(1);
        let (out_sender, mut out_receiver) = mpsc::channel::<DataMessage>(1);
        in_sender
            .send(DataMessage { id: "1".to_string(), sha256: String::new(), data: record, dump_version: String::new(), raw_xml: None })
            .await
            .unwrap();
        drop(in_sender);
        message_normalizer(in_receiver, out_sender, DataType::Artists, "20260101".to_string()).await.unwrap();
        out_receiver.recv().await.unwrap()
    }

    let record = serde_json::json!({"id": "1", "name": "Aphex Twin", "members": {"name": [{"@id": "7", "#text": "Richard"}]}});
    let a = normalize_one(record.clone()).await;
    let b = normalize_one(record).await;
    assert_eq!(a.sha256, b.sha256);
    assert!(!a.sha256.is_empty());
}

/// A record unchanged between dumps keeps its hash: `dump_version` is envelope, not content.
#[tokio::test]
async fn test_message_normalizer_hash_excludes_dump_version() {
    async fn normalize_one(dump_version: &str) -> DataMessage {
        let (in_sender, in_receiver) = mpsc::channel::<DataMessage>(1);
        let (out_sender, mut out_receiver) = mpsc::channel::<DataMessage>(1);
        let message = DataMessage {
            id: "1".to_string(),
            sha256: String::new(),
            dump_version: String::new(),
            data: serde_json::json!({"id": "1", "name": "Aphex Twin"}),
            raw_xml: None,
        };
        in_sender.send(message).await.unwrap();
        drop(in_sender);
        message_normalizer(in_receiver, out_sender, DataType::Artists, dump_version.to_string()).await.unwrap();
        out_receiver.recv().await.unwrap()
    }

    let older = normalize_one("20260101").await;
    let newer = normalize_one("20260201").await;
    assert_ne!(older.dump_version, newer.dump_version);
    assert_eq!(older.sha256, newer.sha256);
    assert_eq!(older.sha256, crate::types::calculate_content_hash(&older.data));
}

// ── extraction_complete scope for one-shot and partial runs ─────────────────

const ARTISTS_FILE: &str = "discogs_20260101_artists.xml.gz";
const LABELS_FILE: &str = "discogs_20260101_labels.xml.gz";
const MASTERS_FILE: &str = "discogs_20260101_masters.xml.gz";
const RELEASES_FILE: &str = "discogs_20260101_releases.xml.gz";

#[test]
fn extracted_data_types_follows_canonical_order_and_selection() {
    let selected = vec![RELEASES_FILE.to_string(), ARTISTS_FILE.to_string()];
    assert_eq!(extracted_data_types(&selected), vec![DataType::Artists, DataType::Releases]);
}

#[test]
fn extracted_data_types_dedupes_and_ignores_unknown_files() {
    let selected = vec![LABELS_FILE.to_string(), "README.txt".to_string(), LABELS_FILE.to_string()];
    assert_eq!(extracted_data_types(&selected), vec![DataType::Labels]);
}

#[test]
fn extracted_data_types_is_empty_for_no_files() {
    assert!(extracted_data_types(&[]).is_empty());
}

/// A marker whose listed files are already processed. `process_discogs_data` then takes the
/// all-files-complete path, which is the path that broadcasts `extraction_complete`, so the
/// test needs no XML parsing and no live broker.
fn marker_with_completed_files(files: &[&str]) -> StateMarker {
    let mut marker = StateMarker::new("20260101".to_string());
    marker.start_processing(files.len());
    for file in files {
        marker.start_file_processing(file);
        marker.complete_file_processing(file, 1);
    }
    marker
}

/// Run `process_discogs_data` over `files` with a mocked source and publisher. `send` is the
/// result the publisher returns for `extraction_complete`, and `expected` is the exact set of
/// exchanges it must be sent to.
async fn run_completion_broadcast(files: &[&str], send: std::result::Result<(), &'static str>, expected: Vec<DataType>) -> Result<bool> {
    let discogs_root = tempfile::TempDir::new().unwrap();
    let names: Vec<String> = files.iter().map(|file| file.to_string()).collect();
    let mut marker = marker_with_completed_files(files);
    marker.save(&StateMarker::file_path(discogs_root.path(), "20260101")).await.unwrap();

    let slot: Arc<std::sync::Mutex<Option<StateMarker>>> = Arc::default();
    let listed: Vec<crate::types::S3FileInfo> = names.iter().map(|name| crate::types::S3FileInfo { name: name.clone(), size: 1 }).collect();
    let mut source = downloader::MockDataSource::new();
    source.expect_declared_record_count().returning(|_| None);
    source.expect_list_dump_files().returning(move || Ok(listed.clone()));
    source.expect_get_latest_monthly_files().returning(|files| Ok(files.to_vec()));
    let slot_set = slot.clone();
    source.expect_set_state_marker().returning(move |state_marker, _path| {
        *slot_set.lock().unwrap() = Some(state_marker);
    });
    source.expect_download_discogs_data().returning(move || Ok(names.clone()));
    let slot_take = slot.clone();
    source.expect_take_state_marker().returning(move || slot_take.lock().unwrap().take());

    let mut publisher = crate::message_queue::MockMessagePublisher::new();
    publisher
        .expect_send_extraction_complete()
        .withf(move |_version, _started_at, _counts, _skipped, data_types| data_types == expected.as_slice())
        .times(1)
        .returning(move |_, _, _, _, _| send.map_err(anyhow::Error::msg));
    publisher.expect_close().returning(|| Ok(()));
    let publisher: Arc<dyn crate::message_queue::MessagePublisher> = Arc::new(publisher);

    let mut factory = crate::runtime::MockMessageQueueFactory::new();
    factory.expect_create().returning(move |_, _| Ok(publisher.clone()));

    let config = Arc::new(ExtractorConfig { discogs_root: discogs_root.path().to_path_buf(), ..Default::default() });
    process_discogs_data(
        config,
        Arc::new(RwLock::new(ExtractorState::default())),
        Arc::new(tokio::sync::Notify::new()),
        Arc::new(AtomicBool::new(false)),
        false,
        &mut source,
        Arc::new(factory),
        None,
    )
    .await
}

#[tokio::test]
async fn partial_run_broadcasts_extraction_complete_only_to_selected_types() {
    // Only releases was extracted, so only the releases exchange gets the signal. Labels and
    // masters never appear in the expectation, so any publish to them fails the mock.
    let success = run_completion_broadcast(&[RELEASES_FILE], Ok(()), vec![DataType::Releases]).await.unwrap();
    assert!(success, "a partial run whose selected exchanges all accept the signal completes");
}

#[tokio::test]
async fn unbound_unselected_type_does_not_fail_partial_run() {
    // Labels has no bound queue in this environment, but the run does not extract labels, so
    // it is never published to. The run must still complete.
    let success = run_completion_broadcast(&[ARTISTS_FILE, RELEASES_FILE], Ok(()), vec![DataType::Artists, DataType::Releases])
        .await
        .unwrap();
    assert!(success);
}

#[tokio::test]
async fn unbound_selected_type_still_fails_the_run() {
    // Releases is selected but its exchange has no bound queue: the broker's mandatory return
    // surfaces as a send error, the run reports failure, and the one-shot exits 1.
    let success = run_completion_broadcast(&[RELEASES_FILE], Err("releases exchange returned as unroutable"), vec![DataType::Releases])
        .await
        .unwrap();
    assert!(!success);
    assert!(crate::runtime::initial_run_outcome(success, false, "Discogs local manifest").is_err());
}

#[tokio::test]
async fn full_run_still_broadcasts_to_all_four_types() {
    let all = [ARTISTS_FILE, LABELS_FILE, MASTERS_FILE, RELEASES_FILE];
    let success = run_completion_broadcast(&all, Ok(()), DataType::discogs()).await.unwrap();
    assert!(success);
}

// ── Published CHECKSUM is a hard gate on the real downloader ─────────────────
//
// Replays the 2026-12-14 ship-readiness finding: Discogs serves a bad artists body (an HTML
// error page with HTTP 200) and a truncated labels gzip, while the published CHECKSUM is
// missing, unreadable, or has no line for those files. The run used to verify nothing, parse
// zero artists and half the labels, and end with `extraction_complete`, which tells consumers
// to purge every artist. It must instead fail before any data file is fetched or parsed.

/// How the CHECKSUM file is served in a scenario.
enum PublishedChecksum {
    /// HTTP 404.
    NotFound,
    /// HTTP 200 with a body that has no `sha256sum`-style line at all.
    Unparseable,
    /// HTTP 200 with lines for masters and releases only.
    MissingEntries,
    /// The version lists no CHECKSUM file; a fifth unrelated file completes the set.
    NotListed,
}

fn gzip_bytes(content: &[u8]) -> Vec<u8> {
    use std::io::Write;
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(content).unwrap();
    encoder.finish().unwrap()
}

fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::Digest;
    hex::encode(sha2::Sha256::digest(bytes))
}

/// Run the real `process_discogs_data` with the real `Downloader` against a mocked Discogs
/// listing, and check the run fails before downloading, parsing, or publishing anything.
async fn assert_run_refuses_unverifiable_dump(checksum: PublishedChecksum, expected_error: &str) {
    let mut server = mockito::Server::new_async().await;
    let fifth_file = match checksum {
        PublishedChecksum::NotListed => "discogs_20260101_README.txt",
        _ => "discogs_20260101_CHECKSUM.txt",
    };
    let _index = server.mock("GET", "/").with_status(200).with_body(r#"<a href="?prefix=data%2F2026%2F">2026/</a>"#).create_async().await;
    let year_html: String = [ARTISTS_FILE, LABELS_FILE, MASTERS_FILE, RELEASES_FILE, fifth_file]
        .iter()
        .map(|file| format!(r#"<a href="?download=data%2F2026%2F{file}">{file}</a>"#))
        .collect();
    let _year = server.mock("GET", "/?prefix=data%2F2026%2F").with_status(200).with_body(year_html).create_async().await;

    let artists_body = b"<html><head><title>502 Bad Gateway</title></head><body>upstream error, please retry</body></html>\n".to_vec();
    let labels_xml: String = (1..=2000).map(|id| format!(r#"<label id="{id}"><name>Label {id}</name></label>"#)).collect();
    let labels_full = gzip_bytes(format!("<labels>{labels_xml}</labels>").as_bytes());
    let labels_body = labels_full[..labels_full.len() / 2].to_vec();
    let masters_body = gzip_bytes(br#"<masters><master id="1"><title>M</title></master></masters>"#);
    let releases_body = gzip_bytes(br#"<releases><release id="1"><title>R</title></release></releases>"#);

    let mut data_mocks = Vec::new();
    for (file, body) in [
        (ARTISTS_FILE, &artists_body),
        (LABELS_FILE, &labels_body),
        (MASTERS_FILE, &masters_body),
        (RELEASES_FILE, &releases_body),
    ] {
        let mock = server
            .mock("GET", format!("/?download=data%2F2026%2F{file}").as_str())
            .with_status(200)
            .with_body(body.clone())
            .expect(0)
            .create_async()
            .await;
        data_mocks.push(mock);
    }

    let checksum_path = "/?download=data%2F2026%2Fdiscogs_20260101_CHECKSUM.txt";
    let _checksum = match checksum {
        PublishedChecksum::NotFound => Some(server.mock("GET", checksum_path).with_status(404).with_body("Not Found").create_async().await),
        PublishedChecksum::Unparseable => Some(
            server
                .mock("GET", checksum_path)
                .with_status(200)
                .with_body("<html><body>Service unavailable</body></html>")
                .create_async()
                .await,
        ),
        PublishedChecksum::MissingEntries => {
            let body = format!("{}  {MASTERS_FILE}\n{}  {RELEASES_FILE}\n", sha256_hex(&masters_body), sha256_hex(&releases_body));
            Some(server.mock("GET", checksum_path).with_status(200).with_body(body).create_async().await)
        }
        PublishedChecksum::NotListed => None,
    };

    let discogs_root = tempfile::TempDir::new().unwrap();
    let mut source = Downloader::new_with_base_url(discogs_root.path().to_path_buf(), format!("{}/", server.url())).await.unwrap();

    // Nothing may reach consumers: no batch, no file_complete, and above all no
    // extraction_complete (the signal that starts their stale-row purge).
    let mut publisher = crate::message_queue::MockMessagePublisher::new();
    publisher.expect_publish_batch().never();
    publisher.expect_send_file_complete().never();
    publisher.expect_send_extraction_complete().never();
    publisher.expect_setup_exchange().returning(|_| Ok(()));
    publisher.expect_close().returning(|| Ok(()));
    let publisher: Arc<dyn crate::message_queue::MessagePublisher> = Arc::new(publisher);
    let mut factory = crate::runtime::MockMessageQueueFactory::new();
    factory.expect_create().returning(move |_, _| Ok(publisher.clone()));

    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let config = Arc::new(ExtractorConfig { discogs_root: discogs_root.path().to_path_buf(), ..Default::default() });
    let result = process_discogs_data(
        config,
        state.clone(),
        Arc::new(tokio::sync::Notify::new()),
        Arc::new(AtomicBool::new(false)),
        false,
        &mut source,
        Arc::new(factory),
        None,
    )
    .await;

    let error = result.expect_err("an unverifiable dump must fail the run, not complete it");
    let chain = format!("{error:#}");
    assert!(chain.contains(expected_error), "error should say why the dump is unverifiable: {chain}");
    assert_ne!(state.read().await.extraction_status, ExtractionStatus::Completed);
    for mock in &data_mocks {
        mock.assert_async().await;
    }
    for file in [ARTISTS_FILE, LABELS_FILE, MASTERS_FILE, RELEASES_FILE] {
        assert!(!discogs_root.path().join(file).exists(), "{file} must not be downloaded without a published checksum");
    }
    if let Some(marker) = StateMarker::load(&StateMarker::file_path(discogs_root.path(), "20260101")).await.unwrap() {
        assert_ne!(marker.summary.overall_status, PhaseStatus::Completed);
        assert!(marker.processing_phase.progress_by_file.is_empty(), "no file may be marked processed");
    }
}

#[tokio::test]
async fn run_fails_before_parsing_when_published_checksum_is_not_found() {
    assert_run_refuses_unverifiable_dump(PublishedChecksum::NotFound, "Failed to fetch or parse the published CHECKSUM file").await;
}

#[tokio::test]
async fn run_fails_before_parsing_when_published_checksum_is_unparseable() {
    assert_run_refuses_unverifiable_dump(PublishedChecksum::Unparseable, "Failed to fetch or parse the published CHECKSUM file").await;
}

#[tokio::test]
async fn run_fails_before_parsing_when_published_checksum_lacks_a_data_file() {
    assert_run_refuses_unverifiable_dump(
        PublishedChecksum::MissingEntries,
        "has no entry for discogs_20260101_artists.xml.gz, discogs_20260101_labels.xml.gz",
    )
    .await;
}

#[tokio::test]
async fn run_fails_before_parsing_when_no_published_checksum_is_listed() {
    assert_run_refuses_unverifiable_dump(PublishedChecksum::NotListed, "No published CHECKSUM file is listed").await;
}

// ── periodic_check_loop: a failed check is retried with backoff ──────

/// One recorded call of the check closure: when it ran, its force flag, and the status the
/// loop left before it.
#[derive(Debug, Clone)]
struct CheckCall {
    at: tokio::time::Instant,
    force: bool,
    triggered: bool,
    status_before: ExtractionStatus,
}

/// Run `periodic_check_loop` on paused time with a scripted sequence of check outcomes. The
/// call after the last outcome requests shutdown, so the loop ends on its own.
async fn drive_periodic_loop(periodic: Duration, outcomes: Vec<Result<bool>>, initial_trigger: Option<bool>) -> (Vec<CheckCall>, ExtractionStatus) {
    let state = Arc::new(RwLock::new(ExtractorState { extraction_status: ExtractionStatus::Completed, ..Default::default() }));
    let shutdown = Arc::new(tokio::sync::Notify::new());
    let shutdown_flag = Arc::new(AtomicBool::new(false));
    let trigger = Arc::new(tokio::sync::Mutex::new(initial_trigger));
    let calls = Arc::new(std::sync::Mutex::new(Vec::<CheckCall>::new()));
    let outcomes = Arc::new(std::sync::Mutex::new(std::collections::VecDeque::from(outcomes)));

    let check = {
        let (state, shutdown_flag, calls, outcomes) = (state.clone(), shutdown_flag.clone(), calls.clone(), outcomes.clone());
        move |request: RunRequest| {
            let (state, shutdown_flag, calls, outcomes) = (state.clone(), shutdown_flag.clone(), calls.clone(), outcomes.clone());
            async move {
                let status_before = state.read().await.extraction_status;
                calls.lock().unwrap().push(CheckCall {
                    at: tokio::time::Instant::now(),
                    force: request.force_reprocess,
                    triggered: request.operator_triggered,
                    status_before,
                });
                let next = outcomes.lock().unwrap().pop_front();
                match next {
                    Some(Ok(true)) => {
                        // What process_discogs_data does on success.
                        state.write().await.extraction_status = ExtractionStatus::Completed;
                        Ok(true)
                    }
                    Some(other) => {
                        // A failure path that left the status at Running (an early `?`).
                        state.write().await.extraction_status = ExtractionStatus::Running;
                        other
                    }
                    None => {
                        shutdown_flag.store(true, Ordering::SeqCst);
                        Ok(true)
                    }
                }
            }
        }
    };

    tokio::time::timeout(
        Duration::from_secs(30 * 24 * 60 * 60),
        periodic_check_loop(periodic, state.clone(), shutdown, shutdown_flag, trigger, check),
    )
    .await
    .expect("the loop must end once shutdown is requested");
    let calls = calls.lock().unwrap().clone();
    let final_status = state.read().await.extraction_status;
    (calls, final_status)
}

fn gaps(calls: &[CheckCall]) -> Vec<Duration> {
    calls.windows(2).map(|w| w[1].at - w[0].at).collect()
}

/// The finding: a failed periodic check was logged and then the loop slept the whole periodic
/// interval (15 days by default) before trying again. Now a failure (an `Err` or `Ok(false)`)
/// is retried after 5 minutes, then 10, and a success returns to the periodic interval. While
/// a retry is pending the status stays Failed, so /health reports it.
#[tokio::test(start_paused = true)]
async fn test_periodic_loop_retries_failed_check_with_backoff() {
    // A short interval keeps the test fast: wait_for_trigger polls every 500ms of virtual time.
    // The 15-day default is covered by the CheckSchedule tests in runtime.
    let interval = Duration::from_secs(2 * 60 * 60);
    let (calls, final_status) = drive_periodic_loop(interval, vec![Err(anyhow::anyhow!("broker connection reset")), Ok(false), Ok(true)], None).await;

    assert_eq!(calls.len(), 4, "failed, retried and failed, retried and succeeded, then the next periodic check: {calls:?}");
    let gaps = gaps(&calls);
    let minute = Duration::from_secs(60);
    // Paused time can add the 500ms trigger-poll granularity to a wait.
    let close = |got: Duration, want: Duration| got >= want && got < want + minute;
    assert!(close(gaps[0], 5 * minute), "first retry must come after ~5 minutes, not the periodic interval: {gaps:?}");
    assert!(close(gaps[1], 10 * minute), "second retry backs off to ~10 minutes: {gaps:?}");
    assert!(close(gaps[2], interval), "after a success the loop waits the full interval again: {gaps:?}");

    assert_eq!(calls[0].status_before, ExtractionStatus::Waiting, "a successful run parks at Waiting");
    assert_eq!(calls[1].status_before, ExtractionStatus::Failed, "an Err leaves Failed (not Running) through the retry wait");
    assert_eq!(calls[2].status_before, ExtractionStatus::Failed, "Ok(false) leaves Failed through the retry wait");
    assert_eq!(calls[3].status_before, ExtractionStatus::Waiting);
    assert!(calls.iter().all(|c| !c.force), "periodic checks and their retries do not force a reprocess");
    assert_eq!(final_status, ExtractionStatus::Waiting, "the recovered service is back on its periodic schedule");
}

/// A failed triggered check is retried too, and the retry repeats its force_reprocess flag,
/// so a forced reprocess is not downgraded to a resume of the old marker.
#[tokio::test(start_paused = true)]
async fn test_periodic_loop_retries_failed_trigger_with_same_force_flag() {
    let interval = Duration::from_secs(2 * 60 * 60);
    let (calls, _) = drive_periodic_loop(interval, vec![Ok(false), Ok(true)], Some(true)).await;

    assert_eq!(calls.len(), 3, "{calls:?}");
    let gaps = gaps(&calls);
    assert!(gaps[0] >= Duration::from_secs(300) && gaps[0] < Duration::from_secs(360), "a failed trigger is retried after ~5 minutes: {gaps:?}");
    assert!(calls[0].force && calls[1].force, "the retry repeats the trigger's force_reprocess: {calls:?}");
    assert!(!calls[2].force, "after the forced run succeeds, periodic checks do not force: {calls:?}");
    // Only the trigger itself is the operator's request: its retry keeps the file checks the
    // failed run recorded, so a refused file is not read again on every retry.
    assert!(calls[0].triggered && !calls[1].triggered && !calls[2].triggered, "{calls:?}");
}

// ── End-of-run summary ───────────────────────────────────────────────────────

#[derive(Clone, Default)]
struct SummaryLog(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for SummaryLog {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for SummaryLog {
    type Writer = SummaryLog;
    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

fn summary_logs(success: bool, shutdown: bool, failed: &[&str], finished: &[&str], records: u64) -> String {
    let log = SummaryLog::default();
    let subscriber = tracing_subscriber::fmt().with_max_level(tracing::Level::INFO).with_ansi(false).with_writer(log.clone()).finish();
    let _guard = crate::test_logging::set_default(subscriber);
    let failed: Vec<String> = failed.iter().map(|f| f.to_string()).collect();
    let finished: HashSet<String> = finished.iter().map(|f| f.to_string()).collect();
    log_run_summary(success, shutdown, &failed, &finished, records);
    String::from_utf8(log.0.lock().unwrap().clone()).unwrap()
}

#[test]
fn successful_run_logs_success_lines_with_real_file_names() {
    let out = summary_logs(true, false, &[], &["b_labels.xml.gz", "a_artists.xml.gz"], 42);
    assert!(out.contains("All processing complete! Finished files: a_artists.xml.gz, b_labels.xml.gz"), "{out}");
    assert!(out.contains("42 records extracted in this run"), "{out}");
    assert!(!out.contains("Run failed"), "{out}");
}

#[test]
fn failed_run_never_logs_success_lines_and_logs_one_error_summary() {
    let out = summary_logs(false, false, &["c_releases.xml.gz"], &[], 1);
    assert!(!out.contains("All processing complete"), "{out}");
    assert!(!out.contains("Final statistics"), "{out}");
    assert!(out.contains("ERROR"), "{out}");
    assert!(out.contains("failed files: c_releases.xml.gz; finished files: none; records extracted so far: 1"), "{out}");
}

#[test]
fn interrupted_run_is_not_reported_as_complete_or_failed() {
    let out = summary_logs(false, true, &[], &["a_artists.xml.gz"], 7);
    assert!(!out.contains("All processing complete"), "{out}");
    assert!(!out.contains("ERROR"), "{out}");
    assert!(out.contains("interrupted"), "{out}");
}

/// `record_counts` holds the records sent and `rule_skipped_record_counts` the ones the skip
/// rules dropped, so a consumer can match what it received to what was announced.
#[test]
fn completion_counts_report_sent_and_rule_skipped_records_apart() {
    let file = "discogs_20260101_artists.xml.gz";
    let mut marker = StateMarker::new("20260101".to_string());
    marker.start_processing(1);
    marker.start_file_processing(file);
    marker.record_rule_skipped(file, 2);
    marker.complete_file_processing(file, 3);

    let counts = completion_counts(&marker, &[DataType::Artists]).unwrap();
    assert_eq!(counts.records.get("artists"), Some(&3));
    assert_eq!(counts.rule_skipped.get("artists"), Some(&2));
    assert_eq!(counts.skipped_lines.get("artists"), Some(&0), "rule-skipped records are not malformed ones");
}

// ── A stop during a file: every stage ends before the file call returns ──────────────────

/// A publisher that is slow, counts what reaches it, and raises the shutdown flag on its first
/// batch, so the stop arrives while the file is being published.
struct StoppingPublisher {
    flag: Option<Arc<AtomicBool>>,
    published: std::sync::atomic::AtomicU64,
    file_completes: std::sync::atomic::AtomicU64,
    extraction_completes: std::sync::atomic::AtomicU64,
}

impl StoppingPublisher {
    fn new(flag: Option<Arc<AtomicBool>>) -> Arc<Self> {
        Arc::new(Self { flag, published: Default::default(), file_completes: Default::default(), extraction_completes: Default::default() })
    }
}

#[async_trait::async_trait]
impl MessagePublisher for StoppingPublisher {
    async fn setup_exchange(&self, _data_type: DataType) -> Result<()> {
        Ok(())
    }
    async fn publish(&self, _message: crate::types::Message, _data_type: DataType) -> Result<()> {
        Ok(())
    }
    async fn publish_batch(&self, messages: Vec<DataMessage>, _data_type: DataType) -> Result<()> {
        if let Some(flag) = &self.flag {
            flag.store(true, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        self.published.fetch_add(messages.len() as u64, Ordering::SeqCst);
        Ok(())
    }
    async fn send_file_complete(&self, _data_type: DataType, _file_name: &str, _total: u64, _skipped: FileSkips) -> Result<()> {
        self.file_completes.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    async fn send_extraction_complete(
        &self,
        _version: &str,
        _started_at: chrono::DateTime<chrono::Utc>,
        _record_counts: HashMap<String, u64>,
        _skipped: crate::message_queue::ExtractionSkips,
        _data_types: &[DataType],
    ) -> Result<()> {
        self.extraction_completes.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    async fn close(&self) -> Result<()> {
        Ok(())
    }
}

/// Stop a file part way, with or without rules, and check what the call leaves behind.
async fn stop_a_file_part_way(rules: Option<Arc<CompiledRulesConfig>>) {
    const FILE: &str = "discogs_20260101_artists.xml.gz";
    const TOTAL: u64 = 3000;

    let root = tempfile::TempDir::new().unwrap();
    let mut xml = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<artists>\n");
    for id in 1..=TOTAL {
        xml.push_str(&format!("<artist><id>{id}</id><name>Artist {id}</name></artist>\n"));
    }
    xml.push_str("</artists>");
    std::fs::write(root.path().join(FILE), gzip_bytes(xml.as_bytes())).unwrap();

    let config = Arc::new(ExtractorConfig { discogs_root: root.path().to_path_buf(), batch_size: 10, queue_size: 4, ..Default::default() });
    let marker_path = StateMarker::file_path(root.path(), "20260101");
    let marker = Arc::new(tokio::sync::Mutex::new(StateMarker::new("20260101".to_string())));
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let wait = Duration::from_secs(30);

    // First run: the stop arrives with the first published batch.
    let flag = Arc::new(AtomicBool::new(false));
    let stopping = StoppingPublisher::new(Some(flag.clone()));
    let expectations = FileExpectations { declared_records: None, shutdown_flag: Some(flag.clone()) };
    let first = tokio::time::timeout(
        wait,
        process_file(FILE, config.clone(), state.clone(), marker.clone(), marker_path.clone(), stopping.clone(), rules.clone(), expectations),
    )
    .await
    .expect("a stop must end the file call, not hang it");
    assert!(first.is_err(), "a file stopped part way is not a finished file");

    // The call returned only after every stage ended, so what was handed on is published and
    // the marker on disk is saved with the file still pending.
    let published = stopping.published.load(Ordering::SeqCst);
    assert!(published > 0 && published < TOTAL, "stopped part way: {published}");
    assert_eq!(stopping.file_completes.load(Ordering::SeqCst), 0);
    assert_eq!(stopping.extraction_completes.load(Ordering::SeqCst), 0);
    let saved = StateMarker::load(&marker_path).await.unwrap().expect("the marker was saved");
    let progress = saved.processing_phase.progress_by_file.get(FILE).expect("progress recorded");
    assert_eq!(progress.status, PhaseStatus::InProgress);
    assert_eq!(progress.records_extracted, published, "the saved progress matches what was published");
    assert_eq!(saved.pending_files(&[FILE.to_string()]), vec![FILE.to_string()], "the next start picks the file up again");

    // Second run, no stop: the whole file is published from its start.
    let marker = Arc::new(tokio::sync::Mutex::new(saved));
    let publisher = StoppingPublisher::new(None);
    tokio::time::timeout(wait, process_file(FILE, config, state, marker, marker_path, publisher.clone(), rules, FileExpectations::default()))
        .await
        .expect("the resumed file finishes")
        .unwrap();
    assert_eq!(publisher.published.load(Ordering::SeqCst), TOTAL);
    assert_eq!(publisher.file_completes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_stop_during_a_file_ends_every_stage_before_the_call_returns() {
    stop_a_file_part_way(None).await;
}

#[tokio::test]
async fn a_stop_during_a_file_with_rules_ends_every_stage_before_the_call_returns() {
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
    stop_a_file_part_way(Some(rules)).await;
}
