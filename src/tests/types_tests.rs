use super::*;
use crate::generated::catalog_contract::ENTITY_TYPES;

#[test]
fn data_type_vocabulary_matches_versioned_contract() {
    let discogs: Vec<&str> = DataType::discogs().iter().map(DataType::as_str).collect();
    assert_eq!(discogs, ENTITY_TYPES);
}
use serde_json::{Map, json};

#[test]
fn test_data_type_conversion() {
    assert_eq!(DataType::from_str("artists"), Ok(DataType::Artists));
    assert_eq!(DataType::from_str("LABELS"), Ok(DataType::Labels));
    assert!(DataType::from_str("unknown").is_err());
    assert_eq!(DataType::Artists.as_str(), "artists");
}

#[test]
fn test_data_type_all_types() {
    assert_eq!(DataType::from_str("artists"), Ok(DataType::Artists));
    assert_eq!(DataType::from_str("labels"), Ok(DataType::Labels));
    assert_eq!(DataType::from_str("masters"), Ok(DataType::Masters));
    assert_eq!(DataType::from_str("releases"), Ok(DataType::Releases));
}

#[test]
fn test_data_type_case_insensitive() {
    assert_eq!(DataType::from_str("ARTISTS"), Ok(DataType::Artists));
    assert_eq!(DataType::from_str("Artists"), Ok(DataType::Artists));
    assert_eq!(DataType::from_str("aRtIsTs"), Ok(DataType::Artists));
}

#[test]
fn test_data_type_invalid() {
    assert!(DataType::from_str("invalid").is_err());
    assert!(DataType::from_str("").is_err());
    assert!(DataType::from_str("artist").is_err()); // singular
}

#[test]
fn test_data_type_as_str() {
    assert_eq!(DataType::Artists.as_str(), "artists");
    assert_eq!(DataType::Labels.as_str(), "labels");
    assert_eq!(DataType::Masters.as_str(), "masters");
    assert_eq!(DataType::Releases.as_str(), "releases");
}

#[test]
fn test_data_type_display() {
    assert_eq!(format!("{}", DataType::Artists), "artists");
    assert_eq!(format!("{}", DataType::Labels), "labels");
    assert_eq!(format!("{}", DataType::Masters), "masters");
    assert_eq!(format!("{}", DataType::Releases), "releases");
}

#[test]
fn test_data_type_all() {
    let all = DataType::all();
    assert_eq!(all.len(), 4);
    assert!(all.contains(&DataType::Artists));
    assert!(all.contains(&DataType::Labels));
    assert!(all.contains(&DataType::Masters));
    assert!(all.contains(&DataType::Releases));
}

#[test]
fn test_extraction_progress() {
    let mut progress = ExtractionProgress::default();
    progress.increment(DataType::Artists);
    progress.increment(DataType::Artists);
    progress.increment(DataType::Labels);

    assert_eq!(progress.get(DataType::Artists), 2);
    assert_eq!(progress.get(DataType::Labels), 1);
    assert_eq!(progress.total(), 3);
}

#[test]
fn test_extraction_progress_all_types() {
    let mut progress = ExtractionProgress::default();
    progress.increment(DataType::Artists);
    progress.increment(DataType::Labels);
    progress.increment(DataType::Masters);
    progress.increment(DataType::Releases);

    assert_eq!(progress.get(DataType::Artists), 1);
    assert_eq!(progress.get(DataType::Labels), 1);
    assert_eq!(progress.get(DataType::Masters), 1);
    assert_eq!(progress.get(DataType::Releases), 1);
    assert_eq!(progress.total(), 4);
}

#[test]
fn test_extraction_progress_default() {
    let progress = ExtractionProgress::default();
    assert_eq!(progress.artists, 0);
    assert_eq!(progress.labels, 0);
    assert_eq!(progress.masters, 0);
    assert_eq!(progress.releases, 0);
    assert_eq!(progress.total(), 0);
}

#[test]
fn test_message_serialization() {
    let data_msg = DataMessage {
        id: "123".to_string(),
        sha256: "abc".to_string(),
        data: serde_json::json!({"test": "value"}),
        dump_version: String::new(),
        raw_xml: None,
    };

    let serialized = serde_json::to_string(&data_msg).unwrap();
    let deserialized: DataMessage = serde_json::from_str(&serialized).unwrap();

    assert_eq!(deserialized.id, "123");
    assert_eq!(deserialized.sha256, "abc");
}

/// A normalized record holds its id as `data["id"]` too; the envelope writes it once.
#[test]
fn a_data_event_writes_the_record_id_once() {
    let data = json!({"id": "123", "name": "Aphex Twin", "aliases": [{"id": "7", "name": "AFX"}]});
    let message = Message::Data(DataMessage { id: "123".to_string(), sha256: "abc".to_string(), data, dump_version: String::new(), raw_xml: None });

    let wire = serde_json::to_string(&message).unwrap();
    assert_eq!(wire, r#"{"type":"data","id":"123","sha256":"abc","aliases":[{"id":"7","name":"AFX"}],"name":"Aphex Twin"}"#);

    // Read back, the id lands in the envelope only, and writing it again gives the same bytes.
    let Message::Data(read) = serde_json::from_str::<Message>(&wire).unwrap() else { panic!("expected a data event") };
    assert_eq!(read.id, "123");
    assert_eq!(read.data, json!({"aliases": [{"id": "7", "name": "AFX"}], "name": "Aphex Twin"}));
    assert_eq!(serde_json::to_string(&Message::Data(read)).unwrap(), wire);
}

/// `dump_version` is written once, beside `id` and `sha256`, and read back into the envelope.
/// The hand-written serializer once dropped it silently: the field's serde attributes still read
/// as though a derive wrote it.
#[test]
fn a_data_event_writes_its_dump_version_once() {
    let data = json!({"id": "123", "name": "Aphex Twin", "dump_version": "19990101"});
    let message =
        Message::Data(DataMessage { id: "123".to_string(), sha256: "abc".to_string(), data, dump_version: "20260101".to_string(), raw_xml: None });

    let wire = serde_json::to_string(&message).unwrap();
    assert_eq!(wire, r#"{"type":"data","id":"123","sha256":"abc","dump_version":"20260101","name":"Aphex Twin"}"#);

    let Message::Data(read) = serde_json::from_str::<Message>(&wire).unwrap() else { panic!("expected a data event") };
    assert_eq!(read.dump_version, "20260101", "the reader takes dump_version into the envelope");
    assert_eq!(read.data, json!({"name": "Aphex Twin"}), "and leaves it out of the record");
    assert_eq!(serde_json::to_string(&Message::Data(read)).unwrap(), wire);
}

/// An empty dump version is left off the wire, and an event published before the field existed
/// reads back with it empty: the field is optional within v1.
#[test]
fn a_data_event_without_a_dump_version_omits_it() {
    let message = Message::Data(DataMessage {
        id: "1".to_string(),
        sha256: "abc".to_string(),
        data: json!({"name": "x"}),
        dump_version: String::new(),
        raw_xml: Some(b"<artist/>".to_vec()),
    });
    let wire = serde_json::to_string(&message).unwrap();
    assert_eq!(wire, r#"{"type":"data","id":"1","sha256":"abc","name":"x"}"#, "no dump_version and no raw_xml");

    let Message::Data(read) = serde_json::from_str::<Message>(&wire).unwrap() else { panic!("expected a data event") };
    assert_eq!(read.dump_version, "");
    assert_eq!(read.raw_xml, None);
}

/// The serde derive `DataMessage` had before its hand-written serializer, attribute for
/// attribute. For a record without its own `id` (where the derive wrote `id` twice) the two must
/// put the same keys and values on the wire, so the hand-written one dropped nothing.
#[derive(serde::Serialize)]
struct DerivedDataMessage {
    id: String,
    sha256: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    dump_version: String,
    #[serde(flatten)]
    data: serde_json::Value,
    #[serde(skip)]
    raw_xml: Option<Vec<u8>>,
}

#[test]
fn the_data_event_serializer_writes_what_the_derive_wrote() {
    for dump_version in ["", "20260101"] {
        for raw_xml in [None, Some(b"<label/>".to_vec())] {
            let data = json!({"name": "Planet E", "sublabels": [{"id": 31405, "name": "I Ner Zon Sounds"}]});
            let derived = DerivedDataMessage {
                id: "1".to_string(),
                sha256: "abc".to_string(),
                dump_version: dump_version.to_string(),
                data: data.clone(),
                raw_xml: raw_xml.clone(),
            };
            let handwritten = DataMessage { id: "1".to_string(), sha256: "abc".to_string(), dump_version: dump_version.to_string(), data, raw_xml };
            assert_eq!(
                serde_json::to_value(&handwritten).unwrap(),
                serde_json::to_value(&derived).unwrap(),
                "dump_version {dump_version:?}, raw_xml {:?}",
                derived.raw_xml
            );
        }
    }
}

#[test]
fn a_data_event_rejects_a_record_that_is_not_an_object() {
    let message =
        DataMessage { id: "1".to_string(), sha256: String::new(), data: json!(["not", "a", "record"]), dump_version: String::new(), raw_xml: None };
    assert!(serde_json::to_string(&message).is_err());
}

#[test]
fn test_file_complete_message() {
    let msg = FileCompleteMessage {
        data_type: "artists".to_string(),
        timestamp: Utc::now(),
        total_processed: 1000,
        rule_skipped_records: 0,
        file: "test.xml".to_string(),
        skipped_lines: 0,
    };

    assert_eq!(msg.data_type, "artists");
    assert_eq!(msg.total_processed, 1000);
    assert_eq!(msg.file, "test.xml");
}

#[test]
fn test_message_enum_data() {
    let data_msg =
        DataMessage { id: "1".to_string(), sha256: "hash".to_string(), data: serde_json::json!({}), dump_version: String::new(), raw_xml: None };

    let message = Message::Data(data_msg);
    match message {
        Message::Data(msg) => assert_eq!(msg.id, "1"),
        _ => panic!("Expected Data variant"),
    }
}

#[test]
fn test_message_enum_file_complete() {
    let file_msg = FileCompleteMessage {
        data_type: "labels".to_string(),
        timestamp: Utc::now(),
        total_processed: 500,
        rule_skipped_records: 0,
        file: "test.xml".to_string(),
        skipped_lines: 0,
    };

    let message = Message::FileComplete(file_msg);
    match message {
        Message::FileComplete(msg) => assert_eq!(msg.total_processed, 500),
        _ => panic!("Expected FileComplete variant"),
    }
}

#[test]
fn test_message_enum_extraction_complete() {
    let mut record_counts = std::collections::HashMap::new();
    record_counts.insert("artists".to_string(), 9957079);
    record_counts.insert("labels".to_string(), 2349729);

    let msg = ExtractionCompleteMessage {
        version: "20260101".to_string(),
        timestamp: Utc::now(),
        started_at: Utc::now(),
        record_counts,
        skipped_line_counts: std::collections::HashMap::new(),
        rule_skipped_record_counts: Default::default(),
    };

    let message = Message::ExtractionComplete(msg);
    match message {
        Message::ExtractionComplete(m) => {
            assert_eq!(m.version, "20260101");
            assert_eq!(m.record_counts["artists"], 9957079);
            assert_eq!(m.record_counts["labels"], 2349729);
        }
        _ => panic!("Expected ExtractionComplete variant"),
    }
}

#[test]
fn test_extraction_complete_serialization_format() {
    let mut record_counts = std::collections::HashMap::new();
    record_counts.insert("artists".to_string(), 100);

    let msg = ExtractionCompleteMessage {
        version: "20260101".to_string(),
        timestamp: Utc::now(),
        started_at: Utc::now(),
        record_counts,
        skipped_line_counts: std::collections::HashMap::new(),
        rule_skipped_record_counts: Default::default(),
    };

    let message = Message::ExtractionComplete(msg);
    let json_str = serde_json::to_string(&message).unwrap();

    assert!(json_str.contains(r#""type":"extraction_complete""#), "Expected type tag, got: {}", json_str);
    assert!(json_str.contains(r#""version":"20260101""#), "Expected version field, got: {}", json_str);
    assert!(json_str.contains(r#""started_at""#), "Expected started_at field, got: {}", json_str);
    assert!(json_str.contains(r#""record_counts""#), "Expected record_counts field, got: {}", json_str);
}

#[test]
fn test_discogs_types() {
    let discogs = DataType::discogs();
    assert_eq!(discogs.len(), 4);
    assert!(discogs.contains(&DataType::Artists));
    assert!(discogs.contains(&DataType::Labels));
    assert!(discogs.contains(&DataType::Masters));
    assert!(discogs.contains(&DataType::Releases));
}

#[test]
fn test_calculate_content_hash_deterministic() {
    let record = json!({"id": "123", "name": "Test"});
    let hash1 = calculate_content_hash(&record);
    let hash2 = calculate_content_hash(&record);

    assert_eq!(hash1, hash2);
    assert_eq!(hash1.len(), 64); // SHA256 hex string length
}

#[test]
fn test_calculate_content_hash_different_records() {
    let record1 = json!({"id": "123"});
    let record2 = json!({"id": "456"});

    let hash1 = calculate_content_hash(&record1);
    let hash2 = calculate_content_hash(&record2);

    assert_ne!(hash1, hash2);
}

#[test]
fn test_calculate_content_hash_empty_value() {
    let null_hash = calculate_content_hash(&serde_json::Value::Null);
    assert_eq!(null_hash.len(), 64);

    let empty_obj_hash = calculate_content_hash(&serde_json::Value::Object(Map::new()));
    assert_eq!(empty_obj_hash.len(), 64);

    // Null and empty object should produce different hashes
    assert_ne!(null_hash, empty_obj_hash);
}

#[test]
fn test_control_events_carry_the_contract_skipped_fields() {
    use crate::generated::catalog_contract::{SKIPPED_LINE_COUNTS_FIELD, SKIPPED_LINES_FIELD};

    let file = Message::FileComplete(FileCompleteMessage {
        data_type: "artists".to_string(),
        timestamp: Utc::now(),
        total_processed: 9,
        rule_skipped_records: 0,
        file: "discogs_20260101_artists.xml.gz".to_string(),
        skipped_lines: 1,
    });
    let value = serde_json::to_value(&file).unwrap();
    assert_eq!(value[SKIPPED_LINES_FIELD], 1);

    let completion = Message::ExtractionComplete(ExtractionCompleteMessage {
        version: "20260101".to_string(),
        timestamp: Utc::now(),
        started_at: Utc::now(),
        record_counts: [("artists".to_string(), 9)].into(),
        skipped_line_counts: [("artists".to_string(), 1)].into(),
        rule_skipped_record_counts: Default::default(),
    });
    let value = serde_json::to_value(&completion).unwrap();
    assert_eq!(value[SKIPPED_LINE_COUNTS_FIELD]["artists"], 1);
}

#[test]
fn test_control_events_without_skipped_fields_still_deserialize() {
    // A message published before the fields existed has neither; it must still load.
    let file: Message = serde_json::from_str(
        r#"{"type":"file_complete","data_type":"artists","timestamp":"2000-01-01T00:00:00Z","total_processed":1,"file":"a.xml.gz"}"#,
    )
    .unwrap();
    assert!(matches!(file, Message::FileComplete(FileCompleteMessage { skipped_lines: 0, .. })));

    let completion: Message = serde_json::from_str(
        r#"{"type":"extraction_complete","version":"v","timestamp":"2000-01-01T00:00:00Z","started_at":"2000-01-01T00:00:00Z","record_counts":{"artists":1}}"#,
    )
    .unwrap();
    match completion {
        Message::ExtractionComplete(m) => assert!(m.skipped_line_counts.is_empty()),
        other => panic!("expected extraction_complete, got {other:?}"),
    }
}
