// Additional integration tests for parser module
// Tests edge cases, error handling, and complex XML structures

use discogs_ingestion::parser::{MALFORMED_RECORD_SAMPLE, ParseSummary, XmlParser};
use discogs_ingestion::types::DataType;
use flate2::Compression;
use flate2::write::GzEncoder;
use serde_json::json;
use std::io::Write;
use tempfile::NamedTempFile;
use tokio::sync::mpsc;

#[tokio::test]
async fn test_parse_empty_xml() {
    // A dump with a root element but no records is not a usable monthly dump: it must
    // fail, not complete the file with 0 records.
    let xml_content = r#"<?xml version="1.0" encoding="UTF-8"?>
<artists>
</artists>"#;

    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(xml_content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    temp_file.write_all(&compressed).unwrap();
    temp_file.flush().unwrap();

    let (sender, mut receiver) = mpsc::channel(10);
    let parser = XmlParser::new(DataType::Artists, sender);
    let err = parser.parse_file(temp_file.path()).await.expect_err("a dump with no records must fail");
    assert!(format!("{err:#}").contains("no <artist> records"), "unexpected error: {err:#}");

    // Should not receive any messages
    let result = tokio::time::timeout(tokio::time::Duration::from_millis(100), receiver.recv()).await;
    assert!(result.is_err()); // Timeout, no message received
}

#[tokio::test]
async fn test_parse_multiple_records() {
    let xml_content = r#"<?xml version="1.0" encoding="UTF-8"?>
<artists>
    <artist id="1"><name>Artist 1</name></artist>
    <artist id="2"><name>Artist 2</name></artist>
    <artist id="3"><name>Artist 3</name></artist>
</artists>"#;

    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(xml_content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    temp_file.write_all(&compressed).unwrap();
    temp_file.flush().unwrap();

    let (sender, mut receiver) = mpsc::channel(10);
    let parser = XmlParser::new(DataType::Artists, sender);
    let count = parser.parse_file(temp_file.path()).await.unwrap().records;

    assert_eq!(count, 3);

    // Collect all messages
    let mut messages = Vec::new();
    while let Ok(msg) = tokio::time::timeout(tokio::time::Duration::from_millis(100), receiver.recv()).await {
        if let Some(m) = msg {
            messages.push(m);
        }
    }

    assert_eq!(messages.len(), 3);
    assert_eq!(messages[0].id, "1");
    assert_eq!(messages[1].id, "2");
    assert_eq!(messages[2].id, "3");
}

#[tokio::test]
async fn test_parse_with_special_characters() {
    let xml_content = r#"<?xml version="1.0" encoding="UTF-8"?>
<artists>
    <artist id="1">
        <name>Artist &amp; Co.</name>
        <profile>They say "hello" &lt;world&gt;</profile>
    </artist>
</artists>"#;

    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(xml_content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    temp_file.write_all(&compressed).unwrap();
    temp_file.flush().unwrap();

    let (sender, mut receiver) = mpsc::channel(10);
    let parser = XmlParser::new(DataType::Artists, sender);
    let count = parser.parse_file(temp_file.path()).await.unwrap().records;

    assert_eq!(count, 1);

    let message = receiver.recv().await.unwrap();
    assert_eq!(message.data["name"], json!("Artist & Co."));
    // XML entities should be unescaped
    assert!(message.data["profile"].as_str().unwrap().contains("\"hello\""));
}

#[tokio::test]
async fn test_parse_with_cdata() {
    let xml_content = r#"<?xml version="1.0" encoding="UTF-8"?>
<artists>
    <artist id="1">
        <name>Test Artist</name>
        <profile><![CDATA[<b>Bold</b> text & special chars]]></profile>
    </artist>
</artists>"#;

    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(xml_content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    temp_file.write_all(&compressed).unwrap();
    temp_file.flush().unwrap();

    let (sender, mut receiver) = mpsc::channel(10);
    let parser = XmlParser::new(DataType::Artists, sender);
    let count = parser.parse_file(temp_file.path()).await.unwrap().records;

    assert_eq!(count, 1);

    let message = receiver.recv().await.unwrap();
    // CDATA content should be preserved as-is
    assert!(message.data["profile"].as_str().unwrap().contains("<b>Bold</b>"));
}

#[tokio::test]
async fn test_parse_deeply_nested_structure() {
    let xml_content = r#"<?xml version="1.0" encoding="UTF-8"?>
<releases>
    <release id="1">
        <title>Album</title>
        <artists>
            <artist>
                <id>100</id>
                <name>Main Artist</name>
                <anv>Alias</anv>
            </artist>
        </artists>
        <tracklist>
            <track>
                <position>A1</position>
                <title>Track 1</title>
                <artists>
                    <artist>
                        <id>100</id>
                        <name>Main Artist</name>
                    </artist>
                </artists>
            </track>
        </tracklist>
    </release>
</releases>"#;

    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(xml_content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    temp_file.write_all(&compressed).unwrap();
    temp_file.flush().unwrap();

    let (sender, mut receiver) = mpsc::channel(10);
    let parser = XmlParser::new(DataType::Releases, sender);
    let count = parser.parse_file(temp_file.path()).await.unwrap().records;

    assert_eq!(count, 1);

    let message = receiver.recv().await.unwrap();
    assert_eq!(message.id, "1");

    // Verify nested structure
    let artists = &message.data["artists"];
    assert!(artists.is_object());

    let tracklist = &message.data["tracklist"];
    assert!(tracklist.is_object());
}

#[tokio::test]
async fn test_parse_labels_data_type() {
    let xml_content = r#"<?xml version="1.0" encoding="UTF-8"?>
<labels>
    <label>
        <id>1</id>
        <name>Test Label</name>
    </label>
</labels>"#;

    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(xml_content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    temp_file.write_all(&compressed).unwrap();
    temp_file.flush().unwrap();

    let (sender, mut receiver) = mpsc::channel(10);
    let parser = XmlParser::new(DataType::Labels, sender);
    let count = parser.parse_file(temp_file.path()).await.unwrap().records;

    assert_eq!(count, 1);

    let message = receiver.recv().await.unwrap();
    assert_eq!(message.id, "1");
    assert_eq!(message.data["name"], json!("Test Label"));
}

#[tokio::test]
async fn test_parse_masters_data_type() {
    let xml_content = r#"<?xml version="1.0" encoding="UTF-8"?>
<masters>
    <master id="1">
        <title>Master Release</title>
        <year>2024</year>
    </master>
</masters>"#;

    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(xml_content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    temp_file.write_all(&compressed).unwrap();
    temp_file.flush().unwrap();

    let (sender, mut receiver) = mpsc::channel(10);
    let parser = XmlParser::new(DataType::Masters, sender);
    let count = parser.parse_file(temp_file.path()).await.unwrap().records;

    assert_eq!(count, 1);

    let message = receiver.recv().await.unwrap();
    assert_eq!(message.id, "1");
    assert_eq!(message.data["title"], json!("Master Release"));
    assert_eq!(message.data["year"], json!("2024"));
}

#[tokio::test]
async fn test_parse_with_empty_elements() {
    let xml_content = r#"<?xml version="1.0" encoding="UTF-8"?>
<artists>
    <artist id="1">
        <name>Artist</name>
        <profile></profile>
        <notes/>
    </artist>
</artists>"#;

    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(xml_content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    temp_file.write_all(&compressed).unwrap();
    temp_file.flush().unwrap();

    let (sender, mut receiver) = mpsc::channel(10);
    let parser = XmlParser::new(DataType::Artists, sender);
    let count = parser.parse_file(temp_file.path()).await.unwrap().records;

    assert_eq!(count, 1);

    let message = receiver.recv().await.unwrap();
    assert_eq!(message.data["name"], json!("Artist"));
    // Empty elements should still be present in the structure
}

#[tokio::test]
async fn test_parse_with_whitespace() {
    let xml_content = r#"<?xml version="1.0" encoding="UTF-8"?>
<artists>
    <artist id="1">
        <name>  Artist Name  </name>
        <profile>
            Text with
            whitespace
        </profile>
    </artist>
</artists>"#;

    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(xml_content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    temp_file.write_all(&compressed).unwrap();
    temp_file.flush().unwrap();

    let (sender, mut receiver) = mpsc::channel(10);
    let parser = XmlParser::new(DataType::Artists, sender);
    let count = parser.parse_file(temp_file.path()).await.unwrap().records;

    assert_eq!(count, 1);

    let message = receiver.recv().await.unwrap();
    // Whitespace is preserved to match xmltodict behavior
    assert_eq!(message.data["name"], json!("  Artist Name  "));
}

#[tokio::test]
async fn test_parser_emits_empty_hash() {
    // The parser no longer computes hashes — that happens post-filter in
    // message_validator.  Verify the parser outputs empty sha256 placeholders.
    let xml_content = r#"<?xml version="1.0" encoding="UTF-8"?>
<artists>
    <artist id="1"><name>Artist 1</name></artist>
    <artist id="2"><name>Artist 2</name></artist>
</artists>"#;

    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(xml_content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    temp_file.write_all(&compressed).unwrap();
    temp_file.flush().unwrap();

    let (sender, mut receiver) = mpsc::channel(10);
    let parser = XmlParser::new(DataType::Artists, sender);
    let count = parser.parse_file(temp_file.path()).await.unwrap().records;

    assert_eq!(count, 2);

    let msg1 = receiver.recv().await.unwrap();
    let msg2 = receiver.recv().await.unwrap();

    // Parser emits empty sha256; content hash is computed post-filter
    assert!(msg1.sha256.is_empty());
    assert!(msg2.sha256.is_empty());
}

#[tokio::test]
async fn test_parse_with_array_elements() {
    let xml_content = r#"<?xml version="1.0" encoding="UTF-8"?>
<artists>
    <artist id="1">
        <name>Artist</name>
        <members>
            <name>Member 1</name>
            <name>Member 2</name>
            <name>Member 3</name>
        </members>
    </artist>
</artists>"#;

    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(xml_content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    temp_file.write_all(&compressed).unwrap();
    temp_file.flush().unwrap();

    let (sender, mut receiver) = mpsc::channel(10);
    let parser = XmlParser::new(DataType::Artists, sender);
    let count = parser.parse_file(temp_file.path()).await.unwrap().records;

    assert_eq!(count, 1);

    let message = receiver.recv().await.unwrap();

    // Multiple elements with same name should become array
    let members = &message.data["members"]["name"];
    assert!(members.is_array(), "Multiple 'name' elements should be array");
    let members_arr = members.as_array().unwrap();
    assert_eq!(members_arr.len(), 3);
}

#[tokio::test]
async fn test_parse_release_with_id_field() {
    // Releases with @id attribute should NOT have a separate "id" field in data —
    // DataMessage.id carries the record ID, and removing "id" from the data object
    // avoids duplicate "id" keys when DataMessage is serialized with #[serde(flatten)].
    let xml_content = r#"<?xml version="1.0" encoding="UTF-8"?>
<releases>
    <release id="123">
        <title>Test</title>
    </release>
</releases>"#;

    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(xml_content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    temp_file.write_all(&compressed).unwrap();
    temp_file.flush().unwrap();

    let (sender, mut receiver) = mpsc::channel(10);
    let parser = XmlParser::new(DataType::Releases, sender);
    let count = parser.parse_file(temp_file.path()).await.unwrap().records;

    assert_eq!(count, 1);

    let message = receiver.recv().await.unwrap();

    // @id is preserved; "id" is removed to avoid duplicate keys in serialization
    assert_eq!(message.data["@id"], json!("123"));
    assert_eq!(message.id, "123");
    assert!(message.data.get("id").is_none(), "id should be removed when @id is present");
}

#[tokio::test]
async fn test_parse_master_with_id_field() {
    // Masters with @id attribute should NOT have a separate "id" field in data
    let xml_content = r#"<?xml version="1.0" encoding="UTF-8"?>
<masters>
    <master id="456">
        <title>Test Master</title>
    </master>
</masters>"#;

    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(xml_content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    temp_file.write_all(&compressed).unwrap();
    temp_file.flush().unwrap();

    let (sender, mut receiver) = mpsc::channel(10);
    let parser = XmlParser::new(DataType::Masters, sender);
    let count = parser.parse_file(temp_file.path()).await.unwrap().records;

    assert_eq!(count, 1);

    let message = receiver.recv().await.unwrap();

    // @id is preserved; "id" is removed to avoid duplicate keys in serialization
    assert_eq!(message.data["@id"], json!("456"));
    assert_eq!(message.id, "456");
    assert!(message.data.get("id").is_none(), "id should be removed when @id is present");
}

#[tokio::test]
async fn test_parse_channel_closed_gracefully() {
    let xml_content = r#"<?xml version="1.0" encoding="UTF-8"?>
<artists>
    <artist id="1"><name>Artist 1</name></artist>
    <artist id="2"><name>Artist 2</name></artist>
</artists>"#;

    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(xml_content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    temp_file.write_all(&compressed).unwrap();
    temp_file.flush().unwrap();

    let (sender, receiver) = mpsc::channel(1); // Small buffer
    let parser = XmlParser::new(DataType::Artists, sender);

    // Drop receiver immediately to close channel
    drop(receiver);

    // Parser should handle closed channel gracefully
    let result = parser.parse_file(temp_file.path()).await;
    assert!(result.is_ok());
}

#[tokio::test]
async fn test_parse_large_batch() {
    // Generate XML with many records
    let mut xml_content = String::from(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<artists>"#,
    );

    for i in 1..=100 {
        xml_content.push_str(&format!(r#"<artist id="{}"><name>Artist {}</name></artist>"#, i, i));
    }

    xml_content.push_str("</artists>");

    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(xml_content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    temp_file.write_all(&compressed).unwrap();
    temp_file.flush().unwrap();

    let (sender, mut receiver) = mpsc::channel(200);
    let parser = XmlParser::new(DataType::Artists, sender);
    let count = parser.parse_file(temp_file.path()).await.unwrap().records;

    assert_eq!(count, 100);

    // Verify we can receive all messages
    let mut received_count = 0;
    while let Ok(Some(_)) = tokio::time::timeout(tokio::time::Duration::from_millis(100), receiver.recv()).await {
        received_count += 1;
    }

    assert_eq!(received_count, 100);
}

#[tokio::test]
async fn test_parse_element_with_text_only() {
    // Test element that has text content but no child elements (covers line 57)
    let xml_content = r#"<?xml version="1.0" encoding="UTF-8"?>
<artists>
    <artist id="1">
        <name>Simple Name</name>
        <description>Just a simple text description</description>
    </artist>
</artists>"#;

    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(xml_content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    temp_file.write_all(&compressed).unwrap();
    temp_file.flush().unwrap();

    let (sender, mut receiver) = mpsc::channel(10);
    let parser = XmlParser::new(DataType::Artists, sender);
    let count = parser.parse_file(temp_file.path()).await.unwrap().records;

    assert_eq!(count, 1);

    let message = receiver.recv().await.unwrap();
    assert_eq!(message.data["name"], json!("Simple Name"));
    assert_eq!(message.data["description"], json!("Just a simple text description"));
}

#[tokio::test]
async fn test_parse_large_batch_with_logging() {
    // Test with >1000 records to trigger debug logging (covers line 232)
    let mut xml_content = String::from(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<artists>"#,
    );

    // Create 1500 records to ensure we hit the 1000-record logging threshold
    for i in 1..=1500 {
        xml_content.push_str(&format!(r#"<artist id="{}"><name>Artist {}</name></artist>"#, i, i));
    }

    xml_content.push_str("</artists>");

    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(xml_content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    temp_file.write_all(&compressed).unwrap();
    temp_file.flush().unwrap();

    let (sender, mut receiver) = mpsc::channel(2000);
    let parser = XmlParser::new(DataType::Artists, sender);
    let count = parser.parse_file(temp_file.path()).await.unwrap().records;

    assert_eq!(count, 1500);

    // Drain the receiver
    let mut received_count = 0;
    while let Ok(Some(_)) = tokio::time::timeout(tokio::time::Duration::from_millis(100), receiver.recv()).await {
        received_count += 1;
    }

    assert_eq!(received_count, 1500);
}

#[tokio::test]
async fn test_parse_malformed_xml() {
    // Malformed XML is fault-isolated per record: the bad
    // record is dropped and parsing continues instead of aborting the whole dump file.
    // The malformed record is the last one, so its unclosed <name> also makes quick-xml
    // report the root's </artists> as a mismatched end tag: the root must still count as
    // closed, or this complete dump would be rejected as truncated.
    let xml_content = r#"<?xml version="1.0" encoding="UTF-8"?>
<artists>
    <artist id="0"><name>Good</name></artist>
    <artist id="1">
        <name>Unclosed tag
    </artist>
</artists>"#;

    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(xml_content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    temp_file.write_all(&compressed).unwrap();
    temp_file.flush().unwrap();

    let (sender, mut receiver) = mpsc::channel(10);
    let parser = XmlParser::new(DataType::Artists, sender);
    let summary = parser.parse_file(temp_file.path()).await.expect("the parser reads past a malformed record and reports it");

    // The malformed record is skipped, not emitted, and counted: the caller fails the file
    // unless DISCOGS_MAX_MALFORMED_RECORDS allows it.
    assert_eq!((summary.records, summary.malformed_records), (1, 1));
    assert_eq!(summary.first_malformed_positions.len(), 1);
    let good = receiver.recv().await.expect("the good record must be published");
    assert_eq!(good.id, "0");
    let received = tokio::time::timeout(tokio::time::Duration::from_millis(100), receiver.recv()).await;
    assert!(received.is_err(), "malformed record must not be published");
}

#[tokio::test]
async fn test_parse_mixed_content_element() {
    // Exercises the "has children AND text (mixed content)" branch (parser.rs line 62-65)
    // via actual XML parsing, not just the unit test on ElementContext.
    // In Discogs data, mixed content can appear when an element has both text and child elements.
    let xml_content = r#"<?xml version="1.0" encoding="UTF-8"?>
<artists>
    <artist id="1">
        <name>Test Artist</name>
        <notes>See also: <child_ref id="42">Other Artist</child_ref> for collaborations</notes>
    </artist>
</artists>"#;

    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(xml_content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    temp_file.write_all(&compressed).unwrap();
    temp_file.flush().unwrap();

    let (sender, mut receiver) = mpsc::channel(10);
    let parser = XmlParser::new(DataType::Artists, sender);
    let count = parser.parse_file(temp_file.path()).await.unwrap().records;

    assert_eq!(count, 1);

    let message = receiver.recv().await.unwrap();
    assert_eq!(message.id, "1");

    // The <notes> element has mixed content: text + child element
    // The text should be preserved as #text and the child should appear as a child key
    let notes = &message.data["notes"];
    assert!(notes.is_object(), "notes should be an object due to mixed content");
    // The child_ref element should be present
    assert!(notes.get("child_ref").is_some(), "child_ref should exist in notes");
    // Text content should be preserved as #text
    assert!(notes.get("#text").is_some(), "mixed content text should be preserved as #text");
}

#[tokio::test]
async fn test_parse_numeric_char_ref() {
    // Exercises the GeneralRef char_ref branch (parser.rs line 254-256) for numeric character references
    let xml_content = r#"<?xml version="1.0" encoding="UTF-8"?>
<artists>
    <artist id="1">
        <name>Artist &#169; 2026</name>
    </artist>
</artists>"#;

    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(xml_content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    temp_file.write_all(&compressed).unwrap();
    temp_file.flush().unwrap();

    let (sender, mut receiver) = mpsc::channel(10);
    let parser = XmlParser::new(DataType::Artists, sender);
    let count = parser.parse_file(temp_file.path()).await.unwrap().records;

    assert_eq!(count, 1);

    let message = receiver.recv().await.unwrap();
    // &#169; is the copyright symbol ©
    let name = message.data["name"].as_str().unwrap();
    assert!(name.contains("©") || name.contains("169"), "Should resolve numeric char ref, got: {}", name);
}

/// Helper: gzip `xml_content` into a temp file for `parse_file`.
fn gzip_to_temp_file(xml_content: &str) -> NamedTempFile {
    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(xml_content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    temp_file.write_all(&compressed).unwrap();
    temp_file.flush().unwrap();
    temp_file
}

#[tokio::test]
async fn test_parse_bare_ampersand_in_text() {
    // Discogs dumps historically ship unescaped `&` in text. quick-xml 0.39+ treats a
    // dangling `&` as IllFormed unless allow_dangling_amp is set; that must not abort
    // the file.
    let xml_content = r#"<?xml version="1.0" encoding="UTF-8"?>
<artists>
    <artist id="1"><name>Artist One</name></artist>
    <artist id="2"><name>Tom & Jerry</name></artist>
    <artist id="3"><name>Artist Three</name></artist>
</artists>"#;

    let temp_file = gzip_to_temp_file(xml_content);

    let (sender, mut receiver) = mpsc::channel(10);
    let parser = XmlParser::new(DataType::Artists, sender);
    let count = parser.parse_file(temp_file.path()).await.unwrap().records;
    drop(parser); // release the sender so the drain loop below terminates

    assert_eq!(count, 3, "a bare ampersand must not abort the dump");

    let mut ids = Vec::new();
    let mut names = Vec::new();
    while let Some(message) = receiver.recv().await {
        ids.push(message.id.clone());
        names.push(message.data["name"].as_str().unwrap_or_default().to_string());
    }
    assert_eq!(ids, vec!["1", "2", "3"]);
    assert!(names[1].contains("Tom") && names[1].contains("Jerry"), "text around the bare & should be preserved, got: {}", names[1]);
}

#[tokio::test]
async fn test_parse_skips_malformed_record() {
    // A mismatched end tag is a hard XML error: the offending record is dropped and
    // parsing resynchronizes on the next <artist> instead of aborting the file.
    let xml_content = r#"<?xml version="1.0" encoding="UTF-8"?>
<artists>
    <artist id="1"><name>Good One</name></artist>
    <artist id="2"><name>Poison</nome></artist>
    <artist id="3"><name>Good Three</name></artist>
    <artist id="4"><name>Good Four</name></artist>
</artists>"#;

    let temp_file = gzip_to_temp_file(xml_content);

    let (sender, mut receiver) = mpsc::channel(10);
    let parser = XmlParser::new(DataType::Artists, sender);
    let summary = parser.parse_file(temp_file.path()).await.expect("the parser reads past a poison record and reports it");
    assert_eq!(summary.malformed_records, 1, "the poison record must be counted");
    let count = summary.records;
    drop(parser); // release the sender so the drain loop below terminates

    let mut ids = Vec::new();
    while let Some(message) = receiver.recv().await {
        ids.push(message.id.clone());
    }

    assert_eq!(count as usize, ids.len());
    assert!(ids.contains(&"1".to_string()), "records before the poison record must still be emitted: {ids:?}");
    assert!(ids.contains(&"3".to_string()) && ids.contains(&"4".to_string()), "parser must resynchronize after the poison record: {ids:?}");
    assert!(!ids.contains(&"2".to_string()), "the malformed record itself must be dropped: {ids:?}");
}

#[tokio::test]
async fn test_parse_fails_when_every_record_is_malformed() {
    // A file whose records are all malformed yields no records, so it is not a usable dump.
    let mut xml_content = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<artists>\n");
    for i in 0..200 {
        xml_content.push_str(&format!("    <artist id=\"{i}\"><name>Bad {i}</nome></artist>\n"));
    }
    xml_content.push_str("</artists>");

    let temp_file = gzip_to_temp_file(&xml_content);

    let (sender, _receiver) = mpsc::channel(1024);
    let parser = XmlParser::new(DataType::Artists, sender);
    let err = parser.parse_file(temp_file.path()).await.expect_err("a file that is malformed throughout must still fail");
    let message = format!("{err:#}");
    assert!(message.contains("no <artist> records") && message.contains("200 malformed"), "unexpected error: {message}");
}

// ──────────────────────────────────────────────────────────────────────────────
// Resynchronising after a malformed record (F3). A record is a target element directly
// inside the root. Discogs nests elements of the record's own name inside records
// (`<sublabels><label id="..">`, `<parentLabel>`), so after an error the parser must
// keep the real element depth and resume only on a record at depth 2. Before the fix it
// resumed on the next `<label>` at any depth: it published a sublabel as a top-level
// label and silently dropped every label after it, and the file still completed.
// ──────────────────────────────────────────────────────────────────────────────

/// Parse `xml` as a dump of `data_type` and return the result and every published record.
async fn parse_records(data_type: DataType, xml: &str) -> (anyhow::Result<ParseSummary>, Vec<discogs_ingestion::types::DataMessage>) {
    let temp_file = gzip_to_temp_file(xml);
    let (sender, mut receiver) = mpsc::channel(64);
    let drain = tokio::spawn(async move {
        let mut records = Vec::new();
        while let Some(message) = receiver.recv().await {
            records.push(message);
        }
        records
    });
    let result = XmlParser::new(data_type, sender).parse_file(temp_file.path()).await;
    let records = drain.await.unwrap();
    (result, records)
}

/// Records sent and malformed records dropped, from a summary.
fn counts(summary: ParseSummary) -> (u64, u64) {
    (summary.records, summary.malformed_records)
}

fn ids(records: &[discogs_ingestion::types::DataMessage]) -> Vec<&str> {
    records.iter().map(|r| r.id.as_str()).collect()
}

#[tokio::test]
async fn test_malformed_label_with_sublabels_resyncs_on_next_top_level_label() {
    // The scenario from the F3 evidence: label 2 has a misspelt end tag and carries a
    // sublabel. Labels 3, 4 and 5 are valid and must all be published.
    let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<labels>
<label><id>1</id><name>Good One</name><sublabels><label id="900">Sub Of One</label></sublabels></label>
<label><id>2</id><name>Poison</nome><sublabels><label id="901">Sub Of Poison</label></sublabels></label>
<label><id>3</id><name>Good Three</name><parentLabel id="1">Good One</parentLabel></label>
<label><id>4</id><name>Good Four</name><sublabels><label id="902">Sub Of Four</label><label id="903">Other Sub Of Four</label></sublabels></label>
<label><id>5</id><name>Good Five</name></label>
</labels>"#;

    let (result, records) = parse_records(DataType::Labels, xml).await;

    assert_eq!(counts(result.expect("the parser reports a malformed label instead of failing")), (4, 1));
    assert_eq!(ids(&records), ["1", "3", "4", "5"], "the sublabel must not be published as a label, and no valid label may be lost");
    for record in &records {
        assert!(record.data.get("@id").is_none() && record.data.get("#text").is_none(), "a sublabel leaked out as a record: {:?}", record.data);
    }
    assert_eq!(records[2].data["name"], "Good Four");
    assert_eq!(records[2].data["sublabels"]["label"][1]["@id"], "903", "records after the malformed one keep their nested labels");
}

#[tokio::test]
async fn test_malformed_record_matches_control_file() {
    // The same file without the typo parses to Ok(5); with it, only the malformed label goes.
    let control = r#"<labels>
<label><id>1</id><name>One</name></label>
<label><id>2</id><name>Two</name><sublabels><label id="901">Sub</label></sublabels></label>
<label><id>3</id><name>Three</name></label>
<label><id>4</id><name>Four</name></label>
<label><id>5</id><name>Five</name></label>
</labels>"#;
    let (result, records) = parse_records(DataType::Labels, control).await;
    assert_eq!(counts(result.unwrap()), (5, 0));
    assert_eq!(ids(&records), ["1", "2", "3", "4", "5"]);

    let (result, records) = parse_records(DataType::Labels, &control.replace("<name>Two</name>", "<name>Two</nome>")).await;
    assert_eq!(counts(result.unwrap()), (4, 1));
    assert_eq!(ids(&records), ["1", "3", "4", "5"]);
}

#[tokio::test]
async fn test_malformed_nested_label_drops_only_its_record() {
    // The error is inside the nested sublabel; the outer record goes, the rest stay.
    let xml = r#"<labels>
<label><id>1</id><name>One</name></label>
<label><id>2</id><name>Two</name><sublabels><label id="901">Sub</labl><label id="902">Sub 2</label></sublabels></label>
<label><id>3</id><name>Three</name><sublabels><label id="903">Sub 3</label></sublabels></label>
</labels>"#;
    let (result, records) = parse_records(DataType::Labels, xml).await;
    assert_eq!(counts(result.unwrap()), (2, 1));
    assert_eq!(ids(&records), ["1", "3"]);
}

#[tokio::test]
async fn test_unclosed_child_mid_file_resyncs_on_next_record() {
    // `</artist>` arrives while `<name>` is still open. The end tag closes the record, so
    // the records after it are still directly inside the root.
    let xml = r#"<artists>
<artist><id>1</id><name>One</name></artist>
<artist><id>2</id><name>Unclosed</artist>
<artist><id>3</id><name>Three</name></artist>
<artist><id>4</id><name>Four</name></artist>
</artists>"#;
    let (result, records) = parse_records(DataType::Artists, xml).await;
    assert_eq!(counts(result.unwrap()), (3, 1));
    assert_eq!(ids(&records), ["1", "3", "4"]);
}

#[tokio::test]
async fn test_unclosed_child_with_nested_label_resyncs_on_next_top_level_label() {
    // `<name>` never closes, and a nested `<label>` follows before the record ends.
    let xml = r#"<labels>
<label><id>1</id><name>One</name></label>
<label><id>2</id><name>Unclosed<sublabels><label id="901">Sub</label></sublabels></label>
<label><id>3</id><name>Three</name></label>
</labels>"#;
    let (result, records) = parse_records(DataType::Labels, xml).await;
    assert_eq!(counts(result.unwrap()), (2, 1));
    assert_eq!(ids(&records), ["1", "3"]);
}

#[tokio::test]
async fn test_stray_end_tag_between_records_does_not_close_the_root() {
    // An end tag that matches nothing open is skipped. It must not close `<labels>`, or
    // the records after it would be lost and the complete dump reported as broken.
    let xml = r#"<labels>
<label><id>1</id><name>One</name></label>
</label>
<label><id>2</id><name>Two</name></label>
<label><id>3</id><name>Three</name></label>
</labels>"#;
    let (result, records) = parse_records(DataType::Labels, xml).await;
    // Nothing was lost here, but the parser cannot tell a stray tag from a record whose
    // start tag it failed to read, so the error still counts, and a file with it fails
    // under the default limit instead of hiding a possible loss.
    assert_eq!(counts(result.unwrap()), (3, 1));
    assert_eq!(ids(&records), ["1", "2", "3"]);
}

#[tokio::test]
async fn test_stray_end_tag_inside_record_drops_only_that_record() {
    // `</nam>` matches nothing open. It ends label 2 early; the record's real `</label>`
    // then matches nothing either and must not close the root.
    let xml = r#"<labels>
<label><id>1</id><name>One</name></label>
<label><id>2</id><name>Two</name></nam></label>
<label><id>3</id><name>Three</name></label>
</labels>"#;
    let (result, records) = parse_records(DataType::Labels, xml).await;
    assert_eq!(counts(result.unwrap()), (2, 1));
    assert_eq!(ids(&records), ["1", "3"]);
}

#[tokio::test]
async fn test_misspelt_record_end_tag_resyncs_on_next_record() {
    let xml = r#"<labels>
<label><id>1</id><name>One</name></label>
<label><id>2</id><name>Two</name></lable>
<label><id>3</id><name>Three</name></label>
</labels>"#;
    let (result, records) = parse_records(DataType::Labels, xml).await;
    assert_eq!(counts(result.unwrap()), (2, 1));
    assert_eq!(ids(&records), ["1", "3"]);
}

#[tokio::test]
async fn test_malformed_record_errors_count_once_per_record() {
    // A record with several bad end tags is one malformed record, and there is no hidden
    // budget in the parser: however many there are, all are counted and the file is read
    // to its end. Only the first MALFORMED_RECORD_SAMPLE are named by position.
    fn dump(bad: usize) -> String {
        let mut xml = String::from("<labels>\n<label><id>0</id><name>Good</name></label>\n");
        for i in 1..=bad {
            xml.push_str(&format!(
                "<label><id>{i}</id><name>Bad</nome><profile>p</profle><sublabels><label id=\"9{i}\">S</label></sublabels></label>\n"
            ));
        }
        xml.push_str("<label><id>last</id><name>Good</name></label>\n</labels>");
        xml
    }
    let (result, records) = parse_records(DataType::Labels, &dump(3)).await;
    let summary = result.expect("malformed records are counted, not fatal, in the parser");
    assert_eq!(counts(summary.clone()), (2, 3));
    assert_eq!(summary.first_malformed_positions.len(), 3);
    assert!(summary.first_malformed_positions.windows(2).all(|w| w[0] < w[1]), "positions in file order: {summary:?}");
    assert_eq!(ids(&records), ["0", "last"]);

    let (result, records) = parse_records(DataType::Labels, &dump(250)).await;
    let summary = result.expect("there is no abort budget in the parser; the caller applies the operator's limit");
    assert_eq!(counts(summary.clone()), (2, 250));
    assert_eq!(summary.first_malformed_positions.len(), MALFORMED_RECORD_SAMPLE);
    assert_eq!(ids(&records), ["0", "last"], "the record after the malformed run is still read");
}

#[tokio::test]
async fn test_every_tenth_record_malformed_is_counted() {
    // The F4 evidence: 1000 artists with every 10th malformed returned Ok(900) and the 100
    // dropped records were reported nowhere. The summary now carries them.
    let mut xml = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<artists>\n");
    for i in 0..1000 {
        if i % 10 == 9 {
            xml.push_str(&format!("<artist><id>{i}</id><name>Bad {i}</nome></artist>\n"));
        } else {
            xml.push_str(&format!("<artist><id>{i}</id><name>Good {i}</name></artist>\n"));
        }
    }
    xml.push_str("</artists>");

    let (result, records) = parse_records(DataType::Artists, &xml).await;
    let summary = result.unwrap();
    assert_eq!(counts(summary.clone()), (900, 100));
    assert_eq!(records.len(), 900);
    assert_eq!(summary.first_malformed_positions.len(), MALFORMED_RECORD_SAMPLE);
}

#[tokio::test]
async fn test_end_tag_after_root_closed_fails() {
    let xml = "<labels><label><id>1</id></label></labels></labels>";
    let (result, _) = parse_records(DataType::Labels, xml).await;
    let err = result.expect_err("an end tag after the root closed is not a whole dump");
    assert!(format!("{err:#}").contains("outside the <labels> root element"), "unexpected error: {err:#}");
}

#[tokio::test]
async fn test_truncated_while_skipping_malformed_record_fails() {
    let xml = "<labels>\n<label><id>1</id><name>One</name></label>\n<label><id>2</id><name>Two</nome><sublabels><label id=\"9\">";
    let (result, _) = parse_records(DataType::Labels, xml).await;
    let err = result.expect_err("input that ends inside a skipped record is truncated");
    assert!(format!("{err:#}").contains("truncated"), "unexpected error: {err:#}");
}

// ──────────────────────────────────────────────────────────────────────────────
// Whole-file integrity (F2): `Ok` from parse_file means the whole dump was read.
// Each case below returned `Ok` with a partial or zero count before the fix, and the
// pipeline then sent file_complete for it.
// ──────────────────────────────────────────────────────────────────────────────

const INTEGRITY_RECORDS: usize = 2000;

/// An artists dump big enough that cutting it in half lands mid-stream. The names vary
/// so the deflate stream does not collapse to a few bytes.
fn artists_dump_xml(records: usize) -> String {
    let mut xml = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<artists>\n");
    for i in 0..records {
        xml.push_str(&format!("<artist><id>{i}</id><name>Artist {i} {}</name><profile>p{}</profile></artist>\n", i * 7919 % 104_729, i * 31));
    }
    xml.push_str("</artists>");
    xml
}

fn gzip_bytes(data: &[u8]) -> Vec<u8> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(data).unwrap();
    encoder.finish().unwrap()
}

fn bytes_to_temp_file(bytes: &[u8]) -> NamedTempFile {
    let mut temp_file = NamedTempFile::new().unwrap();
    temp_file.write_all(bytes).unwrap();
    temp_file.flush().unwrap();
    temp_file
}

/// Parse `bytes` as a dump of `data_type`, draining the channel so a large file cannot
/// block on backpressure. Returns the parse result and the number of records received.
async fn parse_bytes(data_type: DataType, bytes: &[u8]) -> (anyhow::Result<ParseSummary>, usize) {
    let temp_file = bytes_to_temp_file(bytes);
    let (sender, mut receiver) = mpsc::channel(64);
    let drain = tokio::spawn(async move {
        let mut n = 0usize;
        while receiver.recv().await.is_some() {
            n += 1;
        }
        n
    });
    let result = XmlParser::new(data_type, sender).parse_file(temp_file.path()).await;
    let received = drain.await.unwrap();
    (result, received)
}

async fn expect_parse_error(data_type: DataType, bytes: &[u8], what: &str, needle: &str) {
    let (result, received) = parse_bytes(data_type, bytes).await;
    match result {
        Ok(summary) => panic!("{what}: expected an error, got Ok({summary:?}) after {received} records"),
        Err(err) => assert!(format!("{err:#}").contains(needle), "{what}: error should mention {needle:?}, got: {err:#}"),
    }
}

#[tokio::test]
async fn test_integrity_control_intact_dump_parses_every_record() {
    let (result, received) = parse_bytes(DataType::Artists, &gzip_bytes(artists_dump_xml(INTEGRITY_RECORDS).as_bytes())).await;
    assert_eq!(result.unwrap().records, INTEGRITY_RECORDS as u64);
    assert_eq!(received, INTEGRITY_RECORDS);
}

#[tokio::test]
async fn test_integrity_gzip_cut_in_half_fails() {
    let gz = gzip_bytes(artists_dump_xml(INTEGRITY_RECORDS).as_bytes());
    expect_parse_error(DataType::Artists, &gz[..gz.len() / 2], "gzip cut to 50%", "Failed to read").await;
}

#[tokio::test]
async fn test_integrity_gzip_missing_crc_trailer_fails() {
    // Every record decompresses; only the 8-byte CRC32 + ISIZE trailer is missing.
    let gz = gzip_bytes(artists_dump_xml(INTEGRITY_RECORDS).as_bytes());
    expect_parse_error(DataType::Artists, &gz[..gz.len() - 8], "gzip without its trailer", "Failed to read").await;
}

#[tokio::test]
async fn test_integrity_gzip_bad_crc_fails() {
    let mut gz = gzip_bytes(artists_dump_xml(INTEGRITY_RECORDS).as_bytes());
    let crc_at = gz.len() - 8;
    gz[crc_at] ^= 0xFF;
    expect_parse_error(DataType::Artists, &gz, "gzip with a corrupt CRC", "Failed to read").await;
}

#[tokio::test]
async fn test_integrity_xml_cut_mid_record_fails() {
    let xml = artists_dump_xml(INTEGRITY_RECORDS);
    let cut = &xml.as_bytes()[..xml.len() / 2];
    expect_parse_error(DataType::Artists, &gzip_bytes(cut), "XML cut mid-document", "truncated").await;
}

#[tokio::test]
async fn test_integrity_xml_cut_between_records_fails() {
    let xml = artists_dump_xml(INTEGRITY_RECORDS);
    let half = xml.len() / 2;
    let cut_at = half + xml[half..].find("</artist>\n").unwrap() + "</artist>\n".len();
    expect_parse_error(DataType::Artists, &gzip_bytes(&xml.as_bytes()[..cut_at]), "XML cut between records", "truncated").await;
}

#[tokio::test]
async fn test_integrity_gzipped_html_error_page_fails() {
    let html = b"<!DOCTYPE html>\n<html><head><title>503 Service Unavailable</title></head><body><h1>503</h1></body></html>\n";
    expect_parse_error(DataType::Artists, &gzip_bytes(html), "gzipped HTML page", "root element is <html>").await;
}

#[tokio::test]
async fn test_integrity_plain_html_not_gzip_fails() {
    let html = b"<html><head><title>403 Forbidden</title></head><body>AccessDenied</body></html>\n";
    expect_parse_error(DataType::Artists, html, "plain HTML, not gzip", "Failed to read").await;
}

#[tokio::test]
async fn test_integrity_zero_byte_file_fails() {
    let (result, received) = parse_bytes(DataType::Artists, b"").await;
    assert!(result.is_err(), "a zero-byte file must fail, got {result:?}");
    assert_eq!(received, 0);
}

#[tokio::test]
async fn test_integrity_wrong_dump_type_fails_before_emitting_records() {
    let releases = r#"<?xml version="1.0" encoding="UTF-8"?>
<releases>
    <release id="1"><title>One</title></release>
    <release id="2"><title>Two</title></release>
</releases>"#;
    let (result, received) = parse_bytes(DataType::Artists, &gzip_bytes(releases.as_bytes())).await;
    let err = result.expect_err("an artists parser fed a releases dump must fail");
    assert!(format!("{err:#}").contains("root element is <releases>, expected <artists>"), "unexpected error: {err:#}");
    assert_eq!(received, 0);
}

#[tokio::test]
async fn test_integrity_self_closing_root_fails() {
    let xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<artists/>";
    expect_parse_error(DataType::Artists, &gzip_bytes(xml.as_bytes()), "self-closing root", "no <artist> records").await;
}

#[tokio::test]
async fn test_integrity_second_root_element_fails() {
    let xml =
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<artists><artist><id>1</id></artist></artists>\n<artists><artist><id>2</id></artist></artists>";
    expect_parse_error(DataType::Artists, &gzip_bytes(xml.as_bytes()), "two root elements", "second top-level element").await;
}

#[tokio::test]
async fn test_integrity_all_records_malformed_fails() {
    // The F4 evidence's single-record case: it used to return Ok(0). Nothing usable came
    // out of the file, so the parser itself fails it, whatever the malformed-record limit.
    let xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<artists>\n<artist><name>Bad</nome></artist>\n</artists>";
    expect_parse_error(DataType::Artists, &gzip_bytes(xml.as_bytes()), "only malformed records", "no <artist> records").await;
}

#[tokio::test]
async fn test_integrity_multi_member_gzip_parses_every_record() {
    // pigz and `cat a.gz b.gz` produce several gzip members; all of them are the file.
    let xml = artists_dump_xml(INTEGRITY_RECORDS);
    let half = xml.len() / 2;
    let mut gz = gzip_bytes(&xml.as_bytes()[..half]);
    gz.extend_from_slice(&gzip_bytes(&xml.as_bytes()[half..]));
    let (result, received) = parse_bytes(DataType::Artists, &gz).await;
    assert_eq!(result.unwrap().records, INTEGRITY_RECORDS as u64);
    assert_eq!(received, INTEGRITY_RECORDS);
}

#[tokio::test]
async fn test_integrity_each_data_type_checks_its_own_root() {
    let cases = [
        (DataType::Labels, "labels", "label"),
        (DataType::Masters, "masters", "master"),
        (DataType::Releases, "releases", "release"),
    ];
    for (data_type, root, record) in cases {
        let good = format!("<{root}><{record} id=\"1\"><name>x</name></{record}></{root}>");
        let (result, received) = parse_bytes(data_type, &gzip_bytes(good.as_bytes())).await;
        assert_eq!(result.unwrap().records, 1, "{root}: a well-formed dump must parse");
        assert_eq!(received, 1);

        let truncated = format!("<{root}><{record} id=\"1\"><name>x</name></{record}>");
        expect_parse_error(data_type, &gzip_bytes(truncated.as_bytes()), root, "truncated").await;
    }
}
