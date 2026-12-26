//! The bytes of a published `data` event: one flat object whose keys are unique and carry no XML
//! attribute prefix, and that carries the run's `dump_version`, for every entity type, in the
//! shape real Discogs dumps have.
//!
//! Finding F12 (gm-discogs-ingestion-jbo): every data event carried the key `id` twice, once
//! from the envelope and once from the record (`{"type":"data","id":"1","sha256":"..","id":"1",..}`),
//! and the artist and label smoke fixtures used `<artist id="..">`, which no dump has, so their
//! events carried `@id`. A consumer that reads into a strict struct rejects the duplicate.
//! `tests/extractor_smoke_fixture_test.rs` checks the packaged fixtures the same way.

#[path = "support/wire_keys.rs"]
mod wire_keys;

use discogs_ingestion::extractor::message_normalizer;
use discogs_ingestion::parser::XmlParser;
use discogs_ingestion::types::{DataMessage, DataType, Message};
use flate2::Compression;
use flate2::write::GzEncoder;
use serde_json::Value;
use std::io::Write;
use tempfile::NamedTempFile;
use tokio::sync::mpsc;
use wire_keys::{assert_clean_wire_keys, wire_key_problems};

const ARTISTS: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<artists>
  <artist>
    <id>1</id>
    <name>The Persuader</name>
    <realname>Jesper Dahlback</realname>
    <profile>Swedish producer.</profile>
    <data_quality>Needs Vote</data_quality>
    <urls><url>https://example.com/persuader</url></urls>
    <namevariations><name>Persuader</name><name>The Presuader</name></namevariations>
    <aliases><name id="239">Dick Track</name><name id="16055">Faxid</name></aliases>
    <groups><name id="3227">Cosmic Gate</name></groups>
  </artist>
  <artist>
    <id>2</id>
    <name>Mr. James Barth &amp; A.D.</name>
    <members><name id="26">Alexi Delano</name><name id="27">Cari Lekebusch</name></members>
  </artist>
</artists>"#;

const LABELS: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<labels>
  <label>
    <id>1</id>
    <name>Planet E</name>
    <contactinfo>Planet E Communications</contactinfo>
    <profile>Detroit label.</profile>
    <data_quality>Correct</data_quality>
    <urls><url>https://example.com/planet-e</url></urls>
    <sublabels><label id="31405">I Ner Zon Sounds</label><label id="277579">Planet E Productions</label></sublabels>
  </label>
  <label>
    <id>31405</id>
    <name>I Ner Zon Sounds</name>
    <parentLabel id="1">Planet E</parentLabel>
  </label>
</labels>"#;

const MASTERS: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<masters>
  <master id="18500">
    <main_release>155102</main_release>
    <artists><artist><id>212070</id><name>Samuel L Session</name><anv></anv><join></join><role></role><tracks></tracks></artist></artists>
    <genres><genre>Electronic</genre></genres>
    <styles><style>Techno</style></styles>
    <year>2001</year>
    <title>New Soil</title>
    <data_quality>Correct</data_quality>
  </master>
</masters>"#;

const RELEASES: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<releases>
  <release id="1" status="Accepted">
    <artists><artist><id>1</id><name>The Persuader</name><anv></anv><join></join><role></role><tracks></tracks></artist></artists>
    <title>Stockholm</title>
    <labels><label name="Svek" catno="SK032" id="5"/></labels>
    <extraartists><artist><id>239</id><name>Jesper Dahlback</name><anv></anv><join></join><role>Music By</role><tracks></tracks></artist></extraartists>
    <formats><format name="Vinyl" qty="2" text=""><descriptions><description>12"</description><description>33 RPM</description></descriptions></format></formats>
    <genres><genre>Electronic</genre></genres>
    <styles><style>Deep House</style></styles>
    <country>Sweden</country>
    <released>1999-03-00</released>
    <data_quality>Needs Vote</data_quality>
    <master_id is_main_release="true">5427</master_id>
    <tracklist><track><position>A</position><title>Ostermalm</title><duration>4:45</duration></track></tracklist>
    <identifiers><identifier type="Matrix / Runout" description="A-Side" value="MPO SK 032 A1"/></identifiers>
    <companies><company><id>271046</id><name>The Globe Studios</name><catno></catno><entity_type>23</entity_type><entity_type_name>Recorded At</entity_type_name><resource_url>https://api.discogs.com/labels/271046</resource_url></company></companies>
  </release>
</releases>"#;

/// The dump version every record of a run is stamped with.
const DUMP_VERSION: &str = "20260101";

/// Parse a gzipped dump of `xml` and normalize it, as the extractor does with no rules file, then
/// serialize each record as the publisher does.
async fn published(data_type: DataType, xml: &str) -> Vec<Vec<u8>> {
    let mut file = NamedTempFile::new().unwrap();
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(xml.as_bytes()).unwrap();
    file.write_all(&encoder.finish().unwrap()).unwrap();
    file.flush().unwrap();

    let (parsed_tx, parsed_rx) = mpsc::channel::<DataMessage>(64);
    let (normal_tx, mut normal_rx) = mpsc::channel::<DataMessage>(64);
    let normalizer = tokio::spawn(message_normalizer(parsed_rx, normal_tx, data_type, DUMP_VERSION.to_string()));
    XmlParser::new(data_type, parsed_tx).parse_file(file.path()).await.unwrap();
    let mut payloads = Vec::new();
    while let Some(message) = normal_rx.recv().await {
        payloads.push(serde_json::to_vec(&Message::Data(message)).unwrap());
    }
    normalizer.await.unwrap().unwrap();
    payloads
}

#[tokio::test]
async fn every_entity_type_publishes_unique_keys_and_no_attribute_prefix() {
    for (data_type, xml, ids) in [
        (DataType::Artists, ARTISTS, &["1", "2"][..]),
        (DataType::Labels, LABELS, &["1", "31405"][..]),
        (DataType::Masters, MASTERS, &["18500"][..]),
        (DataType::Releases, RELEASES, &["1"][..]),
    ] {
        let payloads = published(data_type, xml).await;
        assert_eq!(payloads.len(), ids.len(), "{data_type}: one event per record");
        for (payload, id) in payloads.iter().zip(ids) {
            assert_clean_wire_keys(payload);
            let event: Value = serde_json::from_slice(payload).unwrap();
            assert_eq!(event["type"], "data");
            assert_eq!(event["id"], *id, "{data_type}: the event's one `id` is the record's id");
            assert_eq!(event["sha256"].as_str().map(str::len), Some(64), "{data_type}: the content hash is set");
            assert_eq!(event["dump_version"], DUMP_VERSION, "{data_type}: the published bytes carry the run's dump version");
        }
    }
}

/// The hash is computed over the normalized record with its `id`, as before the envelope stopped
/// repeating it, so a record's hash does not change and consumers do not rewrite every row.
#[tokio::test]
async fn the_content_hash_still_covers_the_record_id() {
    let payload = &published(DataType::Masters, MASTERS).await[0];
    let mut event: Value = serde_json::from_slice(payload).unwrap();
    let published_hash = event["sha256"].as_str().unwrap().to_string();
    let record = event.as_object_mut().unwrap();
    record.remove("type");
    record.remove("sha256");
    record.remove("dump_version");
    assert_eq!(discogs_ingestion::types::calculate_content_hash(&event), published_hash);
}

/// The check itself catches the bytes the broker carried before the fix.
#[test]
fn the_key_check_rejects_the_old_event_shapes() {
    let duplicate = br#"{"type":"data","id":"contract-discogs-masters","sha256":"0a0e","id":"contract-discogs-masters","title":"Contract Master"}"#;
    assert_eq!(wire_key_problems(duplicate), ["duplicate key `id`"]);
    let attribute = br#"{"type":"data","id":"contract-discogs-artists","sha256":"d6ba","@id":"contract-discogs-artists","name":"Contract Artist"}"#;
    assert_eq!(wire_key_problems(attribute), ["@-prefixed key `@id`"]);
    let nested = br#"{"type":"data","id":"1","labels":[{"id":5,"id":6}]}"#;
    assert_eq!(wire_key_problems(nested), ["duplicate key `labels[0].id`"]);
}
