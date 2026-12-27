use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fmt;
use std::str::FromStr;

/// Supported data types from Discogs
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DataType {
    Artists,
    Labels,
    Masters,
    Releases,
}

impl DataType {
    /// Get all data types
    pub fn all() -> Vec<DataType> {
        vec![DataType::Artists, DataType::Labels, DataType::Masters, DataType::Releases]
    }

    /// Get data types for Discogs extraction
    pub fn discogs() -> Vec<DataType> {
        vec![DataType::Artists, DataType::Labels, DataType::Masters, DataType::Releases]
    }

    /// Get the string representation for file names
    pub fn as_str(&self) -> &'static str {
        match self {
            DataType::Artists => "artists",
            DataType::Labels => "labels",
            DataType::Masters => "masters",
            DataType::Releases => "releases",
        }
    }
}

impl fmt::Display for DataType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

impl FromStr for DataType {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "artists" => Ok(DataType::Artists),
            "labels" => Ok(DataType::Labels),
            "masters" => Ok(DataType::Masters),
            "releases" => Ok(DataType::Releases),
            _ => Err(format!("Unknown data type: {}", s)),
        }
    }
}

/// Progress tracking for extraction
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ExtractionProgress {
    pub artists: u64,
    pub labels: u64,
    pub masters: u64,
    pub releases: u64,
}

impl ExtractionProgress {
    pub fn increment(&mut self, data_type: DataType) {
        match data_type {
            DataType::Artists => self.artists += 1,
            DataType::Labels => self.labels += 1,
            DataType::Masters => self.masters += 1,
            DataType::Releases => self.releases += 1,
        }
    }

    /// Add `count` records to the given data type's tally at once.
    ///
    /// Used to rehydrate per-run progress from a persisted state marker on resume, so the
    /// `/health` endpoint reports true totals for types completed before a crash rather than 0.
    pub fn add(&mut self, data_type: DataType, count: u64) {
        match data_type {
            DataType::Artists => self.artists += count,
            DataType::Labels => self.labels += count,
            DataType::Masters => self.masters += count,
            DataType::Releases => self.releases += count,
        }
    }

    pub fn get(&self, data_type: DataType) -> u64 {
        match data_type {
            DataType::Artists => self.artists,
            DataType::Labels => self.labels,
            DataType::Masters => self.masters,
            DataType::Releases => self.releases,
        }
    }

    pub fn total(&self) -> u64 {
        self.artists + self.labels + self.masters + self.releases
    }
}

/// Message types for AMQP
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum Message {
    #[serde(rename = "data")]
    Data(DataMessage),
    #[serde(rename = "file_complete")]
    FileComplete(FileCompleteMessage),
    #[serde(rename = "extraction_complete")]
    ExtractionComplete(ExtractionCompleteMessage),
}

/// Compute SHA-256 hash of a JSON value's serialized form.
///
/// Used to produce a content hash from the post-filter data so that
/// consumers can detect when the *consumer-facing* payload has changed,
/// even if the upstream source (XML/JSONL) is identical.
pub fn calculate_content_hash(data: &serde_json::Value) -> String {
    let json_str = serde_json::to_string(data).unwrap_or_default();
    let mut hasher = Sha256::new();
    hasher.update(json_str.as_bytes());
    hex::encode(hasher.finalize())
}

/// Data message containing a parsed record
///
/// On the wire a data event is one flat JSON object: the envelope's `id`, `sha256` and
/// `dump_version`, then the record's own fields. Every normalized record also holds its id as `data["id"]` (masters
/// and releases from the `id` attribute, artists and labels from the `<id>` child), so
/// [`Serialize`] writes the envelope `id` once and leaves `data["id"]` out. Without that the
/// event carried the key `id` twice, which a strict consumer rejects.
///
/// `sha256` is computed over `data` as normalized, `id` included, so the hash of a record is the
/// same one earlier releases published and consumers do not see every record as changed.
#[derive(Debug, Clone, Deserialize)]
pub struct DataMessage {
    pub id: String,
    pub sha256: String,
    /// The Discogs dump version (YYYYMMDD) this record was extracted from: the same value the
    /// run's `extraction_complete` message carries as `version`. Deliberately outside the
    /// `sha256` content hash, so a record that is unchanged between dumps keeps its hash.
    /// Optional on the wire, as the v1 contract declares it: a record published before the field
    /// existed reads back with it empty, and [`Serialize`] never writes an empty value.
    #[serde(default)]
    pub dump_version: String,
    #[serde(flatten)]
    pub data: serde_json::Value,
    /// Raw XML fragment for data quality inspection; never serialized to AMQP
    #[serde(skip)]
    pub raw_xml: Option<Vec<u8>>,
}

impl Serialize for DataMessage {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::{Error, SerializeMap};

        // Destructured without `..` on purpose: a field added to `DataMessage` does not compile
        // until it is written here (or skipped, like `raw_xml`). This serializer replaced a serde
        // derive, so a field's serde attributes alone no longer put it on the wire.
        let Self { id, sha256, dump_version, data, raw_xml: _ } = self;
        let fields = match data {
            serde_json::Value::Object(map) => Some(map),
            serde_json::Value::Null => None,
            other => return Err(S::Error::custom(format!("data message {id} holds a non-object record: {other}"))),
        };
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry(ID_KEY, id)?;
        map.serialize_entry(SHA256_KEY, sha256)?;
        // Optional on the wire (additive within v1): an empty value is never written.
        if !dump_version.is_empty() {
            map.serialize_entry(DUMP_VERSION_KEY, dump_version)?;
        }
        for (key, value) in fields.into_iter().flatten() {
            // The envelope carries the record id; `sha256` and `dump_version` are the
            // envelope's too, so a record field of any of these names is never written twice.
            if DATA_ENVELOPE_KEYS.contains(&key.as_str()) {
                continue;
            }
            map.serialize_entry(key, value)?;
        }
        map.end()
    }
}

const ID_KEY: &str = "id";
const SHA256_KEY: &str = "sha256";
const DUMP_VERSION_KEY: &str = "dump_version";

/// The keys a data event's envelope writes before the record's own fields.
const DATA_ENVELOPE_KEYS: [&str; 3] = [ID_KEY, SHA256_KEY, DUMP_VERSION_KEY];

/// File completion message
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileCompleteMessage {
    pub data_type: String,
    pub timestamp: DateTime<Utc>,
    pub total_processed: u64,
    pub file: String,
    /// Malformed records of the file: records that held an XML error, so were dropped and
    /// never published. `total_processed` counts only the records that were sent, so without
    /// this a consumer cannot tell a complete file from one that silently lost records. The
    /// name is part of the shared catalog event contract, so consumers read one shape. Defaulted so a message from before the field existed still
    /// deserializes.
    #[serde(default)]
    pub skipped_lines: u64,
    /// Records the data-quality skip rules dropped from the file (`DATA_QUALITY_RULES`). They
    /// parsed fine but were never published, so `total_processed` does not count them:
    /// `total_processed` is the number of records sent, and with `skipped_lines` and this the
    /// file's records add up. Additive: defaulted to 0 for a message from before the field.
    #[serde(default)]
    pub rule_skipped_records: u64,
}

/// Extraction complete message — sent once after all files finish processing
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExtractionCompleteMessage {
    pub version: String,
    pub timestamp: DateTime<Utc>,
    pub started_at: DateTime<Utc>,
    pub record_counts: std::collections::HashMap<String, u64>,
    /// Per entity type, the malformed records dropped while extracting it: the same count each
    /// type's `file_complete` carried as `skipped_lines`. Defaulted so a message from before
    /// the field existed still deserializes.
    #[serde(default)]
    pub skipped_line_counts: std::collections::HashMap<String, u64>,
    /// Per entity type, the records the data-quality skip rules dropped: the same count each
    /// type's `file_complete` carried as `rule_skipped_records`. `record_counts` does not
    /// include them. Additive: defaulted to empty for a message from before the field.
    #[serde(default)]
    pub rule_skipped_record_counts: std::collections::HashMap<String, u64>,
}

/// File information from S3
#[derive(Debug, Clone)]
pub struct S3FileInfo {
    pub name: String,
    pub size: u64,
}

/// Local file information with metadata
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalFileInfo {
    pub path: String,
    pub checksum: String,
    pub version: String,
    pub size: u64,
}

#[cfg(test)]
#[path = "tests/types_tests.rs"]
mod tests;
