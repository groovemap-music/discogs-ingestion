//! High-water mark tests: where the mark comes from, and that it only moves forward.

use super::*;
use tempfile::TempDir;

#[tokio::test]
async fn empty_or_missing_directory_has_no_mark() {
    let dir = TempDir::new().unwrap();
    assert_eq!(newest_started(dir.path()).await.unwrap(), None);
    assert_eq!(newest_started(&dir.path().join("not-created-yet")).await.unwrap(), None);
}

#[tokio::test]
async fn recorded_mark_only_moves_forward() {
    let dir = TempDir::new().unwrap();
    record_started(dir.path(), "20270101").await.unwrap();
    assert_eq!(newest_started(dir.path()).await.unwrap().as_deref(), Some("20270101"));

    record_started(dir.path(), "20261201").await.unwrap();
    assert_eq!(newest_started(dir.path()).await.unwrap().as_deref(), Some("20270101"), "a deliberate older reload never lowers the mark");

    record_started(dir.path(), "20270201").await.unwrap();
    assert_eq!(newest_started(dir.path()).await.unwrap().as_deref(), Some("20270201"));
    assert!(!dir.path().join(format!("{FILE_NAME}.tmp")).exists(), "no temporary file is left behind");
}

#[tokio::test]
async fn invalid_version_is_not_recorded() {
    let dir = TempDir::new().unwrap();
    assert!(record_started(dir.path(), "2027").await.is_err());
    assert!(record_started(dir.path(), "../../etc").await.is_err());
    assert!(!dir.path().join(FILE_NAME).exists());
}

/// An install from before the mark file existed: the mark comes from the names on disk.
#[tokio::test]
async fn existing_install_derives_the_mark_from_marker_names() {
    let dir = TempDir::new().unwrap();
    // The marker content does not matter, only its name: a marker written by an older (or
    // newer) format that no longer parses still counts.
    std::fs::write(dir.path().join(".extraction_status_20261201.json"), "{}").unwrap();
    std::fs::write(dir.path().join(".extraction_status_20270101.json"), "not json at all").unwrap();
    std::fs::write(dir.path().join(".extraction_status_notaversion.json"), "{}").unwrap();
    assert_eq!(newest_started(dir.path()).await.unwrap().as_deref(), Some("20270101"));
}

#[tokio::test]
async fn dump_files_and_metadata_entries_count_as_started() {
    let dir = TempDir::new().unwrap();
    std::fs::write(dir.path().join("discogs_20261201_artists.xml.gz"), b"x").unwrap();
    // Names that are not one of the four dump files do not count.
    std::fs::write(dir.path().join("discogs_20991201_CHECKSUM.txt"), b"x").unwrap();
    std::fs::write(dir.path().join("discogs_20991201_unknown.xml.gz"), b"x").unwrap();
    assert_eq!(newest_started(dir.path()).await.unwrap().as_deref(), Some("20261201"));

    let metadata = serde_json::json!({
        "discogs_20270201_labels.xml.gz": {"path": "/x", "checksum": "c", "version": "202702", "size": 1}
    });
    std::fs::write(dir.path().join(".discogs_metadata.json"), metadata.to_string()).unwrap();
    assert_eq!(newest_started(dir.path()).await.unwrap().as_deref(), Some("20270201"));
}

/// Retention deletes old markers and dump files but never the mark file, so the mark survives
/// even when every file naming the newest version is gone.
#[tokio::test]
async fn recorded_mark_outlives_every_file_naming_the_version() {
    let dir = TempDir::new().unwrap();
    record_started(dir.path(), "20270201").await.unwrap();
    std::fs::write(dir.path().join(".extraction_status_20261201.json"), "{}").unwrap();
    assert_eq!(newest_started(dir.path()).await.unwrap().as_deref(), Some("20270201"));
}

#[tokio::test]
async fn corrupt_mark_file_falls_back_to_the_disk_and_is_rewritten() {
    let dir = TempDir::new().unwrap();
    std::fs::write(dir.path().join(FILE_NAME), "{ truncated").unwrap();
    std::fs::write(dir.path().join(".extraction_status_20270101.json"), "{}").unwrap();
    assert_eq!(newest_started(dir.path()).await.unwrap().as_deref(), Some("20270101"));

    record_started(dir.path(), "20270101").await.unwrap();
    let json = std::fs::read_to_string(dir.path().join(FILE_NAME)).unwrap();
    assert!(json.contains("20270101"), "the corrupt file is replaced: {json}");
}
