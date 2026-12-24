use super::*;
use tempfile::TempDir;

async fn marker(root: &Path, version: &str, complete: bool) {
    let mut m = StateMarker::new(version.to_string());
    m.start_download(4);
    if complete {
        m.complete_download();
        m.start_processing(4);
        m.complete_processing();
        m.complete_extraction();
    }
    m.save(&StateMarker::file_path(root, version)).await.unwrap();
}

async fn version(root: &Path, version: &str, complete: bool) {
    for name in dump_file_names(version) {
        tokio::fs::write(root.join(name), b"dump-bytes").await.unwrap();
    }
    marker(root, version, complete).await;
}

fn exists(root: &Path, version: &str) -> (bool, bool) {
    (root.join(&dump_file_names(version)[0]).exists(), StateMarker::file_path(root, version).exists())
}

#[tokio::test]
async fn keep_two_of_three_complete_deletes_only_the_oldest() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    for v in ["20241001", "20241101", "20241201"] {
        version(root, v, true).await;
    }
    let deleted = prune_old_versions(root, 2, "20241201").await.unwrap();
    assert_eq!(exists(root, "20241001"), (false, false));
    assert_eq!(exists(root, "20241101"), (true, true));
    assert_eq!(exists(root, "20241201"), (true, true));
    // four dumps and one marker, each reported with its size
    assert_eq!(deleted.len(), 5);
    assert_eq!(deleted.iter().filter(|d| d.size == 10).count(), 4);
}

#[tokio::test]
async fn incomplete_newest_version_deletes_nothing() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    for v in ["20241001", "20241101"] {
        version(root, v, true).await;
    }
    version(root, "20241201", false).await;
    assert!(prune_old_versions(root, 1, "20241201").await.unwrap().is_empty());
    for v in ["20241001", "20241101", "20241201"] {
        assert_eq!(exists(root, v), (true, true), "{v}");
    }
}

#[tokio::test]
async fn incomplete_older_version_is_never_deleted_and_current_is_kept() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    version(root, "20240901", false).await;
    for v in ["20241001", "20241101", "20241201"] {
        version(root, v, true).await;
    }
    // the current version is kept even though it ranks below `keep`; the one between goes
    prune_old_versions(root, 1, "20241001").await.unwrap();
    assert_eq!(exists(root, "20240901"), (true, true));
    assert_eq!(exists(root, "20241001"), (true, true));
    assert_eq!(exists(root, "20241101"), (false, false));
    assert_eq!(exists(root, "20241201"), (true, true));
}

#[tokio::test]
async fn unrelated_files_survive_and_metadata_entries_are_dropped() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    for v in ["20241001", "20241101", "20241201"] {
        version(root, v, true).await;
    }
    for name in [
        "notes.txt",
        "discogs_20241001_artists.xml",
        "discogs_20241001_extra.xml.gz",
        ".extraction_status_old.json",
        "discogs_20241001_artists.xml.gz.bak",
    ] {
        tokio::fs::write(root.join(name), b"keep me").await.unwrap();
    }
    let info = |n: &str| LocalFileInfo { path: n.into(), checksum: "c".into(), version: "x".into(), size: 1 };
    let meta: HashMap<String, LocalFileInfo> = [("discogs_20241001_artists.xml.gz", info("a")), ("discogs_20241201_artists.xml.gz", info("b"))]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v))
        .collect();
    tokio::fs::write(root.join(METADATA_FILE), serde_json::to_string(&meta).unwrap()).await.unwrap();

    prune_old_versions(root, 2, "20241201").await.unwrap();

    for name in [
        "notes.txt",
        "discogs_20241001_artists.xml",
        "discogs_20241001_extra.xml.gz",
        ".extraction_status_old.json",
        "discogs_20241001_artists.xml.gz.bak",
    ] {
        assert!(root.join(name).exists(), "{name} must survive");
    }
    let left: HashMap<String, LocalFileInfo> = serde_json::from_str(&std::fs::read_to_string(root.join(METADATA_FILE)).unwrap()).unwrap();
    assert_eq!(left.keys().collect::<Vec<_>>(), vec!["discogs_20241201_artists.xml.gz"]);
}

#[tokio::test]
async fn nothing_is_deleted_when_the_current_version_is_not_complete() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    for v in ["20241001", "20241101", "20241201"] {
        version(root, v, true).await;
    }
    assert!(prune_old_versions(root, 1, "20250101").await.unwrap().is_empty());
    assert_eq!(exists(root, "20241001"), (true, true));
}
