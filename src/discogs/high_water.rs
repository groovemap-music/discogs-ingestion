//! The newest Discogs dump version a data directory ever started.
//!
//! A check processes whatever version the source offers. When the newest version's listing is
//! briefly unreadable or short of files, the source offers an older version instead, and
//! processing it would publish that older dump as the current one: consumers would then purge
//! every record the older dump lacks. So every run compares the offered version with the newest
//! version this directory ever started, and refuses an older one (see
//! [`super::process_discogs_data`]).
//!
//! The mark is the larger of two things:
//!
//! - the version recorded in `.discogs_high_water.json`, written when a run commits to a version
//!   and never deleted by retention, and
//! - every version still named on disk: a state marker `.extraction_status_<version>.json`, a
//!   dump file `discogs_<version>_<type>.xml.gz`, or an entry in `.discogs_metadata.json`.
//!
//! The second part covers installs from before the file existed, and a marker whose format can
//! no longer be parsed: only names are read, never marker contents.

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::Path;
use tracing::{debug, info, warn};

use crate::types::{DataType, LocalFileInfo};

/// The file that records the mark, in `DISCOGS_ROOT`.
pub const FILE_NAME: &str = ".discogs_high_water.json";

const MARKER_PREFIX: &str = ".extraction_status_";
const MARKER_SUFFIX: &str = ".json";
const METADATA_FILE: &str = ".discogs_metadata.json";

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Stored {
    /// The newest version a run committed to, `YYYYMMDD`.
    newest_started: String,
    updated_at: DateTime<Utc>,
}

/// A version is a `YYYYMMDD` date.
pub fn is_valid_version(version: &str) -> bool {
    version.len() == 8 && version.bytes().all(|b| b.is_ascii_digit())
}

/// The version in a dump file name `discogs_<version>_<type>.xml.gz`, for the four Discogs types.
fn version_of_dump_file(name: &str) -> Option<&str> {
    let body = name.strip_prefix("discogs_")?.strip_suffix(".xml.gz")?;
    let (version, data_type) = body.split_once('_')?;
    let known = DataType::discogs().iter().any(|t| t.as_str() == data_type);
    (known && is_valid_version(version)).then_some(version)
}

/// The version in a state marker name `.extraction_status_<version>.json`.
fn version_of_marker(name: &str) -> Option<&str> {
    let version = name.strip_prefix(MARKER_PREFIX)?.strip_suffix(MARKER_SUFFIX)?;
    is_valid_version(version).then_some(version)
}

/// The recorded mark, or `None` when there is none. An unreadable file is logged and ignored:
/// the versions named on disk still give the mark, and the next run rewrites the file.
async fn read_stored(root: &Path) -> Option<String> {
    let path = root.join(FILE_NAME);
    let json = match tokio::fs::read_to_string(&path).await {
        Ok(json) => json,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return None,
        Err(e) => {
            warn!("⚠️ Cannot read {}, using the versions on disk instead: {:#}", path.display(), e);
            return None;
        }
    };
    match serde_json::from_str::<Stored>(&json) {
        Ok(stored) if is_valid_version(&stored.newest_started) => Some(stored.newest_started),
        Ok(stored) => {
            warn!("⚠️ {} names an invalid version {:?}, using the versions on disk instead", path.display(), stored.newest_started);
            None
        }
        Err(e) => {
            warn!("⚠️ Cannot parse {}, using the versions on disk instead: {:#}", path.display(), e);
            None
        }
    }
}

/// The newest version named by a state marker, a dump file or a metadata entry in `root`.
async fn newest_on_disk(root: &Path) -> Result<Option<String>> {
    let mut newest: Option<String> = None;
    let mut consider = |version: &str| {
        if newest.as_deref().is_none_or(|n| version > n) {
            newest = Some(version.to_string());
        }
    };

    let mut entries = match tokio::fs::read_dir(root).await {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e).with_context(|| format!("Failed to read {}", root.display())),
    };
    while let Some(entry) = entries.next_entry().await.with_context(|| format!("Failed to read {}", root.display()))? {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if let Some(version) = version_of_marker(name).or_else(|| version_of_dump_file(name)) {
            consider(version);
        }
    }

    // The metadata cache names every file downloaded and not yet removed by retention. A
    // corrupt cache is the downloader's to quarantine; here it just contributes nothing.
    if let Ok(json) = tokio::fs::read_to_string(root.join(METADATA_FILE)).await
        && let Ok(metadata) = serde_json::from_str::<HashMap<String, LocalFileInfo>>(&json)
    {
        for name in metadata.keys() {
            if let Some(version) = version_of_dump_file(name) {
                consider(version);
            }
        }
    }

    Ok(newest)
}

/// The newest version `root` ever started, or `None` for a directory that never started one.
pub async fn newest_started(root: &Path) -> Result<Option<String>> {
    let stored = read_stored(root).await;
    let on_disk = newest_on_disk(root).await?;
    let newest = stored.clone().max(on_disk.clone());
    debug!("📌 Newest Discogs version started in {}: {:?} (recorded {:?}, on disk {:?})", root.display(), newest, stored, on_disk);
    Ok(newest)
}

/// Record that a run committed to `version`. The mark only moves forward: recording an older
/// version (a deliberate reload) leaves it where it is.
///
/// Written like the state marker: a temporary file, synced, renamed over the old one, then the
/// directory synced, so a crash leaves either the old mark or the new one.
pub async fn record_started(root: &Path, version: &str) -> Result<()> {
    anyhow::ensure!(is_valid_version(version), "Not recording Discogs version {:?} as started: not a YYYYMMDD version", version);
    if read_stored(root).await.is_some_and(|stored| stored.as_str() >= version) {
        return Ok(());
    }

    tokio::fs::create_dir_all(root).await.with_context(|| format!("Failed to create {}", root.display()))?;
    let path = root.join(FILE_NAME);
    let tmp = root.join(format!("{FILE_NAME}.tmp"));
    let json = serde_json::to_string_pretty(&Stored { newest_started: version.to_string(), updated_at: Utc::now() })?;
    {
        use tokio::io::AsyncWriteExt;
        let mut file = tokio::fs::File::create(&tmp).await.with_context(|| format!("Failed to create {}", tmp.display()))?;
        file.write_all(json.as_bytes()).await.with_context(|| format!("Failed to write {}", tmp.display()))?;
        file.sync_all().await.with_context(|| format!("Failed to fsync {}", tmp.display()))?;
    }
    tokio::fs::rename(&tmp, &path).await.with_context(|| format!("Failed to save {}", path.display()))?;
    if let Ok(dir) = tokio::fs::File::open(root).await
        && let Err(e) = dir.sync_all().await
    {
        debug!("⚠️ Could not fsync {}: {:#}", root.display(), e);
    }
    info!("📌 Recorded Discogs version {} as the newest one started", version);
    Ok(())
}

#[cfg(test)]
#[path = "tests/high_water_tests.rs"]
mod tests;
