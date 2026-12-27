//! Retention of old Discogs dumps in `DISCOGS_ROOT`.
//!
//! Every monthly version leaves four `discogs_<version>_<type>.xml.gz` files, a
//! `.extraction_status_<version>.json` marker and four entries in `.discogs_metadata.json`.
//! Nothing else removes them, so the data directory grows by one dump a month.
//!
//! After a version is fully complete (every file downloaded and verified, processed, and its
//! marker written as completed) [`prune_old_versions`] keeps the newest `keep` complete versions
//! and deletes the rest. It only ever touches names the downloader itself produces, built from a
//! validated version and the known data types, never a glob, and never anything outside the root.
//! It never deletes the high-water mark ([`super::high_water`]), so deleting a version's marker
//! does not make that version look new to a later check.

use anyhow::{Context, Result};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use tracing::{info, warn};

use crate::state_marker::{PhaseStatus, StateMarker};
use crate::types::{DataType, LocalFileInfo};

const MARKER_PREFIX: &str = ".extraction_status_";
const MARKER_SUFFIX: &str = ".json";
const METADATA_FILE: &str = ".discogs_metadata.json";

/// A file [`prune_old_versions`] removed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Deleted {
    pub path: PathBuf,
    pub size: u64,
}

/// A version is a `YYYYMMDD` date, the second `_`-separated part of a dump file name.
fn is_valid_version(version: &str) -> bool {
    version.len() == 8 && version.bytes().all(|b| b.is_ascii_digit())
}

/// The dump file names the downloader writes for `version`.
fn dump_file_names(version: &str) -> Vec<String> {
    DataType::discogs().iter().map(|t| format!("discogs_{}_{}.xml.gz", version, t.as_str())).collect()
}

/// The versions whose marker file is in `root`, newest first, for those whose marker says the
/// whole extraction completed. Unreadable or incomplete markers are not versions to prune.
async fn complete_versions(root: &Path) -> Result<Vec<String>> {
    let mut versions = Vec::new();
    let mut entries = tokio::fs::read_dir(root).await.with_context(|| format!("Failed to read {}", root.display()))?;
    while let Some(entry) = entries.next_entry().await? {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let Some(version) = name.strip_prefix(MARKER_PREFIX).and_then(|n| n.strip_suffix(MARKER_SUFFIX)) else { continue };
        if !is_valid_version(version) {
            continue;
        }
        let Ok(Some(marker)) = StateMarker::load(&StateMarker::file_path(root, version)).await else { continue };
        if marker.current_version == version
            && marker.summary.overall_status == PhaseStatus::Completed
            && marker.download_phase.status == PhaseStatus::Completed
            && marker.processing_phase.status == PhaseStatus::Completed
        {
            versions.push(version.to_string());
        }
    }
    versions.sort_unstable_by(|a, b| b.cmp(a));
    Ok(versions)
}

/// Delete one regular file, logging its path and size. A missing file is not an error; a
/// symlink or directory is left alone.
async fn delete_file(path: &Path) -> Result<Option<Deleted>> {
    let meta = match tokio::fs::symlink_metadata(path).await {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e).with_context(|| format!("Failed to stat {}", path.display())),
    };
    if !meta.is_file() {
        warn!("⚠️ Not deleting {}: not a regular file", path.display());
        return Ok(None);
    }
    tokio::fs::remove_file(path).await.with_context(|| format!("Failed to delete {}", path.display()))?;
    info!("🗑️ Deleted old Discogs file {} ({} bytes)", path.display(), meta.len());
    Ok(Some(Deleted { path: path.to_path_buf(), size: meta.len() }))
}

/// Drop the metadata entries for `names`, rewriting the file atomically only when one existed.
async fn prune_metadata(root: &Path, names: &[String]) -> Result<()> {
    let path = root.join(METADATA_FILE);
    let Ok(json) = tokio::fs::read_to_string(&path).await else { return Ok(()) };
    let Ok(mut metadata) = serde_json::from_str::<HashMap<String, LocalFileInfo>>(&json) else { return Ok(()) };
    let before = metadata.len();
    for name in names {
        metadata.remove(name);
    }
    if metadata.len() == before {
        return Ok(());
    }
    let tmp = root.join(format!("{METADATA_FILE}.tmp"));
    tokio::fs::write(&tmp, serde_json::to_string_pretty(&metadata)?).await.context("Failed to write metadata temp file")?;
    tokio::fs::rename(&tmp, &path).await.context("Failed to save metadata")?;
    Ok(())
}

/// Keep the newest `keep` complete versions in `root` and delete the older complete ones.
///
/// `current` is the version this run processed. It is never deleted, and nothing is deleted
/// unless it is itself complete, so a half-finished newest version leaves every older dump in
/// place as the rollback. Versions without a completed marker are never touched.
pub async fn prune_old_versions(root: &Path, keep: usize, current: &str) -> Result<Vec<Deleted>> {
    let mut deleted = Vec::new();
    if keep == 0 || !is_valid_version(current) {
        return Ok(deleted);
    }
    let complete = complete_versions(root).await?;
    if !complete.iter().any(|v| v == current) {
        return Ok(deleted);
    }
    for version in complete.iter().skip(keep).filter(|v| v.as_str() != current) {
        let names = dump_file_names(version);
        for name in &names {
            deleted.extend(delete_file(&root.join(name)).await?);
        }
        prune_metadata(root, &names).await?;
        // The marker goes last: if anything above failed, the version still reads as complete
        // and the next run retries.
        deleted.extend(delete_file(&StateMarker::file_path(root, version)).await?);
        info!("🗑️ Discogs version {} removed (keeping the newest {} complete versions)", version, keep);
    }
    Ok(deleted)
}

#[cfg(test)]
#[path = "tests/retention_tests.rs"]
mod tests;
