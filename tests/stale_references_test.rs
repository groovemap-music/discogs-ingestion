//! Guards against leftovers from the repo split creeping back into the source tree.

use std::fs;
use std::path::Path;

/// Directories under `src` that are exempt, with the reason. Currently only the vendored
/// media conformance suite, which is copied verbatim from the design repository and must
/// never be edited to match this code.
const ALLOWLIST: &[(&str, &str)] = &[("src/discogs/tests/fixtures/media", "vendored conformance suite, carried verbatim")];

const FORBIDDEN: &[&str] = &["musicbrainz", "discogs_downloader.rs", "--source", "list_s3_files"];

fn scan(dir: &Path, root: &Path, hits: &mut Vec<String>) {
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let rel = path.strip_prefix(root).unwrap().to_string_lossy().replace('\\', "/");
        if ALLOWLIST.iter().any(|(allowed, _)| rel.starts_with(allowed)) {
            continue;
        }
        if path.is_dir() {
            scan(&path, root, hits);
        } else if let Ok(text) = fs::read_to_string(&path) {
            let lower = text.to_lowercase();
            for needle in FORBIDDEN {
                for (n, line) in lower.lines().enumerate() {
                    if line.contains(&needle.to_lowercase()) {
                        hits.push(format!("{rel}:{}: {needle}", n + 1));
                    }
                }
            }
        }
    }
}

#[test]
fn src_has_no_references_to_the_split_off_producer_or_removed_names() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut hits = Vec::new();
    scan(&root.join("src"), root, &mut hits);
    // The forbidden terms are spelled out in this file, which lives outside `src`.
    assert!(hits.is_empty(), "stale references in src:\n{}", hits.join("\n"));
}
