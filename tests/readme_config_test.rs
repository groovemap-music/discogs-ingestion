//! Every environment variable the service reads must be documented in the README.

use regex::Regex;
use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

fn rust_sources(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).expect("read source dir") {
        let path = entry.expect("dir entry").path();
        if path.is_dir() {
            if path.file_name().is_some_and(|n| n == "tests") {
                continue;
            }
            rust_sources(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") && !path.file_name().unwrap().to_string_lossy().ends_with("_tests.rs") {
            out.push(path);
        }
    }
}

/// Environment variable names the production code reads.
fn variables_read_by_code() -> BTreeSet<String> {
    let patterns = [
        r#"env::var\(\s*"([A-Z][A-Z0-9_]*)""#,          // std::env::var("X")
        r#"\benv\s*=\s*"([A-Z][A-Z0-9_]*)""#,           // #[clap(env = "X")]
        r#"_ENV\s*:\s*&str\s*=\s*"([A-Z][A-Z0-9_]*)""#, // const X_ENV: &str = "X"
        r#"read_secret\(\s*"([A-Z][A-Z0-9_]*)""#,       // read_secret("X", ..)
        r#""(OTEL_[A-Z0-9_]+)""#,                       // telemetry key lists and helpers
    ]
    .map(|p| Regex::new(p).expect("valid regex"));

    let mut files = Vec::new();
    rust_sources(&Path::new(env!("CARGO_MANIFEST_DIR")).join("src"), &mut files);
    let mut found = BTreeSet::new();
    for file in files {
        let text = fs::read_to_string(&file).expect("read source");
        for re in &patterns {
            found.extend(re.captures_iter(&text).map(|c| c[1].to_string()));
        }
    }
    found
}

#[test]
fn scan_finds_known_variables() {
    let vars = variables_read_by_code();
    for known in [
        "PUBLISH_MAX_RECORDS_PER_SEC",
        "RABBITMQ_HOST",
        "RABBITMQ_PASSWORD",
        "FORCE_REPROCESS",
        "DISCOGS_EXCHANGE_PREFIX",
        "OTEL_TRACES_SAMPLER",
    ] {
        assert!(vars.contains(known), "scan missed {known}: {vars:?}");
    }
}

#[test]
fn every_environment_variable_the_code_reads_is_in_the_readme() {
    let readme = include_str!("../README.md");
    let missing: Vec<String> = variables_read_by_code().into_iter().filter(|v| !readme.contains(&format!("`{v}`"))).collect();
    assert!(missing.is_empty(), "environment variables read by the code but missing from the README configuration tables: {missing:?}");
}
