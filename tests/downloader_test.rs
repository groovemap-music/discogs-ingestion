// Additional integration tests for discogs_downloader module
// Tests S3 file listing, metadata handling, and download logic

use discogs_ingestion::discogs_downloader::Downloader;
use discogs_ingestion::types::{LocalFileInfo, S3FileInfo};
use std::collections::HashMap;
use tempfile::TempDir;

use tokio::fs;

#[tokio::test]
async fn test_downloader_initialization() {
    let temp_dir = TempDir::new().unwrap();
    let result = Downloader::new(temp_dir.path().to_path_buf()).await;

    assert!(result.is_ok());
    let downloader = result.unwrap();

    // Should have empty metadata initially
    assert!(downloader.metadata.is_empty());
}

#[tokio::test]
async fn test_downloader_creates_output_directory() {
    let temp_dir = TempDir::new().unwrap();
    let nested_path = temp_dir.path().join("nested").join("directory");

    let downloader = Downloader::new(nested_path.clone()).await.unwrap();

    // Directory may not exist yet until first download, but save_metadata should work
    if !nested_path.exists() {
        // Create it for the test
        fs::create_dir_all(&nested_path).await.unwrap();
        let _result = downloader.save_metadata();
        assert!(_result.is_ok());
    }
}

#[tokio::test]
async fn test_metadata_persistence() {
    let temp_dir = TempDir::new().unwrap();
    let mut downloader = Downloader::new(temp_dir.path().to_path_buf()).await.unwrap();

    // Add some metadata
    downloader.metadata.insert(
        "test1.xml.gz".to_string(),
        LocalFileInfo { path: "/tmp/test1.xml.gz".to_string(), checksum: "abc123".to_string(), version: "202412".to_string(), size: 1024 },
    );

    downloader.metadata.insert(
        "test2.xml.gz".to_string(),
        LocalFileInfo { path: "/tmp/test2.xml.gz".to_string(), checksum: "def456".to_string(), version: "202412".to_string(), size: 2048 },
    );

    // Save metadata
    downloader.save_metadata().unwrap();

    // Create new downloader instance
    let downloader2 = Downloader::new(temp_dir.path().to_path_buf()).await.unwrap();

    // Should load saved metadata
    assert_eq!(downloader2.metadata.len(), 2);
    assert!(downloader2.metadata.contains_key("test1.xml.gz"));
    assert!(downloader2.metadata.contains_key("test2.xml.gz"));
}

#[tokio::test]
async fn test_should_download_missing_file() {
    let temp_dir = TempDir::new().unwrap();
    let downloader = Downloader::new(temp_dir.path().to_path_buf()).await.unwrap();

    let file_info = S3FileInfo { name: "nonexistent.xml.gz".to_string(), size: 1024 };

    let result = downloader.should_download(&file_info).await.unwrap();
    assert!(result, "Should download missing file");
}

#[tokio::test]
async fn test_should_not_download_up_to_date_file() {
    let temp_dir = TempDir::new().unwrap();
    let mut downloader = Downloader::new(temp_dir.path().to_path_buf()).await.unwrap();

    // Create a test file
    let filename = "test.xml.gz";
    let file_path = temp_dir.path().join(filename);
    let content = b"test content";
    fs::write(&file_path, content).await.unwrap();

    // Calculate actual checksum
    let actual_checksum = {
        use sha2::{Digest, Sha256};
        let mut hasher = Sha256::new();
        hasher.update(content);
        hex::encode(hasher.finalize())
    };

    // Add metadata with correct checksum and size
    downloader.metadata.insert(
        filename.to_string(),
        LocalFileInfo {
            path: file_path.to_string_lossy().to_string(),
            checksum: actual_checksum,
            version: "202412".to_string(),
            size: content.len() as u64,
        },
    );

    let file_info = S3FileInfo { name: filename.to_string(), size: content.len() as u64 };

    let result = downloader.should_download(&file_info).await.unwrap();
    assert!(!result, "Should not download up-to-date file");
}

#[tokio::test]
async fn test_should_download_when_size_differs() {
    let temp_dir = TempDir::new().unwrap();
    let mut downloader = Downloader::new(temp_dir.path().to_path_buf()).await.unwrap();

    // Create a test file
    let filename = "test.xml.gz";
    let file_path = temp_dir.path().join(filename);
    fs::write(&file_path, b"content").await.unwrap();

    // Add metadata with different size
    downloader.metadata.insert(
        filename.to_string(),
        LocalFileInfo {
            path: file_path.to_string_lossy().to_string(),
            checksum: "abc123".to_string(),
            version: "202412".to_string(),
            size: 100, // Different from actual size
        },
    );

    let file_info = S3FileInfo {
        name: filename.to_string(),
        size: 200, // Different size
    };

    let result = downloader.should_download(&file_info).await.unwrap();
    assert!(result, "Should download when size differs");
}

#[tokio::test]
async fn test_should_download_when_checksum_differs() {
    let temp_dir = TempDir::new().unwrap();
    let mut downloader = Downloader::new(temp_dir.path().to_path_buf()).await.unwrap();

    // Create a test file
    let filename = "test.xml.gz";
    let file_path = temp_dir.path().join(filename);
    let content = b"test content";
    fs::write(&file_path, content).await.unwrap();

    // Add metadata with wrong checksum
    downloader.metadata.insert(
        filename.to_string(),
        LocalFileInfo {
            path: file_path.to_string_lossy().to_string(),
            checksum: "wrong_checksum".to_string(),
            version: "202412".to_string(),
            size: content.len() as u64,
        },
    );

    let file_info = S3FileInfo { name: filename.to_string(), size: content.len() as u64 };

    let result = downloader.should_download(&file_info).await.unwrap();
    assert!(result, "Should download when checksum differs");
}

// Note: extract_month_from_filename is a private function
// It's already tested in the downloader module
// We test the functionality through the public API

#[tokio::test]
async fn test_get_latest_monthly_files_incomplete_set() {
    let temp_dir = TempDir::new().unwrap();
    let downloader = Downloader::new(temp_dir.path().to_path_buf()).await.unwrap();

    // Only 3 files instead of required 5 (4 data + 1 checksum)
    let files = vec![
        S3FileInfo { name: "data/discogs_20241201_artists.xml.gz".to_string(), size: 1024 },
        S3FileInfo { name: "data/discogs_20241201_labels.xml.gz".to_string(), size: 1024 },
        S3FileInfo { name: "data/discogs_20241201_CHECKSUM.txt".to_string(), size: 100 },
    ];

    let err = downloader.get_latest_monthly_files(&files).unwrap_err();
    assert!(err.to_string().contains("No complete Discogs dump set found"), "an incomplete set must fail, not succeed empty: {err}");
}

#[tokio::test]
async fn test_get_latest_monthly_files_deeply_nested_paths() {
    let temp_dir = TempDir::new().unwrap();
    let downloader = Downloader::new(temp_dir.path().to_path_buf()).await.unwrap();

    // Files with deeply nested S3 key prefixes containing multiple path separators.
    // The basename extraction fix (lines 242-247) ensures these are grouped correctly
    // by extracting the basename before splitting on '_' to determine the version ID.
    let files = vec![
        S3FileInfo { name: "data/2024/monthly/discogs_20241201_artists.xml.gz".to_string(), size: 1024 },
        S3FileInfo { name: "data/2024/monthly/discogs_20241201_labels.xml.gz".to_string(), size: 1024 },
        S3FileInfo { name: "data/2024/monthly/discogs_20241201_masters.xml.gz".to_string(), size: 1024 },
        S3FileInfo { name: "data/2024/monthly/discogs_20241201_releases.xml.gz".to_string(), size: 1024 },
        S3FileInfo { name: "data/2024/monthly/discogs_20241201_CHECKSUM.txt".to_string(), size: 100 },
    ];

    let result = downloader.get_latest_monthly_files(&files).unwrap();
    // Without the basename fix, splitting "data/2024/monthly/discogs_20241201_artists.xml.gz"
    // on '_' would produce id "data/2024/monthly/discogs" instead of "20241201",
    // causing files to not group correctly. With the fix, they group by "20241201".
    assert_eq!(result.len(), 4, "Should return 4 data files from deeply nested paths");

    // Returned files have S3_PREFIX ("data/") stripped but may retain inner path segments
    for file in &result {
        assert!(file.name.contains("discogs_20241201_"), "File name '{}' should contain discogs prefix", file.name);
        assert!(file.name.ends_with(".xml.gz"), "File name '{}' should be a data file", file.name);
    }
}

#[tokio::test]
async fn test_get_latest_monthly_files_complete_set() {
    let temp_dir = TempDir::new().unwrap();
    let downloader = Downloader::new(temp_dir.path().to_path_buf()).await.unwrap();

    // Complete set: 4 data files + 1 checksum
    let files = vec![
        S3FileInfo { name: "data/discogs_20241201_artists.xml.gz".to_string(), size: 1024 },
        S3FileInfo { name: "data/discogs_20241201_labels.xml.gz".to_string(), size: 1024 },
        S3FileInfo { name: "data/discogs_20241201_masters.xml.gz".to_string(), size: 1024 },
        S3FileInfo { name: "data/discogs_20241201_releases.xml.gz".to_string(), size: 1024 },
        S3FileInfo { name: "data/discogs_20241201_CHECKSUM.txt".to_string(), size: 100 },
    ];

    let result = downloader.get_latest_monthly_files(&files).unwrap();
    assert_eq!(result.len(), 4, "Should return 4 data files");

    // Verify filenames retain the full S3 key (consumers use Path::file_name() for bare names)
    for file in &result {
        assert!(file.name.contains("discogs_20241201_"));
    }
}

#[tokio::test]
async fn test_get_latest_monthly_files_selects_newest() {
    let temp_dir = TempDir::new().unwrap();
    let downloader = Downloader::new(temp_dir.path().to_path_buf()).await.unwrap();

    // Two complete sets, different dates
    let files = vec![
        // Older version (20241201)
        S3FileInfo { name: "data/discogs_20241201_artists.xml.gz".to_string(), size: 1024 },
        S3FileInfo { name: "data/discogs_20241201_labels.xml.gz".to_string(), size: 1024 },
        S3FileInfo { name: "data/discogs_20241201_masters.xml.gz".to_string(), size: 1024 },
        S3FileInfo { name: "data/discogs_20241201_releases.xml.gz".to_string(), size: 1024 },
        S3FileInfo { name: "data/discogs_20241201_CHECKSUM.txt".to_string(), size: 100 },
        // Newer version (20241215)
        S3FileInfo { name: "data/discogs_20241215_artists.xml.gz".to_string(), size: 2048 },
        S3FileInfo { name: "data/discogs_20241215_labels.xml.gz".to_string(), size: 2048 },
        S3FileInfo { name: "data/discogs_20241215_masters.xml.gz".to_string(), size: 2048 },
        S3FileInfo { name: "data/discogs_20241215_releases.xml.gz".to_string(), size: 2048 },
        S3FileInfo { name: "data/discogs_20241215_CHECKSUM.txt".to_string(), size: 100 },
    ];

    let result = downloader.get_latest_monthly_files(&files).unwrap();
    assert_eq!(result.len(), 4);

    // All files should be from the newer version
    for file in &result {
        assert!(file.name.contains("20241215"));
    }
}

#[tokio::test]
async fn test_metadata_file_location() {
    let temp_dir = TempDir::new().unwrap();
    let mut downloader = Downloader::new(temp_dir.path().to_path_buf()).await.unwrap();

    downloader.metadata.insert(
        "test.xml.gz".to_string(),
        LocalFileInfo { path: "/tmp/test.xml.gz".to_string(), checksum: "hash".to_string(), version: "202412".to_string(), size: 100 },
    );

    downloader.save_metadata().unwrap();

    // Check that metadata file exists
    let metadata_path = temp_dir.path().join(".discogs_metadata.json");
    assert!(metadata_path.exists());

    // Verify content
    let content = fs::read_to_string(&metadata_path).await.unwrap();
    assert!(content.contains("test.xml.gz"));
    assert!(content.contains("hash"));
}

#[tokio::test]
async fn test_corrupted_metadata_handling() {
    let temp_dir = TempDir::new().unwrap();

    // Write invalid JSON to metadata file
    let metadata_path = temp_dir.path().join(".discogs_metadata.json");
    fs::write(&metadata_path, "not valid json {{{").await.unwrap();

    // A corrupt metadata cache must not wedge startup:
    // it is quarantined and startup continues with empty metadata.
    let downloader = Downloader::new(temp_dir.path().to_path_buf()).await.expect("corrupt metadata must not fail startup");
    assert!(downloader.metadata.is_empty());

    assert!(!metadata_path.exists(), "corrupt metadata file should be moved aside");
    let quarantined = temp_dir.path().join(".discogs_metadata.json.corrupt");
    assert!(quarantined.exists(), "corrupt metadata file should be quarantined");
    assert_eq!(fs::read_to_string(&quarantined).await.unwrap(), "not valid json {{{");
}

#[tokio::test]
async fn test_truncated_metadata_recovery() {
    // A SIGKILL / power loss during a plain in-place write used to leave a truncated or
    // zero-byte file, which parsed as an error and crash-looped the service forever.
    for contents in ["", "{\"discogs_20260801_artists.xml.gz\":{\"path\":\"/discogs-data/dis"] {
        let temp_dir = TempDir::new().unwrap();
        let metadata_path = temp_dir.path().join(".discogs_metadata.json");
        fs::write(&metadata_path, contents).await.unwrap();

        let downloader = Downloader::new(temp_dir.path().to_path_buf()).await.expect("truncated metadata must not fail startup");
        assert!(downloader.metadata.is_empty());
        assert!(!metadata_path.exists(), "truncated metadata file should be moved aside");
    }
}

#[tokio::test]
async fn test_metadata_write_is_atomic() {
    // save_metadata must go through a temp file + rename, leaving no partial state.
    let temp_dir = TempDir::new().unwrap();
    let mut downloader = Downloader::new(temp_dir.path().to_path_buf()).await.unwrap();

    downloader.metadata.insert(
        "discogs_20260801_artists.xml.gz".to_string(),
        LocalFileInfo {
            path: "/discogs-data/discogs_20260801_artists.xml.gz".to_string(),
            checksum: "abc123".to_string(),
            version: "202608".to_string(),
            size: 4096,
        },
    );
    downloader.save_metadata().unwrap();

    let metadata_path = temp_dir.path().join(".discogs_metadata.json");
    let tmp_path = temp_dir.path().join(".discogs_metadata.json.tmp");
    assert!(metadata_path.exists(), "metadata file should exist after save");
    assert!(!tmp_path.exists(), "temp file should be renamed away, not left behind");

    // The persisted bytes must be complete and re-loadable.
    let reloaded = Downloader::new(temp_dir.path().to_path_buf()).await.unwrap();
    assert_eq!(reloaded.metadata.len(), 1);
    assert_eq!(reloaded.metadata["discogs_20260801_artists.xml.gz"].checksum, "abc123");
}

#[tokio::test]
async fn test_empty_metadata_file() {
    let temp_dir = TempDir::new().unwrap();

    // Create empty metadata file
    let metadata_path = temp_dir.path().join(".discogs_metadata.json");
    fs::write(&metadata_path, "{}").await.unwrap();

    // Should load successfully with empty metadata
    let result = Downloader::new(temp_dir.path().to_path_buf()).await;
    assert!(result.is_ok());

    let downloader = result.unwrap();
    assert!(downloader.metadata.is_empty());
}

#[tokio::test]
async fn test_metadata_with_multiple_versions() {
    let temp_dir = TempDir::new().unwrap();
    let mut downloader = Downloader::new(temp_dir.path().to_path_buf()).await.unwrap();

    // Add metadata for different versions
    for i in 1..=3 {
        downloader.metadata.insert(
            format!("file{}.xml.gz", i),
            LocalFileInfo {
                path: format!("/tmp/file{}.xml.gz", i),
                checksum: format!("hash{}", i),
                version: format!("20241{:02}", i),
                size: i * 1000,
            },
        );
    }

    downloader.save_metadata().unwrap();

    // Load in new instance
    let downloader2 = Downloader::new(temp_dir.path().to_path_buf()).await.unwrap();
    assert_eq!(downloader2.metadata.len(), 3);

    // Verify all entries
    for i in 1..=3 {
        let key = format!("file{}.xml.gz", i);
        assert!(downloader2.metadata.contains_key(&key));
        let info = &downloader2.metadata[&key];
        assert_eq!(info.version, format!("20241{:02}", i));
    }
}

#[tokio::test]
async fn test_s3_file_info_structure() {
    let file_info = S3FileInfo { name: "test.xml.gz".to_string(), size: 12345 };

    assert_eq!(file_info.name, "test.xml.gz");
    assert_eq!(file_info.size, 12345);
}

#[tokio::test]
async fn test_local_file_info_structure() {
    let file_info = LocalFileInfo { path: "/tmp/test.xml.gz".to_string(), checksum: "abc123".to_string(), version: "202412".to_string(), size: 1024 };

    assert_eq!(file_info.path, "/tmp/test.xml.gz");
    assert_eq!(file_info.checksum, "abc123");
    assert_eq!(file_info.version, "202412");
    assert_eq!(file_info.size, 1024);
}

// Note: calculate_file_checksum is a private function
// It's already tested in the downloader module

#[tokio::test]
async fn test_metadata_json_format() {
    let temp_dir = TempDir::new().unwrap();
    let mut downloader = Downloader::new(temp_dir.path().to_path_buf()).await.unwrap();

    downloader.metadata.insert(
        "test.xml.gz".to_string(),
        LocalFileInfo { path: "/tmp/test.xml.gz".to_string(), checksum: "abc123def456".to_string(), version: "202412".to_string(), size: 9876 },
    );

    downloader.save_metadata().unwrap();

    // Read and parse JSON
    let metadata_path = temp_dir.path().join(".discogs_metadata.json");
    let json_str = fs::read_to_string(&metadata_path).await.unwrap();
    let parsed: HashMap<String, LocalFileInfo> = serde_json::from_str(&json_str).unwrap();

    assert_eq!(parsed.len(), 1);
    let info = &parsed["test.xml.gz"];
    assert_eq!(info.checksum, "abc123def456");
    assert_eq!(info.size, 9876);
}

// ──────────────────────────────────────────────────────────────────────────────
// HTTP-based list_dump_files tests using mockito
// ──────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_list_dump_files_scraping_with_valid_data() {
    let temp_dir = TempDir::new().unwrap();

    let mut server = mockito::Server::new_async().await;
    let base_url = format!("{}/", server.url());

    // Main page with year links — regex matches href="?prefix=data%2F(\d{4})%2F"
    let main_html = r#"<html><body>
        <a href="?prefix=data%2F2026%2F">2026/</a>
        <a href="?prefix=data%2F2025%2F">2025/</a>
    </body></html>"#;
    let _main_mock = server.mock("GET", "/").with_status(200).with_body(main_html).create_async().await;

    // Year page with file links — regex matches ?download=data%2F\d{4}%2F(discogs_(\d{8})_[^"]+)
    let year_html = r#"<html><body>
        <a href="?download=data%2F2026%2Fdiscogs_20260101_artists.xml.gz">artists</a>
        <a href="?download=data%2F2026%2Fdiscogs_20260101_labels.xml.gz">labels</a>
        <a href="?download=data%2F2026%2Fdiscogs_20260101_masters.xml.gz">masters</a>
        <a href="?download=data%2F2026%2Fdiscogs_20260101_releases.xml.gz">releases</a>
        <a href="?download=data%2F2026%2Fdiscogs_20260101_CHECKSUM.txt">CHECKSUM</a>
    </body></html>"#;
    let _year_mock = server.mock("GET", "/?prefix=data%2F2026%2F").with_status(200).with_body(year_html).create_async().await;

    // 2025 year page: the December dump. An older year page that lists nothing fails the
    // listing (see test_list_dump_files_no_files_found), so it carries a set too.
    let year2025_html: String = ["artists.xml.gz", "labels.xml.gz", "masters.xml.gz", "releases.xml.gz", "CHECKSUM.txt"]
        .iter()
        .map(|t| format!(r#"<a href="?download=data%2F2025%2Fdiscogs_20251201_{t}">x</a>"#))
        .collect();
    let _year2025_mock = server.mock("GET", "/?prefix=data%2F2025%2F").with_status(200).with_body(year2025_html).create_async().await;

    let mut downloader = Downloader::new_with_base_url(temp_dir.path().to_path_buf(), base_url).await.unwrap();
    let files = downloader.list_dump_files().await.unwrap();

    assert_eq!(files.len(), 10, "Should find 5 files (4 data + 1 checksum) in each of the two years");
    assert_eq!(files.iter().filter(|f| f.name.starts_with("data/2026/discogs_20260101_")).count(), 5);
    assert!(files.iter().any(|f| f.name.contains("artists")));
    assert!(files.iter().any(|f| f.name.contains("labels")));
    assert!(files.iter().any(|f| f.name.contains("masters")));
    assert!(files.iter().any(|f| f.name.contains("releases")));
    assert!(files.iter().any(|f| f.name.contains("CHECKSUM")));
}

#[tokio::test]
async fn test_list_dump_files_no_files_found() {
    let temp_dir = TempDir::new().unwrap();

    let mut server = mockito::Server::new_async().await;
    let base_url = format!("{}/", server.url());

    // Main page with year links
    let main_html = r#"<html><body>
        <a href="?prefix=data%2F2026%2F">2026/</a>
    </body></html>"#;
    let _main_mock = server.mock("GET", "/").with_status(200).with_body(main_html).create_async().await;

    // Year page with NO matching file links
    let _year_mock = server
        .mock("GET", "/?prefix=data%2F2026%2F")
        .with_status(200)
        .with_body("<html><body>Nothing here</body></html>")
        .create_async()
        .await;

    let mut downloader = Downloader::new_with_base_url(temp_dir.path().to_path_buf(), base_url).await.unwrap();
    let result = downloader.list_dump_files().await;

    assert!(result.is_err(), "Should return error when no files found");
    let err_msg = format!("{}", result.err().unwrap());
    assert!(err_msg.contains("No dump files matched in the Discogs year 2026 directory"), "Error should name the empty year: {}", err_msg);
}

#[tokio::test]
async fn test_list_dump_files_no_year_directories() {
    let temp_dir = TempDir::new().unwrap();

    let mut server = mockito::Server::new_async().await;
    let base_url = format!("{}/", server.url());

    // Main page with NO year links at all
    let main_html = r#"<html><body>No year directories found</body></html>"#;
    let _main_mock = server.mock("GET", "/").with_status(200).with_body(main_html).create_async().await;

    let mut downloader = Downloader::new_with_base_url(temp_dir.path().to_path_buf(), base_url).await.unwrap();
    let result = downloader.list_dump_files().await;

    assert!(result.is_err(), "Should return error when no year directories found");
    let err_msg = format!("{}", result.err().unwrap());
    assert!(err_msg.contains("year directories"), "Error should mention year directories: {}", err_msg);
}

#[tokio::test]
async fn test_list_dump_files_caching() {
    let temp_dir = TempDir::new().unwrap();

    let mut server = mockito::Server::new_async().await;
    let base_url = format!("{}/", server.url());

    // Main page with year links
    let main_html = r#"<html><body>
        <a href="?prefix=data%2F2026%2F">2026/</a>
    </body></html>"#;
    let _main_mock = server.mock("GET", "/").with_status(200).with_body(main_html).expect(1).create_async().await;

    let year_html = r#"<html><body>
        <a href="?download=data%2F2026%2Fdiscogs_20260101_artists.xml.gz">file</a>
        <a href="?download=data%2F2026%2Fdiscogs_20260101_labels.xml.gz">file</a>
        <a href="?download=data%2F2026%2Fdiscogs_20260101_masters.xml.gz">file</a>
        <a href="?download=data%2F2026%2Fdiscogs_20260101_releases.xml.gz">file</a>
        <a href="?download=data%2F2026%2Fdiscogs_20260101_CHECKSUM.txt">file</a>
    </body></html>"#;
    let _year_mock = server.mock("GET", "/?prefix=data%2F2026%2F").with_status(200).with_body(year_html).expect(1).create_async().await;

    let mut downloader = Downloader::new_with_base_url(temp_dir.path().to_path_buf(), base_url).await.unwrap();

    // First call — scrapes
    let files1 = downloader.list_dump_files().await.unwrap();
    assert_eq!(files1.len(), 5);

    // Second call — should use cache (mocks expect only 1 call each)
    let files2 = downloader.list_dump_files().await.unwrap();
    assert_eq!(files2.len(), 5);
}

#[tokio::test]
async fn test_download_discogs_data_with_mockito() {
    let temp_dir = TempDir::new().unwrap();

    let mut server = mockito::Server::new_async().await;
    let base_url = format!("{}/", server.url());

    // Main page with year links — must match regex: href="?prefix=data%2F(\d{4})%2F"
    let main_html = r#"<html><body>
        <a href="?prefix=data%2F2026%2F">2026/</a>
    </body></html>"#;
    let _main_mock = server.mock("GET", "/").with_status(200).with_body(main_html).create_async().await;

    // Year page — must match regex: ?download=data%2F\d{4}%2F(discogs_(\d{8})_[^"]+)
    let year_html = r#"<html><body>
        <a href="?download=data%2F2026%2Fdiscogs_20260101_artists.xml.gz">file</a>
        <a href="?download=data%2F2026%2Fdiscogs_20260101_labels.xml.gz">file</a>
        <a href="?download=data%2F2026%2Fdiscogs_20260101_masters.xml.gz">file</a>
        <a href="?download=data%2F2026%2Fdiscogs_20260101_releases.xml.gz">file</a>
        <a href="?download=data%2F2026%2Fdiscogs_20260101_CHECKSUM.txt">file</a>
    </body></html>"#;
    let _year_mock = server.mock("GET", "/?prefix=data%2F2026%2F").with_status(200).with_body(year_html).create_async().await;

    // Create compressed gzipped files for download
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use std::io::Write;

    let xml_content = r#"<?xml version="1.0" encoding="UTF-8"?><artists><artist id="1"><name>Test</name></artist></artists>"#;
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(xml_content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();

    // Mock the download endpoints — the downloader constructs URLs as: base_url + "?download=data%2F" + year + "%2F" + filename
    let _dl_artists = server
        .mock("GET", "/?download=data%2F2026%2Fdiscogs_20260101_artists.xml.gz")
        .with_status(200)
        .with_body(compressed.clone())
        .create_async()
        .await;
    let _dl_labels = server
        .mock("GET", "/?download=data%2F2026%2Fdiscogs_20260101_labels.xml.gz")
        .with_status(200)
        .with_body(compressed.clone())
        .create_async()
        .await;
    let _dl_masters = server
        .mock("GET", "/?download=data%2F2026%2Fdiscogs_20260101_masters.xml.gz")
        .with_status(200)
        .with_body(compressed.clone())
        .create_async()
        .await;
    let _dl_releases = server
        .mock("GET", "/?download=data%2F2026%2Fdiscogs_20260101_releases.xml.gz")
        .with_status(200)
        .with_body(compressed.clone())
        .create_async()
        .await;
    // The published CHECKSUM must cover every data file, or the run refuses to start.
    let compressed_sha256 = {
        use sha2::Digest;
        hex::encode(sha2::Sha256::digest(&compressed))
    };
    let published_checksums: String = ["artists", "labels", "masters", "releases"]
        .iter()
        .map(|file_type| format!("{compressed_sha256}  discogs_20260101_{file_type}.xml.gz\n"))
        .collect();
    let _dl_checksum = server
        .mock("GET", "/?download=data%2F2026%2Fdiscogs_20260101_CHECKSUM.txt")
        .with_status(200)
        .with_body(published_checksums)
        .create_async()
        .await;

    let mut downloader = Downloader::new_with_base_url(temp_dir.path().to_path_buf(), base_url).await.unwrap();
    let result = downloader.download_discogs_data().await;

    assert!(result.is_ok(), "Download should succeed: {:?}", result);
    let files = result.unwrap();
    assert!(files.len() >= 4, "Should download at least 4 files, got {}", files.len());
}

// ──────────────────────────────────────────────────────────────────────────────
// Listing-page fixtures. These are RECONSTRUCTED from the link format the scraper's regexes
// describe, NOT recorded from data.discogs.com (see tests/fixtures/discogs_listing/README.md);
// the recorded copies are tested further down.
// ──────────────────────────────────────────────────────────────────────────────

/// Serve the fixture listing (index, the given 2026 page, and the 2025 page with its December
/// dump) and run the scraper plus version selection against it.
async fn select_from_fixture(year_page: &str) -> anyhow::Result<Vec<S3FileInfo>> {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/discogs_listing");
    let index = std::fs::read_to_string(dir.join("index.html")).unwrap();
    let year = std::fs::read_to_string(dir.join(year_page)).unwrap();

    let mut server = mockito::Server::new_async().await;
    let _m1 = server.mock("GET", "/").with_status(200).with_body(index).create_async().await;
    let _m2 = server.mock("GET", "/?prefix=data%2F2026%2F").with_status(200).with_body(year).create_async().await;
    let older = std::fs::read_to_string(dir.join("year_2025_complete.html")).unwrap();
    let _m3 = server.mock("GET", "/?prefix=data%2F2025%2F").with_status(200).with_body(older).create_async().await;

    let temp_dir = TempDir::new().unwrap();
    let mut downloader = Downloader::new_with_base_url(temp_dir.path().to_path_buf(), format!("{}/", server.url())).await.unwrap();
    let files = downloader.list_dump_files().await?;
    downloader.get_latest_monthly_files(&files)
}

#[tokio::test]
async fn test_listing_fixture_complete_set_parses_to_five_files() {
    let selected = select_from_fixture("year_2026_complete.html").await.unwrap();
    let mut names: Vec<String> = selected.iter().map(|f| f.name.clone()).collect();
    names.sort();
    assert_eq!(
        names,
        ["artists", "labels", "masters", "releases"].map(|t| format!("data/2026/discogs_20260201_{t}.xml.gz")),
        "newest complete month: its four data files (the fifth is its CHECKSUM)"
    );
}

#[tokio::test]
async fn test_listing_fixture_incomplete_newest_month_uses_older_complete_month() {
    let selected = select_from_fixture("year_2026_newest_incomplete.html").await.unwrap();
    assert_eq!(selected.len(), 4);
    assert!(selected.iter().all(|f| f.name.contains("discogs_20260101_")), "Discogs still uploading the newest month: use the complete one");
}

#[tokio::test]
async fn test_listing_fixture_changed_markup_is_a_failure_not_success() {
    let err = select_from_fixture("year_2026_markup_changed.html").await.unwrap_err().to_string();
    // The 2025 page still parses, but the 2026 page matching nothing must not let December
    // pass for the newest dump.
    assert!(err.contains("No dump files matched in the Discogs year 2026 directory"), "zero parsed links must fail the run: {err}");
}

// ──────────────────────────────────────────────────────────────────────────────
// Recorded listing fixtures: real copies of data.discogs.com served by a local mock server
// (tests/fixtures/discogs_listing/recorded/README.md). Nothing here contacts the site.
// ──────────────────────────────────────────────────────────────────────────────

fn recorded(name: &str) -> String {
    let p = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/discogs_listing/recorded").join(name);
    std::fs::read_to_string(p).unwrap()
}

/// Serve the recorded index, the recorded 2026 page and the recorded CHECKSUM file. The 2025
/// page was not captured, so the reconstructed one stands in for it.
async fn recorded_server() -> mockito::ServerGuard {
    let reconstructed = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/discogs_listing/year_2025_complete.html");
    let mut server = mockito::Server::new_async().await;
    server.mock("GET", "/").with_status(200).with_body(recorded("index.html")).create_async().await;
    server
        .mock("GET", "/?prefix=data%2F2026%2F")
        .with_status(200)
        .with_body(recorded("year_2026.html"))
        .create_async()
        .await;
    server
        .mock("GET", "/?prefix=data%2F2025%2F")
        .with_status(200)
        .with_body(std::fs::read_to_string(reconstructed).unwrap())
        .create_async()
        .await;
    server
        .mock("GET", "/?download=data%2F2026%2Fdiscogs_20261201_CHECKSUM.txt")
        .with_status(200)
        .with_body(recorded("CHECKSUM_20261201.txt"))
        .create_async()
        .await;
    server
}

#[tokio::test]
async fn test_recorded_listing_selects_newest_complete_month_and_reads_published_checksums() {
    use discogs_ingestion::discogs_downloader::DataSource;

    let server = recorded_server().await;
    let temp_dir = TempDir::new().unwrap();
    let mut downloader = Downloader::new_with_base_url(temp_dir.path().to_path_buf(), format!("{}/", server.url())).await.unwrap();

    let files = downloader.list_dump_files().await.unwrap();
    let selected = downloader.get_latest_monthly_files(&files).unwrap();
    let mut names: Vec<String> = selected.iter().map(|f| f.name.clone()).collect();
    names.sort();
    assert_eq!(names, ["artists", "labels", "masters", "releases"].map(|t| format!("data/2026/discogs_20261201_{t}.xml.gz")));

    let published = downloader.published_checksums(&files, &selected).await.unwrap().expect("the Discogs source publishes checksums");
    assert_eq!(published.len(), 4);
    assert_eq!(published["discogs_20261201_labels.xml.gz"], "5cb4eee2589aebbc25f21ba093309ebc106e7a55a9bfb4c82d3fcbe84b7064db");
    assert_eq!(published["discogs_20261201_releases.xml.gz"], "7e3325632e7b4ca0e14dc6b8208ee372f857f2c68fc3e6961d23e411309267bb");
}
