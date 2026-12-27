//! Never publish an older dump as the current one, and publish nothing for a version already
//! done (re-judge 2026-12-26, F1 and F2).
//!
//! Every scenario runs the real `process_discogs_data` with the real `Downloader` against a
//! mocked Discogs listing, and records what reaches the broker.

use super::*;
use crate::types::{DataMessage, Message};
use chrono::NaiveDate;
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;

const TYPES: [&str; 4] = ["artists", "labels", "masters", "releases"];

// ── What reached the broker ─────────────────────────────────────────────────────────────────

#[derive(Default)]
struct Recorder {
    /// `(type, dump_version)` of every published record.
    records: Mutex<Vec<(String, String)>>,
    /// The version of every `extraction_complete`.
    completions: Mutex<Vec<String>>,
    file_completes: Mutex<Vec<String>>,
}

/// What one run published.
#[derive(Debug, Default)]
struct Published {
    records: Vec<(String, String)>,
    completions: Vec<String>,
    file_completes: Vec<String>,
}

impl Published {
    fn is_empty(&self) -> bool {
        self.records.is_empty() && self.completions.is_empty() && self.file_completes.is_empty()
    }

    /// How many records of `version` were published, over all types.
    fn records_of(&self, version: &str) -> usize {
        self.records.iter().filter(|(_, v)| v == version).count()
    }
}

impl Recorder {
    fn take(&self) -> Published {
        Published {
            records: std::mem::take(&mut *self.records.lock().unwrap()),
            completions: std::mem::take(&mut *self.completions.lock().unwrap()),
            file_completes: std::mem::take(&mut *self.file_completes.lock().unwrap()),
        }
    }
}

struct RecordingPublisher(Arc<Recorder>);

#[async_trait::async_trait]
impl MessagePublisher for RecordingPublisher {
    async fn setup_exchange(&self, _data_type: DataType) -> Result<()> {
        Ok(())
    }

    async fn publish(&self, message: Message, data_type: DataType) -> Result<()> {
        if let Message::Data(record) = message {
            self.0.records.lock().unwrap().push((data_type.to_string(), record.dump_version));
        }
        Ok(())
    }

    async fn publish_batch(&self, messages: Vec<DataMessage>, data_type: DataType) -> Result<()> {
        let mut records = self.0.records.lock().unwrap();
        records.extend(messages.into_iter().map(|record| (data_type.to_string(), record.dump_version)));
        Ok(())
    }

    async fn send_file_complete(&self, _data_type: DataType, file_name: &str, _total: u64, _skipped: u64) -> Result<()> {
        self.0.file_completes.lock().unwrap().push(file_name.to_string());
        Ok(())
    }

    async fn send_extraction_complete(
        &self,
        version: &str,
        _started_at: chrono::DateTime<chrono::Utc>,
        _record_counts: HashMap<String, u64>,
        _skipped_line_counts: HashMap<String, u64>,
        _data_types: &[DataType],
    ) -> Result<()> {
        self.0.completions.lock().unwrap().push(version.to_string());
        Ok(())
    }

    async fn close(&self) -> Result<()> {
        Ok(())
    }
}

struct RecordingFactory(Arc<Recorder>);

#[async_trait::async_trait]
impl crate::runtime::MessageQueueFactory for RecordingFactory {
    async fn create(&self, _url: &str, _exchange_prefix: &str) -> Result<Arc<dyn MessagePublisher>> {
        Ok(Arc::new(RecordingPublisher(self.0.clone())))
    }
}

// ── A mocked data.discogs.com ───────────────────────────────────────────────────────────────

fn gzip(content: &[u8]) -> Vec<u8> {
    use std::io::Write;
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(content).unwrap();
    encoder.finish().unwrap()
}

fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::Digest;
    hex::encode(sha2::Sha256::digest(bytes))
}

/// A dump file of `version` with `count` records, whose content differs per `edition` so a
/// re-upload changes its bytes.
fn dump_body(version: &str, data_type: &str, count: u32, edition: u32) -> Vec<u8> {
    let records: String = (1..=count)
        .map(|id| match data_type {
            "artists" => format!(r#"<artist id="{id}"><name>Artist {id} of {version} edition {edition}</name></artist>"#),
            "labels" => format!(r#"<label id="{id}"><name>Label {id} of {version} edition {edition}</name></label>"#),
            "masters" => format!(r#"<master id="{id}"><title>Master {id} of {version} edition {edition}</title></master>"#),
            _ => format!(r#"<release id="{id}"><title>Release {id} of {version} edition {edition}</title></release>"#),
        })
        .collect();
    gzip(format!("<{data_type}>{records}</{data_type}>").as_bytes())
}

fn file_name(version: &str, data_type: &str) -> String {
    format!("discogs_{version}_{data_type}.xml.gz")
}

/// How a year page answers in one step.
#[derive(Clone, Copy)]
enum YearPage {
    /// Lists every file of every version of that year.
    Normal,
    /// Answers with this HTTP status.
    Status(usize),
    /// Answers 200 with no file links.
    Empty,
    /// Lists every file except this one (`version`, `type`): an upload still in progress.
    Without(&'static str, &'static str),
}

struct MockDiscogs {
    server: mockito::ServerGuard,
    mocks: Vec<mockito::Mock>,
    /// version -> type -> current body.
    dumps: BTreeMap<String, BTreeMap<String, Vec<u8>>>,
    /// Data-file download requests, by file name.
    downloads: Arc<Mutex<HashMap<String, usize>>>,
    checksum_fetches: Arc<AtomicUsize>,
    /// Data files whose download answers HTTP 500 on every attempt.
    broken_downloads: Vec<String>,
}

impl MockDiscogs {
    async fn new() -> Self {
        Self {
            server: mockito::Server::new_async().await,
            mocks: Vec::new(),
            dumps: BTreeMap::new(),
            downloads: Arc::default(),
            checksum_fetches: Arc::default(),
            broken_downloads: Vec::new(),
        }
    }

    fn base_url(&self) -> String {
        format!("{}/", self.server.url())
    }

    /// Publish `version` on Discogs: four files of three records each.
    fn upload(&mut self, version: &str) {
        let files = TYPES.iter().map(|t| (t.to_string(), dump_body(version, t, 3, 1))).collect();
        self.dumps.insert(version.to_string(), files);
    }

    /// Re-upload one file of `version` with different bytes, and its CHECKSUM line with it.
    fn reupload(&mut self, version: &str, data_type: &str) {
        self.dumps.get_mut(version).unwrap().insert(data_type.to_string(), dump_body(version, data_type, 4, 2));
    }

    fn downloads_of(&self, version: &str) -> usize {
        self.downloads.lock().unwrap().iter().filter(|(name, _)| name.contains(version)).map(|(_, n)| n).sum()
    }

    /// Serve the current uploads, with the year pages in `pages` answering differently and the
    /// CHECKSUM of the versions in `failing_checksums` answering 500. Replaces the previous step.
    async fn serve(&mut self, pages: &[(&str, YearPage)], failing_checksums: &[&str]) {
        for mock in self.mocks.drain(..) {
            mock.remove_async().await;
        }

        let mut years: Vec<String> = self.dumps.keys().map(|v| v[..4].to_string()).collect();
        years.dedup();
        let index: String = years.iter().rev().map(|y| format!(r#"<a href="?prefix=data%2F{y}%2F">{y}/</a>"#)).collect();
        self.mocks.push(self.server.mock("GET", "/").with_status(200).with_body(index).create_async().await);

        for year in &years {
            let page = pages.iter().find(|(y, _)| y == year).map(|(_, p)| *p).unwrap_or(YearPage::Normal);
            let path = format!("/?prefix=data%2F{year}%2F");
            let mut links = String::from("<html><body>");
            for (version, files) in self.dumps.iter().filter(|(v, _)| v.starts_with(year.as_str())) {
                let names = files.keys().map(|t| file_name(version, t)).chain([format!("discogs_{version}_CHECKSUM.txt")]);
                for name in names {
                    if let YearPage::Without(v, t) = page
                        && name == file_name(v, t)
                    {
                        continue;
                    }
                    links.push_str(&format!(r#"<a href="?download=data%2F{year}%2F{name}">{name}</a>"#));
                }
            }
            links.push_str("</body></html>");
            let mock = match page {
                YearPage::Status(status) => self.server.mock("GET", path.as_str()).with_status(status).with_body("upstream error"),
                YearPage::Empty => self.server.mock("GET", path.as_str()).with_status(200).with_body("<html><body></body></html>"),
                YearPage::Normal | YearPage::Without(..) => self.server.mock("GET", path.as_str()).with_status(200).with_body(links),
            };
            self.mocks.push(mock.create_async().await);
        }

        for (version, files) in &self.dumps {
            let year = &version[..4];
            let checksum_path = format!("/?download=data%2F{year}%2Fdiscogs_{version}_CHECKSUM.txt");
            let fetches = self.checksum_fetches.clone();
            let checksum = if failing_checksums.contains(&version.as_str()) {
                self.server.mock("GET", checksum_path.as_str()).with_status(500).with_body("upstream error")
            } else {
                let body: String = files.iter().map(|(t, bytes)| format!("{}  {}\n", sha256_hex(bytes), file_name(version, t))).collect();
                self.server.mock("GET", checksum_path.as_str()).with_status(200).with_body_from_request(move |_| {
                    fetches.fetch_add(1, Ordering::SeqCst);
                    body.clone().into_bytes()
                })
            };
            self.mocks.push(checksum.create_async().await);

            for (data_type, bytes) in files {
                let name = file_name(version, data_type);
                let path = format!("/?download=data%2F{year}%2F{name}");
                let broken = self.broken_downloads.contains(&name);
                let (downloads, bytes) = (self.downloads.clone(), bytes.clone());
                let mock = self.server.mock("GET", path.as_str()).with_status(if broken { 500 } else { 200 }).with_body_from_request(move |_| {
                    *downloads.lock().unwrap().entry(name.clone()).or_default() += 1;
                    if broken { b"upstream error".to_vec() } else { bytes.clone() }
                });
                self.mocks.push(mock.create_async().await);
            }
        }
    }
}

// ── One service, run check after check ──────────────────────────────────────────────────────

struct Service {
    root: tempfile::TempDir,
    recorder: Arc<Recorder>,
    keep_versions: usize,
    reload_version: Option<String>,
}

impl Service {
    fn new(keep_versions: usize) -> Self {
        Self { root: tempfile::TempDir::new().unwrap(), recorder: Arc::default(), keep_versions, reload_version: None }
    }

    /// One check (a restart, a periodic check or a trigger: each builds a fresh downloader and
    /// runs the same function) as of `today`. Returns its outcome, its status and what it
    /// published.
    async fn check(&self, discogs: &MockDiscogs, today: &str, force: bool) -> (Result<bool>, ExtractionStatus, Published) {
        let config = Arc::new(ExtractorConfig {
            discogs_root: self.root.path().to_path_buf(),
            keep_versions: self.keep_versions,
            reload_version: self.reload_version.clone(),
            max_workers: 2,
            ..Default::default()
        });
        let today = NaiveDate::parse_from_str(today, "%Y-%m-%d").unwrap();
        let mut downloader = Downloader::new_with_base_url(self.root.path().to_path_buf(), discogs.base_url())
            .await
            .unwrap()
            .with_today(today)
            .with_reload_version(self.reload_version.clone());
        let state = Arc::new(RwLock::new(ExtractorState::default()));
        let result = process_discogs_data(
            config,
            state.clone(),
            Arc::new(tokio::sync::Notify::new()),
            Arc::new(AtomicBool::new(false)),
            force,
            &mut downloader,
            Arc::new(RecordingFactory(self.recorder.clone())),
            None,
        )
        .await;
        let status = state.read().await.extraction_status;
        (result, status, self.recorder.take())
    }

    fn marker_exists(&self, version: &str) -> bool {
        StateMarker::file_path(self.root.path(), version).exists()
    }
}

/// A check that fails, with the status failed, and publishes nothing at all: no record, no
/// `file_complete`, and above all no `extraction_complete`.
fn assert_failed_publishing_nothing(step: &str, outcome: (Result<bool>, ExtractionStatus, Published), expected_error: &str) {
    let (result, status, published) = outcome;
    let error = match result {
        Err(e) => format!("{e:#}"),
        Ok(success) => panic!("{step}: the check must fail, it returned Ok({success}) and published {published:?}"),
    };
    assert!(error.contains(expected_error), "{step}: the error should say why: {error}");
    // An early error leaves the status to the periodic loop's backstop, which records Failed.
    assert_ne!(status, ExtractionStatus::Completed, "{step}: a failed check is never reported complete");
    assert!(published.is_empty(), "{step}: nothing may be published, got {published:?}");
}

/// A check that succeeds and publishes the whole of `version` and nothing else.
fn assert_loaded(step: &str, outcome: (Result<bool>, ExtractionStatus, Published), version: &str) {
    let (result, status, published) = outcome;
    assert!(matches!(result, Ok(true)), "{step}: the check must succeed: {result:?}");
    assert_eq!(status, ExtractionStatus::Completed, "{step}");
    assert_eq!(published.records_of(version), 12, "{step}: three records of each type of {version}: {published:?}");
    assert_eq!(published.records.len(), 12, "{step}: no record of another version: {published:?}");
    assert_eq!(published.completions, [version], "{step}: one extraction_complete, for {version}");
}

/// A check that succeeds and publishes nothing at all.
fn assert_skipped(step: &str, outcome: (Result<bool>, ExtractionStatus, Published)) {
    let (result, status, published) = outcome;
    assert!(matches!(result, Ok(true)), "{step}: the check must succeed: {result:?}");
    assert_eq!(status, ExtractionStatus::Completed, "{step}");
    assert!(published.is_empty(), "{step}: a version already done publishes nothing, got {published:?}");
}

// ── F1: the judge's steps A to E ────────────────────────────────────────────────────────────

/// A to C load three months with the default retention, which deletes the oldest version and its
/// marker at C. At D one year page answers HTTP 500: the check used to skip it, take December
/// as the newest dump and publish it complete. E is the next check with the listing healthy.
#[tokio::test]
async fn judge_steps_a_to_e_never_republish_an_older_dump() {
    let mut discogs = MockDiscogs::new().await;
    let service = Service::new(2);

    discogs.upload("20261201");
    discogs.serve(&[], &[]).await;
    assert_loaded("A", service.check(&discogs, "2026-12-03", false).await, "20261201");

    discogs.upload("20270101");
    discogs.serve(&[], &[]).await;
    assert_loaded("B", service.check(&discogs, "2027-01-03", false).await, "20270101");

    discogs.upload("20270201");
    discogs.serve(&[], &[]).await;
    assert_loaded("C", service.check(&discogs, "2027-02-03", false).await, "20270201");
    assert!(!service.marker_exists("20261201"), "C: retention removed the oldest version and its marker");

    discogs.serve(&[("2027", YearPage::Status(500))], &[]).await;
    assert_failed_publishing_nothing(
        "D",
        service.check(&discogs, "2027-02-10", false).await,
        "HTTP 500 Internal Server Error for the year 2027 directory",
    );

    discogs.serve(&[], &[]).await;
    let downloads_before = discogs.downloads_of("2027");
    assert_skipped("E", service.check(&discogs, "2027-02-11", false).await);
    assert_eq!(discogs.downloads_of("2027"), downloads_before, "E: nothing is downloaded again");
}

/// The same history, then the newest year page answers 200 with nothing on it. In February that
/// page should list two dumps, so the listing fails; the January case is in the next test.
#[tokio::test]
async fn empty_year_page_after_retention_fails_the_check() {
    let mut discogs = MockDiscogs::new().await;
    let service = Service::new(1);

    discogs.upload("20261201");
    discogs.serve(&[], &[]).await;
    assert_loaded("Dec", service.check(&discogs, "2026-12-03", false).await, "20261201");
    discogs.upload("20270101");
    discogs.upload("20270201");
    discogs.serve(&[], &[]).await;
    assert_loaded("Feb", service.check(&discogs, "2027-02-03", false).await, "20270201");
    assert!(!service.marker_exists("20261201"), "retention removed December and its marker");

    discogs.serve(&[("2027", YearPage::Empty)], &[]).await;
    assert_failed_publishing_nothing(
        "empty 2027 page",
        service.check(&discogs, "2027-02-10", false).await,
        "No dump files matched in the Discogs year 2027 directory",
    );

    discogs.serve(&[("2026", YearPage::Empty)], &[]).await;
    assert_failed_publishing_nothing(
        "empty 2026 page",
        service.check(&discogs, "2027-02-10", false).await,
        "No dump files matched in the Discogs year 2026 directory",
    );
}

/// In January an empty newest-year page is accepted (the year's first dump may not be uploaded
/// yet), so the listing offers December. When January was already loaded and retention removed
/// December's marker, the high-water mark is what refuses it.
#[tokio::test]
async fn empty_new_year_page_in_january_never_falls_back_below_the_mark() {
    let mut discogs = MockDiscogs::new().await;
    let service = Service::new(1);

    discogs.upload("20261201");
    discogs.serve(&[], &[]).await;
    assert_loaded("Dec", service.check(&discogs, "2026-12-03", false).await, "20261201");
    discogs.upload("20270101");
    discogs.serve(&[], &[]).await;
    assert_loaded("Jan", service.check(&discogs, "2027-01-03", false).await, "20270101");
    assert!(!service.marker_exists("20261201"), "retention removed December and its marker");

    discogs.serve(&[("2027", YearPage::Empty)], &[]).await;
    assert_failed_publishing_nothing(
        "empty 2027 page in January",
        service.check(&discogs, "2027-01-20", false).await,
        "Refusing to process Discogs version 20261201: version 20270101 was already started",
    );

    // A trigger with force_reprocess goes through the same guard.
    assert_failed_publishing_nothing(
        "forced trigger",
        service.check(&discogs, "2027-01-20", true).await,
        "Refusing to process Discogs version 20261201",
    );

    discogs.serve(&[], &[]).await;
    assert_skipped("listing healthy again", service.check(&discogs, "2027-01-21", false).await);
}

/// Early January, before the new year's first dump: the year either is not listed at all, or
/// is listed with an empty page. Both are a normal check that keeps December, nothing more.
#[tokio::test]
async fn early_january_before_the_first_dump_of_the_year_keeps_december() {
    let mut discogs = MockDiscogs::new().await;
    let service = Service::new(2);

    discogs.upload("20261101");
    discogs.upload("20261201");
    discogs.serve(&[], &[]).await;
    assert_loaded("Dec", service.check(&discogs, "2026-12-03", false).await, "20261201");

    // The 2027 directory does not exist yet: the index lists 2026 only.
    assert_skipped("2027 not listed", service.check(&discogs, "2027-01-01", false).await);

    // The 2027 directory is listed but empty: accepted in January only.
    let mut with_empty_year = MockDiscogs::new().await;
    with_empty_year.upload("20261201");
    with_empty_year.dumps.insert("20270101".to_string(), BTreeMap::new());
    with_empty_year.serve(&[("2027", YearPage::Empty)], &[]).await;
    let service = Service::new(2);
    assert_loaded("2027 listed, empty, in January", service.check(&with_empty_year, "2027-01-02", false).await, "20261201");
    assert_failed_publishing_nothing(
        "2027 listed, empty, in February",
        service.check(&with_empty_year, "2027-02-02", false).await,
        "No dump files matched in the Discogs year 2027 directory",
    );

    // A listed year page that answers 404 cannot be read, January or not.
    with_empty_year.serve(&[("2027", YearPage::Status(404))], &[]).await;
    assert_failed_publishing_nothing(
        "2027 answers 404",
        service.check(&with_empty_year, "2027-01-02", false).await,
        "HTTP 404 Not Found for the year 2027 directory",
    );
}

// ── The mark is the newest version STARTED: a first load that has not finished ──────────────

/// The very first load of January fails before anything is downloaded (its CHECKSUM answers
/// 500), so no version was ever completed and no marker or dump names January. While January
/// stays unfinished, a failed page, an empty page and a listing short of one January file
/// must each fail the check instead of falling back to December; then January resumes.
#[tokio::test]
async fn unfinished_first_load_never_falls_back_to_an_older_version() {
    let mut discogs = MockDiscogs::new().await;
    let service = Service::new(2);
    discogs.upload("20261201");
    discogs.upload("20270101");

    discogs.serve(&[], &["20270101"]).await;
    assert_failed_publishing_nothing("first load", service.check(&discogs, "2027-01-05", false).await, "CHECKSUM file fetch returned HTTP 500");
    assert!(!service.marker_exists("20270101") && !service.marker_exists("20261201"), "nothing on disk names January but the mark");

    discogs.serve(&[("2027", YearPage::Status(500))], &[]).await;
    assert_failed_publishing_nothing(
        "failed page",
        service.check(&discogs, "2027-01-06", false).await,
        "HTTP 500 Internal Server Error for the year 2027 directory",
    );

    discogs.serve(&[("2027", YearPage::Empty)], &[]).await;
    assert_failed_publishing_nothing(
        "empty page",
        service.check(&discogs, "2027-01-06", false).await,
        "Refusing to process Discogs version 20261201: version 20270101 was already started",
    );

    discogs.serve(&[("2027", YearPage::Without("20270101", "releases"))], &[]).await;
    assert_failed_publishing_nothing(
        "listing short of a file",
        service.check(&discogs, "2027-01-06", false).await,
        "Refusing to process Discogs version 20261201",
    );

    assert_eq!(discogs.downloads_of("20261201"), 0, "no byte of December was ever fetched");

    discogs.serve(&[], &[]).await;
    assert_loaded("listing healthy again", service.check(&discogs, "2027-01-07", false).await, "20270101");
}

/// The first load of January fails half-way: three files are downloaded, the fourth fails on
/// every attempt. A restart with a failed or empty page must resume January, not load December.
#[tokio::test]
async fn first_load_failed_mid_download_resumes_the_same_version() {
    let mut discogs = MockDiscogs::new().await;
    let service = Service::new(2);
    discogs.upload("20261201");
    discogs.upload("20270101");

    discogs.broken_downloads.push(file_name("20270101", "releases"));
    discogs.serve(&[], &[]).await;
    assert_failed_publishing_nothing(
        "first load",
        service.check(&discogs, "2027-01-05", false).await,
        "Failed to download discogs_20270101_releases.xml.gz",
    );
    discogs.broken_downloads.clear();
    let marker = StateMarker::load(&StateMarker::file_path(service.root.path(), "20270101")).await.unwrap().expect("January was started");
    assert_ne!(marker.summary.overall_status, PhaseStatus::Completed);

    discogs.serve(&[("2027", YearPage::Status(502))], &[]).await;
    assert_failed_publishing_nothing("failed page", service.check(&discogs, "2027-01-06", false).await, "for the year 2027 directory");

    discogs.serve(&[("2027", YearPage::Empty)], &[]).await;
    assert_failed_publishing_nothing(
        "empty page",
        service.check(&discogs, "2027-01-06", false).await,
        "Refusing to process Discogs version 20261201",
    );

    discogs.serve(&[], &[]).await;
    assert_loaded("resumed", service.check(&discogs, "2027-01-07", false).await, "20270101");
    assert_eq!(discogs.downloads_of("20261201"), 0, "no byte of December was ever fetched");
}

/// A deliberate reload of an older version is possible, but only by naming it.
#[tokio::test]
async fn deliberate_reload_needs_discogs_reload_version() {
    let mut discogs = MockDiscogs::new().await;
    let mut service = Service::new(1);
    discogs.upload("20261201");
    discogs.upload("20270101");
    discogs.serve(&[], &[]).await;
    assert_loaded("Jan", service.check(&discogs, "2027-01-05", false).await, "20270101");

    service.reload_version = Some("20261201".to_string());
    assert_loaded("reload December", service.check(&discogs, "2027-01-06", false).await, "20261201");
    assert_eq!(high_water::newest_started(service.root.path()).await.unwrap().as_deref(), Some("20270101"), "a reload never lowers the mark");

    service.reload_version = Some("20261101".to_string());
    let (result, _, published) = service.check(&discogs, "2027-01-06", false).await;
    let error = format!("{:#}", result.expect_err("a reload version that is not listed fails"));
    assert!(error.contains("DISCOGS_RELOAD_VERSION=20261101 is not a complete dump set"), "{error}");
    assert!(published.is_empty());

    service.reload_version = None;
    assert_skipped("back to the newest", service.check(&discogs, "2027-01-07", false).await);
}

// ── F2: a version already done publishes nothing ────────────────────────────────────────────

/// A second and a third check with nothing changed upstream publish nothing and download
/// nothing. The dump files are even deleted from disk in between (an operator reclaiming
/// space): a check that entered the download pass, where the files are hashed, would fetch
/// them again.
#[tokio::test]
async fn second_run_with_nothing_changed_publishes_nothing() {
    let mut discogs = MockDiscogs::new().await;
    let service = Service::new(2);
    discogs.upload("20270101");
    discogs.serve(&[], &[]).await;
    assert_loaded("first run", service.check(&discogs, "2027-01-05", false).await, "20270101");
    assert_eq!(discogs.downloads_of("20270101"), 4);

    for data_type in TYPES {
        std::fs::remove_file(service.root.path().join(file_name("20270101", data_type))).unwrap();
    }
    let fetches = discogs.checksum_fetches.load(Ordering::SeqCst);
    assert_skipped("second run", service.check(&discogs, "2027-01-06", false).await);
    assert_skipped("third run", service.check(&discogs, "2027-01-07", false).await);
    assert_eq!(discogs.downloads_of("20270101"), 4, "nothing is downloaded or hashed again");
    assert_eq!(discogs.checksum_fetches.load(Ordering::SeqCst), fetches + 2, "each check reads only the small CHECKSUM file");
}

/// Discogs re-uploads one file under the same version. The check finds its new published
/// checksum, downloads and processes that file again, and announces the version once more;
/// the other three files are not republished.
#[tokio::test]
async fn reuploaded_file_is_processed_again() {
    let mut discogs = MockDiscogs::new().await;
    let service = Service::new(2);
    discogs.upload("20270101");
    discogs.serve(&[], &[]).await;
    assert_loaded("first run", service.check(&discogs, "2027-01-05", false).await, "20270101");

    discogs.reupload("20270101", "labels");
    discogs.serve(&[], &[]).await;
    let (result, status, published) = service.check(&discogs, "2027-01-06", false).await;
    assert!(matches!(result, Ok(true)), "{result:?}");
    assert_eq!(status, ExtractionStatus::Completed);
    assert_eq!(published.records.len(), 4, "only the four records of the re-uploaded labels file: {published:?}");
    assert!(published.records.iter().all(|(t, v)| t == "labels" && v == "20270101"), "{published:?}");
    assert_eq!(published.file_completes, [file_name("20270101", "labels")]);
    assert_eq!(published.completions, ["20270101"], "the version is announced again, once");
    assert_eq!(discogs.downloads.lock().unwrap()[&file_name("20270101", "labels")], 2);
    assert_eq!(discogs.downloads.lock().unwrap()[&file_name("20270101", "artists")], 1);

    assert_skipped("after the re-upload", service.check(&discogs, "2027-01-07", false).await);
}

/// A completed version whose CHECKSUM cannot be read fails the check: a re-upload cannot be
/// ruled out. Nothing is published either way.
#[tokio::test]
async fn completed_version_with_unreadable_checksum_fails_without_publishing() {
    let mut discogs = MockDiscogs::new().await;
    let service = Service::new(2);
    discogs.upload("20270101");
    discogs.serve(&[], &[]).await;
    assert_loaded("first run", service.check(&discogs, "2027-01-05", false).await, "20270101");

    discogs.serve(&[], &["20270101"]).await;
    assert_failed_publishing_nothing(
        "CHECKSUM 500",
        service.check(&discogs, "2027-01-06", false).await,
        "could not be read to rule out a re-uploaded file",
    );
}
