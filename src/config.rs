use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::net::{IpAddr, Ipv4Addr};
use std::path::PathBuf;

use crate::generated::catalog_contract::DEFAULT_EXCHANGE_PREFIX;

/// The variables a first run needs, listed in `--help` (the README configuration table has the rest).
pub const CONTROL_SETTINGS: &[(&str, &str, &str)] = &[
    ("RABBITMQ_HOST", "rabbitmq", "Broker host. The default is a Compose service hostname; set it for any other setup."),
    ("RABBITMQ_USERNAME", "groovemap", "Broker user (RABBITMQ_PASSWORD is its password)."),
    ("DISCOGS_ROOT", "/discogs-data", "Where dumps and state markers are stored."),
    ("DISCOGS_MAX_MALFORMED_RECORDS", "0", "Malformed records a dump file may have and still count as extracted."),
    ("DISCOGS_KEEP_VERSIONS", "2", "Complete dump versions to keep in DISCOGS_ROOT; older complete versions are deleted. Must be 1 or more."),
    ("HEALTH_PORT", "8000", "Port of the HTTP control server (service mode only; a --local-manifest run binds none)."),
    ("HEALTH_BIND", "127.0.0.1", "Address the control server listens on (the image sets 0.0.0.0)."),
    ("TRIGGER_TOKEN", "unset", "Bearer token POST /trigger requires; TRIGGER_TOKEN_FILE reads it from a file. Unset disables /trigger."),
];

pub fn env_help() -> String {
    let mut out = String::from("Environment variables (the README configuration table lists all of them):\n");
    for (name, default, help) in CONTROL_SETTINGS {
        out.push_str(&format!("  {}  (default: {})\n      {}\n", name, default, help));
    }
    out
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExtractorConfig {
    pub amqp_connection: String,
    pub discogs_root: PathBuf,
    pub periodic_check_days: u64,
    pub health_port: u16,
    /// The address the control server listens on (`HEALTH_BIND`, default loopback). The image
    /// sets `0.0.0.0` so a published port reaches it; publish that port on loopback or behind a
    /// trusted proxy.
    pub health_bind: IpAddr,
    /// The bearer token `POST /trigger` requires (`TRIGGER_TOKEN` or `TRIGGER_TOKEN_FILE`).
    /// Unset, `/trigger` is disabled.
    pub trigger_token: Option<String>,
    pub max_workers: usize,
    pub batch_size: usize,
    pub queue_size: usize,
    pub progress_log_interval: usize,
    pub state_save_interval: usize,
    pub data_quality_rules: Option<PathBuf>,
    pub discogs_exchange_prefix: String,
    /// The most malformed records one dump file may have and still count as extracted
    /// (`DISCOGS_MAX_MALFORMED_RECORDS`). A file with more fails: no `file_complete`, not
    /// marked done, and no `extraction_complete`, so a downstream stale-row purge never
    /// treats the dropped records as deleted. The default, 0, fails a file on its first
    /// malformed record.
    #[serde(default)]
    pub max_malformed_records: u64,
    /// How many complete dump versions to keep in `DISCOGS_ROOT` (`DISCOGS_KEEP_VERSIONS`).
    /// Once a version is fully extracted, older complete versions beyond this many are deleted.
    /// At least 1; the default 2 keeps the previous month for a rollback.
    #[serde(default = "default_keep_versions")]
    pub keep_versions: usize,
    /// A Discogs version to process on purpose although a newer one was already started in
    /// `DISCOGS_ROOT` (`DISCOGS_RELOAD_VERSION`, `YYYYMMDD`). Unset, a check never goes back to
    /// an older version. Set, every check selects exactly this version from the listing.
    #[serde(default)]
    pub reload_version: Option<String>,
}

fn default_keep_versions() -> usize {
    2
}

/// Parse `DISCOGS_KEEP_VERSIONS`: unset gives the default, anything that is not a whole number
/// of at least 1 is an error, so a typo cannot silently delete (or keep) every dump.
fn parse_keep_versions(raw: Option<&str>) -> Result<usize> {
    let Some(raw) = raw else { return Ok(default_keep_versions()) };
    match raw.trim().parse::<i64>() {
        Ok(n) if n >= 1 => Ok(n as usize),
        _ => anyhow::bail!("DISCOGS_KEEP_VERSIONS must be a whole number of 1 or more, got {:?}", raw),
    }
}

/// Parse `DISCOGS_RELOAD_VERSION`: unset or empty gives `None`, anything that is not a
/// `YYYYMMDD` version is an error, so a typo cannot pick some other dump.
fn parse_reload_version(raw: Option<&str>) -> Result<Option<String>> {
    let Some(raw) = raw.map(str::trim).filter(|v| !v.is_empty()) else { return Ok(None) };
    if crate::discogs::high_water::is_valid_version(raw) {
        Ok(Some(raw.to_string()))
    } else {
        anyhow::bail!("DISCOGS_RELOAD_VERSION must be a Discogs version in YYYYMMDD form, got {:?}", raw)
    }
}

impl Default for ExtractorConfig {
    fn default() -> Self {
        Self {
            amqp_connection: build_amqp_url("groovemap", "groovemap", "localhost", "5672"),
            discogs_root: PathBuf::from("/discogs-data"),
            periodic_check_days: 15,
            health_port: 8000,
            health_bind: IpAddr::V4(Ipv4Addr::LOCALHOST),
            trigger_token: None,
            max_workers: num_cpus::get(),
            batch_size: 100,
            queue_size: 5000,
            progress_log_interval: 1000,
            state_save_interval: 5000,
            data_quality_rules: None,
            discogs_exchange_prefix: DEFAULT_EXCHANGE_PREFIX.to_string(),
            max_malformed_records: 0,
            keep_versions: default_keep_versions(),
            reload_version: None,
        }
    }
}

/// Read a secret value from a `<VAR>_FILE` path if set, else fall back to the plain `<VAR>`
/// environment variable, then to the provided default.
fn read_secret(env_var: &str, default: &str) -> Result<String> {
    let file_var = format!("{}_FILE", env_var);
    if let Ok(file_path) = std::env::var(&file_var) {
        return std::fs::read_to_string(&file_path)
            .map(|s| s.trim().to_string())
            .with_context(|| format!("Cannot read secret file for {}: {:?}", env_var, file_path));
    }
    Ok(std::env::var(env_var).unwrap_or_else(|_| default.to_string()))
}

/// Build an AMQP connection URL from its component parts, percent-encoding credentials.
fn build_amqp_url(user: &str, password: &str, host: &str, port: &str) -> String {
    let encoded_user = urlencoding::encode(user);
    let encoded_password = urlencoding::encode(password);
    format!("amqp://{}:{}@{}:{}/%2F", encoded_user, encoded_password, host, port)
}

impl ExtractorConfig {
    /// Load configuration from environment variables.
    pub fn from_env() -> Result<Self> {
        let user = read_secret("RABBITMQ_USERNAME", "groovemap")?;
        let password = read_secret("RABBITMQ_PASSWORD", "groovemap")?;
        let host = std::env::var("RABBITMQ_HOST").unwrap_or_else(|_| "rabbitmq".to_string());
        let port = std::env::var("RABBITMQ_PORT").unwrap_or_else(|_| "5672".to_string());
        let amqp_connection = build_amqp_url(&user, &password, &host, &port);

        let discogs_root = PathBuf::from(std::env::var("DISCOGS_ROOT").unwrap_or_else(|_| "/discogs-data".to_string()));

        let periodic_check_days = std::env::var("PERIODIC_CHECK_DAYS").unwrap_or_else(|_| "15".to_string()).parse::<u64>().unwrap_or(15).max(1);

        let max_workers = std::env::var("MAX_WORKERS")
            .unwrap_or_else(|_| num_cpus::get().to_string())
            .parse::<usize>()
            .unwrap_or_else(|_| num_cpus::get())
            .max(1);

        let batch_size = std::env::var("BATCH_SIZE").unwrap_or_else(|_| "100".to_string()).parse::<usize>().unwrap_or(100).max(1);

        let data_quality_rules = std::env::var("DATA_QUALITY_RULES").ok().map(PathBuf::from);

        let discogs_exchange_prefix = std::env::var("DISCOGS_EXCHANGE_PREFIX").unwrap_or_else(|_| DEFAULT_EXCHANGE_PREFIX.to_string());

        // Like the other numbers, an unparsable value falls back to the default. Here that is
        // also the strictest limit, so a typo fails files loudly instead of hiding lost records.
        let max_malformed_records = std::env::var("DISCOGS_MAX_MALFORMED_RECORDS").ok().and_then(|v| v.trim().parse::<u64>().ok()).unwrap_or(0);

        let keep_versions = parse_keep_versions(std::env::var("DISCOGS_KEEP_VERSIONS").ok().as_deref())?;
        let reload_version = parse_reload_version(std::env::var("DISCOGS_RELOAD_VERSION").ok().as_deref())?;

        let health_port = std::env::var("HEALTH_PORT").unwrap_or_else(|_| "8000".to_string()).parse::<u16>().unwrap_or(8000);
        // An unparsable address falls back to loopback, the safe choice, not to every interface.
        let health_bind = std::env::var("HEALTH_BIND")
            .ok()
            .and_then(|v| v.trim().parse::<IpAddr>().ok())
            .unwrap_or(IpAddr::V4(Ipv4Addr::LOCALHOST));
        let trigger_token = Some(read_secret("TRIGGER_TOKEN", "")?).filter(|t| !t.is_empty());
        let queue_size = std::env::var("QUEUE_SIZE").unwrap_or_else(|_| "5000".to_string()).parse::<usize>().unwrap_or(5000).max(1);
        let progress_log_interval =
            std::env::var("PROGRESS_LOG_INTERVAL").unwrap_or_else(|_| "1000".to_string()).parse::<usize>().unwrap_or(1000).max(1);
        let state_save_interval = std::env::var("STATE_SAVE_INTERVAL").unwrap_or_else(|_| "5000".to_string()).parse::<usize>().unwrap_or(5000).max(1);

        Ok(Self {
            amqp_connection,
            discogs_root,
            periodic_check_days,
            health_port,
            health_bind,
            trigger_token,
            max_workers,
            batch_size,
            queue_size,
            progress_log_interval,
            state_save_interval,
            data_quality_rules,
            discogs_exchange_prefix,
            max_malformed_records,
            keep_versions,
            reload_version,
        })
    }
}

#[cfg(test)]
#[path = "tests/config_tests.rs"]
mod tests;
