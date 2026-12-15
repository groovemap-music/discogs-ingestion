use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

use crate::generated::catalog_contract::DEFAULT_EXCHANGE_PREFIX;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExtractorConfig {
    pub amqp_connection: String,
    pub discogs_root: PathBuf,
    pub periodic_check_days: u64,
    pub health_port: u16,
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
}

impl Default for ExtractorConfig {
    fn default() -> Self {
        Self {
            amqp_connection: build_amqp_url("groovemap", "groovemap", "localhost", "5672"),
            discogs_root: PathBuf::from("/discogs-data"),
            periodic_check_days: 15,
            health_port: 8000,
            max_workers: num_cpus::get(),
            batch_size: 100,
            queue_size: 5000,
            progress_log_interval: 1000,
            state_save_interval: 5000,
            data_quality_rules: None,
            discogs_exchange_prefix: DEFAULT_EXCHANGE_PREFIX.to_string(),
            max_malformed_records: 0,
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

        let health_port = std::env::var("HEALTH_PORT").unwrap_or_else(|_| "8000".to_string()).parse::<u16>().unwrap_or(8000);
        let queue_size = std::env::var("QUEUE_SIZE").unwrap_or_else(|_| "5000".to_string()).parse::<usize>().unwrap_or(5000).max(1);
        let progress_log_interval =
            std::env::var("PROGRESS_LOG_INTERVAL").unwrap_or_else(|_| "1000".to_string()).parse::<usize>().unwrap_or(1000).max(1);
        let state_save_interval = std::env::var("STATE_SAVE_INTERVAL").unwrap_or_else(|_| "5000".to_string()).parse::<usize>().unwrap_or(5000).max(1);

        Ok(Self {
            amqp_connection,
            discogs_root,
            periodic_check_days,
            health_port,
            max_workers,
            batch_size,
            queue_size,
            progress_log_interval,
            state_save_interval,
            data_quality_rules,
            discogs_exchange_prefix,
            max_malformed_records,
        })
    }
}

#[cfg(test)]
#[path = "tests/config_tests.rs"]
mod tests;
