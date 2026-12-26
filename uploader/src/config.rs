//! Uploader configuration loaded from environment variables.
//!
//! R2 credentials are read only from the environment and are never logged:
//! `Debug` is implemented manually with secrets redacted.

use anyhow::Result;
use std::path::PathBuf;

#[derive(Clone)]
pub struct UploaderConfig {
    pub data_dir: PathBuf,
    pub r2_endpoint: Option<String>,
    pub r2_bucket: Option<String>,
    pub r2_access_key: Option<String>,
    pub r2_secret_key: Option<String>,
    pub r2_region: String,
    pub export_delay_seconds: i64,
    pub retention_hours: i64,
    pub loop_interval_seconds: u64,
    pub catchup_hours: i64,
    pub assets: Vec<String>,
    pub window_seconds: i64,
    pub resolution_timeout_seconds: i64,
}

impl std::fmt::Debug for UploaderConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UploaderConfig")
            .field("data_dir", &self.data_dir)
            .field("r2_endpoint_set", &self.r2_endpoint.is_some())
            .field("r2_bucket", &self.r2_bucket)
            .field("r2_access_key_set", &self.r2_access_key.is_some())
            .field("r2_secret_key_set", &self.r2_secret_key.is_some())
            .field("r2_region", &self.r2_region)
            .field("export_delay_seconds", &self.export_delay_seconds)
            .field("retention_hours", &self.retention_hours)
            .field("loop_interval_seconds", &self.loop_interval_seconds)
            .field("catchup_hours", &self.catchup_hours)
            .field("assets", &self.assets)
            .finish()
    }
}

fn env_opt(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(v) if !v.trim().is_empty() => Some(v.trim().to_string()),
        _ => None,
    }
}

fn env_parse<T: std::str::FromStr>(name: &str, default: T) -> Result<T>
where
    T::Err: std::fmt::Display,
{
    match std::env::var(name) {
        Ok(v) if !v.trim().is_empty() => v
            .trim()
            .parse::<T>()
            .map_err(|e| anyhow::anyhow!("invalid {name}={v:?}: {e}")),
        _ => Ok(default),
    }
}

impl UploaderConfig {
    pub fn from_env() -> Result<Self> {
        let assets_raw = std::env::var("ASSETS").unwrap_or_else(|_| "btc,eth,sol".to_string());
        let assets: Vec<String> = assets_raw
            .split(',')
            .map(|s| s.trim().to_lowercase())
            .filter(|s| !s.is_empty())
            .collect();
        Ok(Self {
            data_dir: PathBuf::from(
                std::env::var("DATA_DIR").unwrap_or_else(|_| "data".to_string()),
            ),
            r2_endpoint: env_opt("R2_ENDPOINT"),
            r2_bucket: env_opt("R2_BUCKET"),
            r2_access_key: env_opt("R2_ACCESS_KEY"),
            r2_secret_key: env_opt("R2_SECRET_KEY"),
            r2_region: env_opt("R2_REGION").unwrap_or_else(|| "auto".to_string()),
            export_delay_seconds: env_parse("EXPORT_DELAY_SECONDS", 180_i64)?,
            retention_hours: env_parse("RETENTION_HOURS", 48_i64)?,
            loop_interval_seconds: env_parse("EXPORT_INTERVAL_SECONDS", 60_u64)?,
            catchup_hours: env_parse("CATCHUP_HOURS", 24_i64)?,
            assets,
            window_seconds: env_parse("WINDOW_SECONDS", 300_i64)?,
            resolution_timeout_seconds: env_parse("RESOLUTION_TIMEOUT_SECONDS", 120_i64)?,
        })
    }

    pub fn r2_configured(&self) -> bool {
        self.r2_endpoint.is_some()
            && self.r2_bucket.is_some()
            && self.r2_access_key.is_some()
            && self.r2_secret_key.is_some()
    }
}
