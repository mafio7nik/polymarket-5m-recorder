//! Collector configuration loaded from environment variables.

use anyhow::{Context, Result};
use std::path::PathBuf;

#[derive(Debug, Clone)]
pub struct CollectorConfig {
    pub data_dir: PathBuf,
    pub assets: Vec<String>,
    pub window_seconds: i64,
    pub fetch_lead_seconds: i64,
    pub subscribe_lead_seconds: i64,
    pub resolution_timeout_seconds: i64,
    pub gamma_poll_interval_seconds: i64,
    pub gamma_base_url: String,
    pub market_ws_url: String,
    pub binance_ws_url: String,
    pub duration_seconds: Option<u64>,
    pub shutdown_grace_seconds: u64,
    pub flush_interval_seconds: u64,
    pub ping_interval_seconds: u64,
    pub pong_timeout_seconds: u64,
    pub reconnect_base_ms: u64,
    pub reconnect_max_ms: u64,
    pub http_timeout_seconds: u64,
    pub raw_channel_size: usize,
}

fn env_or(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_string())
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

fn env_opt<T: std::str::FromStr>(name: &str) -> Result<Option<T>>
where
    T::Err: std::fmt::Display,
{
    match std::env::var(name) {
        Ok(v) if !v.trim().is_empty() => v
            .trim()
            .parse::<T>()
            .map(Some)
            .map_err(|e| anyhow::anyhow!("invalid {name}={v:?}: {e}")),
        _ => Ok(None),
    }
}

impl CollectorConfig {
    pub fn from_env() -> Result<Self> {
        let assets_raw = env_or("ASSETS", "btc,eth,sol");
        let assets: Vec<String> = assets_raw
            .split(',')
            .map(|s| s.trim().to_lowercase())
            .filter(|s| !s.is_empty())
            .collect();
        if assets.is_empty() {
            anyhow::bail!("ASSETS must list at least one asset (e.g. btc,eth,sol)");
        }
        let window_seconds = env_parse("WINDOW_SECONDS", 300_i64)?;
        if window_seconds <= 0 || window_seconds % 300 != 0 {
            anyhow::bail!("WINDOW_SECONDS must be a positive multiple of 300");
        }
        let cfg = Self {
            data_dir: PathBuf::from(env_or("DATA_DIR", "data")),
            assets,
            window_seconds,
            fetch_lead_seconds: env_parse("FETCH_LEAD_SECONDS", 120_i64)?,
            subscribe_lead_seconds: env_parse("SUBSCRIBE_LEAD_SECONDS", 90_i64)?,
            resolution_timeout_seconds: env_parse("RESOLUTION_TIMEOUT_SECONDS", 120_i64)?,
            gamma_poll_interval_seconds: env_parse("GAMMA_POLL_INTERVAL_SECONDS", 10_i64)?,
            gamma_base_url: env_or("GAMMA_BASE_URL", "https://gamma-api.polymarket.com")
                .trim_end_matches('/')
                .to_string(),
            market_ws_url: env_or(
                "MARKET_WS_URL",
                "wss://ws-subscriptions-clob.polymarket.com/ws/market",
            ),
            binance_ws_url: env_or(
                "BINANCE_WS_URL",
                "wss://stream.binance.com:9443/stream?streams=btcusdt@aggTrade/ethusdt@aggTrade/solusdt@aggTrade",
            ),
            duration_seconds: env_opt("RUN_DURATION_SECONDS")?,
            shutdown_grace_seconds: env_parse("SHUTDOWN_GRACE_SECONDS", 480_u64)?,
            flush_interval_seconds: env_parse("FLUSH_INTERVAL_SECONDS", 5_u64)?,
            ping_interval_seconds: env_parse("PING_INTERVAL_SECONDS", 10_u64)?,
            pong_timeout_seconds: env_parse("PONG_TIMEOUT_SECONDS", 20_u64)?,
            reconnect_base_ms: env_parse("RECONNECT_BASE_MS", 1000_u64)?,
            reconnect_max_ms: env_parse("RECONNECT_MAX_MS", 30_000_u64)?,
            http_timeout_seconds: env_parse("HTTP_TIMEOUT_SECONDS", 10_u64)?,
            raw_channel_size: env_parse("RAW_CHANNEL_SIZE", 100_000_usize)?,
        };
        if cfg.subscribe_lead_seconds < 60 {
            anyhow::bail!("SUBSCRIBE_LEAD_SECONDS must be at least 60");
        }
        Ok(cfg)
    }

    pub fn with_overrides(
        mut self,
        data_dir: Option<PathBuf>,
        duration_seconds: Option<u64>,
    ) -> Self {
        if let Some(d) = data_dir {
            self.data_dir = d;
        }
        if duration_seconds.is_some() {
            self.duration_seconds = duration_seconds;
        }
        self
    }
}

/// Ensure the data directories exist.
pub fn ensure_dirs(data_dir: &std::path::Path) -> Result<()> {
    for sub in ["raw", "windows", "state"] {
        std::fs::create_dir_all(data_dir.join(sub))
            .with_context(|| format!("create {}", data_dir.join(sub).display()))?;
    }
    Ok(())
}
