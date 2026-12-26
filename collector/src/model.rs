//! Shared data model: raw log lines, gap records, window metadata, helpers.

use serde::{Deserialize, Serialize};
use std::time::{SystemTime, UNIX_EPOCH};

/// One line in an hourly gzipped JSONL raw file.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RawLine {
    /// Local receive time in Unix milliseconds.
    pub recv_ts_ms: i64,
    /// Local receive time in Unix nanoseconds.
    pub recv_ts_ns: i64,
    /// "market" | "binance" | "gaps"
    pub stream: String,
    /// Connection identifier within the process (1 = market WS, 2 = binance WS).
    pub conn_id: u32,
    /// Monotonic frame counter per connection.
    pub frame_id: u64,
    /// "text" | "binary" | "pong" | "ping" | "gap"
    pub kind: String,
    /// Verbatim frame text (or the gap JSON for stream "gaps").
    pub raw: String,
}

/// A gap record (stored as a raw line with stream "gaps" and kind "gap").
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct GapRecord {
    pub gap_kind: String,
    pub stream: String,
    pub asset: Option<String>,
    pub slug: Option<String>,
    pub start_ts_ms: i64,
    pub end_ts_ms: i64,
    pub duration_ms: i64,
    pub conn_id: u32,
    pub detail: String,
}

/// Per-window metadata saved to `windows/<slug>.json`.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct WindowMetadata {
    pub slug: String,
    pub asset: String,
    pub window_ts: i64,
    pub start_time: String,
    pub end_time: String,
    pub event_id: String,
    pub market_id: String,
    pub condition_id: String,
    pub version: String,
    pub up_asset_id: String,
    pub down_asset_id: String,
    pub up_outcome: String,
    pub down_outcome: String,
    pub tick_size_initial: Option<String>,
    pub tick_size_final: Option<String>,
    pub price_to_beat: Option<String>,
    pub final_price: Option<String>,
    pub winning_asset_id: Option<String>,
    pub winning_outcome: Option<String>,
    pub outcome_prices: Option<String>,
    pub closed_time: Option<String>,
    pub resolution_status: Option<String>,
    pub resolved_via: Option<String>,
    pub subscribed_at_ms: Option<i64>,
    pub unsubscribed_at_ms: Option<i64>,
}

impl WindowMetadata {
    /// True if the market has a final outcome recorded.
    pub fn is_resolved(&self) -> bool {
        self.winning_outcome.is_some()
            || self
                .resolution_status
                .as_deref()
                .map(|s| s.eq_ignore_ascii_case("resolved"))
                .unwrap_or(false)
    }
}

pub fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

pub fn now_ms() -> i64 {
    now_ns() / 1_000_000
}

pub fn slug_for(asset: &str, window_ts: i64) -> String {
    format!("{asset}-updown-5m-{window_ts}")
}

/// UTC date ("YYYY-MM-DD") and hour (0-23) for a Unix-ms timestamp.
pub fn hour_bucket(ms: i64) -> (String, u8) {
    let secs = ms.div_euclid(1000);
    let dt = chrono::DateTime::from_timestamp(secs, 0).unwrap_or_default();
    (
        dt.format("%Y-%m-%d").to_string(),
        dt.format("%H").to_string().parse::<u8>().unwrap_or(0),
    )
}

/// Unix-ms start of the UTC hour containing `ms`.
pub fn hour_start_ms(ms: i64) -> i64 {
    let secs = ms.div_euclid(1000);
    (secs - secs.rem_euclid(3600)) * 1000
}

/// Format Unix ms as RFC3339 UTC seconds ("YYYY-MM-DDTHH:MM:SSZ").
pub fn ms_to_iso(ms: i64) -> String {
    let secs = ms.div_euclid(1000);
    let dt = chrono::DateTime::from_timestamp(secs, 0).unwrap_or_default();
    dt.format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

/// Parse an ISO-8601 timestamp to Unix ms (best effort).
pub fn iso_to_ms(s: &str) -> Option<i64> {
    chrono::DateTime::parse_from_rfc3339(s)
        .ok()
        .map(|dt| dt.timestamp_millis())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hour_bucket_and_start() {
        // 2026-12-26T15:55:00Z = 1798300500
        let ms = 1_798_300_500_000;
        assert_eq!(hour_bucket(ms), ("2026-12-26".to_string(), 15));
        assert_eq!(hour_start_ms(ms), 1_798_297_200_000);
        assert_eq!(ms_to_iso(ms), "2026-12-26T15:55:00Z");
    }

    #[test]
    fn slug_format() {
        assert_eq!(slug_for("btc", 1_798_300_500), "btc-updown-5m-1798300500");
    }
}
