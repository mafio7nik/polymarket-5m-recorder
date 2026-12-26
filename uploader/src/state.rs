//! Persistent upload/export state (`data/state/uploads.json`).

use anyhow::{Context, Result};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, Default)]
pub struct ObjectState {
    /// "pending" | "uploaded" | "failed"
    pub status: String,
    pub table: String,
    pub hour_key: String,
    pub attempts: u32,
    pub last_error: Option<String>,
    pub local_size: Option<u64>,
    pub remote_size: Option<u64>,
    pub sha256: Option<String>,
    pub uploaded_at_ms: Option<i64>,
    pub next_retry_ms: Option<i64>,
    pub local_deleted_at_ms: Option<i64>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, Default)]
pub struct ExportedHour {
    pub exported_at_ms: i64,
    pub tables: Vec<String>,
    pub cleaned_at_ms: Option<i64>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, Default)]
pub struct UploadState {
    pub objects: BTreeMap<String, ObjectState>,
    pub exported_hours: BTreeMap<String, ExportedHour>,
}

impl UploadState {
    pub fn load(data_dir: &Path) -> Self {
        let path = state_path(data_dir);
        match fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes).unwrap_or_else(|e| {
                tracing::warn!(error = %e, path = %path.display(), "state file unreadable; starting fresh");
                UploadState::default()
            }),
            Err(_) => UploadState::default(),
        }
    }

    pub fn save(&self, data_dir: &Path) -> Result<()> {
        let path = state_path(data_dir);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
        }
        let tmp = path.with_extension("json.tmp");
        let bytes = serde_json::to_vec_pretty(self).context("serialize upload state")?;
        fs::write(&tmp, bytes).with_context(|| format!("write {}", tmp.display()))?;
        fs::rename(&tmp, &path).with_context(|| format!("rename {}", path.display()))?;
        Ok(())
    }
}

pub fn state_path(data_dir: &Path) -> PathBuf {
    data_dir.join("state").join("uploads.json")
}

/// "YYYY-MM-DD/HH" for a Unix-ms timestamp.
pub fn hour_key(ms: i64) -> String {
    let (date, hour) = collector::model::hour_bucket(ms);
    format!("{date}/{hour:02}")
}

/// Parse "YYYY-MM-DD/HH" into the hour start in Unix ms (UTC).
pub fn hour_key_to_start_ms(key: &str) -> Option<i64> {
    let (date, hour) = key.split_once('/')?;
    let hour: u32 = hour.parse().ok()?;
    let d = chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d").ok()?;
    let dt = d.and_hms_opt(hour, 0, 0)?;
    Some(dt.and_utc().timestamp_millis())
}

/// Object key for a parquet part: `{table}/date=YYYY-MM-DD/hour=HH/part.parquet`.
pub fn object_key(table: &str, hour_key: &str) -> String {
    let (date, hour) = hour_key.split_once('/').unwrap_or((hour_key, "00"));
    format!("{table}/date={date}/hour={hour}/part.parquet")
}

/// Local parquet path for a table/hour.
pub fn local_parquet_path(data_dir: &Path, table: &str, hour_key: &str) -> PathBuf {
    let (date, hour) = hour_key.split_once('/').unwrap_or((hour_key, "00"));
    data_dir
        .join("parquet")
        .join(table)
        .join(format!("date={date}"))
        .join(format!("hour={hour}"))
        .join("part.parquet")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hour_key_roundtrip() {
        let ms = 1_798_300_500_000_i64; // 2026-12-26T15:55:00Z
        let key = hour_key(ms);
        assert_eq!(key, "2026-12-26/15");
        assert_eq!(hour_key_to_start_ms(&key), Some(1_798_297_200_000));
        assert_eq!(
            object_key("book", &key),
            "book/date=2026-12-26/hour=15/part.parquet"
        );
    }

    #[test]
    fn state_save_load_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let mut st = UploadState::default();
        st.objects.insert(
            "book/date=2026-12-26/hour=15/part.parquet".into(),
            ObjectState {
                status: "uploaded".into(),
                table: "book".into(),
                hour_key: "2026-12-26/15".into(),
                attempts: 1,
                local_size: Some(10),
                remote_size: Some(10),
                uploaded_at_ms: Some(123),
                ..Default::default()
            },
        );
        st.save(dir.path()).unwrap();
        let back = UploadState::load(dir.path());
        assert_eq!(back.objects.len(), 1);
        assert_eq!(back.objects.values().next().unwrap().status, "uploaded");
    }
}
