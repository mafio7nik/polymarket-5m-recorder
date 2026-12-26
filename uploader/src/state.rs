//! Persistent upload/export state (`data/state/uploads.json`) and the R2
//! object naming for the hourly events Parquet file.
//!
//! Object layout matches `polymarket-orderbook-collector`'s R2 archive:
//! a single file per UTC hour at the bucket root,
//! `polymarket_orderbook_{YYYY-MM-DDTHH}.parquet`.

use anyhow::{Context, Result};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

/// Filename prefix used by the reference R2 archive exporter.
pub const OBJECT_PREFIX: &str = "polymarket_orderbook_";

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, Default)]
pub struct ObjectState {
    /// "pending" | "uploaded" | "failed"
    pub status: String,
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
    /// Object keys (filenames) uploaded for this hour.
    #[serde(default)]
    pub objects: Vec<String>,
    #[serde(default)]
    pub rows: u64,
    #[serde(default)]
    pub bytes: u64,
    pub cleaned_at_ms: Option<i64>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, Default)]
pub struct UploadState {
    /// Keyed by R2 object key (the Parquet filename).
    pub objects: BTreeMap<String, ObjectState>,
    /// Keyed by `hour_key` ("YYYY-MM-DD/HH").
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

/// R2 object key / filename for the hourly events Parquet file:
/// `polymarket_orderbook_{YYYY-MM-DDTHH}.parquet` (same as the reference
/// collector's R2 archive).
pub fn object_filename(hour_start_ms: i64) -> String {
    let (date, hour) = collector::model::hour_bucket(hour_start_ms);
    format!("{OBJECT_PREFIX}{date}T{hour:02}.parquet")
}

/// Inverse of [`object_filename`]: returns "YYYY-MM-DD/HH".
pub fn hour_key_from_object_filename(name: &str) -> Option<String> {
    let rest = name.strip_prefix(OBJECT_PREFIX)?.strip_suffix(".parquet")?;
    let (date, hour) = rest.split_once('T')?;
    if date.len() != 10 || hour.len() != 2 {
        return None;
    }
    Some(format!("{date}/{hour}"))
}

/// Local staging path of the hourly Parquet file.
pub fn local_parquet_path(data_dir: &Path, hour_start_ms: i64) -> PathBuf {
    data_dir
        .join("parquet")
        .join(object_filename(hour_start_ms))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hour_key_and_object_filename_roundtrip() {
        let ms = 1_798_297_200_000_i64; // 2026-12-26T15:00:00Z
        assert_eq!(hour_key(ms), "2026-12-26/15");
        assert_eq!(hour_key_to_start_ms("2026-12-26/15"), Some(ms));
        let name = object_filename(ms);
        assert_eq!(name, "polymarket_orderbook_2026-12-26T15.parquet");
        assert_eq!(
            hour_key_from_object_filename(&name).as_deref(),
            Some("2026-12-26/15")
        );
        assert_eq!(hour_key_from_object_filename("book.parquet"), None);
        assert_eq!(
            hour_key_from_object_filename("other_2026-12-26T15.parquet"),
            None
        );
    }

    #[test]
    fn state_save_load_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let mut st = UploadState::default();
        let key = "polymarket_orderbook_2026-12-26T15.parquet".to_string();
        st.objects.insert(
            key.clone(),
            ObjectState {
                status: "uploaded".into(),
                hour_key: "2026-12-26/15".into(),
                attempts: 1,
                local_size: Some(10),
                remote_size: Some(10),
                uploaded_at_ms: Some(123),
                ..Default::default()
            },
        );
        st.exported_hours.insert(
            "2026-12-26/15".into(),
            ExportedHour {
                exported_at_ms: 100,
                objects: vec![key],
                rows: 5,
                bytes: 10,
                cleaned_at_ms: None,
            },
        );
        st.save(dir.path()).unwrap();
        let back = UploadState::load(dir.path());
        assert_eq!(back.objects.len(), 1);
        assert_eq!(back.objects.values().next().unwrap().status, "uploaded");
        assert_eq!(back.exported_hours["2026-12-26/15"].objects.len(), 1);
    }
}
