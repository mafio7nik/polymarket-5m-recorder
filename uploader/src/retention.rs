//! Local retention: delete raw JSONL and Parquet files only after their
//! Parquet objects were verified on R2 and the retention window (48 h by
//! default) has elapsed since upload.

use crate::state::{hour_key_to_start_ms, object_key, UploadState};
use crate::upload::scan_parquet_files;
use collector::windows::list_windows;
use std::fs;
use std::path::Path;
use tracing::info;

#[derive(Debug, Default, Clone)]
pub struct RetentionReport {
    pub parquet_deleted: usize,
    pub raw_hours_cleaned: usize,
    pub windows_deleted: usize,
}

pub fn run_retention(
    data_dir: &Path,
    state: &mut UploadState,
    now_ms: i64,
    retention_hours: i64,
) -> RetentionReport {
    let retention_ms = retention_hours.saturating_mul(3_600_000);
    let mut report = RetentionReport::default();

    // 1. Delete local Parquet files that are verified uploaded and old enough.
    for f in scan_parquet_files(data_dir) {
        let key = object_key(&f.table, &f.hour_key);
        let Some(entry) = state.objects.get_mut(&key) else {
            continue;
        };
        let verified = entry.status == "uploaded"
            && entry.remote_size == Some(f.size)
            && entry.local_size == Some(f.size);
        let old_enough = entry
            .uploaded_at_ms
            .map(|u| now_ms >= u.saturating_add(retention_ms))
            .unwrap_or(false);
        if verified && old_enough && entry.local_deleted_at_ms.is_none() {
            match fs::remove_file(&f.path) {
                Ok(()) => {
                    entry.local_deleted_at_ms = Some(now_ms);
                    report.parquet_deleted += 1;
                    info!(key = %key, "deleted local parquet after retention");
                }
                Err(e) => {
                    tracing::warn!(key = %key, error = %e, "failed to delete local parquet");
                }
            }
        }
    }

    // 2. Clean raw hour directories and window files when every exported
    //    table for the hour is uploaded, verified and past retention.
    let hour_keys: Vec<String> = state.exported_hours.keys().cloned().collect();
    for hk in hour_keys {
        let (tables, already_cleaned) = {
            let Some(e) = state.exported_hours.get(&hk) else {
                continue;
            };
            (e.tables.clone(), e.cleaned_at_ms.is_some())
        };
        if already_cleaned || tables.is_empty() {
            continue;
        }
        let mut all_ok = true;
        for table in &tables {
            let key = object_key(table, &hk);
            match state.objects.get(&key) {
                Some(o)
                    if o.status == "uploaded"
                        && o.remote_size == o.local_size
                        && o.uploaded_at_ms
                            .map(|u| now_ms >= u.saturating_add(retention_ms))
                            .unwrap_or(false) => {}
                _ => {
                    all_ok = false;
                    break;
                }
            }
        }
        if !all_ok {
            continue;
        }
        // Do not clean an hour whose window files appeared after export.
        let (date, hour) = hk.split_once('/').unwrap_or((hk.as_str(), "00"));
        let hour_start = hour_key_to_start_ms(&hk).unwrap_or(0);
        let hour_end = hour_start + 3_600_000;
        let hour_windows: Vec<_> = list_windows(data_dir)
            .into_iter()
            .filter(|m| {
                let wms = m.window_ts * 1000;
                wms >= hour_start && wms < hour_end
            })
            .collect();
        if !hour_windows.is_empty() && !tables.iter().any(|t| t == "window_metadata") {
            continue;
        }
        for stream in ["market", "binance", "gaps"] {
            let dir = data_dir
                .join("raw")
                .join(stream)
                .join(format!("date={date}"))
                .join(format!("hour={hour}"));
            if dir.exists() && fs::remove_dir_all(&dir).is_ok() {
                report.raw_hours_cleaned += 1;
            }
        }
        for meta in hour_windows {
            let p = collector::windows::window_path(data_dir, &meta.slug);
            if fs::remove_file(&p).is_ok() {
                report.windows_deleted += 1;
            }
        }
        if let Some(e) = state.exported_hours.get_mut(&hk) {
            e.cleaned_at_ms = Some(now_ms);
        }
        info!(hour = %hk, "cleaned raw hour after verified upload + retention");
    }
    report
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::{local_parquet_path, ExportedHour, ObjectState};
    use collector::model::WindowMetadata;

    fn setup(dir: &Path) {
        // Raw hour dirs
        for stream in ["market", "binance", "gaps"] {
            let d = dir
                .join("raw")
                .join(stream)
                .join("date=2026-12-26")
                .join("hour=15");
            fs::create_dir_all(&d).unwrap();
            fs::write(d.join("part-1.jsonl.gz"), b"x").unwrap();
        }
        // Window file for the hour
        let meta = WindowMetadata {
            slug: "btc-updown-5m-1798300500".into(),
            asset: "btc".into(),
            window_ts: 1_798_300_500,
            ..Default::default()
        };
        collector::windows::write_window(dir, &meta).unwrap();
        // Parquet file
        let p = local_parquet_path(dir, "book", "2026-12-26/15");
        fs::create_dir_all(p.parent().unwrap()).unwrap();
        fs::write(&p, b"PARQUET").unwrap();
    }

    fn state_with(uploaded_at_ms: i64, status: &str) -> UploadState {
        let mut st = UploadState::default();
        st.objects.insert(
            object_key("book", "2026-12-26/15"),
            ObjectState {
                status: status.into(),
                table: "book".into(),
                hour_key: "2026-12-26/15".into(),
                local_size: Some(7),
                remote_size: Some(7),
                uploaded_at_ms: Some(uploaded_at_ms),
                ..Default::default()
            },
        );
        st.exported_hours.insert(
            "2026-12-26/15".into(),
            ExportedHour {
                exported_at_ms: uploaded_at_ms,
                tables: vec!["book".into(), "window_metadata".into()],
                cleaned_at_ms: None,
            },
        );
        // window_metadata object uploaded at the same time
        st.objects.insert(
            object_key("window_metadata", "2026-12-26/15"),
            ObjectState {
                status: "uploaded".into(),
                table: "window_metadata".into(),
                hour_key: "2026-12-26/15".into(),
                local_size: Some(7),
                remote_size: Some(7),
                uploaded_at_ms: Some(uploaded_at_ms),
                ..Default::default()
            },
        );
        st
    }

    #[test]
    fn keeps_files_until_retention_elapses() {
        let dir = tempfile::tempdir().unwrap();
        setup(dir.path());
        let now = 10_000_000_000_i64;
        // Uploaded 47h ago -> keep everything.
        let mut st = state_with(now - 47 * 3_600_000, "uploaded");
        let rep = run_retention(dir.path(), &mut st, now, 48);
        assert_eq!(rep.parquet_deleted, 0);
        assert_eq!(rep.raw_hours_cleaned, 0);
        assert!(local_parquet_path(dir.path(), "book", "2026-12-26/15").exists());
        assert!(dir
            .path()
            .join("raw/market/date=2026-12-26/hour=15")
            .exists());
        assert!(collector::windows::window_path(dir.path(), "btc-updown-5m-1798300500").exists());
    }

    #[test]
    fn deletes_after_48h_when_verified() {
        let dir = tempfile::tempdir().unwrap();
        setup(dir.path());
        let now = 10_000_000_000_i64;
        let mut st = state_with(now - 49 * 3_600_000, "uploaded");
        let rep = run_retention(dir.path(), &mut st, now, 48);
        assert_eq!(rep.parquet_deleted, 1);
        assert_eq!(rep.raw_hours_cleaned, 3);
        assert_eq!(rep.windows_deleted, 1);
        assert!(!local_parquet_path(dir.path(), "book", "2026-12-26/15").exists());
        assert!(!dir
            .path()
            .join("raw/market/date=2026-12-26/hour=15")
            .exists());
        assert!(!collector::windows::window_path(dir.path(), "btc-updown-5m-1798300500").exists());
        assert!(st.exported_hours["2026-12-26/15"].cleaned_at_ms.is_some());
    }

    #[test]
    fn never_deletes_unverified_files() {
        let dir = tempfile::tempdir().unwrap();
        setup(dir.path());
        let now = 10_000_000_000_i64;
        let mut st = state_with(now - 49 * 3_600_000, "failed");
        let rep = run_retention(dir.path(), &mut st, now, 48);
        assert_eq!(rep.parquet_deleted, 0);
        assert_eq!(rep.raw_hours_cleaned, 0);
        assert!(local_parquet_path(dir.path(), "book", "2026-12-26/15").exists());
        assert!(dir
            .path()
            .join("raw/market/date=2026-12-26/hour=15")
            .exists());
    }
}
