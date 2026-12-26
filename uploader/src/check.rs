//! `check` command: report missing/unresolved windows, recorded gaps,
//! unuploaded Parquet files and raw hours that were not exported.

use crate::state::{hour_key, hour_key_to_start_ms, UploadState};
use crate::upload::scan_parquet_files;
use collector::model::{hour_start_ms, slug_for, GapRecord, RawLine};
use collector::windows::list_windows;
use flate2::read::GzDecoder;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{BufRead, BufReader};
use std::path::Path;

#[derive(Debug, Default, Serialize)]
pub struct GapDetail {
    pub gap_kind: String,
    pub stream: String,
    pub asset: Option<String>,
    pub slug: Option<String>,
    pub start_ts_ms: i64,
    pub end_ts_ms: i64,
    pub duration_ms: i64,
    pub detail: String,
}

#[derive(Debug, Default, Serialize)]
pub struct UnuploadedFile {
    pub key: String,
    pub local_size: u64,
    pub status: String,
    pub attempts: u32,
    pub last_error: Option<String>,
    pub next_retry_ms: Option<i64>,
}

#[derive(Debug, Default, Serialize)]
pub struct CheckReport {
    pub now_ms: i64,
    pub range_start_ms: i64,
    pub range_end_ms: i64,
    pub expected_windows: usize,
    pub windows_present: usize,
    pub missing_windows: Vec<String>,
    pub unresolved_windows: Vec<String>,
    pub gap_count: usize,
    pub gaps_by_kind: BTreeMap<String, usize>,
    pub gaps: Vec<GapDetail>,
    pub parquet_files: usize,
    pub uploaded_verified: usize,
    pub unuploaded_files: Vec<UnuploadedFile>,
    pub raw_hours_not_exported: Vec<String>,
    pub exported_hours: usize,
    pub ok: bool,
}

/// Run the check over `[now - hours*3600e3, now]`.
pub fn run_check(
    data_dir: &Path,
    state: &UploadState,
    assets: &[String],
    window_seconds: i64,
    resolution_timeout_seconds: i64,
    now_ms: i64,
    hours: i64,
) -> CheckReport {
    let hours = hours.max(1);
    let range_end = hour_start_ms(now_ms) + 3_600_000;
    let range_start = hour_start_ms(now_ms) - (hours - 1) * 3_600_000;
    let mut report = CheckReport {
        now_ms,
        range_start_ms: range_start,
        range_end_ms: range_end,
        ..Default::default()
    };

    // Windows
    let windows = list_windows(data_dir);
    let present: BTreeSet<String> = windows.iter().map(|w| w.slug.clone()).collect();
    let settled_cutoff_ms =
        now_ms - (window_seconds + resolution_timeout_seconds + 60).max(60) * 1000;
    let mut ts = range_start / 1000;
    let range_end_s = range_end / 1000;
    while ts < range_end_s {
        if ts * 1000 + window_seconds * 1000 <= settled_cutoff_ms {
            for asset in assets {
                let slug = slug_for(asset, ts);
                report.expected_windows += 1;
                if present.contains(&slug) {
                    report.windows_present += 1;
                } else {
                    report.missing_windows.push(slug);
                }
            }
        }
        ts += window_seconds;
    }
    for w in &windows {
        let wms = w.window_ts * 1000;
        if wms >= range_start && wms < range_end && !w.is_resolved() {
            report.unresolved_windows.push(w.slug.clone());
        }
    }

    // Gaps from raw gap records
    let mut gap_details = Vec::new();
    let mut by_kind: BTreeMap<String, usize> = BTreeMap::new();
    let gap_root = data_dir.join("raw").join("gaps");
    if let Ok(dates) = fs::read_dir(&gap_root) {
        let mut files: Vec<_> = Vec::new();
        for d in dates.flatten() {
            let Ok(hours_it) = fs::read_dir(d.path()) else {
                continue;
            };
            for h in hours_it.flatten() {
                if let Ok(entries) = fs::read_dir(h.path()) {
                    for e in entries.flatten() {
                        let p = e.path();
                        if p.file_name()
                            .and_then(|n| n.to_str())
                            .map(|n| n.ends_with(".jsonl.gz"))
                            .unwrap_or(false)
                        {
                            files.push(p);
                        }
                    }
                }
            }
        }
        files.sort();
        for path in files {
            let Ok(file) = File::open(&path) else {
                continue;
            };
            let mut reader = BufReader::new(GzDecoder::new(file));
            let mut buf = String::new();
            loop {
                buf.clear();
                match reader.read_line(&mut buf) {
                    Ok(0) => break,
                    Ok(_) => {
                        let t = buf.trim_end_matches(['\n', '\r']);
                        if t.is_empty() {
                            continue;
                        }
                        let Ok(rl) = serde_json::from_str::<RawLine>(t) else {
                            continue;
                        };
                        if rl.recv_ts_ms < range_start || rl.recv_ts_ms >= range_end {
                            continue;
                        }
                        let Ok(g) = serde_json::from_str::<GapRecord>(&rl.raw) else {
                            continue;
                        };
                        *by_kind.entry(g.gap_kind.clone()).or_default() += 1;
                        gap_details.push(GapDetail {
                            gap_kind: g.gap_kind,
                            stream: g.stream,
                            asset: g.asset,
                            slug: g.slug,
                            start_ts_ms: g.start_ts_ms,
                            end_ts_ms: g.end_ts_ms,
                            duration_ms: g.duration_ms,
                            detail: g.detail,
                        });
                    }
                    Err(_) => break,
                }
            }
        }
    }
    report.gap_count = gap_details.len();
    report.gaps_by_kind = by_kind;
    gap_details.truncate(500);
    report.gaps = gap_details;

    // Parquet upload status
    for f in scan_parquet_files(data_dir) {
        report.parquet_files += 1;
        let key = f.object_key.clone();
        let entry = state.objects.get(&key);
        let verified = entry
            .map(|e| {
                e.status == "uploaded"
                    && e.remote_size == Some(f.size)
                    && e.local_size == Some(f.size)
            })
            .unwrap_or(false);
        if verified {
            report.uploaded_verified += 1;
        } else {
            report.unuploaded_files.push(UnuploadedFile {
                key,
                local_size: f.size,
                status: entry
                    .map(|e| e.status.clone())
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| "pending".into()),
                attempts: entry.map(|e| e.attempts).unwrap_or(0),
                last_error: entry.and_then(|e| e.last_error.clone()),
                next_retry_ms: entry.and_then(|e| e.next_retry_ms),
            });
        }
    }

    // Raw hours that have data but were never exported.
    let mut raw_hours: BTreeSet<String> = BTreeSet::new();
    for stream in ["market", "binance", "gaps"] {
        let base = data_dir.join("raw").join(stream);
        let Ok(dates) = fs::read_dir(&base) else {
            continue;
        };
        for d in dates.flatten() {
            let dname = d.file_name().to_string_lossy().to_string();
            let Some(date) = dname.strip_prefix("date=") else {
                continue;
            };
            let Ok(hours_it) = fs::read_dir(d.path()) else {
                continue;
            };
            for h in hours_it.flatten() {
                let hname = h.file_name().to_string_lossy().to_string();
                let Some(hh) = hname.strip_prefix("hour=") else {
                    continue;
                };
                let hk = format!("{date}/{hh}");
                if let Some(ms) = hour_key_to_start_ms(&hk) {
                    if ms >= range_start && ms < range_end {
                        raw_hours.insert(hk);
                    }
                }
            }
        }
    }
    for hk in raw_hours {
        if !state.exported_hours.contains_key(&hk) {
            report.raw_hours_not_exported.push(hk);
        }
    }
    report.exported_hours = state
        .exported_hours
        .keys()
        .filter(|hk| {
            hour_key_to_start_ms(hk)
                .map(|ms| ms >= range_start && ms < range_end)
                .unwrap_or(false)
        })
        .count();

    report.ok = report.missing_windows.is_empty()
        && report.unresolved_windows.is_empty()
        && report.gap_count == 0
        && report.unuploaded_files.is_empty()
        && report.raw_hours_not_exported.is_empty();
    let _ = hour_key(now_ms);
    report
}

pub fn print_report(report: &CheckReport) {
    println!(
        "check range {} .. {} (now {})",
        collector::model::ms_to_iso(report.range_start_ms),
        collector::model::ms_to_iso(report.range_end_ms),
        collector::model::ms_to_iso(report.now_ms)
    );
    println!(
        "windows: expected {} present {} missing {} unresolved {}",
        report.expected_windows,
        report.windows_present,
        report.missing_windows.len(),
        report.unresolved_windows.len()
    );
    for slug in &report.missing_windows {
        println!("  MISSING window {slug}");
    }
    for slug in &report.unresolved_windows {
        println!("  UNRESOLVED window {slug}");
    }
    println!("gaps: {}", report.gap_count);
    for (kind, n) in &report.gaps_by_kind {
        println!("  gap kind {kind}: {n}");
    }
    for g in &report.gaps {
        println!(
            "  GAP {} {} {} {}..{} ({} ms) {}",
            g.gap_kind,
            g.stream,
            g.slug
                .clone()
                .or_else(|| g.asset.clone())
                .unwrap_or_default(),
            g.start_ts_ms,
            g.end_ts_ms,
            g.duration_ms,
            g.detail
        );
    }
    println!(
        "parquet: {} files, {} uploaded+verified, {} not uploaded",
        report.parquet_files,
        report.uploaded_verified,
        report.unuploaded_files.len()
    );
    for u in &report.unuploaded_files {
        println!(
            "  UNUPLOADED {} size={} status={} attempts={}{}",
            u.key,
            u.local_size,
            u.status,
            u.attempts,
            u.last_error
                .as_ref()
                .map(|e| format!(" last_error={e}"))
                .unwrap_or_default()
        );
    }
    println!(
        "raw hours not exported: {} (exported hours in range: {})",
        report.raw_hours_not_exported.len(),
        report.exported_hours
    );
    for hk in &report.raw_hours_not_exported {
        println!("  NOT EXPORTED {hk}");
    }
    println!("status: {}", if report.ok { "OK" } else { "ISSUES" });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::local_parquet_path;
    use collector::model::{GapRecord, WindowMetadata};
    use flate2::write::GzEncoder;
    use flate2::Compression;
    use std::io::Write;

    fn write_gap(dir: &Path, recv_ms: i64, g: &GapRecord) {
        let hk = hour_key(recv_ms);
        let (date, hour) = hk.split_once('/').unwrap();
        let d = dir
            .join("raw")
            .join("gaps")
            .join(format!("date={date}"))
            .join(format!("hour={hour}"));
        fs::create_dir_all(&d).unwrap();
        let f = File::create(d.join("part-test.jsonl.gz")).unwrap();
        let mut enc = GzEncoder::new(f, Compression::default());
        let rl = RawLine {
            recv_ts_ms: recv_ms,
            recv_ts_ns: recv_ms * 1_000_000,
            stream: "gaps".into(),
            conn_id: 1,
            frame_id: 0,
            kind: "gap".into(),
            raw: serde_json::to_string(g).unwrap(),
        };
        enc.write_all(serde_json::to_string(&rl).unwrap().as_bytes())
            .unwrap();
        enc.write_all(b"\n").unwrap();
        enc.finish().unwrap();
    }

    #[test]
    fn reports_missing_unresolved_gaps_and_unuploaded() {
        let dir = tempfile::tempdir().unwrap();
        // now = 2026-12-26T16:00:00Z
        let now = 1_798_300_800_000_i64;
        let range_start = hour_start_ms(now) - 3_600_000; // 15:00
                                                          // Present + resolved window for 15:05 btc (1798297500).
        let mut ok_meta = WindowMetadata {
            slug: "btc-updown-5m-1798297500".into(),
            asset: "btc".into(),
            window_ts: 1_798_297_500,
            winning_outcome: Some("Up".into()),
            resolution_status: Some("resolved".into()),
            ..Default::default()
        };
        ok_meta.resolved_via = Some("ws".into());
        collector::windows::write_window(dir.path(), &ok_meta).unwrap();
        // Present + unresolved window for 15:10 btc (1798297800).
        let un_meta = WindowMetadata {
            slug: "btc-updown-5m-1798297800".into(),
            asset: "btc".into(),
            window_ts: 1_798_297_800,
            ..Default::default()
        };
        collector::windows::write_window(dir.path(), &un_meta).unwrap();
        // A gap in the range.
        write_gap(
            dir.path(),
            1_798_300_000_000,
            &GapRecord {
                gap_kind: "sequence_gap".into(),
                stream: "market".into(),
                asset: Some("up1".into()),
                slug: Some(ok_meta.slug.clone()),
                start_ts_ms: 1,
                end_ts_ms: 2,
                duration_ms: 1,
                conn_id: 1,
                detail: "expected 1, got 3".into(),
            },
        );
        // A parquet file that is not uploaded.
        let p = local_parquet_path(dir.path(), 1_798_297_200_000); // 2026-12-26T15:00:00Z
        fs::create_dir_all(p.parent().unwrap()).unwrap();
        fs::write(&p, b"PARQUET").unwrap();
        // Raw hour dir not exported.
        fs::create_dir_all(dir.path().join("raw/market/date=2026-12-26/hour=15")).unwrap();

        let state = UploadState::default();
        let rep = run_check(dir.path(), &state, &["btc".to_string()], 300, 120, now, 2);
        assert!(!rep.ok);
        assert!(!rep
            .missing_windows
            .contains(&"btc-updown-5m-1798297500".to_string()));
        assert!(!rep
            .missing_windows
            .contains(&"btc-updown-5m-1798297800".to_string()));
        // 15:15 was never recorded -> missing.
        assert!(rep
            .missing_windows
            .contains(&"btc-updown-5m-1798298100".to_string()));
        assert_eq!(
            rep.unresolved_windows,
            vec!["btc-updown-5m-1798297800".to_string()]
        );
        assert_eq!(rep.gap_count, 1);
        assert_eq!(rep.gaps_by_kind.get("sequence_gap"), Some(&1));
        assert_eq!(rep.parquet_files, 1);
        assert_eq!(rep.uploaded_verified, 0);
        assert_eq!(rep.unuploaded_files.len(), 1);
        assert_eq!(
            rep.unuploaded_files[0].key,
            "polymarket_orderbook_2026-12-26T15.parquet"
        );
        assert_eq!(
            rep.raw_hours_not_exported,
            vec!["2026-12-26/15".to_string()]
        );
        assert!(rep.range_start_ms == range_start);

        // JSON-serializable
        let json = serde_json::to_string(&rep).unwrap();
        assert!(json.contains("sequence_gap"));
    }

    #[test]
    fn ok_when_everything_present_and_uploaded() {
        let dir = tempfile::tempdir().unwrap();
        let now = 1_798_300_800_000_i64; // 16:00
                                         // Only check the 16:00 hour with no expected windows settled yet.
        let p = local_parquet_path(dir.path(), 1_798_300_800_000); // 2026-12-26T16:00:00Z
        fs::create_dir_all(p.parent().unwrap()).unwrap();
        fs::write(&p, b"PARQUET").unwrap();
        let key = crate::state::object_filename(1_798_300_800_000);
        let mut state = UploadState::default();
        state.objects.insert(
            key.clone(),
            crate::state::ObjectState {
                status: "uploaded".into(),
                hour_key: "2026-12-26/16".into(),
                local_size: Some(7),
                remote_size: Some(7),
                ..Default::default()
            },
        );
        state.exported_hours.insert(
            "2026-12-26/16".into(),
            crate::state::ExportedHour {
                exported_at_ms: 1,
                objects: vec![key],
                rows: 1,
                bytes: 7,
                cleaned_at_ms: None,
            },
        );
        fs::create_dir_all(dir.path().join("raw/market/date=2026-12-26/hour=16")).unwrap();
        let rep = run_check(dir.path(), &state, &["btc".to_string()], 300, 120, now, 1);
        assert!(rep.ok, "{rep:?}");
        assert_eq!(rep.uploaded_verified, 1);
        assert_eq!(rep.expected_windows, 0);
    }
}
