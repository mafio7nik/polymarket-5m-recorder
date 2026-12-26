//! R2 (S3-compatible) upload with size verification, retry state and
//! restart-safe pending queue.

use crate::config::UploaderConfig;
use crate::state::{object_key, UploadState};
use anyhow::{Context, Result};
use bytes::Bytes;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use sha2::{Digest, Sha256};
use std::fs;
use std::path::{Path as FsPath, PathBuf};
use std::sync::Arc;
use tracing::info;

/// Build the R2 object store from the environment config. Returns None when
/// the R2_* variables are not all set.
pub fn build_store(cfg: &UploaderConfig) -> Result<Option<Arc<dyn ObjectStore>>> {
    if !cfg.r2_configured() {
        return Ok(None);
    }
    let endpoint = cfg.r2_endpoint.as_deref().unwrap_or_default();
    let bucket = cfg.r2_bucket.as_deref().unwrap_or_default();
    let access_key = cfg.r2_access_key.as_deref().unwrap_or_default();
    let secret_key = cfg.r2_secret_key.as_deref().unwrap_or_default();
    let builder = AmazonS3Builder::new()
        .with_bucket_name(bucket)
        .with_endpoint(endpoint)
        .with_access_key_id(access_key)
        .with_secret_access_key(secret_key)
        .with_region(cfg.r2_region.clone())
        .with_virtual_hosted_style_request(false)
        .with_allow_http(endpoint.starts_with("http://"));
    let store = builder.build().context("build R2 object store")?;
    Ok(Some(Arc::new(store)))
}

#[derive(Debug, Default, Clone)]
pub struct UploadReport {
    pub scanned: usize,
    pub uploaded: usize,
    pub failed: usize,
    pub skipped_verified: usize,
    pub pending: usize,
}

/// A local parquet file discovered under `data/parquet`.
pub struct LocalParquet {
    pub table: String,
    pub hour_key: String,
    pub path: PathBuf,
    pub size: u64,
}

/// Scan `data/parquet/{table}/date=*/hour=*/part.parquet`.
pub fn scan_parquet_files(data_dir: &FsPath) -> Vec<LocalParquet> {
    let mut out = Vec::new();
    let root = data_dir.join("parquet");
    let Ok(tables) = fs::read_dir(&root) else {
        return out;
    };
    for t in tables.flatten() {
        let table = t.file_name().to_string_lossy().to_string();
        let Ok(dates) = fs::read_dir(t.path()) else {
            continue;
        };
        for d in dates.flatten() {
            let dname = d.file_name().to_string_lossy().to_string();
            let Some(date) = dname.strip_prefix("date=") else {
                continue;
            };
            let Ok(hours) = fs::read_dir(d.path()) else {
                continue;
            };
            for h in hours.flatten() {
                let hname = h.file_name().to_string_lossy().to_string();
                let Some(hh) = hname.strip_prefix("hour=") else {
                    continue;
                };
                let path = h.path().join("part.parquet");
                if let Ok(md) = fs::metadata(&path) {
                    out.push(LocalParquet {
                        table: table.clone(),
                        hour_key: format!("{date}/{hh}"),
                        path,
                        size: md.len(),
                    });
                }
            }
        }
    }
    out.sort_by(|a, b| (&a.table, &a.hour_key).cmp(&(&b.table, &b.hour_key)));
    out
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    digest.iter().map(|b| format!("{b:02x}")).collect()
}

fn sanitize_error(err: &str) -> String {
    err.chars().take(300).collect()
}

async fn upload_and_verify(store: &dyn ObjectStore, key: &str, bytes: Bytes) -> Result<u64> {
    let path = Path::from(key);
    store
        .put(&path, PutPayload::from(bytes.clone()))
        .await
        .with_context(|| format!("PUT {key}"))?;
    let meta = store
        .head(&path)
        .await
        .with_context(|| format!("HEAD {key}"))?;
    let expected = bytes.len() as u64;
    if meta.size != expected {
        anyhow::bail!(
            "size mismatch for {key}: remote {} != local {expected}",
            meta.size
        );
    }
    Ok(meta.size)
}

fn mark_failed(
    state: &mut UploadState,
    key: &str,
    table: &str,
    hour_key: &str,
    err: String,
    now_ms: i64,
) {
    let e = state.objects.entry(key.to_string()).or_default();
    e.status = "failed".into();
    e.table = table.to_string();
    e.hour_key = hour_key.to_string();
    e.attempts = e.attempts.saturating_add(1);
    e.last_error = Some(sanitize_error(&err));
    let backoff_ms = 60_000_i64
        .saturating_mul(1_i64 << e.attempts.min(6))
        .min(3_600_000);
    e.next_retry_ms = Some(now_ms.saturating_add(backoff_ms));
}

/// Upload every local parquet file that is not yet verified. `force` ignores
/// the retry backoff. Pending/failed entries persist in `state` so retries
/// resume after a restart.
pub async fn process_uploads(
    data_dir: &FsPath,
    state: &mut UploadState,
    store: Option<&dyn ObjectStore>,
    now_ms: i64,
    force: bool,
) -> Result<UploadReport> {
    let files = scan_parquet_files(data_dir);
    let mut report = UploadReport {
        scanned: files.len(),
        ..Default::default()
    };

    // Reconcile state with local files (detect new/changed files).
    for f in &files {
        let key = object_key(&f.table, &f.hour_key);
        let entry = state.objects.entry(key).or_default();
        if entry.status.is_empty() {
            entry.status = "pending".into();
        }
        if entry.table.is_empty() {
            entry.table = f.table.clone();
        }
        if entry.hour_key.is_empty() {
            entry.hour_key = f.hour_key.clone();
        }
        if entry.local_size != Some(f.size) {
            if entry.status == "uploaded" {
                // Content changed since the verified upload: re-upload.
                entry.status = "pending".into();
                entry.remote_size = None;
                entry.uploaded_at_ms = None;
                entry.attempts = 0;
                entry.next_retry_ms = None;
                entry.last_error = None;
                entry.local_deleted_at_ms = None;
            }
            entry.local_size = Some(f.size);
        }
    }

    for f in &files {
        let key = object_key(&f.table, &f.hour_key);
        let snapshot = state.objects.get(&key).cloned().unwrap_or_default();
        if snapshot.status == "uploaded"
            && snapshot.local_size == Some(f.size)
            && snapshot.remote_size == Some(f.size)
        {
            report.skipped_verified += 1;
            continue;
        }
        if !force {
            if let Some(next) = snapshot.next_retry_ms {
                if now_ms < next {
                    report.pending += 1;
                    continue;
                }
            }
        }
        let Some(store) = store else {
            report.pending += 1;
            continue;
        };
        let bytes = match fs::read(&f.path) {
            Ok(b) => b,
            Err(e) => {
                mark_failed(
                    state,
                    &key,
                    &f.table,
                    &f.hour_key,
                    format!("read local file: {e}"),
                    now_ms,
                );
                report.failed += 1;
                continue;
            }
        };
        let local_size = bytes.len() as u64;
        match upload_and_verify(store, &key, Bytes::from(bytes.clone())).await {
            Ok(remote_size) => {
                let e = state.objects.entry(key.clone()).or_default();
                e.status = "uploaded".into();
                e.table = f.table.clone();
                e.hour_key = f.hour_key.clone();
                e.attempts = e.attempts.saturating_add(1);
                e.local_size = Some(local_size);
                e.remote_size = Some(remote_size);
                e.sha256 = Some(sha256_hex(&bytes));
                e.uploaded_at_ms = Some(now_ms);
                e.next_retry_ms = None;
                e.last_error = None;
                report.uploaded += 1;
                info!(key = %key, size = remote_size, "uploaded and verified");
            }
            Err(err) => {
                let msg = format!("{err:#}");
                mark_failed(state, &key, &f.table, &f.hour_key, msg.clone(), now_ms);
                report.failed += 1;
                info!(key = %key, error = %sanitize_error(&msg), "upload failed; will retry");
            }
        }
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::local_parquet_path;
    use object_store::memory::InMemory;

    fn write_dummy_parquet(data_dir: &FsPath, table: &str, hk: &str, bytes: &[u8]) {
        let p = local_parquet_path(data_dir, table, hk);
        fs::create_dir_all(p.parent().unwrap()).unwrap();
        fs::write(&p, bytes).unwrap();
    }

    #[tokio::test]
    async fn uploads_verifies_persists_and_retries() {
        let dir = tempfile::tempdir().unwrap();
        let hk = "2026-12-26/15";
        write_dummy_parquet(dir.path(), "book", hk, b"PARQUETDATA-1");
        let mut state = UploadState::default();

        // Without a store: pending.
        let r = process_uploads(dir.path(), &mut state, None, 1000, false)
            .await
            .unwrap();
        assert_eq!(r.pending, 1);
        assert_eq!(state.objects.values().next().unwrap().status, "pending");

        // With an in-memory store: uploaded + verified size.
        let store = InMemory::new();
        let r = process_uploads(dir.path(), &mut state, Some(&store), 2000, false)
            .await
            .unwrap();
        assert_eq!(r.uploaded, 1);
        let key = object_key("book", hk);
        let entry = state.objects.get(&key).unwrap();
        assert_eq!(entry.status, "uploaded");
        assert_eq!(entry.remote_size, Some(13));
        assert_eq!(entry.local_size, Some(13));
        assert_eq!(entry.uploaded_at_ms, Some(2000));
        assert!(entry.sha256.is_some());
        let meta = store.head(&Path::from(key.as_str())).await.unwrap();
        assert_eq!(meta.size, 13);

        // Restart: load state from disk, nothing re-uploaded.
        state.save(dir.path()).unwrap();
        let mut state2 = UploadState::load(dir.path());
        let r = process_uploads(dir.path(), &mut state2, Some(&store), 3000, false)
            .await
            .unwrap();
        assert_eq!(r.uploaded, 0);
        assert_eq!(r.skipped_verified, 1);

        // Changed local file -> re-upload.
        write_dummy_parquet(dir.path(), "book", hk, b"PARQUETDATA-2-LONGER");
        let r = process_uploads(dir.path(), &mut state2, Some(&store), 4000, false)
            .await
            .unwrap();
        assert_eq!(r.uploaded, 1);
        let entry = state2.objects.get(&key).unwrap();
        assert_eq!(entry.remote_size, Some(20));
        assert_eq!(entry.uploaded_at_ms, Some(4000));
    }
}
