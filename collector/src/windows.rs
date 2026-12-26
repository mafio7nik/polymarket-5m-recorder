//! Per-window metadata persistence (`windows/<slug>.json`).

use crate::model::WindowMetadata;
use anyhow::{Context, Result};
use std::fs;
use std::path::{Path, PathBuf};

pub fn windows_dir(data_dir: &Path) -> PathBuf {
    data_dir.join("windows")
}

pub fn window_path(data_dir: &Path, slug: &str) -> PathBuf {
    windows_dir(data_dir).join(format!("{slug}.json"))
}

/// Atomically write a window metadata file (temp file + rename).
pub fn write_window(data_dir: &Path, meta: &WindowMetadata) -> Result<()> {
    let dir = windows_dir(data_dir);
    fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
    let path = window_path(data_dir, &meta.slug);
    let tmp = path.with_extension("json.tmp");
    let bytes = serde_json::to_vec_pretty(meta).context("serialize window metadata")?;
    fs::write(&tmp, bytes).with_context(|| format!("write {}", tmp.display()))?;
    fs::rename(&tmp, &path).with_context(|| format!("rename {}", path.display()))?;
    Ok(())
}

/// Read a window metadata file by slug.
pub fn read_window(data_dir: &Path, slug: &str) -> Option<WindowMetadata> {
    let path = window_path(data_dir, slug);
    let bytes = fs::read(path).ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// List all window metadata files, sorted by slug.
pub fn list_windows(data_dir: &Path) -> Vec<WindowMetadata> {
    let dir = windows_dir(data_dir);
    let mut out = Vec::new();
    let Ok(entries) = fs::read_dir(&dir) else {
        return out;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        if let Ok(bytes) = fs::read(&path) {
            if let Ok(meta) = serde_json::from_slice::<WindowMetadata>(&bytes) {
                out.push(meta);
            }
        }
    }
    out.sort_by(|a, b| a.slug.cmp(&b.slug));
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_read_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let meta = WindowMetadata {
            slug: "btc-updown-5m-1798300500".into(),
            asset: "btc".into(),
            window_ts: 1_798_300_500,
            up_asset_id: "up".into(),
            down_asset_id: "down".into(),
            ..Default::default()
        };
        write_window(dir.path(), &meta).unwrap();
        let back = read_window(dir.path(), &meta.slug).unwrap();
        assert_eq!(back.up_asset_id, "up");
        assert_eq!(list_windows(dir.path()).len(), 1);
        assert!(!dir
            .path()
            .join("windows")
            .join("btc-updown-5m-1798300500.json.tmp")
            .exists());
    }
}
