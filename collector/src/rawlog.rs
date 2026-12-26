//! Hourly gzipped JSONL raw writer.
//!
//! Every received frame is written verbatim with a local receive timestamp
//! *before* any parsing. Files are written as `.jsonl.gz.part` and renamed
//! to `.jsonl.gz` when the hour rolls or on shutdown. Flushes happen every
//! `flush_interval`.

use crate::model::{hour_bucket, hour_start_ms, now_ms, RawLine};
use anyhow::{Context, Result};
use flate2::write::GzEncoder;
use flate2::Compression;
use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::sync::mpsc;
use tracing::{error, info, warn};

struct OpenFile {
    date: String,
    hour: u8,
    part_path: PathBuf,
    final_path: PathBuf,
    enc: GzEncoder<BufWriter<File>>,
}

#[derive(Clone)]
pub struct RawWriter {
    tx: mpsc::Sender<RawLine>,
}

impl RawWriter {
    /// Spawn the writer task. Returns a handle for sending lines and the
    /// task join handle (completes after the channel is closed and all
    /// open files are finalized).
    pub fn spawn(
        data_dir: PathBuf,
        channel_size: usize,
        flush_interval: Duration,
    ) -> (RawWriter, tokio::task::JoinHandle<()>) {
        let (tx, rx) = mpsc::channel(channel_size.max(1));
        let handle = tokio::spawn(writer_task(rx, data_dir, flush_interval));
        (RawWriter { tx }, handle)
    }

    /// Send a line, applying backpressure if the writer is behind.
    pub async fn send(&self, line: RawLine) -> Result<()> {
        self.tx
            .send(line)
            .await
            .map_err(|_| anyhow::anyhow!("raw writer channel closed"))
    }

    /// Close the channel (dropping this handle's sender) so the writer
    /// finalizes files; callers must drop any other clones first.
    pub fn close(self) {
        drop(self.tx);
    }
}

async fn writer_task(mut rx: mpsc::Receiver<RawLine>, data_dir: PathBuf, flush_interval: Duration) {
    let mut open: HashMap<String, OpenFile> = HashMap::new();
    let mut ticker = tokio::time::interval(flush_interval.max(Duration::from_millis(100)));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            maybe = rx.recv() => match maybe {
                Some(line) => {
                    if let Err(e) = write_line(&mut open, &data_dir, line) {
                        error!(error = %e, "failed to write raw line");
                    }
                }
                None => break,
            },
            _ = ticker.tick() => {
                flush_all(&mut open);
            }
        }
    }
    let finalized = finalize_all(&mut open);
    info!("raw writer finalized {finalized} file(s)");
}

fn write_line(open: &mut HashMap<String, OpenFile>, data_dir: &Path, line: RawLine) -> Result<()> {
    let (date, hour) = hour_bucket(line.recv_ts_ms);
    let needs_new = match open.get(&line.stream) {
        Some(f) => f.date != date || f.hour != hour,
        None => true,
    };
    if needs_new {
        if let Some(old) = open.remove(&line.stream) {
            finalize_file(old)?;
        }
        let new_file = open_file(data_dir, &line.stream, &date, hour, line.recv_ts_ms)?;
        open.insert(line.stream.clone(), new_file);
    }
    let file = open.get_mut(&line.stream).expect("just opened");
    let mut buf = serde_json::to_vec(&line).context("serialize raw line")?;
    buf.push(b'\n');
    file.enc.write_all(&buf).context("write gzip")?;
    Ok(())
}

fn open_file(
    data_dir: &Path,
    stream: &str,
    date: &str,
    hour: u8,
    opened_ms: i64,
) -> Result<OpenFile> {
    let dir = data_dir
        .join("raw")
        .join(stream)
        .join(format!("date={date}"))
        .join(format!("hour={hour:02}"));
    fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
    let hour_ms = hour_start_ms(opened_ms);
    let base = format!("part-{hour_ms}-{opened_ms}.jsonl.gz");
    let final_path = dir.join(&base);
    let part_path = dir.join(format!("{base}.part"));
    let file =
        File::create(&part_path).with_context(|| format!("create {}", part_path.display()))?;
    let enc = GzEncoder::new(BufWriter::new(file), Compression::default());
    Ok(OpenFile {
        date: date.to_string(),
        hour,
        part_path,
        final_path,
        enc,
    })
}

fn flush_one(file: &mut OpenFile) {
    if let Err(e) = file.enc.flush() {
        warn!(error = %e, "gzip flush failed");
    }
    if let Err(e) = file.enc.get_mut().flush() {
        warn!(error = %e, "bufwriter flush failed");
    }
}

fn flush_all(open: &mut HashMap<String, OpenFile>) {
    for file in open.values_mut() {
        flush_one(file);
    }
}

fn finalize_file(mut file: OpenFile) -> Result<()> {
    flush_one(&mut file);
    let mut bw = file.enc.finish().context("finish gzip stream")?;
    bw.flush().context("flush gzip file")?;
    drop(bw);
    if file.final_path.exists() {
        // Should not happen (unique part name), but avoid clobbering.
        warn!(path = %file.final_path.display(), "final raw file already exists");
    }
    fs::rename(&file.part_path, &file.final_path).with_context(|| {
        format!(
            "rename {} -> {}",
            file.part_path.display(),
            file.final_path.display()
        )
    })?;
    Ok(())
}

fn finalize_all(open: &mut HashMap<String, OpenFile>) -> usize {
    let mut finalized = 0;
    for (_, file) in open.drain() {
        match finalize_file(file) {
            Ok(()) => finalized += 1,
            Err(e) => error!(error = %e, "failed to finalize raw file"),
        }
    }
    finalized
}

/// Rename leftover `.part` files from a previous crash to their final name.
pub fn recover_partial_files(data_dir: &Path) -> Result<usize> {
    let raw_root = data_dir.join("raw");
    if !raw_root.exists() {
        return Ok(0);
    }
    let mut renamed = 0;
    let mut stack = vec![raw_root];
    while let Some(dir) = stack.pop() {
        let entries = match fs::read_dir(&dir) {
            Ok(e) => e,
            Err(_) => continue,
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
                if let Some(stripped) = name.strip_suffix(".part") {
                    let final_path = path.with_file_name(stripped);
                    match fs::rename(&path, &final_path) {
                        Ok(()) => renamed += 1,
                        Err(e) => {
                            warn!(error = %e, path = %path.display(), "could not recover partial file")
                        }
                    }
                }
            }
        }
    }
    Ok(renamed)
}

/// Build a RawLine with the current local receive timestamp.
pub fn raw_line(stream: &str, conn_id: u32, frame_id: u64, kind: &str, raw: String) -> RawLine {
    let ns = crate::model::now_ns();
    RawLine {
        recv_ts_ms: ns / 1_000_000,
        recv_ts_ns: ns,
        stream: stream.to_string(),
        conn_id,
        frame_id,
        kind: kind.to_string(),
        raw,
    }
}

/// Current time helper re-exported for tasks.
pub fn current_ms() -> i64 {
    now_ms()
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::read::GzDecoder;
    use std::io::Read;

    #[tokio::test]
    async fn writes_and_rotates_hourly_gzip_files() {
        let dir = tempfile::tempdir().unwrap();
        let (writer, handle) =
            RawWriter::spawn(dir.path().to_path_buf(), 16, Duration::from_millis(50));
        // 15:55 and 16:05 on 2026-12-26
        let t1 = 1_798_300_500_000_i64;
        let t2 = t1 + 600_000;
        writer
            .send(RawLine {
                recv_ts_ms: t1,
                recv_ts_ns: t1 * 1_000_000,
                stream: "market".into(),
                conn_id: 1,
                frame_id: 1,
                kind: "text".into(),
                raw: "{\"a\":1}".into(),
            })
            .await
            .unwrap();
        writer
            .send(RawLine {
                recv_ts_ms: t1,
                recv_ts_ns: t1 * 1_000_000,
                stream: "market".into(),
                conn_id: 1,
                frame_id: 2,
                kind: "text".into(),
                raw: "{\"a\":2}".into(),
            })
            .await
            .unwrap();
        writer
            .send(RawLine {
                recv_ts_ms: t2,
                recv_ts_ns: t2 * 1_000_000,
                stream: "market".into(),
                conn_id: 1,
                frame_id: 3,
                kind: "text".into(),
                raw: "{\"a\":3}".into(),
            })
            .await
            .unwrap();
        writer.close();
        handle.await.unwrap();

        let h15 = dir.path().join("raw/market/date=2026-12-26/hour=15");
        let h16 = dir.path().join("raw/market/date=2026-12-26/hour=16");
        let f15: Vec<_> = fs::read_dir(&h15)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().map(|x| x == "gz").unwrap_or(false))
            .collect();
        let f16: Vec<_> = fs::read_dir(&h16)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().map(|x| x == "gz").unwrap_or(false))
            .collect();
        assert_eq!(f15.len(), 1);
        assert_eq!(f16.len(), 1);
        // No .part files remain.
        assert!(fs::read_dir(&h15).unwrap().all(|e| !e
            .unwrap()
            .file_name()
            .to_string_lossy()
            .ends_with(".part")));

        let mut text = String::new();
        GzDecoder::new(File::open(&f15[0]).unwrap())
            .read_to_string(&mut text)
            .unwrap();
        let lines: Vec<RawLine> = text
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0].frame_id, 1);
        assert_eq!(lines[1].raw, "{\"a\":2}");
        let mut text16 = String::new();
        GzDecoder::new(File::open(&f16[0]).unwrap())
            .read_to_string(&mut text16)
            .unwrap();
        let lines16: Vec<RawLine> = text16
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines16.len(), 1);
        assert_eq!(lines16[0].raw, "{\"a\":3}");
    }

    #[test]
    fn recovers_partial_files() {
        let dir = tempfile::tempdir().unwrap();
        let h = dir.path().join("raw/market/date=2026-12-26/hour=15");
        fs::create_dir_all(&h).unwrap();
        fs::write(h.join("part-1.jsonl.gz.part"), b"x").unwrap();
        let n = recover_partial_files(dir.path()).unwrap();
        assert_eq!(n, 1);
        assert!(h.join("part-1.jsonl.gz").exists());
        assert!(!h.join("part-1.jsonl.gz.part").exists());
    }
}
