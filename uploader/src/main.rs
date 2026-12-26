//! Uploader: raw JSONL -> zstd Parquet -> Cloudflare R2, with verified
//! uploads, retries across restarts, a 48 h local retention and a `check`
//! command for missing windows, gaps and unuploaded files.

mod check;
mod config;
mod exporter;
mod retention;
mod schema;
mod state;
mod upload;

use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use collector::model::now_ms;
use config::UploaderConfig;
use state::{hour_key, hour_key_to_start_ms, UploadState};
use std::sync::Arc;
use std::time::Duration;
use tracing::{error, info, warn};

#[derive(Parser, Debug)]
#[command(
    name = "uploader",
    about = "Export Polymarket 5m raw JSONL to Parquet and upload to R2"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Export completed UTC hours, upload to R2 and apply retention.
    Run,
    /// Export one or more hours once (without the long-running loop).
    Export {
        /// Specific hour as YYYY-MM-DD/HH (UTC).
        #[arg(long)]
        hour: Option<String>,
        /// Export every completed hour within CATCHUP_HOURS.
        #[arg(long)]
        all: bool,
        /// Export only; do not upload to R2.
        #[arg(long)]
        no_upload: bool,
    },
    /// Check for missing windows, gaps, unexported hours and unuploaded files.
    Check {
        /// Number of UTC hours to look back (including the current hour).
        #[arg(long, default_value_t = 24)]
        hours: i64,
        /// Print the report as JSON.
        #[arg(long)]
        json: bool,
    },
}

fn init_tracing() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
}

fn print_export_summary(s: &exporter::ExportSummary) {
    println!(
        "hour {} exported -> {} rows={} bytes={} (parse_errors={})",
        s.hour_key, s.object_key, s.rows, s.bytes, s.parse_errors
    );
    for (kind, n) in &s.rows_by_type {
        println!("  {:<20} rows={}", kind, n);
    }
    if s.rows_by_type.is_empty() {
        println!("  (no rows)");
    }
}

fn print_upload_summary(r: &upload::UploadReport) {
    println!(
        "upload: scanned={} uploaded={} verified_skip={} failed={} pending={}",
        r.scanned, r.uploaded, r.skipped_verified, r.failed, r.pending
    );
}

fn print_retention_summary(r: &retention::RetentionReport) {
    println!(
        "retention: parquet_deleted={} raw_hours_cleaned={} windows_deleted={}",
        r.parquet_deleted, r.raw_hours_cleaned, r.windows_deleted
    );
}

/// Export the given hour starts (Unix ms). Returns the number exported.
fn export_hours(
    cfg: &UploaderConfig,
    state: &mut UploadState,
    hours: &[i64],
    now: i64,
) -> Result<usize> {
    let mut n = 0;
    for &h in hours {
        match exporter::export_hour(&cfg.data_dir, state, h, now, cfg.window_seconds) {
            Ok(summary) => {
                print_export_summary(&summary);
                info!(
                    hour = %summary.hour_key,
                    object = %summary.object_key,
                    rows = summary.rows,
                    bytes = summary.bytes,
                    "exported hour"
                );
                n += 1;
            }
            Err(e) => {
                error!(hour = %hour_key(h), error = %format!("{e:#}"), "export failed");
            }
        }
    }
    Ok(n)
}

async fn cmd_export(
    cfg: &UploaderConfig,
    hour: Option<String>,
    all: bool,
    no_upload: bool,
) -> Result<()> {
    let mut state = UploadState::load(&cfg.data_dir);
    let now = now_ms();
    let hours: Vec<i64> = if let Some(hk) = hour {
        match hour_key_to_start_ms(&hk) {
            Some(ms) if ms % 3_600_000 == 0 => vec![ms],
            _ => bail!("--hour must be YYYY-MM-DD/HH (UTC), got {hk:?}"),
        }
    } else {
        let completed =
            exporter::list_completed_hours(&cfg.data_dir, now, cfg.export_delay_seconds);
        let cutoff = now - cfg.catchup_hours * 3_600_000;
        completed
            .into_iter()
            .filter(|h| *h >= cutoff)
            .filter(|h| all || !state.exported_hours.contains_key(&hour_key(*h)))
            .collect()
    };
    if hours.is_empty() {
        println!("nothing to export");
    }
    let exported = export_hours(cfg, &mut state, &hours, now)?;
    if !no_upload {
        let store = upload::build_store(cfg)?;
        if store.is_none() {
            warn!("R2_* environment variables are not all set; skipping upload (objects stay pending)");
            println!("upload skipped: R2 not configured");
        }
        let report =
            upload::process_uploads(&cfg.data_dir, &mut state, store.as_deref(), now, true).await?;
        print_upload_summary(&report);
        let ret = retention::run_retention(&cfg.data_dir, &mut state, now, cfg.retention_hours);
        print_retention_summary(&ret);
    }
    state.save(&cfg.data_dir)?;
    println!("done: {exported} hour(s) exported");
    Ok(())
}

async fn cmd_run(cfg: &UploaderConfig) -> Result<()> {
    let store: Option<Arc<dyn object_store::ObjectStore>> = upload::build_store(cfg)?;
    if store.is_none() {
        warn!("R2_* environment variables are not all set; exports will stay pending until configured");
    }
    info!(?cfg, "uploader starting");
    let mut state = UploadState::load(&cfg.data_dir);
    let mut shutdown = false;
    let mut signal = Box::pin(async {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            let mut term = signal(SignalKind::terminate()).expect("install SIGTERM handler");
            tokio::select! {
                _ = term.recv() => {}
                _ = tokio::signal::ctrl_c() => {}
            }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
        }
    });

    loop {
        let now = now_ms();
        let cutoff = now - cfg.catchup_hours * 3_600_000;
        let hours: Vec<i64> =
            exporter::list_completed_hours(&cfg.data_dir, now, cfg.export_delay_seconds)
                .into_iter()
                .filter(|h| *h >= cutoff)
                .filter(|h| !state.exported_hours.contains_key(&hour_key(*h)))
                .collect();
        if !hours.is_empty() {
            export_hours(cfg, &mut state, &hours, now)?;
        }
        match upload::process_uploads(&cfg.data_dir, &mut state, store.as_deref(), now, false).await
        {
            Ok(r) => {
                if r.uploaded > 0 || r.failed > 0 || r.pending > 0 {
                    info!(
                        uploaded = r.uploaded,
                        failed = r.failed,
                        pending = r.pending,
                        "upload pass"
                    );
                }
            }
            Err(e) => error!(error = %format!("{e:#}"), "upload pass failed"),
        }
        let ret = retention::run_retention(&cfg.data_dir, &mut state, now, cfg.retention_hours);
        if ret.parquet_deleted > 0 || ret.raw_hours_cleaned > 0 || ret.windows_deleted > 0 {
            info!(
                parquet_deleted = ret.parquet_deleted,
                raw_hours_cleaned = ret.raw_hours_cleaned,
                windows_deleted = ret.windows_deleted,
                "retention pass"
            );
        }
        if let Err(e) = state.save(&cfg.data_dir) {
            error!(error = %format!("{e:#}"), "failed to save upload state");
        }

        tokio::select! {
            _ = &mut signal => {
                shutdown = true;
                info!("shutdown signal received");
            }
            _ = tokio::time::sleep(Duration::from_secs(cfg.loop_interval_seconds.max(1))) => {}
        }
        if shutdown {
            break;
        }
    }
    state.save(&cfg.data_dir)?;
    info!("uploader stopped");
    Ok(())
}

fn cmd_check(cfg: &UploaderConfig, hours: i64, json: bool) -> Result<()> {
    let state = UploadState::load(&cfg.data_dir);
    let now = now_ms();
    let report = check::run_check(
        &cfg.data_dir,
        &state,
        &cfg.assets,
        cfg.window_seconds,
        cfg.resolution_timeout_seconds,
        now,
        hours,
    );
    if json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        check::print_report(&report);
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let _ = dotenvy::dotenv();
    init_tracing();
    let cli = Cli::parse();
    let cfg = UploaderConfig::from_env().context("load uploader config")?;
    match cli.command {
        Command::Run => cmd_run(&cfg).await,
        Command::Export {
            hour,
            all,
            no_upload,
        } => cmd_export(&cfg, hour, all, no_upload).await,
        Command::Check { hours, json } => cmd_check(&cfg, hours, json),
    }?;
    Ok(())
}
