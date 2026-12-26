//! Polymarket 5-minute Up/Down collector binary.

use anyhow::Result;
use clap::Parser;
use collector::config::{ensure_dirs, CollectorConfig};
use collector::gamma::GammaClient;
use collector::rawlog::{recover_partial_files, RawWriter};
use collector::scheduler::Coordinator;
use collector::ws_binance;
use collector::ws_market;
use std::path::PathBuf;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tracing::info;

#[derive(Debug, Parser)]
#[command(
    name = "collector",
    about = "Polymarket 5m Up/Down + Binance spot raw collector"
)]
struct Cli {
    /// Stop scheduling new windows after this many seconds (then wait for
    /// active windows to resolve). Overrides RUN_DURATION_SECONDS.
    #[arg(long)]
    duration_seconds: Option<u64>,
    /// Data directory (raw/, windows/, state/). Overrides DATA_DIR.
    #[arg(long)]
    data_dir: Option<PathBuf>,
}

fn init_tracing() {
    use tracing_subscriber::EnvFilter;
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(true)
        .init();
}

async fn wait_for_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = signal(SignalKind::terminate()).expect("install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let _ = dotenvy::dotenv();
    init_tracing();
    let cli = Cli::parse();
    let cfg = CollectorConfig::from_env()?.with_overrides(cli.data_dir, cli.duration_seconds);
    ensure_dirs(&cfg.data_dir)?;
    let recovered = recover_partial_files(&cfg.data_dir)?;
    if recovered > 0 {
        info!(recovered, "recovered leftover .part raw files");
    }
    info!(
        data_dir = %cfg.data_dir.display(),
        assets = ?cfg.assets,
        window_seconds = cfg.window_seconds,
        fetch_lead_seconds = cfg.fetch_lead_seconds,
        subscribe_lead_seconds = cfg.subscribe_lead_seconds,
        duration_seconds = ?cfg.duration_seconds,
        "starting collector"
    );

    let (writer, writer_handle) = RawWriter::spawn(
        cfg.data_dir.clone(),
        cfg.raw_channel_size,
        Duration::from_secs(cfg.flush_interval_seconds.max(1)),
    );
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    // Signal handler (SIGTERM / SIGINT) -> graceful shutdown.
    let sig_tx = shutdown_tx.clone();
    tokio::spawn(async move {
        wait_for_signal().await;
        info!("shutdown signal received");
        let _ = sig_tx.send(true);
    });

    let (events_tx, events_rx) = mpsc::channel(10_000);
    let (cmd_tx, cmd_rx) = mpsc::channel(1024);

    let binance_handle = tokio::spawn(ws_binance::run_binance_ws(
        cfg.clone(),
        writer.clone(),
        shutdown_rx.clone(),
    ));
    let market_handle = tokio::spawn(ws_market::run_market_ws(
        cfg.clone(),
        writer.clone(),
        events_tx,
        cmd_rx,
        shutdown_rx.clone(),
    ));

    let gamma = GammaClient::new(
        cfg.gamma_base_url.clone(),
        cfg.http_timeout_seconds,
        cfg.window_seconds,
    )?;
    let mut coordinator = Coordinator::new(cfg.clone(), gamma, writer.clone(), cmd_tx);
    let result = coordinator.run(events_rx, shutdown_rx.clone()).await;
    drop(coordinator);

    // Ensure tasks observe shutdown, then finalize the raw writer.
    let _ = shutdown_tx.send(true);
    let _ = market_handle.await;
    let _ = binance_handle.await;
    writer.close();
    let _ = writer_handle.await;
    info!("collector stopped");
    result
}
