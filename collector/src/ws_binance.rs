//! Binance spot price feed task (aggTrade streams for BTC/ETH/SOL).
//!
//! Every received frame is written verbatim to the raw "binance" stream with
//! a local receive timestamp. Reconnects with exponential backoff + jitter
//! and records gap rows for outages.

use crate::config::CollectorConfig;
use crate::gaps::emit_gap;
use crate::model::{now_ms, now_ns, GapRecord, RawLine};
use crate::rawlog::RawWriter;
use crate::ws_market::random_delay_ms;
use futures_util::{SinkExt, StreamExt};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tokio_tungstenite::tungstenite::Message;
use tracing::{info, warn};

pub const BINANCE_CONN_ID: u32 = 2;
const IDLE_TIMEOUT: Duration = Duration::from_secs(120);

pub async fn run_binance_ws(
    cfg: CollectorConfig,
    writer: RawWriter,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut frame_id: u64 = 0;
    let mut attempt: u32 = 0;
    let mut last_frame_ms: Option<i64> = None;
    let mut disconnected_since_ms: Option<i64> = None;

    loop {
        if *shutdown_rx.borrow() {
            break;
        }
        let connect_res = tokio::time::timeout(
            Duration::from_secs(15),
            tokio_tungstenite::connect_async(&cfg.binance_ws_url),
        )
        .await;
        let ws = match connect_res {
            Ok(Ok((ws, _))) => ws,
            Ok(Err(e)) => {
                warn!(error = %e, "binance WS connect failed");
                if disconnected_since_ms.is_none() {
                    disconnected_since_ms = Some(now_ms());
                }
                let delay = random_delay_ms(attempt, cfg.reconnect_base_ms, cfg.reconnect_max_ms);
                attempt = attempt.saturating_add(1);
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(delay)) => {}
                    _ = shutdown_rx.changed() => { if *shutdown_rx.borrow() { break; } }
                }
                continue;
            }
            Err(_) => {
                warn!("binance WS connect timed out");
                if disconnected_since_ms.is_none() {
                    disconnected_since_ms = Some(now_ms());
                }
                let delay = random_delay_ms(attempt, cfg.reconnect_base_ms, cfg.reconnect_max_ms);
                attempt = attempt.saturating_add(1);
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(delay)) => {}
                    _ = shutdown_rx.changed() => { if *shutdown_rx.borrow() { break; } }
                }
                continue;
            }
        };

        let connect_ms = now_ms();
        if let Some(since) = disconnected_since_ms.take() {
            let start = last_frame_ms.unwrap_or(since).min(connect_ms);
            emit_gap(
                &writer,
                BINANCE_CONN_ID,
                GapRecord {
                    gap_kind: "binance_disconnect".into(),
                    stream: "binance".into(),
                    asset: None,
                    slug: None,
                    start_ts_ms: start,
                    end_ts_ms: connect_ms,
                    duration_ms: 0,
                    conn_id: BINANCE_CONN_ID,
                    detail: "reconnected".into(),
                },
            )
            .await;
        }
        attempt = 0;
        info!("binance WS connected");
        let (mut write, mut read) = ws.split();
        let mut idle_tick = tokio::time::interval(Duration::from_secs(15));
        idle_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        idle_tick.tick().await;
        let mut last_activity = Instant::now();

        let close_reason: Option<String> = loop {
            tokio::select! {
                biased;
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        let _ = write.send(Message::Close(None)).await;
                        info!("binance WS task stopped");
                        return;
                    }
                }
                _ = idle_tick.tick() => {
                    if last_activity.elapsed() > IDLE_TIMEOUT {
                        let _ = write.send(Message::Close(None)).await;
                        break Some("idle timeout".to_string());
                    }
                }
                msg = read.next() => match msg {
                    Some(Ok(Message::Text(text))) => {
                        let ns = now_ns();
                        let ms = ns / 1_000_000;
                        last_frame_ms = Some(ms);
                        last_activity = Instant::now();
                        frame_id += 1;
                        let text_str = text.to_string();
                        let _ = writer.send(RawLine {
                            recv_ts_ms: ms,
                            recv_ts_ns: ns,
                            stream: "binance".into(),
                            conn_id: BINANCE_CONN_ID,
                            frame_id,
                            kind: "text".into(),
                            raw: text_str,
                        }).await;
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        let _ = write.send(Message::Pong(payload)).await;
                    }
                    Some(Ok(Message::Pong(_))) => {}
                    Some(Ok(Message::Binary(bytes))) => {
                        let ns = now_ns();
                        let ms = ns / 1_000_000;
                        last_frame_ms = Some(ms);
                        last_activity = Instant::now();
                        frame_id += 1;
                        let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
                        let _ = writer.send(RawLine {
                            recv_ts_ms: ms,
                            recv_ts_ns: ns,
                            stream: "binance".into(),
                            conn_id: BINANCE_CONN_ID,
                            frame_id,
                            kind: "binary".into(),
                            raw: hex,
                        }).await;
                    }
                    Some(Ok(Message::Frame(_))) => {}
                    Some(Ok(Message::Close(frame))) => {
                        break Some(match frame {
                            Some(f) => format!("close {} {}", u16::from(f.code), f.reason),
                            None => "close frame".to_string(),
                        });
                    }
                    Some(Err(e)) => {
                        break Some(format!("read error: {e}"));
                    }
                    None => {
                        break Some("stream ended".to_string());
                    }
                }
            }
        };

        let end_ms = now_ms();
        if disconnected_since_ms.is_none() {
            disconnected_since_ms = Some(end_ms);
        }
        let close_reason = close_reason.unwrap_or_else(|| "connection closed".to_string());
        warn!(reason = %close_reason, "binance WS disconnected");
        if *shutdown_rx.borrow() {
            break;
        }
        let delay = random_delay_ms(attempt, cfg.reconnect_base_ms, cfg.reconnect_max_ms);
        attempt = attempt.saturating_add(1);
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(delay)) => {}
            _ = shutdown_rx.changed() => { if *shutdown_rx.borrow() { break; } }
        }
    }
    info!("binance WS task stopped");
}
