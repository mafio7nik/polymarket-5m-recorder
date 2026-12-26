//! Polymarket market-channel WebSocket task.
//!
//! Responsibilities:
//! - persistent connection with application-level PING every 10 s and a PONG
//!   watchdog;
//! - dynamic subscribe/unsubscribe/resubscribe frames;
//! - write every received frame verbatim to the raw writer *before* parsing;
//! - parse `book`, `price_change`, `tick_size_change`, `market_resolved`;
//! - reconnect with exponential backoff + full jitter and record gap records.

use crate::config::CollectorConfig;
use crate::gaps::emit_gap;
use crate::model::{now_ms, now_ns, GapRecord, RawLine};
use crate::rawlog::RawWriter;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, info, warn};

pub const MARKET_CONN_ID: u32 = 1;

#[derive(Debug)]
pub enum WsCommand {
    Subscribe(Vec<String>),
    Unsubscribe(Vec<String>),
    Resubscribe(String),
    Shutdown,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeqEntry {
    pub asset_id: String,
    pub epoch: Option<String>,
    pub seq: Option<i64>,
}

#[derive(Debug)]
pub enum MarketEvent {
    Connected {
        at_ms: i64,
    },
    Disconnected {
        at_ms: i64,
        reason: String,
    },
    Book {
        asset_id: String,
        epoch: Option<String>,
        seq: Option<i64>,
    },
    PriceChange {
        entries: Vec<SeqEntry>,
    },
    TickSizeChange {
        asset_id: String,
        old_tick: String,
        new_tick: String,
    },
    MarketResolved {
        condition_id: String,
        assets_ids: Vec<String>,
        winning_asset_id: Option<String>,
        winning_outcome: Option<String>,
        timestamp_ms: Option<i64>,
    },
    ParseError {
        detail: String,
    },
}

fn as_i64(v: Option<&Value>) -> Option<i64> {
    match v? {
        Value::Number(n) => n.as_i64(),
        Value::String(s) => s.trim().parse::<i64>().ok(),
        _ => None,
    }
}

fn as_string(v: Option<&Value>) -> Option<String> {
    match v? {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn as_string_vec(v: Option<&Value>) -> Vec<String> {
    match v {
        Some(Value::Array(arr)) => arr.iter().filter_map(|x| as_string(Some(x))).collect(),
        _ => Vec::new(),
    }
}

/// Parse a market-channel frame (single object or JSON array of objects).
/// Returns parsed events plus any per-item errors; never panics.
pub fn parse_frame(text: &str) -> (Vec<MarketEvent>, Vec<String>) {
    let mut events = Vec::new();
    let mut errors = Vec::new();
    let value: Value = match serde_json::from_str(text) {
        Ok(v) => v,
        Err(e) => {
            errors.push(format!("invalid JSON: {e}"));
            return (events, errors);
        }
    };
    let items: Vec<&Value> = match &value {
        Value::Array(arr) => arr.iter().collect(),
        Value::Object(_) => vec![&value],
        _ => {
            errors.push("frame is neither object nor array".to_string());
            return (events, errors);
        }
    };
    for item in items {
        let Some(obj) = item.as_object() else {
            errors.push("array item is not an object".to_string());
            continue;
        };
        let event_type = obj.get("event_type").and_then(|v| v.as_str()).unwrap_or("");
        match event_type {
            "book" => match as_string(obj.get("asset_id")) {
                Some(asset_id) => events.push(MarketEvent::Book {
                    asset_id,
                    epoch: as_string(obj.get("epoch")),
                    seq: as_i64(obj.get("seq")),
                }),
                None => errors.push("book missing asset_id".to_string()),
            },
            "price_change" => {
                let mut entries = Vec::new();
                if let Some(arr) = obj.get("price_changes").and_then(|v| v.as_array()) {
                    for entry in arr {
                        let Some(asset_id) = as_string(entry.get("asset_id")) else {
                            errors.push("price_change entry missing asset_id".to_string());
                            continue;
                        };
                        entries.push(SeqEntry {
                            asset_id,
                            epoch: as_string(entry.get("epoch")),
                            seq: as_i64(entry.get("seq")),
                        });
                    }
                } else {
                    errors.push("price_change missing price_changes".to_string());
                }
                if !entries.is_empty() {
                    events.push(MarketEvent::PriceChange { entries });
                }
            }
            "tick_size_change" => match as_string(obj.get("asset_id")) {
                Some(asset_id) => events.push(MarketEvent::TickSizeChange {
                    asset_id,
                    old_tick: as_string(obj.get("old_tick_size")).unwrap_or_default(),
                    new_tick: as_string(obj.get("new_tick_size")).unwrap_or_default(),
                }),
                None => errors.push("tick_size_change missing asset_id".to_string()),
            },
            "market_resolved" => {
                let condition_id = as_string(obj.get("market")).unwrap_or_default();
                events.push(MarketEvent::MarketResolved {
                    condition_id,
                    assets_ids: as_string_vec(obj.get("assets_ids")),
                    winning_asset_id: as_string(obj.get("winning_asset_id")),
                    winning_outcome: as_string(obj.get("winning_outcome")),
                    timestamp_ms: as_i64(obj.get("timestamp")),
                });
            }
            // best_bid_ask, new_market, last_trade_price, ... are raw-only.
            _ => {}
        }
    }
    (events, errors)
}

/// Exponential backoff cap (without jitter) for a reconnect attempt.
pub fn backoff_cap_ms(attempt: u32, base_ms: u64, max_ms: u64) -> u64 {
    let shift = attempt.min(20);
    base_ms
        .saturating_mul(1u64 << shift)
        .min(max_ms.max(base_ms))
}

/// Full-jitter delay: uniform in [0, cap].
pub fn jittered_delay_ms(cap_ms: u64, rand01: f64) -> u64 {
    let r = rand01.clamp(0.0, 1.0);
    ((cap_ms as f64) * r) as u64
}

pub fn random_delay_ms(attempt: u32, base_ms: u64, max_ms: u64) -> u64 {
    let cap = backoff_cap_ms(attempt, base_ms, max_ms);
    jittered_delay_ms(cap, rand::random::<f64>())
}

/// Opening subscription frame (first frame on a connection).
pub fn opening_subscribe_frame(assets: &[String]) -> Value {
    json!({
        "assets_ids": assets,
        "type": "market",
        "custom_feature_enabled": true
    })
}

/// Dynamic subscribe frame. `custom_feature_enabled` is a connection-level
/// flag that the server turns *off* when a subscribe frame omits it, which
/// stops `best_bid_ask`, `new_market` and `market_resolved` delivery for the
/// whole connection. It must therefore be set on every dynamic subscribe.
pub fn dynamic_subscribe_frame(assets: &[String]) -> Value {
    json!({
        "assets_ids": assets,
        "operation": "subscribe",
        "custom_feature_enabled": true
    })
}

async fn send_json<S>(write: &mut S, frame: Value) -> Result<(), String>
where
    S: SinkExt<Message> + Unpin,
    <S as futures_util::Sink<Message>>::Error: std::fmt::Display,
{
    write
        .send(Message::Text(frame.to_string().into()))
        .await
        .map_err(|e| format!("send failed: {e}"))
}

pub async fn run_market_ws(
    cfg: CollectorConfig,
    writer: RawWriter,
    event_tx: mpsc::Sender<MarketEvent>,
    mut cmd_rx: mpsc::Receiver<WsCommand>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut desired: Vec<String> = Vec::new();
    let mut frame_id: u64 = 0;
    let mut attempt: u32 = 0;
    let mut last_frame_ms: Option<i64> = None;
    let mut disconnected_since_ms: Option<i64> = None;

    'outer: loop {
        if *shutdown_rx.borrow() {
            break;
        }
        // Connect (with timeout).
        let connect_res = tokio::time::timeout(
            Duration::from_secs(15),
            tokio_tungstenite::connect_async(&cfg.market_ws_url),
        )
        .await;
        let ws = match connect_res {
            Ok(Ok((ws, _))) => ws,
            Ok(Err(e)) => {
                warn!(error = %e, "market WS connect failed");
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
                warn!("market WS connect timed out");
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
                MARKET_CONN_ID,
                GapRecord {
                    gap_kind: "disconnect".into(),
                    stream: "market".into(),
                    asset: None,
                    slug: None,
                    start_ts_ms: start,
                    end_ts_ms: connect_ms,
                    duration_ms: 0,
                    conn_id: MARKET_CONN_ID,
                    detail: "reconnected".into(),
                },
            )
            .await;
        }
        attempt = 0;
        let _ = event_tx
            .send(MarketEvent::Connected { at_ms: connect_ms })
            .await;

        let (mut write, mut read) = ws.split();
        let mut initial_sent = false;
        if !desired.is_empty() {
            let frame = opening_subscribe_frame(&desired);
            if let Err(e) = send_json(&mut write, frame).await {
                warn!(error = %e, "initial subscribe failed");
            } else {
                initial_sent = true;
            }
        }

        let mut ping_interval =
            tokio::time::interval(Duration::from_secs(cfg.ping_interval_seconds.max(1)));
        ping_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ping_interval.tick().await; // skip immediate tick
        let mut last_pong = Instant::now();
        let mut last_ping_sent: Option<Instant> = None;
        let mut immediate_reconnect = false;

        let close_reason: Option<String> = loop {
            tokio::select! {
                biased;
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        let _ = write.send(Message::Close(None)).await;
                        break 'outer;
                    }
                }
                cmd = cmd_rx.recv() => match cmd {
                    None | Some(WsCommand::Shutdown) => {
                        let _ = write.send(Message::Close(None)).await;
                        break 'outer;
                    }
                    Some(WsCommand::Subscribe(assets)) => {
                        let mut new_assets = Vec::new();
                        for a in assets {
                            if !desired.contains(&a) {
                                desired.push(a.clone());
                                new_assets.push(a);
                            }
                        }
                        if !new_assets.is_empty() {
                            let frame = if !initial_sent {
                                initial_sent = true;
                                opening_subscribe_frame(&new_assets)
                            } else {
                                dynamic_subscribe_frame(&new_assets)
                            };
                            if let Err(e) = send_json(&mut write, frame).await {
                                warn!(error = %e, "dynamic subscribe failed");
                            }
                        }
                    }
                    Some(WsCommand::Unsubscribe(assets)) => {
                        desired.retain(|a| !assets.contains(a));
                        if !assets.is_empty() {
                            let frame = json!({"assets_ids": assets, "operation": "unsubscribe"});
                            if let Err(e) = send_json(&mut write, frame).await {
                                warn!(error = %e, "dynamic unsubscribe failed");
                            }
                        }
                    }
                    Some(WsCommand::Resubscribe(asset)) => {
                        let unsub = json!({"assets_ids": [asset], "operation": "unsubscribe"});
                        let sub = dynamic_subscribe_frame(&[asset]);
                        if let Err(e) = send_json(&mut write, unsub).await {
                            warn!(error = %e, "resubscribe unsubscribe failed");
                        }
                        if let Err(e) = send_json(&mut write, sub).await {
                            warn!(error = %e, "resubscribe subscribe failed");
                        }
                    }
                },
                msg = read.next() => match msg {
                    Some(Ok(Message::Text(text))) => {
                        let ns = now_ns();
                        let ms = ns / 1_000_000;
                        last_frame_ms = Some(ms);
                        frame_id += 1;
                        let text_str = text.to_string();
                        // Raw data is written before any parsing.
                        let _ = writer.send(RawLine {
                            recv_ts_ms: ms,
                            recv_ts_ns: ns,
                            stream: "market".into(),
                            conn_id: MARKET_CONN_ID,
                            frame_id,
                            kind: "text".into(),
                            raw: text_str.clone(),
                        }).await;
                        let trimmed = text_str.trim();
                        if trimmed == "PONG" {
                            last_pong = Instant::now();
                            debug!("market PONG");
                            continue;
                        }
                        if trimmed == "PING" {
                            let _ = write.send(Message::Text("PONG".into())).await;
                            continue;
                        }
                        let (events, errors) = parse_frame(trimmed);
                        for ev in events {
                            let _ = event_tx.send(ev).await;
                        }
                        for err in errors {
                            let _ = event_tx.send(MarketEvent::ParseError { detail: err }).await;
                        }
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        let _ = write.send(Message::Pong(payload)).await;
                    }
                    Some(Ok(Message::Pong(_))) => {}
                    Some(Ok(Message::Binary(bytes))) => {
                        let ns = now_ns();
                        let ms = ns / 1_000_000;
                        last_frame_ms = Some(ms);
                        frame_id += 1;
                        let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
                        let _ = writer.send(RawLine {
                            recv_ts_ms: ms,
                            recv_ts_ns: ns,
                            stream: "market".into(),
                            conn_id: MARKET_CONN_ID,
                            frame_id,
                            kind: "binary".into(),
                            raw: hex,
                        }).await;
                    }
                    Some(Ok(Message::Frame(_))) => {}
                    Some(Ok(Message::Close(frame))) => {
                        if let Some(f) = frame {
                            let code = u16::from(f.code);
                            let reason = f.reason.to_string();
                            if code == 1000 && reason.to_lowercase().contains("resolved") {
                                immediate_reconnect = true;
                            }
                            break Some(format!("close {code} {reason}"));
                        } else {
                            break Some("close frame".to_string());
                        }
                    }
                    Some(Err(e)) => {
                        break Some(format!("read error: {e}"));
                    }
                    None => {
                        break Some("stream ended".to_string());
                    }
                },
                _ = ping_interval.tick() => {
                    if let Some(sent) = last_ping_sent {
                        if last_pong < sent
                            && sent.elapsed() >= Duration::from_secs(cfg.pong_timeout_seconds.max(1))
                        {
                            warn!("market PONG timeout; reconnecting");
                            let _ = write.send(Message::Close(None)).await;
                            break Some("pong timeout".to_string());
                        }
                    }
                    if let Err(e) = write.send(Message::Text("PING".into())).await {
                        break Some(format!("send PING failed: {e}"));
                    }
                    last_ping_sent = Some(Instant::now());
                }
            }
        };

        let end_ms = now_ms();
        if disconnected_since_ms.is_none() {
            disconnected_since_ms = Some(end_ms);
        }
        let close_reason = close_reason.unwrap_or_else(|| "connection closed".to_string());
        let _ = event_tx
            .send(MarketEvent::Disconnected {
                at_ms: end_ms,
                reason: close_reason.clone(),
            })
            .await;
        info!(reason = %close_reason, "market WS disconnected");
        if *shutdown_rx.borrow() {
            break;
        }
        if !immediate_reconnect {
            let delay = random_delay_ms(attempt, cfg.reconnect_base_ms, cfg.reconnect_max_ms);
            attempt = attempt.saturating_add(1);
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_millis(delay)) => {}
                _ = shutdown_rx.changed() => { if *shutdown_rx.borrow() { break; } }
            }
        }
    }
    info!("market WS task stopped");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_array_frame_and_book_sequence_fields() {
        let frame = r#"[
            {"event_type":"book","market":"0xm","asset_id":"a1","timestamp":"1797609900000",
             "epoch":"e1","seq":41,"hash":"","bids":[{"price":"0.08","size":"10"}],"asks":[]},
            {"event_type":"price_change","market":"0xm","timestamp":"1797609900001",
             "price_changes":[
                {"asset_id":"a1","price":"0.08","size":"12","side":"BUY","hash":"","epoch":"e1","seq":42},
                {"asset_id":"a2","price":"0.92","size":"5","side":"SELL","hash":"","epoch":"e1","seq":42}
             ]}
        ]"#;
        let (events, errors) = parse_frame(frame);
        assert!(errors.is_empty());
        assert_eq!(events.len(), 2);
        match &events[0] {
            MarketEvent::Book {
                asset_id,
                epoch,
                seq,
            } => {
                assert_eq!(asset_id, "a1");
                assert_eq!(epoch.as_deref(), Some("e1"));
                assert_eq!(*seq, Some(41));
            }
            other => panic!("expected book, got {other:?}"),
        }
        match &events[1] {
            MarketEvent::PriceChange { entries } => {
                assert_eq!(entries.len(), 2);
                assert_eq!(
                    entries[0],
                    SeqEntry {
                        asset_id: "a1".into(),
                        epoch: Some("e1".into()),
                        seq: Some(42)
                    }
                );
                assert_eq!(entries[1].asset_id, "a2");
            }
            other => panic!("expected price_change, got {other:?}"),
        }
    }

    #[test]
    fn parses_tick_and_resolved_and_ignores_unknown() {
        let frame = r#"[
            {"event_type":"tick_size_change","market":"0xm","asset_id":"a1","old_tick_size":"0.01","new_tick_size":"0.001","timestamp":"1"},
            {"event_type":"market_resolved","id":"1","market":"0xcond","assets_ids":["a1","a2"],"winning_asset_id":"a1","winning_outcome":"Up","timestamp":"2"},
            {"event_type":"best_bid_ask","asset_id":"a1","best_bid":"0.49","best_ask":"0.51"},
            {"event_type":"new_market","id":"9","market":"0xother"}
        ]"#;
        let (events, errors) = parse_frame(frame);
        assert!(errors.is_empty());
        assert_eq!(events.len(), 2);
        match &events[0] {
            MarketEvent::TickSizeChange {
                asset_id,
                old_tick,
                new_tick,
            } => {
                assert_eq!(asset_id, "a1");
                assert_eq!(old_tick, "0.01");
                assert_eq!(new_tick, "0.001");
            }
            other => panic!("unexpected {other:?}"),
        }
        match &events[1] {
            MarketEvent::MarketResolved {
                condition_id,
                assets_ids,
                winning_outcome,
                timestamp_ms,
                ..
            } => {
                assert_eq!(condition_id, "0xcond");
                assert_eq!(assets_ids, &vec!["a1".to_string(), "a2".to_string()]);
                assert_eq!(winning_outcome.as_deref(), Some("Up"));
                assert_eq!(*timestamp_ms, Some(2));
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn malformed_json_returns_error_not_panic() {
        let (events, errors) = parse_frame("{not json");
        assert!(events.is_empty());
        assert_eq!(errors.len(), 1);
    }

    #[test]
    fn subscribe_frames_keep_custom_features_enabled() {
        let assets = vec!["a1".to_string(), "a2".to_string()];
        let opening = opening_subscribe_frame(&assets);
        assert_eq!(opening["type"], "market");
        assert_eq!(opening["custom_feature_enabled"], true);
        assert!(opening.get("operation").is_none());
        let dynamic = dynamic_subscribe_frame(&assets);
        assert_eq!(dynamic["operation"], "subscribe");
        assert_eq!(
            dynamic["custom_feature_enabled"], true,
            "dynamic subscribe must keep custom_feature_enabled on, otherwise \
             market_resolved / best_bid_ask stop arriving for the connection"
        );
        assert_eq!(dynamic["assets_ids"], serde_json::json!(["a1", "a2"]));
    }

    #[test]
    fn backoff_is_capped_and_jitter_bounded() {
        assert_eq!(backoff_cap_ms(0, 1000, 30_000), 1000);
        assert_eq!(backoff_cap_ms(1, 1000, 30_000), 2000);
        assert_eq!(backoff_cap_ms(5, 1000, 30_000), 30_000);
        assert_eq!(backoff_cap_ms(50, 1000, 30_000), 30_000);
        assert_eq!(jittered_delay_ms(1000, 0.0), 0);
        assert_eq!(jittered_delay_ms(1000, 1.0), 1000);
        assert_eq!(jittered_delay_ms(1000, 0.5), 500);
        assert_eq!(jittered_delay_ms(1000, 2.0), 1000);
        assert_eq!(jittered_delay_ms(1000, -1.0), 0);
    }
}
