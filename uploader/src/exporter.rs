//! Raw JSONL -> single hourly events Parquet file.
//!
//! One file per UTC hour, `polymarket_orderbook_{YYYY-MM-DDTHH}.parquet`,
//! in the same format as the `polymarket-orderbook-collector` R2 archive
//! (its Schema D: one row per CLOB event with the 16 reference columns),
//! extended with nullable extra columns and extra `event_type` rows for the
//! 5m recorder's own data:
//!
//! - `book`, `price_change`, `last_trade_price`, `tick_size_change` — the CLOB
//!   market-channel events, exactly as the reference exporter shapes them
//!   (`price_change` explodes into one row per `price_changes[]` entry).
//! - `resolution_price` — Binance spot `aggTrade` ticks for BTC/ETH/SOL.
//! - `window_metadata` — one row per 5m window starting in the hour.
//! - `gap` — recorder gap records.
//!
//! Rows are ordered by `(market, asset_id, timestamp_received)` like the
//! reference archive. Parquet encoding matches it too: ZSTD level 9,
//! dictionary encoding on every column except `timestamp_received`,
//! `timestamp` and `fee_rate_bps` (DELTA_BINARY_PACKED), data page v2.

use crate::schema::{self, dec_to_i128, decimal_to_i128, market_bytes, BIG_S, PRICE_S, SIZE_S};
use crate::state::{hour_key, local_parquet_path, object_filename, ExportedHour, UploadState};
use anyhow::{Context, Result};
use arrow::array::{
    ArrayRef, BooleanBuilder, Decimal128Builder, FixedSizeBinaryBuilder, Int64Builder, RecordBatch,
    StringBuilder, TimestampMillisecondBuilder, UInt16Builder, UInt32Builder,
};
use arrow::datatypes::{DataType, TimeUnit};
use collector::model::{hour_bucket, hour_start_ms, GapRecord, WindowMetadata};
use collector::windows::list_windows;
use flate2::read::GzDecoder;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::properties::{WriterProperties, WriterVersion};
use parquet::schema::types::ColumnPath;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{self, File};
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;

/// Maximum rows per record batch handed to the Parquet writer.
const BATCH_ROWS: usize = 262_144;

#[derive(Debug, Clone)]
pub struct ExportSummary {
    pub hour_key: String,
    pub object_key: String,
    pub rows: usize,
    pub rows_by_type: BTreeMap<String, usize>,
    pub bytes: u64,
    pub parse_errors: u64,
}

/// Minimal view of a raw JSONL line (collector's `RawLine`).
#[derive(Deserialize)]
struct RawRecord {
    recv_ts_ms: i64,
    raw: String,
}

fn for_each_raw_line<F: FnMut(i64, &str)>(
    data_dir: &Path,
    stream: &str,
    date: &str,
    hour: u8,
    parse_errors: &mut u64,
    mut f: F,
) {
    let dir = data_dir
        .join("raw")
        .join(stream)
        .join(format!("date={date}"))
        .join(format!("hour={hour:02}"));
    let Ok(entries) = fs::read_dir(&dir) else {
        return;
    };
    let mut files: Vec<PathBuf> = entries
        .flatten()
        .map(|e| e.path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .map(|n| n.ends_with(".jsonl.gz"))
                .unwrap_or(false)
        })
        .collect();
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
                    match serde_json::from_str::<RawRecord>(t) {
                        Ok(rec) => f(rec.recv_ts_ms, &rec.raw),
                        Err(_) => *parse_errors += 1,
                    }
                }
                Err(_) => {
                    // Tolerate truncated gzip tails from crash recovery.
                    *parse_errors += 1;
                    break;
                }
            }
        }
    }
}

fn jstr(v: &Value, key: &str) -> Option<String> {
    match v.get(key)? {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn jint(v: &Value, key: &str) -> Option<i64> {
    match v.get(key)? {
        Value::Number(n) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64)),
        Value::String(s) => s.trim().parse::<i64>().ok(),
        _ => None,
    }
}

fn jbool(v: &Value, key: &str) -> Option<bool> {
    v.get(key)?.as_bool()
}

fn parse_dec(s: Option<&str>) -> Option<Decimal> {
    let t = s?.trim();
    if t.is_empty() {
        return None;
    }
    Decimal::from_str(t)
        .or_else(|_| Decimal::from_scientific(t))
        .ok()
}

fn dec_or_zero(s: Option<&str>) -> Decimal {
    parse_dec(s).unwrap_or(Decimal::ZERO)
}

fn push_json_str(out: &mut String, s: &str) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

/// Storage-shape JSON text for orderbook levels, as the reference collector
/// stores them: `[["0.41","100"],["0.40","200"]]` (array of `[price, size]`
/// string pairs, wire decimal strings preserved).
fn levels_json(v: Option<&Value>) -> String {
    let Some(arr) = v.and_then(|x| x.as_array()) else {
        return "[]".to_string();
    };
    let mut out = String::from("[");
    let mut first = true;
    for lv in arr {
        let (Some(p), Some(sz)) = (jstr(lv, "price"), jstr(lv, "size")) else {
            continue;
        };
        if !first {
            out.push(',');
        }
        first = false;
        out.push('[');
        push_json_str(&mut out, &p);
        out.push(',');
        push_json_str(&mut out, &sz);
        out.push(']');
    }
    out.push(']');
    out
}

#[derive(Default)]
struct Interner {
    names: Vec<String>,
    map: HashMap<String, u32>,
}

impl Interner {
    fn intern(&mut self, s: &str) -> u32 {
        if let Some(&id) = self.map.get(s) {
            return id;
        }
        let id = self.names.len() as u32;
        self.names.push(s.to_string());
        self.map.insert(s.to_string(), id);
        id
    }

    fn name(&self, id: u32) -> &str {
        &self.names[id as usize]
    }

    /// Lexicographic rank of each interned string (for sorting rows).
    fn ranks(&self) -> Vec<u32> {
        let mut order: Vec<u32> = (0..self.names.len() as u32).collect();
        order.sort_by(|&a, &b| self.names[a as usize].cmp(&self.names[b as usize]));
        let mut rank = vec![0u32; self.names.len()];
        for (r, &id) in order.iter().enumerate() {
            rank[id as usize] = r as u32;
        }
        rank
    }
}

enum Row {
    Book {
        recv_ts: i64,
        exchange_ts: i64,
        market: u32,
        asset: u32,
        bids: String,
        asks: String,
    },
    PriceChange {
        recv_ts: i64,
        exchange_ts: i64,
        market: u32,
        asset: u32,
        price: Decimal,
        size: Decimal,
        side: u32,
        best_bid: Decimal,
        best_ask: Decimal,
    },
    LastTrade {
        recv_ts: i64,
        exchange_ts: i64,
        market: u32,
        asset: u32,
        price: Decimal,
        size: Decimal,
        side: u32,
        fee_rate_bps: u16,
        transaction_hash: String,
    },
    TickSize {
        recv_ts: i64,
        exchange_ts: i64,
        market: u32,
        asset: u32,
        old_tick: Decimal,
        new_tick: Decimal,
    },
    Resolution {
        recv_ts: i64,
        exchange_ts: i64,
        market: u32,
        asset: u32,
        symbol: String,
        stream: String,
        agg_trade_id: Option<i64>,
        price: Option<i128>,
        quantity: Option<i128>,
        event_ts: Option<i64>,
        is_buyer_maker: Option<bool>,
    },
    Window {
        recv_ts: i64,
        exchange_ts: i64,
        market: u32,
        asset: u32,
        meta: Box<WindowMetadata>,
    },
    Gap {
        recv_ts: i64,
        exchange_ts: i64,
        market: u32,
        asset: u32,
        gap: Box<GapRecord>,
    },
}

impl Row {
    fn event_type(&self) -> &'static str {
        match self {
            Row::Book { .. } => "book",
            Row::PriceChange { .. } => "price_change",
            Row::LastTrade { .. } => "last_trade_price",
            Row::TickSize { .. } => "tick_size_change",
            Row::Resolution { .. } => "resolution_price",
            Row::Window { .. } => "window_metadata",
            Row::Gap { .. } => "gap",
        }
    }

    fn sort_keys(&self) -> (u32, u32, i64) {
        match self {
            Row::Book {
                recv_ts,
                market,
                asset,
                ..
            }
            | Row::PriceChange {
                recv_ts,
                market,
                asset,
                ..
            }
            | Row::LastTrade {
                recv_ts,
                market,
                asset,
                ..
            }
            | Row::TickSize {
                recv_ts,
                market,
                asset,
                ..
            }
            | Row::Resolution {
                recv_ts,
                market,
                asset,
                ..
            }
            | Row::Window {
                recv_ts,
                market,
                asset,
                ..
            }
            | Row::Gap {
                recv_ts,
                market,
                asset,
                ..
            } => (*market, *asset, *recv_ts),
        }
    }
}

#[derive(Default)]
struct RowStore {
    markets: Interner,
    assets: Interner,
    sides: Interner,
    rows: Vec<Row>,
}

impl RowStore {
    fn new() -> Self {
        let mut s = Self::default();
        // Reserve ids 0 for the empty market / asset so non-CLOB rows share them.
        s.markets.intern("");
        s.assets.intern("");
        s
    }

    fn market(&mut self, s: &str) -> u32 {
        self.markets.intern(s)
    }

    fn asset(&mut self, s: &str) -> u32 {
        self.assets.intern(s)
    }

    fn side(&mut self, s: &str) -> u32 {
        self.sides.intern(s)
    }

    fn add_window(&mut self, meta: WindowMetadata, window_seconds: i64) {
        let recv_ts = meta.window_ts * 1000;
        let exchange_ts = (meta.window_ts + window_seconds) * 1000;
        let market = self.market(&meta.condition_id);
        let asset = self.asset("");
        self.rows.push(Row::Window {
            recv_ts,
            exchange_ts,
            market,
            asset,
            meta: Box::new(meta),
        });
    }

    /// Order rows by `(market, asset_id, timestamp_received)` (stable, so
    /// equal keys keep arrival order), matching the reference archive.
    fn sort(&mut self) {
        let mrank = self.markets.ranks();
        let arank = self.assets.ranks();
        self.rows.sort_by_key(|r| {
            let (m, a, ts) = r.sort_keys();
            (mrank[m as usize], arank[a as usize], ts)
        });
    }
}

fn parse_market_line(recv_ts: i64, raw: &str, store: &mut RowStore, parse_errors: &mut u64) {
    let trimmed = raw.trim();
    if trimmed == "PONG" || trimmed == "PING" {
        // Keepalive control frames, not market events.
        return;
    }
    let value: Value = match serde_json::from_str(trimmed) {
        Ok(v) => v,
        Err(_) => {
            *parse_errors += 1;
            return;
        }
    };
    let items: Vec<&Value> = match &value {
        Value::Array(a) => a.iter().collect(),
        Value::Object(_) => vec![&value],
        _ => {
            *parse_errors += 1;
            return;
        }
    };
    for item in items {
        parse_market_item(recv_ts, item, store);
    }
}

fn push_price_change(
    store: &mut RowStore,
    recv_ts: i64,
    exchange_ts: i64,
    market: u32,
    entry: &Value,
) {
    let asset = store.asset(&jstr(entry, "asset_id").unwrap_or_default());
    let side = store.side(&jstr(entry, "side").unwrap_or_default());
    store.rows.push(Row::PriceChange {
        recv_ts,
        exchange_ts,
        market,
        asset,
        price: dec_or_zero(jstr(entry, "price").as_deref()),
        size: dec_or_zero(jstr(entry, "size").as_deref()),
        side,
        best_bid: dec_or_zero(jstr(entry, "best_bid").as_deref()),
        best_ask: dec_or_zero(jstr(entry, "best_ask").as_deref()),
    });
}

fn parse_market_item(recv_ts: i64, item: &Value, store: &mut RowStore) {
    let Some(obj) = item.as_object() else {
        return;
    };
    let et = obj.get("event_type").and_then(|v| v.as_str()).unwrap_or("");
    let exchange_ts = jint(item, "timestamp").unwrap_or(recv_ts);
    let market_raw = jstr(item, "market").unwrap_or_default();
    match et {
        "book" => {
            let market = store.market(&market_raw);
            let asset = store.asset(&jstr(item, "asset_id").unwrap_or_default());
            store.rows.push(Row::Book {
                recv_ts,
                exchange_ts,
                market,
                asset,
                bids: levels_json(item.get("bids")),
                asks: levels_json(item.get("asks")),
            });
        }
        "price_change" => {
            let market = store.market(&market_raw);
            if let Some(arr) = item.get("price_changes").and_then(|v| v.as_array()) {
                for entry in arr {
                    push_price_change(store, recv_ts, exchange_ts, market, entry);
                }
            } else {
                // Legacy single-entry price_change object.
                push_price_change(store, recv_ts, exchange_ts, market, item);
            }
        }
        "last_trade_price" => {
            let market = store.market(&market_raw);
            let asset = store.asset(&jstr(item, "asset_id").unwrap_or_default());
            let side = store.side(&jstr(item, "side").unwrap_or_default());
            let fee = jstr(item, "fee_rate_bps")
                .and_then(|s| s.trim().parse::<u16>().ok())
                .unwrap_or(0);
            store.rows.push(Row::LastTrade {
                recv_ts,
                exchange_ts,
                market,
                asset,
                price: dec_or_zero(jstr(item, "price").as_deref()),
                size: dec_or_zero(jstr(item, "size").as_deref()),
                side,
                fee_rate_bps: fee,
                transaction_hash: jstr(item, "transaction_hash").unwrap_or_default(),
            });
        }
        "tick_size_change" => {
            let market = store.market(&market_raw);
            let asset = store.asset(&jstr(item, "asset_id").unwrap_or_default());
            store.rows.push(Row::TickSize {
                recv_ts,
                exchange_ts,
                market,
                asset,
                old_tick: dec_or_zero(jstr(item, "old_tick_size").as_deref()),
                new_tick: dec_or_zero(jstr(item, "new_tick_size").as_deref()),
            });
        }
        // best_bid_ask, new_market, market_resolved and anything else are
        // raw-only; they are not rows in the events file.
        _ => {}
    }
}

fn parse_binance_line(recv_ts: i64, raw: &str, store: &mut RowStore, parse_errors: &mut u64) {
    let value: Value = match serde_json::from_str(raw.trim()) {
        Ok(v) => v,
        Err(_) => {
            *parse_errors += 1;
            return;
        }
    };
    let (stream_name, data) = match value.get("data") {
        Some(d) => (jstr(&value, "stream"), d),
        None => (None, &value),
    };
    let Some(obj) = data.as_object() else {
        return;
    };
    let e = obj.get("e").and_then(|v| v.as_str()).unwrap_or("");
    if e != "aggTrade" {
        return;
    }
    let symbol = jstr(data, "s");
    let stream = stream_name
        .or_else(|| {
            symbol
                .as_ref()
                .map(|s| format!("{}@aggTrade", s.to_lowercase()))
        })
        .unwrap_or_default();
    let event_ts = jint(data, "E");
    let trade_ts = jint(data, "T").or(event_ts).unwrap_or(recv_ts);
    let market = store.market("");
    let asset = store.asset("");
    store.rows.push(Row::Resolution {
        recv_ts,
        exchange_ts: trade_ts,
        market,
        asset,
        symbol: symbol.unwrap_or_default(),
        stream,
        agg_trade_id: jint(data, "a"),
        price: jstr(data, "p").and_then(|s| dec_to_i128(&s, BIG_S as u32)),
        quantity: jstr(data, "q").and_then(|s| dec_to_i128(&s, BIG_S as u32)),
        event_ts,
        is_buyer_maker: jbool(data, "m"),
    });
}

fn parse_gap_line(recv_ts: i64, raw: &str, store: &mut RowStore, parse_errors: &mut u64) {
    match serde_json::from_str::<GapRecord>(raw) {
        Ok(g) => {
            let market = store.market("");
            let asset = store.asset("");
            let exchange_ts = g.start_ts_ms;
            store.rows.push(Row::Gap {
                recv_ts,
                exchange_ts,
                market,
                asset,
                gap: Box::new(g),
            });
        }
        Err(_) => *parse_errors += 1,
    }
}

// ---------------------------------------------------------------------------
// Arrow batch building
// ---------------------------------------------------------------------------

fn ts_builder() -> TimestampMillisecondBuilder {
    TimestampMillisecondBuilder::new().with_data_type(DataType::Timestamp(
        TimeUnit::Millisecond,
        Some("UTC".into()),
    ))
}

fn dec_builder(p: u8, s: i8) -> Decimal128Builder {
    Decimal128Builder::new().with_data_type(DataType::Decimal128(p, s))
}

struct BatchBuilder {
    timestamp_received: TimestampMillisecondBuilder,
    timestamp: TimestampMillisecondBuilder,
    market: FixedSizeBinaryBuilder,
    event_type: StringBuilder,
    asset_id: StringBuilder,
    bids: StringBuilder,
    asks: StringBuilder,
    price: Decimal128Builder,
    size: Decimal128Builder,
    side: StringBuilder,
    best_bid: Decimal128Builder,
    best_ask: Decimal128Builder,
    fee_rate_bps: UInt16Builder,
    transaction_hash: StringBuilder,
    old_tick_size: Decimal128Builder,
    new_tick_size: Decimal128Builder,
    slug: StringBuilder,
    asset: StringBuilder,
    window_ts: Int64Builder,
    start_time: StringBuilder,
    end_time: StringBuilder,
    version: StringBuilder,
    event_id: StringBuilder,
    market_id: StringBuilder,
    up_asset_id: StringBuilder,
    down_asset_id: StringBuilder,
    up_outcome: StringBuilder,
    down_outcome: StringBuilder,
    tick_size_initial: Decimal128Builder,
    tick_size_final: Decimal128Builder,
    price_to_beat: Decimal128Builder,
    final_price: Decimal128Builder,
    winning_asset_id: StringBuilder,
    winning_outcome: StringBuilder,
    outcome_prices: StringBuilder,
    closed_time: StringBuilder,
    resolution_status: StringBuilder,
    resolved_via: StringBuilder,
    subscribed_at_ms: Int64Builder,
    unsubscribed_at_ms: Int64Builder,
    symbol: StringBuilder,
    stream: StringBuilder,
    agg_trade_id: Int64Builder,
    resolution_price: Decimal128Builder,
    resolution_quantity: Decimal128Builder,
    event_ts: TimestampMillisecondBuilder,
    is_buyer_maker: BooleanBuilder,
    gap_kind: StringBuilder,
    gap_end_ts: TimestampMillisecondBuilder,
    duration_ms: Int64Builder,
    conn_id: UInt32Builder,
    detail: StringBuilder,
}

fn opt_str(b: &mut StringBuilder, v: Option<&str>) {
    match v {
        Some(s) => b.append_value(s),
        None => b.append_null(),
    }
}

fn opt_i64(b: &mut Int64Builder, v: Option<i64>) {
    match v {
        Some(x) => b.append_value(x),
        None => b.append_null(),
    }
}

fn opt_dec(b: &mut Decimal128Builder, v: Option<i128>) {
    match v {
        Some(x) => b.append_value(x),
        None => b.append_null(),
    }
}

fn opt_ts(b: &mut TimestampMillisecondBuilder, v: Option<i64>) {
    match v {
        Some(x) => b.append_value(x),
        None => b.append_null(),
    }
}

impl BatchBuilder {
    fn new() -> Self {
        Self {
            timestamp_received: ts_builder(),
            timestamp: ts_builder(),
            market: FixedSizeBinaryBuilder::new(schema::MARKET_LEN),
            event_type: StringBuilder::new(),
            asset_id: StringBuilder::new(),
            bids: StringBuilder::new(),
            asks: StringBuilder::new(),
            price: dec_builder(schema::PRICE_P, schema::PRICE_S),
            size: dec_builder(schema::SIZE_P, schema::SIZE_S),
            side: StringBuilder::new(),
            best_bid: dec_builder(schema::PRICE_P, schema::PRICE_S),
            best_ask: dec_builder(schema::PRICE_P, schema::PRICE_S),
            fee_rate_bps: UInt16Builder::new(),
            transaction_hash: StringBuilder::new(),
            old_tick_size: dec_builder(schema::PRICE_P, schema::PRICE_S),
            new_tick_size: dec_builder(schema::PRICE_P, schema::PRICE_S),
            slug: StringBuilder::new(),
            asset: StringBuilder::new(),
            window_ts: Int64Builder::new(),
            start_time: StringBuilder::new(),
            end_time: StringBuilder::new(),
            version: StringBuilder::new(),
            event_id: StringBuilder::new(),
            market_id: StringBuilder::new(),
            up_asset_id: StringBuilder::new(),
            down_asset_id: StringBuilder::new(),
            up_outcome: StringBuilder::new(),
            down_outcome: StringBuilder::new(),
            tick_size_initial: dec_builder(schema::PRICE_P, schema::PRICE_S),
            tick_size_final: dec_builder(schema::PRICE_P, schema::PRICE_S),
            price_to_beat: dec_builder(schema::BIG_P, schema::BIG_S),
            final_price: dec_builder(schema::BIG_P, schema::BIG_S),
            winning_asset_id: StringBuilder::new(),
            winning_outcome: StringBuilder::new(),
            outcome_prices: StringBuilder::new(),
            closed_time: StringBuilder::new(),
            resolution_status: StringBuilder::new(),
            resolved_via: StringBuilder::new(),
            subscribed_at_ms: Int64Builder::new(),
            unsubscribed_at_ms: Int64Builder::new(),
            symbol: StringBuilder::new(),
            stream: StringBuilder::new(),
            agg_trade_id: Int64Builder::new(),
            resolution_price: dec_builder(schema::BIG_P, schema::BIG_S),
            resolution_quantity: dec_builder(schema::BIG_P, schema::BIG_S),
            event_ts: ts_builder(),
            is_buyer_maker: BooleanBuilder::new(),
            gap_kind: StringBuilder::new(),
            gap_end_ts: ts_builder(),
            duration_ms: Int64Builder::new(),
            conn_id: UInt32Builder::new(),
            detail: StringBuilder::new(),
        }
    }

    fn header(
        &mut self,
        recv_ts: i64,
        exchange_ts: i64,
        market: &str,
        event_type: &str,
        asset_id: &str,
    ) {
        self.timestamp_received.append_value(recv_ts);
        self.timestamp.append_value(exchange_ts);
        self.market
            .append_value(market_bytes(market))
            .expect("market is always 66 bytes");
        self.event_type.append_value(event_type);
        self.asset_id.append_value(asset_id);
    }

    fn base_tail_nulls(&mut self) {
        self.bids.append_null();
        self.asks.append_null();
        self.price.append_null();
        self.size.append_null();
        self.side.append_null();
        self.best_bid.append_null();
        self.best_ask.append_null();
        self.fee_rate_bps.append_null();
        self.transaction_hash.append_null();
        self.old_tick_size.append_null();
        self.new_tick_size.append_null();
    }

    fn extras_nulls(&mut self) {
        self.slug.append_null();
        self.asset.append_null();
        self.window_ts.append_null();
        self.start_time.append_null();
        self.end_time.append_null();
        self.version.append_null();
        self.event_id.append_null();
        self.market_id.append_null();
        self.up_asset_id.append_null();
        self.down_asset_id.append_null();
        self.up_outcome.append_null();
        self.down_outcome.append_null();
        self.tick_size_initial.append_null();
        self.tick_size_final.append_null();
        self.price_to_beat.append_null();
        self.final_price.append_null();
        self.winning_asset_id.append_null();
        self.winning_outcome.append_null();
        self.outcome_prices.append_null();
        self.closed_time.append_null();
        self.resolution_status.append_null();
        self.resolved_via.append_null();
        self.subscribed_at_ms.append_null();
        self.unsubscribed_at_ms.append_null();
        self.symbol.append_null();
        self.stream.append_null();
        self.agg_trade_id.append_null();
        self.resolution_price.append_null();
        self.resolution_quantity.append_null();
        self.event_ts.append_null();
        self.is_buyer_maker.append_null();
        self.gap_kind.append_null();
        self.gap_end_ts.append_null();
        self.duration_ms.append_null();
        self.conn_id.append_null();
        self.detail.append_null();
    }

    fn push_row(&mut self, row: &Row, store: &RowStore) {
        match row {
            Row::Book {
                recv_ts,
                exchange_ts,
                market,
                asset,
                bids,
                asks,
            } => {
                self.header(
                    *recv_ts,
                    *exchange_ts,
                    store.markets.name(*market),
                    "book",
                    store.assets.name(*asset),
                );
                self.bids.append_value(bids);
                self.asks.append_value(asks);
                self.price.append_null();
                self.size.append_null();
                self.side.append_null();
                self.best_bid.append_null();
                self.best_ask.append_null();
                self.fee_rate_bps.append_null();
                self.transaction_hash.append_null();
                self.old_tick_size.append_null();
                self.new_tick_size.append_null();
                self.extras_nulls();
            }
            Row::PriceChange {
                recv_ts,
                exchange_ts,
                market,
                asset,
                price,
                size,
                side,
                best_bid,
                best_ask,
            } => {
                self.header(
                    *recv_ts,
                    *exchange_ts,
                    store.markets.name(*market),
                    "price_change",
                    store.assets.name(*asset),
                );
                self.bids.append_null();
                self.asks.append_null();
                self.price
                    .append_value(decimal_to_i128(*price, PRICE_S as u32).unwrap_or(0));
                self.size
                    .append_value(decimal_to_i128(*size, SIZE_S as u32).unwrap_or(0));
                self.side.append_value(store.sides.name(*side));
                self.best_bid
                    .append_value(decimal_to_i128(*best_bid, PRICE_S as u32).unwrap_or(0));
                self.best_ask
                    .append_value(decimal_to_i128(*best_ask, PRICE_S as u32).unwrap_or(0));
                self.fee_rate_bps.append_null();
                self.transaction_hash.append_null();
                self.old_tick_size.append_null();
                self.new_tick_size.append_null();
                self.extras_nulls();
            }
            Row::LastTrade {
                recv_ts,
                exchange_ts,
                market,
                asset,
                price,
                size,
                side,
                fee_rate_bps,
                transaction_hash,
            } => {
                self.header(
                    *recv_ts,
                    *exchange_ts,
                    store.markets.name(*market),
                    "last_trade_price",
                    store.assets.name(*asset),
                );
                self.bids.append_null();
                self.asks.append_null();
                self.price
                    .append_value(decimal_to_i128(*price, PRICE_S as u32).unwrap_or(0));
                self.size
                    .append_value(decimal_to_i128(*size, SIZE_S as u32).unwrap_or(0));
                self.side.append_value(store.sides.name(*side));
                self.best_bid.append_null();
                self.best_ask.append_null();
                self.fee_rate_bps.append_value(*fee_rate_bps);
                self.transaction_hash.append_value(transaction_hash);
                self.old_tick_size.append_null();
                self.new_tick_size.append_null();
                self.extras_nulls();
            }
            Row::TickSize {
                recv_ts,
                exchange_ts,
                market,
                asset,
                old_tick,
                new_tick,
            } => {
                self.header(
                    *recv_ts,
                    *exchange_ts,
                    store.markets.name(*market),
                    "tick_size_change",
                    store.assets.name(*asset),
                );
                self.bids.append_null();
                self.asks.append_null();
                self.price.append_null();
                self.size.append_null();
                self.side.append_null();
                self.best_bid.append_null();
                self.best_ask.append_null();
                self.fee_rate_bps.append_null();
                self.transaction_hash.append_null();
                self.old_tick_size
                    .append_value(decimal_to_i128(*old_tick, PRICE_S as u32).unwrap_or(0));
                self.new_tick_size
                    .append_value(decimal_to_i128(*new_tick, PRICE_S as u32).unwrap_or(0));
                self.extras_nulls();
            }
            Row::Resolution {
                recv_ts,
                exchange_ts,
                market,
                asset,
                symbol,
                stream,
                agg_trade_id,
                price,
                quantity,
                event_ts,
                is_buyer_maker,
            } => {
                self.header(
                    *recv_ts,
                    *exchange_ts,
                    store.markets.name(*market),
                    "resolution_price",
                    store.assets.name(*asset),
                );
                self.base_tail_nulls();
                // extras: slug..unsubscribed_at_ms are NULL
                self.slug.append_null();
                self.asset.append_null();
                self.window_ts.append_null();
                self.start_time.append_null();
                self.end_time.append_null();
                self.version.append_null();
                self.event_id.append_null();
                self.market_id.append_null();
                self.up_asset_id.append_null();
                self.down_asset_id.append_null();
                self.up_outcome.append_null();
                self.down_outcome.append_null();
                self.tick_size_initial.append_null();
                self.tick_size_final.append_null();
                self.price_to_beat.append_null();
                self.final_price.append_null();
                self.winning_asset_id.append_null();
                self.winning_outcome.append_null();
                self.outcome_prices.append_null();
                self.closed_time.append_null();
                self.resolution_status.append_null();
                self.resolved_via.append_null();
                self.subscribed_at_ms.append_null();
                self.unsubscribed_at_ms.append_null();
                self.symbol.append_value(symbol);
                self.stream.append_value(stream);
                opt_i64(&mut self.agg_trade_id, *agg_trade_id);
                opt_dec(&mut self.resolution_price, *price);
                opt_dec(&mut self.resolution_quantity, *quantity);
                opt_ts(&mut self.event_ts, *event_ts);
                match is_buyer_maker {
                    Some(v) => self.is_buyer_maker.append_value(*v),
                    None => self.is_buyer_maker.append_null(),
                }
                self.gap_kind.append_null();
                self.gap_end_ts.append_null();
                self.duration_ms.append_null();
                self.conn_id.append_null();
                self.detail.append_null();
            }
            Row::Window {
                recv_ts,
                exchange_ts,
                market,
                asset,
                meta,
            } => {
                self.header(
                    *recv_ts,
                    *exchange_ts,
                    store.markets.name(*market),
                    "window_metadata",
                    store.assets.name(*asset),
                );
                self.base_tail_nulls();
                self.slug.append_value(&meta.slug);
                self.asset.append_value(&meta.asset);
                self.window_ts.append_value(meta.window_ts);
                self.start_time.append_value(&meta.start_time);
                self.end_time.append_value(&meta.end_time);
                self.version.append_value(&meta.version);
                self.event_id.append_value(&meta.event_id);
                self.market_id.append_value(&meta.market_id);
                self.up_asset_id.append_value(&meta.up_asset_id);
                self.down_asset_id.append_value(&meta.down_asset_id);
                self.up_outcome.append_value(&meta.up_outcome);
                self.down_outcome.append_value(&meta.down_outcome);
                opt_dec(
                    &mut self.tick_size_initial,
                    meta.tick_size_initial
                        .as_deref()
                        .and_then(|s| dec_to_i128(s, PRICE_S as u32)),
                );
                opt_dec(
                    &mut self.tick_size_final,
                    meta.tick_size_final
                        .as_deref()
                        .and_then(|s| dec_to_i128(s, PRICE_S as u32)),
                );
                opt_dec(
                    &mut self.price_to_beat,
                    meta.price_to_beat
                        .as_deref()
                        .and_then(|s| dec_to_i128(s, BIG_S as u32)),
                );
                opt_dec(
                    &mut self.final_price,
                    meta.final_price
                        .as_deref()
                        .and_then(|s| dec_to_i128(s, BIG_S as u32)),
                );
                opt_str(&mut self.winning_asset_id, meta.winning_asset_id.as_deref());
                opt_str(&mut self.winning_outcome, meta.winning_outcome.as_deref());
                opt_str(&mut self.outcome_prices, meta.outcome_prices.as_deref());
                opt_str(&mut self.closed_time, meta.closed_time.as_deref());
                opt_str(
                    &mut self.resolution_status,
                    meta.resolution_status.as_deref(),
                );
                opt_str(&mut self.resolved_via, meta.resolved_via.as_deref());
                opt_i64(&mut self.subscribed_at_ms, meta.subscribed_at_ms);
                opt_i64(&mut self.unsubscribed_at_ms, meta.unsubscribed_at_ms);
                self.symbol.append_null();
                self.stream.append_null();
                self.agg_trade_id.append_null();
                self.resolution_price.append_null();
                self.resolution_quantity.append_null();
                self.event_ts.append_null();
                self.is_buyer_maker.append_null();
                self.gap_kind.append_null();
                self.gap_end_ts.append_null();
                self.duration_ms.append_null();
                self.conn_id.append_null();
                self.detail.append_null();
            }
            Row::Gap {
                recv_ts,
                exchange_ts,
                market,
                asset,
                gap,
            } => {
                self.header(
                    *recv_ts,
                    *exchange_ts,
                    store.markets.name(*market),
                    "gap",
                    store.assets.name(*asset),
                );
                self.base_tail_nulls();
                opt_str(&mut self.slug, gap.slug.as_deref());
                opt_str(&mut self.asset, gap.asset.as_deref());
                self.window_ts.append_null();
                self.start_time.append_null();
                self.end_time.append_null();
                self.version.append_null();
                self.event_id.append_null();
                self.market_id.append_null();
                self.up_asset_id.append_null();
                self.down_asset_id.append_null();
                self.up_outcome.append_null();
                self.down_outcome.append_null();
                self.tick_size_initial.append_null();
                self.tick_size_final.append_null();
                self.price_to_beat.append_null();
                self.final_price.append_null();
                self.winning_asset_id.append_null();
                self.winning_outcome.append_null();
                self.outcome_prices.append_null();
                self.closed_time.append_null();
                self.resolution_status.append_null();
                self.resolved_via.append_null();
                self.subscribed_at_ms.append_null();
                self.unsubscribed_at_ms.append_null();
                self.symbol.append_null();
                self.stream.append_value(&gap.stream);
                self.agg_trade_id.append_null();
                self.resolution_price.append_null();
                self.resolution_quantity.append_null();
                self.event_ts.append_null();
                self.is_buyer_maker.append_null();
                self.gap_kind.append_value(&gap.gap_kind);
                self.gap_end_ts.append_value(gap.end_ts_ms);
                self.duration_ms.append_value(gap.duration_ms);
                self.conn_id.append_value(gap.conn_id);
                self.detail.append_value(&gap.detail);
            }
        }
    }

    fn finish(mut self) -> Result<RecordBatch> {
        let schema = schema::events_schema();
        let columns: Vec<ArrayRef> = vec![
            Arc::new(self.timestamp_received.finish()),
            Arc::new(self.timestamp.finish()),
            Arc::new(self.market.finish()),
            Arc::new(self.event_type.finish()),
            Arc::new(self.asset_id.finish()),
            Arc::new(self.bids.finish()),
            Arc::new(self.asks.finish()),
            Arc::new(self.price.finish()),
            Arc::new(self.size.finish()),
            Arc::new(self.side.finish()),
            Arc::new(self.best_bid.finish()),
            Arc::new(self.best_ask.finish()),
            Arc::new(self.fee_rate_bps.finish()),
            Arc::new(self.transaction_hash.finish()),
            Arc::new(self.old_tick_size.finish()),
            Arc::new(self.new_tick_size.finish()),
            Arc::new(self.slug.finish()),
            Arc::new(self.asset.finish()),
            Arc::new(self.window_ts.finish()),
            Arc::new(self.start_time.finish()),
            Arc::new(self.end_time.finish()),
            Arc::new(self.version.finish()),
            Arc::new(self.event_id.finish()),
            Arc::new(self.market_id.finish()),
            Arc::new(self.up_asset_id.finish()),
            Arc::new(self.down_asset_id.finish()),
            Arc::new(self.up_outcome.finish()),
            Arc::new(self.down_outcome.finish()),
            Arc::new(self.tick_size_initial.finish()),
            Arc::new(self.tick_size_final.finish()),
            Arc::new(self.price_to_beat.finish()),
            Arc::new(self.final_price.finish()),
            Arc::new(self.winning_asset_id.finish()),
            Arc::new(self.winning_outcome.finish()),
            Arc::new(self.outcome_prices.finish()),
            Arc::new(self.closed_time.finish()),
            Arc::new(self.resolution_status.finish()),
            Arc::new(self.resolved_via.finish()),
            Arc::new(self.subscribed_at_ms.finish()),
            Arc::new(self.unsubscribed_at_ms.finish()),
            Arc::new(self.symbol.finish()),
            Arc::new(self.stream.finish()),
            Arc::new(self.agg_trade_id.finish()),
            Arc::new(self.resolution_price.finish()),
            Arc::new(self.resolution_quantity.finish()),
            Arc::new(self.event_ts.finish()),
            Arc::new(self.is_buyer_maker.finish()),
            Arc::new(self.gap_kind.finish()),
            Arc::new(self.gap_end_ts.finish()),
            Arc::new(self.duration_ms.finish()),
            Arc::new(self.conn_id.finish()),
            Arc::new(self.detail.finish()),
        ];
        RecordBatch::try_new(schema, columns).context("build events record batch")
    }
}

/// Parquet writer properties matching the reference exporter: ZSTD level 9,
/// dictionary encoding except on `timestamp_received` / `timestamp` /
/// `fee_rate_bps` (DELTA_BINARY_PACKED), data page v2.
fn writer_properties() -> Result<WriterProperties> {
    let col = |name: &str| ColumnPath::from(name);
    Ok(WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(9)?))
        .set_writer_version(WriterVersion::PARQUET_2_0)
        .set_dictionary_enabled(true)
        .set_column_dictionary_enabled(col("timestamp_received"), false)
        .set_column_dictionary_enabled(col("timestamp"), false)
        .set_column_dictionary_enabled(col("fee_rate_bps"), false)
        .set_column_encoding(col("timestamp_received"), Encoding::DELTA_BINARY_PACKED)
        .set_column_encoding(col("timestamp"), Encoding::DELTA_BINARY_PACKED)
        .set_column_encoding(col("fee_rate_bps"), Encoding::DELTA_BINARY_PACKED)
        .build())
}

fn record_object(state: &mut UploadState, hour_key_str: &str, filename: &str, size: u64) {
    let entry = state.objects.entry(filename.to_string()).or_default();
    let already_verified = entry.status == "uploaded"
        && entry.local_size == Some(size)
        && entry.remote_size == Some(size);
    if !already_verified {
        entry.status = "pending".into();
        entry.hour_key = hour_key_str.into();
        entry.local_size = Some(size);
        entry.remote_size = None;
        entry.uploaded_at_ms = None;
        entry.next_retry_ms = None;
        entry.last_error = None;
        entry.local_deleted_at_ms = None;
        entry.attempts = 0;
    }
}

/// Export one UTC hour (given its start in Unix ms) to the single hourly
/// events Parquet file.
pub fn export_hour(
    data_dir: &Path,
    state: &mut UploadState,
    hour_start: i64,
    now_ms: i64,
    window_seconds: i64,
) -> Result<ExportSummary> {
    let (date, hour) = hour_bucket(hour_start);
    let hk = hour_key(hour_start);
    let filename = object_filename(hour_start);
    let mut parse_errors = 0_u64;
    let mut store = RowStore::new();

    let mut line_errors = 0_u64;
    for_each_raw_line(
        data_dir,
        "market",
        &date,
        hour,
        &mut line_errors,
        |recv_ts, raw| {
            parse_market_line(recv_ts, raw, &mut store, &mut parse_errors);
        },
    );
    parse_errors += line_errors;

    let mut line_errors = 0_u64;
    for_each_raw_line(
        data_dir,
        "binance",
        &date,
        hour,
        &mut line_errors,
        |recv_ts, raw| {
            parse_binance_line(recv_ts, raw, &mut store, &mut parse_errors);
        },
    );
    parse_errors += line_errors;

    let mut line_errors = 0_u64;
    for_each_raw_line(
        data_dir,
        "gaps",
        &date,
        hour,
        &mut line_errors,
        |recv_ts, raw| {
            parse_gap_line(recv_ts, raw, &mut store, &mut parse_errors);
        },
    );
    parse_errors += line_errors;

    let hour_end = hour_start_ms(hour_start) + 3_600_000;
    for meta in list_windows(data_dir) {
        let wms = meta.window_ts * 1000;
        if wms >= hour_start && wms < hour_end {
            store.add_window(meta, window_seconds);
        }
    }

    store.sort();

    let path = local_parquet_path(data_dir, hour_start);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
    }
    let tmp = path.with_extension("parquet.tmp");
    let file = File::create(&tmp).with_context(|| format!("create {}", tmp.display()))?;
    let schema = schema::events_schema();
    let mut writer =
        ArrowWriter::try_new(file, schema, Some(writer_properties()?)).context("parquet writer")?;

    let mut rows_by_type: BTreeMap<String, usize> = BTreeMap::new();
    let mut total_rows = 0usize;
    while !store.rows.is_empty() {
        let take = BATCH_ROWS.min(store.rows.len());
        let chunk: Vec<Row> = store.rows.drain(..take).collect();
        let mut bb = BatchBuilder::new();
        for row in &chunk {
            bb.push_row(row, &store);
            *rows_by_type
                .entry(row.event_type().to_string())
                .or_default() += 1;
        }
        let batch = bb.finish()?;
        writer.write(&batch).context("write events batch")?;
        total_rows += take;
    }
    writer.close().context("close parquet writer")?;
    fs::rename(&tmp, &path).with_context(|| format!("rename {}", path.display()))?;
    let bytes = fs::metadata(&path)?.len();

    record_object(state, &hk, &filename, bytes);
    state.exported_hours.insert(
        hk.clone(),
        ExportedHour {
            exported_at_ms: now_ms,
            objects: vec![filename.clone()],
            rows: total_rows as u64,
            bytes,
            cleaned_at_ms: None,
        },
    );

    Ok(ExportSummary {
        hour_key: hk,
        object_key: filename,
        rows: total_rows,
        rows_by_type,
        bytes,
        parse_errors,
    })
}

/// List UTC hours that have raw data or window metadata and are old enough
/// to be exported (`hour_end + delay <= now`).
pub fn list_completed_hours(data_dir: &Path, now_ms: i64, delay_seconds: i64) -> Vec<i64> {
    let mut hours: BTreeSet<i64> = BTreeSet::new();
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
                if let Some(ms) = crate::state::hour_key_to_start_ms(&format!("{date}/{hh}")) {
                    hours.insert(ms);
                }
            }
        }
    }
    for meta in list_windows(data_dir) {
        hours.insert(hour_start_ms(meta.window_ts * 1000));
    }
    let delay_ms = delay_seconds * 1000;
    hours
        .into_iter()
        .filter(|ms| ms + 3_600_000 + delay_ms <= now_ms)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::events_schema;
    use arrow::array::{
        Array, Decimal128Array, FixedSizeBinaryArray, StringArray, TimestampMillisecondArray,
        UInt16Array,
    };
    use collector::model::{now_ms, RawLine};
    use flate2::write::GzEncoder;
    use flate2::Compression as GzCompression;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::basic::Compression as PqCompression;
    use std::io::Write;

    const COND: &str = "0x0168b2f11b36e5a8f469a17702735e6bea000000000000000000000000000000";

    fn write_gz_jsonl(dir: &Path, stream: &str, date: &str, hour: u8, lines: &[String]) {
        let d = dir
            .join("raw")
            .join(stream)
            .join(format!("date={date}"))
            .join(format!("hour={hour:02}"));
        fs::create_dir_all(&d).unwrap();
        let f = File::create(d.join("part-test.jsonl.gz")).unwrap();
        let mut enc = GzEncoder::new(f, GzCompression::default());
        for l in lines {
            enc.write_all(l.as_bytes()).unwrap();
            enc.write_all(b"\n").unwrap();
        }
        enc.finish().unwrap();
    }

    fn rl(recv_ms: i64, stream: &str, frame_id: u64, raw: &str) -> String {
        serde_json::to_string(&RawLine {
            recv_ts_ms: recv_ms,
            recv_ts_ns: recv_ms * 1_000_000,
            stream: stream.into(),
            conn_id: if stream == "binance" { 2 } else { 1 },
            frame_id,
            kind: "text".into(),
            raw: raw.into(),
        })
        .unwrap()
    }

    fn test_meta(ts: i64) -> WindowMetadata {
        WindowMetadata {
            slug: format!("btc-updown-5m-{ts}"),
            asset: "btc".into(),
            window_ts: ts,
            start_time: "2026-12-26T15:55:00Z".into(),
            end_time: "2026-12-26T16:00:00Z".into(),
            event_id: "1".into(),
            market_id: "2".into(),
            condition_id: COND.into(),
            version: "v2".into(),
            up_asset_id: "up1".into(),
            down_asset_id: "down1".into(),
            up_outcome: "Up".into(),
            down_outcome: "Down".into(),
            tick_size_initial: Some("0.01".into()),
            tick_size_final: Some("0.001".into()),
            price_to_beat: Some("49330.9545437627".into()),
            final_price: Some("49336.167089680384".into()),
            winning_asset_id: Some("up1".into()),
            winning_outcome: Some("Up".into()),
            outcome_prices: Some("[\"1\",\"0\"]".into()),
            closed_time: Some("2026-12-26 16:00:28.114622+00".into()),
            resolution_status: Some("resolved".into()),
            resolved_via: Some("ws".into()),
            subscribed_at_ms: Some(1),
            unsubscribed_at_ms: Some(2),
        }
    }

    #[test]
    fn exports_single_hourly_file_in_reference_format() {
        let dir = tempfile::tempdir().unwrap();
        let ts = 1_798_300_500_i64; // 2026-12-26T15:55:00Z
        let hour_start = hour_start_ms(ts * 1000);
        collector::windows::write_window(dir.path(), &test_meta(ts)).unwrap();

        let book_frame = format!(
            r#"[{{"event_type":"book","market":"{COND}","asset_id":"up1","timestamp":"{}","epoch":"e1","seq":41,"hash":"","tick_size":"0.01","last_trade_price":"0.72","version":"v2","bids":[{{"price":"0.5","size":"10"}},{{"price":"0.4","size":"20"}}],"asks":[{{"price":"0.6","size":"5"}}]}}]"#,
            ts * 1000 + 1
        );
        let pc_frame = format!(
            r#"{{"event_type":"price_change","market":"{COND}","timestamp":"{}","price_changes":[{{"asset_id":"up1","price":"0.51","size":"25","side":"BUY","hash":"","best_bid":"0.51","best_ask":"0.52","epoch":"e1","seq":42}},{{"asset_id":"down1","price":"0.49","size":"30","side":"SELL","hash":"","best_bid":"0.48","best_ask":"0.49","epoch":"e1","seq":43}}]}}"#,
            ts * 1000 + 2
        );
        let ltp_frame = format!(
            r#"{{"event_type":"last_trade_price","market":"{COND}","asset_id":"up1","price":"0.72","size":"5","side":"SELL","fee_rate_bps":"1000","transaction_hash":"0xtx","timestamp":"{}"}}"#,
            ts * 1000 + 3
        );
        let tick_frame = format!(
            r#"{{"event_type":"tick_size_change","market":"{COND}","asset_id":"down1","old_tick_size":"0.01","new_tick_size":"0.001","timestamp":"{}"}}"#,
            ts * 1000 + 4
        );
        let bba_frame = format!(
            r#"{{"event_type":"best_bid_ask","market":"{COND}","asset_id":"up1","best_bid":"0.5","best_ask":"0.51","timestamp":"{}"}}"#,
            ts * 1000 + 5
        );
        write_gz_jsonl(
            dir.path(),
            "market",
            "2026-12-26",
            15,
            &[
                rl(ts * 1000 + 1, "market", 1, &book_frame),
                rl(ts * 1000 + 2, "market", 2, &pc_frame),
                rl(ts * 1000 + 3, "market", 3, &ltp_frame),
                rl(ts * 1000 + 4, "market", 4, &tick_frame),
                rl(ts * 1000 + 5, "market", 5, &bba_frame),
                rl(ts * 1000 + 5, "market", 6, "PONG"),
                rl(ts * 1000 + 5, "market", 7, "not json at all"),
            ],
        );
        let binance = r#"{"stream":"btcusdt@aggTrade","data":{"e":"aggTrade","E":1798302140480,"s":"BTCUSDT","a":4183339969,"p":"49411.53000000","q":"0.00021000","f":1,"l":1,"T":1798302140480,"m":false,"M":true}}"#;
        write_gz_jsonl(
            dir.path(),
            "binance",
            "2026-12-26",
            15,
            &[rl(ts * 1000 + 6, "binance", 1, binance)],
        );
        let gap = serde_json::to_string(&GapRecord {
            gap_kind: "sequence_gap".into(),
            stream: "market".into(),
            asset: Some("up1".into()),
            slug: Some(format!("btc-updown-5m-{ts}")),
            start_ts_ms: 100,
            end_ts_ms: 150,
            duration_ms: 50,
            conn_id: 1,
            detail: "expected 42, got 44".into(),
        })
        .unwrap();
        write_gz_jsonl(
            dir.path(),
            "gaps",
            "2026-12-26",
            15,
            &[rl(ts * 1000 + 7, "gaps", 0, &gap)],
        );

        let mut state = UploadState::default();
        let summary = export_hour(dir.path(), &mut state, hour_start, now_ms(), 300).unwrap();
        assert_eq!(
            summary.object_key,
            "polymarket_orderbook_2026-12-26T15.parquet"
        );
        assert_eq!(summary.parse_errors, 1);
        assert_eq!(summary.rows, 8);
        assert_eq!(summary.rows_by_type["book"], 1);
        assert_eq!(summary.rows_by_type["price_change"], 2);
        assert_eq!(summary.rows_by_type["last_trade_price"], 1);
        assert_eq!(summary.rows_by_type["tick_size_change"], 1);
        assert_eq!(summary.rows_by_type["resolution_price"], 1);
        assert_eq!(summary.rows_by_type["window_metadata"], 1);
        assert_eq!(summary.rows_by_type["gap"], 1);
        assert_eq!(
            summary.bytes,
            fs::metadata(local_parquet_path(dir.path(), hour_start))
                .unwrap()
                .len()
        );

        let path = local_parquet_path(dir.path(), hour_start);
        let file = File::open(&path).unwrap();
        let builder = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
        let schema = builder.schema().clone();
        // Schema: exact field names and types (first 16 = reference format).
        let expected = events_schema();
        assert_eq!(schema.fields().len(), expected.fields().len());
        for (a, b) in schema.fields().iter().zip(expected.fields().iter()) {
            assert_eq!(a.name(), b.name());
            assert_eq!(a.data_type(), b.data_type(), "type of {}", a.name());
            assert_eq!(
                a.is_nullable(),
                b.is_nullable(),
                "nullability of {}",
                a.name()
            );
        }
        let md = builder.metadata().clone();
        let rg = md.row_group(0);
        for i in 0..rg.num_columns() {
            let c = rg.column(i);
            // Parquet metadata stores only the codec, not the ZSTD level
            // (the writer is configured with level 9 in `writer_properties`).
            assert!(
                matches!(c.compression(), PqCompression::ZSTD(_)),
                "{} compression: {:?}",
                c.column_path(),
                c.compression()
            );
            let encs: Vec<Encoding> = c.encodings().collect();
            let name = c.column_path().string();
            if ["timestamp_received", "timestamp", "fee_rate_bps"].contains(&name.as_str()) {
                assert!(
                    encs.contains(&Encoding::DELTA_BINARY_PACKED),
                    "{name} encodings: {encs:?}"
                );
            } else if name == "is_buyer_maker" {
                // BOOLEAN has no dictionary encoding; RLE is expected for v2.
                assert!(encs.contains(&Encoding::RLE), "{name} encodings: {encs:?}");
            } else {
                assert!(
                    encs.iter().any(|e| matches!(
                        e,
                        Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
                    )),
                    "{name} encodings: {encs:?}"
                );
            }
        }
        let batches: Vec<RecordBatch> = builder.build().unwrap().map(|b| b.unwrap()).collect();
        assert_eq!(batches.len(), 1);
        let b = &batches[0];
        assert_eq!(b.num_rows(), 8);

        let col_str = |i: usize| -> Vec<Option<String>> {
            let arr = b.column(i).as_any().downcast_ref::<StringArray>().unwrap();
            (0..arr.len())
                .map(|r| {
                    if arr.is_null(r) {
                        None
                    } else {
                        Some(arr.value(r).to_string())
                    }
                })
                .collect()
        };
        let col_ts = |i: usize| -> Vec<Option<i64>> {
            let arr = b
                .column(i)
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .unwrap();
            (0..arr.len())
                .map(|r| {
                    if arr.is_null(r) {
                        None
                    } else {
                        Some(arr.value(r))
                    }
                })
                .collect()
        };
        let col_dec = |i: usize| -> Vec<Option<i128>> {
            let arr = b
                .column(i)
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .unwrap();
            (0..arr.len())
                .map(|r| {
                    if arr.is_null(r) {
                        None
                    } else {
                        Some(arr.value(r))
                    }
                })
                .collect()
        };

        // Order: (market, asset_id, timestamp_received).
        // market "" rows first (resolution, gap), then COND rows:
        // asset "" (window), "down1" (price_change, tick), "up1" (book, pc, trade).
        let event_type = col_str(3);
        assert_eq!(
            event_type,
            vec![
                Some("resolution_price".into()),
                Some("gap".into()),
                Some("window_metadata".into()),
                Some("price_change".into()),
                Some("tick_size_change".into()),
                Some("book".into()),
                Some("price_change".into()),
                Some("last_trade_price".into()),
            ]
        );
        let asset_id = col_str(4);
        assert_eq!(
            asset_id,
            vec![
                Some("".into()),
                Some("".into()),
                Some("".into()),
                Some("down1".into()),
                Some("down1".into()),
                Some("up1".into()),
                Some("up1".into()),
                Some("up1".into()),
            ]
        );
        let recv = col_ts(0);
        assert_eq!(
            recv,
            vec![
                Some(ts * 1000 + 6),
                Some(ts * 1000 + 7),
                Some(ts * 1000),
                Some(ts * 1000 + 2),
                Some(ts * 1000 + 4),
                Some(ts * 1000 + 1),
                Some(ts * 1000 + 2),
                Some(ts * 1000 + 3),
            ]
        );
        let exch = col_ts(1);
        assert_eq!(exch[0], Some(1798302140480)); // Binance trade time T
        assert_eq!(exch[1], Some(100)); // gap start
        assert_eq!(exch[2], Some((ts + 300) * 1000)); // window end
        assert_eq!(exch[5], Some(ts * 1000 + 1)); // book exchange timestamp

        let market = b
            .column(2)
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .unwrap();
        assert!(market.value(0).iter().all(|&x| x == 0));
        assert_eq!(market.value(2), COND.as_bytes());
        assert_eq!(market.value(5), COND.as_bytes());

        // book: bids/asks as reference storage-shape JSON text.
        let bids = col_str(5);
        assert_eq!(bids[5].as_deref(), Some(r#"[["0.5","10"],["0.4","20"]]"#));
        assert!(bids.iter().enumerate().all(|(i, v)| i == 5 || v.is_none()));
        let asks = col_str(6);
        assert_eq!(asks[5].as_deref(), Some(r#"[["0.6","5"]]"#));

        // price_change down1 (row 3) and up1 (row 6): Decimal32(4)/Decimal64(6).
        let price = col_dec(7);
        let size = col_dec(8);
        assert_eq!(price[3], Some(4_900)); // 0.49 at scale 4
        assert_eq!(size[3], Some(30_000_000)); // 30 at scale 6
        assert_eq!(price[6], Some(5_100)); // 0.51
        assert_eq!(size[6], Some(25_000_000)); // 25
        assert!(price[0].is_none() && price[2].is_none() && price[5].is_none());
        let side = col_str(9);
        assert_eq!(side[3].as_deref(), Some("SELL"));
        assert_eq!(side[6].as_deref(), Some("BUY"));
        let best_bid = col_dec(10);
        let best_ask = col_dec(11);
        assert_eq!(best_bid[6], Some(5_100));
        assert_eq!(best_ask[6], Some(5_200));
        assert!(best_bid[5].is_none()); // book rows have NULL best_bid

        // last_trade_price (row 7)
        assert_eq!(price[7], Some(7_200)); // 0.72
        assert_eq!(size[7], Some(5_000_000)); // 5
        assert_eq!(side[7].as_deref(), Some("SELL"));
        let fee = b.column(12).as_any().downcast_ref::<UInt16Array>().unwrap();
        assert_eq!(fee.value(7), 1000);
        assert!(fee.is_null(0));
        let tx = col_str(13);
        assert_eq!(tx[7].as_deref(), Some("0xtx"));
        assert!(tx[0].is_none());

        // tick_size_change (row 4)
        let old_tick = col_dec(14);
        let new_tick = col_dec(15);
        assert_eq!(old_tick[4], Some(100)); // 0.01 at scale 4
        assert_eq!(new_tick[4], Some(10)); // 0.001 at scale 4

        // window_metadata row (row 2)
        let slug = col_str(16);
        assert_eq!(slug[2].as_deref(), Some("btc-updown-5m-1798300500"));
        assert!(slug[0].is_none());
        let asset = col_str(17);
        assert_eq!(asset[2].as_deref(), Some("btc"));
        let tick_init = col_dec(28);
        let tick_final = col_dec(29);
        assert_eq!(tick_init[2], Some(100));
        assert_eq!(tick_final[2], Some(10));
        let ptb = col_dec(30);
        let fp = col_dec(31);
        assert_eq!(ptb[2], dec_to_i128("49330.9545437627", 18));
        assert_eq!(fp[2], dec_to_i128("49336.167089680384", 18));
        let win_outcome = col_str(33);
        assert_eq!(win_outcome[2].as_deref(), Some("Up"));
        let resolved_via = col_str(37);
        assert_eq!(resolved_via[2].as_deref(), Some("ws"));

        // resolution_price row (row 0)
        let symbol = col_str(40);
        assert_eq!(symbol[0].as_deref(), Some("BTCUSDT"));
        let stream = col_str(41);
        assert_eq!(stream[0].as_deref(), Some("btcusdt@aggTrade"));
        let rprice = col_dec(43);
        let rqty = col_dec(44);
        assert_eq!(rprice[0], dec_to_i128("49411.53000000", 18));
        assert_eq!(rqty[0], dec_to_i128("0.00021000", 18));
        let event_ts = col_ts(45);
        assert_eq!(event_ts[0], Some(1798302140480));
        let is_maker = b
            .column(46)
            .as_any()
            .downcast_ref::<arrow::array::BooleanArray>()
            .unwrap();
        assert!(!is_maker.is_null(0));
        assert!(!is_maker.value(0));

        // gap row (row 1)
        let gap_kind = col_str(47);
        assert_eq!(gap_kind[1].as_deref(), Some("sequence_gap"));
        let gap_end = col_ts(48);
        assert_eq!(gap_end[1], Some(150));
        let detail = col_str(51);
        assert_eq!(detail[1].as_deref(), Some("expected 42, got 44"));

        // state: single pending object + exported hour
        assert_eq!(state.objects.len(), 1);
        let obj = state.objects.values().next().unwrap();
        assert_eq!(obj.status, "pending");
        assert_eq!(obj.hour_key, "2026-12-26/15");
        let eh = &state.exported_hours["2026-12-26/15"];
        assert_eq!(
            eh.objects,
            vec!["polymarket_orderbook_2026-12-26T15.parquet".to_string()]
        );
        assert_eq!(eh.rows, 8);
    }

    #[test]
    fn lists_completed_hours_respecting_delay() {
        let dir = tempfile::tempdir().unwrap();
        let ts = 1_798_300_500_i64; // 15:55
        let hour_start = hour_start_ms(ts * 1000); // 15:00
        write_gz_jsonl(
            dir.path(),
            "market",
            "2026-12-26",
            15,
            &[rl(ts * 1000, "market", 1, "{}")],
        );
        // Before hour end + delay: not exportable.
        assert!(list_completed_hours(dir.path(), hour_start + 3_600_000 + 179_000, 180).is_empty());
        // After hour end + delay: exportable.
        assert_eq!(
            list_completed_hours(dir.path(), hour_start + 3_600_000 + 180_000, 180),
            vec![hour_start]
        );
    }
}
