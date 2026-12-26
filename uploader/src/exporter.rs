//! Raw JSONL -> zstd Parquet exporter.
//!
//! Produces separate tables for book, price_change, last_trade_price,
//! tick_size_change, resolution_prices (Binance spot), window_metadata and
//! gaps, partitioned as `{table}/date=YYYY-MM-DD/hour=HH/part.parquet`.

use crate::schema::{self, dec_to_i128, BIG_P, BIG_S, CLOB_P, CLOB_S};
use crate::state::{hour_key, local_parquet_path, object_key, ExportedHour, UploadState};
use anyhow::{Context, Result};
use arrow::array::ArrayRef;
use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use collector::model::{hour_bucket, hour_start_ms, RawLine};
use collector::windows::list_windows;
use flate2::read::GzDecoder;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use serde_json::Value;
use std::collections::{BTreeSet, HashMap};
use std::fs::{self, File};
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::sync::Arc;

#[allow(dead_code)]
pub const TABLES: [&str; 7] = [
    "book",
    "price_change",
    "last_trade_price",
    "tick_size_change",
    "resolution_prices",
    "window_metadata",
    "gaps",
];

#[derive(Debug, Clone)]
pub struct TableSummary {
    pub table: String,
    pub rows: usize,
    pub bytes: u64,
}

#[derive(Debug, Default)]
pub struct ExportSummary {
    pub hour_key: String,
    pub tables: Vec<TableSummary>,
    pub parse_errors: u64,
}

#[derive(Clone)]
struct AssetInfo {
    slug: String,
    asset: String,
    outcome: String,
    window_ts: i64,
}

type Lookup = HashMap<String, AssetInfo>;

fn build_lookup(data_dir: &Path) -> Lookup {
    let mut map = HashMap::new();
    for meta in list_windows(data_dir) {
        map.insert(
            meta.up_asset_id.clone(),
            AssetInfo {
                slug: meta.slug.clone(),
                asset: meta.asset.clone(),
                outcome: meta.up_outcome.clone(),
                window_ts: meta.window_ts,
            },
        );
        map.insert(
            meta.down_asset_id.clone(),
            AssetInfo {
                slug: meta.slug.clone(),
                asset: meta.asset.clone(),
                outcome: meta.down_outcome.clone(),
                window_ts: meta.window_ts,
            },
        );
    }
    map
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

fn jdec(v: &Value, key: &str, scale: u32) -> Option<i128> {
    jstr(v, key).and_then(|s| dec_to_i128(&s, scale))
}

fn jlevels(v: &Value, key: &str) -> Vec<(i128, i128)> {
    v.get(key)
        .and_then(|x| x.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|lv| {
                    let p = jstr(lv, "price")?;
                    let sz = jstr(lv, "size")?;
                    Some((
                        dec_to_i128(&p, CLOB_S as u32)?,
                        dec_to_i128(&sz, CLOB_S as u32)?,
                    ))
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Read all finalized raw lines for one stream/hour.
fn read_raw_lines(
    data_dir: &Path,
    stream: &str,
    date: &str,
    hour: u8,
    parse_errors: &mut u64,
) -> Vec<RawLine> {
    let dir = data_dir
        .join("raw")
        .join(stream)
        .join(format!("date={date}"))
        .join(format!("hour={hour:02}"));
    let Ok(entries) = fs::read_dir(&dir) else {
        return Vec::new();
    };
    let mut files: Vec<_> = entries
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
    let mut lines = Vec::new();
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
                    match serde_json::from_str::<RawLine>(t) {
                        Ok(line) => lines.push(line),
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
    lines
}

#[derive(Default)]
struct BookRow {
    recv_ts: i64,
    exchange_ts: Option<i64>,
    frame_id: u64,
    market: Option<String>,
    asset_id: Option<String>,
    slug: Option<String>,
    asset: Option<String>,
    outcome: Option<String>,
    window_ts: Option<i64>,
    epoch: Option<String>,
    seq: Option<i64>,
    hash: Option<String>,
    tick_size: Option<i128>,
    last_trade_price: Option<i128>,
    version: Option<String>,
    bids: Vec<(i128, i128)>,
    asks: Vec<(i128, i128)>,
}

#[derive(Default)]
struct PriceChangeRow {
    recv_ts: i64,
    exchange_ts: Option<i64>,
    frame_id: u64,
    market: Option<String>,
    asset_id: Option<String>,
    slug: Option<String>,
    asset: Option<String>,
    outcome: Option<String>,
    window_ts: Option<i64>,
    price: Option<i128>,
    size: Option<i128>,
    side: Option<String>,
    best_bid: Option<i128>,
    best_ask: Option<i128>,
    epoch: Option<String>,
    seq: Option<i64>,
    hash: Option<String>,
}

#[derive(Default)]
struct LastTradeRow {
    recv_ts: i64,
    exchange_ts: Option<i64>,
    frame_id: u64,
    market: Option<String>,
    asset_id: Option<String>,
    slug: Option<String>,
    asset: Option<String>,
    outcome: Option<String>,
    window_ts: Option<i64>,
    price: Option<i128>,
    size: Option<i128>,
    side: Option<String>,
    fee_rate_bps: Option<String>,
    transaction_hash: Option<String>,
}

#[derive(Default)]
struct TickRow {
    recv_ts: i64,
    exchange_ts: Option<i64>,
    market: Option<String>,
    asset_id: Option<String>,
    slug: Option<String>,
    asset: Option<String>,
    outcome: Option<String>,
    window_ts: Option<i64>,
    old_tick_size: Option<i128>,
    new_tick_size: Option<i128>,
}

#[derive(Default)]
struct ResolutionRow {
    recv_ts: i64,
    conn_id: u32,
    frame_id: u64,
    stream_name: Option<String>,
    symbol: Option<String>,
    agg_trade_id: Option<i64>,
    price: Option<i128>,
    quantity: Option<i128>,
    trade_ts: Option<i64>,
    event_ts: Option<i64>,
    is_buyer_maker: Option<bool>,
}

#[derive(Default)]
struct WindowRow {
    meta: collector::model::WindowMetadata,
}

#[derive(Default)]
struct GapRow {
    observed_ts: i64,
    stream: Option<String>,
    gap_kind: Option<String>,
    asset: Option<String>,
    slug: Option<String>,
    start_ts: Option<i64>,
    end_ts: Option<i64>,
    duration_ms: Option<i64>,
    conn_id: Option<u32>,
    detail: Option<String>,
}

#[derive(Default)]
struct Tables {
    book: Vec<BookRow>,
    price_change: Vec<PriceChangeRow>,
    last_trade: Vec<LastTradeRow>,
    tick: Vec<TickRow>,
    resolution: Vec<ResolutionRow>,
    windows: Vec<WindowRow>,
    gaps: Vec<GapRow>,
}

fn parse_market_lines(
    lines: &[RawLine],
    lookup: &Lookup,
    out: &mut Tables,
    parse_errors: &mut u64,
) {
    for rl in lines {
        let value: Value = match serde_json::from_str(&rl.raw) {
            Ok(v) => v,
            Err(_) => {
                *parse_errors += 1;
                continue;
            }
        };
        let items: Vec<&Value> = match &value {
            Value::Array(a) => a.iter().collect(),
            Value::Object(_) => vec![&value],
            _ => {
                *parse_errors += 1;
                continue;
            }
        };
        for item in items {
            let Some(obj) = item.as_object() else {
                continue;
            };
            let et = obj.get("event_type").and_then(|v| v.as_str()).unwrap_or("");
            let exchange_ts = jint(item, "timestamp");
            let asset_id = jstr(item, "asset_id");
            let info = asset_id.as_ref().and_then(|a| lookup.get(a)).cloned();
            match et {
                "book" => out.book.push(BookRow {
                    recv_ts: rl.recv_ts_ms,
                    exchange_ts,
                    frame_id: rl.frame_id,
                    market: jstr(item, "market"),
                    asset_id,
                    slug: info.as_ref().map(|i| i.slug.clone()),
                    asset: info.as_ref().map(|i| i.asset.clone()),
                    outcome: info.as_ref().map(|i| i.outcome.clone()),
                    window_ts: info.as_ref().map(|i| i.window_ts),
                    epoch: jstr(item, "epoch"),
                    seq: jint(item, "seq"),
                    hash: jstr(item, "hash"),
                    tick_size: jdec(item, "tick_size", CLOB_S as u32),
                    last_trade_price: jdec(item, "last_trade_price", CLOB_S as u32),
                    version: jstr(item, "version"),
                    bids: jlevels(item, "bids"),
                    asks: jlevels(item, "asks"),
                }),
                "price_change" => {
                    if let Some(arr) = item.get("price_changes").and_then(|v| v.as_array()) {
                        for entry in arr {
                            let entry_asset = jstr(entry, "asset_id");
                            let entry_info =
                                entry_asset.as_ref().and_then(|a| lookup.get(a)).cloned();
                            out.price_change.push(PriceChangeRow {
                                recv_ts: rl.recv_ts_ms,
                                exchange_ts,
                                frame_id: rl.frame_id,
                                market: jstr(item, "market"),
                                asset_id: entry_asset,
                                slug: entry_info.as_ref().map(|i| i.slug.clone()),
                                asset: entry_info.as_ref().map(|i| i.asset.clone()),
                                outcome: entry_info.as_ref().map(|i| i.outcome.clone()),
                                window_ts: entry_info.as_ref().map(|i| i.window_ts),
                                price: jdec(entry, "price", CLOB_S as u32),
                                size: jdec(entry, "size", CLOB_S as u32),
                                side: jstr(entry, "side"),
                                best_bid: jdec(entry, "best_bid", CLOB_S as u32),
                                best_ask: jdec(entry, "best_ask", CLOB_S as u32),
                                epoch: jstr(entry, "epoch"),
                                seq: jint(entry, "seq"),
                                hash: jstr(entry, "hash"),
                            });
                        }
                    }
                }
                "last_trade_price" => out.last_trade.push(LastTradeRow {
                    recv_ts: rl.recv_ts_ms,
                    exchange_ts,
                    frame_id: rl.frame_id,
                    market: jstr(item, "market"),
                    asset_id,
                    slug: info.as_ref().map(|i| i.slug.clone()),
                    asset: info.as_ref().map(|i| i.asset.clone()),
                    outcome: info.as_ref().map(|i| i.outcome.clone()),
                    window_ts: info.as_ref().map(|i| i.window_ts),
                    price: jdec(item, "price", CLOB_S as u32),
                    size: jdec(item, "size", CLOB_S as u32),
                    side: jstr(item, "side"),
                    fee_rate_bps: jstr(item, "fee_rate_bps"),
                    transaction_hash: jstr(item, "transaction_hash"),
                }),
                "tick_size_change" => out.tick.push(TickRow {
                    recv_ts: rl.recv_ts_ms,
                    exchange_ts,
                    market: jstr(item, "market"),
                    asset_id,
                    slug: info.as_ref().map(|i| i.slug.clone()),
                    asset: info.as_ref().map(|i| i.asset.clone()),
                    outcome: info.as_ref().map(|i| i.outcome.clone()),
                    window_ts: info.as_ref().map(|i| i.window_ts),
                    old_tick_size: jdec(item, "old_tick_size", CLOB_S as u32),
                    new_tick_size: jdec(item, "new_tick_size", CLOB_S as u32),
                }),
                _ => {}
            }
        }
    }
}

fn parse_binance_lines(lines: &[RawLine], out: &mut Tables, parse_errors: &mut u64) {
    for rl in lines {
        let value: Value = match serde_json::from_str(&rl.raw) {
            Ok(v) => v,
            Err(_) => {
                *parse_errors += 1;
                continue;
            }
        };
        let (stream_name, data) = match value.get("data") {
            Some(d) => (jstr(&value, "stream"), d),
            None => (None, &value),
        };
        let Some(obj) = data.as_object() else {
            continue;
        };
        let e = obj.get("e").and_then(|v| v.as_str()).unwrap_or("");
        if e != "aggTrade" {
            continue;
        }
        let symbol = jstr(data, "s");
        let stream_name = stream_name.or_else(|| {
            symbol
                .as_ref()
                .map(|s| format!("{}@aggTrade", s.to_lowercase()))
        });
        out.resolution.push(ResolutionRow {
            recv_ts: rl.recv_ts_ms,
            conn_id: rl.conn_id,
            frame_id: rl.frame_id,
            stream_name,
            symbol,
            agg_trade_id: jint(data, "a"),
            price: jdec(data, "p", BIG_S as u32),
            quantity: jdec(data, "q", BIG_S as u32),
            trade_ts: jint(data, "T"),
            event_ts: jint(data, "E"),
            is_buyer_maker: obj.get("m").and_then(|v| v.as_bool()),
        });
    }
}

fn parse_gap_lines(lines: &[RawLine], out: &mut Tables, parse_errors: &mut u64) {
    for rl in lines {
        match serde_json::from_str::<collector::model::GapRecord>(&rl.raw) {
            Ok(g) => out.gaps.push(GapRow {
                observed_ts: rl.recv_ts_ms,
                stream: Some(g.stream),
                gap_kind: Some(g.gap_kind),
                asset: g.asset,
                slug: g.slug,
                start_ts: Some(g.start_ts_ms),
                end_ts: Some(g.end_ts_ms),
                duration_ms: Some(g.duration_ms),
                conn_id: Some(g.conn_id),
                detail: Some(g.detail),
            }),
            Err(_) => *parse_errors += 1,
        }
    }
}

fn build_batch(schema: Arc<Schema>, columns: Vec<ArrayRef>) -> Result<RecordBatch> {
    RecordBatch::try_new(schema, columns).context("build record batch")
}

fn book_batch(rows: &[BookRow]) -> Result<RecordBatch> {
    let bids: Vec<Vec<(i128, i128)>> = rows.iter().map(|r| r.bids.clone()).collect();
    let asks: Vec<Vec<(i128, i128)>> = rows.iter().map(|r| r.asks.clone()).collect();
    build_batch(
        schema::book_schema(),
        vec![
            schema::ts_col(rows.iter().map(|r| Some(r.recv_ts)).collect()),
            schema::ts_col(rows.iter().map(|r| r.exchange_ts).collect()),
            schema::u64_col(rows.iter().map(|r| Some(r.frame_id)).collect()),
            schema::str_col(rows.iter().map(|r| r.market.clone()).collect()),
            schema::str_col(rows.iter().map(|r| r.asset_id.clone()).collect()),
            schema::str_col(rows.iter().map(|r| r.slug.clone()).collect()),
            schema::str_col(rows.iter().map(|r| r.asset.clone()).collect()),
            schema::str_col(rows.iter().map(|r| r.outcome.clone()).collect()),
            schema::i64_col(rows.iter().map(|r| r.window_ts).collect()),
            schema::str_col(rows.iter().map(|r| r.epoch.clone()).collect()),
            schema::i64_col(rows.iter().map(|r| r.seq).collect()),
            schema::str_col(rows.iter().map(|r| r.hash.clone()).collect()),
            schema::dec_col(rows.iter().map(|r| r.tick_size).collect(), CLOB_P, CLOB_S),
            schema::dec_col(
                rows.iter().map(|r| r.last_trade_price).collect(),
                CLOB_P,
                CLOB_S,
            ),
            schema::str_col(rows.iter().map(|r| r.version.clone()).collect()),
            schema::levels_col(&bids),
            schema::levels_col(&asks),
        ],
    )
}

fn price_change_batch(rows: &[PriceChangeRow]) -> Result<RecordBatch> {
    build_batch(
        schema::price_change_schema(),
        vec![
            schema::ts_col(rows.iter().map(|r| Some(r.recv_ts)).collect()),
            schema::ts_col(rows.iter().map(|r| r.exchange_ts).collect()),
            schema::u64_col(rows.iter().map(|r| Some(r.frame_id)).collect()),
            schema::str_col(rows.iter().map(|r| r.market.clone()).collect()),
            schema::str_col(rows.iter().map(|r| r.asset_id.clone()).collect()),
            schema::str_col(rows.iter().map(|r| r.slug.clone()).collect()),
            schema::str_col(rows.iter().map(|r| r.asset.clone()).collect()),
            schema::str_col(rows.iter().map(|r| r.outcome.clone()).collect()),
            schema::i64_col(rows.iter().map(|r| r.window_ts).collect()),
            schema::dec_col(rows.iter().map(|r| r.price).collect(), CLOB_P, CLOB_S),
            schema::dec_col(rows.iter().map(|r| r.size).collect(), CLOB_P, CLOB_S),
            schema::str_col(rows.iter().map(|r| r.side.clone()).collect()),
            schema::dec_col(rows.iter().map(|r| r.best_bid).collect(), CLOB_P, CLOB_S),
            schema::dec_col(rows.iter().map(|r| r.best_ask).collect(), CLOB_P, CLOB_S),
            schema::str_col(rows.iter().map(|r| r.epoch.clone()).collect()),
            schema::i64_col(rows.iter().map(|r| r.seq).collect()),
            schema::str_col(rows.iter().map(|r| r.hash.clone()).collect()),
        ],
    )
}

fn last_trade_batch(rows: &[LastTradeRow]) -> Result<RecordBatch> {
    build_batch(
        schema::last_trade_schema(),
        vec![
            schema::ts_col(rows.iter().map(|r| Some(r.recv_ts)).collect()),
            schema::ts_col(rows.iter().map(|r| r.exchange_ts).collect()),
            schema::u64_col(rows.iter().map(|r| Some(r.frame_id)).collect()),
            schema::str_col(rows.iter().map(|r| r.market.clone()).collect()),
            schema::str_col(rows.iter().map(|r| r.asset_id.clone()).collect()),
            schema::str_col(rows.iter().map(|r| r.slug.clone()).collect()),
            schema::str_col(rows.iter().map(|r| r.asset.clone()).collect()),
            schema::str_col(rows.iter().map(|r| r.outcome.clone()).collect()),
            schema::i64_col(rows.iter().map(|r| r.window_ts).collect()),
            schema::dec_col(rows.iter().map(|r| r.price).collect(), CLOB_P, CLOB_S),
            schema::dec_col(rows.iter().map(|r| r.size).collect(), CLOB_P, CLOB_S),
            schema::str_col(rows.iter().map(|r| r.side.clone()).collect()),
            schema::str_col(rows.iter().map(|r| r.fee_rate_bps.clone()).collect()),
            schema::str_col(rows.iter().map(|r| r.transaction_hash.clone()).collect()),
        ],
    )
}

fn tick_batch(rows: &[TickRow]) -> Result<RecordBatch> {
    build_batch(
        schema::tick_size_schema(),
        vec![
            schema::ts_col(rows.iter().map(|r| Some(r.recv_ts)).collect()),
            schema::ts_col(rows.iter().map(|r| r.exchange_ts).collect()),
            schema::str_col(rows.iter().map(|r| r.market.clone()).collect()),
            schema::str_col(rows.iter().map(|r| r.asset_id.clone()).collect()),
            schema::str_col(rows.iter().map(|r| r.slug.clone()).collect()),
            schema::str_col(rows.iter().map(|r| r.asset.clone()).collect()),
            schema::str_col(rows.iter().map(|r| r.outcome.clone()).collect()),
            schema::i64_col(rows.iter().map(|r| r.window_ts).collect()),
            schema::dec_col(
                rows.iter().map(|r| r.old_tick_size).collect(),
                CLOB_P,
                CLOB_S,
            ),
            schema::dec_col(
                rows.iter().map(|r| r.new_tick_size).collect(),
                CLOB_P,
                CLOB_S,
            ),
        ],
    )
}

fn resolution_batch(rows: &[ResolutionRow]) -> Result<RecordBatch> {
    build_batch(
        schema::resolution_prices_schema(),
        vec![
            schema::ts_col(rows.iter().map(|r| Some(r.recv_ts)).collect()),
            schema::u32_col(rows.iter().map(|r| Some(r.conn_id)).collect()),
            schema::u64_col(rows.iter().map(|r| Some(r.frame_id)).collect()),
            schema::str_col(rows.iter().map(|r| r.stream_name.clone()).collect()),
            schema::str_col(rows.iter().map(|r| r.symbol.clone()).collect()),
            schema::i64_col(rows.iter().map(|r| r.agg_trade_id).collect()),
            schema::dec_col(rows.iter().map(|r| r.price).collect(), BIG_P, BIG_S),
            schema::dec_col(rows.iter().map(|r| r.quantity).collect(), BIG_P, BIG_S),
            schema::ts_col(rows.iter().map(|r| r.trade_ts).collect()),
            schema::ts_col(rows.iter().map(|r| r.event_ts).collect()),
            schema::bool_col(rows.iter().map(|r| r.is_buyer_maker).collect()),
        ],
    )
}

fn window_batch(rows: &[WindowRow]) -> Result<RecordBatch> {
    let m: Vec<&collector::model::WindowMetadata> = rows.iter().map(|r| &r.meta).collect();
    build_batch(
        schema::window_metadata_schema(),
        vec![
            schema::str_col(m.iter().map(|x| Some(x.slug.clone())).collect()),
            schema::str_col(m.iter().map(|x| Some(x.asset.clone())).collect()),
            schema::i64_col(m.iter().map(|x| Some(x.window_ts)).collect()),
            schema::str_col(m.iter().map(|x| Some(x.start_time.clone())).collect()),
            schema::str_col(m.iter().map(|x| Some(x.end_time.clone())).collect()),
            schema::str_col(m.iter().map(|x| Some(x.event_id.clone())).collect()),
            schema::str_col(m.iter().map(|x| Some(x.market_id.clone())).collect()),
            schema::str_col(m.iter().map(|x| Some(x.condition_id.clone())).collect()),
            schema::str_col(m.iter().map(|x| Some(x.version.clone())).collect()),
            schema::str_col(m.iter().map(|x| Some(x.up_asset_id.clone())).collect()),
            schema::str_col(m.iter().map(|x| Some(x.down_asset_id.clone())).collect()),
            schema::str_col(m.iter().map(|x| Some(x.up_outcome.clone())).collect()),
            schema::str_col(m.iter().map(|x| Some(x.down_outcome.clone())).collect()),
            schema::dec_col(
                m.iter()
                    .map(|x| {
                        x.tick_size_initial
                            .as_deref()
                            .and_then(|s| dec_to_i128(s, CLOB_S as u32))
                    })
                    .collect(),
                CLOB_P,
                CLOB_S,
            ),
            schema::dec_col(
                m.iter()
                    .map(|x| {
                        x.tick_size_final
                            .as_deref()
                            .and_then(|s| dec_to_i128(s, CLOB_S as u32))
                    })
                    .collect(),
                CLOB_P,
                CLOB_S,
            ),
            schema::dec_col(
                m.iter()
                    .map(|x| {
                        x.price_to_beat
                            .as_deref()
                            .and_then(|s| dec_to_i128(s, BIG_S as u32))
                    })
                    .collect(),
                BIG_P,
                BIG_S,
            ),
            schema::dec_col(
                m.iter()
                    .map(|x| {
                        x.final_price
                            .as_deref()
                            .and_then(|s| dec_to_i128(s, BIG_S as u32))
                    })
                    .collect(),
                BIG_P,
                BIG_S,
            ),
            schema::str_col(m.iter().map(|x| x.winning_asset_id.clone()).collect()),
            schema::str_col(m.iter().map(|x| x.winning_outcome.clone()).collect()),
            schema::str_col(m.iter().map(|x| x.outcome_prices.clone()).collect()),
            schema::str_col(m.iter().map(|x| x.closed_time.clone()).collect()),
            schema::str_col(m.iter().map(|x| x.resolution_status.clone()).collect()),
            schema::str_col(m.iter().map(|x| x.resolved_via.clone()).collect()),
            schema::i64_col(m.iter().map(|x| x.subscribed_at_ms).collect()),
            schema::i64_col(m.iter().map(|x| x.unsubscribed_at_ms).collect()),
        ],
    )
}

fn gap_batch(rows: &[GapRow]) -> Result<RecordBatch> {
    build_batch(
        schema::gaps_schema(),
        vec![
            schema::ts_col(rows.iter().map(|r| Some(r.observed_ts)).collect()),
            schema::str_col(rows.iter().map(|r| r.stream.clone()).collect()),
            schema::str_col(rows.iter().map(|r| r.gap_kind.clone()).collect()),
            schema::str_col(rows.iter().map(|r| r.asset.clone()).collect()),
            schema::str_col(rows.iter().map(|r| r.slug.clone()).collect()),
            schema::ts_col(rows.iter().map(|r| r.start_ts).collect()),
            schema::ts_col(rows.iter().map(|r| r.end_ts).collect()),
            schema::i64_col(rows.iter().map(|r| r.duration_ms).collect()),
            schema::u32_col(rows.iter().map(|r| r.conn_id).collect()),
            schema::str_col(rows.iter().map(|r| r.detail.clone()).collect()),
        ],
    )
}

fn write_parquet(path: &Path, schema: Arc<Schema>, batch: &RecordBatch) -> Result<u64> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
    }
    let tmp = path.with_extension("parquet.tmp");
    let file = File::create(&tmp).with_context(|| format!("create {}", tmp.display()))?;
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
        .build();
    let mut writer = ArrowWriter::try_new(file, schema, Some(props)).context("parquet writer")?;
    writer.write(batch).context("write parquet batch")?;
    writer.close().context("close parquet writer")?;
    fs::rename(&tmp, path).with_context(|| format!("rename {}", path.display()))?;
    Ok(fs::metadata(path)?.len())
}

fn record_object(state: &mut UploadState, table: &str, hour_key: &str, size: u64) {
    let key = object_key(table, hour_key);
    let entry = state.objects.entry(key).or_default();
    let already_verified = entry.status == "uploaded"
        && entry.local_size == Some(size)
        && entry.remote_size == Some(size);
    if !already_verified {
        entry.status = "pending".into();
        entry.table = table.into();
        entry.hour_key = hour_key.into();
        entry.local_size = Some(size);
        entry.remote_size = None;
        entry.uploaded_at_ms = None;
        entry.next_retry_ms = None;
        entry.last_error = None;
        entry.local_deleted_at_ms = None;
        entry.attempts = 0;
    }
}

fn write_table(
    data_dir: &Path,
    state: &mut UploadState,
    hour_key: &str,
    table: &str,
    rows: usize,
    batch: RecordBatch,
    summary: &mut ExportSummary,
) -> Result<()> {
    let path = local_parquet_path(data_dir, table, hour_key);
    let schema = batch.schema();
    let size = write_parquet(&path, schema, &batch)?;
    record_object(state, table, hour_key, size);
    summary.tables.push(TableSummary {
        table: table.to_string(),
        rows,
        bytes: size,
    });
    Ok(())
}

/// Export one UTC hour (given its start in Unix ms) to Parquet files.
pub fn export_hour(
    data_dir: &Path,
    state: &mut UploadState,
    hour_start: i64,
    now_ms: i64,
) -> Result<ExportSummary> {
    let (date, hour) = hour_bucket(hour_start);
    let hk = hour_key(hour_start);
    let mut summary = ExportSummary {
        hour_key: hk.clone(),
        ..Default::default()
    };
    let mut parse_errors = 0_u64;

    let lookup = build_lookup(data_dir);
    let market_lines = read_raw_lines(data_dir, "market", &date, hour, &mut parse_errors);
    let binance_lines = read_raw_lines(data_dir, "binance", &date, hour, &mut parse_errors);
    let gap_lines = read_raw_lines(data_dir, "gaps", &date, hour, &mut parse_errors);

    let mut tables = Tables::default();
    parse_market_lines(&market_lines, &lookup, &mut tables, &mut parse_errors);
    parse_binance_lines(&binance_lines, &mut tables, &mut parse_errors);
    parse_gap_lines(&gap_lines, &mut tables, &mut parse_errors);
    let hour_end = hour_start_ms(hour_start) + 3_600_000;
    for meta in list_windows(data_dir) {
        let wms = meta.window_ts * 1000;
        if wms >= hour_start && wms < hour_end {
            tables.windows.push(WindowRow { meta });
        }
    }

    let mut exported_tables: Vec<String> = Vec::new();
    if !tables.book.is_empty() {
        let batch = book_batch(&tables.book)?;
        write_table(
            data_dir,
            state,
            &hk,
            "book",
            tables.book.len(),
            batch,
            &mut summary,
        )?;
        exported_tables.push("book".into());
    }
    if !tables.price_change.is_empty() {
        let batch = price_change_batch(&tables.price_change)?;
        write_table(
            data_dir,
            state,
            &hk,
            "price_change",
            tables.price_change.len(),
            batch,
            &mut summary,
        )?;
        exported_tables.push("price_change".into());
    }
    if !tables.last_trade.is_empty() {
        let batch = last_trade_batch(&tables.last_trade)?;
        write_table(
            data_dir,
            state,
            &hk,
            "last_trade_price",
            tables.last_trade.len(),
            batch,
            &mut summary,
        )?;
        exported_tables.push("last_trade_price".into());
    }
    if !tables.tick.is_empty() {
        let batch = tick_batch(&tables.tick)?;
        write_table(
            data_dir,
            state,
            &hk,
            "tick_size_change",
            tables.tick.len(),
            batch,
            &mut summary,
        )?;
        exported_tables.push("tick_size_change".into());
    }
    if !tables.resolution.is_empty() {
        let batch = resolution_batch(&tables.resolution)?;
        write_table(
            data_dir,
            state,
            &hk,
            "resolution_prices",
            tables.resolution.len(),
            batch,
            &mut summary,
        )?;
        exported_tables.push("resolution_prices".into());
    }
    if !tables.windows.is_empty() {
        let batch = window_batch(&tables.windows)?;
        write_table(
            data_dir,
            state,
            &hk,
            "window_metadata",
            tables.windows.len(),
            batch,
            &mut summary,
        )?;
        exported_tables.push("window_metadata".into());
    }
    if !tables.gaps.is_empty() {
        let batch = gap_batch(&tables.gaps)?;
        write_table(
            data_dir,
            state,
            &hk,
            "gaps",
            tables.gaps.len(),
            batch,
            &mut summary,
        )?;
        exported_tables.push("gaps".into());
    }

    state.exported_hours.insert(
        hk,
        ExportedHour {
            exported_at_ms: now_ms,
            tables: exported_tables,
            cleaned_at_ms: None,
        },
    );
    summary.parse_errors = parse_errors;
    Ok(summary)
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
    use crate::state::UploadState;
    use arrow::array::{Array, Decimal128Array, ListArray, StringArray, TimestampMillisecondArray};
    use collector::model::{now_ms, GapRecord, RawLine, WindowMetadata};
    use flate2::write::GzEncoder;
    use flate2::Compression;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use std::io::Write;

    fn write_gz_jsonl(dir: &Path, stream: &str, date: &str, hour: u8, lines: &[String]) {
        let d = dir
            .join("raw")
            .join(stream)
            .join(format!("date={date}"))
            .join(format!("hour={hour:02}"));
        fs::create_dir_all(&d).unwrap();
        let f = File::create(d.join("part-test.jsonl.gz")).unwrap();
        let mut enc = GzEncoder::new(f, Compression::default());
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

    fn read_parquet(path: &Path) -> (Arc<Schema>, Vec<RecordBatch>) {
        let file = File::open(path).unwrap();
        let builder = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
        let schema = builder.schema().clone();
        let batches: Vec<RecordBatch> = builder.build().unwrap().map(|b| b.unwrap()).collect();
        (schema, batches)
    }

    #[test]
    fn exports_all_tables_with_decimals_and_timestamps() {
        let dir = tempfile::tempdir().unwrap();
        let ts = 1_798_300_500_i64; // 2026-12-26T15:55:00Z
        let hour_start = hour_start_ms(ts * 1000);
        // Window metadata
        let meta = WindowMetadata {
            slug: "btc-updown-5m-1798300500".into(),
            asset: "btc".into(),
            window_ts: ts,
            start_time: "2026-12-26T15:55:00Z".into(),
            end_time: "2026-12-26T16:00:00Z".into(),
            event_id: "1".into(),
            market_id: "2".into(),
            condition_id: "0xcond".into(),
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
        };
        collector::windows::write_window(dir.path(), &meta).unwrap();

        // Market raw lines: array book frame, price_change, last_trade_price,
        // tick_size_change, and one malformed line.
        let book_frame = format!(
            r#"[{{"event_type":"book","market":"0xcond","asset_id":"up1","timestamp":"{}","epoch":"e1","seq":41,"hash":"","tick_size":"0.01","last_trade_price":"0.720","version":"v2","bids":[{{"price":"0.0005","size":"10"}}],"asks":[{{"price":"0.9995","size":"20"}}]}}]"#,
            ts * 1000 + 1
        );
        let pc_frame = format!(
            r#"{{"event_type":"price_change","market":"0xcond","timestamp":"{}","price_changes":[{{"asset_id":"up1","price":"0.5","size":"25","side":"BUY","hash":"","best_bid":"0.5","best_ask":"0.51","epoch":"e1","seq":42}}]}}"#,
            ts * 1000 + 2
        );
        let ltp_frame = format!(
            r#"{{"event_type":"last_trade_price","market":"0xcond","asset_id":"up1","price":"0.72","size":"5","side":"SELL","fee_rate_bps":"0","transaction_hash":"","timestamp":"{}"}}"#,
            ts * 1000 + 3
        );
        let tick_frame = format!(
            r#"{{"event_type":"tick_size_change","market":"0xcond","asset_id":"down1","old_tick_size":"0.01","new_tick_size":"0.001","timestamp":"{}"}}"#,
            ts * 1000 + 4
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
                rl(ts * 1000 + 5, "market", 5, "not json at all"),
            ],
        );
        // Binance raw line
        let binance = r#"{"stream":"btcusdt@aggTrade","data":{"e":"aggTrade","E":1798302140480,"s":"BTCUSDT","a":4183339969,"p":"49411.53000000","q":"0.00021000","f":1,"l":1,"T":1798302140480,"m":false,"M":true}}"#;
        write_gz_jsonl(
            dir.path(),
            "binance",
            "2026-12-26",
            15,
            &[rl(ts * 1000 + 6, "binance", 1, binance)],
        );
        // Gap raw line
        let gap = serde_json::to_string(&GapRecord {
            gap_kind: "sequence_gap".into(),
            stream: "market".into(),
            asset: Some("up1".into()),
            slug: Some(meta.slug.clone()),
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
        let summary = export_hour(dir.path(), &mut state, hour_start, now_ms()).unwrap();
        assert_eq!(summary.parse_errors, 1);
        let names: Vec<&str> = summary.tables.iter().map(|t| t.table.as_str()).collect();
        for expected in TABLES {
            assert!(names.contains(&expected), "missing table {expected}");
        }

        // book table: schema + decimal + list + timestamp checks.
        let book_path = local_parquet_path(dir.path(), "book", &summary.hour_key);
        let (schema, batches) = read_parquet(&book_path);
        assert_eq!(
            schema.field(0).data_type(),
            &arrow::datatypes::DataType::Timestamp(
                arrow::datatypes::TimeUnit::Millisecond,
                Some("UTC".into())
            )
        );
        assert_eq!(
            schema.field(12).data_type(),
            &arrow::datatypes::DataType::Decimal128(CLOB_P, CLOB_S)
        );
        let total: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total, 1);
        let batch = &batches[0];
        let tick = batch
            .column(12)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        assert_eq!(tick.value(0), dec_to_i128("0.01", 8).unwrap());
        let seq = batch
            .column(10)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .unwrap();
        assert_eq!(seq.value(0), 41);
        let bids = batch
            .column(15)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert_eq!(bids.len(), 1);
        assert_eq!(bids.value(0).len(), 1);
        let asset_ids = batch
            .column(4)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(asset_ids.value(0), "up1");
        let slug = batch
            .column(5)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(slug.value(0), "btc-updown-5m-1798300500");
        let recv = batch
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap();
        assert_eq!(recv.value(0), ts * 1000 + 1);

        // price_change
        let pc_path = local_parquet_path(dir.path(), "price_change", &summary.hour_key);
        let (_, pc_batches) = read_parquet(&pc_path);
        assert_eq!(pc_batches[0].num_rows(), 1);
        let side = pc_batches[0]
            .column(11)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(side.value(0), "BUY");

        // resolution_prices (binance): 49336-ish decimal with 18 scale
        let rp_path = local_parquet_path(dir.path(), "resolution_prices", &summary.hour_key);
        let (rp_schema, rp_batches) = read_parquet(&rp_path);
        assert_eq!(
            rp_schema.field(6).data_type(),
            &arrow::datatypes::DataType::Decimal128(BIG_P, BIG_S)
        );
        let price = rp_batches[0]
            .column(6)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        assert_eq!(price.value(0), dec_to_i128("49411.53000000", 18).unwrap());
        let sym = rp_batches[0]
            .column(4)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(sym.value(0), "BTCUSDT");

        // window_metadata decimals
        let wm_path = local_parquet_path(dir.path(), "window_metadata", &summary.hour_key);
        let (_, wm_batches) = read_parquet(&wm_path);
        assert_eq!(wm_batches[0].num_rows(), 1);
        let fp = wm_batches[0]
            .column(16)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        assert_eq!(fp.value(0), dec_to_i128("49336.167089680384", 18).unwrap());
        let wo = wm_batches[0]
            .column(18)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(wo.value(0), "Up");

        // gaps
        let gaps_path = local_parquet_path(dir.path(), "gaps", &summary.hour_key);
        let (_, gap_batches) = read_parquet(&gaps_path);
        assert_eq!(gap_batches[0].num_rows(), 1);

        // state: objects pending, hour exported
        assert_eq!(state.objects.len(), 7);
        assert!(state.objects.values().all(|o| o.status == "pending"));
        assert!(state.exported_hours.contains_key(&summary.hour_key));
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
