//! Arrow schema and value helpers for the hourly events Parquet file.
//!
//! Columns 1-16 are the `polymarket-orderbook-collector` R2 archive format
//! (its Schema D export `polymarket_orderbook_{YYYY-MM-DDTHH}.parquet`): same
//! names, order, types and nullability as the ClickHouse `FORMAT ArrowStream`
//! output of that repo's exporter SELECT. The remaining nullable columns carry
//! the 5m recorder's extra event types (`resolution_price`, `window_metadata`,
//! `gap`).

use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use rust_decimal::Decimal;
use std::str::FromStr;
use std::sync::Arc;

/// `market` is `FixedString(66)` in the reference schema.
pub const MARKET_LEN: i32 = 66;
/// CLOB prices / tick sizes: ClickHouse `Decimal32(4)` -> Arrow decimal128(9, 4).
pub const PRICE_P: u8 = 9;
pub const PRICE_S: i8 = 4;
/// CLOB sizes: ClickHouse `Decimal64(6)` -> Arrow decimal128(18, 6).
pub const SIZE_P: u8 = 18;
pub const SIZE_S: i8 = 6;
/// Binance spot prices / quantities / Gamma prices: decimal128(38, 18).
pub const BIG_P: u8 = 38;
pub const BIG_S: i8 = 18;

fn ts_utc(name: &str, nullable: bool) -> Field {
    Field::new(
        name,
        DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
        nullable,
    )
}

fn utf8(name: &str, nullable: bool) -> Field {
    Field::new(name, DataType::Utf8, nullable)
}

fn dec(name: &str, p: u8, s: i8) -> Field {
    Field::new(name, DataType::Decimal128(p, s), true)
}

fn i64f(name: &str) -> Field {
    Field::new(name, DataType::Int64, true)
}

fn u32f(name: &str) -> Field {
    Field::new(name, DataType::UInt32, true)
}

fn boolf(name: &str) -> Field {
    Field::new(name, DataType::Boolean, true)
}

/// Schema of the single hourly events Parquet file.
pub fn events_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        // ---- Schema D: polymarket-orderbook-collector R2 archive format ----
        ts_utc("timestamp_received", false),
        ts_utc("timestamp", false),
        Field::new("market", DataType::FixedSizeBinary(MARKET_LEN), false),
        utf8("event_type", false),
        utf8("asset_id", false),
        utf8("bids", true),
        utf8("asks", true),
        dec("price", PRICE_P, PRICE_S),
        dec("size", SIZE_P, SIZE_S),
        utf8("side", true),
        dec("best_bid", PRICE_P, PRICE_S),
        dec("best_ask", PRICE_P, PRICE_S),
        Field::new("fee_rate_bps", DataType::UInt16, true),
        utf8("transaction_hash", true),
        dec("old_tick_size", PRICE_P, PRICE_S),
        dec("new_tick_size", PRICE_P, PRICE_S),
        // ---- extra nullable columns: 5m recorder event types ----
        utf8("slug", true),
        utf8("asset", true),
        i64f("window_ts"),
        utf8("start_time", true),
        utf8("end_time", true),
        utf8("version", true),
        utf8("event_id", true),
        utf8("market_id", true),
        utf8("up_asset_id", true),
        utf8("down_asset_id", true),
        utf8("up_outcome", true),
        utf8("down_outcome", true),
        dec("tick_size_initial", PRICE_P, PRICE_S),
        dec("tick_size_final", PRICE_P, PRICE_S),
        dec("price_to_beat", BIG_P, BIG_S),
        dec("final_price", BIG_P, BIG_S),
        utf8("winning_asset_id", true),
        utf8("winning_outcome", true),
        utf8("outcome_prices", true),
        utf8("closed_time", true),
        utf8("resolution_status", true),
        utf8("resolved_via", true),
        i64f("subscribed_at_ms"),
        i64f("unsubscribed_at_ms"),
        utf8("symbol", true),
        utf8("stream", true),
        i64f("agg_trade_id"),
        dec("resolution_price", BIG_P, BIG_S),
        dec("resolution_quantity", BIG_P, BIG_S),
        ts_utc("event_ts", true),
        boolf("is_buyer_maker"),
        utf8("gap_kind", true),
        ts_utc("gap_end_ts", true),
        i64f("duration_ms"),
        u32f("conn_id"),
        utf8("detail", true),
    ]))
}

/// Parse a decimal string and return its mantissa at `scale` (for
/// `Decimal128(p, scale)`). Rounds like ClickHouse's `toDecimal*(str, s)`.
pub fn dec_to_i128(value: &str, scale: u32) -> Option<i128> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return None;
    }
    let d = Decimal::from_str(trimmed)
        .or_else(|_| Decimal::from_scientific(trimmed))
        .ok()?;
    decimal_to_i128(d, scale)
}

/// Rescale a decimal to `scale` and return its mantissa.
pub fn decimal_to_i128(mut d: Decimal, scale: u32) -> Option<i128> {
    d.rescale(scale);
    Some(d.mantissa())
}

/// Pad or truncate a condition id to the 66-byte `FixedString(66)` layout
/// (zero bytes, like ClickHouse `toFixedString`).
pub fn market_bytes(condition_id: &str) -> [u8; MARKET_LEN as usize] {
    let mut out = [0u8; MARKET_LEN as usize];
    let src = condition_id.as_bytes();
    let n = src.len().min(out.len());
    out[..n].copy_from_slice(&src[..n]);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal_scaling() {
        assert_eq!(dec_to_i128("0.0005", 4), Some(5));
        assert_eq!(dec_to_i128("0.41", 4), Some(4100));
        assert_eq!(dec_to_i128("100", 6), Some(100_000_000));
        assert_eq!(
            dec_to_i128("49336.167089680384", 18),
            Some(49_336_167_089_680_384_000_000)
        );
        assert_eq!(dec_to_i128("1", 4), Some(10_000));
        assert_eq!(dec_to_i128("", 4), None);
        assert_eq!(dec_to_i128("abc", 4), None);
    }

    #[test]
    fn schema_matches_reference_prefix_and_types() {
        let schema = events_schema();
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(
            &names[..16],
            &[
                "timestamp_received",
                "timestamp",
                "market",
                "event_type",
                "asset_id",
                "bids",
                "asks",
                "price",
                "size",
                "side",
                "best_bid",
                "best_ask",
                "fee_rate_bps",
                "transaction_hash",
                "old_tick_size",
                "new_tick_size",
            ]
        );
        let utc = DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()));
        assert_eq!(schema.field(0).data_type(), &utc);
        assert_eq!(schema.field(1).data_type(), &utc);
        assert_eq!(schema.field(2).data_type(), &DataType::FixedSizeBinary(66));
        assert_eq!(schema.field(7).data_type(), &DataType::Decimal128(9, 4));
        assert_eq!(schema.field(8).data_type(), &DataType::Decimal128(18, 6));
        assert_eq!(schema.field(10).data_type(), &DataType::Decimal128(9, 4));
        assert_eq!(schema.field(12).data_type(), &DataType::UInt16);
        assert_eq!(schema.field(14).data_type(), &DataType::Decimal128(9, 4));
        // Base columns keep the reference nullability.
        for i in [0, 1, 2, 3, 4] {
            assert!(!schema.field(i).is_nullable(), "field {i} must be non-null");
        }
        for i in 5..16 {
            assert!(schema.field(i).is_nullable(), "field {i} must be nullable");
        }
        // Extra columns are all nullable.
        for i in 16..schema.fields().len() {
            assert!(
                schema.field(i).is_nullable(),
                "extra field {i} must be nullable"
            );
        }
        assert_eq!(names.len(), 52);
    }

    #[test]
    fn market_bytes_pads_with_zero() {
        let b = market_bytes("0xabc");
        assert_eq!(&b[..5], b"0xabc");
        assert!(b[5..].iter().all(|&x| x == 0));
        let full = "0x0168b2f11b36e5a8f469a17702735e6bea000000000000000000000000000000";
        assert_eq!(full.len(), 66);
        assert_eq!(&market_bytes(full)[..], full.as_bytes());
    }
}
