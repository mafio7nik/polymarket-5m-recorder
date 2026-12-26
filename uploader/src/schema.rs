//! Arrow schemas and array-building helpers for the Parquet tables.

use arrow::array::{
    ArrayRef, BooleanBuilder, Decimal128Builder, Int64Builder, ListBuilder, StringBuilder,
    StructBuilder, TimestampMillisecondBuilder, UInt32Builder, UInt64Builder,
};
use arrow::datatypes::{DataType, Field, Fields, Schema, TimeUnit};
use std::str::FromStr;
use std::sync::Arc;

pub const CLOB_P: u8 = 18;
pub const CLOB_S: i8 = 8;
pub const BIG_P: u8 = 38;
pub const BIG_S: i8 = 18;

fn ts(name: &str) -> Field {
    Field::new(
        name,
        DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
        true,
    )
}

fn dec(name: &str, p: u8, s: i8) -> Field {
    Field::new(name, DataType::Decimal128(p, s), true)
}

fn s(name: &str) -> Field {
    Field::new(name, DataType::Utf8, true)
}

fn i64f(name: &str) -> Field {
    Field::new(name, DataType::Int64, true)
}

fn u64f(name: &str) -> Field {
    Field::new(name, DataType::UInt64, true)
}

fn u32f(name: &str) -> Field {
    Field::new(name, DataType::UInt32, true)
}

fn boolf(name: &str) -> Field {
    Field::new(name, DataType::Boolean, true)
}

fn levels_type() -> DataType {
    let fields = Fields::from(vec![
        dec("price", CLOB_P, CLOB_S),
        dec("size", CLOB_P, CLOB_S),
    ]);
    DataType::List(Arc::new(Field::new("item", DataType::Struct(fields), true)))
}

fn levels_field(name: &str) -> Field {
    Field::new(name, levels_type(), true)
}

pub fn book_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        ts("recv_ts"),
        ts("exchange_ts"),
        u64f("frame_id"),
        s("market"),
        s("asset_id"),
        s("slug"),
        s("asset"),
        s("outcome"),
        i64f("window_ts"),
        s("epoch"),
        i64f("seq"),
        s("hash"),
        dec("tick_size", CLOB_P, CLOB_S),
        dec("last_trade_price", CLOB_P, CLOB_S),
        s("version"),
        levels_field("bids"),
        levels_field("asks"),
    ]))
}

pub fn price_change_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        ts("recv_ts"),
        ts("exchange_ts"),
        u64f("frame_id"),
        s("market"),
        s("asset_id"),
        s("slug"),
        s("asset"),
        s("outcome"),
        i64f("window_ts"),
        dec("price", CLOB_P, CLOB_S),
        dec("size", CLOB_P, CLOB_S),
        s("side"),
        dec("best_bid", CLOB_P, CLOB_S),
        dec("best_ask", CLOB_P, CLOB_S),
        s("epoch"),
        i64f("seq"),
        s("hash"),
    ]))
}

pub fn last_trade_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        ts("recv_ts"),
        ts("exchange_ts"),
        u64f("frame_id"),
        s("market"),
        s("asset_id"),
        s("slug"),
        s("asset"),
        s("outcome"),
        i64f("window_ts"),
        dec("price", CLOB_P, CLOB_S),
        dec("size", CLOB_P, CLOB_S),
        s("side"),
        s("fee_rate_bps"),
        s("transaction_hash"),
    ]))
}

pub fn tick_size_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        ts("recv_ts"),
        ts("exchange_ts"),
        s("market"),
        s("asset_id"),
        s("slug"),
        s("asset"),
        s("outcome"),
        i64f("window_ts"),
        dec("old_tick_size", CLOB_P, CLOB_S),
        dec("new_tick_size", CLOB_P, CLOB_S),
    ]))
}

pub fn resolution_prices_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        ts("recv_ts"),
        u32f("conn_id"),
        u64f("frame_id"),
        s("stream_name"),
        s("symbol"),
        i64f("agg_trade_id"),
        dec("price", BIG_P, BIG_S),
        dec("quantity", BIG_P, BIG_S),
        ts("trade_ts"),
        ts("event_ts"),
        boolf("is_buyer_maker"),
    ]))
}

pub fn window_metadata_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        s("slug"),
        s("asset"),
        i64f("window_ts"),
        s("start_time"),
        s("end_time"),
        s("event_id"),
        s("market_id"),
        s("condition_id"),
        s("version"),
        s("up_asset_id"),
        s("down_asset_id"),
        s("up_outcome"),
        s("down_outcome"),
        dec("tick_size_initial", CLOB_P, CLOB_S),
        dec("tick_size_final", CLOB_P, CLOB_S),
        dec("price_to_beat", BIG_P, BIG_S),
        dec("final_price", BIG_P, BIG_S),
        s("winning_asset_id"),
        s("winning_outcome"),
        s("outcome_prices"),
        s("closed_time"),
        s("resolution_status"),
        s("resolved_via"),
        i64f("subscribed_at_ms"),
        i64f("unsubscribed_at_ms"),
    ]))
}

pub fn gaps_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        ts("observed_ts"),
        s("stream"),
        s("gap_kind"),
        s("asset"),
        s("slug"),
        ts("start_ts"),
        ts("end_ts"),
        i64f("duration_ms"),
        u32f("conn_id"),
        s("detail"),
    ]))
}

/// Convert a decimal string to a scaled i128 mantissa for Decimal128(p, s).
pub fn dec_to_i128(value: &str, scale: u32) -> Option<i128> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return None;
    }
    let mut d = rust_decimal::Decimal::from_str(trimmed)
        .or_else(|_| rust_decimal::Decimal::from_scientific(trimmed))
        .ok()?;
    d.rescale(scale);
    Some(d.mantissa())
}

pub fn str_col(values: Vec<Option<String>>) -> ArrayRef {
    let mut b = StringBuilder::new();
    for v in &values {
        match v {
            Some(s) => b.append_value(s),
            None => b.append_null(),
        }
    }
    Arc::new(b.finish())
}

pub fn ts_col(values: Vec<Option<i64>>) -> ArrayRef {
    let mut b = TimestampMillisecondBuilder::new().with_data_type(DataType::Timestamp(
        TimeUnit::Millisecond,
        Some("UTC".into()),
    ));
    for v in &values {
        match v {
            Some(ms) => b.append_value(*ms),
            None => b.append_null(),
        }
    }
    Arc::new(b.finish())
}

pub fn i64_col(values: Vec<Option<i64>>) -> ArrayRef {
    let mut b = Int64Builder::new();
    for v in &values {
        match v {
            Some(x) => b.append_value(*x),
            None => b.append_null(),
        }
    }
    Arc::new(b.finish())
}

pub fn u64_col(values: Vec<Option<u64>>) -> ArrayRef {
    let mut b = UInt64Builder::new();
    for v in &values {
        match v {
            Some(x) => b.append_value(*x),
            None => b.append_null(),
        }
    }
    Arc::new(b.finish())
}

pub fn u32_col(values: Vec<Option<u32>>) -> ArrayRef {
    let mut b = UInt32Builder::new();
    for v in &values {
        match v {
            Some(x) => b.append_value(*x),
            None => b.append_null(),
        }
    }
    Arc::new(b.finish())
}

pub fn bool_col(values: Vec<Option<bool>>) -> ArrayRef {
    let mut b = BooleanBuilder::new();
    for v in &values {
        match v {
            Some(x) => b.append_value(*x),
            None => b.append_null(),
        }
    }
    Arc::new(b.finish())
}

pub fn dec_col(values: Vec<Option<i128>>, p: u8, s: i8) -> ArrayRef {
    let mut b = Decimal128Builder::new().with_data_type(DataType::Decimal128(p, s));
    for v in &values {
        match v {
            Some(x) => b.append_value(*x),
            None => b.append_null(),
        }
    }
    Arc::new(b.finish())
}

pub fn levels_col(rows: &[Vec<(i128, i128)>]) -> ArrayRef {
    let fields = Fields::from(vec![
        dec("price", CLOB_P, CLOB_S),
        dec("size", CLOB_P, CLOB_S),
    ]);
    let price_builder =
        Decimal128Builder::new().with_data_type(DataType::Decimal128(CLOB_P, CLOB_S));
    let size_builder =
        Decimal128Builder::new().with_data_type(DataType::Decimal128(CLOB_P, CLOB_S));
    let struct_builder = StructBuilder::new(
        fields,
        vec![Box::new(price_builder), Box::new(size_builder)],
    );
    let mut list_builder = ListBuilder::new(struct_builder);
    for levels in rows {
        for (price, size) in levels {
            let sb = list_builder.values();
            sb.field_builder::<Decimal128Builder>(0)
                .expect("price field")
                .append_value(*price);
            sb.field_builder::<Decimal128Builder>(1)
                .expect("size field")
                .append_value(*size);
            sb.append(true);
        }
        list_builder.append(true);
    }
    Arc::new(list_builder.finish())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal_scaling() {
        assert_eq!(dec_to_i128("0.0005", 8), Some(50_000));
        assert_eq!(
            dec_to_i128("49336.167089680384", 18),
            Some(49_336_167_089_680_384_000_000)
        );
        assert_eq!(dec_to_i128("1", 8), Some(100_000_000));
        assert_eq!(dec_to_i128("", 8), None);
        assert_eq!(dec_to_i128("abc", 8), None);
    }
}
