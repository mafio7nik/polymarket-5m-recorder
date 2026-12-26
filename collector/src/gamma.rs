//! Gamma API client: window lookup by slug and resolution refresh.

use crate::model::{ms_to_iso, slug_for, WindowMetadata};
use anyhow::{Context, Result};
use serde_json::Value;
use tracing::warn;

#[derive(Clone)]
pub struct GammaClient {
    client: reqwest::Client,
    base_url: String,
    window_seconds: i64,
}

impl GammaClient {
    pub fn new(base_url: String, timeout_seconds: u64, window_seconds: i64) -> Result<Self> {
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(timeout_seconds.max(1)))
            .user_agent("polymarket-5m-recorder/0.1")
            .build()
            .context("build HTTP client")?;
        Ok(Self {
            client,
            base_url: base_url.trim_end_matches('/').to_string(),
            window_seconds,
        })
    }

    /// Fetch the event for `{asset}-updown-5m-{window_ts}` via the Gamma
    /// events endpoint by slug. Returns None when no event exists yet.
    pub async fn fetch_window(
        &self,
        asset: &str,
        window_ts: i64,
    ) -> Result<Option<WindowMetadata>> {
        let slug = slug_for(asset, window_ts);
        let url = events_url(&self.base_url, &slug, crate::model::now_ms());
        let resp = self
            .client
            .get(&url)
            .send()
            .await
            .with_context(|| format!("GET {url}"))?;
        if !resp.status().is_success() {
            anyhow::bail!("gamma {} for slug {slug}", resp.status());
        }
        let body: Value = resp.json().await.context("parse gamma events JSON")?;
        let events = match body.as_array() {
            Some(a) => a,
            None => return Ok(None),
        };
        let Some(event) = events.first() else {
            return Ok(None);
        };
        match parse_event(event, asset, window_ts, self.window_seconds) {
            Some(meta) => Ok(Some(meta)),
            None => {
                warn!(slug = %slug, "gamma event could not be parsed into a binary Up/Down window");
                Ok(None)
            }
        }
    }

    /// Re-fetch a tracked window and merge resolution-related fields.
    /// Returns true when the market is resolved.
    pub async fn refresh_resolution(&self, meta: &mut WindowMetadata) -> Result<bool> {
        let Some(fresh) = self.fetch_window(&meta.asset, meta.window_ts).await? else {
            return Ok(false);
        };
        merge_resolution(meta, &fresh);
        Ok(meta.is_resolved())
    }
}

/// Abstraction over the Gamma window lookup so the scheduler can be tested
/// with a fake source.
pub trait WindowSource: Send + Sync {
    fn fetch(
        &self,
        asset: &str,
        window_ts: i64,
    ) -> impl std::future::Future<Output = Result<Option<WindowMetadata>>> + Send;
}

impl WindowSource for GammaClient {
    async fn fetch(&self, asset: &str, window_ts: i64) -> Result<Option<WindowMetadata>> {
        self.fetch_window(asset, window_ts).await
    }
}

/// Gamma events URL with a unique cache-busting parameter. The `/events`
/// endpoint is CDN-cached for ~2-3 minutes; without a fresh nonce per request
/// resolution polling keeps seeing stale `active` responses past the
/// resolution timeout.
pub fn events_url(base_url: &str, slug: &str, nonce_ms: i64) -> String {
    format!(
        "{}/events?slug={}&_={}",
        base_url.trim_end_matches('/'),
        slug,
        nonce_ms
    )
}

/// Merge resolution-related fields from a freshly fetched window.
pub fn merge_resolution(meta: &mut WindowMetadata, fresh: &WindowMetadata) {
    if fresh.tick_size_initial.is_some() {
        meta.tick_size_initial = fresh.tick_size_initial.clone();
    }
    if fresh.tick_size_final.is_some() {
        meta.tick_size_final = fresh.tick_size_final.clone();
    }
    if fresh.price_to_beat.is_some() {
        meta.price_to_beat = fresh.price_to_beat.clone();
    }
    if fresh.final_price.is_some() {
        meta.final_price = fresh.final_price.clone();
    }
    if fresh.winning_asset_id.is_some() {
        meta.winning_asset_id = fresh.winning_asset_id.clone();
    }
    if fresh.winning_outcome.is_some() {
        meta.winning_outcome = fresh.winning_outcome.clone();
    }
    if fresh.outcome_prices.is_some() {
        meta.outcome_prices = fresh.outcome_prices.clone();
    }
    if fresh.closed_time.is_some() {
        meta.closed_time = fresh.closed_time.clone();
    }
    if fresh.resolution_status.is_some() {
        meta.resolution_status = fresh.resolution_status.clone();
    }
}

fn value_to_string(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

fn parse_string_array(v: Option<&Value>) -> Vec<String> {
    match v {
        Some(Value::Array(arr)) => arr
            .iter()
            .filter_map(|x| match x {
                Value::String(s) => Some(s.clone()),
                Value::Number(n) => Some(n.to_string()),
                _ => None,
            })
            .collect(),
        Some(Value::String(s)) => serde_json::from_str::<Vec<Value>>(s)
            .map(|arr| {
                arr.iter()
                    .filter_map(|x| match x {
                        Value::String(s) => Some(s.clone()),
                        Value::Number(n) => Some(n.to_string()),
                        _ => None,
                    })
                    .collect()
            })
            .unwrap_or_default(),
        _ => Vec::new(),
    }
}

/// Parse a Gamma event JSON object into WindowMetadata.
pub fn parse_event(
    event: &Value,
    asset: &str,
    window_ts: i64,
    window_seconds: i64,
) -> Option<WindowMetadata> {
    let slug = slug_for(asset, window_ts);
    let markets = event.get("markets").and_then(|m| m.as_array())?;
    let market = markets.first()?;

    let version = market
        .get("version")
        .and_then(value_to_string)
        .unwrap_or_else(|| "v1".to_string());

    // Protocol V2 markets use positionIds; V1 markets use clobTokenIds.
    let mut token_ids = Vec::new();
    if version.eq_ignore_ascii_case("v2") {
        token_ids = parse_string_array(market.get("positionIds"));
    }
    if token_ids.is_empty() {
        token_ids = parse_string_array(market.get("clobTokenIds"));
    }
    if token_ids.len() < 2 {
        return None;
    }
    let outcomes = parse_string_array(market.get("outcomes"));
    if outcomes.len() < 2 {
        return None;
    }
    let up_idx = outcomes
        .iter()
        .position(|o| o.eq_ignore_ascii_case("up"))
        .unwrap_or(0);
    let down_idx = outcomes
        .iter()
        .position(|o| o.eq_ignore_ascii_case("down"))
        .unwrap_or(if up_idx == 0 { 1 } else { 0 });
    let (up_asset_id, down_asset_id) = (token_ids[up_idx].clone(), token_ids[down_idx].clone());
    let up_outcome = outcomes[up_idx].clone();
    let down_outcome = outcomes[down_idx].clone();

    let tick_size_initial = market
        .get("orderPriceMinTickSize")
        .and_then(value_to_string);
    let outcome_prices_vec = parse_string_array(market.get("outcomePrices"));
    let outcome_prices = if outcome_prices_vec.is_empty() {
        None
    } else {
        Some(serde_json::to_string(&outcome_prices_vec).unwrap_or_default())
    };
    let closed_time = market.get("closedTime").and_then(value_to_string);
    let resolution_status = market.get("resolutionStatus").and_then(value_to_string);

    let event_meta = event.get("eventMetadata");
    let price_to_beat = event_meta
        .and_then(|m| m.get("priceToBeat"))
        .and_then(value_to_string);
    let final_price = event_meta
        .and_then(|m| m.get("finalPrice"))
        .and_then(value_to_string);

    // The market is resolved only once Gamma says so. `outcomePrices` alone
    // is NOT a resolution signal: while a 5m window is still trading the
    // leading side routinely quotes at 0.995-0.9995, which would otherwise
    // finalize the window before it has even ended.
    let closed = market
        .get("closed")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let resolved = closed
        || closed_time.is_some()
        || resolution_status
            .as_deref()
            .map(|s| s.eq_ignore_ascii_case("resolved"))
            .unwrap_or(false);

    // Derive the winning outcome from settled outcomePrices when resolved.
    let mut winning_outcome = None;
    let mut winning_asset_id = None;
    if resolved && !outcome_prices_vec.is_empty() {
        let p_up = outcome_prices_vec
            .get(up_idx)
            .and_then(|s| s.parse::<f64>().ok())
            .unwrap_or(-1.0);
        let p_down = outcome_prices_vec
            .get(down_idx)
            .and_then(|s| s.parse::<f64>().ok())
            .unwrap_or(-1.0);
        if p_up >= 0.99 {
            winning_outcome = Some(up_outcome.clone());
            winning_asset_id = Some(up_asset_id.clone());
        } else if p_down >= 0.99 {
            winning_outcome = Some(down_outcome.clone());
            winning_asset_id = Some(down_asset_id.clone());
        }
    }

    let start_time = ms_to_iso(window_ts * 1000);
    let end_time = ms_to_iso((window_ts + window_seconds) * 1000);

    Some(WindowMetadata {
        slug,
        asset: asset.to_string(),
        window_ts,
        start_time,
        end_time,
        event_id: event
            .get("id")
            .and_then(value_to_string)
            .unwrap_or_default(),
        market_id: market
            .get("id")
            .and_then(value_to_string)
            .unwrap_or_default(),
        condition_id: market
            .get("conditionId")
            .and_then(value_to_string)
            .unwrap_or_default(),
        version,
        up_asset_id,
        down_asset_id,
        up_outcome,
        down_outcome,
        tick_size_initial,
        tick_size_final: None,
        price_to_beat,
        final_price,
        winning_asset_id,
        winning_outcome,
        outcome_prices,
        closed_time,
        resolution_status,
        resolved_via: None,
        subscribed_at_ms: None,
        unsubscribed_at_ms: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const EVENT_JSON: &str = include_str!("../tests/fixtures/gamma_event_btc.json");

    #[test]
    fn parses_v2_event() {
        let events: Vec<Value> = serde_json::from_str(EVENT_JSON).unwrap();
        let meta = parse_event(&events[0], "btc", 1_798_300_500, 300).unwrap();
        assert_eq!(meta.slug, "btc-updown-5m-1798300500");
        assert_eq!(meta.version, "v2");
        assert_eq!(
            meta.condition_id,
            "0x01c740ea1919fbae642833bc6566fec47f000000000000000000000000000000"
        );
        assert_eq!(meta.up_outcome, "Up");
        assert_eq!(meta.down_outcome, "Down");
        assert_eq!(
            meta.up_asset_id,
            "804363437511375710610349769291953849565061448909679897387474405651048824832"
        );
        assert_eq!(
            meta.down_asset_id,
            "804363437511375710610349769291953849565061448909679897387474405651048824833"
        );
        assert_eq!(meta.tick_size_initial.as_deref(), Some("0.001"));
        assert_eq!(meta.price_to_beat.as_deref(), Some("49330.9545437627"));
        assert_eq!(meta.final_price.as_deref(), Some("49336.167089680384"));
        assert_eq!(meta.winning_outcome.as_deref(), Some("Up"));
        assert_eq!(meta.resolution_status.as_deref(), Some("resolved"));
        assert_eq!(meta.start_time, "2026-12-26T15:55:00Z");
        assert_eq!(meta.end_time, "2026-12-26T16:00:00Z");
        assert!(meta.is_resolved());
    }

    #[test]
    fn active_market_with_leading_price_is_not_resolved() {
        // Live shape of a 5m window that is still trading at 0.9995.
        let event = serde_json::json!({
            "id": 1616939,
            "markets": [{
                "id": 8039466,
                "conditionId": "0x01c79786260988d0e9d8bb320be54c53d4000000000000000000000000000000",
                "version": "v2",
                "positionIds": ["up1", "down1"],
                "outcomes": "[\"Up\", \"Down\"]",
                "outcomePrices": "[\"0.0005\", \"0.9995\"]",
                "orderPriceMinTickSize": 0.001,
                "closed": false,
                "closedTime": null,
                "resolutionStatus": "active"
            }]
        });
        let meta = parse_event(&event, "btc", 1_798_305_300, 300).unwrap();
        assert_eq!(meta.winning_outcome, None);
        assert_eq!(meta.winning_asset_id, None);
        assert!(!meta.is_resolved());
        assert_eq!(meta.resolution_status.as_deref(), Some("active"));
    }

    #[test]
    fn closed_market_with_settled_prices_is_resolved() {
        let event = serde_json::json!({
            "id": 1,
            "markets": [{
                "id": 2,
                "conditionId": "0xabc",
                "version": "v2",
                "positionIds": ["up1", "down1"],
                "outcomes": "[\"Up\", \"Down\"]",
                "outcomePrices": "[\"0\", \"1\"]",
                "closed": true,
                "closedTime": "2026-12-26 17:05:27.066308+00",
                "resolutionStatus": "resolved"
            }]
        });
        let meta = parse_event(&event, "btc", 1_798_304_400, 300).unwrap();
        assert_eq!(meta.winning_outcome.as_deref(), Some("Down"));
        assert_eq!(meta.winning_asset_id.as_deref(), Some("down1"));
        assert!(meta.is_resolved());
    }

    #[test]
    fn events_url_has_unique_cache_buster() {
        let a = events_url(
            "https://gamma-api.polymarket.com/",
            "btc-updown-5m-1798300500",
            1000,
        );
        let b = events_url(
            "https://gamma-api.polymarket.com",
            "btc-updown-5m-1798300500",
            2000,
        );
        assert_eq!(
            a,
            "https://gamma-api.polymarket.com/events?slug=btc-updown-5m-1798300500&_=1000"
        );
        assert_ne!(a, b);
    }

    #[test]
    fn parses_v1_encoded_token_ids() {
        let event = serde_json::json!({
            "id": 7,
            "markets": [{
                "id": 8,
                "conditionId": "0xabc",
                "version": "v1",
                "clobTokenIds": "[\"tokA\", \"tokB\"]",
                "outcomes": "[\"Down\", \"Up\"]",
                "outcomePrices": "[\"0\", \"1\"]",
                "orderPriceMinTickSize": 0.01,
                "closed": true,
                "resolutionStatus": "resolved"
            }]
        });
        let meta = parse_event(&event, "eth", 1_798_300_500, 300).unwrap();
        // outcomes[1] is Up -> tokB is the up asset.
        assert_eq!(meta.up_asset_id, "tokB");
        assert_eq!(meta.down_asset_id, "tokA");
        assert_eq!(meta.winning_outcome.as_deref(), Some("Up"));
        assert_eq!(meta.winning_asset_id.as_deref(), Some("tokB"));
    }
}
