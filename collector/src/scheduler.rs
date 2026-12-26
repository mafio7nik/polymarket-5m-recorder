//! Window scheduler / coordinator.
//!
//! Plans the 5-minute Up/Down windows for each asset: fetches Gamma metadata
//! at T-120s, dynamically subscribes at T-90s, keeps the window until it
//! resolves (WS `market_resolved`, Gamma fallback, or timeout), updates
//! `windows/<slug>.json`, and tracks epoch/seq gaps.

use crate::config::CollectorConfig;
use crate::gamma::{merge_resolution, WindowSource};
use crate::gaps::emit_gap;
use crate::model::{ms_to_iso, now_ms, slug_for, GapRecord, WindowMetadata};
use crate::rawlog::RawWriter;
use crate::windows::write_window;
use crate::ws_market::{MarketEvent, SeqEntry, WsCommand, MARKET_CONN_ID};
use anyhow::Result;
use std::collections::{HashMap, HashSet};
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tracing::{debug, info, warn};

struct TrackedWindow {
    meta: WindowMetadata,
    subscribed: bool,
    resolved: bool,
    last_poll_ms: i64,
}

pub struct Coordinator<G: WindowSource> {
    cfg: CollectorConfig,
    gamma: G,
    writer: RawWriter,
    ws_cmd_tx: mpsc::Sender<WsCommand>,
    windows: HashMap<String, TrackedWindow>,
    failed_slugs: HashSet<String>,
    fetch_retry: HashMap<String, (i64, u32)>,
    seq_state: HashMap<String, Option<(String, i64)>>,
    duration_deadline_ms: Option<i64>,
    stopping: bool,
    stop_deadline_ms: Option<i64>,
    finished: bool,
    parse_errors: u64,
}

impl<G: WindowSource> Coordinator<G> {
    pub fn new(
        cfg: CollectorConfig,
        gamma: G,
        writer: RawWriter,
        ws_cmd_tx: mpsc::Sender<WsCommand>,
    ) -> Self {
        let duration_deadline_ms = cfg
            .duration_seconds
            .map(|s| now_ms().saturating_add((s as i64) * 1000));
        Self {
            cfg,
            gamma,
            writer,
            ws_cmd_tx,
            windows: HashMap::new(),
            failed_slugs: HashSet::new(),
            fetch_retry: HashMap::new(),
            seq_state: HashMap::new(),
            duration_deadline_ms,
            stopping: false,
            stop_deadline_ms: None,
            finished: false,
            parse_errors: 0,
        }
    }

    pub async fn run(
        &mut self,
        mut events_rx: mpsc::Receiver<MarketEvent>,
        mut shutdown_rx: watch::Receiver<bool>,
    ) -> Result<()> {
        let mut ticker = tokio::time::interval(Duration::from_millis(500));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            if *shutdown_rx.borrow() {
                break;
            }
            let mut periodic = false;
            tokio::select! {
                _ = ticker.tick() => { periodic = true; }
                maybe = events_rx.recv() => {
                    if let Some(ev) = maybe { self.handle_event(ev).await; }
                }
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() { break; }
                }
            }
            if *shutdown_rx.borrow() {
                break;
            }
            if periodic {
                self.periodic(now_ms()).await;
            }
            if self.finished {
                break;
            }
        }
        self.shutdown_cleanup().await;
        Ok(())
    }

    async fn periodic(&mut self, now: i64) {
        if let Some(deadline) = self.duration_deadline_ms {
            if !self.stopping && now >= deadline {
                info!("run duration reached; stopping new windows");
                self.stopping = true;
                self.stop_deadline_ms =
                    Some(now.saturating_add((self.cfg.shutdown_grace_seconds as i64) * 1000));
            }
        }
        if self.stopping {
            let unresolved = self.windows.values().filter(|w| !w.resolved).count();
            if unresolved == 0 || self.stop_deadline_ms.map(|d| now >= d).unwrap_or(true) {
                self.finished = true;
                return;
            }
        }
        if !self.stopping {
            self.schedule_windows(now).await;
        }
        self.advance_windows(now).await;
    }

    async fn schedule_windows(&mut self, now: i64) {
        let w = self.cfg.window_seconds;
        let base = (now.div_euclid(1000) / w) * w;
        for asset in self.cfg.assets.clone() {
            for k in -1..=3_i64 {
                let ts = base + k * w;
                let slug = slug_for(&asset, ts);
                if self.windows.contains_key(&slug) || self.failed_slugs.contains(&slug) {
                    continue;
                }
                let fetch_start_ms = (ts - self.cfg.fetch_lead_seconds) * 1000;
                let late_ms = (ts + w + self.cfg.resolution_timeout_seconds) * 1000;
                if now < fetch_start_ms || now > late_ms {
                    continue;
                }
                if let Some((next_ms, _)) = self.fetch_retry.get(&slug) {
                    if now < *next_ms {
                        continue;
                    }
                }
                match self.gamma.fetch(&asset, ts).await {
                    Ok(Some(fetched)) => {
                        self.fetch_retry.remove(&slug);
                        // A window record may already exist on disk (written by
                        // this process, or by a previous one before a restart).
                        // Never clobber it with a bare Gamma snapshot: keep the
                        // existing record and only fill in fresh resolution data
                        // while it is still unresolved.
                        let meta = match crate::windows::read_window(&self.cfg.data_dir, &slug) {
                            Some(mut existing) => {
                                if !existing.is_resolved() {
                                    merge_resolution(&mut existing, &fetched);
                                }
                                existing
                            }
                            None => fetched,
                        };
                        let resolved = meta.is_resolved();
                        info!(slug = %slug, resolved, "window metadata fetched");
                        let _ = write_window(&self.cfg.data_dir, &meta);
                        self.windows.insert(
                            slug.clone(),
                            TrackedWindow {
                                meta,
                                subscribed: false,
                                resolved,
                                last_poll_ms: 0,
                            },
                        );
                    }
                    Ok(None) => {
                        if now >= (ts - 60) * 1000 {
                            warn!(slug = %slug, "gamma event missing by T-60s; recording missing_window gap");
                            self.failed_slugs.insert(slug.clone());
                            self.fetch_retry.remove(&slug);
                            emit_gap(
                                &self.writer,
                                MARKET_CONN_ID,
                                GapRecord {
                                    gap_kind: "missing_window".into(),
                                    stream: "market".into(),
                                    asset: Some(asset.clone()),
                                    slug: Some(slug.clone()),
                                    start_ts_ms: ts * 1000,
                                    end_ts_ms: (ts + w) * 1000,
                                    duration_ms: w * 1000,
                                    conn_id: MARKET_CONN_ID,
                                    detail: "gamma event not found by T-60s".into(),
                                },
                            )
                            .await;
                        } else {
                            self.schedule_fetch_retry(&slug, now);
                        }
                    }
                    Err(e) => {
                        warn!(slug = %slug, error = %e, "gamma fetch failed");
                        self.schedule_fetch_retry(&slug, now);
                    }
                }
            }
        }
    }

    fn schedule_fetch_retry(&mut self, slug: &str, now: i64) {
        let entry = self.fetch_retry.entry(slug.to_string()).or_insert((0, 0));
        entry.1 = entry.1.saturating_add(1);
        let delay_ms = 2000_i64.saturating_mul(1_i64 << entry.1.min(3)).min(10_000);
        entry.0 = now.saturating_add(delay_ms);
    }

    async fn advance_windows(&mut self, now: i64) {
        let w = self.cfg.window_seconds;
        let slugs: Vec<String> = self.windows.keys().cloned().collect();
        for slug in slugs {
            let (need_subscribe, need_timeout, need_poll) = match self.windows.get(&slug) {
                Some(tw) => {
                    let ts = tw.meta.window_ts;
                    (
                        !tw.resolved
                            && !tw.subscribed
                            && now >= (ts - self.cfg.subscribe_lead_seconds) * 1000
                            && now < (ts + w) * 1000,
                        !tw.resolved
                            && now >= (ts + w + self.cfg.resolution_timeout_seconds) * 1000,
                        !tw.resolved
                            && now - tw.last_poll_ms >= self.cfg.gamma_poll_interval_seconds * 1000,
                    )
                }
                None => continue,
            };
            if need_subscribe {
                let assets = match self.windows.get_mut(&slug) {
                    Some(tw) => {
                        tw.subscribed = true;
                        tw.meta.subscribed_at_ms = Some(now);
                        let _ = write_window(&self.cfg.data_dir, &tw.meta);
                        vec![tw.meta.up_asset_id.clone(), tw.meta.down_asset_id.clone()]
                    }
                    None => continue,
                };
                info!(slug = %slug, "subscribing window assets");
                let _ = self.ws_cmd_tx.send(WsCommand::Subscribe(assets)).await;
            }
            if need_timeout {
                self.finalize_window(&slug, None, "timeout", None).await;
            } else if need_poll {
                self.poll_resolution(&slug, now).await;
            }
        }
    }

    async fn poll_resolution(&mut self, slug: &str, now: i64) {
        let Some(tw) = self.windows.get(slug) else {
            return;
        };
        let asset = tw.meta.asset.clone();
        let ts = tw.meta.window_ts;
        let mut meta = tw.meta.clone();
        match self.gamma.fetch(&asset, ts).await {
            Ok(Some(fresh)) => {
                merge_resolution(&mut meta, &fresh);
                let resolved = meta.is_resolved();
                if let Some(tw) = self.windows.get_mut(slug) {
                    tw.meta = meta;
                    tw.last_poll_ms = now;
                    let _ = write_window(&self.cfg.data_dir, &tw.meta);
                }
                if resolved {
                    self.finalize_window(slug, None, "gamma", None).await;
                }
            }
            Ok(None) => {
                if let Some(tw) = self.windows.get_mut(slug) {
                    tw.last_poll_ms = now;
                }
            }
            Err(e) => {
                warn!(slug = %slug, error = %e, "gamma resolution poll failed");
                if let Some(tw) = self.windows.get_mut(slug) {
                    tw.last_poll_ms = now;
                }
            }
        }
    }

    async fn finalize_window(
        &mut self,
        slug: &str,
        ws_fields: Option<(Option<String>, Option<String>)>,
        via: &str,
        ws_ts_ms: Option<i64>,
    ) {
        let Some(tw) = self.windows.get(slug) else {
            return;
        };
        if tw.resolved {
            return;
        }
        let asset = tw.meta.asset.clone();
        let ts = tw.meta.window_ts;
        let mut meta = tw.meta.clone();
        if let Some((wa, wo)) = ws_fields {
            if wa.is_some() {
                meta.winning_asset_id = wa;
            }
            if wo.is_some() {
                meta.winning_outcome = wo;
            }
            if meta.closed_time.is_none() {
                if let Some(ms) = ws_ts_ms {
                    meta.closed_time = Some(ms_to_iso(ms));
                }
            }
        }
        // Best-effort Gamma refresh for final price / outcome prices.
        if let Ok(Some(fresh)) = self.gamma.fetch(&asset, ts).await {
            merge_resolution(&mut meta, &fresh);
        }
        if meta.resolution_status.is_none() {
            meta.resolution_status = Some(if meta.is_resolved() {
                "resolved".to_string()
            } else {
                via.to_string()
            });
        }
        meta.resolved_via = Some(via.to_string());
        meta.unsubscribed_at_ms = Some(now_ms());
        let assets = vec![meta.up_asset_id.clone(), meta.down_asset_id.clone()];
        if let Some(tw) = self.windows.get_mut(slug) {
            tw.meta = meta.clone();
            tw.resolved = true;
            tw.subscribed = false;
            let _ = write_window(&self.cfg.data_dir, &tw.meta);
        }
        let _ = self.ws_cmd_tx.send(WsCommand::Unsubscribe(assets)).await;
        if via == "timeout" {
            emit_gap(
                &self.writer,
                MARKET_CONN_ID,
                GapRecord {
                    gap_kind: "resolution_timeout".into(),
                    stream: "market".into(),
                    asset: Some(asset.clone()),
                    slug: Some(slug.to_string()),
                    start_ts_ms: (ts + self.cfg.window_seconds) * 1000,
                    end_ts_ms: now_ms(),
                    duration_ms: 0,
                    conn_id: MARKET_CONN_ID,
                    detail: "market_resolved not observed before resolution timeout".into(),
                },
            )
            .await;
        }
        info!(slug = %slug, via, outcome = ?meta.winning_outcome, "window finalized");
    }

    async fn handle_event(&mut self, ev: MarketEvent) {
        match ev {
            MarketEvent::Connected { at_ms } => info!(at_ms, "market WS connected"),
            MarketEvent::Disconnected { at_ms, reason } => {
                warn!(at_ms, %reason, "market WS disconnected")
            }
            MarketEvent::Book {
                asset_id,
                epoch,
                seq,
            } => {
                let state = match (epoch, seq) {
                    (Some(e), Some(s)) => Some((e, s)),
                    _ => None,
                };
                self.seq_state.insert(asset_id, state);
            }
            MarketEvent::PriceChange { entries } => {
                for entry in entries {
                    self.check_sequence(entry).await;
                }
            }
            MarketEvent::TickSizeChange {
                asset_id, new_tick, ..
            } => {
                let slug = self
                    .windows
                    .values()
                    .find(|w| w.meta.up_asset_id == asset_id || w.meta.down_asset_id == asset_id)
                    .map(|w| w.meta.slug.clone());
                if let Some(slug) = slug {
                    if let Some(tw) = self.windows.get_mut(&slug) {
                        if tw.meta.tick_size_final.as_deref() != Some(new_tick.as_str()) {
                            tw.meta.tick_size_final = Some(new_tick.clone());
                            let _ = write_window(&self.cfg.data_dir, &tw.meta);
                            info!(slug = %slug, tick = %new_tick, "tick size change recorded");
                        }
                    }
                }
            }
            MarketEvent::MarketResolved {
                condition_id,
                assets_ids,
                winning_asset_id,
                winning_outcome,
                timestamp_ms,
            } => {
                let slug = self
                    .windows
                    .values()
                    .find(|w| {
                        (!condition_id.is_empty() && w.meta.condition_id == condition_id)
                            || assets_ids
                                .iter()
                                .any(|a| a == &w.meta.up_asset_id || a == &w.meta.down_asset_id)
                    })
                    .map(|w| w.meta.slug.clone());
                if let Some(slug) = slug {
                    self.finalize_window(
                        &slug,
                        Some((winning_asset_id, winning_outcome)),
                        "ws",
                        timestamp_ms,
                    )
                    .await;
                }
            }
            MarketEvent::ParseError { detail } => {
                self.parse_errors += 1;
                debug!(%detail, "market frame parse error");
            }
        }
    }

    async fn check_sequence(&mut self, entry: SeqEntry) {
        let asset = entry.asset_id.clone();
        let state = self.seq_state.get(&asset).cloned().flatten();
        match (entry.epoch.clone(), entry.seq) {
            (Some(ep), Some(sq)) => {
                if let Some((cur_ep, cur_sq)) = state {
                    if ep != cur_ep {
                        self.sequence_gap(&asset, format!("epoch changed {cur_ep} -> {ep}"))
                            .await;
                        self.seq_state.insert(asset, None);
                    } else if sq <= cur_sq {
                        // Duplicate or out-of-order update; ignore.
                    } else if sq > cur_sq + 1 {
                        self.sequence_gap(&asset, format!("expected {}, got {sq}", cur_sq + 1))
                            .await;
                        self.seq_state.insert(asset, None);
                    } else {
                        self.seq_state.insert(asset, Some((ep, sq)));
                    }
                } else {
                    self.seq_state.insert(asset, Some((ep, sq)));
                }
            }
            _ => {
                if state.is_some() {
                    self.sequence_gap(&asset, "price_change missing epoch/seq".into())
                        .await;
                    self.seq_state.insert(asset, None);
                }
            }
        }
    }

    async fn sequence_gap(&mut self, asset: &str, detail: String) {
        let slug = self
            .windows
            .values()
            .find(|w| w.meta.up_asset_id == asset || w.meta.down_asset_id == asset)
            .map(|w| w.meta.slug.clone());
        let now = now_ms();
        warn!(asset = %asset, %detail, "sequence gap; resubscribing asset");
        emit_gap(
            &self.writer,
            MARKET_CONN_ID,
            GapRecord {
                gap_kind: "sequence_gap".into(),
                stream: "market".into(),
                asset: Some(asset.to_string()),
                slug,
                start_ts_ms: now,
                end_ts_ms: now,
                duration_ms: 0,
                conn_id: MARKET_CONN_ID,
                detail,
            },
        )
        .await;
        let _ = self
            .ws_cmd_tx
            .send(WsCommand::Resubscribe(asset.to_string()))
            .await;
    }

    async fn shutdown_cleanup(&mut self) {
        let now = now_ms();
        let slugs: Vec<String> = self.windows.keys().cloned().collect();
        let mut unsubscribe_assets = Vec::new();
        for slug in slugs {
            if let Some(tw) = self.windows.get_mut(&slug) {
                if !tw.resolved {
                    tw.meta.unsubscribed_at_ms = Some(now);
                    if tw.subscribed {
                        unsubscribe_assets.push(tw.meta.up_asset_id.clone());
                        unsubscribe_assets.push(tw.meta.down_asset_id.clone());
                    }
                    let _ = write_window(&self.cfg.data_dir, &tw.meta);
                }
            }
        }
        if !unsubscribe_assets.is_empty() {
            let _ = self
                .ws_cmd_tx
                .send(WsCommand::Unsubscribe(unsubscribe_assets))
                .await;
        }
        let _ = self.ws_cmd_tx.send(WsCommand::Shutdown).await;
        info!(parse_errors = self.parse_errors, "coordinator stopped");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::WindowMetadata;
    use flate2::read::GzDecoder;
    use std::io::Read;
    use std::path::Path;
    use std::sync::Mutex;

    struct FakeSource {
        /// Only return a window for this exact window_ts (None = always None).
        only_ts: Mutex<Option<i64>>,
    }

    impl FakeSource {
        fn new(only_ts: Option<i64>) -> Self {
            Self {
                only_ts: Mutex::new(only_ts),
            }
        }
    }

    impl WindowSource for FakeSource {
        fn fetch(
            &self,
            asset: &str,
            window_ts: i64,
        ) -> impl std::future::Future<Output = Result<Option<WindowMetadata>>> + Send {
            let only = *self.only_ts.lock().unwrap();
            let meta = match only {
                Some(ts) if ts == window_ts => Some(test_meta(asset, window_ts)),
                _ => None,
            };
            async move { Ok(meta) }
        }
    }

    fn test_meta(asset: &str, ts: i64) -> WindowMetadata {
        WindowMetadata {
            slug: slug_for(asset, ts),
            asset: asset.into(),
            window_ts: ts,
            start_time: ms_to_iso(ts * 1000),
            end_time: ms_to_iso((ts + 300) * 1000),
            event_id: "1".into(),
            market_id: "2".into(),
            condition_id: "0xcond".into(),
            version: "v2".into(),
            up_asset_id: "up1".into(),
            down_asset_id: "down1".into(),
            up_outcome: "Up".into(),
            down_outcome: "Down".into(),
            tick_size_initial: Some("0.01".into()),
            ..Default::default()
        }
    }

    fn test_cfg(dir: &Path) -> CollectorConfig {
        CollectorConfig {
            data_dir: dir.to_path_buf(),
            assets: vec!["btc".into()],
            window_seconds: 300,
            fetch_lead_seconds: 120,
            subscribe_lead_seconds: 90,
            resolution_timeout_seconds: 120,
            gamma_poll_interval_seconds: 10,
            gamma_base_url: "http://unused".into(),
            market_ws_url: "ws://unused".into(),
            binance_ws_url: "ws://unused".into(),
            duration_seconds: None,
            shutdown_grace_seconds: 480,
            flush_interval_seconds: 1,
            ping_interval_seconds: 10,
            pong_timeout_seconds: 20,
            reconnect_base_ms: 1000,
            reconnect_max_ms: 30_000,
            http_timeout_seconds: 5,
            raw_channel_size: 1024,
        }
    }

    fn read_gaps(dir: &Path) -> Vec<GapRecord> {
        let mut out = Vec::new();
        let root = dir.join("raw/gaps");
        let mut stack = vec![root];
        while let Some(d) = stack.pop() {
            let Ok(rd) = std::fs::read_dir(&d) else {
                continue;
            };
            for e in rd.flatten() {
                let p = e.path();
                if p.is_dir() {
                    stack.push(p);
                } else if p.extension().and_then(|x| x.to_str()) == Some("gz") {
                    let mut text = String::new();
                    let _ =
                        GzDecoder::new(std::fs::File::open(&p).unwrap()).read_to_string(&mut text);
                    for line in text.lines() {
                        if let Ok(raw) = serde_json::from_str::<crate::model::RawLine>(line) {
                            if let Ok(g) = serde_json::from_str::<GapRecord>(&raw.raw) {
                                out.push(g);
                            }
                        }
                    }
                }
            }
        }
        out
    }

    #[tokio::test]
    async fn schedules_subscribes_and_finalizes_on_market_resolved() {
        let dir = tempfile::tempdir().unwrap();
        let ts = 1_798_300_500_i64;
        let cfg = test_cfg(dir.path());
        let (writer, wh) =
            RawWriter::spawn(dir.path().to_path_buf(), 256, Duration::from_millis(50));
        let (cmd_tx, mut cmd_rx) = mpsc::channel(16);
        let src = FakeSource::new(Some(ts));
        let mut coord = Coordinator::new(cfg, src, writer.clone(), cmd_tx);

        // Too early: before T-120s -> no fetch.
        coord.schedule_windows((ts - 121) * 1000).await;
        assert!(coord.windows.is_empty());

        // At T-120s: fetched and metadata file written.
        coord.schedule_windows((ts - 120) * 1000).await;
        assert_eq!(coord.windows.len(), 1);
        let meta = crate::windows::read_window(dir.path(), "btc-updown-5m-1798300500").unwrap();
        assert_eq!(meta.up_asset_id, "up1");

        // At T-90s: subscribe command sent with both assets.
        coord.advance_windows((ts - 90) * 1000).await;
        match cmd_rx.try_recv().unwrap() {
            WsCommand::Subscribe(assets) => {
                assert_eq!(assets, vec!["up1".to_string(), "down1".to_string()])
            }
            other => panic!("expected subscribe, got {other:?}"),
        }
        let meta = crate::windows::read_window(dir.path(), "btc-updown-5m-1798300500").unwrap();
        assert!(meta.subscribed_at_ms.is_some());

        // Sequence tracking: book snapshot then price changes.
        coord
            .handle_event(MarketEvent::Book {
                asset_id: "up1".into(),
                epoch: Some("e1".into()),
                seq: Some(41),
            })
            .await;
        coord
            .handle_event(MarketEvent::PriceChange {
                entries: vec![SeqEntry {
                    asset_id: "up1".into(),
                    epoch: Some("e1".into()),
                    seq: Some(42),
                }],
            })
            .await;
        // Gap: 44 follows 42 -> gap record + resubscribe.
        coord
            .handle_event(MarketEvent::PriceChange {
                entries: vec![SeqEntry {
                    asset_id: "up1".into(),
                    epoch: Some("e1".into()),
                    seq: Some(44),
                }],
            })
            .await;
        match cmd_rx.try_recv().unwrap() {
            WsCommand::Resubscribe(a) => assert_eq!(a, "up1"),
            other => panic!("expected resubscribe, got {other:?}"),
        }

        // Tick size change updates metadata.
        coord
            .handle_event(MarketEvent::TickSizeChange {
                asset_id: "down1".into(),
                old_tick: "0.01".into(),
                new_tick: "0.001".into(),
            })
            .await;
        let meta = crate::windows::read_window(dir.path(), "btc-updown-5m-1798300500").unwrap();
        assert_eq!(meta.tick_size_final.as_deref(), Some("0.001"));

        // market_resolved finalizes the window and unsubscribes.
        coord
            .handle_event(MarketEvent::MarketResolved {
                condition_id: "0xcond".into(),
                assets_ids: vec!["up1".into(), "down1".into()],
                winning_asset_id: Some("up1".into()),
                winning_outcome: Some("Up".into()),
                timestamp_ms: Some(ts * 1000 + 300_000 + 25_000),
            })
            .await;
        match cmd_rx.try_recv().unwrap() {
            WsCommand::Unsubscribe(assets) => assert_eq!(assets.len(), 2),
            other => panic!("expected unsubscribe, got {other:?}"),
        }
        let meta = crate::windows::read_window(dir.path(), "btc-updown-5m-1798300500").unwrap();
        assert_eq!(meta.winning_outcome.as_deref(), Some("Up"));
        assert_eq!(meta.resolved_via.as_deref(), Some("ws"));
        assert!(meta.unsubscribed_at_ms.is_some());

        drop(coord);
        writer.close();
        wh.await.unwrap();
        let gaps = read_gaps(dir.path());
        assert!(gaps
            .iter()
            .any(|g| g.gap_kind == "sequence_gap" && g.asset.as_deref() == Some("up1")));
    }

    #[tokio::test]
    async fn records_missing_window_gap() {
        let dir = tempfile::tempdir().unwrap();
        let ts = 1_798_300_500_i64;
        let cfg = test_cfg(dir.path());
        let (writer, wh) =
            RawWriter::spawn(dir.path().to_path_buf(), 256, Duration::from_millis(50));
        let (cmd_tx, _cmd_rx) = mpsc::channel(16);
        let src = FakeSource::new(None);
        let mut coord = Coordinator::new(cfg, src, writer.clone(), cmd_tx);
        // At T-59s, still missing -> missing_window gap.
        coord.schedule_windows((ts - 59) * 1000).await;
        assert!(coord.windows.is_empty());
        assert!(coord.failed_slugs.contains("btc-updown-5m-1798300500"));
        drop(coord);
        writer.close();
        wh.await.unwrap();
        let gaps = read_gaps(dir.path());
        assert!(gaps.iter().any(|g| g.gap_kind == "missing_window"));
    }

    #[tokio::test]
    async fn restart_preserves_existing_window_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let ts = 1_798_300_500_i64;
        let cfg = test_cfg(dir.path());
        let (writer, wh) =
            RawWriter::spawn(dir.path().to_path_buf(), 256, Duration::from_millis(50));
        // A previous process already finalized this window with WS data.
        let mut existing = test_meta("btc", ts);
        existing.winning_asset_id = Some("up1".into());
        existing.winning_outcome = Some("Up".into());
        existing.resolution_status = Some("resolved".into());
        existing.resolved_via = Some("ws".into());
        existing.tick_size_final = Some("0.001".into());
        existing.subscribed_at_ms = Some(11);
        existing.unsubscribed_at_ms = Some(22);
        crate::windows::write_window(dir.path(), &existing).unwrap();

        let (cmd_tx, mut cmd_rx) = mpsc::channel(16);
        let src = FakeSource::new(Some(ts));
        let mut coord = Coordinator::new(cfg, src, writer.clone(), cmd_tx);
        // Restart: Gamma returns a bare (unresolved) snapshot for the window.
        coord.schedule_windows((ts - 120) * 1000).await;
        coord.advance_windows((ts - 90) * 1000).await;
        assert!(
            cmd_rx.try_recv().is_err(),
            "a window already finalized on disk must not be subscribed again"
        );
        let meta = crate::windows::read_window(dir.path(), "btc-updown-5m-1798300500").unwrap();
        assert_eq!(meta.resolved_via.as_deref(), Some("ws"));
        assert_eq!(meta.winning_outcome.as_deref(), Some("Up"));
        assert_eq!(meta.tick_size_final.as_deref(), Some("0.001"));
        assert_eq!(meta.subscribed_at_ms, Some(11));
        assert_eq!(meta.unsubscribed_at_ms, Some(22));
        drop(coord);
        writer.close();
        wh.await.unwrap();
    }

    #[tokio::test]
    async fn finalizes_with_timeout_gap() {
        let dir = tempfile::tempdir().unwrap();
        let ts = 1_798_300_500_i64;
        let cfg = test_cfg(dir.path());
        let (writer, wh) =
            RawWriter::spawn(dir.path().to_path_buf(), 256, Duration::from_millis(50));
        let (cmd_tx, mut cmd_rx) = mpsc::channel(16);
        let src = FakeSource::new(Some(ts));
        let mut coord = Coordinator::new(cfg, src, writer.clone(), cmd_tx);
        coord.schedule_windows((ts - 120) * 1000).await;
        coord.advance_windows((ts - 90) * 1000).await;
        let _ = cmd_rx.try_recv(); // Subscribe
                                   // Timeout at end + 120s.
        coord.advance_windows((ts + 300 + 120) * 1000).await;
        match cmd_rx.try_recv().unwrap() {
            WsCommand::Unsubscribe(_) => {}
            other => panic!("expected unsubscribe, got {other:?}"),
        }
        let meta = crate::windows::read_window(dir.path(), "btc-updown-5m-1798300500").unwrap();
        assert_eq!(meta.resolved_via.as_deref(), Some("timeout"));
        drop(coord);
        writer.close();
        wh.await.unwrap();
        let gaps = read_gaps(dir.path());
        assert!(gaps.iter().any(|g| g.gap_kind == "resolution_timeout"));
    }
}
