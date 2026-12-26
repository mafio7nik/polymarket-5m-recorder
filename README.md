# polymarket-5m-recorder

Read-only recorder for Polymarket's BTC, ETH and SOL 5-minute Up/Down markets.
It records the raw CLOB market-channel WebSocket feed and a spot price feed,
then exports one zstd Parquet file per UTC hour to Cloudflare R2 in the same
format as the `polymarket-orderbook-collector` R2 archive.

- **No Polymarket authentication, no private keys, no orders.** Only public
  Gamma REST, the public CLOB market WebSocket and Binance's public spot
  WebSocket are used.
- Two crates in one Cargo workspace:
  - `collector` — discovers 5m windows via Gamma, dynamically subscribes to
    their Up/Down token IDs, records every raw frame to hourly gzipped JSONL,
    records Binance spot `aggTrade` messages for BTC/ETH/SOL, writes per-window
    metadata and logs gaps.
  - `uploader` — converts completed UTC hours to zstd Parquet, uploads to R2
    with size verification and restart-safe retries, applies the 48-hour local
    retention, and provides a `check` command.

Deployment is Docker (two services, `collector` and `uploader`, sharing a
volume). The original brief asked for a systemd unit; per the project decision
the Ubuntu VM instructions below use Docker Compose instead.

## Markets

- Slugs: `{btc|eth|sol}-updown-5m-{ts}`, where `ts` is the window start in
  Unix seconds (a multiple of 300). Example: `btc-updown-5m-1798300500` is
  2026-12-26T15:55:00Z.
- Token IDs come from `GET https://gamma-api.polymarket.com/events?slug=<slug>`
  (`clobTokenIds` for v1 markets, `positionIds` for v2 markets). Outcomes are
  mapped from the event's `outcomes` array (`Up` / `Down`).
- Resolution price feed: Binance spot combined stream
  `btcusdt@aggTrade/ethusdt@aggTrade/solusdt@aggTrade`
  (`wss://stream.binance.com:9443/stream?streams=...`). Polymarket resolves
  these markets from a Chainlink 60 s TWAP via PolyBolt, which needs CLOB
  credentials and a Chainlink API key; per the project decision the recorder
  stores Binance spot trades as the independent resolution price reference
  instead. The official outcome is still recorded from the CLOB
  `market_resolved` event (and Gamma as fallback).

## Collector behaviour

- Fetches window metadata 120 s before the window starts and subscribes 90 s
  before start (at least 60 s), keeping the subscription until the market
  resolves (or `RESOLUTION_TIMEOUT_SECONDS` after the window ends).
- Dynamic subscribe/unsubscribe over the market channel
  (`{"assets_ids":[...],"operation":"subscribe"|"unsubscribe"}`). Every
  subscribe frame carries `"custom_feature_enabled": true`: the server treats
  it as a connection-level flag that a subscribe frame without it turns off,
  which would stop `market_resolved` / `best_bid_ask` delivery.
- Resolution is taken from the WebSocket `market_resolved` event, or from
  Gamma polling every 10 s as a fallback (each request carries a unique
  cache-busting parameter because `/events` is CDN-cached for ~2-3 minutes).
  Gamma data only counts as resolved once `closed` / `closedTime` /
  `resolutionStatus: "resolved"` says so — `outcomePrices` alone is not used,
  since a still-trading 5m window routinely quotes at 0.995-0.9995.
- Every received frame is written **before** parsing, with local receive
  timestamps (`recv_ts_ms`, `recv_ts_ns`), to
  `raw/{market,binance,gaps}/date=YYYY-MM-DD/hour=HH/part-*.jsonl.gz`. A parse
  error is counted and logged, and never drops raw data or crashes.
- Handles array frames (initial book snapshots), empty `hash` values, PING text
  every 10 s with a PONG watchdog, reconnect with full-jitter exponential
  backoff, and logs every gap (`disconnect`, `sequence_gap`, `missing_window`,
  `resolution_timeout`, `binance_disconnect`, `parse_error`).
- Tracks `epoch` + `seq` per asset: duplicates are skipped; a gap, epoch change
  or missing sequence number triggers a resync (`sequence_gap` gap record and
  resubscribe).
- Per-window metadata saved to `windows/<slug>.json`: slug, condition ID,
  token IDs, Up/Down mapping, start/end, initial and final tick size, final
  outcome, winning asset, resolution source (`ws` / `gamma` / `timeout`),
  price-to-beat and final price when Gamma provides them.
- Flushes every `FLUSH_INTERVAL_SECONDS` (5 s) and shuts down cleanly on
  SIGTERM/SIGINT (finishes open files, unsubscribes, waits for active windows
  up to `SHUTDOWN_GRACE_SECONDS`).

## Uploader behaviour

- A few minutes after each UTC hour closes (`EXPORT_DELAY_SECONDS`, default
  180 s), converts raw files into **one Parquet file per hour** containing all
  events of that hour, in the same format as `polymarket-orderbook-collector`'s
  R2 archive (its Schema D export, built from ClickHouse `FORMAT ArrowStream`):

  | # | column | type | populated for |
  | --- | --- | --- | --- |
  | 1 | `timestamp_received` | timestamp[ms, UTC] | all rows (local receive time; window rows: window start) |
  | 2 | `timestamp` | timestamp[ms, UTC] | all rows (exchange event time) |
  | 3 | `market` | fixed_size_binary[66] | condition id (`0x…`); zero bytes for non-CLOB rows |
  | 4 | `event_type` | string | `book`, `price_change`, `last_trade_price`, `tick_size_change`, `resolution_price`, `window_metadata`, `gap` |
  | 5 | `asset_id` | string | CLOB token id (`""` for non-CLOB rows) |
  | 6-7 | `bids`, `asks` | string (null) | `book` only: `[["price","size"],…]` JSON text |
  | 8-9 | `price`, `size` | decimal128(9,4), decimal128(18,6) (null) | `price_change`, `last_trade_price` |
  | 10 | `side` | string (null) | `price_change`, `last_trade_price` |
  | 11-12 | `best_bid`, `best_ask` | decimal128(9,4) (null) | `price_change` only |
  | 13 | `fee_rate_bps` | uint16 (null) | `last_trade_price` only |
  | 14 | `transaction_hash` | string (null) | `last_trade_price` only |
  | 15-16 | `old_tick_size`, `new_tick_size` | decimal128(9,4) (null) | `tick_size_change` only |

  The `price_change` frame is exploded into one row per `price_changes[]`
  entry. Columns 17+ are nullable extras for the 5m recorder's own rows:

  - `resolution_price` rows (Binance spot `aggTrade` for BTC/ETH/SOL):
    `symbol`, `stream`, `agg_trade_id`, `resolution_price` and
    `resolution_quantity` (decimal128(38,18)), `event_ts`, `is_buyer_maker`;
    `timestamp` is the trade time `T`.
  - `window_metadata` rows (one per window starting in the hour, placed at
    `timestamp_received` = window start, `timestamp` = window end, `market` =
    condition id): `slug`, `asset`, `window_ts`, `start_time`, `end_time`,
    `version`, `event_id`, `market_id`, `up_asset_id`, `down_asset_id`,
    `up_outcome`, `down_outcome`, `tick_size_initial`, `tick_size_final`,
    `price_to_beat`, `final_price`, `winning_asset_id`, `winning_outcome`,
    `outcome_prices`, `closed_time`, `resolution_status`, `resolved_via`,
    `subscribed_at_ms`, `unsubscribed_at_ms`.
  - `gap` rows: `slug`, `asset`, `stream`, `gap_kind`, `gap_end_ts`,
    `duration_ms`, `conn_id`, `detail`; `timestamp` is the gap start.

- Rows are ordered by `(market, asset_id, timestamp_received)` like the
  reference archive. Parquet encoding matches it: ZSTD level 9, dictionary
  encoding on every column except `timestamp_received`, `timestamp` and
  `fee_rate_bps` (`DELTA_BINARY_PACKED`), data page v2.
- Uploaded to R2 at the bucket root as
  `polymarket_orderbook_{YYYY-MM-DDTHH}.parquet` (e.g.
  `polymarket_orderbook_2026-12-26T15.parquet`) — the same object key the
  reference collector uses.
- R2 settings are read from the environment: `R2_ENDPOINT`, `R2_BUCKET`,
  `R2_ACCESS_KEY`, `R2_SECRET_KEY` (plus optional `R2_REGION`, default
  `auto`). They are never logged (`Debug` redacts them) and never committed;
  `.env.example` has placeholders only.
- Each upload is verified with a `HEAD` request comparing the remote object
  size with the local file size. Failed uploads are retried with exponential
  backoff, and pending/failed state is persisted in
  `data/state/uploads.json`, so retries resume after a restart.
- Local Parquet and raw JSONL/window files are deleted only after the object
  is verified uploaded **and** `RETENTION_HOURS` (default 48) have elapsed
  since upload.

## Deploy on an Ubuntu VM with Docker

Target: Ubuntu 22.04/24.04 with Docker Engine and the Compose plugin.

1. Install Docker (official convenience script, or Docker's apt repository):

   ```bash
   curl -fsSL https://get.docker.com | sudo sh
   sudo usermod -aG docker "$USER"   # log out/in afterwards
   docker compose version
   ```

2. Copy this directory to the VM (e.g. `/opt/polymarket-5m-recorder`) and
   create the environment file:

   ```bash
   cd /opt/polymarket-5m-recorder
   cp .env.example .env
   chmod 600 .env
   nano .env   # fill R2_ENDPOINT, R2_BUCKET, R2_ACCESS_KEY, R2_SECRET_KEY
   ```

3. Build and start both services:

   ```bash
   docker compose up -d --build
   docker compose ps
   docker compose logs -f collector
   ```

   The collector container gets no R2 variables; only the uploader service
   loads `.env`.

4. Check status at any time:

   ```bash
   docker compose exec uploader uploader check --hours 24
   docker compose exec uploader uploader check --hours 24 --json
   ```

   The report lists missing/unresolved windows, gaps by kind, unexported raw
   hours, and Parquet files that are not yet uploaded and verified.

5. Manual export (e.g. after a restart or to catch up):

   ```bash
   docker compose exec uploader uploader export --all
   docker compose exec uploader uploader export --hour 2026-12-26/15
   docker compose exec uploader uploader export --all --no-upload
   ```

6. Stop:

   ```bash
   docker compose down          # keeps the recorder-data volume
   ```

### 90-minute test run

`RUN_DURATION_SECONDS` makes the collector stop scheduling new windows after
the given time and then wait for in-flight windows to resolve:

```bash
RUN_DURATION_SECONDS=5400 docker compose up -d --build
docker compose logs -f collector
```

After the collector exits, the uploader keeps exporting/uploading until you
stop it:

```bash
docker compose exec uploader uploader export --all
docker compose exec uploader uploader check --hours 3
docker compose down
```

The recorder data volume is `polymarket-5m-recorder_recorder-data`; to inspect
it from the host use `docker compose exec uploader ls /data` or
`docker run --rm -v polymarket-5m-recorder_recorder-data:/data alpine du -sh /data/*`.

## Run without Docker (development)

```bash
cargo test --workspace
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings

# collector (writes to ./data)
cargo run -p collector -- --duration-seconds 5400 --data-dir ./data

# uploader
cargo run -p uploader -- export --all --no-upload
cargo run -p uploader -- check --hours 24
cargo run -p uploader -- run
```

## Configuration

Collector (environment):

| variable | default | meaning |
| --- | --- | --- |
| `DATA_DIR` | `data` | data directory (`raw/`, `windows/`, `state/`) |
| `ASSETS` | `btc,eth,sol` | assets to record |
| `WINDOW_SECONDS` | `300` | window length (multiple of 300) |
| `FETCH_LEAD_SECONDS` | `120` | fetch Gamma metadata this long before start |
| `SUBSCRIBE_LEAD_SECONDS` | `90` | subscribe this long before start (>= 60) |
| `RESOLUTION_TIMEOUT_SECONDS` | `120` | finalize as timeout this long after end |
| `GAMMA_POLL_INTERVAL_SECONDS` | `10` | Gamma resolution poll interval |
| `GAMMA_BASE_URL` | `https://gamma-api.polymarket.com` | Gamma base URL |
| `MARKET_WS_URL` | CLOB market WS | market channel URL |
| `BINANCE_WS_URL` | combined aggTrade stream | spot price feed URL |
| `RUN_DURATION_SECONDS` | unset | stop scheduling after N seconds |
| `SHUTDOWN_GRACE_SECONDS` | `480` | max wait for active windows on shutdown |
| `FLUSH_INTERVAL_SECONDS` | `5` | raw writer flush interval |
| `PING_INTERVAL_SECONDS` | `10` | market WS PING interval |
| `PONG_TIMEOUT_SECONDS` | `20` | reconnect if PONG is late |
| `RECONNECT_BASE_MS` / `RECONNECT_MAX_MS` | `1000` / `30000` | backoff bounds |

Uploader (environment):

| variable | default | meaning |
| --- | --- | --- |
| `DATA_DIR` | `data` | data directory |
| `R2_ENDPOINT`, `R2_BUCKET`, `R2_ACCESS_KEY`, `R2_SECRET_KEY` | unset | R2 credentials (required for upload) |
| `R2_REGION` | `auto` | R2 region |
| `EXPORT_DELAY_SECONDS` | `180` | wait after hour close before export |
| `RETENTION_HOURS` | `48` | local retention after verified upload |
| `EXPORT_INTERVAL_SECONDS` | `60` | `run` loop interval |
| `CATCHUP_HOURS` | `24` | how far back `run`/`export --all` looks |

## Local layout

```
data/
  raw/{market,binance,gaps}/date=YYYY-MM-DD/hour=HH/part-*.jsonl.gz
  windows/<slug>.json
  parquet/polymarket_orderbook_YYYY-MM-DDTHH.parquet
  state/uploads.json
```

Raw line format (one JSON object per line):

```json
{"recv_ts_ms":1798300500123,"recv_ts_ns":1798300500123456789,"stream":"market","conn_id":1,"frame_id":42,"kind":"text","raw":"{...original frame text...}"}
```
