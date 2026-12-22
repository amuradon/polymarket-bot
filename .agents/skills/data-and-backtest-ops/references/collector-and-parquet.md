# Collector S3 Sync & DuckDB Parquet Conversion (Ubuntu Bash)

## 1. Download Market Data from S3 (`./scripts/download-collector-data.sh`)
Resolves `DataBucketName` from `polymarket-bot-base` (default `eu-west-2`, or `--aws-region eu-west-1`), checks the nightly Parquet manifest (`parquet/_manifests/parquet-<YYYY-MM-DD>.json`), and syncs converted `.parquet` datasets (or `--raw` `.jsonl.zst` archives from `raw/`) directly to local disk (default `/data/polymarket/collector`) via `aws s3 sync`. S3 lifecycle policies manage remote expiration automatically (`raw/` 3d, `parquet/` 14d).

```bash
# Preview converted .parquet files in S3 for a UTC date without downloading:
./scripts/download-collector-data.sh -d 2026-12-21 --dry-run

# Sync all converted .parquet datasets for a UTC date into /data/polymarket/collector:
./scripts/download-collector-data.sh -d 2026-12-21

# Filter by stream/exchange substring:
./scripts/download-collector-data.sh -d 2026-12-21 -s price_crypto

# Download raw .jsonl.zst archives instead of Parquet (e.g. before nightly 02:30 UTC conversion):
./scripts/download-collector-data.sh -d 2026-12-22 --raw
```

---

## 2. Convert `.jsonl.zst` to Apache Parquet (`./scripts/convert-to-parquet.sh`)
Uses DuckDB CLI (`v2.0.1`, default `MEMORY_LIMIT=16GB`, `THREADS=min(nproc, 8)`, `-j/--jobs` parallel workers, largest-first ordering, `ROW_GROUP_SIZE=100000` for CLOB/bookTicker, `ZSTD` compression) to merge multi-part Blue/Green `.i-<hex>.jsonl.zst` archives into sorted, deduplicated, typed `.parquet` files, verifies integrity via `read_parquet`, and deletes original `.jsonl.zst` files unless `-k` / `--keep-original` is specified. In production, the nightly pure-Spot `c8g.4xlarge` converter runs this script automatically at `02:30 UTC` with `--jobs 4 --threads 4 -m 6GB`.

### Output Parquet Schemas & Ordering
- **Binance Spot `bookTicker`** (`binance/spot/<SYMBOL>/bookTicker/<SYMBOL>-bookTicker-<YYYY-MM-DD>.parquet`):
  - Columns: `update_id`, `symbol`, `best_bid_price`, `best_bid_qty`, `best_ask_price`, `best_ask_qty`
  - Deduplicated by `update_id`, ordered by `update_id ASC`.
- **Binance Futures `bookTicker`** (`binance/futures/<SYMBOL>/bookTicker/<SYMBOL>-bookTicker-<YYYY-MM-DD>.parquet`):
  - Columns: `event_time`, `transaction_time`, `update_id`, `symbol`, `best_bid_price`, `best_bid_qty`, `best_ask_price`, `best_ask_qty`
  - Deduplicated by `update_id`, ordered by `event_time ASC, update_id ASC`.
- **Polymarket PolyBolt `price_crypto` & `price_crypto_twap_60s`**:
  - Preserves both `DOUBLE` (`price` / `twap_price`) and full-precision `VARCHAR` (`full_accuracy_price` / `full_accuracy_twap_price`), deduplicated by `(symbol, source, [window_seconds,] timestamp)` and ordered by `ts ASC, price_timestamp/twap_timestamp ASC`.
- **Polymarket Order Latency** (`latency/order_latency_<YYYY-MM-DD>.parquet`):
  - Columns: `timestampMs`, `category`, `source`, `instanceId`, `timeframe`, `tauMs`, `appSignMs`, `httpTransitMs`, `totalRttMs`, `wsAckMs`, `wsMarketLagMs`, `success`, `outcome`, ordered by `timestampMs ASC`.
- **Polymarket CLOB** (`polymarket/<asset>-updown-<tf>/<YYYY-MM-DD>/<asset>-updown-<tf>-<epoch>.parquet`):
  - Unwraps standalone JSON objects and JSON array batches `[{...}]` via streaming scalar `UNNEST` into a compact 10-column primitive schema:
    `ts`, `server_ts`, `frame_id`, `event_code`, `is_up`, `is_bid`, `tick`, `size`, `up_token_id`, `down_token_id`
  - `event_code` values: `0 = market_discovered`, `1 = book`, `2 = price_change`, `3 = last_trade_price`, `4 = bbo_hint` (non-fabricating `best_bid`/`best_ask` ticks), `5 = price_to_beat_confirmed`.
  - Ordered by: `ts ASC, frame_id ASC`.

### Bash Usage
```bash
# Preview files to convert without modifying disk:
./scripts/convert-to-parquet.sh --dry-run

# Convert a UTC date in parallel (4 workers x 4 threads):
./scripts/convert-to-parquet.sh -d 2026-12-21 -j 4 --threads 4 -m 6GB

# Filter by stream type and keep source .jsonl.zst archives:
./scripts/convert-to-parquet.sh -d 2026-12-21 -s btc-updown -k

# Force re-conversion overwriting existing .parquet files:
./scripts/convert-to-parquet.sh -d 2026-12-21 --force -k
```
