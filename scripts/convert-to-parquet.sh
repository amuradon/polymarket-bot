#!/usr/bin/env bash
#
# convert-to-parquet.sh
#
# Converts downloaded .jsonl.zst market data archives into optimized, typed Apache Parquet (.parquet)
# files using DuckDB, sorted by top-level timestamp, and deletes original archives upon successful conversion.
#

set -euo pipefail

# ANSI color codes
COLOR_RESET="\033[0m"
COLOR_CYAN="\033[1;36m"
COLOR_GREEN="\033[1;32m"
COLOR_YELLOW="\033[1;33m"
COLOR_RED="\033[1;31m"
COLOR_WHITE="\033[1;37m"
COLOR_GRAY="\033[0;90m"

log_info() {
    echo -e "${COLOR_CYAN}$*${COLOR_RESET}"
}
log_success() {
    echo -e "${COLOR_GREEN}$*${COLOR_RESET}"
}
log_warn() {
    echo -e "${COLOR_YELLOW}$*${COLOR_RESET}"
}
log_error() {
    echo -e "${COLOR_RED}$*${COLOR_RESET}"
}

usage() {
    cat <<EOF
Usage:
  $(basename "$0") [options]

Options:
  -t, --target-dir <path>       Root directory containing collector archives.
                                (Default: /data/polymarket/collector)
  -d, --date <YYYY-MM-DD>       Optional target UTC date filter.
  -s, --stream <pattern>        Optional substring to filter by stream type or symbol
                                (e.g. 'bookTicker', 'price_crypto', 'btc-updown', 'order_latency').
  -f, --filter <pattern>        Filename search pattern (Default: *.jsonl.zst).
  -n, --dry-run                 Displays all files that would be converted without modifying disk.
  -k, --keep-original           Retain original .jsonl.zst files after conversion instead of deleting.
      --force                   Overwrite existing destination .parquet files.
  -c, --compression <codec>     Parquet compression codec (ZSTD, SNAPPY, GZIP, UNCOMPRESSED). Default: ZSTD.
      --duckdb-path <path>      Path to DuckDB executable (Default: duckdb).
  -m, --memory-limit <limit>    DuckDB max memory limit per worker (Default: 16GB).
      --threads <num>           DuckDB execution threads per worker (Default: min(nproc, 8)).
  -j, --jobs <num>              Parallel DuckDB worker jobs (Default: 1).
      --temp-dir <path>         Custom temporary directory for DuckDB operations (Default: /var/tmp/polymarket-parquet-convert-<pid>).
      --help                    Display this help message.

Examples:
  $(basename "$0")
  $(basename "$0") --dry-run
  $(basename "$0") -d 2026-10-15
  $(basename "$0") -s aggTrades -k
  $(basename "$0") -t /data/polymarket/collector --force
EOF
    exit "${1:-0}"
}

# Defaults
TARGET_DIR="${COLLECTOR_DATA_DIR:-/data/polymarket/collector}"

DATE_FILTER=""
STREAM_FILTER=""
FILE_FILTER="*.jsonl.zst"
DRY_RUN=false
KEEP_ORIGINAL=false
FORCE=false
COMPRESSION="ZSTD"
DUCKDB_PATH="duckdb"
MEMORY_LIMIT="16GB"

# Detect core count
if command -v nproc >/dev/null 2>&1; then
    CPU_CORES=$(nproc)
elif command -v sysctl >/dev/null 2>&1; then
    CPU_CORES=$(sysctl -n hw.ncpu 2>/dev/null || echo 4)
else
    CPU_CORES=4
fi
THREADS=$(( CPU_CORES > 8 ? 8 : CPU_CORES ))
JOBS=1
TEMP_DIR=""

while [[ $# -gt 0 ]]; do
    case "$1" in
        -t|--target-dir)
            TARGET_DIR="$2"
            shift 2
            ;;
        -d|--date)
            DATE_FILTER="$2"
            shift 2
            ;;
        -s|--stream)
            STREAM_FILTER="$2"
            shift 2
            ;;
        -f|--filter)
            FILE_FILTER="$2"
            shift 2
            ;;
        -n|--dry-run)
            DRY_RUN=true
            shift
            ;;
        -k|--keep-original)
            KEEP_ORIGINAL=true
            shift
            ;;
        --force)
            FORCE=true
            shift
            ;;
        -c|--compression)
            COMPRESSION="$2"
            shift 2
            ;;
        --duckdb-path)
            DUCKDB_PATH="$2"
            shift 2
            ;;
        -m|--memory-limit)
            MEMORY_LIMIT="$2"
            shift 2
            ;;
        --threads)
            THREADS="$2"
            shift 2
            ;;
        -j|--jobs)
            JOBS="$2"
            shift 2
            ;;
        --temp-dir)
            TEMP_DIR="$2"
            shift 2
            ;;
        --help)
            usage
            ;;
        *)
            log_error "Unknown option: $1"
            usage
            ;;
    esac
done

if [ -n "$DATE_FILTER" ] && [[ ! "$DATE_FILTER" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]; then
    log_error "Date filter '$DATE_FILTER' must be in YYYY-MM-DD format."
    exit 1
fi

if ! [[ "$JOBS" =~ ^[1-9][0-9]*$ ]]; then
    log_error "Parallel jobs count '$JOBS' must be a positive integer."
    exit 1
fi

if ! command -v "$DUCKDB_PATH" >/dev/null 2>&1; then
    log_error "DuckDB CLI ('$DUCKDB_PATH') was not found on PATH. Please install DuckDB."
    exit 1
fi

if [ ! -d "$TARGET_DIR" ]; then
    log_error "Target directory '$TARGET_DIR' does not exist."
    exit 1
fi

TARGET_DIR_RESOLVED=$(cd "$TARGET_DIR" && pwd)

get_stream_type() {
    local path_lower
    path_lower=$(echo "$1" | tr '[:upper:]' '[:lower:]')
    if [[ "$path_lower" =~ /binance/spot/.*/bookticker/ ]] || [[ "$path_lower" =~ spot.*bookticker ]]; then
        echo "binance-spot-bookticker"
    elif [[ "$path_lower" =~ /binance/futures/.*/bookticker/ ]] || [[ "$path_lower" =~ futures.*bookticker ]]; then
        echo "binance-futures-bookticker"
    elif [[ "$path_lower" =~ price_crypto_twap ]]; then
        echo "polymarket-price-twap"
    elif [[ "$path_lower" =~ price_crypto ]]; then
        echo "polymarket-price-crypto"
    elif [[ "$path_lower" =~ /latency/ ]] || [[ "$path_lower" =~ order_latency ]]; then
        echo "polymarket-order-latency"
    elif [[ "$path_lower" =~ -updown- ]]; then
        echo "polymarket-clob-market"
    else
        echo ""
    fi
}

get_typed_clob_select_query() {
    local raw_source_sql="$1"
    cat <<EOF
WITH raw_numbered AS MATERIALIZED (
$raw_source_sql
),
tokens AS MATERIALIZED (
    SELECT
        COALESCE(
            NULLIF(CAST(NULLIF(payload->>'clobTokenIds', '') AS JSON)->>0, ''),
            NULLIF(CAST(NULLIF(payload->>'positionIds', '') AS JSON)->>0, '')
        ) AS up_tok,
        COALESCE(
            NULLIF(CAST(NULLIF(payload->>'clobTokenIds', '') AS JSON)->>1, ''),
            NULLIF(CAST(NULLIF(payload->>'positionIds', '') AS JSON)->>1, '')
        ) AS down_tok
    FROM raw_numbered
    WHERE event_type = 'market_discovered'
      AND (
          NULLIF(CAST(NULLIF(payload->>'clobTokenIds', '') AS JSON)->>0, '') IS NOT NULL
          OR NULLIF(CAST(NULLIF(payload->>'positionIds', '') AS JSON)->>0, '') IS NOT NULL
      )
    LIMIT 1
),
discovered_rows AS (
    SELECT
        r.ts,
        0::UBIGINT AS server_ts,
        0::UINTEGER AS frame_id,
        0::UTINYINT AS event_code,
        NULL::BOOLEAN AS is_up,
        NULL::BOOLEAN AS is_bid,
        NULL::USMALLINT AS tick,
        NULL::DOUBLE AS size,
        t.up_tok AS up_token_id,
        t.down_tok AS down_token_id
    FROM (SELECT MIN(ts) AS ts FROM raw_numbered WHERE event_type = 'market_discovered') r
    CROSS JOIN tokens t
    WHERE r.ts IS NOT NULL
),
price_to_beat_rows AS (
    SELECT
        r.ts,
        COALESCE(TRY_CAST(r.payload->>'candleStartSec' AS UBIGINT) * 1000::UBIGINT, 0::UBIGINT) AS server_ts,
        (r.frame_id * 8)::UINTEGER AS frame_id,
        5::UTINYINT AS event_code,
        NULL::BOOLEAN AS is_up,
        NULL::BOOLEAN AS is_bid,
        NULL::USMALLINT AS tick,
        TRY_CAST(r.payload->>'priceToBeat' AS DOUBLE) AS size,
        NULL::VARCHAR AS up_token_id,
        NULL::VARCHAR AS down_token_id
    FROM raw_numbered r
    WHERE r.event_type = 'price_to_beat_confirmed'
      AND TRY_CAST(r.payload->>'priceToBeat' AS DOUBLE) > 0.0
    QUALIFY row_number() OVER (
        PARTITION BY COALESCE(TRY_CAST(r.payload->>'candleStartSec' AS UBIGINT), 0::UBIGINT),
                     TRY_CAST(r.payload->>'priceToBeat' AS DOUBLE)
        ORDER BY r.ts ASC
    ) = 1
),
unwrapped_arrays AS (
    SELECT
        r.ts,
        r.frame_id,
        UNNEST(range(1::BIGINT, CAST(json_array_length(r.payload) AS BIGINT) + 1))::INTEGER AS sub_idx,
        UNNEST(CAST(r.payload AS JSON[])) AS obj
    FROM raw_numbered r
    WHERE r.event_type NOT IN ('market_discovered', 'price_to_beat_confirmed')
      AND json_type(r.payload) = 'ARRAY'
      AND json_array_length(r.payload) > 0
),
unwrapped_objects AS MATERIALIZED (
    SELECT
        r.ts,
        r.frame_id,
        0::INTEGER AS sub_idx,
        COALESCE(r.payload->>'event_type', r.event_type) AS obj_event_type,
        r.payload AS obj
    FROM raw_numbered r
    WHERE r.event_type NOT IN ('market_discovered', 'price_to_beat_confirmed')
      AND json_type(r.payload) = 'OBJECT'
    UNION ALL
    SELECT
        a.ts,
        a.frame_id,
        a.sub_idx,
        COALESCE(
            a.obj->>'event_type',
            CASE WHEN (a.obj->'bids') IS NOT NULL OR (a.obj->'asks') IS NOT NULL THEN 'book' ELSE '' END
        ) AS obj_event_type,
        a.obj AS obj
    FROM unwrapped_arrays a
),
book_objects AS (
    SELECT
        ts,
        COALESCE(TRY_CAST(obj->>'timestamp' AS UBIGINT), 0::UBIGINT) AS server_ts,
        (frame_id * 8 + sub_idx * 2)::UINTEGER AS out_frame_id,
        obj->>'asset_id' AS asset_id,
        obj->'bids' AS bids,
        obj->'asks' AS asks
    FROM unwrapped_objects
    WHERE obj_event_type = 'book'
),
book_bids_flat AS (
    SELECT
        ts,
        server_ts,
        out_frame_id,
        asset_id,
        UNNEST(CAST(bids AS JSON[])) AS lvl
    FROM book_objects
    WHERE json_type(bids) = 'ARRAY'
),
book_asks_flat AS (
    SELECT
        ts,
        server_ts,
        out_frame_id,
        asset_id,
        UNNEST(CAST(asks AS JSON[])) AS lvl
    FROM book_objects
    WHERE json_type(asks) = 'ARRAY'
),
book_rows AS (
    SELECT
        b.ts,
        b.server_ts,
        b.out_frame_id AS frame_id,
        1::UTINYINT AS event_code,
        (b.asset_id = t.up_tok) AS is_up,
        true AS is_bid,
        CAST(LEAST(10000, GREATEST(0, ROUND(CAST(b.lvl->>'price' AS DOUBLE) * 10000.0))) AS USMALLINT) AS tick,
        CAST(b.lvl->>'size' AS DOUBLE) AS size,
        NULL::VARCHAR AS up_token_id,
        NULL::VARCHAR AS down_token_id
    FROM book_bids_flat b CROSS JOIN tokens t
    WHERE TRY_CAST(b.lvl->>'size' AS DOUBLE) > 0.0
    UNION ALL
    SELECT
        b.ts,
        b.server_ts,
        b.out_frame_id AS frame_id,
        1::UTINYINT AS event_code,
        (b.asset_id = t.up_tok) AS is_up,
        false AS is_bid,
        CAST(LEAST(10000, GREATEST(0, ROUND(CAST(b.lvl->>'price' AS DOUBLE) * 10000.0))) AS USMALLINT) AS tick,
        CAST(b.lvl->>'size' AS DOUBLE) AS size,
        NULL::VARCHAR AS up_token_id,
        NULL::VARCHAR AS down_token_id
    FROM book_asks_flat b CROSS JOIN tokens t
    WHERE TRY_CAST(b.lvl->>'size' AS DOUBLE) > 0.0
    UNION ALL
    SELECT
        b.ts,
        b.server_ts,
        b.out_frame_id AS frame_id,
        1::UTINYINT AS event_code,
        (b.asset_id = t.up_tok) AS is_up,
        NULL::BOOLEAN AS is_bid,
        NULL::USMALLINT AS tick,
        0.0::DOUBLE AS size,
        NULL::VARCHAR AS up_token_id,
        NULL::VARCHAR AS down_token_id
    FROM book_objects b CROSS JOIN tokens t
    WHERE COALESCE(json_array_length(b.bids), 0) = 0
      AND COALESCE(json_array_length(b.asks), 0) = 0
),
pc_unnested AS (
    SELECT
        ts,
        COALESCE(TRY_CAST(obj->>'timestamp' AS UBIGINT), 0::UBIGINT) AS server_ts,
        (frame_id * 8 + sub_idx * 2)::UINTEGER AS base_frame_id,
        obj->>'asset_id' AS parent_asset_id,
        UNNEST(CAST(obj->'price_changes' AS JSON[])) AS pc
    FROM unwrapped_objects
    WHERE obj_event_type = 'price_change'
      AND json_type(obj->'price_changes') = 'ARRAY'
),
pc_flat AS MATERIALIZED (
    SELECT
        p.ts,
        p.server_ts,
        p.base_frame_id,
        (COALESCE(p.pc->>'asset_id', p.parent_asset_id) = t.up_tok) AS is_up,
        (p.pc->>'side' IN ('BUY', 'buy', 'BID', 'bid')) AS is_bid,
        TRY_CAST(p.pc->>'price' AS DOUBLE) AS price_d,
        TRY_CAST(p.pc->>'size' AS DOUBLE) AS size_d,
        TRY_CAST(p.pc->>'best_bid' AS DOUBLE) AS best_bid_d,
        TRY_CAST(p.pc->>'best_ask' AS DOUBLE) AS best_ask_d
    FROM pc_unnested p CROSS JOIN tokens t
),
price_change_rows AS (
    SELECT
        ts,
        server_ts,
        base_frame_id AS frame_id,
        2::UTINYINT AS event_code,
        is_up,
        is_bid,
        CAST(LEAST(10000, GREATEST(0, ROUND(price_d * 10000.0))) AS USMALLINT) AS tick,
        size_d AS size,
        NULL::VARCHAR AS up_token_id,
        NULL::VARCHAR AS down_token_id
    FROM pc_flat
    WHERE price_d > 0.0
),
bbo_hint_rows AS (
    SELECT DISTINCT
        ts,
        server_ts,
        (base_frame_id + 1)::UINTEGER AS frame_id,
        4::UTINYINT AS event_code,
        is_up,
        true AS is_bid,
        CAST(LEAST(10000, GREATEST(1, ROUND(best_bid_d * 10000.0))) AS USMALLINT) AS tick,
        0.0::DOUBLE AS size,
        NULL::VARCHAR AS up_token_id,
        NULL::VARCHAR AS down_token_id
    FROM pc_flat
    WHERE best_bid_d > 0.0 AND best_bid_d <= 1.0
    UNION ALL
    SELECT DISTINCT
        ts,
        server_ts,
        (base_frame_id + 1)::UINTEGER AS frame_id,
        4::UTINYINT AS event_code,
        is_up,
        false AS is_bid,
        CAST(LEAST(10000, GREATEST(1, ROUND(best_ask_d * 10000.0))) AS USMALLINT) AS tick,
        0.0::DOUBLE AS size,
        NULL::VARCHAR AS up_token_id,
        NULL::VARCHAR AS down_token_id
    FROM pc_flat
    WHERE best_ask_d > 0.0 AND best_ask_d <= 1.0
    UNION ALL
    SELECT
        bba.ts,
        COALESCE(TRY_CAST(bba.obj->>'timestamp' AS UBIGINT), 0::UBIGINT) AS server_ts,
        (bba.frame_id * 8 + bba.sub_idx * 2)::UINTEGER AS frame_id,
        4::UTINYINT AS event_code,
        (bba.obj->>'asset_id' = t.up_tok) AS is_up,
        true AS is_bid,
        CAST(LEAST(10000, GREATEST(1, ROUND(CAST(bba.obj->>'best_bid' AS DOUBLE) * 10000.0))) AS USMALLINT) AS tick,
        0.0::DOUBLE AS size,
        NULL::VARCHAR AS up_token_id,
        NULL::VARCHAR AS down_token_id
    FROM unwrapped_objects bba CROSS JOIN tokens t
    WHERE bba.obj_event_type = 'best_bid_ask'
      AND TRY_CAST(bba.obj->>'best_bid' AS DOUBLE) > 0.0 AND TRY_CAST(bba.obj->>'best_bid' AS DOUBLE) <= 1.0
    UNION ALL
    SELECT
        bba.ts,
        COALESCE(TRY_CAST(bba.obj->>'timestamp' AS UBIGINT), 0::UBIGINT) AS server_ts,
        (bba.frame_id * 8 + bba.sub_idx * 2)::UINTEGER AS frame_id,
        4::UTINYINT AS event_code,
        (bba.obj->>'asset_id' = t.up_tok) AS is_up,
        false AS is_bid,
        CAST(LEAST(10000, GREATEST(1, ROUND(CAST(bba.obj->>'best_ask' AS DOUBLE) * 10000.0))) AS USMALLINT) AS tick,
        0.0::DOUBLE AS size,
        NULL::VARCHAR AS up_token_id,
        NULL::VARCHAR AS down_token_id
    FROM unwrapped_objects bba CROSS JOIN tokens t
    WHERE bba.obj_event_type = 'best_bid_ask'
      AND TRY_CAST(bba.obj->>'best_ask' AS DOUBLE) > 0.0 AND TRY_CAST(bba.obj->>'best_ask' AS DOUBLE) <= 1.0
),
trade_rows AS (
    SELECT
        u.ts,
        COALESCE(TRY_CAST(u.obj->>'timestamp' AS UBIGINT), 0::UBIGINT) AS server_ts,
        (u.frame_id * 8 + u.sub_idx * 2)::UINTEGER AS frame_id,
        3::UTINYINT AS event_code,
        (u.obj->>'asset_id' = t.up_tok) AS is_up,
        (u.obj->>'side' IN ('BUY', 'buy', 'BID', 'bid')) AS is_bid,
        CAST(LEAST(10000, GREATEST(0, ROUND(CAST(u.obj->>'price' AS DOUBLE) * 10000.0))) AS USMALLINT) AS tick,
        TRY_CAST(u.obj->>'size' AS DOUBLE) AS size,
        NULL::VARCHAR AS up_token_id,
        NULL::VARCHAR AS down_token_id
    FROM unwrapped_objects u CROSS JOIN tokens t
    WHERE u.obj_event_type = 'last_trade_price'
      AND TRY_CAST(u.obj->>'price' AS DOUBLE) > 0.0
)
SELECT * FROM (
    SELECT * FROM discovered_rows
    UNION ALL SELECT * FROM price_to_beat_rows
    UNION ALL SELECT * FROM book_rows
    UNION ALL SELECT * FROM price_change_rows
    UNION ALL SELECT * FROM bbo_hint_rows
    UNION ALL SELECT * FROM trade_rows
)
ORDER BY ts ASC, frame_id ASC
EOF
}

get_convert_query() {
    local stream_type="$1"
    local input_expr="$2"

    case "$stream_type" in
        "binance-spot-bookticker")
            cat <<EOF
SELECT
    CAST(json->>'u' AS UBIGINT) AS update_id,
    json->>'s' AS symbol,
    CAST(json->>'b' AS DOUBLE) AS best_bid_price,
    CAST(json->>'B' AS DOUBLE) AS best_bid_qty,
    CAST(json->>'a' AS DOUBLE) AS best_ask_price,
    CAST(json->>'A' AS DOUBLE) AS best_ask_qty
FROM read_json_objects($input_expr, format='newline_delimited', maximum_object_size=67108864)
QUALIFY row_number() OVER (PARTITION BY CAST(json->>'u' AS UBIGINT) ORDER BY CAST(json->>'u' AS UBIGINT) ASC) = 1
ORDER BY update_id ASC
EOF
            ;;
        "binance-futures-bookticker")
            cat <<EOF
SELECT
    CAST(json->>'E' AS UBIGINT) AS event_time,
    CAST(json->>'T' AS UBIGINT) AS transaction_time,
    CAST(json->>'u' AS UBIGINT) AS update_id,
    json->>'s' AS symbol,
    CAST(json->>'b' AS DOUBLE) AS best_bid_price,
    CAST(json->>'B' AS DOUBLE) AS best_bid_qty,
    CAST(json->>'a' AS DOUBLE) AS best_ask_price,
    CAST(json->>'A' AS DOUBLE) AS best_ask_qty
FROM read_json_objects($input_expr, format='newline_delimited', maximum_object_size=67108864)
QUALIFY row_number() OVER (PARTITION BY CAST(json->>'u' AS UBIGINT) ORDER BY CAST(json->>'E' AS UBIGINT) ASC) = 1
ORDER BY event_time ASC, update_id ASC
EOF
            ;;
        "polymarket-price-crypto")
            cat <<EOF
WITH raw_data AS (
    SELECT ts, payload
    FROM read_json($input_expr, columns={'ts': 'UBIGINT', 'payload': 'JSON'}, format='newline_delimited', maximum_object_size=67108864)
),
expanded AS (
    SELECT
        ts,
        CAST(payload->>'seq' AS UBIGINT) AS seq,
        payload->'payload'->>'symbol' AS symbol,
        payload->'payload'->>'source' AS source,
        CAST(payload->'payload'->>'value' AS DOUBLE) AS price,
        payload->'payload'->>'full_accuracy_value' AS full_accuracy_price,
        CAST(payload->'payload'->>'timestamp' AS UBIGINT) AS price_timestamp
    FROM raw_data
    WHERE payload->>'snapshot' IS NULL OR payload->>'snapshot' != 'true'

    UNION ALL

    SELECT
        ts,
        CAST(payload->>'seq' AS UBIGINT) AS seq,
        payload->'payload'->>'symbol' AS symbol,
        payload->'payload'->>'source' AS source,
        CAST(d->>'value' AS DOUBLE) AS price,
        d->>'full_accuracy_value' AS full_accuracy_price,
        CAST(d->>'timestamp' AS UBIGINT) AS price_timestamp
    FROM (
        SELECT ts, payload, UNNEST(CAST(payload->'payload'->'data' AS JSON[])) AS d
        FROM raw_data
        WHERE payload->>'snapshot' = 'true'
    )
)
SELECT ts, seq, symbol, source, price, full_accuracy_price, price_timestamp
FROM expanded
QUALIFY row_number() OVER (
    PARTITION BY symbol, source, price_timestamp
    ORDER BY ts ASC
) = 1
ORDER BY ts ASC, price_timestamp ASC
EOF
            ;;
        "polymarket-price-twap")
            cat <<EOF
WITH raw_data AS (
    SELECT ts, payload
    FROM read_json($input_expr, columns={'ts': 'UBIGINT', 'payload': 'JSON'}, format='newline_delimited', maximum_object_size=67108864)
),
expanded AS (
    SELECT
        ts,
        CAST(payload->>'seq' AS UBIGINT) AS seq,
        payload->'payload'->>'symbol' AS symbol,
        payload->'payload'->>'source' AS source,
        CAST(payload->'payload'->>'value' AS DOUBLE) AS twap_price,
        payload->'payload'->>'full_accuracy_value' AS full_accuracy_twap_price,
        CAST(payload->'payload'->>'window_seconds' AS INT) AS window_seconds,
        CAST(payload->'payload'->>'timestamp' AS UBIGINT) AS twap_timestamp
    FROM raw_data
    WHERE payload->>'snapshot' IS NULL OR payload->>'snapshot' != 'true'

    UNION ALL

    SELECT
        ts,
        CAST(payload->>'seq' AS UBIGINT) AS seq,
        payload->'payload'->>'symbol' AS symbol,
        payload->'payload'->>'source' AS source,
        CAST(d->>'value' AS DOUBLE) AS twap_price,
        d->>'full_accuracy_value' AS full_accuracy_twap_price,
        CAST(payload->'payload'->>'window_seconds' AS INT) AS window_seconds,
        CAST(d->>'timestamp' AS UBIGINT) AS twap_timestamp
    FROM (
        SELECT ts, payload, UNNEST(CAST(payload->'payload'->'data' AS JSON[])) AS d
        FROM raw_data
        WHERE payload->>'snapshot' = 'true'
    )
)
SELECT ts, seq, symbol, source, twap_price, full_accuracy_twap_price, window_seconds, twap_timestamp
FROM expanded
QUALIFY row_number() OVER (
    PARTITION BY symbol, source, window_seconds, twap_timestamp
    ORDER BY ts ASC
) = 1
ORDER BY ts ASC, twap_timestamp ASC
EOF
            ;;
        "polymarket-clob-market")
            local raw_src
            raw_src=$(cat <<EOF
    SELECT
        row_number() OVER (ORDER BY ts ASC, orig_row_num ASC) AS frame_id,
        ts,
        event_type,
        payload
    FROM (
        SELECT
            orig_row_num,
            ts,
            event_type,
            payload,
            LAG(ts) OVER (
                PARTITION BY event_type, md5(CAST(payload AS VARCHAR))
                ORDER BY ts ASC, orig_row_num ASC
            ) AS prev_dup_ts
        FROM (
            SELECT
                row_number() OVER () AS orig_row_num,
                ts,
                COALESCE(payload->>'event_type', type) AS event_type,
                payload
            FROM read_json($input_expr, columns={'ts': 'UBIGINT', 'type': 'VARCHAR', 'payload': 'JSON'}, format='newline_delimited', maximum_object_size=67108864)
        )
    )
    WHERE event_type IN ('market_discovered', 'price_to_beat_confirmed')
       OR prev_dup_ts IS NULL
       OR (CAST(ts AS BIGINT) - CAST(prev_dup_ts AS BIGINT)) > 2000
EOF
)
            get_typed_clob_select_query "$raw_src"
            ;;
        "polymarket-order-latency")
            cat <<EOF
SELECT
    timestampMs,
    category,
    source,
    instanceId,
    timeframe,
    tauMs,
    appSignMs,
    httpTransitMs,
    totalRttMs,
    wsAckMs,
    wsMarketLagMs,
    success,
    outcome
FROM read_json($input_expr, columns={
    'timestampMs': 'UBIGINT',
    'category': 'VARCHAR',
    'source': 'VARCHAR',
    'instanceId': 'VARCHAR',
    'timeframe': 'VARCHAR',
    'tauMs': 'BIGINT',
    'appSignMs': 'DOUBLE',
    'httpTransitMs': 'DOUBLE',
    'totalRttMs': 'DOUBLE',
    'wsAckMs': 'DOUBLE',
    'wsMarketLagMs': 'BIGINT',
    'success': 'BOOLEAN',
    'outcome': 'VARCHAR'
}, format='newline_delimited', maximum_object_size=67108864)
QUALIFY row_number() OVER (
    PARTITION BY timestampMs, category, source, instanceId
    ORDER BY totalRttMs ASC
) = 1
ORDER BY timestampMs ASC
EOF
            ;;
        *)
            cat <<EOF
SELECT
    ts,
    payload
FROM read_json($input_expr, columns={'ts': 'UBIGINT', 'payload': 'JSON'}, format='newline_delimited', maximum_object_size=67108864)
ORDER BY ts ASC
EOF
            ;;
    esac
}

log_info "================================================================="
log_info " Polymarket Data Collector - DuckDB Parquet Converter (Linux)"
echo -e "${COLOR_WHITE} Target Directory : ${TARGET_DIR_RESOLVED}${COLOR_RESET}"
if [ -n "$DATE_FILTER" ]; then
    log_warn " Date Filter      : $DATE_FILTER"
fi
if [ -n "$STREAM_FILTER" ]; then
    log_warn " Stream Filter    : $STREAM_FILTER"
fi
echo -e "${COLOR_WHITE} Search Filter    : ${FILE_FILTER}${COLOR_RESET}"
echo -e "${COLOR_WHITE} Compression      : ${COMPRESSION}${COLOR_RESET}"
echo -e "${COLOR_WHITE} Memory Limit     : ${MEMORY_LIMIT} (per worker)${COLOR_RESET}"
echo -e "${COLOR_WHITE} Threads          : ${THREADS} (per worker)${COLOR_RESET}"
echo -e "${COLOR_WHITE} Parallel Jobs    : ${JOBS}${COLOR_RESET}"
if [ "$DRY_RUN" = true ]; then
    log_warn " Mode             : DRY-RUN (No files will be converted or deleted)"
elif [ "$KEEP_ORIGINAL" = true ]; then
    log_info " Mode             : CONVERT AND KEEP ORIGINALS"
else
    log_success " Mode             : CONVERT AND DELETE VERIFIED ORIGINALS"
fi
log_info "================================================================="

log_info "[1/3] Scanning for matching archives in $TARGET_DIR_RESOLVED..."

TEMP_FILE_LIST=$(mktemp /tmp/parquet_convert_files_XXXXXX.txt)
JOB_WORK_DIR=$(mktemp -d /tmp/parquet_convert_jobs_XXXXXX)

if [ -z "$TEMP_DIR" ]; then
    DUCKDB_TEMP_DIR="/var/tmp/polymarket-parquet-convert-$$"
    CLEANUP_TEMP_DIR=true
else
    DUCKDB_TEMP_DIR="$TEMP_DIR"
    CLEANUP_TEMP_DIR=false
fi
mkdir -p "$DUCKDB_TEMP_DIR"

cleanup() {
    rm -f "$TEMP_FILE_LIST"
    rm -rf "$JOB_WORK_DIR"
    if [ "$CLEANUP_TEMP_DIR" = true ] && [ -d "$DUCKDB_TEMP_DIR" ]; then
        rm -rf "$DUCKDB_TEMP_DIR"
    fi
}
trap cleanup EXIT

# Scan files and group multi-part Blue/Green archives (optional .i-<hex> instance suffix) by canonical .parquet target
python3 - << EOF > "$TEMP_FILE_LIST"
import collections, fnmatch, os, re, sys

target = "$TARGET_DIR_RESOLVED"
date_filter = "$DATE_FILTER"
stream_filter = "$STREAM_FILTER".lower()
file_filter = "$FILE_FILTER"

date_dir_re = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")
instance_suffix_re = re.compile(r"\.i-[0-9a-f]+$")

def canonical_parquet_path(full_path: str) -> str:
    for ext in (".jsonl.zst", ".jsonl", ".zst"):
        if full_path.endswith(ext):
            stem = full_path[:-len(ext)]
            break
    else:
        stem = full_path
    stem = instance_suffix_re.sub("", stem)
    return stem + ".parquet"

groups = collections.defaultdict(list)
for root, dirs, files in os.walk(target):
    dirs[:] = sorted(
        d for d in dirs
        if d != ".duckdb_tmp" and (not date_filter or not date_dir_re.fullmatch(d) or d == date_filter)
    )
    for f in files:
        if fnmatch.fnmatch(f, file_filter):
            full = os.path.join(root, f)
            if date_filter and (date_filter not in f and date_filter not in full):
                continue
            if stream_filter and (stream_filter not in full.lower()):
                continue
            dest = canonical_parquet_path(full)
            groups[dest].append((full, os.path.getsize(full)))

ordered = sorted(
    groups.items(),
    key=lambda kv: (-sum(sz for _, sz in kv[1]), kv[0])
)
for dest, raw_parts in ordered:
    parts = sorted(raw_parts, key=lambda item: item[0])
    total_size = sum(sz for _, sz in parts)
    joined_paths = "|".join(p for p, _ in parts)
    sys.stdout.write(f"{dest}\t{total_size}\t{len(parts)}\t{joined_paths}\n")
EOF

TOTAL_ARCHIVES=$(wc -l < "$TEMP_FILE_LIST" | tr -d ' ')
if [ "$TOTAL_ARCHIVES" -eq 0 ]; then
    log_warn "No matching archives found in '$TARGET_DIR_RESOLVED'."
    exit 0
fi

TOTAL_INPUT_BYTES=$(awk -F'\t' '{sum += $2} END {print sum}' "$TEMP_FILE_LIST")
TOTAL_INPUT_FILES=$(awk -F'\t' '{sum += $3} END {print sum}' "$TEMP_FILE_LIST")
TOTAL_INPUT_MB=$(awk -v b="$TOTAL_INPUT_BYTES" 'BEGIN { printf "%.2f", b / (1024*1024) }')
TOTAL_INPUT_GB=$(awk -v b="$TOTAL_INPUT_BYTES" 'BEGIN { printf "%.2f", b / (1024*1024*1024) }')

log_success "      Discovered $TOTAL_ARCHIVES canonical dataset(s) across $TOTAL_INPUT_FILES archive file(s) (Total: $TOTAL_INPUT_MB MB / $TOTAL_INPUT_GB GB)."

log_info "[2/3] Converting archives to Parquet (DuckDB)..."

START_TIME=$(date +%s)

process_dataset() {
    local idx="$1"
    local dest_path="$2"
    local src_size="$3"
    local part_count="$4"
    local joined_paths="$5"
    local res_file="${JOB_WORK_DIR}/res_${idx}"

    local -a part_paths=()
    IFS='|' read -r -a part_paths <<< "$joined_paths"
    local first_src="${part_paths[0]}"
    local rel_dest="${dest_path#"${TARGET_DIR_RESOLVED}/"}"
    local size_mb
    size_mb=$(awk -v b="$src_size" 'BEGIN { printf "%.2f", b / (1024*1024) }')
    local part_label=""
    if [ "$part_count" -gt 1 ]; then
        part_label=" [merging ${part_count} parts]"
    fi

    local stream_type
    stream_type=$(get_stream_type "$first_src")
    if [ -z "$stream_type" ]; then
        log_warn "  [$idx/$TOTAL_ARCHIVES] [WARN] Skipping unknown stream type: $rel_dest ($size_mb MB)"
        printf "SKIP\t0\n" > "$res_file"
        return 0
    fi

    if [ -f "$dest_path" ] && [ "$FORCE" = false ]; then
        local dest_size
        dest_size=$(stat -c%s "$dest_path" 2>/dev/null || stat -f%z "$dest_path" 2>/dev/null || echo 0)
        if [ "$dest_size" -gt 0 ]; then
            local dest_mb
            dest_mb=$(awk -v b="$dest_size" 'BEGIN { printf "%.2f", b / (1024*1024) }')
            echo -e "${COLOR_GRAY}  [$idx/$TOTAL_ARCHIVES] [SKIP] $rel_dest (Parquet already exists: $dest_mb MB)${COLOR_RESET}"
            printf "SKIP\t0\n" > "$res_file"
            return 0
        fi
    fi

    if [ "$DRY_RUN" = true ]; then
        log_warn "  [$idx/$TOTAL_ARCHIVES] [DRY-RUN] Would convert [$stream_type]${part_label} ($size_mb MB) -> $rel_dest"
        printf "OK\t0\n" > "$res_file"
        return 0
    fi

    mkdir -p "$(dirname "$dest_path")"
    local temp_parquet_path="${dest_path}.tmp.${idx}.parquet"
    rm -f "$temp_parquet_path"

    local input_sql_expr escaped p p_idx
    if [ "$part_count" -eq 1 ]; then
        escaped="${first_src//\'/\'\'}"
        input_sql_expr="'${escaped}'"
    else
        input_sql_expr="["
        for p_idx in "${!part_paths[@]}"; do
            p="${part_paths[$p_idx]}"
            escaped="${p//\'/\'\'}"
            if [ "$p_idx" -gt 0 ]; then
                input_sql_expr+=", "
            fi
            input_sql_expr+="'${escaped}'"
        done
        input_sql_expr+="]"
    fi

    local select_query
    select_query=$(get_convert_query "$stream_type" "$input_sql_expr")

    local effective_threads="$THREADS"
    local effective_row_group_size=50000
    if [ "$stream_type" = "polymarket-clob-market" ] || [ "$stream_type" = "binance-spot-bookticker" ] || [ "$stream_type" = "binance-futures-bookticker" ]; then
        effective_row_group_size=100000
    fi

    local job_sql_file="${JOB_WORK_DIR}/sql_${idx}.sql"
    local job_err_file="${JOB_WORK_DIR}/err_${idx}.log"
    local job_duckdb_tmp="${DUCKDB_TEMP_DIR}/job_${idx}"
    mkdir -p "$job_duckdb_tmp"

    cat << EOF > "$job_sql_file"
SET max_memory = '$MEMORY_LIMIT';
SET temp_directory = '$job_duckdb_tmp';
SET threads = $effective_threads;
SET preserve_insertion_order = true;

COPY (
$select_query
) TO '$temp_parquet_path' (FORMAT PARQUET, COMPRESSION $COMPRESSION, ROW_GROUP_SIZE $effective_row_group_size);
EOF

    if ! "$DUCKDB_PATH" -c ".read '$job_sql_file'" >/dev/null 2>"$job_err_file"; then
        echo -e "${COLOR_WHITE}  [$idx/$TOTAL_ARCHIVES] [$stream_type]${part_label} $rel_dest ($size_mb MB)...${COLOR_RED} FAILED (DuckDB error)${COLOR_RESET}"
        if [ -s "$job_err_file" ]; then
            sed "s/^/      [duckdb #$idx] /" "$job_err_file" >&2
        fi
        rm -rf "$job_duckdb_tmp" "$job_sql_file" "$job_err_file" "$temp_parquet_path"
        printf "FAIL\t0\n" > "$res_file"
        return 0
    fi
    rm -rf "$job_duckdb_tmp" "$job_sql_file" "$job_err_file"

    if [ ! -f "$temp_parquet_path" ]; then
        echo -e "${COLOR_WHITE}  [$idx/$TOTAL_ARCHIVES] [$stream_type]${part_label} $rel_dest ($size_mb MB)...${COLOR_RED} FAILED (Output file missing)${COLOR_RESET}"
        printf "FAIL\t0\n" > "$res_file"
        return 0
    fi

    local temp_size
    temp_size=$(stat -c%s "$temp_parquet_path" 2>/dev/null || stat -f%z "$temp_parquet_path" 2>/dev/null || echo 0)
    if [ "$temp_size" -le 0 ]; then
        echo -e "${COLOR_WHITE}  [$idx/$TOTAL_ARCHIVES] [$stream_type]${part_label} $rel_dest ($size_mb MB)...${COLOR_RED} FAILED (Output file is empty)${COLOR_RESET}"
        rm -f "$temp_parquet_path"
        printf "FAIL\t0\n" > "$res_file"
        return 0
    fi

    if ! "$DUCKDB_PATH" -no-stdin -c "SELECT count(*) FROM read_parquet('$temp_parquet_path');" >/dev/null 2>&1; then
        echo -e "${COLOR_WHITE}  [$idx/$TOTAL_ARCHIVES] [$stream_type]${part_label} $rel_dest ($size_mb MB)...${COLOR_RED} FAILED (Parquet integrity verification failed)${COLOR_RESET}"
        rm -f "$temp_parquet_path"
        printf "FAIL\t0\n" > "$res_file"
        return 0
    fi

    mv "$temp_parquet_path" "$dest_path"
    local final_size final_mb
    final_size=$(stat -c%s "$dest_path" 2>/dev/null || stat -f%z "$dest_path" 2>/dev/null || echo 0)
    final_mb=$(awk -v b="$final_size" 'BEGIN { printf "%.2f", b / (1024*1024) }')

    if [ "$KEEP_ORIGINAL" = false ]; then
        rm -f "${part_paths[@]}"
        echo -e "${COLOR_WHITE}  [$idx/$TOTAL_ARCHIVES] [$stream_type]${part_label} $rel_dest ($size_mb MB)...${COLOR_GREEN} OK ($final_mb MB, ${part_count} archive(s) deleted)${COLOR_RESET}"
    else
        echo -e "${COLOR_WHITE}  [$idx/$TOTAL_ARCHIVES] [$stream_type]${part_label} $rel_dest ($size_mb MB)...${COLOR_GREEN} OK ($final_mb MB, ${part_count} archive(s) kept)${COLOR_RESET}"
    fi
    printf "OK\t%s\n" "$final_size" > "$res_file"
}

CURRENT_INDEX=0
while IFS=$'\t' read -r dest_path src_size part_count joined_paths; do
    [ -z "$dest_path" ] && continue
    CURRENT_INDEX=$(( CURRENT_INDEX + 1 ))
    if [ "$JOBS" -eq 1 ]; then
        process_dataset "$CURRENT_INDEX" "$dest_path" "$src_size" "$part_count" "$joined_paths"
    else
        while [ "$(jobs -rp | wc -l | tr -d ' ')" -ge "$JOBS" ]; do
            wait -n || true
        done
        process_dataset "$CURRENT_INDEX" "$dest_path" "$src_size" "$part_count" "$joined_paths" &
    fi
done < "$TEMP_FILE_LIST"

if [ "$JOBS" -gt 1 ]; then
    wait
fi

SUCCESS_COUNT=0
SKIPPED_COUNT=0
FAILED_COUNT=0
TOTAL_PARQUET_BYTES=0
for res_idx in $(seq 1 "$CURRENT_INDEX"); do
    res_file="${JOB_WORK_DIR}/res_${res_idx}"
    if [ ! -f "$res_file" ]; then
        FAILED_COUNT=$(( FAILED_COUNT + 1 ))
        continue
    fi
    IFS=$'\t' read -r r_status r_bytes < "$res_file"
    case "$r_status" in
        OK)
            SUCCESS_COUNT=$(( SUCCESS_COUNT + 1 ))
            TOTAL_PARQUET_BYTES=$(( TOTAL_PARQUET_BYTES + ${r_bytes:-0} ))
            ;;
        SKIP)
            SKIPPED_COUNT=$(( SKIPPED_COUNT + 1 ))
            ;;
        *)
            FAILED_COUNT=$(( FAILED_COUNT + 1 ))
            ;;
    esac
done

END_TIME=$(date +%s)
ELAPSED_TOTAL=$(( END_TIME - START_TIME ))
ELAPSED_HOURS=$(( ELAPSED_TOTAL / 3600 ))
ELAPSED_MIN=$(( (ELAPSED_TOTAL % 3600) / 60 ))
ELAPSED_SEC=$(( ELAPSED_TOTAL % 60 ))
ELAPSED_FMT=$(printf "%02d:%02d:%02d" "$ELAPSED_HOURS" "$ELAPSED_MIN" "$ELAPSED_SEC")

log_info "[3/3] Conversion Summary"
log_info "================================================================="
echo -e "${COLOR_WHITE} Total Archives Discovered : ${TOTAL_ARCHIVES}${COLOR_RESET}"
if [ "$SUCCESS_COUNT" -gt 0 ]; then
    log_success " Successfully Converted    : ${SUCCESS_COUNT}"
else
    echo -e "${COLOR_WHITE} Successfully Converted    : 0${COLOR_RESET}"
fi
if [ "$SKIPPED_COUNT" -gt 0 ]; then
    echo -e "${COLOR_GRAY} Skipped (Already Present) : ${SKIPPED_COUNT}${COLOR_RESET}"
fi
if [ "$FAILED_COUNT" -gt 0 ]; then
    log_error " Failed Conversions        : ${FAILED_COUNT}"
else
    echo -e "${COLOR_WHITE} Failed Conversions        : 0${COLOR_RESET}"
fi
echo -e "${COLOR_WHITE} Total Input Archive Size  : ${TOTAL_INPUT_MB} MB (${TOTAL_INPUT_GB} GB)${COLOR_RESET}"
if [ "$DRY_RUN" = false ]; then
    TOTAL_PARQUET_MB=$(awk -v b="$TOTAL_PARQUET_BYTES" 'BEGIN { printf "%.2f", b / (1024*1024) }')
    TOTAL_PARQUET_GB=$(awk -v b="$TOTAL_PARQUET_BYTES" 'BEGIN { printf "%.2f", b / (1024*1024*1024) }')
    log_success " Total Output Parquet Size : ${TOTAL_PARQUET_MB} MB (${TOTAL_PARQUET_GB} GB)"
    if [ "$TOTAL_INPUT_BYTES" -gt 0 ] && [ "$TOTAL_PARQUET_BYTES" -gt 0 ]; then
        SAVINGS=$(awk -v inb="$TOTAL_INPUT_BYTES" -v outb="$TOTAL_PARQUET_BYTES" 'BEGIN { printf "%.1f", (inb - outb) / inb * 100 }')
        log_success " Net Space Savings         : ${SAVINGS} %"
    fi
fi
echo -e "${COLOR_WHITE} Elapsed Time              : ${ELAPSED_FMT}${COLOR_RESET}"
log_info "================================================================="

if [ "$FAILED_COUNT" -gt 0 ]; then
    exit 1
fi
exit 0
