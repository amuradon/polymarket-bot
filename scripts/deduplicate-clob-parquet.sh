#!/usr/bin/env bash
#
# deduplicate-clob-parquet.sh
#
# Atomically removes duplicate Polymarket CLOB WebSocket frames (caused by heterogeneous
# JSON whitespace formatting across PRIMARY/BACKUP legs) from converted CLOB Parquet files.
#
# Frame-level semantics:
#   - event_code IN (0, 5) (market_discovered/tick_size_change, price_to_beat_confirmed): always preserved untouched.
#   - event_code IN (1, 2, 3) and standalone event_code = 4 (frame_id % 2 = 0, best_bid_ask):
#     deduplicated by exact frame content signature within a 2000 ms arrival window, keeping
#     the earliest (ts, frame_id).
#   - Derived BBO hint rows (event_code = 4, frame_id % 2 = 1): preserved iff their parent
#     price_change frame (frame_id - 1) is preserved.
#

set -euo pipefail

usage() {
    cat <<EOF
Usage:
  $(basename "$0") [options]

Options:
  -f, --file <path>             Deduplicate a single CLOB Parquet file (repeatable).
  -l, --file-list <path>        Path to newline-delimited list of Parquet file paths.
  -n, --dry-run                 Report original vs deduplicated row counts without modifying files.
      --duckdb-path <path>      Path to DuckDB executable (Default: duckdb).
  -m, --memory-limit <limit>    DuckDB max memory limit (Default: 8GB).
      --threads <num>           DuckDB execution threads (Default: 4).
      --help                    Display this help message.
EOF
    exit "${1:-0}"
}

DUCKDB_PATH="duckdb"
MEMORY_LIMIT="8GB"
THREADS="4"
DRY_RUN=false
FILES=()

while [[ $# -gt 0 ]]; do
    case "$1" in
        -f|--file)
            FILES+=("$2")
            shift 2
            ;;
        -l|--file-list)
            while IFS= read -r line; do
                [ -z "$line" ] && continue
                FILES+=("$line")
            done < "$2"
            shift 2
            ;;
        -n|--dry-run)
            DRY_RUN=true
            shift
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
        --help)
            usage
            ;;
        *)
            echo "Unknown option: $1" >&2
            usage 1
            ;;
    esac
done

if [ "${#FILES[@]}" -eq 0 ]; then
    echo "Error: at least one --file or --file-list must be specified." >&2
    usage 1
fi

if ! command -v "$DUCKDB_PATH" >/dev/null 2>&1; then
    echo "Error: DuckDB CLI ('$DUCKDB_PATH') not found." >&2
    exit 1
fi

TEMP_SQL=$(mktemp /tmp/dedup_clob_parquet_XXXXXX.sql)
cleanup() {
    rm -f "$TEMP_SQL"
}
trap cleanup EXIT

build_dedup_cte() {
    local input_escaped="$1"
    cat <<EOF
WITH src AS (
    SELECT * FROM read_parquet('$input_escaped')
),
primary_frame_sigs AS (
    SELECT
        frame_id,
        event_code,
        MIN(ts) AS frame_ts,
        MIN(server_ts) AS server_ts,
        COUNT(*) AS row_cnt,
        BIT_XOR(hash(is_up, is_bid, tick, size)) AS content_xor,
        SUM(hash(is_up, is_bid, tick, size)::HUGEINT) AS content_sum
    FROM src
    WHERE event_code IN (1, 2, 3)
       OR (event_code = 4 AND (frame_id % 2) = 0)
    GROUP BY frame_id, event_code
),
dedup_primary AS (
    SELECT
        frame_id,
        event_code,
        frame_ts,
        LAG(frame_ts) OVER (
            PARTITION BY event_code, server_ts, row_cnt, content_xor, content_sum
            ORDER BY frame_ts ASC, frame_id ASC
        ) AS prev_ts
    FROM primary_frame_sigs
),
kept_primary AS (
    SELECT frame_id, event_code
    FROM dedup_primary
    WHERE prev_ts IS NULL
       OR (CAST(frame_ts AS BIGINT) - CAST(prev_ts AS BIGINT)) > 2000
),
kept_rows AS (
    SELECT s.*
    FROM src s
    WHERE s.event_code IN (0, 5)
       OR EXISTS (
            SELECT 1 FROM kept_primary kp
            WHERE kp.frame_id = s.frame_id AND kp.event_code = s.event_code
       )
       OR (
            s.event_code = 4
            AND (s.frame_id % 2) = 1
            AND EXISTS (
                SELECT 1 FROM kept_primary kp
                WHERE kp.event_code = 2 AND CAST(kp.frame_id AS BIGINT) = CAST(s.frame_id AS BIGINT) - 1
            )
       )
)
EOF
}

TOTAL="${#FILES[@]}"
PROCESSED=0
MODIFIED=0
FAILED=0

for idx in "${!FILES[@]}"; do
    src_path="${FILES[$idx]}"
    n=$((idx + 1))
    if [ ! -f "$src_path" ]; then
        echo "[$n/$TOTAL] [MISSING] $src_path" >&2
        FAILED=$((FAILED + 1))
        continue
    fi

    src_escaped="${src_path//\'/\'\'}"
    cte=$(build_dedup_cte "$src_escaped")

    if [ "$DRY_RUN" = true ]; then
        cat <<EOF > "$TEMP_SQL"
SET max_memory = '$MEMORY_LIMIT';
SET threads = $THREADS;
$cte
SELECT
    (SELECT COUNT(*) FROM src) AS orig_rows,
    (SELECT COUNT(*) FROM kept_rows) AS kept_rows,
    (SELECT COUNT(*) FROM src WHERE event_code = 3) AS orig_ec3,
    (SELECT COUNT(*) FROM kept_rows WHERE event_code = 3) AS kept_ec3;
EOF
        counts=$("$DUCKDB_PATH" -csv -noheader -c ".read '$TEMP_SQL'")
        echo "[$n/$TOTAL] [DRY-RUN] $(basename "$src_path"): orig,kept,orig_ec3,kept_ec3 = $counts"
        PROCESSED=$((PROCESSED + 1))
        continue
    fi

    tmp_path="${src_path}.dedup.tmp.parquet"
    tmp_escaped="${tmp_path//\'/\'\'}"
    rm -f "$tmp_path"

    cat <<EOF > "$TEMP_SQL"
SET max_memory = '$MEMORY_LIMIT';
SET threads = $THREADS;
SET preserve_insertion_order = true;
COPY (
$cte
SELECT * FROM kept_rows ORDER BY ts ASC, frame_id ASC
) TO '$tmp_escaped' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 100000);
EOF

    if ! "$DUCKDB_PATH" -c ".read '$TEMP_SQL'" >/dev/null 2>&1; then
        echo "[$n/$TOTAL] [FAIL] DuckDB error on $src_path" >&2
        rm -f "$tmp_path"
        FAILED=$((FAILED + 1))
        continue
    fi

    orig_and_new=$("$DUCKDB_PATH" -csv -noheader -c "SELECT (SELECT COUNT(*) FROM read_parquet('$src_escaped')), (SELECT COUNT(*) FROM read_parquet('$tmp_escaped')), (SELECT COUNT(*) FROM read_parquet('$tmp_escaped') WHERE event_code = 0);")
    IFS=',' read -r orig_cnt new_cnt ec0_cnt <<< "$orig_and_new"
    if [ -z "$new_cnt" ] || [ "$new_cnt" -le 0 ] || [ "$ec0_cnt" -lt 1 ]; then
        echo "[$n/$TOTAL] [FAIL] Integrity check failed on $src_path (orig=$orig_cnt new=$new_cnt ec0=$ec0_cnt)" >&2
        rm -f "$tmp_path"
        FAILED=$((FAILED + 1))
        continue
    fi

    mv "$tmp_path" "$src_path"
    removed=$((orig_cnt - new_cnt))
    echo "[$n/$TOTAL] [OK] $(basename "$src_path"): $orig_cnt -> $new_cnt rows (removed $removed)"
    PROCESSED=$((PROCESSED + 1))
    if [ "$removed" -gt 0 ]; then
        MODIFIED=$((MODIFIED + 1))
    fi
done

echo "Done: processed=$PROCESSED modified=$MODIFIED failed=$FAILED total=$TOTAL"
if [ "$FAILED" -gt 0 ]; then
    exit 1
fi
