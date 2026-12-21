#!/usr/bin/env bash
# ==============================================================================
# download-collector-data.sh
#
# Downloads pre-converted Apache Parquet (.parquet) market data archives from
# the AWS S3 Data Bucket (s3://<DataBucket>/parquet/) directly to local disk
# using `aws s3 sync`, preserving the identical collector directory structure.
# Pass --raw to download raw .jsonl.zst archives from s3://<DataBucket>/raw/.
# ==============================================================================
set -euo pipefail

COLOR_RESET="\033[0m"
COLOR_CYAN="\033[1;36m"
COLOR_GREEN="\033[1;32m"
COLOR_YELLOW="\033[1;33m"
COLOR_RED="\033[1;31m"
COLOR_WHITE="\033[1;37m"

log_info()    { echo -e "${COLOR_CYAN}$*${COLOR_RESET}"; }
log_success() { echo -e "${COLOR_GREEN}$*${COLOR_RESET}"; }
log_warn()    { echo -e "${COLOR_YELLOW}$*${COLOR_RESET}"; }
log_error()   { echo -e "${COLOR_RED}$*${COLOR_RESET}" >&2; }

usage() {
    cat << EOF
Usage:
  $(basename "$0") -d <YYYY-MM-DD> [options]

Options:
  -d, --date <YYYY-MM-DD>       Target UTC date (e.g. 2026-12-20; defaults to yesterday UTC).
  -s, --stream <pattern>        Optional substring filter by stream, exchange, or symbol
                                (e.g. 'bookTicker', 'price_crypto', 'btc-updown', 'order_latency').
  -o, --destination-dir <path>  Local root directory for collector data
                                (Default: /data/polymarket/collector).
  -b, --bucket <name>           S3 Data Bucket override (auto-resolved from polymarket-bot-base if omitted).
      --base-stack <name>       CloudFormation base stack name (Default: polymarket-bot-base).
      --aws-region <region>     AWS Region (Default: eu-west-2).
      --raw                     Download raw .jsonl.zst archives from s3://<bucket>/raw/ instead of parquet/.
  -n, --dry-run                 Preview matching S3 files without downloading.
  -h, --help                    Show this help message.

Examples:
  $(basename "$0") -d 2026-12-20
  $(basename "$0") -d 2026-12-20 -s btc-updown-5m
  $(basename "$0") -d 2026-12-20 --raw --dry-run
EOF
    exit "${1:-0}"
}

TARGET_DATE=""
STREAM_FILTER=""
DESTINATION_DIR="${COLLECTOR_DATA_DIR:-/data/polymarket/collector}"
DATA_BUCKET=""
BASE_STACK_NAME="polymarket-bot-base"
AWS_REGION="eu-west-2"
RAW_MODE="false"
DRY_RUN="false"

require_arg() {
    if [ "$#" -lt 2 ] || [ -z "$2" ]; then
        log_error "Missing value for option '$1'."
        usage 1
    fi
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        -d|--date) require_arg "$1" "${2:-}"; TARGET_DATE="$2"; shift 2 ;;
        -s|--stream) require_arg "$1" "${2:-}"; STREAM_FILTER="$2"; shift 2 ;;
        -o|--destination-dir) require_arg "$1" "${2:-}"; DESTINATION_DIR="$2"; shift 2 ;;
        -b|--bucket) require_arg "$1" "${2:-}"; DATA_BUCKET="$2"; shift 2 ;;
        --base-stack) require_arg "$1" "${2:-}"; BASE_STACK_NAME="$2"; shift 2 ;;
        --aws-region) require_arg "$1" "${2:-}"; AWS_REGION="$2"; shift 2 ;;
        --raw) RAW_MODE="true"; shift 1 ;;
        -n|--dry-run) DRY_RUN="true"; shift 1 ;;
        -h|--help) usage 0 ;;
        *) log_error "Unknown option: $1"; usage 1 ;;
    esac
done

for bin in aws jq; do
    if ! command -v "$bin" >/dev/null 2>&1; then
        log_error "Required command '$bin' is not installed or not in PATH."
        exit 1
    fi
done

if [ -z "$TARGET_DATE" ]; then
    TARGET_DATE=$(date -u -d "yesterday" +%Y-%m-%d)
fi
if ! [[ "$TARGET_DATE" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]; then
    log_error "Invalid --date '$TARGET_DATE' (expected YYYY-MM-DD)."
    exit 1
fi

if [ -z "$DATA_BUCKET" ]; then
    DATA_BUCKET=$(aws cloudformation describe-stacks \
        --region "$AWS_REGION" \
        --stack-name "$BASE_STACK_NAME" \
        --query "Stacks[0].Outputs[?OutputKey=='DataBucketName'].OutputValue" \
        --output text 2>/dev/null || true)
    if [ -z "$DATA_BUCKET" ] || [ "$DATA_BUCKET" = "None" ]; then
        log_error "Could not resolve DataBucketName from stack '${BASE_STACK_NAME}' in '${AWS_REGION}'. Pass --bucket explicitly."
        exit 1
    fi
fi

S3_PREFIX="parquet"
FILE_EXT=".parquet"
if [ "$RAW_MODE" = "true" ]; then
    S3_PREFIX="raw"
    FILE_EXT=".jsonl.zst"
fi

mkdir -p "$DESTINATION_DIR"

log_info "================================================================="
log_info " Polymarket Market Data S3 Downloader (${S3_PREFIX^^})"
echo -e "${COLOR_WHITE} Source Bucket    : s3://${DATA_BUCKET}/${S3_PREFIX}/ (${AWS_REGION})${COLOR_RESET}"
echo -e "${COLOR_WHITE} Target UTC Date  : ${TARGET_DATE}${COLOR_RESET}"
if [ -n "$STREAM_FILTER" ]; then
    echo -e "${COLOR_WHITE} Stream Filter    : *${STREAM_FILTER}*${COLOR_RESET}"
fi
echo -e "${COLOR_WHITE} Destination Dir  : ${DESTINATION_DIR}${COLOR_RESET}"
echo -e "${COLOR_WHITE} Dry-Run          : ${DRY_RUN}${COLOR_RESET}"
log_info "================================================================="

if [ "$RAW_MODE" = "false" ]; then
    MANIFEST_URI="s3://${DATA_BUCKET}/parquet/_manifests/parquet-${TARGET_DATE}.json"
    if MANIFEST_JSON=$(aws s3 cp "$MANIFEST_URI" - --region "$AWS_REGION" 2>/dev/null); then
        log_success "Verified nightly Parquet manifest for ${TARGET_DATE}:"
        echo "$MANIFEST_JSON" | jq '.'
    else
        log_warn "No Parquet completion manifest found yet at ${MANIFEST_URI}; proceeding with available files."
    fi
fi

INCLUDE_PATTERN="*${TARGET_DATE}*${FILE_EXT}"
if [ -n "$STREAM_FILTER" ]; then
    INCLUDE_PATTERN="*${STREAM_FILTER}*${TARGET_DATE}*${FILE_EXT}"
fi

SYNC_ARGS=(
    "s3://${DATA_BUCKET}/${S3_PREFIX}/"
    "${DESTINATION_DIR}/"
    "--region" "${AWS_REGION}"
    "--exclude" "*"
    "--include" "${INCLUDE_PATTERN}"
)
if [ -n "$STREAM_FILTER" ]; then
    SYNC_ARGS+=("--include" "*${TARGET_DATE}*${STREAM_FILTER}*${FILE_EXT}")
fi
SYNC_ARGS+=("--exclude" "_manifests/*" "--exclude" "_logs/*")
if [ "$DRY_RUN" = "true" ]; then
    SYNC_ARGS+=("--dryrun")
fi

aws s3 sync "${SYNC_ARGS[@]}"

if [ "$DRY_RUN" = "true" ]; then
    log_warn "Dry-run complete. No files were downloaded."
else
    log_success "S3 sync complete for ${TARGET_DATE} -> ${DESTINATION_DIR}."
fi
