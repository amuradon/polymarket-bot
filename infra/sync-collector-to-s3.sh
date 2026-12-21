#!/usr/bin/env bash
# ==============================================================================
# Continuous S3 Raw Collector Archive Sync (executed on CPU #0 at idle priority)
#
# Uploads closed/active .jsonl.zst market data archives from local NVMe EBS to
# s3://<DATA_BUCKET>/raw/<rel_path>.<INSTANCE_ID>.jsonl.zst via the free S3
# Gateway VPC Endpoint. Appending .<INSTANCE_ID> guarantees zero key collisions
# during overlapping Blue/Green EC2 stack rotations; the nightly DuckDB Parquet
# converter merges and deduplicates multi-part archives automatically.
#
# Usage:
#   sync-collector-to-s3.sh [--final] [--dry-run]
# ==============================================================================
set -euo pipefail

FINAL_MODE="false"
DRY_RUN="false"

while [[ $# -gt 0 ]]; do
    case "$1" in
        --final)
            FINAL_MODE="true"
            shift
            ;;
        --dry-run)
            DRY_RUN="true"
            shift
            ;;
        *)
            echo "Unknown argument: $1" >&2
            exit 1
            ;;
    esac
done

AWS_REGION="${AWS_REGION:-eu-west-2}"
DATA_BUCKET="${DATA_BUCKET:-${POLYMARKET_DATA_BUCKET:-}}"
COLLECTOR_DIR="${COLLECTOR_DIR:-/mnt/ebs/polymarket-bot/collector}"
LOCAL_RETENTION_MINUTES="${LOCAL_RETENTION_MINUTES:-1440}"

if [ -z "$DATA_BUCKET" ]; then
    echo "ERROR: DATA_BUCKET is not set." >&2
    exit 1
fi
if [ ! -d "$COLLECTOR_DIR" ]; then
    echo "Collector directory '$COLLECTOR_DIR' does not exist; nothing to sync."
    exit 0
fi

INSTANCE_ID="${INSTANCE_ID:-}"
if [ -z "$INSTANCE_ID" ]; then
    IMDS_TOKEN=$(curl -fsS --max-time 2 -X PUT "http://169.254.169.254/latest/api/token" \
        -H "X-aws-ec2-metadata-token-ttl-seconds: 21600" 2>/dev/null || true)
    if [ -n "$IMDS_TOKEN" ]; then
        INSTANCE_ID=$(curl -fsS --max-time 2 -H "X-aws-ec2-metadata-token: $IMDS_TOKEN" \
            http://169.254.169.254/latest/meta-data/instance-id 2>/dev/null || true)
    fi
fi
if [ -z "$INSTANCE_ID" ]; then
    echo "ERROR: Could not resolve EC2 instance-id via IMDSv2 and INSTANCE_ID is not set." >&2
    exit 1
fi

LOCK_FILE="/run/polymarket-s3-sync.lock"
if [ ! -w /run ]; then
    LOCK_FILE="/tmp/polymarket-s3-sync.lock"
fi

exec 9>"$LOCK_FILE"
if [ "$FINAL_MODE" = "true" ]; then
    flock -w 60 9
else
    if ! flock -n 9; then
        echo "Another sync-collector-to-s3.sh run is active; skipping periodic tick."
        exit 0
    fi
fi

python3 - "$COLLECTOR_DIR" "$DATA_BUCKET" "$AWS_REGION" "$INSTANCE_ID" "$FINAL_MODE" "$DRY_RUN" "$LOCAL_RETENTION_MINUTES" << 'PY'
import json
import os
import re
import subprocess
import sys
import time

collector_dir = os.path.abspath(sys.argv[1])
bucket = sys.argv[2]
region = sys.argv[3]
instance_id = sys.argv[4]
final_mode = sys.argv[5] == "true"
dry_run = sys.argv[6] == "true"
retention_sec = int(sys.argv[7]) * 60

instance_suffix_re = re.compile(r"\.i-[0-9a-f]+\.jsonl\.zst$")

def build_s3_key(rel_path: str) -> str:
    rel_posix = rel_path.replace("\\", "/")
    if instance_suffix_re.search(rel_posix):
        return f"raw/{rel_posix}"
    stem = rel_posix[:-len(".jsonl.zst")]
    return f"raw/{stem}.{instance_id}.jsonl.zst"

def list_remote_sizes() -> dict[str, int]:
    sizes: dict[str, int] = {}
    token = None
    while True:
        cmd = [
            "aws", "s3api", "list-objects-v2",
            "--region", region,
            "--bucket", bucket,
            "--prefix", "raw/",
            "--output", "json",
        ]
        if token:
            cmd.extend(["--continuation-token", token])
        proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
        payload = json.loads(proc.stdout or "{}")
        for obj in payload.get("Contents", []):
            sizes[obj["Key"]] = int(obj["Size"])
        if not payload.get("IsTruncated"):
            break
        token = payload.get("NextContinuationToken")
    return sizes

now = time.time()
remote_sizes = list_remote_sizes()
uploaded = 0
skipped = 0
pruned = 0
failed = 0

for root, dirs, files in os.walk(collector_dir):
    dirs.sort()
    for fname in sorted(files):
        if not fname.endswith(".jsonl.zst"):
            continue
        full_path = os.path.join(root, fname)
        try:
            st = os.stat(full_path)
        except FileNotFoundError:
            continue
        if st.st_size <= 0:
            continue

        rel_path = os.path.relpath(full_path, collector_dir)
        age_sec = max(0.0, now - st.st_mtime)

        # In periodic mode, skip actively written 5m/15m Polymarket market files (< 120s since last write)
        is_pm_market = "-updown-" in rel_path.replace("\\", "/")
        if not final_mode and is_pm_market and age_sec < 120.0:
            skipped += 1
            continue

        key = build_s3_key(rel_path)
        remote_size = remote_sizes.get(key)

        if remote_size is None or st.st_size > remote_size:
            if dry_run:
                print(f"[DRY-RUN] upload {rel_path} ({st.st_size} B) -> s3://{bucket}/{key}")
                uploaded += 1
            else:
                res = subprocess.run(
                    ["aws", "s3", "cp", full_path, f"s3://{bucket}/{key}", "--region", region, "--only-show-errors"],
                    capture_output=True, text=True
                )
                if res.returncode == 0:
                    uploaded += 1
                    remote_sizes[key] = st.st_size
                else:
                    failed += 1
                    print(f"ERROR uploading {rel_path}: {res.stderr.strip()}", file=sys.stderr)
                    continue
        else:
            skipped += 1

        # Prune closed local archives older than retention_sec once verified in S3 (never during --final)
        if not final_mode and age_sec >= retention_sec and remote_sizes.get(key, 0) >= st.st_size:
            if dry_run:
                print(f"[DRY-RUN] prune local {rel_path} (age={int(age_sec)}s, verified in S3)")
                pruned += 1
            else:
                try:
                    os.remove(full_path)
                    pruned += 1
                except OSError as exc:
                    print(f"WARN failed pruning {rel_path}: {exc}", file=sys.stderr)

print(f"sync-collector-to-s3 complete (mode={'final' if final_mode else 'periodic'}, instance={instance_id}): uploaded={uploaded}, skipped={skipped}, pruned={pruned}, failed={failed}")
if failed > 0:
    sys.exit(1)
PY
