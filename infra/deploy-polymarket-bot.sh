#!/bin/bash
set -euo pipefail
DEFAULT_AWS_REGION="eu-west-1"
AWS_REGION="${AWS_REGION:-$DEFAULT_AWS_REGION}"
DRAIN_TIMEOUT_SEC="${POLYMARKET_DRAIN_TIMEOUT_SEC:-960}"
FORCE_RESTART="${POLYMARKET_FORCE_RESTART:-false}"
S3_ARTIFACT_URI=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --drain-timeout-sec)
      if [[ $# -lt 2 ]]; then
        echo "Missing value for --drain-timeout-sec" >&2
        exit 1
      fi
      DRAIN_TIMEOUT_SEC="$2"
      shift 2
      ;;
    --force)
      FORCE_RESTART="true"
      shift 1
      ;;
    -*)
      echo "Unknown option: $1" >&2
      exit 1
      ;;
    *)
      if [ -z "$S3_ARTIFACT_URI" ]; then
        S3_ARTIFACT_URI="$1"
        shift 1
      else
        echo "Unknown argument: $1" >&2
        exit 1
      fi
      ;;
  esac
done

: "${S3_ARTIFACT_URI:?Usage: deploy-polymarket-bot.sh [--drain-timeout-sec N] [--force] s3://<bucket>/releases/bot-<version>.tar.gz}"
SERVICE_NAME="${POLYMARKET_SERVICE_NAME:-polymarket-bot}"
HEALTH_URL="${POLYMARKET_HEALTH_URL:-http://127.0.0.1:443/api/health}"
BASE_URL="${HEALTH_URL%/api/health}"
PREPARE_URL="${POLYMARKET_PREPARE_RESTART_URL:-$BASE_URL/api/deploy/prepare-restart}"
RESTART_STATUS_URL="${POLYMARKET_RESTART_STATUS_URL:-$BASE_URL/api/deploy/restart-status}"
CANCEL_RESTART_URL="${POLYMARKET_CANCEL_RESTART_URL:-$BASE_URL/api/deploy/cancel-restart}"
MAX_ATTEMPTS="${POLYMARKET_HEALTH_MAX_ATTEMPTS:-40}"
APP_DIR="${POLYMARKET_APP_DIR:-/opt/polymarket-bot}"
STAGING_DIR="${APP_DIR}.staging"
PREVIOUS_DIR="${APP_DIR}.previous"
FAILED_DIR="${APP_DIR}.failed"
TMP_ARCHIVE="/tmp/polymarket-bot-release.tar.gz"
LOG_FILE="${POLYMARKET_LOG_FILE:-/var/log/polymarket-bot/bot.log}"

if [ -x /usr/local/bin/mount-polymarket-ebs.sh ]; then
  /usr/local/bin/mount-polymarket-ebs.sh
fi

# 1. Pre-stage new release while existing service continues running uninterrupted
if [[ "$S3_ARTIFACT_URI" == s3://* ]]; then
  aws s3 cp "$S3_ARTIFACT_URI" "$TMP_ARCHIVE" --region "$AWS_REGION" --only-show-errors
else
  cp "$S3_ARTIFACT_URI" "$TMP_ARCHIVE"
fi
rm -rf "$STAGING_DIR"
mkdir -p "$STAGING_DIR"
tar -xzf "$TMP_ARCHIVE" -C "$STAGING_DIR"
rm -f "$TMP_ARCHIVE"
if [ ! -f "$STAGING_DIR/quarkus-run.jar" ]; then
  echo "ERROR: Staged archive '$S3_ARTIFACT_URI' does not contain quarkus-run.jar" >&2
  rm -rf "$STAGING_DIR"
  exit 1
fi
id -u polymarket >/dev/null 2>&1 && chown -R polymarket:polymarket "$STAGING_DIR" || true

# 2. Cooperative graceful drain handshake before stopping the active service
if systemctl is-active --quiet "$SERVICE_NAME"; then
  if [ "$FORCE_RESTART" = "true" ]; then
    echo "Force restart requested (--force); skipping cooperative drain handshake."
  elif curl -fsS -X POST --max-time 3 "$PREPARE_URL" >/dev/null 2>&1; then
    echo "Cooperative restart initiated at ${PREPARE_URL}; waiting up to ${DRAIN_TIMEOUT_SEC}s for WAITING_FOR_RESTART..."
    DRAIN_READY="false"
    for sec in $(seq 0 "$DRAIN_TIMEOUT_SEC"); do
      if R_STATUS=$(curl -fsS --max-time 2 "$RESTART_STATUS_URL" 2>/dev/null); then
        if echo "$R_STATUS" | jq -e '.readyForRestart == true' >/dev/null 2>&1; then
          DRAIN_READY="true"
          echo "All active strategies reported WAITING_FOR_RESTART (elapsed=${sec}s)."
          break
        fi
      fi
      sleep 1
    done
    if [ "$DRAIN_READY" != "true" ]; then
      echo "ERROR: Timed out after ${DRAIN_TIMEOUT_SEC}s waiting for safe restart; cancelling restart handshake!" >&2
      curl -fsS -X POST --max-time 3 "$CANCEL_RESTART_URL" >/dev/null 2>&1 || true
      rm -rf "$STAGING_DIR"
      exit 2
    fi
  else
    echo "Cooperative restart endpoint unavailable on running release; falling back to systemd stop."
  fi
fi

HAD_PREVIOUS="false"
if [ -f "$APP_DIR/quarkus-run.jar" ]; then
  HAD_PREVIOUS="true"
fi

# 3. Stop active service (persists runtime-state.json + flushes .jsonl.zst) and perform <1ms atomic directory swap
systemctl stop "$SERVICE_NAME" || true
if [ "$HAD_PREVIOUS" = "true" ]; then
  rm -rf "$PREVIOUS_DIR"
  mv "$APP_DIR" "$PREVIOUS_DIR"
else
  rm -rf "$APP_DIR"
fi
mv "$STAGING_DIR" "$APP_DIR"

systemctl daemon-reload
systemctl enable "$SERVICE_NAME" >/dev/null 2>&1 || true
systemctl start "$SERVICE_NAME"

# 4. Verify new release reaches healthy=true twice consecutively
echo "Verifying new release health at ${HEALTH_URL}..."
CONSECUTIVE_OK=0
LAST_HEALTH=""
for attempt in $(seq 1 "$MAX_ATTEMPTS"); do
  if systemctl is-active --quiet "$SERVICE_NAME"; then
    if LAST_HEALTH=$(curl -fsS --max-time 2 "$HEALTH_URL" 2>/dev/null); then
      if echo "$LAST_HEALTH" | jq -e '.healthy == true' >/dev/null 2>&1; then
        CONSECUTIVE_OK=$((CONSECUTIVE_OK + 1))
        if [ "$CONSECUTIVE_OK" -ge 2 ]; then
          echo "Deployment verified healthy (attempt ${attempt}): $LAST_HEALTH"
          rm -rf "$FAILED_DIR"
          exit 0
        fi
        sleep 1
        continue
      fi
    fi
  fi
  CONSECUTIVE_OK=0
  sleep 1
done

# 5. Health check failed -> automatically roll back to previous working version
echo "ERROR: New release failed health verification after ${MAX_ATTEMPTS} attempts (last response: ${LAST_HEALTH:-none})." >&2
[ -f "$LOG_FILE" ] && tail -n 50 "$LOG_FILE" >&2 || true

systemctl stop "$SERVICE_NAME" || true
if [ "$HAD_PREVIOUS" = "true" ] && [ -f "$PREVIOUS_DIR/quarkus-run.jar" ]; then
  echo "Rolling back to previous working release in ${PREVIOUS_DIR}..." >&2
  rm -rf "$FAILED_DIR"
  mv "$APP_DIR" "$FAILED_DIR"
  mv "$PREVIOUS_DIR" "$APP_DIR"
  systemctl start "$SERVICE_NAME"
  ROLLBACK_OK="false"
  for rb_attempt in $(seq 1 30); do
    if RB_HEALTH=$(curl -fsS --max-time 2 "$HEALTH_URL" 2>/dev/null); then
      if echo "$RB_HEALTH" | jq -e '.healthy == true' >/dev/null 2>&1; then
        ROLLBACK_OK="true"
        echo "ROLLBACK SUCCESSFUL (attempt ${rb_attempt}): $RB_HEALTH" >&2
        break
      fi
    fi
    sleep 1
  done
  if [ "$ROLLBACK_OK" != "true" ]; then
    echo "CRITICAL: Rollback instance started but did not report healthy within 30s!" >&2
  fi
else
  echo "WARNING: No previous working release available in ${PREVIOUS_DIR} to roll back to." >&2
fi
exit 1
