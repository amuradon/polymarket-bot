#!/usr/bin/env bash
# ==============================================================================
# Zero-Downtime Blue/Green EC2 Stack Rotation for Polymarket Bot
#
# Performs an overlapping Blue/Green migration across EC2 compute stacks (for
# instance-type changes such as c8gn.xlarge -> c8g.xlarge, AL2023 AMI refreshes,
# or AZ changes) with 0 seconds of market-data collection gap and zero LIVE
# trading split-brain:
#
#   1. Uploads latest sync-collector-to-s3.sh & convert-to-parquet.sh to S3.
#   2. Deploys the target EC2 stack in StandbyMode=true (Collector-Only, 0
#      strategies, EMF off) and deploys the latest bot-{x.y.z}.tar.gz release.
#   3. Waits for Green /api/health (collectorHealthy=true) and overlaps across
#      the next 15-minute candle boundary (:00/:15/:30/:45 + 60s).
#   4. Drains Blue via POST /api/deploy/prepare-restart, stops polymarket-bot
#      on Blue, uploads runtime-state.json + paper/live to S3 handover/.
#   5. Restores handover state onto Green, flips Standby -> Active (EMF on),
#      restarts Green (~2s), verifies /api/health, re-associates the stable
#      Elastic IP, and enables active CloudWatch app alarms on Green (0s EC2
#      interruption).
#   6. Runs final S3 raw sync on stopped Blue so 100% of overlapping .jsonl.zst
#      archives are captured for nightly DuckDB merge & deduplication.
#
# Usage:
#   ./infra/blue-green-rotate.sh [OPTIONS]
#   ./infra/blue-green-rotate.sh --source-stack polymarket-bot-ec2 --target-stack polymarket-bot-ec2-green
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

REGION="eu-west-2"
ZONE_ID=""
BASE_STACK_NAME="polymarket-bot-base"
SOURCE_STACK=""
TARGET_STACK=""
INSTANCE_TYPE="c8g.xlarge"
DATA_EBS_SIZE_GB="50"
ALERT_EMAIL="amuradon@gmail.com"
POLYMARKET_SECRET_ID="polymarket-sniper/clob-credentials"
OVERLAP_MODE="15m-boundary"
DRAIN_TIMEOUT_SEC="960"
DELETE_OLD="false"
DRY_RUN="false"

usage() {
    cat << EOF
Usage: $(basename "$0") [OPTIONS]

Options:
  -r, --region <region>            AWS Region (default: eu-west-2)
  -z, --zone-id <zone-id>          Physical AvailabilityZoneId (default: euw2-az2 for eu-west-2, euw1-az2 for eu-west-1)
  -b, --base-stack <name>          Base stack name (default: polymarket-bot-base)
      --source-stack <name>        Currently active EC2 stack (auto-detected if omitted)
      --target-stack <name>        New EC2 stack to deploy (auto-selected opposite blue/green if omitted)
      --instance-type <type>       Target EC2 instance type (default: c8g.xlarge)
      --data-ebs-size-gb <gb>      Per-instance gp3 data EBS size in GiB (default: 50)
      --alert-email <email>        SNS alarm email (default: amuradon@gmail.com; pass "" to disable)
      --overlap-mode <mode>        15m-boundary (default) or immediate
      --drain-timeout-sec <sec>    Max wait for Blue cooperative restart drain (default: 960)
      --delete-old                 Delete old source stack automatically after verified cutover
      --dry-run                    Resolve stacks/IDs and print execution plan without modifying AWS
  -h, --help                       Show this help message
EOF
    exit 1
}

require_arg() {
    if [[ $# -lt 2 || -z "$2" ]]; then
        echo "ERROR: Missing value for option '$1'." >&2
        exit 1
    fi
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        -r|--region) require_arg "$1" "${2:-}"; REGION="$2"; shift 2 ;;
        -z|--zone-id) require_arg "$1" "${2:-}"; ZONE_ID="$2"; shift 2 ;;
        -b|--base-stack) require_arg "$1" "${2:-}"; BASE_STACK_NAME="$2"; shift 2 ;;
        --source-stack) require_arg "$1" "${2:-}"; SOURCE_STACK="$2"; shift 2 ;;
        --target-stack) require_arg "$1" "${2:-}"; TARGET_STACK="$2"; shift 2 ;;
        --instance-type) require_arg "$1" "${2:-}"; INSTANCE_TYPE="$2"; shift 2 ;;
        --data-ebs-size-gb) require_arg "$1" "${2:-}"; DATA_EBS_SIZE_GB="$2"; shift 2 ;;
        --alert-email)
            if [[ $# -lt 2 ]]; then echo "ERROR: Missing value for '$1'." >&2; exit 1; fi
            ALERT_EMAIL="$2"; shift 2 ;;
        --overlap-mode) require_arg "$1" "${2:-}"; OVERLAP_MODE="$2"; shift 2 ;;
        --drain-timeout-sec) require_arg "$1" "${2:-}"; DRAIN_TIMEOUT_SEC="$2"; shift 2 ;;
        --delete-old) DELETE_OLD="true"; shift 1 ;;
        --dry-run) DRY_RUN="true"; shift 1 ;;
        -h|--help) usage ;;
        *) echo "Unknown option: $1" >&2; usage ;;
    esac
done

if [ -z "$ZONE_ID" ]; then
    case "$REGION" in
        eu-west-2) ZONE_ID="euw2-az2" ;;
        eu-west-1) ZONE_ID="euw1-az2" ;;
        *) echo "ERROR: Pass --zone-id explicitly for region '$REGION'." >&2; exit 1 ;;
    esac
fi

if [ "$OVERLAP_MODE" != "15m-boundary" ] && [ "$OVERLAP_MODE" != "immediate" ]; then
    echo "ERROR: --overlap-mode must be '15m-boundary' or 'immediate'." >&2
    exit 1
fi

stack_exists() {
    local name="$1"
    local st
    st=$(aws cloudformation describe-stacks --region "$REGION" --stack-name "$name" \
        --query "Stacks[0].StackStatus" --output text 2>/dev/null || true)
    [[ -n "$st" && "$st" != "None" && "$st" != "DELETE_COMPLETE" ]]
}

stack_output() {
    local stack="$1" key="$2"
    aws cloudformation describe-stacks --region "$REGION" --stack-name "$stack" \
        --query "Stacks[0].Outputs[?OutputKey=='${key}'].OutputValue" --output text 2>/dev/null || true
}

run_ssm_shell() {
    local iid="$1" script="$2" timeout="${3:-300}"
    local cmd_id status
    cmd_id=$(aws ssm send-command \
        --region "$REGION" \
        --instance-ids "$iid" \
        --document-name "AWS-RunShellScript" \
        --timeout-seconds "$timeout" \
        --parameters "$(jq -nc --arg s "$script" '{commands: [$s]}')" \
        --query "Command.CommandId" --output text)
    for _ in $(seq 1 $(( timeout / 2 + 15 ))); do
        sleep 2
        status=$(aws ssm get-command-invocation \
            --region "$REGION" \
            --command-id "$cmd_id" \
            --instance-id "$iid" \
            --query "Status" --output text 2>/dev/null || echo "Pending")
        if [[ "$status" = "Success" || "$status" = "Failed" || "$status" = "Cancelled" || "$status" = "TimedOut" || "$status" = "Undeliverable" || "$status" = "Terminated" ]]; then
            aws ssm get-command-invocation --region "$REGION" --command-id "$cmd_id" --instance-id "$iid" \
                --query "StandardOutputContent" --output text
            if [ "$status" != "Success" ]; then
                aws ssm get-command-invocation --region "$REGION" --command-id "$cmd_id" --instance-id "$iid" \
                    --query "StandardErrorContent" --output text >&2
                return 1
            fi
            return 0
        fi
    done
    echo "ERROR: SSM command $cmd_id timed out on $iid." >&2
    return 1
}

# 1. Resolve Base stack outputs & auto-detect Blue/Green source and target stacks
ARTIFACT_BUCKET=$(stack_output "$BASE_STACK_NAME" "ArtifactBucketName")
DATA_BUCKET=$(stack_output "$BASE_STACK_NAME" "DataBucketName")
EIP_ALLOC_ID=$(stack_output "$BASE_STACK_NAME" "EipAllocationId")
EIP_PUBLIC_IP=$(stack_output "$BASE_STACK_NAME" "EipPublicIp")
VPC_ID=$(stack_output "$BASE_STACK_NAME" "VpcId")

if [ -z "$ARTIFACT_BUCKET" ] || [ -z "$DATA_BUCKET" ] || [ -z "$EIP_ALLOC_ID" ]; then
    echo "ERROR: Base stack '$BASE_STACK_NAME' is missing ArtifactBucketName, DataBucketName, or EipAllocationId. Deploy base stack first." >&2
    exit 1
fi

SUBNET_ID=$(aws ec2 describe-subnets \
    --region "$REGION" \
    --filters "Name=vpc-id,Values=${VPC_ID}" "Name=availability-zone-id,Values=${ZONE_ID}" "Name=map-public-ip-on-launch,Values=true" \
    --query "Subnets[0].SubnetId" --output text)
if [ -z "$SUBNET_ID" ] || [ "$SUBNET_ID" = "None" ]; then
    echo "ERROR: Could not resolve public SubnetId for VPC '${VPC_ID}' in ZoneId '${ZONE_ID}'." >&2
    exit 1
fi

if [ -z "$SOURCE_STACK" ]; then
    for candidate in "polymarket-bot-ec2-blue" "polymarket-bot-ec2-green" "polymarket-bot-ec2"; do
        if stack_exists "$candidate"; then
            SOURCE_STACK="$candidate"
            break
        fi
    done
fi

if [ -z "$TARGET_STACK" ]; then
    if [ "$SOURCE_STACK" = "polymarket-bot-ec2-green" ]; then
        TARGET_STACK="polymarket-bot-ec2-blue"
    else
        TARGET_STACK="polymarket-bot-ec2-green"
    fi
fi

if [ "$SOURCE_STACK" = "$TARGET_STACK" ]; then
    echo "ERROR: --source-stack and --target-stack must be different (both '$SOURCE_STACK')." >&2
    exit 1
fi

SOURCE_INSTANCE_ID=""
if [ -n "$SOURCE_STACK" ]; then
    SOURCE_INSTANCE_ID=$(stack_output "$SOURCE_STACK" "InstanceId")
fi

echo "=================================================================="
echo " Polymarket Bot: Zero-Downtime Blue/Green EC2 Rotation"
echo " Region / ZoneId : ${REGION} / ${ZONE_ID} (${SUBNET_ID})"
echo " Source (Blue)   : ${SOURCE_STACK:-<none>} (${SOURCE_INSTANCE_ID:-<none>})"
echo " Target (Green)  : ${TARGET_STACK} (${INSTANCE_TYPE}, ${DATA_EBS_SIZE_GB} GiB gp3)"
echo " Data Bucket     : s3://${DATA_BUCKET}"
echo " Stable EIP      : ${EIP_PUBLIC_IP} (${EIP_ALLOC_ID})"
echo " Overlap Mode    : ${OVERLAP_MODE} | DryRun: ${DRY_RUN}"
echo "=================================================================="

aws cloudformation validate-template --region "$REGION" --template-body "file://${SCRIPT_DIR}/polymarket-bot-ec2.yaml" >/dev/null
if [ "$DRY_RUN" = "true" ]; then
    echo "[DRY-RUN] Template validated and Blue/Green plan verified. No AWS resources modified."
    exit 0
fi

# 2. Upload canonical helper scripts to S3 before launching Green
echo "[1/7] Uploading sync-collector-to-s3.sh and convert-to-parquet.sh to s3://${ARTIFACT_BUCKET}/scripts/..."
aws s3 cp "${SCRIPT_DIR}/sync-collector-to-s3.sh" "s3://${ARTIFACT_BUCKET}/scripts/sync-collector-to-s3.sh" --region "$REGION" --only-show-errors
aws s3 cp "${REPO_ROOT}/scripts/convert-to-parquet.sh" "s3://${ARTIFACT_BUCKET}/scripts/convert-to-parquet.sh" --region "$REGION" --only-show-errors

# 3. Deploy Green stack in StandbyMode=true (Collector-Only, 0 strategies, EMF off)
echo "[2/7] Deploying target stack '${TARGET_STACK}' (${INSTANCE_TYPE}, StandbyMode=true)..."
aws cloudformation deploy \
    --region "$REGION" \
    --stack-name "$TARGET_STACK" \
    --template-file "${SCRIPT_DIR}/polymarket-bot-ec2.yaml" \
    --parameter-overrides \
        "BaseStackName=${BASE_STACK_NAME}" \
        "InstanceType=${INSTANCE_TYPE}" \
        "DataEbsVolumeSizeGb=${DATA_EBS_SIZE_GB}" \
        "StandbyMode=true" \
        "AvailabilityZoneId=${ZONE_ID}" \
        "SubnetId=${SUBNET_ID}" \
        "PolymarketSecretId=${POLYMARKET_SECRET_ID}" \
        "AlertEmail=${ALERT_EMAIL}"

GREEN_INSTANCE_ID=$(stack_output "$TARGET_STACK" "InstanceId")
echo "      Green instance provisioned: ${GREEN_INSTANCE_ID}. Waiting for SSM online..."
PING=""
for _ in $(seq 1 90); do
    PING=$(aws ssm describe-instance-information --region "$REGION" \
        --filters "Key=InstanceIds,Values=${GREEN_INSTANCE_ID}" \
        --query "InstanceInformationList[0].PingStatus" --output text 2>/dev/null || true)
    if [ "$PING" = "Online" ]; then
        break
    fi
    sleep 3
done
if [ "$PING" != "Online" ]; then
    echo "ERROR: Green instance '${GREEN_INSTANCE_ID}' did not reach SSM Online state within timeout (last PingStatus='${PING:-empty}')." >&2
    exit 1
fi

echo "      Waiting for Green cloud-init UserData bootstrap to finish..."
run_ssm_shell "$GREEN_INSTANCE_ID" '
set -euo pipefail
cloud-init status --wait
test -f /etc/systemd/system/polymarket-bot.service
test -f /etc/polymarket-bot/bot.env
echo "Green cloud-init bootstrap verified."
' 360

# 4. Deploy application release onto Green and wait for Collector health
echo "[3/7] Deploying application release onto Green (${GREEN_INSTANCE_ID}) in Standby Collector-Only mode..."
"${SCRIPT_DIR}/deploy-bot.sh" -r "$REGION" -b "$BASE_STACK_NAME" -e "$TARGET_STACK" --force

echo "[4/7] Verifying Green Collector health (collectorHealthy=true, liveInstances=0)..."
run_ssm_shell "$GREEN_INSTANCE_ID" '
for i in $(seq 1 30); do
  H=$(curl -fsS --max-time 3 http://127.0.0.1:443/api/health 2>/dev/null || true)
  if echo "$H" | jq -e ".collectorHealthy == true and .liveInstances == 0" >/dev/null 2>&1; then
    echo "Green standby healthy: $H"
    exit 0
  fi
  sleep 2
done
echo "ERROR: Green standby failed collector health verification: ${H:-empty}" >&2
exit 1
' 90

# 5. Overlap across next 15-minute candle boundary so 0 market ticks are missed
if [ "$OVERLAP_MODE" = "15m-boundary" ] && [ -n "$SOURCE_INSTANCE_ID" ]; then
    NOW_SEC=$(date +%s)
    NEXT_15M=$(( ((NOW_SEC / 900) + 1) * 900 + 60 ))
    WAIT_SEC=$(( NEXT_15M - NOW_SEC ))
    echo "[5/7] Waiting ${WAIT_SEC}s across next 15m boundary (:00/:15/:30/:45 + 60s) for 100% data overlap..."
    sleep "$WAIT_SEC"
else
    echo "[5/7] Skipping 15m overlap wait (mode=${OVERLAP_MODE})."
fi

# 6. Drain Blue, capture handover state to S3, immediately promote Green & switch EIP
HANDOVER_PREFIX="handover/$(date -u +%Y%m%dT%H%M%SZ)-${SOURCE_INSTANCE_ID:-fresh}"
if [ -n "$SOURCE_INSTANCE_ID" ]; then
    echo "[6/7] Draining Blue (${SOURCE_INSTANCE_ID}), uploading handover state, and promoting Green (${GREEN_INSTANCE_ID})..."
    run_ssm_shell "$SOURCE_INSTANCE_ID" "
set -euo pipefail
if systemctl is-active --quiet polymarket-bot; then
  if curl -fsS -X POST --max-time 3 http://127.0.0.1:443/api/deploy/prepare-restart >/dev/null 2>&1; then
    READY=false
    for s in \$(seq 0 ${DRAIN_TIMEOUT_SEC}); do
      RS=\$(curl -fsS --max-time 2 http://127.0.0.1:443/api/deploy/restart-status 2>/dev/null || true)
      if echo \"\$RS\" | jq -e '.readyForRestart == true' >/dev/null 2>&1; then
        READY=true
        echo \"Blue strategies drained cleanly in \${s}s.\"
        break
      fi
      sleep 1
    done
    if [ \"\$READY\" != \"true\" ]; then
      echo 'ERROR: Blue drain timed out; cancelling restart!' >&2
      curl -fsS -X POST --max-time 3 http://127.0.0.1:443/api/deploy/cancel-restart >/dev/null 2>&1 || true
      exit 2
    fi
  fi
  systemctl stop polymarket-bot
fi
systemctl disable polymarket-bot >/dev/null 2>&1 || true
if [ -f /mnt/ebs/polymarket-bot/state/runtime-state.json ]; then
  aws s3 cp /mnt/ebs/polymarket-bot/state/runtime-state.json 's3://${DATA_BUCKET}/${HANDOVER_PREFIX}/state/runtime-state.json' --region '${REGION}' --only-show-errors
fi
for sub in paper live; do
  if [ -d \"/mnt/ebs/polymarket-bot/\$sub\" ]; then
    aws s3 sync \"/mnt/ebs/polymarket-bot/\$sub\" \"s3://${DATA_BUCKET}/${HANDOVER_PREFIX}/\$sub\" --region '${REGION}' --only-show-errors
  fi
done
echo 'Blue state handover uploaded to s3://${DATA_BUCKET}/${HANDOVER_PREFIX}/'
" $(( DRAIN_TIMEOUT_SEC + 120 ))
fi

# Promote Green to Active immediately (< 3 seconds downtime for strategy engine, 0s for collector)
run_ssm_shell "$GREEN_INSTANCE_ID" "
set -euo pipefail
if [ -n '${SOURCE_INSTANCE_ID}' ]; then
  aws s3 sync 's3://${DATA_BUCKET}/${HANDOVER_PREFIX}/state' /mnt/ebs/polymarket-bot/state --region '${REGION}' --only-show-errors
  aws s3 sync 's3://${DATA_BUCKET}/${HANDOVER_PREFIX}/paper' /mnt/ebs/polymarket-bot/paper --region '${REGION}' --only-show-errors
  aws s3 sync 's3://${DATA_BUCKET}/${HANDOVER_PREFIX}/live' /mnt/ebs/polymarket-bot/live --region '${REGION}' --only-show-errors
  chown -R polymarket:polymarket /mnt/ebs/polymarket-bot
fi
cat << 'ENV_EOF' > /etc/polymarket-bot/bot.env
# Promoted to Active by blue-green-rotate.sh
POLYMARKET_STANDBY_COLLECTOR_ONLY=false
POLYMARKET_EMF_ENABLED=true
ENV_EOF
systemctl restart polymarket-bot
for i in \$(seq 1 30); do
  H=\$(curl -fsS --max-time 3 http://127.0.0.1:443/api/health 2>/dev/null || true)
  if echo \"\$H\" | jq -e '.healthy == true' >/dev/null 2>&1; then
    echo \"Green promoted & healthy: \$H\"
    exit 0
  fi
  sleep 2
done
echo \"ERROR: Green failed health check after promotion: \${H:-empty}\" >&2
exit 1
" 120

# 7. Final S3 collector flush on stopped Blue BEFORE moving EIP off Blue (so Blue retains public IPv4 for SSM on Rotation #2+!)
if [ -n "$SOURCE_INSTANCE_ID" ]; then
    echo "[7/7] Flushing all remaining .jsonl.zst archives from stopped Blue (${SOURCE_INSTANCE_ID}) to S3 raw/ before moving EIP..."
    run_ssm_shell "$SOURCE_INSTANCE_ID" "
set -euo pipefail
aws s3 cp 's3://${ARTIFACT_BUCKET}/scripts/sync-collector-to-s3.sh' /usr/local/bin/sync-collector-to-s3.sh --region '${REGION}' --only-show-errors
chmod 0755 /usr/local/bin/sync-collector-to-s3.sh
AWS_REGION='${REGION}' DATA_BUCKET='${DATA_BUCKET}' COLLECTOR_DIR='/mnt/ebs/polymarket-bot/collector' /usr/local/bin/sync-collector-to-s3.sh --final
" 600
fi

echo "      Associating stable Elastic IP ${EIP_PUBLIC_IP} (${EIP_ALLOC_ID}) -> Green (${GREEN_INSTANCE_ID})..."
aws ec2 associate-address \
    --region "$REGION" \
    --allocation-id "$EIP_ALLOC_ID" \
    --instance-id "$GREEN_INSTANCE_ID" \
    --allow-reassociation >/dev/null

# Enable active CloudWatch App Alarms on Green (updates Tag + creates Alarms only; zero EC2 interruption!)
echo "      Enabling active CloudWatch application alarms on '${TARGET_STACK}' (StandbyMode=false, zero EC2 interruption)..."
aws cloudformation deploy \
    --region "$REGION" \
    --stack-name "$TARGET_STACK" \
    --template-file "${SCRIPT_DIR}/polymarket-bot-ec2.yaml" \
    --parameter-overrides \
        "BaseStackName=${BASE_STACK_NAME}" \
        "InstanceType=${INSTANCE_TYPE}" \
        "DataEbsVolumeSizeGb=${DATA_EBS_SIZE_GB}" \
        "StandbyMode=false" \
        "AvailabilityZoneId=${ZONE_ID}" \
        "SubnetId=${SUBNET_ID}" \
        "PolymarketSecretId=${POLYMARKET_SECRET_ID}" \
        "AlertEmail=${ALERT_EMAIL}"

echo "=================================================================="
echo " Blue/Green Rotation Complete!"
echo " Active Stack : ${TARGET_STACK} (${GREEN_INSTANCE_ID}, ${INSTANCE_TYPE})"
echo " Public IP    : ${EIP_PUBLIC_IP}"
if [ -n "$SOURCE_STACK" ]; then
    if [ "$DELETE_OLD" = "true" ]; then
        echo " Deleting old stack '${SOURCE_STACK}' (--delete-old enabled)..."
        aws cloudformation delete-stack --region "$REGION" --stack-name "$SOURCE_STACK"
        aws cloudformation wait stack-delete-complete --region "$REGION" --stack-name "$SOURCE_STACK"
        echo " Old stack '${SOURCE_STACK}' deleted."
    else
        echo " Old Stack    : ${SOURCE_STACK} (${SOURCE_INSTANCE_ID}) is STOPPED and DISABLED (anti-split-brain)."
        echo " Rollback     : stop & disable polymarket-bot on Green first, re-associate EIP, then 'systemctl enable --now polymarket-bot' on Blue."
        echo " Once verified, delete old stack with:"
        echo "   aws cloudformation delete-stack --region ${REGION} --stack-name ${SOURCE_STACK}"
    fi
fi
echo "=================================================================="
