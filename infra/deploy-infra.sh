#!/usr/bin/env bash
# ==============================================================================
# Resolves live AWS AvailabilityZoneId -> ZoneName, default VPC, and matching
# public SubnetId via AWS EC2 API (never relying on static AZ-letter mapping),
# verifies Secrets Manager secret existence (metadata only), validates templates,
# and deploys polymarket-bot-base + polymarket-bot-ec2 CloudFormation stacks.
#
# Usage:
#   ./infra/deploy-infra.sh [OPTIONS]
#   ./infra/deploy-infra.sh --region eu-west-2 --zone-id euw2-az2
#   ./infra/deploy-infra.sh --region eu-west-1 --zone-id euw1-az2
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

REGION="eu-west-2"
ZONE_ID=""
BASE_STACK_NAME="polymarket-bot-base"
EC2_STACK_NAME="polymarket-bot-ec2"
VPC_ID=""
SUBNET_ID=""
EXISTING_EBS_VOLUME_ID=""
EBS_VOLUME_SIZE_GB="100"
INSTANCE_TYPE="c8g.xlarge"
ALLOWED_INBOUND_CIDR="178.17.13.13/32"
POLYMARKET_SECRET_ID="polymarket-sniper/clob-credentials"
LOG_RETENTION_DAYS="7"
ALERT_EMAIL="amuradon@gmail.com"
DRY_RUN="false"

usage() {
    cat << EOF
Usage: $(basename "$0") [OPTIONS]

Options:
  -r, --region <region>                  Target AWS Region (default: eu-west-2)
  -z, --zone-id <zone-id>                Physical AvailabilityZoneId (default: euw2-az2 for eu-west-2, euw1-az2 for eu-west-1)
  -b, --base-stack <name>                Base Infrastructure Stack Name (default: polymarket-bot-base)
  -e, --ec2-stack <name>                 EC2 Compute Stack Name (default: polymarket-bot-ec2)
      --vpc-id <vpc-id>                  Optional VPC ID override (default: region default VPC)
      --subnet-id <subnet-id>            Optional public Subnet ID override (must belong to --zone-id and --vpc-id)
      --existing-ebs-volume-id <vol-id>  Optional existing EBS Volume ID to reuse (default: create fresh 100 GiB gp3)
      --ebs-size-gb <gb>                 EBS volume size in GiB (default: 100)
      --instance-type <type>             EC2 instance type (default: c8g.xlarge)
      --allowed-inbound-cidr <cidr>      CIDR allowed inbound 443 and 22 (default: 178.17.13.13/32)
      --secret-id <secret-id>            Secrets Manager secret ID (default: polymarket-sniper/clob-credentials)
      --log-retention-days <days>        CloudWatch Logs retention days (default: 7)
      --alert-email <email>              SNS email for CloudWatch alarms (default: amuradon@gmail.com; pass "" to disable)
      --dry-run                          Validate templates, resolve live AWS IDs, and check secret metadata without deploying
  -h, --help                             Show this help message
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
        -r|--region)
            require_arg "$1" "${2:-}"
            REGION="$2"
            shift 2
            ;;
        -z|--zone-id)
            require_arg "$1" "${2:-}"
            ZONE_ID="$2"
            shift 2
            ;;
        -b|--base-stack)
            require_arg "$1" "${2:-}"
            BASE_STACK_NAME="$2"
            shift 2
            ;;
        -e|--ec2-stack)
            require_arg "$1" "${2:-}"
            EC2_STACK_NAME="$2"
            shift 2
            ;;
        --vpc-id)
            require_arg "$1" "${2:-}"
            VPC_ID="$2"
            shift 2
            ;;
        --subnet-id)
            require_arg "$1" "${2:-}"
            SUBNET_ID="$2"
            shift 2
            ;;
        --existing-ebs-volume-id)
            require_arg "$1" "${2:-}"
            EXISTING_EBS_VOLUME_ID="$2"
            shift 2
            ;;
        --ebs-size-gb)
            require_arg "$1" "${2:-}"
            EBS_VOLUME_SIZE_GB="$2"
            shift 2
            ;;
        --instance-type)
            require_arg "$1" "${2:-}"
            INSTANCE_TYPE="$2"
            shift 2
            ;;
        --allowed-inbound-cidr)
            require_arg "$1" "${2:-}"
            ALLOWED_INBOUND_CIDR="$2"
            shift 2
            ;;
        --secret-id)
            require_arg "$1" "${2:-}"
            POLYMARKET_SECRET_ID="$2"
            shift 2
            ;;
        --log-retention-days)
            require_arg "$1" "${2:-}"
            LOG_RETENTION_DAYS="$2"
            shift 2
            ;;
        --alert-email)
            if [[ $# -lt 2 ]]; then
                echo "ERROR: Missing value for option '$1'." >&2
                exit 1
            fi
            ALERT_EMAIL="$2"
            shift 2
            ;;
        --dry-run)
            DRY_RUN="true"
            shift 1
            ;;
        -h|--help)
            usage
            ;;
        *)
            echo "Unknown option: $1" >&2
            usage
            ;;
    esac
done

if [ -z "$ZONE_ID" ]; then
    case "$REGION" in
        eu-west-2)
            ZONE_ID="euw2-az2"
            ;;
        eu-west-1)
            ZONE_ID="euw1-az2"
            ;;
        *)
            echo "ERROR: No default ZoneId defined for region '${REGION}'. Pass --zone-id explicitly." >&2
            exit 1
            ;;
    esac
fi

BASE_TEMPLATE="${SCRIPT_DIR}/polymarket-bot-base.yaml"
EC2_TEMPLATE="${SCRIPT_DIR}/polymarket-bot-ec2.yaml"
if [ ! -f "$BASE_TEMPLATE" ] || [ ! -f "$EC2_TEMPLATE" ]; then
    echo "ERROR: CloudFormation templates not found in '${SCRIPT_DIR}'." >&2
    exit 1
fi

echo "=========================================================="
echo " Polymarket Bot: ZoneId-Aware Infrastructure Deploy       "
echo " Region: ${REGION} | ZoneId: ${ZONE_ID} | DryRun: ${DRY_RUN}"
echo "=========================================================="

# 1. Verify target ZoneId exists and is available in target region
echo "[1/5] Resolving live Availability Zone for ZoneId '${ZONE_ID}' in '${REGION}'..."
AZ_INFO=$(aws ec2 describe-availability-zones \
    --region "${REGION}" \
    --zone-ids "${ZONE_ID}" \
    --query "AvailabilityZones[0].[ZoneName,State]" \
    --output text)
ZONE_NAME=$(awk '{print $1}' <<< "$AZ_INFO")
ZONE_STATE=$(awk '{print $2}' <<< "$AZ_INFO")
if [ -z "$ZONE_NAME" ] || [ "$ZONE_NAME" = "None" ] || [ "$ZONE_STATE" != "available" ]; then
    echo "ERROR: ZoneId '${ZONE_ID}' is not available in region '${REGION}' (got: '${AZ_INFO}')." >&2
    exit 1
fi
echo "      Live AWS mapping: ${ZONE_ID} -> ${ZONE_NAME} (${ZONE_STATE})"

# 2. Resolve VPC ID (default VPC if omitted) and matching public Subnet ID for ZoneId
echo "[2/5] Resolving VPC and public Subnet for ZoneId '${ZONE_ID}'..."
if [ -z "$VPC_ID" ]; then
    VPC_ID=$(aws ec2 describe-vpcs \
        --region "${REGION}" \
        --filters "Name=isDefault,Values=true" \
        --query "Vpcs[0].VpcId" \
        --output text)
fi
if [ -z "$VPC_ID" ] || [ "$VPC_ID" = "None" ]; then
    echo "ERROR: Could not resolve VPC ID in '${REGION}'. Pass --vpc-id explicitly." >&2
    exit 1
fi

if [ -z "$SUBNET_ID" ]; then
    SUBNET_ID=$(aws ec2 describe-subnets \
        --region "${REGION}" \
        --filters "Name=vpc-id,Values=${VPC_ID}" "Name=availability-zone-id,Values=${ZONE_ID}" "Name=map-public-ip-on-launch,Values=true" \
        --query "Subnets[0].SubnetId" \
        --output text)
    if [ -z "$SUBNET_ID" ] || [ "$SUBNET_ID" = "None" ]; then
        SUBNET_ID=$(aws ec2 describe-subnets \
            --region "${REGION}" \
            --filters "Name=vpc-id,Values=${VPC_ID}" "Name=availability-zone-id,Values=${ZONE_ID}" \
            --query "Subnets[0].SubnetId" \
            --output text)
    fi
else
    SUBNET_META=$(aws ec2 describe-subnets \
        --region "${REGION}" \
        --subnet-ids "${SUBNET_ID}" \
        --query "Subnets[0].[AvailabilityZoneId,VpcId]" \
        --output text)
    ACTUAL_SUBNET_ZONE_ID=$(awk '{print $1}' <<< "$SUBNET_META")
    ACTUAL_SUBNET_VPC_ID=$(awk '{print $2}' <<< "$SUBNET_META")
    if [ "$ACTUAL_SUBNET_ZONE_ID" != "$ZONE_ID" ]; then
        echo "ERROR: Subnet '${SUBNET_ID}' belongs to ZoneId '${ACTUAL_SUBNET_ZONE_ID}', expected '${ZONE_ID}'." >&2
        exit 1
    fi
    if [ "$ACTUAL_SUBNET_VPC_ID" != "$VPC_ID" ]; then
        echo "ERROR: Subnet '${SUBNET_ID}' belongs to VPC '${ACTUAL_SUBNET_VPC_ID}', expected '${VPC_ID}'." >&2
        exit 1
    fi
fi

if [ -z "$SUBNET_ID" ] || [ "$SUBNET_ID" = "None" ]; then
    echo "ERROR: No subnet found in VPC '${VPC_ID}' for ZoneId '${ZONE_ID}' in '${REGION}'." >&2
    exit 1
fi
echo "      Resolved VpcId=${VPC_ID}, SubnetId=${SUBNET_ID} (${ZONE_ID})"

# 3. Pre-flight check for Secrets Manager secret metadata (never reads secret values)
echo "[3/5] Verifying Secrets Manager metadata for '${POLYMARKET_SECRET_ID}' in '${REGION}'..."
if ! aws secretsmanager describe-secret \
    --region "${REGION}" \
    --secret-id "${POLYMARKET_SECRET_ID}" \
    --query "ARN" \
    --output text >/dev/null; then
    echo "ERROR: Secret '${POLYMARKET_SECRET_ID}' does not exist in '${REGION}'. Create it before deploying." >&2
    exit 1
fi
echo "      Secret '${POLYMARKET_SECRET_ID}' exists in '${REGION}'."

# 4. Validate CloudFormation templates
echo "[4/5] Validating CloudFormation templates..."
aws cloudformation validate-template --region "${REGION}" --template-body "file://${BASE_TEMPLATE}" >/dev/null
aws cloudformation validate-template --region "${REGION}" --template-body "file://${EC2_TEMPLATE}" >/dev/null
echo "      Both CloudFormation templates passed validation."

if [ "$DRY_RUN" = "true" ]; then
    echo "[5/5] Dry-run complete. No CloudFormation stacks were modified."
    exit 0
fi

# 5. Deploy Base and Compute CloudFormation stacks
echo "[5/5] Deploying CloudFormation stacks '${BASE_STACK_NAME}' and '${EC2_STACK_NAME}'..."
EC2_STACK_STATUS=$(aws cloudformation describe-stacks \
    --region "${REGION}" \
    --stack-name "${EC2_STACK_NAME}" \
    --query "Stacks[0].StackStatus" \
    --output text 2>/dev/null || true)
if [ "$EC2_STACK_STATUS" = "ROLLBACK_COMPLETE" ]; then
    echo "      Stack '${EC2_STACK_NAME}' is in ROLLBACK_COMPLETE; deleting before redeploy..."
    aws cloudformation delete-stack --region "${REGION}" --stack-name "${EC2_STACK_NAME}"
    aws cloudformation wait stack-delete-complete --region "${REGION}" --stack-name "${EC2_STACK_NAME}"
fi

aws cloudformation deploy \
    --region "${REGION}" \
    --stack-name "${BASE_STACK_NAME}" \
    --template-file "${BASE_TEMPLATE}" \
    --capabilities CAPABILITY_NAMED_IAM \
    --parameter-overrides \
        "AvailabilityZoneId=${ZONE_ID}" \
        "VpcId=${VPC_ID}" \
        "ExistingEbsVolumeId=${EXISTING_EBS_VOLUME_ID}" \
        "EbsVolumeSizeGb=${EBS_VOLUME_SIZE_GB}" \
        "LogRetentionDays=${LOG_RETENTION_DAYS}" \
        "AllowedInboundCidr=${ALLOWED_INBOUND_CIDR}" \
        "PolymarketSecretId=${POLYMARKET_SECRET_ID}"

aws cloudformation deploy \
    --region "${REGION}" \
    --stack-name "${EC2_STACK_NAME}" \
    --template-file "${EC2_TEMPLATE}" \
    --parameter-overrides \
        "BaseStackName=${BASE_STACK_NAME}" \
        "InstanceType=${INSTANCE_TYPE}" \
        "AvailabilityZoneId=${ZONE_ID}" \
        "SubnetId=${SUBNET_ID}" \
        "PolymarketSecretId=${POLYMARKET_SECRET_ID}" \
        "AlertEmail=${ALERT_EMAIL}"

echo "---------------- Stack Outputs (${REGION}) ----------------"
aws cloudformation describe-stacks --region "${REGION}" --stack-name "${BASE_STACK_NAME}" --query "Stacks[0].Outputs" --output table
aws cloudformation describe-stacks --region "${REGION}" --stack-name "${EC2_STACK_NAME}" --query "Stacks[0].Outputs" --output table
