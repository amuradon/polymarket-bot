# Production Operations, Port Forwarding & Logs (Bash)

## 1. Unified Web Dashboard, Health & Telemetry
- Direct HTTPS access from whitelisted IP `178.17.13.13/32` via the stable Elastic IP (`51.200.73.88`):
  - **Dashboard**: `http://51.200.73.88:443/` (or `http://<EipPublicIp>:443/`)
  - **Health / Status / Telemetry**: `/api/health`, `/api/status`, `/api/telemetry`, `/api/collector/status`
- Or via **AWS SSM Port Forwarding** from any authorized workstation (zero SSH required):

```bash
EIP_ALLOC=$(aws cloudformation describe-stacks --stack-name polymarket-bot-base --region eu-west-2 \
  --query "Stacks[0].Outputs[?OutputKey=='EipAllocationId'].OutputValue" --output text)
BOT_INSTANCE_ID=$(aws ec2 describe-addresses --region eu-west-2 --allocation-ids "$EIP_ALLOC" \
  --query "Addresses[0].InstanceId" --output text)
aws ssm start-session \
  --target "$BOT_INSTANCE_ID" \
  --region eu-west-2 \
  --document-name AWS-StartPortForwardingSession \
  --parameters "portNumber=443,localPortNumber=8080"
```

---

## 2. CloudWatch Log Tailing & Nightly Converter Backfill

```bash
# Live tail production bot logs:
aws logs tail "/polymarket-bot/polymarket-bot-base/bot" --region eu-west-2 --follow

# Trigger an ad-hoc Spot Parquet conversion backfill for a specific UTC date:
aws lambda invoke \
  --region eu-west-2 \
  --function-name polymarket-bot-parquet-converter-launcher \
  --cli-binary-format raw-in-base64-out \
  --payload '{"date":"2026-12-21"}' \
  /tmp/converter-resp.json && cat /tmp/converter-resp.json
```

---

## 3. Downloading Daily Parquet Market Datasets from S3
Nightly Spot conversion runs at `02:30 UTC` and writes merged, deduplicated `.parquet` files to S3 `parquet/` (14d retention). For full options, load `data-and-backtest-ops`:

```bash
# Dry-run preview for a UTC date (verifies manifest + lists Parquet files):
./scripts/download-collector-data.sh -d 2026-12-21 --dry-run

# Sync converted .parquet datasets from S3 directly into /data/polymarket/collector:
./scripts/download-collector-data.sh -d 2026-12-21

# Optional: download raw .jsonl.zst archives instead of Parquet (3d S3 retention):
./scripts/download-collector-data.sh -d 2026-12-21 --raw
```
