# Unified Polymarket Bot Deployment (`bot`)

## Compute, Storage & Runtime Profile
- **Instance**: Dedicated non-throttled **`c8gn.xlarge`** (4 vCPU Graviton4 ARM64, 8 GiB RAM, 30 Gbps Enhanced Networking / Nitro v5).
- **Persistent Storage**: Encrypted **100 GiB `gp3` EBS** (`DeletionPolicy: Retain`) mounted at `/mnt/ebs/polymarket-bot` via `/usr/local/bin/mount-polymarket-ebs.sh`:
  - `/mnt/ebs/polymarket-bot/collector`: Continuous `.jsonl.zst` archives (PolyBolt + deduplicated CLOB `current + 1` lookahead market, max `3` CLOB market connections).
  - `/mnt/ebs/polymarket-bot/paper`: Paper trading `trades.jsonl` + `metrics.json`.
  - `/mnt/ebs/polymarket-bot/state/runtime-state.json`: Persisted `RuntimeStateSnapshot` (`twapOpenPrice`, `strategyMode`, active market tokens, open `Position`s).
- **Core Mapping**:
  - `CPU 0`: ENA NIC IRQs (`rx-usecs 25`, `tx-usecs 64`), ZGC, Quarkus `:443`, Data Collector Zstandard writers, `telemetry-maintenance-worker`, and `clob-user-worker` (`POLYMARKET-CLOB-USER` in `LIVE`).
  - `CPU 1`: Consolidated single-EventLoop native `epoll` + BoringSSL `market-ws-io-reader`.
  - `CPU 2`: Fused lock-free L1-cache `market-strategy-worker` (`PolymarketLocalBook` + `PolyBolt` + `CalculatedSpotTwapEngine` + `TradingStrategy`).
  - `CPU 3`: Dedicated isolated `order-execution-io-worker` (EIP-712 signing + `POST /order`).
- **JVM**: Java 25 ZGC (`-XX:+UseZGC -XX:+AlwaysPreTouch -XX:+UseTransparentHugePages -XX:+UseThreadPriorities -XX:ActiveProcessorCount=4 -XX:ConcGCThreads=1 -XX:ParallelGCThreads=2 -Xms4g -Xmx4g -Djava.net.preferIPv4Stack=true -Djava.net.preferIPv6Addresses=false`).
- **Service & Logs**: `/etc/systemd/system/polymarket-bot.service` deployed via `/usr/local/bin/deploy-polymarket-bot.sh`; logs written to `/var/log/polymarket-bot/bot.log` and streamed to `/polymarket-bot/polymarket-bot-base/bot`.

---

## Step 1 & 2: Provision Base + Compute Stacks (`infra/deploy-infra.ps1` / `.sh`)
Prefer `infra/deploy-infra.ps1` (or `infra/deploy-infra.sh`), which dynamically queries AWS EC2 APIs for `AvailabilityZoneId` (`euw2-az2` default in `eu-west-2`, or `euw1-az2` in `eu-west-1`), resolves the matching VPC and public Subnet, verifies `polymarket-sniper/clob-credentials` metadata, validates templates, and deploys both `polymarket-bot-base` and `polymarket-bot-ec2` with a clean `100 GiB` `gp3` EBS volume:

```powershell
# Default eu-west-2 (London) in ZoneId euw2-az2:
.\infra\deploy-infra.ps1

# Dry-run verification without stack changes:
.\infra\deploy-infra.ps1 -DryRun

# Optional fallback deployment to eu-west-1 (Dublin) in ZoneId euw1-az2:
.\infra\deploy-infra.ps1 -Region eu-west-1 -ZoneId euw1-az2
```

Or invoke CloudFormation directly (`polymarket-bot-base.yaml` + `polymarket-bot-ec2.yaml`):

```powershell
aws cloudformation deploy `
  --region eu-west-2 `
  --stack-name polymarket-bot-base `
  --template-file infra/polymarket-bot-base.yaml `
  --capabilities CAPABILITY_NAMED_IAM `
  --parameter-overrides AvailabilityZoneId="euw2-az2" EbsVolumeSizeGb=100 AllowedInboundCidr="178.17.13.13/32"

aws cloudformation deploy `
  --region eu-west-2 `
  --stack-name polymarket-bot-ec2 `
  --template-file infra/polymarket-bot-ec2.yaml `
  --parameter-overrides BaseStackName="polymarket-bot-base" InstanceType="c8gn.xlarge" AvailabilityZoneId="euw2-az2"
```

## Step 3: Build Release & Deploy with Auto-Rollback (`infra/deploy-bot.ps1`)
Builds `.\bot\target\quarkus-app\app\bot-{x.y.z}.jar`, verifies Quarkus CDI beans, uploads `bot-{x.y.z}.tar.gz` to S3, runs `deploy-polymarket-bot.sh` via SSM, verifies `GET http://127.0.0.1:443/api/health`, and automatically rolls back to `/opt/polymarket-bot.previous` if unhealthy:

```powershell
.\mvnw -B release:clean release:prepare
# Or explicit version: .\mvnw -B release:clean release:prepare "-DreleaseVersion=1.4.0"

.\infra\deploy-bot.ps1
```
