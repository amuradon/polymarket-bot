# Unified Polymarket Bot Deployment (`bot`)

## Compute, Storage & Runtime Profile
- **Instance**: Dedicated non-throttled **`c8g.xlarge`** (4 vCPU Graviton4 ARM64, 8 GiB RAM, 12.5 Gbps Enhanced Networking / Nitro v5; scale-up option: `c8gn.xlarge` if ENA allowance alarm ever triggers).
- **Per-Instance Data EBS + S3 Data Lake**: Encrypted **50 GiB `gp3` EBS** (`/dev/sdf`, `DeleteOnTermination: true`) mounted at `/mnt/ebs/polymarket-bot` via `/usr/local/bin/mount-polymarket-ebs.sh`, continuously synced to `s3://polymarket-bot-base-data-<account>-<region>/raw/` every 15 minutes (`polymarket-s3-sync.timer` on `CPU 0`):
  - `/mnt/ebs/polymarket-bot/collector`: Active `.jsonl.zst` archives (synced to S3 `raw/` with `.<instance-id>.jsonl.zst` suffix for collision-free Blue/Green overlap; local files >24h pruned once verified in S3).
  - `/mnt/ebs/polymarket-bot/paper` & `/mnt/ebs/polymarket-bot/live`: Per-instance `trades.jsonl.zst` + `metrics.json`.
  - `/mnt/ebs/polymarket-bot/state/runtime-state.json`: Persisted `RuntimeStateSnapshot` (transferred atomically via S3 `handover/` during Blue/Green rotations).
- **Core Mapping**:
  - `CPU 0`: ENA NIC IRQs (`rx-usecs 25`, `tx-usecs 64`), ZGC, Quarkus `:443`, Data Collector Zstandard writers, `polymarket-s3-sync.timer`, `telemetry-maintenance-worker`, and `clob-user-worker` (`POLYMARKET-CLOB-USER` in `LIVE`).
  - `CPU 1`: Consolidated single-EventLoop native `epoll` + BoringSSL `market-ws-io-reader`.
  - `CPU 2`: Fused lock-free L1-cache `market-strategy-worker` (`PolymarketOrderBook` + `PolyBolt` + `CoreTradingEngine` + `TradingStrategy`).
  - `CPU 3`: Dedicated isolated `order-execution-io-worker` (EIP-712 signing + `POST /order`).
- **JVM**: Java 25 ZGC (`-XX:+UseZGC -XX:+AlwaysPreTouch -XX:+UseTransparentHugePages -XX:+UseThreadPriorities -XX:ActiveProcessorCount=4 -XX:ConcGCThreads=1 -XX:ParallelGCThreads=2 -Xms4g -Xmx4g -Djava.net.preferIPv4Stack=true -Djava.net.preferIPv6Addresses=false`).
- **Service & Logs**: `/etc/systemd/system/polymarket-bot.service` deployed via `/usr/local/bin/deploy-polymarket-bot.sh`; logs written to `/var/log/polymarket-bot/bot.log` and streamed to `/polymarket-bot/polymarket-bot-base/bot` (7d retention).

---

## Step 1: Provision / Update Infrastructure Stacks (`infra/deploy-infra.sh`)
`infra/deploy-infra.sh` dynamically resolves `AvailabilityZoneId` (`euw2-az2` default in `eu-west-2`, `euw1-az2` in `eu-west-1`), VPC, public Subnet, and main Route Table, verifies `polymarket-sniper/clob-credentials` metadata, validates all 3 templates, uploads `sync-collector-to-s3.sh` & `convert-to-parquet.sh` to S3, and deploys stacks:

```bash
# Dry-run validation without stack changes:
./infra/deploy-infra.sh --dry-run

# Update only polymarket-bot-base (S3 buckets, Gateway Endpoint, EIP, IAM, SG):
./infra/deploy-infra.sh --base-only

# Update only polymarket-bot-parquet-converter (nightly pure-Spot c8g.4xlarge at 02:30 UTC):
./infra/deploy-infra.sh --converter-only

# Full bootstrap in a fresh region (base + converter + polymarket-bot-ec2-green):
./infra/deploy-infra.sh --region eu-west-1 --zone-id euw1-az2
```

> **Note**: Never use `deploy-infra.sh` to apply a replacing EC2 update (AMI refresh, instance type change, UserData change) in-place on the live stack — use `infra/blue-green-rotate.sh` instead.

---

## Step 2: Build Release & Deploy Application (`infra/deploy-bot.sh`)
Builds `./bot/target/quarkus-app/app/bot-{x.y.z}.jar`, verifies Quarkus CDI beans, uploads `bot-{x.y.z}.tar.gz` + `deploy-polymarket-bot.sh` to S3, auto-detects the active Blue/Green instance holding `PolymarketBotEip`, executes cooperative strategy drain + atomic swap via SSM, verifies `GET http://127.0.0.1:443/api/health`, and automatically rolls back to `/opt/polymarket-bot.previous` if unhealthy:

```bash
./mvnw -B release:clean release:prepare -DpushChanges=false
./infra/deploy-bot.sh
```

---

## Step 3: Zero-Downtime Blue/Green EC2 Rotation (`infra/blue-green-rotate.sh`)
Spins up the opposite stack (`blue` <-> `green`) in `StandbyMode=true` (Collector-Only, 0 strategies, EMF off), deploys the current release, overlaps across the next 15-minute candle boundary (`:00/:15/:30/:45 + 60s`), drains source strategies, transfers `runtime-state.json` + `paper/` + `live/` via S3 `handover/`, promotes target to active, re-associates the stable Elastic IP, and flushes source `.jsonl.zst` via `sync-collector-to-s3.sh --final`:

```bash
./infra/blue-green-rotate.sh --dry-run
./infra/blue-green-rotate.sh
```
