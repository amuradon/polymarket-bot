---
name: aws-deployment
description: >-
  AWS eu-west-2 (London) default infrastructure with parameterized eu-west-1 (Dublin)
  fallback, explicit AvailabilityZoneId placement, S3-backed zero-downtime Blue/Green
  EC2 rotations (c8g.xlarge), CloudFormation templates in infra/
  (polymarket-bot-base.yaml, polymarket-bot-ec2.yaml, polymarket-bot-parquet-converter.yaml,
  deploy-infra.sh, blue-green-rotate.sh, deploy-bot.sh), nightly pure-Spot c8g.4xlarge
  Parquet converter, Maven SemVer release workflow, Bare-OS systemd EC2 deployments with
  runtime-state preservation and automatic health-check rollback via SSM (zero SSH),
  Secrets Manager safety, and CloudWatch ENA/EMF telemetry. Use when deploying releases,
  modifying CloudFormation stacks or infra scripts, inspecting production logs or telemetry,
  or working with AWS resources.
---

# AWS Deployment & Infrastructure Guide (`eu-west-2` default / `eu-west-1` fallback)

## 1. AWS Governance & Constraints

- **Assigned Region & ZoneId**: All regional resources default to **`eu-west-2` (London)** with explicit **`AvailabilityZoneId`** placement (**`euw2-az2`** default, corresponding to `eu-west-2a` on account `943563765293`), while remaining parameterized for **`eu-west-1` (Dublin)** fallback (`euw1-az2`). Always resolve VPC, Subnet, and Route Table dynamically via `infra/deploy-infra.sh` / `infra/blue-green-rotate.sh` rather than assuming static AZ-letter mappings. Never use cross-region StackSets, cross-region replication, or Lambda@Edge.
- **Tooling & IaC**:
  - Prefer the **AWS MCP Server** and specialized `aws-*` skills over ad-hoc CLI commands; verify unfamiliar AWS parameters/limits against documentation.
  - **AWS CloudFormation** (`infra/*.yaml`) is the mandatory standard for all production infrastructure. Use hyphens (never em dashes) in AWS resource names and descriptions.
  - **Linux Bash Only**: All operational scripts are Bash (`.sh`); PowerShell `.ps1` scripts are permanently removed.
- **Secret Safety**:
  - NEVER call `secretsmanager get-secret-value` or `batch-get-secret-value` in agent context; resolve secrets dynamically at runtime (`{{resolve:secretsmanager:secret-id:SecretString:json-key}}` with `asm-exec`).

---

## 2. Production Architecture Invariants (`polymarket-bot`)

- **Base Stack (`polymarket-bot-base`)**:
  - Private encrypted **S3 Artifact Bucket** (`releases/` + `scripts/`) and **S3 Data Bucket** (`raw/` 3d, `handover/` 7d, `parquet/` 14d lifecycle rules).
  - Free **S3 Gateway VPC Endpoint** for zero-cost private EC2/Spot-to-S3 transfers.
  - Persistent **Elastic IP** (`PolymarketBotEip`, retained) atomically re-associated during Blue/Green rotations.
  - Centralized **CloudWatch Logs** (`/polymarket-bot/polymarket-bot-base/bot`, 7d retention), least-privilege **IAM Instance Profile** (SSM + S3 + Secrets Manager + `CWAgent` metrics), and **Security Group** allowing inbound **HTTPS (`443`) ONLY** from `178.17.13.13/32` (**zero inbound SSH / port 22**).
- **Blue/Green Compute Stack (`polymarket-bot-ec2-green` / `polymarket-bot-ec2-blue`)**:
  - Dedicated **`c8g.xlarge`** (4 vCPU Graviton4 ARM64, 8 GiB RAM, 12.5 Gbps ENA) running **Amazon Linux 2023 (ARM64)** + **Eclipse Temurin 25** via **`systemd`** (`polymarket-bot.service`, `-Xms4g -Xmx4g` ZGC, `AmbientCapabilities=CAP_NET_BIND_SERVICE CAP_SYS_NICE CAP_IPC_LOCK`, `CPUAffinity=0`, `Nice=-20`).
  - Per-instance encrypted **50 GiB `gp3` EBS** (`/dev/sdf`, mounted at `/mnt/ebs/polymarket-bot`, `DeleteOnTermination: true`) storing local `collector/`, `paper/`, `live/`, and `state/runtime-state.json`.
  - Continuous 15-minute `polymarket-s3-sync.timer` (`sync-collector-to-s3.sh` on `CPU 0`, `Nice=19`) uploads `.jsonl.zst` archives to `s3://<data-bucket>/raw/<rel_path>.<instance-id>.jsonl.zst` and prunes synced local files older than 24h.
  - CloudWatch Agent publishes host/ENA (`ethtool`) + 16 `PolymarketBot/App` EMF metrics, Capacity Dashboard (`<stack>-capacity`), and 7 SNS-backed alarms.
- **Nightly Spot Parquet Converter (`polymarket-bot-parquet-converter`)**:
  - EventBridge Scheduler (`cron(30 2 * * ? *)`, **`02:30 UTC`**) triggers a Python 3.14 ARM64 Lambda launcher (`RetentionInDays: 14` LogGroup) that spins up an ephemeral **pure-Spot `c8g.4xlarge`** (fallback `m8g.4xlarge` Spot, no On-Demand fallback) running `convert-to-parquet.sh --jobs 4 --threads 4 -m 6GB` to merge & deduplicate yesterday's `raw/` into canonical `parquet/` + manifest (`~7 min`, `~$0.03/day`), publishes `PolymarketBot/Converter` metrics (1h rolling 25/25 alarm), and self-terminates.
- **Zero-SSH Operations**: All administration, deployments, diagnostics, and latency benchmarks run exclusively via **AWS Systems Manager (SSM)** (`ssm:SendCommand` / `AWS-StartPortForwardingSession`).

---

## 3. Day-2 Code Release & Blue/Green Rotation Workflows (Bash)

### Application Release (In-Place Cooperative Restart + Auto-Rollback)
Never recreate EC2 instances for application updates; `deploy-bot.sh` auto-detects the active Blue/Green EC2 instance via `PolymarketBotEip`:

```bash
# 1. Build SemVer release artifacts (./bot/target/quarkus-app/app/bot-{x.y.z}.jar):
./mvnw -B release:clean release:prepare -DpushChanges=false

# 2. Package bot-{x.y.z}.tar.gz, upload to S3, deploy via SSM with cooperative drain & auto-rollback:
./infra/deploy-bot.sh
```

### Zero-Downtime Infrastructure / AMI / Instance-Type Rotation (Blue/Green)
Whenever CloudFormation requires EC2 replacement (AL2023 AMI update, instance type change, AZ change), use `infra/blue-green-rotate.sh` for **0 seconds of market-data collection loss** and zero LIVE split-brain:

```bash
# Preview Blue/Green rotation plan without modifying AWS:
./infra/blue-green-rotate.sh --dry-run

# Execute overlapping rotation across next 15m boundary (keeps old stack stopped for rollback):
./infra/blue-green-rotate.sh
```

---

## 4. Service-Specific Runbooks (Progressive References)

Read **only** the reference document relevant to your current task:

- **[references/polymarket-bot.md](references/polymarket-bot.md)**: CloudFormation stacks (`polymarket-bot-base.yaml`, `polymarket-bot-ec2.yaml`, `polymarket-bot-parquet-converter.yaml`), `c8g.xlarge` 4-core pinning, ZGC flags, Blue/Green rotation mechanics, and auto-rollback.
- **[references/operations.md](references/operations.md)**: Unified dashboard/telemetry endpoints, SSM port forwarding, CloudWatch log tailing, and S3 Parquet downloading.
