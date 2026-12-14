---
name: quant-research
description: >-
  Quantitative research methodology and validation guardrails for designing,
  backtesting, auditing, and deploying trading strategies (parsimony/5-6 parameter
  cap, pre-registered economic hypotheses, pessimistic simulator calibration,
  walk-forward/OOS discipline, latency stress testing, post-fill markout and PnL
  decomposition, anti-overfitting/multiple-testing controls, Micro-Live parity
  validation, and staged scaling). Use whenever designing or modifying a trading
  strategy, running parameter sweeps or backtests, auditing live-vs-backtest
  divergence, evaluating external reference wallets, or deciding live deployment
  or position scaling.
---

# Quantitative Research & Strategy Validation Protocol

Apply these mandatory gates in order whenever researching, modifying, auditing,
or promoting a trading strategy. For statistical formulas, markout diagnostics,
and full bias checklists, load
[references/statistical-and-forensic-checks.md](references/statistical-and-forensic-checks.md).

## Gate 0: Pre-Registration & Economic First Principles

1. **State the Economic Edge First**: Before writing code or running backtests,
   explicitly answer: *Who is on the other side of this trade, why are they
   willing to pay this edge, and why does it survive latency and fees?*
2. **Pre-Register Pass/Fail Criteria**: Define quantitative Go/No-Go thresholds
   (OOS gross edge, 2× latency survival, max drawdown, Micro-Live parity
   tolerance) **before** inspecting results. Never move goalposts post hoc.
3. **External Wallets Are Inspiration, Never Targets**: Never reverse-engineer
   another wallet 1:1 from public trade-prints (fill-only logs hide ~95% of
   cancelled quotes, queue positions, off-chain signals, and version changes).
   Use external wallets strictly to generate falsifiable hypotheses and sanity
   checks.

## Gate 1: Simulator Realism ("Repair the Mirror" First)

1. **Calibrate Simulator Before Optimizing Strategy**: If live trade records and
   recorded latency archives exist, verify `LIVE ≈ BACKTEST` parity first. Never
   tune a strategy against a simulator that shows profit where live loses.
2. **Default to Pessimistic Execution**:
   - Stress-test maker strategies under `CONSERVATIVE_LOWER_BOUND` (strict L2
     cross-through without untyped `event_code = 3` correlation, or conservative
     FIFO queue penalties), not only optimistic touch/trade-correlated fills.
   - Replay realistic `LIVE_ORDER` latency distributions (including burst
     congestion, intra-candle open-minute latency spikes, `ALREADY_CANCELED`,
     and 4s timeouts), not just quiet `PROBE` medians — high-churn strategies
     degrade their own P90 latency far beyond quiet probe baselines.
   - Always report **Gross PnL** separately from **Fees / Maker Rebates**.
3. **Too-Good-To-Be-True Alarm**: Treat extreme backtest Sharpe (`> 5–10`
   annualized on daily returns), near-zero drawdown, or edge concentrated in
   1–2 outlier days as a **bug, leakage, or fill-optimism red flag** requiring
   immediate audit before proceeding.

## Gate 2: Parsimony, Ablation & Parameter Plateaus

1. **Simplicity Budget ("300 Lines / Max 5–6 Parameters")**: Target `200–400`
   lines of core logic and **at most 5–6 orthogonal, physically meaningful
   parameters**. Reject micro-adjustments smaller than typical execution noise
   (e.g. `0.5¢` tweaks under `150–1,500 ms` CLOB latency).
2. **Strict Ablation Requirement**: Every added feature or parameter must prove
   statistically meaningful improvement on **Out-of-Sample** data under
   pessimistic execution. If removing it does not consistently hurt across
   regimes, delete it.
3. **Parameter Plateau Test**: Perturb each key parameter by `±20–30%`. A real
   edge sits on a broad flat plateau; a sharp peak ("needle in a haystack") is
   overfit noise and must be rejected.

## Gate 3: Temporal Validation, Causality & Multiple-Testing Discipline

1. **Strict Chronological Split & Walk-Forward**: Partition history strictly by
   time into Train / Validation / **untouched Out-of-Sample (OOS)** holdout (and
   use rolling Walk-Forward across regimes). **Zero parameter tuning on OOS** —
   once inspected, OOS is spent.
2. **Causality & Leakage Audit**: Verify monotonic causality
   (`t_signal + feed_lag <= t_decision` and
   `t_decision + outbound_delay <= t_clob_match`). All rolling volatility,
   EMA, basis, or regime statistics must be strictly causal (never normalized by
   full-day or full-dataset distributions).
3. **Multiple-Testing & Experiment Ledger**: Log *every* tested hypothesis and
   grid trial (including failures). Account for trial count $M$ (data snooping /
   Deflated Sharpe intuition); never run blind high-dimensional grid searches on
   short datasets.

## Gate 4: Latency Stress, PnL Attribution & Built-In Risk Guardrails

1. **Latency, Churn & Congestion Stress Test**: Run every candidate at `1×`,
   `2×`, and `3×` latency. If edge collapses under realistic latency spikes
   (`+250 ms` to `+1,000 ms`), the strategy is a fragile latency-arb — redesign
   for deeper, lower-churn quoting rather than BBO cancel-races.
2. **Order-Churn & Cancel-to-Fill Discipline**: High request frequency and
   excessive cancel-to-fill ratios trigger per-signer token-bucket queuing,
   gateway/Cloudflare silent delay throttling, and `2–3×` P90 latency / timeout
   amplification (and risk exchange anti-spam penalties). Design explicitly for
   low requests-per-filled-share (wider cooldowns/hysteresis, fewer ladder
   rungs, bulk cancels) and account for intra-candle congestion cycles (e.g.
   heavy `5m` open-minute CLOB load).
3. **Mandatory Multi-Dimensional Attribution**: Never judge by a single net PnL
   figure. Always inspect:
   - **Gross PnL vs. Maker Rebates / Fees**
   - **Paired (`PairPnL`, `Pair Cost`) vs. Directional (`DirPnL`)**
   - **Price/Probability buckets**, **Time-to-expiry (`tau`) buckets**, and
     **Market-regime slices** (high-vol trend, low-vol chop, crash, rebound)
   - **Post-Fill Markout** (`+1 s`, `+5 s`, `+30 s`, expiry) to quantify adverse
     selection directly.
4. **Mandatory Day-1 Guardrails**: Every live candidate must include an
   order-churn rate limiter and cancel-to-fill budget (anti-self-congestion),
   latency-spike widening or pause, hard net-inventory cap, stale-feed/disconnect
   guard, and a rolling drawdown / daily-loss throttle (lot step-down or
   kill-switch).

## Gate 5: Micro-Live Validation & Staged Scaling

1. **Fixed-Sample Micro-Live**: Deploy first at minimum allowed size (e.g.
   `lotShares = 5`) over a pre-committed sample (`500+` markets or `5–7`
   continuous days). Do not manually stop early due to normal variance unless an
   automated kill-switch trips.
2. **Primary Micro-Live KPI Is Parity & Execution Health, Not Dollars**: Verify
   that live `Gross Edge (¢/sh)`, win rate by price bucket, `Pair Cost`,
   post-fill markout, cancel-to-fill ratio, timeout/miss rates, and
   `LIVE_ORDER` vs. `PROBE` median/P90 RTT match expectations and show no
   self-inflicted congestion or per-address throttling.
3. **Staged Scaling & One-Hypothesis Iteration**: Scale size incrementally
   (`5 → 10 → 15 → ...`) while monitoring queue-priority decay and market impact
   (fractional Kelly / risk-of-ruin sizing). After launch, change at most **one
   hypothesis per iteration** and re-validate through Gates 2–5.
