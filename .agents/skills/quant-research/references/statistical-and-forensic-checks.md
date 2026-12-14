# Statistical Rigor, Bias Audits & Forensic Attribution Reference

Load this reference when validating statistical significance, auditing backtest
realism, analyzing post-fill markout, or investigating LIVE-vs-Backtest
divergence.

---

## 1. Statistical Significance & Minimum Sample Sizes

- **Cluster-Robust Returns (Never Use Per-Fill t-Stats)**: Individual fills
  inside the same 5m/15m market (or consecutive correlated candles) are heavily
  autocorrelated. Compute `t-statistics`, Sharpe ratios, and block-bootstrap
  confidence intervals on **per-market** or **per-day** PnL series, never raw
  fill rows.
- **Binary Outcome Variance Reality Check**: On ~50/50 binary markets, a single
  unhedged directional bet has standard deviation $\sigma \approx 0.50$. To
  detect a `+2¢` (`+0.02`) directional edge at 95% confidence ($t \ge 2$)
  requires roughly:
  $$N \approx \left(\frac{2 \times 0.50}{0.02}\right)^2 = 2{,}500 \text{ independent bets}$$
  Paired market making lowers variance via hedged pairs, while **post-fill
  markout** (`+5 s` / `+30 s` fair-value change) dramatically increases
  statistical power compared to noisy binary expiry outcomes.
- **Multi-Regime Coverage**: Require positive or controlled behavior across at
  least 3 distinct volatility/trend regimes (calm chop, directional trend,
  crash/rebound). Reject strategies whose cumulative PnL disappears when the top
  1–2 best days are removed.

---

## 2. Overfitting, Multiple Testing & Selection Bias

- **Track Trial Count ($M$)**: Running 200 parameter combinations on 15–30 days
  virtually guarantees finding a high in-sample Sharpe by chance alone
  (Bailey–López de Prado *Deflated Sharpe Ratio* / *Probability of Backtest
  Overfitting*). Keep an explicit Experiment Ledger of every variant tested,
  including rejected ones.
- **Walk-Forward Efficiency (WFE)**: Measure `OOS_Edge / IS_Edge` (or
  `OOS_Sharpe / IS_Sharpe`). Healthy strategies typically retain `>= 50%` of
  their in-sample edge out-of-sample. Sharp IS→OOS collapse signals overfitting.
- **Sensitivity Grid Check**: Test every numeric parameter at `-30%`, `-15%`,
  `0%`, `+15%`, `+30%`. Require smooth, monotonic or plateau behavior — never
  pick a lone local maximum surrounded by negative neighbors.

---

## 3. Lookahead, Data-Leakage & Microstructure Bias Checklist

Audit every strategy and backtest pipeline against these 7 failure modes:

1. **Timestamp Causality**: Confirm `t_exchange_event + network_delay <= t_decision`,
   `t_decision + outbound_delay <= t_book_arrival`, and
   `t_decision + submit_rtt <= t_ack_arrival`. Never react to exchange
   timestamps before the local receipt timestamp.
2. **Causal Feature Normalization**: Volatility (`sigma`), basis EMAs, median
   spreads, or regime classifiers must use strictly past rolling/expanding
   windows — never full-day or full-dataset statistics.
3. **Queue-Priority Optimism**: In passive market making, real live orders sit
   at the back of existing L2 peer queues on favorable fills and at the front
   during adverse sweeps when smarter peers cancel first. Always compare
   `TRADE_CORRELATED_FIFO` against `CONSERVATIVE_LOWER_BOUND` (strict L2
   cross-through ignoring untyped `event_code = 3` timestamps).
4. **Self-Inflicted Latency / Rate-Limit Congestion**: High-frequency ladder
   churn (`> 1–2` REST calls/sec sustained) degrades `LIVE_ORDER` RTT far beyond
   quiet `PROBE` latency, causing `ALREADY_CANCELED`, `EARLY_MISS`, and timeout
   cascades. Measure requests-per-filled-share and cap churn.
5. **Selection Bias in Fill-Only Data**: Analyzing external wallets or live CSV
   fills without resting-order logs only observes conditioned executions (filled
   orders), which biases apparent win rate and price offsets.
6. **Fee & Rebate Separation**: Always verify positive **Gross Edge** (or
   explicitly model exact Polymarket maker rebate curves separately from Gross
   PnL) so fee-tier changes do not silently invert profitability.
7. **Market-Clock & Boundary Consistency**: Confirm exact outcome-resolution
   agreement (`0` outcome mismatches between live settlements and backtest
   oracle resolution).

---

## 4. Forensic PnL Attribution & Markout Playbook

When evaluating any backtest or diagnosing `LIVE` vs. `BACKTEST` gaps:

1. **Post-Fill Markout (Gold Standard for Adverse Selection)**:
   For each fill at price $p_{\text{fill}}$ at time $t$ with direction sign
   $d \in \{+1\ (\text{BUY}), -1\ (\text{SELL})\}$, compute:
   $$\text{Markout}(\Delta t) = d \cdot \bigl(P_{\text{mid/fair}}(t + \Delta t) - p_{\text{fill}}\bigr)$$
   at $\Delta t \in \{1\text{ s}, 5\text{ s}, 30\text{ s}, \text{expiry}\}$.
   - Positive `+1 s / +5 s` markout = genuine spread capture / favorable fills.
   - Steeply negative `+1 s / +5 s` markout = **toxic adverse selection** (being
     picked off before cancels land).
2. **Paired vs. Directional Decomposition (Per Market, `BUY`-and-Hold / Merge)**:
   Let $P = \min(Q_{\text{Up}}, Q_{\text{Down}})$. When $P > 0$, define
   $\text{PairCost} = \overline{p}_{\text{Up}} + \overline{p}_{\text{Down}}$ and:
   $$\text{PairPnL} = P \cdot (1 - \text{PairCost}), \qquad \text{DirPnL} = \text{GrossPnL} - \text{PairPnL}$$
   (When $P = 0$, the empty leg's VWAP is undefined, $\text{PairPnL} = 0$, and
   $\text{DirPnL} = \text{GrossPnL}$.)
   Track whether profit comes from locked spread (`PairCost < 1.00`) or
   directional forecasting (`DirPnL > 0`), and verify neither engine masks
   catastrophic bleed in the other.
3. **Bucket & Calibration Slices**:
   - Price buckets: `0.01–0.15`, `0.15–0.35`, `0.35–0.65 (ATM)`, `0.65–0.85`,
     `0.85–0.99`. Check calibration gap `(model_prob - actual_WR)` and realized
     edge `(actual_WR - avg_entry_px)`.
   - `tau` buckets: `240–300 s`, `180–240 s`, `120–180 s`, `60–120 s`,
     `30–60 s`, `0–30 s` (for `5m` candles; extend buckets up to `900 s` for
     `15m` markets).
4. **LIVE vs. Backtest Fill Matching**:
   Match fills on `(market, side)` within `±3 s` and `±2¢` into three disjoint
   buckets: **Matched** (measures pure price/slippage gap), **LIVE-ONLY**
   (exposes cancel-race toxic fills missed by simulator), and **BT-ONLY**
   (exposes optimistic FIFO fills missed in live queues).

---

## 5. Risk, Sizing & Capacity Scaling

- **Fractional Kelly & Risk-of-Ruin**: Size exposure conservatively
  (`0.10–0.25×` fractional Kelly) based on **worst-case correlated drawdown**,
  not backtest average return. Account for simultaneous correlation across
  overlapping timeframes (`5m`/`15m`) or assets (`BTC`/`ETH`/`SOL`).
- **Capacity Ceiling Detection**: During staged scaling (`lotShares` step-ups),
  monitor `fill_rate`, `avg_entry_px - mid`, and `+5 s` markout. Stop scaling
  once marginal shares show deteriorating markout or increased self-impact.
- **Explicit Kill-Switches**: Pre-define automated drawdown throttles (e.g.
  lot-size step-down on rolling drawdown breach, hard daily stop, CLOB RTT spike
  pause, and stale-book cancellation) before capital is deployed.
