package cz.polymarket.bot.state;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import cz.polymarket.bot.engine.Position;
import cz.polymarket.bot.engine.StrategyInstanceConfig;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Persisted runtime state for a single configured strategy instance inside {@link RuntimeStateSnapshot} schema v2.
 * <p>
 * Note: {@code config.mode()} ALWAYS stores the configured operating mode ({@code LIVE}, {@code PAPER}, or {@code OFF}),
 * never a transient cooperative-restart state such as {@code WAITING_FOR_RESTART}.
 *
 * @param config                    instance configuration (executionMode, mode, timeframe, capital allocation, overrides)
 * @param cashBalanceUsd            available uninvested cash balance in USD
 * @param realizedEquityUsd         cumulative realized equity in USD
 * @param activeCandleStartSec      candle start epoch seconds associated with {@code openPositions}
 * @param openPositions             open positions belonging to this instance
 * @param reconciliationWarning     optional fail-safe warning set when startup CLOB reconciliation detected a discrepancy
 * @param livePendingMergeUsd       pending {@code LIVE} {@code MERGE} proceeds awaiting on-chain confirmation in USD
 * @param livePendingRedeemByCandle per-candle pending {@code LIVE} {@code REDEEM} payouts in USD
 * @param unmergedPairedPayoutUsd   deferred unmerged paired payout in USD awaiting post-candle {@code REDEEM}
 * @param queuedSettlementUsd       simulated delayed settlement proceeds awaiting release in USD ({@code PAPER})
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record StrategyInstanceStateSnapshot(
        StrategyInstanceConfig config,
        double cashBalanceUsd,
        double realizedEquityUsd,
        long activeCandleStartSec,
        List<Position> openPositions,
        String reconciliationWarning,
        double livePendingMergeUsd,
        Map<Long, Double> livePendingRedeemByCandle,
        double unmergedPairedPayoutUsd,
        double queuedSettlementUsd
) {

    /**
     * Normalizes nullable collections, strings, and non-negative settlement fields on deserialization.
     */
    public StrategyInstanceStateSnapshot {
        openPositions = openPositions != null ? List.copyOf(openPositions) : List.of();
        reconciliationWarning = reconciliationWarning != null ? reconciliationWarning : "";
        livePendingMergeUsd = (Double.isFinite(livePendingMergeUsd) && livePendingMergeUsd > 0.0)
                ? livePendingMergeUsd : 0.0;
        if (livePendingRedeemByCandle != null && !livePendingRedeemByCandle.isEmpty()) {
            Map<Long, Double> clean = new LinkedHashMap<>();
            for (Map.Entry<Long, Double> entry : livePendingRedeemByCandle.entrySet()) {
                Long candleSec = entry.getKey();
                Double amt = entry.getValue();
                if (candleSec != null && candleSec > 0L && amt != null && Double.isFinite(amt) && amt > 0.0) {
                    clean.put(candleSec, amt);
                }
            }
            livePendingRedeemByCandle = Collections.unmodifiableMap(clean);
        } else {
            livePendingRedeemByCandle = Map.of();
        }
        unmergedPairedPayoutUsd = (Double.isFinite(unmergedPairedPayoutUsd) && unmergedPairedPayoutUsd > 0.0)
                ? unmergedPairedPayoutUsd : 0.0;
        queuedSettlementUsd = (Double.isFinite(queuedSettlementUsd) && queuedSettlementUsd > 0.0)
                ? queuedSettlementUsd : 0.0;
    }
}
