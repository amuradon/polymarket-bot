package cz.polymarket.bot.domain;

import cz.polymarket.bot.strategy.TradeDirection;

/**
 * Immutable record representing an executed trade.
 * Shared across Backtest, Paper, and Live trading engines to guarantee zero discrepancy.
 *
 * @param entryTimeUtc      ISO-8601 UTC timestamp of position entry (earliest leg entry for {@code Paired Merge})
 * @param intervalStartSec  candle start timestamp in epoch seconds UTC
 * @param side              traded outcome direction ({@link TradeDirection#UP}, {@link TradeDirection#DOWN}, or {@link TradeDirection#PAIRED})
 * @param entryPrice        actual execution fill price (or combined pair entry price for {@code Paired Merge})
 * @param exitPrice         realized exit/settlement price ({@code 1.00}, {@code 0.00}, or early-exit sell price)
 * @param sizeUsd           entry notional cost basis in USD (excluding fees)
 * @param shares            closed share quantity
 * @param feeUsd            allocated entry and exit fee in USD (negative for maker rebates)
 * @param netPnl            realized net profit/loss in USD ({@code payout - sizeUsd - feeUsd})
 * @param exitReason        human-readable exit or resolution classification
 * @param modelProbability  probability of {@code $1.00} payout evaluated at fill time ({@code 1.00} for deterministic {@code Paired Merge})
 * @param marketPrice       CLOB reference price at fill time (mid for maker fills, ask for taker fills, or combined pair entry price for {@code Paired Merge})
 * @param edge              signed expected edge at fill ({@code modelProbability - entryPrice}; negative on adverse fills, slippage, or underwater merges)
 * @param isWin             {@code true} when {@code netPnl > 0.0}
 * @param balanceAfterTrade cumulative realized account equity in USD after this trade
 */
public record TradeRecord(
        String entryTimeUtc,
        long intervalStartSec,
        TradeDirection side,
        double entryPrice,
        double exitPrice,
        double sizeUsd,
        double shares,
        double feeUsd,
        double netPnl,
        String exitReason,
        double modelProbability,
        double marketPrice,
        double edge,
        boolean isWin,
        double balanceAfterTrade
) {
    public TradeRecord {
        if (entryPrice <= 0 || exitPrice < 0) {
            throw new IllegalArgumentException("Prices cannot be negative or zero for entry: entry=" + entryPrice + ", exit=" + exitPrice);
        }
        if (sizeUsd <= 0 || shares <= 0) {
            throw new IllegalArgumentException("Trade size and shares must be positive: size=" + sizeUsd + ", shares=" + shares);
        }
    }
}
