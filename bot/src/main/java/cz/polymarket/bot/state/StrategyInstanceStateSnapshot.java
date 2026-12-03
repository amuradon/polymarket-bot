package cz.polymarket.bot.state;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import cz.polymarket.bot.engine.Position;
import cz.polymarket.bot.engine.StrategyInstanceConfig;

import java.util.List;

/**
 * Persisted runtime state for a single configured strategy instance inside {@link RuntimeStateSnapshot} schema v2.
 * <p>
 * Note: {@code config.mode()} ALWAYS stores the configured operating mode ({@code LIVE}, {@code PAPER}, or {@code OFF}),
 * never a transient cooperative-restart state such as {@code WAITING_FOR_RESTART}.
 *
 * @param config                 instance configuration (mode, timeframe, capital allocation, parameter overrides)
 * @param cashBalanceUsd         available uninvested cash balance in USD
 * @param realizedEquityUsd      cumulative realized equity in USD
 * @param activeCandleStartSec   candle start epoch seconds associated with {@code openPositions}
 * @param openPositions          open positions belonging to this instance
 * @param reconciliationWarning  optional fail-safe warning set when startup CLOB reconciliation detected a discrepancy
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record StrategyInstanceStateSnapshot(
        StrategyInstanceConfig config,
        double cashBalanceUsd,
        double realizedEquityUsd,
        long activeCandleStartSec,
        List<Position> openPositions,
        String reconciliationWarning
) {

    /**
     * Normalizes nullable collections and strings on deserialization.
     */
    public StrategyInstanceStateSnapshot {
        openPositions = openPositions != null ? List.copyOf(openPositions) : List.of();
        reconciliationWarning = reconciliationWarning != null ? reconciliationWarning : "";
    }
}
