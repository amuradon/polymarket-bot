package cz.polymarket.bot.backtest.engine;

import cz.polymarket.bot.backtest.data.BacktestRunConfig;
import cz.polymarket.bot.backtest.data.MarketEquityPoint;
import cz.polymarket.bot.calculator.ExecutionMetrics;
import cz.polymarket.bot.calculator.PerformanceMetrics;
import cz.polymarket.bot.domain.TradeRecord;

import java.time.Instant;
import java.util.List;

/**
 * Encapsulates the complete backtest simulation outcome, including resolved configuration,
 * summary performance metrics, execution lifecycle counters, per-market equity progression,
 * individual trade records, and incremental merge metadata.
 *
 * @param runId              unique persistent run identifier
 * @param label              human-readable label for the run
 * @param strategyName       name of the evaluated trading strategy
 * @param symbol             evaluated trading symbol
 * @param executionTimeUtc   timestamp when the simulation completed
 * @param durationMs         simulation wall-clock duration in milliseconds
 * @param totalMarkets       count of evaluated market intervals
 * @param config             resolved configuration snapshot of the run
 * @param metrics            summary per-candle performance metrics (PnL, WR, PF, DD, Sharpe, Sortino, AvgEdge)
 * @param executionMetrics   aggregated order lifecycle and maker execution counters
 * @param marketPoints       per-market equity progression across all evaluated markets
 * @param trades             complete list of executed trade records
 * @param mergedIntoExisting {@code true} if results were merged into an existing run with matching configuration
 * @param skippedDays        count of UTC days skipped because they were already persisted in the matching run
 */
public record BacktestResult(
        String runId,
        String label,
        String strategyName,
        String symbol,
        Instant executionTimeUtc,
        long durationMs,
        int totalMarkets,
        BacktestRunConfig config,
        PerformanceMetrics metrics,
        ExecutionMetrics executionMetrics,
        List<MarketEquityPoint> marketPoints,
        List<TradeRecord> trades,
        boolean mergedIntoExisting,
        int skippedDays
) {
}
