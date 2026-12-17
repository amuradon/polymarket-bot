package cz.polymarket.bot.calculator;

/**
 * Quantitative trading performance metrics aggregated primarily on the economic unit of a traded market candle
 * ({@code intervalStartSec}), alongside fill-level volume and edge summaries.
 * Continuously computed identically across Backtesting, Paper Trading, and Live Trading.
 *
 * @param tradedCandles          count of distinct market candles with at least one closed trade record
 * @param winningCandles         traded candles with positive net PnL ({@code > 1e-9})
 * @param losingCandles          traded candles with negative net PnL ({@code < -1e-9})
 * @param breakevenCandles       traded candles with exact breakeven net PnL ({@code |netPnl| <= 1e-9})
 * @param totalFills             total closed {@code TradeRecord} rows across all traded candles
 * @param winRatePct             percentage of winning candles over decided ({@code winning + losing}) candles
 * @param totalNetPnl            cumulative net profit/loss in USD after fees/rebates
 * @param totalFees              cumulative fees in USD (negative when maker rebates exceed fees)
 * @param grossPnl               cumulative gross profit/loss in USD before fees ({@code totalNetPnl + totalFees})
 * @param grossProfit            sum of positive per-candle net PnL in USD
 * @param grossLoss              sum of absolute negative per-candle net PnL in USD
 * @param profitFactor           ratio of per-candle {@code grossProfit / grossLoss} (capped at {@code 999.99} when loss-free)
 * @param maxDrawdownUsd         maximum peak-to-trough drawdown in USD on the per-candle equity curve
 * @param maxDrawdownPct         maximum peak-to-trough drawdown in percent on the per-candle equity curve
 * @param expectedValuePerCandle average net PnL in USD per traded candle
 * @param avgEdgeAtFill          share-weighted average signed expected edge at fill in {@code $/share}
 * @param sharpeRatio            annualized Sharpe ratio on per-candle equity returns
 * @param sortinoRatio           annualized Sortino ratio using true downside semi-deviation below {@code 0.0}
 * @param initialCapital         starting capital in USD
 * @param finalBalance           ending equity balance in USD ({@code initialCapital + totalNetPnl})
 */
public record PerformanceMetrics(
        int tradedCandles,
        int winningCandles,
        int losingCandles,
        int breakevenCandles,
        int totalFills,
        double winRatePct,
        double totalNetPnl,
        double totalFees,
        double grossPnl,
        double grossProfit,
        double grossLoss,
        double profitFactor,
        double maxDrawdownUsd,
        double maxDrawdownPct,
        double expectedValuePerCandle,
        double avgEdgeAtFill,
        double sharpeRatio,
        double sortinoRatio,
        double initialCapital,
        double finalBalance
) {
    /**
     * Returns zeroed performance metrics anchored at {@code initialCapital}.
     *
     * @param initialCapital starting capital in USD
     * @return empty {@link PerformanceMetrics}
     */
    public static PerformanceMetrics empty(double initialCapital) {
        return new PerformanceMetrics(
                0, 0, 0, 0, 0,
                0.0, 0.0, 0.0, 0.0, 0.0, 0.0,
                0.0, 0.0, 0.0, 0.0, 0.0,
                0.0, 0.0,
                initialCapital, initialCapital
        );
    }
}
