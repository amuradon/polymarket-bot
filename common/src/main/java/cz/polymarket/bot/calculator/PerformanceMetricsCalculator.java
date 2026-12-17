package cz.polymarket.bot.calculator;

import cz.polymarket.bot.domain.TradeRecord;
import jakarta.enterprise.context.ApplicationScoped;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Calculates quantitative performance metrics from closed {@link TradeRecord} histories using each traded
 * market candle ({@link TradeRecord#intervalStartSec()}) as the primary economic risk/return unit.
 * <p>
 * Shared identically across backtesting, paper trading, and live trading so multi-fill maker strategies
 * (partial clips, 2-sided ladders, and paired merges) produce exact per-candle Win Rate, Profit Factor,
 * Max Drawdown, equity-normalized Sharpe Ratio, and true downside semi-deviation Sortino Ratio.
 */
@ApplicationScoped
public class PerformanceMetricsCalculator {

    private static final double PNL_EPS = 1e-9;
    private static final double STAT_EPS = 1e-12;
    private static final double RATIO_CAP = 999.99;
    private static final double SECONDS_PER_DAY = 86_400.0;
    private static final double DAYS_PER_YEAR = 365.25;
    private static final long MIN_INFERRED_STEP_SEC = 60L;
    private static final long DEFAULT_INFERRED_STEP_SEC = 300L;
    private static final long MAX_INFERRED_STEP_SEC = 900L;

    /**
     * Computes the elapsed observation window in fractional days covered by {@code trades} using exact
     * {@link TradeRecord#intervalStartSec()} epoch seconds (plus one inferred candle duration), avoiding
     * UTC-midnight calendar-day inflation on short overnight sessions.
     *
     * @param trades recorded trades
     * @return elapsed observation window in days ({@code > 0.0})
     */
    public static double computeElapsedDurationDays(List<TradeRecord> trades) {
        if (trades == null || trades.isEmpty()) {
            return 1.0;
        }
        TreeMap<Long, Boolean> uniqueStarts = new TreeMap<>();
        for (int i = 0, n = trades.size(); i < n; i++) {
            long startSec = trades.get(i).intervalStartSec();
            if (startSec > 0L) {
                uniqueStarts.put(startSec, Boolean.TRUE);
            }
        }
        if (uniqueStarts.size() < 2) {
            return 1.0;
        }
        long minStartSec = uniqueStarts.firstKey();
        long maxStartSec = uniqueStarts.lastKey();
        long minPositiveStep = Long.MAX_VALUE;
        long prev = -1L;
        for (Long ts : uniqueStarts.keySet()) {
            if (prev >= 0L) {
                long diff = ts - prev;
                if (diff > 0L && diff < minPositiveStep) {
                    minPositiveStep = diff;
                }
            }
            prev = ts;
        }
        long inferredStepSec = (minPositiveStep == Long.MAX_VALUE)
                ? DEFAULT_INFERRED_STEP_SEC
                : Math.clamp(minPositiveStep, MIN_INFERRED_STEP_SEC, MAX_INFERRED_STEP_SEC);
        long elapsedSec = Math.max(inferredStepSec, (maxStartSec - minStartSec) + inferredStepSec);
        return elapsedSec / SECONDS_PER_DAY;
    }

    /**
     * Computes quantitative performance metrics over {@code trades}, grouping multi-fill records chronologically
     * by {@link TradeRecord#intervalStartSec()} before calculating candle-level PnL, Drawdown, Sharpe, and Sortino.
     *
     * @param trades         list of closed trade records
     * @param initialCapital starting capital in USD
     * @param durationDays   elapsed observation window in days ({@code <= 0} derives from {@link #computeElapsedDurationDays(List)})
     * @return aggregated {@link PerformanceMetrics}
     */
    public PerformanceMetrics calculate(List<TradeRecord> trades, double initialCapital, double durationDays) {
        double safeInitialCapital = sanitizeDouble(initialCapital, 10_000.0);
        if (trades == null || trades.isEmpty()) {
            return PerformanceMetrics.empty(safeInitialCapital);
        }

        int totalFills = trades.size();
        double totalNetPnl = 0.0;
        double totalFees = 0.0;
        double weightedEdgeSum = 0.0;
        double weightedEdgeShares = 0.0;

        TreeMap<Long, CandleBucket> timedBuckets = new TreeMap<>();
        List<CandleBucket> untimedBuckets = null;

        for (int i = 0; i < totalFills; i++) {
            TradeRecord t = trades.get(i);
            totalNetPnl += t.netPnl();
            totalFees += t.feeUsd();

            if (Double.isFinite(t.edge()) && Double.isFinite(t.shares()) && t.shares() > 0.0) {
                weightedEdgeSum += t.edge() * t.shares();
                weightedEdgeShares += t.shares();
            }

            long startSec = t.intervalStartSec();
            if (startSec > 0L) {
                CandleBucket bucket = timedBuckets.get(startSec);
                if (bucket == null) {
                    bucket = new CandleBucket();
                    timedBuckets.put(startSec, bucket);
                }
                bucket.netPnl += t.netPnl();
            } else {
                if (untimedBuckets == null) {
                    untimedBuckets = new ArrayList<>(4);
                }
                CandleBucket synthetic = new CandleBucket();
                synthetic.netPnl = t.netPnl();
                untimedBuckets.add(synthetic);
            }
        }

        int untimedCount = untimedBuckets != null ? untimedBuckets.size() : 0;
        int tradedCandles = timedBuckets.size() + untimedCount;

        double[] candlePnls = new double[tradedCandles];
        int fillIdx = 0;
        for (Map.Entry<Long, CandleBucket> entry : timedBuckets.entrySet()) {
            candlePnls[fillIdx++] = entry.getValue().netPnl;
        }
        if (untimedBuckets != null) {
            for (int i = 0; i < untimedCount; i++) {
                candlePnls[fillIdx++] = untimedBuckets.get(i).netPnl;
            }
        }

        int winningCandles = 0;
        int losingCandles = 0;
        int breakevenCandles = 0;
        double grossProfit = 0.0;
        double grossLoss = 0.0;

        double currentBalance = safeInitialCapital;
        double peakBalance = safeInitialCapital;
        double maxDrawdownUsd = 0.0;
        double maxDrawdownPct = 0.0;
        double returnDenomFloor = Math.max(safeInitialCapital * 0.01, 1.0);

        double[] candleReturns = new double[tradedCandles];

        for (int i = 0; i < tradedCandles; i++) {
            double candlePnl = candlePnls[i];
            if (candlePnl > PNL_EPS) {
                winningCandles++;
                grossProfit += candlePnl;
            } else if (candlePnl < -PNL_EPS) {
                losingCandles++;
                grossLoss += -candlePnl;
            } else {
                breakevenCandles++;
            }

            double equityBefore = currentBalance;
            currentBalance += candlePnl;
            if (currentBalance > peakBalance) {
                peakBalance = currentBalance;
            }
            double ddUsd = peakBalance - currentBalance;
            double ddPct = peakBalance > 0.0 ? (ddUsd / peakBalance * 100.0) : 0.0;
            if (ddUsd > maxDrawdownUsd) {
                maxDrawdownUsd = ddUsd;
            }
            if (ddPct > maxDrawdownPct) {
                maxDrawdownPct = ddPct;
            }

            double denom = Math.max(equityBefore, returnDenomFloor);
            candleReturns[i] = candlePnl / denom;
        }

        int decidedCandles = winningCandles + losingCandles;
        double winRatePct = decidedCandles > 0 ? ((double) winningCandles / decidedCandles * 100.0) : 0.0;
        double grossPnl = totalNetPnl + totalFees;

        double profitFactor;
        if (grossLoss > PNL_EPS) {
            profitFactor = grossProfit / grossLoss;
        } else if (grossProfit > PNL_EPS) {
            profitFactor = RATIO_CAP;
        } else {
            profitFactor = 0.0;
        }

        double expectedValuePerCandle = tradedCandles > 0 ? (totalNetPnl / tradedCandles) : 0.0;
        double avgEdgeAtFill = weightedEdgeShares > 0.0 ? (weightedEdgeSum / weightedEdgeShares) : 0.0;

        double sharpe = 0.0;
        double sortino = 0.0;
        if (tradedCandles > 1) {
            double sumRet = 0.0;
            for (double r : candleReturns) {
                sumRet += r;
            }
            double meanRet = sumRet / tradedCandles;

            double varRet = 0.0;
            double downsideSumSq = 0.0;
            for (double r : candleReturns) {
                double d = r - meanRet;
                varRet += d * d;
                if (r < 0.0) {
                    downsideSumSq += r * r;
                }
            }
            double stdRet = Math.sqrt(varRet / (tradedCandles - 1));
            double downsideSemiDev = Math.sqrt(downsideSumSq / tradedCandles);

            double days = (Double.isFinite(durationDays) && durationDays > 0.0)
                    ? durationDays
                    : computeElapsedDurationDays(trades);
            double candlesPerYear = tradedCandles * (DAYS_PER_YEAR / days);
            double annualizationFactor = Math.sqrt(candlesPerYear);

            if (stdRet > STAT_EPS) {
                sharpe = (meanRet / stdRet) * annualizationFactor;
            }
            if (downsideSemiDev > STAT_EPS) {
                sortino = (meanRet / downsideSemiDev) * annualizationFactor;
            } else if (meanRet > STAT_EPS) {
                sortino = RATIO_CAP;
            }
        }

        return new PerformanceMetrics(
                tradedCandles,
                winningCandles,
                losingCandles,
                breakevenCandles,
                totalFills,
                sanitizeDouble(winRatePct, 0.0),
                sanitizeDouble(totalNetPnl, 0.0),
                sanitizeDouble(totalFees, 0.0),
                sanitizeDouble(grossPnl, 0.0),
                sanitizeDouble(grossProfit, 0.0),
                sanitizeDouble(grossLoss, 0.0),
                sanitizeDouble(profitFactor, 0.0),
                sanitizeDouble(maxDrawdownUsd, 0.0),
                sanitizeDouble(maxDrawdownPct, 0.0),
                sanitizeDouble(expectedValuePerCandle, 0.0),
                sanitizeDouble(avgEdgeAtFill, 0.0),
                sanitizeDouble(sharpe, 0.0),
                sanitizeDouble(sortino, 0.0),
                safeInitialCapital,
                sanitizeDouble(currentBalance, safeInitialCapital)
        );
    }

    private static double sanitizeDouble(double val, double defaultValue) {
        if (Double.isNaN(val) || Double.isInfinite(val)) {
            return defaultValue;
        }
        return val;
    }

    private static final class CandleBucket {
        double netPnl;
    }
}
