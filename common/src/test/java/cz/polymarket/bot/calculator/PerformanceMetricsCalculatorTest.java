package cz.polymarket.bot.calculator;

import cz.polymarket.bot.domain.TradeRecord;
import cz.polymarket.bot.strategy.TradeDirection;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

class PerformanceMetricsCalculatorTest {

    private PerformanceMetricsCalculator calculator;

    @BeforeEach
    void setUp() {
        calculator = new PerformanceMetricsCalculator();
    }

    @Test
    @DisplayName("Should return empty metrics when trades list is empty")
    void shouldReturnEmptyMetricsWhenTradesEmpty() {
        PerformanceMetrics metrics = calculator.calculate(Collections.emptyList(), 10000.0, 1.0);

        assertThat(metrics.tradedCandles()).isZero();
        assertThat(metrics.winningCandles()).isZero();
        assertThat(metrics.losingCandles()).isZero();
        assertThat(metrics.breakevenCandles()).isZero();
        assertThat(metrics.totalFills()).isZero();
        assertThat(metrics.winRatePct()).isZero();
        assertThat(metrics.totalNetPnl()).isZero();
        assertThat(metrics.avgEdgeAtFill()).isZero();
        assertThat(metrics.initialCapital()).isEqualTo(10000.0);
        assertThat(metrics.finalBalance()).isEqualTo(10000.0);
        assertThat(metrics.maxDrawdownUsd()).isZero();
        assertThat(metrics.maxDrawdownPct()).isZero();
        assertThat(metrics.sharpeRatio()).isZero();
        assertThat(metrics.sortinoRatio()).isZero();
    }

    @Test
    @DisplayName("Should calculate per-candle win rate, PnL, fees, profit factor, EV/candle, and share-weighted avgEdgeAtFill")
    void shouldCalculateBasicPerCandlePerformanceMetrics() {
        TradeRecord trade1 = new TradeRecord(
                "2026-08-07T00:00:00Z", 1723000000L, TradeDirection.UP,
                0.50, 1.00, 100.0, 200.0, 3.5, 96.5,
                "Resolution (TWAP Oracle)", 0.65, 0.50, 0.15, true, 10096.5
        );
        TradeRecord trade2 = new TradeRecord(
                "2026-08-07T00:15:00Z", 1723000900L, TradeDirection.DOWN,
                0.50, 0.00, 100.0, 200.0, 3.5, -103.5,
                "Resolution (TWAP Oracle)", 0.65, 0.50, 0.15, false, 9993.0
        );
        TradeRecord trade3 = new TradeRecord(
                "2026-08-07T00:30:00Z", 1723001800L, TradeDirection.UP,
                0.60, 0.70, 100.0, 100.0, 4.0, 12.67,
                "Take Profit (0.70)", 0.70, 0.60, 0.10, true, 10005.67
        );

        PerformanceMetrics metrics = calculator.calculate(List.of(trade1, trade2, trade3), 10000.0, 1.0);

        assertThat(metrics.tradedCandles()).isEqualTo(3);
        assertThat(metrics.winningCandles()).isEqualTo(2);
        assertThat(metrics.losingCandles()).isEqualTo(1);
        assertThat(metrics.breakevenCandles()).isZero();
        assertThat(metrics.totalFills()).isEqualTo(3);
        assertThat(metrics.winRatePct()).isCloseTo(66.6667, within(0.001));

        double expectedNetPnl = 96.5 - 103.5 + 12.67;
        assertThat(metrics.totalNetPnl()).isCloseTo(expectedNetPnl, within(0.01));
        assertThat(metrics.totalFees()).isCloseTo(11.0, within(0.01));
        assertThat(metrics.grossPnl()).isCloseTo(expectedNetPnl + 11.0, within(0.01));
        assertThat(metrics.expectedValuePerCandle()).isCloseTo(expectedNetPnl / 3.0, within(0.001));

        double expectedGrossProfit = 96.5 + 12.67;
        double expectedGrossLoss = 103.5;
        assertThat(metrics.grossProfit()).isCloseTo(expectedGrossProfit, within(0.01));
        assertThat(metrics.grossLoss()).isCloseTo(expectedGrossLoss, within(0.01));
        assertThat(metrics.profitFactor()).isCloseTo(expectedGrossProfit / expectedGrossLoss, within(0.01));
        // Share-weighted edge: (0.15*200 + 0.15*200 + 0.10*100) / 500 = 0.14
        assertThat(metrics.avgEdgeAtFill()).isCloseTo(0.14, within(1e-9));
    }

    @Test
    @DisplayName("Should eliminate phantom intra-resolution drawdown and evaluate hedged 2-sided candles cleanly")
    void shouldAggregateHedgedMultiFillCandleWithoutPhantomDrawdown() {
        long c1 = 1_796_000_100L;
        long c2 = 1_796_000_400L;
        // Candle 1: hedged 2-sided maker where losing DOWN leg emits BEFORE winning UP leg at same millisecond
        TradeRecord c1LossLeg = new TradeRecord("t1", c1, TradeDirection.DOWN, 0.48, 0.0, 48.0, 100.0, 0.0, -48.0, "Resolution", 0.50, 0.49, 0.02, false, 9952.0);
        TradeRecord c1WinLeg = new TradeRecord("t1", c1, TradeDirection.UP, 0.48, 1.0, 48.0, 100.0, 0.0, 52.0, "Resolution", 0.50, 0.49, 0.02, true, 10004.0);
        // Candle 2: another hedged winning candle (+$4.00 net), losing leg first
        TradeRecord c2LossLeg = new TradeRecord("t2", c2, TradeDirection.UP, 0.48, 0.0, 48.0, 100.0, 0.0, -48.0, "Resolution", 0.50, 0.49, 0.02, false, 9956.0);
        TradeRecord c2WinLeg = new TradeRecord("t2", c2, TradeDirection.DOWN, 0.48, 1.0, 48.0, 100.0, 0.0, 52.0, "Resolution", 0.50, 0.49, 0.02, true, 10008.0);

        PerformanceMetrics metrics = calculator.calculate(List.of(c1LossLeg, c1WinLeg, c2LossLeg, c2WinLeg), 10_000.0, 1.0);

        assertThat(metrics.tradedCandles()).isEqualTo(2);
        assertThat(metrics.totalFills()).isEqualTo(4);
        assertThat(metrics.winningCandles()).isEqualTo(2);
        assertThat(metrics.losingCandles()).isZero();
        assertThat(metrics.winRatePct()).isEqualTo(100.0);
        assertThat(metrics.maxDrawdownUsd()).isZero();
        assertThat(metrics.maxDrawdownPct()).isZero();
        assertThat(metrics.profitFactor()).isEqualTo(999.99);
        assertThat(metrics.sortinoRatio()).isEqualTo(999.99);
        assertThat(metrics.sortinoRatio()).isNotEqualTo(metrics.sharpeRatio());
        assertThat(metrics.finalBalance()).isCloseTo(10_008.0, within(1e-9));
    }

    @Test
    @DisplayName("Should classify exact $0.00 candles as breakeven rather than losses")
    void shouldClassifyExactBreakevenCandlesSeparately() {
        TradeRecord win = new TradeRecord("t1", 100L, TradeDirection.UP, 0.5, 1.0, 50.0, 100.0, 0.0, 50.0, "win", 0.6, 0.5, 0.1, true, 10050.0);
        TradeRecord flatA = new TradeRecord("t2", 400L, TradeDirection.UP, 0.5, 1.0, 50.0, 100.0, 0.0, 50.0, "win", 0.5, 0.5, 0.0, true, 10100.0);
        TradeRecord flatB = new TradeRecord("t2", 400L, TradeDirection.DOWN, 0.5, 0.0, 50.0, 100.0, 0.0, -50.0, "loss", 0.5, 0.5, 0.0, false, 10050.0);
        TradeRecord loss = new TradeRecord("t3", 700L, TradeDirection.DOWN, 0.5, 0.0, 50.0, 100.0, 0.0, -50.0, "loss", 0.6, 0.5, 0.1, false, 10000.0);

        PerformanceMetrics metrics = calculator.calculate(List.of(win, flatA, flatB, loss), 10_000.0, 1.0);

        assertThat(metrics.tradedCandles()).isEqualTo(3);
        assertThat(metrics.winningCandles()).isEqualTo(1);
        assertThat(metrics.losingCandles()).isEqualTo(1);
        assertThat(metrics.breakevenCandles()).isEqualTo(1);
        assertThat(metrics.winRatePct()).isCloseTo(50.0, within(1e-9));
    }

    @Test
    @DisplayName("Should compute true Sortino semi-deviation below 0.0 for identical binary losses and single-loss series without Sharpe fallback")
    void shouldComputeTrueDownsideSemiDeviationSortino() {
        // Uniform binary losses (-$100 each) + wins (+$150 each) across 4 candles:
        // Previously downsideMean == -1.0 caused dVar == 0 -> sortino collapsed to 0.0!
        TradeRecord c1 = new TradeRecord("t1", 300L, TradeDirection.UP, 0.5, 1.0, 100.0, 200.0, 0.0, 150.0, "win", 0.6, 0.5, 0.1, true, 10150.0);
        TradeRecord c2 = new TradeRecord("t2", 600L, TradeDirection.UP, 0.5, 0.0, 100.0, 200.0, 0.0, -100.0, "loss", 0.6, 0.5, 0.1, false, 10050.0);
        TradeRecord c3 = new TradeRecord("t3", 900L, TradeDirection.UP, 0.5, 1.0, 100.0, 200.0, 0.0, 150.0, "win", 0.6, 0.5, 0.1, true, 10200.0);
        TradeRecord c4 = new TradeRecord("t4", 1200L, TradeDirection.UP, 0.5, 0.0, 100.0, 200.0, 0.0, -100.0, "loss", 0.6, 0.5, 0.1, false, 10100.0);

        PerformanceMetrics metrics = calculator.calculate(List.of(c1, c2, c3, c4), 10_000.0, 1.0);
        double r1 = 150.0 / 10_000.0;
        double r2 = -100.0 / 10_150.0;
        double r3 = 150.0 / 10_050.0;
        double r4 = -100.0 / 10_200.0;
        double mean = (r1 + r2 + r3 + r4) / 4.0;
        double downsideSemiDev = Math.sqrt((r2 * r2 + r4 * r4) / 4.0);
        double ann = Math.sqrt(4.0 * 365.25);
        double expectedSortino = (mean / downsideSemiDev) * ann;

        assertThat(metrics.sortinoRatio()).isGreaterThan(0.0);
        assertThat(metrics.sortinoRatio()).isCloseTo(expectedSortino, within(1e-9));

        // Single-loss series (3 wins, 1 loss): must NOT fall back to Sharpe!
        TradeRecord w4 = new TradeRecord("t4", 1200L, TradeDirection.UP, 0.5, 1.0, 100.0, 200.0, 0.0, 200.0, "win", 0.6, 0.5, 0.1, true, 10400.0);
        PerformanceMetrics singleLoss = calculator.calculate(List.of(c1, c2, c3, w4), 10_000.0, 1.0);
        assertThat(singleLoss.sortinoRatio()).isGreaterThan(singleLoss.sharpeRatio());
    }

    @Test
    @DisplayName("Should track max drawdown in USD and percentage correctly across candles")
    void shouldTrackMaxDrawdownCorrectly() {
        TradeRecord t1 = new TradeRecord("t1", 300L, TradeDirection.UP, 0.5, 1.0, 500.0, 1000.0, 0.0, 500.0, "win", 0.7, 0.5, 0.2, true, 10500.0);
        TradeRecord t2 = new TradeRecord("t2", 600L, TradeDirection.UP, 0.5, 0.0, 1000.0, 2000.0, 0.0, -1000.0, "loss", 0.7, 0.5, 0.2, false, 9500.0);
        TradeRecord t3 = new TradeRecord("t3", 900L, TradeDirection.UP, 0.5, 0.7, 500.0, 1000.0, 0.0, 200.0, "win", 0.7, 0.5, 0.2, true, 9700.0);
        TradeRecord t4 = new TradeRecord("t4", 1200L, TradeDirection.UP, 0.5, 0.2, 500.0, 1000.0, 0.0, -300.0, "loss", 0.7, 0.5, 0.2, false, 9400.0);

        PerformanceMetrics metrics = calculator.calculate(List.of(t1, t2, t3, t4), 10000.0, 1.0);

        assertThat(metrics.finalBalance()).isEqualTo(9400.0);
        assertThat(metrics.maxDrawdownUsd()).isCloseTo(1100.0, within(0.01));
        assertThat(metrics.maxDrawdownPct()).isCloseTo((1100.0 / 10500.0) * 100.0, within(0.01));
    }

    @Test
    @DisplayName("Should compute elapsed duration days across UTC midnight without calendar-day inflation")
    void shouldComputeElapsedDurationDaysAcrossMidnight() {
        // 2-hour overnight session: 2026-12-01T23:00:00Z .. 2026-12-02T00:55:00Z (24 x 5m candles = 2.0 hours = 1/12 day)
        long startSec = 1_796_166_000L; // 2026-12-01T23:00:00Z
        long secondSec = startSec + 300L;
        long endSec = startSec + 23L * 300L; // 2026-12-02T00:55:00Z

        TradeRecord t1 = new TradeRecord("2026-12-01T23:00:00Z", startSec, TradeDirection.UP, 0.50, 1.00, 10.0, 20.0, 0.0, 10.0, "Res", 0.6, 0.5, 0.1, true, 10010.0);
        TradeRecord t2 = new TradeRecord("2026-12-01T23:05:00Z", secondSec, TradeDirection.UP, 0.50, 0.00, 10.0, 20.0, 0.0, -5.0, "Res", 0.6, 0.5, 0.1, false, 10005.0);
        TradeRecord t3 = new TradeRecord("2026-12-02T00:55:00Z", endSec, TradeDirection.UP, 0.50, 1.00, 10.0, 20.0, 0.0, 10.0, "Res", 0.6, 0.5, 0.1, true, 10015.0);

        assertThat(PerformanceMetricsCalculator.computeElapsedDurationDays(List.of())).isEqualTo(1.0);
        assertThat(PerformanceMetricsCalculator.computeElapsedDurationDays(List.of(t1))).isEqualTo(1.0);
        // (23 * 300 + 300) / 86400 = 7200 / 86400 = 1/12 day (not 2.0 calendar days!)
        assertThat(PerformanceMetricsCalculator.computeElapsedDurationDays(List.of(t1, t2, t3)))
                .isCloseTo(7200.0 / 86_400.0, within(1e-12));

        double expectedDays = 7200.0 / 86_400.0;
        PerformanceMetrics explicit = calculator.calculate(List.of(t1, t2, t3), 10_000.0, expectedDays);
        PerformanceMetrics derived = calculator.calculate(List.of(t1, t2, t3), 10_000.0, 0.0);
        assertThat(derived.sharpeRatio()).isCloseTo(explicit.sharpeRatio(), within(1e-12));
        assertThat(derived.sortinoRatio()).isCloseTo(explicit.sortinoRatio(), within(1e-12));
    }

    @Test
    @DisplayName("Should weight small wing fills by actual equity impact without $1.00 clamp distortion")
    void shouldWeightSmallWingFillsByEquityWithoutDollarClamp() {
        // $0.25 wing loss (5 shares @ $0.05) vs $50.00 core win across 2 candles on $10,000 equity:
        // Total PnL = +$49.75 -> Sharpe must be strongly positive (not negative from unweighted -100% wing ROI!)
        TradeRecord wingLoss = new TradeRecord("t1", 300L, TradeDirection.UP, 0.05, 0.0, 0.25, 5.0, 0.0, -0.25, "Res", 0.06, 0.05, 0.01, false, 9999.75);
        TradeRecord coreWin = new TradeRecord("t2", 600L, TradeDirection.PAIRED, 0.90, 1.0, 450.0, 500.0, 0.0, 50.0, "Paired Merge ($1.00)", 1.0, 0.90, 0.10, true, 10049.75);

        PerformanceMetrics metrics = calculator.calculate(List.of(wingLoss, coreWin), 10_000.0, 1.0);
        assertThat(metrics.totalNetPnl()).isCloseTo(49.75, within(1e-9));
        assertThat(metrics.sharpeRatio()).isGreaterThan(0.0);
        assertThat(metrics.sortinoRatio()).isGreaterThan(metrics.sharpeRatio());
    }
}
