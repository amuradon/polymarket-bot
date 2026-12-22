package cz.polymarket.bot.backtest.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import cz.polymarket.bot.backtest.data.BacktestRunConfig;
import cz.polymarket.bot.backtest.data.MarketEquityPoint;
import cz.polymarket.bot.backtest.engine.BacktestResult;
import cz.polymarket.bot.backtest.service.BacktestHistoryRepository.ComparisonResponse;
import cz.polymarket.bot.backtest.service.BacktestHistoryRepository.EquityCurvePointDto;
import cz.polymarket.bot.backtest.service.BacktestHistoryRepository.EquityGranularity;
import cz.polymarket.bot.backtest.service.BacktestHistoryRepository.RunDetailDto;
import cz.polymarket.bot.backtest.service.BacktestHistoryRepository.RunSummaryDto;
import cz.polymarket.bot.backtest.service.BacktestHistoryRepository.TradesPageResponse;
import cz.polymarket.bot.calculator.ExecutionMetrics;
import cz.polymarket.bot.calculator.PerformanceMetricsCalculator;
import cz.polymarket.bot.domain.TradeRecord;
import cz.polymarket.bot.strategy.TradeDirection;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

class BacktestHistoryRepositoryTest {

    private static final PerformanceMetricsCalculator CALC = new PerformanceMetricsCalculator();

    @Test
    @DisplayName("Should persist clean Wave B runs in DuckDB across reopen, rebase slices with exact MARKET DD parity, slice ExecutionMetrics, and filter PAIRED trades")
    void shouldPersistCompareRebaseAndQueryTradesAcrossReopen(@TempDir Path tempDir) {
        Path dbFile = tempDir.resolve("history.duckdb");

        long day1T1 = 1785542400L; // 2026-08-01T00:00:00Z
        long day1T2 = day1T1 + 900L;
        long day2T1 = 1785628800L; // 2026-08-02T00:00:00Z
        long day3T1 = 1785715200L; // 2026-08-03T00:00:00Z

        // Day 1 has a hedged 2-sided candle (losing DOWN leg first, winning UP leg second -> net +$98)
        // to prove sliceMetrics.maxDrawdown matches MARKET curve with zero phantom intra-resolution DD!
        TradeRecord r1t1LossLeg = new TradeRecord("2026-08-01T00:05:00Z", day1T1, TradeDirection.DOWN, 0.45, 0.00, 45.0, 100.0, 0.0, -45.0, "Resolution", 0.48, 0.46, 0.03, false, 9955.0);
        TradeRecord r1t1WinLeg = new TradeRecord("2026-08-01T00:06:00Z", day1T1, TradeDirection.UP, 0.45, 1.00, 117.0, 260.0, 2.0, 143.0, "Resolution", 0.65, 0.46, 0.20, true, 10098.0);
        TradeRecord r1t2 = new TradeRecord("2026-08-02T00:10:00Z", day2T1, TradeDirection.DOWN, 0.60, 0.00, 120.0, 200.0, 2.0, -122.0, "Resolution", 0.65, 0.60, 0.05, false, 9976.0);
        TradeRecord r1t3 = new TradeRecord("2026-08-03T00:10:00Z", day3T1, TradeDirection.PAIRED, 0.90, 1.00, 1080.0, 1200.0, 2.0, 118.0, "Paired Merge ($1.00)", 1.00, 0.90, 0.10, true, 10094.0);
        List<TradeRecord> r1Trades = List.of(r1t1LossLeg, r1t1WinLeg, r1t2, r1t3);

        List<MarketEquityPoint> r1Points = List.of(
                new MarketEquityPoint(day1T1, "2026-08-01", 2, 1, 98.0, 2.0, 5, 2, 3, 2, 1, 1, 0, true, 10098.0),
                new MarketEquityPoint(day1T2, "2026-08-01", 0, 0, 0.0, 0.0, 2, 0, 0, 2, 0, 0, 0, true, 10098.0),
                new MarketEquityPoint(day2T1, "2026-08-02", 1, 0, -122.0, 2.0, 4, 1, 1, 3, 0, 1, 1, true, 9976.0),
                new MarketEquityPoint(day3T1, "2026-08-03", 1, 1, 118.0, 2.0, 6, 2, 2, 4, 0, 1, 0, true, 10094.0)
        );
        ExecutionMetrics em1 = new ExecutionMetrics(17L, 5L, 6L, 11L, 1L, 3L, 1L);
        BacktestRunConfig cfg1 = new BacktestRunConfig(
                "LatencyDataCollectingNoopStrategy", "BTCUSDT", "15m", "2026-08-01", "2026-08-03",
                10000.0, 100L, 0L, 25L, 0L, "STATIC", "EMPIRICAL", Map.of(), 0.0, 106L, 14L, 53L,
                "TRADE_CORRELATED_FIFO", 25L, Map.of(),
                Map.of("minTauMs", 2000L, "maxSpread", 0.026),
                Map.of()
        );
        BacktestResult res1 = new BacktestResult(
                "run-1", "Baseline Default", "LatencyDataCollectingNoopStrategy", "BTCUSDT",
                Instant.parse("2026-08-04T10:00:00Z"), 150L, 4, cfg1,
                CALC.calculate(r1Trades, 10000.0, 3.0),
                em1,
                r1Points, r1Trades, false, 0
        );

        TradeRecord r2t1 = new TradeRecord("2026-08-02T00:10:00Z", day2T1, TradeDirection.UP, 0.50, 1.00, 100.0, 200.0, 2.0, 98.0, "Resolution", 0.72, 0.50, 0.22, true, 10098.0);
        List<MarketEquityPoint> r2Points = List.of(
                new MarketEquityPoint(day1T1, "2026-08-01", 0, 0, 0.0, 0.0, 0, 0, 0, 0, 0, 0, 0, true, 10000.0),
                new MarketEquityPoint(day1T2, "2026-08-01", 0, 0, 0.0, 0.0, 0, 0, 0, 0, 0, 0, 0, true, 10000.0),
                new MarketEquityPoint(day2T1, "2026-08-02", 1, 1, 98.0, 2.0, 2, 1, 1, 1, 0, 0, 0, true, 10098.0),
                new MarketEquityPoint(day3T1, "2026-08-03", 0, 0, 0.0, 0.0, 0, 0, 0, 0, 0, 0, 0, true, 10098.0)
        );
        ExecutionMetrics em2 = new ExecutionMetrics(2L, 1L, 1L, 1L, 0L, 0L, 0L);
        BacktestRunConfig cfg2 = new BacktestRunConfig(
                "LatencyDataCollectingNoopStrategy", "BTCUSDT", "5m", "2026-08-01", "2026-08-03",
                10000.0, 220L, 0L, 25L, 120L, "HEURISTIC_ONLY", "PESSIMISTIC", Map.of("seed", 42L), 0.0, 106L, 14L, 53L,
                "BOOK_DELTA_FIFO", 15L, Map.of("SpotTwapIndicator.microVwapTauMs", 50.0),
                Map.of("minTauMs", 5000L, "maxSpread", 0.026),
                Map.of("minTauMs", 5000L)
        );
        BacktestResult res2 = new BacktestResult(
                "run-2", "Custom Tau 5s", "LatencyDataCollectingNoopStrategy", "BTCUSDT",
                Instant.parse("2026-08-04T11:00:00Z"), 120L, 4, cfg2,
                CALC.calculate(List.of(r2t1), 10000.0, 3.0),
                em2,
                r2Points, List.of(r2t1), false, 0
        );

        try (BacktestHistoryRepository repo = new BacktestHistoryRepository(dbFile, new ObjectMapper(), CALC)) {
            repo.saveRun(res1);
            repo.saveRun(res2);
        }

        // Reopen DB from disk to simulate restart persistence
        try (BacktestHistoryRepository reopened = new BacktestHistoryRepository(dbFile, new ObjectMapper(), CALC)) {
            List<RunSummaryDto> runs = reopened.listRuns(null, null, null);
            assertThat(runs).hasSize(2);
            assertThat(runs.get(0).runId()).isEqualTo("run-2");
            assertThat(runs.get(0).timeframe()).isEqualTo("5m");
            assertThat(runs.get(1).runId()).isEqualTo("run-1");
            assertThat(runs.get(1).timeframe()).isEqualTo("15m");
            assertThat(runs.get(1).executionMetrics()).isEqualTo(em1);

            assertThat(reopened.listRuns(null, null, "5m")).extracting(RunSummaryDto::runId).containsExactly("run-2");
            assertThat(reopened.listRuns(null, null, "15m")).extracting(RunSummaryDto::runId).containsExactly("run-1");

            RunDetailDto detail = reopened.getRun("run-2").orElseThrow();
            assertThat(detail.config().timeframe()).isEqualTo("5m");
            assertThat(detail.config().takerClobLatencyMs()).isEqualTo(220L);
            assertThat(detail.config().makerClobLatencyMs()).isEqualTo(25L);
            assertThat(detail.config().userWsLatencyMs()).isEqualTo(120L);
            assertThat(detail.config().clobLatencyMode()).isEqualTo("HEURISTIC_ONLY");
            assertThat(detail.config().clobLatencyPreset()).isEqualTo("PESSIMISTIC");
            assertThat(detail.config().clobLatencyParams()).containsEntry("seed", 42);
            assertThat(detail.config().historicalMakerFillMode()).isEqualTo("BOOK_DELTA_FIFO");
            assertThat(detail.config().priceToBeatFallbackDelaySec()).isEqualTo(15L);
            assertThat(detail.config().indicatorOverrides()).containsEntry("SpotTwapIndicator.microVwapTauMs", 50.0);
            assertThat(detail.config().strategyOverrides()).containsEntry("minTauMs", 5000);

            // MARKET granularity across full range includes 0-trade markets (4 points) and matches sliceMetrics DD 100%
            ComparisonResponse fullMarket = reopened.compareRuns(
                    List.of("run-1", "run-2"), EquityGranularity.MARKET, null, null);
            assertThat(fullMarket.series()).hasSize(2);
            var run1Full = fullMarket.series().get(0);
            assertThat(run1Full.points()).hasSize(4);
            assertThat(run1Full.points().get(1).tradesCount()).isZero();
            assertThat(run1Full.points().get(1).cumulativePnlUsd()).isCloseTo(98.0, within(1e-6));
            double maxCurveDdUsd = run1Full.points().stream().mapToDouble(EquityCurvePointDto::drawdownUsd).max().orElse(0.0);
            double maxCurveDdPct = run1Full.points().stream().mapToDouble(EquityCurvePointDto::drawdownPct).max().orElse(0.0);
            assertThat(run1Full.sliceMetrics().maxDrawdownUsd()).isCloseTo(maxCurveDdUsd, within(1e-9));
            assertThat(run1Full.sliceMetrics().maxDrawdownPct()).isCloseTo(maxCurveDdPct, within(1e-9));
            assertThat(run1Full.sliceMetrics().tradedCandles()).isEqualTo(3);
            assertThat(run1Full.sliceMetrics().totalFills()).isEqualTo(4);
            assertThat(run1Full.sliceExecutionMetrics()).isEqualTo(em1);

            // Parameter diff highlights timeframe, takerClobLatencyMs, and minTauMs, while maxSpread is identical
            assertThat(fullMarket.parameterDiffs())
                    .anySatisfy(row -> {
                        assertThat(row.scope()).isEqualTo("ENGINE");
                        assertThat(row.parameter()).isEqualTo("timeframe");
                        assertThat(row.differs()).isTrue();
                    })
                    .anySatisfy(row -> {
                        assertThat(row.parameter()).isEqualTo("takerClobLatencyMs");
                        assertThat(row.differs()).isTrue();
                    })
                    .anySatisfy(row -> {
                        assertThat(row.parameter()).isEqualTo("userWsLatencyMs");
                        assertThat(row.differs()).isTrue();
                    })
                    .anySatisfy(row -> {
                        assertThat(row.scope()).isEqualTo("ENGINE");
                        assertThat(row.parameter()).isEqualTo("historicalMakerFillMode");
                        assertThat(row.differs()).isTrue();
                    })
                    .anySatisfy(row -> {
                        assertThat(row.scope()).isEqualTo("ENGINE");
                        assertThat(row.parameter()).isEqualTo("priceToBeatFallbackDelaySec");
                        assertThat(row.differs()).isTrue();
                    })
                    .anySatisfy(row -> {
                        assertThat(row.scope()).isEqualTo("INDICATOR");
                        assertThat(row.parameter()).isEqualTo("SpotTwapIndicator.microVwapTauMs");
                        assertThat(row.differs()).isTrue();
                    })
                    .anySatisfy(row -> {
                        assertThat(row.scope()).isEqualTo("STRATEGY");
                        assertThat(row.parameter()).isEqualTo("minTauMs");
                        assertThat(row.differs()).isTrue();
                    })
                    .anySatisfy(row -> {
                        assertThat(row.scope()).isEqualTo("STRATEGY");
                        assertThat(row.parameter()).isEqualTo("maxSpread");
                        assertThat(row.differs()).isFalse();
                    })
                    .noneMatch(row -> row.parameter().startsWith("_"));

            // Time-slice [2026-08-02 .. 2026-08-03] rebases equity from 0.0 and slices ExecutionMetrics cleanly
            ComparisonResponse slicedDay = reopened.compareRuns(
                    List.of("run-1", "run-2"), EquityGranularity.DAY, "2026-08-02", "2026-08-03");
            var run1Slice = slicedDay.series().get(0);
            assertThat(run1Slice.points()).hasSize(2);
            assertThat(run1Slice.points().get(0).cumulativePnlUsd()).isCloseTo(-122.0, within(1e-6));
            assertThat(run1Slice.points().get(1).cumulativePnlUsd()).isCloseTo(-4.0, within(1e-6));
            assertThat(run1Slice.sliceMetrics().tradedCandles()).isEqualTo(2);
            assertThat(run1Slice.sliceMetrics().winningCandles()).isEqualTo(1);
            assertThat(run1Slice.sliceMetrics().losingCandles()).isEqualTo(1);
            assertThat(run1Slice.sliceMetrics().totalFills()).isEqualTo(2);
            assertThat(run1Slice.sliceMetrics().totalNetPnl()).isCloseTo(-4.0, within(1e-6));
            assertThat(run1Slice.sliceExecutionMetrics().ordersSubmitted()).isEqualTo(10L);
            assertThat(run1Slice.sliceExecutionMetrics().ordersFilled()).isEqualTo(3L);
            assertThat(run1Slice.sliceExecutionMetrics().ordersCancelled()).isEqualTo(7L);
            assertThat(run1Slice.sliceExecutionMetrics().ordersRejectedLocal()).isEqualTo(2L);
            assertThat(run1Slice.sliceExecutionMetrics().latePostCancelFills()).isEqualTo(1L);

            // Trade query inside slice supports PAIRED side filter
            TradesPageResponse pairedPage = reopened.queryTrades(
                    "run-1", "2026-08-02", "2026-08-03", "PAIRED", "WIN", null, 50, 0).orElseThrow();
            assertThat(pairedPage.totalCount()).isEqualTo(1);
            assertThat(pairedPage.trades().get(0).side()).isEqualTo(TradeDirection.PAIRED);
            assertThat(pairedPage.trades().get(0).netPnl()).isCloseTo(118.0, within(1e-6));

            // Rename and delete
            assertThat(reopened.updateLabel("run-1", "Renamed Oracle")).isTrue();
            assertThat(reopened.getRun("run-1").orElseThrow().summary().label()).isEqualTo("Renamed Oracle");
            assertThat(reopened.deleteRun("run-2")).isTrue();
            assertThat(reopened.listRuns(null, null, null)).hasSize(1);
        }
    }

    @Test
    @DisplayName("Should match configHash across Integer/Long param types and merge appended/backfilled/overwritten days chronologically")
    void shouldMatchConfigHashAndMergeDaysChronologically(@TempDir Path tempDir) {
        String hashWithInt = BacktestRunConfig.computeConfigHash(
                "LatencyDataCollectingNoopStrategy", "BTCUSDT", "15m", 10000.0, 100L, 0L, 25L, 0L,
                "STATIC", "EMPIRICAL", Map.of(), 0.0, 106L, 14L, 53L,
                "TRADE_CORRELATED_FIFO", 25L, Map.of(),
                Map.of("minTauMs", 2000, "maxSpread", 0.026));
        String hashWithLong = BacktestRunConfig.computeConfigHash(
                "LatencyDataCollectingNoopStrategy", "BTCUSDT", "15m", 10000.0, 100L, 0L, 25L, 0L,
                "STATIC", "EMPIRICAL", Map.of(), 0.0, 106L, 14L, 53L,
                "TRADE_CORRELATED_FIFO", 25L, Map.of(),
                Map.of("maxSpread", 0.026, "minTauMs", 2000L));
        String hashDifferentTimeframe = BacktestRunConfig.computeConfigHash(
                "LatencyDataCollectingNoopStrategy", "BTCUSDT", "5m", 10000.0, 100L, 0L, 25L, 0L,
                "STATIC", "EMPIRICAL", Map.of(), 0.0, 106L, 14L, 53L,
                "TRADE_CORRELATED_FIFO", 25L, Map.of(),
                Map.of("maxSpread", 0.026, "minTauMs", 2000L));
        String hashDifferentMaxTakerStatic = BacktestRunConfig.computeConfigHash(
                "LatencyDataCollectingNoopStrategy", "BTCUSDT", "15m", 10000.0, 100L, 3000L, 25L, 0L,
                "STATIC", "EMPIRICAL", Map.of(), 0.0, 106L, 14L, 53L,
                "TRADE_CORRELATED_FIFO", 25L, Map.of(),
                Map.of("maxSpread", 0.026, "minTauMs", 2000L));
        String hashDifferentMaker = BacktestRunConfig.computeConfigHash(
                "LatencyDataCollectingNoopStrategy", "BTCUSDT", "15m", 10000.0, 100L, 0L, 40L, 0L,
                "STATIC", "EMPIRICAL", Map.of(), -0.01, 106L, 14L, 53L,
                "TRADE_CORRELATED_FIFO", 25L, Map.of(),
                Map.of("maxSpread", 0.026, "minTauMs", 2000L));
        String hashDifferentUserWs = BacktestRunConfig.computeConfigHash(
                "LatencyDataCollectingNoopStrategy", "BTCUSDT", "15m", 10000.0, 100L, 0L, 25L, 120L,
                "STATIC", "EMPIRICAL", Map.of(), 0.0, 106L, 14L, 53L,
                "TRADE_CORRELATED_FIFO", 25L, Map.of(),
                Map.of("maxSpread", 0.026, "minTauMs", 2000L));
        String hashDifferentMode = BacktestRunConfig.computeConfigHash(
                "LatencyDataCollectingNoopStrategy", "BTCUSDT", "15m", 10000.0, 100L, 0L, 25L, 0L,
                "HEURISTIC_ONLY", "EMPIRICAL", Map.of(), 0.0, 106L, 14L, 53L,
                "TRADE_CORRELATED_FIFO", 25L, Map.of(),
                Map.of("maxSpread", 0.026, "minTauMs", 2000L));
        String hashHeuristicIgnoresMaxTaker = BacktestRunConfig.computeConfigHash(
                "LatencyDataCollectingNoopStrategy", "BTCUSDT", "15m", 10000.0, 100L, 3000L, 25L, 0L,
                "HEURISTIC_ONLY", "EMPIRICAL", Map.of(), 0.0, 106L, 14L, 53L,
                "TRADE_CORRELATED_FIFO", 25L, Map.of(),
                Map.of("maxSpread", 0.026, "minTauMs", 2000L));
        String hashDifferentPreset = BacktestRunConfig.computeConfigHash(
                "LatencyDataCollectingNoopStrategy", "BTCUSDT", "15m", 10000.0, 100L, 0L, 25L, 0L,
                "HEURISTIC_ONLY", "SEVERE", Map.of(), 0.0, 106L, 14L, 53L,
                "TRADE_CORRELATED_FIFO", 25L, Map.of(),
                Map.of("maxSpread", 0.026, "minTauMs", 2000L));
        String hashDifferentFillMode = BacktestRunConfig.computeConfigHash(
                "LatencyDataCollectingNoopStrategy", "BTCUSDT", "15m", 10000.0, 100L, 0L, 25L, 0L,
                "STATIC", "EMPIRICAL", Map.of(), 0.0, 106L, 14L, 53L,
                "BOOK_DELTA_FIFO", 25L, Map.of(),
                Map.of("maxSpread", 0.026, "minTauMs", 2000L));
        String hashDifferentPtbDelay = BacktestRunConfig.computeConfigHash(
                "LatencyDataCollectingNoopStrategy", "BTCUSDT", "15m", 10000.0, 100L, 0L, 25L, 0L,
                "STATIC", "EMPIRICAL", Map.of(), 0.0, 106L, 14L, 53L,
                "TRADE_CORRELATED_FIFO", 10L, Map.of(),
                Map.of("maxSpread", 0.026, "minTauMs", 2000L));
        String hashDifferentIndicator = BacktestRunConfig.computeConfigHash(
                "LatencyDataCollectingNoopStrategy", "BTCUSDT", "15m", 10000.0, 100L, 0L, 25L, 0L,
                "STATIC", "EMPIRICAL", Map.of(), 0.0, 106L, 14L, 53L,
                "TRADE_CORRELATED_FIFO", 25L, Map.of("SpotTwapIndicator.microVwapTauMs", 50.0),
                Map.of("maxSpread", 0.026, "minTauMs", 2000L));
        assertThat(hashWithInt).isEqualTo(hashWithLong);
        assertThat(hashDifferentTimeframe).isNotEqualTo(hashWithLong);
        assertThat(hashDifferentMaxTakerStatic).isNotEqualTo(hashWithLong);
        assertThat(hashDifferentMaker).isNotEqualTo(hashWithLong);
        assertThat(hashDifferentUserWs).isNotEqualTo(hashWithLong);
        assertThat(hashDifferentMode).isNotEqualTo(hashWithLong);
        assertThat(hashHeuristicIgnoresMaxTaker).isEqualTo(hashDifferentMode);
        assertThat(hashDifferentPreset).isNotEqualTo(hashDifferentMode);
        assertThat(hashDifferentFillMode).isNotEqualTo(hashWithLong);
        assertThat(hashDifferentPtbDelay).isNotEqualTo(hashWithLong);
        assertThat(hashDifferentIndicator).isNotEqualTo(hashWithLong);

        Path dbFile = tempDir.resolve("merge-history.duckdb");
        long day2T1 = 1785628800L; // 2026-08-02
        long day3T1 = 1785715200L; // 2026-08-03
        long day1T1 = 1785542400L; // 2026-08-01 (backfilled later)

        TradeRecord day2Trade = new TradeRecord("2026-08-02T00:10:00Z", day2T1, TradeDirection.UP, 0.50, 1.00, 100.0, 200.0, 2.0, 100.0, "Resolution", 0.70, 0.50, 0.20, true, 10100.0);
        BacktestRunConfig initialCfg = new BacktestRunConfig(
                "LatencyDataCollectingNoopStrategy", "BTCUSDT", "15m", "2026-08-02", "2026-08-02",
                10000.0, 100L, 0L, 25L, 0L, "STATIC", "EMPIRICAL", Map.of(), 0.0, 106L, 14L, 53L,
                "TRADE_CORRELATED_FIFO", 25L, Map.of(),
                Map.of("minTauMs", 2000, "maxSpread", 0.026), Map.of()
        );
        BacktestResult initialRes = new BacktestResult(
                "run-merge", "LatencyDataCollectingNoopStrategy (2026-08-02 .. 2026-08-02)", "LatencyDataCollectingNoopStrategy", "BTCUSDT",
                Instant.parse("2026-08-02T23:00:00Z"), 50L, 1, initialCfg,
                CALC.calculate(List.of(day2Trade), 10000.0, 1.0),
                new ExecutionMetrics(3L, 1L, 1L, 2L, 0L, 1L, 0L),
                List.of(new MarketEquityPoint(day2T1, "2026-08-02", 1, 1, 100.0, 2.0, 3, 1, 1, 2, 0, 1, 0, true, 10100.0)),
                List.of(day2Trade), false, 0
        );

        try (BacktestHistoryRepository repo = new BacktestHistoryRepository(dbFile, new ObjectMapper(), CALC)) {
            repo.saveRun(initialRes);
            assertThat(repo.findLatestRunByConfigHash(hashWithLong)).isPresent()
                    .get().extracting(RunSummaryDto::runId).isEqualTo("run-merge");
            assertThat(repo.getStoredDatesForRun("run-merge")).containsExactly("2026-08-02");

            // Append day 3 AND backfill day 1
            TradeRecord day1Trade = new TradeRecord("2026-08-01T00:10:00Z", day1T1, TradeDirection.UP, 0.50, 1.00, 100.0, 200.0, 2.0, 50.0, "Resolution", 0.70, 0.50, 0.20, true, 10050.0);
            TradeRecord day3Trade = new TradeRecord("2026-08-03T00:10:00Z", day3T1, TradeDirection.DOWN, 0.50, 0.00, 40.0, 80.0, 1.0, -40.0, "Resolution", 0.60, 0.50, 0.10, false, 9960.0);
            BacktestResult merged = repo.mergeRunDays(
                    "run-merge",
                    null,
                    initialCfg,
                    List.of(
                            new MarketEquityPoint(day3T1, "2026-08-03", 1, 0, -40.0, 1.0, 4, 1, 1, 3, 0, 2, 1, true, 9960.0),
                            new MarketEquityPoint(day1T1, "2026-08-01", 1, 1, 50.0, 2.0, 2, 1, 1, 1, 0, 1, 0, true, 10050.0)
                    ),
                    List.of(day3Trade, day1Trade),
                    java.util.Set.of(),
                    80L,
                    1
            );

            assertThat(merged.mergedIntoExisting()).isTrue();
            assertThat(merged.skippedDays()).isEqualTo(1);
            assertThat(merged.label()).isEqualTo("LatencyDataCollectingNoopStrategy [15m] (2026-08-01 .. 2026-08-03)");
            assertThat(merged.config().startDate()).isEqualTo("2026-08-01");
            assertThat(merged.config().endDate()).isEqualTo("2026-08-03");
            assertThat(merged.trades()).hasSize(3);
            assertThat(merged.trades().get(0).balanceAfterTrade()).isCloseTo(10050.0, within(1e-6));
            assertThat(merged.trades().get(1).balanceAfterTrade()).isCloseTo(10150.0, within(1e-6));
            assertThat(merged.trades().get(2).balanceAfterTrade()).isCloseTo(10110.0, within(1e-6));
            assertThat(merged.metrics().finalBalance()).isCloseTo(10110.0, within(1e-6));
            assertThat(merged.executionMetrics().ordersSubmitted()).isEqualTo(9L);
            assertThat(merged.executionMetrics().ordersCancelled()).isEqualTo(6L);
            assertThat(merged.executionMetrics().ordersRejectedLocal()).isEqualTo(4L);
            assertThat(merged.executionMetrics().latePostCancelFills()).isEqualTo(1L);
            assertThat(repo.getStoredDatesForRun("run-merge")).containsExactlyInAnyOrder("2026-08-01", "2026-08-02", "2026-08-03");

            // Overwrite day 2 with -20 netPnL and different execution counts (must replace day 2 counts & retain day 1+3 counts)
            TradeRecord newDay2Trade = new TradeRecord("2026-08-02T00:10:00Z", day2T1, TradeDirection.DOWN, 0.50, 0.00, 20.0, 40.0, 1.0, -20.0, "Resolution", 0.55, 0.50, 0.05, false, 9980.0);
            BacktestResult overwritten = repo.mergeRunDays(
                    "run-merge",
                    null,
                    initialCfg,
                    List.of(new MarketEquityPoint(day2T1, "2026-08-02", 1, 0, -20.0, 1.0, 5, 1, 1, 4, 0, 3, 0, true, 9980.0)),
                    List.of(newDay2Trade),
                    java.util.Set.of("2026-08-02"),
                    30L,
                    0
            );
            assertThat(overwritten.trades()).hasSize(3);
            assertThat(overwritten.metrics().finalBalance()).isCloseTo(9990.0, within(1e-6));
            // Day 1 (2) + overwritten Day 2 (5) + Day 3 (4) = 11 submitted; Day 1 (1) + Day 2 (3) + Day 3 (2) = 6 local rejects
            assertThat(overwritten.executionMetrics().ordersSubmitted()).isEqualTo(11L);
            assertThat(overwritten.executionMetrics().ordersRejectedLocal()).isEqualTo(6L);
        }
    }

    @Test
    @DisplayName("Should create clean schema without Brier or legacy columns and cleanly merge/delete runs with 600+ trades")
    void shouldCreateCleanSchemaAndDeleteHighTradeCountRunsCleanly(@TempDir Path tempDir) throws Exception {
        Path dbFile = tempDir.resolve("clean-high-volume.duckdb");

        long baseEpoch = 1785542400L; // 2026-08-01T00:00:00Z
        List<MarketEquityPoint> points600 = new ArrayList<>(600);
        List<TradeRecord> trades600 = new ArrayList<>(600);
        double bal1 = 10000.0;
        for (int i = 0; i < 600; i++) {
            long tStart = baseEpoch + i * 300L;
            String dateUtc = Instant.ofEpochSecond(tStart).toString().substring(0, 10);
            double pnl = (i % 2 == 0) ? 4.0 : -3.0;
            bal1 += pnl;
            trades600.add(new TradeRecord(
                    Instant.ofEpochSecond(tStart + 60L).toString(),
                    tStart,
                    (i % 2 == 0) ? TradeDirection.UP : TradeDirection.DOWN,
                    0.50,
                    (i % 2 == 0) ? 1.0 : 0.0,
                    10.0,
                    20.0,
                    0.2,
                    pnl,
                    "Resolution",
                    0.65,
                    0.50,
                    0.15,
                    pnl > 0,
                    bal1
            ));
            points600.add(new MarketEquityPoint(tStart, dateUtc, 1, pnl > 0 ? 1 : 0, pnl, 0.2, 2, 1, 1, 1, 0, 0, 0, true, bal1));
        }

        List<MarketEquityPoint> points350 = points600.subList(0, 350);
        List<TradeRecord> trades350 = trades600.subList(0, 350);

        BacktestRunConfig cfg = new BacktestRunConfig(
                "LatencyDataCollectingNoopStrategy", "BTCUSDT", "5m", "2026-08-01", "2026-08-03",
                10000.0, 100L, 0L, 25L, 0L, "STATIC", "EMPIRICAL", Map.of(), 0.0, 106L, 14L, 53L,
                "TRADE_CORRELATED_FIFO", 25L, Map.of(),
                Map.of("minTauMs", 2000L), Map.of()
        );
        BacktestResult largeRun1 = new BacktestResult(
                "1c2bf32f-7ffa-4980-ae14-f3bf408a6f48",
                "Oracle Large 600",
                "LatencyDataCollectingNoopStrategy",
                "BTCUSDT",
                Instant.parse("2026-08-04T10:00:00Z"),
                250L,
                points600.size(),
                cfg,
                CALC.calculate(trades600, 10000.0, 3.0),
                new ExecutionMetrics(1200L, 600L, 600L, 600L, 0L, 0L, 0L),
                points600,
                trades600,
                false,
                0
        );
        BacktestResult largeRun2 = new BacktestResult(
                "6493f360-d36a-4140-a6d1-2dbcfa02e57c",
                "Oracle Large 350",
                "LatencyDataCollectingNoopStrategy",
                "BTCUSDT",
                Instant.parse("2026-08-04T11:00:00Z"),
                190L,
                points350.size(),
                cfg,
                CALC.calculate(trades350, 10000.0, 2.0),
                new ExecutionMetrics(700L, 350L, 350L, 350L, 0L, 0L, 0L),
                points350,
                trades350,
                false,
                0
        );

        try (BacktestHistoryRepository repo = new BacktestHistoryRepository(dbFile, new ObjectMapper(), CALC)) {
            repo.saveRun(largeRun1);
            repo.saveRun(largeRun2);

            long extraEpoch = 1785801600L; // 2026-08-04T00:00:00Z
            TradeRecord extraTrade = new TradeRecord(
                    "2026-08-04T00:01:00Z", extraEpoch, TradeDirection.PAIRED,
                    0.90, 1.0, 18.0, 20.0, 0.0, 2.0, "Paired Merge ($1.00)", 1.0, 0.90, 0.10, true, bal1 + 2.0);
            BacktestResult merged = repo.mergeRunDays(
                    largeRun1.runId(),
                    null,
                    cfg,
                    List.of(new MarketEquityPoint(extraEpoch, "2026-08-04", 1, 1, 2.0, 0.0, 2, 1, 1, 1, 0, 0, 0, true, bal1 + 2.0)),
                    List.of(extraTrade),
                    java.util.Set.of(),
                    40L,
                    0
            );
            assertThat(merged.trades()).hasSize(601);

            assertThat(repo.deleteRun(largeRun1.runId())).isTrue();
            assertThat(repo.listRuns(null, null, null)).hasSize(1);
            assertThat(repo.queryTrades(largeRun2.runId(), null, null, "ALL", "ALL", null, 10, 0))
                    .isPresent()
                    .get()
                    .extracting(TradesPageResponse::totalCount)
                    .isEqualTo(350);

            assertThat(repo.deleteAllRuns()).isEqualTo(1);
            assertThat(repo.listRuns(null, null, null)).isEmpty();
        }

        // Verify clean DuckDB schema contains zero Brier or legacy columns and zero secondary ART indexes
        try (Connection rawConn = DriverManager.getConnection("jdbc:duckdb:" + dbFile);
             Statement stmt = rawConn.createStatement()) {
            try (ResultSet rs = stmt.executeQuery(
                    "SELECT COUNT(*) FROM duckdb_indexes() WHERE index_name IN ('idx_bt_points_run', 'idx_bt_trades_run')")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getInt(1)).isZero();
            }
            try (ResultSet rs = stmt.executeQuery(
                    "SELECT COUNT(*) FROM information_schema.columns WHERE table_name IN ('backtest_runs', 'backtest_market_points') " +
                            "AND column_name IN ('brier_score', 'brier_diff_sq', 'latency_factor', 'order_gateway_delay_ms', 'maker_order_latency_ms', 'network_latency_ms', 'total_trades')")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getInt(1)).isZero();
            }
        }
    }
}
