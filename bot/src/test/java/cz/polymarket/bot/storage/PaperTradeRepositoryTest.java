package cz.polymarket.bot.storage;

import com.fasterxml.jackson.databind.ObjectMapper;
import cz.polymarket.bot.calculator.PerformanceMetrics;
import cz.polymarket.bot.calculator.PerformanceMetricsCalculator;
import cz.polymarket.bot.domain.TradeRecord;
import cz.polymarket.bot.strategy.TradeDirection;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * Unit tests for per-instance {@link PaperTradeRepository} verifying JSONL append durability,
 * multi-instance directory isolation, reset semantics, and restart replay.
 */
class PaperTradeRepositoryTest {

    @TempDir
    Path tempDir;

    private ObjectMapper objectMapper;
    private PerformanceMetricsCalculator metricsCalculator;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper();
        metricsCalculator = new PerformanceMetricsCalculator();
    }

    @Test
    void shouldIsolatePaperLedgersPerInstancePersistSnapshotsAndSurviveRestart() throws IOException {
        PaperTradeRepository repository1 = new PaperTradeRepository(
                tempDir.toString(),
                10000.0,
                objectMapper,
                metricsCalculator
        );
        repository1.getOrCreateStore("inst-a", 10000.0);
        repository1.getOrCreateStore("inst-b", 5000.0);
        assertThat(repository1.getTrades("inst-a")).isEmpty();
        assertThat(repository1.getCurrentBalance("inst-a", 10000.0)).isEqualTo(10000.0);

        TradeRecord trade1 = new TradeRecord(
                "2026-10-03T12:00:00Z", 1791038400L, TradeDirection.UP,
                0.55, 0.70, 550.0, 1000.0, 10.0, 140.0,
                "Take Profit (0.70)", 0.75, 0.55, 0.20, true, 10140.0
        );
        TradeRecord trade2 = new TradeRecord(
                "2026-10-03T12:15:00Z", 1791039300L, TradeDirection.DOWN,
                0.60, 0.00, 600.0, 1000.0, 10.0, -610.0,
                "Resolution (TWAP 60s)", 0.70, 0.60, 0.10, false, 9530.0
        );
        TradeRecord tradeB = new TradeRecord(
                "2026-10-03T12:10:00Z", 1791039000L, TradeDirection.UP,
                0.50, 1.00, 50.0, 100.0, 0.0, 50.0,
                "Maker Resolution", 0.70, 0.50, 0.20, true, 5050.0
        );

        repository1.recordTrade("inst-a", trade1);
        repository1.recordTrade("inst-a", trade2);
        repository1.recordTrade("inst-b", tradeB);

        List<String> linesA = Files.readAllLines(tempDir.resolve("inst-a/trades.jsonl"));
        assertThat(linesA).hasSize(2);
        assertThat(Files.exists(tempDir.resolve("inst-a/metrics.json"))).isTrue();
        assertThat(Files.readAllLines(tempDir.resolve("inst-b/trades.jsonl"))).hasSize(1);

        PaperTradeRepository repository2 = new PaperTradeRepository(
                tempDir.toString(),
                10000.0,
                objectMapper,
                metricsCalculator
        );
        assertThat(repository2.getTrades("inst-a")).hasSize(2);
        assertThat(repository2.getCurrentBalance("inst-a", 10000.0)).isEqualTo(9530.0);
        assertThat(repository2.getMetrics("inst-a", 10000.0).winRatePct()).isEqualTo(50.0);

        assertThat(repository2.getTrades("inst-b")).hasSize(1);
        assertThat(repository2.getCurrentBalance("inst-b", 5000.0)).isEqualTo(5050.0);

        repository2.reset("inst-a", 2500.0);
        assertThat(repository2.getTrades("inst-a")).isEmpty();
        assertThat(repository2.getCurrentBalance("inst-a", 2500.0)).isEqualTo(2500.0);
        assertThat(repository2.getTrades("inst-b")).hasSize(1);
    }

    @Test
    void shouldPersistBrierScoreAcrossRestartAndMatchBacktestSharpeDurationDays() {
        PaperTradeRepository repo1 = new PaperTradeRepository(
                tempDir.resolve("brier-test").toString(), 10_000.0, objectMapper, metricsCalculator);
        repo1.getOrCreateStore("inst-parity", 10_000.0);

        // Two trades across 3 inclusive UTC calendar days (2026-12-01..2026-12-03)
        long day1Sec = 1_796_168_700L;
        long day3Sec = 1_796_256_900L;
        TradeRecord t1 = new TradeRecord(
                "2026-12-01T23:45:00Z", day1Sec, TradeDirection.UP,
                0.50, 1.00, 100.0, 200.0, 0.0, 100.0,
                "Resolution", 0.80, 0.50, 0.30, true, 10_100.0
        );
        TradeRecord t2 = new TradeRecord(
                "2026-12-03T00:15:00Z", day3Sec, TradeDirection.DOWN,
                0.50, 0.00, 100.0, 200.0, 0.0, -50.0,
                "Resolution", 0.60, 0.50, 0.10, false, 10_050.0
        );
        repo1.recordTrade("inst-parity", t1);
        repo1.recordCandleOutcome("inst-parity", day1Sec, 0.80, TradeDirection.UP);   // diff=0.2 -> 0.04
        repo1.recordCandleOutcome("inst-parity", day1Sec, 0.10, TradeDirection.DOWN); // duplicate candleStartSec ignored!
        repo1.recordCandleOutcome("inst-parity", day1Sec + 300L, 0.90, TradeDirection.NO_TRADE); // NO_TRADE ignored!
        repo1.recordTrade("inst-parity", t2);
        repo1.recordCandleOutcome("inst-parity", day3Sec, 0.60, TradeDirection.DOWN); // diff=0.6 -> 0.36

        double expectedAvgBrier = (0.04 + 0.36) / 2.0; // 0.20
        PerformanceMetrics backtestExpected = metricsCalculator.calculate(
                List.of(t1, t2), 10_000.0, expectedAvgBrier, 3.0);

        PerformanceMetrics liveMetrics = repo1.getMetrics("inst-parity", 10_000.0);
        assertThat(liveMetrics.brierScore()).isCloseTo(expectedAvgBrier, within(1e-9));
        assertThat(liveMetrics.sharpeRatio()).isCloseTo(backtestExpected.sharpeRatio(), within(1e-9));
        assertThat(liveMetrics.sortinoRatio()).isCloseTo(backtestExpected.sortinoRatio(), within(1e-9));

        // Restart reloads brier.json identically
        PaperTradeRepository repo2 = new PaperTradeRepository(
                tempDir.resolve("brier-test").toString(), 10_000.0, objectMapper, metricsCalculator);
        PerformanceMetrics restored = repo2.getMetrics("inst-parity", 10_000.0);
        assertThat(restored.brierScore()).isCloseTo(expectedAvgBrier, within(1e-9));
        assertThat(restored.sharpeRatio()).isCloseTo(backtestExpected.sharpeRatio(), within(1e-9));

        // Reset deletes brier.json and restores default 0.25
        repo2.reset("inst-parity", 10_000.0);
        assertThat(Files.exists(tempDir.resolve("brier-test/inst-parity/brier.json"))).isFalse();
        assertThat(repo2.getMetrics("inst-parity", 10_000.0).brierScore()).isCloseTo(0.25, within(1e-9));
    }

    @Test
    void shouldReconcileFlippedCandleAndRebuildBalanceChainAndBrierAcrossRestart() {
        PaperTradeRepository repo1 = new PaperTradeRepository(
                tempDir.resolve("recon-test").toString(), 1_000.0, objectMapper, metricsCalculator);
        long c1 = 1_796_168_700L;
        long c2 = c1 + 900L;
        // Candle 1 initially settled as LOSS (-$4.00 -> $996.00)
        repo1.recordTrade("inst-recon", new TradeRecord(
                "2026-12-01T23:45:00Z", c1, TradeDirection.UP,
                0.40, 0.00, 4.00, 10.0, 0.0, -4.00,
                "Resolution", 0.80, 0.40, 0.40, false, 996.00
        ));
        repo1.recordCandleOutcome("inst-recon", c1, 0.80, TradeDirection.DOWN); // diff=0.8 -> 0.64
        // Subsequent candle 2 trade (+$5.00 -> $1,001.00)
        repo1.recordTrade("inst-recon", new TradeRecord(
                "2026-12-02T00:00:00Z", c2, TradeDirection.UP,
                0.50, 1.00, 5.00, 10.0, 0.0, 5.00,
                "Resolution", 0.70, 0.50, 0.20, true, 1_001.00
        ));
        repo1.recordCandleOutcome("inst-recon", c2, 0.70, TradeDirection.UP); // diff=0.3 -> 0.09

        // Reconcile candle 1 from DOWN -> UP (+$6.00 instead of -$4.00, delta = +$10.00)
        TradeRecord correctedC1 = new TradeRecord(
                "2026-12-01T23:45:00Z", c1, TradeDirection.UP,
                0.40, 1.00, 4.00, 10.0, 0.0, 6.00,
                "Resolution (Gamma Reconciled)", 0.80, 0.40, 0.40, true, 1_006.00
        );
        repo1.reconcileCandleOutcome("inst-recon", c1, TradeDirection.DOWN, TradeDirection.UP, 0.80, List.of(correctedC1));

        // Balance chain must be $1,006.00 after c1, $1,011.00 after c2; Brier = (0.04 + 0.09) / 2 = 0.065
        assertThat(repo1.getCurrentBalance("inst-recon", 1_000.0)).isCloseTo(1_011.00, within(1e-9));
        List<TradeRecord> trades = repo1.getTrades("inst-recon");
        assertThat(trades).hasSize(2);
        assertThat(trades.get(0).balanceAfterTrade()).isCloseTo(1_006.00, within(1e-9));
        assertThat(trades.get(1).balanceAfterTrade()).isCloseTo(1_011.00, within(1e-9));
        assertThat(repo1.getMetrics("inst-recon", 1_000.0).brierScore()).isCloseTo(0.065, within(1e-9));

        // Verify exact persistence across restart
        PaperTradeRepository repo2 = new PaperTradeRepository(
                tempDir.resolve("recon-test").toString(), 1_000.0, objectMapper, metricsCalculator);
        assertThat(repo2.getCurrentBalance("inst-recon", 1_000.0)).isCloseTo(1_011.00, within(1e-9));
        assertThat(repo2.getTrades("inst-recon").get(1).balanceAfterTrade()).isCloseTo(1_011.00, within(1e-9));
        assertThat(repo2.getMetrics("inst-recon", 1_000.0).brierScore()).isCloseTo(0.065, within(1e-9));

        // Out-of-order delayed missed-rollover candle (c0 < c1 < c2) settling AFTER c2 MUST still be recorded in Brier!
        long c0 = c1 - 900L;
        repo1.recordCandleOutcome("inst-recon", c0, 0.50, TradeDirection.UP); // diff=0.5 -> 0.25; avg=(0.04+0.09+0.25)/3
        repo1.recordCandleOutcome("inst-recon", c0, 0.10, TradeDirection.DOWN); // duplicate c0 ignored
        assertThat(repo1.getMetrics("inst-recon", 1_000.0).brierScore()).isCloseTo((0.04 + 0.09 + 0.25) / 3.0, within(1e-9));
    }
}
