package cz.polymarket.bot.storage;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.luben.zstd.ZstdInputStream;
import cz.polymarket.bot.calculator.PerformanceMetrics;
import cz.polymarket.bot.calculator.PerformanceMetricsCalculator;
import cz.polymarket.bot.domain.TradeRecord;
import cz.polymarket.bot.engine.StrategyMode;
import cz.polymarket.bot.strategy.TradeDirection;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

/**
 * Unit tests for mode-isolated {@link TradeHistoryRepository} verifying multi-frame Zstandard
 * ({@code .jsonl.zst}) append durability, {@code paper/}/{@code live/} directory separation,
 * read-only zero-lazy-init queries, Gamma reconciliation compaction, and restart replay.
 */
class TradeHistoryRepositoryTest {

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
    @DisplayName("Should isolate paper/ and live/ directories, persist multi-frame trades.jsonl.zst, and survive restart")
    void shouldIsolatePaperAndLiveLanesInZstdAndSurviveRestart() throws IOException {
        TradeHistoryRepository repo1 = new TradeHistoryRepository(
                tempDir.toString(),
                10_000.0,
                objectMapper,
                metricsCalculator
        );
        repo1.getOrCreateStore("inst-a", StrategyMode.PAPER, 10_000.0);
        repo1.getOrCreateStore("inst-a", StrategyMode.LIVE, 2_000.0);
        repo1.getOrCreateStore("inst-b", StrategyMode.PAPER, 5_000.0);

        TradeRecord trade1 = new TradeRecord(
                "2026-10-03T12:00:00Z", 1791038400L, TradeDirection.UP,
                0.55, 0.70, 550.0, 1000.0, 10.0, 140.0,
                "Take Profit (0.70)", 0.75, 0.55, 0.20, true, 10_140.0
        );
        TradeRecord trade2 = new TradeRecord(
                "2026-10-03T12:15:00Z", 1791039300L, TradeDirection.DOWN,
                0.60, 0.00, 600.0, 1000.0, 10.0, -610.0,
                "Resolution (TWAP 60s)", 0.70, 0.60, 0.10, false, 9_530.0
        );
        TradeRecord liveTrade = new TradeRecord(
                "2026-10-03T12:05:00Z", 1791038700L, TradeDirection.UP,
                0.45, 1.00, 45.0, 100.0, 0.0, 55.0,
                "Resolution (TWAP Oracle)", 0.65, 0.45, 0.20, true, 2_055.0
        );

        repo1.recordTrade("inst-a", StrategyMode.PAPER, trade1);
        repo1.recordTrade("inst-a", StrategyMode.PAPER, trade2);
        repo1.recordTrade("inst-a", StrategyMode.LIVE, liveTrade);

        Path paperZst = tempDir.resolve("paper/inst-a/trades.jsonl.zst");
        Path liveZst = tempDir.resolve("live/inst-a/trades.jsonl.zst");
        assertThat(Files.exists(paperZst)).isTrue();
        assertThat(Files.exists(liveZst)).isTrue();
        assertThat(Files.exists(tempDir.resolve("paper/inst-a/metrics.json"))).isTrue();
        assertThat(Files.exists(tempDir.resolve("live/inst-a/metrics.json"))).isTrue();

        // Verify standard continuous Zstd decompression reads all concatenated frames
        List<String> decompressedPaperLines = readZstdLines(paperZst);
        assertThat(decompressedPaperLines).hasSize(2);
        assertThat(readZstdLines(liveZst)).hasSize(1);

        // Fresh repository instance restores both lanes independently
        TradeHistoryRepository repo2 = new TradeHistoryRepository(
                tempDir.toString(),
                10_000.0,
                objectMapper,
                metricsCalculator
        );
        assertThat(repo2.getTradesReadOnly("inst-a", StrategyMode.PAPER, 10_000.0)).hasSize(2);
        assertThat(repo2.getCurrentBalance("inst-a", StrategyMode.PAPER, 10_000.0)).isEqualTo(9_530.0);
        assertThat(repo2.getMetricsReadOnly("inst-a", StrategyMode.PAPER, 10_000.0).winRatePct()).isEqualTo(50.0);

        assertThat(repo2.getTradesReadOnly("inst-a", StrategyMode.LIVE, 2_000.0)).hasSize(1);
        assertThat(repo2.getCurrentBalance("inst-a", StrategyMode.LIVE, 2_000.0)).isEqualTo(2_055.0);

        // Resetting PAPER lane must NOT affect LIVE lane
        repo2.reset("inst-a", StrategyMode.PAPER, 2_500.0);
        assertThat(repo2.getTradesReadOnly("inst-a", StrategyMode.PAPER, 2_500.0)).isEmpty();
        assertThat(repo2.getCurrentBalance("inst-a", StrategyMode.PAPER, 2_500.0)).isEqualTo(2_500.0);
        assertThat(repo2.getTradesReadOnly("inst-a", StrategyMode.LIVE, 2_000.0)).hasSize(1);

        // Deleting PAPER store must NOT delete LIVE lane
        repo2.deleteStore("inst-a", StrategyMode.PAPER);
        assertThat(Files.exists(tempDir.resolve("paper/inst-a"))).isFalse();
        assertThat(Files.exists(liveZst)).isTrue();
    }

    @Test
    @DisplayName("Read-only queries for unseen/OFF instance must NOT lazily create directories or lock capital at $10,000")
    void readOnlyQueriesMustNotLazilyInitializeDefaultTenThousandStore() {
        TradeHistoryRepository repo = new TradeHistoryRepository(
                tempDir.toString(),
                10_000.0,
                objectMapper,
                metricsCalculator
        );

        assertThat(repo.getTradesReadOnly("off-inst", StrategyMode.PAPER, 500.0)).isEmpty();
        PerformanceMetrics emptyMetrics = repo.getMetricsReadOnly("off-inst", StrategyMode.PAPER, 500.0);
        assertThat(emptyMetrics.finalBalance()).isCloseTo(500.0, within(1e-9));
        assertThat(Files.exists(tempDir.resolve("paper/off-inst"))).isFalse();

        // Later real activation with $500 capital MUST preserve $500 (not poisoned by $10,000)
        assertThat(repo.getCurrentBalance("off-inst", StrategyMode.PAPER, 500.0)).isCloseTo(500.0, within(1e-9));

        assertThatThrownBy(() -> repo.getTradesReadOnly("off-inst", StrategyMode.OFF, 500.0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("LIVE or PAPER");
    }

    @Test
    @DisplayName("Should atomically compact trades.jsonl.zst and recompute per-candle metrics during Gamma outcome reconciliation without creating brier.json")
    void shouldCompactZstdAndRecomputeMetricsOnGammaReconciliationWithoutBrierFile() throws IOException {
        TradeHistoryRepository repo1 = new TradeHistoryRepository(
                tempDir.resolve("recon").toString(), 1_000.0, objectMapper, metricsCalculator);
        repo1.getOrCreateStore("inst-recon", StrategyMode.LIVE, 1_000.0);

        long candle1Sec = 1_796_168_700L;
        TradeRecord initialLoss = new TradeRecord(
                "2026-12-01T23:45:00Z", candle1Sec, TradeDirection.UP,
                0.40, 0.00, 4.0, 10.0, 0.0, -4.0,
                "Resolution (TWAP Oracle)", 0.75, 0.40, 0.35, false, 996.0
        );
        repo1.recordTrade("inst-recon", StrategyMode.LIVE, initialLoss);

        TradeRecord flippedWin = new TradeRecord(
                "2026-12-01T23:45:00Z", candle1Sec, TradeDirection.UP,
                0.40, 1.00, 4.0, 10.0, 0.0, 6.0,
                "Resolution (Gamma Reconciled)", 0.75, 0.40, 0.35, true, 1_006.0
        );
        repo1.reconcileCandleOutcome("inst-recon", StrategyMode.LIVE, candle1Sec, List.of(flippedWin));

        assertThat(Files.exists(tempDir.resolve("recon/live/inst-recon/brier.json"))).isFalse();

        TradeHistoryRepository repo2 = new TradeHistoryRepository(
                tempDir.resolve("recon").toString(), 1_000.0, objectMapper, metricsCalculator);
        List<TradeRecord> reloaded = repo2.getTradesReadOnly("inst-recon", StrategyMode.LIVE, 1_000.0);
        assertThat(reloaded).hasSize(1);
        assertThat(reloaded.getFirst().netPnl()).isCloseTo(6.0, within(1e-9));
        assertThat(reloaded.getFirst().balanceAfterTrade()).isCloseTo(1_006.0, within(1e-9));
        PerformanceMetrics metrics = repo2.getMetricsReadOnly("inst-recon", StrategyMode.LIVE, 1_000.0);
        assertThat(metrics.tradedCandles()).isEqualTo(1);
        assertThat(metrics.winningCandles()).isEqualTo(1);
        assertThat(metrics.totalFills()).isEqualTo(1);
        assertThat(metrics.winRatePct()).isEqualTo(100.0);
        assertThat(metrics.avgEdgeAtFill()).isCloseTo(0.35, within(1e-9));
    }

    private static List<String> readZstdLines(Path file) throws IOException {
        try (InputStream raw = Files.newInputStream(file);
             ZstdInputStream zst = new ZstdInputStream(raw);
             BufferedReader br = new BufferedReader(new InputStreamReader(zst, StandardCharsets.UTF_8))) {
            zst.setContinuous(true);
            return br.lines().filter(l -> !l.isBlank()).toList();
        }
    }
}
