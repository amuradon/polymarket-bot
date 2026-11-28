package cz.polymarket.bot.storage;

import com.fasterxml.jackson.databind.ObjectMapper;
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
}
