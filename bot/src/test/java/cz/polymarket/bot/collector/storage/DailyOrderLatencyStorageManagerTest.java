package cz.polymarket.bot.collector.storage;

import com.fasterxml.jackson.databind.ObjectMapper;
import cz.polymarket.bot.monitoring.OrderLatencyCategory;
import cz.polymarket.bot.monitoring.OrderLatencySample;
import cz.polymarket.bot.monitoring.OrderLatencySource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link DailyOrderLatencyStorageManager} verifying UTC daily {@code .jsonl.zst}
 * persistence, flush, reload round-trip, and UTC midnight file rotation.
 */
class DailyOrderLatencyStorageManagerTest {

    @TempDir
    Path tempDir;

    @Test
    void shouldPersistFlushAndReloadDailyLatencySamples() {
        ObjectMapper mapper = new ObjectMapper();
        LocalDate day1 = LocalDate.of(2026, 12, 5);
        LocalDate day2 = LocalDate.of(2026, 12, 6);
        long ts1 = day1.atTime(14, 15, 0).toInstant(ZoneOffset.UTC).toEpochMilli();
        long ts2 = day1.atTime(14, 15, 10).toInstant(ZoneOffset.UTC).toEpochMilli();
        long ts3 = day2.atTime(0, 0, 5).toInstant(ZoneOffset.UTC).toEpochMilli();

        DailyOrderLatencyStorageManager storage = new DailyOrderLatencyStorageManager(tempDir.toString(), mapper);
        OrderLatencySample s1 = new OrderLatencySample(
                ts1, OrderLatencyCategory.MAKER_PLACE, OrderLatencySource.PROBE,
                "", "5m", 120_000L, 1.25, 240.50, 241.75, 255.10, 14L, true, "OK"
        );
        OrderLatencySample s2 = new OrderLatencySample(
                ts2, OrderLatencyCategory.MAKER_CANCEL, OrderLatencySource.LIVE_ORDER,
                "latency-5m", "5m", 110_000L, 0.0, 188.40, 188.40, 199.80, 12L, true, "OK"
        );
        OrderLatencySample s3 = new OrderLatencySample(
                ts3, OrderLatencyCategory.BASELINE_TIME, OrderLatencySource.PROBE,
                "", "", -1L, 0.0, 18.20, 18.20, null, -1L, true, "OK"
        );

        storage.recordSample(s1);
        storage.recordSample(s2);
        storage.recordSample(s3);
        storage.close();

        Path day1Path = storage.resolveDailyFilePath(day1);
        Path day2Path = storage.resolveDailyFilePath(day2);
        assertThat(Files.isRegularFile(day1Path)).isTrue();
        assertThat(Files.isRegularFile(day2Path)).isTrue();
        assertThat(storage.getTotalRecordsWritten()).isEqualTo(3L);

        // Reload in a fresh instance (simulating application restart)
        DailyOrderLatencyStorageManager reloaded = new DailyOrderLatencyStorageManager(tempDir.toString(), mapper);
        List<OrderLatencySample> day1Loaded = reloaded.loadDaySamples(day1);
        List<OrderLatencySample> day2Loaded = reloaded.loadDaySamples(day2);
        List<OrderLatencySample> missingLoaded = reloaded.loadDaySamples(LocalDate.of(2026, 12, 4));

        assertThat(day1Loaded).containsExactly(s1, s2);
        assertThat(day2Loaded).containsExactly(s3);
        assertThat(missingLoaded).isEmpty();
        assertThat(Instant.ofEpochMilli(day1Loaded.getFirst().timestampMs()).atZone(ZoneOffset.UTC).toLocalDate())
                .isEqualTo(day1);
    }
}
