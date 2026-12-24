package cz.polymarket.bot.collector.storage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link DailyBinanceStorageManager} verifying daily file writing for Binance USD-M
 * Futures {@code bookTicker}, automatic UTC midnight file rotation, and empty payload handling.
 */
class DailyBinanceStorageManagerTest {

    @TempDir
    Path tempDir;

    @Test
    void shouldWriteFuturesBookTickerStreamToDailyFilesAndRotateAtUtcMidnight() throws Exception {
        DailyBinanceStorageManager manager = new DailyBinanceStorageManager(tempDir.toString(), "BTCUSDT");

        long day1Ts = Instant.parse("2026-10-10T23:59:59.500Z").toEpochMilli();
        long day2Ts = Instant.parse("2026-10-11T00:00:00.100Z").toEpochMilli();

        manager.recordBytes(
                "{\"e\":\"bookTicker\",\"u\":400900217,\"s\":\"BTCUSDT\",\"b\":\"78099.90\",\"B\":\"1.20\",\"a\":\"78100.10\",\"A\":\"0.85\",\"T\":1789041599500,\"E\":1789041599501}".getBytes(StandardCharsets.UTF_8),
                day1Ts
        );
        manager.record(
                "{\"e\":\"bookTicker\",\"u\":400900218,\"s\":\"BTCUSDT\",\"b\":\"78119.50\",\"B\":\"2.50\",\"a\":\"78120.00\",\"A\":\"1.75\",\"T\":1789041600100,\"E\":1789041600101}",
                day2Ts
        );

        manager.closeAll();

        Path futBookTickerDay1 = tempDir.resolve("binance/futures/BTCUSDT/bookTicker/BTCUSDT-bookTicker-2026-10-10.jsonl.zst");
        Path futBookTickerDay2 = tempDir.resolve("binance/futures/BTCUSDT/bookTicker/BTCUSDT-bookTicker-2026-10-11.jsonl.zst");

        assertThat(Files.exists(futBookTickerDay1)).isTrue();
        assertThat(Files.exists(futBookTickerDay2)).isTrue();
        assertThat(Files.exists(tempDir.resolve("binance/spot"))).isFalse();
        assertThat(manager.getTotalRecordsWritten()).isEqualTo(2L);

        List<String> day1Lines = ZstdJsonlWriterTest.readAllZstdLines(futBookTickerDay1);
        assertThat(day1Lines).containsExactly(
                "{\"e\":\"bookTicker\",\"u\":400900217,\"s\":\"BTCUSDT\",\"b\":\"78099.90\",\"B\":\"1.20\",\"a\":\"78100.10\",\"A\":\"0.85\",\"T\":1789041599500,\"E\":1789041599501}"
        );

        List<String> day2Lines = ZstdJsonlWriterTest.readAllZstdLines(futBookTickerDay2);
        assertThat(day2Lines).containsExactly(
                "{\"e\":\"bookTicker\",\"u\":400900218,\"s\":\"BTCUSDT\",\"b\":\"78119.50\",\"B\":\"2.50\",\"a\":\"78120.00\",\"A\":\"1.75\",\"T\":1789041600100,\"E\":1789041600101}"
        );
    }

    @Test
    void shouldIgnoreNullBlankAndEmptyPayloads() {
        DailyBinanceStorageManager manager = new DailyBinanceStorageManager(tempDir.toString(), "BTCUSDT");
        long ts = Instant.parse("2026-10-10T12:00:00Z").toEpochMilli();

        manager.record(null, ts);
        manager.record("   ", ts);
        manager.recordBytes(null, ts);
        manager.recordBytes(new byte[0], ts);
        manager.closeAll();

        assertThat(manager.getTotalRecordsWritten()).isZero();
        assertThat(Files.exists(tempDir.resolve("binance"))).isFalse();
    }
}
