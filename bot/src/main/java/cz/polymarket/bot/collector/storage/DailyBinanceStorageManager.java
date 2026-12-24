package cz.polymarket.bot.collector.storage;

import cz.polymarket.bot.connector.binance.BinanceStreamConnector;
import cz.polymarket.bot.connector.binance.BinanceStreamType;
import io.quarkus.logging.Log;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Manages daily Zstandard streaming JSONL files ({@code .jsonl.zst}) for the Binance USD-M Futures
 * {@code bookTicker} stream ({@link BinanceStreamType#FUTURES_BOOK_TICKER}, configurable via
 * {@code polymarket.collector.binance.futures-book-ticker-enabled}), automatically rotating files at
 * UTC midnight with zero-decode {@code byte[]} writing.
 */
@ApplicationScoped
public class DailyBinanceStorageManager {

    private static final DateTimeFormatter UTC_DATE_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd");
    private static final BinanceStreamType STREAM_TYPE = BinanceStreamType.FUTURES_BOOK_TICKER;

    private final Path baseDataDir;
    private final String symbol;
    private final Object writerLock = new Object();
    private ActiveDailyWriter activeWriter;
    private final AtomicLong totalRecordsWritten = new AtomicLong(0L);

    private record ActiveDailyWriter(LocalDate utcDate, ZstdJsonlWriter writer) {
    }

    /**
     * Constructs the daily Binance USD-M Futures {@code bookTicker} storage manager.
     *
     * @param dataDirStr root collector data directory path
     * @param symbol     configured trading symbol (e.g. BTCUSDT)
     */
    @Inject
    public DailyBinanceStorageManager(
            @ConfigProperty(name = "polymarket.collector.data-dir", defaultValue = "data/collector")
            String dataDirStr,
            @ConfigProperty(name = "polymarket.collector.symbol", defaultValue = "BTCUSDT")
            String symbol) {
        this.baseDataDir = Path.of(dataDirStr);
        this.symbol = BinanceStreamConnector.normalizeSymbol(symbol);
    }

    /**
     * Records a raw Binance USD-M Futures {@code bookTicker} stream message into the UTC daily
     * {@code .jsonl.zst} file.
     *
     * @param rawJson         unmodified raw WebSocket JSON payload
     * @param recvTimestampMs local receipt timestamp in epoch milliseconds
     */
    public void record(String rawJson, long recvTimestampMs) {
        if (rawJson == null || rawJson.isBlank()) {
            return;
        }
        LocalDate utcDate = Instant.ofEpochMilli(recvTimestampMs).atZone(ZoneOffset.UTC).toLocalDate();
        synchronized (writerLock) {
            try {
                ZstdJsonlWriter writer = getOrRotateWriter(utcDate);
                writer.writeRawJsonLine(rawJson);
                totalRecordsWritten.incrementAndGet();
            } catch (IOException e) {
                Log.errorf(e, "Failed to write Binance %s event to daily Zstd file", STREAM_TYPE);
            }
        }
    }

    /**
     * Records a raw UTF-8 {@code byte[]} Binance USD-M Futures {@code bookTicker} stream payload directly
     * into the UTC daily {@code .jsonl.zst} file without allocating a {@link String}.
     *
     * @param rawPayloadBytes unmodified raw UTF-8 JSON bytes from the WebSocket frame
     * @param recvTimestampMs local receipt timestamp in epoch milliseconds
     */
    public void recordBytes(byte[] rawPayloadBytes, long recvTimestampMs) {
        if (rawPayloadBytes == null || rawPayloadBytes.length == 0) {
            return;
        }
        LocalDate utcDate = Instant.ofEpochMilli(recvTimestampMs).atZone(ZoneOffset.UTC).toLocalDate();
        synchronized (writerLock) {
            try {
                ZstdJsonlWriter writer = getOrRotateWriter(utcDate);
                writer.writeRawJsonLine(rawPayloadBytes);
                totalRecordsWritten.incrementAndGet();
            } catch (IOException e) {
                Log.errorf(e, "Failed to write Binance %s byte event to daily Zstd file", STREAM_TYPE);
            }
        }
    }

    /**
     * Flushes the open daily Binance Futures {@code bookTicker} writer to disk.
     */
    public void flushAll() {
        synchronized (writerLock) {
            if (activeWriter != null) {
                try {
                    activeWriter.writer().flush();
                } catch (IOException e) {
                    Log.warnf("Failed to flush Binance %s writer: %s", STREAM_TYPE, e.getMessage());
                }
            }
        }
    }

    /**
     * Closes the open daily Binance Futures {@code bookTicker} writer cleanly.
     */
    public void closeAll() {
        synchronized (writerLock) {
            ActiveDailyWriter active = activeWriter;
            activeWriter = null;
            if (active != null) {
                try {
                    active.writer().close();
                } catch (IOException e) {
                    Log.warnf("Failed to close Binance %s writer: %s", STREAM_TYPE, e.getMessage());
                }
            }
        }
    }

    /**
     * Resolves the daily file path for the Binance USD-M Futures {@code bookTicker} stream and UTC date.
     *
     * @param utcDate UTC date
     * @return path to the {@code .jsonl.zst} file
     */
    public Path resolveDailyFilePath(LocalDate utcDate) {
        String dateStr = utcDate.format(UTC_DATE_FORMATTER);
        String filename = symbol + "-" + STREAM_TYPE.getStreamFolder() + "-" + dateStr + ".jsonl.zst";
        return baseDataDir
                .resolve("binance")
                .resolve(STREAM_TYPE.getMarketCategory())
                .resolve(symbol)
                .resolve(STREAM_TYPE.getStreamFolder())
                .resolve(filename);
    }

    /**
     * Returns the total number of Binance Futures {@code bookTicker} records written since startup.
     *
     * @return total records written
     */
    public long getTotalRecordsWritten() {
        return totalRecordsWritten.get();
    }

    private ZstdJsonlWriter getOrRotateWriter(LocalDate utcDate) throws IOException {
        if (activeWriter != null && activeWriter.utcDate().equals(utcDate)) {
            return activeWriter.writer();
        }
        if (activeWriter != null) {
            try {
                activeWriter.writer().close();
            } catch (IOException e) {
                Log.warnf("Error closing previous day writer for %s: %s", STREAM_TYPE, e.getMessage());
            }
        }
        Path targetPath = resolveDailyFilePath(utcDate);
        ZstdJsonlWriter newWriter = new ZstdJsonlWriter(targetPath);
        activeWriter = new ActiveDailyWriter(utcDate, newWriter);
        Log.infof("Opened Binance %s daily stream file: %s", STREAM_TYPE, targetPath);
        return newWriter;
    }
}
