package cz.polymarket.bot.collector.storage;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.luben.zstd.ZstdInputStream;
import cz.polymarket.bot.monitoring.OrderLatencySample;
import io.quarkus.logging.Log;
import io.quarkus.scheduler.Scheduled;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.io.BufferedInputStream;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Persists finalized {@link OrderLatencySample} telemetry into UTC daily Zstandard JSONL archives
 * ({@code <data-dir>/latency/order_latency_YYYY-MM-DD.jsonl.zst}) and reloads the current day's
 * history on startup so latency charts survive restarts and deployments.
 * <p>
 * Callers enqueue samples lock-free via {@link #recordSample(OrderLatencySample)}; JSON serialization
 * and Zstd disk I/O run strictly off {@code vCPU #0} / {@code HttpClient} threads during periodic
 * background {@link #flush()} and shutdown {@link #close()}.
 */
@ApplicationScoped
public class DailyOrderLatencyStorageManager {

    private static final DateTimeFormatter UTC_DATE_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd");

    private final Path latencyDir;
    private final ObjectMapper objectMapper;
    private final ConcurrentLinkedQueue<OrderLatencySample> writeQueue = new ConcurrentLinkedQueue<>();
    private final Object writerLock = new Object();
    private final AtomicLong totalRecordsWritten = new AtomicLong(0L);

    private LocalDate activeDate;
    private ZstdJsonlWriter activeWriter;

    /**
     * Constructs the daily order-latency storage manager.
     *
     * @param dataDirStr   root collector data directory path
     * @param objectMapper Jackson JSON mapper
     */
    @Inject
    public DailyOrderLatencyStorageManager(
            @ConfigProperty(name = "polymarket.collector.data-dir", defaultValue = "data/collector")
            String dataDirStr,
            ObjectMapper objectMapper) {
        if (dataDirStr == null || dataDirStr.isBlank() || objectMapper == null) {
            throw new IllegalArgumentException("dataDirStr and objectMapper cannot be null or blank");
        }
        this.latencyDir = Path.of(dataDirStr).resolve("latency");
        this.objectMapper = objectMapper;
    }

    /**
     * Enqueues a finalized {@link OrderLatencySample} lock-free for asynchronous Zstd persistence.
     * Performs zero serialization, locking, or disk I/O on the calling thread.
     *
     * @param sample finalized latency sample
     */
    public void recordSample(OrderLatencySample sample) {
        if (sample != null) {
            writeQueue.offer(sample);
        }
    }

    /**
     * Loads all valid {@link OrderLatencySample} records from the specified UTC date's {@code .jsonl.zst} archive.
     * Gracefully skips truncated or malformed tail lines (e.g. after an unclean process termination).
     *
     * @param utcDate target UTC date
     * @return immutable list of loaded samples in chronological file order
     */
    public List<OrderLatencySample> loadDaySamples(LocalDate utcDate) {
        if (utcDate == null) {
            return List.of();
        }
        flush();
        Path filePath = resolveDailyFilePath(utcDate);
        if (!Files.isRegularFile(filePath)) {
            return List.of();
        }
        List<OrderLatencySample> loaded = new ArrayList<>();
        synchronized (writerLock) {
            try (ZstdInputStream zstdIn = new ZstdInputStream(new BufferedInputStream(Files.newInputStream(filePath)));
                 BufferedReader reader = new BufferedReader(new InputStreamReader(zstdIn, StandardCharsets.UTF_8))) {
                zstdIn.setContinuous(true);
                String line;
                while ((line = reader.readLine()) != null) {
                    if (line.isBlank()) {
                        continue;
                    }
                    try {
                        loaded.add(objectMapper.readValue(line, OrderLatencySample.class));
                    } catch (Exception parseEx) {
                        Log.debugf("Skipping malformed order latency archive line in %s: %s",
                                filePath.getFileName(), parseEx.getMessage());
                    }
                }
            } catch (IOException e) {
                Log.warnf("Partial or failed read of order latency archive %s (loaded %d samples): %s",
                        filePath, loaded.size(), e.getMessage());
            }
        }
        return List.copyOf(loaded);
    }

    /**
     * Drains queued latency samples, serializes them off hot-path threads, and flushes the Zstandard frame to disk.
     */
    @Scheduled(every = "${polymarket.collector.flush-interval:5s}", concurrentExecution = Scheduled.ConcurrentExecution.SKIP)
    public void flush() {
        synchronized (writerLock) {
            drainQueueLocked();
            if (activeWriter != null) {
                try {
                    activeWriter.flush();
                } catch (IOException e) {
                    Log.warnf("Failed to flush order latency Zstd writer: %s", e.getMessage());
                }
            }
        }
    }

    /**
     * Drains all remaining queued samples, flushes, and closes the active Zstandard writer cleanly on shutdown.
     */
    @PreDestroy
    public void close() {
        synchronized (writerLock) {
            drainQueueLocked();
            closeActiveWriter();
        }
    }

    /**
     * Resolves the daily archive path for the supplied UTC date.
     *
     * @param utcDate target UTC date
     * @return resolved {@code .jsonl.zst} file path
     */
    public Path resolveDailyFilePath(LocalDate utcDate) {
        String filename = "order_latency_" + utcDate.format(UTC_DATE_FORMATTER) + ".jsonl.zst";
        return latencyDir.resolve(filename);
    }

    /**
     * Returns the total number of latency samples persisted to disk since application startup.
     *
     * @return written sample count
     */
    public long getTotalRecordsWritten() {
        return totalRecordsWritten.get();
    }

    private void drainQueueLocked() {
        OrderLatencySample sample;
        while ((sample = writeQueue.poll()) != null) {
            LocalDate utcDate = Instant.ofEpochMilli(sample.timestampMs()).atZone(ZoneOffset.UTC).toLocalDate();
            try {
                byte[] jsonBytes = objectMapper.writeValueAsBytes(sample);
                ZstdJsonlWriter writer = getOrRotateWriter(utcDate);
                writer.writeRawJsonLine(jsonBytes);
                totalRecordsWritten.incrementAndGet();
            } catch (Exception e) {
                Log.warnf("Failed to persist OrderLatencySample to Zstd archive: %s", e.getMessage());
            }
        }
    }

    private ZstdJsonlWriter getOrRotateWriter(LocalDate utcDate) throws IOException {
        if (activeWriter != null && utcDate.equals(activeDate)) {
            return activeWriter;
        }
        closeActiveWriter();
        Path targetPath = resolveDailyFilePath(utcDate);
        activeWriter = new ZstdJsonlWriter(targetPath);
        activeDate = utcDate;
        Log.infof("Opened order latency daily archive: %s", targetPath);
        return activeWriter;
    }

    private void closeActiveWriter() {
        if (activeWriter != null) {
            try {
                activeWriter.close();
            } catch (IOException e) {
                Log.warnf("Failed to close order latency Zstd writer: %s", e.getMessage());
            } finally {
                activeWriter = null;
                activeDate = null;
            }
        }
    }
}
