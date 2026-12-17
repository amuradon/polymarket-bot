package cz.polymarket.bot.storage;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.luben.zstd.Zstd;
import com.github.luben.zstd.ZstdInputStream;
import com.github.luben.zstd.ZstdOutputStream;
import cz.polymarket.bot.calculator.PerformanceMetrics;
import cz.polymarket.bot.calculator.PerformanceMetricsCalculator;
import cz.polymarket.bot.domain.TradeRecord;
import cz.polymarket.bot.engine.StrategyMode;
import io.quarkus.logging.Log;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.io.BufferedOutputStream;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;

/**
 * Crash-resilient, mode-isolated repository for {@code PAPER} and {@code LIVE} trade histories and
 * continuous performance metrics.
 * <p>
 * Persists per-instance trade executions into separate mode lanes:
 * <ul>
 *   <li>{@code <dataDir>/paper/<instanceId>/trades.jsonl.zst} (+ {@code metrics.json})</li>
 *   <li>{@code <dataDir>/live/<instanceId>/trades.jsonl.zst} (+ {@code metrics.json})</li>
 * </ul>
 * Each appended trade is compressed as an independent standard Zstandard frame ({@link Zstd#compress(byte[], int)})
 * and appended atomically so abrupt process termination can never corrupt previously committed frames;
 * Gamma reconciliation rewrites the file atomically into a single compacted Zstandard frame.
 */
@ApplicationScoped
public class TradeHistoryRepository {

    static final String TRADES_FILENAME = "trades.jsonl.zst";
    static final String METRICS_FILENAME = "metrics.json";
    private static final int ZSTD_COMPRESSION_LEVEL = 3;

    private final Path baseDataDirectory;
    private final double defaultInitialCapital;
    private final ObjectMapper objectMapper;
    private final PerformanceMetricsCalculator metricsCalculator;
    private final Map<String, InstanceTradeStore> stores = new ConcurrentHashMap<>();

    /**
     * Constructs the multi-instance trade history repository.
     *
     * @param dataDir               root directory containing {@code paper/} and {@code live/} subdirectories
     * @param defaultInitialCapital fallback starting capital when not specified per instance
     * @param objectMapper          shared Jackson {@link ObjectMapper}
     * @param metricsCalculator     performance metrics calculator
     */
    @Inject
    public TradeHistoryRepository(
            @ConfigProperty(name = "polymarket.trading.data-dir", defaultValue = "data") String dataDir,
            @ConfigProperty(name = "polymarket.paper.initial-capital", defaultValue = "10000.0") double defaultInitialCapital,
            ObjectMapper objectMapper,
            PerformanceMetricsCalculator metricsCalculator) {
        if (dataDir == null || dataDir.isBlank()) {
            throw new IllegalArgumentException("dataDir cannot be null or blank");
        }
        if (defaultInitialCapital <= 0.0 || !Double.isFinite(defaultInitialCapital)) {
            throw new IllegalArgumentException("defaultInitialCapital must be positive and finite");
        }
        if (objectMapper == null) {
            throw new IllegalArgumentException("objectMapper cannot be null");
        }
        if (metricsCalculator == null) {
            throw new IllegalArgumentException("metricsCalculator cannot be null");
        }
        Path path = Path.of(dataDir);
        this.baseDataDirectory = path.isAbsolute() ? path : path.toAbsolutePath();
        this.defaultInitialCapital = defaultInitialCapital;
        this.objectMapper = objectMapper;
        this.metricsCalculator = metricsCalculator;

        try {
            Files.createDirectories(baseDataDirectory.resolve("paper"));
            Files.createDirectories(baseDataDirectory.resolve("live"));
        } catch (IOException e) {
            throw new RuntimeException("Could not create trade history root directories under: " + baseDataDirectory, e);
        }
    }

    /**
     * Returns or lazily initializes the isolated store for {@code (instanceId, executionMode)}.
     *
     * @param instanceId     unique strategy instance identifier
     * @param executionMode  immutable execution lane ({@link StrategyMode#PAPER} or {@link StrategyMode#LIVE})
     * @param initialCapital starting capital for metrics calculation and empty initialization
     * @return isolated {@link InstanceTradeStore}
     */
    public InstanceTradeStore getOrCreateStore(String instanceId, StrategyMode executionMode, double initialCapital) {
        String id = normalizeInstanceId(instanceId);
        StrategyMode lane = requireExecutionMode(executionMode);
        String key = storeKey(id, lane);
        double resolvedCapital = resolveCapital(initialCapital);
        return stores.computeIfAbsent(key, ignored -> new InstanceTradeStore(
                id, lane, resolveInstanceDirectory(id, lane), resolvedCapital, objectMapper, metricsCalculator));
    }

    /**
     * Appends an executed trade for {@code (instanceId, executionMode)} and updates atomic metrics on disk.
     *
     * @param instanceId    unique strategy instance identifier
     * @param executionMode immutable execution lane ({@link StrategyMode#PAPER} or {@link StrategyMode#LIVE})
     * @param trade         executed trade record
     */
    public void recordTrade(String instanceId, StrategyMode executionMode, TradeRecord trade) {
        getOrCreateStore(instanceId, executionMode, defaultInitialCapital).recordTrade(trade);
    }

    /**
     * Atomically reconciles a previously settled candle's ledger entries when Polymarket's
     * authoritative Gamma resolution disagrees with local PolyBolt TWAP settlement.
     *
     * @param instanceId      unique strategy instance identifier
     * @param executionMode   immutable execution lane ({@link StrategyMode#PAPER} or {@link StrategyMode#LIVE})
     * @param candleStartSec  reconciled candle start timestamp in epoch seconds UTC
     * @param correctedTrades recomputed resolution {@link TradeRecord}s for {@code candleStartSec}
     */
    public void reconcileCandleOutcome(
            String instanceId,
            StrategyMode executionMode,
            long candleStartSec,
            List<TradeRecord> correctedTrades) {
        getOrCreateStore(instanceId, executionMode, defaultInitialCapital)
                .reconcileCandleOutcome(candleStartSec, correctedTrades);
    }

    /**
     * Returns an unmodifiable snapshot of recorded trades for {@code (instanceId, executionMode)} without
     * lazily creating directories or caching a default {@code $10,000} store when no history exists on disk.
     *
     * @param instanceId     unique strategy instance identifier
     * @param executionMode  immutable execution lane ({@link StrategyMode#PAPER} or {@link StrategyMode#LIVE})
     * @param initialCapital allocated instance capital used if restoring existing persisted files from disk
     * @return recorded trades (empty list if none exist)
     */
    public List<TradeRecord> getTradesReadOnly(String instanceId, StrategyMode executionMode, double initialCapital) {
        String id = normalizeInstanceId(instanceId);
        StrategyMode lane = requireExecutionMode(executionMode);
        InstanceTradeStore existing = stores.get(storeKey(id, lane));
        if (existing != null) {
            return existing.getTrades();
        }
        if (!hasPersistedHistoryOnDisk(id, lane)) {
            return List.of();
        }
        return getOrCreateStore(id, lane, initialCapital).getTrades();
    }

    /**
     * Returns current aggregated performance metrics for {@code (instanceId, executionMode)} without
     * lazily creating directories or caching a store when no history exists on disk.
     *
     * @param instanceId     unique strategy instance identifier
     * @param executionMode  immutable execution lane ({@link StrategyMode#PAPER} or {@link StrategyMode#LIVE})
     * @param initialCapital allocated instance capital used for empty metrics or disk restoration
     * @return current {@link PerformanceMetrics}
     */
    public PerformanceMetrics getMetricsReadOnly(String instanceId, StrategyMode executionMode, double initialCapital) {
        String id = normalizeInstanceId(instanceId);
        StrategyMode lane = requireExecutionMode(executionMode);
        InstanceTradeStore existing = stores.get(storeKey(id, lane));
        if (existing != null) {
            return existing.getMetrics();
        }
        if (!hasPersistedHistoryOnDisk(id, lane)) {
            return PerformanceMetrics.empty(resolveCapital(initialCapital));
        }
        return getOrCreateStore(id, lane, initialCapital).getMetrics();
    }

    /**
     * Returns current persisted balance in USD for {@code (instanceId, executionMode)}.
     *
     * @param instanceId     unique strategy instance identifier
     * @param executionMode  immutable execution lane ({@link StrategyMode#PAPER} or {@link StrategyMode#LIVE})
     * @param initialCapital starting capital when initializing lazily
     * @return current balance in USD
     */
    public double getCurrentBalance(String instanceId, StrategyMode executionMode, double initialCapital) {
        return getOrCreateStore(instanceId, executionMode, initialCapital).getCurrentBalance();
    }

    /**
     * Clears persisted trade history on disk and in memory for {@code (instanceId, executionMode)}.
     *
     * @param instanceId    unique strategy instance identifier
     * @param executionMode immutable execution lane ({@link StrategyMode#PAPER} or {@link StrategyMode#LIVE})
     * @param newCapital    new starting capital in USD
     */
    public void reset(String instanceId, StrategyMode executionMode, double newCapital) {
        String id = normalizeInstanceId(instanceId);
        StrategyMode lane = requireExecutionMode(executionMode);
        double resolvedCapital = resolveCapital(newCapital);
        String key = storeKey(id, lane);
        InstanceTradeStore store = stores.get(key);
        if (store != null) {
            store.reset(resolvedCapital);
        } else if (hasPersistedHistoryOnDisk(id, lane) || Files.exists(resolveInstanceDirectory(id, lane))) {
            getOrCreateStore(id, lane, resolvedCapital).reset(resolvedCapital);
        }
    }

    /**
     * Deletes all persisted trade history files and removes cached stores for a deleted strategy instance.
     *
     * @param instanceId    unique strategy instance identifier
     * @param executionMode immutable execution lane ({@link StrategyMode#PAPER} or {@link StrategyMode#LIVE})
     */
    public void deleteStore(String instanceId, StrategyMode executionMode) {
        String id = normalizeInstanceId(instanceId);
        StrategyMode lane = requireExecutionMode(executionMode);
        String key = storeKey(id, lane);
        InstanceTradeStore removed = stores.remove(key);
        Path instanceDir = resolveInstanceDirectory(id, lane);
        if (removed != null) {
            removed.reset(defaultInitialCapital);
        }
        deleteDirectoryTree(instanceDir);
    }

    /**
     * Resolves the filesystem directory backing {@code (instanceId, executionMode)}:
     * {@code <baseDataDirectory>/{paper|live}/<instanceId>}.
     *
     * @param instanceId    unique strategy instance identifier
     * @param executionMode immutable execution lane ({@link StrategyMode#PAPER} or {@link StrategyMode#LIVE})
     * @return resolved instance directory path
     */
    public Path resolveInstanceDirectory(String instanceId, StrategyMode executionMode) {
        String id = normalizeInstanceId(instanceId);
        StrategyMode lane = requireExecutionMode(executionMode);
        return baseDataDirectory.resolve(lane.name().toLowerCase(Locale.ROOT)).resolve(id);
    }

    /**
     * Returns the configured fallback capital in USD.
     *
     * @return default starting capital
     */
    public double getDefaultInitialCapital() {
        return defaultInitialCapital;
    }

    /**
     * Returns the root trading history data directory path containing {@code paper/} and {@code live/}.
     *
     * @return root directory path
     */
    public Path getBaseDataDirectory() {
        return baseDataDirectory;
    }

    private boolean hasPersistedHistoryOnDisk(String id, StrategyMode lane) {
        Path dir = resolveInstanceDirectory(id, lane);
        return Files.exists(dir.resolve(TRADES_FILENAME));
    }

    private double resolveCapital(double requestedCapital) {
        return (Double.isFinite(requestedCapital) && requestedCapital > 0.0)
                ? requestedCapital
                : defaultInitialCapital;
    }

    private static StrategyMode requireExecutionMode(StrategyMode executionMode) {
        if (executionMode != StrategyMode.PAPER && executionMode != StrategyMode.LIVE) {
            throw new IllegalArgumentException(
                    "TradeHistoryRepository requires executionMode LIVE or PAPER, got: " + executionMode);
        }
        return executionMode;
    }

    private static String storeKey(String id, StrategyMode lane) {
        return lane.name() + ":" + id;
    }

    private static String normalizeInstanceId(String instanceId) {
        if (instanceId == null || instanceId.isBlank()) {
            throw new IllegalArgumentException("instanceId cannot be null or blank");
        }
        String trimmed = instanceId.trim();
        if (!trimmed.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}")) {
            throw new IllegalArgumentException("Invalid instanceId for storage path: " + instanceId);
        }
        return trimmed;
    }

    private static void deleteDirectoryTree(Path directory) {
        if (!Files.exists(directory)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(directory)) {
            walk.sorted(Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException e) {
                    Log.warnf("Failed deleting trade history file %s: %s", path, e.getMessage());
                }
            });
        } catch (IOException e) {
            Log.warnf("Failed walking trade history directory %s: %s", directory, e.getMessage());
        }
    }

    /**
     * Isolated per-instance trade ledger backed by multi-frame {@code trades.jsonl.zst} and {@code metrics.json}.
     */
    public static final class InstanceTradeStore {

        private final String instanceId;
        private final StrategyMode executionMode;
        private final Path instanceDir;
        private final ObjectMapper objectMapper;
        private final PerformanceMetricsCalculator metricsCalculator;

        private final List<TradeRecord> trades = new CopyOnWriteArrayList<>();
        private volatile double initialCapital;
        private volatile double currentBalance;
        private volatile PerformanceMetrics currentMetrics;

        private InstanceTradeStore(
                String instanceId,
                StrategyMode executionMode,
                Path instanceDir,
                double initialCapital,
                ObjectMapper objectMapper,
                PerformanceMetricsCalculator metricsCalculator) {
            this.instanceId = instanceId;
            this.executionMode = executionMode;
            this.instanceDir = instanceDir;
            this.initialCapital = initialCapital;
            this.objectMapper = objectMapper;
            this.metricsCalculator = metricsCalculator;
            initialize();
        }

        private synchronized void initialize() {
            try {
                Files.createDirectories(instanceDir);
                Path tradesFile = instanceDir.resolve(TRADES_FILENAME);
                if (Files.exists(tradesFile) && Files.size(tradesFile) > 0L) {
                    List<TradeRecord> loaded = new ArrayList<>();
                    try (InputStream rawIn = Files.newInputStream(tradesFile);
                         ZstdInputStream zstdIn = new ZstdInputStream(rawIn);
                         BufferedReader reader = new BufferedReader(new InputStreamReader(zstdIn, StandardCharsets.UTF_8))) {
                        zstdIn.setContinuous(true);
                        String line;
                        while ((line = reader.readLine()) != null) {
                            String trimmed = line.trim();
                            if (trimmed.isEmpty()) {
                                continue;
                            }
                            try {
                                loaded.add(objectMapper.readValue(trimmed, TradeRecord.class));
                            } catch (Exception e) {
                                Log.warnf("Skipping malformed trade line in %s: %s (%s)",
                                        tradesFile, trimmed, e.getMessage());
                            }
                        }
                    }
                    trades.addAll(loaded);
                    Log.infof("Restored %d %s trade(s) for instance %s from %s",
                            trades.size(), executionMode, instanceId, tradesFile);
                }

                if (trades.isEmpty()) {
                    this.currentBalance = initialCapital;
                    this.currentMetrics = PerformanceMetrics.empty(initialCapital);
                } else {
                    this.currentBalance = trades.getLast().balanceAfterTrade();
                    recomputeMetricsLocked();
                }
            } catch (IOException e) {
                throw new RuntimeException(
                        "Could not initialize " + executionMode + " trade store for " + instanceId, e);
            }
        }

        /**
         * Appends an executed trade as an independent Zstandard frame to {@code trades.jsonl.zst}
         * and atomically updates {@code metrics.json}.
         *
         * @param trade executed trade record
         */
        public synchronized void recordTrade(TradeRecord trade) {
            if (trade == null) {
                throw new IllegalArgumentException("Trade record cannot be null");
            }
            trades.add(trade);
            this.currentBalance = trade.balanceAfterTrade();
            recomputeMetricsLocked();

            Path tradesFile = instanceDir.resolve(TRADES_FILENAME);
            try {
                byte[] lineBytes = (objectMapper.writeValueAsString(trade) + "\n").getBytes(StandardCharsets.UTF_8);
                byte[] compressedFrame = Zstd.compress(lineBytes, ZSTD_COMPRESSION_LEVEL);
                Files.write(
                        tradesFile,
                        compressedFrame,
                        StandardOpenOption.CREATE,
                        StandardOpenOption.APPEND,
                        StandardOpenOption.WRITE
                );
            } catch (IOException e) {
                throw new RuntimeException("Failed to persist trade to " + tradesFile, e);
            }
            writeMetricsSnapshot();
        }

        /**
         * Atomically replaces flipped resolution trades for {@code candleStartSec}, recalculates
         * {@code balanceAfterTrade} across the full ledger from {@code initialCapital}, and atomically
         * rewrites {@code trades.jsonl.zst} and {@code metrics.json}.
         *
         * @param candleStartSec  reconciled candle start epoch second UTC
         * @param correctedTrades recomputed resolution trades replacing prior candle records
         */
        public synchronized void reconcileCandleOutcome(
                long candleStartSec,
                List<TradeRecord> correctedTrades) {
            if (candleStartSec <= 0L) {
                return;
            }

            List<TradeRecord> rebuilt = new ArrayList<>(trades.size() + (correctedTrades != null ? correctedTrades.size() : 0));
            boolean insertedCorrected = false;
            for (TradeRecord existing : trades) {
                boolean isTargetResolution = existing.intervalStartSec() == candleStartSec
                        && existing.exitReason() != null
                        && (existing.exitReason().startsWith("Resolution")
                        || existing.exitReason().contains("Late /ws/user SELL"));
                if (isTargetResolution) {
                    if (!insertedCorrected && correctedTrades != null) {
                        rebuilt.addAll(correctedTrades);
                        insertedCorrected = true;
                    }
                    continue;
                }
                rebuilt.add(existing);
            }
            if (!insertedCorrected && correctedTrades != null && !correctedTrades.isEmpty()) {
                rebuilt.addAll(correctedTrades);
            }

            double runningBal = initialCapital;
            List<TradeRecord> normalized = new ArrayList<>(rebuilt.size());
            for (TradeRecord tr : rebuilt) {
                runningBal += tr.netPnl();
                normalized.add(new TradeRecord(
                        tr.entryTimeUtc(),
                        tr.intervalStartSec(),
                        tr.side(),
                        tr.entryPrice(),
                        tr.exitPrice(),
                        tr.sizeUsd(),
                        tr.shares(),
                        tr.feeUsd(),
                        tr.netPnl(),
                        tr.exitReason(),
                        tr.modelProbability(),
                        tr.marketPrice(),
                        tr.edge(),
                        tr.isWin(),
                        runningBal
                ));
            }
            trades.clear();
            trades.addAll(normalized);
            this.currentBalance = normalized.isEmpty() ? initialCapital : runningBal;
            if (trades.isEmpty()) {
                this.currentMetrics = PerformanceMetrics.empty(initialCapital);
            } else {
                recomputeMetricsLocked();
            }
            rewriteTradesAtomically();
            writeMetricsSnapshot();
        }

        private void rewriteTradesAtomically() {
            Path tradesFile = instanceDir.resolve(TRADES_FILENAME);
            Path tempFile = instanceDir.resolve(TRADES_FILENAME + ".tmp");
            try {
                if (trades.isEmpty()) {
                    Files.deleteIfExists(tradesFile);
                    Files.deleteIfExists(tempFile);
                    return;
                }
                try (OutputStream fileOut = Files.newOutputStream(
                        tempFile,
                        StandardOpenOption.CREATE,
                        StandardOpenOption.TRUNCATE_EXISTING,
                        StandardOpenOption.WRITE);
                     BufferedOutputStream buffered = new BufferedOutputStream(fileOut);
                     ZstdOutputStream zstdOut = new ZstdOutputStream(buffered, ZSTD_COMPRESSION_LEVEL)) {
                    for (TradeRecord tr : trades) {
                        byte[] lineBytes = (objectMapper.writeValueAsString(tr) + "\n").getBytes(StandardCharsets.UTF_8);
                        zstdOut.write(lineBytes);
                    }
                }
                moveAtomically(tempFile, tradesFile);
            } catch (IOException e) {
                Log.warnf("Failed rewriting %s trades during Gamma reconciliation for %s: %s",
                        executionMode, instanceId, e.getMessage());
            }
        }

        /**
         * Clears persisted history and resets initial balance to {@code newCapital}.
         *
         * @param newCapital new starting capital in USD
         */
        public synchronized void reset(double newCapital) {
            this.initialCapital = newCapital;
            trades.clear();
            this.currentBalance = newCapital;
            this.currentMetrics = PerformanceMetrics.empty(newCapital);
            try {
                Files.deleteIfExists(instanceDir.resolve(TRADES_FILENAME));
            } catch (IOException e) {
                Log.warnf("Failed deleting %s history for %s during reset: %s",
                        executionMode, instanceId, e.getMessage());
            }
            writeMetricsSnapshot();
        }

        private void recomputeMetricsLocked() {
            double durationDays = PerformanceMetricsCalculator.computeElapsedDurationDays(trades);
            this.currentMetrics = metricsCalculator.calculate(trades, initialCapital, durationDays);
        }

        /** Returns recorded trades for this instance. */
        public List<TradeRecord> getTrades() {
            return Collections.unmodifiableList(trades);
        }

        /** Returns current aggregated performance metrics for this instance. */
        public PerformanceMetrics getMetrics() {
            return currentMetrics;
        }

        /** Returns current persisted balance in USD for this instance. */
        public double getCurrentBalance() {
            return currentBalance;
        }

        /** Returns initial capital in USD for this instance. */
        public double getInitialCapital() {
            return initialCapital;
        }

        private void writeMetricsSnapshot() {
            Path metricsFile = instanceDir.resolve(METRICS_FILENAME);
            Path tempFile = instanceDir.resolve(METRICS_FILENAME + ".tmp");
            try {
                Files.writeString(tempFile, objectMapper.writeValueAsString(currentMetrics),
                        StandardOpenOption.CREATE,
                        StandardOpenOption.TRUNCATE_EXISTING,
                        StandardOpenOption.WRITE);
                moveAtomically(tempFile, metricsFile);
            } catch (IOException e) {
                Log.warnf("Failed to write %s metrics snapshot for %s: %s",
                        executionMode, instanceId, e.getMessage());
            }
        }

        private static void moveAtomically(Path source, Path target) throws IOException {
            try {
                Files.move(source, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (IOException atomicUnsupported) {
                Files.move(source, target, StandardCopyOption.REPLACE_EXISTING);
            }
        }
    }
}
