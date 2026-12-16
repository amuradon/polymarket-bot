package cz.polymarket.bot.storage;

import com.fasterxml.jackson.databind.ObjectMapper;
import cz.polymarket.bot.calculator.PerformanceMetrics;
import cz.polymarket.bot.calculator.PerformanceMetricsCalculator;
import cz.polymarket.bot.domain.TradeRecord;
import cz.polymarket.bot.strategy.TradeDirection;
import io.quarkus.logging.Log;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;

/**
 * Crash-resilient, instance-isolated repository for paper trading histories and continuous performance metrics.
 * Persists per-instance trade executions to line-delimited JSON ({@code <dataDir>/<instanceId>/trades.jsonl})
 * and atomic metrics snapshots ({@code <dataDir>/<instanceId>/metrics.json}).
 */
@ApplicationScoped
public class PaperTradeRepository {

    private static final String TRADES_FILENAME = "trades.jsonl";
    private static final String METRICS_FILENAME = "metrics.json";
    private static final String BRIER_FILENAME = "brier.json";
    private static final double DEFAULT_UNINFORMATIVE_BRIER = 0.25;

    /**
     * Crash-resilient per-instance Brier score accumulator persisted atomically to {@code brier.json}.
     *
     * @param brierSum           cumulative squared probability error {@code sum((pModelUp - actualUp)^2)}
     * @param evaluatedCandles   number of distinct settled candles included in {@code brierSum}
     * @param lastCandleStartSec latest settled candle start epoch second (for idempotent deduplication)
     */
    record BrierAccumulatorState(double brierSum, long evaluatedCandles, long lastCandleStartSec) {
    }

    private final Path baseDataDirectory;
    private final double defaultInitialCapital;
    private final ObjectMapper objectMapper;
    private final PerformanceMetricsCalculator metricsCalculator;
    private final Map<String, InstancePaperStore> stores = new ConcurrentHashMap<>();

    /**
     * Constructs the multi-instance paper trade repository.
     *
     * @param dataDir               root directory holding per-instance subdirectories
     * @param defaultInitialCapital fallback starting capital when not specified per instance
     * @param objectMapper          shared Jackson {@link ObjectMapper}
     * @param metricsCalculator     performance metrics calculator
     */
    @Inject
    public PaperTradeRepository(
            @ConfigProperty(name = "polymarket.paper.data-dir", defaultValue = "data/paper") String dataDir,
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
            Files.createDirectories(baseDataDirectory);
        } catch (IOException e) {
            throw new RuntimeException("Could not create paper trade root directory: " + baseDataDirectory, e);
        }
    }

    /**
     * Returns or lazily initializes the isolated store for {@code instanceId}.
     *
     * @param instanceId     unique strategy instance identifier
     * @param initialCapital starting virtual capital for metrics calculation and empty initialization
     * @return isolated {@link InstancePaperStore}
     */
    public InstancePaperStore getOrCreateStore(String instanceId, double initialCapital) {
        String key = normalizeInstanceId(instanceId);
        double resolvedCapital = (Double.isFinite(initialCapital) && initialCapital > 0.0)
                ? initialCapital
                : defaultInitialCapital;
        return stores.computeIfAbsent(key, ignored -> new InstancePaperStore(
                key, baseDataDirectory.resolve(key), resolvedCapital, objectMapper, metricsCalculator));
    }

    /**
     * Appends an executed paper trade for {@code instanceId} and updates atomic metrics on disk.
     *
     * @param instanceId unique strategy instance identifier
     * @param trade      executed trade record
     */
    public void recordTrade(String instanceId, TradeRecord trade) {
        getOrCreateStore(instanceId, defaultInitialCapital).recordTrade(trade);
    }

    /**
     * Records a settled candle outcome for {@code instanceId}, updating the persisted Brier score
     * accumulator and recomputing performance metrics identically to {@code BacktestEngine}.
     *
     * @param instanceId     unique strategy instance identifier
     * @param candleStartSec settled candle start timestamp in epoch seconds UTC
     * @param modelProbUp    model probability of UP outcome captured before candle reset
     * @param outcome        actual candle resolution direction
     */
    public void recordCandleOutcome(
            String instanceId,
            long candleStartSec,
            double modelProbUp,
            TradeDirection outcome) {
        getOrCreateStore(instanceId, defaultInitialCapital)
                .recordCandleOutcome(candleStartSec, modelProbUp, outcome);
    }

    /**
     * Returns an unmodifiable snapshot of all recorded paper trades for {@code instanceId}.
     *
     * @param instanceId unique strategy instance identifier
     * @return recorded paper trades
     */
    public List<TradeRecord> getTrades(String instanceId) {
        return getOrCreateStore(instanceId, defaultInitialCapital).getTrades();
    }

    /**
     * Returns current aggregated performance metrics for {@code instanceId}.
     *
     * @param instanceId     unique strategy instance identifier
     * @param initialCapital fallback starting capital when initializing lazily
     * @return current {@link PerformanceMetrics}
     */
    public PerformanceMetrics getMetrics(String instanceId, double initialCapital) {
        return getOrCreateStore(instanceId, initialCapital).getMetrics();
    }

    /**
     * Returns current virtual balance in USD for {@code instanceId}.
     *
     * @param instanceId     unique strategy instance identifier
     * @param initialCapital fallback starting capital when initializing lazily
     * @return virtual balance in USD
     */
    public double getCurrentBalance(String instanceId, double initialCapital) {
        return getOrCreateStore(instanceId, initialCapital).getCurrentBalance();
    }

    /**
     * Clears paper trading history on disk and in memory for {@code instanceId}.
     *
     * @param instanceId unique strategy instance identifier
     * @param newCapital new starting capital in USD
     */
    public void reset(String instanceId, double newCapital) {
        double resolvedCapital = (Double.isFinite(newCapital) && newCapital > 0.0)
                ? newCapital
                : defaultInitialCapital;
        String key = normalizeInstanceId(instanceId);
        InstancePaperStore store = stores.get(key);
        if (store != null) {
            store.reset(resolvedCapital);
        } else {
            getOrCreateStore(key, resolvedCapital).reset(resolvedCapital);
        }
    }

    /**
     * Deletes all persisted paper files and removes the store for a deleted strategy instance.
     *
     * @param instanceId unique strategy instance identifier
     */
    public void deleteStore(String instanceId) {
        String key = normalizeInstanceId(instanceId);
        InstancePaperStore removed = stores.remove(key);
        Path instanceDir = baseDataDirectory.resolve(key);
        if (removed != null) {
            removed.reset(defaultInitialCapital);
        }
        if (Files.exists(instanceDir)) {
            try (Stream<Path> walk = Files.walk(instanceDir)) {
                walk.sorted(Comparator.reverseOrder()).forEach(path -> {
                    try {
                        Files.deleteIfExists(path);
                    } catch (IOException e) {
                        Log.warnf("Failed deleting paper store file %s: %s", path, e.getMessage());
                    }
                });
            } catch (IOException e) {
                Log.warnf("Failed walking paper store directory %s: %s", instanceDir, e.getMessage());
            }
        }
    }

    /**
     * Returns the configured default virtual capital in USD.
     *
     * @return default virtual capital
     */
    public double getDefaultInitialCapital() {
        return defaultInitialCapital;
    }

    /**
     * Returns the root paper data directory path.
     *
     * @return root directory path
     */
    public Path getBaseDataDirectory() {
        return baseDataDirectory;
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

    /**
     * Isolated per-instance paper storage backed by {@code trades.jsonl} and {@code metrics.json}.
     */
    public static final class InstancePaperStore {

        private final String instanceId;
        private final Path instanceDir;
        private final ObjectMapper objectMapper;
        private final PerformanceMetricsCalculator metricsCalculator;

        private final List<TradeRecord> trades = new CopyOnWriteArrayList<>();
        private volatile double initialCapital;
        private volatile double currentBalance;
        private volatile PerformanceMetrics currentMetrics;
        private double brierSum = 0.0;
        private long evaluatedCandles = 0L;
        private long lastBrierCandleStartSec = 0L;

        private InstancePaperStore(
                String instanceId,
                Path instanceDir,
                double initialCapital,
                ObjectMapper objectMapper,
                PerformanceMetricsCalculator metricsCalculator) {
            this.instanceId = instanceId;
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
                if (Files.exists(tradesFile)) {
                    List<TradeRecord> loaded = new ArrayList<>();
                    try (BufferedReader reader = Files.newBufferedReader(tradesFile)) {
                        String line;
                        while ((line = reader.readLine()) != null) {
                            String trimmed = line.trim();
                            if (trimmed.isEmpty()) {
                                continue;
                            }
                            try {
                                loaded.add(objectMapper.readValue(trimmed, TradeRecord.class));
                            } catch (Exception e) {
                                Log.warnf("Skipping malformed paper trade line in %s: %s (%s)",
                                        tradesFile, trimmed, e.getMessage());
                            }
                        }
                    }
                    trades.addAll(loaded);
                    Log.infof("Restored %d paper trades for instance %s from %s",
                            trades.size(), instanceId, tradesFile);
                }

                Path brierFile = instanceDir.resolve(BRIER_FILENAME);
                if (Files.exists(brierFile)) {
                    try {
                        BrierAccumulatorState restoredBrier =
                                objectMapper.readValue(Files.readString(brierFile), BrierAccumulatorState.class);
                        if (restoredBrier != null
                                && Double.isFinite(restoredBrier.brierSum())
                                && restoredBrier.brierSum() >= 0.0
                                && restoredBrier.evaluatedCandles() >= 0L) {
                            this.brierSum = restoredBrier.brierSum();
                            this.evaluatedCandles = restoredBrier.evaluatedCandles();
                            this.lastBrierCandleStartSec = Math.max(0L, restoredBrier.lastCandleStartSec());
                        }
                    } catch (Exception e) {
                        Log.warnf("Ignoring malformed Brier accumulator in %s: %s", brierFile, e.getMessage());
                    }
                }

                if (trades.isEmpty()) {
                    this.currentBalance = initialCapital;
                    this.currentMetrics = PerformanceMetrics.empty(initialCapital);
                } else {
                    this.currentBalance = trades.getLast().balanceAfterTrade();
                    recomputeMetricsLocked();
                }
            } catch (IOException e) {
                throw new RuntimeException("Could not initialize paper store for " + instanceId, e);
            }
        }

        /**
         * Appends an executed trade to {@code trades.jsonl} and atomically updates {@code metrics.json}.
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
                String jsonLine = objectMapper.writeValueAsString(trade) + System.lineSeparator();
                Files.writeString(tradesFile, jsonLine,
                        StandardOpenOption.CREATE,
                        StandardOpenOption.APPEND,
                        StandardOpenOption.WRITE);
            } catch (IOException e) {
                throw new RuntimeException("Failed to persist paper trade to " + tradesFile, e);
            }
            writeMetricsSnapshot();
        }

        /**
         * Records a settled candle's Brier squared error, persists {@code brier.json}, and refreshes metrics.
         *
         * @param candleStartSec settled candle start epoch second UTC
         * @param modelProbUp    model UP probability prior to candle reset
         * @param outcome        realized candle outcome direction
         */
        public synchronized void recordCandleOutcome(long candleStartSec, double modelProbUp, TradeDirection outcome) {
            if (outcome == null || outcome == TradeDirection.NO_TRADE || !Double.isFinite(modelProbUp)) {
                return;
            }
            if (candleStartSec > 0L && candleStartSec <= lastBrierCandleStartSec) {
                return;
            }
            double clampedProb = Math.clamp(modelProbUp, 0.0, 1.0);
            double actualUp = (outcome == TradeDirection.UP) ? 1.0 : 0.0;
            double diff = clampedProb - actualUp;
            this.brierSum += diff * diff;
            this.evaluatedCandles++;
            if (candleStartSec > 0L) {
                this.lastBrierCandleStartSec = candleStartSec;
            }
            if (!trades.isEmpty()) {
                recomputeMetricsLocked();
                writeMetricsSnapshot();
            }
            writeBrierSnapshot();
        }

        /**
         * Clears paper history and sets initial balance to {@code newCapital}.
         */
        public synchronized void reset(double newCapital) {
            this.initialCapital = newCapital;
            trades.clear();
            this.brierSum = 0.0;
            this.evaluatedCandles = 0L;
            this.lastBrierCandleStartSec = 0L;
            this.currentBalance = newCapital;
            this.currentMetrics = PerformanceMetrics.empty(newCapital);
            try {
                Files.deleteIfExists(instanceDir.resolve(TRADES_FILENAME));
                Files.deleteIfExists(instanceDir.resolve(BRIER_FILENAME));
            } catch (IOException e) {
                Log.warnf("Failed deleting %s during reset: %s", instanceId, e.getMessage());
            }
            writeMetricsSnapshot();
        }

        private void recomputeMetricsLocked() {
            double avgBrier = evaluatedCandles > 0L ? (brierSum / evaluatedCandles) : DEFAULT_UNINFORMATIVE_BRIER;
            double durationDays = PerformanceMetricsCalculator.computeUtcDurationDays(trades);
            this.currentMetrics = metricsCalculator.calculate(trades, initialCapital, avgBrier, durationDays);
        }

        /** Returns recorded paper trades for this instance. */
        public List<TradeRecord> getTrades() {
            return Collections.unmodifiableList(trades);
        }

        /** Returns current aggregated performance metrics for this instance. */
        public PerformanceMetrics getMetrics() {
            return currentMetrics;
        }

        /** Returns current virtual balance in USD for this instance. */
        public double getCurrentBalance() {
            return currentBalance;
        }

        /** Returns initial virtual capital in USD for this instance. */
        public double getInitialCapital() {
            return initialCapital;
        }

        private void writeMetricsSnapshot() {
            Path metricsFile = instanceDir.resolve(METRICS_FILENAME);
            Path tempFile = instanceDir.resolve(METRICS_FILENAME + ".tmp");
            try {
                String metricsJson = objectMapper.writeValueAsString(currentMetrics);
                Files.writeString(tempFile, metricsJson,
                        StandardOpenOption.CREATE,
                        StandardOpenOption.TRUNCATE_EXISTING,
                        StandardOpenOption.WRITE);
                try {
                    Files.move(tempFile, metricsFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
                } catch (IOException atomicUnsupported) {
                    Files.move(tempFile, metricsFile, StandardCopyOption.REPLACE_EXISTING);
                }
            } catch (IOException e) {
                Log.warnf("Failed to write paper metrics snapshot for %s: %s", instanceId, e.getMessage());
            }
        }

        private void writeBrierSnapshot() {
            Path brierFile = instanceDir.resolve(BRIER_FILENAME);
            Path tempFile = instanceDir.resolve(BRIER_FILENAME + ".tmp");
            try {
                BrierAccumulatorState state = new BrierAccumulatorState(
                        brierSum, evaluatedCandles, lastBrierCandleStartSec);
                Files.writeString(tempFile, objectMapper.writeValueAsString(state),
                        StandardOpenOption.CREATE,
                        StandardOpenOption.TRUNCATE_EXISTING,
                        StandardOpenOption.WRITE);
                try {
                    Files.move(tempFile, brierFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
                } catch (IOException atomicUnsupported) {
                    Files.move(tempFile, brierFile, StandardCopyOption.REPLACE_EXISTING);
                }
            } catch (IOException e) {
                Log.warnf("Failed to write Brier accumulator snapshot for %s: %s", instanceId, e.getMessage());
            }
        }
    }
}
