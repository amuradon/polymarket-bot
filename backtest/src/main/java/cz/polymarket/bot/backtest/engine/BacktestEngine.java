package cz.polymarket.bot.backtest.engine;

import cz.polymarket.bot.backtest.data.BacktestProgressListener;
import cz.polymarket.bot.backtest.data.BacktestRunConfig;
import cz.polymarket.bot.backtest.data.BacktestRunRequest;
import cz.polymarket.bot.backtest.data.CollectorMarketMetadata;
import cz.polymarket.bot.backtest.data.ExchangeDelays;
import cz.polymarket.bot.backtest.data.MarketEquityPoint;
import cz.polymarket.bot.backtest.service.BacktestHistoryRepository;
import cz.polymarket.bot.backtest.service.CollectorParquetDatasetService;
import cz.polymarket.bot.backtest.service.CollectorParquetDatasetService.DailyOrderLatencyData;
import cz.polymarket.bot.backtest.service.CollectorParquetDatasetService.DateBounds;
import cz.polymarket.bot.backtest.service.CollectorParquetDatasetService.DatasetValidationResult;
import cz.polymarket.bot.backtest.service.CollectorParquetDatasetService.GammaMarketPrices;
import cz.polymarket.bot.strategy.StrategyParameterService;
import cz.polymarket.bot.strategy.StrategyParameterService.ConfiguredStrategy;
import cz.polymarket.bot.backtest.stream.BacktestEvent;
import cz.polymarket.bot.backtest.stream.ChronologicalEventStreamer;
import cz.polymarket.bot.calculator.ExecutionMetrics;
import cz.polymarket.bot.calculator.PerformanceMetrics;
import cz.polymarket.bot.calculator.PerformanceMetricsCalculator;
import cz.polymarket.bot.domain.PolymarketFeeSchedule;
import cz.polymarket.bot.domain.Timeframe;
import cz.polymarket.bot.domain.TradeRecord;
import cz.polymarket.bot.engine.ClobLatencyMode;
import cz.polymarket.bot.engine.ClobLatencyModel;
import cz.polymarket.bot.engine.ClobLatencyModelConfig;
import cz.polymarket.bot.engine.CoreTradingEngine;
import cz.polymarket.bot.engine.HeuristicClobLatencyModel;
import cz.polymarket.bot.engine.HeuristicLatencyPreset;
import cz.polymarket.bot.engine.ReplayClobLatencyModel;
import cz.polymarket.bot.engine.SimulatedClobExecutionEngine;
import cz.polymarket.bot.engine.SimulatedClobExecutionEngine.HistoricalMakerFillMode;
import org.eclipse.microprofile.config.ConfigProvider;
import cz.polymarket.bot.indicators.FastSpotMicroIndicator;
import cz.polymarket.bot.indicators.FastSpotMicroIndicatorConfig;
import cz.polymarket.bot.indicators.FastSpotMicroListener;
import cz.polymarket.bot.indicators.Indicator;
import cz.polymarket.bot.indicators.SpotFlowToxicityIndicator;
import cz.polymarket.bot.indicators.SpotFlowToxicityIndicatorConfig;
import cz.polymarket.bot.indicators.SpotFlowToxicityListener;
import cz.polymarket.bot.indicators.SpotTwapIndicator;
import cz.polymarket.bot.indicators.SpotTwapIndicatorConfig;
import cz.polymarket.bot.indicators.SpotTwapListener;
import cz.polymarket.bot.indicators.SpotVolatilityIndicator;
import cz.polymarket.bot.indicators.SpotVolatilityIndicatorConfig;
import cz.polymarket.bot.indicators.SpotVolatilityIndicatorListener;
import cz.polymarket.bot.orderbook.PolymarketOrderBook;
import cz.polymarket.bot.strategy.TradeDirection;
import cz.polymarket.bot.strategy.TradingStrategy;
import io.quarkus.logging.Log;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Continuous chronological event-driven backtesting engine powered by the shared {@link CoreTradingEngine},
 * {@link PolymarketOrderBook}, and {@link SimulatedClobExecutionEngine} in {@code common}.
 * <p>
 * Eliminates cross-candle state resets, parallel candle isolation, and indicator bucket caching so
 * historical simulations execute identical bytecode to live and paper trading:
 * <ul>
 *   <li>Replays a 15-minute ({@code 900_000 ms}) pre-run warm-up window in {@code warmupMode} before the
 *       first evaluated candle so rolling spot TWAP, OFI, volatility, and strategy buffers start warm,</li>
 *   <li>Streams raw multi-exchange spot trades, full-accuracy PolyBolt oracle feeds, and typed Polymarket
 *       CLOB L2 frames + BBO hints continuously without resetting strategy state between candles,</li>
 *   <li>Simulates two-phase Polymarket CLOB {@code POST /order} speed-bump matching and L2 liquidity
 *       depletion via {@link SimulatedClobExecutionEngine}, and</li>
 *   <li>Persists completed and incrementally appended runs into {@link BacktestHistoryRepository}.</li>
 * </ul>
 */
@ApplicationScoped
public class BacktestEngine {

    /** Pre-run warm-up duration in milliseconds (15 minutes) replayed before the first evaluated market. */
    public static final long PRE_RUN_WARMUP_MS = 900_000L;

    private static final long BOUNDARY_MARGIN_MS = 30_000L;
    private static final double GAMMA_PRICE_TO_BEAT_DIFF_USD = 0.01;

    private final CollectorParquetDatasetService datasetService;
    private final StrategyParameterService strategyParameterService;
    private final PerformanceMetricsCalculator metricsCalculator;
    private final BacktestHistoryRepository historyRepository;
    private final SpotTwapIndicatorConfig spotTwapIndicatorConfig;
    private final FastSpotMicroIndicatorConfig fastSpotMicroIndicatorConfig;
    private final SpotVolatilityIndicatorConfig spotVolatilityIndicatorConfig;
    private final SpotFlowToxicityIndicatorConfig spotFlowToxicityIndicatorConfig;
    private final String defaultStrategy;
    private final String defaultStartDate;
    private final double defaultCapital;
    private final long defaultNetworkLatencyMs;
    private final long defaultTakerClobLatencyMs;
    private final long defaultMaxTakerClobLatencyMs;
    private final long defaultMakerClobLatencyMs;
    private final long defaultUserWsLatencyMs;
    private final double defaultMakerFeeRate;
    private final ExchangeDelays defaultExchangeDelays;
    private final long defaultPriceToBeatFallbackDelaySeconds;
    private HistoricalMakerFillMode defaultHistoricalMakerFillMode;

    /**
     * Primary constructor injecting all backtest engine dependencies, shared indicator configurations,
     * and default simulation configuration.
     *
     * @param datasetService                  collector Parquet dataset discovery and path resolution service
     * @param strategyParameterService        service resolving and instantiating configured strategies
     * @param metricsCalculator               performance metrics calculation service
     * @param historyRepository               persistent DuckDB history repository
     * @param spotTwapIndicatorConfig         shared {@link SpotTwapIndicator} configuration
     * @param fastSpotMicroIndicatorConfig    shared {@link FastSpotMicroIndicator} configuration
     * @param spotVolatilityIndicatorConfig   shared {@link SpotVolatilityIndicator} configuration
     * @param spotFlowToxicityIndicatorConfig shared {@link SpotFlowToxicityIndicator} configuration
     * @param defaultStrategy                 default trading strategy name configured in application properties
     * @param defaultStartDate                default inclusive start date ({@code yyyy-MM-dd}) configured in application properties
     * @param defaultCapital                 default initial trading balance in USD
     * @param defaultNetworkLatencyMs        default symmetric one-way network latency in ms (default {@code 15})
     * @param defaultTakerClobLatencyMs      default outbound Polymarket CLOB taker matching latency in ms (default {@code 190})
     * @param defaultMaxTakerClobLatencyMs   default upper ceiling in ms for dynamic taker CLOB latency (default {@code 0})
     * @param defaultMakerClobLatencyMs      default outbound Polymarket CLOB maker placement &amp; cancel latency in ms (default {@code 10})
     * @param defaultUserWsLatencyMs         default additional inbound {@code /ws/user} fill push latency in ms (default {@code 0})
     * @param defaultMakerFeeRate            default maker fee rate (default {@code 0.0})
     * @param binanceDelayMs                       default simulated one-way feed delay for Binance in ms (default {@code 100})
     * @param krakenDelayMs                        default simulated one-way feed delay for Kraken in ms (default {@code 50})
     * @param coinbaseDelayMs                      default simulated one-way feed delay for Coinbase in ms (default {@code 50})
     * @param defaultPriceToBeatFallbackDelaySeconds outage fallback delay in seconds for Gamma metadata {@code priceToBeat} when no {@code event_code = 5} confirmation exists (default {@code 25}; {@code 0} applies metadata immediately at candle open)
     */
    @Inject
    public BacktestEngine(
            CollectorParquetDatasetService datasetService,
            StrategyParameterService strategyParameterService,
            PerformanceMetricsCalculator metricsCalculator,
            BacktestHistoryRepository historyRepository,
            SpotTwapIndicatorConfig spotTwapIndicatorConfig,
            FastSpotMicroIndicatorConfig fastSpotMicroIndicatorConfig,
            SpotVolatilityIndicatorConfig spotVolatilityIndicatorConfig,
            SpotFlowToxicityIndicatorConfig spotFlowToxicityIndicatorConfig,
            @ConfigProperty(name = "polymarket.backtest.strategy", defaultValue = "AlmachMakerStrategy")
            String defaultStrategy,
            @ConfigProperty(name = "polymarket.backtest.from", defaultValue = "2026-10-12")
            String defaultStartDate,
            @ConfigProperty(name = "polymarket.backtest.initial-capital", defaultValue = "10000.0")
            double defaultCapital,
            @ConfigProperty(name = "polymarket.backtest.network-latency-ms", defaultValue = "15")
            long defaultNetworkLatencyMs,
            @ConfigProperty(name = "polymarket.backtest.taker-clob-latency-ms", defaultValue = "190")
            long defaultTakerClobLatencyMs,
            @ConfigProperty(name = "polymarket.backtest.max-taker-clob-latency-ms", defaultValue = "0")
            long defaultMaxTakerClobLatencyMs,
            @ConfigProperty(name = "polymarket.backtest.maker-clob-latency-ms", defaultValue = "10")
            long defaultMakerClobLatencyMs,
            @ConfigProperty(name = "polymarket.backtest.user-ws-latency-ms", defaultValue = "0")
            long defaultUserWsLatencyMs,
            @ConfigProperty(name = "polymarket.backtest.maker-fee-rate", defaultValue = "0.0")
            double defaultMakerFeeRate,
            @ConfigProperty(name = "backtest.binance.delay-ms", defaultValue = "100")
            long binanceDelayMs,
            @ConfigProperty(name = "backtest.kraken.delay-ms", defaultValue = "50")
            long krakenDelayMs,
            @ConfigProperty(name = "backtest.coinbase.delay-ms", defaultValue = "50")
            long coinbaseDelayMs,
            @ConfigProperty(name = "polymarket.backtest.price-to-beat-fallback-delay-seconds", defaultValue = "25")
            long defaultPriceToBeatFallbackDelaySeconds) {
        if (datasetService == null) {
            Log.fatal("Fatal initialization error in BacktestEngine: datasetService cannot be null");
            throw new IllegalArgumentException("datasetService cannot be null");
        }
        if (strategyParameterService == null) {
            Log.fatal("Fatal initialization error in BacktestEngine: strategyParameterService cannot be null");
            throw new IllegalArgumentException("strategyParameterService cannot be null");
        }
        if (metricsCalculator == null) {
            Log.fatal("Fatal initialization error in BacktestEngine: metricsCalculator cannot be null");
            throw new IllegalArgumentException("metricsCalculator cannot be null");
        }
        if (historyRepository == null) {
            Log.fatal("Fatal initialization error in BacktestEngine: historyRepository cannot be null");
            throw new IllegalArgumentException("historyRepository cannot be null");
        }
        if (spotTwapIndicatorConfig == null) {
            Log.fatal("Fatal initialization error in BacktestEngine: spotTwapIndicatorConfig cannot be null");
            throw new IllegalArgumentException("spotTwapIndicatorConfig cannot be null");
        }
        if (fastSpotMicroIndicatorConfig == null) {
            Log.fatal("Fatal initialization error in BacktestEngine: fastSpotMicroIndicatorConfig cannot be null");
            throw new IllegalArgumentException("fastSpotMicroIndicatorConfig cannot be null");
        }
        if (spotVolatilityIndicatorConfig == null) {
            Log.fatal("Fatal initialization error in BacktestEngine: spotVolatilityIndicatorConfig cannot be null");
            throw new IllegalArgumentException("spotVolatilityIndicatorConfig cannot be null");
        }
        if (spotFlowToxicityIndicatorConfig == null) {
            Log.fatal("Fatal initialization error in BacktestEngine: spotFlowToxicityIndicatorConfig cannot be null");
            throw new IllegalArgumentException("spotFlowToxicityIndicatorConfig cannot be null");
        }
        if (defaultNetworkLatencyMs < 0L) {
            Log.fatal("Fatal initialization error in BacktestEngine: defaultNetworkLatencyMs must be non-negative");
            throw new IllegalArgumentException("defaultNetworkLatencyMs must be non-negative");
        }
        if (defaultTakerClobLatencyMs < 0L) {
            Log.fatal("Fatal initialization error in BacktestEngine: defaultTakerClobLatencyMs must be non-negative");
            throw new IllegalArgumentException("defaultTakerClobLatencyMs must be non-negative");
        }
        if (defaultMaxTakerClobLatencyMs < 0L) {
            Log.fatal("Fatal initialization error in BacktestEngine: defaultMaxTakerClobLatencyMs must be non-negative");
            throw new IllegalArgumentException("defaultMaxTakerClobLatencyMs must be non-negative");
        }
        if (defaultMakerClobLatencyMs < 0L) {
            Log.fatal("Fatal initialization error in BacktestEngine: defaultMakerClobLatencyMs must be non-negative");
            throw new IllegalArgumentException("defaultMakerClobLatencyMs must be non-negative");
        }
        if (defaultUserWsLatencyMs < 0L) {
            Log.fatal("Fatal initialization error in BacktestEngine: defaultUserWsLatencyMs must be non-negative");
            throw new IllegalArgumentException("defaultUserWsLatencyMs must be non-negative");
        }
        if (!Double.isFinite(defaultMakerFeeRate)) {
            Log.fatal("Fatal initialization error in BacktestEngine: defaultMakerFeeRate must be finite");
            throw new IllegalArgumentException("defaultMakerFeeRate must be finite");
        }
        this.defaultExchangeDelays = new ExchangeDelays(binanceDelayMs, krakenDelayMs, coinbaseDelayMs);
        this.datasetService = datasetService;
        this.strategyParameterService = strategyParameterService;
        this.metricsCalculator = metricsCalculator;
        this.historyRepository = historyRepository;
        this.spotTwapIndicatorConfig = SpotTwapIndicatorConfig.unwrap(spotTwapIndicatorConfig);
        this.fastSpotMicroIndicatorConfig = FastSpotMicroIndicatorConfig.unwrap(fastSpotMicroIndicatorConfig);
        this.spotVolatilityIndicatorConfig = SpotVolatilityIndicatorConfig.unwrap(spotVolatilityIndicatorConfig);
        this.spotFlowToxicityIndicatorConfig = SpotFlowToxicityIndicatorConfig.unwrap(spotFlowToxicityIndicatorConfig);
        this.defaultStrategy = (defaultStrategy != null && !defaultStrategy.isBlank())
                ? defaultStrategy.trim()
                : "AlmachMakerStrategy";
        this.defaultStartDate = (defaultStartDate != null && !defaultStartDate.isBlank())
                ? defaultStartDate.trim()
                : "2026-10-12";
        this.defaultCapital = defaultCapital;
        this.defaultNetworkLatencyMs = defaultNetworkLatencyMs;
        this.defaultTakerClobLatencyMs = defaultTakerClobLatencyMs;
        this.defaultMaxTakerClobLatencyMs = defaultMaxTakerClobLatencyMs;
        this.defaultMakerClobLatencyMs = defaultMakerClobLatencyMs;
        this.defaultUserWsLatencyMs = defaultUserWsLatencyMs;
        this.defaultMakerFeeRate = defaultMakerFeeRate;
        this.defaultPriceToBeatFallbackDelaySeconds = Math.max(0L, defaultPriceToBeatFallbackDelaySeconds);
        this.defaultHistoricalMakerFillMode = resolveConfiguredHistoricalMakerFillMode();
    }

    /** Returns the configured default upper ceiling in ms for dynamic taker CLOB latency ({@code 0} when disabled). */
    public long getDefaultMaxTakerClobLatencyMs() {
        return defaultMaxTakerClobLatencyMs;
    }

    /** Configures the historical maker fill mode applied to untyped {@code event_code = 3} rows. */
    public void setDefaultHistoricalMakerFillMode(HistoricalMakerFillMode mode) {
        if (mode == null) {
            throw new IllegalArgumentException("historicalMakerFillMode cannot be null");
        }
        this.defaultHistoricalMakerFillMode = mode;
    }

    /** Returns the configured historical maker fill mode for untyped {@code event_code = 3} rows. */
    public HistoricalMakerFillMode getDefaultHistoricalMakerFillMode() {
        return defaultHistoricalMakerFillMode;
    }

    /**
     * Returns the configured default symmetric one-way network latency in milliseconds.
     *
     * @return default one-way network latency in milliseconds
     */
    public long getDefaultNetworkLatencyMs() {
        return defaultNetworkLatencyMs;
    }

    /**
     * Returns the configured default outbound Polymarket CLOB taker matching latency in milliseconds.
     *
     * @return default taker CLOB latency in milliseconds
     */
    public long getDefaultTakerClobLatencyMs() {
        return defaultTakerClobLatencyMs;
    }

    /**
     * Returns the configured default outbound Polymarket CLOB maker placement and cancellation latency in milliseconds.
     *
     * @return default maker CLOB latency in milliseconds
     */
    public long getDefaultMakerClobLatencyMs() {
        return defaultMakerClobLatencyMs;
    }

    /**
     * Returns the configured default additional inbound {@code /ws/user} fill push latency in milliseconds.
     *
     * @return default {@code /ws/user} fill latency in milliseconds
     */
    public long getDefaultUserWsLatencyMs() {
        return defaultUserWsLatencyMs;
    }

    /**
     * Returns the configured default maker fee rate.
     *
     * @return default maker fee rate
     */
    public double getDefaultMakerFeeRate() {
        return defaultMakerFeeRate;
    }

    /**
     * Returns the configured default per-exchange one-way WebSocket feed delays.
     *
     * @return default {@link ExchangeDelays}
     */
    public ExchangeDelays getDefaultExchangeDelays() {
        return defaultExchangeDelays;
    }

    /**
     * Executes a continuous chronological backtest simulation using the provided run request, reporting live
     * progress and honoring cooperative cancellation via {@code progressListener}, and persists the completed
     * run to DuckDB history.
     *
     * @param runId            optional pre-assigned persistent run ID (random UUID generated when null or blank)
     * @param request          {@link BacktestRunRequest} specifying strategy, overrides, dates, and engine settings
     * @param progressListener optional progress &amp; cancellation listener (defaults to {@link BacktestProgressListener#NOOP})
     * @return completed {@link BacktestResult}
     */
    public BacktestResult runBacktest(
            String runId,
            BacktestRunRequest request,
            BacktestProgressListener progressListener) {
        if (request == null) {
            Log.error("Cannot start backtest: request cannot be null");
            throw new IllegalArgumentException("request cannot be null");
        }
        BacktestProgressListener listener = progressListener != null ? progressListener : BacktestProgressListener.NOOP;
        long startWallNs = System.nanoTime();
        String resolvedRunId = (runId != null && !runId.isBlank()) ? runId.trim() : UUID.randomUUID().toString();

        String resolvedStrategyName = (request.strategyName() != null && !request.strategyName().isBlank())
                ? request.strategyName().trim()
                : defaultStrategy;

        Timeframe requestedTimeframe = (request.timeframe() != null && !request.timeframe().isBlank())
                ? Timeframe.fromCode(request.timeframe().trim())
                : null;

        ConfiguredStrategy configuredStrategy;
        try {
            configuredStrategy = strategyParameterService.instantiateStrategy(
                    resolvedStrategyName, requestedTimeframe, request.strategyParams());
        } catch (IllegalArgumentException e) {
            Log.errorf("Cannot start backtest: %s", e.getMessage());
            throw e;
        }
        TradingStrategy baseStrategy = configuredStrategy.strategy();
        TradingStrategy activeStrategy = resolveFreshStrategyInstance(baseStrategy);
        activeStrategy.reset();
        Timeframe timeframe = activeStrategy.getTimeframe() != null
                ? activeStrategy.getTimeframe()
                : Timeframe.FIFTEEN_MINUTES;

        String sym = (request.symbol() != null && !request.symbol().isBlank())
                ? request.symbol().trim().toUpperCase(Locale.ROOT)
                : "BTCUSDT";

        double capital = (request.initialCapital() != null) ? request.initialCapital() : defaultCapital;
        if (Double.isNaN(capital) || Double.isInfinite(capital) || capital <= 0.0) {
            Log.errorf("Cannot start backtest: initialCapital must be greater than 0 (received %s)", capital);
            throw new IllegalArgumentException("initialCapital must be greater than 0");
        }

        long resolvedNetworkLatencyMs = (request.networkLatencyMs() != null)
                ? request.networkLatencyMs()
                : defaultNetworkLatencyMs;
        if (resolvedNetworkLatencyMs < 0L) {
            Log.errorf("Cannot start backtest: networkLatencyMs must be non-negative (received %d)",
                    resolvedNetworkLatencyMs);
            throw new IllegalArgumentException("networkLatencyMs must be non-negative");
        }

        long resolvedTakerClobLatencyMs = (request.takerClobLatencyMs() != null)
                ? request.takerClobLatencyMs()
                : defaultTakerClobLatencyMs;
        if (resolvedTakerClobLatencyMs < 0L) {
            Log.errorf("Cannot start backtest: takerClobLatencyMs must be non-negative (received %d)",
                    resolvedTakerClobLatencyMs);
            throw new IllegalArgumentException("takerClobLatencyMs must be non-negative");
        }

        long resolvedMaxTakerClobLatencyMs = (request.maxTakerClobLatencyMs() != null)
                ? request.maxTakerClobLatencyMs()
                : defaultMaxTakerClobLatencyMs;
        if (resolvedMaxTakerClobLatencyMs < 0L) {
            Log.errorf("Cannot start backtest: maxTakerClobLatencyMs must be non-negative (received %d)",
                    resolvedMaxTakerClobLatencyMs);
            throw new IllegalArgumentException("maxTakerClobLatencyMs must be non-negative");
        }

        long resolvedMakerClobLatencyMs = (request.makerClobLatencyMs() != null)
                ? request.makerClobLatencyMs()
                : defaultMakerClobLatencyMs;
        if (resolvedMakerClobLatencyMs < 0L) {
            Log.errorf("Cannot start backtest: makerClobLatencyMs must be non-negative (received %d)",
                    resolvedMakerClobLatencyMs);
            throw new IllegalArgumentException("makerClobLatencyMs must be non-negative");
        }

        long resolvedUserWsLatencyMs = (request.userWsLatencyMs() != null)
                ? request.userWsLatencyMs()
                : defaultUserWsLatencyMs;
        if (resolvedUserWsLatencyMs < 0L) {
            Log.errorf("Cannot start backtest: userWsLatencyMs must be non-negative (received %d)",
                    resolvedUserWsLatencyMs);
            throw new IllegalArgumentException("userWsLatencyMs must be non-negative");
        }

        double resolvedMakerFeeRate = (request.makerFeeRate() != null)
                ? request.makerFeeRate()
                : defaultMakerFeeRate;
        try {
            resolvedMakerFeeRate = PolymarketFeeSchedule.validateMakerFeeRate(resolvedMakerFeeRate);
        } catch (IllegalArgumentException e) {
            Log.errorf("Cannot start backtest: %s", e.getMessage());
            throw e;
        }

        ClobLatencyMode resolvedClobLatencyMode = ClobLatencyMode.parseOrDefault(
                request.clobLatencyMode(), resolveConfiguredClobLatencyMode());
        HeuristicLatencyPreset resolvedClobLatencyPreset = HeuristicLatencyPreset.parseOrDefault(
                request.clobLatencyPreset(), resolveConfiguredClobLatencyPreset());
        ClobLatencyModelConfig latencyModelConfig = ClobLatencyModelConfig.resolve(
                resolvedClobLatencyMode, resolvedClobLatencyPreset, request.clobLatencyParams());
        Map<String, Object> effectiveClobLatencyParams = latencyModelConfig.mode() == ClobLatencyMode.STATIC
                ? Map.of()
                : latencyModelConfig.toHeuristicParamsMap();

        ExchangeDelays effectiveDelays = new ExchangeDelays(
                request.binanceDelayMs() != null ? request.binanceDelayMs() : defaultExchangeDelays.binanceDelayMs(),
                request.krakenDelayMs() != null ? request.krakenDelayMs() : defaultExchangeDelays.krakenDelayMs(),
                request.coinbaseDelayMs() != null ? request.coinbaseDelayMs() : defaultExchangeDelays.coinbaseDelayMs()
        );

        String resolvedStartDate;
        String resolvedEndDate;
        LocalDate parsedStart;
        LocalDate parsedEnd;
        if (Boolean.TRUE.equals(request.fullRange())) {
            DateBounds bounds = datasetService.resolveDateBounds(sym, timeframe).orElse(null);
            if (bounds == null) {
                String msg = "No market rows available for backtest for symbol " + sym
                        + " (" + timeframe.getCode() + ")";
                Log.error(msg);
                throw new IllegalArgumentException(msg);
            }
            resolvedStartDate = bounds.minDate();
            resolvedEndDate = bounds.maxDate();
            parsedStart = LocalDate.parse(resolvedStartDate);
            parsedEnd = LocalDate.parse(resolvedEndDate);
        } else {
            resolvedStartDate = (request.startDate() != null && !request.startDate().isBlank())
                    ? request.startDate().trim()
                    : defaultStartDate;
            resolvedEndDate = (request.endDate() != null && !request.endDate().isBlank())
                    ? request.endDate().trim()
                    : LocalDate.now(ZoneOffset.UTC).toString();

            try {
                parsedStart = LocalDate.parse(resolvedStartDate);
            } catch (DateTimeParseException e) {
                Log.errorf("Cannot start backtest: invalid startDate format '%s'", resolvedStartDate);
                throw new IllegalArgumentException("Invalid startDate format: " + resolvedStartDate, e);
            }
            try {
                parsedEnd = LocalDate.parse(resolvedEndDate);
            } catch (DateTimeParseException e) {
                Log.errorf("Cannot start backtest: invalid endDate format '%s'", resolvedEndDate);
                throw new IllegalArgumentException("Invalid endDate format: " + resolvedEndDate, e);
            }
            if (parsedStart.isAfter(parsedEnd)) {
                Log.errorf("Cannot start backtest: startDate %s must not be after endDate %s",
                        resolvedStartDate, resolvedEndDate);
                throw new IllegalArgumentException("startDate must not be after endDate");
            }
        }

        validateDatasetCompletenessOrThrow(sym, timeframe, resolvedStartDate, resolvedEndDate);

        String explicitLabel = (request.label() != null && !request.label().isBlank())
                ? request.label().trim()
                : null;
        long effectiveMaxTakerClobLatencyMs = Math.max(resolvedTakerClobLatencyMs, resolvedMaxTakerClobLatencyMs);
        Map<String, Object> indicatorOverrides = collectActiveIndicatorOverrides(activeStrategy);
        Map<String, Object> effectiveRunParams = configuredStrategy.effectiveParams();
        Map<String, Object> effectiveAppliedOverrides = configuredStrategy.appliedOverrides();
        boolean needsSyntheticTimeframeKey = timeframe != Timeframe.FIFTEEN_MINUTES
                && !effectiveRunParams.containsKey("timeframe")
                && !effectiveRunParams.containsKey("timeframeCode")
                && !effectiveRunParams.containsKey("timeframeLabel");
        if (defaultHistoricalMakerFillMode != HistoricalMakerFillMode.TRADE_CORRELATED_FIFO
                || effectiveMaxTakerClobLatencyMs > resolvedTakerClobLatencyMs
                || needsSyntheticTimeframeKey
                || defaultPriceToBeatFallbackDelaySeconds > 0L
                || !indicatorOverrides.isEmpty()) {
            Map<String, Object> mergedParams = new LinkedHashMap<>(
                    effectiveRunParams.size() + indicatorOverrides.size() + 4);
            mergedParams.putAll(effectiveRunParams);
            if (defaultHistoricalMakerFillMode != HistoricalMakerFillMode.TRADE_CORRELATED_FIFO) {
                mergedParams.put("_historicalMakerFillMode", defaultHistoricalMakerFillMode.name());
            }
            if (effectiveMaxTakerClobLatencyMs > resolvedTakerClobLatencyMs) {
                mergedParams.put("_maxTakerClobLatencyMs", effectiveMaxTakerClobLatencyMs);
            }
            if (needsSyntheticTimeframeKey) {
                mergedParams.put("_timeframe", timeframe.getCode());
            }
            if (defaultPriceToBeatFallbackDelaySeconds > 0L) {
                mergedParams.put("_priceToBeatFallbackDelaySec", defaultPriceToBeatFallbackDelaySeconds);
            }
            mergedParams.putAll(indicatorOverrides);
            effectiveRunParams = Collections.unmodifiableMap(mergedParams);
        }
        String configHash = BacktestRunConfig.computeConfigHash(
                activeStrategy.getName(),
                sym,
                capital,
                resolvedNetworkLatencyMs,
                resolvedTakerClobLatencyMs,
                resolvedMakerClobLatencyMs,
                resolvedUserWsLatencyMs,
                latencyModelConfig.mode().name(),
                latencyModelConfig.preset().name(),
                effectiveClobLatencyParams,
                resolvedMakerFeeRate,
                effectiveDelays.binanceDelayMs(),
                effectiveDelays.krakenDelayMs(),
                effectiveDelays.coinbaseDelayMs(),
                effectiveRunParams
        );

        boolean forceNew = Boolean.TRUE.equals(request.forceNewRun());
        boolean overwriteExisting = Boolean.TRUE.equals(request.overwriteExistingDays());
        Optional<BacktestHistoryRepository.RunSummaryDto> existingMatch = forceNew
                ? Optional.empty()
                : historyRepository.findLatestRunByConfigHash(configHash);

        boolean merging = existingMatch.isPresent();
        String targetRunId = merging ? existingMatch.get().runId() : resolvedRunId;
        String resolvedLabel = explicitLabel != null
                ? explicitLabel
                : (merging
                        ? existingMatch.get().label()
                        : activeStrategy.getName() + " [" + timeframe.getCode() + "] ("
                                + resolvedStartDate + " .. " + resolvedEndDate + ")");

        if (Log.isInfoEnabled()) {
            Log.infof("Starting continuous backtest: runId=%s, merging=%s, overwriteExisting=%s, label=%s, strategy=%s, timeframe=%s, symbol=%s, startDate=%s, endDate=%s, initialCapital=%.2f, networkLatencyMs=%d, takerClobLatencyMs=%d, makerClobLatencyMs=%d, userWsLatencyMs=%d, clobLatencyMode=%s, clobLatencyPreset=%s, delaysMs=[binance=%d, kraken=%d, coinbase=%d]",
                    targetRunId, merging, overwriteExisting, resolvedLabel, activeStrategy.getName(), timeframe.getCode(), sym,
                    resolvedStartDate, resolvedEndDate, capital, resolvedNetworkLatencyMs, resolvedTakerClobLatencyMs, resolvedMakerClobLatencyMs,
                    resolvedUserWsLatencyMs, latencyModelConfig.mode(), latencyModelConfig.preset(),
                    effectiveDelays.binanceDelayMs(), effectiveDelays.krakenDelayMs(), effectiveDelays.coinbaseDelayMs());
        }

        List<CollectorMarketMetadata> markets = datasetService.discoverMarkets(sym, timeframe, resolvedStartDate, resolvedEndDate);
        if (markets.isEmpty()) {
            String msg = "No market rows available for backtest for symbol " + sym
                    + " (" + timeframe.getCode() + ")";
            Log.error(msg);
            throw new IllegalArgumentException(msg);
        }

        Map<String, List<CollectorMarketMetadata>> marketsByDay = groupMarketsByDay(markets);
        int skippedDays = 0;
        Set<String> overwrittenDates = new LinkedHashSet<>();
        double startingBalance = capital;

        if (merging) {
            Set<String> storedDates = historyRepository.getStoredDatesForRun(targetRunId);
            if (!overwriteExisting) {
                Iterator<Map.Entry<String, List<CollectorMarketMetadata>>> it = marketsByDay.entrySet().iterator();
                while (it.hasNext()) {
                    Map.Entry<String, List<CollectorMarketMetadata>> entry = it.next();
                    if (storedDates.contains(entry.getKey())) {
                        skippedDays++;
                        it.remove();
                    }
                }
                if (!marketsByDay.isEmpty() && !storedDates.isEmpty()) {
                    String maxStoredDate = Collections.max(storedDates);
                    String minRemainingDate = marketsByDay.keySet().iterator().next();
                    if (minRemainingDate.compareTo(maxStoredDate) > 0) {
                        // Pure chronological tail append: continue compounding from existing run's final balance
                        startingBalance = existingMatch.get().metrics().finalBalance();
                    } else {
                        // Non-tail backfill: re-simulate union date span continuously from initial capital
                        String minUnion = minDate(resolvedStartDate, Collections.min(storedDates));
                        String maxUnion = maxDate(resolvedEndDate, maxStoredDate);
                        resolvedStartDate = minUnion;
                        resolvedEndDate = maxUnion;
                        parsedStart = LocalDate.parse(minUnion);
                        parsedEnd = LocalDate.parse(maxUnion);
                        validateDatasetCompletenessOrThrow(sym, timeframe, resolvedStartDate, resolvedEndDate);
                        markets = datasetService.discoverMarkets(sym, timeframe, resolvedStartDate, resolvedEndDate);
                        marketsByDay = groupMarketsByDay(markets);
                        overwrittenDates.addAll(storedDates);
                        skippedDays = 0;
                    }
                }
            } else if (!storedDates.isEmpty()) {
                // Overwrite requested: re-simulate full union date span continuously from initial capital
                String minUnion = minDate(resolvedStartDate, Collections.min(storedDates));
                String maxUnion = maxDate(resolvedEndDate, Collections.max(storedDates));
                resolvedStartDate = minUnion;
                resolvedEndDate = maxUnion;
                parsedStart = LocalDate.parse(minUnion);
                parsedEnd = LocalDate.parse(maxUnion);
                validateDatasetCompletenessOrThrow(sym, timeframe, resolvedStartDate, resolvedEndDate);
                markets = datasetService.discoverMarkets(sym, timeframe, resolvedStartDate, resolvedEndDate);
                marketsByDay = groupMarketsByDay(markets);
                overwrittenDates.addAll(storedDates);
                skippedDays = 0;
            }
        }

        listener.onRunResolved(targetRunId, resolvedLabel, merging, skippedDays);

        if (merging && marketsByDay.isEmpty()) {
            if (Log.isInfoEnabled()) {
                Log.infof("All %d requested UTC day(s) already exist in run %s; skipping simulation",
                        skippedDays, targetRunId);
            }
            if (explicitLabel != null) {
                historyRepository.updateLabel(targetRunId, explicitLabel);
            }
            return historyRepository.loadFullResult(targetRunId, true, skippedDays)
                    .orElseThrow(() -> new IllegalStateException("Existing run disappeared during skip: " + targetRunId));
        }

        int remainingMarketCount = 0;
        for (List<CollectorMarketMetadata> dayList : marketsByDay.values()) {
            remainingMarketCount += dayList.size();
        }
        listener.onDiscovered(marketsByDay.size(), remainingMarketCount);

        long clobLookbackMs = activeStrategy.getRequiredClobLookbackMs();

        PolymarketOrderBook orderBook = new PolymarketOrderBook();
        SpotTwapIndicator spotTwapIndicator = new SpotTwapIndicator(spotTwapIndicatorConfig);
        FastSpotMicroIndicator fastSpotMicroIndicator = new FastSpotMicroIndicator(fastSpotMicroIndicatorConfig);
        SpotVolatilityIndicator spotVolatilityIndicator = new SpotVolatilityIndicator(
                spotVolatilityIndicatorConfig,
                fastSpotMicroIndicator);
        SpotFlowToxicityIndicator spotFlowToxicityIndicator = new SpotFlowToxicityIndicator(spotFlowToxicityIndicatorConfig);
        List<Indicator<?>> indicators = List.of(
                spotTwapIndicator,
                fastSpotMicroIndicator,
                spotVolatilityIndicator,
                spotFlowToxicityIndicator
        );
        boolean needsSpot = false;
        for (int i = 0, n = indicators.size(); i < n; i++) {
            if (activeStrategy.usesIndicatorListener(indicators.get(i).getListenerType())) {
                needsSpot = true;
                break;
            }
        }
        CoreTradingEngine coreEngine = new CoreTradingEngine(
                orderBook,
                indicators,
                activeStrategy,
                sym,
                startingBalance
        );
        coreEngine.setInitialCapitalUsd(capital);
        coreEngine.setMakerFeeRate(resolvedMakerFeeRate);
        coreEngine.setMergeSettlementDelayMs(CoreTradingEngine.DEFAULT_MERGE_SETTLEMENT_DELAY_MS);
        coreEngine.setRedeemSettlementDelayMs(CoreTradingEngine.DEFAULT_REDEEM_SETTLEMENT_DELAY_MS);
        Double explicitTakerFeeRate = PolymarketFeeSchedule.resolveExplicitTakerFeeRate(request.strategyParams());
        if (explicitTakerFeeRate != null) {
            coreEngine.setTakerFeeRate(explicitTakerFeeRate);
        }
        SimulatedClobExecutionEngine executionEngine = new SimulatedClobExecutionEngine(
                orderBook,
                resolvedNetworkLatencyMs,
                resolvedTakerClobLatencyMs,
                resolvedMakerClobLatencyMs,
                resolvedUserWsLatencyMs
        );
        executionEngine.setHistoricalMakerFillMode(defaultHistoricalMakerFillMode);
        executionEngine.setMaxTakerClobLatencyMs(effectiveMaxTakerClobLatencyMs);

        ReplayClobLatencyModel replayLatencyModel = null;
        ClobLatencyModel activeClobLatencyModel = null;
        if (latencyModelConfig.mode() == ClobLatencyMode.HEURISTIC_ONLY) {
            activeClobLatencyModel = new HeuristicClobLatencyModel(latencyModelConfig);
        } else if (latencyModelConfig.mode() == ClobLatencyMode.REPLAY_WITH_HEURISTIC_FALLBACK) {
            HeuristicClobLatencyModel fallbackHeuristic = new HeuristicClobLatencyModel(latencyModelConfig);
            replayLatencyModel = new ReplayClobLatencyModel(fallbackHeuristic, resolvedNetworkLatencyMs);
            activeClobLatencyModel = replayLatencyModel;
        }
        if (activeClobLatencyModel != null) {
            executionEngine.setClobLatencyModel(activeClobLatencyModel);
            executionEngine.setSyntheticProbeSink((ts, rtt, wsLag) ->
                    coreEngine.recordClobLatencySample(ts, rtt, wsLag, true));
        }
        coreEngine.setExecutionGateway(executionEngine);

        List<TradeRecord> currentMarketTrades = new ArrayList<>(8);
        List<TradeRecord> trades = new ArrayList<>();
        List<MarketEquityPoint> marketPoints = new ArrayList<>(remainingMarketCount);
        Map<Long, Integer> candleStartToPointIdx = new HashMap<>(Math.max(16, remainingMarketCount));
        int evaluatedCount = 0;
        int completedDays = 0;
        int completedMarkets = 0;

        Map<String, BacktestEvent[]> polyBoltDayCache = new HashMap<>(4);
        long simulatedUpToMs = -1L;
        int replayCoveredDays = 0;

        try (ChronologicalEventStreamer streamer = new ChronologicalEventStreamer(datasetService.getDuckDbSessionManager())) {
            coreEngine.setTradeLifecycleListener(new CoreTradingEngine.TradeLifecycleListener() {
                @Override
                public void onTradeClosed(TradeRecord tradeRecord) {
                    currentMarketTrades.add(tradeRecord);
                }

                @Override
                public void onDelayedSettlementScheduled(long releaseTimestampMs) {
                    streamer.scheduleActionAt(releaseTimestampMs,
                            () -> coreEngine.advanceAndFlushSettlements(releaseTimestampMs));
                }
            });
            executionEngine.bind(streamer::scheduleActionAt, coreEngine::onExecutionReport);

            for (Map.Entry<String, List<CollectorMarketMetadata>> dayEntry : marketsByDay.entrySet()) {
                if (listener.isCancelled()) {
                    throw new BacktestCancelledException("Backtest run " + targetRunId + " cancelled");
                }
                String dateStr = dayEntry.getKey();
                List<CollectorMarketMetadata> dayMarkets = dayEntry.getValue();
                int dayMarketCount = dayMarkets.size();

                listener.onDayStarted(dateStr);

                if (Log.isInfoEnabled()) {
                    Log.infof("Processing UTC day %s (%d markets) for symbol %s",
                            !dateStr.isBlank() ? dateStr : "UNKNOWN", dayMarketCount, sym);
                }

                long firstDayMarketStartMs = dayMarkets.getFirst().tStart() * 1_000L;
                long lastDayMarketEndMs = dayMarkets.getLast().tEnd() * 1_000L;
                boolean isFirstSimulatedDay = (simulatedUpToMs < 0L);
                long dayStreamStartMs = isFirstSimulatedDay
                        ? (firstDayMarketStartMs - PRE_RUN_WARMUP_MS)
                        : Math.min(simulatedUpToMs, firstDayMarketStartMs);

                BacktestEvent[] polyBoltWindowEvents = loadPolyBoltWindowWithCache(
                        polyBoltDayCache, sym, dateStr, dayStreamStartMs - BOUNDARY_MARGIN_MS, lastDayMarketEndMs + BOUNDARY_MARGIN_MS);
                Map<Long, GammaMarketPrices> dailyGammaMetadata =
                        datasetService.loadDailyGammaMetadata(sym, timeframe, dateStr);

                DailyOrderLatencyData dayOrderLatency = DailyOrderLatencyData.EMPTY;
                int[] dayProbeCursor = new int[]{0};
                if (replayLatencyModel != null && !dateStr.isBlank()) {
                    dayOrderLatency = datasetService.loadDailyOrderLatencyWindow(
                            dateStr, timeframe, dayStreamStartMs, lastDayMarketEndMs);
                    replayLatencyModel.loadDaySamples(
                            dayOrderLatency.tsMs(),
                            dayOrderLatency.catCodes(),
                            dayOrderLatency.srcCodes(),
                            dayOrderLatency.totalRttMs(),
                            dayOrderLatency.wsExtraLagMs(),
                            dayOrderLatency.outcomeFlags());
                    if (!dayOrderLatency.isEmpty()) {
                        replayCoveredDays++;
                        if (Log.isInfoEnabled()) {
                            Log.infof("Loaded %d recorded order_latency sample(s) for %s (%s) replay",
                                    dayOrderLatency.size(), dateStr, timeframe.getCode());
                        }
                    }
                }

                if (needsSpot && !dateStr.isBlank()) {
                    streamer.openDailySpotStream(
                            datasetService,
                            sym,
                            dateStr,
                            effectiveDelays,
                            dayStreamStartMs,
                            lastDayMarketEndMs,
                            isFirstSimulatedDay
                    );
                } else {
                    streamer.closeDailySpotStream();
                }

                boolean traceEnabled = Log.isTraceEnabled();

                for (int i = 0; i < dayMarketCount; i++) {
                    if (listener.isCancelled()) {
                        throw new BacktestCancelledException("Backtest run " + targetRunId + " cancelled");
                    }

                    CollectorMarketMetadata discoveredMarket = dayMarkets.get(i);
                    CollectorMarketMetadata market = datasetService.loadMarketMetadata(discoveredMarket, dailyGammaMetadata)
                            .orElse(null);
                    if (market == null) {
                        continue;
                    }

                    long tStart = market.tStart();
                    long tEnd = market.tEnd();
                    long tStartMs = tStart * 1_000L;
                    long tEndMs = tEnd * 1_000L;
                    TradeDirection actualOutcome = market.actualOutcome() != null
                            ? market.actualOutcome()
                            : TradeDirection.UP;

                    if (simulatedUpToMs < 0L) {
                        simulatedUpToMs = tStartMs - PRE_RUN_WARMUP_MS;
                    } else if (simulatedUpToMs < tStartMs) {
                        // Drain pending cross-candle /ws/user fills and delayed settlements up to tStartMs before warm-up mode
                        currentMarketTrades.clear();
                        coreEngine.setWarmupMode(false);
                        drainScheduledActionsAndReconcile(
                                streamer, coreEngine, tStartMs,
                                currentMarketTrades, trades, marketPoints, candleStartToPointIdx, traceEnabled);
                        currentMarketTrades.clear();
                    }
                    if (simulatedUpToMs < tStartMs) {
                        playWarmupSlice(streamer, coreEngine, polyBoltWindowEvents,
                                dayOrderLatency, dayProbeCursor, simulatedUpToMs, tStartMs);
                        simulatedUpToMs = tStartMs;
                    }

                    if (Log.isDebugEnabled()) {
                        Log.debugf("Processing market at %d (%s): twapOpen=%.2f, twapClose=%.2f, outcome=%s",
                                tStart, market.datetimeUtc(), market.twapOpen(), market.twapClose(), actualOutcome);
                    }

                    currentMarketTrades.clear();
                    coreEngine.setWarmupMode(false);
                    executionEngine.setActiveCandleEndMs(tEndMs);

                    boolean windowedClob = clobLookbackMs > 0L && clobLookbackMs < (tEndMs - tStartMs);
                    long quoteStartMs = windowedClob
                            ? Math.max(tStartMs, tEndMs - clobLookbackMs)
                            : 0L;

                    streamer.loadCandleEvents(market, polyBoltWindowEvents, clobLookbackMs);
                    scheduleRecordedProbesForSlice(
                            streamer, coreEngine, dayOrderLatency, dayProbeCursor, tStartMs, tEndMs);

                    boolean evaluated = false;
                    long lastSeededClobTs = -1L;
                    long subBeforeCandle = coreEngine.getOrdersSubmitted();
                    long filBeforeCandle = coreEngine.getOrdersFilled();
                    long fevBeforeCandle = coreEngine.getFillEvents();
                    long canBeforeCandle = coreEngine.getOrdersCancelled();
                    long rejBeforeCandle = coreEngine.getOrdersRejected();
                    long lrejBeforeCandle = coreEngine.getOrdersRejectedLocal();
                    long latBeforeCandle = coreEngine.getLatePostCancelFills();
                    boolean quoteWindowEntered = !windowedClob;
                    final boolean[] priceToBeatConfirmedInCandle = new boolean[]{false};

                    while (streamer.hasNext()) {
                        if (streamer.peekTimestampMs() > tEndMs) {
                            break;
                        }
                        BacktestEvent event = streamer.next();
                        long evTs = event.timestampMs();

                        if (!quoteWindowEntered && evTs >= quoteStartMs) {
                            quoteWindowEntered = true;
                            boolean isNonBookFrame = !(event instanceof BacktestEvent.PolymarketClobFrameEvent clobEv)
                                    || clobEv.eventCode() == BacktestEvent.PolymarketClobFrameEvent.EVENT_PRICE_TO_BEAT_CONFIRMED;
                            if (isNonBookFrame && lastSeededClobTs >= 0L) {
                                coreEngine.publishSeededOrderBook(lastSeededClobTs);
                                lastSeededClobTs = -1L;
                            }
                        }

                        switch (event) {
                            case BacktestEvent.CandleLifecycleEvent e -> {
                                if (e.type() == BacktestEvent.CandleLifecycleType.CANDLE_START) {
                                    coreEngine.setCurrentClockMs(evTs);
                                    priceToBeatConfirmedInCandle[0] = false;
                                    if (defaultPriceToBeatFallbackDelaySeconds <= 0L) {
                                        coreEngine.beginCandleCycle(
                                                tStart,
                                                tEnd,
                                                market.twapOpen(),
                                                market.upTokenId(),
                                                market.downTokenId(),
                                                true
                                        );
                                        coreEngine.applyAuthoritativeTargetPrice(tStart, market.twapOpen(), evTs);
                                    } else {
                                        coreEngine.beginCandleCycle(
                                                tStart,
                                                tEnd,
                                                0.0,
                                                market.upTokenId(),
                                                market.downTokenId(),
                                                true
                                        );
                                        if (market.twapOpen() > 0.0) {
                                            final long fallbackTs = Math.min(
                                                    tEndMs - 1L,
                                                    tStartMs + defaultPriceToBeatFallbackDelaySeconds * 1_000L);
                                            final double fallbackOpenPrice = market.twapOpen();
                                            streamer.scheduleActionAt(fallbackTs, () -> {
                                                if (priceToBeatConfirmedInCandle[0]) {
                                                    return;
                                                }
                                                double localOpen = coreEngine.getTwapOpenPrice();
                                                if (localOpen <= 0.0
                                                        || Math.abs(fallbackOpenPrice - localOpen) > GAMMA_PRICE_TO_BEAT_DIFF_USD) {
                                                    coreEngine.applyAuthoritativeTargetPrice(tStart, fallbackOpenPrice, fallbackTs);
                                                }
                                            });
                                        }
                                    }
                                } else if (e.type() == BacktestEvent.CandleLifecycleType.CANDLE_CLOSE) {
                                    coreEngine.resolveCandle(actualOutcome, market.twapClose(), evTs);
                                    executionEngine.clearAllRestingOrders();
                                    evaluated = true;
                                }
                            }
                            case BacktestEvent.ScheduledEngineActionEvent e -> {
                                int tradesBeforeAction = currentMarketTrades.size();
                                long subBeforeAction = coreEngine.getOrdersSubmitted();
                                long filBeforeAction = coreEngine.getOrdersFilled();
                                long fevBeforeAction = coreEngine.getFillEvents();
                                long canBeforeAction = coreEngine.getOrdersCancelled();
                                long rejBeforeAction = coreEngine.getOrdersRejected();
                                long lrejBeforeAction = coreEngine.getOrdersRejectedLocal();
                                long latBeforeAction = coreEngine.getLatePostCancelFills();
                                coreEngine.setCurrentClockMs(evTs);
                                e.action().run();
                                if (currentMarketTrades.size() > tradesBeforeAction) {
                                    Integer priorIdx = findPriorCandlePointIndex(
                                            currentMarketTrades, tradesBeforeAction, tStart, candleStartToPointIdx);
                                    if (priorIdx != null) {
                                        int dSub = (int) Math.max(0L, coreEngine.getOrdersSubmitted() - subBeforeAction);
                                        int dFil = (int) Math.max(0L, coreEngine.getOrdersFilled() - filBeforeAction);
                                        int dFev = (int) Math.max(0L, coreEngine.getFillEvents() - fevBeforeAction);
                                        int dCan = (int) Math.max(0L, coreEngine.getOrdersCancelled() - canBeforeAction);
                                        int dRej = (int) Math.max(0L, coreEngine.getOrdersRejected() - rejBeforeAction);
                                        int dLrej = (int) Math.max(0L, coreEngine.getOrdersRejectedLocal() - lrejBeforeAction);
                                        int dLat = (int) Math.max(0L, coreEngine.getLatePostCancelFills() - latBeforeAction);
                                        if (addExecutionDeltasToPoint(
                                                marketPoints, priorIdx, dSub, dFil, dFev, dCan, dRej, dLrej, dLat)) {
                                            subBeforeCandle += dSub;
                                            filBeforeCandle += dFil;
                                            fevBeforeCandle += dFev;
                                            canBeforeCandle += dCan;
                                            rejBeforeCandle += dRej;
                                            lrejBeforeCandle += dLrej;
                                            latBeforeCandle += dLat;
                                        }
                                    }
                                }
                            }
                            case BacktestEvent.PolymarketClobFrameEvent e -> {
                                coreEngine.setCurrentClockMs(evTs);
                                if (e.eventCode() == BacktestEvent.PolymarketClobFrameEvent.EVENT_PRICE_TO_BEAT_CONFIRMED) {
                                    if (e.levelCount() > 0 && evTs >= tStartMs) {
                                        double confirmedPrice = e.sizes()[0];
                                        if (Double.isFinite(confirmedPrice) && confirmedPrice > 0.0) {
                                            priceToBeatConfirmedInCandle[0] = true;
                                            double localOpen = coreEngine.getTwapOpenPrice();
                                            if (localOpen <= 0.0
                                                    || Math.abs(confirmedPrice - localOpen) > GAMMA_PRICE_TO_BEAT_DIFF_USD) {
                                                coreEngine.applyAuthoritativeTargetPrice(tStart, confirmedPrice, evTs);
                                            }
                                        }
                                    }
                                } else if (e.eventCode() == BacktestEvent.PolymarketClobFrameEvent.EVENT_LAST_TRADE) {
                                    int n = e.levelCount();
                                    if (n > 0) {
                                        boolean[] isUpFlags = e.isUpFlags();
                                        boolean[] isBidFlags = e.isBidFlags();
                                        int[] ticks = e.ticks();
                                        double[] sizes = e.sizes();
                                        long serverTs = e.serverTimestampMs();
                                        for (int idx = 0; idx < n; idx++) {
                                            executionEngine.onLastTrade(
                                                    isUpFlags[idx], isBidFlags[idx], ticks[idx], sizes[idx], serverTs, evTs);
                                        }
                                    } else if (evTs >= quoteStartMs) {
                                        executionEngine.onUntypedLastTradeTimestamp(e.serverTimestampMs(), evTs);
                                    } else {
                                        orderBook.recordTradeTimestamp(e.serverTimestampMs(), evTs);
                                    }
                                } else {
                                    boolean mutated = applyClobFrameBatch(streamer, orderBook, e);
                                    if (mutated) {
                                        if (evTs >= quoteStartMs) {
                                            executionEngine.onOrderBookMutated(evTs);
                                            lastSeededClobTs = -1L;
                                            coreEngine.onOrderBookUpdated(evTs);
                                        } else {
                                            lastSeededClobTs = evTs;
                                        }
                                    }
                                }
                            }
                            case BacktestEvent.ExchangeSpotTradeEvent e -> dispatchSpotTrade(coreEngine, e);
                            case BacktestEvent.PolymarketCryptoPriceEvent e -> coreEngine.onPolyBoltCryptoPrice(
                                    evTs, e.symbol(), e.source(), e.price(), e.priceTimestampMs());
                            case BacktestEvent.PolymarketCryptoTwap60sEvent e -> coreEngine.onPolyBoltCryptoTwap60s(
                                    evTs, e.symbol(), e.source(), e.twapPrice(), e.windowSeconds(), e.twapTimestampMs());
                        }
                    }

                    streamer.clearCandleSlice();
                    simulatedUpToMs = tEndMs;

                    double marketNetPnl = 0.0;
                    double marketFees = 0.0;
                    int marketTradesCount = 0;
                    int marketWinningTrades = 0;

                    for (int t = 0, nTrades = currentMarketTrades.size(); t < nTrades; t++) {
                        TradeRecord finalizedTrade = currentMarketTrades.get(t);
                        if (finalizedTrade.intervalStartSec() != tStart
                                && candleStartToPointIdx.containsKey(finalizedTrade.intervalStartSec())) {
                            recordLateTradeOnPriorPoint(
                                    finalizedTrade, trades, marketPoints, candleStartToPointIdx, traceEnabled);
                            continue;
                        }
                        marketTradesCount++;
                        marketNetPnl += finalizedTrade.netPnl();
                        marketFees += finalizedTrade.feeUsd();
                        if (finalizedTrade.isWin()) {
                            marketWinningTrades++;
                        }
                        trades.add(finalizedTrade);

                        if (traceEnabled) {
                            logFinalizedTrade(finalizedTrade);
                        }
                    }

                    if (evaluated) {
                        evaluatedCount++;
                        int marketOrdersSubmitted = (int) Math.max(0L, coreEngine.getOrdersSubmitted() - subBeforeCandle);
                        int marketOrdersFilled = (int) Math.max(0L, coreEngine.getOrdersFilled() - filBeforeCandle);
                        int marketFillEvents = (int) Math.max(0L, coreEngine.getFillEvents() - fevBeforeCandle);
                        int marketOrdersCancelled = (int) Math.max(0L, coreEngine.getOrdersCancelled() - canBeforeCandle);
                        int marketOrdersRejected = (int) Math.max(0L, coreEngine.getOrdersRejected() - rejBeforeCandle);
                        int marketOrdersRejectedLocal = (int) Math.max(0L, coreEngine.getOrdersRejectedLocal() - lrejBeforeCandle);
                        int marketLateFills = (int) Math.max(0L, coreEngine.getLatePostCancelFills() - latBeforeCandle);
                        candleStartToPointIdx.put(tStart, marketPoints.size());
                        marketPoints.add(new MarketEquityPoint(
                                tStart,
                                dateStr,
                                marketTradesCount,
                                marketWinningTrades,
                                marketNetPnl,
                                marketFees,
                                marketOrdersSubmitted,
                                marketOrdersFilled,
                                marketFillEvents,
                                marketOrdersCancelled,
                                marketOrdersRejected,
                                marketOrdersRejectedLocal,
                                marketLateFills,
                                true,
                                coreEngine.getRealizedEquityUsd()
                        ));
                    }

                    if (Log.isDebugEnabled()) {
                        Log.debugf("Market summary at %d (%s): outcome=%s, fills=%d, wins=%d, netPnl=%.2f",
                                tStart, market.datetimeUtc(), actualOutcome,
                                marketTradesCount, marketWinningTrades, marketNetPnl);
                    }
                }

                streamer.closeDailySpotStream();
                completedDays++;
                completedMarkets += dayMarketCount;
                listener.onDayCompleted(completedDays, completedMarkets, dateStr);
            }

            // Drain any remaining post-final-candle /ws/user late fills and delayed settlements
            currentMarketTrades.clear();
            coreEngine.setWarmupMode(false);
            drainScheduledActionsAndReconcile(
                    streamer, coreEngine, Long.MAX_VALUE,
                    currentMarketTrades, trades, marketPoints, candleStartToPointIdx, Log.isTraceEnabled());
            currentMarketTrades.clear();
        }

        long durationMs = Math.max(1L, (System.nanoTime() - startWallNs) / 1_000_000L);

        BacktestRunConfig runConfig = new BacktestRunConfig(
                activeStrategy.getName(),
                sym,
                timeframe.getCode(),
                resolvedStartDate,
                resolvedEndDate,
                capital,
                resolvedNetworkLatencyMs,
                resolvedTakerClobLatencyMs,
                resolvedMakerClobLatencyMs,
                resolvedUserWsLatencyMs,
                latencyModelConfig.mode().name(),
                latencyModelConfig.preset().name(),
                effectiveClobLatencyParams,
                resolvedMakerFeeRate,
                effectiveDelays.binanceDelayMs(),
                effectiveDelays.krakenDelayMs(),
                effectiveDelays.coinbaseDelayMs(),
                effectiveRunParams,
                effectiveAppliedOverrides
        );

        ExecutionMetrics executionMetrics = coreEngine.getExecutionMetrics();

        if (merging) {
            return historyRepository.mergeRunDays(
                    targetRunId,
                    explicitLabel,
                    runConfig,
                    marketPoints,
                    trades,
                    overwrittenDates,
                    durationMs,
                    skippedDays
            );
        }

        double durationDays = computeEvaluatedDurationDays(
                marketPoints, timeframe.getDurationSeconds(), parsedStart, parsedEnd);
        PerformanceMetrics metrics = metricsCalculator.calculate(trades, capital, durationDays);

        BacktestResult result = new BacktestResult(
                targetRunId,
                resolvedLabel,
                activeStrategy.getName(),
                sym,
                Instant.now(),
                durationMs,
                markets.size(),
                runConfig,
                metrics,
                executionMetrics,
                Collections.unmodifiableList(marketPoints),
                Collections.unmodifiableList(trades),
                false,
                0
        );

        historyRepository.saveRun(result);
        if (Log.isInfoEnabled()) {
            Log.infof("Completed backtest runId=%s for strategy=%s on %s: totalMarkets=%d, evaluatedMarkets=%d, tradedCandles=%d, totalFills=%d, netPnl=%.2f, winRate=%.2f%%, ordersSubmitted=%d, ordersFilled=%d, fillEvents=%d, ordersCancelled=%d, ordersRejected=%d, ordersRejectedLocal=%d, ambiguousCancels=%d, latePostCancelFills=%d, clobLatencyMode=%s, replayCoveredDays=%d/%d, clobBreakerTrips=%d, durationMs=%d",
                    targetRunId, activeStrategy.getName(), sym, markets.size(), evaluatedCount,
                    metrics.tradedCandles(), metrics.totalFills(),
                    metrics.totalNetPnl(), metrics.winRatePct(),
                    executionMetrics.ordersSubmitted(), executionMetrics.ordersFilled(), executionMetrics.fillEvents(),
                    executionMetrics.ordersCancelled(), executionMetrics.ordersRejected(),
                    executionMetrics.ordersRejectedLocal(),
                    executionEngine.getProtocolCoordinator().getAmbiguousCancelCount(),
                    executionMetrics.latePostCancelFills(),
                    latencyModelConfig.mode(), replayCoveredDays, completedDays,
                    coreEngine.getClobCongestionTripCount(), durationMs);
        }
        return result;
    }

    private static double computeEvaluatedDurationDays(
            List<MarketEquityPoint> marketPoints,
            long timeframeSeconds,
            LocalDate fallbackStart,
            LocalDate fallbackEnd) {
        if (marketPoints != null && !marketPoints.isEmpty()) {
            long minStart = Long.MAX_VALUE;
            long maxStart = Long.MIN_VALUE;
            for (int i = 0, n = marketPoints.size(); i < n; i++) {
                long ts = marketPoints.get(i).tStart();
                if (ts > 0L) {
                    if (ts < minStart) minStart = ts;
                    if (ts > maxStart) maxStart = ts;
                }
            }
            if (minStart != Long.MAX_VALUE) {
                long step = Math.max(60L, timeframeSeconds);
                return Math.max(step / 86_400.0, ((maxStart - minStart) + step) / 86_400.0);
            }
        }
        return Math.max(1.0, ChronoUnit.DAYS.between(fallbackStart, fallbackEnd) + 1.0);
    }

    private BacktestEvent[] loadPolyBoltWindowWithCache(
            Map<String, BacktestEvent[]> polyBoltDayCache,
            String symbol,
            String dateStr,
            long minTsMs,
            long maxTsMs) {
        if (dateStr == null || dateStr.isBlank()) {
            return new BacktestEvent[0];
        }
        LocalDate curDate = LocalDate.parse(dateStr);
        String prevDateStr = curDate.minusDays(1).toString();
        String nextDateStr = curDate.plusDays(1).toString();

        // Evict stale cached days older than prevDateStr
        polyBoltDayCache.keySet().removeIf(k ->
                !k.equals(prevDateStr) && !k.equals(dateStr) && !k.equals(nextDateStr));

        BacktestEvent[] prev = polyBoltDayCache.computeIfAbsent(
                prevDateStr, d -> ChronologicalEventStreamer.loadSharedDailyStreams(datasetService, symbol, d));
        BacktestEvent[] cur = polyBoltDayCache.computeIfAbsent(
                dateStr, d -> ChronologicalEventStreamer.loadSharedDailyStreams(datasetService, symbol, d));
        BacktestEvent[] next = polyBoltDayCache.computeIfAbsent(
                nextDateStr, d -> ChronologicalEventStreamer.loadSharedDailyStreams(datasetService, symbol, d));

        return ChronologicalEventStreamer.mergePolyBoltWindow(prev, cur, next, minTsMs, maxTsMs);
    }

    private static void playWarmupSlice(
            ChronologicalEventStreamer streamer,
            CoreTradingEngine coreEngine,
            BacktestEvent[] polyBoltWindowEvents,
            DailyOrderLatencyData dayOrderLatency,
            int[] dayProbeCursor,
            long sliceStartMs,
            long sliceEndMs) {
        coreEngine.setWarmupMode(true);
        streamer.loadWarmupSlice(polyBoltWindowEvents, sliceStartMs, sliceEndMs);
        scheduleRecordedProbesForSlice(streamer, coreEngine, dayOrderLatency, dayProbeCursor, sliceStartMs, sliceEndMs);
        while (streamer.hasNext()) {
            if (streamer.peekTimestampMs() > sliceEndMs) {
                break;
            }
            BacktestEvent event = streamer.next();
            long evTs = event.timestampMs();
            switch (event) {
                case BacktestEvent.ScheduledEngineActionEvent e -> {
                    coreEngine.setCurrentClockMs(evTs);
                    e.action().run();
                }
                case BacktestEvent.ExchangeSpotTradeEvent e -> dispatchSpotTrade(coreEngine, e);
                case BacktestEvent.PolymarketCryptoPriceEvent e -> coreEngine.onPolyBoltCryptoPrice(
                        evTs, e.symbol(), e.source(), e.price(), e.priceTimestampMs());
                case BacktestEvent.PolymarketCryptoTwap60sEvent e -> coreEngine.onPolyBoltCryptoTwap60s(
                        evTs, e.symbol(), e.source(), e.twapPrice(), e.windowSeconds(), e.twapTimestampMs());
                default -> {
                }
            }
        }
        streamer.clearCandleSlice();
    }

    private static void drainScheduledActionsAndReconcile(
            ChronologicalEventStreamer streamer,
            CoreTradingEngine coreEngine,
            long maxTimestampMs,
            List<TradeRecord> currentMarketTrades,
            List<TradeRecord> allTrades,
            List<MarketEquityPoint> marketPoints,
            Map<Long, Integer> candleStartToPointIdx,
            boolean traceEnabled) {
        BacktestEvent.ScheduledEngineActionEvent action;
        while ((action = streamer.pollNextScheduledActionUpTo(maxTimestampMs)) != null) {
            int tradesBefore = currentMarketTrades.size();
            long subBefore = coreEngine.getOrdersSubmitted();
            long filBefore = coreEngine.getOrdersFilled();
            long fevBefore = coreEngine.getFillEvents();
            long canBefore = coreEngine.getOrdersCancelled();
            long rejBefore = coreEngine.getOrdersRejected();
            long lrejBefore = coreEngine.getOrdersRejectedLocal();
            long latBefore = coreEngine.getLatePostCancelFills();

            coreEngine.setCurrentClockMs(action.timestampMs());
            action.action().run();

            Integer targetIdx = null;
            for (int i = tradesBefore, n = currentMarketTrades.size(); i < n; i++) {
                TradeRecord lateTrade = currentMarketTrades.get(i);
                recordLateTradeOnPriorPoint(lateTrade, allTrades, marketPoints, candleStartToPointIdx, traceEnabled);
                Integer matchedIdx = candleStartToPointIdx.get(lateTrade.intervalStartSec());
                if (matchedIdx != null) {
                    targetIdx = matchedIdx;
                }
            }
            int dSub = (int) Math.max(0L, coreEngine.getOrdersSubmitted() - subBefore);
            int dFil = (int) Math.max(0L, coreEngine.getOrdersFilled() - filBefore);
            int dFev = (int) Math.max(0L, coreEngine.getFillEvents() - fevBefore);
            int dCan = (int) Math.max(0L, coreEngine.getOrdersCancelled() - canBefore);
            int dRej = (int) Math.max(0L, coreEngine.getOrdersRejected() - rejBefore);
            int dLrej = (int) Math.max(0L, coreEngine.getOrdersRejectedLocal() - lrejBefore);
            int dLat = (int) Math.max(0L, coreEngine.getLatePostCancelFills() - latBefore);
            if (dSub > 0 || dFil > 0 || dFev > 0 || dCan > 0 || dRej > 0 || dLrej > 0 || dLat > 0) {
                int resolvedIdx = (targetIdx != null) ? targetIdx : (marketPoints.size() - 1);
                addExecutionDeltasToPoint(marketPoints, resolvedIdx, dSub, dFil, dFev, dCan, dRej, dLrej, dLat);
            }
        }
    }

    private static Integer findPriorCandlePointIndex(
            List<TradeRecord> currentMarketTrades,
            int fromIndex,
            long activeCandleStartSec,
            Map<Long, Integer> candleStartToPointIdx) {
        Integer matched = null;
        for (int i = fromIndex, n = currentMarketTrades.size(); i < n; i++) {
            long tradeCandleStart = currentMarketTrades.get(i).intervalStartSec();
            if (tradeCandleStart != activeCandleStartSec) {
                Integer idx = candleStartToPointIdx.get(tradeCandleStart);
                if (idx != null) {
                    matched = idx;
                }
            }
        }
        return matched;
    }

    private static boolean addExecutionDeltasToPoint(
            List<MarketEquityPoint> marketPoints,
            int pointIdx,
            int dSub,
            int dFil,
            int dFev,
            int dCan,
            int dRej,
            int dLrej,
            int dLat) {
        if (pointIdx < 0 || pointIdx >= marketPoints.size()) {
            return false;
        }
        if (dSub == 0 && dFil == 0 && dFev == 0 && dCan == 0 && dRej == 0 && dLrej == 0 && dLat == 0) {
            return false;
        }
        MarketEquityPoint prev = marketPoints.get(pointIdx);
        marketPoints.set(pointIdx, new MarketEquityPoint(
                prev.tStart(),
                prev.dateUtc(),
                prev.tradesCount(),
                prev.winningTrades(),
                prev.netPnl(),
                prev.feesUsd(),
                prev.ordersSubmitted() + dSub,
                prev.ordersFilled() + dFil,
                prev.fillEvents() + dFev,
                prev.ordersCancelled() + dCan,
                prev.ordersRejected() + dRej,
                prev.ordersRejectedLocal() + dLrej,
                prev.latePostCancelFills() + dLat,
                prev.evaluated(),
                prev.balanceAfter()
        ));
        return true;
    }

    private static void recordLateTradeOnPriorPoint(
            TradeRecord finalizedTrade,
            List<TradeRecord> allTrades,
            List<MarketEquityPoint> marketPoints,
            Map<Long, Integer> candleStartToPointIdx,
            boolean traceEnabled) {
        allTrades.add(finalizedTrade);
        Integer pointIdx = candleStartToPointIdx.get(finalizedTrade.intervalStartSec());
        if (pointIdx != null && pointIdx >= 0 && pointIdx < marketPoints.size()) {
            MarketEquityPoint prev = marketPoints.get(pointIdx);
            marketPoints.set(pointIdx, new MarketEquityPoint(
                    prev.tStart(),
                    prev.dateUtc(),
                    prev.tradesCount() + 1,
                    prev.winningTrades() + (finalizedTrade.isWin() ? 1 : 0),
                    prev.netPnl() + finalizedTrade.netPnl(),
                    prev.feesUsd() + finalizedTrade.feeUsd(),
                    prev.ordersSubmitted(),
                    prev.ordersFilled(),
                    prev.fillEvents(),
                    prev.ordersCancelled(),
                    prev.ordersRejected(),
                    prev.ordersRejectedLocal(),
                    prev.latePostCancelFills(),
                    prev.evaluated(),
                    prev.balanceAfter() + finalizedTrade.netPnl()
            ));
        }
        if (traceEnabled) {
            logFinalizedTrade(finalizedTrade);
        }
    }

    private static void logFinalizedTrade(TradeRecord finalizedTrade) {
        Log.tracef("Trade executed: marketStart=%d (%s), side=%s, entryPrice=%.4f, exitPrice=%.4f, shares=%.2f, sizeUsd=%.2f, feeUsd=%.4f, netPnl=%.2f, win=%s, reason=%s, balanceAfter=%.2f",
                finalizedTrade.intervalStartSec(),
                finalizedTrade.entryTimeUtc(),
                finalizedTrade.side(),
                finalizedTrade.entryPrice(),
                finalizedTrade.exitPrice(),
                finalizedTrade.shares(),
                finalizedTrade.sizeUsd(),
                finalizedTrade.feeUsd(),
                finalizedTrade.netPnl(),
                finalizedTrade.isWin(),
                finalizedTrade.exitReason(),
                finalizedTrade.balanceAfterTrade());
    }

    private static void scheduleRecordedProbesForSlice(
            ChronologicalEventStreamer streamer,
            CoreTradingEngine coreEngine,
            DailyOrderLatencyData dayLatency,
            int[] cursorRef,
            long sliceStartMs,
            long sliceEndMs) {
        if (dayLatency == null || dayLatency.isEmpty()) {
            return;
        }
        long[] tsArr = dayLatency.tsMs();
        byte[] catArr = dayLatency.catCodes();
        byte[] srcArr = dayLatency.srcCodes();
        int[] rttArr = dayLatency.totalRttMs();
        int[] wsArr = dayLatency.wsExtraLagMs();
        int n = tsArr.length;
        int idx = cursorRef[0];
        while (idx < n && tsArr[idx] < sliceStartMs) {
            idx++;
        }
        while (idx < n && tsArr[idx] <= sliceEndMs) {
            byte cat = catArr[idx];
            if (srcArr[idx] == ReplayClobLatencyModel.SRC_PROBE
                    && (cat == ReplayClobLatencyModel.CAT_MAKER_PLACE || cat == ReplayClobLatencyModel.CAT_MAKER_CANCEL)) {
                final long httpCompleteTs = Math.min(sliceEndMs, tsArr[idx] + rttArr[idx]);
                final long rtt = rttArr[idx];
                final long wsExtra = wsArr[idx];
                streamer.scheduleActionAt(httpCompleteTs, () ->
                        coreEngine.recordClobLatencySample(httpCompleteTs, rtt, -1L, true));
                if (wsExtra >= 0L) {
                    final long wsCompleteTs = Math.min(sliceEndMs, tsArr[idx] + rttArr[idx] + wsExtra);
                    streamer.scheduleActionAt(wsCompleteTs, () ->
                            coreEngine.recordClobLatencySample(wsCompleteTs, -1L, wsExtra, true));
                }
            }
            idx++;
        }
        cursorRef[0] = idx;
    }

    private static ClobLatencyMode resolveConfiguredClobLatencyMode() {
        try {
            return ConfigProvider.getConfig()
                    .getOptionalValue("polymarket.backtest.clob-latency-mode", String.class)
                    .map(v -> ClobLatencyMode.parseOrDefault(v, ClobLatencyMode.STATIC))
                    .orElse(ClobLatencyMode.STATIC);
        } catch (Throwable ignored) {
            return ClobLatencyMode.STATIC;
        }
    }

    private static HeuristicLatencyPreset resolveConfiguredClobLatencyPreset() {
        try {
            return ConfigProvider.getConfig()
                    .getOptionalValue("polymarket.backtest.clob-latency-preset", String.class)
                    .map(v -> HeuristicLatencyPreset.parseOrDefault(v, HeuristicLatencyPreset.EMPIRICAL))
                    .orElse(HeuristicLatencyPreset.EMPIRICAL);
        } catch (Throwable ignored) {
            return HeuristicLatencyPreset.EMPIRICAL;
        }
    }

    private static void dispatchSpotTrade(CoreTradingEngine coreEngine, BacktestEvent.ExchangeSpotTradeEvent e) {
        long ts = e.timestampMs();
        switch (e.venueCode()) {
            case BacktestEvent.ExchangeSpotTradeEvent.VENUE_KRAKEN_USDT ->
                    coreEngine.onKrakenUsdtUsdTrade(ts, e.price());
            case BacktestEvent.ExchangeSpotTradeEvent.VENUE_BINANCE ->
                    coreEngine.onBinanceUsdtTrade(ts, e.price(), e.quantity(), e.isTakerBuy());
            case BacktestEvent.ExchangeSpotTradeEvent.VENUE_COINBASE ->
                    coreEngine.onCoinbaseUsdTrade(ts, e.price(), e.quantity(), e.isTakerBuy());
            case BacktestEvent.ExchangeSpotTradeEvent.VENUE_KRAKEN_ASSET ->
                    coreEngine.onKrakenUsdTrade(ts, e.price(), e.quantity(), e.isTakerBuy());
            default -> {
            }
        }
    }

    /**
     * Applies a typed Polymarket CLOB frame (and any co-located {@code EVENT_BBO_HINT} frame sharing the
     * identical receipt timestamp) to {@link PolymarketOrderBook} using identical per-side server timestamp
     * guards and non-fabricating BBO pruning as live {@code PolymarketStreamParser}.
     *
     * @param streamer  active chronological event streamer
     * @param orderBook canonical L2 order book
     * @param frame     typed CLOB frame event
     * @return {@code true} if book levels or BBO hints were applied
     */
    public static boolean applyClobFrameBatch(
            ChronologicalEventStreamer streamer,
            PolymarketOrderBook orderBook,
            BacktestEvent.PolymarketClobFrameEvent frame) {
        boolean mutated = applySingleClobFrame(orderBook, frame);
        if (frame.eventCode() == BacktestEvent.PolymarketClobFrameEvent.EVENT_PRICE_CHANGE && streamer != null) {
            while (streamer.peek() instanceof BacktestEvent.PolymarketClobFrameEvent nextFrame
                    && nextFrame.timestampMs() == frame.timestampMs()
                    && nextFrame.eventCode() == BacktestEvent.PolymarketClobFrameEvent.EVENT_BBO_HINT) {
                streamer.next();
                // Co-located BBO hint shares the same server_ts as its parent price_change frame
                mutated |= applyBboHintLevels(orderBook, nextFrame, false);
            }
        }
        return mutated;
    }

    private static boolean applySingleClobFrame(
            PolymarketOrderBook orderBook,
            BacktestEvent.PolymarketClobFrameEvent frame) {
        long receiptTs = frame.timestampMs();
        long serverTs = frame.serverTimestampMs();
        orderBook.updateObservedLatency(receiptTs, serverTs);

        return switch (frame.eventCode()) {
            case BacktestEvent.PolymarketClobFrameEvent.EVENT_BOOK -> {
                boolean isUp = frame.bookIsUp();
                if (!orderBook.tryAcceptServerTimestamp(isUp, serverTs)) {
                    yield false;
                }
                orderBook.clearSideForSnapshot(isUp);
                boolean[] isBidFlags = frame.isBidFlags();
                int[] ticks = frame.ticks();
                double[] sizes = frame.sizes();
                for (int i = 0, n = frame.levelCount(); i < n; i++) {
                    orderBook.setSnapshotLevel(isUp, isBidFlags[i], ticks[i], sizes[i]);
                }
                orderBook.finishBookSnapshot(isUp, receiptTs);
                yield true;
            }
            case BacktestEvent.PolymarketClobFrameEvent.EVENT_PRICE_CHANGE -> {
                int n = frame.levelCount();
                if (n <= 0) {
                    yield false;
                }
                boolean[] isUpFlags = frame.isUpFlags();
                boolean[] isBidFlags = frame.isBidFlags();
                int[] ticks = frame.ticks();
                double[] sizes = frame.sizes();

                boolean hasUp = false;
                boolean hasDown = false;
                for (int i = 0; i < n; i++) {
                    if (isUpFlags[i]) {
                        hasUp = true;
                    } else {
                        hasDown = true;
                    }
                }
                boolean acceptUp = hasUp && orderBook.tryAcceptServerTimestamp(true, serverTs);
                boolean acceptDown = hasDown && orderBook.tryAcceptServerTimestamp(false, serverTs);
                if (!acceptUp && !acceptDown) {
                    yield false;
                }
                for (int i = 0; i < n; i++) {
                    boolean sideUp = isUpFlags[i];
                    if ((sideUp && acceptUp) || (!sideUp && acceptDown)) {
                        orderBook.applyTickDelta(sideUp, isBidFlags[i], ticks[i], sizes[i], receiptTs);
                    }
                }
                yield true;
            }
            case BacktestEvent.PolymarketClobFrameEvent.EVENT_BBO_HINT ->
                    applyBboHintLevels(orderBook, frame, true);
            default -> false;
        };
    }

    private static boolean applyBboHintLevels(
            PolymarketOrderBook orderBook,
            BacktestEvent.PolymarketClobFrameEvent frame,
            boolean checkServerTimestamp) {
        int n = frame.levelCount();
        if (n <= 0) {
            return false;
        }
        boolean[] isUpFlags = frame.isUpFlags();
        boolean[] isBidFlags = frame.isBidFlags();
        int[] ticks = frame.ticks();

        int upBid = -1;
        int upAsk = -1;
        int downBid = -1;
        int downAsk = -1;
        boolean hasUp = false;
        boolean hasDown = false;

        for (int i = 0; i < n; i++) {
            if (isUpFlags[i]) {
                hasUp = true;
                if (isBidFlags[i]) {
                    upBid = ticks[i];
                } else {
                    upAsk = ticks[i];
                }
            } else {
                hasDown = true;
                if (isBidFlags[i]) {
                    downBid = ticks[i];
                } else {
                    downAsk = ticks[i];
                }
            }
        }

        boolean applied = false;
        if (hasUp && (!checkServerTimestamp || orderBook.tryAcceptServerTimestamp(true, frame.serverTimestampMs()))) {
            orderBook.applyBboHint(true, upBid, upAsk, frame.timestampMs());
            applied = true;
        }
        if (hasDown && (!checkServerTimestamp || orderBook.tryAcceptServerTimestamp(false, frame.serverTimestampMs()))) {
            orderBook.applyBboHint(false, downBid, downAsk, frame.timestampMs());
            applied = true;
        }
        return applied;
    }

    private Map<String, Object> collectActiveIndicatorOverrides(TradingStrategy activeStrategy) {
        Map<String, Object> diffs = new LinkedHashMap<>();
        if (activeStrategy.usesIndicatorListener(SpotTwapListener.class)) {
            appendConfigDiffs(
                    diffs,
                    SpotTwapIndicator.INDICATOR_NAME,
                    spotTwapIndicatorConfig.toParameterMap(),
                    SpotTwapIndicatorConfig.defaults().toParameterMap());
        }
        if (activeStrategy.usesIndicatorListener(FastSpotMicroListener.class)
                || activeStrategy.usesIndicatorListener(SpotVolatilityIndicatorListener.class)) {
            appendConfigDiffs(
                    diffs,
                    FastSpotMicroIndicator.INDICATOR_NAME,
                    fastSpotMicroIndicatorConfig.toParameterMap(),
                    FastSpotMicroIndicatorConfig.defaults().toParameterMap());
        }
        if (activeStrategy.usesIndicatorListener(SpotVolatilityIndicatorListener.class)) {
            appendConfigDiffs(
                    diffs,
                    SpotVolatilityIndicator.INDICATOR_NAME,
                    spotVolatilityIndicatorConfig.toParameterMap(),
                    SpotVolatilityIndicatorConfig.defaults().toParameterMap());
        }
        if (activeStrategy.usesIndicatorListener(SpotFlowToxicityListener.class)) {
            appendConfigDiffs(
                    diffs,
                    SpotFlowToxicityIndicator.INDICATOR_NAME,
                    spotFlowToxicityIndicatorConfig.toParameterMap(),
                    SpotFlowToxicityIndicatorConfig.defaults().toParameterMap());
        }
        return diffs;
    }

    private static void appendConfigDiffs(
            Map<String, Object> target,
            String indicatorName,
            Map<String, Object> actual,
            Map<String, Object> defaults) {
        for (Map.Entry<String, Object> entry : actual.entrySet()) {
            Object defVal = defaults.get(entry.getKey());
            if (!Objects.equals(entry.getValue(), defVal)) {
                target.put("_indicator." + indicatorName + "." + entry.getKey(), entry.getValue());
            }
        }
    }

    private static HistoricalMakerFillMode resolveConfiguredHistoricalMakerFillMode() {
        try {
            String raw = ConfigProvider.getConfig()
                    .getOptionalValue("polymarket.backtest.historical-maker-fill-mode", String.class)
                    .orElse("");
            if (!raw.isBlank()) {
                return HistoricalMakerFillMode.valueOf(raw.trim().toUpperCase(Locale.ROOT));
            }
        } catch (RuntimeException ignored) {
            // Fall back to TRADE_CORRELATED_FIFO when MicroProfile config is unavailable in plain unit tests
        }
        return HistoricalMakerFillMode.TRADE_CORRELATED_FIFO;
    }

    private static TradingStrategy resolveFreshStrategyInstance(TradingStrategy strategy) {
        TradingStrategy created = strategy.createInstance();
        return created != null ? created : strategy;
    }

    private static Map<String, List<CollectorMarketMetadata>> groupMarketsByDay(List<CollectorMarketMetadata> markets) {
        Map<String, List<CollectorMarketMetadata>> marketsByDay = new LinkedHashMap<>();
        for (CollectorMarketMetadata market : markets) {
            String dayKey = market.dateStr() != null ? market.dateStr() : "";
            marketsByDay.computeIfAbsent(dayKey, k -> new ArrayList<>()).add(market);
        }
        return marketsByDay;
    }

    private void validateDatasetCompletenessOrThrow(
            String sym,
            Timeframe timeframe,
            String startDate,
            String endDate) {
        DatasetValidationResult validation =
                datasetService.validateDatasetCompleteness(sym, timeframe, startDate, endDate);
        if (!validation.valid()) {
            Log.error(validation.errorMessage());
            throw new IllegalArgumentException(validation.errorMessage());
        }
    }

    private static String minDate(String a, String b) {
        return a.compareTo(b) <= 0 ? a : b;
    }

    private static String maxDate(String a, String b) {
        return a.compareTo(b) >= 0 ? a : b;
    }
}
