package cz.polymarket.bot.engine;

import cz.polymarket.bot.calculator.PerformanceMetrics;
import cz.polymarket.bot.collector.PolymarketLifecycleCoordinator;
import cz.polymarket.bot.connector.binance.BinanceStreamConnector;
import cz.polymarket.bot.connector.coinbase.CoinbaseStreamConnector;
import cz.polymarket.bot.connector.coinbase.CoinbaseStreamListener;
import cz.polymarket.bot.connector.kraken.KrakenStreamConnector;
import cz.polymarket.bot.connector.kraken.KrakenStreamListener;
import cz.polymarket.bot.connector.os.LinuxCpuAffinity;
import cz.polymarket.bot.connector.spot.SpotHistoryBackfillClient;
import cz.polymarket.bot.connector.polymarket.PolymarketClobClient;
import cz.polymarket.bot.connector.polymarket.PolymarketGammaClient;
import cz.polymarket.bot.connector.polymarket.PolymarketMarketInfo;
import cz.polymarket.bot.connector.polymarket.PolymarketPolyBoltClient;
import cz.polymarket.bot.connector.polymarket.auth.PolymarketCredentials;
import cz.polymarket.bot.connector.polymarket.auth.PolymarketSecretsResolver;
import cz.polymarket.bot.connector.polymarket.clob.ClobCancelResponse;
import cz.polymarket.bot.connector.polymarket.clob.ClobOpenOrder;
import cz.polymarket.bot.connector.polymarket.clob.PolymarketClobRestClient;
import cz.polymarket.bot.connector.polymarket.clob.PolymarketEip712Signer;
import cz.polymarket.bot.connector.polymarket.relayer.PolymarketRelayerClient;
import cz.polymarket.bot.connector.polymarket.stream.ClobBookSink;
import cz.polymarket.bot.connector.polymarket.stream.PolyBoltTick;
import cz.polymarket.bot.connector.polymarket.stream.PolymarketStreamParser;
import cz.polymarket.bot.connector.polymarket.stream.PolymarketUserOrderEvent;
import cz.polymarket.bot.connector.polymarket.stream.PolymarketUserTradeEvent;
import cz.polymarket.bot.connector.ws.ConnectionState;
import cz.polymarket.bot.connector.ws.MarketWebSocketRuntime;
import cz.polymarket.bot.connector.ws.RawWebSocketListener;
import cz.polymarket.bot.connector.ws.ReconnectingWebSocketStream;
import cz.polymarket.bot.connector.ws.StreamRedundancyStatus;
import cz.polymarket.bot.connector.ws.TimestampedFrame;
import cz.polymarket.bot.connector.ws.WebSocketStreamTelemetry;
import cz.polymarket.bot.domain.OrderBookQuote;
import cz.polymarket.bot.domain.PolymarketFeeSchedule;
import cz.polymarket.bot.domain.Timeframe;
import cz.polymarket.bot.domain.TradeRecord;
import cz.polymarket.bot.engine.LiveOrderExecutionManager.CompletedExecution;
import cz.polymarket.bot.engine.LiveOrderExecutionManager.LiveExecutionTask;
import cz.polymarket.bot.engine.LiveOrderExecutionManager.LiveMarketTelemetryContext;
import cz.polymarket.bot.engine.LiveOrderExecutionManager.LocalRestFill;
import cz.polymarket.bot.engine.clob.ClobWireProtocol.ClobWireUserOrderEvent;
import cz.polymarket.bot.engine.clob.ClobWireProtocol.ClobWireUserTradeEvent;
import cz.polymarket.bot.monitoring.CloudWatchEmfMetricsPublisher;
import cz.polymarket.bot.monitoring.CloudWatchEmfMetricsPublisher.AppMetricsInterval;
import cz.polymarket.bot.monitoring.EmfIntervalAccumulator;
import cz.polymarket.bot.monitoring.EmfIntervalAccumulator.InstanceMetricsSample;
import cz.polymarket.bot.monitoring.OrderLatencyCategory;
import cz.polymarket.bot.monitoring.OrderLatencySample;
import cz.polymarket.bot.monitoring.OrderLatencySource;
import cz.polymarket.bot.monitoring.OrderLatencyTracker;
import cz.polymarket.bot.monitoring.SystemNetworkTelemetryMonitor;
import cz.polymarket.bot.monitoring.SystemNetworkTelemetryMonitor.MonitoredThreadSpec;
import cz.polymarket.bot.monitoring.SystemNetworkTelemetryMonitor.SystemTelemetrySnapshot;
import cz.polymarket.bot.monitoring.TelemetryHistoryPoint;
import cz.polymarket.bot.monitoring.ThreadUtilizationTelemetry;
import cz.polymarket.bot.monitoring.WebSocketDisconnectEvent;
import cz.polymarket.bot.orderbook.PolymarketOrderBook;
import cz.polymarket.bot.state.RuntimeStateSnapshot;
import cz.polymarket.bot.state.RuntimeStateStore;
import cz.polymarket.bot.state.StrategyInstanceStateSnapshot;
import cz.polymarket.bot.state.TimeframeStateSnapshot;
import cz.polymarket.bot.storage.TradeHistoryRepository;
import cz.polymarket.bot.strategy.ExecutionReport;
import cz.polymarket.bot.strategy.OrderCommand;
import cz.polymarket.bot.strategy.StrategyParameterService;
import cz.polymarket.bot.strategy.StrategyParameterService.ConfiguredStrategy;
import cz.polymarket.bot.strategy.TradeDirection;
import cz.polymarket.bot.strategy.TradingStrategy;
import cz.polymarket.bot.stream.SpotTwapProcessor;
import cz.polymarket.bot.web.CancelResultDto;
import cz.polymarket.bot.web.RestartStatusDto;
import cz.polymarket.bot.web.RestartStatusDto.InstanceRestartStatusDto;
import cz.polymarket.bot.web.StrategyInstanceRequestDto;
import cz.polymarket.bot.web.StrategyInstanceStatusDto;
import cz.polymarket.bot.web.TelemetryDto;
import cz.polymarket.bot.web.TimeframeMarketStatusDto;
import io.quarkus.logging.Log;
import io.quarkus.scheduler.Scheduled;
import io.vertx.core.Vertx;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.EnumMap;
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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

/**
 * Unified multi-strategy, multi-timeframe ({@code 5m} + {@code 15m}) execution orchestrator supporting
 * concurrent isolated {@code LIVE} and {@code PAPER} strategy instances, dynamic Collector-Only mode
 * ({@code 0} active strategies), non-blocking HTTP/2 async CLOB dispatch on {@code CPU #3},
 * cooperative restart handshake ({@code WAITING_FOR_RESTART}), and startup CLOB reconciliation.
 */
@ApplicationScoped
public class StrategyTradingEngine {

    private static final long DEBUG_MESSAGE_LOG_INTERVAL = 100L;
    private static final int MAX_TRACKED_USER_TRADES = 1024;
    private static final int MAX_LOCAL_REST_FILLS = 64;
    private static final long REALTIME_CLOCK_WINDOW_MS = 3_600_000L;
    private static final long MARKET_PREFETCH_LOOKAHEAD_SEC = 60L;
    private static final long MAX_BOUNDARY_TWAP_OFFSET_MS = 10_000L;
    private static final double GAMMA_PRICE_TO_BEAT_WARN_DIFF_USD = 0.01;
    private static final long BOUNDARY_ROTATION_TIMER_OFFSET_MS = 50L;
    private static final long GAMMA_OUTCOME_CHECK_INITIAL_DELAY_MS = 45_000L;
    private static final long GAMMA_OUTCOME_CHECK_RETRY_DELAY_MS = 15_000L;
    private static final int GAMMA_OUTCOME_CHECK_MAX_ATTEMPTS = 20;
    private static final int MAX_TRACKED_GAMMA_OUTCOME_CHECKS = 256;
    private static final long CEX_LATENCY_LOG_INTERVAL_NS = 300_000_000_000L;
    private static final long EMF_PUBLISH_INTERVAL_NS = 60_000_000_000L;

    private final StrategyParameterService strategyParameterService;
    private final PolymarketSecretsResolver secretsResolver;
    private final PolymarketClobRestClient clobRestClient;
    private final PolymarketRelayerClient relayerClient;
    private final PolymarketGammaClient gammaClient;
    private final PolymarketClobClient clobWsClient;
    private final PolymarketPolyBoltClient polyBoltClient;
    private final BinanceStreamConnector binanceConnector;
    private final KrakenStreamConnector krakenConnector;
    private final CoinbaseStreamConnector coinbaseConnector;
    private final SpotHistoryBackfillClient spotHistoryBackfillClient;
    private final PolymarketLifecycleCoordinator polymarketLifecycleCoordinator;
    private final PolymarketStreamParser streamParser;
    private final SpotTwapProcessor spotStreamProcessor;
    private final TradeHistoryRepository tradeHistoryRepository;
    private final RuntimeStateStore stateStore;
    private final SystemNetworkTelemetryMonitor telemetryMonitor;
    private final CloudWatchEmfMetricsPublisher emfMetricsPublisher;
    private final OrderLatencyTracker latencyTracker;
    private final Vertx vertx;

    private final String symbol;
    private final boolean streamsEnabled;
    private final boolean spotWarmupEnabled;
    private final int spotWarmupMinutes;
    private final AtomicBoolean latencyProbeEnabled;
    private final AtomicBoolean spotWarmupCompleted = new AtomicBoolean(false);
    private final double defaultMakerFeeRate;
    private final long defaultMaxQuoteAgeMs;
    private final double defaultPaperCapital;
    private final long defaultPaperTakerClobLatencyMs;
    private final long defaultPaperMaxTakerClobLatencyMs;
    private final long defaultPaperMakerClobLatencyMs;
    private final long defaultPaperUserWsLatencyMs;
    private final ClobLatencyMode defaultPaperClobLatencyMode;
    private final HeuristicLatencyPreset defaultPaperClobLatencyPreset;
    private final long priceToBeatPollDelaySeconds;

    private final Object strategyLock = new Object();
    private final SharedLiveWalletGuard sharedLiveWalletGuard = new SharedLiveWalletGuard();
    private final Map<Timeframe, TimeframeMarketContext> timeframeContexts = new EnumMap<>(Timeframe.class);
    private final Map<String, ManagedStrategyInstance> instances = new LinkedHashMap<>();

    private record ClobLatencyFeedback(
            OrderLatencyCategory category,
            OrderLatencySource source,
            String timeframe,
            long timestampMs,
            long rttMs,
            long wsExtraLagMs,
            boolean timedOut) {
    }

    private final ConcurrentLinkedQueue<CompletedExecution> executionReportQueue = new ConcurrentLinkedQueue<>();
    private final ConcurrentLinkedQueue<ClobLatencyFeedback> clobLatencyFeedbackQueue = new ConcurrentLinkedQueue<>();
    private final ConcurrentLinkedQueue<Runnable> paperTimerTaskQueue = new ConcurrentLinkedQueue<>();
    private final LiveOrderExecutionManager liveOrderExecutionManager;

    private final AtomicBoolean workersRunning = new AtomicBoolean(false);
    private final AtomicBoolean probeUserStreamActive = new AtomicBoolean(false);
    private final AtomicBoolean balanceSyncRequested = new AtomicBoolean(false);
    private final AtomicBoolean balanceSyncInFlight = new AtomicBoolean(false);
    private final AtomicBoolean v2ApprovalsChecked = new AtomicBoolean(false);
    private final AtomicLong conflatedQuotesCount = new AtomicLong(0L);
    private final AtomicLong polyBoltMarketMsgCount = new AtomicLong(0L);
    private final AtomicLong clobMarketMsgCount = new AtomicLong(0L);
    private final AtomicLong debugPolyBoltBatchCounter = new AtomicLong(0L);
    private final AtomicLong debugClobBatchCounter = new AtomicLong(0L);

    private volatile boolean restartRequested = false;
    private volatile long restartRequestedAtMs = 0L;
    private volatile boolean polyBoltStartedByEngine = false;
    private volatile PolymarketCredentials credentials;
    private volatile PolymarketEip712Signer eip712Signer;
    private final Object heartbeatLock = new Object();
    private CompletableFuture<PolymarketClobRestClient.HeartbeatResult> heartbeatChain =
            CompletableFuture.completedFuture(null);
    private volatile String activeClobHeartbeatId = "";

    private volatile Thread clobUserWorkerThread;
    private volatile Thread marketStrategyThread;
    private volatile Thread telemetryMaintenanceThread;
    private final AtomicLong userWorkerBusyNs = new AtomicLong(0L);
    private final AtomicLong marketStrategyWorkerBusyNs = new AtomicLong(0L);

    private static final long STRANDED_REDEEM_STARTUP_LOOKBACK_SEC = 48L * 3_600L;
    private static final int STRANDED_GAMMA_SLUG_BATCH_SIZE = 50;
    private static final int MAX_REDEEMED_CONDITION_KEYS = 4_096;

    private static final int MAX_RECONCILED_GAMMA_KEYS = 512;

    private record PendingRedeemMember(
            ManagedStrategyInstance instance,
            long candleStartSec,
            double expectedPayoutUsd) {
    }

    private static final class PendingRedeemGroup {
        final String conditionId;
        final String yesAssetId;
        final String noAssetId;
        final List<PendingRedeemMember> members = new ArrayList<>();
        boolean completed = false;

        PendingRedeemGroup(String conditionId, String yesAssetId, String noAssetId, PendingRedeemMember firstMember) {
            this.conditionId = conditionId;
            this.yesAssetId = yesAssetId;
            this.noAssetId = noAssetId;
            this.members.add(firstMember);
        }
    }

    private final ConcurrentHashMap<String, PendingRedeemGroup> activeRedeemGroups = new ConcurrentHashMap<>();
    private final Set<String> redeemedConditionKeys = Collections.synchronizedSet(
            Collections.newSetFromMap(new LinkedHashMap<>(256, 0.75f, false) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
                    return size() > MAX_REDEEMED_CONDITION_KEYS;
                }
            }));
    private final Set<String> scheduledGammaOutcomeChecks = Collections.synchronizedSet(
            Collections.newSetFromMap(new LinkedHashMap<>(64, 0.75f, false) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
                    return size() > MAX_TRACKED_GAMMA_OUTCOME_CHECKS;
                }
            }));
    private record CachedGammaOutcome(
            TradeDirection outcome,
            PolymarketMarketInfo info) {
    }

    private final Map<String, CachedGammaOutcome> recentReconciledGammaOutcomes = Collections.synchronizedMap(
            new LinkedHashMap<>(64, 0.75f, false) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, CachedGammaOutcome> eldest) {
                    return size() > MAX_RECONCILED_GAMMA_KEYS;
                }
            });
    private final Map<String, Double> appliedUserTradeDeltas = new LinkedHashMap<>(128, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Double> eldest) {
            return size() > MAX_TRACKED_USER_TRADES;
        }
    };
    private final Deque<LocalRestFill> pendingWsLocalFills = new ArrayDeque<>(16);
    private final Map<String, Double> earlyWsTakerDeltas = new LinkedHashMap<>(32, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Double> eldest) {
            return size() > MAX_LOCAL_REST_FILLS;
        }
    };

    /**
     * Constructs the multi-strategy, multi-timeframe {@link StrategyTradingEngine}.
     */
    @Inject
    public StrategyTradingEngine(
            StrategyParameterService strategyParameterService,
            PolymarketSecretsResolver secretsResolver,
            PolymarketClobRestClient clobRestClient,
            PolymarketRelayerClient relayerClient,
            PolymarketGammaClient gammaClient,
            PolymarketClobClient clobWsClient,
            PolymarketPolyBoltClient polyBoltClient,
            BinanceStreamConnector binanceConnector,
            KrakenStreamConnector krakenConnector,
            CoinbaseStreamConnector coinbaseConnector,
            SpotHistoryBackfillClient spotHistoryBackfillClient,
            PolymarketLifecycleCoordinator polymarketLifecycleCoordinator,
            PolymarketStreamParser streamParser,
            SpotTwapProcessor spotStreamProcessor,
            TradeHistoryRepository tradeHistoryRepository,
            RuntimeStateStore stateStore,
            SystemNetworkTelemetryMonitor telemetryMonitor,
            CloudWatchEmfMetricsPublisher emfMetricsPublisher,
            OrderLatencyTracker latencyTracker,
            Vertx vertx,
            @ConfigProperty(name = "polymarket.trading.symbol", defaultValue = "BTCUSDT") String symbol,
            @ConfigProperty(name = "polymarket.trading.streams-enabled", defaultValue = "true") boolean streamsEnabled,
            @ConfigProperty(name = "polymarket.trading.spot-warmup-enabled", defaultValue = "true") boolean spotWarmupEnabled,
            @ConfigProperty(name = "polymarket.trading.spot-warmup-minutes", defaultValue = "15") int spotWarmupMinutes,
            @ConfigProperty(name = "polymarket.latency-probe.enabled", defaultValue = "true") boolean latencyProbeEnabled,
            @ConfigProperty(name = "polymarket.trading.maker-fee-rate", defaultValue = "0.0") double defaultMakerFeeRate,
            @ConfigProperty(name = "polymarket.trading.max-quote-age-ms", defaultValue = "0") long defaultMaxQuoteAgeMs,
            @ConfigProperty(name = "polymarket.paper.initial-capital", defaultValue = "10000.0") double defaultPaperCapital,
            @ConfigProperty(name = "polymarket.paper.taker-clob-latency-ms", defaultValue = "100") long defaultPaperTakerClobLatencyMs,
            @ConfigProperty(name = "polymarket.paper.max-taker-clob-latency-ms", defaultValue = "0") long defaultPaperMaxTakerClobLatencyMs,
            @ConfigProperty(name = "polymarket.paper.maker-clob-latency-ms", defaultValue = "25") long defaultPaperMakerClobLatencyMs,
            @ConfigProperty(name = "polymarket.paper.user-ws-latency-ms", defaultValue = "0") long defaultPaperUserWsLatencyMs,
            @ConfigProperty(name = "polymarket.paper.clob-latency-mode", defaultValue = "REPLAY_WITH_HEURISTIC_FALLBACK") String defaultPaperClobLatencyMode,
            @ConfigProperty(name = "polymarket.paper.clob-latency-preset", defaultValue = "EMPIRICAL") String defaultPaperClobLatencyPreset,
            @ConfigProperty(name = "polymarket.trading.price-to-beat-poll-delay-seconds", defaultValue = "15") long priceToBeatPollDelaySeconds) {
        if (strategyParameterService == null || secretsResolver == null || clobRestClient == null
                || relayerClient == null || gammaClient == null || clobWsClient == null || polyBoltClient == null
                || binanceConnector == null || krakenConnector == null || coinbaseConnector == null
                || spotHistoryBackfillClient == null || polymarketLifecycleCoordinator == null
                || streamParser == null || spotStreamProcessor == null || tradeHistoryRepository == null
                || stateStore == null || telemetryMonitor == null || emfMetricsPublisher == null || latencyTracker == null) {
            throw new IllegalArgumentException("StrategyTradingEngine dependencies cannot be null");
        }
        this.strategyParameterService = strategyParameterService;
        this.secretsResolver = secretsResolver;
        this.clobRestClient = clobRestClient;
        this.relayerClient = relayerClient;
        this.gammaClient = gammaClient;
        this.clobWsClient = clobWsClient;
        this.polyBoltClient = polyBoltClient;
        this.binanceConnector = binanceConnector;
        this.krakenConnector = krakenConnector;
        this.coinbaseConnector = coinbaseConnector;
        this.spotHistoryBackfillClient = spotHistoryBackfillClient;
        this.polymarketLifecycleCoordinator = polymarketLifecycleCoordinator;
        this.streamParser = streamParser;
        this.spotStreamProcessor = spotStreamProcessor;
        this.tradeHistoryRepository = tradeHistoryRepository;
        this.stateStore = stateStore;
        this.telemetryMonitor = telemetryMonitor;
        this.emfMetricsPublisher = emfMetricsPublisher;
        this.latencyTracker = latencyTracker;
        this.vertx = vertx;
        this.symbol = (symbol != null && !symbol.isBlank()) ? symbol.trim() : "BTCUSDT";
        this.streamsEnabled = streamsEnabled;
        this.spotWarmupEnabled = spotWarmupEnabled;
        this.spotWarmupMinutes = Math.max(0, spotWarmupMinutes);
        this.latencyProbeEnabled = new AtomicBoolean(latencyProbeEnabled);
        this.defaultMakerFeeRate = Double.isFinite(defaultMakerFeeRate) ? defaultMakerFeeRate : 0.0;
        this.defaultMaxQuoteAgeMs = Math.max(0L, defaultMaxQuoteAgeMs);
        this.defaultPaperCapital = (Double.isFinite(defaultPaperCapital) && defaultPaperCapital > 0.0)
                ? defaultPaperCapital : 10_000.0;
        if (defaultPaperTakerClobLatencyMs < 0L) {
            throw new IllegalArgumentException("defaultPaperTakerClobLatencyMs must be non-negative");
        }
        if (defaultPaperMaxTakerClobLatencyMs < 0L) {
            throw new IllegalArgumentException("defaultPaperMaxTakerClobLatencyMs must be non-negative");
        }
        if (defaultPaperMakerClobLatencyMs < 0L) {
            throw new IllegalArgumentException("defaultPaperMakerClobLatencyMs must be non-negative");
        }
        if (defaultPaperUserWsLatencyMs < 0L) {
            throw new IllegalArgumentException("defaultPaperUserWsLatencyMs must be non-negative");
        }
        this.defaultPaperTakerClobLatencyMs = defaultPaperTakerClobLatencyMs;
        this.defaultPaperMaxTakerClobLatencyMs = defaultPaperMaxTakerClobLatencyMs;
        this.defaultPaperMakerClobLatencyMs = defaultPaperMakerClobLatencyMs;
        this.defaultPaperUserWsLatencyMs = defaultPaperUserWsLatencyMs;
        this.defaultPaperClobLatencyMode = ClobLatencyMode.parseOrDefault(
                defaultPaperClobLatencyMode, ClobLatencyMode.REPLAY_WITH_HEURISTIC_FALLBACK);
        this.defaultPaperClobLatencyPreset = HeuristicLatencyPreset.parseOrDefault(
                defaultPaperClobLatencyPreset, HeuristicLatencyPreset.EMPIRICAL);
        this.priceToBeatPollDelaySeconds = Math.max(0L, priceToBeatPollDelaySeconds);

        for (Timeframe tf : Timeframe.values()) {
            timeframeContexts.put(tf, new TimeframeMarketContext(tf));
        }

        this.liveOrderExecutionManager = new LiveOrderExecutionManager(
                clobRestClient,
                () -> {
                    ensureSignerReady();
                    return credentials;
                },
                () -> {
                    ensureSignerReady();
                    return eip712Signer;
                },
                executionReportQueue,
                this::onAsyncExecutionQueued,
                this::recordLocalRestFill,
                latencyTracker
        );

        this.clobWsClient.setDisconnectListener(this::onStreamUnexpectedDisconnect);
        this.polyBoltClient.setDisconnectListener(this::onStreamUnexpectedDisconnect);
        this.binanceConnector.setDisconnectListener(this::onStreamUnexpectedDisconnect);
        this.krakenConnector.setDisconnectListener(this::onStreamUnexpectedDisconnect);
        this.coinbaseConnector.setDisconnectListener(this::onStreamUnexpectedDisconnect);
        this.latencyTracker.setFastLatencyListener(this::onFastClobLatencyObserved);
    }

    // -------------------------------------------------------------------------
    // Startup, State Snapshot Restoration & CLOB Reconciliation
    // -------------------------------------------------------------------------

    /**
     * Resolves Polymarket credentials via {@link PolymarketSecretsResolver} and initializes {@link PolymarketEip712Signer}.
     */
    public synchronized void initializeCredentialsAndSigner() {
        try {
            PolymarketCredentials resolved = secretsResolver.resolveCredentials();
            this.credentials = resolved;
            if (resolved.signerKeyHex() != null && !resolved.signerKeyHex().isBlank()) {
                this.eip712Signer = new PolymarketEip712Signer(resolved.signerKeyHex());
            }
            if (resolved.hasL2Credentials()) {
                polyBoltClient.configureCredentials(resolved.apiKey(), resolved.secret(), resolved.passphrase());
            }
        } catch (Exception e) {
            Log.fatalf("Fatal configuration error: failed to initialize Polymarket credentials: %s", e.getMessage());
            throw new IllegalStateException("Failed to resolve Polymarket credentials for live trading", e);
        }
    }

    /**
     * Restores all configured strategy instances and non-expired per-timeframe candle state from schema v2 snapshot.
     *
     * @param snapshot    loaded schema v2 snapshot
     * @param nowEpochSec current epoch seconds UTC
     */
    public synchronized void restoreStateSnapshot(RuntimeStateSnapshot snapshot, long nowEpochSec) {
        if (snapshot == null) {
            return;
        }
        synchronized (strategyLock) {
            for (ManagedStrategyInstance existing : instances.values()) {
                detachInstanceFromContextAndIndicators(existing);
            }
            instances.clear();
            sharedLiveWalletGuard.reset();

            // 1. Restore active non-expired timeframe contexts
            for (Timeframe tf : Timeframe.values()) {
                TimeframeMarketContext tfCtx = timeframeContexts.get(tf);
                TimeframeStateSnapshot savedTf = snapshot.timeframes().get(tf.getCode());
                if (savedTf == null) {
                    continue;
                }
                long currentStartSec = PolymarketMarketInfo.alignCycleStart(nowEpochSec, tfCtx.durationSeconds);
                long savedEndSec = savedTf.candleEndSec() > savedTf.candleStartSec()
                        ? savedTf.candleEndSec()
                        : (savedTf.candleStartSec() + tfCtx.durationSeconds);
                if (savedTf.candleStartSec() <= 0L
                        || savedTf.candleStartSec() != currentStartSec
                        || nowEpochSec >= savedEndSec) {
                    continue;
                }
                tfCtx.lastBoundaryTwapStartSec = savedTf.candleStartSec();
                tfCtx.lastBoundaryTwapPrice = savedTf.twapOpenPrice();
                tfCtx.lastBoundaryTwapOffsetMs = savedTf.twapOpenPrice() > 0.0 ? 0L : Long.MAX_VALUE;
                tfCtx.lastSpotPrice = savedTf.spotPrice();
                if (savedTf.twapOpenPrice() > 0.0 || !savedTf.upTokenId().isBlank()) {
                    String slug = PolymarketMarketInfo.buildMarketSlug(symbol, tf.getCode(), savedTf.candleStartSec());
                    PolymarketMarketInfo restoredMarket = new PolymarketMarketInfo(
                            slug, savedTf.conditionId(), savedTf.candleStartSec(), savedEndSec,
                            savedTf.upTokenId().isBlank() ? List.of() : List.of(savedTf.upTokenId(), savedTf.downTokenId()),
                            false, savedTf.twapOpenPrice(), null);
                    tfCtx.activeMarketInfo.set(restoredMarket);
                    tfCtx.rememberMarketInfo(restoredMarket);
                    tfCtx.liveOrderBook.setMarketTokenIds(savedTf.upTokenId(), savedTf.downTokenId());
                    tfCtx.clobBookSink.updateTokens(savedTf.upTokenId(), savedTf.downTokenId());
                }
            }

            // 2. Restore each configured strategy instance (saved mode always resumes RUNNING when != OFF)
            for (StrategyInstanceStateSnapshot savedInst : snapshot.instances()) {
                if (savedInst == null || savedInst.config() == null) {
                    continue;
                }
                try {
                    ManagedStrategyInstance inst = buildManagedInstance(savedInst.config());
                    inst.reconciliationWarning = savedInst.reconciliationWarning();
                    TimeframeMarketContext tfCtx = timeframeContexts.get(inst.config.timeframe());
                    TimeframeStateSnapshot savedTf = snapshot.timeframes().get(inst.config.timeframe().getCode());
                    boolean sameActiveCandle = savedTf != null
                            && tfCtx.lastBoundaryTwapStartSec > 0L
                            && savedInst.activeCandleStartSec() == tfCtx.lastBoundaryTwapStartSec;

                    double savedPendingTotal = savedInst.livePendingMergeUsd()
                            + savedInst.unmergedPairedPayoutUsd()
                            + savedInst.queuedSettlementUsd()
                            + savedInst.livePendingRedeemByCandle().values().stream().mapToDouble(Double::doubleValue).sum();
                    boolean hasInitializedLiveBalances = savedInst.cashBalanceUsd() > 0.0
                            || savedInst.realizedEquityUsd() > 0.0
                            || savedPendingTotal > 1e-6
                            || (savedInst.openPositions() != null && !savedInst.openPositions().isEmpty());
                    if (inst.config.mode() != StrategyMode.OFF && sameActiveCandle) {
                        double restoredBalance = inst.config.mode() == StrategyMode.LIVE
                                ? (hasInitializedLiveBalances ? Math.max(0.0, savedInst.cashBalanceUsd()) : inst.config.allocatedCapitalUsd())
                                : tradeHistoryRepository.getCurrentBalance(
                                        inst.config.instanceId(), inst.config.executionMode(), inst.config.allocatedCapitalUsd());
                        long candleEndSec = savedTf.candleEndSec() > savedTf.candleStartSec()
                                ? savedTf.candleEndSec()
                                : (savedTf.candleStartSec() + tfCtx.durationSeconds);
                        inst.coreEngine.restoreActiveCandleSnapshot(
                                savedTf.candleStartSec(),
                                candleEndSec,
                                savedTf.twapOpenPrice(),
                                savedTf.spotPrice(),
                                savedTf.candleStartSec() * 1_000L,
                                savedTf.candleStartSec() * 1_000L + 1_000L,
                                savedTf.upTokenId(),
                                savedTf.downTokenId(),
                                restoredBalance,
                                inst.config.mode() == StrategyMode.LIVE,
                                savedInst.openPositions()
                        );
                        updatePaperActiveCandleEndMs(inst, candleEndSec);
                        if (inst.config.mode() == StrategyMode.LIVE) {
                            if (savedInst.realizedEquityUsd() > 0.0) {
                                inst.coreEngine.restoreAccountBalances(restoredBalance, savedInst.realizedEquityUsd());
                            }
                            inst.coreEngine.restorePendingSettlements(
                                    savedInst.livePendingMergeUsd(),
                                    savedInst.livePendingRedeemByCandle(),
                                    savedInst.unmergedPairedPayoutUsd(),
                                    0.0,
                                    snapshot.savedAtEpochMs()
                            );
                        } else if (inst.config.mode() == StrategyMode.PAPER && savedInst.queuedSettlementUsd() > 1e-6) {
                            // TradeHistoryRepository.getCurrentBalance already reflects realizedEquityUsd (including queued proceeds),
                            // so deduct the queued portion from free cash before re-queuing to prevent double-credit on flush.
                            double effectiveQueued = Math.min(
                                    inst.coreEngine.getCashBalanceUsd(), savedInst.queuedSettlementUsd());
                            inst.coreEngine.restoreAccountBalances(
                                    Math.max(0.0, inst.coreEngine.getCashBalanceUsd() - effectiveQueued),
                                    inst.coreEngine.getRealizedEquityUsd()
                            );
                            inst.coreEngine.restorePendingSettlements(
                                    0.0, Map.of(), 0.0, effectiveQueued, snapshot.savedAtEpochMs());
                        }
                    } else if (inst.config.mode() == StrategyMode.LIVE) {
                        double betweenCandleEquity = savedInst.realizedEquityUsd() > 0.0
                                ? savedInst.realizedEquityUsd()
                                : (hasInitializedLiveBalances ? Math.max(0.0, savedInst.cashBalanceUsd()) : inst.config.allocatedCapitalUsd());
                        double restoredCash = (savedPendingTotal > 1e-6 && savedInst.cashBalanceUsd() >= 0.0)
                                ? savedInst.cashBalanceUsd()
                                : betweenCandleEquity;
                        inst.coreEngine.restoreAccountBalances(restoredCash, betweenCandleEquity);
                        inst.coreEngine.restorePendingSettlements(
                                savedInst.livePendingMergeUsd(),
                                savedInst.livePendingRedeemByCandle(),
                                savedInst.unmergedPairedPayoutUsd(),
                                0.0,
                                snapshot.savedAtEpochMs()
                        );
                    }
                    instances.put(inst.config.instanceId(), inst);
                    registerInstanceIntoContext(inst);
                } catch (Exception e) {
                    Log.errorf("Failed restoring persisted strategy instance %s: %s",
                            savedInst.config().instanceId(), e.getMessage());
                }
            }
        }
        Log.infof("Restored multi-strategy snapshot: totalInstances=%d, active=%d",
                instances.size(), countActiveInstances());
    }

    /**
     * Captures the current multi-strategy, multi-timeframe {@link RuntimeStateSnapshot} (schema v2).
     * Always persists each instance's configured {@link StrategyMode} ({@code LIVE}/{@code PAPER}/{@code OFF}),
     * never temporary cooperative-restart states such as {@code WAITING_FOR_RESTART}.
     *
     * @return immutable {@link RuntimeStateSnapshot}
     */
    public RuntimeStateSnapshot captureStateSnapshot() {
        synchronized (strategyLock) {
            Map<String, TimeframeStateSnapshot> tfMap = new LinkedHashMap<>();
            for (Timeframe tf : Timeframe.values()) {
                TimeframeMarketContext tfCtx = timeframeContexts.get(tf);
                PolymarketMarketInfo market = tfCtx.activeMarketInfo.get();
                long startSec = market != null ? market.startSec() : tfCtx.lastBoundaryTwapStartSec;
                long endSec = market != null ? market.endSec()
                        : (startSec > 0L ? startSec + tfCtx.durationSeconds : 0L);
                double twapOpen = (startSec > 0L && tfCtx.lastBoundaryTwapStartSec == startSec)
                        ? tfCtx.lastBoundaryTwapPrice
                        : 0.0;
                String upToken = market != null && market.yesTokenId() != null
                        ? market.yesTokenId() : tfCtx.liveOrderBook.getUpTokenId();
                String downToken = market != null && market.noTokenId() != null
                        ? market.noTokenId() : tfCtx.liveOrderBook.getDownTokenId();
                String conditionId = market != null && market.conditionId() != null ? market.conditionId() : "";
                tfMap.put(tf.getCode(), new TimeframeStateSnapshot(
                        tf.getCode(),
                        startSec,
                        endSec,
                        twapOpen,
                        tfCtx.lastSpotPrice,
                        upToken,
                        downToken,
                        conditionId
                ));
            }

            List<StrategyInstanceStateSnapshot> instSnapshots = new ArrayList<>(instances.size());
            for (ManagedStrategyInstance inst : instances.values()) {
                instSnapshots.add(new StrategyInstanceStateSnapshot(
                        inst.config,
                        inst.coreEngine.getCashBalanceUsd(),
                        inst.coreEngine.getRealizedEquityUsd(),
                        inst.coreEngine.getActiveCandleStartSec(),
                        List.copyOf(inst.coreEngine.getOpenPositions()),
                        inst.reconciliationWarning,
                        inst.coreEngine.getLivePendingMergeUsd(),
                        inst.coreEngine.getLivePendingRedeemByCandleSnapshot(),
                        inst.coreEngine.getUnmergedPairedPayoutUsd(),
                        inst.coreEngine.getQueuedSettlementUsd()
                ));
            }
            return new RuntimeStateSnapshot(
                    RuntimeStateSnapshot.CURRENT_SCHEMA_VERSION,
                    symbol,
                    System.currentTimeMillis(),
                    tfMap,
                    instSnapshots
            );
        }
    }

    /**
     * Initializes workers, streams, and startup CLOB reconciliation at application startup.
     * Starts cleanly in Collector-Only mode when zero active strategy instances exist.
     *
     * @param nowEpochSec current epoch timestamp in seconds
     */
    public synchronized void startConfiguredInstances(long nowEpochSec) {
        if (hasAnyLiveInstance()) {
            initializeCredentialsAndSigner();
            if (streamsEnabled) {
                reconcileLiveStateOnStartup();
            }
        } else if (latencyProbeEnabled.get() && streamsEnabled) {
            tryInitializeCredentialsForProbes();
        }
        reconcileWorkersAndStreams(nowEpochSec);
        if (hasAnyLiveInstance() && streamsEnabled && relayerClient.isConfigured()) {
            launchStartupStrandedTokenSweepAsync(nowEpochSec);
        }
        Log.infof("Initialized StrategyTradingEngine (symbol=%s, totalInstances=%d, active=%d, live=%d, paper=%d)",
                symbol, instances.size(), countActiveInstances(), countLiveInstances(), countPaperInstances());
    }

    private void tryInitializeCredentialsForProbes() {
        try {
            PolymarketCredentials resolved = secretsResolver.resolveCredentials();
            this.credentials = resolved;
            if (resolved.signerKeyHex() != null && !resolved.signerKeyHex().isBlank()) {
                this.eip712Signer = new PolymarketEip712Signer(resolved.signerKeyHex());
            }
        } catch (Exception e) {
            Log.debugf("Latency probe credentials unavailable (running without authenticated probes): %s", e.getMessage());
        }
    }

    /**
     * Synchronizes CLOB state before enabling {@code LIVE} order submission:
     * cancels any orphaned resting exchange orders via {@code DELETE /orders}, refreshes shared USDC wallet balance,
     * and validates on-chain conditional token shares against restored {@code LIVE} open positions (fail-safing
     * mismatched {@code LIVE} instances to {@code OFF} with an explicit reconciliation warning).
     */
    public synchronized void reconcileLiveStateOnStartup() {
        if (!hasAnyLiveInstance()) {
            return;
        }
        ensureSignerReady();
        // Temporarily pause LIVE submission during startup reconciliation
        synchronized (strategyLock) {
            for (ManagedStrategyInstance inst : instances.values()) {
                if (inst.config.mode() == StrategyMode.LIVE) {
                    inst.coreEngine.setTradingEnabled(false);
                }
            }
        }

        try {
            // 1. Sync shared USDC wallet balance
            double freeUsd = clobRestClient.getCollateralBalanceUsd();
            sharedLiveWalletGuard.syncWalletBalanceUsd(freeUsd);

            // 2. Cancel any orphaned resting CLOB orders from prior runs via batch DELETE /orders
            List<ClobOpenOrder> clobOrders = clobRestClient.getOpenOrders();
            if (clobOrders != null && !clobOrders.isEmpty()) {
                List<String> orphanIds = new ArrayList<>(clobOrders.size());
                for (ClobOpenOrder o : clobOrders) {
                    if (o != null && o.orderId() != null && !o.orderId().isBlank()) {
                        orphanIds.add(o.orderId());
                    }
                }
                if (!orphanIds.isEmpty()) {
                    Log.warnf("Startup CLOB reconciliation cancelling %d orphaned resting order(s) via DELETE /orders",
                            orphanIds.size());
                    clobRestClient.cancelOrders(orphanIds);
                }
            }

            // 3. Verify expected conditional token balances per asset ID against CLOB
            Map<String, Double> expectedByToken = new LinkedHashMap<>();
            Map<String, List<ManagedStrategyInstance>> ownersByToken = new LinkedHashMap<>();
            synchronized (strategyLock) {
                for (ManagedStrategyInstance inst : instances.values()) {
                    if (inst.config.mode() != StrategyMode.LIVE) {
                        continue;
                    }
                    for (Position pos : inst.coreEngine.getOpenPositions()) {
                        if (pos.shares() > 1e-6 && !pos.clobTokenId().isBlank()) {
                            expectedByToken.merge(pos.clobTokenId(), pos.shares(), Double::sum);
                            ownersByToken.computeIfAbsent(pos.clobTokenId(), k -> new ArrayList<>()).add(inst);
                        }
                    }
                }
            }

            for (Map.Entry<String, Double> entry : expectedByToken.entrySet()) {
                String tokenId = entry.getKey();
                double expectedShares = entry.getValue();
                long microShares = clobRestClient.getConditionalTokenBalanceMicroShares(tokenId);
                double onChainShares = microShares / 1_000_000.0;
                if (onChainShares + 0.01 < expectedShares) {
                    String warning = String.format(Locale.ROOT,
                            "Startup CLOB reconciliation mismatch on token %s: expected %.2f shares, CLOB reports %.2f shares — fail-safed LIVE instance to OFF",
                            tokenId, expectedShares, onChainShares);
                    Log.error(warning);
                    synchronized (strategyLock) {
                        for (ManagedStrategyInstance affected : ownersByToken.getOrDefault(tokenId, List.of())) {
                            disableInstanceFailSafeLocked(affected, warning);
                        }
                    }
                }
            }
        } catch (Exception e) {
            Log.errorf("Startup CLOB reconciliation encountered an error: %s", e.getMessage());
        } finally {
            synchronized (strategyLock) {
                for (ManagedStrategyInstance inst : instances.values()) {
                    if (inst.config.mode() == StrategyMode.LIVE && inst.runtimeState == StrategyRuntimeState.RUNNING) {
                        inst.coreEngine.setTradingEnabled(true);
                    }
                }
            }
        }
    }

    // -------------------------------------------------------------------------
    // Dynamic Multi-Strategy CRUD, Mode Switching & Order Cancellation
    // -------------------------------------------------------------------------

    /**
     * Creates and registers a new strategy instance, persisting state and starting workers/streams if active.
     *
     * @param req instance creation request
     * @return created {@link StrategyInstanceStatusDto}
     */
    public synchronized StrategyInstanceStatusDto createInstance(StrategyInstanceRequestDto req) {
        if (req == null) {
            throw new IllegalArgumentException("Request body cannot be null");
        }
        String instanceId = (req.instanceId() != null && !req.instanceId().isBlank())
                ? req.instanceId().trim()
                : generateInstanceId(req.strategyName(), req.timeframe());
        if (instances.containsKey(instanceId)) {
            throw new IllegalArgumentException("Strategy instance '" + instanceId + "' already exists");
        }
        StrategyInstanceConfig config = buildValidatedConfigForCreate(instanceId, req);
        ManagedStrategyInstance inst = buildManagedInstance(config);

        if (config.mode() == StrategyMode.LIVE) {
            initializeCredentialsAndSigner();
            if (streamsEnabled) {
                syncAccountBalanceFromClob();
            }
        }

        long nowEpochSec = Instant.now().getEpochSecond();
        synchronized (strategyLock) {
            instances.put(config.instanceId(), inst);
            seedInstanceFromActiveContextLocked(inst);
            registerInstanceIntoContext(inst);
        }
        reconcileWorkersAndStreams(nowEpochSec);
        stateStore.save(captureStateSnapshot());
        return toInstanceStatusDto(inst);
    }

    /**
     * Updates configuration/parameters/timeframe of an existing strategy instance.
     * The instance must currently be in {@code OFF} mode.
     *
     * @param instanceId existing instance ID
     * @param req        updated settings
     * @return updated {@link StrategyInstanceStatusDto}
     */
    public synchronized StrategyInstanceStatusDto updateInstance(String instanceId, StrategyInstanceRequestDto req) {
        if (req == null) {
            throw new IllegalArgumentException("Request body cannot be null");
        }
        ManagedStrategyInstance existing = requireInstance(instanceId);
        if (existing.config.mode() != StrategyMode.OFF) {
            throw new IllegalStateException(
                    "Instance '" + instanceId + "' must be switched to OFF before editing configuration or parameters");
        }
        StrategyInstanceConfig newConfig = buildValidatedConfigForUpdate(existing.config, req);
        ManagedStrategyInstance rebuilt = buildManagedInstance(newConfig);
        if (newConfig.mode() == StrategyMode.LIVE) {
            initializeCredentialsAndSigner();
            if (streamsEnabled) {
                syncAccountBalanceFromClob();
            }
        }

        long nowEpochSec = Instant.now().getEpochSecond();
        synchronized (strategyLock) {
            detachInstanceFromContextAndIndicators(existing);
            instances.put(newConfig.instanceId(), rebuilt);
            seedInstanceFromActiveContextLocked(rebuilt);
            registerInstanceIntoContext(rebuilt);
        }
        reconcileWorkersAndStreams(nowEpochSec);
        stateStore.save(captureStateSnapshot());
        return toInstanceStatusDto(rebuilt);
    }

    /**
     * Deletes a stopped ({@code OFF}) strategy instance and cleans up its isolated trade history directory.
     *
     * @param instanceId instance ID to delete
     */
    public synchronized void deleteInstance(String instanceId) {
        ManagedStrategyInstance existing = requireInstance(instanceId);
        if (existing.config.mode() != StrategyMode.OFF) {
            throw new IllegalStateException("Instance '" + instanceId + "' must be switched to OFF before deletion");
        }
        synchronized (strategyLock) {
            detachInstanceFromContextAndIndicators(existing);
            instances.remove(existing.config.instanceId());
            sharedLiveWalletGuard.releaseAllForInstance(existing.config.instanceId());
        }
        tradeHistoryRepository.deleteStore(existing.config.instanceId(), existing.config.executionMode());
        reconcileWorkersAndStreams(Instant.now().getEpochSecond());
        stateStore.save(captureStateSnapshot());
    }

    /**
     * Switches a single strategy instance between {@code LIVE}, {@code PAPER}, and {@code OFF}.
     * Switching out of {@code LIVE} or {@code PAPER} immediately cancels ONLY that instance's orders
     * without disturbing any sibling strategies.
     *
     * @param instanceId  instance ID
     * @param targetMode  target {@link StrategyMode}
     * @param nowEpochSec current epoch seconds UTC
     * @return updated {@link StrategyInstanceStatusDto}
     */
    public synchronized StrategyInstanceStatusDto switchInstanceMode(
            String instanceId, StrategyMode targetMode, long nowEpochSec) {
        if (targetMode == null) {
            throw new IllegalArgumentException("targetMode cannot be null");
        }
        ManagedStrategyInstance existing = requireInstance(instanceId);
        if (targetMode != StrategyMode.OFF && targetMode != existing.config.executionMode()) {
            throw new IllegalStateException("Cannot switch " + existing.config.executionMode()
                    + " instance '" + existing.config.instanceId()
                    + "' to " + targetMode + "; executionMode is immutable");
        }
        StrategyMode previousMode = existing.config.mode();
        if (previousMode == targetMode) {
            if (targetMode != StrategyMode.OFF && existing.runtimeState == StrategyRuntimeState.STOPPED) {
                synchronized (strategyLock) {
                    existing.runtimeState = StrategyRuntimeState.RUNNING;
                    existing.coreEngine.setTradingEnabled(true);
                }
            }
            reconcileWorkersAndStreams(nowEpochSec);
            return toInstanceStatusDto(existing);
        }

        if (previousMode != StrategyMode.OFF) {
            cancelInstanceOrdersInternal(existing, "mode switch to " + targetMode);
        }

        StrategyInstanceConfig nextConfig = existing.config.withMode(targetMode);
        if (targetMode == StrategyMode.LIVE) {
            initializeCredentialsAndSigner();
            if (streamsEnabled) {
                syncAccountBalanceFromClob();
            }
        }

        ManagedStrategyInstance rebuilt = buildManagedInstance(nextConfig);
        synchronized (strategyLock) {
            detachInstanceFromContextAndIndicators(existing);
            sharedLiveWalletGuard.releaseAllForInstance(existing.config.instanceId());
            instances.put(nextConfig.instanceId(), rebuilt);
            if (targetMode != StrategyMode.OFF) {
                seedInstanceFromActiveContextLocked(rebuilt);
            }
            registerInstanceIntoContext(rebuilt);
        }

        reconcileWorkersAndStreams(nowEpochSec);
        stateStore.save(captureStateSnapshot());
        return toInstanceStatusDto(rebuilt);
    }

    /**
     * Cancels all active orders belonging strictly to {@code instanceId} (using {@code DELETE /orders} in {@code LIVE}).
     *
     * @param instanceId strategy instance identifier
     * @return {@link CancelResultDto}
     */
    public synchronized CancelResultDto cancelInstanceOrders(String instanceId) {
        ManagedStrategyInstance inst = requireInstance(instanceId);
        int count = cancelInstanceOrdersInternal(inst, "REST /api/strategies/" + instanceId + "/cancel-all");
        return new CancelResultDto(
                "INSTANCE",
                inst.config.instanceId(),
                count,
                "Cancelled " + count + " open order(s) for instance " + inst.config.instanceId()
        );
    }

    /**
     * Cancels a single order belonging to {@code instanceId}.
     *
     * @param instanceId    strategy instance identifier
     * @param clientOrderId client order ID
     * @return {@link CancelResultDto}
     */
    public synchronized CancelResultDto cancelInstanceOrder(String instanceId, String clientOrderId) {
        if (clientOrderId == null || clientOrderId.isBlank()) {
            throw new IllegalArgumentException("clientOrderId cannot be blank");
        }
        ManagedStrategyInstance inst = requireInstance(instanceId);
        boolean found;
        synchronized (strategyLock) {
            found = inst.coreEngine.getOpenOrders().stream()
                    .anyMatch(o -> clientOrderId.equals(o.clientOrderId()));
            inst.coreEngine.cancelOrder(clientOrderId);
        }
        return new CancelResultDto(
                "ORDER",
                inst.config.instanceId(),
                found ? 1 : 0,
                "Requested cancel for order " + clientOrderId + " on instance " + inst.config.instanceId()
        );
    }

    /**
     * Global emergency cancel across ALL active {@code LIVE} and {@code PAPER} strategy instances,
     * invoking Polymarket {@code DELETE /cancel-all} and clearing all {@code PAPER} resting books.
     *
     * @return {@link CancelResultDto}
     */
    public synchronized CancelResultDto cancelAllGlobalOrders() {
        int localCount = 0;
        boolean hasLiveOrCreds = hasAnyLiveInstance() || (credentials != null && credentials.hasL2Credentials());
        synchronized (strategyLock) {
            for (ManagedStrategyInstance inst : instances.values()) {
                localCount += inst.coreEngine.getOpenOrders().size();
                if (inst.config.mode() == StrategyMode.PAPER) {
                    inst.coreEngine.cancelAllOrders();
                    if (inst.paperExecutionEngine != null) {
                        inst.paperExecutionEngine.clearAllRestingOrders();
                    }
                } else if (inst.config.mode() == StrategyMode.LIVE) {
                    inst.coreEngine.cancelAllOrders();
                }
            }
        }
        if (hasLiveOrCreds) {
            liveOrderExecutionManager.enqueueCancelAllGlobal(
                    new LiveExecutionTask.CancelAllGlobalOrdersTask(System.currentTimeMillis()));
        }
        Log.warnf("Executed GLOBAL cancelAllOrders across %d instance(s), localOpenOrders=%d",
                instances.size(), localCount);
        return new CancelResultDto(
                "GLOBAL",
                null,
                localCount,
                "Triggered global DELETE /cancel-all and cleared all active PAPER/LIVE orders"
        );
    }

    /**
     * Resets simulated account state and optionally persisted trade history for a {@code PAPER} strategy instance.
     * Rejects {@code LIVE} instances because local reset cannot close real on-chain ERC-1155 positions.
     *
     * @param instanceId   strategy instance identifier
     * @param resetHistory {@code true} to wipe persisted {@code trades.jsonl.zst} under {@code paper/}
     * @return updated {@link StrategyInstanceStatusDto}
     * @throws IllegalStateException if the target instance has {@code executionMode == LIVE}
     */
    public synchronized StrategyInstanceStatusDto resetInstance(String instanceId, boolean resetHistory) {
        ManagedStrategyInstance inst = requireInstance(instanceId);
        if (inst.config.executionMode() != StrategyMode.PAPER) {
            throw new IllegalStateException("Reset is only supported for PAPER instances; LIVE instance '"
                    + inst.config.instanceId() + "' manages real on-chain positions");
        }
        cancelInstanceOrdersInternal(inst, "instance reset");
        if (resetHistory) {
            tradeHistoryRepository.reset(
                    inst.config.instanceId(), inst.config.executionMode(), inst.config.allocatedCapitalUsd());
        }
        synchronized (strategyLock) {
            double resetBal = inst.config.mode() == StrategyMode.PAPER
                    ? tradeHistoryRepository.getCurrentBalance(
                            inst.config.instanceId(), inst.config.executionMode(), inst.config.allocatedCapitalUsd())
                    : 0.0;
            if (inst.paperExecutionEngine != null) {
                inst.paperExecutionEngine.clearAllRestingOrders();
            }
            inst.reconciliationWarning = "";
            inst.lastError = "";
            inst.coreEngine.resetAccountState(resetBal, true, false);
            seedInstanceFromActiveContextLocked(inst);
        }
        stateStore.save(captureStateSnapshot());
        return toInstanceStatusDto(inst);
    }

    // -------------------------------------------------------------------------
    // Cooperative Restart Protocol (WAITING_FOR_RESTART)
    // -------------------------------------------------------------------------

    /**
     * Initiates cooperative restart handshake: signals all {@code RUNNING} strategies via
     * {@link TradingStrategy#onShutdownRequested()} and begins draining safe instances into
     * {@link StrategyRuntimeState#WAITING_FOR_RESTART}.
     *
     * @return current {@link RestartStatusDto}
     */
    public synchronized RestartStatusDto prepareRestart() {
        if (!this.restartRequested) {
            this.restartRequested = true;
            this.restartRequestedAtMs = System.currentTimeMillis();
            Log.info("Cooperative restart requested: signaling all active strategies to wind down safely...");
        }
        synchronized (strategyLock) {
            for (ManagedStrategyInstance inst : instances.values()) {
                if (inst.config.mode() != StrategyMode.OFF && inst.runtimeState == StrategyRuntimeState.RUNNING) {
                    try {
                        inst.strategy.onShutdownRequested();
                    } catch (Throwable t) {
                        inst.lastError = t.getMessage() != null ? t.getMessage() : t.getClass().getSimpleName();
                        Log.warnf("Strategy %s threw during onShutdownRequested(): %s", inst.config.instanceId(), t.getMessage());
                    }
                    inst.runtimeState = StrategyRuntimeState.STOPPING_FOR_RESTART;
                }
            }
            evaluateCooperativeRestartTransitionsLocked();
        }
        stateStore.save(captureStateSnapshot());
        return getRestartStatus();
    }

    /**
     * Evaluates and returns current cooperative restart readiness across all managed instances.
     *
     * @return {@link RestartStatusDto}
     */
    public RestartStatusDto getRestartStatus() {
        boolean transitioned = false;
        if (restartRequested) {
            synchronized (strategyLock) {
                transitioned = evaluateCooperativeRestartTransitionsLocked();
            }
            if (transitioned) {
                stateStore.save(captureStateSnapshot());
            }
        }
        synchronized (strategyLock) {
            boolean allSafeWaiting = true;
            int totalOpenOrders = 0;
            List<InstanceRestartStatusDto> list = new ArrayList<>(instances.size());
            for (ManagedStrategyInstance inst : instances.values()) {
                int openOrders = inst.coreEngine.getOpenOrders().size();
                int openPositions = inst.coreEngine.getOpenPositions().size();
                totalOpenOrders += openOrders;
                boolean safe = true;
                if (inst.config.mode() != StrategyMode.OFF) {
                    try {
                        safe = inst.strategy.isSafeToRestart();
                    } catch (Throwable t) {
                        safe = false;
                    }
                    if (inst.runtimeState != StrategyRuntimeState.WAITING_FOR_RESTART) {
                        allSafeWaiting = false;
                    }
                }
                list.add(new InstanceRestartStatusDto(
                        inst.config.instanceId(),
                        inst.config.label(),
                        inst.config.strategyName(),
                        inst.config.timeframe().getCode(),
                        inst.config.mode(),
                        inst.runtimeState,
                        openOrders,
                        openPositions,
                        safe
                ));
            }
            int inFlight = liveOrderExecutionManager.getInFlightHttpCount();
            boolean ready = restartRequested && allSafeWaiting && totalOpenOrders == 0 && inFlight == 0;
            return new RestartStatusDto(
                    restartRequested,
                    ready,
                    restartRequestedAtMs,
                    inFlight,
                    totalOpenOrders,
                    Collections.unmodifiableList(list)
            );
        }
    }

    /**
     * Aborts an active cooperative restart handshake and resumes any paused instances cleanly.
     *
     * @return updated {@link RestartStatusDto}
     */
    public synchronized RestartStatusDto cancelRestart() {
        this.restartRequested = false;
        this.restartRequestedAtMs = 0L;
        synchronized (strategyLock) {
            for (ManagedStrategyInstance inst : instances.values()) {
                if (inst.config.mode() != StrategyMode.OFF
                        && (inst.runtimeState == StrategyRuntimeState.STOPPING_FOR_RESTART
                        || inst.runtimeState == StrategyRuntimeState.WAITING_FOR_RESTART)) {
                    try {
                        inst.strategy.onShutdownCancelled();
                    } catch (Throwable t) {
                        Log.warnf("Strategy %s threw during onShutdownCancelled(): %s", inst.config.instanceId(), t.getMessage());
                    }
                    inst.coreEngine.setTradingEnabled(true);
                    inst.runtimeState = StrategyRuntimeState.RUNNING;
                    TimeframeMarketContext tfCtx = timeframeContexts.get(inst.config.timeframe());
                    PolymarketMarketInfo market = tfCtx.activeMarketInfo.get();
                    long contextStartSec = market != null ? market.startSec() : tfCtx.lastBoundaryTwapStartSec;
                    long instStartSec = inst.coreEngine.getActiveCandleStartSec();
                    if (instStartSec < contextStartSec
                            || (contextStartSec > 0L && instStartSec == contextStartSec
                                && inst.coreEngine.getTwapOpenPrice() <= 0.0)) {
                        seedInstanceFromActiveContextLocked(inst);
                    } else if (instStartSec > 0L
                            && tfCtx.lastBoundaryTwapStartSec == instStartSec
                            && tfCtx.gammaPriceToBeatVerifiedStartSec == instStartSec
                            && tfCtx.lastBoundaryTwapPrice > 0.0
                            && Math.abs(inst.coreEngine.getTwapOpenPrice() - tfCtx.lastBoundaryTwapPrice) > 1e-9) {
                        inst.coreEngine.applyAuthoritativeTargetPrice(
                                instStartSec,
                                tfCtx.lastBoundaryTwapPrice,
                                computeContextDeliveryMs(tfCtx, instStartSec));
                    }
                }
            }
        }
        Log.info("Cooperative restart cancelled: resumed all previously active strategies");
        stateStore.save(captureStateSnapshot());
        return getRestartStatus();
    }

    private boolean evaluateCooperativeRestartTransitionsLocked() {
        if (!restartRequested) {
            return false;
        }
        boolean anyChanged = false;
        for (ManagedStrategyInstance inst : instances.values()) {
            if (inst.config.mode() == StrategyMode.OFF || inst.runtimeState != StrategyRuntimeState.STOPPING_FOR_RESTART) {
                continue;
            }
            boolean safe = false;
            try {
                safe = inst.strategy.isSafeToRestart();
            } catch (Throwable t) {
                inst.lastError = t.getMessage() != null ? t.getMessage() : t.getClass().getSimpleName();
                Log.warnf("Strategy %s isSafeToRestart() threw: %s", inst.config.instanceId(), t.getMessage());
            }
            if (!safe) {
                continue;
            }
            if (inst.coreEngine.hasOpenOrders()) {
                inst.coreEngine.cancelAllOrders();
                continue;
            }
            if (inst.config.mode() == StrategyMode.LIVE && inst.coreEngine.getPendingSettlementUsd() > 1e-6) {
                continue;
            }
            inst.coreEngine.setTradingEnabled(false);
            inst.runtimeState = StrategyRuntimeState.WAITING_FOR_RESTART;
            anyChanged = true;
            Log.infof("Strategy instance '%s' reported safe-to-restart -> transitioned to WAITING_FOR_RESTART",
                    inst.config.instanceId());
        }
        return anyChanged;
    }

    // -------------------------------------------------------------------------
    // Dynamic Worker Threads & Stream Orchestration
    // -------------------------------------------------------------------------

    /**
     * Synchronizes worker threads and exchange WebSocket feeds with the current active strategy set.
     *
     * @param nowEpochSec current epoch timestamp in seconds
     */
    public synchronized void reconcileWorkersAndStreams(long nowEpochSec) {
        if (!streamsEnabled) {
            reconcileWorkerThreadsOnly(hasAnyLiveInstance());
            return;
        }
        boolean anyActive = countActiveInstances() > 0;
        boolean anyLive = hasAnyLiveInstance();
        boolean probeActive = latencyProbeEnabled.get();
        boolean userStreamNeeded = anyLive || (probeActive && hasProbeCredentials());

        if (!anyActive) {
            stopStrategyStreams();
            if (userStreamNeeded) {
                probeUserStreamActive.set(true);
                ensureLiveUserWorkerAndStreamRunning();
            }
            return;
        }

        if (workersRunning.compareAndSet(false, true)) {
            runSpotWarmupBackfillIfNeeded(nowEpochSec);
            Thread stratThread = Thread.ofPlatform()
                    .daemon(true)
                    .priority(Thread.MAX_PRIORITY)
                    .name("market-strategy-worker")
                    .unstarted(this::marketStrategyWorkerLoop);
            Thread maintThread = Thread.ofPlatform()
                    .daemon(true)
                    .priority(Thread.MIN_PRIORITY)
                    .name("telemetry-maintenance-worker")
                    .unstarted(this::telemetryMaintenanceLoop);
            this.marketStrategyThread = stratThread;
            this.telemetryMaintenanceThread = maintThread;
            stratThread.start();
            maintThread.start();

            if (polyBoltClient.isEnabled()) {
                polyBoltClient.attachStrategyConsumer(new RawWebSocketListener() {
                    @Override
                    public void onMessage(String rawJson, long recvTs) {
                        onRawPolyBoltFrame(rawJson, recvTs);
                    }

                    @Override
                    public void onMessageBytes(TimestampedFrame frame) {
                        if (frame != null) {
                            onRawPolyBoltFrame(frame.rawText(), frame.recvTs());
                        }
                    }
                }, this.marketStrategyThread);

                if (!polyBoltClient.isStreamsActive() && polyBoltClient.hasCredentials()) {
                    polyBoltClient.startCollectorStreams(symbol, null, null);
                    this.polyBoltStartedByEngine = true;
                }
            }

            binanceConnector.startSpotAggTradesBatch(symbol, this::onRawBinanceFrameBatch, this.marketStrategyThread);
            krakenConnector.start(symbol, true, new KrakenStreamListener() {
                @Override
                public void onStreamMessage(String normSymbol, String rawJson, long recvTimestampMs) {
                    onRawKrakenFrame(normSymbol, rawJson, recvTimestampMs);
                }

                @Override
                public void onStreamFrame(String normSymbol, byte[] rawUtf8Bytes, long recvTimestampMs) {
                    onRawKrakenFrameBytes(normSymbol, rawUtf8Bytes, recvTimestampMs);
                }
            }, this.marketStrategyThread);
            coinbaseConnector.start(symbol, new CoinbaseStreamListener() {
                @Override
                public void onStreamMessage(String normSymbol, String rawJson, long recvTimestampMs) {
                    onRawCoinbaseFrame(normSymbol, rawJson, recvTimestampMs);
                }

                @Override
                public void onStreamFrame(String normSymbol, byte[] rawUtf8Bytes, long recvTimestampMs) {
                    onRawCoinbaseFrameBytes(normSymbol, rawUtf8Bytes, recvTimestampMs);
                }
            }, this.marketStrategyThread);
        }

        if (anyLive) {
            liveOrderExecutionManager.start();
        } else {
            liveOrderExecutionManager.stop();
        }
        if (userStreamNeeded) {
            probeUserStreamActive.set(probeActive && hasProbeCredentials());
            ensureLiveUserWorkerAndStreamRunning();
        } else {
            probeUserStreamActive.set(false);
            stopLiveUserWorkerAndStream();
        }

        // Dynamically manage per-timeframe CLOB dual Active-Active streams
        for (Timeframe tf : Timeframe.values()) {
            TimeframeMarketContext tfCtx = timeframeContexts.get(tf);
            if (!tfCtx.activeInstances.isEmpty()) {
                discoverAndRotateMarket(tfCtx, nowEpochSec, false);
            } else {
                cancelBoundaryRotationTimer(tfCtx);
                if (tfCtx.subscribedMarketSlug != null) {
                    clobWsClient.closeMarketStream(tfCtx.subscribedMarketSlug);
                    tfCtx.subscribedMarketSlug = null;
                    tfCtx.publishedProbeState = null;
                }
            }
        }
    }

    private void runSpotWarmupBackfillIfNeeded(long nowEpochSec) {
        if (!streamsEnabled || !spotWarmupEnabled || spotWarmupMinutes <= 0) {
            return;
        }
        if (!spotWarmupCompleted.compareAndSet(false, true)) {
            return;
        }
        long nowMs = nowEpochSec > 0L
                ? Math.max(nowEpochSec * 1_000L, System.currentTimeMillis())
                : System.currentTimeMillis();
        long startMs = nowMs - (spotWarmupMinutes * 60_000L);
        try {
            List<SpotHistoryBackfillClient.HistoricalSpotTrade> trades =
                    spotHistoryBackfillClient.fetchRecentTrades(symbol, startMs, nowMs);
            if (trades.isEmpty()) {
                Log.warnf("CEX spot warm-up backfill returned 0 trades for %s over last %d min; indicators will warm organically",
                        symbol, spotWarmupMinutes);
                return;
            }
            int replayed;
            synchronized (strategyLock) {
                for (ManagedStrategyInstance inst : instances.values()) {
                    if (inst.config.mode() != StrategyMode.OFF) {
                        inst.coreEngine.setWarmupMode(true);
                    }
                }
                try {
                    spotStreamProcessor.reset();
                    replayed = spotStreamProcessor.replayWarmupTrades(trades);
                } finally {
                    for (ManagedStrategyInstance inst : instances.values()) {
                        if (inst.config.mode() != StrategyMode.OFF) {
                            inst.coreEngine.setWarmupMode(false);
                        }
                    }
                }
            }
            Log.infof("Completed CEX spot warm-up backfill for %s: replayed %d historical trades covering last %d min",
                    symbol, replayed, spotWarmupMinutes);
        } catch (Exception e) {
            Log.warnf("CEX spot warm-up backfill failed (continuing without historical warm-up): %s", e.getMessage());
        }
    }

    private void reconcileWorkerThreadsOnly(boolean liveNeeded) {
        // Offline test mode (streamsEnabled = false): keep CPU #3 async HTTP executor aligned with LIVE instances
        if (liveNeeded) {
            liveOrderExecutionManager.start();
        } else if (liveOrderExecutionManager.isRunning()) {
            liveOrderExecutionManager.stop();
        }
    }

    /**
     * Stops all strategy worker threads and strategy-owned WebSocket streams while leaving
     * {@code DataCollectorService} continuous streams untouched.
     */
    public synchronized void stopStrategyStreams() {
        boolean queuedLiveCancels = false;
        for (ManagedStrategyInstance inst : instances.values()) {
            if (inst.config.mode() != StrategyMode.OFF && inst.coreEngine.hasOpenOrders()) {
                int cancelled = cancelInstanceOrdersInternal(inst, "strategy stream stop / shutdown");
                if (cancelled > 0 && inst.config.mode() == StrategyMode.LIVE) {
                    queuedLiveCancels = true;
                }
            }
        }
        if (queuedLiveCancels) {
            liveOrderExecutionManager.awaitDrain(2_000L);
        }
        workersRunning.set(false);
        spotWarmupCompleted.set(false);
        probeUserStreamActive.set(false);
        liveOrderExecutionManager.stop();
        polyBoltClient.detachStrategyConsumer();
        if (polyBoltStartedByEngine) {
            polyBoltStartedByEngine = false;
            polyBoltClient.stopCollectorStreams();
        }
        clobWsClient.stopAllStrategyStreams();
        for (TimeframeMarketContext tfCtx : timeframeContexts.values()) {
            cancelBoundaryRotationTimer(tfCtx);
            tfCtx.subscribedMarketSlug = null;
            tfCtx.publishedProbeState = null;
            tfCtx.stagedBookEvalTsMs.set(0L);
        }
        binanceConnector.stopSpotAggTrades();
        krakenConnector.stop();
        coinbaseConnector.stop();
        executionReportQueue.clear();
        clobLatencyFeedbackQueue.clear();
        paperTimerTaskQueue.clear();
        liveOrderExecutionManager.clearAllMappings();

        Thread t0 = this.clobUserWorkerThread;
        Thread t2 = this.marketStrategyThread;
        Thread tm = this.telemetryMaintenanceThread;
        unparkAllWorkers();
        joinQuietly(t0);
        joinQuietly(t2);
        joinQuietly(tm);
        clobUserWorkerThread = null;
        marketStrategyThread = null;
        telemetryMaintenanceThread = null;
    }

    private synchronized void ensureLiveUserWorkerAndStreamRunning() {
        if (!workersRunning.get() && !probeUserStreamActive.get()) {
            return;
        }
        if (this.clobUserWorkerThread == null || !this.clobUserWorkerThread.isAlive()) {
            Thread userThread = Thread.ofPlatform()
                    .daemon(true)
                    .priority(Thread.NORM_PRIORITY)
                    .name("clob-user-worker")
                    .unstarted(this::clobUserWorkerLoop);
            this.clobUserWorkerThread = userThread;
            userThread.start();
        }
        if (credentials != null && credentials.hasL2Credentials()) {
            clobWsClient.openUserStream(credentials, this::onRawUserFrame, this.clobUserWorkerThread);
        }
        if (streamsEnabled && relayerClient.isConfigured() && v2ApprovalsChecked.compareAndSet(false, true)) {
            relayerClient.ensureV2TradingApprovalsAsync().whenComplete((submittedNew, ex) -> {
                if (ex != null) {
                    v2ApprovalsChecked.set(false);
                    Log.warnf("Protocol V2 trading approval check failed: %s", ex.getMessage());
                } else if (Boolean.TRUE.equals(submittedNew)) {
                    Log.info("Protocol V2 trading approvals confirmed on-chain; refreshing CLOB COLLATERAL allowance cache");
                    clobRestClient.updateBalanceAllowanceAsync("COLLATERAL", null);
                }
            });
        }
    }

    private synchronized void stopLiveUserWorkerAndStream() {
        clobWsClient.closeUserStream();
        Thread t0 = this.clobUserWorkerThread;
        this.clobUserWorkerThread = null;
        if (t0 != null) {
            LockSupport.unpark(t0);
            joinQuietly(t0);
        }
    }

    // -------------------------------------------------------------------------
    // Dedicated CPU-Pinned Worker Loops (#0, #2)
    // -------------------------------------------------------------------------

    private void clobUserWorkerLoop() {
        LinuxCpuAffinity.pinCurrentThreadIfSupported(0, "vCPU #0: User WS & Control");
        List<TimestampedFrame> scratchBatch = new ArrayList<>(32);
        while ((workersRunning.get() || probeUserStreamActive.get())
                && this.clobUserWorkerThread == Thread.currentThread()) {
            long startNs = System.nanoTime();
            int userDrained = clobWsClient.drainUserStream(scratchBatch);
            if (userDrained > 0) {
                userWorkerBusyNs.addAndGet(Math.max(0L, System.nanoTime() - startNs));
                continue;
            }
            ReconnectingWebSocketStream.spinWaitBeforePark(
                    () -> (!workersRunning.get() && !probeUserStreamActive.get())
                            || this.clobUserWorkerThread != Thread.currentThread()
                            || clobWsClient.hasQueuedUserFrames());
            if ((!workersRunning.get() && !probeUserStreamActive.get())
                    || this.clobUserWorkerThread != Thread.currentThread()
                    || clobWsClient.hasQueuedUserFrames()) {
                continue;
            }
            if (clobWsClient.prepareUserStreamToPark()) {
                continue;
            }
            if ((!workersRunning.get() && !probeUserStreamActive.get())
                    || this.clobUserWorkerThread != Thread.currentThread()) {
                break;
            }
            LockSupport.parkNanos(this, ReconnectingWebSocketStream.IDLE_PARK_TIMEOUT_NS);
        }
    }

    private void marketStrategyWorkerLoop() {
        LinuxCpuAffinity.pinCurrentThreadIfSupported(2, "vCPU #2: Book & Strategy");
        List<TimestampedFrame> scratchBatch = new ArrayList<>(64);
        while (workersRunning.get()) {
            boolean didWork = false;
            long startNs = System.nanoTime();

            Runnable timerTask;
            while ((timerTask = paperTimerTaskQueue.poll()) != null) {
                didWork = true;
                synchronized (strategyLock) {
                    try {
                        timerTask.run();
                    } catch (Throwable t) {
                        Log.warnf("Paper timer task failed: %s", t.getMessage());
                    }
                }
            }

            ClobLatencyFeedback latencyFb;
            while ((latencyFb = clobLatencyFeedbackQueue.poll()) != null) {
                didWork = true;
                deliverClobLatencyFeedbackLockedSafe(latencyFb);
            }

            CompletedExecution completed;
            while ((completed = executionReportQueue.poll()) != null) {
                didWork = true;
                deliverExecutionToInstanceLockedSafe(completed);
            }

            if (clobWsClient.drainMarketStreams(scratchBatch) > 0) {
                didWork = true;
            }
            if (polyBoltClient.drainStreams(scratchBatch) > 0) {
                didWork = true;
            }
            if (binanceConnector.drainStreams(scratchBatch) > 0) {
                didWork = true;
            }
            if (krakenConnector.drainStreams(scratchBatch) > 0) {
                didWork = true;
            }
            if (coinbaseConnector.drainStream(scratchBatch) > 0) {
                didWork = true;
            }

            long evalNowMs = System.currentTimeMillis();
            for (Timeframe tf : Timeframe.values()) {
                TimeframeMarketContext tfCtx = timeframeContexts.get(tf);
                long stagedTs = tfCtx.stagedBookEvalTsMs.getAndSet(0L);
                if (stagedTs > 0L) {
                    didWork = true;
                    long ts = Math.max(stagedTs, evalNowMs);
                    synchronized (strategyLock) {
                        dispatchOrderBookUpdateLocked(tfCtx, ts);
                    }
                }
            }

            if (restartRequested) {
                boolean transitioned;
                synchronized (strategyLock) {
                    transitioned = evaluateCooperativeRestartTransitionsLocked();
                }
                if (transitioned) {
                    didWork = true;
                    stateStore.save(captureStateSnapshot());
                }
            }

            if (didWork) {
                marketStrategyWorkerBusyNs.addAndGet(Math.max(0L, System.nanoTime() - startNs));
                continue;
            }

            ReconnectingWebSocketStream.spinWaitBeforePark(() -> !workersRunning.get()
                    || !paperTimerTaskQueue.isEmpty()
                    || !executionReportQueue.isEmpty()
                    || !clobLatencyFeedbackQueue.isEmpty()
                    || clobWsClient.hasQueuedMarketFrames()
                    || polyBoltClient.hasQueuedFrames()
                    || binanceConnector.hasQueuedFrames()
                    || krakenConnector.hasQueuedFrames()
                    || coinbaseConnector.hasQueuedFrames()
                    || hasStagedBookEval());
            if (!workersRunning.get()
                    || !paperTimerTaskQueue.isEmpty()
                    || !executionReportQueue.isEmpty()
                    || !clobLatencyFeedbackQueue.isEmpty()
                    || clobWsClient.hasQueuedMarketFrames()
                    || polyBoltClient.hasQueuedFrames()
                    || binanceConnector.hasQueuedFrames()
                    || krakenConnector.hasQueuedFrames()
                    || coinbaseConnector.hasQueuedFrames()
                    || hasStagedBookEval()) {
                continue;
            }
            if (clobWsClient.prepareMarketStreamsToPark()
                    || polyBoltClient.prepareStreamsToPark()
                    || binanceConnector.prepareStreamsToPark()
                    || krakenConnector.prepareStreamsToPark()
                    || coinbaseConnector.prepareStreamToPark()) {
                continue;
            }
            if (!workersRunning.get()
                    || !paperTimerTaskQueue.isEmpty()
                    || !executionReportQueue.isEmpty()
                    || !clobLatencyFeedbackQueue.isEmpty()
                    || hasStagedBookEval()) {
                continue;
            }
            LockSupport.parkNanos(this, ReconnectingWebSocketStream.IDLE_PARK_TIMEOUT_NS);
        }
    }

    private void telemetryMaintenanceLoop() {
        LinuxCpuAffinity.pinCurrentThreadIfSupported(0, "vCPU #0: Telemetry Maintenance");
        long lastTelemetrySampleNs = 0L;
        long lastHistoryRecordNs = 0L;
        long lastOrderHeartbeatNs = 0L;
        long lastAmbiguousCancelSweepNs = 0L;
        long lastCexLatencyLogNs = System.nanoTime();
        long lastEmfPublishNs = System.nanoTime();
        EmfIntervalAccumulator emfAccumulator = new EmfIntervalAccumulator();

        while (workersRunning.get()) {
            if (balanceSyncRequested.compareAndSet(true, false)) {
                try {
                    if (hasAnyLiveInstance()) {
                        syncAccountBalanceFromClob();
                    }
                } finally {
                    balanceSyncInFlight.set(false);
                }
            }

            if (restartRequested) {
                boolean transitioned;
                synchronized (strategyLock) {
                    transitioned = evaluateCooperativeRestartTransitionsLocked();
                }
                if (transitioned) {
                    stateStore.save(captureStateSnapshot());
                }
            }

            long nowNs = System.nanoTime();
            if (nowNs - lastAmbiguousCancelSweepNs >= 500_000_000L) {
                lastAmbiguousCancelSweepNs = nowNs;
                liveOrderExecutionManager.sweepExpiredAmbiguousCancels(System.currentTimeMillis(), false);
            }
            if (nowNs - lastOrderHeartbeatNs >= 5_000_000_000L) {
                lastOrderHeartbeatNs = nowNs;
                sendLiveOrderHeartbeatIfNeeded();
            }
            if (nowNs - lastTelemetrySampleNs >= 1_000_000_000L) {
                lastTelemetrySampleNs = nowNs;
                checkDegradedClobBookWatchdog(System.currentTimeMillis());
                SystemTelemetrySnapshot sysSnap = telemetryMonitor.sample(buildMonitoredThreadSpecs());
                boolean recordHistory = lastHistoryRecordNs == 0L || nowNs - lastHistoryRecordNs >= 10_000_000_000L;
                boolean emfEnabled = emfMetricsPublisher.isEnabled();
                List<WebSocketStreamTelemetry> clobStreams = (recordHistory || emfEnabled)
                        ? clobWsClient.getStreamTelemetries()
                        : List.of();
                if (recordHistory) {
                    lastHistoryRecordNs = nowNs;
                    recordTelemetryHistorySnapshot(sysSnap, clobStreams);
                    spotStreamProcessor.processPendingLatencySamples();
                    spotStreamProcessor.requestLatencySamples();
                }

                if (emfEnabled) {
                    List<InstanceMetricsSample> instanceSamples = snapshotInstanceMetricsForEmf();
                    long curConflated = conflatedQuotesCount.get();
                    long curWs1013 = telemetryMonitor.getSlowConsumer1013DisconnectsTotal();
                    long curBothDown = telemetryMonitor.getBothStreamsDownEventsTotal();
                    boolean accumulated = emfAccumulator.recordSample(
                            sysSnap, clobStreams, instanceSamples, curConflated, curWs1013, curBothDown);
                    if (accumulated && nowNs - lastEmfPublishNs >= EMF_PUBLISH_INTERVAL_NS) {
                        lastEmfPublishNs = nowNs;
                        AppMetricsInterval interval = emfAccumulator.flushInterval(
                                System.currentTimeMillis(), sysSnap, curConflated, curWs1013, curBothDown);
                        emfMetricsPublisher.publish(interval);
                    }
                }
            }
            if (nowNs - lastCexLatencyLogNs >= CEX_LATENCY_LOG_INTERVAL_NS) {
                lastCexLatencyLogNs = nowNs;
                spotStreamProcessor.processPendingLatencySamples();
                if (spotStreamProcessor.getBinanceOneWayLatencyEmaMs() >= 0.0
                        || spotStreamProcessor.getKrakenOneWayLatencyEmaMs() >= 0.0
                        || spotStreamProcessor.getCoinbaseOneWayLatencyEmaMs() >= 0.0) {
                    Log.infof("Observed CEX one-way feed latency EMA (%s): %s",
                            symbol, spotStreamProcessor.getObservedCexLatencySummary());
                }
            }

            if (!workersRunning.get() || balanceSyncRequested.get()) {
                continue;
            }
            LockSupport.parkNanos(this, 100_000_000L);
        }
    }

    private List<InstanceMetricsSample> snapshotInstanceMetricsForEmf() {
        synchronized (strategyLock) {
            if (instances.isEmpty()) {
                return List.of();
            }
            List<InstanceMetricsSample> list = new ArrayList<>(instances.size());
            for (ManagedStrategyInstance inst : instances.values()) {
                boolean isLive = inst.config.mode() == StrategyMode.LIVE;
                long orderActivity = isLive
                        ? inst.coreEngine.getOrdersSubmitted()
                                + inst.coreEngine.getFillEvents()
                                + inst.coreEngine.getOrdersCancelled()
                                + inst.coreEngine.getOrdersRejected()
                        : 0L;
                list.add(new InstanceMetricsSample(
                        inst.config.instanceId(),
                        isLive,
                        inst.coreEngine.getStaleQuotesSkipped(),
                        inst.coreEngine.getLastQuoteAgeMs(),
                        inst.coreEngine.getMaxQuoteAgeMsObserved(),
                        orderActivity,
                        inst.coreEngine.getLastOrderRttMs(),
                        inst.coreEngine.getMaxOrderRttMs()
                ));
            }
            return list;
        }
    }

    // -------------------------------------------------------------------------
    // /ws/user Event Routing & Shared Wallet Balance Reconciliation
    // -------------------------------------------------------------------------

    /**
     * Routes authenticated {@code /ws/user} trade fills and cancellations to the owning strategy instance
     * by {@code clobOrderId}, reconciling shared live wallet cash without double-counting REST fills.
     *
     * @param rawJson         raw User WS JSON frame
     * @param recvTimestampMs receipt timestamp in epoch ms UTC
     */
    public void onRawUserFrame(String rawJson, long recvTimestampMs) {
        if (rawJson == null || rawJson.isBlank() || "PONG".equalsIgnoreCase(rawJson)) {
            return;
        }
        long recvNs = System.nanoTime();
        PolymarketCredentials creds = this.credentials;
        String ownMaker = creds != null ? creds.makerAddress() : "";
        String ownApiKey = creds != null ? creds.apiKey() : "";
        long ts = recvTimestampMs > 0L ? recvTimestampMs : System.currentTimeMillis();
        List<PolymarketUserTradeEvent> tradeEvents =
                streamParser.parseUserTradeEvents(rawJson, ownMaker, ownApiKey);
        for (PolymarketUserTradeEvent event : tradeEvents) {
            String rawOrderId = event.orderId() != null ? event.orderId().trim() : "";
            String normOrderId = rawOrderId.toLowerCase(Locale.ROOT);
            if (!normOrderId.isEmpty()) {
                latencyTracker.onUserWsEvent(normOrderId, "TRADE", recvNs);
                if (latencyTracker.isProbeOrderId(normOrderId)) {
                    continue;
                }
            }
            boolean isBuy = "BUY".equalsIgnoreCase(event.side());
            boolean handledTrackedMaker = liveOrderExecutionManager.onUserTradeEvent(new ClobWireUserTradeEvent(
                    event.tradeId(),
                    rawOrderId,
                    event.assetId(),
                    isBuy,
                    event.isMaker(),
                    event.price(),
                    event.size(),
                    event.feeRateBps(),
                    event.status(),
                    ts));
            if (!handledTrackedMaker) {
                applyUserTradeEvent(event);
            }
        }
        List<PolymarketUserOrderEvent> orderEvents = streamParser.parseUserOrderEvents(rawJson);
        for (PolymarketUserOrderEvent orderEv : orderEvents) {
            ClobWireUserOrderEvent wireOrderEv = new ClobWireUserOrderEvent(
                    orderEv.orderId(),
                    orderEv.eventSubType(),
                    orderEv.status(),
                    ts);
            boolean isCancellation = wireOrderEv.isCancellation();
            if (orderEv.orderId() != null && !orderEv.orderId().isBlank()) {
                String canonicalSubType = isCancellation ? "CANCELLATION" : orderEv.eventSubType();
                latencyTracker.onUserWsEvent(orderEv.orderId(), canonicalSubType, recvNs);
                if (latencyTracker.isProbeOrderId(orderEv.orderId())) {
                    continue;
                }
            }
            if (isCancellation) {
                liveOrderExecutionManager.onUserOrderEvent(wireOrderEv);
            }
        }
    }

    /**
     * Sends a serialized {@code POST /v1/heartbeats} request sharing {@code activeClobHeartbeatId}
     * between live open-order keepalive maintenance and 10s latency probes without racing the server chain.
     *
     * @return future completing with {@link PolymarketClobRestClient.HeartbeatResult}
     */
    public CompletableFuture<PolymarketClobRestClient.HeartbeatResult> sendCoordinatedHeartbeatAsync() {
        PolymarketCredentials creds = this.credentials;
        if (creds == null || !creds.hasL2Credentials()) {
            return CompletableFuture.completedFuture(
                    new PolymarketClobRestClient.HeartbeatResult(-1, "", 0.0, 0.0, "Missing L2 credentials"));
        }
        synchronized (heartbeatLock) {
            CompletableFuture<PolymarketClobRestClient.HeartbeatResult> next = heartbeatChain.handle((ignored, ex) -> null)
                    .thenCompose(ignored -> clobRestClient.sendOrderHeartbeatAsync(this.activeClobHeartbeatId)
                            .whenComplete((res, ex) -> {
                                if (ex == null && res != null && res.isSuccess()) {
                                    this.activeClobHeartbeatId = res.nextHeartbeatId();
                                }
                            }));
            heartbeatChain = next;
            return next;
        }
    }

    private void sendLiveOrderHeartbeatIfNeeded() {
        if (!hasAnyLiveOpenOrders()) {
            return;
        }
        if (!hasProbeCredentials()) {
            return;
        }
        sendCoordinatedHeartbeatAsync().join();
    }

    private boolean hasAnyLiveOpenOrders() {
        synchronized (strategyLock) {
            for (ManagedStrategyInstance inst : instances.values()) {
                if (inst.config.mode() == StrategyMode.LIVE && inst.coreEngine.hasOpenOrders()) {
                    return true;
                }
            }
            return false;
        }
    }

    private void applyUserTradeEvent(PolymarketUserTradeEvent event) {
        String status = event.status() != null ? event.status().trim() : "";
        String tradeId = event.tradeId() != null ? event.tradeId().trim() : "";
        if ("FAILED".equalsIgnoreCase(status)) {
            if (!tradeId.isEmpty()) {
                Double previousDelta = removeAppliedTradeDelta(tradeId);
                if (previousDelta != null && previousDelta != 0.0) {
                    sharedLiveWalletGuard.adjustWalletBalanceUsd(-previousDelta);
                }
            }
            return;
        }
        if ("RETRYING".equalsIgnoreCase(status)) {
            return;
        }
        double size = event.size();
        double price = event.price();
        String side = event.side() != null ? event.side().trim() : "";
        boolean isBuy = "BUY".equalsIgnoreCase(side);
        boolean isSell = "SELL".equalsIgnoreCase(side);
        if (size <= 0.0 || price <= 0.0 || (!isBuy && !isSell)) {
            return;
        }
        double feeRate = event.feeRateBps() >= 0
                ? (event.feeRateBps() / 10_000.0)
                : (event.isMaker()
                ? PolymarketFeeSchedule.DEFAULT_MAKER_FEE_RATE
                : PolymarketFeeSchedule.CURRENT_TAKER_FEE_RATE);
        double feeUsd = PolymarketFeeSchedule.computeFeeUsd(size, price, feeRate);
        double signedDeltaUsd = isBuy ? -(size * price + feeUsd) : (size * price - feeUsd);

        if (!tradeId.isEmpty() && !recordAppliedTradeDeltaIfAbsent(tradeId, signedDeltaUsd)) {
            return;
        }
        LocalRestFill matchedLocalFill = consumeMatchingLocalRestFill(event.orderId(), isBuy, size, price);
        if (matchedLocalFill != null) {
            double feeAdjustment = signedDeltaUsd - matchedLocalFill.signedDeltaUsd();
            if (Math.abs(feeAdjustment) > 1e-6) {
                sharedLiveWalletGuard.adjustWalletBalanceUsd(feeAdjustment);
            }
            return;
        }
        if (!event.isMaker() && event.orderId() != null && !event.orderId().isBlank()) {
            recordEarlyWsTakerDelta(event.orderId().trim().toLowerCase(Locale.ROOT), signedDeltaUsd);
        }
        sharedLiveWalletGuard.adjustWalletBalanceUsd(signedDeltaUsd);
    }

    private synchronized void recordEarlyWsTakerDelta(String normOrderId, double signedDeltaUsd) {
        if (!normOrderId.isEmpty()) {
            earlyWsTakerDeltas.merge(normOrderId, signedDeltaUsd, Double::sum);
        }
    }

    private synchronized void recordLocalRestFill(LocalRestFill fill) {
        String normOrderId = fill.clobOrderId() != null ? fill.clobOrderId().trim().toLowerCase(Locale.ROOT) : "";
        if (!normOrderId.isEmpty()) {
            Double earlyWsDelta = earlyWsTakerDeltas.remove(normOrderId);
            if (earlyWsDelta != null) {
                // /ws/user Taker MATCHED arrived before HTTP POST /order completed; refund local portion before CoreTradingEngine deducts it
                sharedLiveWalletGuard.adjustWalletBalanceUsd(-fill.signedDeltaUsd());
                return;
            }
        }
        while (pendingWsLocalFills.size() >= MAX_LOCAL_REST_FILLS) {
            pendingWsLocalFills.pollFirst();
        }
        pendingWsLocalFills.addLast(fill);
    }

    private synchronized LocalRestFill consumeMatchingLocalRestFill(String orderId, boolean isBuy, double shares, double price) {
        String cleanOrderId = orderId != null ? orderId.trim() : "";
        Iterator<LocalRestFill> it = pendingWsLocalFills.iterator();
        while (it.hasNext()) {
            LocalRestFill candidate = it.next();
            if (!cleanOrderId.isEmpty() && !candidate.clobOrderId().isEmpty()) {
                if (cleanOrderId.equalsIgnoreCase(candidate.clobOrderId())) {
                    it.remove();
                    return candidate;
                }
                continue;
            }
            if (candidate.buy() == isBuy
                    && Math.abs(candidate.shares() - shares) <= 1e-3
                    && Math.abs(candidate.price() - price) <= 2e-3) {
                it.remove();
                return candidate;
            }
        }
        return null;
    }

    private synchronized boolean recordAppliedTradeDeltaIfAbsent(String tradeId, double signedDeltaUsd) {
        if (appliedUserTradeDeltas.containsKey(tradeId)) {
            return false;
        }
        appliedUserTradeDeltas.put(tradeId, signedDeltaUsd);
        return true;
    }

    private synchronized Double removeAppliedTradeDelta(String tradeId) {
        return appliedUserTradeDeltas.remove(tradeId);
    }

    /**
     * Updates the shared {@code LIVE} wallet USDC ceiling from Polymarket CLOB REST without overriding
     * individual instances' configured capital allocation caps.
     *
     * @param accountBalanceUsd authoritative free USDC reported by CLOB
     */
    public void syncAccountBalance(double accountBalanceUsd) {
        if (!Double.isFinite(accountBalanceUsd) || accountBalanceUsd < 0.0) {
            throw new IllegalArgumentException("accountBalanceUsd must be finite and non-negative");
        }
        sharedLiveWalletGuard.syncWalletBalanceUsd(accountBalanceUsd);
    }

    /**
     * Fetches the authoritative Polymarket CLOB collateral USDC balance via REST and updates {@link SharedLiveWalletGuard}.
     */
    public void syncAccountBalanceFromClob() {
        try {
            double collateralUsd = clobRestClient.getCollateralBalanceUsd();
            syncAccountBalance(collateralUsd);
        } catch (Exception e) {
            Log.warnf("Failed to synchronize Polymarket collateral balance from CLOB REST API: %s", e.getMessage());
        }
    }

    public void refreshAccountBalance() {
        if (!hasAnyLiveInstance() || !streamsEnabled) {
            return;
        }
        if (!balanceSyncInFlight.compareAndSet(false, true)) {
            return;
        }
        Thread maintWorker = this.telemetryMaintenanceThread;
        if (workersRunning.get() && maintWorker != null) {
            balanceSyncRequested.set(true);
            LockSupport.unpark(maintWorker);
        } else {
            Thread.ofPlatform()
                    .daemon(true)
                    .name("polymarket-balance-sync")
                    .start(() -> {
                        try {
                            syncAccountBalanceFromClob();
                        } finally {
                            balanceSyncInFlight.set(false);
                        }
                    });
        }
    }

    // -------------------------------------------------------------------------
    // Market Discovery & Timeframe Context Feeds (5m + 15m)
    // -------------------------------------------------------------------------

    @Scheduled(every = "${polymarket.trading.discovery-interval:5s}", concurrentExecution = Scheduled.ConcurrentExecution.SKIP)
    public void scheduledMarketRollover() {
        if (!streamsEnabled || !workersRunning.get() || this.marketStrategyThread == null) {
            return;
        }
        long nowSec = Instant.now().getEpochSecond();
        for (Timeframe tf : Timeframe.values()) {
            TimeframeMarketContext tfCtx = timeframeContexts.get(tf);
            if (!tfCtx.activeInstances.isEmpty()) {
                discoverAndRotateMarket(tfCtx, nowSec, true);
            }
        }
    }

    @Scheduled(every = "${polymarket.trading.keepalive-interval:15s}", concurrentExecution = Scheduled.ConcurrentExecution.SKIP)
    public void scheduledKeepalive() {
        if (!streamsEnabled || !hasAnyLiveInstance() || !workersRunning.get()) {
            return;
        }
        clobRestClient.pingKeepalive();
    }

    /**
     * Periodically polls Gamma API {@code /markets/slug/{slug}} (every 10s once the active candle
     * has elapsed past {@code priceToBeatPollDelaySeconds}) to obtain the authoritative
     * {@code eventMetadata.priceToBeat} and reconcile any deviation {@code > $0.01} against our
     * locally captured PolyBolt 60s TWAP strike price. Stops polling once verified for the candle.
     */
    @Scheduled(every = "${polymarket.trading.price-to-beat-poll-interval:10s}", concurrentExecution = Scheduled.ConcurrentExecution.SKIP)
    public void scheduledPollGammaPriceToBeat() {
        if (!streamsEnabled || !workersRunning.get()) {
            return;
        }
        long nowSec = Instant.now().getEpochSecond();
        for (Timeframe tf : Timeframe.values()) {
            TimeframeMarketContext tfCtx = timeframeContexts.get(tf);
            if (!tfCtx.activeInstances.isEmpty()) {
                pollGammaPriceToBeat(tfCtx, nowSec, true);
            }
        }
    }

    /**
     * Polls Gamma API for the active candle's authoritative {@code priceToBeat} for {@code timeframe}
     * if {@code nowEpochSec} is at least {@code priceToBeatPollDelaySeconds} after candle open and
     * the candle has not yet been verified from Gamma.
     *
     * @param timeframe   target candle timeframe
     * @param nowEpochSec current epoch timestamp in seconds UTC
     * @return {@code true} if Gamma returned a positive {@code priceToBeat} and reconciliation ran
     */
    public boolean pollGammaPriceToBeat(Timeframe timeframe, long nowEpochSec) {
        if (timeframe == null) {
            return false;
        }
        return pollGammaPriceToBeat(timeframeContexts.get(timeframe), nowEpochSec, false);
    }

    private boolean pollGammaPriceToBeat(TimeframeMarketContext tfCtx, long nowEpochSec, boolean useWallClockAfterFetch) {
        if (tfCtx == null || nowEpochSec <= 0L) {
            return false;
        }
        long cycleStartSec = PolymarketMarketInfo.alignCycleStart(nowEpochSec, tfCtx.durationSeconds);
        long elapsedSec = nowEpochSec - cycleStartSec;
        if (elapsedSec < priceToBeatPollDelaySeconds) {
            return false;
        }
        if (tfCtx.gammaPriceToBeatVerifiedStartSec == cycleStartSec) {
            return false;
        }
        String expectedSlug = PolymarketMarketInfo.buildMarketSlug(symbol, tfCtx.timeframe.getCode(), cycleStartSec);
        Optional<PolymarketMarketInfo> fetched = gammaClient.fetchMarketBySlug(expectedSlug, tfCtx.durationSeconds);
        if (fetched.isEmpty() || !fetched.get().hasPriceToBeat()) {
            return false;
        }
        PolymarketMarketInfo market = fetched.get();
        long deliveryNowMs = useWallClockAfterFetch ? System.currentTimeMillis() : (nowEpochSec * 1_000L);
        return reconcileGammaPriceToBeat(
                tfCtx, cycleStartSec, expectedSlug, market.priceToBeat(), deliveryNowMs);
    }

    private boolean reconcileGammaPriceToBeat(
            TimeframeMarketContext tfCtx,
            long cycleStartSec,
            String slug,
            double gammaPrice,
            long nowMs) {
        if (tfCtx == null || cycleStartSec <= 0L || !Double.isFinite(gammaPrice) || gammaPrice <= 0.0) {
            return false;
        }
        long candleEndMs = (cycleStartSec + tfCtx.durationSeconds) * 1_000L;
        if (nowMs >= candleEndMs) {
            return false;
        }
        boolean anyUpdated = false;
        synchronized (strategyLock) {
            PolymarketMarketInfo currentMarket = tfCtx.activeMarketInfo.get();
            if (tfCtx.lastBoundaryTwapStartSec > cycleStartSec
                    || (currentMarket != null && currentMarket.startSec() > cycleStartSec)
                    || tfCtx.gammaPriceToBeatVerifiedStartSec == cycleStartSec) {
                return false;
            }
            tfCtx.gammaPriceToBeatVerifiedStartSec = cycleStartSec;

            double currentPrice = (tfCtx.lastBoundaryTwapStartSec == cycleStartSec)
                    ? tfCtx.lastBoundaryTwapPrice
                    : 0.0;
            boolean contextOverride;
            if (currentPrice <= 0.0) {
                Log.infof("[%s] Target price for %s initialized from Gamma priceToBeat: $%.6f",
                        tfCtx.timeframe.getCode(), slug, gammaPrice);
                contextOverride = true;
            } else {
                double diff = Math.abs(gammaPrice - currentPrice);
                if (diff > GAMMA_PRICE_TO_BEAT_WARN_DIFF_USD) {
                    Log.warnf("[%s] Target price mismatch for %s: PolyBolt TWAP=$%.6f vs Gamma priceToBeat=$%.6f (diff=$%.4f > $0.01); overriding with Gamma API",
                            tfCtx.timeframe.getCode(), slug, currentPrice, gammaPrice, diff);
                    contextOverride = true;
                } else {
                    Log.infof("[%s] Verified target price for %s: PolyBolt TWAP=$%.6f matches Gamma priceToBeat=$%.6f (diff=$%.4f)",
                            tfCtx.timeframe.getCode(), slug, currentPrice, gammaPrice, diff);
                    contextOverride = false;
                }
            }

            if (contextOverride) {
                tfCtx.lastBoundaryTwapStartSec = cycleStartSec;
                tfCtx.lastBoundaryTwapPrice = gammaPrice;
                tfCtx.lastBoundaryTwapOffsetMs = 0L;
                anyUpdated = true;
            }

            for (int i = 0, n = tfCtx.activeInstances.size(); i < n; i++) {
                ManagedStrategyInstance inst = tfCtx.activeInstances.get(i);
                if (inst.runtimeState == StrategyRuntimeState.WAITING_FOR_RESTART) {
                    continue;
                }
                long instStartSec = inst.coreEngine.getActiveCandleStartSec();
                if (instStartSec > 0L && instStartSec != cycleStartSec) {
                    continue;
                }
                double instPrice = inst.coreEngine.getTwapOpenPrice();
                double instDiff = instPrice > 0.0 ? Math.abs(gammaPrice - instPrice) : Double.POSITIVE_INFINITY;
                if (contextOverride || instPrice <= 0.0 || instDiff > GAMMA_PRICE_TO_BEAT_WARN_DIFF_USD) {
                    if (!contextOverride && instPrice > 0.0) {
                        Log.warnf("[%s] Instance %s target price mismatch for %s: local=$%.6f vs Gamma priceToBeat=$%.6f (diff=$%.4f > $0.01); overriding with Gamma API",
                                tfCtx.timeframe.getCode(), inst.config.instanceId(), slug, instPrice, gammaPrice, instDiff);
                    }
                    if (inst.coreEngine.applyAuthoritativeTargetPrice(cycleStartSec, gammaPrice, nowMs)) {
                        anyUpdated = true;
                    }
                }
            }
        }
        polymarketLifecycleCoordinator.recordPriceToBeatConfirmed(slug, cycleStartSec, gammaPrice, nowMs);
        if (anyUpdated) {
            stateStore.save(captureStateSnapshot());
        }
        return true;
    }

    /**
     * Discovers and activates the active Polymarket market for {@code timeframe}.
     *
     * @param timeframe   target candle timeframe
     * @param nowEpochSec current epoch timestamp in seconds
     * @return discovered market if available
     */
    public Optional<PolymarketMarketInfo> discoverAndRotateMarket(Timeframe timeframe, long nowEpochSec) {
        return discoverAndRotateMarket(timeframeContexts.get(timeframe), nowEpochSec, false);
    }

    private Optional<PolymarketMarketInfo> discoverAndRotateMarket(
            TimeframeMarketContext tfCtx, long nowEpochSec, boolean useWallClockAfterFetch) {
        if (tfCtx == null) {
            return Optional.empty();
        }
        long cycleStartSec = PolymarketMarketInfo.alignCycleStart(nowEpochSec, tfCtx.durationSeconds);
        String expectedSlug = PolymarketMarketInfo.buildMarketSlug(symbol, tfCtx.timeframe.getCode(), cycleStartSec);

        PolymarketMarketInfo current = tfCtx.activeMarketInfo.get();
        if (current != null && expectedSlug.equals(current.slug())) {
            tfCtx.rememberMarketInfo(current);
            if (!expectedSlug.equals(tfCtx.subscribedMarketSlug)) {
                openStrategyClobStreamForMarket(tfCtx, current);
            }
            scheduleExactBoundaryRotation(tfCtx, current.endSec());
            long nextCycleStartSec = cycleStartSec + tfCtx.durationSeconds;
            if (nowEpochSec >= nextCycleStartSec - MARKET_PREFETCH_LOOKAHEAD_SEC) {
                prefetchUpcomingMarket(tfCtx, nextCycleStartSec);
            }
            return Optional.of(current);
        }

        Optional<PolymarketMarketInfo> discovered;
        PolymarketMarketInfo prefetched = tfCtx.prefetchedNextMarketInfo.get();
        if (prefetched != null && expectedSlug.equals(prefetched.slug())) {
            tfCtx.prefetchedNextMarketInfo.compareAndSet(prefetched, null);
            discovered = Optional.of(prefetched);
        } else {
            discovered = gammaClient.fetchMarketBySlug(expectedSlug, tfCtx.durationSeconds);
        }
        if (discovered.isEmpty()) {
            return Optional.empty();
        }

        PolymarketMarketInfo nextMarket = discovered.get();
        String previousSlugToClose = null;
        synchronized (this) {
            PolymarketMarketInfo latest = tfCtx.activeMarketInfo.get();
            if (latest != null && nextMarket.slug().equals(latest.slug())) {
                if (!nextMarket.slug().equals(tfCtx.subscribedMarketSlug)) {
                    openStrategyClobStreamForMarket(tfCtx, latest);
                }
                return Optional.of(latest);
            }
            if (latest != null && !latest.slug().equals(nextMarket.slug())) {
                previousSlugToClose = latest.slug();
            }

            tfCtx.activeMarketInfo.set(nextMarket);
            tfCtx.rememberMarketInfo(nextMarket);
            synchronized (strategyLock) {
                boolean tokensChanged = !Objects.equals(nextMarket.yesTokenId(), tfCtx.liveOrderBook.getUpTokenId())
                        || !Objects.equals(nextMarket.noTokenId(), tfCtx.liveOrderBook.getDownTokenId());
                if (tokensChanged) {
                    tfCtx.liveOrderBook.clear();
                    tfCtx.publishedProbeState = null;
                    tfCtx.degradedSinceMs = 0L;
                    tfCtx.lastForcedReconnectMs = 0L;
                }
                tfCtx.liveOrderBook.setMarketTokenIds(nextMarket.yesTokenId(), nextMarket.noTokenId());
                tfCtx.clobBookSink.updateTokens(nextMarket.yesTokenId(), nextMarket.noTokenId());
                publishProbeStateLocked(tfCtx, nextMarket);
                for (ManagedStrategyInstance inst : tfCtx.activeInstances) {
                    try {
                        if (tokensChanged) {
                            inst.coreEngine.invalidateLatestDispatchedQuote();
                        }
                        if (inst.coreEngine.getActiveCandleStartSec() == 0L) {
                            inst.coreEngine.beginCandleCycle(
                                    nextMarket.startSec(),
                                    nextMarket.endSec(),
                                    0.0,
                                    nextMarket.yesTokenId(),
                                    nextMarket.noTokenId(),
                                    true
                            );
                        } else if (!polyBoltClient.isEnabled()
                                && nextMarket.startSec() > inst.coreEngine.getActiveCandleStartSec()) {
                            if (inst.paperExecutionEngine != null) {
                                inst.paperExecutionEngine.clearAllRestingOrders();
                            }
                            long rotationNowMs = useWallClockAfterFetch ? System.currentTimeMillis() : (nowEpochSec * 1_000L);
                            inst.coreEngine.rolloverCandleCycleForMarketRotation(
                                    nextMarket.startSec(),
                                    nextMarket.endSec(),
                                    nextMarket.yesTokenId(),
                                    nextMarket.noTokenId(),
                                    rotationNowMs
                            );
                        } else {
                            inst.coreEngine.setActiveMarketTokens(nextMarket.yesTokenId(), nextMarket.noTokenId(), true);
                        }
                        if (inst.privatePaperBook != null) {
                            if (tokensChanged) {
                                inst.privatePaperBook.clear();
                            }
                            inst.privatePaperBook.setMarketTokenIds(nextMarket.yesTokenId(), nextMarket.noTokenId());
                        }
                        updatePaperActiveCandleEndMs(inst, nextMarket.endSec());
                    } catch (Throwable t) {
                        inst.lastError = t.getMessage() != null ? t.getMessage() : t.getClass().getSimpleName();
                        Log.errorf("Error rotating market on instance %s: %s", inst.config.instanceId(), t.getMessage());
                    }
                }
            }
            tfCtx.stagedBookEvalTsMs.set(0L);
        }

        if (previousSlugToClose != null) {
            clobWsClient.closeMarketStream(previousSlugToClose);
        }
        openStrategyClobStreamForMarket(tfCtx, nextMarket);
        scheduleExactBoundaryRotation(tfCtx, nextMarket.endSec());
        if (nextMarket.hasPriceToBeat()) {
            long deliveryNowMs = useWallClockAfterFetch ? System.currentTimeMillis() : (nowEpochSec * 1_000L);
            reconcileGammaPriceToBeat(
                    tfCtx, nextMarket.startSec(), nextMarket.slug(), nextMarket.priceToBeat(), deliveryNowMs);
        }

        long nextCycleStartSec = cycleStartSec + tfCtx.durationSeconds;
        if (nowEpochSec >= nextCycleStartSec - MARKET_PREFETCH_LOOKAHEAD_SEC) {
            prefetchUpcomingMarket(tfCtx, nextCycleStartSec);
        }
        Log.infof("Subscribed [%s] strategies (%d active) to Polymarket market %s",
                tfCtx.timeframe.getCode(), tfCtx.activeInstances.size(), nextMarket.slug());
        return Optional.of(nextMarket);
    }

    private void scheduleExactBoundaryRotation(TimeframeMarketContext tfCtx, long boundaryEndSec) {
        if (!streamsEnabled || vertx == null || tfCtx == null || boundaryEndSec <= 0L || tfCtx.activeInstances.isEmpty()) {
            return;
        }
        synchronized (tfCtx.boundaryTimerLock) {
            if (tfCtx.boundaryRotationTargetSec == boundaryEndSec && tfCtx.boundaryRotationTimerId >= 0L) {
                return;
            }
            cancelBoundaryRotationTimerLocked(tfCtx);
            long targetMs = boundaryEndSec * 1_000L + BOUNDARY_ROTATION_TIMER_OFFSET_MS;
            long delayMs = Math.max(1L, targetMs - System.currentTimeMillis());
            tfCtx.boundaryRotationTargetSec = boundaryEndSec;
            tfCtx.boundaryRotationTimerId = vertx.setTimer(delayMs, id -> {
                synchronized (tfCtx.boundaryTimerLock) {
                    if (tfCtx.boundaryRotationTimerId == id) {
                        tfCtx.boundaryRotationTimerId = -1L;
                    }
                }
                if (!streamsEnabled || !workersRunning.get() || tfCtx.activeInstances.isEmpty()) {
                    return;
                }
                Thread.ofVirtual()
                        .name("market-boundary-rotate-" + tfCtx.timeframe.getCode())
                        .start(() -> {
                            try {
                                discoverAndRotateMarket(tfCtx, Math.max(boundaryEndSec, Instant.now().getEpochSecond()), true);
                            } catch (Throwable t) {
                                Log.warnf("[%s] Boundary rotation timer failed for boundary %d: %s",
                                        tfCtx.timeframe.getCode(), boundaryEndSec, t.getMessage());
                            }
                        });
            });
        }
    }

    private void cancelBoundaryRotationTimer(TimeframeMarketContext tfCtx) {
        if (tfCtx == null) {
            return;
        }
        synchronized (tfCtx.boundaryTimerLock) {
            cancelBoundaryRotationTimerLocked(tfCtx);
        }
    }

    private void cancelBoundaryRotationTimerLocked(TimeframeMarketContext tfCtx) {
        long prevId = tfCtx.boundaryRotationTimerId;
        tfCtx.boundaryRotationTimerId = -1L;
        tfCtx.boundaryRotationTargetSec = 0L;
        if (prevId >= 0L && vertx != null) {
            vertx.cancelTimer(prevId);
        }
    }

    private synchronized void openStrategyClobStreamForMarket(TimeframeMarketContext tfCtx, PolymarketMarketInfo market) {
        if (!streamsEnabled || market == null || tfCtx.activeInstances.isEmpty() || !workersRunning.get()) {
            return;
        }
        clobWsClient.openMarketStreamBatch(
                market.slug(),
                market.clobTokenIds(),
                batch -> onRawClobFrameBatch(tfCtx, batch),
                this.marketStrategyThread
        );
        tfCtx.subscribedMarketSlug = market.slug();
        Thread stratWorker = this.marketStrategyThread;
        if (stratWorker != null) {
            LockSupport.unpark(stratWorker);
        }
    }

    private void prefetchUpcomingMarket(TimeframeMarketContext tfCtx, long nextCycleStartSec) {
        String nextSlug = PolymarketMarketInfo.buildMarketSlug(symbol, tfCtx.timeframe.getCode(), nextCycleStartSec);
        PolymarketMarketInfo existing = tfCtx.prefetchedNextMarketInfo.get();
        if (existing != null && nextSlug.equals(existing.slug())) {
            return;
        }
        Optional<PolymarketMarketInfo> fetched = gammaClient.fetchMarketBySlug(nextSlug, tfCtx.durationSeconds);
        fetched.ifPresent(nextInfo -> tfCtx.prefetchedNextMarketInfo.set(nextInfo));
    }

    /**
     * Explicit market info setter for synthetic tests across a specific timeframe.
     */
    public synchronized void setActiveMarketInfo(PolymarketMarketInfo marketInfo) {
        if (marketInfo == null) {
            return;
        }
        long dur = (marketInfo.endSec() > marketInfo.startSec())
                ? (marketInfo.endSec() - marketInfo.startSec())
                : Timeframe.FIFTEEN_MINUTES.getDurationSeconds();
        Timeframe tf = dur <= 300L ? Timeframe.FIVE_MINUTES : Timeframe.FIFTEEN_MINUTES;
        setActiveMarketInfo(tf, marketInfo);
    }

    /**
     * Explicit market info setter for a specific timeframe in synthetic tests.
     */
    public synchronized void setActiveMarketInfo(Timeframe timeframe, PolymarketMarketInfo marketInfo) {
        if (timeframe == null || marketInfo == null) {
            return;
        }
        TimeframeMarketContext tfCtx = timeframeContexts.get(timeframe);
        tfCtx.activeMarketInfo.set(marketInfo);
        tfCtx.rememberMarketInfo(marketInfo);
        synchronized (strategyLock) {
            boolean tokensChanged = !Objects.equals(marketInfo.yesTokenId(), tfCtx.liveOrderBook.getUpTokenId())
                    || !Objects.equals(marketInfo.noTokenId(), tfCtx.liveOrderBook.getDownTokenId());
            if (tokensChanged) {
                tfCtx.liveOrderBook.clear();
                tfCtx.publishedProbeState = null;
            }
            tfCtx.liveOrderBook.setMarketTokenIds(marketInfo.yesTokenId(), marketInfo.noTokenId());
            tfCtx.clobBookSink.updateTokens(marketInfo.yesTokenId(), marketInfo.noTokenId());
            publishProbeStateLocked(tfCtx, marketInfo);
            for (ManagedStrategyInstance inst : tfCtx.activeInstances) {
                if (tokensChanged) {
                    inst.coreEngine.invalidateLatestDispatchedQuote();
                }
                double activeTargetPrice = (tfCtx.lastBoundaryTwapStartSec == marketInfo.startSec())
                        ? tfCtx.lastBoundaryTwapPrice
                        : 0.0;
                inst.coreEngine.beginCandleCycle(
                        marketInfo.startSec(),
                        marketInfo.endSec(),
                        activeTargetPrice,
                        marketInfo.yesTokenId(),
                        marketInfo.noTokenId(),
                        true
                );
                if (inst.privatePaperBook != null) {
                    if (tokensChanged) {
                        inst.privatePaperBook.clear();
                    }
                    inst.privatePaperBook.setMarketTokenIds(marketInfo.yesTokenId(), marketInfo.noTokenId());
                }
                updatePaperActiveCandleEndMs(inst, marketInfo.endSec());
            }
        }
    }

    // -------------------------------------------------------------------------
    // High-Frequency Market Data Fan-Out (PolyBolt, CEX Spot, CLOB)
    // -------------------------------------------------------------------------

    public void onRawPolyBoltFrame(String rawJson, long recvTimestampMs) {
        if (rawJson == null || rawJson.isBlank()) {
            return;
        }
        List<PolyBoltTick> ticks = streamParser.parsePolyBoltFrame(rawJson, recvTimestampMs);
        if (!ticks.isEmpty()) {
            polyBoltMarketMsgCount.incrementAndGet();
            for (PolyBoltTick tick : ticks) {
                if (tick.isTwap()) {
                    onPolymarketCryptoTwap60s(
                            tick.timestampMs(), tick.symbol(), tick.source(),
                            tick.price(), tick.windowSeconds(), tick.oracleTimestampMs());
                } else {
                    onPolymarketCryptoPrice(
                            tick.timestampMs(), tick.symbol(), tick.source(),
                            tick.price(), tick.oracleTimestampMs());
                }
            }
        }
    }

    public void onPolymarketCryptoTwap60s(
            long timestampMs, String sym, String source, double twapPrice, int windowSeconds, long twapTimestampMs) {
        if (twapPrice <= 0.0 || timestampMs <= 0L) {
            return;
        }
        long effectiveTsMs = twapTimestampMs > 0L ? twapTimestampMs : timestampMs;
        synchronized (strategyLock) {
            for (Timeframe tf : Timeframe.values()) {
                TimeframeMarketContext tfCtx = timeframeContexts.get(tf);
                long durationMs = tfCtx.durationSeconds * 1_000L;
                long boundaryMs = (effectiveTsMs / durationMs) * durationMs;
                long boundarySec = boundaryMs / 1_000L;
                long offsetFromBoundaryMs = effectiveTsMs - boundaryMs;
                if (offsetFromBoundaryMs >= 0L && offsetFromBoundaryMs <= MAX_BOUNDARY_TWAP_OFFSET_MS
                        && tfCtx.gammaPriceToBeatVerifiedStartSec != boundarySec
                        && (boundarySec > tfCtx.lastBoundaryTwapStartSec
                        || (boundarySec == tfCtx.lastBoundaryTwapStartSec
                            && offsetFromBoundaryMs < tfCtx.lastBoundaryTwapOffsetMs))) {
                    tfCtx.lastBoundaryTwapStartSec = boundarySec;
                    tfCtx.lastBoundaryTwapPrice = twapPrice;
                    tfCtx.lastBoundaryTwapOffsetMs = offsetFromBoundaryMs;
                }
                tfCtx.lastTwapOracleTsMs = Math.max(tfCtx.lastTwapOracleTsMs, twapTimestampMs);
                for (int i = 0, n = tfCtx.activeInstances.size(); i < n; i++) {
                    ManagedStrategyInstance inst = tfCtx.activeInstances.get(i);
                    if (inst.runtimeState == StrategyRuntimeState.WAITING_FOR_RESTART) {
                        continue;
                    }
                    try {
                        long prevCandleStartSec = inst.coreEngine.getActiveCandleStartSec();
                        inst.coreEngine.onPolyBoltCryptoTwap60s(
                                timestampMs, sym, source, twapPrice, windowSeconds, twapTimestampMs);
                        long newCandleStartSec = inst.coreEngine.getActiveCandleStartSec();
                        if (newCandleStartSec > prevCandleStartSec) {
                            if (inst.paperExecutionEngine != null && prevCandleStartSec > 0L) {
                                inst.paperExecutionEngine.clearAllRestingOrders();
                            }
                            updatePaperActiveCandleEndMs(inst, newCandleStartSec + tfCtx.durationSeconds);
                            if (tfCtx.gammaPriceToBeatVerifiedStartSec == newCandleStartSec
                                    && tfCtx.lastBoundaryTwapStartSec == newCandleStartSec
                                    && tfCtx.lastBoundaryTwapPrice > 0.0) {
                                double instPrice = inst.coreEngine.getTwapOpenPrice();
                                if (instPrice <= 0.0
                                        || Math.abs(tfCtx.lastBoundaryTwapPrice - instPrice) > GAMMA_PRICE_TO_BEAT_WARN_DIFF_USD) {
                                    inst.coreEngine.applyAuthoritativeTargetPrice(
                                            newCandleStartSec, tfCtx.lastBoundaryTwapPrice, timestampMs);
                                }
                            }
                        }
                    } catch (Throwable t) {
                        inst.lastError = t.getMessage() != null ? t.getMessage() : t.getClass().getSimpleName();
                        Log.errorf("Isolated error in instance %s on TWAP: %s", inst.config.instanceId(), t.getMessage());
                    }
                }
            }
        }
    }

    public void onPolymarketCryptoPrice(
            long timestampMs, String sym, String source, double price, long priceTimestampMs) {
        if (price <= 0.0 || timestampMs <= 0L) {
            return;
        }
        synchronized (strategyLock) {
            for (Timeframe tf : Timeframe.values()) {
                TimeframeMarketContext tfCtx = timeframeContexts.get(tf);
                tfCtx.lastSpotPrice = price;
                tfCtx.lastCryptoPriceOracleTsMs = Math.max(tfCtx.lastCryptoPriceOracleTsMs, priceTimestampMs);
                for (int i = 0, n = tfCtx.activeInstances.size(); i < n; i++) {
                    ManagedStrategyInstance inst = tfCtx.activeInstances.get(i);
                    if (inst.runtimeState == StrategyRuntimeState.WAITING_FOR_RESTART) {
                        continue;
                    }
                    try {
                        inst.coreEngine.onPolyBoltCryptoPrice(timestampMs, sym, source, price, priceTimestampMs);
                    } catch (Throwable t) {
                        inst.lastError = t.getMessage() != null ? t.getMessage() : t.getClass().getSimpleName();
                        Log.errorf("Isolated error in instance %s on PolyBolt price: %s", inst.config.instanceId(), t.getMessage());
                    }
                }
            }
        }
    }

    public void onRawBinanceFrameBatch(List<TimestampedFrame> batch) {
        if (batch == null || batch.isEmpty()) {
            return;
        }
        synchronized (strategyLock) {
            spotStreamProcessor.processBinanceFrameBatch(batch, this::updateAllActiveInstanceClocksLocked);
        }
    }

    public void onRawKrakenFrame(String streamSymbol, String rawJson, long recvTimestampMs) {
        synchronized (strategyLock) {
            updateAllActiveInstanceClocksLocked(recvTimestampMs);
            spotStreamProcessor.processKrakenFrame(streamSymbol, rawJson, recvTimestampMs);
        }
    }

    public void onRawKrakenFrameBytes(String streamSymbol, byte[] rawUtf8Bytes, long recvTimestampMs) {
        synchronized (strategyLock) {
            updateAllActiveInstanceClocksLocked(recvTimestampMs);
            spotStreamProcessor.processKrakenFrameBytes(streamSymbol, rawUtf8Bytes, recvTimestampMs);
        }
    }

    public void onRawCoinbaseFrame(String streamSymbol, String rawJson, long recvTimestampMs) {
        synchronized (strategyLock) {
            updateAllActiveInstanceClocksLocked(recvTimestampMs);
            spotStreamProcessor.processCoinbaseFrame(streamSymbol, rawJson, recvTimestampMs);
        }
    }

    public void onRawCoinbaseFrameBytes(String streamSymbol, byte[] rawUtf8Bytes, long recvTimestampMs) {
        synchronized (strategyLock) {
            updateAllActiveInstanceClocksLocked(recvTimestampMs);
            spotStreamProcessor.processCoinbaseFrameBytes(streamSymbol, rawUtf8Bytes, recvTimestampMs);
        }
    }

    private void onRawClobFrameBatch(TimeframeMarketContext tfCtx, List<TimestampedFrame> batch) {
        if (batch == null || batch.isEmpty()) {
            return;
        }
        PolymarketStreamParser.ClobBatchResult result;
        synchronized (strategyLock) {
            result = streamParser.applyClobFrameBatch(batch, tfCtx.clobBookSink);
        }
        if (result.fastForwardedFramesCount() > 0) {
            PolymarketMarketInfo info = tfCtx.activeMarketInfo.get();
            if (info != null) {
                clobWsClient.addMarketCoalescedFrames(info.slug(), result.fastForwardedFramesCount());
            }
        }
        if (result.appliedFramesCount() > 0) {
            clobMarketMsgCount.addAndGet(result.appliedFramesCount());
            if (result.updated()) {
                stageOrEvaluateBookUpdate(tfCtx, result.lastUpdatedRecvTs());
            }
        }
    }

    /**
     * Evaluates an explicit {@link OrderBookQuote} across active instances (for deterministic tests).
     */
    public void onOrderBookQuote(OrderBookQuote quote) {
        if (quote == null) {
            return;
        }
        synchronized (strategyLock) {
            for (Timeframe tf : Timeframe.values()) {
                TimeframeMarketContext tfCtx = timeframeContexts.get(tf);
                if (!tfCtx.activeInstances.isEmpty()) {
                    applyQuoteToContextLocked(tfCtx, quote);
                }
            }
        }
    }

    /**
     * Evaluates an explicit {@link OrderBookQuote} strictly for a single {@link Timeframe}.
     */
    public void onOrderBookQuote(Timeframe timeframe, OrderBookQuote quote) {
        if (timeframe == null || quote == null) {
            return;
        }
        synchronized (strategyLock) {
            applyQuoteToContextLocked(timeframeContexts.get(timeframe), quote);
        }
    }

    private void applyQuoteToContextLocked(TimeframeMarketContext tfCtx, OrderBookQuote quote) {
        boolean seededLiveBook = false;
        for (int i = 0, n = tfCtx.activeInstances.size(); i < n; i++) {
            ManagedStrategyInstance inst = tfCtx.activeInstances.get(i);
            if (inst.runtimeState == StrategyRuntimeState.WAITING_FOR_RESTART) {
                continue;
            }
            if (inst.config.mode() == StrategyMode.LIVE) {
                seededLiveBook = true;
            }
            try {
                inst.coreEngine.onDirectOrderBookQuote(quote);
                if (inst.config.mode() == StrategyMode.PAPER && inst.paperExecutionEngine != null) {
                    inst.paperExecutionEngine.onOrderBookMutated(quote.timestampMs());
                }
            } catch (Throwable t) {
                inst.lastError = t.getMessage() != null ? t.getMessage() : t.getClass().getSimpleName();
                Log.errorf("Isolated error in instance %s onDirectOrderBookQuote: %s",
                        inst.config.instanceId(), t.getMessage());
            }
        }
        if (!seededLiveBook) {
            seedDirectQuoteSnapshot(tfCtx.liveOrderBook, quote);
        }
    }

    private static void seedDirectQuoteSnapshot(PolymarketOrderBook book, OrderBookQuote quote) {
        long ts = quote.timestampMs();
        if (Double.isFinite(quote.bestBidUp()) && quote.bestBidUp() > 0.0
                && Double.isFinite(quote.bestAskUp()) && quote.bestAskUp() > 0.0) {
            book.clearSideForSnapshot(true);
            book.setSnapshotLevel(true, true, toTick(quote.bestBidUp()), 100.0);
            book.setSnapshotLevel(true, false, toTick(quote.bestAskUp()), 100.0);
            book.finishBookSnapshot(true, ts);
        }
        if (Double.isFinite(quote.bestBidDown()) && quote.bestBidDown() > 0.0
                && Double.isFinite(quote.bestAskDown()) && quote.bestAskDown() > 0.0) {
            book.clearSideForSnapshot(false);
            book.setSnapshotLevel(false, true, toTick(quote.bestBidDown()), 100.0);
            book.setSnapshotLevel(false, false, toTick(quote.bestAskDown()), 100.0);
            book.finishBookSnapshot(false, ts);
        }
    }

    private static int toTick(double price) {
        return Math.clamp((int) Math.round(price * PolymarketOrderBook.MAX_TICK), 1, PolymarketOrderBook.MAX_TICK - 1);
    }

    /**
     * Processes a single raw CLOB JSON frame against a specific timeframe context (useful in tests).
     */
    public void onRawClobFrame(Timeframe timeframe, String rawJson, long recvTimestampMs) {
        TimeframeMarketContext tfCtx = timeframeContexts.get(timeframe);
        boolean updated;
        synchronized (strategyLock) {
            updated = streamParser.applyClobFrame(rawJson, recvTimestampMs, tfCtx.clobBookSink);
        }
        if (updated) {
            clobMarketMsgCount.incrementAndGet();
            stageOrEvaluateBookUpdate(tfCtx, recvTimestampMs);
        }
    }

    private void stageOrEvaluateBookUpdate(TimeframeMarketContext tfCtx, long recvTimestampMs) {
        long safeTs = recvTimestampMs > 0L ? recvTimestampMs : System.currentTimeMillis();
        Thread stratWorker = this.marketStrategyThread;
        if (workersRunning.get() && stratWorker != null && Thread.currentThread() == stratWorker) {
            long prev = tfCtx.stagedBookEvalTsMs.getAndSet(safeTs);
            if (prev > 0L) {
                conflatedQuotesCount.incrementAndGet();
            }
        } else {
            long wallNowMs = System.currentTimeMillis();
            long evalTs = Math.abs(wallNowMs - safeTs) < REALTIME_CLOCK_WINDOW_MS
                    ? Math.max(safeTs, wallNowMs)
                    : safeTs;
            synchronized (strategyLock) {
                dispatchOrderBookUpdateLocked(tfCtx, evalTs);
            }
        }
    }

    private void dispatchOrderBookUpdateLocked(TimeframeMarketContext tfCtx, long evalTimestampMs) {
        publishProbeStateLocked(tfCtx, tfCtx.activeMarketInfo.get());
        for (int i = 0, n = tfCtx.activeInstances.size(); i < n; i++) {
            ManagedStrategyInstance inst = tfCtx.activeInstances.get(i);
            if (inst.runtimeState == StrategyRuntimeState.WAITING_FOR_RESTART) {
                continue;
            }
            try {
                inst.coreEngine.onOrderBookUpdated(evalTimestampMs);
            } catch (Throwable t) {
                inst.lastError = t.getMessage() != null ? t.getMessage() : t.getClass().getSimpleName();
                Log.errorf("Isolated error in instance %s onOrderBookUpdated: %s",
                        inst.config.instanceId(), t.getMessage());
            }
        }
    }

    private void updateAllActiveInstanceClocksLocked(long recvTimestampMs) {
        if (recvTimestampMs <= 0L) {
            return;
        }
        for (Timeframe tf : Timeframe.values()) {
            TimeframeMarketContext tfCtx = timeframeContexts.get(tf);
            for (int i = 0, n = tfCtx.activeInstances.size(); i < n; i++) {
                ManagedStrategyInstance inst = tfCtx.activeInstances.get(i);
                if (inst.runtimeState != StrategyRuntimeState.WAITING_FOR_RESTART) {
                    inst.coreEngine.setCurrentClockMs(recvTimestampMs);
                }
            }
        }
    }

    // -------------------------------------------------------------------------
    // Health, Telemetry & Status Accessors
    // -------------------------------------------------------------------------

    /**
     * Evaluates health across Data Collector-dependent strategy pipelines and all active instances.
     */
    public boolean evaluateStrategyHealth(List<String> issues) {
        int active = countActiveInstances();
        if (active == 0) {
            boolean ok = true;
            if (workersRunning.get()) {
                issues.add("Strategy workers still marked running in Collector-Only mode (0 active instances)");
                ok = false;
            }
            if (clobWsClient.hasQueuedMarketFrames() || clobWsClient.hasQueuedUserFrames()) {
                issues.add("Strategy CLOB queue has unconsumed frames in Collector-Only mode");
                ok = false;
            }
            int polyBoltDepth = polyBoltClient.getStrategyQueueDepth();
            if (polyBoltDepth > 0) {
                issues.add("Strategy PolyBolt queue depth is " + polyBoltDepth + " (> 0) in Collector-Only mode");
                ok = false;
            }
            return ok;
        }

        if (!streamsEnabled) {
            return true;
        }

        boolean ok = true;
        if (!workersRunning.get()
                || marketStrategyThread == null || !marketStrategyThread.isAlive()) {
            issues.add("Strategy worker thread (CPU #2) is not running");
            ok = false;
        }
        if (hasAnyLiveInstance()) {
            if (!liveOrderExecutionManager.isRunning()) {
                issues.add("Live order execution worker (CPU #3) is not running");
                ok = false;
            }
            if (clobUserWorkerThread == null || !clobUserWorkerThread.isAlive()) {
                issues.add("CLOB user worker thread is not running with LIVE instances active");
                ok = false;
            }
        }
        if (polyBoltClient.isEnabled()
                && (polyBoltClient.getTwapState() != ConnectionState.CONNECTED
                        || polyBoltClient.getCryptoPriceState() != ConnectionState.CONNECTED)) {
            issues.add("PolyBolt WebSocket streams are not CONNECTED");
            ok = false;
        }
        if (binanceConnector.getSpotAggTradesState() != ConnectionState.CONNECTED) {
            issues.add("Binance Spot aggTrades stream is not CONNECTED");
            ok = false;
        }
        Map<String, ConnectionState> krakenStates = krakenConnector.getConnectionStates();
        if (krakenStates.isEmpty() || krakenStates.values().stream().anyMatch(s -> s != ConnectionState.CONNECTED)) {
            issues.add("Kraken Spot trade streams are not CONNECTED");
            ok = false;
        }
        if (coinbaseConnector.getState() != ConnectionState.CONNECTED) {
            issues.add("Coinbase Spot matches stream is not CONNECTED");
            ok = false;
        }

        Map<String, ConnectionState> clobStates = clobWsClient.getConnectionStates();
        for (Timeframe tf : Timeframe.values()) {
            TimeframeMarketContext tfCtx = timeframeContexts.get(tf);
            if (!tfCtx.activeInstances.isEmpty()) {
                PolymarketMarketInfo market = tfCtx.activeMarketInfo.get();
                if (market == null || clobStates.get(market.slug()) != ConnectionState.CONNECTED) {
                    issues.add("CLOB market stream for timeframe " + tf.getCode() + " is not CONNECTED");
                    ok = false;
                }
            }
        }
        if (hasAnyLiveInstance() && clobStates.get("USER") != ConnectionState.CONNECTED) {
            issues.add("Polymarket CLOB USER stream is not CONNECTED");
            ok = false;
        }
        return ok;
    }

    /**
     * Aggregates OS, ZGC, 4-core CPU utilization, WebSocket streams, and execution metrics into {@link TelemetryDto}.
     */
    public TelemetryDto getTelemetry() {
        SystemTelemetrySnapshot sys = telemetryMonitor.getLatestOrSample(buildMonitoredThreadSpecs());
        List<WebSocketStreamTelemetry> clobStreams = clobWsClient.getStreamTelemetries();
        List<WebSocketStreamTelemetry> streams = new ArrayList<>(12);
        streams.addAll(clobStreams);
        streams.addAll(polyBoltClient.getStreamTelemetries());
        streams.addAll(binanceConnector.getStreamTelemetries());
        streams.addAll(krakenConnector.getStreamTelemetries());
        streams.addAll(coinbaseConnector.getStreamTelemetries());

        List<TelemetryHistoryPoint> history = telemetryMonitor.getHistory();
        if (history.isEmpty()) {
            recordTelemetryHistorySnapshot(sys, clobStreams);
            history = telemetryMonitor.getHistory();
        }

        long submitted = 0L;
        long filled = 0L;
        long fillEvents = 0L;
        long cancelled = 0L;
        long rejected = 0L;
        long rejectedLocal = 0L;
        long lateFills = 0L;
        double pendingSettlementUsd = 0.0;
        long staleSkipped = 0L;
        long lastAgeMs = 0L;
        long maxAgeMs = 0L;
        long lastRttMs = 0L;
        long maxRttMs = 0L;
        synchronized (strategyLock) {
            for (ManagedStrategyInstance inst : instances.values()) {
                if (inst.config.mode() != StrategyMode.LIVE) {
                    continue;
                }
                submitted += inst.coreEngine.getOrdersSubmitted();
                filled += inst.coreEngine.getOrdersFilled();
                fillEvents += inst.coreEngine.getFillEvents();
                cancelled += inst.coreEngine.getOrdersCancelled();
                rejected += inst.coreEngine.getOrdersRejected();
                rejectedLocal += inst.coreEngine.getOrdersRejectedLocal();
                lateFills += inst.coreEngine.getLatePostCancelFills();
                pendingSettlementUsd += inst.coreEngine.getPendingSettlementUsd();
                staleSkipped += inst.coreEngine.getStaleQuotesSkipped();
                lastAgeMs = Math.max(lastAgeMs, inst.coreEngine.getLastQuoteAgeMs());
                maxAgeMs = Math.max(maxAgeMs, inst.coreEngine.getMaxQuoteAgeMsObserved());
                lastRttMs = Math.max(lastRttMs, inst.coreEngine.getLastOrderRttMs());
                maxRttMs = Math.max(maxRttMs, inst.coreEngine.getMaxOrderRttMs());
            }
        }

        return new TelemetryDto(
                sys.kernelRmemMaxBytes(),
                sys.currentTcpRxQueueBytes(),
                sys.maxTcpRxQueueBytes(),
                sys.currentTcpTxQueueBytes(),
                sys.maxTcpTxQueueBytes(),
                sys.activeTcpSockets(),
                sys.tcpRcvCollapsed(),
                sys.tcpOfoQueue(),
                sys.tcpBacklogDrop(),
                sys.gcName(),
                clobWsClient.isNativeTransportEnabled(),
                clobWsClient.isOpenSslAvailable(),
                sys.processCpuLoadPct(),
                sys.maxProcessCpuLoadPct(),
                sys.systemCpuLoadPct(),
                sys.gcCount(),
                sys.totalGcPauseMs(),
                sys.usedHeapMb(),
                sys.maxHeapMb(),
                submitted,
                filled,
                fillEvents,
                cancelled,
                rejected,
                rejectedLocal,
                lateFills,
                pendingSettlementUsd,
                staleSkipped,
                conflatedQuotesCount.get(),
                lastAgeMs,
                maxAgeMs,
                lastRttMs,
                maxRttMs,
                sys.threads(),
                streams,
                telemetryMonitor.getDisconnectEvents(),
                history
        );
    }

    public void onStreamUnexpectedDisconnect(WebSocketStreamTelemetry streamSnap) {
        if (streamSnap == null) {
            return;
        }
        if ("POLYMARKET-CLOB-USER".equals(streamSnap.streamName())) {
            liveOrderExecutionManager.sweepExpiredAmbiguousCancels(System.currentTimeMillis(), true);
        }
        SystemTelemetrySnapshot sys = telemetryMonitor.getLatestOrSample(buildMonitoredThreadSpecs());
        double ioReaderCpu = extractThreadCpuPct(sys.threads(), 1);
        double strategyCpu = extractThreadCpuPct(sys.threads(), 2);
        StreamRedundancyStatus redundancy =
                clobWsClient.describeMarketStreamRedundancy(streamSnap.streamName());
        if (!redundancy.dualStream()) {
            redundancy = binanceConnector.describeStreamRedundancy(streamSnap.streamName());
        }
        String peerStateLabel = redundancy.dualStream() ? redundancy.peerState().name() : "SINGLE_STREAM";
        telemetryMonitor.recordDisconnectEvent(new WebSocketDisconnectEvent(
                System.currentTimeMillis(),
                streamSnap.streamName(),
                streamSnap.remoteAddress() != null ? streamSnap.remoteAddress() : "",
                streamSnap.lastCloseCode(),
                streamSnap.lastCloseReason(),
                streamSnap.reconnectCount(),
                redundancy.peerStreamName(),
                peerStateLabel,
                redundancy.failoverActive(),
                streamSnap.queueDepth(),
                streamSnap.maxQueueDepth(),
                streamSnap.lastQueueLagMs(),
                streamSnap.maxQueueLagMs(),
                streamSnap.lastProcessTimeUs(),
                streamSnap.maxProcessTimeUs(),
                sys.currentTcpRxQueueBytes(),
                sys.tcpRcvCollapsed(),
                sys.processCpuLoadPct(),
                ioReaderCpu,
                strategyCpu
        ));
    }

    private void recordTelemetryHistorySnapshot(SystemTelemetrySnapshot sys, List<WebSocketStreamTelemetry> clobStreams) {
        int clobQueueDepth = 0;
        long clobMaxLagMs = 0L;
        if (clobStreams != null) {
            for (WebSocketStreamTelemetry s : clobStreams) {
                if (s.streamName() != null
                        && s.streamName().startsWith("POLYMARKET-CLOB-")
                        && !s.streamName().endsWith("-USER")) {
                    clobQueueDepth = Math.max(clobQueueDepth, s.queueDepth());
                    clobMaxLagMs = Math.max(clobMaxLagMs, s.maxQueueLagMs());
                }
            }
        }
        long lastQuoteAge = 0L;
        synchronized (strategyLock) {
            for (ManagedStrategyInstance inst : instances.values()) {
                lastQuoteAge = Math.max(lastQuoteAge, inst.coreEngine.getLastQuoteAgeMs());
            }
        }
        List<ThreadUtilizationTelemetry> threads = sys.threads();
        telemetryMonitor.recordHistoryPoint(new TelemetryHistoryPoint(
                System.currentTimeMillis(),
                sys.processCpuLoadPct(),
                sys.systemCpuLoadPct(),
                extractThreadCpuPct(threads, 0),
                extractThreadCpuPct(threads, 1),
                extractThreadCpuPct(threads, 2),
                extractThreadCpuPct(threads, 3),
                sys.currentTcpRxQueueBytes(),
                clobQueueDepth,
                clobMaxLagMs,
                lastQuoteAge,
                sys.usedHeapMb()
        ));
    }

    private static double extractThreadCpuPct(List<ThreadUtilizationTelemetry> threads, int index) {
        if (threads == null || index < 0 || index >= threads.size()) {
            return 0.0;
        }
        return threads.get(index).cpuUtilizationPct();
    }

    private List<MonitoredThreadSpec> buildMonitoredThreadSpecs() {
        Thread ioReader = clobWsClient.getIoReaderThread();
        if (ioReader == null) {
            ioReader = polyBoltClient.getIoReaderThread();
        }
        return List.of(
                new MonitoredThreadSpec("vCPU #0: User WS & Control", "clob-user-worker", clobUserWorkerThread, userWorkerBusyNs.get()),
                new MonitoredThreadSpec("vCPU #1: Market WS I/O", MarketWebSocketRuntime.DEDICATED_MARKET_IO_THREAD_NAME, ioReader, -1L),
                new MonitoredThreadSpec("vCPU #2: Book & Strategy", "market-strategy-worker", marketStrategyThread, marketStrategyWorkerBusyNs.get()),
                new MonitoredThreadSpec("vCPU #3: Order Execution", "order-execution-io-worker", liveOrderExecutionManager.getWorkerThread(), liveOrderExecutionManager.getWorkerBusyNs())
        );
    }

    // -------------------------------------------------------------------------
    // Public Status Queries for UI & REST
    // -------------------------------------------------------------------------

    public List<StrategyInstanceStatusDto> getInstanceStatuses() {
        synchronized (strategyLock) {
            List<StrategyInstanceStatusDto> list = new ArrayList<>(instances.size());
            for (ManagedStrategyInstance inst : instances.values()) {
                list.add(toInstanceStatusDtoLocked(inst));
            }
            return Collections.unmodifiableList(list);
        }
    }

    public StrategyInstanceStatusDto getInstanceStatus(String instanceId) {
        ManagedStrategyInstance inst = requireInstance(instanceId);
        return toInstanceStatusDto(inst);
    }

    public List<Position> getInstancePositions(String instanceId) {
        ManagedStrategyInstance inst = requireInstance(instanceId);
        synchronized (strategyLock) {
            return List.copyOf(inst.coreEngine.getOpenPositions());
        }
    }

    public List<OpenOrder> getInstanceOpenOrders(String instanceId) {
        ManagedStrategyInstance inst = requireInstance(instanceId);
        synchronized (strategyLock) {
            return inst.coreEngine.getOpenOrders();
        }
    }

    public Map<String, TimeframeMarketStatusDto> getMarketStatuses() {
        synchronized (strategyLock) {
            Map<String, TimeframeMarketStatusDto> result = new LinkedHashMap<>();
            for (Timeframe tf : Timeframe.values()) {
                TimeframeMarketContext tfCtx = timeframeContexts.get(tf);
                PolymarketMarketInfo info = tfCtx.activeMarketInfo.get();
                PolymarketOrderBook book = tfCtx.liveOrderBook;
                long startSec = info != null ? info.startSec() : tfCtx.lastBoundaryTwapStartSec;
                long endSec = info != null ? info.endSec() : (startSec > 0L ? startSec + tfCtx.durationSeconds : 0L);
                result.put(tf.getCode(), new TimeframeMarketStatusDto(
                        tf.getCode(),
                        info != null ? info.slug() : "",
                        info != null ? info.yesTokenId() : book.getUpTokenId(),
                        info != null ? info.noTokenId() : book.getDownTokenId(),
                        startSec,
                        endSec,
                        tfCtx.lastBoundaryTwapPrice,
                        tfCtx.lastSpotPrice,
                        book.getBestBidUp(),
                        book.getBestAskUp(),
                        book.getDepth1cUp(),
                        book.getBestBidDown(),
                        book.getBestAskDown(),
                        book.getDepth1cDown()
                ));
            }
            return Collections.unmodifiableMap(result);
        }
    }

    public Map<String, Double> getTwapOpenPrices() {
        synchronized (strategyLock) {
            Map<String, Double> map = new LinkedHashMap<>();
            for (Timeframe tf : Timeframe.values()) {
                map.put(tf.getCode(), timeframeContexts.get(tf).lastBoundaryTwapPrice);
            }
            return Collections.unmodifiableMap(map);
        }
    }

    public SharedLiveWalletGuard getSharedLiveWalletGuard() {
        return sharedLiveWalletGuard;
    }

    public String getSymbol() {
        return symbol;
    }

    public int countActiveInstances() {
        synchronized (strategyLock) {
            int count = 0;
            for (ManagedStrategyInstance inst : instances.values()) {
                if (inst.config.mode() != StrategyMode.OFF) {
                    count++;
                }
            }
            return count;
        }
    }

    public int countLiveInstances() {
        synchronized (strategyLock) {
            int count = 0;
            for (ManagedStrategyInstance inst : instances.values()) {
                if (inst.config.mode() == StrategyMode.LIVE) {
                    count++;
                }
            }
            return count;
        }
    }

    public int countPaperInstances() {
        synchronized (strategyLock) {
            int count = 0;
            for (ManagedStrategyInstance inst : instances.values()) {
                if (inst.config.mode() == StrategyMode.PAPER) {
                    count++;
                }
            }
            return count;
        }
    }

    public boolean hasAnyLiveInstance() {
        return countLiveInstances() > 0;
    }

    private static final long CLOB_DEGRADED_RECONNECT_PERSIST_MS = 3_000L;
    private static final long CLOB_DEGRADED_RECONNECT_COOLDOWN_MS = 30_000L;
    private static final long CLOB_DEGRADED_START_GRACE_MS = 5_000L;
    private static final long CLOB_DEGRADED_END_CUTOFF_MS = 10_000L;

    /**
     * Immutable market snapshot used by {@link cz.polymarket.bot.monitoring.ClobLatencyProbeService}
     * to verify BBO, L2 freshness, hint consistency, and lag safety guards before dispatching {@code $0.01} canary orders.
     *
     * @param timeframe               timeframe code (e.g. {@code "5m"} or {@code "15m"})
     * @param upTokenId               active UP conditional token ID
     * @param downTokenId             active DOWN conditional token ID
     * @param bestBidUp               current effective best bid on UP token
     * @param bestAskUp               current effective best ask on UP token
     * @param bestBidDown             current effective best bid on DOWN token
     * @param bestAskDown             current effective best ask on DOWN token
     * @param hintBestBidUp           latest fresh exchange {@code best_bid_ask} hint best bid on UP (or {@code NaN})
     * @param hintBestAskUp           latest fresh exchange {@code best_bid_ask} hint best ask on UP (or {@code NaN})
     * @param hintBestBidDown         latest fresh exchange {@code best_bid_ask} hint best bid on DOWN (or {@code NaN})
     * @param hintBestAskDown         latest fresh exchange {@code best_bid_ask} hint best ask on DOWN (or {@code NaN})
     * @param tauMs                   remaining candle time in milliseconds
     * @param wsMarketLagMs           observed Polymarket CLOB market WS one-way lag in ms
     * @param depthAgeMs              age in ms since the latest genuine L2 depth update ({@code -1} if none)
     * @param depthServerLagMs        exchange-to-local lag in ms observed on the latest genuine L2 depth frame
     * @param hasDirectDepthBothSides {@code true} when both UP and DOWN raw L2 books hold at least one resting level
     * @param hasEmptyBookAnomaly     {@code true} when a sustained one-sided empty {@code book} anomaly is active
     */
    public record ProbeTargetSnapshot(
            String timeframe,
            String upTokenId,
            String downTokenId,
            double bestBidUp,
            double bestAskUp,
            double bestBidDown,
            double bestAskDown,
            double hintBestBidUp,
            double hintBestAskUp,
            double hintBestBidDown,
            double hintBestAskDown,
            long tauMs,
            long wsMarketLagMs,
            long depthAgeMs,
            long depthServerLagMs,
            boolean hasDirectDepthBothSides,
            boolean hasEmptyBookAnomaly
    ) {
    }

    /**
     * Returns whether streams are enabled and L2/EIP-712 credentials are ready for latency probing.
     *
     * @return {@code true} if baseline and canary probes can run
     */
    public boolean isLatencyProbeReady() {
        return streamsEnabled && hasProbeCredentials();
    }

    /**
     * Returns whether Polymarket L2 credentials have been initialized.
     *
     * @return {@code true} if L2 credentials are present
     */
    public boolean hasProbeCredentials() {
        PolymarketCredentials creds = this.credentials;
        return creds != null && creds.hasL2Credentials();
    }

    /**
     * Returns the currently initialized Polymarket credentials (or {@code null} if not initialized).
     *
     * @return credentials or {@code null}
     */
    public PolymarketCredentials getCredentials() {
        return this.credentials;
    }

    /**
     * Returns the currently initialized EIP-712 signer (or {@code null} if not initialized).
     *
     * @return signer or {@code null}
     */
    public PolymarketEip712Signer getEip712Signer() {
        return this.eip712Signer;
    }

    /**
     * Synchronizes runtime latency probe enablement, lazily initializing probe credentials
     * and opening or closing the {@code /ws/user} stream when no {@code LIVE} strategy is active.
     *
     * @param enabled desired probe state
     */
    public synchronized void setLatencyProbeEnabled(boolean enabled) {
        this.latencyProbeEnabled.set(enabled);
        if (!streamsEnabled) {
            return;
        }
        if (enabled && !hasProbeCredentials()) {
            tryInitializeCredentialsForProbes();
        }
        boolean anyLive = hasAnyLiveInstance();
        boolean userStreamNeeded = anyLive || (enabled && hasProbeCredentials());
        if (userStreamNeeded) {
            probeUserStreamActive.set(enabled && hasProbeCredentials());
            ensureLiveUserWorkerAndStreamRunning();
        } else {
            probeUserStreamActive.set(false);
            stopLiveUserWorkerAndStream();
        }
    }

    /**
     * Returns immutable live L2 BBO snapshots for all active, non-expired market timeframes ({@code 5m} and {@code 15m})
     * used by {@link cz.polymarket.bot.monitoring.ClobLatencyProbeService}.
     * Reads only {@code volatile} snapshots published by {@code CPU #2} with zero cross-thread races.
     *
     * @return immutable list of active {@link ProbeTargetSnapshot}s ordered by timeframe
     */
    public List<ProbeTargetSnapshot> getActiveProbeTargets() {
        if (!workersRunning.get()) {
            return List.of();
        }
        long nowMs = System.currentTimeMillis();
        Timeframe[] preferredOrder = {Timeframe.FIVE_MINUTES, Timeframe.FIFTEEN_MINUTES};
        List<ProbeTargetSnapshot> targets = new ArrayList<>(preferredOrder.length);
        for (Timeframe tf : preferredOrder) {
            TimeframeMarketContext tfCtx = timeframeContexts.get(tf);
            if (tfCtx == null || tfCtx.subscribedMarketSlug == null) {
                continue;
            }
            PublishedProbeState published = tfCtx.publishedProbeState;
            if (published == null) {
                continue;
            }
            if (published.endSec() > 0L && nowMs >= published.endSec() * 1_000L) {
                continue;
            }
            long tauMs = published.endSec() > 0L ? Math.max(0L, published.endSec() * 1_000L - nowMs) : -1L;
            long depthAgeMs = published.lastDepthUpdateTimeMs() > 0L
                    ? Math.max(0L, nowMs - published.lastDepthUpdateTimeMs())
                    : -1L;
            boolean emptyAnomaly = published.emptyBookAnomalySinceMs() > 0L
                    && (nowMs - published.emptyBookAnomalySinceMs())
                    >= CoreTradingEngine.DEFAULT_BOOK_HEALTH_EMPTY_BOOK_PERSIST_MS;
            ProbeTargetSnapshot s = published.snapshot();
            targets.add(new ProbeTargetSnapshot(
                    s.timeframe(),
                    s.upTokenId(),
                    s.downTokenId(),
                    s.bestBidUp(),
                    s.bestAskUp(),
                    s.bestBidDown(),
                    s.bestAskDown(),
                    s.hintBestBidUp(),
                    s.hintBestAskUp(),
                    s.hintBestBidDown(),
                    s.hintBestAskDown(),
                    tauMs,
                    s.wsMarketLagMs(),
                    depthAgeMs,
                    s.depthServerLagMs(),
                    s.hasDirectDepthBothSides(),
                    emptyAnomaly
            ));
        }
        return List.copyOf(targets);
    }

    private void publishProbeStateLocked(TimeframeMarketContext tfCtx, PolymarketMarketInfo info) {
        if (tfCtx == null || info == null || info.yesTokenId().isBlank() || info.noTokenId().isBlank()) {
            if (tfCtx != null) {
                tfCtx.publishedProbeState = null;
            }
            return;
        }
        PolymarketOrderBook book = tfCtx.liveOrderBook;
        if (!Objects.equals(info.yesTokenId(), book.getUpTokenId())
                || !Objects.equals(info.noTokenId(), book.getDownTokenId())) {
            tfCtx.publishedProbeState = null;
            return;
        }
        long refTs = Math.max(book.getLastUpdateTimeMs(), book.getLastDepthUpdateTimeMs());
        long hintWindowMs = PolymarketOrderBook.DEFAULT_HINT_FRESHNESS_WINDOW_MS;
        ProbeTargetSnapshot snap = new ProbeTargetSnapshot(
                tfCtx.timeframe.getCode(),
                info.yesTokenId(),
                info.noTokenId(),
                book.getBestBidUp(),
                book.getBestAskUp(),
                book.getBestBidDown(),
                book.getBestAskDown(),
                book.getHintBestBidUp(refTs, hintWindowMs),
                book.getHintBestAskUp(refTs, hintWindowMs),
                book.getHintBestBidDown(refTs, hintWindowMs),
                book.getHintBestAskDown(refTs, hintWindowMs),
                -1L,
                book.getLastObservedOneWayLatencyMs(),
                -1L,
                book.getLastDepthServerLagMs(),
                book.hasDirectDepthOnBothSides(),
                book.hasSustainedEmptyBookAnomaly(refTs, CoreTradingEngine.DEFAULT_BOOK_HEALTH_EMPTY_BOOK_PERSIST_MS)
        );
        tfCtx.publishedProbeState = new PublishedProbeState(
                snap, info.endSec(), book.getLastDepthUpdateTimeMs(), book.getEarliestEmptyBookAnomalySinceMs());
    }

    /**
     * Off-hot-path self-healing watchdog invoked once per second from {@code telemetry-maintenance-worker}
     * ({@code CPU #0}). Detects sustained CLOB orderbook desynchronization (e.g. frozen {@code price_change}
     * stream masked by {@code best_bid_ask} hints, multi-minute zombie snapshots, or persistent one-sided empty
     * {@code book} shards) and triggers a rate-limited forced reconnect of both {@code PRIMARY} and {@code BACKUP}
     * market WebSockets to acquire a fresh full L2 snapshot and rotate edge nodes.
     *
     * @param nowMs current epoch timestamp in milliseconds UTC
     */
    void checkDegradedClobBookWatchdog(long nowMs) {
        if (!streamsEnabled || nowMs <= 0L) {
            return;
        }
        for (Timeframe tf : Timeframe.values()) {
            TimeframeMarketContext tfCtx = timeframeContexts.get(tf);
            if (tfCtx == null || tfCtx.activeInstances.isEmpty()) {
                continue;
            }
            String slug = tfCtx.subscribedMarketSlug;
            PolymarketMarketInfo info = tfCtx.activeMarketInfo.get();
            if (slug == null || info == null || !slug.equals(info.slug())) {
                continue;
            }
            long startMs = info.startSec() * 1_000L;
            long endMs = info.endSec() * 1_000L;
            if (startMs <= 0L || endMs <= startMs
                    || nowMs < startMs + CLOB_DEGRADED_START_GRACE_MS
                    || nowMs > endMs - CLOB_DEGRADED_END_CUTOFF_MS) {
                continue;
            }

            String reconnectReason = null;
            synchronized (strategyLock) {
                PolymarketOrderBook book = tfCtx.liveOrderBook;
                if (book.getLastUpdateTimeMs() <= 0L && book.getLastDepthUpdateTimeMs() <= 0L) {
                    continue;
                }
                boolean healthy = book.isStreamIntegrityHealthy(
                        nowMs,
                        CoreTradingEngine.DEFAULT_BOOK_HEALTH_MAX_DEPTH_AGE_MS,
                        CoreTradingEngine.DEFAULT_BOOK_HEALTH_MAX_SERVER_LAG_MS,
                        CoreTradingEngine.DEFAULT_BOOK_HEALTH_MAX_HINT_DIVERGENCE_TICKS,
                        CoreTradingEngine.DEFAULT_BOOK_HEALTH_EMPTY_BOOK_PERSIST_MS);
                if (healthy) {
                    tfCtx.degradedSinceMs = 0L;
                    continue;
                }
                if (tfCtx.degradedSinceMs == 0L) {
                    tfCtx.degradedSinceMs = nowMs;
                    continue;
                }
                long persistedMs = nowMs - tfCtx.degradedSinceMs;
                boolean cooldownElapsed = tfCtx.lastForcedReconnectMs == 0L
                        || (nowMs - tfCtx.lastForcedReconnectMs) >= CLOB_DEGRADED_RECONNECT_COOLDOWN_MS;
                if (persistedMs >= CLOB_DEGRADED_RECONNECT_PERSIST_MS && cooldownElapsed) {
                    long depthAgeMs = book.getLastDepthUpdateTimeMs() > 0L
                            ? Math.max(0L, nowMs - book.getLastDepthUpdateTimeMs())
                            : -1L;
                    long serverLagMs = book.getLastDepthServerLagMs();
                    int hintDivTicks = book.getMaxBookHintDivergenceTicks(
                            nowMs, PolymarketOrderBook.DEFAULT_HINT_FRESHNESS_WINDOW_MS);
                    boolean emptyAnomaly = book.hasSustainedEmptyBookAnomaly(
                            nowMs, CoreTradingEngine.DEFAULT_BOOK_HEALTH_EMPTY_BOOK_PERSIST_MS);
                    reconnectReason = String.format(
                            Locale.ROOT,
                            "degraded_clob_book tf=%s persistedMs=%d depthAgeMs=%d serverLagMs=%d hintDivTicks=%d emptyAnomaly=%s",
                            tf.getCode(), persistedMs, depthAgeMs, serverLagMs, hintDivTicks, emptyAnomaly);
                    tfCtx.lastForcedReconnectMs = nowMs;
                    tfCtx.degradedSinceMs = 0L;
                    tfCtx.publishedProbeState = null;
                }
            }
            if (reconnectReason != null) {
                Log.warnf("CLOB book integrity watchdog triggering forced WS reconnect for %s (%s)",
                        slug, reconnectReason);
                clobWsClient.forceReconnectMarketStream(slug, reconnectReason);
            }
        }
    }

    /**
     * Resolves or exposes internal {@link CoreTradingEngine} for test verification.
     */
    public CoreTradingEngine getCoreEngine(String instanceId) {
        return requireInstance(instanceId).coreEngine;
    }

    // -------------------------------------------------------------------------
    // Internal Instance Construction & Execution Wiring
    // -------------------------------------------------------------------------

    private StrategyInstanceConfig buildValidatedConfigForCreate(String instanceId, StrategyInstanceRequestDto req) {
        StrategyMode mode = (req.mode() != null && !req.mode().isBlank())
                ? StrategyMode.parse(req.mode())
                : StrategyMode.PAPER;
        if (mode != StrategyMode.PAPER && mode != StrategyMode.LIVE) {
            throw new IllegalArgumentException(
                    "New strategy instance must be created in PAPER or LIVE mode, got: " + mode);
        }
        return buildValidatedConfig(instanceId, mode, mode, req, null);
    }

    private StrategyInstanceConfig buildValidatedConfigForUpdate(
            StrategyInstanceConfig existing,
            StrategyInstanceRequestDto req) {
        StrategyMode lane = existing.executionMode();
        StrategyMode requestedMode = (req.mode() != null && !req.mode().isBlank())
                ? StrategyMode.parse(req.mode())
                : existing.mode();
        if (requestedMode != StrategyMode.OFF && requestedMode != lane) {
            throw new IllegalStateException("Cannot switch " + lane + " instance '" + existing.instanceId()
                    + "' to " + requestedMode + "; executionMode is immutable");
        }
        return buildValidatedConfig(existing.instanceId(), lane, requestedMode, req, existing);
    }

    private StrategyInstanceConfig buildValidatedConfig(
            String instanceId,
            StrategyMode executionMode,
            StrategyMode mode,
            StrategyInstanceRequestDto req,
            StrategyInstanceConfig existing) {
        if (req.strategyName() == null || req.strategyName().isBlank()) {
            throw new IllegalArgumentException("strategyName cannot be blank");
        }
        Timeframe tf;
        if (req.timeframe() != null && !req.timeframe().isBlank()) {
            tf = Timeframe.fromCode(req.timeframe());
        } else if (existing != null) {
            tf = existing.timeframe();
        } else {
            tf = resolveDefaultStrategyTimeframe(req.strategyName());
        }
        double capital = req.allocatedCapitalUsd() != null
                ? req.allocatedCapitalUsd()
                : (existing != null ? existing.allocatedCapitalUsd() : defaultPaperCapital);
        double makerFee = req.makerFeeRate() != null
                ? req.makerFeeRate()
                : (existing != null ? existing.makerFeeRate() : defaultMakerFeeRate);
        long quoteAgeMs = req.maxQuoteAgeMs() != null
                ? req.maxQuoteAgeMs()
                : (existing != null ? existing.maxQuoteAgeMs() : defaultMaxQuoteAgeMs);
        long takerClobLatencyMs = req.paperTakerClobLatencyMs() != null
                ? req.paperTakerClobLatencyMs()
                : (existing != null ? existing.paperTakerClobLatencyMs() : defaultPaperTakerClobLatencyMs);
        long makerClobLatencyMs = req.paperMakerClobLatencyMs() != null
                ? req.paperMakerClobLatencyMs()
                : (existing != null ? existing.paperMakerClobLatencyMs() : defaultPaperMakerClobLatencyMs);
        long userWsLatencyMs = req.paperUserWsLatencyMs() != null
                ? req.paperUserWsLatencyMs()
                : (existing != null ? existing.paperUserWsLatencyMs() : defaultPaperUserWsLatencyMs);

        return new StrategyInstanceConfig(
                instanceId,
                req.label(),
                req.strategyName(),
                tf,
                executionMode,
                mode,
                capital,
                makerFee,
                quoteAgeMs,
                takerClobLatencyMs,
                makerClobLatencyMs,
                userWsLatencyMs,
                req.strategyParams()
        );
    }

    private Timeframe resolveDefaultStrategyTimeframe(String strategyName) {
        try {
            String code = strategyParameterService.getStrategyMetadata(strategyName).timeframe();
            if (code != null && !code.isBlank()) {
                return Timeframe.fromCode(code);
            }
        } catch (IllegalArgumentException ignored) {
            // Unknown strategy is validated immediately downstream by instantiateStrategy(...)
        }
        return Timeframe.FIFTEEN_MINUTES;
    }

    private ManagedStrategyInstance buildManagedInstance(StrategyInstanceConfig config) {
        ConfiguredStrategy configured = strategyParameterService.instantiateStrategy(
                config.strategyName(), config.timeframe(), config.strategyParams());
        TradingStrategy strategy = configured.strategy();
        TimeframeMarketContext tfCtx = timeframeContexts.get(config.timeframe());

        boolean isLive = config.mode() == StrategyMode.LIVE;
        boolean isPaper = config.mode() == StrategyMode.PAPER;
        PolymarketOrderBook instanceBook;
        PolymarketOrderBook privatePaperBook = null;
        SimulatedClobExecutionEngine paperSim = null;
        ReplayClobLatencyModel paperReplayLatencyModel = null;

        if (isPaper) {
            privatePaperBook = new PolymarketOrderBook();
            privatePaperBook.copyRawExchangeBookFrom(tfCtx.liveOrderBook);
            instanceBook = privatePaperBook;
            paperSim = new SimulatedClobExecutionEngine(
                    privatePaperBook,
                    config.paperTakerClobLatencyMs(),
                    config.paperMakerClobLatencyMs(),
                    config.paperUserWsLatencyMs()
            );
            if (defaultPaperMaxTakerClobLatencyMs > config.paperTakerClobLatencyMs()) {
                paperSim.setMaxTakerClobLatencyMs(defaultPaperMaxTakerClobLatencyMs);
            }
            ClobLatencyModelConfig latencyCfg = ClobLatencyModelConfig.ofPreset(
                    defaultPaperClobLatencyMode, defaultPaperClobLatencyPreset, ClobLatencyModelConfig.DEFAULT_SEED);
            ClobLatencyModel activeLatencyModel = null;
            if (latencyCfg.mode() == ClobLatencyMode.HEURISTIC_ONLY) {
                activeLatencyModel = new HeuristicClobLatencyModel(latencyCfg);
            } else if (latencyCfg.mode() == ClobLatencyMode.REPLAY_WITH_HEURISTIC_FALLBACK) {
                paperReplayLatencyModel = new ReplayClobLatencyModel(new HeuristicClobLatencyModel(latencyCfg));
                List<OrderLatencySample> recentBaselines = latencyTracker.getRecentBaselineTimeSamples(
                        ReplayClobLatencyModel.BASELINE_WINDOW_SIZE);
                for (OrderLatencySample b : recentBaselines) {
                    int rttMs = (int) Math.min(Integer.MAX_VALUE, Math.max(1L, Math.round(b.totalRttMs())));
                    paperReplayLatencyModel.recordObservedSample(
                            b.timestampMs(),
                            ReplayClobLatencyModel.CAT_BASELINE_TIME,
                            ReplayClobLatencyModel.SRC_PROBE,
                            rttMs,
                            -1,
                            ReplayClobLatencyModel.OUTCOME_NORMAL);
                }
                activeLatencyModel = paperReplayLatencyModel;
            }
            if (activeLatencyModel != null) {
                paperSim.setClobLatencyModel(activeLatencyModel);
            }
        } else {
            instanceBook = tfCtx.liveOrderBook;
        }

        if (isLive) {
            tradeHistoryRepository.getOrCreateStore(
                    config.instanceId(), config.executionMode(), config.allocatedCapitalUsd());
        }
        double startingBalance = isPaper
                ? tradeHistoryRepository.getOrCreateStore(
                        config.instanceId(), config.executionMode(), config.allocatedCapitalUsd()).getCurrentBalance()
                : (isLive ? config.allocatedCapitalUsd() : 0.0);

        CoreTradingEngine core = new CoreTradingEngine(
                instanceBook,
                spotStreamProcessor.getIndicators(),
                strategy,
                symbol,
                startingBalance
        );
        core.setInitialCapitalUsd(config.allocatedCapitalUsd());
        core.setMaxQuoteAgeMs(config.maxQuoteAgeMs());
        core.setMakerFeeRate(config.makerFeeRate());
        core.setEnforceClobMinimums(true);
        core.setTradingEnabled(config.mode() != StrategyMode.OFF);
        if (isPaper) {
            core.setExternalLiveOwnUpDepthLookup(tfCtx.liveOwnUpDepthLookup);
            paperSim.setExternalLiveOwnUpDepthLookup(tfCtx.liveOwnUpDepthLookup);
            core.setMergeSettlementDelayMs(CoreTradingEngine.DEFAULT_MERGE_SETTLEMENT_DELAY_MS);
            core.setRedeemSettlementDelayMs(CoreTradingEngine.DEFAULT_REDEEM_SETTLEMENT_DELAY_MS);
            if (paperSim.getClobLatencyModel() != null) {
                paperSim.setSyntheticProbeSink((ts, rtt, wsLag) ->
                        core.recordClobLatencySample(ts, rtt, wsLag, true));
            }
        } else if (isLive) {
            core.setExternalLiveOwnUpDepthLookup(tfCtx.liveOwnUpDepthLookup);
        }

        ManagedStrategyInstance inst = new ManagedStrategyInstance(
                config,
                config.mode() == StrategyMode.OFF ? StrategyRuntimeState.STOPPED : StrategyRuntimeState.RUNNING,
                strategy,
                core,
                privatePaperBook,
                paperSim,
                paperReplayLatencyModel,
                configured.effectiveParams(),
                configured.appliedOverrides()
        );

        core.setTradeLifecycleListener(new InstanceTradeLifecycleBridge(inst));
        if (isLive) {
            core.setCollateralReservationGuard(config.instanceId(), sharedLiveWalletGuard);
            OrderExecutionGateway liveGw = new InstanceLiveExecutionGateway(inst, tfCtx);
            inst.executionGateway = liveGw;
            core.setExecutionGateway(liveGw);
        } else if (isPaper) {
            paperSim.bind(
                    (targetTsMs, action) -> schedulePaperAction(inst, targetTsMs, action),
                    (report, reportTsMs, totalRttMs) -> onPaperSimulatedReport(inst, report, reportTsMs, totalRttMs)
            );
            inst.executionGateway = paperSim;
            core.setExecutionGateway(paperSim);
        } else {
            core.detachIndicatorListeners();
        }
        return inst;
    }

    private void registerInstanceIntoContext(ManagedStrategyInstance inst) {
        if (inst.config.mode() == StrategyMode.OFF) {
            return;
        }
        TimeframeMarketContext tfCtx = timeframeContexts.get(inst.config.timeframe());
        if (!tfCtx.activeInstances.contains(inst)) {
            tfCtx.activeInstances.add(inst);
        }
        if (inst.config.mode() == StrategyMode.PAPER && !tfCtx.activePaperInstances.contains(inst)) {
            tfCtx.activePaperInstances.add(inst);
        } else if (inst.config.mode() == StrategyMode.LIVE && !tfCtx.activeLiveInstances.contains(inst)) {
            tfCtx.activeLiveInstances.add(inst);
        }
    }

    private void detachInstanceFromContextAndIndicators(ManagedStrategyInstance inst) {
        TimeframeMarketContext tfCtx = timeframeContexts.get(inst.config.timeframe());
        tfCtx.activeInstances.remove(inst);
        tfCtx.activePaperInstances.remove(inst);
        tfCtx.activeLiveInstances.remove(inst);
        inst.coreEngine.detachIndicatorListeners();
        inst.coreEngine.setTradingEnabled(false);
    }

    private void seedInstanceFromActiveContextLocked(ManagedStrategyInstance inst) {
        TimeframeMarketContext tfCtx = timeframeContexts.get(inst.config.timeframe());
        if (inst.privatePaperBook != null) {
            inst.privatePaperBook.copyRawExchangeBookFrom(tfCtx.liveOrderBook);
        }
        PolymarketMarketInfo market = tfCtx.activeMarketInfo.get();
        long activeStartSec = 0L;
        if (market != null) {
            activeStartSec = market.startSec();
            double activeTargetPrice = (tfCtx.lastBoundaryTwapStartSec == activeStartSec)
                    ? tfCtx.lastBoundaryTwapPrice
                    : 0.0;
            inst.coreEngine.beginCandleCycle(
                    activeStartSec,
                    market.endSec(),
                    activeTargetPrice,
                    market.yesTokenId(),
                    market.noTokenId(),
                    true
            );
            updatePaperActiveCandleEndMs(inst, market.endSec());
        } else if (tfCtx.lastBoundaryTwapStartSec > 0L) {
            activeStartSec = tfCtx.lastBoundaryTwapStartSec;
            long candleEndSec = activeStartSec + tfCtx.durationSeconds;
            inst.coreEngine.beginCandleCycle(
                    activeStartSec,
                    candleEndSec,
                    tfCtx.lastBoundaryTwapPrice,
                    tfCtx.liveOrderBook.getUpTokenId(),
                    tfCtx.liveOrderBook.getDownTokenId(),
                    true
            );
            updatePaperActiveCandleEndMs(inst, candleEndSec);
        }
        if (activeStartSec > 0L && inst.coreEngine.getTwapOpenPrice() > 0.0) {
            if (tfCtx.gammaPriceToBeatVerifiedStartSec == activeStartSec) {
                inst.coreEngine.applyAuthoritativeTargetPrice(
                        activeStartSec,
                        inst.coreEngine.getTwapOpenPrice(),
                        computeContextDeliveryMs(tfCtx, activeStartSec));
            } else {
                inst.coreEngine.replayActiveCandleTargetPriceIfPresent();
            }
        }
        if (tfCtx.lastSpotPrice > 0.0 && tfCtx.lastCryptoPriceOracleTsMs > 0L) {
            inst.coreEngine.onPolyBoltCryptoPrice(
                    tfCtx.lastCryptoPriceOracleTsMs, symbol, "cached-seed", tfCtx.lastSpotPrice, tfCtx.lastCryptoPriceOracleTsMs);
        }
    }

    private long computeContextDeliveryMs(TimeframeMarketContext tfCtx, long candleStartSec) {
        long boundaryTsMs = candleStartSec * 1_000L;
        long oracleTs = Math.max(tfCtx.lastTwapOracleTsMs, tfCtx.lastCryptoPriceOracleTsMs);
        long deliveryMs = Math.max(oracleTs, boundaryTsMs + 1L);
        return streamsEnabled ? Math.max(deliveryMs, System.currentTimeMillis()) : deliveryMs;
    }

    private void disableInstanceFailSafeLocked(ManagedStrategyInstance inst, String warning) {
        detachInstanceFromContextAndIndicators(inst);
        sharedLiveWalletGuard.releaseAllForInstance(inst.config.instanceId());
        inst.config = inst.config.withMode(StrategyMode.OFF);
        inst.runtimeState = StrategyRuntimeState.STOPPED;
        inst.reconciliationWarning = warning;
        inst.coreEngine.setExecutionGateway(null);
    }

    private int cancelInstanceOrdersInternal(ManagedStrategyInstance inst, String reason) {
        List<String> clientIds = new ArrayList<>();
        List<String> clobIds = new ArrayList<>();
        LiveMarketTelemetryContext mktCtx = LiveMarketTelemetryContext.EMPTY;
        synchronized (strategyLock) {
            TimeframeMarketContext tfCtx = timeframeContexts.get(inst.config.timeframe());
            if (tfCtx != null) {
                PolymarketMarketInfo info = tfCtx.activeMarketInfo.get();
                long nowMs = System.currentTimeMillis();
                long tauMs = (info != null && info.endSec() > 0L)
                        ? Math.max(0L, info.endSec() * 1_000L - nowMs)
                        : -1L;
                mktCtx = new LiveMarketTelemetryContext(
                        tfCtx.timeframe.getCode(), tauMs, tfCtx.liveOrderBook.getLastObservedOneWayLatencyMs());
            }
            List<OpenOrder> open = inst.coreEngine.getOpenOrders();
            for (OpenOrder o : open) {
                clientIds.add(o.clientOrderId());
                if (o.clobOrderId() != null && !o.clobOrderId().isBlank()) {
                    clobIds.add(o.clobOrderId());
                }
            }
            if (!open.isEmpty()) {
                inst.coreEngine.cancelAllOrders();
            }
        }
        if (inst.config.mode() == StrategyMode.LIVE) {
            liveOrderExecutionManager.enqueueCancelStrategy(new LiveExecutionTask.CancelStrategyOrdersTask(
                    inst.config.instanceId(),
                    clientIds,
                    clobIds,
                    System.currentTimeMillis(),
                    mktCtx
            ));
        } else if (inst.config.mode() == StrategyMode.PAPER && inst.paperExecutionEngine != null && clientIds.isEmpty()) {
            inst.paperExecutionEngine.clearAllRestingOrders();
        }
        Log.infof("Cancelled %d order(s) for instance %s (%s)", clientIds.size(), inst.config.instanceId(), reason);
        return clientIds.size();
    }

    private void schedulePaperAction(ManagedStrategyInstance inst, long targetTimestampMs, Runnable action) {
        if (vertx == null) {
            action.run();
            return;
        }
        long nowRefMs;
        synchronized (strategyLock) {
            long clockMs = inst.coreEngine.getCurrentClockMs();
            long wallNow = System.currentTimeMillis();
            nowRefMs = (clockMs > 0L && Math.abs(wallNow - clockMs) >= REALTIME_CLOCK_WINDOW_MS) ? clockMs : wallNow;
        }
        long diffMs = targetTimestampMs - nowRefMs;
        if (diffMs <= 0L) {
            action.run();
            return;
        }
        vertx.setTimer(Math.max(1L, diffMs), id -> {
            if (inst.config.mode() != StrategyMode.PAPER) {
                return;
            }
            Thread stratWorker = this.marketStrategyThread;
            if (workersRunning.get() && stratWorker != null && Thread.currentThread() != stratWorker) {
                paperTimerTaskQueue.offer(action);
                LockSupport.unpark(stratWorker);
            } else {
                synchronized (strategyLock) {
                    if (inst.config.mode() == StrategyMode.PAPER) {
                        action.run();
                    }
                }
            }
        });
    }

    private void onPaperSimulatedReport(
            ManagedStrategyInstance inst, ExecutionReport report, long reportTimestampMs, long totalRttMs) {
        synchronized (strategyLock) {
            if (inst.config.mode() != StrategyMode.PAPER) {
                return;
            }
            try {
                inst.coreEngine.onExecutionReport(report, reportTimestampMs, totalRttMs);
            } catch (Throwable t) {
                inst.lastError = t.getMessage() != null ? t.getMessage() : t.getClass().getSimpleName();
                Log.errorf("Isolated error in PAPER instance %s onExecutionReport: %s",
                        inst.config.instanceId(), t.getMessage());
            }
        }
    }

    private void onAsyncExecutionQueued() {
        Thread stratWorker = this.marketStrategyThread;
        if (workersRunning.get() && stratWorker != null && Thread.currentThread() != stratWorker) {
            LockSupport.unpark(stratWorker);
            return;
        }
        CompletedExecution completed;
        while ((completed = executionReportQueue.poll()) != null) {
            deliverExecutionToInstanceLockedSafe(completed);
        }
    }

    private static void updatePaperActiveCandleEndMs(ManagedStrategyInstance inst, long candleEndSec) {
        if (inst.paperExecutionEngine != null && candleEndSec > 0L) {
            inst.paperExecutionEngine.setActiveCandleEndMs(candleEndSec * 1_000L);
        }
    }

    private void onFastClobLatencyObserved(
            OrderLatencyCategory category,
            OrderLatencySource source,
            String timeframe,
            long timestampMs,
            long rttMs,
            long wsExtraLagMs,
            boolean timedOut) {
        ClobLatencyFeedback feedback = new ClobLatencyFeedback(
                category, source, timeframe, timestampMs, rttMs, wsExtraLagMs, timedOut);
        Thread stratWorker = this.marketStrategyThread;
        if (workersRunning.get() && stratWorker != null && Thread.currentThread() != stratWorker) {
            clobLatencyFeedbackQueue.offer(feedback);
            LockSupport.unpark(stratWorker);
        } else {
            deliverClobLatencyFeedbackLockedSafe(feedback);
        }
    }

    private void deliverClobLatencyFeedbackLockedSafe(ClobLatencyFeedback feedback) {
        OrderLatencyCategory cat = feedback.category();
        OrderLatencySource src = feedback.source();
        if (cat == null || src == null) {
            return;
        }
        boolean isProbe = src == OrderLatencySource.PROBE;
        boolean isMakerCat = cat == OrderLatencyCategory.MAKER_PLACE || cat == OrderLatencyCategory.MAKER_CANCEL;
        boolean feedLiveCongestion = isMakerCat || (cat == OrderLatencyCategory.TAKER_ORDER && !isProbe);
        boolean feedPaperCongestion = isProbe && isMakerCat;
        byte replayCatCode = toReplayCategoryCode(cat);
        byte replaySrcCode = isProbe ? ReplayClobLatencyModel.SRC_PROBE : ReplayClobLatencyModel.SRC_LIVE_ORDER;
        int replayRtt = feedback.rttMs() >= 0L ? (int) Math.min(Integer.MAX_VALUE, feedback.rttMs()) : -1;
        int replayWsLag = feedback.wsExtraLagMs() >= 0L ? (int) Math.min(Integer.MAX_VALUE, feedback.wsExtraLagMs()) : -1;
        byte replayOutcome = feedback.timedOut()
                ? ReplayClobLatencyModel.OUTCOME_TIMEOUT_500
                : ReplayClobLatencyModel.OUTCOME_NORMAL;

        synchronized (strategyLock) {
            String fbTf = feedback.timeframe();
            boolean hasTfFilter = fbTf != null && !fbTf.isBlank();
            for (ManagedStrategyInstance inst : instances.values()) {
                if (hasTfFilter && !fbTf.equalsIgnoreCase(inst.config.timeframe().getCode())) {
                    continue;
                }
                if (inst.config.mode() == StrategyMode.LIVE) {
                    if (feedLiveCongestion) {
                        inst.coreEngine.recordClobLatencySample(
                                feedback.timestampMs(),
                                feedback.rttMs(),
                                feedback.wsExtraLagMs(),
                                isProbe);
                    }
                } else if (inst.config.mode() == StrategyMode.PAPER && inst.paperReplayLatencyModel != null) {
                    if (replayCatCode != 0) {
                        inst.paperReplayLatencyModel.recordObservedSample(
                                feedback.timestampMs(),
                                replayCatCode,
                                replaySrcCode,
                                replayRtt,
                                replayWsLag,
                                replayOutcome);
                    }
                    if (feedPaperCongestion) {
                        inst.coreEngine.recordClobLatencySample(
                                feedback.timestampMs(),
                                feedback.rttMs(),
                                feedback.wsExtraLagMs(),
                                true);
                    }
                }
            }
        }
    }

    private static byte toReplayCategoryCode(OrderLatencyCategory category) {
        return switch (category) {
            case MAKER_PLACE -> ReplayClobLatencyModel.CAT_MAKER_PLACE;
            case MAKER_CANCEL -> ReplayClobLatencyModel.CAT_MAKER_CANCEL;
            case TAKER_ORDER -> ReplayClobLatencyModel.CAT_TAKER_ORDER;
            case BASELINE_TIME -> ReplayClobLatencyModel.CAT_BASELINE_TIME;
            default -> 0;
        };
    }

    private void deliverExecutionToInstanceLockedSafe(CompletedExecution completed) {
        synchronized (strategyLock) {
            ManagedStrategyInstance inst = instances.get(completed.instanceId());
            if (inst == null) {
                return;
            }
            try {
                ExecutionReport report = completed.report();
                String clientId = report != null ? report.clientOrderId() : null;
                boolean wasActive = clientId != null && inst.coreEngine.hasActiveOrder(clientId);
                inst.coreEngine.onExecutionReport(report, completed.timestampMs(), completed.rttMs());
                if (wasActive && !inst.coreEngine.hasActiveOrder(clientId)) {
                    liveOrderExecutionManager.markOrderTerminatedViaWs(clientId, report.exchangeOrderId());
                }
            } catch (Throwable t) {
                inst.lastError = t.getMessage() != null ? t.getMessage() : t.getClass().getSimpleName();
                Log.errorf("Isolated error delivering execution report to %s: %s",
                        inst.config.instanceId(), t.getMessage());
            }
        }
    }

    private StrategyInstanceStatusDto toInstanceStatusDto(ManagedStrategyInstance inst) {
        synchronized (strategyLock) {
            return toInstanceStatusDtoLocked(inst);
        }
    }

    private StrategyInstanceStatusDto toInstanceStatusDtoLocked(ManagedStrategyInstance inst) {
        PerformanceMetrics metrics = tradeHistoryRepository.getMetricsReadOnly(
                inst.config.instanceId(), inst.config.executionMode(), inst.config.allocatedCapitalUsd());
        return new StrategyInstanceStatusDto(
                inst.config,
                inst.runtimeState,
                inst.effectiveParams,
                inst.appliedOverrides,
                inst.coreEngine.getCashBalanceUsd(),
                inst.coreEngine.getRealizedEquityUsd(),
                inst.coreEngine.getReservedBuyCollateralUsd(),
                inst.coreEngine.getPendingSettlementUsd(),
                List.copyOf(inst.coreEngine.getOpenPositions()),
                inst.coreEngine.getOpenOrders(),
                metrics,
                inst.coreEngine.getOrdersSubmitted(),
                inst.coreEngine.getOrdersFilled(),
                inst.coreEngine.getFillEvents(),
                inst.coreEngine.getOrdersCancelled(),
                inst.coreEngine.getOrdersRejected(),
                inst.coreEngine.getOrdersRejectedLocal(),
                inst.coreEngine.getLatePostCancelFills(),
                inst.coreEngine.getLastOrderRttMs(),
                inst.coreEngine.isClobCongestionTripped(),
                inst.coreEngine.getClobEmaRttMs(),
                inst.coreEngine.getClobCongestionTripCount(),
                inst.reconciliationWarning,
                inst.lastError
        );
    }

    private ManagedStrategyInstance requireInstance(String instanceId) {
        if (instanceId == null || instanceId.isBlank()) {
            throw new IllegalArgumentException("instanceId cannot be blank");
        }
        ManagedStrategyInstance inst = instances.get(instanceId.trim());
        if (inst == null) {
            throw new IllegalArgumentException("Unknown strategy instance: " + instanceId);
        }
        return inst;
    }

    private String generateInstanceId(String strategyName, String timeframe) {
        String base = (strategyName != null ? strategyName : "strategy")
                .replace("Strategy", "")
                .replaceAll("[^A-Za-z0-9]", "")
                .toLowerCase(Locale.ROOT);
        if (base.isEmpty()) {
            base = "strat";
        }
        String tfPart = (timeframe != null && !timeframe.isBlank()) ? timeframe.trim().toLowerCase(Locale.ROOT) : "15m";
        String suffix = UUID.randomUUID().toString().substring(0, 6);
        String candidate = base + "-" + tfPart + "-" + suffix;
        return candidate.length() > 64 ? candidate.substring(0, 64) : candidate;
    }

    private boolean hasStagedBookEval() {
        for (Timeframe tf : Timeframe.values()) {
            if (timeframeContexts.get(tf).stagedBookEvalTsMs.get() > 0L) {
                return true;
            }
        }
        return false;
    }

    private void ensureSignerReady() {
        if (credentials == null || eip712Signer == null) {
            initializeCredentialsAndSigner();
        }
        if (credentials == null || !credentials.isCompleteForTrading() || eip712Signer == null) {
            throw new IllegalStateException("Live Polymarket credentials or signer not configured");
        }
    }

    private void unparkAllWorkers() {
        LockSupport.unpark(clobUserWorkerThread);
        LockSupport.unpark(marketStrategyThread);
        LockSupport.unpark(telemetryMaintenanceThread);
    }

    private static void joinQuietly(Thread thread) {
        if (thread == null || thread == Thread.currentThread()) {
            return;
        }
        try {
            thread.join(1_000L);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // -------------------------------------------------------------------------
    // Internal Supporting Types
    // -------------------------------------------------------------------------

    private record PublishedProbeState(
            ProbeTargetSnapshot snapshot,
            long endSec,
            long lastDepthUpdateTimeMs,
            long emptyBookAnomalySinceMs) {
    }

    private final class TimeframeMarketContext {
        final Timeframe timeframe;
        final long durationSeconds;
        final PolymarketOrderBook liveOrderBook = new PolymarketOrderBook();
        final TimeframeClobBookSink clobBookSink;
        final AtomicReference<PolymarketMarketInfo> activeMarketInfo = new AtomicReference<>();
        final AtomicReference<PolymarketMarketInfo> prefetchedNextMarketInfo = new AtomicReference<>();
        final ConcurrentHashMap<Long, PolymarketMarketInfo> marketInfoByStartSec = new ConcurrentHashMap<>(8);
        final AtomicLong stagedBookEvalTsMs = new AtomicLong(0L);
        final CopyOnWriteArrayList<ManagedStrategyInstance> activeInstances = new CopyOnWriteArrayList<>();
        final CopyOnWriteArrayList<ManagedStrategyInstance> activePaperInstances = new CopyOnWriteArrayList<>();
        final CopyOnWriteArrayList<ManagedStrategyInstance> activeLiveInstances = new CopyOnWriteArrayList<>();
        final PolymarketOrderBook.OwnDepthLookup liveOwnUpDepthLookup = this::sumLiveInstancesRestingSharesOnUpBook;
        final Object boundaryTimerLock = new Object();
        volatile String subscribedMarketSlug;
        volatile PublishedProbeState publishedProbeState;
        long degradedSinceMs = 0L;
        long lastForcedReconnectMs = 0L;
        long boundaryRotationTimerId = -1L;
        long boundaryRotationTargetSec = 0L;
        volatile long lastBoundaryTwapStartSec = 0L;
        volatile double lastBoundaryTwapPrice = 0.0;
        volatile long lastBoundaryTwapOffsetMs = Long.MAX_VALUE;
        volatile long gammaPriceToBeatVerifiedStartSec = 0L;
        volatile double lastSpotPrice = 0.0;
        volatile long lastCryptoPriceOracleTsMs = -1L;
        volatile long lastTwapOracleTsMs = -1L;

        TimeframeMarketContext(Timeframe timeframe) {
            this.timeframe = timeframe;
            this.durationSeconds = timeframe.getDurationSeconds();
            this.clobBookSink = new TimeframeClobBookSink(this);
        }

        double sumLiveInstancesRestingSharesOnUpBook(boolean isUpBid, int upTick) {
            double total = 0.0;
            for (int i = 0, n = activeLiveInstances.size(); i < n; i++) {
                total += activeLiveInstances.get(i).coreEngine.sumOwnRestingSharesOnUpBook(isUpBid, upTick);
            }
            return total;
        }

        void rememberMarketInfo(PolymarketMarketInfo info) {
            if (info != null && info.startSec() > 0L) {
                marketInfoByStartSec.put(info.startSec(), info);
                if (marketInfoByStartSec.size() > 32) {
                    long minKey = Long.MAX_VALUE;
                    for (Long k : marketInfoByStartSec.keySet()) {
                        if (k < minKey) {
                            minKey = k;
                        }
                    }
                    if (minKey < Long.MAX_VALUE) {
                        marketInfoByStartSec.remove(minKey);
                    }
                }
            }
        }
    }

    private static final class ManagedStrategyInstance {
        volatile StrategyInstanceConfig config;
        volatile StrategyRuntimeState runtimeState;
        volatile String reconciliationWarning = "";
        volatile String lastError = "";
        final TradingStrategy strategy;
        final CoreTradingEngine coreEngine;
        final PolymarketOrderBook privatePaperBook;
        final SimulatedClobExecutionEngine paperExecutionEngine;
        final ReplayClobLatencyModel paperReplayLatencyModel;
        final Map<String, Object> effectiveParams;
        final Map<String, Object> appliedOverrides;
        volatile OrderExecutionGateway executionGateway;

        ManagedStrategyInstance(
                StrategyInstanceConfig config,
                StrategyRuntimeState runtimeState,
                TradingStrategy strategy,
                CoreTradingEngine coreEngine,
                PolymarketOrderBook privatePaperBook,
                SimulatedClobExecutionEngine paperExecutionEngine,
                ReplayClobLatencyModel paperReplayLatencyModel,
                Map<String, Object> effectiveParams,
                Map<String, Object> appliedOverrides) {
            this.config = config;
            this.runtimeState = runtimeState;
            this.strategy = strategy;
            this.coreEngine = coreEngine;
            this.privatePaperBook = privatePaperBook;
            this.paperExecutionEngine = paperExecutionEngine;
            this.paperReplayLatencyModel = paperReplayLatencyModel;
            this.effectiveParams = effectiveParams;
            this.appliedOverrides = appliedOverrides;
        }
    }

    private final class InstanceLiveExecutionGateway implements OrderExecutionGateway {
        private final ManagedStrategyInstance inst;
        private final TimeframeMarketContext tfCtx;

        InstanceLiveExecutionGateway(ManagedStrategyInstance inst, TimeframeMarketContext tfCtx) {
            this.inst = inst;
            this.tfCtx = tfCtx;
        }

        @Override
        public void executeOrder(
                OrderCommand command, TradeDirection side, boolean isBuy,
                int limitPriceMc, double normalizedShares, long submitTimestampMs) {
            String clobTokenId = resolveClobTokenId(command, side, isBuy);
            liveOrderExecutionManager.enqueueSubmit(new LiveExecutionTask.SubmitOrderTask(
                    inst.config.instanceId(), command, side, isBuy,
                    limitPriceMc, normalizedShares, submitTimestampMs, clobTokenId,
                    captureMarketContext()));
        }

        @Override
        public void executeOrdersBatch(List<BatchOrderItem> items, long submitTimestampMs) {
            if (items == null || items.isEmpty()) {
                return;
            }
            if (items.size() == 1) {
                BatchOrderItem single = items.getFirst();
                executeOrder(single.command(), single.side(), single.isBuy(),
                        single.limitPriceMc(), single.normalizedShares(), submitTimestampMs);
                return;
            }
            LiveMarketTelemetryContext mktCtx = captureMarketContext();
            List<LiveExecutionTask.SubmitOrderTask> tasks = new ArrayList<>(items.size());
            for (BatchOrderItem item : items) {
                String tokId = resolveClobTokenId(item.command(), item.side(), item.isBuy());
                tasks.add(new LiveExecutionTask.SubmitOrderTask(
                        inst.config.instanceId(), item.command(), item.side(), item.isBuy(),
                        item.limitPriceMc(), item.normalizedShares(), submitTimestampMs, tokId, mktCtx));
            }
            liveOrderExecutionManager.enqueueSubmitBatch(new LiveExecutionTask.SubmitOrdersBatchTask(
                    inst.config.instanceId(), Collections.unmodifiableList(tasks), submitTimestampMs));
        }

        @Override
        public void cancelOrder(String clientOrderId, String clobOrderId, long cancelTimestampMs) {
            liveOrderExecutionManager.enqueueCancel(new LiveExecutionTask.CancelOrderTask(
                    inst.config.instanceId(), clientOrderId, clobOrderId, cancelTimestampMs,
                    captureMarketContext()));
        }

        @Override
        public void cancelOrdersBatch(List<String> clientOrderIds, List<String> clobOrderIds, long cancelTimestampMs) {
            if (clientOrderIds == null || clientOrderIds.isEmpty()) {
                return;
            }
            if (clientOrderIds.size() == 1) {
                String clobId = (clobOrderIds != null && !clobOrderIds.isEmpty()) ? clobOrderIds.getFirst() : "";
                cancelOrder(clientOrderIds.getFirst(), clobId, cancelTimestampMs);
                return;
            }
            liveOrderExecutionManager.enqueueCancelBatch(new LiveExecutionTask.CancelOrdersBatchTask(
                    inst.config.instanceId(), clientOrderIds, clobOrderIds, cancelTimestampMs,
                    captureMarketContext()));
        }

        @Override
        public void cancelAllOrders(List<String> clientOrderIds, List<String> clobOrderIds, long cancelTimestampMs) {
            liveOrderExecutionManager.enqueueCancelStrategy(new LiveExecutionTask.CancelStrategyOrdersTask(
                    inst.config.instanceId(), clientOrderIds, clobOrderIds, cancelTimestampMs,
                    captureMarketContext()));
        }

        private LiveMarketTelemetryContext captureMarketContext() {
            PolymarketMarketInfo info = tfCtx.activeMarketInfo.get();
            long nowMs = System.currentTimeMillis();
            long tauMs = (info != null && info.endSec() > 0L)
                    ? Math.max(0L, info.endSec() * 1_000L - nowMs)
                    : -1L;
            long wsLag = tfCtx.liveOrderBook.getLastObservedOneWayLatencyMs();
            return new LiveMarketTelemetryContext(tfCtx.timeframe.getCode(), tauMs, wsLag);
        }

        @Override
        public boolean supportsLivePositionSettlement() {
            return relayerClient.isConfigured();
        }

        @Override
        public void executeMergePositions(long wholeShares, long timestampMs) {
            long mergeCandleStartSec = inst.coreEngine.getActiveCandleStartSec();
            PolymarketMarketInfo info = resolveMarketInfoForCandle(tfCtx, mergeCandleStartSec);
            String condId = info != null && info.conditionId() != null ? info.conditionId().trim() : "";
            String yesId = info != null ? info.yesTokenId() : "";
            String noId = info != null ? info.noTokenId() : "";
            boolean hasIdentifiers = PolymarketRelayerClient.isProtocolV2Market(condId, yesId, noId) || !condId.isEmpty();
            if (!hasIdentifiers || !relayerClient.isConfigured()) {
                deliverSettlementActionToInstance(inst, () -> inst.coreEngine.onLiveMergeCompleted(wholeShares * 1.00, false));
                return;
            }
            long initialDelayMs = streamsEnabled ? 5_000L : 25L;
            scheduleMergeAttempt(inst, mergeCandleStartSec, condId, yesId, noId, wholeShares, initialDelayMs, 0);
        }

        @Override
        public void scheduleRedeemPositions(long settledCandleStartSec, double expectedPayoutUsd, long resolutionTimestampMs) {
            PolymarketMarketInfo info = resolveMarketInfoForCandle(tfCtx, settledCandleStartSec);
            String condId = info != null && info.conditionId() != null ? info.conditionId().trim() : "";
            String yesId = info != null ? info.yesTokenId() : "";
            String noId = info != null ? info.noTokenId() : "";
            boolean hasIdentifiers = PolymarketRelayerClient.isProtocolV2Market(condId, yesId, noId) || !condId.isEmpty();
            if (!hasIdentifiers || !relayerClient.isConfigured()) {
                deliverSettlementActionToInstance(inst,
                        () -> inst.coreEngine.onLiveRedeemCompleted(settledCandleStartSec, expectedPayoutUsd));
                return;
            }
            long initialDelayMs = streamsEnabled ? 20_000L : 50L;
            redeemedConditionKeys.add(conditionKey(condId, yesId));
            enqueueCoordinatedRedeem(inst, settledCandleStartSec, condId, yesId, noId, expectedPayoutUsd, initialDelayMs);
        }

        private String resolveClobTokenId(OrderCommand command, TradeDirection side, boolean isBuy) {
            String clobTokenId = "";
            if (!isBuy) {
                for (Position pos : inst.coreEngine.getOpenPositions()) {
                    if (pos.side() == side && !pos.clobTokenId().isBlank()) {
                        clobTokenId = pos.clobTokenId();
                        break;
                    }
                }
            }
            if (clobTokenId.isBlank()) {
                PolymarketMarketInfo info = tfCtx.activeMarketInfo.get();
                if (info != null) {
                    clobTokenId = (side == TradeDirection.DOWN) ? info.noTokenId() : info.yesTokenId();
                }
                if (clobTokenId.isBlank() && command.token() != null
                        && command.token().chars().allMatch(Character::isDigit) && command.token().length() > 10) {
                    clobTokenId = command.token();
                }
            }
            return clobTokenId;
        }
    }

    private PolymarketMarketInfo resolveMarketInfoForCandle(TimeframeMarketContext tfCtx, long candleStartSec) {
        PolymarketMarketInfo saved = tfCtx.marketInfoByStartSec.get(candleStartSec);
        if (saved != null) {
            return saved;
        }
        PolymarketMarketInfo active = tfCtx.activeMarketInfo.get();
        if (active != null && (candleStartSec <= 0L || active.startSec() == candleStartSec)) {
            return active;
        }
        return null;
    }

    private void scheduleMergeAttempt(
            ManagedStrategyInstance inst,
            long mergeCandleStartSec,
            String conditionId,
            String yesAssetId,
            String noAssetId,
            long wholeShares,
            long delayMs,
            int attempt) {
        double proceedsUsd = wholeShares * 1.00;
        Runnable trigger = () -> relayerClient.mergePositionsAsync(
                        conditionId, yesAssetId, noAssetId, wholeShares * 1_000_000L)
                .whenComplete((res, ex) -> {
                    boolean ok = ex == null && res != null && res.confirmed();
                    if (ok) {
                        Log.infof("[%s] Live MERGE confirmed (%d shares -> $%.2f pUSD, tx=%s)",
                                inst.config.instanceId(), wholeShares, proceedsUsd, res.transactionHash());
                        deliverSettlementActionToInstance(inst,
                                () -> inst.coreEngine.onLiveMergeCompleted(proceedsUsd, true));
                    } else if (attempt < 6) {
                        long retryDelay = streamsEnabled ? 5_000L : 25L;
                        scheduleMergeAttempt(
                                inst, mergeCandleStartSec, conditionId, yesAssetId, noAssetId,
                                wholeShares, retryDelay, attempt + 1);
                    } else {
                        Log.warnf("[%s] Live MERGE exhausted retries (%d shares on %s); deferring to post-resolution REDEEM: %s",
                                inst.config.instanceId(), wholeShares, conditionId,
                                ex != null ? ex.getMessage() : (res != null ? res.errorMessage() : "unknown"));
                        deliverSettlementActionToInstance(inst, () -> {
                            boolean candleAlreadyClosed = mergeCandleStartSec > 0L
                                    && inst.coreEngine.getActiveCandleStartSec() != mergeCandleStartSec;
                            if (candleAlreadyClosed) {
                                inst.coreEngine.reclassifyFailedMergeToPendingRedeem(mergeCandleStartSec, proceedsUsd);
                                long redeemDelay = streamsEnabled ? 15_000L : 50L;
                                enqueueCoordinatedRedeem(
                                        inst, mergeCandleStartSec, conditionId, yesAssetId, noAssetId, proceedsUsd, redeemDelay);
                            } else {
                                inst.coreEngine.onLiveMergeCompleted(proceedsUsd, false);
                            }
                        });
                    }
                });

        if (vertx != null && delayMs > 0L) {
            vertx.setTimer(delayMs, id -> trigger.run());
        } else {
            trigger.run();
        }
    }

    private void enqueueCoordinatedRedeem(
            ManagedStrategyInstance inst,
            long settledCandleStartSec,
            String conditionId,
            String yesAssetId,
            String noAssetId,
            double expectedPayoutUsd,
            long initialDelayMs) {
        String condKey = conditionKey(conditionId, yesAssetId);
        PendingRedeemMember member = new PendingRedeemMember(inst, settledCandleStartSec, expectedPayoutUsd);
        PendingRedeemGroup[] createdHolder = new PendingRedeemGroup[1];
        activeRedeemGroups.compute(condKey, (k, existing) -> {
            if (existing != null) {
                synchronized (existing) {
                    if (!existing.completed) {
                        existing.members.add(member);
                        return existing;
                    }
                }
            }
            PendingRedeemGroup fresh = new PendingRedeemGroup(conditionId, yesAssetId, noAssetId, member);
            createdHolder[0] = fresh;
            return fresh;
        });
        if (createdHolder[0] != null) {
            scheduleRedeemGroupAttempt(condKey, createdHolder[0], initialDelayMs, 0);
        }
    }

    private void scheduleRedeemGroupAttempt(
            String condKey,
            PendingRedeemGroup group,
            long delayMs,
            int attempt) {
        int maxRedeemRetries = streamsEnabled ? 20 : 8;
        Runnable trigger = () -> relayerClient.redeemPositionsAsync(group.conditionId, group.yesAssetId, group.noAssetId)
                .whenComplete((res, ex) -> {
                    boolean ok = ex == null && res != null && res.confirmed();
                    if (ok) {
                        List<PendingRedeemMember> snapshot;
                        synchronized (group) {
                            group.completed = true;
                            snapshot = List.copyOf(group.members);
                        }
                        activeRedeemGroups.remove(condKey, group);
                        for (PendingRedeemMember m : snapshot) {
                            Log.infof("[%s] Live REDEEM confirmed ($%.2f pUSD, condition=%s, tx=%s)",
                                    m.instance().config.instanceId(), m.expectedPayoutUsd(),
                                    group.conditionId, res.transactionHash());
                            deliverSettlementActionToInstance(m.instance(),
                                    () -> m.instance().coreEngine.onLiveRedeemCompleted(
                                            m.candleStartSec(), m.expectedPayoutUsd()));
                        }
                    } else if (attempt < maxRedeemRetries) {
                        long retryDelay = streamsEnabled ? (attempt < 8 ? 10_000L : 20_000L) : 50L;
                        scheduleRedeemGroupAttempt(condKey, group, retryDelay, attempt + 1);
                    } else {
                        List<PendingRedeemMember> snapshot;
                        synchronized (group) {
                            group.completed = true;
                            snapshot = List.copyOf(group.members);
                        }
                        activeRedeemGroups.remove(condKey, group);
                        redeemedConditionKeys.remove(condKey);
                        String errMsg = ex != null ? ex.getMessage() : (res != null ? res.errorMessage() : "unknown");
                        for (PendingRedeemMember m : snapshot) {
                            Log.warnf("[%s] Live REDEEM exhausted retries for condition %s: %s",
                                    m.instance().config.instanceId(), group.conditionId, errMsg);
                            deliverSettlementActionToInstance(m.instance(),
                                    () -> m.instance().coreEngine.onLiveRedeemFailed(
                                            m.candleStartSec(), m.expectedPayoutUsd()));
                        }
                    }
                });

        if (vertx != null && delayMs > 0L) {
            vertx.setTimer(delayMs, id -> trigger.run());
        } else {
            trigger.run();
        }
    }

    private static String conditionKey(String conditionId, String yesAssetId) {
        String c = conditionId != null ? conditionId.trim().toLowerCase(Locale.ROOT) : "";
        return !c.isEmpty() ? c : (yesAssetId != null ? yesAssetId.trim().toLowerCase(Locale.ROOT) : "");
    }

    private void launchStartupStrandedTokenSweepAsync(long nowEpochSec) {
        Thread.ofPlatform()
                .daemon(true)
                .priority(Thread.MIN_PRIORITY)
                .name("polymarket-stranded-ctf-sweep")
                .start(() -> {
                    try {
                        int redeemed = sweepHistoricalStrandedWinningTokens(
                                nowEpochSec, STRANDED_REDEEM_STARTUP_LOOKBACK_SEC);
                        if (redeemed > 0) {
                            Log.infof("Startup stranded CTF sweep triggered %d automatic REDEEM operation(s)", redeemed);
                        }
                    } catch (Throwable t) {
                        Log.warnf("Startup stranded CTF sweep terminated with warning: %s", t.getMessage());
                    }
                });
    }

    /**
     * Scans recently closed Polymarket binary markets across active {@code LIVE} timeframes over the trailing
     * {@code lookbackSeconds} window and automatically schedules Relayer {@code REDEEM} transactions for any
     * unredeemed winning conditional tokens found on the account (e.g. fills orphaned prior to upgrade or during
     * unexpected restarts).
     *
     * @param nowEpochSec     current epoch timestamp in seconds
     * @param lookbackSeconds historical lookback window in seconds
     * @return number of stranded winning markets scheduled for redemption
     */
    int sweepHistoricalStrandedWinningTokens(long nowEpochSec, long lookbackSeconds) {
        if (!relayerClient.isConfigured() || lookbackSeconds <= 0L) {
            return 0;
        }
        PolymarketCredentials creds = this.credentials;
        if (creds == null || !creds.hasL2Credentials()) {
            return 0;
        }
        Set<Timeframe> liveTimeframes = new LinkedHashSet<>();
        synchronized (strategyLock) {
            for (ManagedStrategyInstance inst : instances.values()) {
                if (inst.config.mode() == StrategyMode.LIVE) {
                    liveTimeframes.add(inst.config.timeframe());
                }
            }
        }
        if (liveTimeframes.isEmpty()) {
            return 0;
        }

        int scheduledCount = 0;
        for (Timeframe tf : liveTimeframes) {
            long durSec = tf.getDurationSeconds();
            long latestClosedStart = PolymarketMarketInfo.alignCycleStart(nowEpochSec, durSec) - durSec;
            long earliestStart = Math.max(0L, latestClosedStart - lookbackSeconds);
            List<String> slugBatch = new ArrayList<>(STRANDED_GAMMA_SLUG_BATCH_SIZE);
            for (long s = latestClosedStart; s >= earliestStart; s -= durSec) {
                slugBatch.add(PolymarketMarketInfo.buildMarketSlug(symbol, tf.getCode(), s));
                if (slugBatch.size() >= STRANDED_GAMMA_SLUG_BATCH_SIZE || s - durSec < earliestStart) {
                    scheduledCount += inspectClosedGammaBatchForStrandedWins(slugBatch, durSec);
                    slugBatch.clear();
                }
            }
        }
        return scheduledCount;
    }

    private int inspectClosedGammaBatchForStrandedWins(List<String> slugBatch, long durSec) {
        List<PolymarketMarketInfo> closedMarkets = gammaClient.fetchClosedMarketsBySlugs(slugBatch, durSec);
        int scheduled = 0;
        for (PolymarketMarketInfo info : closedMarkets) {
            String condId = info.conditionId() != null ? info.conditionId().trim() : "";
            String yesId = info.yesTokenId();
            String noId = info.noTokenId();
            String condKey = conditionKey(condId, yesId);
            if (condKey.isEmpty() || redeemedConditionKeys.contains(condKey)) {
                continue;
            }
            boolean hasIdentifiers = PolymarketRelayerClient.isProtocolV2Market(condId, yesId, noId) || !condId.isEmpty();
            if (!hasIdentifiers) {
                continue;
            }
            Optional<Integer> winIdxOpt = gammaClient.resolveWinningOutcomeIndex(info);
            if (winIdxOpt.isEmpty()) {
                continue;
            }
            String winningTokenId = winIdxOpt.get() == 1 ? noId : yesId;
            if (winningTokenId == null || winningTokenId.isBlank()) {
                continue;
            }
            try {
                long microShares = clobRestClient.getConditionalTokenBalanceMicroSharesAsync(winningTokenId).join();
                if (microShares > 0L && redeemedConditionKeys.add(condKey)) {
                    double sharesUsd = microShares / 1_000_000.0;
                    Log.warnf("Stranded CTF sweep found %.2f unredeemed winning shares ($%.2f) on %s (condition=%s); scheduling automatic REDEEM",
                            sharesUsd, sharesUsd, info.slug(), condId);
                    scheduleStandaloneStrandedRedeemAttempt(condId, yesId, noId, info.slug(), sharesUsd, 0L, 0);
                    scheduled++;
                }
                if (streamsEnabled) {
                    LockSupport.parkNanos(15_000_000L);
                }
            } catch (Exception e) {
                Log.debugf("Skipping stranded CTF balance check for %s: %s", info.slug(), e.getMessage());
            }
        }
        return scheduled;
    }

    private void schedulePostCandleStrandedTokenCheck(PolymarketMarketInfo info, TradeDirection outcome) {
        if (info == null || outcome == null || !relayerClient.isConfigured()) {
            return;
        }
        String condId = info.conditionId() != null ? info.conditionId().trim() : "";
        String yesId = info.yesTokenId();
        String noId = info.noTokenId();
        String condKey = conditionKey(condId, yesId);
        if (condKey.isEmpty() || redeemedConditionKeys.contains(condKey)) {
            return;
        }
        boolean hasIdentifiers = PolymarketRelayerClient.isProtocolV2Market(condId, yesId, noId) || !condId.isEmpty();
        String winningTokenId = outcome == TradeDirection.DOWN ? noId : yesId;
        if (!hasIdentifiers || winningTokenId == null || winningTokenId.isBlank()) {
            return;
        }
        long checkDelayMs = streamsEnabled ? 25_000L : 80L;
        Runnable checkAction = () -> {
            if (redeemedConditionKeys.contains(condKey)) {
                return;
            }
            PolymarketCredentials creds = this.credentials;
            if (creds == null || !creds.hasL2Credentials()) {
                return;
            }
            clobRestClient.getConditionalTokenBalanceMicroSharesAsync(winningTokenId)
                    .whenComplete((microShares, ex) -> {
                        if (ex != null || microShares == null || microShares <= 0L) {
                            return;
                        }
                        if (redeemedConditionKeys.add(condKey)) {
                            double sharesUsd = microShares / 1_000_000.0;
                            Log.warnf("Post-candle CTF check detected %.2f unredeemed winning shares ($%.2f) on %s; scheduling automatic REDEEM",
                                    sharesUsd, sharesUsd, info.slug());
                            scheduleStandaloneStrandedRedeemAttempt(condId, yesId, noId, info.slug(), sharesUsd, 0L, 0);
                        }
                    });
        };
        if (vertx != null && checkDelayMs > 0L) {
            vertx.setTimer(checkDelayMs, id -> checkAction.run());
        } else {
            checkAction.run();
        }
    }

    private void scheduleStandaloneStrandedRedeemAttempt(
            String conditionId,
            String yesAssetId,
            String noAssetId,
            String marketSlug,
            double expectedPayoutUsd,
            long delayMs,
            int attempt) {
        int maxRetries = streamsEnabled ? 12 : 4;
        Runnable trigger = () -> relayerClient.redeemPositionsAsync(conditionId, yesAssetId, noAssetId)
                .whenComplete((res, ex) -> {
                    boolean ok = ex == null && res != null && res.confirmed();
                    if (ok) {
                        Log.infof("Stranded CTF REDEEM confirmed on %s ($%.2f pUSD, condition=%s, tx=%s)",
                                marketSlug, expectedPayoutUsd, conditionId, res.transactionHash());
                        refreshAccountBalance();
                    } else if (attempt < maxRetries) {
                        long retryDelay = streamsEnabled ? 15_000L : 50L;
                        scheduleStandaloneStrandedRedeemAttempt(
                                conditionId, yesAssetId, noAssetId, marketSlug, expectedPayoutUsd, retryDelay, attempt + 1);
                    } else {
                        redeemedConditionKeys.remove(conditionKey(conditionId, yesAssetId));
                        Log.warnf("Stranded CTF REDEEM exhausted retries on %s (condition=%s): %s",
                                marketSlug, conditionId,
                                ex != null ? ex.getMessage() : (res != null ? res.errorMessage() : "unknown"));
                    }
                });
        if (vertx != null && delayMs > 0L) {
            vertx.setTimer(delayMs, id -> trigger.run());
        } else {
            trigger.run();
        }
    }

    private void deliverSettlementActionToInstance(ManagedStrategyInstance inst, Runnable action) {
        Thread stratWorker = this.marketStrategyThread;
        if (workersRunning.get() && stratWorker != null && Thread.currentThread() != stratWorker) {
            paperTimerTaskQueue.offer(action);
            LockSupport.unpark(stratWorker);
        } else {
            synchronized (strategyLock) {
                action.run();
            }
        }
    }

    private final class InstanceTradeLifecycleBridge implements CoreTradingEngine.TradeLifecycleListener {
        private final ManagedStrategyInstance inst;

        InstanceTradeLifecycleBridge(ManagedStrategyInstance inst) {
            this.inst = inst;
        }

        @Override
        public void onPositionOpened(Position position, long rttMs) {
            Log.infof("[%s][%s] Opened %s position %s: %s %.2f @ %.4f ($%.2f, rtt=%d ms)",
                    inst.config.instanceId(), inst.config.timeframe().getCode(), inst.config.mode(),
                    position.clientOrderId(), position.side(), position.shares(),
                    position.entryPrice(), position.sizeUsd(), rttMs);
        }

        @Override
        public void onTradeClosed(TradeRecord tradeRecord) {
            if (inst.config.mode() == StrategyMode.PAPER || inst.config.mode() == StrategyMode.LIVE) {
                tradeHistoryRepository.recordTrade(inst.config.instanceId(), inst.config.executionMode(), tradeRecord);
            }
            Log.infof("[%s][%s] Closed %s trade: %s @ %.4f -> Net PnL $%.2f (%s)",
                    inst.config.instanceId(), inst.config.timeframe().getCode(), inst.config.mode(),
                    tradeRecord.side(), tradeRecord.exitPrice(), tradeRecord.netPnl(), tradeRecord.exitReason());
        }

        @Override
        public void onCandleSettled(
                long candleStartSec,
                TradeDirection outcome,
                List<TradeRecord> settledTrades) {
            if (inst.paperExecutionEngine != null) {
                long activeSec = inst.coreEngine.getActiveCandleStartSec();
                if (activeSec <= 0L || candleStartSec == activeSec) {
                    inst.paperExecutionEngine.clearAllRestingOrders();
                }
            }
            TimeframeMarketContext tfCtx = timeframeContexts.get(inst.config.timeframe());
            if (inst.config.mode() == StrategyMode.LIVE) {
                PolymarketMarketInfo info = resolveMarketInfoForCandle(tfCtx, candleStartSec);
                schedulePostCandleStrandedTokenCheck(info, outcome);
            }
            if (settledTrades != null && !settledTrades.isEmpty()) {
                boolean alreadyGammaAuthoritative = "Resolution (Gamma Fallback)".equals(settledTrades.getFirst().exitReason());
                if (!alreadyGammaAuthoritative) {
                    scheduleGammaOutcomeReconciliation(tfCtx, candleStartSec);
                }
            }
        }

        @Override
        public void onLateSettledTradeBooked(long candleStartSec) {
            TimeframeMarketContext tfCtx = timeframeContexts.get(inst.config.timeframe());
            scheduleGammaOutcomeReconciliation(tfCtx, candleStartSec);
        }

        @Override
        public void onCandleRolloverMissed(long missedCandleStartSec) {
            TimeframeMarketContext tfCtx = timeframeContexts.get(inst.config.timeframe());
            Log.warnf("[%s][%s] PolyBolt missed rollover boundary for candle %d; deferring open positions for authoritative Gamma settlement",
                    inst.config.instanceId(), inst.config.timeframe().getCode(), missedCandleStartSec);
            scheduleGammaOutcomeReconciliation(tfCtx, missedCandleStartSec);
        }

        @Override
        public void onDelayedSettlementScheduled(long releaseTimestampMs) {
            if (inst.config.mode() == StrategyMode.PAPER) {
                schedulePaperAction(inst, releaseTimestampMs,
                        () -> inst.coreEngine.advanceAndFlushSettlements(releaseTimestampMs));
            }
        }

        @Override
        public void onBalanceRefreshRequested() {
            refreshAccountBalance();
        }
    }

    private record InstanceReconciliationEntry(
            ManagedStrategyInstance instance,
            CoreTradingEngine.CandleReconciliationResult result) {
    }

    private void scheduleGammaOutcomeReconciliation(TimeframeMarketContext tfCtx, long candleStartSec) {
        if (tfCtx == null || candleStartSec <= 0L) {
            return;
        }
        String key = tfCtx.timeframe.getCode() + ":" + candleStartSec;
        CachedGammaOutcome cached = recentReconciledGammaOutcomes.get(key);
        if (cached != null) {
            Thread.ofVirtual()
                    .name("gamma-outcome-cached-" + tfCtx.timeframe.getCode())
                    .start(() -> reconcileCandleWithAuthoritativeOutcome(
                            tfCtx.timeframe, candleStartSec, cached.outcome(), cached.info()));
            return;
        }
        if (!streamsEnabled || vertx == null) {
            return;
        }
        if (!scheduledGammaOutcomeChecks.add(key)) {
            return;
        }
        long candleEndMs = (candleStartSec + tfCtx.durationSeconds) * 1_000L;
        long firstCheckMs = candleEndMs + GAMMA_OUTCOME_CHECK_INITIAL_DELAY_MS;
        long initialDelayMs = Math.max(1_000L, firstCheckMs - System.currentTimeMillis());
        scheduleGammaOutcomeCheckAttempt(tfCtx, candleStartSec, key, initialDelayMs, 0);
    }

    private void scheduleGammaOutcomeCheckAttempt(
            TimeframeMarketContext tfCtx,
            long candleStartSec,
            String key,
            long delayMs,
            int attempt) {
        if (vertx == null || !streamsEnabled) {
            return;
        }
        vertx.setTimer(Math.max(1L, delayMs), id -> Thread.ofVirtual()
                .name("gamma-outcome-reconcile-" + tfCtx.timeframe.getCode())
                .start(() -> {
                    try {
                        String slug = PolymarketMarketInfo.buildMarketSlug(
                                symbol, tfCtx.timeframe.getCode(), candleStartSec);
                        Optional<PolymarketMarketInfo> fetched =
                                gammaClient.fetchMarketBySlug(slug, tfCtx.durationSeconds);
                        if (fetched.isPresent()) {
                            PolymarketMarketInfo info = fetched.get();
                            Optional<Integer> winIdxOpt = gammaClient.resolveWinningOutcomeIndex(info);
                            if (winIdxOpt.isPresent()) {
                                TradeDirection authoritativeOutcome =
                                        winIdxOpt.get() == 1 ? TradeDirection.DOWN : TradeDirection.UP;
                                reconcileCandleWithAuthoritativeOutcome(
                                        tfCtx.timeframe, candleStartSec, authoritativeOutcome, info);
                                scheduledGammaOutcomeChecks.remove(key);
                                return;
                            }
                        }
                        if (attempt + 1 < GAMMA_OUTCOME_CHECK_MAX_ATTEMPTS) {
                            scheduleGammaOutcomeCheckAttempt(
                                    tfCtx, candleStartSec, key, GAMMA_OUTCOME_CHECK_RETRY_DELAY_MS, attempt + 1);
                        } else {
                            scheduledGammaOutcomeChecks.remove(key);
                            Log.warnf("[%s] Gamma authoritative outcome check exhausted %d attempts for candle %d",
                                    tfCtx.timeframe.getCode(), GAMMA_OUTCOME_CHECK_MAX_ATTEMPTS, candleStartSec);
                        }
                    } catch (Throwable t) {
                        if (attempt + 1 < GAMMA_OUTCOME_CHECK_MAX_ATTEMPTS) {
                            scheduleGammaOutcomeCheckAttempt(
                                    tfCtx, candleStartSec, key, GAMMA_OUTCOME_CHECK_RETRY_DELAY_MS, attempt + 1);
                        } else {
                            scheduledGammaOutcomeChecks.remove(key);
                            Log.warnf("[%s] Gamma authoritative outcome check failed for candle %d: %s",
                                    tfCtx.timeframe.getCode(), candleStartSec, t.getMessage());
                        }
                    }
                }));
    }

    /**
     * Reconciles all active {@code LIVE} and {@code PAPER} instances on {@code timeframe} against
     * Polymarket's authoritative Gamma resolution outcome for {@code candleStartSec}, settling any
     * deferred missed-rollover positions and correcting any tight-candle outcome flips to the exact cent
     * in {@link CoreTradingEngine}, {@link TradeHistoryRepository}, and {@link RuntimeStateStore}.
     *
     * @param timeframe            target candle timeframe
     * @param candleStartSec       resolved candle start timestamp in epoch seconds UTC
     * @param authoritativeOutcome authoritative Polymarket Gamma outcome ({@link TradeDirection#UP} or {@link TradeDirection#DOWN})
     * @param gammaInfo            optional Gamma {@link PolymarketMarketInfo} for post-reconciliation LIVE redemption
     * @return number of strategy instances reconciled or settled
     */
    public int reconcileCandleWithAuthoritativeOutcome(
            Timeframe timeframe,
            long candleStartSec,
            TradeDirection authoritativeOutcome,
            PolymarketMarketInfo gammaInfo) {
        if (timeframe == null
                || candleStartSec <= 0L
                || authoritativeOutcome == null
                || !authoritativeOutcome.isDirectional()) {
            return 0;
        }
        TimeframeMarketContext tfCtx = timeframeContexts.get(timeframe);
        if (tfCtx == null) {
            return 0;
        }
        if (gammaInfo != null) {
            tfCtx.rememberMarketInfo(gammaInfo);
        }
        long nowMs = System.currentTimeMillis();
        int reconciledCount = 0;
        List<InstanceReconciliationEntry> flippedEntries = new ArrayList<>();

        synchronized (strategyLock) {
            for (ManagedStrategyInstance inst : instances.values()) {
                if (inst.config.mode() == StrategyMode.OFF || inst.config.timeframe() != timeframe) {
                    continue;
                }
                List<TradeRecord> deferredSettled =
                        inst.coreEngine.settleMissedRolloverCandle(candleStartSec, authoritativeOutcome, nowMs);
                if (!deferredSettled.isEmpty()) {
                    reconciledCount++;
                    Log.warnf("[%s][%s] Authoritatively settled %d missed-rollover position(s) for candle %d as %s",
                            inst.config.instanceId(), timeframe.getCode(),
                            deferredSettled.size(), candleStartSec, authoritativeOutcome);
                    continue;
                }
                Optional<CoreTradingEngine.CandleReconciliationResult> reconOpt =
                        inst.coreEngine.reconcileSettledCandleOutcome(candleStartSec, authoritativeOutcome, nowMs);
                if (reconOpt.isPresent()) {
                    reconciledCount++;
                    flippedEntries.add(new InstanceReconciliationEntry(inst, reconOpt.get()));
                }
            }
        }

        for (InstanceReconciliationEntry entry : flippedEntries) {
            ManagedStrategyInstance inst = entry.instance();
            CoreTradingEngine.CandleReconciliationResult recon = entry.result();
            tradeHistoryRepository.reconcileCandleOutcome(
                    inst.config.instanceId(),
                    inst.config.executionMode(),
                    candleStartSec,
                    recon.correctedTrades());
            Log.warnf("[%s][%s] Reconciled candle %d outcome flip (%s -> %s, payoutDelta=$%+.2f, newPayout=$%.2f)",
                    inst.config.instanceId(), timeframe.getCode(), candleStartSec,
                    recon.previousOutcome(), recon.authoritativeOutcome(),
                    recon.payoutDeltaUsd(), recon.newTotalPayoutUsd());
            if (inst.config.mode() == StrategyMode.LIVE) {
                refreshAccountBalance();
                if (recon.newTotalPayoutUsd() > 1e-6) {
                    PolymarketMarketInfo info = gammaInfo != null
                            ? gammaInfo
                            : resolveMarketInfoForCandle(tfCtx, candleStartSec);
                    schedulePostCandleStrandedTokenCheck(info, authoritativeOutcome);
                }
            }
        }

        String cacheKey = timeframe.getCode() + ":" + candleStartSec;
        recentReconciledGammaOutcomes.put(cacheKey, new CachedGammaOutcome(authoritativeOutcome, gammaInfo));

        if (reconciledCount > 0) {
            stateStore.save(captureStateSnapshot());
        }
        return reconciledCount;
    }

    private static final class TimeframeClobBookSink implements ClobBookSink {
        private final TimeframeMarketContext tfCtx;
        private volatile byte[] upTokenBytes = new byte[0];
        private volatile byte[] downTokenBytes = new byte[0];

        TimeframeClobBookSink(TimeframeMarketContext tfCtx) {
            this.tfCtx = tfCtx;
        }

        void updateTokens(String upTokenId, String downTokenId) {
            this.upTokenBytes = (upTokenId != null && !upTokenId.isBlank())
                    ? upTokenId.getBytes(StandardCharsets.UTF_8) : new byte[0];
            this.downTokenBytes = (downTokenId != null && !downTokenId.isBlank())
                    ? downTokenId.getBytes(StandardCharsets.UTF_8) : new byte[0];
        }

        @Override
        public byte[] getUpTokenBytes() {
            return upTokenBytes;
        }

        @Override
        public byte[] getDownTokenBytes() {
            return downTokenBytes;
        }

        @Override
        public int resolveTokenSide(String assetId) {
            if (assetId == null || assetId.isEmpty()) {
                return -1;
            }
            if (assetId.equals(tfCtx.liveOrderBook.getUpTokenId())) {
                return 1;
            }
            if (assetId.equals(tfCtx.liveOrderBook.getDownTokenId())) {
                return 0;
            }
            return -1;
        }

        @Override
        public boolean tryAcceptServerTimestamp(boolean isUp, long serverTimestampMs) {
            boolean accepted = tfCtx.liveOrderBook.tryAcceptServerTimestamp(isUp, serverTimestampMs);
            if (accepted) {
                for (int i = 0, n = tfCtx.activePaperInstances.size(); i < n; i++) {
                    PolymarketOrderBook paperBook = tfCtx.activePaperInstances.get(i).privatePaperBook;
                    if (paperBook != null) {
                        paperBook.tryAcceptServerTimestamp(isUp, serverTimestampMs);
                    }
                }
            }
            return accepted;
        }

        @Override
        public void updateObservedLatency(long receiptTimestampMs, long serverTimestampMs) {
            tfCtx.liveOrderBook.updateObservedLatency(receiptTimestampMs, serverTimestampMs);
            for (int i = 0, n = tfCtx.activePaperInstances.size(); i < n; i++) {
                PolymarketOrderBook paperBook = tfCtx.activePaperInstances.get(i).privatePaperBook;
                if (paperBook != null) {
                    paperBook.updateObservedLatency(receiptTimestampMs, serverTimestampMs);
                }
            }
        }

        @Override
        public void onBookSnapshotStart(boolean isUp) {
            tfCtx.liveOrderBook.clearSideForSnapshot(isUp);
            for (int i = 0, n = tfCtx.activePaperInstances.size(); i < n; i++) {
                PolymarketOrderBook paperBook = tfCtx.activePaperInstances.get(i).privatePaperBook;
                if (paperBook != null) {
                    paperBook.clearSideForSnapshot(isUp);
                }
            }
        }

        @Override
        public void onBookSnapshotLevel(boolean isUp, boolean isBid, int tick, double size) {
            tfCtx.liveOrderBook.setSnapshotLevel(isUp, isBid, tick, size);
            for (int i = 0, n = tfCtx.activePaperInstances.size(); i < n; i++) {
                PolymarketOrderBook paperBook = tfCtx.activePaperInstances.get(i).privatePaperBook;
                if (paperBook != null) {
                    paperBook.setSnapshotLevel(isUp, isBid, tick, size);
                }
            }
        }

        @Override
        public void onBookSnapshotEnd(boolean isUp, long recvTimestampMs) {
            tfCtx.liveOrderBook.finishBookSnapshot(isUp, recvTimestampMs);
            for (int i = 0, n = tfCtx.activePaperInstances.size(); i < n; i++) {
                ManagedStrategyInstance paperInst = tfCtx.activePaperInstances.get(i);
                if (paperInst.privatePaperBook != null) {
                    paperInst.privatePaperBook.finishBookSnapshot(isUp, recvTimestampMs);
                    if (paperInst.paperExecutionEngine != null) {
                        try {
                            paperInst.paperExecutionEngine.onOrderBookMutated(recvTimestampMs);
                        } catch (Throwable t) {
                            paperInst.lastError = t.getMessage();
                        }
                    }
                }
            }
        }

        @Override
        public void onEmptyBookSnapshot(boolean isUp, long recvTimestampMs) {
            tfCtx.liveOrderBook.onEmptyBookSnapshot(isUp, recvTimestampMs);
            for (int i = 0, n = tfCtx.activePaperInstances.size(); i < n; i++) {
                ManagedStrategyInstance paperInst = tfCtx.activePaperInstances.get(i);
                if (paperInst.privatePaperBook != null) {
                    paperInst.privatePaperBook.onEmptyBookSnapshot(isUp, recvTimestampMs);
                }
            }
        }

        @Override
        public void onPriceChangeLevel(boolean isUp, boolean isBid, int tick, double size, long recvTimestampMs) {
            tfCtx.liveOrderBook.applyTickDelta(isUp, isBid, tick, size, recvTimestampMs);
            for (int i = 0, n = tfCtx.activePaperInstances.size(); i < n; i++) {
                PolymarketOrderBook paperBook = tfCtx.activePaperInstances.get(i).privatePaperBook;
                if (paperBook != null) {
                    paperBook.applyTickDelta(isUp, isBid, tick, size, recvTimestampMs);
                }
            }
        }

        @Override
        public void onBboHint(boolean isUp, int bestBidTick, int bestAskTick, long recvTimestampMs) {
            tfCtx.liveOrderBook.applyBboHint(isUp, bestBidTick, bestAskTick, recvTimestampMs);
            for (int i = 0, n = tfCtx.activePaperInstances.size(); i < n; i++) {
                PolymarketOrderBook paperBook = tfCtx.activePaperInstances.get(i).privatePaperBook;
                if (paperBook != null) {
                    paperBook.applyBboHint(isUp, bestBidTick, bestAskTick, recvTimestampMs);
                }
            }
        }

        @Override
        public void onPriceChangeFrameEnd(long recvTimestampMs) {
            for (int i = 0, n = tfCtx.activePaperInstances.size(); i < n; i++) {
                ManagedStrategyInstance paperInst = tfCtx.activePaperInstances.get(i);
                if (paperInst.privatePaperBook != null && paperInst.paperExecutionEngine != null) {
                    try {
                        paperInst.paperExecutionEngine.onOrderBookMutated(recvTimestampMs);
                    } catch (Throwable t) {
                        paperInst.lastError = t.getMessage();
                    }
                }
            }
        }

        @Override
        public void onLastTrade(
                boolean isUp,
                boolean isBuyTaker,
                int tick,
                double size,
                long serverTimestampMs,
                long recvTimestampMs) {
            tfCtx.liveOrderBook.recordTradeTimestamp(serverTimestampMs, recvTimestampMs);
            for (int i = 0, n = tfCtx.activePaperInstances.size(); i < n; i++) {
                ManagedStrategyInstance paperInst = tfCtx.activePaperInstances.get(i);
                if (paperInst.paperExecutionEngine != null) {
                    try {
                        paperInst.paperExecutionEngine.onLastTrade(
                                isUp, isBuyTaker, tick, size, serverTimestampMs, recvTimestampMs);
                    } catch (Throwable t) {
                        paperInst.lastError = t.getMessage();
                    }
                } else if (paperInst.privatePaperBook != null) {
                    paperInst.privatePaperBook.recordTradeTimestamp(serverTimestampMs, recvTimestampMs);
                }
            }
        }
    }
}
