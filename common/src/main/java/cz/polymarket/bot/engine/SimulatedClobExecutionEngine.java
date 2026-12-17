package cz.polymarket.bot.engine;

import cz.polymarket.bot.engine.clob.ClobClientProtocolCoordinator;
import cz.polymarket.bot.engine.clob.ClobWireProtocol;
import cz.polymarket.bot.engine.clob.ClobWireProtocol.ClobWireCancelResult;
import cz.polymarket.bot.engine.clob.ClobWireProtocol.ClobWireOrderResult;
import cz.polymarket.bot.engine.clob.ClobWireProtocol.ClobWireOrderState;
import cz.polymarket.bot.engine.clob.ClobWireProtocol.ClobWireSubmitItem;
import cz.polymarket.bot.engine.clob.ClobWireProtocol.ClobWireTransport;
import cz.polymarket.bot.engine.clob.ClobWireProtocol.ClobWireUserOrderEvent;
import cz.polymarket.bot.engine.clob.ClobWireProtocol.ClobWireUserTradeEvent;
import cz.polymarket.bot.engine.clob.ClobWireProtocol.WireCallback;
import cz.polymarket.bot.orderbook.PolymarketOrderBook;
import cz.polymarket.bot.strategy.ExecutionReport;
import cz.polymarket.bot.strategy.OrderCommand;
import cz.polymarket.bot.strategy.OrderType;
import cz.polymarket.bot.strategy.TradeDirection;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Predicate;

import static cz.polymarket.bot.engine.clob.ClobWireProtocol.normalizeClobId;

/**
 * First-principles Polymarket CLOB L2 order matching simulator shared identically by {@code PAPER} trading
 * and historical {@code BACKTEST} simulation.
 * <p>
 * Models both taker and passive maker execution on a unified canonical {@code UP} binary grid
 * ({@code P_up + P_down = 1.0}) enforcing strict counterparty conservation:
 * <ul>
 *   <li><b>Causal Physical Latency Architecture (Dynamic {@code BASELINE_TIME} Network Transit, CLOB Matching &amp; {@code /ws/user} Lag)</b>:
 *       Derives one-way network transit causally from 10s {@code BASELINE_TIME} probes via the attached
 *       {@link ClobLatencyModel} (falling back to {@link #DEFAULT_NETWORK_LATENCY_MS}, {@code 7 ms} for
 *       AWS {@code eu-west-2} London) so server arrival occurs at
 *       {@code requestTimestampMs + (totalRttMs - returnDelayMs)} and HTTP response returns at
 *       {@code requestTimestampMs + totalRttMs} with exact RTT conservation, plus static/fallback server delays
 *       ({@code takerClobLatencyMs}, default {@code 100 ms}; {@code makerClobLatencyMs}, default {@code 25 ms})
 *       and optional {@code /ws/user} fill push lag ({@code userWsLatencyMs}, default {@code 0 ms}).</li>
 *   <li><b>Taker Orders ({@code FAK}, {@code FOK}, marketable {@code GTC})</b>:
 *       Outbound {@code oneWayNetworkMs + effectiveTakerClobLatencyMs} (or model-sampled total RTT split
 *       via {@code returnDelayMs = min(baselineOneWayMs, totalRttMs / 2)}, optionally scaling dynamically up to
 *       {@code maxTakerClobLatencyMs} under CLOB mutation bursts) before an atomic canonical L2 sweep on
 *       {@link PolymarketOrderBook} depleting both explicit and complementary liquidity ({@code *Consumed}),
 *       plus inbound {@code returnDelayMs}.</li>
 *   <li><b>Maker Orders ({@code GTC_POST_ONLY}, passive {@code GTC}) &amp; Overlapped In-Flight Cancellations</b>:
 *       Model-sampled total RTT split causally via {@code returnDelayMs} (or static
 *       {@code oneWayNetworkMs + makerClobLatencyMs + extraWsCongestionMs} outbound and {@code oneWayNetworkMs}
 *       inbound for HTTP acks/cancels; {@code baselineOneWayMs + userWsLatencyMs} for passive
 *       fills), dispatching overlapped {@code DELETE /order(s)} immediately for in-flight {@code POST} orders via
 *       their deterministic EIP-712 {@code orderId} (with automatic post-ack backstop cancellation if an early
 *       {@code DELETE} reaches the matching engine ahead of {@code POST}, mirroring {@code LiveOrderExecutionManager}),
 *       supporting self-trade prevention (STP), cancel-in-flight adverse-selection race with realistic
 *       {@code CANCEL_REJECTED} reports, segmented per-level FIFO queues ({@code peerGapAhead}), Cont–Kukanov pro-rata peer cancellation
 *       scaling paired with exact per-order restoration inside a {@code 150 ms} clamp-credit ring, strict shared
 *       aggressor volume conservation, and volume-capped L2 strict cross-through against {@link PolymarketOrderBook}.</li>
 *   <li><b>Pre-2026-11-28 Untyped {@code event_code = 3} Reconstruction</b>:
 *       Zero-GC causal {@code BboDepletionRing} correlating untyped {@code event_code = 3} server
 *       timestamps 1-to-1 against unclaimed BBO depth drops inside {@code [-15 ms, +120 ms]} (mode
 *       {@code +26 ms}, {@code ±3 ms} multi-level sweep clustering replayed best-to-worst without
 *       cross-level spillover) and feeding reconstructed finite-volume trades into the exact same
 *       canonical FIFO engine.</li>
 * </ul>
 */
public class SimulatedClobExecutionEngine implements OrderExecutionGateway, ClobWireTransport {

    /** Empirical fallback one-way network latency in ms for AWS {@code eu-west-2} (London) when no {@code BASELINE_TIME} probe is available. */
    public static final long DEFAULT_NETWORK_LATENCY_MS = 7L;

    /** Default outbound Polymarket CLOB taker matching latency (speed bump + queue) in milliseconds. */
    public static final long DEFAULT_TAKER_CLOB_LATENCY_MS = 100L;

    /** Default outbound Polymarket CLOB maker placement and cancellation matching queue latency in milliseconds (post-NEX London midpoint). */
    public static final long DEFAULT_MAKER_CLOB_LATENCY_MS = 25L;

    /** Default additional server-side {@code /ws/user} push latency for inbound passive maker fills in milliseconds. */
    public static final long DEFAULT_USER_WS_LATENCY_MS = 0L;

    /** Baseline healthy WebSocket one-way latency in milliseconds from Polymarket CLOB to {@code eu-west-2} (London, empirical p50 3-4 ms). */
    private static final long BASELINE_WS_ONE_WAY_MS = 5L;

    /** Quiet-regime 1s CLOB event count threshold before dynamic taker speed-bump congestion scaling begins. */
    private static final int QUIET_BOOK_EVENTS_PER_SEC = 15;

    /** Dynamic taker speed-bump penalty in ms per excess CLOB book/trade event in the trailing 1s window. */
    private static final long DYNAMIC_BURST_MS_PER_EVENT = 20L;

    /** Dynamic taker speed-bump multiplier applied to excess WebSocket one-way lag above baseline. */
    private static final long DYNAMIC_WS_LAG_MULTIPLIER = 8L;

    private static final int ACTIVITY_RING_SLOTS = 16;
    private static final int ACTIVITY_RING_MASK = ACTIVITY_RING_SLOTS - 1;
    private static final int ACTIVITY_WINDOW_BUCKETS_100MS = 10;

    /** Deduplication window in ms between {@code price_change} pro-rata clamp and {@code last_trade_price} (covers p99 = 108ms). */
    private static final long CLAMP_CREDIT_WINDOW_MS = 150L;

    private static final int CLAMP_RING_CAP = 32;
    private static final int CLAMP_RING_MASK = CLAMP_RING_CAP - 1;
    private static final int ORDER_CLAMP_HISTORY_CAP = 4;
    private static final int ORDER_CLAMP_HISTORY_MASK = ORDER_CLAMP_HISTORY_CAP - 1;

    /** Empirical {@code trade.server_ts - price_change.server_ts} forward lag ceiling (covers p99 = 110ms). */
    private static final long UNTYPED_MAX_FORWARD_LAG_MS = 120L;

    /** Empirical {@code trade.server_ts - price_change.server_ts} reverse lag allowance (covers p01 = -10ms). */
    private static final long UNTYPED_MAX_REVERSE_LAG_MS = 15L;

    /** Empirical mode/median of {@code trade.server_ts - price_change.server_ts} measured on post-2026-11-27 archives. */
    private static final long UNTYPED_TARGET_LAG_MS = 26L;

    /** Server-timestamp clustering radius in ms for multi-level sweeps on the same canonical side. */
    private static final long UNTYPED_SWEEP_CLUSTER_MS = 3L;

    private static final int BBO_DROP_RING_CAP = 64;
    private static final int BBO_DROP_RING_MASK = BBO_DROP_RING_CAP - 1;

    private static final int PENDING_UNTYPED_CAP = 16;
    private static final int PENDING_UNTYPED_MASK = PENDING_UNTYPED_CAP - 1;
    private static final long SYNTHETIC_PROBE_INTERVAL_MS = 10_000L;

    private static final double EPS = 1e-9;
    private static final double SIZE_TOL = 1e-4;

    private static final String FAK_NO_MATCH_ERROR =
            "HTTP 400: {\"error\":\"no orders found to match with FAK order\"}";
    private static final String FOK_NO_MATCH_ERROR =
            "HTTP 400: {\"error\":\"order couldn't be fully filled. FOK orders are fully filled or killed.\"}";
    private static final String POST_ONLY_CROSS_ERROR =
            "HTTP 400: {\"error\":\"invalid post-only order: order crosses book\"}";
    private static final String ORDER_TIMED_OUT_ERROR =
            "HTTP 500: {\"error\":\"order timed out\"}";
    private static final String ALREADY_GONE_REASON =
            "order can't be found - already canceled or matched";
    private static final int MAX_SERVER_ORDER_HISTORY = 8_192;

    /**
     * Historical maker fill model applied when archived {@code event_code = 3} ({@code last_trade_price})
     * rows lack {@code tick} and {@code size} columns ({@code 2026-10-12 .. 2026-11-27}).
     */
    public enum HistoricalMakerFillMode {
        /**
         * Reconstructs finite-volume directional trade prints 1-to-1 from unclaimed BBO depth depletions
         * correlated against untyped {@code event_code = 3} server timestamps inside {@code [-15 ms, +120 ms]}
         * and replays them in best-to-worst price order through the canonical segmented FIFO matching engine.
         */
        TRADE_CORRELATED_FIFO,

        /**
         * Stress-test lower-bound fill model ignoring untyped {@code event_code = 3} timestamps and filling
         * resting maker orders exclusively via volume-capped L2 strict cross-through against
         * {@link PolymarketOrderBook}.
         */
        CONSERVATIVE_LOWER_BOUND
    }

    /**
     * Scheduler callback used to defer matching and report delivery onto either the backtest chronological
     * priority queue or a non-blocking real-time paper-trading timer.
     */
    @FunctionalInterface
    public interface DelayedActionScheduler {
        /**
         * Schedules {@code action} to run at simulated or wall-clock {@code targetTimestampMs}.
         *
         * @param targetTimestampMs target execution timestamp in epoch milliseconds UTC
         * @param action            callback to invoke
         */
        void scheduleAt(long targetTimestampMs, Runnable action);
    }

    /**
     * Sink receiving simulated {@link ExecutionReport} notifications.
     */
    @FunctionalInterface
    public interface SimulatedReportSink {
        /**
         * Delivers a simulated execution report.
         *
         * @param report            generated execution report
         * @param reportTimestampMs timestamp when the report arrives back at the engine
         * @param totalRttMs        simulated round-trip order latency in milliseconds
         */
        void onSimulatedExecutionReport(ExecutionReport report, long reportTimestampMs, long totalRttMs);
    }

    /**
     * Sink receiving synthetic periodic {@code 10 s} CLOB health probe observations during backtest windows
     * without historical {@code order_latency} replay data.
     */
    @FunctionalInterface
    public interface ProbeLatencySink {
        /**
         * Delivers a synthetic CLOB probe latency sample.
         *
         * @param timestampMs  observation timestamp in epoch milliseconds UTC
         * @param rttMs        simulated probe HTTP round-trip latency in milliseconds
         * @param wsExtraLagMs simulated {@code /ws/user} extra lag in milliseconds
         */
        void onProbeSample(long timestampMs, long rttMs, long wsExtraLagMs);
    }

    private static final class ServerOrderRecord {
        final String orderId;
        final double originalSizeShares;
        final double price;
        String status;
        double sizeMatchedShares;

        ServerOrderRecord(String orderId, double originalSizeShares, double price, String status, double sizeMatchedShares) {
            this.orderId = orderId;
            this.originalSizeShares = originalSizeShares;
            this.price = price;
            this.status = status;
            this.sizeMatchedShares = sizeMatchedShares;
        }
    }

    private static final class RestingOrder {
        final OrderCommand command;
        final String simOrderId;
        final String normSimOrderId;
        final boolean isBuy;
        final double limitPrice;
        final boolean canonIsUpBid;
        final int canonUpTick;
        final long arrivalSeq;
        final long ackTimestampMs;
        double remainingShares;
        double peerGapAhead;
        double lastObservedLevelPeerDepth;
        final long[] recentClampIds = new long[ORDER_CLAMP_HISTORY_CAP];
        final double[] recentClampDeltas = new double[ORDER_CLAMP_HISTORY_CAP];
        int recentClampCursor = 0;

        RestingOrder(
                OrderCommand command,
                String simOrderId,
                boolean isBuy,
                double limitPrice,
                boolean canonIsUpBid,
                int canonUpTick,
                long arrivalSeq,
                long ackTimestampMs,
                double remainingShares,
                double peerGapAhead,
                double levelPeerDepth) {
            this.command = command;
            this.simOrderId = simOrderId;
            this.normSimOrderId = normalizeClobId(simOrderId);
            this.isBuy = isBuy;
            this.limitPrice = limitPrice;
            this.canonIsUpBid = canonIsUpBid;
            this.canonUpTick = canonUpTick;
            this.arrivalSeq = arrivalSeq;
            this.ackTimestampMs = ackTimestampMs;
            this.remainingShares = remainingShares;
            this.peerGapAhead = Math.max(0.0, peerGapAhead);
            this.lastObservedLevelPeerDepth = Math.max(0.0, levelPeerDepth);
        }

        void recordProvisionalClamp(long clampId, double delta) {
            int slot = recentClampCursor;
            recentClampIds[slot] = clampId;
            recentClampDeltas[slot] = delta;
            recentClampCursor = (slot + 1) & ORDER_CLAMP_HISTORY_MASK;
        }

        double restoreProvisionalClamp(long clampId) {
            for (int i = 0; i < ORDER_CLAMP_HISTORY_CAP; i++) {
                if (recentClampIds[i] == clampId) {
                    double delta = recentClampDeltas[i];
                    recentClampIds[i] = 0L;
                    recentClampDeltas[i] = 0.0;
                    peerGapAhead += delta;
                    return delta;
                }
            }
            return 0.0;
        }
    }

    private final PolymarketOrderBook orderBook;
    private final long staticNetworkOneWayMs;
    private final long takerClobLatencyMs;
    private final long makerClobLatencyMs;
    private final long userWsLatencyMs;
    private final long[] timingScratch = new long[3];
    private long maxTakerClobLatencyMs;
    private final ClobClientProtocolCoordinator protocolCoordinator;
    private final Map<String, RestingOrder> restingOrders = new LinkedHashMap<>(8);
    private final Map<String, String> restingClientByNormClobId = new HashMap<>(8);
    private final Set<String> serverTombstonedNormIds = new HashSet<>(32);
    private final Map<String, ServerOrderRecord> serverOrderHistory = new LinkedHashMap<>(128, 0.75f, false) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, ServerOrderRecord> eldest) {
            return size() > MAX_SERVER_ORDER_HISTORY;
        }
    };
    private RestingOrder[] scratchOrders = new RestingOrder[16];

    // Re-entrancy guard buffer for synchronous report delivery while iterating scratchOrders
    private ExecutionReport[] syncReportBuf = new ExecutionReport[16];
    private long[] syncReportTsBuf = new long[16];
    private long[] syncReportRttBuf = new long[16];
    private int syncReportHead = 0;
    private int syncReportTail = 0;
    private int scratchGuardDepth = 0;
    private boolean flushingSyncReports = false;

    private final int[] activityCounts100Ms = new int[ACTIVITY_RING_SLOTS];
    private long lastActivityBucket100Ms = Long.MIN_VALUE;

    // Zero-GC ring buffer of recent per-level pro-rata/clamp peer reductions for 150ms trade deduplication
    private final long[] clampIdRing = new long[CLAMP_RING_CAP];
    private final long[] clampTsMs = new long[CLAMP_RING_CAP];
    private final boolean[] clampIsUpBid = new boolean[CLAMP_RING_CAP];
    private final int[] clampTick = new int[CLAMP_RING_CAP];
    private final double[] clampRawDrop = new double[CLAMP_RING_CAP];
    private final double[] clampFrontReduced = new double[CLAMP_RING_CAP];
    private final boolean[] clampClaimed = new boolean[CLAMP_RING_CAP];
    private int clampRingCursor = 0;
    private int clampRingCount = 0;
    private long clampSeq = 0L;

    // Zero-GC causal ring buffer of recent canonical BBO depth depletions for pre-2026-11-28 reconstruction
    private final long[] dropSrvTs = new long[BBO_DROP_RING_CAP];
    private final boolean[] dropIsUpBid = new boolean[BBO_DROP_RING_CAP];
    private final int[] dropTick = new int[BBO_DROP_RING_CAP];
    private final double[] dropShares = new double[BBO_DROP_RING_CAP];
    private final boolean[] dropClaimed = new boolean[BBO_DROP_RING_CAP];
    private int dropRingCursor = 0;
    private int dropRingCount = 0;

    // Reusable primitive scratch arrays for best-to-worst multi-level replay in untyped reconstruction
    private final int[] clusterTicks = new int[BBO_DROP_RING_CAP];
    private final double[] clusterDrops = new double[BBO_DROP_RING_CAP];

    // Zero-GC ring buffer of untyped ec=3 timestamps that arrived 1..15ms ahead of their matching ec=2 delta
    private final long[] pendingUntypedSrvTs = new long[PENDING_UNTYPED_CAP];
    private final boolean[] pendingUntypedClaimed = new boolean[PENDING_UNTYPED_CAP];
    private int pendingUntypedCursor = 0;
    private int pendingUntypedCount = 0;

    private HistoricalMakerFillMode historicalMakerFillMode = HistoricalMakerFillMode.TRADE_CORRELATED_FIFO;
    private boolean typedTradesSeen = false;
    private long epochGeneration = 0L;
    private long arrivalSequence = 0L;
    private long clientOrderSignSeq = 0L;
    private long simTradeSeq = 0L;

    // Top-2 canonical UP BBO state prior to the latest book mutation (for pre-2026-11-28 reconstruction)
    private boolean prevCanonInitialized = false;
    private int prevUpBid1Tick = -1;
    private double prevUpBid1Depth = 0.0;
    private int prevUpBid2Tick = -1;
    private double prevUpBid2Depth = 0.0;
    private int prevUpAsk1Tick = PolymarketOrderBook.MAX_TICK + 1;
    private double prevUpAsk1Depth = 0.0;
    private int prevUpAsk2Tick = PolymarketOrderBook.MAX_TICK + 1;
    private double prevUpAsk2Depth = 0.0;

    private DelayedActionScheduler scheduler;
    private SimulatedReportSink reportSink;
    private ClobLatencyModel latencyModel;
    private ProbeLatencySink syntheticProbeSink;
    private PolymarketOrderBook.OwnDepthLookup externalLiveOwnUpDepthLookup;
    private long activeCandleEndMs = -1L;
    private long nextSyntheticProbeMs = Long.MIN_VALUE;

    /**
     * Constructs a {@link SimulatedClobExecutionEngine} with outbound CLOB taker and maker matching
     * latencies and inbound {@code /ws/user} passive fill lag. One-way network transit is derived
     * dynamically from {@code BASELINE_TIME} probes via the attached {@link ClobLatencyModel} (or falls
     * back to {@link #DEFAULT_NETWORK_LATENCY_MS} in static non-zero latency mode, and {@code 0 ms}
     * when all static latency parameters are {@code 0}).
     *
     * @param orderBook          shared L2 order book
     * @param takerClobLatencyMs outbound CLOB taker matching latency in ms ({@code >= 0})
     * @param makerClobLatencyMs outbound CLOB maker placement &amp; cancellation latency in ms ({@code >= 0})
     * @param userWsLatencyMs    additional inbound {@code /ws/user} server-side push latency for passive maker fills in ms ({@code >= 0})
     */
    public SimulatedClobExecutionEngine(
            PolymarketOrderBook orderBook,
            long takerClobLatencyMs,
            long makerClobLatencyMs,
            long userWsLatencyMs) {
        if (orderBook == null) {
            throw new IllegalArgumentException("orderBook cannot be null");
        }
        if (takerClobLatencyMs < 0L) {
            throw new IllegalArgumentException("takerClobLatencyMs must be non-negative");
        }
        if (makerClobLatencyMs < 0L) {
            throw new IllegalArgumentException("makerClobLatencyMs must be non-negative");
        }
        if (userWsLatencyMs < 0L) {
            throw new IllegalArgumentException("userWsLatencyMs must be non-negative");
        }
        this.orderBook = orderBook;
        this.takerClobLatencyMs = takerClobLatencyMs;
        this.makerClobLatencyMs = makerClobLatencyMs;
        this.userWsLatencyMs = userWsLatencyMs;
        this.staticNetworkOneWayMs = (takerClobLatencyMs == 0L && makerClobLatencyMs == 0L && userWsLatencyMs == 0L)
                ? 0L
                : DEFAULT_NETWORK_LATENCY_MS;
        this.maxTakerClobLatencyMs = takerClobLatencyMs;
        this.protocolCoordinator = new ClobClientProtocolCoordinator(
                this,
                this::deliverCoordinatorReport,
                null,
                ClobClientProtocolCoordinator.DEFAULT_WS_RESOLUTION_GRACE_MS);
    }

    /** Returns the shared client-side CLOB protocol &amp; {@code /ws/user} coordinator driving this server stub. */
    public ClobClientProtocolCoordinator getProtocolCoordinator() {
        return protocolCoordinator;
    }

    /**
     * Configures an optional upper ceiling in milliseconds for dynamic congestion-correlated taker CLOB
     * latency simulation ({@code [takerClobLatencyMs .. maxTakerClobLatencyMs]}, e.g. {@code [190 .. 3000]}).
     * When equal to {@code takerClobLatencyMs} (the default), taker matching uses the fixed base CLOB delay.
     *
     * @param maxTakerClobLatencyMs maximum outbound taker CLOB latency in ms ({@code >= takerClobLatencyMs})
     */
    public void setMaxTakerClobLatencyMs(long maxTakerClobLatencyMs) {
        if (maxTakerClobLatencyMs < takerClobLatencyMs) {
            throw new IllegalArgumentException(
                    "maxTakerClobLatencyMs (" + maxTakerClobLatencyMs
                            + ") must be >= takerClobLatencyMs (" + takerClobLatencyMs + ")");
        }
        this.maxTakerClobLatencyMs = maxTakerClobLatencyMs;
    }

    /** Returns the configured upper ceiling in milliseconds for dynamic taker CLOB latency. */
    public long getMaxTakerClobLatencyMs() {
        return maxTakerClobLatencyMs;
    }

    /**
     * Binds the delayed action scheduler and execution report sink.
     *
     * @param scheduler  scheduler deferring match and report callbacks (when {@code null}, executes immediately)
     * @param reportSink consumer receiving simulated execution reports
     */
    public void bind(DelayedActionScheduler scheduler, SimulatedReportSink reportSink) {
        this.scheduler = scheduler;
        this.reportSink = reportSink;
    }

    /**
     * Attaches an optional {@link ClobLatencyModel} (heuristic or historical replay) overriding the static
     * scalar CLOB, {@code BASELINE_TIME} network, and {@code /ws/user} latencies.
     * Passing {@code null} restores static scalar mode.
     *
     * @param latencyModel latency model implementation, or {@code null} for static mode
     */
    public void setClobLatencyModel(ClobLatencyModel latencyModel) {
        this.latencyModel = latencyModel;
        this.nextSyntheticProbeMs = Long.MIN_VALUE;
    }

    /** Returns the attached {@link ClobLatencyModel}, or {@code null} in static scalar mode. */
    public ClobLatencyModel getClobLatencyModel() {
        return latencyModel;
    }

    /**
     * Attaches an optional sink receiving synthetic {@code 10 s} CLOB health probe observations whenever
     * an attached {@link ClobLatencyModel} is operating without live historical replay coverage.
     *
     * @param syntheticProbeSink probe latency sink, or {@code null} to disable synthetic probes
     */
    public void setSyntheticProbeSink(ProbeLatencySink syntheticProbeSink) {
        this.syntheticProbeSink = syntheticProbeSink;
        this.nextSyntheticProbeMs = Long.MIN_VALUE;
    }

    /**
     * Attaches an optional zero-allocation lookup supplying resting shares of concurrent {@code LIVE}
     * strategy instances in the same JVM on the canonical {@code UP} grid so {@code PAPER} FIFO queues,
     * pro-rata cancel tracking, post-only crossing checks, and strict cross-through fills ignore our own
     * {@code LIVE} resting orders present in the public {@code /ws/market} stream.
     *
     * @param externalLiveOwnUpDepthLookup concurrent {@code LIVE} depth subtractor, or {@code null} to disable
     */
    public void setExternalLiveOwnUpDepthLookup(PolymarketOrderBook.OwnDepthLookup externalLiveOwnUpDepthLookup) {
        this.externalLiveOwnUpDepthLookup = externalLiveOwnUpDepthLookup;
    }

    /**
     * Updates the active candle close timestamp in epoch milliseconds UTC so attached {@link ClobLatencyModel}s
     * can compute remaining time-to-expiry {@code tauMs} without allocation.
     *
     * @param activeCandleEndMs active candle close timestamp in ms UTC ({@code <= 0} if unknown)
     */
    public void setActiveCandleEndMs(long activeCandleEndMs) {
        this.activeCandleEndMs = activeCandleEndMs;
    }

    /** Configures the historical maker fill mode for untyped {@code event_code = 3} rows. */
    public void setHistoricalMakerFillMode(HistoricalMakerFillMode mode) {
        if (mode == null) {
            throw new IllegalArgumentException("historicalMakerFillMode cannot be null");
        }
        this.historicalMakerFillMode = mode;
    }

    /** Returns the configured historical maker fill mode. */
    public HistoricalMakerFillMode getHistoricalMakerFillMode() {
        return historicalMakerFillMode;
    }

    /** Returns the configured outbound CLOB taker matching latency in milliseconds. */
    public long getTakerClobLatencyMs() {
        return takerClobLatencyMs;
    }

    /** Returns the configured outbound CLOB maker placement &amp; cancel latency in milliseconds. */
    public long getMakerClobLatencyMs() {
        return makerClobLatencyMs;
    }

    /** Returns the configured additional inbound {@code /ws/user} server-side push latency for passive fills in milliseconds. */
    public long getUserWsLatencyMs() {
        return userWsLatencyMs;
    }

    /** Returns the number of currently resting maker orders on the simulated book. */
    public int getRestingOrderCount() {
        return restingOrders.size();
    }

    /** Clears all resting, in-flight, and historical reconstruction simulator state (used on candle rollover/reset). */
    public void clearAllRestingOrders() {
        epochGeneration++;
        for (RestingOrder resting : restingOrders.values()) {
            ServerOrderRecord rec = serverOrderHistory.get(resting.normSimOrderId);
            if (rec != null && "LIVE".equalsIgnoreCase(rec.status)) {
                rec.status = "CANCELED";
            }
        }
        restingOrders.clear();
        restingClientByNormClobId.clear();
        serverTombstonedNormIds.clear();
        protocolCoordinator.retireActiveOrdersOnRollover();
        Arrays.fill(activityCounts100Ms, 0);
        lastActivityBucket100Ms = Long.MIN_VALUE;
        clampRingCursor = 0;
        clampRingCount = 0;
        dropRingCursor = 0;
        dropRingCount = 0;
        pendingUntypedCursor = 0;
        pendingUntypedCount = 0;
        typedTradesSeen = false;
        prevCanonInitialized = false;
        prevUpBid1Tick = -1;
        prevUpBid1Depth = 0.0;
        prevUpBid2Tick = -1;
        prevUpBid2Depth = 0.0;
        prevUpAsk1Tick = PolymarketOrderBook.MAX_TICK + 1;
        prevUpAsk1Depth = 0.0;
        prevUpAsk2Tick = PolymarketOrderBook.MAX_TICK + 1;
        prevUpAsk2Depth = 0.0;
    }

    /**
     * Computes the causal one-way network transit delay in milliseconds at {@code eventTsMs},
     * consulting the attached {@link ClobLatencyModel} ({@code BASELINE_TIME}) when present.
     *
     * @param eventTsMs reference timestamp in epoch milliseconds UTC
     * @return one-way network delay in milliseconds
     */
    public long computeNetworkOneWayDelayMs(long eventTsMs) {
        if (latencyModel != null) {
            return latencyModel.sampleNetworkOneWayMs(eventTsMs);
        }
        return staticNetworkOneWayMs;
    }

    /**
     * Computes the total inbound delivery delay in milliseconds for passive maker fill notifications
     * pushed over Polymarket {@code /ws/user} in static mode.
     *
     * @return inbound {@code /ws/user} passive fill delay in milliseconds
     */
    public long computeUserWsInboundDelayMs() {
        if (staticNetworkOneWayMs <= 0L && userWsLatencyMs <= 0L) {
            return 0L;
        }
        return staticNetworkOneWayMs + userWsLatencyMs;
    }

    /**
     * Computes the total inbound delivery delay in milliseconds for passive maker fill notifications at
     * {@code eventTsMs}, consulting the attached {@link ClobLatencyModel} when present.
     *
     * @param eventTsMs match timestamp in epoch milliseconds UTC
     * @return inbound {@code /ws/user} passive fill delay in milliseconds
     */
    public long computeUserWsInboundDelayMs(long eventTsMs) {
        if (latencyModel != null) {
            return latencyModel.sampleNetworkOneWayMs(eventTsMs) + latencyModel.sampleUserWsExtraLagMs(
                    eventTsMs, computeRemainingTauMs(eventTsMs), userWsLatencyMs);
        }
        return computeUserWsInboundDelayMs();
    }

    /**
     * Computes the total outbound delay in milliseconds from taker order submission at {@code submitTimestampMs}
     * to atomic CLOB matching ({@code totalRttMs - returnDelayMs} when a {@link ClobLatencyModel} is attached,
     * or {@code staticNetworkOneWayMs + effectiveTakerClobLatencyMs} in static mode).
     *
     * @param submitTimestampMs submission timestamp in epoch milliseconds UTC
     * @return outbound taker match delay in milliseconds
     */
    public long computeTakerOutboundDelayMs(long submitTimestampMs) {
        if (latencyModel != null) {
            long netOneWayMs = latencyModel.sampleNetworkOneWayMs(submitTimestampMs);
            long totalRttMs = latencyModel.sampleTakerTotalRttMs(
                    submitTimestampMs,
                    computeRemainingTauMs(submitTimestampMs),
                    takerClobLatencyMs);
            long returnDelayMs = Math.min(netOneWayMs, totalRttMs / 2L);
            return totalRttMs - returnDelayMs;
        }
        if (staticNetworkOneWayMs <= 0L && takerClobLatencyMs <= 0L && maxTakerClobLatencyMs <= 0L) {
            return 0L;
        }
        long extraCongestionMs = computeExtraWsCongestionMs();
        long effectiveClobMs;
        if (maxTakerClobLatencyMs <= takerClobLatencyMs) {
            effectiveClobMs = takerClobLatencyMs + extraCongestionMs;
        } else {
            int burst1s = countRecentActivity1s(submitTimestampMs);
            long burstPenaltyMs = burst1s > QUIET_BOOK_EVENTS_PER_SEC
                    ? (burst1s - QUIET_BOOK_EVENTS_PER_SEC) * DYNAMIC_BURST_MS_PER_EVENT
                    : 0L;
            long wsPenaltyMs = DYNAMIC_WS_LAG_MULTIPLIER * extraCongestionMs;
            effectiveClobMs = Math.clamp(
                    takerClobLatencyMs + burstPenaltyMs + wsPenaltyMs,
                    takerClobLatencyMs,
                    maxTakerClobLatencyMs);
        }
        return staticNetworkOneWayMs + effectiveClobMs;
    }

    /**
     * Computes the outbound delay in milliseconds for maker placement or cancellation to reach CLOB
     * in static scalar mode: {@code staticNetworkOneWayMs + makerClobLatencyMs + extraWsCongestionMs}.
     *
     * @return maker/cancel outbound delay in milliseconds
     */
    public long computeMakerOutboundDelayMs() {
        if (staticNetworkOneWayMs <= 0L && makerClobLatencyMs <= 0L) {
            return 0L;
        }
        return staticNetworkOneWayMs + makerClobLatencyMs + computeExtraWsCongestionMs();
    }

    /**
     * Computes the outbound delay in milliseconds for maker order placement at {@code submitTimestampMs},
     * consulting the attached {@link ClobLatencyModel} when present.
     *
     * @param submitTimestampMs submission timestamp in epoch milliseconds UTC
     * @return maker placement outbound delay in milliseconds
     */
    public long computeMakerPlaceOutboundDelayMs(long submitTimestampMs) {
        if (latencyModel != null) {
            long netOneWayMs = latencyModel.sampleNetworkOneWayMs(submitTimestampMs);
            long totalRttMs = latencyModel.sampleMakerPlaceTotalRttMs(
                    submitTimestampMs, computeRemainingTauMs(submitTimestampMs));
            long returnDelayMs = Math.min(netOneWayMs, totalRttMs / 2L);
            return totalRttMs - returnDelayMs;
        }
        return computeMakerOutboundDelayMs();
    }

    /**
     * Computes the outbound delay in milliseconds for maker order cancellation at {@code cancelTimestampMs},
     * consulting the attached {@link ClobLatencyModel} when present.
     *
     * @param cancelTimestampMs cancellation request timestamp in epoch milliseconds UTC
     * @return maker cancellation outbound delay in milliseconds
     */
    public long computeMakerCancelOutboundDelayMs(long cancelTimestampMs) {
        if (latencyModel != null) {
            long netOneWayMs = latencyModel.sampleNetworkOneWayMs(cancelTimestampMs);
            long totalRttMs = latencyModel.sampleMakerCancelTotalRttMs(
                    cancelTimestampMs, computeRemainingTauMs(cancelTimestampMs));
            long returnDelayMs = Math.min(netOneWayMs, totalRttMs / 2L);
            return totalRttMs - returnDelayMs;
        }
        return computeMakerOutboundDelayMs();
    }

    private long computeRemainingTauMs(long nowMs) {
        return activeCandleEndMs > 0L ? Math.max(0L, activeCandleEndMs - nowMs) : -1L;
    }

    private long computeExtraWsCongestionMs() {
        return Math.max(0L, orderBook.getLastObservedOneWayLatencyMs() - BASELINE_WS_ONE_WAY_MS);
    }

    @Override
    public boolean isSimulated() {
        return true;
    }

    @Override
    public void executeOrder(
            OrderCommand command,
            TradeDirection side,
            boolean isBuy,
            int limitPriceMc,
            double normalizedShares,
            long submitTimestampMs) {
        if (command == null || reportSink == null) {
            return;
        }
        String preId = nextDeterministicSimOrderId(command.clientOrderId());
        protocolCoordinator.registerQueuedSubmit(
                "SIM", command, side, isBuy, limitPriceMc, normalizedShares, null);
        ClobWireSubmitItem item = new ClobWireSubmitItem(
                "SIM", command, side, isBuy, limitPriceMc, normalizedShares,
                submitTimestampMs, "", preId, null);
        if (!protocolCoordinator.tryShortCircuitOrPublishPrecomputedId(item, submitTimestampMs)) {
            protocolCoordinator.dispatchPreparedSubmit(item);
        }
    }

    @Override
    public void executeOrdersBatch(List<BatchOrderItem> items, long submitTimestampMs) {
        if (items == null || items.isEmpty() || reportSink == null) {
            return;
        }
        if (items.size() == 1) {
            BatchOrderItem first = items.getFirst();
            executeOrder(first.command(), first.side(), first.isBuy(),
                    first.limitPriceMc(), first.normalizedShares(), submitTimestampMs);
            return;
        }
        int maxChunk = ClobWireProtocol.MAX_BATCH_POST_ORDERS;
        for (int offset = 0; offset < items.size(); offset += maxChunk) {
            List<BatchOrderItem> slice = items.subList(offset, Math.min(items.size(), offset + maxChunk));
            List<ClobWireSubmitItem> prepared = new ArrayList<>(slice.size());
            for (BatchOrderItem b : slice) {
                if (b == null || b.command() == null) {
                    continue;
                }
                String preId = nextDeterministicSimOrderId(b.command().clientOrderId());
                protocolCoordinator.registerQueuedSubmit(
                        "SIM", b.command(), b.side(), b.isBuy(), b.limitPriceMc(), b.normalizedShares(), null);
                ClobWireSubmitItem wireItem = new ClobWireSubmitItem(
                        "SIM", b.command(), b.side(), b.isBuy(), b.limitPriceMc(), b.normalizedShares(),
                        submitTimestampMs, "", preId, null);
                if (!protocolCoordinator.tryShortCircuitOrPublishPrecomputedId(wireItem, submitTimestampMs)) {
                    prepared.add(wireItem);
                }
            }
            if (!prepared.isEmpty()) {
                protocolCoordinator.dispatchPreparedBatchSubmit(prepared);
            }
        }
    }

    @Override
    public void cancelOrder(String clientOrderId, String clobOrderId, long timestampMs) {
        if (clientOrderId == null || clientOrderId.isBlank() || reportSink == null) {
            return;
        }
        protocolCoordinator.flagCancelRequested(clientOrderId);
        protocolCoordinator.cancelOrder("SIM", clientOrderId, clobOrderId, timestampMs, null);
    }

    @Override
    public void cancelOrdersBatch(
            List<String> clientOrderIds,
            List<String> clobOrderIds,
            long timestampMs) {
        if (clientOrderIds == null || clientOrderIds.isEmpty() || reportSink == null) {
            return;
        }
        protocolCoordinator.flagCancelBatchRequested(clientOrderIds);
        protocolCoordinator.cancelOrdersBatch("SIM", clientOrderIds, clobOrderIds, timestampMs, null);
    }

    @Override
    public void cancelAllOrders(
            List<String> clientOrderIds,
            List<String> clobOrderIds,
            long timestampMs) {
        if (reportSink == null) {
            return;
        }
        protocolCoordinator.flagCancelStrategyRequested("SIM");
        protocolCoordinator.cancelStrategyOrders("SIM", clientOrderIds, clobOrderIds, timestampMs, null);
    }

    // -------------------------------------------------------------------------
    // ClobWireTransport — Simulated Polymarket CLOB Server Stub
    // -------------------------------------------------------------------------

    @Override
    public void submitOrder(ClobWireSubmitItem item, WireCallback<ClobWireOrderResult> callback) {
        OrderCommand command = item.command();
        boolean isUp = item.side() == TradeDirection.UP;
        int limitTick = item.limitPriceMc() * 10;
        OrderType orderType = command.orderType();
        long submitTimestampMs = item.submitTimestampMs();

        boolean useTakerLatency = !orderType.isRestingCapable()
                || (orderType == OrderType.GTC && isMarketableNow(isUp, item.isBuy(), limitTick));
        sampleOrderTimingIntoScratch(submitTimestampMs, useTakerLatency);
        long outboundDelayMs = timingScratch[0];
        long returnDelayMs = timingScratch[1];
        long timeoutServerMs = timingScratch[2];
        long arriveTimestampMs = submitTimestampMs + outboundDelayMs;
        long totalRttMs = outboundDelayMs + returnDelayMs;

        if (timeoutServerMs >= 0L) {
            scheduleOrRun(arriveTimestampMs, outboundDelayMs, () -> {
                long reportTs = arriveTimestampMs + returnDelayMs;
                ClobWireOrderResult timedOut = new ClobWireOrderResult(
                        false, "", "rejected", 0L, 0L, ORDER_TIMED_OUT_ERROR);
                scheduleOrRun(reportTs, returnDelayMs,
                        () -> callback.onComplete(timedOut, null, reportTs, totalRttMs));
            });
            return;
        }

        scheduleOrRun(arriveTimestampMs, outboundDelayMs, () -> {
            long reportTs = arriveTimestampMs + returnDelayMs;
            ClobWireOrderResult res = evaluateOrderArrivalAtServer(item, arriveTimestampMs, reportTs);
            scheduleOrRun(reportTs, returnDelayMs,
                    () -> callback.onComplete(res, null, reportTs, totalRttMs));
        });
    }

    @Override
    public void submitOrders(List<ClobWireSubmitItem> items, WireCallback<List<ClobWireOrderResult>> callback) {
        if (items.isEmpty()) {
            return;
        }
        long submitTimestampMs = items.getFirst().submitTimestampMs();
        boolean anyTaker = false;
        for (ClobWireSubmitItem it : items) {
            OrderType ot = it.command().orderType();
            boolean isUp = it.side() == TradeDirection.UP;
            if (!ot.isRestingCapable() || (ot == OrderType.GTC && isMarketableNow(isUp, it.isBuy(), it.limitPriceMc() * 10))) {
                anyTaker = true;
                break;
            }
        }
        sampleOrderTimingIntoScratch(submitTimestampMs, anyTaker);
        long outboundDelayMs = timingScratch[0];
        long returnDelayMs = timingScratch[1];
        long timeoutServerMs = timingScratch[2];
        long arriveTimestampMs = submitTimestampMs + outboundDelayMs;
        long totalRttMs = outboundDelayMs + returnDelayMs;

        if (timeoutServerMs >= 0L) {
            scheduleOrRun(arriveTimestampMs, outboundDelayMs, () -> {
                long reportTs = arriveTimestampMs + returnDelayMs;
                List<ClobWireOrderResult> timedOut = new ArrayList<>(items.size());
                for (int i = 0; i < items.size(); i++) {
                    timedOut.add(new ClobWireOrderResult(false, "", "rejected", 0L, 0L, ORDER_TIMED_OUT_ERROR));
                }
                scheduleOrRun(reportTs, returnDelayMs,
                        () -> callback.onComplete(timedOut, null, reportTs, totalRttMs));
            });
            return;
        }

        scheduleOrRun(arriveTimestampMs, outboundDelayMs, () -> {
            long reportTs = arriveTimestampMs + returnDelayMs;
            List<ClobWireOrderResult> results = new ArrayList<>(items.size());
            for (ClobWireSubmitItem it : items) {
                results.add(evaluateOrderArrivalAtServer(it, arriveTimestampMs, reportTs));
            }
            scheduleOrRun(reportTs, returnDelayMs,
                    () -> callback.onComplete(results, null, reportTs, totalRttMs));
        });
    }

    @Override
    public void cancelOrder(
            String instanceId,
            String clobOrderId,
            boolean earlyInFlight,
            long requestTimestampMs,
            Object contextAttachment,
            WireCallback<ClobWireCancelResult> callback) {
        cancelOrders(instanceId, List.of(clobOrderId), id -> earlyInFlight, requestTimestampMs, contextAttachment, callback);
    }

    @Override
    public void cancelOrders(
            String instanceId,
            List<String> clobOrderIds,
            Predicate<String> earlyOrderIdPredicate,
            long requestTimestampMs,
            Object contextAttachment,
            WireCallback<ClobWireCancelResult> callback) {
        sampleCancelTimingIntoScratch(requestTimestampMs);
        long outboundDelayMs = timingScratch[0];
        long returnDelayMs = timingScratch[1];
        long arriveTs = requestTimestampMs + outboundDelayMs;
        long totalRttMs = outboundDelayMs + returnDelayMs;

        scheduleOrRun(arriveTs, outboundDelayMs, () -> {
            long reportTs = arriveTs + returnDelayMs;
            ClobWireCancelResult cancelRes = evaluateCancelAtServer(clobOrderIds, reportTs, returnDelayMs);
            scheduleOrRun(reportTs, returnDelayMs, () -> {
                callback.onComplete(cancelRes, null, reportTs, totalRttMs);
                if (!cancelRes.notCanceled().isEmpty() && this.scheduler != null) {
                    long graceTs = reportTs + ClobClientProtocolCoordinator.DEFAULT_WS_RESOLUTION_GRACE_MS;
                    scheduleUserWsOrFallback(graceTs, ClobClientProtocolCoordinator.DEFAULT_WS_RESOLUTION_GRACE_MS,
                            () -> protocolCoordinator.sweepExpiredAmbiguousCancels(graceTs));
                }
            });
        });
    }

    @Override
    public void cancelAllOrders(long requestTimestampMs, WireCallback<ClobWireCancelResult> callback) {
        sampleCancelTimingIntoScratch(requestTimestampMs);
        long outboundDelayMs = timingScratch[0];
        long returnDelayMs = timingScratch[1];
        long arriveTs = requestTimestampMs + outboundDelayMs;
        long totalRttMs = outboundDelayMs + returnDelayMs;

        scheduleOrRun(arriveTs, outboundDelayMs, () -> {
            long reportTs = arriveTs + returnDelayMs;
            List<String> allRestingIds = new ArrayList<>(restingOrders.size());
            for (RestingOrder resting : restingOrders.values()) {
                allRestingIds.add(resting.simOrderId);
            }
            ClobWireCancelResult cancelRes = evaluateCancelAtServer(allRestingIds, reportTs, returnDelayMs);
            scheduleOrRun(reportTs, returnDelayMs,
                    () -> callback.onComplete(cancelRes, null, reportTs, totalRttMs));
        });
    }

    @Override
    public void queryOrderState(
            String instanceId,
            String clobOrderId,
            long queryTsMs,
            BiConsumer<Optional<ClobWireOrderState>, Throwable> callback) {
        long oneWay = computeNetworkOneWayDelayMs(queryTsMs);
        long arriveTs = queryTsMs + oneWay;
        scheduleUserWsOrFallback(arriveTs, oneWay, () -> {
            ServerOrderRecord rec = serverOrderHistory.get(normalizeClobId(clobOrderId));
            Optional<ClobWireOrderState> snapshot = rec != null
                    ? Optional.of(new ClobWireOrderState(
                    rec.orderId, rec.status, rec.originalSizeShares, rec.sizeMatchedShares, rec.price))
                    : Optional.empty();
            long respTs = arriveTs + oneWay;
            scheduleUserWsOrFallback(respTs, oneWay, () -> callback.accept(snapshot, null));
        });
    }

    private void sampleOrderTimingIntoScratch(long submitTimestampMs, boolean useTakerLatency) {
        if (latencyModel != null) {
            long tauMs = computeRemainingTauMs(submitTimestampMs);
            long networkOneWayMs = latencyModel.sampleNetworkOneWayMs(submitTimestampMs);
            long totalRttMs = useTakerLatency
                    ? latencyModel.sampleTakerTotalRttMs(submitTimestampMs, tauMs, takerClobLatencyMs)
                    : latencyModel.sampleMakerPlaceTotalRttMs(submitTimestampMs, tauMs);
            long returnDelayMs = Math.min(networkOneWayMs, totalRttMs / 2L);
            long serverMs = Math.max(0L, totalRttMs - 2L * returnDelayMs);
            long timeoutServerMs = latencyModel.evaluateOrderTimeoutServerMs(
                    submitTimestampMs, serverMs, useTakerLatency);
            if (timeoutServerMs >= 0L) {
                timingScratch[0] = networkOneWayMs + timeoutServerMs;
                timingScratch[1] = networkOneWayMs;
                timingScratch[2] = timeoutServerMs;
            } else {
                timingScratch[0] = totalRttMs - returnDelayMs;
                timingScratch[1] = returnDelayMs;
                timingScratch[2] = -1L;
            }
            return;
        }
        timingScratch[0] = useTakerLatency
                ? computeTakerOutboundDelayMs(submitTimestampMs)
                : computeMakerOutboundDelayMs();
        timingScratch[1] = staticNetworkOneWayMs;
        timingScratch[2] = -1L;
    }

    private void sampleCancelTimingIntoScratch(long requestTimestampMs) {
        if (latencyModel != null) {
            long networkOneWayMs = latencyModel.sampleNetworkOneWayMs(requestTimestampMs);
            long totalRttMs = latencyModel.sampleMakerCancelTotalRttMs(
                    requestTimestampMs, computeRemainingTauMs(requestTimestampMs));
            long returnDelayMs = Math.min(networkOneWayMs, totalRttMs / 2L);
            timingScratch[0] = totalRttMs - returnDelayMs;
            timingScratch[1] = returnDelayMs;
            timingScratch[2] = -1L;
            return;
        }
        timingScratch[0] = computeMakerOutboundDelayMs();
        timingScratch[1] = staticNetworkOneWayMs;
        timingScratch[2] = -1L;
    }

    private ClobWireCancelResult evaluateCancelAtServer(
            List<String> clobOrderIds,
            long wsEventTs,
            long returnDelayMs) {
        List<String> canceled = new ArrayList<>(clobOrderIds.size());
        Map<String, String> notCanceled = new LinkedHashMap<>();
        for (String reqId : clobOrderIds) {
            if (reqId == null || reqId.isBlank()) {
                continue;
            }
            String norm = normalizeClobId(reqId);
            String restingClientId = restingClientByNormClobId.get(norm);
            RestingOrder removed = restingClientId != null ? removeRestingOrderAndMergeGap(restingClientId) : null;
            if (removed != null) {
                ServerOrderRecord rec = serverOrderHistory.get(norm);
                if (rec != null) {
                    rec.status = "CANCELED";
                }
                canceled.add(reqId);
                scheduleUserWsOrFallback(wsEventTs, returnDelayMs, () ->
                        protocolCoordinator.onUserOrderEvent(
                                new ClobWireUserOrderEvent(reqId, "CANCELLATION", "CANCELED", wsEventTs)));
            } else {
                if (!serverOrderHistory.containsKey(norm)) {
                    serverTombstonedNormIds.add(norm);
                }
                notCanceled.put(reqId, ALREADY_GONE_REASON);
            }
        }
        return new ClobWireCancelResult(canceled, notCanceled);
    }

    private String nextDeterministicSimOrderId(String clientOrderId) {
        return "0xsim-" + (++clientOrderSignSeq) + "-" + clientOrderId;
    }

    /**
     * Processes a typed Polymarket CLOB {@code last_trade_price} print against resting maker orders
     * on the canonical {@code UP} grid, enforcing strict shared aggressor volume conservation across
     * all price-time-prioritized resting orders (including tail-peer depletion across swept levels)
     * and restoring any provisional {@code 150 ms} pro-rata clamp reductions before running exact FIFO.
     *
     * @param isUp              {@code true} if the trade printed on the UP token, {@code false} for DOWN
     * @param isBuyTaker        {@code true} if the aggressor was {@code BUY}, {@code false} for {@code SELL}
     * @param tradeTick         1-bps trade tick in {@code [1, 10_000]}
     * @param tradeSize         traded share quantity
     * @param serverTimestampMs exchange matching-engine timestamp in epoch ms UTC ({@code <= 0} if unavailable)
     * @param eventTsMs         local receipt / simulated event timestamp in epoch milliseconds UTC
     */
    public void onLastTrade(
            boolean isUp,
            boolean isBuyTaker,
            int tradeTick,
            double tradeSize,
            long serverTimestampMs,
            long eventTsMs) {
        typedTradesSeen = true;
        orderBook.recordTradeTimestamp(serverTimestampMs, eventTsMs);
        if (latencyModel != null) {
            latencyModel.onClobMarketFrame(eventTsMs);
        }
        if (maxTakerClobLatencyMs > takerClobLatencyMs) {
            recordClobActivity(eventTsMs);
        }
        if (restingOrders.isEmpty() || reportSink == null
                || tradeTick <= 0 || tradeTick > PolymarketOrderBook.MAX_TICK
                || !Double.isFinite(tradeSize) || tradeSize <= EPS) {
            return;
        }
        boolean hitUpBid = (isUp != isBuyTaker);
        int canonTradeTick = isUp ? tradeTick : (PolymarketOrderBook.MAX_TICK - tradeTick);
        processCanonicalTrade(hitUpBid, canonTradeTick, tradeSize, eventTsMs, false);
    }

    /**
     * Records an untyped historical {@code event_code = 3} ({@code last_trade_price}) timestamp from the
     * pre-2026-11-28 archive where {@code tick/size/is_up} are {@code NULL}, reconstructing finite-volume
     * directional trade prints 1-to-1 from unclaimed canonical BBO depth depletions inside the empirical
     * {@code [-15 ms, +120 ms]} server-timestamp window.
     *
     * @param serverTsMs  Polymarket matching-engine server timestamp in epoch milliseconds UTC
     * @param receiptTsMs local collector receipt timestamp in epoch milliseconds UTC
     */
    public void onUntypedLastTradeTimestamp(long serverTsMs, long receiptTsMs) {
        typedTradesSeen = false;
        orderBook.recordTradeTimestamp(serverTsMs, receiptTsMs);
        if (latencyModel != null) {
            latencyModel.onClobMarketFrame(receiptTsMs);
        }
        if (maxTakerClobLatencyMs > takerClobLatencyMs) {
            recordClobActivity(receiptTsMs);
        }
        if (historicalMakerFillMode == HistoricalMakerFillMode.CONSERVATIVE_LOWER_BOUND) {
            return;
        }
        long effectiveServerTs = serverTsMs > 0L ? serverTsMs : receiptTsMs;
        if (!tryMatchUntypedTradeAgainstBboDrops(effectiveServerTs, receiptTsMs, false)) {
            pushPendingUntypedTrade(effectiveServerTs);
        }
    }

    /**
     * Processes a peer L2 order book mutation:
     * <ol>
     *   <li>Updates segmented FIFO queues (pro-rata cancellations + {@code 150 ms} clamp credit);</li>
     *   <li>When untyped historical mode may be active, records canonical BBO depth depletions into
     *       the zero-GC reconstruction ring and resolves any pending reverse-ordered untyped prints;</li>
     *   <li>Executes volume-capped L2 strict cross-through fills consuming opposite-side liquidity
     *       directly from {@link PolymarketOrderBook}.</li>
     * </ol>
     *
     * @param eventTsMs book mutation timestamp in epoch milliseconds UTC
     */
    public void onOrderBookMutated(long eventTsMs) {
        if (latencyModel != null) {
            latencyModel.onClobMarketFrame(eventTsMs);
            maybeEmitSyntheticProbe(eventTsMs);
        }
        if (maxTakerClobLatencyMs > takerClobLatencyMs) {
            recordClobActivity(eventTsMs);
        }

        // 1. Update segmented FIFO queues (pro-rata cancellations + 150ms clamp credit) BEFORE untyped matching
        if (!restingOrders.isEmpty()) {
            updateRestingLevelQueuesOnMutation(eventTsMs);
        }

        // 2. Capture canonical top-2 BBO depth drops when typed trades have not been seen on this candle
        boolean trackUntypedBbo = !typedTradesSeen
                && historicalMakerFillMode == HistoricalMakerFillMode.TRADE_CORRELATED_FIFO;
        if (trackUntypedBbo) {
            int curUpBid1 = orderBook.getEffectiveBestBidTick(true);
            double curUpBid1Depth = curUpBid1 >= 0 ? orderBook.getRestingDepthAtTick(true, true, curUpBid1) : 0.0;
            int curUpAsk1 = orderBook.getEffectiveBestAskTick(true);
            double curUpAsk1Depth = curUpAsk1 <= PolymarketOrderBook.MAX_TICK
                    ? orderBook.getRestingDepthAtTick(true, false, curUpAsk1)
                    : 0.0;
            long bookServerTs = resolveBookServerTimestampMs(eventTsMs);
            if (prevCanonInitialized) {
                boolean pushedDrop = recordCanonicalBboDepletions(
                        bookServerTs, curUpBid1, curUpBid1Depth, curUpAsk1, curUpAsk1Depth);
                if (pushedDrop && pendingUntypedCount > 0) {
                    resolvePendingUntypedTradesOnNewDrop(bookServerTs, eventTsMs);
                }
            }
        }

        // 3. Volume-capped L2 strict cross-through against PolymarketOrderBook (never triggers on touch ==)
        if (!restingOrders.isEmpty() && reportSink != null) {
            applyStrictCrossThroughFills(eventTsMs);
        }

        if (trackUntypedBbo) {
            refreshPrevCanonicalBboSnapshot();
        }
    }

    private void updateRestingLevelQueuesOnMutation(long eventTsMs) {
        int count = copyRestingOrdersToScratch();
        sortScratchByCanonicalLevelAndArrival(count);

        int idx = 0;
        while (idx < count) {
            RestingOrder first = scratchOrders[idx];
            boolean sideBid = first.canonIsUpBid;
            int tick = first.canonUpTick;
            int end = idx + 1;
            while (end < count
                    && scratchOrders[end].canonIsUpBid == sideBid
                    && scratchOrders[end].canonUpTick == tick) {
                end++;
            }

            double prevDepth = first.lastObservedLevelPeerDepth;
            double curDepth = getCanonicalPeerDepth(sideBid, tick);
            for (int j = idx; j < end; j++) {
                scratchOrders[j].lastObservedLevelPeerDepth = curDepth;
            }

            if (curDepth < prevDepth - EPS) {
                double rawDrop = prevDepth - curDepth;
                double sumFront = 0.0;
                for (int j = idx; j < end; j++) {
                    sumFront += scratchOrders[j].peerGapAhead;
                }
                double frontReduced = 0.0;
                long clampId = ++clampSeq;
                if (sumFront > EPS && prevDepth > EPS) {
                    double ratio = Math.min(1.0, rawDrop / prevDepth);
                    double newSumFront = 0.0;
                    for (int j = idx; j < end; j++) {
                        RestingOrder o = scratchOrders[j];
                        double dq = o.peerGapAhead * ratio;
                        o.peerGapAhead = Math.max(0.0, o.peerGapAhead - dq);
                        if (dq > EPS) {
                            o.recordProvisionalClamp(clampId, dq);
                        }
                        frontReduced += dq;
                        newSumFront += o.peerGapAhead;
                    }
                    if (newSumFront > curDepth + EPS) {
                        double excess = newSumFront - curDepth;
                        for (int j = end - 1; j >= idx && excess > EPS; j--) {
                            RestingOrder o = scratchOrders[j];
                            double trim = Math.min(o.peerGapAhead, excess);
                            if (trim > EPS) {
                                o.peerGapAhead -= trim;
                                addToRecordedClampDelta(o, clampId, trim);
                                frontReduced += trim;
                                excess -= trim;
                            }
                        }
                    }
                }
                pushClampCredit(clampId, eventTsMs, sideBid, tick, rawDrop, frontReduced);
            }
            idx = end;
        }
        clearScratchSlots(count);
    }

    private static void addToRecordedClampDelta(RestingOrder order, long clampId, double extra) {
        for (int i = 0; i < ORDER_CLAMP_HISTORY_CAP; i++) {
            if (order.recentClampIds[i] == clampId) {
                order.recentClampDeltas[i] += extra;
                return;
            }
        }
        order.recordProvisionalClamp(clampId, extra);
    }

    private void applyStrictCrossThroughFills(long eventTsMs) {
        int curUpBid = orderBook.getPeerBestBidTick(true, externalLiveOwnUpDepthLookup);
        int curUpAsk = orderBook.getPeerBestAskTick(true, externalLiveOwnUpDepthLookup);
        long netOneWayMs = computeNetworkOneWayDelayMs(eventTsMs);
        long fillReturnDelayMs = computeUserWsInboundDelayMs(eventTsMs);
        long wsExtraLagMs = Math.max(0L, fillReturnDelayMs - netOneWayMs);
        long reportTs = eventTsMs + fillReturnDelayMs;

        beginScratchGuard();
        try {
            int count = copyRestingOrdersToScratch();
            sortScratchByPriceTimePriority(count);

            for (int i = 0; i < count; i++) {
                RestingOrder order = scratchOrders[i];
                scratchOrders[i] = null;
                if (order.remainingShares <= EPS) {
                    continue;
                }
                boolean strictlyCrossed;
                if (order.canonIsUpBid) {
                    strictlyCrossed = curUpAsk >= 0 && curUpAsk <= PolymarketOrderBook.MAX_TICK
                            && curUpAsk < order.canonUpTick;
                } else {
                    strictlyCrossed = curUpBid >= 0 && curUpBid <= PolymarketOrderBook.MAX_TICK
                            && curUpBid > order.canonUpTick;
                }
                if (!strictlyCrossed) {
                    continue;
                }
                double filled = orderBook.consumeMakerCrossedLiquidity(
                        order.canonIsUpBid, order.canonUpTick, order.remainingShares, externalLiveOwnUpDepthLookup);
                if (filled > EPS) {
                    order.peerGapAhead = 0.0;
                    emitMakerFill(order, filled, reportTs, fillReturnDelayMs, wsExtraLagMs);
                    if (order.canonIsUpBid) {
                        curUpAsk = orderBook.getPeerBestAskTick(true, externalLiveOwnUpDepthLookup);
                    } else {
                        curUpBid = orderBook.getPeerBestBidTick(true, externalLiveOwnUpDepthLookup);
                    }
                }
            }
        } finally {
            endScratchGuardAndFlush();
        }
    }

    private void processCanonicalTrade(
            boolean hitUpBid,
            int canonTradeTick,
            double tradeSize,
            long eventTsMs,
            boolean reconstructedHistorical) {
        if (restingOrders.isEmpty() || reportSink == null || tradeSize <= EPS) {
            return;
        }
        beginScratchGuard();
        int candidateCount = 0;
        try {
            ensureScratchCapacity(restingOrders.size());
            for (RestingOrder order : restingOrders.values()) {
                if (order.remainingShares > EPS
                        && order.canonIsUpBid == hitUpBid
                        && (hitUpBid ? order.canonUpTick >= canonTradeTick : order.canonUpTick <= canonTradeTick)) {
                    scratchOrders[candidateCount++] = order;
                }
            }
            if (candidateCount == 0) {
                return;
            }
            sortScratchByPriceTimePriority(candidateCount);

            double remainingTradeSize = tradeSize;
            long netOneWayMs = computeNetworkOneWayDelayMs(eventTsMs);
            long fillReturnDelayMs = computeUserWsInboundDelayMs(eventTsMs);
            long wsExtraLagMs = Math.max(0L, fillReturnDelayMs - netOneWayMs);
            long reportTs = eventTsMs + fillReturnDelayMs;

            int idx = 0;
            while (idx < candidateCount && remainingTradeSize > EPS) {
                int levelTick = scratchOrders[idx].canonUpTick;
                int end = idx + 1;
                while (end < candidateCount && scratchOrders[end].canonUpTick == levelTick) {
                    end++;
                }

                double preLevelDepth = scratchOrders[idx].lastObservedLevelPeerDepth;
                double sumFrontBeforeRestore = 0.0;
                for (int j = idx; j < end; j++) {
                    sumFrontBeforeRestore += scratchOrders[j].peerGapAhead;
                }

                // 1. Undo any matching provisional pro-rata clamp deltas for this trade so exact FIFO runs cleanly
                double claimedTailOnLevel = 0.0;
                boolean claimedAnyClamp = false;
                int nClamps = Math.min(clampRingCount, CLAMP_RING_CAP);
                if (nClamps > 0) {
                    int cStart = (clampRingCursor - nClamps) & CLAMP_RING_MASK;
                    double matchBudget = remainingTradeSize;
                    for (int k = 0; k < nClamps && matchBudget > EPS; k++) {
                        int slot = (cStart + k) & CLAMP_RING_MASK;
                        if (clampClaimed[slot]
                                || clampIsUpBid[slot] != hitUpBid
                                || clampTick[slot] != levelTick) {
                            continue;
                        }
                        long ageMs = eventTsMs - clampTsMs[slot];
                        if (ageMs < 0L || ageMs > CLAMP_CREDIT_WINDOW_MS) {
                            continue;
                        }
                        if (matchBudget + SIZE_TOL >= clampRawDrop[slot]) {
                            clampClaimed[slot] = true;
                            claimedAnyClamp = true;
                            long cid = clampIdRing[slot];
                            for (int j = idx; j < end; j++) {
                                scratchOrders[j].restoreProvisionalClamp(cid);
                            }
                            double tailPart = Math.max(0.0, clampRawDrop[slot] - clampFrontReduced[slot]);
                            claimedTailOnLevel += tailPart;
                            matchBudget = Math.max(0.0, matchBudget - clampRawDrop[slot]);
                        }
                    }
                }

                // 2. Run strict FIFO across own orders on this canonical level
                double levelQUsed = 0.0;
                for (int j = idx; j < end && remainingTradeSize > EPS; j++) {
                    RestingOrder order = scratchOrders[j];
                    if (order.remainingShares <= EPS) {
                        continue;
                    }
                    double qUsed = Math.min(order.peerGapAhead, remainingTradeSize);
                    if (qUsed > EPS) {
                        order.peerGapAhead -= qUsed;
                        remainingTradeSize -= qUsed;
                        levelQUsed += qUsed;
                    }
                    if (remainingTradeSize > EPS) {
                        double fill = Math.min(order.remainingShares, remainingTradeSize);
                        if (fill > EPS) {
                            remainingTradeSize -= fill;
                            emitMakerFill(order, fill, reportTs, fillReturnDelayMs, wsExtraLagMs);
                        }
                    }
                }

                // 3. When sweeping strictly past this level toward a worse canonTradeTick, deduct tail peers
                //    standing behind our last own order so volume never leaks onto worse ticks!
                double tailUsed = 0.0;
                if (remainingTradeSize > EPS && levelTick != canonTradeTick) {
                    double tailPeers = Math.max(0.0, preLevelDepth - sumFrontBeforeRestore) + claimedTailOnLevel;
                    if (tailPeers > EPS) {
                        tailUsed = Math.min(tailPeers, remainingTradeSize);
                        remainingTradeSize -= tailUsed;
                    }
                }

                // 4. If trade arrived BEFORE price_change, pre-debit lastObservedLevelPeerDepth on surviving orders
                if (!claimedAnyClamp && (levelQUsed + tailUsed) > EPS) {
                    double peerDebit = levelQUsed + tailUsed;
                    for (int j = idx; j < end; j++) {
                        RestingOrder order = scratchOrders[j];
                        if (order.remainingShares > EPS) {
                            order.lastObservedLevelPeerDepth = Math.max(0.0, order.lastObservedLevelPeerDepth - peerDebit);
                        }
                    }
                }
                idx = end;
            }
        } finally {
            clearScratchSlots(candidateCount);
            endScratchGuardAndFlush();
        }
    }

    private boolean recordCanonicalBboDepletions(
            long bookServerTs,
            int curUpBid1,
            double curUpBid1Depth,
            int curUpAsk1,
            double curUpAsk1Depth) {
        boolean pushed = false;
        if (prevUpBid1Tick >= 0) {
            double nowAtPrevBid1 = orderBook.getRestingDepthAtTick(true, true, prevUpBid1Tick);
            if (prevUpBid1Depth > nowAtPrevBid1 + EPS) {
                pushBboDrop(bookServerTs, true, prevUpBid1Tick, prevUpBid1Depth - nowAtPrevBid1);
                pushed = true;
            }
            if (nowAtPrevBid1 <= EPS && curUpBid1 >= 0 && curUpBid1 < prevUpBid1Tick
                    && prevUpBid2Tick == curUpBid1 && prevUpBid2Depth > curUpBid1Depth + EPS) {
                pushBboDrop(bookServerTs, true, curUpBid1, prevUpBid2Depth - curUpBid1Depth);
                pushed = true;
            }
        }
        if (prevUpAsk1Tick <= PolymarketOrderBook.MAX_TICK) {
            double nowAtPrevAsk1 = orderBook.getRestingDepthAtTick(true, false, prevUpAsk1Tick);
            if (prevUpAsk1Depth > nowAtPrevAsk1 + EPS) {
                pushBboDrop(bookServerTs, false, prevUpAsk1Tick, prevUpAsk1Depth - nowAtPrevAsk1);
                pushed = true;
            }
            if (nowAtPrevAsk1 <= EPS && curUpAsk1 <= PolymarketOrderBook.MAX_TICK && curUpAsk1 > prevUpAsk1Tick
                    && prevUpAsk2Tick == curUpAsk1 && prevUpAsk2Depth > curUpAsk1Depth + EPS) {
                pushBboDrop(bookServerTs, false, curUpAsk1, prevUpAsk2Depth - curUpAsk1Depth);
                pushed = true;
            }
        }
        return pushed;
    }

    private void resolvePendingUntypedTradesOnNewDrop(long latestDropServerTs, long eventTsMs) {
        int n = Math.min(pendingUntypedCount, PENDING_UNTYPED_CAP);
        int start = (pendingUntypedCursor - n) & PENDING_UNTYPED_MASK;
        for (int k = 0; k < n; k++) {
            int slot = (start + k) & PENDING_UNTYPED_MASK;
            if (pendingUntypedClaimed[slot]) {
                continue;
            }
            long tradeSrv = pendingUntypedSrvTs[slot];
            if (latestDropServerTs - tradeSrv > UNTYPED_MAX_REVERSE_LAG_MS) {
                pendingUntypedClaimed[slot] = true;
                continue;
            }
            if (tryMatchUntypedTradeAgainstBboDrops(tradeSrv, eventTsMs, true)) {
                pendingUntypedClaimed[slot] = true;
            }
        }
    }

    private boolean tryMatchUntypedTradeAgainstBboDrops(
            long tradeServerTs,
            long eventTsMs,
            boolean allowReverseWindow) {
        int n = Math.min(dropRingCount, BBO_DROP_RING_CAP);
        if (n == 0) {
            return false;
        }
        int start = (dropRingCursor - n) & BBO_DROP_RING_MASK;
        long minLag = allowReverseWindow ? -UNTYPED_MAX_REVERSE_LAG_MS : 0L;
        long maxLag = UNTYPED_MAX_FORWARD_LAG_MS;

        int winnerSlot = -1;
        long bestDist = Long.MAX_VALUE;
        for (int k = 0; k < n; k++) {
            int slot = (start + k) & BBO_DROP_RING_MASK;
            if (dropClaimed[slot]) {
                continue;
            }
            long lag = tradeServerTs - dropSrvTs[slot];
            if (lag < minLag || lag > maxLag) {
                continue;
            }
            long dist = Math.abs(lag - UNTYPED_TARGET_LAG_MS);
            if (dist < bestDist) {
                bestDist = dist;
                winnerSlot = slot;
            }
        }
        if (winnerSlot < 0) {
            return false;
        }

        long winSrv = dropSrvTs[winnerSlot];
        boolean winSide = dropIsUpBid[winnerSlot];
        int clusterCount = 0;

        for (int k = 0; k < n; k++) {
            int slot = (start + k) & BBO_DROP_RING_MASK;
            if (dropClaimed[slot] || dropIsUpBid[slot] != winSide) {
                continue;
            }
            long lag = tradeServerTs - dropSrvTs[slot];
            if (lag < minLag || lag > maxLag) {
                continue;
            }
            if (Math.abs(dropSrvTs[slot] - winSrv) <= UNTYPED_SWEEP_CLUSTER_MS) {
                dropClaimed[slot] = true;
                int t = dropTick[slot];
                double d = dropShares[slot];
                if (d <= EPS) {
                    continue;
                }
                int existingIdx = -1;
                for (int c = 0; c < clusterCount; c++) {
                    if (clusterTicks[c] == t) {
                        existingIdx = c;
                        break;
                    }
                }
                if (existingIdx >= 0) {
                    clusterDrops[existingIdx] += d;
                } else {
                    clusterTicks[clusterCount] = t;
                    clusterDrops[clusterCount] = d;
                    clusterCount++;
                }
            }
        }

        // Sort distinct clustered ticks best-to-worst (highest down for UP_BID, lowest up for UP_ASK)
        for (int i = 1; i < clusterCount; i++) {
            int curT = clusterTicks[i];
            double curD = clusterDrops[i];
            int j = i - 1;
            while (j >= 0 && (winSide ? clusterTicks[j] < curT : clusterTicks[j] > curT)) {
                clusterTicks[j + 1] = clusterTicks[j];
                clusterDrops[j + 1] = clusterDrops[j];
                j--;
            }
            clusterTicks[j + 1] = curT;
            clusterDrops[j + 1] = curD;
        }

        // Replay each level drop best-to-worst so volume depleted at better levels never spills onto worse ticks
        for (int i = 0; i < clusterCount; i++) {
            processCanonicalTrade(winSide, clusterTicks[i], clusterDrops[i], eventTsMs, true);
        }
        return true;
    }

    private void emitMakerFill(
            RestingOrder order,
            double fill,
            long reportTs,
            long returnDelayMs,
            long wsExtraLagMs) {
        order.remainingShares = Math.max(0.0, order.remainingShares - fill);
        boolean isDone = order.remainingShares <= EPS;
        ServerOrderRecord rec = serverOrderHistory.get(order.normSimOrderId);
        if (rec != null) {
            rec.sizeMatchedShares += fill;
            if (isDone) {
                rec.status = "MATCHED";
            }
        }
        if (isDone) {
            removeRestingOrderAndMergeGap(order.command.clientOrderId());
        }
        String tradeId = "sim-tr-" + (++simTradeSeq);
        ClobWireUserTradeEvent wsTrade = new ClobWireUserTradeEvent(
                tradeId,
                order.simOrderId,
                "",
                order.isBuy,
                true,
                order.limitPrice,
                fill,
                -1,
                "MATCHED",
                reportTs,
                wsExtraLagMs);
        scheduleUserWsOrFallback(reportTs, returnDelayMs, () -> protocolCoordinator.onUserTradeEvent(wsTrade));
    }

    private RestingOrder removeRestingOrderAndMergeGap(String clientOrderId) {
        RestingOrder removed = restingOrders.remove(clientOrderId);
        if (removed == null) {
            return null;
        }
        restingClientByNormClobId.remove(removed.normSimOrderId, clientOrderId);
        if (removed.peerGapAhead > EPS && !restingOrders.isEmpty()) {
            RestingOrder nextOnLevel = null;
            for (RestingOrder candidate : restingOrders.values()) {
                if (candidate.canonIsUpBid == removed.canonIsUpBid
                        && candidate.canonUpTick == removed.canonUpTick
                        && candidate.arrivalSeq > removed.arrivalSeq
                        && (nextOnLevel == null || candidate.arrivalSeq < nextOnLevel.arrivalSeq)) {
                    nextOnLevel = candidate;
                }
            }
            if (nextOnLevel != null) {
                nextOnLevel.peerGapAhead += removed.peerGapAhead;
            }
        }
        return removed;
    }

    private void applySelfTradePrevention(
            boolean incomingCanonIsUpBid,
            int incomingCanonTick,
            long arriveTs,
            long returnDelayMs) {
        if (restingOrders.isEmpty()) {
            return;
        }
        long reportTs = arriveTs + returnDelayMs;
        beginScratchGuard();
        try {
            int count = copyRestingOrdersToScratch();
            for (int i = 0; i < count; i++) {
                RestingOrder resting = scratchOrders[i];
                scratchOrders[i] = null;
                if (resting.canonIsUpBid == incomingCanonIsUpBid) {
                    continue;
                }
                boolean crosses = incomingCanonIsUpBid
                        ? resting.canonUpTick <= incomingCanonTick
                        : resting.canonUpTick >= incomingCanonTick;
                if (crosses) {
                    removeRestingOrderAndMergeGap(resting.command.clientOrderId());
                    ServerOrderRecord rec = serverOrderHistory.get(resting.normSimOrderId);
                    if (rec != null) {
                        rec.status = "CANCELED";
                    }
                    String cancelledOrderId = resting.simOrderId;
                    scheduleUserWsOrFallback(reportTs, returnDelayMs, () ->
                            protocolCoordinator.onUserOrderEvent(
                                    new ClobWireUserOrderEvent(cancelledOrderId, "CANCELLATION", "CANCELED", reportTs)));
                }
            }
        } finally {
            endScratchGuardAndFlush();
        }
    }

    private ClobWireOrderResult evaluateOrderArrivalAtServer(
            ClobWireSubmitItem item,
            long arriveTs,
            long reportTs) {
        OrderCommand command = item.command();
        OrderType orderType = command.orderType();
        boolean isUp = item.side() == TradeDirection.UP;
        boolean isBuy = item.isBuy();
        int limitPriceMc = item.limitPriceMc();
        int limitTick = limitPriceMc * 10;
        double limitPrice = limitPriceMc * 1e-3;
        double requestedShares = item.normalizedShares();
        String simId = item.precomputedOrderId();
        String normId = normalizeClobId(simId);

        if (!normId.isEmpty() && serverTombstonedNormIds.remove(normId)) {
            return new ClobWireOrderResult(
                    false,
                    "",
                    "rejected",
                    0L,
                    0L,
                    "HTTP 400: {\"error\":\"order " + simId + " is invalid. Already canceled.\"}");
        }

        boolean canonIsUpBid = toCanonicalUpBid(isUp, isBuy);
        int canonUpTick = toCanonicalUpTick(isUp, limitTick);

        if (orderType == OrderType.GTC_POST_ONLY) {
            if (isMarketableNow(isUp, isBuy, limitTick)) {
                return new ClobWireOrderResult(false, "", "rejected", 0L, 0L, POST_ONLY_CROSS_ERROR);
            }
            applySelfTradePrevention(canonIsUpBid, canonUpTick, arriveTs, computeNetworkOneWayDelayMs(arriveTs));
            restOrderOnServerBook(command, simId, isBuy, limitPrice, canonIsUpBid, canonUpTick,
                    requestedShares, requestedShares, 0.0, reportTs);
            return new ClobWireOrderResult(true, simId, "live", 0L, 0L, "");
        }

        applySelfTradePrevention(canonIsUpBid, canonUpTick, arriveTs, computeNetworkOneWayDelayMs(arriveTs));

        if (orderType == OrderType.FAK) {
            PolymarketOrderBook.FillResult fill = orderBook.executeFill(
                    isUp, isBuy, requestedShares, limitPrice, externalLiveOwnUpDepthLookup);
            if (fill.executedShares() <= EPS) {
                return new ClobWireOrderResult(false, "", "rejected", 0L, 0L, FAK_NO_MATCH_ERROR);
            }
            if (!typedTradesSeen) {
                refreshPrevCanonicalBboSnapshot();
            }
            long microSh = toMicroUnits(fill.executedShares());
            long microUsdc = toMicroUnits(fill.executedShares() * fill.avgPrice());
            serverOrderHistory.put(normId, new ServerOrderRecord(
                    simId, requestedShares, fill.avgPrice(), "MATCHED", fill.executedShares()));
            return new ClobWireOrderResult(true, simId, "matched", microSh, microUsdc, "");
        }

        if (orderType == OrderType.FOK) {
            double fillable = isBuy
                    ? orderBook.estimateBuyFillableShares(isUp, limitPrice, externalLiveOwnUpDepthLookup)
                    : orderBook.estimateSellFillableShares(isUp, limitPrice, externalLiveOwnUpDepthLookup);
            if (fillable + EPS < requestedShares) {
                return new ClobWireOrderResult(false, "", "rejected", 0L, 0L, FOK_NO_MATCH_ERROR);
            }
            PolymarketOrderBook.FillResult fill = orderBook.executeFill(
                    isUp, isBuy, requestedShares, limitPrice, externalLiveOwnUpDepthLookup);
            if (!typedTradesSeen) {
                refreshPrevCanonicalBboSnapshot();
            }
            long microSh = toMicroUnits(fill.executedShares());
            long microUsdc = toMicroUnits(fill.executedShares() * fill.avgPrice());
            serverOrderHistory.put(normId, new ServerOrderRecord(
                    simId, requestedShares, fill.avgPrice(), "MATCHED", fill.executedShares()));
            return new ClobWireOrderResult(true, simId, "matched", microSh, microUsdc, "");
        }

        // GTC: cross marketable liquidity as taker first, then rest any unfilled remainder
        if (isMarketableNow(isUp, isBuy, limitTick)) {
            PolymarketOrderBook.FillResult fill = orderBook.executeFill(
                    isUp, isBuy, requestedShares, limitPrice, externalLiveOwnUpDepthLookup);
            double executed = fill.executedShares();
            double remaining = Math.max(0.0, requestedShares - executed);
            if (executed > EPS && !typedTradesSeen) {
                refreshPrevCanonicalBboSnapshot();
            }
            if (executed > EPS && remaining <= EPS) {
                long microSh = toMicroUnits(executed);
                long microUsdc = toMicroUnits(executed * fill.avgPrice());
                serverOrderHistory.put(normId, new ServerOrderRecord(
                        simId, requestedShares, fill.avgPrice(), "MATCHED", executed));
                return new ClobWireOrderResult(true, simId, "matched", microSh, microUsdc, "");
            }
            if (executed > EPS) {
                restOrderOnServerBook(command, simId, isBuy, limitPrice, canonIsUpBid, canonUpTick,
                        requestedShares, remaining, executed, reportTs);
                long microSh = toMicroUnits(executed);
                long microUsdc = toMicroUnits(executed * fill.avgPrice());
                return new ClobWireOrderResult(true, simId, "live", microSh, microUsdc, "");
            }
        }

        restOrderOnServerBook(command, simId, isBuy, limitPrice, canonIsUpBid, canonUpTick,
                requestedShares, requestedShares, 0.0, reportTs);
        return new ClobWireOrderResult(true, simId, "live", 0L, 0L, "");
    }

    private void restOrderOnServerBook(
            OrderCommand command,
            String simId,
            boolean isBuy,
            double limitPrice,
            boolean canonIsUpBid,
            int canonUpTick,
            double originalShares,
            double remainingShares,
            double alreadyMatchedShares,
            long reportTs) {
        ensurePrevCanonicalBboInitialized();
        String clientOrderId = command.clientOrderId();
        double levelPeerDepth = getCanonicalPeerDepth(canonIsUpBid, canonUpTick);
        double peerGapForNew = computePeerGapForNewOrder(canonIsUpBid, canonUpTick, levelPeerDepth);
        RestingOrder resting = new RestingOrder(
                command, simId, isBuy, limitPrice, canonIsUpBid, canonUpTick,
                ++arrivalSequence, reportTs, remainingShares, peerGapForNew, levelPeerDepth);
        restingOrders.put(clientOrderId, resting);
        restingClientByNormClobId.put(resting.normSimOrderId, clientOrderId);
        serverOrderHistory.put(resting.normSimOrderId, new ServerOrderRecord(
                simId, originalShares, limitPrice, "LIVE", alreadyMatchedShares));
    }

    private static long toMicroUnits(double value) {
        return value > 0.0 && Double.isFinite(value) ? Math.round(value * 1_000_000.0) : 0L;
    }

    private double computePeerGapForNewOrder(boolean canonIsUpBid, int canonUpTick, double levelPeerDepth) {
        double priorPeerGaps = 0.0;
        for (RestingOrder existing : restingOrders.values()) {
            if (existing.canonIsUpBid == canonIsUpBid && existing.canonUpTick == canonUpTick) {
                priorPeerGaps += existing.peerGapAhead;
            }
        }
        return Math.max(0.0, levelPeerDepth - priorPeerGaps);
    }

    private void ensurePrevCanonicalBboInitialized() {
        if (!prevCanonInitialized && !typedTradesSeen) {
            refreshPrevCanonicalBboSnapshot();
        }
    }

    private void refreshPrevCanonicalBboSnapshot() {
        prevUpBid1Tick = orderBook.getEffectiveBestBidTick(true);
        prevUpBid1Depth = prevUpBid1Tick >= 0 ? orderBook.getRestingDepthAtTick(true, true, prevUpBid1Tick) : 0.0;
        prevUpBid2Tick = prevUpBid1Tick > 0 ? orderBook.getNextCanonicalUpBidTickBelow(prevUpBid1Tick) : -1;
        prevUpBid2Depth = prevUpBid2Tick >= 0 ? orderBook.getRestingDepthAtTick(true, true, prevUpBid2Tick) : 0.0;

        prevUpAsk1Tick = orderBook.getEffectiveBestAskTick(true);
        prevUpAsk1Depth = prevUpAsk1Tick <= PolymarketOrderBook.MAX_TICK
                ? orderBook.getRestingDepthAtTick(true, false, prevUpAsk1Tick)
                : 0.0;
        prevUpAsk2Tick = prevUpAsk1Tick < PolymarketOrderBook.MAX_TICK
                ? orderBook.getNextCanonicalUpAskTickAbove(prevUpAsk1Tick)
                : (PolymarketOrderBook.MAX_TICK + 1);
        prevUpAsk2Depth = prevUpAsk2Tick <= PolymarketOrderBook.MAX_TICK
                ? orderBook.getRestingDepthAtTick(true, false, prevUpAsk2Tick)
                : 0.0;
        prevCanonInitialized = true;
    }

    private void pushClampCredit(
            long clampId,
            long eventTsMs,
            boolean canonIsUpBid,
            int canonTick,
            double rawDrop,
            double frontReduced) {
        int slot = clampRingCursor;
        clampIdRing[slot] = clampId;
        clampTsMs[slot] = eventTsMs;
        clampIsUpBid[slot] = canonIsUpBid;
        clampTick[slot] = canonTick;
        clampRawDrop[slot] = rawDrop;
        clampFrontReduced[slot] = frontReduced;
        clampClaimed[slot] = false;
        clampRingCursor = (slot + 1) & CLAMP_RING_MASK;
        if (clampRingCount < CLAMP_RING_CAP) {
            clampRingCount++;
        }
    }

    private void pushBboDrop(long serverTsMs, boolean canonIsUpBid, int canonTick, double drop) {
        int slot = dropRingCursor;
        dropSrvTs[slot] = serverTsMs;
        dropIsUpBid[slot] = canonIsUpBid;
        dropTick[slot] = canonTick;
        dropShares[slot] = drop;
        dropClaimed[slot] = false;
        dropRingCursor = (slot + 1) & BBO_DROP_RING_MASK;
        if (dropRingCount < BBO_DROP_RING_CAP) {
            dropRingCount++;
        }
    }

    private void pushPendingUntypedTrade(long serverTsMs) {
        int slot = pendingUntypedCursor;
        pendingUntypedSrvTs[slot] = serverTsMs;
        pendingUntypedClaimed[slot] = false;
        pendingUntypedCursor = (slot + 1) & PENDING_UNTYPED_MASK;
        if (pendingUntypedCount < PENDING_UNTYPED_CAP) {
            pendingUntypedCount++;
        }
    }

    private long resolveBookServerTimestampMs(long fallbackEventTsMs) {
        long sUp = orderBook.getLastServerTimestampMs(true);
        long sDown = orderBook.getLastServerTimestampMs(false);
        long best = Math.max(sUp, sDown);
        return best > 0L ? best : fallbackEventTsMs;
    }

    private double getCanonicalPeerDepth(boolean canonIsUpBid, int canonUpTick) {
        double raw = orderBook.getRestingDepthAtTick(true, canonIsUpBid, canonUpTick);
        if (raw <= EPS || externalLiveOwnUpDepthLookup == null) {
            return raw;
        }
        double ext = externalLiveOwnUpDepthLookup.getOwnRestingSharesOnUpBook(canonIsUpBid, canonUpTick);
        return ext > 0.0 ? Math.max(0.0, raw - ext) : raw;
    }

    private boolean isMarketableNow(boolean isUp, boolean isBuy, int limitTick) {
        if (isBuy) {
            int bestAsk = orderBook.getPeerBestAskTick(isUp, externalLiveOwnUpDepthLookup);
            return bestAsk >= 0 && bestAsk <= PolymarketOrderBook.MAX_TICK && bestAsk <= limitTick;
        } else {
            int bestBid = orderBook.getPeerBestBidTick(isUp, externalLiveOwnUpDepthLookup);
            return bestBid >= 0 && bestBid <= PolymarketOrderBook.MAX_TICK && bestBid >= limitTick;
        }
    }

    private static boolean toCanonicalUpBid(boolean isUp, boolean isBuy) {
        return isUp ? isBuy : !isBuy;
    }

    private static int toCanonicalUpTick(boolean isUp, int limitTick) {
        return isUp ? limitTick : (PolymarketOrderBook.MAX_TICK - limitTick);
    }

    private void beginScratchGuard() {
        scratchGuardDepth++;
    }

    private void endScratchGuardAndFlush() {
        scratchGuardDepth--;
        if (scratchGuardDepth == 0 && !flushingSyncReports && syncReportHead < syncReportTail) {
            flushingSyncReports = true;
            try {
                while (syncReportHead < syncReportTail) {
                    int idx = syncReportHead++;
                    ExecutionReport r = syncReportBuf[idx];
                    long ts = syncReportTsBuf[idx];
                    long rtt = syncReportRttBuf[idx];
                    syncReportBuf[idx] = null;
                    reportSink.onSimulatedExecutionReport(r, ts, rtt);
                }
            } finally {
                syncReportHead = 0;
                syncReportTail = 0;
                flushingSyncReports = false;
            }
        }
    }

    private void enqueueSyncReport(ExecutionReport report, long reportTs, long totalRttMs) {
        if (syncReportTail >= syncReportBuf.length) {
            int nextCap = syncReportBuf.length << 1;
            syncReportBuf = Arrays.copyOf(syncReportBuf, nextCap);
            syncReportTsBuf = Arrays.copyOf(syncReportTsBuf, nextCap);
            syncReportRttBuf = Arrays.copyOf(syncReportRttBuf, nextCap);
        }
        int idx = syncReportTail++;
        syncReportBuf[idx] = report;
        syncReportTsBuf[idx] = reportTs;
        syncReportRttBuf[idx] = totalRttMs;
    }

    private int copyRestingOrdersToScratch() {
        int n = restingOrders.size();
        ensureScratchCapacity(n);
        int idx = 0;
        for (RestingOrder order : restingOrders.values()) {
            scratchOrders[idx++] = order;
        }
        return idx;
    }

    private void sortScratchByCanonicalLevelAndArrival(int count) {
        for (int i = 1; i < count; i++) {
            RestingOrder cur = scratchOrders[i];
            int j = i - 1;
            while (j >= 0 && compareByLevelAndArrival(scratchOrders[j], cur) > 0) {
                scratchOrders[j + 1] = scratchOrders[j];
                j--;
            }
            scratchOrders[j + 1] = cur;
        }
    }

    private static int compareByLevelAndArrival(RestingOrder a, RestingOrder b) {
        if (a.canonIsUpBid != b.canonIsUpBid) {
            return a.canonIsUpBid ? -1 : 1;
        }
        int tickCmp = Integer.compare(a.canonUpTick, b.canonUpTick);
        if (tickCmp != 0) {
            return tickCmp;
        }
        return Long.compare(a.arrivalSeq, b.arrivalSeq);
    }

    private void sortScratchByPriceTimePriority(int count) {
        for (int i = 1; i < count; i++) {
            RestingOrder cur = scratchOrders[i];
            int j = i - 1;
            while (j >= 0 && compareByPriceTimePriority(scratchOrders[j], cur) > 0) {
                scratchOrders[j + 1] = scratchOrders[j];
                j--;
            }
            scratchOrders[j + 1] = cur;
        }
    }

    private static int compareByPriceTimePriority(RestingOrder a, RestingOrder b) {
        if (a.canonIsUpBid != b.canonIsUpBid) {
            return a.canonIsUpBid ? -1 : 1;
        }
        int priceCmp = a.canonIsUpBid
                ? Integer.compare(b.canonUpTick, a.canonUpTick)
                : Integer.compare(a.canonUpTick, b.canonUpTick);
        if (priceCmp != 0) {
            return priceCmp;
        }
        return Long.compare(a.arrivalSeq, b.arrivalSeq);
    }

    private void ensureScratchCapacity(int required) {
        if (required > scratchOrders.length) {
            int nextCap = scratchOrders.length;
            while (nextCap < required) {
                nextCap <<= 1;
            }
            scratchOrders = Arrays.copyOf(scratchOrders, nextCap);
        }
    }

    private void clearScratchSlots(int count) {
        for (int i = 0; i < count; i++) {
            scratchOrders[i] = null;
        }
    }

    private void scheduleOrRun(long targetTs, long delayMs, Runnable action) {
        DelayedActionScheduler activeScheduler = this.scheduler;
        if (activeScheduler == null || delayMs <= 0L) {
            action.run();
        } else {
            final long scheduledGen = this.epochGeneration;
            activeScheduler.scheduleAt(targetTs, () -> {
                if (this.epochGeneration == scheduledGen) {
                    action.run();
                }
            });
        }
    }

    private void scheduleUserWsOrFallback(long targetTs, long delayMs, Runnable action) {
        DelayedActionScheduler activeScheduler = this.scheduler;
        if (activeScheduler == null || delayMs <= 0L) {
            action.run();
        } else {
            activeScheduler.scheduleAt(targetTs, action);
        }
    }

    private void deliverCoordinatorReport(String instanceId, ExecutionReport report, long reportTs, long totalRttMs) {
        if (reportSink == null) {
            return;
        }
        if (scratchGuardDepth > 0) {
            enqueueSyncReport(report, reportTs, totalRttMs);
        } else {
            reportSink.onSimulatedExecutionReport(report, reportTs, totalRttMs);
        }
    }

    private void recordClobActivity(long timestampMs) {
        if (timestampMs <= 0L) {
            return;
        }
        long bucket = timestampMs / 100L;
        if (lastActivityBucket100Ms == Long.MIN_VALUE) {
            lastActivityBucket100Ms = bucket;
            activityCounts100Ms[(int) (bucket & ACTIVITY_RING_MASK)] = 1;
            return;
        }
        if (bucket < lastActivityBucket100Ms) {
            long lag = lastActivityBucket100Ms - bucket;
            if (lag < ACTIVITY_WINDOW_BUCKETS_100MS) {
                activityCounts100Ms[(int) (bucket & ACTIVITY_RING_MASK)]++;
            }
            return;
        }
        long advance = bucket - lastActivityBucket100Ms;
        if (advance >= ACTIVITY_RING_SLOTS) {
            Arrays.fill(activityCounts100Ms, 0);
        } else {
            for (long b = lastActivityBucket100Ms + 1L; b <= bucket; b++) {
                activityCounts100Ms[(int) (b & ACTIVITY_RING_MASK)] = 0;
            }
        }
        lastActivityBucket100Ms = bucket;
        activityCounts100Ms[(int) (bucket & ACTIVITY_RING_MASK)]++;
    }

    private int countRecentActivity1s(long timestampMs) {
        if (lastActivityBucket100Ms == Long.MIN_VALUE || timestampMs <= 0L) {
            return 0;
        }
        long nowBucket = timestampMs / 100L;
        if (nowBucket - lastActivityBucket100Ms >= ACTIVITY_WINDOW_BUCKETS_100MS) {
            return 0;
        }
        long minBucket = nowBucket - (ACTIVITY_WINDOW_BUCKETS_100MS - 1L);
        long hiBucket = Math.min(nowBucket, lastActivityBucket100Ms);
        long loBucket = Math.max(minBucket, lastActivityBucket100Ms - (ACTIVITY_RING_SLOTS - 1L));
        int sum = 0;
        for (long b = loBucket; b <= hiBucket; b++) {
            sum += activityCounts100Ms[(int) (b & ACTIVITY_RING_MASK)];
        }
        return sum;
    }

    private void maybeEmitSyntheticProbe(long eventTsMs) {
        if (syntheticProbeSink == null || eventTsMs <= 0L) {
            return;
        }
        if (nextSyntheticProbeMs == Long.MIN_VALUE) {
            nextSyntheticProbeMs = eventTsMs + SYNTHETIC_PROBE_INTERVAL_MS;
            return;
        }
        if (eventTsMs < nextSyntheticProbeMs) {
            return;
        }
        long nextSlot = nextSyntheticProbeMs + SYNTHETIC_PROBE_INTERVAL_MS;
        nextSyntheticProbeMs = nextSlot > eventTsMs ? nextSlot : (eventTsMs + SYNTHETIC_PROBE_INTERVAL_MS);
        if (latencyModel.hasLiveReplayAt(eventTsMs)) {
            return;
        }
        long tauMs = computeRemainingTauMs(eventTsMs);
        long rttMs = latencyModel.sampleMakerPlaceTotalRttMs(eventTsMs, tauMs);
        long wsExtraLagMs = latencyModel.sampleUserWsExtraLagMs(eventTsMs, tauMs, userWsLatencyMs);
        syntheticProbeSink.onProbeSample(eventTsMs, rttMs, wsExtraLagMs);
    }
}
