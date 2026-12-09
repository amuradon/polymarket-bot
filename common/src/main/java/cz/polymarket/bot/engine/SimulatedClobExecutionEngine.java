package cz.polymarket.bot.engine;

import cz.polymarket.bot.orderbook.PolymarketOrderBook;
import cz.polymarket.bot.strategy.ExecutionReport;
import cz.polymarket.bot.strategy.OrderCommand;
import cz.polymarket.bot.strategy.OrderType;
import cz.polymarket.bot.strategy.TradeDirection;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * First-principles Polymarket CLOB L2 order matching simulator shared identically by {@code PAPER} trading
 * and historical {@code BACKTEST} simulation.
 * <p>
 * Models both taker and passive maker execution on a unified canonical {@code UP} binary grid
 * ({@code P_up + P_down = 1.0}) enforcing strict counterparty conservation:
 * <ul>
 *   <li><b>Split Physical Latency Architecture (Network, CLOB Matching Queue &amp; {@code /ws/user} Fill Lag)</b>:
 *       Models symmetric one-way network transit ({@code networkLatencyMs}, default {@code 15 ms}) on
 *       both outbound requests and inbound HTTP responses, outbound-only Polymarket CLOB matching queue delays
 *       ({@code takerClobLatencyMs}, default {@code 190 ms}; {@code makerClobLatencyMs}, default {@code 10 ms}),
 *       and an optional static server-side {@code /ws/user} push lag ({@code userWsLatencyMs}, default {@code 0 ms})
 *       added on top of {@code networkLatencyMs} for inbound passive maker fill notifications.</li>
 *   <li><b>Taker Orders ({@code FAK}, {@code FOK}, marketable {@code GTC})</b>:
 *       Outbound {@code networkLatencyMs + effectiveTakerClobLatencyMs} (optionally scaling dynamically up to
 *       {@code maxTakerClobLatencyMs} under CLOB mutation bursts) before an atomic canonical L2 sweep on
 *       {@link PolymarketOrderBook} depleting both explicit and complementary liquidity ({@code *Consumed}),
 *       plus symmetric inbound {@code networkLatencyMs}.</li>
 *   <li><b>Maker Orders ({@code GTC_POST_ONLY}, passive {@code GTC}) &amp; Overlapped In-Flight Cancellations</b>:
 *       Outbound {@code networkLatencyMs + makerClobLatencyMs + extraWsCongestionMs} and symmetric inbound
 *       {@code networkLatencyMs} for HTTP acks/cancels ({@code networkLatencyMs + userWsLatencyMs} for passive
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
public class SimulatedClobExecutionEngine implements OrderExecutionGateway {

    /** Default symmetric one-way network latency in milliseconds between bot host and Polymarket CLOB edge. */
    public static final long DEFAULT_NETWORK_LATENCY_MS = 15L;

    /** Default outbound Polymarket CLOB taker matching latency (speed bump + queue) in milliseconds. */
    public static final long DEFAULT_TAKER_CLOB_LATENCY_MS = 190L;

    /** Default outbound Polymarket CLOB maker placement and cancellation matching queue latency in milliseconds. */
    public static final long DEFAULT_MAKER_CLOB_LATENCY_MS = 10L;

    /** Default additional server-side {@code /ws/user} push latency for inbound passive maker fills in milliseconds. */
    public static final long DEFAULT_USER_WS_LATENCY_MS = 0L;

    /** Baseline healthy WebSocket one-way latency in milliseconds from Polymarket CLOB to {@code eu-west-1}. */
    private static final long BASELINE_WS_ONE_WAY_MS = 15L;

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
    private static final String RECONSTRUCTED_FILL_MSG =
            "Simulated CLOB maker fill (reconstructed historical trade)";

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

    private static final class InFlightOrder {
        final boolean restingCapable;
        boolean cancelRequested;
        boolean earlyCancelDispatched;
        boolean earlyCancelInFlight;
        boolean earlyCancelHandled;
        boolean restedOnBook;
        boolean ackDelivered;

        InFlightOrder(boolean restingCapable) {
            this.restingCapable = restingCapable;
        }
    }

    private static final class RestingOrder {
        final OrderCommand command;
        final String simOrderId;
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
    private final long networkLatencyMs;
    private final long takerClobLatencyMs;
    private final long makerClobLatencyMs;
    private final long userWsLatencyMs;
    private long maxTakerClobLatencyMs;
    private final Map<String, RestingOrder> restingOrders = new LinkedHashMap<>(8);
    private final Map<String, InFlightOrder> inFlightOrders = new HashMap<>(8);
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
    private long activeCandleEndMs = -1L;
    private long nextSyntheticProbeMs = Long.MIN_VALUE;

    /**
     * Constructs a {@link SimulatedClobExecutionEngine} with separated one-way network transit latency,
     * outbound-only CLOB taker and maker matching queue latencies, and inbound {@code /ws/user} passive fill lag.
     *
     * @param orderBook          shared L2 order book
     * @param networkLatencyMs   symmetric one-way network latency applied outbound and inbound in ms ({@code >= 0})
     * @param takerClobLatencyMs outbound CLOB taker matching latency in ms ({@code >= 0})
     * @param makerClobLatencyMs outbound CLOB maker placement &amp; cancellation latency in ms ({@code >= 0})
     * @param userWsLatencyMs    additional inbound {@code /ws/user} server-side push latency for passive maker fills in ms ({@code >= 0})
     */
    public SimulatedClobExecutionEngine(
            PolymarketOrderBook orderBook,
            long networkLatencyMs,
            long takerClobLatencyMs,
            long makerClobLatencyMs,
            long userWsLatencyMs) {
        if (orderBook == null) {
            throw new IllegalArgumentException("orderBook cannot be null");
        }
        if (networkLatencyMs < 0L) {
            throw new IllegalArgumentException("networkLatencyMs must be non-negative");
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
        this.networkLatencyMs = networkLatencyMs;
        this.takerClobLatencyMs = takerClobLatencyMs;
        this.makerClobLatencyMs = makerClobLatencyMs;
        this.userWsLatencyMs = userWsLatencyMs;
        this.maxTakerClobLatencyMs = takerClobLatencyMs;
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
     * scalar CLOB and {@code /ws/user} latencies while keeping {@code networkLatencyMs} symmetric.
     * Passing {@code null} restores legacy static scalar mode.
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

    /** Returns the configured symmetric one-way network latency in milliseconds. */
    public long getNetworkLatencyMs() {
        return networkLatencyMs;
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
        restingOrders.clear();
        inFlightOrders.clear();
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
     * Computes the symmetric one-way network transit delay in milliseconds applied on inbound HTTP report
     * delivery (taker fills/rejects, maker placement acks, cancellations, and STP).
     *
     * @return one-way network return delay in milliseconds
     */
    public long computeNetworkOneWayDelayMs() {
        return networkLatencyMs;
    }

    /**
     * Computes the total inbound delivery delay in milliseconds for passive maker fill notifications
     * pushed over Polymarket {@code /ws/user}: {@code networkLatencyMs + userWsLatencyMs}.
     *
     * @return inbound {@code /ws/user} passive fill delay in milliseconds
     */
    public long computeUserWsInboundDelayMs() {
        if (networkLatencyMs <= 0L && userWsLatencyMs <= 0L) {
            return 0L;
        }
        return networkLatencyMs + userWsLatencyMs;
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
            return networkLatencyMs + latencyModel.sampleUserWsExtraLagMs(
                    eventTsMs, computeRemainingTauMs(eventTsMs), userWsLatencyMs);
        }
        return computeUserWsInboundDelayMs();
    }

    /**
     * Computes the total outbound delay in milliseconds from taker order submission at {@code submitTimestampMs}
     * to atomic CLOB matching: {@code networkLatencyMs + effectiveTakerClobLatencyMs}, scaling CLOB latency
     * deterministically up to {@link #getMaxTakerClobLatencyMs()} under book mutation bursts when configured
     * or consulting the attached {@link ClobLatencyModel}.
     *
     * @param submitTimestampMs submission timestamp in epoch milliseconds UTC
     * @return outbound taker match delay in milliseconds
     */
    public long computeTakerOutboundDelayMs(long submitTimestampMs) {
        if (latencyModel != null) {
            long clobMs = latencyModel.sampleTakerClobMs(
                    submitTimestampMs,
                    computeRemainingTauMs(submitTimestampMs),
                    takerClobLatencyMs);
            return networkLatencyMs + clobMs;
        }
        if (networkLatencyMs <= 0L && takerClobLatencyMs <= 0L && maxTakerClobLatencyMs <= 0L) {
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
        return networkLatencyMs + effectiveClobMs;
    }

    /**
     * Computes the outbound delay in milliseconds for maker placement or cancellation to reach CLOB
     * in static scalar mode: {@code networkLatencyMs + makerClobLatencyMs + extraWsCongestionMs}.
     *
     * @return maker/cancel outbound delay in milliseconds
     */
    public long computeMakerOutboundDelayMs() {
        if (networkLatencyMs <= 0L && makerClobLatencyMs <= 0L) {
            return 0L;
        }
        return networkLatencyMs + makerClobLatencyMs + computeExtraWsCongestionMs();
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
            return networkLatencyMs + latencyModel.sampleMakerPlaceClobMs(
                    submitTimestampMs, computeRemainingTauMs(submitTimestampMs));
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
            return networkLatencyMs + latencyModel.sampleMakerCancelClobMs(
                    cancelTimestampMs, computeRemainingTauMs(cancelTimestampMs));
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
        boolean isUp = side == TradeDirection.UP;
        int limitTick = limitPriceMc * 10;
        OrderType orderType = command.orderType();

        boolean useTakerLatency = !orderType.isRestingCapable()
                || (orderType == OrderType.GTC && isMarketableNow(isUp, isBuy, limitTick));
        long outboundDelayMs;
        long timeoutServerMs = -1L;
        if (latencyModel != null) {
            long tauMs = computeRemainingTauMs(submitTimestampMs);
            long sampledServerMs = useTakerLatency
                    ? latencyModel.sampleTakerClobMs(submitTimestampMs, tauMs, takerClobLatencyMs)
                    : latencyModel.sampleMakerPlaceClobMs(submitTimestampMs, tauMs);
            timeoutServerMs = latencyModel.evaluateOrderTimeoutServerMs(
                    submitTimestampMs, sampledServerMs, useTakerLatency);
            outboundDelayMs = networkLatencyMs + (timeoutServerMs >= 0L ? timeoutServerMs : sampledServerMs);
        } else {
            outboundDelayMs = useTakerLatency
                    ? computeTakerOutboundDelayMs(submitTimestampMs)
                    : computeMakerPlaceOutboundDelayMs(submitTimestampMs);
        }
        long returnDelayMs = computeNetworkOneWayDelayMs();
        long arriveTimestampMs = submitTimestampMs + outboundDelayMs;
        long totalRttMs = outboundDelayMs + returnDelayMs;

        String clientOrderId = command.clientOrderId();
        inFlightOrders.put(clientOrderId, new InFlightOrder(orderType.isRestingCapable()));

        if (timeoutServerMs >= 0L) {
            scheduleOrRun(arriveTimestampMs, outboundDelayMs, () -> {
                long reportTs = arriveTimestampMs + returnDelayMs;
                ExecutionReport timedOut = new ExecutionReport(
                        clientOrderId,
                        "",
                        "REJECTED",
                        BigDecimal.ZERO,
                        BigDecimal.ZERO,
                        reportTs,
                        ORDER_TIMED_OUT_ERROR,
                        false
                );
                deliverOrderAckAt(clientOrderId, reportTs, returnDelayMs, timedOut, totalRttMs, false);
            });
            return;
        }

        scheduleOrRun(arriveTimestampMs, outboundDelayMs, () -> {
            long reportTs = arriveTimestampMs + returnDelayMs;
            processOrderArrival(command, isUp, isBuy, limitPriceMc, limitTick, normalizedShares,
                    reportTs, returnDelayMs, totalRttMs);
        });
    }

    @Override
    public void cancelOrder(String clientOrderId, String clobOrderId, long timestampMs) {
        if (clientOrderId == null || clientOrderId.isBlank() || reportSink == null) {
            return;
        }
        InFlightOrder inFlight = inFlightOrders.get(clientOrderId);
        if (inFlight != null) {
            inFlight.cancelRequested = true;
            if (!inFlight.restingCapable) {
                return;
            }
            if (!inFlight.ackDelivered && !inFlight.earlyCancelDispatched) {
                inFlight.earlyCancelDispatched = true;
                inFlight.earlyCancelInFlight = true;
                dispatchEarlyInFlightCancel(clientOrderId, inFlight, timestampMs);
                return;
            }
            if (!inFlight.ackDelivered || inFlight.earlyCancelInFlight || inFlight.earlyCancelHandled) {
                return;
            }
        }
        dispatchCancelOrder(clientOrderId, clobOrderId, timestampMs);
    }

    @Override
    public void cancelOrdersBatch(
            List<String> clientOrderIds,
            List<String> clobOrderIds,
            long timestampMs) {
        if (clientOrderIds == null || clientOrderIds.isEmpty() || reportSink == null) {
            return;
        }
        if (clientOrderIds.size() == 1) {
            String clobId = (clobOrderIds != null && !clobOrderIds.isEmpty()) ? clobOrderIds.getFirst() : "";
            cancelOrder(clientOrderIds.getFirst(), clobId, timestampMs);
            return;
        }
        int inputSize = clientOrderIds.size();
        String[] targetClientIds = new String[inputSize];
        String[] targetClobIds = new String[inputSize];
        InFlightOrder[] targetEarlyInFlights = new InFlightOrder[inputSize];
        int targetCount = 0;
        boolean[] seenSkip = null;
        for (int i = 0; i < inputSize; i++) {
            String cid = clientOrderIds.get(i);
            if (cid == null || cid.isBlank()) {
                continue;
            }
            boolean duplicate = false;
            for (int j = 0; j < targetCount; j++) {
                if (cid.equals(targetClientIds[j])) {
                    duplicate = true;
                    break;
                }
            }
            if (!duplicate && seenSkip != null) {
                for (int j = 0; j < i; j++) {
                    if (seenSkip[j] && cid.equals(clientOrderIds.get(j))) {
                        duplicate = true;
                        break;
                    }
                }
            }
            if (duplicate) {
                continue;
            }
            InFlightOrder inFlight = inFlightOrders.get(cid);
            if (inFlight != null) {
                inFlight.cancelRequested = true;
                if (!inFlight.restingCapable) {
                    if (seenSkip == null) {
                        seenSkip = new boolean[inputSize];
                    }
                    seenSkip[i] = true;
                    continue;
                }
                if (!inFlight.ackDelivered && !inFlight.earlyCancelDispatched) {
                    inFlight.earlyCancelDispatched = true;
                    inFlight.earlyCancelInFlight = true;
                    targetClientIds[targetCount] = cid;
                    targetClobIds[targetCount] = "";
                    targetEarlyInFlights[targetCount] = inFlight;
                    targetCount++;
                    continue;
                }
                if (!inFlight.ackDelivered || inFlight.earlyCancelInFlight || inFlight.earlyCancelHandled) {
                    if (seenSkip == null) {
                        seenSkip = new boolean[inputSize];
                    }
                    seenSkip[i] = true;
                    continue;
                }
            }
            String clobId = (clobOrderIds != null && i < clobOrderIds.size() && clobOrderIds.get(i) != null)
                    ? clobOrderIds.get(i)
                    : "";
            targetClientIds[targetCount] = cid;
            targetClobIds[targetCount] = clobId;
            targetEarlyInFlights[targetCount] = null;
            targetCount++;
        }
        if (targetCount == 0) {
            return;
        }
        if (targetCount == 1) {
            if (targetEarlyInFlights[0] != null) {
                dispatchEarlyInFlightCancel(targetClientIds[0], targetEarlyInFlights[0], timestampMs);
            } else {
                dispatchCancelOrder(targetClientIds[0], targetClobIds[0], timestampMs);
            }
            return;
        }

        final int count = targetCount;
        long outboundDelayMs = computeMakerCancelOutboundDelayMs(timestampMs);
        long returnDelayMs = computeNetworkOneWayDelayMs();
        long arriveTs = timestampMs + outboundDelayMs;
        long totalRttMs = outboundDelayMs + returnDelayMs;

        scheduleOrRun(arriveTs, outboundDelayMs, () -> {
            beginScratchGuard();
            try {
                long reportTs = arriveTs + returnDelayMs;
                for (int i = 0; i < count; i++) {
                    String cid = targetClientIds[i];
                    InFlightOrder earlyInFlight = targetEarlyInFlights[i];
                    if (earlyInFlight != null) {
                        completeEarlyCancelAtServer(cid, earlyInFlight, reportTs, returnDelayMs, totalRttMs);
                        continue;
                    }
                    String clobId = targetClobIds[i];
                    RestingOrder removed = removeRestingOrderAndMergeGap(cid);
                    if (removed != null) {
                        ExecutionReport cancelled = new ExecutionReport(
                                cid,
                                removed.simOrderId,
                                "CANCELLED",
                                BigDecimal.ZERO,
                                BigDecimal.ZERO,
                                reportTs,
                                "Simulated batch maker order cancelled",
                                false
                        );
                        deliverAt(reportTs, returnDelayMs, cancelled, totalRttMs);
                    } else {
                        String rejectedId = (clobId != null && !clobId.isBlank())
                                ? clobId
                                : ("sim-cancel-rej-" + cid);
                        ExecutionReport rejected = new ExecutionReport(
                                cid,
                                rejectedId,
                                "CANCEL_REJECTED",
                                BigDecimal.ZERO,
                                BigDecimal.ZERO,
                                reportTs,
                                "Order already filled or closed before batch cancel arrival",
                                false
                        );
                        deliverAt(reportTs, returnDelayMs, rejected, totalRttMs);
                    }
                }
            } finally {
                endScratchGuardAndFlush();
            }
        });
    }

    private void dispatchEarlyInFlightCancel(String clientOrderId, InFlightOrder inFlight, long timestampMs) {
        long outboundDelayMs = computeMakerCancelOutboundDelayMs(timestampMs);
        long returnDelayMs = computeNetworkOneWayDelayMs();
        long arriveTs = timestampMs + outboundDelayMs;
        long totalRttMs = outboundDelayMs + returnDelayMs;

        scheduleOrRun(arriveTs, outboundDelayMs, () -> {
            long reportTs = arriveTs + returnDelayMs;
            completeEarlyCancelAtServer(clientOrderId, inFlight, reportTs, returnDelayMs, totalRttMs);
        });
    }

    private void completeEarlyCancelAtServer(
            String cid,
            InFlightOrder inFlight,
            long reportTs,
            long returnDelayMs,
            long totalRttMs) {
        inFlight.earlyCancelInFlight = false;
        if (inFlight.ackDelivered) {
            inFlightOrders.remove(cid, inFlight);
        }
        if (!inFlight.restedOnBook) {
            return;
        }
        inFlight.earlyCancelHandled = true;
        RestingOrder removed = removeRestingOrderAndMergeGap(cid);
        if (removed != null) {
            ExecutionReport cancelled = new ExecutionReport(
                    cid,
                    removed.simOrderId,
                    "CANCELLED",
                    BigDecimal.ZERO,
                    BigDecimal.ZERO,
                    reportTs,
                    "Simulated overlapped in-flight maker order cancelled",
                    false
            );
            deliverAt(reportTs, returnDelayMs, cancelled, totalRttMs);
        } else {
            ExecutionReport rejected = new ExecutionReport(
                    cid,
                    "sim-maker-" + cid,
                    "CANCEL_REJECTED",
                    BigDecimal.ZERO,
                    BigDecimal.ZERO,
                    reportTs,
                    "In-flight order filled before overlapped cancel arrival",
                    false
            );
            deliverAt(reportTs, returnDelayMs, rejected, totalRttMs);
        }
    }

    private void dispatchCancelOrder(String clientOrderId, String clobOrderId, long timestampMs) {
        long outboundDelayMs = computeMakerCancelOutboundDelayMs(timestampMs);
        long returnDelayMs = computeNetworkOneWayDelayMs();
        long arriveTs = timestampMs + outboundDelayMs;
        long totalRttMs = outboundDelayMs + returnDelayMs;

        scheduleOrRun(arriveTs, outboundDelayMs, () -> {
            long reportTs = arriveTs + returnDelayMs;
            RestingOrder removed = removeRestingOrderAndMergeGap(clientOrderId);
            if (removed != null) {
                ExecutionReport cancelled = new ExecutionReport(
                        clientOrderId,
                        removed.simOrderId,
                        "CANCELLED",
                        BigDecimal.ZERO,
                        BigDecimal.ZERO,
                        reportTs,
                        "Simulated maker order cancelled",
                        false
                );
                deliverAt(reportTs, returnDelayMs, cancelled, totalRttMs);
            } else {
                String rejectedId = (clobOrderId != null && !clobOrderId.isBlank())
                        ? clobOrderId
                        : ("sim-cancel-rej-" + clientOrderId);
                ExecutionReport rejected = new ExecutionReport(
                        clientOrderId,
                        rejectedId,
                        "CANCEL_REJECTED",
                        BigDecimal.ZERO,
                        BigDecimal.ZERO,
                        reportTs,
                        "Order already filled or closed before cancel arrival",
                        false
                );
                deliverAt(reportTs, returnDelayMs, rejected, totalRttMs);
            }
        });
    }

    @Override
    public void cancelAllOrders(
            List<String> clientOrderIds,
            List<String> clobOrderIds,
            long timestampMs) {
        if (reportSink == null) {
            return;
        }
        String[] earlyCids = null;
        InFlightOrder[] earlyInFlights = null;
        int earlyCount = 0;
        if (!inFlightOrders.isEmpty()) {
            int cap = inFlightOrders.size();
            earlyCids = new String[cap];
            earlyInFlights = new InFlightOrder[cap];
            for (Map.Entry<String, InFlightOrder> entry : inFlightOrders.entrySet()) {
                InFlightOrder inFlight = entry.getValue();
                inFlight.cancelRequested = true;
                if (inFlight.restingCapable && !inFlight.ackDelivered && !inFlight.earlyCancelDispatched) {
                    inFlight.earlyCancelDispatched = true;
                    inFlight.earlyCancelInFlight = true;
                    earlyCids[earlyCount] = entry.getKey();
                    earlyInFlights[earlyCount] = inFlight;
                    earlyCount++;
                }
            }
        }
        boolean hasAckedResting = false;
        for (RestingOrder order : restingOrders.values()) {
            if (order.ackTimestampMs <= timestampMs) {
                hasAckedResting = true;
                break;
            }
        }
        if (!hasAckedResting && earlyCount == 0) {
            return;
        }
        final String[] capturedEarlyCids = earlyCids;
        final InFlightOrder[] capturedEarlyInFlights = earlyInFlights;
        final int capturedEarlyCount = earlyCount;
        long outboundDelayMs = computeMakerCancelOutboundDelayMs(timestampMs);
        long returnDelayMs = computeNetworkOneWayDelayMs();
        long arriveTs = timestampMs + outboundDelayMs;
        long totalRttMs = outboundDelayMs + returnDelayMs;

        scheduleOrRun(arriveTs, outboundDelayMs, () -> {
            if (restingOrders.isEmpty() && capturedEarlyCount == 0) {
                return;
            }
            beginScratchGuard();
            try {
                long reportTs = arriveTs + returnDelayMs;
                for (int i = 0; i < capturedEarlyCount; i++) {
                    completeEarlyCancelAtServer(
                            capturedEarlyCids[i], capturedEarlyInFlights[i], reportTs, returnDelayMs, totalRttMs);
                }
                if (restingOrders.isEmpty()) {
                    return;
                }
                ensureScratchCapacity(restingOrders.size());
                int count = 0;
                for (RestingOrder order : restingOrders.values()) {
                    if (order.ackTimestampMs <= timestampMs) {
                        scratchOrders[count++] = order;
                    }
                }
                if (count == 0) {
                    return;
                }
                for (int i = 0; i < count; i++) {
                    RestingOrder order = scratchOrders[i];
                    scratchOrders[i] = null;
                    removeRestingOrderAndMergeGap(order.command.clientOrderId());
                    ExecutionReport cancelled = new ExecutionReport(
                            order.command.clientOrderId(),
                            order.simOrderId,
                            "CANCELLED",
                            BigDecimal.ZERO,
                            BigDecimal.ZERO,
                            reportTs,
                            "Simulated bulk cancel",
                            false
                    );
                    deliverAt(reportTs, returnDelayMs, cancelled, totalRttMs);
                }
            } finally {
                endScratchGuardAndFlush();
            }
        });
    }

    /**
     * Processes a typed Polymarket CLOB {@code last_trade_price} print against resting maker orders
     * on the canonical {@code UP} grid, enforcing strict shared aggressor volume conservation across
     * all price-time-prioritized resting orders (including tail-peer depletion across swept levels)
     * and restoring any provisional {@code 150 ms} pro-rata clamp reductions before running exact FIFO.
     *
     * @param isUp       {@code true} if the trade printed on the UP token, {@code false} for DOWN
     * @param isBuyTaker {@code true} if the aggressor was {@code BUY}, {@code false} for {@code SELL}
     * @param tradeTick  1-bps trade tick in {@code [1, 10_000]}
     * @param tradeSize  traded share quantity
     * @param eventTsMs  trade event timestamp in epoch milliseconds UTC
     */
    public void onLastTrade(boolean isUp, boolean isBuyTaker, int tradeTick, double tradeSize, long eventTsMs) {
        typedTradesSeen = true;
        orderBook.recordTradeTimestamp(0L, eventTsMs);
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
            double curDepth = orderBook.getRestingDepthAtTick(true, sideBid, tick);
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
        int curUpBid = orderBook.getEffectiveBestBidTick(true);
        int curUpAsk = orderBook.getEffectiveBestAskTick(true);
        long fillReturnDelayMs = computeUserWsInboundDelayMs(eventTsMs);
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
                        order.canonIsUpBid, order.canonUpTick, order.remainingShares);
                if (filled > EPS) {
                    order.peerGapAhead = 0.0;
                    emitMakerFill(order, filled, reportTs, fillReturnDelayMs,
                            "Simulated CLOB maker fill (L2 strict cross-through)");
                    if (order.canonIsUpBid) {
                        curUpAsk = orderBook.getEffectiveBestAskTick(true);
                    } else {
                        curUpBid = orderBook.getEffectiveBestBidTick(true);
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
            long fillReturnDelayMs = computeUserWsInboundDelayMs(eventTsMs);
            long reportTs = eventTsMs + fillReturnDelayMs;
            String lazyFillMsg = null;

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
                            if (lazyFillMsg == null) {
                                lazyFillMsg = reconstructedHistorical
                                        ? RECONSTRUCTED_FILL_MSG
                                        : ("Simulated CLOB maker fill (tradeTick=" + canonTradeTick + ")");
                            }
                            emitMakerFill(order, fill, reportTs, fillReturnDelayMs, lazyFillMsg);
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
            String message) {
        order.remainingShares = Math.max(0.0, order.remainingShares - fill);
        boolean isDone = order.remainingShares <= EPS;
        if (isDone) {
            removeRestingOrderAndMergeGap(order.command.clientOrderId());
        }
        ExecutionReport fillReport = new ExecutionReport(
                order.command.clientOrderId(),
                order.simOrderId,
                isDone ? "FILLED" : "PARTIALLY_FILLED",
                BigDecimal.valueOf(order.limitPrice),
                BigDecimal.valueOf(fill),
                reportTs,
                message,
                true
        );
        long wsExtraLagMs = Math.max(0L, returnDelayMs - networkLatencyMs);
        deliverAt(reportTs, returnDelayMs, fillReport, wsExtraLagMs);
    }

    private RestingOrder removeRestingOrderAndMergeGap(String clientOrderId) {
        RestingOrder removed = restingOrders.remove(clientOrderId);
        if (removed == null) {
            return null;
        }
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
            long reportTs,
            long returnDelayMs) {
        if (restingOrders.isEmpty()) {
            return;
        }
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
                    ExecutionReport cancelled = new ExecutionReport(
                            resting.command.clientOrderId(),
                            resting.simOrderId,
                            "CANCELLED",
                            BigDecimal.ZERO,
                            BigDecimal.ZERO,
                            reportTs,
                            "Cancelled by self-trade prevention",
                            false
                    );
                    deliverAt(reportTs, returnDelayMs, cancelled, -1L);
                }
            }
        } finally {
            endScratchGuardAndFlush();
        }
    }

    private void processOrderArrival(
            OrderCommand command,
            boolean isUp,
            boolean isBuy,
            int limitPriceMc,
            int limitTick,
            double requestedShares,
            long reportTs,
            long returnDelayMs,
            long totalRttMs) {
        OrderType orderType = command.orderType();
        double limitPrice = limitPriceMc * 1e-3;
        String clientOrderId = command.clientOrderId();
        boolean canonIsUpBid = toCanonicalUpBid(isUp, isBuy);
        int canonUpTick = toCanonicalUpTick(isUp, limitTick);

        if (orderType == OrderType.GTC_POST_ONLY) {
            if (isMarketableNow(isUp, isBuy, limitTick)) {
                deliverOrderAckAt(clientOrderId, reportTs, returnDelayMs, new ExecutionReport(
                        clientOrderId, "sim-reject-" + clientOrderId, "REJECTED",
                        BigDecimal.ZERO, BigDecimal.ZERO, reportTs, POST_ONLY_CROSS_ERROR, false
                ), totalRttMs, false);
                return;
            }
            applySelfTradePrevention(canonIsUpBid, canonUpTick, reportTs, computeNetworkOneWayDelayMs());
            restOrderOnBook(command, limitPrice, canonIsUpBid, canonUpTick,
                    requestedShares, reportTs, returnDelayMs, totalRttMs);
            return;
        }

        applySelfTradePrevention(canonIsUpBid, canonUpTick, reportTs, computeNetworkOneWayDelayMs());

        if (orderType == OrderType.FAK) {
            PolymarketOrderBook.FillResult fill = orderBook.executeFill(isUp, isBuy, requestedShares, limitPrice);
            if (fill.executedShares() <= EPS) {
                deliverOrderAckAt(clientOrderId, reportTs, returnDelayMs, new ExecutionReport(
                        clientOrderId, "sim-reject-" + clientOrderId, "REJECTED",
                        BigDecimal.ZERO, BigDecimal.ZERO, reportTs, FAK_NO_MATCH_ERROR, false
                ), totalRttMs, false);
                return;
            }
            if (!typedTradesSeen) {
                refreshPrevCanonicalBboSnapshot();
            }
            deliverOrderAckAt(clientOrderId, reportTs, returnDelayMs, new ExecutionReport(
                    clientOrderId, (isBuy ? "sim-fill-" : "sim-exit-") + clientOrderId, "FILLED",
                    BigDecimal.valueOf(fill.avgPrice()), BigDecimal.valueOf(fill.executedShares()),
                    reportTs, "Simulated CLOB FAK match (rtt=" + totalRttMs + "ms)", false
            ), totalRttMs, false);
            return;
        }

        if (orderType == OrderType.FOK) {
            double fillable = isBuy
                    ? orderBook.estimateBuyFillableShares(isUp, limitPrice)
                    : orderBook.estimateSellFillableShares(isUp, limitPrice);
            if (fillable + EPS < requestedShares) {
                deliverOrderAckAt(clientOrderId, reportTs, returnDelayMs, new ExecutionReport(
                        clientOrderId, "sim-reject-" + clientOrderId, "REJECTED",
                        BigDecimal.ZERO, BigDecimal.ZERO, reportTs, FOK_NO_MATCH_ERROR, false
                ), totalRttMs, false);
                return;
            }
            PolymarketOrderBook.FillResult fill = orderBook.executeFill(isUp, isBuy, requestedShares, limitPrice);
            if (!typedTradesSeen) {
                refreshPrevCanonicalBboSnapshot();
            }
            deliverOrderAckAt(clientOrderId, reportTs, returnDelayMs, new ExecutionReport(
                    clientOrderId, (isBuy ? "sim-fill-" : "sim-exit-") + clientOrderId, "FILLED",
                    BigDecimal.valueOf(fill.avgPrice()), BigDecimal.valueOf(fill.executedShares()),
                    reportTs, "Simulated CLOB FOK match (rtt=" + totalRttMs + "ms)", false
            ), totalRttMs, false);
            return;
        }

        // GTC: cross marketable liquidity as taker first, then rest any unfilled remainder
        if (isMarketableNow(isUp, isBuy, limitTick)) {
            PolymarketOrderBook.FillResult fill = orderBook.executeFill(isUp, isBuy, requestedShares, limitPrice);
            double executed = fill.executedShares();
            double remaining = Math.max(0.0, requestedShares - executed);
            if (executed > EPS && !typedTradesSeen) {
                refreshPrevCanonicalBboSnapshot();
            }
            if (executed > EPS && remaining <= EPS) {
                deliverOrderAckAt(clientOrderId, reportTs, returnDelayMs, new ExecutionReport(
                        clientOrderId, (isBuy ? "sim-fill-" : "sim-exit-") + clientOrderId, "FILLED",
                        BigDecimal.valueOf(fill.avgPrice()), BigDecimal.valueOf(executed),
                        reportTs, "Simulated CLOB GTC taker match (rtt=" + totalRttMs + "ms)", false
                ), totalRttMs, false);
                return;
            }
            if (executed > EPS) {
                ensurePrevCanonicalBboInitialized();
                String simId = "sim-maker-" + clientOrderId;
                double levelDepth = orderBook.getRestingDepthAtTick(true, canonIsUpBid, canonUpTick);
                double peerGapForNew = computePeerGapForNewOrder(canonIsUpBid, canonUpTick, levelDepth);
                restingOrders.put(clientOrderId, new RestingOrder(
                        command, simId, limitPrice, canonIsUpBid, canonUpTick,
                        ++arrivalSequence, reportTs, remaining, peerGapForNew, levelDepth));
                InFlightOrder partialInFlight = inFlightOrders.get(clientOrderId);
                if (partialInFlight != null) {
                    partialInFlight.restedOnBook = true;
                }
                deliverOrderAckAt(clientOrderId, reportTs, returnDelayMs, new ExecutionReport(
                        clientOrderId, simId, "PARTIALLY_FILLED",
                        BigDecimal.valueOf(fill.avgPrice()), BigDecimal.valueOf(executed),
                        reportTs, "Simulated CLOB GTC partial taker match, remainder resting", false
                ), totalRttMs, true);
                return;
            }
        }
        restOrderOnBook(command, limitPrice, canonIsUpBid, canonUpTick,
                requestedShares, reportTs, returnDelayMs, totalRttMs);
    }

    private void restOrderOnBook(
            OrderCommand command,
            double limitPrice,
            boolean canonIsUpBid,
            int canonUpTick,
            double shares,
            long reportTs,
            long returnDelayMs,
            long totalRttMs) {
        ensurePrevCanonicalBboInitialized();
        String clientOrderId = command.clientOrderId();
        String simId = "sim-maker-" + clientOrderId;

        double levelPeerDepth = orderBook.getRestingDepthAtTick(true, canonIsUpBid, canonUpTick);
        double priorPeerGaps = 0.0;
        double priorOwnShares = 0.0;
        for (RestingOrder existing : restingOrders.values()) {
            if (existing.canonIsUpBid == canonIsUpBid && existing.canonUpTick == canonUpTick) {
                priorPeerGaps += existing.peerGapAhead;
                priorOwnShares += existing.remainingShares;
            }
        }
        double peerGapForNew = Math.max(0.0, levelPeerDepth - priorPeerGaps);
        double totalQueueAhead = priorPeerGaps + priorOwnShares + peerGapForNew;

        restingOrders.put(clientOrderId, new RestingOrder(
                command, simId, limitPrice, canonIsUpBid, canonUpTick,
                ++arrivalSequence, reportTs, shares, peerGapForNew, levelPeerDepth));
        InFlightOrder makerInFlight = inFlightOrders.get(clientOrderId);
        if (makerInFlight != null) {
            makerInFlight.restedOnBook = true;
        }
        deliverOrderAckAt(clientOrderId, reportTs, returnDelayMs, new ExecutionReport(
                clientOrderId, simId, "NEW",
                BigDecimal.ZERO, BigDecimal.ZERO, reportTs,
                "Simulated CLOB maker order resting (queueAhead=" + totalQueueAhead + ")", false
        ), totalRttMs, true);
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

    private boolean isMarketableNow(boolean isUp, boolean isBuy, int limitTick) {
        if (isBuy) {
            int bestAsk = orderBook.getEffectiveBestAskTick(isUp);
            return bestAsk >= 0 && bestAsk <= PolymarketOrderBook.MAX_TICK && bestAsk <= limitTick;
        } else {
            int bestBid = orderBook.getEffectiveBestBidTick(isUp);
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

    private void deliverOrderAckAt(
            String clientOrderId,
            long reportTs,
            long returnDelayMs,
            ExecutionReport report,
            long totalRttMs,
            boolean restedOnBook) {
        scheduleOrRun(reportTs, returnDelayMs, () -> {
            InFlightOrder completed = inFlightOrders.get(clientOrderId);
            boolean triggerBackstopCancel = false;
            if (completed != null) {
                completed.ackDelivered = true;
                if (!completed.earlyCancelInFlight) {
                    inFlightOrders.remove(clientOrderId, completed);
                }
                if (restedOnBook
                        && completed.cancelRequested
                        && !completed.earlyCancelInFlight
                        && !completed.earlyCancelHandled) {
                    triggerBackstopCancel = true;
                }
            }
            reportSink.onSimulatedExecutionReport(report, reportTs, totalRttMs);
            if (triggerBackstopCancel) {
                dispatchCancelOrder(clientOrderId, report.exchangeOrderId(), reportTs);
            }
        });
    }

    private void deliverAt(long reportTs, long returnDelayMs, ExecutionReport report, long totalRttMs) {
        if (this.scheduler == null || returnDelayMs <= 0L) {
            if (scratchGuardDepth > 0) {
                enqueueSyncReport(report, reportTs, totalRttMs);
            } else {
                reportSink.onSimulatedExecutionReport(report, reportTs, totalRttMs);
            }
            return;
        }
        scheduleOrRun(reportTs, returnDelayMs,
                () -> reportSink.onSimulatedExecutionReport(report, reportTs, totalRttMs));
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
        long rttMs = 2L * networkLatencyMs + latencyModel.sampleMakerPlaceClobMs(eventTsMs, tauMs);
        long wsExtraLagMs = latencyModel.sampleUserWsExtraLagMs(eventTsMs, tauMs, userWsLatencyMs);
        syntheticProbeSink.onProbeSample(eventTsMs, rttMs, wsExtraLagMs);
    }
}
