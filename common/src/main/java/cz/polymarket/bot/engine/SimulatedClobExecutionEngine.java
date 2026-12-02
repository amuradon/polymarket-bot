package cz.polymarket.bot.engine;

import cz.polymarket.bot.orderbook.PolymarketOrderBook;
import cz.polymarket.bot.strategy.ExecutionReport;
import cz.polymarket.bot.strategy.OrderCommand;
import cz.polymarket.bot.strategy.OrderType;
import cz.polymarket.bot.strategy.TradeDirection;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Shared Polymarket CLOB L2 order matching simulator used identically by {@code PAPER} trading
 * and historical {@code BACKTEST} simulation.
 * <p>
 * Models both taker and maker execution pipelines between {@code eu-west-1} (Dublin) and Polymarket CLOB:
 * <ul>
 *   <li><b>Taker Orders ({@code FAK}, {@code FOK}, or marketable {@code GTC})</b>:
 *       ~89% outbound + server-side taker speed bump ({@code ~196 ms} of {@code 220 ms}) before atomic
 *       L2 sweep on {@link PolymarketOrderBook}, plus ~11% HTTP/2 return transit.</li>
 *   <li><b>Maker Orders ({@code GTC_POST_ONLY} or passive {@code GTC}) &amp; Cancellations</b>:
 *       Separate {@code makerOrderLatencyMs} (default {@code 40 ms}: 50% outbound + 50% inbound) without
 *       the taker speed bump, zero-GC FIFO {@code queueAhead} tracking with {@code recentClampCredit}
 *       deduplication across {@code price_change} vs. {@code last_trade_price} frame orderings,
 *       47-day historical untyped {@code event_code = 3} support ({@link HistoricalMakerFillMode}),
 *       strict cross-through safety net, and realistic cancel-in-flight race.</li>
 * </ul>
 */
public class SimulatedClobExecutionEngine implements OrderExecutionGateway {

    /** Default total CLOB {@code POST /order} round-trip delay in milliseconds for taker orders. */
    public static final long DEFAULT_ORDER_GATEWAY_DELAY_MS = 220L;

    /** Default round-trip delay in milliseconds for passive maker placement and cancellations. */
    public static final long DEFAULT_MAKER_ORDER_LATENCY_MS = 40L;

    /** Fraction of taker gateway delay elapsed before atomic CLOB matching (~196 ms of 220 ms). */
    public static final double OUTBOUND_MATCH_DELAY_SHARE = 0.89;

    /** Physical HTTP/2 return transit cap in ms from Polymarket CLOB (London) to {@code eu-west-1} (Dublin). */
    public static final long MAX_TAKER_RETURN_REPORT_DELAY_MS = 24L;

    /** Fraction of maker/cancel gateway delay elapsed before reaching the matching engine (50%). */
    public static final double MAKER_OUTBOUND_DELAY_SHARE = 0.50;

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

    /** Maximum arrival skew in ms between {@code price_change} clamp and {@code last_trade_price} print. */
    private static final long CLAMP_CREDIT_WINDOW_MS = 50L;

    /** Server-timestamp correlation window in ms for historical untyped {@code event_code = 3} prints. */
    private static final long UNTYPED_TRADE_SERVER_TS_WINDOW_MS = 25L;

    private static final int UNTYPED_TRADE_RING_CAP = 8;
    private static final int UNTYPED_TRADE_RING_MASK = UNTYPED_TRADE_RING_CAP - 1;
    private static final double EPS = 1e-9;

    private static final String FAK_NO_MATCH_ERROR =
            "HTTP 400: {\"error\":\"no orders found to match with FAK order\"}";
    private static final String FOK_NO_MATCH_ERROR =
            "HTTP 400: {\"error\":\"order couldn't be fully filled. FOK orders are fully filled or killed.\"}";
    private static final String POST_ONLY_CROSS_ERROR =
            "HTTP 400: {\"error\":\"invalid post-only order: order crosses book\"}";

    /**
     * Historical maker fill model applied when archived {@code event_code = 3} ({@code last_trade_price})
     * rows lack {@code tick} and {@code size} columns ({@code 2026-10-12 .. 2026-11-27}).
     */
    public enum HistoricalMakerFillMode {
        /**
         * Advances FIFO {@code queueAhead} and fills resting maker orders only when an L2 depth depletion
         * at {@code order.limitTick >= prevBestBid} (or {@code <= prevBestAsk}) occurs within {@code +-25 ms}
         * of an observed {@code event_code = 3} exchange {@code server_ts}.
         */
        TRADE_CORRELATED_FIFO,

        /**
         * Conservative lower-bound fill model requiring the opposite BBO to touch or cross {@code order.limitTick}
         * ({@code bestAsk <= order.limitTick} for {@code BUY}, {@code bestBid >= order.limitTick} for {@code SELL}).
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

    private static final class RestingOrder {
        final OrderCommand command;
        final String simOrderId;
        final boolean isUp;
        final boolean isBuy;
        final int limitTick;
        final double limitPrice;
        double remainingShares;
        double queueAhead;
        double recentClampCredit = 0.0;
        double lastClampDelta = 0.0;
        long lastClampTsMs = -1_000_000L;

        double lastObservedTickDepth;
        long pendingUntypedServerTsMs = Long.MIN_VALUE;
        double pendingUntypedPrevQueue = 0.0;
        double pendingUntypedDepthDrop = 0.0;
        boolean pendingUntypedLevelCleared = false;
        boolean pendingUntypedWasClamped = false;

        RestingOrder(
                OrderCommand command,
                String simOrderId,
                boolean isUp,
                boolean isBuy,
                int limitTick,
                double limitPrice,
                double remainingShares,
                double queueAhead) {
            this.command = command;
            this.simOrderId = simOrderId;
            this.isUp = isUp;
            this.isBuy = isBuy;
            this.limitTick = limitTick;
            this.limitPrice = limitPrice;
            this.remainingShares = remainingShares;
            double cleanQueue = Math.max(0.0, queueAhead);
            this.queueAhead = cleanQueue;
            this.lastObservedTickDepth = cleanQueue;
        }

        void clearPendingUntyped() {
            this.pendingUntypedServerTsMs = Long.MIN_VALUE;
            this.pendingUntypedPrevQueue = 0.0;
            this.pendingUntypedDepthDrop = 0.0;
            this.pendingUntypedLevelCleared = false;
            this.pendingUntypedWasClamped = false;
        }
    }

    private final PolymarketOrderBook orderBook;
    private final long orderGatewayDelayMs;
    private final long makerOrderLatencyMs;
    private long maxOrderGatewayDelayMs;
    private final Map<String, RestingOrder> restingOrders = new LinkedHashMap<>(8);
    private final Set<String> inFlightOrderIds = new HashSet<>(8);
    private final Set<String> pendingCancelIds = new HashSet<>(4);
    private RestingOrder[] scratchOrders = new RestingOrder[16];

    private final int[] activityCounts100Ms = new int[ACTIVITY_RING_SLOTS];
    private long lastActivityBucket100Ms = Long.MIN_VALUE;

    private HistoricalMakerFillMode historicalMakerFillMode = HistoricalMakerFillMode.TRADE_CORRELATED_FIFO;
    private boolean untypedHistoricalMode = false;
    private long epochGeneration = 0L;
    private final long[] recentUntypedTradeServerTs = new long[UNTYPED_TRADE_RING_CAP];
    private int recentUntypedTradeHead = 0;
    private int recentUntypedTradeLen = 0;

    private int prevUpBidTick = -1;
    private int prevUpAskTick = PolymarketOrderBook.MAX_TICK + 1;
    private double prevUpBidDepth = 0.0;
    private double prevUpAskDepth = 0.0;
    private int prevDownBidTick = -1;
    private int prevDownAskTick = PolymarketOrderBook.MAX_TICK + 1;
    private double prevDownBidDepth = 0.0;
    private double prevDownAskDepth = 0.0;

    private DelayedActionScheduler scheduler;
    private SimulatedReportSink reportSink;

    /**
     * Constructs a {@link SimulatedClobExecutionEngine} with explicit taker and maker gateway delays.
     *
     * @param orderBook           shared L2 order book
     * @param orderGatewayDelayMs base taker {@code POST /order} round-trip delay in milliseconds ({@code >= 0})
     * @param makerOrderLatencyMs base maker placement &amp; cancel round-trip delay in milliseconds ({@code >= 0})
     */
    public SimulatedClobExecutionEngine(
            PolymarketOrderBook orderBook,
            long orderGatewayDelayMs,
            long makerOrderLatencyMs) {
        if (orderBook == null) {
            throw new IllegalArgumentException("orderBook cannot be null");
        }
        if (orderGatewayDelayMs < 0L) {
            throw new IllegalArgumentException("orderGatewayDelayMs must be non-negative");
        }
        if (makerOrderLatencyMs < 0L) {
            throw new IllegalArgumentException("makerOrderLatencyMs must be non-negative");
        }
        this.orderBook = orderBook;
        this.orderGatewayDelayMs = orderGatewayDelayMs;
        this.makerOrderLatencyMs = makerOrderLatencyMs;
        this.maxOrderGatewayDelayMs = orderGatewayDelayMs;
    }

    /**
     * Configures an optional upper ceiling in milliseconds for dynamic congestion-correlated taker speed-bump
     * simulation ({@code [orderGatewayDelayMs .. maxOrderGatewayDelayMs]}, e.g. {@code [350 .. 3000]}).
     * When equal to {@code orderGatewayDelayMs} (the default), taker speed bump uses the fixed base delay.
     *
     * @param maxOrderGatewayDelayMs maximum taker gateway round-trip delay in ms ({@code >= orderGatewayDelayMs})
     */
    public void setMaxOrderGatewayDelayMs(long maxOrderGatewayDelayMs) {
        if (maxOrderGatewayDelayMs < orderGatewayDelayMs) {
            throw new IllegalArgumentException(
                    "maxOrderGatewayDelayMs (" + maxOrderGatewayDelayMs
                            + ") must be >= orderGatewayDelayMs (" + orderGatewayDelayMs + ")");
        }
        this.maxOrderGatewayDelayMs = maxOrderGatewayDelayMs;
    }

    /** Returns the configured upper ceiling in milliseconds for dynamic taker gateway round-trip delay. */
    public long getMaxOrderGatewayDelayMs() {
        return maxOrderGatewayDelayMs;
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

    /** Returns the configured base taker order gateway round-trip delay in milliseconds. */
    public long getOrderGatewayDelayMs() {
        return orderGatewayDelayMs;
    }

    /** Returns the configured base maker/cancel round-trip delay in milliseconds. */
    public long getMakerOrderLatencyMs() {
        return makerOrderLatencyMs;
    }

    /** Returns the number of currently resting maker orders on the simulated book. */
    public int getRestingOrderCount() {
        return restingOrders.size();
    }

    /** Clears all resting and in-flight simulator tracking (used on candle rollover/reset). */
    public void clearAllRestingOrders() {
        epochGeneration++;
        restingOrders.clear();
        inFlightOrderIds.clear();
        pendingCancelIds.clear();
        recentUntypedTradeHead = 0;
        recentUntypedTradeLen = 0;
        untypedHistoricalMode = false;
        Arrays.fill(activityCounts100Ms, 0);
        lastActivityBucket100Ms = Long.MIN_VALUE;
        prevUpBidTick = -1;
        prevUpAskTick = PolymarketOrderBook.MAX_TICK + 1;
        prevUpBidDepth = 0.0;
        prevUpAskDepth = 0.0;
        prevDownBidTick = -1;
        prevDownAskTick = PolymarketOrderBook.MAX_TICK + 1;
        prevDownBidDepth = 0.0;
        prevDownAskDepth = 0.0;
    }

    /**
     * Computes the outbound delay in milliseconds from taker order submission at {@code submitTimestampMs}
     * to atomic CLOB matching. Caps HTTP/2 return transit at {@link #MAX_TAKER_RETURN_REPORT_DELAY_MS}
     * ({@code 24 ms}) so ~99% of pessimistic speed bumps ({@code 1000..3000 ms}) elapse before matching,
     * and scales deterministically up to {@code maxOrderGatewayDelayMs} under CLOB mutation bursts when configured.
     *
     * @param submitTimestampMs submission timestamp in epoch milliseconds UTC
     * @return outbound taker match delay in milliseconds
     */
    public long computeOutboundMatchDelayMs(long submitTimestampMs) {
        if (orderGatewayDelayMs <= 0L) {
            return 0L;
        }
        long returnDelayMs = computeReturnReportDelayMs();
        long observedWsMs = orderBook.getLastObservedOneWayLatencyMs();
        long extraCongestionMs = Math.max(0L, observedWsMs - BASELINE_WS_ONE_WAY_MS);
        if (maxOrderGatewayDelayMs <= orderGatewayDelayMs) {
            long basePreMatchMs = Math.max(0L, orderGatewayDelayMs - returnDelayMs);
            return basePreMatchMs + extraCongestionMs;
        }
        int burst1s = countRecentActivity1s(submitTimestampMs);
        long burstPenaltyMs = burst1s > QUIET_BOOK_EVENTS_PER_SEC
                ? (burst1s - QUIET_BOOK_EVENTS_PER_SEC) * DYNAMIC_BURST_MS_PER_EVENT
                : 0L;
        long wsPenaltyMs = DYNAMIC_WS_LAG_MULTIPLIER * extraCongestionMs;
        long effectiveRttMs = Math.clamp(
                orderGatewayDelayMs + burstPenaltyMs + wsPenaltyMs,
                orderGatewayDelayMs,
                maxOrderGatewayDelayMs);
        return Math.max(0L, effectiveRttMs - returnDelayMs);
    }

    /**
     * Computes the inbound delay in milliseconds from taker CLOB matching to HTTP/2 response receipt,
     * physically bounded by {@link #MAX_TAKER_RETURN_REPORT_DELAY_MS} ({@code 24 ms} London-to-Dublin transit).
     *
     * @return taker return report delay in milliseconds
     */
    public long computeReturnReportDelayMs() {
        if (orderGatewayDelayMs <= 0L) {
            return 0L;
        }
        double returnShare = 1.0 - OUTBOUND_MATCH_DELAY_SHARE;
        return Math.min(MAX_TAKER_RETURN_REPORT_DELAY_MS, Math.max(0L, Math.round(returnShare * orderGatewayDelayMs)));
    }

    /**
     * Computes the outbound delay in milliseconds for maker placement or cancellation to reach CLOB.
     *
     * @return maker/cancel outbound delay in milliseconds
     */
    public long computeMakerOutboundDelayMs() {
        if (makerOrderLatencyMs <= 0L) {
            return 0L;
        }
        long observedWsMs = orderBook.getLastObservedOneWayLatencyMs();
        long extraCongestionMs = Math.max(0L, observedWsMs - BASELINE_WS_ONE_WAY_MS);
        return Math.max(0L, Math.round(MAKER_OUTBOUND_DELAY_SHARE * makerOrderLatencyMs) + extraCongestionMs);
    }

    /**
     * Computes the inbound delay in milliseconds for maker ack, fill, or cancel report delivery.
     *
     * @return maker/cancel return delay in milliseconds
     */
    public long computeMakerReturnDelayMs() {
        if (makerOrderLatencyMs <= 0L) {
            return 0L;
        }
        double returnShare = 1.0 - MAKER_OUTBOUND_DELAY_SHARE;
        return Math.max(0L, Math.round(returnShare * makerOrderLatencyMs));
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
        long outboundDelayMs = useTakerLatency
                ? computeOutboundMatchDelayMs(submitTimestampMs)
                : computeMakerOutboundDelayMs();
        long returnDelayMs = useTakerLatency ? computeReturnReportDelayMs() : computeMakerReturnDelayMs();
        long arriveTimestampMs = submitTimestampMs + outboundDelayMs;
        long totalRttMs = outboundDelayMs + returnDelayMs;

        String clientOrderId = command.clientOrderId();
        inFlightOrderIds.add(clientOrderId);

        scheduleOrRun(arriveTimestampMs, outboundDelayMs, () -> {
            inFlightOrderIds.remove(clientOrderId);
            long reportTs = arriveTimestampMs + returnDelayMs;
            if (pendingCancelIds.remove(clientOrderId)) {
                ExecutionReport cancelled = new ExecutionReport(
                        clientOrderId,
                        "sim-cancel-" + clientOrderId,
                        "CANCELLED",
                        BigDecimal.ZERO,
                        BigDecimal.ZERO,
                        reportTs,
                        "Order cancelled before arrival",
                        false
                );
                deliverAt(reportTs, returnDelayMs, cancelled, totalRttMs);
                return;
            }
            processOrderArrival(command, isUp, isBuy, limitPriceMc, limitTick, normalizedShares, reportTs, returnDelayMs, totalRttMs);
        });
    }

    @Override
    public void cancelOrder(String clientOrderId, String clobOrderId, long timestampMs) {
        if (clientOrderId == null || clientOrderId.isBlank() || reportSink == null) {
            return;
        }
        long outboundDelayMs = computeMakerOutboundDelayMs();
        long returnDelayMs = computeMakerReturnDelayMs();
        long arriveTs = timestampMs + outboundDelayMs;
        long totalRttMs = outboundDelayMs + returnDelayMs;

        scheduleOrRun(arriveTs, outboundDelayMs, () -> {
            RestingOrder removed = restingOrders.remove(clientOrderId);
            if (removed != null) {
                long reportTs = arriveTs + returnDelayMs;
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
            } else if (inFlightOrderIds.contains(clientOrderId)) {
                pendingCancelIds.add(clientOrderId);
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
        long outboundDelayMs = computeMakerOutboundDelayMs();
        long returnDelayMs = computeMakerReturnDelayMs();
        long arriveTs = timestampMs + outboundDelayMs;
        long totalRttMs = outboundDelayMs + returnDelayMs;

        scheduleOrRun(arriveTs, outboundDelayMs, () -> {
            pendingCancelIds.addAll(inFlightOrderIds);
            if (restingOrders.isEmpty()) {
                return;
            }
            int count = copyRestingOrdersToScratch();
            restingOrders.clear();
            long reportTs = arriveTs + returnDelayMs;
            for (int i = 0; i < count; i++) {
                RestingOrder order = scratchOrders[i];
                scratchOrders[i] = null;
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
        });
    }

    /**
     * Processes a typed Polymarket CLOB {@code last_trade_price} print against resting maker orders,
     * absorbing any recent {@link #onOrderBookMutated(long)} clamp credit within {@code 50 ms} so the same
     * trade never subtracts {@code queueAhead} twice.
     *
     * @param isUp       {@code true} if the trade printed on the UP token, {@code false} for DOWN
     * @param isBuyTaker {@code true} if the aggressor was {@code BUY}, {@code false} for {@code SELL}
     * @param tradeTick  1-bps trade tick in {@code [1, 10_000]}
     * @param tradeSize  traded share quantity
     * @param eventTsMs  trade event timestamp in epoch milliseconds UTC
     */
    public void onLastTrade(boolean isUp, boolean isBuyTaker, int tradeTick, double tradeSize, long eventTsMs) {
        untypedHistoricalMode = false;
        orderBook.recordTradeTimestamp(0L, eventTsMs);
        if (maxOrderGatewayDelayMs > orderGatewayDelayMs) {
            recordClobActivity(eventTsMs);
        }
        if (restingOrders.isEmpty() || reportSink == null || tradeTick <= 0 || tradeSize <= EPS) {
            return;
        }
        ensureScratchCapacity(restingOrders.size());
        int candidateCount = 0;
        for (RestingOrder order : restingOrders.values()) {
            int effTick = resolveEffectiveTradeTick(order, isUp, isBuyTaker, tradeTick);
            if (effTick > 0 && isPriceMatched(order, effTick)) {
                scratchOrders[candidateCount++] = order;
            }
        }
        if (candidateCount == 0) {
            return;
        }
        // Zero-GC in-place insertion sort by price priority (highest bid first / lowest ask first)
        for (int i = 1; i < candidateCount; i++) {
            RestingOrder cur = scratchOrders[i];
            int curKey = cur.isBuy ? -cur.limitTick : cur.limitTick;
            int j = i - 1;
            while (j >= 0) {
                RestingOrder prev = scratchOrders[j];
                int prevKey = prev.isBuy ? -prev.limitTick : prev.limitTick;
                if (prevKey <= curKey) {
                    break;
                }
                scratchOrders[j + 1] = prev;
                j--;
            }
            scratchOrders[j + 1] = cur;
        }

        double remainingTradeSize = tradeSize;
        long returnDelayMs = computeMakerReturnDelayMs();
        long reportTs = eventTsMs + returnDelayMs;

        for (int i = 0; i < candidateCount && remainingTradeSize > EPS; i++) {
            RestingOrder order = scratchOrders[i];
            if (order.remainingShares <= EPS) {
                continue;
            }
            order.clearPendingUntyped();
            int effTick = resolveEffectiveTradeTick(order, isUp, isBuyTaker, tradeTick);
            boolean strictThrough = order.isBuy ? effTick < order.limitTick : effTick > order.limitTick;
            double fill;
            if (strictThrough) {
                order.queueAhead = 0.0;
                order.recentClampCredit = 0.0;
                fill = Math.min(order.remainingShares, remainingTradeSize);
                remainingTradeSize -= fill;
            } else {
                boolean canAbsorbClamp = ((eventTsMs - order.lastClampTsMs) <= CLAMP_CREDIT_WINDOW_MS)
                        && (remainingTradeSize + 1e-4 >= order.lastClampDelta);
                double credit = canAbsorbClamp ? order.recentClampCredit : 0.0;
                double alreadyClamped = Math.min(credit, remainingTradeSize);
                if (canAbsorbClamp) {
                    order.recentClampCredit = credit - alreadyClamped;
                }

                double unabsorbedTrade = remainingTradeSize - alreadyClamped;
                double queueConsumed = Math.min(order.queueAhead, unabsorbedTrade);
                order.queueAhead -= queueConsumed;
                double surplus = unabsorbedTrade - queueConsumed;
                fill = surplus > EPS ? Math.min(order.remainingShares, surplus) : 0.0;
                remainingTradeSize -= (alreadyClamped + queueConsumed + fill);
            }

            if (fill > EPS) {
                emitMakerFill(order, fill, reportTs, returnDelayMs,
                        "Simulated CLOB maker fill (tradeTick=" + effTick + ")");
            }
        }
        clearScratchSlots(candidateCount);
    }

    /**
     * Records an untyped historical {@code event_code = 3} ({@code last_trade_price}) timestamp from the
     * 47-day archive ({@code 2026-10-12 .. 2026-11-27}) where {@code tick/size/is_up} are {@code NULL},
     * reconciling any {@code price_change} depletion that arrived up to {@code 25 ms} ahead of this print.
     *
     * @param serverTsMs  Polymarket matching-engine server timestamp in epoch milliseconds UTC
     * @param receiptTsMs local collector receipt timestamp in epoch milliseconds UTC
     */
    public void onUntypedLastTradeTimestamp(long serverTsMs, long receiptTsMs) {
        untypedHistoricalMode = true;
        orderBook.recordTradeTimestamp(serverTsMs, receiptTsMs);
        if (maxOrderGatewayDelayMs > orderGatewayDelayMs) {
            recordClobActivity(receiptTsMs);
        }
        long effectiveServerTs = serverTsMs > 0L ? serverTsMs : receiptTsMs;
        pushUntypedTradeServerTs(effectiveServerTs);

        if (historicalMakerFillMode == HistoricalMakerFillMode.CONSERVATIVE_LOWER_BOUND
                || restingOrders.isEmpty()
                || reportSink == null) {
            return;
        }

        long returnDelayMs = computeMakerReturnDelayMs();
        long reportTs = receiptTsMs + returnDelayMs;
        int count = copyRestingOrdersToScratch();
        for (int i = 0; i < count; i++) {
            RestingOrder order = scratchOrders[i];
            scratchOrders[i] = null;
            if (order.remainingShares <= EPS || order.pendingUntypedServerTsMs == Long.MIN_VALUE) {
                continue;
            }
            if (Math.abs(effectiveServerTs - order.pendingUntypedServerTsMs) <= UNTYPED_TRADE_SERVER_TS_WINDOW_MS) {
                if (order.pendingUntypedWasClamped) {
                    order.queueAhead = order.pendingUntypedPrevQueue;
                    order.recentClampCredit = 0.0;
                }
                double drop = order.pendingUntypedDepthDrop;
                boolean cleared = order.pendingUntypedLevelCleared;
                order.clearPendingUntyped();
                applyUntypedTradeCorrelatedDepletion(order, drop, cleared, reportTs, returnDelayMs);
                if (order.remainingShares > EPS && order.lastObservedTickDepth < order.queueAhead) {
                    order.queueAhead = order.lastObservedTickDepth;
                }
            }
        }
    }

    /**
     * Updates resting maker {@code queueAhead} when book mutations change depth at the resting tick,
     * correlates untyped historical {@code event_code = 3} prints when active, and applies L2 cross-through fills.
     *
     * @param eventTsMs book mutation timestamp in epoch milliseconds UTC
     */
    public void onOrderBookMutated(long eventTsMs) {
        if (maxOrderGatewayDelayMs > orderGatewayDelayMs) {
            recordClobActivity(eventTsMs);
        }
        int upBid = orderBook.getEffectiveBestBidTick(true);
        int upAsk = orderBook.getEffectiveBestAskTick(true);
        int downBid = orderBook.getEffectiveBestBidTick(false);
        int downAsk = orderBook.getEffectiveBestAskTick(false);
        double curUpBidDepth = (upBid >= 0 && upBid <= PolymarketOrderBook.MAX_TICK)
                ? orderBook.getRestingDepthAtTick(true, true, upBid)
                : 0.0;
        double curUpAskDepth = (upAsk >= 1 && upAsk <= PolymarketOrderBook.MAX_TICK)
                ? orderBook.getRestingDepthAtTick(true, false, upAsk)
                : 0.0;
        double curDownBidDepth = (downBid >= 0 && downBid <= PolymarketOrderBook.MAX_TICK)
                ? orderBook.getRestingDepthAtTick(false, true, downBid)
                : 0.0;
        double curDownAskDepth = (downAsk >= 1 && downAsk <= PolymarketOrderBook.MAX_TICK)
                ? orderBook.getRestingDepthAtTick(false, false, downAsk)
                : 0.0;

        if (!restingOrders.isEmpty() && reportSink != null) {
            long returnDelayMs = computeMakerReturnDelayMs();
            long reportTs = eventTsMs + returnDelayMs;
            boolean conservativeLb = historicalMakerFillMode == HistoricalMakerFillMode.CONSERVATIVE_LOWER_BOUND;
            int count = copyRestingOrdersToScratch();

            for (int i = 0; i < count; i++) {
                RestingOrder order = scratchOrders[i];
                scratchOrders[i] = null;
                if (order.remainingShares <= EPS) {
                    continue;
                }

                double prevTickDepth = order.lastObservedTickDepth;
                double currentTickDepth = orderBook.getRestingDepthAtTick(order.isUp, order.isBuy, order.limitTick);
                order.lastObservedTickDepth = currentTickDepth;

                boolean crossedThrough;
                if (order.isBuy) {
                    int bestAsk = order.isUp ? upAsk : downAsk;
                    crossedThrough = bestAsk >= 1 && bestAsk <= PolymarketOrderBook.MAX_TICK
                            && (conservativeLb ? bestAsk <= order.limitTick : bestAsk < order.limitTick);
                } else {
                    int bestBid = order.isUp ? upBid : downBid;
                    crossedThrough = bestBid >= 1 && bestBid <= PolymarketOrderBook.MAX_TICK
                            && (conservativeLb ? bestBid >= order.limitTick : bestBid > order.limitTick);
                }

                if (crossedThrough) {
                    emitMakerFill(order, order.remainingShares, reportTs, returnDelayMs,
                            "Simulated CLOB maker fill (L2 cross-through)");
                    continue;
                }

                if (conservativeLb) {
                    continue;
                }

                long bookServerTs = resolveBookServerTimestampMs(eventTsMs);
                boolean atOrInsidePrevBbo = isAtOrBetterThanPrevBbo(order);
                double depthDrop = 0.0;
                boolean levelCleared = false;

                if (atOrInsidePrevBbo && prevTickDepth > currentTickDepth + EPS) {
                    depthDrop = prevTickDepth - currentTickDepth;
                    levelCleared = currentTickDepth <= EPS;
                } else if (isStrictlyBetterThanPrevBbo(order)) {
                    double prevBboDepletion = computePrevBboDepletion(order);
                    if (prevBboDepletion > EPS) {
                        depthDrop = prevBboDepletion;
                        levelCleared = false;
                    }
                }

                if (untypedHistoricalMode) {
                    double prevQueue = order.queueAhead;
                    if (depthDrop > EPS && hasRecentUntypedTradeWithinWindow(bookServerTs)) {
                        order.clearPendingUntyped();
                        applyUntypedTradeCorrelatedDepletion(order, depthDrop, levelCleared, reportTs, returnDelayMs);
                        if (order.remainingShares > EPS && currentTickDepth < order.queueAhead) {
                            order.queueAhead = currentTickDepth;
                        }
                    } else {
                        boolean clamped = false;
                        if (currentTickDepth < prevQueue) {
                            order.queueAhead = currentTickDepth;
                            clamped = true;
                        }
                        if (depthDrop > EPS) {
                            order.pendingUntypedServerTsMs = bookServerTs;
                            order.pendingUntypedPrevQueue = prevQueue;
                            order.pendingUntypedDepthDrop = depthDrop;
                            order.pendingUntypedLevelCleared = levelCleared;
                            order.pendingUntypedWasClamped = clamped;
                        }
                    }
                } else {
                    double prevQueue = order.queueAhead;
                    boolean clamped = false;
                    if (currentTickDepth < prevQueue) {
                        double clampedDelta = prevQueue - currentTickDepth;
                        order.recentClampCredit = ((eventTsMs - order.lastClampTsMs) <= CLAMP_CREDIT_WINDOW_MS
                                ? order.recentClampCredit
                                : 0.0) + clampedDelta;
                        order.lastClampDelta = clampedDelta;
                        order.lastClampTsMs = eventTsMs;
                        order.queueAhead = currentTickDepth;
                        clamped = true;
                    }
                    if (depthDrop > EPS) {
                        order.pendingUntypedServerTsMs = bookServerTs;
                        order.pendingUntypedPrevQueue = prevQueue;
                        order.pendingUntypedDepthDrop = depthDrop;
                        order.pendingUntypedLevelCleared = levelCleared;
                        order.pendingUntypedWasClamped = clamped;
                    }
                }
            }
        }

        prevUpBidTick = upBid;
        prevUpAskTick = upAsk;
        prevUpBidDepth = curUpBidDepth;
        prevUpAskDepth = curUpAskDepth;
        prevDownBidTick = downBid;
        prevDownAskTick = downAsk;
        prevDownBidDepth = curDownBidDepth;
        prevDownAskDepth = curDownAskDepth;
    }

    private void applyUntypedTradeCorrelatedDepletion(
            RestingOrder order,
            double depthDrop,
            boolean levelCleared,
            long reportTs,
            long returnDelayMs) {
        double fill;
        if (levelCleared) {
            order.queueAhead = 0.0;
            fill = order.remainingShares;
        } else {
            double queueConsumed = Math.min(order.queueAhead, depthDrop);
            order.queueAhead -= queueConsumed;
            double surplus = depthDrop - queueConsumed;
            fill = surplus > EPS ? Math.min(order.remainingShares, surplus) : 0.0;
        }
        if (fill > EPS) {
            emitMakerFill(order, fill, reportTs, returnDelayMs,
                    "Simulated CLOB maker fill (historical trade-correlated FIFO)");
        }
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
            restingOrders.remove(order.command.clientOrderId());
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
        deliverAt(reportTs, returnDelayMs, fillReport, returnDelayMs);
    }

    private boolean isAtOrBetterThanPrevBbo(RestingOrder order) {
        if (order.isBuy) {
            int prevBestBid = order.isUp ? prevUpBidTick : prevDownBidTick;
            return prevBestBid < 0 || order.limitTick >= prevBestBid;
        } else {
            int prevBestAsk = order.isUp ? prevUpAskTick : prevDownAskTick;
            return prevBestAsk > PolymarketOrderBook.MAX_TICK || order.limitTick <= prevBestAsk;
        }
    }

    private boolean isStrictlyBetterThanPrevBbo(RestingOrder order) {
        if (order.isBuy) {
            int prevBestBid = order.isUp ? prevUpBidTick : prevDownBidTick;
            return prevBestBid >= 1 && order.limitTick > prevBestBid;
        } else {
            int prevBestAsk = order.isUp ? prevUpAskTick : prevDownAskTick;
            return prevBestAsk <= PolymarketOrderBook.MAX_TICK && order.limitTick < prevBestAsk;
        }
    }

    private double computePrevBboDepletion(RestingOrder order) {
        if (order.isBuy) {
            int prevBestBid = order.isUp ? prevUpBidTick : prevDownBidTick;
            double prevDepth = order.isUp ? prevUpBidDepth : prevDownBidDepth;
            double nowDepth = orderBook.getRestingDepthAtTick(order.isUp, true, prevBestBid);
            return Math.max(0.0, prevDepth - nowDepth);
        } else {
            int prevBestAsk = order.isUp ? prevUpAskTick : prevDownAskTick;
            double prevDepth = order.isUp ? prevUpAskDepth : prevDownAskDepth;
            double nowDepth = orderBook.getRestingDepthAtTick(order.isUp, false, prevBestAsk);
            return Math.max(0.0, prevDepth - nowDepth);
        }
    }

    private long resolveBookServerTimestampMs(long fallbackEventTsMs) {
        long sUp = orderBook.getLastServerTimestampMs(true);
        long sDown = orderBook.getLastServerTimestampMs(false);
        long best = Math.max(sUp, sDown);
        return best > 0L ? best : fallbackEventTsMs;
    }

    private void pushUntypedTradeServerTs(long serverTsMs) {
        if (recentUntypedTradeLen == UNTYPED_TRADE_RING_CAP) {
            recentUntypedTradeHead = (recentUntypedTradeHead + 1) & UNTYPED_TRADE_RING_MASK;
            recentUntypedTradeLen--;
        }
        int slot = (recentUntypedTradeHead + recentUntypedTradeLen) & UNTYPED_TRADE_RING_MASK;
        recentUntypedTradeServerTs[slot] = serverTsMs;
        recentUntypedTradeLen++;
    }

    private boolean hasRecentUntypedTradeWithinWindow(long bookServerTsMs) {
        for (int i = recentUntypedTradeLen - 1; i >= 0; i--) {
            long tradeServerTs = recentUntypedTradeServerTs[(recentUntypedTradeHead + i) & UNTYPED_TRADE_RING_MASK];
            if (Math.abs(bookServerTsMs - tradeServerTs) <= UNTYPED_TRADE_SERVER_TS_WINDOW_MS) {
                return true;
            }
        }
        return false;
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

        if (orderType == OrderType.FAK) {
            PolymarketOrderBook.FillResult fill = orderBook.executeFill(isUp, isBuy, requestedShares, limitPrice);
            if (fill.executedShares() <= EPS) {
                deliverAt(reportTs, returnDelayMs, new ExecutionReport(
                        clientOrderId, "sim-reject-" + clientOrderId, "REJECTED",
                        BigDecimal.ZERO, BigDecimal.ZERO, reportTs, FAK_NO_MATCH_ERROR, false
                ), totalRttMs);
                return;
            }
            deliverAt(reportTs, returnDelayMs, new ExecutionReport(
                    clientOrderId, (isBuy ? "sim-fill-" : "sim-exit-") + clientOrderId, "FILLED",
                    BigDecimal.valueOf(fill.avgPrice()), BigDecimal.valueOf(fill.executedShares()),
                    reportTs, "Simulated CLOB FAK match (rtt=" + totalRttMs + "ms)", false
            ), totalRttMs);
            return;
        }

        if (orderType == OrderType.FOK) {
            double fillable = isBuy
                    ? orderBook.estimateBuyFillableShares(isUp, limitPrice)
                    : orderBook.estimateSellFillableShares(isUp, limitPrice);
            if (fillable + EPS < requestedShares) {
                deliverAt(reportTs, returnDelayMs, new ExecutionReport(
                        clientOrderId, "sim-reject-" + clientOrderId, "REJECTED",
                        BigDecimal.ZERO, BigDecimal.ZERO, reportTs, FOK_NO_MATCH_ERROR, false
                ), totalRttMs);
                return;
            }
            PolymarketOrderBook.FillResult fill = orderBook.executeFill(isUp, isBuy, requestedShares, limitPrice);
            deliverAt(reportTs, returnDelayMs, new ExecutionReport(
                    clientOrderId, (isBuy ? "sim-fill-" : "sim-exit-") + clientOrderId, "FILLED",
                    BigDecimal.valueOf(fill.avgPrice()), BigDecimal.valueOf(fill.executedShares()),
                    reportTs, "Simulated CLOB FOK match (rtt=" + totalRttMs + "ms)", false
            ), totalRttMs);
            return;
        }

        if (orderType == OrderType.GTC_POST_ONLY) {
            if (isMarketableNow(isUp, isBuy, limitTick)) {
                deliverAt(reportTs, returnDelayMs, new ExecutionReport(
                        clientOrderId, "sim-reject-" + clientOrderId, "REJECTED",
                        BigDecimal.ZERO, BigDecimal.ZERO, reportTs, POST_ONLY_CROSS_ERROR, false
                ), totalRttMs);
                return;
            }
            restOrderOnBook(command, isUp, isBuy, limitTick, limitPrice, requestedShares, reportTs, returnDelayMs, totalRttMs);
            return;
        }

        // GTC: cross marketable liquidity as taker first, then rest any unfilled remainder
        if (isMarketableNow(isUp, isBuy, limitTick)) {
            PolymarketOrderBook.FillResult fill = orderBook.executeFill(isUp, isBuy, requestedShares, limitPrice);
            double executed = fill.executedShares();
            double remaining = Math.max(0.0, requestedShares - executed);
            if (executed > EPS && remaining <= EPS) {
                deliverAt(reportTs, returnDelayMs, new ExecutionReport(
                        clientOrderId, (isBuy ? "sim-fill-" : "sim-exit-") + clientOrderId, "FILLED",
                        BigDecimal.valueOf(fill.avgPrice()), BigDecimal.valueOf(executed),
                        reportTs, "Simulated CLOB GTC taker match (rtt=" + totalRttMs + "ms)", false
                ), totalRttMs);
                return;
            }
            if (executed > EPS) {
                syncPrevBookSnapshotIfUninitialized();
                String simId = "sim-maker-" + clientOrderId;
                restingOrders.put(clientOrderId, new RestingOrder(
                        command, simId, isUp, isBuy, limitTick, limitPrice, remaining, 0.0));
                deliverAt(reportTs, returnDelayMs, new ExecutionReport(
                        clientOrderId, simId, "PARTIALLY_FILLED",
                        BigDecimal.valueOf(fill.avgPrice()), BigDecimal.valueOf(executed),
                        reportTs, "Simulated CLOB GTC partial taker match, remainder resting", false
                ), totalRttMs);
                return;
            }
        }
        restOrderOnBook(command, isUp, isBuy, limitTick, limitPrice, requestedShares, reportTs, returnDelayMs, totalRttMs);
    }

    private void restOrderOnBook(
            OrderCommand command,
            boolean isUp,
            boolean isBuy,
            int limitTick,
            double limitPrice,
            double shares,
            long reportTs,
            long returnDelayMs,
            long totalRttMs) {
        syncPrevBookSnapshotIfUninitialized();
        String clientOrderId = command.clientOrderId();
        String simId = "sim-maker-" + clientOrderId;
        double queueAhead = orderBook.getRestingDepthAtTick(isUp, isBuy, limitTick);
        restingOrders.put(clientOrderId, new RestingOrder(
                command, simId, isUp, isBuy, limitTick, limitPrice, shares, queueAhead));
        deliverAt(reportTs, returnDelayMs, new ExecutionReport(
                clientOrderId, simId, "NEW",
                BigDecimal.ZERO, BigDecimal.ZERO, reportTs,
                "Simulated CLOB maker order resting (queueAhead=" + queueAhead + ")", false
        ), totalRttMs);
    }

    private void syncPrevBookSnapshotIfUninitialized() {
        if (prevUpBidTick < 0 && prevDownBidTick < 0
                && prevUpAskTick > PolymarketOrderBook.MAX_TICK
                && prevDownAskTick > PolymarketOrderBook.MAX_TICK) {
            prevUpBidTick = orderBook.getEffectiveBestBidTick(true);
            prevUpAskTick = orderBook.getEffectiveBestAskTick(true);
            prevUpBidDepth = (prevUpBidTick >= 0 && prevUpBidTick <= PolymarketOrderBook.MAX_TICK)
                    ? orderBook.getRestingDepthAtTick(true, true, prevUpBidTick)
                    : 0.0;
            prevUpAskDepth = (prevUpAskTick >= 1 && prevUpAskTick <= PolymarketOrderBook.MAX_TICK)
                    ? orderBook.getRestingDepthAtTick(true, false, prevUpAskTick)
                    : 0.0;
            prevDownBidTick = orderBook.getEffectiveBestBidTick(false);
            prevDownAskTick = orderBook.getEffectiveBestAskTick(false);
            prevDownBidDepth = (prevDownBidTick >= 0 && prevDownBidTick <= PolymarketOrderBook.MAX_TICK)
                    ? orderBook.getRestingDepthAtTick(false, true, prevDownBidTick)
                    : 0.0;
            prevDownAskDepth = (prevDownAskTick >= 1 && prevDownAskTick <= PolymarketOrderBook.MAX_TICK)
                    ? orderBook.getRestingDepthAtTick(false, false, prevDownAskTick)
                    : 0.0;
        }
    }

    private boolean isMarketableNow(boolean isUp, boolean isBuy, int limitTick) {
        if (isBuy) {
            int bestAsk = orderBook.getEffectiveBestAskTick(isUp);
            return bestAsk >= 1 && bestAsk <= PolymarketOrderBook.MAX_TICK && bestAsk <= limitTick;
        } else {
            int bestBid = orderBook.getEffectiveBestBidTick(isUp);
            return bestBid >= 1 && bestBid <= PolymarketOrderBook.MAX_TICK && bestBid >= limitTick;
        }
    }

    private static int resolveEffectiveTradeTick(RestingOrder order, boolean tradeIsUp, boolean tradeIsBuyTaker, int tradeTick) {
        if (order.isUp == tradeIsUp && order.isBuy != tradeIsBuyTaker) {
            return tradeTick;
        }
        if (order.isUp != tradeIsUp && order.isBuy == tradeIsBuyTaker) {
            return PolymarketOrderBook.MAX_TICK - tradeTick;
        }
        return -1;
    }

    private static boolean isPriceMatched(RestingOrder order, int effectiveTradeTick) {
        return order.isBuy ? effectiveTradeTick <= order.limitTick : effectiveTradeTick >= order.limitTick;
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

    private void deliverAt(long reportTs, long returnDelayMs, ExecutionReport report, long totalRttMs) {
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
}
