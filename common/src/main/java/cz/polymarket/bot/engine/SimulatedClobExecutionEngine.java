package cz.polymarket.bot.engine;

import cz.polymarket.bot.orderbook.PolymarketOrderBook;
import cz.polymarket.bot.strategy.ExecutionReport;
import cz.polymarket.bot.strategy.OrderCommand;
import cz.polymarket.bot.strategy.OrderType;
import cz.polymarket.bot.strategy.TradeDirection;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Comparator;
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
 *       the taker speed bump, FIFO {@code queueAhead} tracking driven by {@code last_trade_price} prints
 *       and L2 book cancellations, strict cross-through safety net, and realistic cancel-in-flight race.</li>
 * </ul>
 */
public class SimulatedClobExecutionEngine implements OrderExecutionGateway {

    /** Default total CLOB {@code POST /order} round-trip delay in milliseconds for taker orders. */
    public static final long DEFAULT_ORDER_GATEWAY_DELAY_MS = 220L;

    /** Default round-trip delay in milliseconds for passive maker placement and cancellations. */
    public static final long DEFAULT_MAKER_ORDER_LATENCY_MS = 40L;

    /** Fraction of taker gateway delay elapsed before atomic CLOB matching (~196 ms of 220 ms). */
    public static final double OUTBOUND_MATCH_DELAY_SHARE = 0.89;

    /** Fraction of maker/cancel gateway delay elapsed before reaching the matching engine (50%). */
    public static final double MAKER_OUTBOUND_DELAY_SHARE = 0.50;

    /** Baseline healthy WebSocket one-way latency in milliseconds from Polymarket CLOB to {@code eu-west-1}. */
    private static final long BASELINE_WS_ONE_WAY_MS = 15L;

    private static final double EPS = 1e-9;

    private static final String FAK_NO_MATCH_ERROR =
            "HTTP 400: {\"error\":\"no orders found to match with FAK order\"}";
    private static final String FOK_NO_MATCH_ERROR =
            "HTTP 400: {\"error\":\"order couldn't be fully filled. FOK orders are fully filled or killed.\"}";
    private static final String POST_ONLY_CROSS_ERROR =
            "HTTP 400: {\"error\":\"invalid post-only order: order crosses book\"}";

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
            this.queueAhead = Math.max(0.0, queueAhead);
        }
    }

    private final PolymarketOrderBook orderBook;
    private final long orderGatewayDelayMs;
    private final long makerOrderLatencyMs;
    private final Map<String, RestingOrder> restingOrders = new LinkedHashMap<>(8);
    private final Set<String> inFlightOrderIds = new HashSet<>(8);
    private final Set<String> pendingCancelIds = new HashSet<>(4);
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
        restingOrders.clear();
        inFlightOrderIds.clear();
        pendingCancelIds.clear();
    }

    /**
     * Computes the outbound delay in milliseconds from taker order submission to atomic CLOB matching.
     *
     * @return outbound taker match delay in milliseconds
     */
    public long computeOutboundMatchDelayMs() {
        if (orderGatewayDelayMs <= 0L) {
            return 0L;
        }
        long observedWsMs = orderBook.getLastObservedOneWayLatencyMs();
        long extraCongestionMs = Math.max(0L, observedWsMs - BASELINE_WS_ONE_WAY_MS);
        return Math.max(0L, Math.round(OUTBOUND_MATCH_DELAY_SHARE * orderGatewayDelayMs) + extraCongestionMs);
    }

    /**
     * Computes the inbound delay in milliseconds from taker CLOB matching to HTTP/2 response receipt.
     *
     * @return taker return report delay in milliseconds
     */
    public long computeReturnReportDelayMs() {
        if (orderGatewayDelayMs <= 0L) {
            return 0L;
        }
        double returnShare = 1.0 - OUTBOUND_MATCH_DELAY_SHARE;
        return Math.max(0L, Math.round(returnShare * orderGatewayDelayMs));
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
        long outboundDelayMs = useTakerLatency ? computeOutboundMatchDelayMs() : computeMakerOutboundDelayMs();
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
            List<RestingOrder> toCancel = new ArrayList<>(restingOrders.values());
            restingOrders.clear();
            long reportTs = arriveTs + returnDelayMs;
            for (RestingOrder order : toCancel) {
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
     * Processes a Polymarket CLOB {@code last_trade_price} print against resting maker orders,
     * advancing FIFO {@code queueAhead} and generating incremental partial or full maker fills
     * (including binary complementary matches via {@code P_up + P_down = 1.0}).
     *
     * @param isUp        {@code true} if the trade printed on the UP token, {@code false} for DOWN
     * @param isBuyTaker  {@code true} if the aggressor was {@code BUY}, {@code false} for {@code SELL}
     * @param tradeTick   1-bps trade tick in {@code [1, 10_000]}
     * @param tradeSize   traded share quantity
     * @param eventTsMs   trade event timestamp in epoch milliseconds UTC
     */
    public void onLastTrade(boolean isUp, boolean isBuyTaker, int tradeTick, double tradeSize, long eventTsMs) {
        if (restingOrders.isEmpty() || reportSink == null || tradeTick <= 0 || tradeSize <= EPS) {
            return;
        }
        List<RestingOrder> candidates = new ArrayList<>(restingOrders.size());
        for (RestingOrder order : restingOrders.values()) {
            int effTick = resolveEffectiveTradeTick(order, isUp, isBuyTaker, tradeTick);
            if (effTick > 0 && isPriceMatched(order, effTick)) {
                candidates.add(order);
            }
        }
        if (candidates.isEmpty()) {
            return;
        }
        if (candidates.size() > 1) {
            candidates.sort(Comparator.comparingInt((RestingOrder o) -> o.isBuy ? -o.limitTick : o.limitTick));
        }

        double remainingTradeSize = tradeSize;
        long returnDelayMs = computeMakerReturnDelayMs();
        long reportTs = eventTsMs + returnDelayMs;

        for (int i = 0, n = candidates.size(); i < n && remainingTradeSize > EPS; i++) {
            RestingOrder order = candidates.get(i);
            if (order.remainingShares <= EPS) {
                continue;
            }
            int effTick = resolveEffectiveTradeTick(order, isUp, isBuyTaker, tradeTick);
            boolean strictThrough = order.isBuy ? effTick < order.limitTick : effTick > order.limitTick;
            double fill;
            if (strictThrough) {
                order.queueAhead = 0.0;
                fill = Math.min(order.remainingShares, remainingTradeSize);
                remainingTradeSize -= fill;
            } else {
                double queueConsumed = Math.min(order.queueAhead, remainingTradeSize);
                order.queueAhead -= queueConsumed;
                double surplus = remainingTradeSize - queueConsumed;
                fill = surplus > EPS ? Math.min(order.remainingShares, surplus) : 0.0;
                remainingTradeSize -= (queueConsumed + fill);
            }

            if (fill > EPS) {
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
                        "Simulated CLOB maker fill (tradeTick=" + effTick + ")",
                        true
                );
                deliverAt(reportTs, returnDelayMs, fillReport, returnDelayMs);
            }
        }
    }

    /**
     * Updates resting maker {@code queueAhead} when book cancellations reduce depth at the resting tick,
     * and applies a strict L2 cross-through safety net when the opposite BBO crosses strictly past a resting limit.
     *
     * @param eventTsMs book mutation timestamp in epoch milliseconds UTC
     */
    public void onOrderBookMutated(long eventTsMs) {
        if (restingOrders.isEmpty() || reportSink == null) {
            return;
        }
        int upBid = orderBook.getEffectiveBestBidTick(true);
        int upAsk = orderBook.getEffectiveBestAskTick(true);
        int downBid = orderBook.getEffectiveBestBidTick(false);
        int downAsk = orderBook.getEffectiveBestAskTick(false);

        long returnDelayMs = computeMakerReturnDelayMs();
        long reportTs = eventTsMs + returnDelayMs;
        List<RestingOrder> snapshot = new ArrayList<>(restingOrders.values());

        for (int i = 0, n = snapshot.size(); i < n; i++) {
            RestingOrder order = snapshot.get(i);
            if (order.remainingShares <= EPS) {
                continue;
            }
            double currentTickDepth = orderBook.getRestingDepthAtTick(order.isUp, order.isBuy, order.limitTick);
            if (currentTickDepth < order.queueAhead) {
                order.queueAhead = currentTickDepth;
            }

            boolean crossedThrough;
            if (order.isBuy) {
                int bestAsk = order.isUp ? upAsk : downAsk;
                crossedThrough = bestAsk >= 1 && bestAsk <= PolymarketOrderBook.MAX_TICK && bestAsk < order.limitTick;
            } else {
                int bestBid = order.isUp ? upBid : downBid;
                crossedThrough = bestBid >= 1 && bestBid <= PolymarketOrderBook.MAX_TICK && bestBid > order.limitTick;
            }

            if (crossedThrough) {
                double fill = order.remainingShares;
                order.remainingShares = 0.0;
                restingOrders.remove(order.command.clientOrderId());
                ExecutionReport fillReport = new ExecutionReport(
                        order.command.clientOrderId(),
                        order.simOrderId,
                        "FILLED",
                        BigDecimal.valueOf(order.limitPrice),
                        BigDecimal.valueOf(fill),
                        reportTs,
                        "Simulated CLOB maker fill (L2 cross-through)",
                        true
                );
                deliverAt(reportTs, returnDelayMs, fillReport, returnDelayMs);
            }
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
            activeScheduler.scheduleAt(targetTs, action);
        }
    }

    private void deliverAt(long reportTs, long returnDelayMs, ExecutionReport report, long totalRttMs) {
        scheduleOrRun(reportTs, returnDelayMs,
                () -> reportSink.onSimulatedExecutionReport(report, reportTs, totalRttMs));
    }
}
