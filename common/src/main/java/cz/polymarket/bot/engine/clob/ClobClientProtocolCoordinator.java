package cz.polymarket.bot.engine.clob;

import cz.polymarket.bot.domain.PolymarketFeeSchedule;
import cz.polymarket.bot.engine.clob.ClobWireProtocol.ClobLocalRestFill;
import cz.polymarket.bot.engine.clob.ClobWireProtocol.ClobOrderOwner;
import cz.polymarket.bot.engine.clob.ClobWireProtocol.ClobWireCancelResult;
import cz.polymarket.bot.engine.clob.ClobWireProtocol.ClobWireOrderResult;
import cz.polymarket.bot.engine.clob.ClobWireProtocol.ClobWireOrderState;
import cz.polymarket.bot.engine.clob.ClobWireProtocol.ClobWireSubmitItem;
import cz.polymarket.bot.engine.clob.ClobWireProtocol.ClobWireTransport;
import cz.polymarket.bot.engine.clob.ClobWireProtocol.ClobWireUserOrderEvent;
import cz.polymarket.bot.engine.clob.ClobWireProtocol.ClobWireUserTradeEvent;
import cz.polymarket.bot.strategy.ExecutionReport;
import cz.polymarket.bot.strategy.OrderCommand;
import cz.polymarket.bot.strategy.TradeDirection;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

import static cz.polymarket.bot.engine.clob.ClobWireProtocol.normalizeClobId;

/**
 * Canonical client-side Polymarket CLOB order lifecycle and {@code /ws/user} stream reconciliation
 * state machine shared identically across {@code LIVE}, {@code PAPER}, and {@code BACKTEST}.
 * <p>
 * Guarantees linearizable handling of all Polymarket CLOB asynchronous races:
 * <ul>
 *   <li><b>Zero-Network Pre-Send Short-Circuit</b>: Orders cancelled before HTTP {@code POST} leaves the client
 *       are terminated immediately with {@code 0 ms} RTT.</li>
 *   <li><b>Overlapped Precomputed-ID {@code DELETE} &amp; Tombstone Classification</b>: In-flight resting-capable
 *       {@code POST} requests are cancelled immediately via deterministic EIP-712 {@code orderId}; resulting
 *       HTTP 400 {@code "Already canceled"} tombstone responses map to {@code CANCELLED} (strictly when cancel
 *       was requested by us), with automatic post-ack backstop {@code DELETE} if an early {@code DELETE} missed.</li>
 *   <li><b>Lossless {@code DELETE} vs. {@code /ws/user} {@code TRADE} Race Resolution</b>: Only explicit inclusion
 *       in {@code canceled: [...]} transitions an order immediately to {@code CANCELLED}. Ambiguous {@code DELETE}
 *       responses ({@code "already canceled or matched"} or omitted {@code not_canceled: {}}) transition resting
 *       orders into {@code AWAITING_WS_RESOLUTION} (keeping the slot occupied and collateral reserved without
 *       retry-spamming {@code DELETE}) until {@code /ws/user} {@code TRADE} or {@code CANCELLATION} arrives,
 *       backed by an authoritative {@code GET /data/order/{id}} query after {@code wsResolutionGraceMs}
 *       (default {@code 2,000 ms}).</li>
 *   <li><b>Bounded Post-Cancel Owner Retention</b>: Closed order mappings remain routable in a bounded table
 *       ({@link #MAX_RETAINED_ORDERS}) so late partial or cross-candle {@code /ws/user} maker fills and
 *       {@code FAILED} on-chain reverts are always delivered to {@code CoreTradingEngine}.</li>
 * </ul>
 */
public final class ClobClientProtocolCoordinator {

    /** Default grace window in milliseconds before querying {@code GET /data/order/{id}} on ambiguous cancel. */
    public static final long DEFAULT_WS_RESOLUTION_GRACE_MS = 2_000L;

    /** Maximum number of closed order mappings retained for late {@code /ws/user} fills or {@code FAILED} reverts. */
    public static final int MAX_RETAINED_ORDERS = 8_192;

    /** Maximum number of deduplicated {@code /ws/user} maker trade fill keys retained in memory. */
    public static final int MAX_APPLIED_MAKER_FILLS = 16_384;

    private static final double EPS = 1e-6;

    /**
     * Sink receiving canonical {@link ExecutionReport} transitions produced by this coordinator.
     */
    @FunctionalInterface
    public interface ExecutionReportSink {
        /**
         * Delivers a resolved execution report for {@code instanceId}.
         *
         * @param instanceId        owning strategy instance identifier
         * @param report            execution report
         * @param reportTimestampMs event completion timestamp in epoch milliseconds UTC
         * @param rttMs             measured or simulated round-trip latency in milliseconds
         */
        void onReport(String instanceId, ExecutionReport report, long reportTimestampMs, long rttMs);
    }

    private record AppliedMakerFill(
            String instanceId,
            String clientOrderId,
            String clobOrderId,
            double shares,
            double price
    ) {
    }

    private static final class TrackedClobOrder {
        final String instanceId;
        final OrderCommand command;
        final String clientOrderId;
        final TradeDirection side;
        final boolean isBuy;
        final boolean postOnly;
        final boolean restingCapable;
        final int limitPriceMc;
        final double originalShares;

        volatile boolean cancelRequested = false;
        volatile boolean terminated = false;
        boolean cancelEmitted = false;
        boolean postResolved = false;
        boolean restingLiveOnClob = false;
        boolean earlyCancelDispatched = false;
        boolean earlyCancelInFlight = false;
        boolean earlyCancelConfirmed = false;
        boolean backstopCancelDispatched = false;
        boolean awaitingWsResolution = false;
        boolean orderQueryInFlight = false;
        long awaitingWsSinceMs = 0L;

        String precomputedClobOrderId = "";
        String ackedClobOrderId = "";
        String effectiveClobId = "";
        String earlyCancelClobId = "";
        long earlyCancelFinishMs = 0L;
        long earlyCancelRttMs = 0L;
        Object contextAttachment;

        double appliedMakerShares = 0.0;
        double fallbackSynthesizedShares = 0.0;

        TrackedClobOrder(
                String instanceId,
                OrderCommand command,
                TradeDirection side,
                boolean isBuy,
                int limitPriceMc,
                double normalizedShares,
                Object contextAttachment) {
            this.instanceId = instanceId != null ? instanceId : "";
            this.command = command;
            this.clientOrderId = command.clientOrderId();
            this.side = side;
            this.isBuy = isBuy;
            this.postOnly = command.orderType().isPostOnly();
            this.restingCapable = command.orderType().isRestingCapable();
            this.limitPriceMc = limitPriceMc;
            this.originalShares = normalizedShares;
            this.contextAttachment = contextAttachment;
        }
    }

    private final ClobWireTransport transport;
    private final ExecutionReportSink reportSink;
    private final Consumer<ClobLocalRestFill> localFillListener;
    private final long wsResolutionGraceMs;

    private final ConcurrentHashMap<String, TrackedClobOrder> activeByClientId = new ConcurrentHashMap<>(64);
    private final ConcurrentHashMap<String, TrackedClobOrder> activeByNormClobId = new ConcurrentHashMap<>(64);
    private final Set<String> backstopInFlightClientIds = ConcurrentHashMap.newKeySet();

    private final Map<String, TrackedClobOrder> retainedByNormClobId = Collections.synchronizedMap(
            new LinkedHashMap<>(256, 0.75f, false) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, TrackedClobOrder> eldest) {
                    return size() > MAX_RETAINED_ORDERS;
                }
            });

    private final Map<String, AppliedMakerFill> appliedMakerFills = Collections.synchronizedMap(
            new LinkedHashMap<>(256, 0.75f, false) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, AppliedMakerFill> eldest) {
                    return size() > MAX_APPLIED_MAKER_FILLS;
                }
            });

    private final AtomicLong ambiguousCancelCount = new AtomicLong(0L);
    private final AtomicLong restFallbackResolvedCount = new AtomicLong(0L);

    /**
     * Creates a protocol coordinator with a configurable {@code /ws/user} resolution grace window.
     *
     * @param transport           wire transport implementation (live REST or simulator server stub)
     * @param reportSink          destination receiving resolved {@link ExecutionReport}s
     * @param localFillListener   optional listener for synchronous REST taker fills (nullable)
     * @param wsResolutionGraceMs grace duration in ms before {@code GET /data/order/{id}} fallback
     */
    public ClobClientProtocolCoordinator(
            ClobWireTransport transport,
            ExecutionReportSink reportSink,
            Consumer<ClobLocalRestFill> localFillListener,
            long wsResolutionGraceMs) {
        if (transport == null) {
            throw new IllegalArgumentException("transport cannot be null");
        }
        if (reportSink == null) {
            throw new IllegalArgumentException("reportSink cannot be null");
        }
        this.transport = transport;
        this.reportSink = reportSink;
        this.localFillListener = localFillListener;
        this.wsResolutionGraceMs = Math.max(1L, wsResolutionGraceMs);
    }

    /**
     * Pre-registers a queued order submission (called on {@code CPU #2} before handing off to {@code CPU #3},
     * or inline prior to simulator submission) so concurrent cancellations can short-circuit before network send.
     *
     * @param instanceId        owning strategy instance identifier
     * @param command           order command
     * @param side              canonical binary side ({@code UP} or {@code DOWN})
     * @param isBuy             {@code true} for {@code BUY}
     * @param limitPriceMc      limit price in millicents
     * @param normalizedShares  normalized share quantity
     * @param contextAttachment optional caller attachment
     */
    public void registerQueuedSubmit(
            String instanceId,
            OrderCommand command,
            TradeDirection side,
            boolean isBuy,
            int limitPriceMc,
            double normalizedShares,
            Object contextAttachment) {
        TrackedClobOrder order = new TrackedClobOrder(
                instanceId, command, side, isBuy, limitPriceMc, normalizedShares, contextAttachment);
        activeByClientId.put(command.clientOrderId(), order);
    }

    /**
     * Short-circuits a queued order prior to signing or wire dispatch if cancellation was already requested.
     *
     * @param clientOrderId client order identifier
     * @param nowMs         current timestamp in epoch milliseconds UTC
     * @return {@code true} if the order was short-circuited and should NOT be sent over the wire
     */
    public boolean tryShortCircuitBeforeSend(String clientOrderId, long nowMs) {
        TrackedClobOrder order = clientOrderId != null ? activeByClientId.get(clientOrderId) : null;
        if (order == null) {
            return false;
        }
        boolean shouldCancel = false;
        boolean emitCancelled = false;
        String preId = "";
        synchronized (order) {
            if ((order.cancelRequested || order.terminated) && !order.earlyCancelDispatched) {
                order.postResolved = true;
                shouldCancel = true;
                emitCancelled = !order.terminated && !order.cancelEmitted;
                order.terminated = true;
                order.cancelEmitted = true;
                preId = order.precomputedClobOrderId;
            }
        }
        if (!shouldCancel) {
            return false;
        }
        activeByClientId.remove(clientOrderId, order);
        if (!preId.isEmpty()) {
            activeByNormClobId.remove(normalizeClobId(preId), order);
        }
        if (emitCancelled) {
            emitReport(order.instanceId, new ExecutionReport(
                    clientOrderId,
                    "",
                    "CANCELLED",
                    BigDecimal.ZERO,
                    BigDecimal.ZERO,
                    nowMs,
                    "Cancelled before CLOB POST dispatch",
                    false
            ), nowMs, -1L);
        }
        return true;
    }

    /**
     * Fails a queued order prior to wire dispatch (e.g. missing token ID or local EIP-712 signing failure).
     *
     * @param instanceId    owning strategy instance identifier
     * @param clientOrderId client order identifier
     * @param errorMessage  rejection message
     * @param nowMs         current timestamp in epoch milliseconds UTC
     * @param elapsedMs     elapsed preparation time in milliseconds
     */
    public void rejectBeforeSend(
            String instanceId,
            String clientOrderId,
            String errorMessage,
            long nowMs,
            long elapsedMs) {
        TrackedClobOrder order = clientOrderId != null ? activeByClientId.remove(clientOrderId) : null;
        if (order != null) {
            String pre;
            synchronized (order) {
                order.postResolved = true;
                order.terminated = true;
                pre = order.precomputedClobOrderId;
            }
            if (!pre.isEmpty()) {
                activeByNormClobId.remove(normalizeClobId(pre), order);
            }
        }
        emitReport(instanceId, new ExecutionReport(
                clientOrderId,
                "",
                "REJECTED",
                BigDecimal.ZERO,
                BigDecimal.ZERO,
                nowMs,
                errorMessage != null ? errorMessage : "Pre-dispatch order error",
                false
        ), nowMs, Math.max(0L, elapsedMs));
    }

    /**
     * Atomically checks for a race cancellation during signing and otherwise publishes {@code precomputedOrderId}
     * so overlapped {@code DELETE} and fast {@code /ws/user} frames can correlate immediately before {@code POST}.
     *
     * @param item  prepared wire submit item carrying {@code precomputedOrderId}
     * @param nowMs current timestamp in epoch milliseconds UTC
     * @return {@code true} if short-circuited as cancelled (caller must NOT send {@code POST}), {@code false} if ready
     */
    public boolean tryShortCircuitOrPublishPrecomputedId(ClobWireSubmitItem item, long nowMs) {
        String cid = item.command().clientOrderId();
        TrackedClobOrder order = activeByClientId.computeIfAbsent(cid, k -> new TrackedClobOrder(
                item.instanceId(), item.command(), item.side(), item.isBuy(),
                item.limitPriceMc(), item.normalizedShares(), item.contextAttachment()));
        String preId = item.precomputedOrderId() != null ? item.precomputedOrderId().trim() : "";
        boolean shouldCancel = false;
        boolean emitCancelled = false;
        synchronized (order) {
            if (order.cancelRequested || order.terminated) {
                order.postResolved = true;
                shouldCancel = true;
                emitCancelled = !order.terminated && !order.cancelEmitted;
                order.terminated = true;
                order.cancelEmitted = true;
            } else {
                if (order.restingCapable && !preId.isEmpty()) {
                    order.precomputedClobOrderId = preId;
                }
                order.effectiveClobId = preId;
                order.contextAttachment = item.contextAttachment();
            }
        }
        if (shouldCancel) {
            activeByClientId.remove(cid, order);
            if (!preId.isEmpty()) {
                activeByNormClobId.remove(normalizeClobId(preId), order);
            }
            if (emitCancelled) {
                emitReport(order.instanceId, new ExecutionReport(
                        cid,
                        "",
                        "CANCELLED",
                        BigDecimal.ZERO,
                        BigDecimal.ZERO,
                        nowMs,
                        "Cancelled before CLOB POST dispatch",
                        false
                ), nowMs, -1L);
            }
            return true;
        }
        if (order.restingCapable && !preId.isEmpty()) {
            activeByNormClobId.put(normalizeClobId(preId), order);
        }
        return false;
    }

    /**
     * Dispatches a single prepared order over {@link ClobWireTransport#submitOrder} and handles completion.
     *
     * @param item prepared wire submit item (after {@link #tryShortCircuitOrPublishPrecomputedId})
     */
    public void dispatchPreparedSubmit(ClobWireSubmitItem item) {
        TrackedClobOrder order = activeByClientId.get(item.command().clientOrderId());
        transport.submitOrder(item, (res, ex, finishMs, rttMs) ->
                handleSubmitCompletion(item, order, res, ex, finishMs, rttMs));
    }

    /**
     * Dispatches a prepared batch of orders over {@link ClobWireTransport#submitOrders} and handles completion.
     *
     * @param items prepared wire submit items (each already published via {@link #tryShortCircuitOrPublishPrecomputedId})
     */
    public void dispatchPreparedBatchSubmit(List<ClobWireSubmitItem> items) {
        if (items == null || items.isEmpty()) {
            return;
        }
        if (items.size() == 1) {
            dispatchPreparedSubmit(items.getFirst());
            return;
        }
        List<TrackedClobOrder> trackedList = new ArrayList<>(items.size());
        for (ClobWireSubmitItem item : items) {
            trackedList.add(activeByClientId.get(item.command().clientOrderId()));
        }
        transport.submitOrders(items, (results, ex, finishMs, rttMs) -> {
            for (int i = 0; i < items.size(); i++) {
                ClobWireOrderResult res = (ex == null && results != null && i < results.size())
                        ? results.get(i)
                        : null;
                handleSubmitCompletion(items.get(i), trackedList.get(i), res, ex, finishMs, rttMs);
            }
        });
    }

    /** Flags a single order as requested for cancellation immediately upon enqueue. */
    public void flagCancelRequested(String clientOrderId) {
        if (clientOrderId == null || clientOrderId.isBlank()) {
            return;
        }
        TrackedClobOrder order = activeByClientId.get(clientOrderId);
        if (order != null) {
            synchronized (order) {
                order.cancelRequested = true;
            }
        }
    }

    /** Flags a batch of orders as requested for cancellation immediately upon enqueue. */
    public void flagCancelBatchRequested(List<String> clientOrderIds) {
        if (clientOrderIds == null) {
            return;
        }
        for (int i = 0, n = clientOrderIds.size(); i < n; i++) {
            flagCancelRequested(clientOrderIds.get(i));
        }
    }

    /** Flags all active orders owned by {@code instanceId} as requested for cancellation. */
    public void flagCancelStrategyRequested(String instanceId) {
        if (instanceId == null) {
            return;
        }
        for (TrackedClobOrder order : activeByClientId.values()) {
            if (instanceId.equals(order.instanceId)) {
                synchronized (order) {
                    order.cancelRequested = true;
                }
            }
        }
    }

    /** Flags all active orders across all instances as requested for cancellation. */
    public void flagCancelAllRequested() {
        for (TrackedClobOrder order : activeByClientId.values()) {
            synchronized (order) {
                order.cancelRequested = true;
            }
        }
    }

    /**
     * Dispatches a single-order cancellation request (handling both overlapped in-flight {@code POST} orders
     * and resting orders).
     *
     * @param instanceId        owning strategy instance identifier
     * @param clientOrderId     client order identifier
     * @param explicitClobId    optional known CLOB order ID ({@code ""} if not yet known)
     * @param requestTsMs       cancellation initiation timestamp in epoch ms UTC
     * @param contextAttachment optional telemetry context attachment
     */
    public void cancelOrder(
            String instanceId,
            String clientOrderId,
            String explicitClobId,
            long requestTsMs,
            Object contextAttachment) {
        if (clientOrderId == null || clientOrderId.isBlank()) {
            return;
        }
        Map<String, TrackedClobOrder> restingTargets = new LinkedHashMap<>(1);
        Map<String, TrackedClobOrder> earlyTargets = new LinkedHashMap<>(1);
        List<String> orderedIds = new ArrayList<>(1);
        claimCancelTarget(clientOrderId, explicitClobId, restingTargets, earlyTargets, orderedIds, null);
        if (orderedIds.isEmpty()) {
            return;
        }
        String wireId = orderedIds.getFirst();
        String normId = normalizeClobId(wireId);
        TrackedClobOrder earlyOrder = earlyTargets.get(normId);
        if (earlyOrder != null) {
            transport.cancelOrder(instanceId, wireId, true, requestTsMs, contextAttachment,
                    (resp, ex, finishMs, rttMs) -> completeEarlyCancelItem(earlyOrder, wireId, resp, ex, finishMs, rttMs));
            return;
        }
        TrackedClobOrder restingOrder = restingTargets.get(normId);
        transport.cancelOrder(instanceId, wireId, false, requestTsMs, contextAttachment,
                (resp, ex, finishMs, rttMs) -> completeRestingCancelItem(
                        instanceId, clientOrderId, restingOrder, wireId, resp, ex, finishMs, rttMs,
                        "Order cancelled on Polymarket CLOB"));
    }

    /**
     * Dispatches an atomic multi-order cancellation batch via {@code DELETE /orders}.
     *
     * @param instanceId        owning strategy instance identifier
     * @param clientOrderIds    aligned client order identifiers
     * @param explicitClobIds   aligned known CLOB order identifiers (nullable)
     * @param requestTsMs       cancellation initiation timestamp in epoch ms UTC
     * @param contextAttachment optional telemetry context attachment
     */
    public void cancelOrdersBatch(
            String instanceId,
            List<String> clientOrderIds,
            List<String> explicitClobIds,
            long requestTsMs,
            Object contextAttachment) {
        if (clientOrderIds == null || clientOrderIds.isEmpty()) {
            return;
        }
        Map<String, TrackedClobOrder> restingTargets = new LinkedHashMap<>(clientOrderIds.size());
        Map<String, TrackedClobOrder> earlyTargets = new LinkedHashMap<>(clientOrderIds.size());
        List<String> batch = new ArrayList<>(clientOrderIds.size());
        Set<String> visitedClientIds = new HashSet<>(clientOrderIds.size());
        for (int i = 0, n = clientOrderIds.size(); i < n; i++) {
            String cid = clientOrderIds.get(i);
            String clob = (explicitClobIds != null && i < explicitClobIds.size()) ? explicitClobIds.get(i) : "";
            claimCancelTarget(cid, clob, restingTargets, earlyTargets, batch, visitedClientIds);
        }
        dispatchClaimedBatchCancel(instanceId, batch, restingTargets, earlyTargets, requestTsMs, contextAttachment,
                "Orders batch-cancelled on Polymarket CLOB");
    }

    /**
     * Dispatches a strategy-wide batch cancellation via {@code DELETE /orders} covering all resting and
     * in-flight orders owned by {@code instanceId} without touching sibling strategies.
     *
     * @param instanceId        owning strategy instance identifier
     * @param clientOrderIds    known open client order identifiers (nullable)
     * @param knownClobOrderIds aligned or extra known CLOB order identifiers (nullable)
     * @param requestTsMs       cancellation initiation timestamp in epoch ms UTC
     * @param contextAttachment optional telemetry context attachment
     */
    public void cancelStrategyOrders(
            String instanceId,
            List<String> clientOrderIds,
            List<String> knownClobOrderIds,
            long requestTsMs,
            Object contextAttachment) {
        Map<String, TrackedClobOrder> restingTargets = new LinkedHashMap<>();
        Map<String, TrackedClobOrder> earlyTargets = new LinkedHashMap<>();
        List<String> batch = new ArrayList<>();
        Set<String> visitedClientIds = new HashSet<>();

        if (clientOrderIds != null) {
            for (int i = 0, n = clientOrderIds.size(); i < n; i++) {
                String cid = clientOrderIds.get(i);
                String explicit = (knownClobOrderIds != null && i < knownClobOrderIds.size())
                        ? knownClobOrderIds.get(i)
                        : "";
                claimCancelTarget(cid, explicit, restingTargets, earlyTargets, batch, visitedClientIds);
            }
        }
        if (knownClobOrderIds != null) {
            for (String clobId : knownClobOrderIds) {
                if (clobId == null || clobId.isBlank()) {
                    continue;
                }
                String trimmed = clobId.trim();
                String norm = normalizeClobId(trimmed);
                if (norm.isEmpty() || earlyTargets.containsKey(norm) || restingTargets.containsKey(norm)) {
                    continue;
                }
                TrackedClobOrder found = activeByNormClobId.get(norm);
                if (found != null) {
                    claimCancelTarget(found.clientOrderId, trimmed,
                            restingTargets, earlyTargets, batch, visitedClientIds);
                } else {
                    restingTargets.put(norm, null);
                    batch.add(trimmed);
                }
            }
        }
        if (instanceId != null) {
            for (TrackedClobOrder order : activeByClientId.values()) {
                if (instanceId.equals(order.instanceId)) {
                    claimCancelTarget(order.clientOrderId, "",
                            restingTargets, earlyTargets, batch, visitedClientIds);
                }
            }
        }
        dispatchClaimedBatchCancel(instanceId, batch, restingTargets, earlyTargets, requestTsMs, contextAttachment,
                "Strategy batch cancelled via DELETE /orders");
    }

    /**
     * Dispatches global {@code DELETE /cancel-all} across all instances, processing explicit {@code canceled}
     * entries and marking remaining active resting orders as {@code AWAITING_WS_RESOLUTION}.
     *
     * @param requestTsMs cancellation initiation timestamp in epoch ms UTC
     */
    public void cancelAllGlobalOrders(long requestTsMs) {
        flagCancelAllRequested();
        transport.cancelAllOrders(requestTsMs, (resp, ex, finishMs, rttMs) -> {
            if (ex != null || resp == null) {
                return;
            }
            for (String canceledId : resp.canceled()) {
                String norm = normalizeClobId(canceledId);
                TrackedClobOrder order = activeByNormClobId.get(norm);
                if (order != null) {
                    finalizeExplicitCancel(order, canceledId, finishMs, rttMs, "Global cancel via DELETE /cancel-all");
                }
            }
            for (TrackedClobOrder order : activeByClientId.values()) {
                String clobId;
                boolean markAmbiguous = false;
                synchronized (order) {
                    clobId = !order.effectiveClobId.isEmpty() ? order.effectiveClobId : order.ackedClobOrderId;
                    if (!order.terminated && order.restingLiveOnClob && !clobId.isEmpty()
                            && !resp.isExplicitlyCanceled(clobId) && !order.awaitingWsResolution) {
                        order.awaitingWsResolution = true;
                        order.awaitingWsSinceMs = finishMs;
                        markAmbiguous = true;
                    }
                }
                if (markAmbiguous) {
                    ambiguousCancelCount.incrementAndGet();
                }
            }
        });
    }

    /**
     * Reconciles an incoming {@code /ws/user} trade execution event (both in {@code LIVE} and from
     * {@code SimulatedClobExecutionEngine}'s simulated {@code /ws/user} feed in {@code PAPER} and {@code BACKTEST}).
     *
     * @param event canonical user trade event
     * @return {@code true} when handled as a tracked maker fill, duplicate, or revert; {@code false} for taker or
     *         untracked external trades so live wallet guards can apply cash reconciliation
     */
    public boolean onUserTradeEvent(ClobWireUserTradeEvent event) {
        if (event == null) {
            return true;
        }
        String rawOrderId = event.orderId() != null ? event.orderId().trim() : "";
        String normOrderId = normalizeClobId(rawOrderId);
        if (!event.isMaker()) {
            return false;
        }

        String status = event.status() != null ? event.status().trim() : "";
        String tradeId = event.tradeId() != null ? event.tradeId().trim() : "";
        String dedupKey = (!tradeId.isEmpty() ? tradeId : (event.sizeShares() + "@" + event.price())) + ":" + normOrderId;

        if ("FAILED".equalsIgnoreCase(status)) {
            AppliedMakerFill reverted = appliedMakerFills.remove(dedupKey);
            if (reverted != null) {
                TrackedClobOrder order = findActiveOrRetainedByNormClobId(normOrderId);
                if (order != null) {
                    synchronized (order) {
                        order.appliedMakerShares = Math.max(0.0, order.appliedMakerShares - reverted.shares());
                    }
                }
                long ts = event.timestampMs() > 0L ? event.timestampMs() : System.currentTimeMillis();
                emitReport(reverted.instanceId(), new ExecutionReport(
                        reverted.clientOrderId(),
                        reverted.clobOrderId(),
                        "MAKER_FILL_REVERTED",
                        BigDecimal.valueOf(reverted.price()),
                        BigDecimal.valueOf(reverted.shares()),
                        ts,
                        "Maker fill reverted on-chain via /ws/user (FAILED)",
                        true
                ), ts, -1L);
                return true;
            }
            return false;
        }

        if ("RETRYING".equalsIgnoreCase(status)) {
            return !normOrderId.isEmpty() && findActiveOrRetainedByNormClobId(normOrderId) != null;
        }

        double size = event.sizeShares();
        double price = event.price();
        if (appliedMakerFills.containsKey(dedupKey)) {
            return true;
        }
        if (size <= EPS || price <= 0.0) {
            return true;
        }

        TrackedClobOrder order = !normOrderId.isEmpty() ? findActiveOrRetainedByNormClobId(normOrderId) : null;
        if (order == null) {
            return false;
        }

        double netEmitShares;
        boolean nowFullyFilled = false;
        synchronized (order) {
            if (appliedMakerFills.containsKey(dedupKey)) {
                return true;
            }
            double absorbed = Math.min(size, order.fallbackSynthesizedShares);
            order.fallbackSynthesizedShares = Math.max(0.0, order.fallbackSynthesizedShares - absorbed);
            double remainingEventShares = Math.max(0.0, size - absorbed);
            double headroom = Math.max(0.0, order.originalShares - order.appliedMakerShares);
            netEmitShares = Math.min(remainingEventShares, headroom);
            order.appliedMakerShares += netEmitShares;
            appliedMakerFills.put(dedupKey, new AppliedMakerFill(
                    order.instanceId, order.clientOrderId, rawOrderId, absorbed + netEmitShares, price));
            if (order.appliedMakerShares + EPS >= order.originalShares) {
                nowFullyFilled = true;
                order.terminated = true;
                order.awaitingWsResolution = false;
            }
        }

        if (nowFullyFilled) {
            retireToRetained(order, rawOrderId);
        }
        if (netEmitShares > EPS) {
            long ts = event.timestampMs() > 0L ? event.timestampMs() : System.currentTimeMillis();
            emitReport(order.instanceId, new ExecutionReport(
                    order.clientOrderId,
                    rawOrderId,
                    nowFullyFilled ? "FILLED" : "PARTIALLY_FILLED",
                    BigDecimal.valueOf(price),
                    BigDecimal.valueOf(netEmitShares),
                    ts,
                    "Maker fill via /ws/user (" + status + ")",
                    true
            ), ts, event.wsExtraLagMs());
        }
        return true;
    }

    /**
     * Reconciles an incoming {@code /ws/user} order lifecycle event ({@code PLACEMENT}, {@code UPDATE},
     * {@code CANCELLATION}).
     *
     * @param event canonical user order event
     */
    public void onUserOrderEvent(ClobWireUserOrderEvent event) {
        if (event == null || !event.isCancellation()) {
            return;
        }
        String rawId = event.orderId() != null ? event.orderId().trim() : "";
        String normId = normalizeClobId(rawId);
        if (normId.isEmpty()) {
            return;
        }
        TrackedClobOrder order = activeByNormClobId.get(normId);
        if (order == null) {
            return;
        }
        long ts = event.timestampMs() > 0L ? event.timestampMs() : System.currentTimeMillis();
        finalizeExplicitCancel(order, rawId, ts, -1L, "Order cancelled via /ws/user");
    }

    /**
     * Queries {@code GET /data/order/{id}} for any order stuck in {@code AWAITING_WS_RESOLUTION} beyond
     * {@code wsResolutionGraceMs} (or immediately when {@code forceImmediate == true}, e.g. after a
     * {@code /ws/user} WebSocket reconnect).
     *
     * @param nowMs          current timestamp in epoch milliseconds UTC
     * @param forceImmediate {@code true} to query immediately without waiting for {@code wsResolutionGraceMs}
     */
    public void sweepExpiredAmbiguousCancels(long nowMs, boolean forceImmediate) {
        for (TrackedClobOrder order : activeByClientId.values()) {
            String queryClobId = "";
            synchronized (order) {
                if (!order.terminated
                        && order.awaitingWsResolution
                        && !order.orderQueryInFlight
                        && (forceImmediate || (nowMs - order.awaitingWsSinceMs) >= wsResolutionGraceMs)) {
                    queryClobId = !order.effectiveClobId.isEmpty() ? order.effectiveClobId : order.ackedClobOrderId;
                    if (!queryClobId.isEmpty()) {
                        order.orderQueryInFlight = true;
                    }
                }
            }
            if (!queryClobId.isEmpty()) {
                final String targetClobId = queryClobId;
                transport.queryOrderState(order.instanceId, targetClobId, nowMs,
                        (stateOpt, ex) -> handleFallbackOrderState(order, targetClobId, nowMs, stateOpt, ex));
            }
        }
    }

    /** Convenience overload checking expired {@code AWAITING_WS_RESOLUTION} orders against {@code wsResolutionGraceMs}. */
    public void sweepExpiredAmbiguousCancels(long nowMs) {
        sweepExpiredAmbiguousCancels(nowMs, false);
    }

    /**
     * Resolves the owning {@link ClobOrderOwner} for an active or recently closed CLOB order ID (case-insensitive).
     *
     * @param clobOrderId Polymarket CLOB order identifier
     * @return owning {@link ClobOrderOwner} or {@code null} if unknown
     */
    public ClobOrderOwner resolveOwner(String clobOrderId) {
        String norm = normalizeClobId(clobOrderId);
        if (norm.isEmpty()) {
            return null;
        }
        TrackedClobOrder order = findActiveOrRetainedByNormClobId(norm);
        return order != null ? new ClobOrderOwner(order.instanceId, order.clientOrderId) : null;
    }

    /**
     * Resolves the owning {@link ClobOrderOwner} strictly for a currently active (non-terminated) CLOB order ID.
     *
     * @param clobOrderId Polymarket CLOB order identifier
     * @return active owning {@link ClobOrderOwner} or {@code null} if already terminated or unknown
     */
    public ClobOrderOwner resolveActiveOwner(String clobOrderId) {
        String norm = normalizeClobId(clobOrderId);
        if (norm.isEmpty()) {
            return null;
        }
        TrackedClobOrder order = activeByNormClobId.get(norm);
        return (order != null && !order.terminated)
                ? new ClobOrderOwner(order.instanceId, order.clientOrderId)
                : null;
    }

    /** Returns the cumulative count of ambiguous {@code DELETE} responses deferred to {@code /ws/user} resolution. */
    public long getAmbiguousCancelCount() {
        return ambiguousCancelCount.get();
    }

    /** Returns the cumulative count of ambiguous cancels resolved via {@code GET /data/order/{id}} grace fallback. */
    public long getRestFallbackResolvedCount() {
        return restFallbackResolvedCount.get();
    }

    /**
     * Marks an active order as terminally closed and retires it into the bounded post-terminal lookup table
     * so late {@code /ws/user} partial fills or {@code FAILED} reverts remain routable.
     *
     * @param clientOrderId strategy client order ID
     * @param clobOrderId   Polymarket CLOB order ID
     */
    public void markOrderTerminated(String clientOrderId, String clobOrderId) {
        TrackedClobOrder order = clientOrderId != null ? activeByClientId.get(clientOrderId) : null;
        if (order == null && clobOrderId != null && !clobOrderId.isBlank()) {
            order = activeByNormClobId.get(normalizeClobId(clobOrderId));
        }
        if (order != null) {
            synchronized (order) {
                order.terminated = true;
                order.awaitingWsResolution = false;
            }
            retireToRetained(order, clobOrderId != null ? clobOrderId : "");
        }
    }

    /** Clears all active and retained order state (used on full engine reset or candle-isolated simulator reset). */
    public void clearAll() {
        activeByClientId.clear();
        activeByNormClobId.clear();
        backstopInFlightClientIds.clear();
        retainedByNormClobId.clear();
        appliedMakerFills.clear();
    }

    /**
     * Retires all currently active orders into {@code retainedByNormClobId} without clearing post-cancel /
     * post-expiry owner lookup (used on candle rollover so late cross-candle {@code /ws/user} fills remain routable).
     */
    public void retireActiveOrdersOnRollover() {
        for (TrackedClobOrder order : activeByClientId.values()) {
            String clobId;
            synchronized (order) {
                order.terminated = true;
                order.awaitingWsResolution = false;
                clobId = !order.effectiveClobId.isEmpty() ? order.effectiveClobId : order.precomputedClobOrderId;
            }
            retireToRetained(order, clobId);
        }
        backstopInFlightClientIds.clear();
    }

    // -------------------------------------------------------------------------
    // Internal Protocol Transitions
    // -------------------------------------------------------------------------

    private void handleSubmitCompletion(
            ClobWireSubmitItem item,
            TrackedClobOrder order,
            ClobWireOrderResult result,
            Throwable ex,
            long finishMs,
            long rttMs) {
        OrderCommand command = item.command();
        String cid = command.clientOrderId();
        String preId = item.precomputedOrderId() != null ? item.precomputedOrderId().trim() : "";
        String respId = (result != null && result.orderId() != null) ? result.orderId().trim() : "";
        String effectiveClobId = !respId.isEmpty() ? respId : preId;

        if (ex != null || result == null || !result.success()) {
            boolean alreadyTerminated = false;
            boolean deferredEarlyCancel = false;
            boolean preCanceledTombstone = false;
            String earlyClobId = "";
            long earlyFinishMs = finishMs;
            long earlyRttMs = rttMs;
            if (order != null) {
                synchronized (order) {
                    order.postResolved = true;
                    alreadyTerminated = order.terminated;
                    if (!alreadyTerminated && order.earlyCancelConfirmed) {
                        deferredEarlyCancel = true;
                        order.terminated = true;
                        order.cancelEmitted = true;
                        earlyClobId = !order.earlyCancelClobId.isEmpty() ? order.earlyCancelClobId : effectiveClobId;
                        earlyFinishMs = Math.max(finishMs, order.earlyCancelFinishMs);
                        earlyRttMs = order.earlyCancelRttMs;
                    } else if (!alreadyTerminated
                            && ex == null
                            && result != null
                            && result.isAlreadyCanceledRejection()
                            && (order.cancelRequested || order.earlyCancelDispatched)) {
                        preCanceledTombstone = true;
                        order.terminated = true;
                        order.cancelEmitted = true;
                    } else {
                        order.terminated = true;
                    }
                }
                retireToRetained(order, effectiveClobId);
            }
            if (alreadyTerminated) {
                return;
            }
            if (deferredEarlyCancel) {
                emitReport(item.instanceId(), new ExecutionReport(
                        cid,
                        earlyClobId,
                        "CANCELLED",
                        BigDecimal.ZERO,
                        BigDecimal.ZERO,
                        earlyFinishMs,
                        "In-flight order cancelled via overlapped DELETE on Polymarket CLOB",
                        false
                ), earlyFinishMs, earlyRttMs);
                return;
            }
            if (preCanceledTombstone) {
                emitReport(item.instanceId(), new ExecutionReport(
                        cid,
                        effectiveClobId,
                        "CANCELLED",
                        BigDecimal.ZERO,
                        BigDecimal.ZERO,
                        finishMs,
                        "In-flight order pre-cancelled via tombstone on Polymarket CLOB",
                        false
                ), finishMs, rttMs);
                return;
            }
            String err;
            if (ex != null || result == null) {
                err = (ex != null && ex.getMessage() != null) ? ex.getMessage() : "CLOB REST failure";
            } else {
                err = (result.errorMsg() != null && !result.errorMsg().isBlank())
                        ? result.errorMsg()
                        : ("Order status: " + result.status());
            }
            emitReport(item.instanceId(), new ExecutionReport(
                    cid,
                    ex != null || result == null ? "" : respId,
                    "REJECTED",
                    BigDecimal.ZERO,
                    BigDecimal.ZERO,
                    finishMs,
                    err,
                    false
            ), finishMs, rttMs);
            return;
        }

        String normPre = normalizeClobId(preId);
        String normResp = normalizeClobId(respId);
        if (!normPre.isEmpty() && !normResp.isEmpty() && !normPre.equals(normResp) && order != null) {
            activeByNormClobId.remove(normPre, order);
            activeByNormClobId.put(normResp, order);
        } else if (!normResp.isEmpty() && order != null) {
            activeByNormClobId.put(normResp, order);
        }

        String respStatus = result.status() != null ? result.status().trim() : "";
        double actualShares = result.filledShares();
        boolean isLiveResting = "live".equalsIgnoreCase(respStatus)
                || "delayed".equalsIgnoreCase(respStatus)
                || (command.orderType().isRestingCapable() && !effectiveClobId.isEmpty());
        double filledShares = actualShares > 0.0
                ? (item.isBuy() ? actualShares : Math.min(item.normalizedShares(), actualShares))
                : 0.0;
        boolean partialWithRest = actualShares > 0.0
                && isLiveResting
                && !effectiveClobId.isEmpty()
                && (filledShares + EPS < item.normalizedShares());
        boolean restsOnBook = actualShares > 0.0 ? partialWithRest : (isLiveResting && !effectiveClobId.isEmpty());

        boolean alreadyTerminated = false;
        boolean deferredEarlyCancel = false;
        String earlyClobId = "";
        long earlyFinishMs = finishMs;
        long earlyRttMs = rttMs;
        boolean triggerBackstopCancel = false;
        if (order != null) {
            synchronized (order) {
                order.postResolved = true;
                if (!respId.isEmpty()) {
                    order.ackedClobOrderId = respId;
                }
                order.effectiveClobId = effectiveClobId;
                if (filledShares > 0.0) {
                    order.appliedMakerShares = Math.min(order.originalShares, order.appliedMakerShares + filledShares);
                }
                alreadyTerminated = order.terminated;
                if (!alreadyTerminated && order.earlyCancelConfirmed) {
                    deferredEarlyCancel = true;
                    order.terminated = true;
                    order.cancelEmitted = true;
                    earlyClobId = !order.earlyCancelClobId.isEmpty() ? order.earlyCancelClobId : effectiveClobId;
                    earlyFinishMs = Math.max(finishMs, order.earlyCancelFinishMs);
                    earlyRttMs = order.earlyCancelRttMs;
                } else if (!alreadyTerminated && restsOnBook) {
                    order.restingLiveOnClob = true;
                    if (!order.earlyCancelInFlight && order.cancelRequested && !order.backstopCancelDispatched) {
                        order.backstopCancelDispatched = true;
                        triggerBackstopCancel = true;
                    }
                } else if (!alreadyTerminated && !restsOnBook) {
                    order.terminated = true;
                }
            }
        }

        boolean backstopClaimed = triggerBackstopCancel && tryClaimBackstop(cid);
        if (alreadyTerminated) {
            if (order != null) {
                retireToRetained(order, effectiveClobId);
            }
            return;
        }

        if (actualShares > 0.0) {
            int avgMc = result.avgPriceMc();
            double fillPrice = avgMc > 0 ? (avgMc / 1_000.0) : (item.limitPriceMc() / 1_000.0);
            double feeUsd = PolymarketFeeSchedule.computeFeeUsd(
                    filledShares, fillPrice, PolymarketFeeSchedule.CURRENT_TAKER_FEE_RATE);
            double signedDeltaUsd = item.isBuy()
                    ? -(filledShares * fillPrice + feeUsd)
                    : (filledShares * fillPrice - feeUsd);
            if (localFillListener != null) {
                localFillListener.accept(new ClobLocalRestFill(
                        effectiveClobId, item.instanceId(), item.isBuy(),
                        filledShares, fillPrice, signedDeltaUsd, finishMs));
            }
            if (!partialWithRest || deferredEarlyCancel) {
                if (order != null) {
                    retireToRetained(order, effectiveClobId);
                }
            }
            emitReport(item.instanceId(), new ExecutionReport(
                    cid,
                    effectiveClobId,
                    partialWithRest ? "PARTIALLY_FILLED" : "FILLED",
                    BigDecimal.valueOf(fillPrice),
                    BigDecimal.valueOf(filledShares),
                    finishMs,
                    partialWithRest ? "Partial taker match, remainder resting" : "Matched on Polymarket CLOB",
                    false
            ), finishMs, rttMs);

            if (partialWithRest && deferredEarlyCancel) {
                emitReport(item.instanceId(), new ExecutionReport(
                        cid,
                        earlyClobId,
                        "CANCELLED",
                        BigDecimal.ZERO,
                        BigDecimal.ZERO,
                        earlyFinishMs,
                        "In-flight order cancelled via overlapped DELETE on Polymarket CLOB",
                        false
                ), earlyFinishMs, earlyRttMs);
            } else if (backstopClaimed && order != null) {
                dispatchClaimedBackstopCancel(order, effectiveClobId, finishMs);
            }
            return;
        }

        if (deferredEarlyCancel) {
            if (order != null) {
                retireToRetained(order, effectiveClobId);
            }
            emitReport(item.instanceId(), new ExecutionReport(
                    cid,
                    earlyClobId,
                    "CANCELLED",
                    BigDecimal.ZERO,
                    BigDecimal.ZERO,
                    earlyFinishMs,
                    "In-flight order cancelled via overlapped DELETE on Polymarket CLOB",
                    false
            ), earlyFinishMs, earlyRttMs);
            return;
        }

        if (restsOnBook) {
            emitReport(item.instanceId(), new ExecutionReport(
                    cid,
                    effectiveClobId,
                    "NEW",
                    BigDecimal.ZERO,
                    BigDecimal.ZERO,
                    finishMs,
                    "Maker order resting on Polymarket CLOB (status=" + respStatus + ")",
                    false
            ), finishMs, rttMs);
            if (backstopClaimed && order != null) {
                dispatchClaimedBackstopCancel(order, effectiveClobId, finishMs);
            }
            return;
        }

        if (order != null) {
            retireToRetained(order, effectiveClobId);
        }
        String err = (result.errorMsg() != null && !result.errorMsg().isBlank())
                ? result.errorMsg()
                : ("Order status: " + result.status());
        emitReport(item.instanceId(), new ExecutionReport(
                cid,
                respId,
                "REJECTED",
                BigDecimal.ZERO,
                BigDecimal.ZERO,
                finishMs,
                err,
                false
        ), finishMs, rttMs);
    }

    private void claimCancelTarget(
            String clientId,
            String explicitClobId,
            Map<String, TrackedClobOrder> restingTargets,
            Map<String, TrackedClobOrder> earlyTargets,
            List<String> orderedIds,
            Set<String> visitedClientIds) {
        if (clientId == null || clientId.isBlank()) {
            return;
        }
        if (visitedClientIds != null && !visitedClientIds.add(clientId)) {
            return;
        }
        if (backstopInFlightClientIds.contains(clientId)) {
            return;
        }
        TrackedClobOrder order = activeByClientId.get(clientId);
        if (order != null) {
            String earlyClobId = "";
            String restingClobId = "";
            synchronized (order) {
                order.cancelRequested = true;
                if (order.terminated
                        || order.earlyCancelConfirmed
                        || order.backstopCancelDispatched
                        || order.awaitingWsResolution) {
                    return;
                }
                if (!order.postResolved) {
                    if (!order.precomputedClobOrderId.isEmpty() && !order.earlyCancelDispatched) {
                        order.earlyCancelDispatched = true;
                        order.earlyCancelInFlight = true;
                        earlyClobId = order.precomputedClobOrderId;
                    } else {
                        return;
                    }
                } else if (order.restingLiveOnClob && !order.earlyCancelInFlight) {
                    restingClobId = !order.effectiveClobId.isEmpty()
                            ? order.effectiveClobId
                            : (explicitClobId != null ? explicitClobId.trim() : "");
                } else {
                    return;
                }
            }
            if (!earlyClobId.isEmpty()) {
                String trimmed = earlyClobId.trim();
                String norm = normalizeClobId(trimmed);
                if (!norm.isEmpty()
                        && !restingTargets.containsKey(norm)
                        && earlyTargets.putIfAbsent(norm, order) == null) {
                    orderedIds.add(trimmed);
                }
                return;
            }
            if (!restingClobId.isEmpty()) {
                String trimmed = restingClobId.trim();
                String norm = normalizeClobId(trimmed);
                if (!norm.isEmpty()
                        && !earlyTargets.containsKey(norm)
                        && restingTargets.putIfAbsent(norm, order) == null) {
                    orderedIds.add(trimmed);
                }
            }
            return;
        }

        if (explicitClobId != null && !explicitClobId.isBlank()) {
            String trimmed = explicitClobId.trim();
            String norm = normalizeClobId(trimmed);
            TrackedClobOrder byClob = activeByNormClobId.get(norm);
            if (byClob != null) {
                claimCancelTarget(byClob.clientOrderId, trimmed,
                        restingTargets, earlyTargets, orderedIds, visitedClientIds);
            }
        }
    }

    private void dispatchClaimedBatchCancel(
            String instanceId,
            List<String> batch,
            Map<String, TrackedClobOrder> restingTargets,
            Map<String, TrackedClobOrder> earlyTargets,
            long requestTsMs,
            Object contextAttachment,
            String cancelSuccessMessage) {
        if (batch.isEmpty()) {
            return;
        }
        transport.cancelOrders(
                instanceId,
                batch,
                id -> earlyTargets.containsKey(normalizeClobId(id)),
                requestTsMs,
                contextAttachment,
                (resp, ex, finishMs, rttMs) -> {
                    for (String reqClobId : batch) {
                        String normReq = normalizeClobId(reqClobId);
                        TrackedClobOrder earlyOrder = earlyTargets.get(normReq);
                        if (earlyOrder != null) {
                            completeEarlyCancelItem(earlyOrder, reqClobId, resp, ex, finishMs, rttMs);
                            continue;
                        }
                        TrackedClobOrder restingOrder = restingTargets.get(normReq);
                        if (restingOrder == null) {
                            restingOrder = activeByNormClobId.get(normReq);
                        }
                        String cid = restingOrder != null ? restingOrder.clientOrderId : null;
                        String ownerInst = restingOrder != null ? restingOrder.instanceId : instanceId;
                        completeRestingCancelItem(
                                ownerInst, cid, restingOrder, reqClobId, resp, ex, finishMs, rttMs,
                                cancelSuccessMessage);
                    }
                });
    }

    private void completeEarlyCancelItem(
            TrackedClobOrder order,
            String reqClobId,
            ClobWireCancelResult resp,
            Throwable ex,
            long finishMs,
            long rttMs) {
        boolean confirmedCanceled = ex == null && resp != null && resp.isExplicitlyCanceled(reqClobId);
        if (confirmedCanceled) {
            boolean shouldEmitNow = false;
            synchronized (order) {
                order.earlyCancelInFlight = false;
                if (!order.terminated && !order.earlyCancelConfirmed) {
                    if (order.postOnly || order.postResolved) {
                        order.terminated = true;
                        order.cancelEmitted = true;
                        shouldEmitNow = true;
                    } else {
                        order.earlyCancelConfirmed = true;
                        order.earlyCancelClobId = reqClobId;
                        order.earlyCancelFinishMs = finishMs;
                        order.earlyCancelRttMs = rttMs;
                    }
                }
            }
            if (shouldEmitNow) {
                retireToRetained(order, reqClobId);
                emitReport(order.instanceId, new ExecutionReport(
                        order.clientOrderId,
                        reqClobId,
                        "CANCELLED",
                        BigDecimal.ZERO,
                        BigDecimal.ZERO,
                        finishMs,
                        "In-flight order cancelled via overlapped DELETE on Polymarket CLOB",
                        false
                ), finishMs, rttMs);
            }
            return;
        }

        boolean triggerBackstop = false;
        String backstopClobId = "";
        synchronized (order) {
            order.earlyCancelInFlight = false;
            if (order.postResolved
                    && !order.terminated
                    && !order.earlyCancelConfirmed
                    && order.restingLiveOnClob
                    && !order.backstopCancelDispatched) {
                order.backstopCancelDispatched = true;
                triggerBackstop = true;
                backstopClobId = !order.effectiveClobId.isEmpty() ? order.effectiveClobId : reqClobId;
            }
        }
        if (triggerBackstop && !backstopClobId.isEmpty() && tryClaimBackstop(order.clientOrderId)) {
            dispatchClaimedBackstopCancel(order, backstopClobId, finishMs);
        }
    }

    private void dispatchClaimedBackstopCancel(TrackedClobOrder order, String clobOrderId, long requestTsMs) {
        String cid = order.clientOrderId;
        try {
            transport.cancelOrder(order.instanceId, clobOrderId, false, requestTsMs, order.contextAttachment,
                    (resp, ex, finishMs, rttMs) -> {
                        backstopInFlightClientIds.remove(cid);
                        completeRestingCancelItem(
                                order.instanceId, cid, order, clobOrderId, resp, ex, finishMs, rttMs,
                                "Auto-cancelled in-flight order on Polymarket CLOB");
                    });
        } catch (RuntimeException dispatchEx) {
            backstopInFlightClientIds.remove(cid);
            throw dispatchEx;
        }
    }

    private void completeRestingCancelItem(
            String instanceId,
            String clientOrderId,
            TrackedClobOrder order,
            String reqClobId,
            ClobWireCancelResult resp,
            Throwable ex,
            long finishMs,
            long rttMs,
            String cancelSuccessMessage) {
        if (ex != null || resp == null) {
            boolean shouldEmitReject = true;
            if (order != null) {
                synchronized (order) {
                    order.backstopCancelDispatched = false;
                    shouldEmitReject = !order.terminated;
                }
            }
            if (clientOrderId != null && shouldEmitReject) {
                String msg = (ex != null && ex.getMessage() != null) ? ex.getMessage() : "Cancel transport error";
                emitReport(instanceId, new ExecutionReport(
                        clientOrderId,
                        reqClobId,
                        "CANCEL_REJECTED",
                        BigDecimal.ZERO,
                        BigDecimal.ZERO,
                        finishMs,
                        msg,
                        false
                ), finishMs, rttMs);
            }
            return;
        }

        if (resp.isExplicitlyCanceled(reqClobId)) {
            if (order != null) {
                finalizeExplicitCancel(order, reqClobId, finishMs, rttMs, cancelSuccessMessage);
            } else if (clientOrderId != null) {
                emitReport(instanceId, new ExecutionReport(
                        clientOrderId,
                        reqClobId,
                        "CANCELLED",
                        BigDecimal.ZERO,
                        BigDecimal.ZERO,
                        finishMs,
                        cancelSuccessMessage,
                        false
                ), finishMs, rttMs);
            }
            return;
        }

        // Ambiguous gone-from-book ("already canceled or matched", "order can't be found", or omitted reason "{}"):
        // NEVER emit premature CANCELLED or CANCEL_REJECTED — hold in AWAITING_WS_RESOLUTION until /ws/user
        // delivers TRADE or CANCELLATION (or 2,000ms GET /data/order/{id} authoritative fallback fires).
        if (resp.isAlreadyGoneFromBook(reqClobId) || resp.notCanceledReason(reqClobId) == null) {
            if (order != null) {
                boolean marked = false;
                synchronized (order) {
                    if (!order.terminated && !order.awaitingWsResolution) {
                        order.awaitingWsResolution = true;
                        order.awaitingWsSinceMs = finishMs;
                        marked = true;
                    }
                }
                if (marked) {
                    ambiguousCancelCount.incrementAndGet();
                }
            }
            return;
        }

        // Explicit transient server/rate-limit rejection while order may still rest on the book -> retry!
        boolean shouldEmitReject = true;
        if (order != null) {
            synchronized (order) {
                order.backstopCancelDispatched = false;
                shouldEmitReject = !order.terminated;
            }
        }
        if (clientOrderId != null && shouldEmitReject) {
            String reason = resp.notCanceledReason(reqClobId);
            emitReport(instanceId, new ExecutionReport(
                    clientOrderId,
                    reqClobId,
                    "CANCEL_REJECTED",
                    BigDecimal.ZERO,
                    BigDecimal.ZERO,
                    finishMs,
                    reason != null ? reason : "Cancel rejected",
                    false
            ), finishMs, rttMs);
        }
    }

    private void finalizeExplicitCancel(
            TrackedClobOrder order,
            String clobId,
            long finishMs,
            long rttMs,
            String message) {
        boolean shouldEmit = false;
        synchronized (order) {
            if (!order.terminated && !order.cancelEmitted) {
                order.terminated = true;
                order.cancelEmitted = true;
                order.awaitingWsResolution = false;
                shouldEmit = true;
            }
        }
        retireToRetained(order, clobId);
        if (shouldEmit) {
            emitReport(order.instanceId, new ExecutionReport(
                    order.clientOrderId,
                    clobId,
                    "CANCELLED",
                    BigDecimal.ZERO,
                    BigDecimal.ZERO,
                    finishMs,
                    message,
                    false
            ), finishMs, rttMs);
        }
    }

    private void handleFallbackOrderState(
            TrackedClobOrder order,
            String clobOrderId,
            long finishMs,
            java.util.Optional<ClobWireOrderState> stateOpt,
            Throwable ex) {
        if (ex != null) {
            synchronized (order) {
                order.orderQueryInFlight = false;
            }
            return;
        }

        if (stateOpt == null || stateOpt.isEmpty()) {
            restFallbackResolvedCount.incrementAndGet();
            finalizeExplicitCancel(
                    order, clobOrderId, finishMs, -1L, "Ambiguous cancel resolved as absent via GET /data/order");
            return;
        }

        ClobWireOrderState st = stateOpt.get();
        String status = st.status() != null ? st.status().trim() : "";
        double matchedOnServer = Math.max(0.0, st.sizeMatchedShares());
        double fillPrice = st.price() > 0.0 ? st.price() : (order.limitPriceMc / 1_000.0);

        double synthDelta = 0.0;
        boolean nowFullyFilled = false;
        boolean stillLiveOnServer = false;
        boolean emitRemainderCancelled = false;

        synchronized (order) {
            order.orderQueryInFlight = false;
            if (order.terminated) {
                return;
            }
            if (matchedOnServer > order.appliedMakerShares + EPS) {
                double headroom = Math.max(0.0, order.originalShares - order.appliedMakerShares);
                synthDelta = Math.min(matchedOnServer - order.appliedMakerShares, headroom);
                order.appliedMakerShares += synthDelta;
                order.fallbackSynthesizedShares += synthDelta;
            }
            if (order.appliedMakerShares + EPS >= order.originalShares) {
                nowFullyFilled = true;
                order.terminated = true;
                order.awaitingWsResolution = false;
            } else if ("LIVE".equalsIgnoreCase(status) || "DELAYED".equalsIgnoreCase(status)) {
                stillLiveOnServer = true;
                order.awaitingWsResolution = false;
                order.backstopCancelDispatched = false;
            } else {
                order.terminated = true;
                order.cancelEmitted = true;
                order.awaitingWsResolution = false;
                emitRemainderCancelled = true;
            }
        }

        restFallbackResolvedCount.incrementAndGet();
        if (nowFullyFilled || emitRemainderCancelled) {
            retireToRetained(order, clobOrderId);
        }
        if (synthDelta > EPS) {
            emitReport(order.instanceId, new ExecutionReport(
                    order.clientOrderId,
                    clobOrderId,
                    nowFullyFilled ? "FILLED" : "PARTIALLY_FILLED",
                    BigDecimal.valueOf(fillPrice),
                    BigDecimal.valueOf(synthDelta),
                    finishMs,
                    "Maker fill recovered via GET /data/order fallback",
                    true
            ), finishMs, -1L);
        }
        if (stillLiveOnServer) {
            emitReport(order.instanceId, new ExecutionReport(
                    order.clientOrderId,
                    clobOrderId,
                    "CANCEL_REJECTED",
                    BigDecimal.ZERO,
                    BigDecimal.ZERO,
                    finishMs,
                    "Order still LIVE on GET /data/order fallback; retry cancel",
                    false
            ), finishMs, -1L);
        } else if (emitRemainderCancelled) {
            emitReport(order.instanceId, new ExecutionReport(
                    order.clientOrderId,
                    clobOrderId,
                    "CANCELLED",
                    BigDecimal.ZERO,
                    BigDecimal.ZERO,
                    finishMs,
                    "Ambiguous cancel confirmed via GET /data/order fallback",
                    false
            ), finishMs, -1L);
        }
    }

    private boolean tryClaimBackstop(String clientOrderId) {
        return clientOrderId == null || clientOrderId.isBlank() || backstopInFlightClientIds.add(clientOrderId);
    }

    private TrackedClobOrder findActiveOrRetainedByNormClobId(String normClobId) {
        TrackedClobOrder active = activeByNormClobId.get(normClobId);
        if (active != null) {
            return active;
        }
        return retainedByNormClobId.get(normClobId);
    }

    private void retireToRetained(TrackedClobOrder order, String clobId) {
        backstopInFlightClientIds.remove(order.clientOrderId);
        activeByClientId.remove(order.clientOrderId, order);
        String pre;
        String ack;
        String eff;
        synchronized (order) {
            pre = order.precomputedClobOrderId;
            ack = order.ackedClobOrderId;
            eff = order.effectiveClobId;
        }
        retainAndRemoveActiveClobId(pre, order);
        retainAndRemoveActiveClobId(ack, order);
        retainAndRemoveActiveClobId(eff, order);
        retainAndRemoveActiveClobId(clobId, order);
    }

    private void retainAndRemoveActiveClobId(String rawId, TrackedClobOrder order) {
        String norm = normalizeClobId(rawId);
        if (!norm.isEmpty()) {
            retainedByNormClobId.put(norm, order);
            activeByNormClobId.remove(norm, order);
        }
    }

    private void emitReport(String instanceId, ExecutionReport report, long tsMs, long rttMs) {
        reportSink.onReport(instanceId, report, tsMs, rttMs);
    }
}
