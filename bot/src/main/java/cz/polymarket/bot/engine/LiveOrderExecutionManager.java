package cz.polymarket.bot.engine;

import cz.polymarket.bot.connector.os.LinuxCpuAffinity;
import cz.polymarket.bot.connector.polymarket.auth.PolymarketCredentials;
import cz.polymarket.bot.connector.polymarket.clob.ClobCancelResponse;
import cz.polymarket.bot.connector.polymarket.clob.ClobOpenOrder;
import cz.polymarket.bot.connector.polymarket.clob.ClobOrderEnvelope;
import cz.polymarket.bot.connector.polymarket.clob.ClobOrderResponse;
import cz.polymarket.bot.connector.polymarket.clob.PolymarketClobRestClient;
import cz.polymarket.bot.connector.polymarket.clob.PolymarketEip712Signer;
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
import cz.polymarket.bot.monitoring.OrderLatencyCategory;
import cz.polymarket.bot.monitoring.OrderLatencySample;
import cz.polymarket.bot.monitoring.OrderLatencySource;
import cz.polymarket.bot.monitoring.OrderLatencyTracker;
import cz.polymarket.bot.strategy.ExecutionReport;
import cz.polymarket.bot.strategy.OrderCommand;
import cz.polymarket.bot.strategy.TradeDirection;
import io.quarkus.logging.Log;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Non-blocking HTTP/2 asynchronous live order dispatcher pinned to {@code CPU #3} ({@code order-execution-io-worker}).
 * <p>
 * Performs EIP-712 order signing and {@link OrderLatencyTracker} timing on {@code CPU #3} while delegating 100% of
 * client-side Polymarket CLOB order lifecycle state, overlapped cancellation races, {@code AWAITING_WS_RESOLUTION}
 * handling, {@code 2,000 ms} {@code GET /data/order/{id}} fallback, and {@code /ws/user} trade/order reconciliation
 * to the shared {@link ClobClientProtocolCoordinator} in {@code common}.
 */
public final class LiveOrderExecutionManager {

    /**
     * Completed CLOB execution report routed back to a specific strategy instance on {@code CPU #2}.
     *
     * @param instanceId  owning strategy instance identifier
     * @param report      execution report
     * @param timestampMs completion timestamp in epoch ms UTC
     * @param rttMs       measured HTTP round-trip latency in ms ({@code -1} for {@code /ws/user}-originated reports)
     */
    public record CompletedExecution(
            String instanceId,
            ExecutionReport report,
            long timestampMs,
            long rttMs
    ) {
    }

    /**
     * Local REST fill record used by {@code /ws/user} reconciliation to avoid double-counting.
     *
     * @param clobOrderId    CLOB order ID
     * @param instanceId     owning strategy instance identifier
     * @param buy            {@code true} if BUY
     * @param shares         filled shares
     * @param price          fill price
     * @param signedDeltaUsd signed cash flow delta
     * @param timestampMs    completion timestamp in ms UTC
     */
    public record LocalRestFill(
            String clobOrderId,
            String instanceId,
            boolean buy,
            double shares,
            double price,
            double signedDeltaUsd,
            long timestampMs
    ) {
    }

    /**
     * Active market context metadata attached to live order latency samples.
     *
     * @param timeframe     active candle timeframe code (e.g. {@code "5m"}, {@code "15m"})
     * @param tauMs         remaining candle time in ms ({@code -1} if unavailable)
     * @param wsMarketLagMs observed Polymarket market WS one-way lag in ms ({@code -1} if unknown)
     */
    public record LiveMarketTelemetryContext(String timeframe, long tauMs, long wsMarketLagMs) {
        /** Empty context fallback when no active market snapshot is available. */
        public static final LiveMarketTelemetryContext EMPTY = new LiveMarketTelemetryContext("", -1L, -1L);
    }

    /**
     * Sealed dispatch commands consumed on {@code CPU #3}.
     */
    public sealed interface LiveExecutionTask permits
            LiveExecutionTask.SubmitOrderTask,
            LiveExecutionTask.SubmitOrdersBatchTask,
            LiveExecutionTask.CancelOrderTask,
            LiveExecutionTask.CancelOrdersBatchTask,
            LiveExecutionTask.CancelStrategyOrdersTask,
            LiveExecutionTask.CancelAllGlobalOrdersTask {

        record SubmitOrderTask(
                String instanceId,
                OrderCommand command,
                TradeDirection side,
                boolean isBuy,
                int limitPriceMc,
                double normalizedShares,
                long submitTimestampMs,
                String clobTokenId,
                LiveMarketTelemetryContext marketContext
        ) implements LiveExecutionTask {
            public SubmitOrderTask {
                marketContext = marketContext != null ? marketContext : LiveMarketTelemetryContext.EMPTY;
            }
        }

        record SubmitOrdersBatchTask(
                String instanceId,
                List<SubmitOrderTask> items,
                long submitTimestampMs
        ) implements LiveExecutionTask {
        }

        record CancelOrderTask(
                String instanceId,
                String clientOrderId,
                String clobOrderId,
                long cancelTimestampMs,
                LiveMarketTelemetryContext marketContext
        ) implements LiveExecutionTask {
            public CancelOrderTask {
                marketContext = marketContext != null ? marketContext : LiveMarketTelemetryContext.EMPTY;
            }
        }

        /**
         * Task cancelling a specific subset of open orders for {@code instanceId} via {@code DELETE /orders}.
         *
         * @param instanceId        owning strategy instance identifier
         * @param clientOrderIds    aligned list of client order IDs to cancel
         * @param clobOrderIds      aligned list of known CLOB order IDs ({@code ""} when not yet acknowledged)
         * @param cancelTimestampMs cancellation request timestamp in epoch ms UTC
         * @param marketContext     active market telemetry snapshot
         */
        record CancelOrdersBatchTask(
                String instanceId,
                List<String> clientOrderIds,
                List<String> clobOrderIds,
                long cancelTimestampMs,
                LiveMarketTelemetryContext marketContext
        ) implements LiveExecutionTask {
            public CancelOrdersBatchTask {
                marketContext = marketContext != null ? marketContext : LiveMarketTelemetryContext.EMPTY;
            }
        }

        record CancelStrategyOrdersTask(
                String instanceId,
                List<String> clientOrderIds,
                List<String> knownClobOrderIds,
                long cancelTimestampMs,
                LiveMarketTelemetryContext marketContext
        ) implements LiveExecutionTask {
            public CancelStrategyOrdersTask {
                marketContext = marketContext != null ? marketContext : LiveMarketTelemetryContext.EMPTY;
            }
        }

        record CancelAllGlobalOrdersTask(long cancelTimestampMs) implements LiveExecutionTask {
        }
    }

    private record SignedSubmitAttachment(
            ClobOrderEnvelope envelope,
            LiveMarketTelemetryContext marketContext,
            long t0Ns,
            long t1Ns
    ) {
    }

    private final PolymarketClobRestClient clobRestClient;
    private final Supplier<PolymarketCredentials> credentialsSupplier;
    private final Supplier<PolymarketEip712Signer> signerSupplier;
    private final ConcurrentLinkedQueue<CompletedExecution> reportQueue;
    private final Runnable reportQueueWakeup;
    private final OrderLatencyTracker latencyTracker;
    private final ClobClientProtocolCoordinator protocolCoordinator;

    private final ArrayBlockingQueue<LiveExecutionTask> taskQueue = new ArrayBlockingQueue<>(4096);
    private final AtomicInteger inFlightHttpCount = new AtomicInteger(0);
    private final AtomicLong workerBusyNs = new AtomicLong(0L);
    private final AtomicBoolean running = new AtomicBoolean(false);

    private volatile Thread workerThread;

    /**
     * Constructs a live asynchronous order execution manager backed by {@link ClobClientProtocolCoordinator}.
     *
     * @param clobRestClient      async-capable CLOB REST client
     * @param credentialsSupplier supplier providing initialized Polymarket API/L2 credentials
     * @param signerSupplier      supplier providing initialized EIP-712 signer
     * @param reportQueue         destination queue for completed execution reports consumed on {@code CPU #2}
     * @param reportQueueWakeup   callback invoked after enqueuing a completed execution report
     * @param localFillListener   listener invoked on local REST fills for {@code /ws/user} dedup
     * @param latencyTracker      central order latency tracker recording separated sign/transit/WS timings
     */
    public LiveOrderExecutionManager(
            PolymarketClobRestClient clobRestClient,
            Supplier<PolymarketCredentials> credentialsSupplier,
            Supplier<PolymarketEip712Signer> signerSupplier,
            ConcurrentLinkedQueue<CompletedExecution> reportQueue,
            Runnable reportQueueWakeup,
            Consumer<LocalRestFill> localFillListener,
            OrderLatencyTracker latencyTracker) {
        this.clobRestClient = clobRestClient;
        this.credentialsSupplier = credentialsSupplier;
        this.signerSupplier = signerSupplier;
        this.reportQueue = reportQueue;
        this.reportQueueWakeup = reportQueueWakeup;
        this.latencyTracker = latencyTracker;
        this.protocolCoordinator = new ClobClientProtocolCoordinator(
                new LiveClobWireTransport(),
                (instanceId, report, reportTs, rttMs) -> emitReport(instanceId, report, reportTs, rttMs),
                localFillListener != null
                        ? f -> localFillListener.accept(new LocalRestFill(
                                f.clobOrderId(),
                                f.instanceId(),
                                f.buy(),
                                f.shares(),
                                f.price(),
                                f.signedDeltaUsd(),
                                f.timestampMs()))
                        : null,
                ClobClientProtocolCoordinator.DEFAULT_WS_RESOLUTION_GRACE_MS
        );
    }

    /** Returns the shared {@link ClobClientProtocolCoordinator} instance driving live execution. */
    public ClobClientProtocolCoordinator getProtocolCoordinator() {
        return protocolCoordinator;
    }

    /**
     * Starts the dedicated {@code CPU #3} ({@code order-execution-io-worker}) dispatch thread if not already running.
     */
    public synchronized void start() {
        if (running.get()) {
            return;
        }
        running.set(true);
        Thread thread = new Thread(this::workerLoop, "order-execution-io-worker");
        thread.setDaemon(true);
        thread.setPriority(Thread.MAX_PRIORITY);
        this.workerThread = thread;
        thread.start();
    }

    /**
     * Stops the {@code CPU #3} dispatch worker thread gracefully.
     */
    public synchronized void stop() {
        running.set(false);
        Thread t = this.workerThread;
        this.workerThread = null;
        if (t != null) {
            t.interrupt();
            try {
                t.join(1_500L);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Submits an asynchronous order task or executes immediately if the worker thread is not running.
     *
     * @param task order submission task
     */
    public void enqueueSubmit(LiveExecutionTask.SubmitOrderTask task) {
        protocolCoordinator.registerQueuedSubmit(
                task.instanceId(),
                task.command(),
                task.side(),
                task.isBuy(),
                task.limitPriceMc(),
                task.normalizedShares(),
                task.marketContext());
        dispatchOrRunInline(task);
    }

    /**
     * Submits a batch of orders atomically via {@code POST /orders} (chunking at 15 orders per request).
     *
     * @param batchTask batch submission task
     */
    public void enqueueSubmitBatch(LiveExecutionTask.SubmitOrdersBatchTask batchTask) {
        if (batchTask == null || batchTask.items() == null || batchTask.items().isEmpty()) {
            return;
        }
        if (batchTask.items().size() == 1) {
            enqueueSubmit(batchTask.items().getFirst());
            return;
        }
        for (LiveExecutionTask.SubmitOrderTask item : batchTask.items()) {
            protocolCoordinator.registerQueuedSubmit(
                    item.instanceId(),
                    item.command(),
                    item.side(),
                    item.isBuy(),
                    item.limitPriceMc(),
                    item.normalizedShares(),
                    item.marketContext());
        }
        dispatchOrRunInline(batchTask);
    }

    /**
     * Enqueues a single-order cancel task (and flags any in-flight submit for immediate short-circuit/overlapped cancel).
     *
     * @param task cancel task
     */
    public void enqueueCancel(LiveExecutionTask.CancelOrderTask task) {
        if (task == null || task.clientOrderId() == null || task.clientOrderId().isBlank()) {
            return;
        }
        protocolCoordinator.flagCancelRequested(task.clientOrderId());
        dispatchOrRunInline(task);
    }

    /**
     * Enqueues a multi-order batch cancel task dispatched as a single {@code DELETE /orders} request.
     *
     * @param task batch cancel task
     */
    public void enqueueCancelBatch(LiveExecutionTask.CancelOrdersBatchTask task) {
        if (task == null || task.clientOrderIds() == null || task.clientOrderIds().isEmpty()) {
            return;
        }
        protocolCoordinator.flagCancelBatchRequested(task.clientOrderIds());
        dispatchOrRunInline(task);
    }

    /**
     * Enqueues a per-strategy batch cancel task via {@code DELETE /orders} without affecting sibling strategies.
     *
     * @param task strategy cancel-all task
     */
    public void enqueueCancelStrategy(LiveExecutionTask.CancelStrategyOrdersTask task) {
        protocolCoordinator.flagCancelStrategyRequested(task.instanceId());
        dispatchOrRunInline(task);
    }

    /**
     * Enqueues a global {@code DELETE /cancel-all} across all live strategy instances.
     *
     * @param task global cancel task
     */
    public void enqueueCancelAllGlobal(LiveExecutionTask.CancelAllGlobalOrdersTask task) {
        protocolCoordinator.flagCancelAllRequested();
        dispatchOrRunInline(task);
    }

    /**
     * Reconciles an incoming authenticated {@code /ws/user} trade event through the shared coordinator.
     *
     * @param event canonical wire trade event
     * @return {@code true} if handled as a tracked maker fill, duplicate, or revert; {@code false} for taker/unmatched trades
     */
    public boolean onUserTradeEvent(ClobWireUserTradeEvent event) {
        return protocolCoordinator.onUserTradeEvent(event);
    }

    /**
     * Reconciles an incoming authenticated {@code /ws/user} order event ({@code CANCELLATION}) through the shared coordinator.
     *
     * @param event canonical wire order event
     */
    public void onUserOrderEvent(ClobWireUserOrderEvent event) {
        protocolCoordinator.onUserOrderEvent(event);
    }

    /**
     * Queries {@code GET /data/order/{id}} for any order waiting in {@code AWAITING_WS_RESOLUTION} beyond
     * {@code 2,000 ms} (or immediately when {@code forceImmediate == true}, e.g. upon {@code /ws/user} disconnect).
     *
     * @param nowMs          current timestamp in epoch milliseconds UTC
     * @param forceImmediate {@code true} to bypass the {@code 2,000 ms} grace window
     */
    public void sweepExpiredAmbiguousCancels(long nowMs, boolean forceImmediate) {
        protocolCoordinator.sweepExpiredAmbiguousCancels(nowMs, forceImmediate);
    }

    /**
     * Marks an active order as terminally closed and retires it into the bounded post-terminal retention table
     * so late {@code /ws/user} partial fills or {@code FAILED} reverts remain routable.
     *
     * @param clientOrderId client order ID
     * @param clobOrderId   CLOB order ID
     */
    public void markOrderTerminatedViaWs(String clientOrderId, String clobOrderId) {
        protocolCoordinator.markOrderTerminated(clientOrderId, clobOrderId);
    }

    /**
     * Waits up to {@code timeoutMs} for queued tasks and in-flight HTTP requests (e.g. shutdown cancels) to drain.
     *
     * @param timeoutMs maximum wait duration in milliseconds
     */
    public void awaitDrain(long timeoutMs) {
        long deadlineMs = System.currentTimeMillis() + Math.max(0L, timeoutMs);
        while (System.currentTimeMillis() < deadlineMs) {
            if (taskQueue.isEmpty() && inFlightHttpCount.get() <= 0) {
                return;
            }
            LockSupport.parkNanos(10_000_000L);
            if (Thread.currentThread().isInterrupted()) {
                return;
            }
        }
    }

    /**
     * Clears all active and retained order ID routing maps (e.g. during full engine reset).
     */
    public void clearAllMappings() {
        protocolCoordinator.clearAll();
    }

    /** Returns the count of HTTP requests currently in flight across {@code POST}, {@code DELETE}, and {@code GET}. */
    public int getInFlightHttpCount() {
        return Math.max(0, inFlightHttpCount.get());
    }

    /** Returns whether the dedicated {@code CPU #3} dispatch worker is running. */
    public boolean isRunning() {
        return running.get() && workerThread != null && workerThread.isAlive();
    }

    /** Returns the {@code order-execution-io-worker} thread reference for OS telemetry sampling. */
    public Thread getWorkerThread() {
        return workerThread;
    }

    /** Returns cumulative active nanoseconds spent signing/dispatching on {@code CPU #3}. */
    public long getWorkerBusyNs() {
        return workerBusyNs.get();
    }

    /** Returns combined queued tasks and in-flight asynchronous HTTP calls. */
    public int getQueueDepth() {
        return taskQueue.size() + inFlightHttpCount.get();
    }

    private void dispatchOrRunInline(LiveExecutionTask task) {
        if (running.get() && taskQueue.offer(task)) {
            return;
        }
        processTask(task);
    }

    private void workerLoop() {
        LinuxCpuAffinity.pinCurrentThreadIfSupported(3, "vCPU #3: Order Execution I/O");
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                LiveExecutionTask task = taskQueue.poll(100L, TimeUnit.MILLISECONDS);
                if (task != null) {
                    long startNs = System.nanoTime();
                    try {
                        processTask(task);
                    } finally {
                        workerBusyNs.addAndGet(System.nanoTime() - startNs);
                    }
                    while (running.get()) {
                        LiveExecutionTask next = taskQueue.poll();
                        if (next == null) {
                            break;
                        }
                        long burstNs = System.nanoTime();
                        try {
                            processTask(next);
                        } finally {
                            workerBusyNs.addAndGet(System.nanoTime() - burstNs);
                        }
                    }
                }
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
                break;
            } catch (Throwable t) {
                Log.warnf("order-execution-io-worker caught unexpected error: %s", t.getMessage());
            }
        }
    }

    private void processTask(LiveExecutionTask task) {
        switch (task) {
            case LiveExecutionTask.SubmitOrderTask submit -> handleSubmit(submit);
            case LiveExecutionTask.SubmitOrdersBatchTask batch -> handleSubmitBatch(batch);
            case LiveExecutionTask.CancelOrderTask cancel -> protocolCoordinator.cancelOrder(
                    cancel.instanceId(), cancel.clientOrderId(), cancel.clobOrderId(),
                    cancel.cancelTimestampMs(), cancel.marketContext());
            case LiveExecutionTask.CancelOrdersBatchTask cancelBatch -> protocolCoordinator.cancelOrdersBatch(
                    cancelBatch.instanceId(), cancelBatch.clientOrderIds(), cancelBatch.clobOrderIds(),
                    cancelBatch.cancelTimestampMs(), cancelBatch.marketContext());
            case LiveExecutionTask.CancelStrategyOrdersTask cancelStrat -> protocolCoordinator.cancelStrategyOrders(
                    cancelStrat.instanceId(), cancelStrat.clientOrderIds(), cancelStrat.knownClobOrderIds(),
                    cancelStrat.cancelTimestampMs(), cancelStrat.marketContext());
            case LiveExecutionTask.CancelAllGlobalOrdersTask cancelAll ->
                    protocolCoordinator.cancelAllGlobalOrders(cancelAll.cancelTimestampMs());
        }
    }

    private void handleSubmit(LiveExecutionTask.SubmitOrderTask task) {
        OrderCommand command = task.command();
        String cid = command.clientOrderId();
        long nowMs = System.currentTimeMillis();
        if (protocolCoordinator.tryShortCircuitBeforeSend(cid, nowMs)) {
            return;
        }
        if (task.clobTokenId() == null || task.clobTokenId().isBlank()) {
            protocolCoordinator.rejectBeforeSend(
                    task.instanceId(), cid, "Active market token ID not resolved", nowMs, 0L);
            return;
        }

        long startMs = System.currentTimeMillis();
        long t0Ns = System.nanoTime();
        ClobOrderEnvelope envelope;
        String precomputedOrderId;
        try {
            PolymarketCredentials creds = credentialsSupplier.get();
            PolymarketEip712Signer signer = signerSupplier.get();
            if (creds == null || !creds.isCompleteForTrading() || signer == null) {
                throw new IllegalStateException("Live Polymarket credentials or signer not initialized");
            }
            envelope = signOrderEnvelope(signer, creds, task, startMs);
            precomputedOrderId = signer.computeOrderId(envelope.order());
        } catch (Exception e) {
            long finishMs = System.currentTimeMillis();
            protocolCoordinator.rejectBeforeSend(
                    task.instanceId(),
                    cid,
                    e.getMessage() != null ? e.getMessage() : "Signing error",
                    finishMs,
                    Math.max(0L, finishMs - startMs));
            return;
        }
        long t1Ns = System.nanoTime();

        ClobWireSubmitItem wireItem = new ClobWireSubmitItem(
                task.instanceId(),
                command,
                task.side(),
                task.isBuy(),
                task.limitPriceMc(),
                task.normalizedShares(),
                task.submitTimestampMs(),
                task.clobTokenId(),
                precomputedOrderId,
                new SignedSubmitAttachment(envelope, task.marketContext(), t0Ns, t1Ns));
        if (protocolCoordinator.tryShortCircuitOrPublishPrecomputedId(wireItem, System.currentTimeMillis())) {
            return;
        }
        protocolCoordinator.dispatchPreparedSubmit(wireItem);
    }

    private void handleSubmitBatch(LiveExecutionTask.SubmitOrdersBatchTask batchTask) {
        List<LiveExecutionTask.SubmitOrderTask> all = batchTask.items();
        int maxChunk = ClobWireProtocol.MAX_BATCH_POST_ORDERS;
        for (int offset = 0; offset < all.size(); offset += maxChunk) {
            List<LiveExecutionTask.SubmitOrderTask> chunk = all.subList(offset, Math.min(all.size(), offset + maxChunk));
            if (chunk.size() == 1) {
                handleSubmit(chunk.getFirst());
                continue;
            }
            long startMs = System.currentTimeMillis();
            long batchT0Ns = System.nanoTime();

            PolymarketCredentials creds;
            PolymarketEip712Signer signer;
            try {
                creds = credentialsSupplier.get();
                signer = signerSupplier.get();
                if (creds == null || !creds.isCompleteForTrading() || signer == null) {
                    throw new IllegalStateException("Live Polymarket credentials or signer not initialized");
                }
            } catch (Exception e) {
                long finishMs = System.currentTimeMillis();
                String err = e.getMessage() != null ? e.getMessage() : "Signing error";
                for (LiveExecutionTask.SubmitOrderTask t : chunk) {
                    String cid = t.command().clientOrderId();
                    if (!protocolCoordinator.tryShortCircuitBeforeSend(cid, finishMs)) {
                        protocolCoordinator.rejectBeforeSend(t.instanceId(), cid, err, finishMs, 0L);
                    }
                }
                continue;
            }

            List<ClobWireSubmitItem> signedItems = new ArrayList<>(chunk.size());
            for (LiveExecutionTask.SubmitOrderTask t : chunk) {
                OrderCommand cmd = t.command();
                String cid = cmd.clientOrderId();
                if (protocolCoordinator.tryShortCircuitBeforeSend(cid, System.currentTimeMillis())) {
                    continue;
                }
                if (t.clobTokenId() == null || t.clobTokenId().isBlank()) {
                    protocolCoordinator.rejectBeforeSend(
                            t.instanceId(), cid, "Active market token ID not resolved", System.currentTimeMillis(), 0L);
                    continue;
                }
                long itemT0Ns = System.nanoTime();
                try {
                    ClobOrderEnvelope env = signOrderEnvelope(signer, creds, t, startMs);
                    String preId = signer.computeOrderId(env.order());
                    long itemT1Ns = System.nanoTime();
                    ClobWireSubmitItem wireItem = new ClobWireSubmitItem(
                            t.instanceId(),
                            cmd,
                            t.side(),
                            t.isBuy(),
                            t.limitPriceMc(),
                            t.normalizedShares(),
                            t.submitTimestampMs(),
                            t.clobTokenId(),
                            preId,
                            new SignedSubmitAttachment(env, t.marketContext(), itemT0Ns, itemT1Ns));
                    if (!protocolCoordinator.tryShortCircuitOrPublishPrecomputedId(wireItem, System.currentTimeMillis())) {
                        signedItems.add(wireItem);
                    }
                } catch (Exception signEx) {
                    long finishMs = System.currentTimeMillis();
                    protocolCoordinator.rejectBeforeSend(
                            t.instanceId(),
                            cid,
                            signEx.getMessage() != null ? signEx.getMessage() : "Signing error",
                            finishMs,
                            Math.max(0L, finishMs - batchT0Ns));
                }
            }

            // Second-chance pre-send short-circuit in case CPU #2 flagged an earlier item while later items signed
            for (int i = signedItems.size() - 1; i >= 0; i--) {
                String cid = signedItems.get(i).command().clientOrderId();
                if (protocolCoordinator.tryShortCircuitBeforeSend(cid, System.currentTimeMillis())) {
                    signedItems.remove(i);
                }
            }

            if (!signedItems.isEmpty()) {
                protocolCoordinator.dispatchPreparedBatchSubmit(signedItems);
            }
        }
    }

    private static ClobOrderEnvelope signOrderEnvelope(
            PolymarketEip712Signer signer,
            PolymarketCredentials creds,
            LiveExecutionTask.SubmitOrderTask task,
            long startMs) {
        OrderCommand cmd = task.command();
        String wireType = cmd.orderType().clobWireOrderType();
        boolean postOnly = cmd.orderType().isPostOnly();
        if (task.isBuy()) {
            long wholeShares = Math.max(1L, Math.round(task.normalizedShares()));
            return signer.buildSignedBuyOrder(
                    creds.makerAddress(),
                    creds.apiKey(),
                    task.clobTokenId(),
                    task.limitPriceMc(),
                    wholeShares,
                    wireType,
                    postOnly);
        }
        long microShares = Math.max(1L, Math.round(task.normalizedShares() * 1_000_000.0));
        return signer.buildSignedSellOrder(
                creds.makerAddress(),
                creds.apiKey(),
                task.clobTokenId(),
                task.limitPriceMc(),
                microShares,
                wireType,
                postOnly,
                PolymarketEip712Signer.generateOrderSalt(),
                startMs);
    }

    private static OrderLatencyCategory classifyOrderCategory(OrderCommand command) {
        return (command != null && command.orderType() != null && command.orderType().isRestingCapable())
                ? OrderLatencyCategory.MAKER_PLACE
                : OrderLatencyCategory.TAKER_ORDER;
    }

    private static LiveMarketTelemetryContext extractMarketContext(Object attachment) {
        if (attachment instanceof LiveMarketTelemetryContext ctx) {
            return ctx;
        }
        if (attachment instanceof SignedSubmitAttachment signed && signed.marketContext() != null) {
            return signed.marketContext();
        }
        return LiveMarketTelemetryContext.EMPTY;
    }

    private static ClobWireOrderResult toWireOrderResult(ClobOrderResponse resp, boolean isBuy) {
        if (resp == null) {
            return null;
        }
        String sideLabel = isBuy ? "BUY" : "SELL";
        return new ClobWireOrderResult(
                resp.success(),
                resp.orderID() != null ? resp.orderID() : "",
                resp.status() != null ? resp.status() : "",
                resp.filledMicroShares(sideLabel),
                resp.filledMicroUsdc(sideLabel),
                resp.errorMsg() != null ? resp.errorMsg() : ""
        );
    }

    private static ClobWireCancelResult toWireCancelResult(ClobCancelResponse resp) {
        if (resp == null) {
            return null;
        }
        return new ClobWireCancelResult(
                resp.canceled() != null ? resp.canceled() : List.of(),
                resp.notCanceled() != null ? resp.notCanceled() : Map.of()
        );
    }

    private static ClobWireOrderState toWireOrderState(ClobOpenOrder order) {
        return new ClobWireOrderState(
                order.orderId() != null ? order.orderId() : "",
                order.status() != null ? order.status() : "",
                ClobOrderResponse.parseMicroUnits(order.originalSize()) / 1_000_000.0,
                ClobOrderResponse.parseMicroUnits(order.sizeMatched()) / 1_000_000.0,
                parseDecimalOrZero(order.price())
        );
    }

    private static double parseDecimalOrZero(String raw) {
        if (raw == null || raw.isBlank()) {
            return 0.0;
        }
        try {
            double v = Double.parseDouble(raw.trim());
            return Double.isFinite(v) && v > 0.0 ? v : 0.0;
        } catch (NumberFormatException e) {
            return 0.0;
        }
    }

    private static void completeCancelLatency(
            OrderLatencyTracker tracker,
            String reqClobId,
            boolean earlyInFlight,
            ClobCancelResponse resp,
            Throwable ex,
            long t2Ns) {
        if (tracker == null) {
            return;
        }
        if (ex != null || resp == null) {
            tracker.onHttpCompleted(reqClobId, OrderLatencyCategory.MAKER_CANCEL, t2Ns, false, "ERROR");
            return;
        }
        if (resp.isExplicitlyCanceled(reqClobId)) {
            tracker.onHttpCompleted(reqClobId, OrderLatencyCategory.MAKER_CANCEL, t2Ns, true, "OK");
        } else if (earlyInFlight) {
            tracker.onHttpCompleted(reqClobId, OrderLatencyCategory.MAKER_CANCEL, t2Ns, false, "EARLY_MISS");
        } else if (resp.isAlreadyGoneFromBook(reqClobId) || resp.notCanceledReason(reqClobId) == null) {
            tracker.onHttpCompleted(reqClobId, OrderLatencyCategory.MAKER_CANCEL, t2Ns, false, "AMBIGUOUS_GONE");
        } else {
            tracker.onHttpCompleted(reqClobId, OrderLatencyCategory.MAKER_CANCEL, t2Ns, false, "CANCEL_REJECTED");
        }
    }

    private void emitReport(String instanceId, ExecutionReport report, long reportTimestampMs, long rttMs) {
        long ts = reportTimestampMs > 0L
                ? reportTimestampMs
                : (report.timestampMs() > 0L ? report.timestampMs() : System.currentTimeMillis());
        reportQueue.offer(new CompletedExecution(instanceId, report, ts, rttMs));
        if (reportQueueWakeup != null) {
            reportQueueWakeup.run();
        }
    }

    private final class LiveClobWireTransport implements ClobWireTransport {

        @Override
        public void submitOrder(ClobWireSubmitItem item, WireCallback<ClobWireOrderResult> callback) {
            SignedSubmitAttachment signed = (SignedSubmitAttachment) item.contextAttachment();
            OrderLatencyCategory cat = classifyOrderCategory(item.command());
            long startMs = System.currentTimeMillis();
            if (latencyTracker != null && signed != null) {
                LiveMarketTelemetryContext mktCtx = signed.marketContext();
                latencyTracker.registerInFlight(
                        item.precomputedOrderId(),
                        cat,
                        OrderLatencySource.LIVE_ORDER,
                        item.instanceId(),
                        mktCtx.timeframe(),
                        mktCtx.tauMs(),
                        mktCtx.wsMarketLagMs(),
                        signed.t0Ns(),
                        System.nanoTime(),
                        true);
            }
            inFlightHttpCount.incrementAndGet();
            clobRestClient.submitOrderAsync(signed.envelope()).whenComplete((resp, ex) -> {
                long t2Ns = System.nanoTime();
                inFlightHttpCount.decrementAndGet();
                long finishMs = System.currentTimeMillis();
                long rttMs = Math.max(0L, finishMs - startMs);
                if (latencyTracker != null) {
                    boolean ok = ex == null && resp != null && resp.success();
                    String outcome = OrderLatencyTracker.classifyOrderOutcome(
                            resp, ex, cat == OrderLatencyCategory.TAKER_ORDER, false);
                    latencyTracker.onHttpCompleted(item.precomputedOrderId(), cat, t2Ns, ok, outcome);
                }
                callback.onComplete(toWireOrderResult(resp, item.isBuy()), ex, finishMs, rttMs);
            });
        }

        @Override
        public void submitOrders(List<ClobWireSubmitItem> items, WireCallback<List<ClobWireOrderResult>> callback) {
            List<ClobOrderEnvelope> envelopes = new ArrayList<>(items.size());
            long dispatchNs = System.nanoTime();
            for (ClobWireSubmitItem item : items) {
                SignedSubmitAttachment signed = (SignedSubmitAttachment) item.contextAttachment();
                envelopes.add(signed.envelope());
                if (latencyTracker != null) {
                    LiveMarketTelemetryContext mktCtx = signed.marketContext();
                    OrderLatencyCategory cat = classifyOrderCategory(item.command());
                    long signDurationNs = Math.max(0L, signed.t1Ns() - signed.t0Ns());
                    latencyTracker.registerInFlight(
                            item.precomputedOrderId(),
                            cat,
                            OrderLatencySource.LIVE_ORDER,
                            item.instanceId(),
                            mktCtx.timeframe(),
                            mktCtx.tauMs(),
                            mktCtx.wsMarketLagMs(),
                            dispatchNs - signDurationNs,
                            dispatchNs,
                            true);
                }
            }
            long startMs = System.currentTimeMillis();
            inFlightHttpCount.incrementAndGet();
            clobRestClient.submitOrdersAsync(envelopes).whenComplete((responses, ex) -> {
                long t2Ns = System.nanoTime();
                inFlightHttpCount.decrementAndGet();
                long finishMs = System.currentTimeMillis();
                long rttMs = Math.max(0L, finishMs - startMs);
                List<ClobWireOrderResult> wireResults = null;
                if (ex == null && responses != null) {
                    wireResults = new ArrayList<>(items.size());
                }
                for (int i = 0; i < items.size(); i++) {
                    ClobWireSubmitItem item = items.get(i);
                    ClobOrderResponse resp = (ex == null && responses != null && i < responses.size())
                            ? responses.get(i)
                            : null;
                    if (latencyTracker != null) {
                        OrderLatencyCategory cat = classifyOrderCategory(item.command());
                        boolean ok = ex == null && resp != null && resp.success();
                        String outcome = OrderLatencyTracker.classifyOrderOutcome(
                                resp, ex, cat == OrderLatencyCategory.TAKER_ORDER, false);
                        latencyTracker.onHttpCompleted(item.precomputedOrderId(), cat, t2Ns, ok, outcome);
                    }
                    if (wireResults != null) {
                        wireResults.add(toWireOrderResult(resp, item.isBuy()));
                    }
                }
                callback.onComplete(wireResults, ex, finishMs, rttMs);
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
            long startMs = System.currentTimeMillis();
            long t1Ns = System.nanoTime();
            if (latencyTracker != null) {
                LiveMarketTelemetryContext ctx = extractMarketContext(contextAttachment);
                latencyTracker.registerInFlight(
                        clobOrderId,
                        OrderLatencyCategory.MAKER_CANCEL,
                        OrderLatencySource.LIVE_ORDER,
                        instanceId,
                        ctx.timeframe(),
                        ctx.tauMs(),
                        ctx.wsMarketLagMs(),
                        t1Ns,
                        t1Ns,
                        true);
            }
            inFlightHttpCount.incrementAndGet();
            clobRestClient.cancelOrderAsync(clobOrderId).whenComplete((resp, ex) -> {
                long t2Ns = System.nanoTime();
                inFlightHttpCount.decrementAndGet();
                long finishMs = System.currentTimeMillis();
                long rttMs = Math.max(0L, finishMs - startMs);
                completeCancelLatency(latencyTracker, clobOrderId, earlyInFlight, resp, ex, t2Ns);
                if (ex != null && !earlyInFlight) {
                    Log.errorf("Failed to cancel CLOB order %s for %s: %s", clobOrderId, instanceId, ex.getMessage());
                }
                callback.onComplete(toWireCancelResult(resp), ex, finishMs, rttMs);
            });
        }

        @Override
        public void cancelOrders(
                String instanceId,
                List<String> clobOrderIds,
                Predicate<String> earlyOrderIdPredicate,
                long requestTimestampMs,
                Object contextAttachment,
                WireCallback<ClobWireCancelResult> callback) {
            long startMs = System.currentTimeMillis();
            long t1Ns = System.nanoTime();
            if (latencyTracker != null) {
                LiveMarketTelemetryContext ctx = extractMarketContext(contextAttachment);
                for (int i = 0, n = clobOrderIds.size(); i < n; i++) {
                    latencyTracker.registerInFlight(
                            clobOrderIds.get(i),
                            OrderLatencyCategory.MAKER_CANCEL,
                            OrderLatencySource.LIVE_ORDER,
                            instanceId,
                            ctx.timeframe(),
                            ctx.tauMs(),
                            ctx.wsMarketLagMs(),
                            t1Ns,
                            t1Ns,
                            true);
                }
            }
            inFlightHttpCount.incrementAndGet();
            clobRestClient.cancelOrdersAsync(clobOrderIds).whenComplete((resp, ex) -> {
                long t2Ns = System.nanoTime();
                inFlightHttpCount.decrementAndGet();
                long finishMs = System.currentTimeMillis();
                long rttMs = Math.max(0L, finishMs - startMs);
                boolean anyNonEarly = false;
                for (int i = 0, n = clobOrderIds.size(); i < n; i++) {
                    String reqId = clobOrderIds.get(i);
                    boolean isEarly = earlyOrderIdPredicate != null && earlyOrderIdPredicate.test(reqId);
                    if (!isEarly) {
                        anyNonEarly = true;
                    }
                    completeCancelLatency(latencyTracker, reqId, isEarly, resp, ex, t2Ns);
                }
                if (ex != null && anyNonEarly) {
                    Log.errorf("Failed to batch-cancel %d orders for %s via DELETE /orders: %s",
                            clobOrderIds.size(), instanceId, ex.getMessage());
                }
                callback.onComplete(toWireCancelResult(resp), ex, finishMs, rttMs);
            });
        }

        @Override
        public void cancelAllOrders(long requestTimestampMs, WireCallback<ClobWireCancelResult> callback) {
            long startMs = System.currentTimeMillis();
            long t1Ns = System.nanoTime();
            inFlightHttpCount.incrementAndGet();
            clobRestClient.cancelAllOrdersAsync().whenComplete((resp, ex) -> {
                long t2Ns = System.nanoTime();
                inFlightHttpCount.decrementAndGet();
                long finishMs = System.currentTimeMillis();
                long rttMs = Math.max(0L, finishMs - startMs);
                if (latencyTracker != null) {
                    double httpMs = Math.round(Math.max(0.0, (t2Ns - t1Ns) * 1e-6) * 100.0) / 100.0;
                    boolean ok = ex == null && resp != null;
                    String outcome = ok ? "CANCEL_ALL" : (ex != null ? "ERROR" : "NULL");
                    latencyTracker.recordImmediate(new OrderLatencySample(
                            startMs,
                            OrderLatencyCategory.MAKER_CANCEL,
                            OrderLatencySource.LIVE_ORDER,
                            "GLOBAL",
                            "",
                            -1L,
                            0.0,
                            httpMs,
                            httpMs,
                            null,
                            -1L,
                            ok,
                            outcome));
                }
                if (ex != null) {
                    Log.errorf("Failed to cancel all global CLOB orders via DELETE /cancel-all: %s", ex.getMessage());
                }
                callback.onComplete(toWireCancelResult(resp), ex, finishMs, rttMs);
            });
        }

        @Override
        public void queryOrderState(
                String instanceId,
                String clobOrderId,
                long queryTimestampMs,
                BiConsumer<Optional<ClobWireOrderState>, Throwable> callback) {
            inFlightHttpCount.incrementAndGet();
            clobRestClient.getOrderAsync(clobOrderId).whenComplete((orderOpt, ex) -> {
                inFlightHttpCount.decrementAndGet();
                if (ex != null) {
                    callback.accept(Optional.empty(), ex);
                    return;
                }
                Optional<ClobWireOrderState> wireOpt = (orderOpt != null)
                        ? orderOpt.map(LiveOrderExecutionManager::toWireOrderState)
                        : Optional.empty();
                callback.accept(wireOpt, null);
            });
        }
    }
}
