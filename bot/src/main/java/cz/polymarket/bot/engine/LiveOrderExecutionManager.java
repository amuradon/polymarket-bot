package cz.polymarket.bot.engine;

import cz.polymarket.bot.connector.os.LinuxCpuAffinity;
import cz.polymarket.bot.connector.polymarket.auth.PolymarketCredentials;
import cz.polymarket.bot.connector.polymarket.clob.ClobCancelResponse;
import cz.polymarket.bot.connector.polymarket.clob.ClobOrderEnvelope;
import cz.polymarket.bot.connector.polymarket.clob.ClobOrderResponse;
import cz.polymarket.bot.connector.polymarket.clob.PolymarketClobRestClient;
import cz.polymarket.bot.connector.polymarket.clob.PolymarketEip712Signer;
import cz.polymarket.bot.domain.PolymarketFeeSchedule;
import cz.polymarket.bot.monitoring.OrderLatencyCategory;
import cz.polymarket.bot.monitoring.OrderLatencySample;
import cz.polymarket.bot.monitoring.OrderLatencySource;
import cz.polymarket.bot.monitoring.OrderLatencyTracker;
import cz.polymarket.bot.strategy.ExecutionReport;
import cz.polymarket.bot.strategy.OrderCommand;
import cz.polymarket.bot.strategy.TradeDirection;
import io.quarkus.logging.Log;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Non-blocking HTTP/2 asynchronous live order dispatcher pinned to {@code CPU #3} ({@code order-execution-io-worker}).
 * <p>
 * Performs EIP-712 order signing on {@code CPU #3} and dispatches every {@code POST /order}, {@code DELETE /order},
 * {@code DELETE /orders}, and {@code DELETE /cancel-all} asynchronously via {@link PolymarketClobRestClient}, so
 * slow taker requests from one strategy never head-of-line block sibling strategies' maker quotes or cancellations.
 * Also tracks in-flight {@code PENDING_NEW} orders per strategy instance to close the cancel-in-flight race safely.
 */
public final class LiveOrderExecutionManager {

    /**
     * Completed CLOB execution report routed back to a specific strategy instance on {@code CPU #2}.
     *
     * @param instanceId owning strategy instance identifier
     * @param report execution report
     * @param timestampMs completion timestamp in epoch ms UTC
     * @param rttMs measured HTTP round-trip latency in ms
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
     * @param clobOrderId CLOB order ID
     * @param instanceId owning strategy instance identifier
     * @param buy {@code true} if BUY
     * @param shares filled shares
     * @param price fill price
     * @param signedDeltaUsd signed cash flow delta
     * @param timestampMs completion timestamp in ms UTC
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
     * Routing owner metadata for a CLOB order ID.
     *
     * @param instanceId owning strategy instance ID
     * @param clientOrderId client order ID
     */
    public record OrderOwner(String instanceId, String clientOrderId) {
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

    private static final class PendingOrderState {
        final String instanceId;
        final String clientOrderId;
        final AtomicBoolean cancelRequested = new AtomicBoolean(false);
        final AtomicBoolean resolved = new AtomicBoolean(false);
        final AtomicBoolean terminatedViaWs = new AtomicBoolean(false);
        final AtomicReference<String> clobOrderId = new AtomicReference<>("");
        final AtomicReference<String> precomputedClobOrderId = new AtomicReference<>("");

        PendingOrderState(String instanceId, String clientOrderId) {
            this.instanceId = instanceId;
            this.clientOrderId = clientOrderId;
        }
    }

    private final PolymarketClobRestClient clobRestClient;
    private final Supplier<PolymarketCredentials> credentialsSupplier;
    private final Supplier<PolymarketEip712Signer> signerSupplier;
    private final ConcurrentLinkedQueue<CompletedExecution> reportQueue;
    private final Runnable reportQueueWakeup;
    private final Consumer<LocalRestFill> localFillListener;
    private final OrderLatencyTracker latencyTracker;

    private final ArrayBlockingQueue<LiveExecutionTask> taskQueue = new ArrayBlockingQueue<>(4096);
    private final ConcurrentHashMap<String, PendingOrderState> pendingByClientId = new ConcurrentHashMap<>(32);
    private final ConcurrentHashMap<String, String> clientToClobOrderId = new ConcurrentHashMap<>(32);
    private final ConcurrentHashMap<String, OrderOwner> clobToOwner = new ConcurrentHashMap<>(32);
    private final Set<String> autoCancelInFlightClientIds = ConcurrentHashMap.newKeySet();
    private final AtomicInteger inFlightHttpCount = new AtomicInteger(0);
    private final AtomicLong workerBusyNs = new AtomicLong(0L);
    private final AtomicBoolean running = new AtomicBoolean(false);

    private volatile Thread workerThread;

    /**
     * Constructs a live asynchronous order execution manager.
     *
     * @param clobRestClient       async-capable CLOB REST client
     * @param credentialsSupplier  supplier providing initialized Polymarket API/L2 credentials
     * @param signerSupplier       supplier providing initialized EIP-712 signer
     * @param reportQueue          destination queue for completed execution reports consumed on {@code CPU #2}
     * @param reportQueueWakeup    callback invoked after enqueuing a completed execution report
     * @param localFillListener    listener invoked on local REST fills for {@code /ws/user} dedup
     * @param latencyTracker       central order latency tracker recording separated sign/transit/WS timings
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
        this.localFillListener = localFillListener;
        this.latencyTracker = latencyTracker;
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
        pendingByClientId.put(
                task.command().clientOrderId(),
                new PendingOrderState(task.instanceId(), task.command().clientOrderId()));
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
            pendingByClientId.put(
                    item.command().clientOrderId(),
                    new PendingOrderState(item.instanceId(), item.command().clientOrderId()));
        }
        dispatchOrRunInline(batchTask);
    }

    /**
     * Enqueues a single-order cancel task (and flags any in-flight submit for immediate auto-cancel).
     *
     * @param task cancel task
     */
    public void enqueueCancel(LiveExecutionTask.CancelOrderTask task) {
        if (task == null || task.clientOrderId() == null || task.clientOrderId().isBlank()) {
            return;
        }
        PendingOrderState pending = pendingByClientId.get(task.clientOrderId());
        if (pending != null) {
            pending.cancelRequested.set(true);
        }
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
        for (int i = 0, n = task.clientOrderIds().size(); i < n; i++) {
            String cid = task.clientOrderIds().get(i);
            if (cid != null) {
                PendingOrderState pending = pendingByClientId.get(cid);
                if (pending != null) {
                    pending.cancelRequested.set(true);
                }
            }
        }
        dispatchOrRunInline(task);
    }

    /**
     * Enqueues a per-strategy batch cancel task via {@code DELETE /orders} without affecting sibling strategies.
     *
     * @param task strategy cancel-all task
     */
    public void enqueueCancelStrategy(LiveExecutionTask.CancelStrategyOrdersTask task) {
        if (task.instanceId() != null) {
            for (PendingOrderState pending : pendingByClientId.values()) {
                if (task.instanceId().equals(pending.instanceId)) {
                    pending.cancelRequested.set(true);
                }
            }
        }
        dispatchOrRunInline(task);
    }

    /**
     * Enqueues a global {@code DELETE /cancel-all} across all live strategy instances.
     *
     * @param task global cancel task
     */
    public void enqueueCancelAllGlobal(LiveExecutionTask.CancelAllGlobalOrdersTask task) {
        for (PendingOrderState pending : pendingByClientId.values()) {
            pending.cancelRequested.set(true);
        }
        dispatchOrRunInline(task);
    }

    /**
     * Resolves the owning strategy instance and client order ID for an exchange CLOB order ID (case-insensitive).
     *
     * @param clobOrderId Polymarket CLOB order identifier
     * @return owning {@link OrderOwner} or {@code null} if unknown
     */
    public OrderOwner resolveOwner(String clobOrderId) {
        String norm = normalizeClobId(clobOrderId);
        return !norm.isEmpty() ? clobToOwner.get(norm) : null;
    }

    /**
     * Removes order-ID mappings once an order reaches a terminal state.
     *
     * @param clientOrderId client order ID
     * @param clobOrderId CLOB order ID
     */
    public void clearOrderMapping(String clientOrderId, String clobOrderId) {
        if (clientOrderId != null && !clientOrderId.isBlank()) {
            autoCancelInFlightClientIds.remove(clientOrderId);
            String mappedClob = clientToClobOrderId.remove(clientOrderId);
            if (mappedClob != null && !mappedClob.isBlank()) {
                clobToOwner.remove(normalizeClobId(mappedClob));
            }
            PendingOrderState pending = pendingByClientId.remove(clientOrderId);
            if (pending != null) {
                String pre = pending.precomputedClobOrderId.get();
                if (!pre.isEmpty()) {
                    clobToOwner.remove(normalizeClobId(pre));
                }
                String ack = pending.clobOrderId.get();
                if (!ack.isEmpty()) {
                    clobToOwner.remove(normalizeClobId(ack));
                }
            }
        }
        String norm = normalizeClobId(clobOrderId);
        if (!norm.isEmpty()) {
            clobToOwner.remove(norm);
        }
    }

    /**
     * Marks an order as terminally settled/cancelled via {@code /ws/user} and clears all routing maps,
     * preventing any in-flight {@code POST /order} HTTP response from re-registering or re-emitting {@code NEW}.
     *
     * @param clientOrderId client order ID
     * @param clobOrderId   CLOB order ID
     */
    public void markOrderTerminatedViaWs(String clientOrderId, String clobOrderId) {
        if (clientOrderId != null && !clientOrderId.isBlank()) {
            PendingOrderState pending = pendingByClientId.get(clientOrderId);
            if (pending != null) {
                pending.terminatedViaWs.set(true);
            }
        }
        clearOrderMapping(clientOrderId, clobOrderId);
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
     * Clears all in-memory order ID routing maps (e.g. during full engine reset).
     */
    public void clearAllMappings() {
        pendingByClientId.clear();
        clientToClobOrderId.clear();
        clobToOwner.clear();
        autoCancelInFlightClientIds.clear();
    }

    /**
     * Returns the count of HTTP requests currently in flight across {@code POST /order} and {@code DELETE}.
     *
     * @return active in-flight HTTP request count
     */
    public int getInFlightHttpCount() {
        return Math.max(0, inFlightHttpCount.get());
    }

    /**
     * Returns whether the dedicated {@code CPU #3} dispatch worker is running.
     */
    public boolean isRunning() {
        return running.get() && workerThread != null && workerThread.isAlive();
    }

    /**
     * Returns the {@code order-execution-io-worker} thread reference for OS telemetry sampling.
     */
    public Thread getWorkerThread() {
        return workerThread;
    }

    /**
     * Returns cumulative active nanoseconds spent signing/dispatching on {@code CPU #3}.
     */
    public long getWorkerBusyNs() {
        return workerBusyNs.get();
    }

    /**
     * Returns combined queued tasks and in-flight asynchronous HTTP calls.
     */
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
                    // Drain any queued bursts immediately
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
            case LiveExecutionTask.CancelOrderTask cancel -> handleCancel(cancel);
            case LiveExecutionTask.CancelOrdersBatchTask cancelBatch -> handleCancelBatch(cancelBatch);
            case LiveExecutionTask.CancelStrategyOrdersTask cancelStrat -> handleCancelStrategy(cancelStrat);
            case LiveExecutionTask.CancelAllGlobalOrdersTask cancelAll -> handleCancelAllGlobal(cancelAll);
        }
    }

    private void handleSubmitBatch(LiveExecutionTask.SubmitOrdersBatchTask batchTask) {
        List<LiveExecutionTask.SubmitOrderTask> all = batchTask.items();
        int maxChunk = PolymarketClobRestClient.MAX_BATCH_POST_ORDERS;
        for (int offset = 0; offset < all.size(); offset += maxChunk) {
            List<LiveExecutionTask.SubmitOrderTask> chunk = all.subList(offset, Math.min(all.size(), offset + maxChunk));
            if (chunk.size() == 1) {
                handleSubmit(chunk.getFirst());
                continue;
            }
            long startMs = System.currentTimeMillis();
            long batchT0Ns = System.nanoTime();
            List<LiveExecutionTask.SubmitOrderTask> signedTasks = new ArrayList<>(chunk.size());
            List<PendingOrderState> signedPendings = new ArrayList<>(chunk.size());
            List<String> precomputedIds = new ArrayList<>(chunk.size());
            List<ClobOrderEnvelope> envelopes = new ArrayList<>(chunk.size());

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
                for (LiveExecutionTask.SubmitOrderTask t : chunk) {
                    PendingOrderState p = pendingByClientId.remove(t.command().clientOrderId());
                    if (p != null) {
                        p.resolved.set(true);
                    }
                    emitReport(t.instanceId(), new ExecutionReport(
                            t.command().clientOrderId(), "", "REJECTED", BigDecimal.ZERO, BigDecimal.ZERO,
                            finishMs, e.getMessage() != null ? e.getMessage() : "Signing error", false), 0L);
                }
                continue;
            }

            for (LiveExecutionTask.SubmitOrderTask t : chunk) {
                OrderCommand cmd = t.command();
                PendingOrderState pending = pendingByClientId.computeIfAbsent(
                        cmd.clientOrderId(), id -> new PendingOrderState(t.instanceId(), id));
                if (t.clobTokenId() == null || t.clobTokenId().isBlank()) {
                    pending.resolved.set(true);
                    pendingByClientId.remove(cmd.clientOrderId());
                    emitReport(t.instanceId(), new ExecutionReport(
                            cmd.clientOrderId(), "", "REJECTED", BigDecimal.ZERO, BigDecimal.ZERO,
                            System.currentTimeMillis(), "Active market token ID not resolved", false), 0L);
                    continue;
                }
                try {
                    String wireType = cmd.orderType().clobWireOrderType();
                    boolean postOnly = cmd.orderType().isPostOnly();
                    ClobOrderEnvelope env;
                    if (t.isBuy()) {
                        long wholeShares = Math.max(1L, Math.round(t.normalizedShares()));
                        env = signer.buildSignedBuyOrder(
                                creds.makerAddress(), creds.apiKey(), t.clobTokenId(),
                                t.limitPriceMc(), wholeShares, wireType, postOnly);
                    } else {
                        long microShares = Math.max(1L, Math.round(t.normalizedShares() * 1_000_000.0));
                        env = signer.buildSignedSellOrder(
                                creds.makerAddress(), creds.apiKey(), t.clobTokenId(),
                                t.limitPriceMc(), microShares, wireType, postOnly,
                                PolymarketEip712Signer.generateOrderSalt(), startMs);
                    }
                    String preId = signer.computeOrderId(env.order());
                    pending.precomputedClobOrderId.set(preId);
                    if (cmd.orderType().isRestingCapable()) {
                        clobToOwner.put(normalizeClobId(preId), new OrderOwner(t.instanceId(), cmd.clientOrderId()));
                    }
                    signedTasks.add(t);
                    signedPendings.add(pending);
                    precomputedIds.add(preId);
                    envelopes.add(env);
                } catch (Exception signEx) {
                    long finishMs = System.currentTimeMillis();
                    pending.resolved.set(true);
                    pendingByClientId.remove(cmd.clientOrderId());
                    emitReport(t.instanceId(), new ExecutionReport(
                            cmd.clientOrderId(), "", "REJECTED", BigDecimal.ZERO, BigDecimal.ZERO,
                            finishMs, signEx.getMessage() != null ? signEx.getMessage() : "Signing error", false), 0L);
                }
            }

            if (envelopes.isEmpty()) {
                continue;
            }

            long batchT1Ns = System.nanoTime();
            long perOrderSignNs = Math.max(0L, (batchT1Ns - batchT0Ns) / Math.max(1, signedTasks.size()));
            long itemT0Ns = batchT1Ns - perOrderSignNs;
            if (latencyTracker != null) {
                for (int i = 0; i < signedTasks.size(); i++) {
                    LiveExecutionTask.SubmitOrderTask t = signedTasks.get(i);
                    LiveMarketTelemetryContext mktCtx = t.marketContext();
                    OrderLatencyCategory cat = classifyOrderCategory(t.command());
                    latencyTracker.registerInFlight(
                            precomputedIds.get(i),
                            cat,
                            OrderLatencySource.LIVE_ORDER,
                            t.instanceId(),
                            mktCtx.timeframe(),
                            mktCtx.tauMs(),
                            mktCtx.wsMarketLagMs(),
                            itemT0Ns,
                            batchT1Ns,
                            true
                    );
                }
            }

            inFlightHttpCount.incrementAndGet();
            clobRestClient.submitOrdersAsync(envelopes).whenComplete((responses, ex) -> {
                long t2Ns = System.nanoTime();
                inFlightHttpCount.decrementAndGet();
                long finishMs = System.currentTimeMillis();
                long rttMs = Math.max(0L, finishMs - startMs);
                for (int i = 0; i < signedTasks.size(); i++) {
                    ClobOrderResponse resp = (ex == null && responses != null && i < responses.size())
                            ? responses.get(i) : null;
                    if (latencyTracker != null) {
                        OrderLatencyCategory cat = classifyOrderCategory(signedTasks.get(i).command());
                        boolean ok = ex == null && resp != null && resp.success();
                        String outcome = OrderLatencyTracker.classifyOrderOutcome(
                                resp, ex, cat == OrderLatencyCategory.TAKER_ORDER, false);
                        latencyTracker.onHttpCompleted(precomputedIds.get(i), cat, t2Ns, ok, outcome);
                    }
                    handleSubmitCompletion(
                            signedTasks.get(i), signedPendings.get(i), precomputedIds.get(i),
                            startMs, finishMs, rttMs, resp, ex);
                }
            });
        }
    }

    private void handleSubmit(LiveExecutionTask.SubmitOrderTask task) {
        OrderCommand command = task.command();
        if (task.clobTokenId() == null || task.clobTokenId().isBlank()) {
            pendingByClientId.remove(command.clientOrderId());
            emitReport(task.instanceId(), new ExecutionReport(
                    command.clientOrderId(),
                    "",
                    "REJECTED",
                    BigDecimal.ZERO,
                    BigDecimal.ZERO,
                    System.currentTimeMillis(),
                    "Active market token ID not resolved",
                    false
            ), 0L);
            return;
        }

        long startMs = System.currentTimeMillis();
        long t0Ns = System.nanoTime();
        PendingOrderState pending = pendingByClientId.computeIfAbsent(
                command.clientOrderId(),
                id -> new PendingOrderState(task.instanceId(), id));
        ClobOrderEnvelope envelope;
        String precomputedOrderId;
        try {
            PolymarketCredentials creds = credentialsSupplier.get();
            PolymarketEip712Signer signer = signerSupplier.get();
            if (creds == null || !creds.isCompleteForTrading() || signer == null) {
                throw new IllegalStateException("Live Polymarket credentials or signer not initialized");
            }
            String wireOrderType = command.orderType().clobWireOrderType();
            boolean postOnly = command.orderType().isPostOnly();
            if (task.isBuy()) {
                long wholeShares = Math.max(1L, Math.round(task.normalizedShares()));
                envelope = signer.buildSignedBuyOrder(
                        creds.makerAddress(),
                        creds.apiKey(),
                        task.clobTokenId(),
                        task.limitPriceMc(),
                        wholeShares,
                        wireOrderType,
                        postOnly
                );
            } else {
                long microShares = Math.max(1L, Math.round(task.normalizedShares() * 1_000_000.0));
                envelope = signer.buildSignedSellOrder(
                        creds.makerAddress(),
                        creds.apiKey(),
                        task.clobTokenId(),
                        task.limitPriceMc(),
                        microShares,
                        wireOrderType,
                        postOnly,
                        PolymarketEip712Signer.generateOrderSalt(),
                        startMs
                );
            }
            precomputedOrderId = signer.computeOrderId(envelope.order());
        } catch (Exception e) {
            long finishMs = System.currentTimeMillis();
            pending.resolved.set(true);
            pendingByClientId.remove(command.clientOrderId());
            emitReport(task.instanceId(), new ExecutionReport(
                    command.clientOrderId(),
                    "",
                    "REJECTED",
                    BigDecimal.ZERO,
                    BigDecimal.ZERO,
                    finishMs,
                    e.getMessage() != null ? e.getMessage() : "Signing error",
                    false
            ), Math.max(0L, finishMs - startMs));
            return;
        }

        // Pre-register deterministic EIP-712 order hash BEFORE HTTP POST /order so fast /ws/user fills never race (Bug 3b)
        pending.precomputedClobOrderId.set(precomputedOrderId);
        if (command.orderType().isRestingCapable()) {
            clobToOwner.put(normalizeClobId(precomputedOrderId), new OrderOwner(task.instanceId(), command.clientOrderId()));
        }

        long t1Ns = System.nanoTime();
        OrderLatencyCategory orderCategory = classifyOrderCategory(command);
        if (latencyTracker != null) {
            LiveMarketTelemetryContext mktCtx = task.marketContext();
            latencyTracker.registerInFlight(
                    precomputedOrderId,
                    orderCategory,
                    OrderLatencySource.LIVE_ORDER,
                    task.instanceId(),
                    mktCtx.timeframe(),
                    mktCtx.tauMs(),
                    mktCtx.wsMarketLagMs(),
                    t0Ns,
                    t1Ns,
                    true
            );
        }

        inFlightHttpCount.incrementAndGet();
        clobRestClient.submitOrderAsync(envelope).whenComplete((response, ex) -> {
            long t2Ns = System.nanoTime();
            inFlightHttpCount.decrementAndGet();
            long finishMs = System.currentTimeMillis();
            long rttMs = Math.max(0L, finishMs - startMs);
            if (latencyTracker != null) {
                boolean ok = ex == null && response != null && response.success();
                String outcome = OrderLatencyTracker.classifyOrderOutcome(
                        response, ex, orderCategory == OrderLatencyCategory.TAKER_ORDER, false);
                latencyTracker.onHttpCompleted(precomputedOrderId, orderCategory, t2Ns, ok, outcome);
            }
            handleSubmitCompletion(task, pending, precomputedOrderId, startMs, finishMs, rttMs, response, ex);
        });
    }

    private void handleSubmitCompletion(
            LiveExecutionTask.SubmitOrderTask task,
            PendingOrderState pending,
            String precomputedOrderId,
            long startMs,
            long finishMs,
            long rttMs,
            ClobOrderResponse response,
            Throwable ex) {
        OrderCommand command = task.command();
        if (pending != null) {
            pending.resolved.set(true);
        }
        pendingByClientId.remove(command.clientOrderId());

        if (pending != null && pending.terminatedViaWs.get()) {
            String respId = response != null && response.orderID() != null ? response.orderID().trim() : "";
            clearOrderMapping(command.clientOrderId(), !respId.isEmpty() ? respId : precomputedOrderId);
            return;
        }

        if (ex != null || response == null) {
            clearOrderMapping(command.clientOrderId(), precomputedOrderId);
            String msg = ex != null && ex.getMessage() != null ? ex.getMessage() : "CLOB REST failure";
            emitReport(task.instanceId(), new ExecutionReport(
                    command.clientOrderId(),
                    "",
                    "REJECTED",
                    BigDecimal.ZERO,
                    BigDecimal.ZERO,
                    finishMs,
                    msg,
                    false
            ), rttMs);
            return;
        }

        String clobOrderId = response.orderID() != null ? response.orderID().trim() : "";
        String respStatus = response.status() != null ? response.status().trim() : "";
        if (!clobOrderId.isEmpty() && pending != null) {
            pending.clobOrderId.set(clobOrderId);
        }
        String normPre = normalizeClobId(precomputedOrderId);
        String normResp = normalizeClobId(clobOrderId);
        if (!normPre.isEmpty() && !normResp.isEmpty() && !normPre.equals(normResp)) {
            clobToOwner.remove(normPre);
        }
        String effectiveClobId = !clobOrderId.isEmpty() ? clobOrderId : precomputedOrderId;

        if (!response.success()) {
            clearOrderMapping(command.clientOrderId(), effectiveClobId);
            String err = (response.errorMsg() != null && !response.errorMsg().isBlank())
                    ? response.errorMsg()
                    : ("Order status: " + response.status());
            emitReport(task.instanceId(), new ExecutionReport(
                    command.clientOrderId(),
                    clobOrderId,
                    "REJECTED",
                    BigDecimal.ZERO,
                    BigDecimal.ZERO,
                    finishMs,
                    err,
                    false
            ), rttMs);
            return;
        }

        String sideLabel = task.isBuy() ? "BUY" : "SELL";
        double actualShares = response.filledShares(sideLabel);
        boolean isLiveResting = "live".equalsIgnoreCase(respStatus)
                || "delayed".equalsIgnoreCase(respStatus)
                || (command.orderType().isRestingCapable() && !effectiveClobId.isEmpty());
        boolean cancelWasRequested = pending != null && pending.cancelRequested.get();

        if (actualShares > 0.0) {
            int avgMc = response.avgPriceMc(sideLabel);
            double fillPrice = avgMc > 0 ? (avgMc / 1_000.0) : (task.limitPriceMc() / 1_000.0);
            double filledShares = task.isBuy() ? actualShares : Math.min(task.normalizedShares(), actualShares);
            double feeUsd = PolymarketFeeSchedule.computeFeeUsd(
                    filledShares, fillPrice, PolymarketFeeSchedule.CURRENT_TAKER_FEE_RATE);
            double signedDeltaUsd = task.isBuy()
                    ? -(filledShares * fillPrice + feeUsd)
                    : (filledShares * fillPrice - feeUsd);
            if (localFillListener != null) {
                localFillListener.accept(new LocalRestFill(
                        effectiveClobId, task.instanceId(), task.isBuy(), filledShares, fillPrice, signedDeltaUsd, finishMs));
            }

            boolean partialWithRest = isLiveResting && !effectiveClobId.isEmpty()
                    && (filledShares + 1e-9 < task.normalizedShares());
            if (partialWithRest) {
                registerOrderOwner(task.instanceId(), command.clientOrderId(), effectiveClobId);
            } else {
                clearOrderMapping(command.clientOrderId(), effectiveClobId);
            }

            emitReport(task.instanceId(), new ExecutionReport(
                    command.clientOrderId(),
                    effectiveClobId,
                    partialWithRest ? "PARTIALLY_FILLED" : "FILLED",
                    BigDecimal.valueOf(fillPrice),
                    BigDecimal.valueOf(filledShares),
                    finishMs,
                    partialWithRest ? "Partial taker match, remainder resting" : "Matched on Polymarket CLOB",
                    false
            ), rttMs);

            if (partialWithRest && cancelWasRequested) {
                dispatchAutoCancelAfterInFlight(
                        task.instanceId(), command.clientOrderId(), effectiveClobId, task.marketContext());
            }
            return;
        }

        if (isLiveResting && !effectiveClobId.isEmpty()) {
            registerOrderOwner(task.instanceId(), command.clientOrderId(), effectiveClobId);
            emitReport(task.instanceId(), new ExecutionReport(
                    command.clientOrderId(),
                    effectiveClobId,
                    "NEW",
                    BigDecimal.ZERO,
                    BigDecimal.ZERO,
                    finishMs,
                    "Maker order resting on Polymarket CLOB (status=" + respStatus + ")",
                    false
            ), rttMs);
            if (cancelWasRequested) {
                dispatchAutoCancelAfterInFlight(
                        task.instanceId(), command.clientOrderId(), effectiveClobId, task.marketContext());
            }
            return;
        }

        clearOrderMapping(command.clientOrderId(), effectiveClobId);
        String err = (response.errorMsg() != null && !response.errorMsg().isBlank())
                ? response.errorMsg()
                : ("Order status: " + response.status());
        emitReport(task.instanceId(), new ExecutionReport(
                command.clientOrderId(),
                clobOrderId,
                "REJECTED",
                BigDecimal.ZERO,
                BigDecimal.ZERO,
                finishMs,
                err,
                false
        ), rttMs);
    }

    private void dispatchAutoCancelAfterInFlight(
            String instanceId,
            String clientOrderId,
            String clobOrderId,
            LiveMarketTelemetryContext mktCtx) {
        if (clientOrderId != null && !autoCancelInFlightClientIds.add(clientOrderId)) {
            return;
        }
        long startMs = System.currentTimeMillis();
        long t1Ns = System.nanoTime();
        if (latencyTracker != null) {
            LiveMarketTelemetryContext ctx = mktCtx != null ? mktCtx : LiveMarketTelemetryContext.EMPTY;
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
                    true
            );
        }
        inFlightHttpCount.incrementAndGet();
        clobRestClient.cancelOrderAsync(clobOrderId).whenComplete((resp, ex) -> {
            if (clientOrderId != null) {
                autoCancelInFlightClientIds.remove(clientOrderId);
            }
            long t2Ns = System.nanoTime();
            inFlightHttpCount.decrementAndGet();
            long finishMs = System.currentTimeMillis();
            long rttMs = Math.max(0L, finishMs - startMs);
            if (latencyTracker != null) {
                boolean cancelOk = ex == null && resp != null
                        && (resp.isCanceled(clobOrderId) || resp.isAlreadyGoneFromBook(clobOrderId));
                String outcome = cancelOk ? "OK" : (ex != null ? "ERROR" : "CANCEL_REJECTED");
                latencyTracker.onHttpCompleted(clobOrderId, OrderLatencyCategory.MAKER_CANCEL, t2Ns, cancelOk, outcome);
            }
            if (ex != null) {
                emitReport(instanceId, new ExecutionReport(
                        clientOrderId,
                        clobOrderId,
                        "CANCEL_REJECTED",
                        BigDecimal.ZERO,
                        BigDecimal.ZERO,
                        finishMs,
                        ex.getMessage() != null ? ex.getMessage() : "Auto-cancel transport error",
                        false
                ), rttMs);
                return;
            }
            if (resp != null && (resp.isCanceled(clobOrderId) || resp.isAlreadyGoneFromBook(clobOrderId))) {
                clearOrderMapping(clientOrderId, clobOrderId);
                emitReport(instanceId, new ExecutionReport(
                        clientOrderId,
                        clobOrderId,
                        "CANCELLED",
                        BigDecimal.ZERO,
                        BigDecimal.ZERO,
                        finishMs,
                        "Auto-cancelled in-flight order on Polymarket CLOB",
                        false
                ), rttMs);
            } else {
                String reason = resp != null ? resp.notCanceledReason(clobOrderId) : "Unknown cancel error";
                emitReport(instanceId, new ExecutionReport(
                        clientOrderId,
                        clobOrderId,
                        "CANCEL_REJECTED",
                        BigDecimal.ZERO,
                        BigDecimal.ZERO,
                        finishMs,
                        reason != null ? reason : "Cancel rejected",
                        false
                ), rttMs);
            }
        });
    }

    private void handleCancel(LiveExecutionTask.CancelOrderTask task) {
        if (task == null || task.clientOrderId() == null || task.clientOrderId().isBlank()) {
            return;
        }
        if (autoCancelInFlightClientIds.contains(task.clientOrderId())) {
            return;
        }
        PendingOrderState inFlight = pendingByClientId.get(task.clientOrderId());
        if (inFlight != null && !inFlight.resolved.get()) {
            inFlight.cancelRequested.set(true);
            return;
        }
        String clobOrderId = resolveClobOrderId(task.clientOrderId(), task.clobOrderId());
        if (clobOrderId == null || clobOrderId.isBlank()) {
            Log.debugf("Skipping LIVE cancel for %s (%s): no CLOB order ID mapped yet (flagged if in-flight)",
                    task.clientOrderId(), task.instanceId());
            return;
        }
        long startMs = System.currentTimeMillis();
        long t1Ns = System.nanoTime();
        if (latencyTracker != null) {
            LiveMarketTelemetryContext mktCtx = task.marketContext();
            latencyTracker.registerInFlight(
                    clobOrderId,
                    OrderLatencyCategory.MAKER_CANCEL,
                    OrderLatencySource.LIVE_ORDER,
                    task.instanceId(),
                    mktCtx.timeframe(),
                    mktCtx.tauMs(),
                    mktCtx.wsMarketLagMs(),
                    t1Ns,
                    t1Ns,
                    true
            );
        }
        inFlightHttpCount.incrementAndGet();
        clobRestClient.cancelOrderAsync(clobOrderId).whenComplete((resp, ex) -> {
            long t2Ns = System.nanoTime();
            inFlightHttpCount.decrementAndGet();
            long finishMs = System.currentTimeMillis();
            long rttMs = Math.max(0L, finishMs - startMs);
            if (latencyTracker != null) {
                boolean cancelOk = ex == null && resp != null
                        && (resp.isCanceled(clobOrderId) || resp.isAlreadyGoneFromBook(clobOrderId));
                String outcome = cancelOk ? "OK" : (ex != null ? "ERROR" : "CANCEL_REJECTED");
                latencyTracker.onHttpCompleted(clobOrderId, OrderLatencyCategory.MAKER_CANCEL, t2Ns, cancelOk, outcome);
            }
            if (ex != null) {
                Log.errorf("Failed to cancel CLOB order %s (%s): %s", task.clientOrderId(), clobOrderId, ex.getMessage());
                emitReport(task.instanceId(), new ExecutionReport(
                        task.clientOrderId(),
                        clobOrderId,
                        "CANCEL_REJECTED",
                        BigDecimal.ZERO,
                        BigDecimal.ZERO,
                        finishMs,
                        ex.getMessage() != null ? ex.getMessage() : "Cancel transport error",
                        false
                ), rttMs);
                return;
            }
            if (resp != null && (resp.isCanceled(clobOrderId) || resp.isAlreadyGoneFromBook(clobOrderId))) {
                clearOrderMapping(task.clientOrderId(), clobOrderId);
                emitReport(task.instanceId(), new ExecutionReport(
                        task.clientOrderId(),
                        clobOrderId,
                        "CANCELLED",
                        BigDecimal.ZERO,
                        BigDecimal.ZERO,
                        finishMs,
                        "Order cancelled on Polymarket CLOB",
                        false
                ), rttMs);
            } else {
                String reason = resp != null ? resp.notCanceledReason(clobOrderId) : "Unknown cancel error";
                emitReport(task.instanceId(), new ExecutionReport(
                        task.clientOrderId(),
                        clobOrderId,
                        "CANCEL_REJECTED",
                        BigDecimal.ZERO,
                        BigDecimal.ZERO,
                        finishMs,
                        reason != null ? reason : "Cancel rejected",
                        false
                ), rttMs);
            }
        });
    }

    private void handleCancelBatch(LiveExecutionTask.CancelOrdersBatchTask task) {
        List<String> clientIds = task.clientOrderIds();
        List<String> explicitClobIds = task.clobOrderIds();
        if (clientIds == null || clientIds.isEmpty()) {
            return;
        }
        Map<String, String> batchClobToClient = new LinkedHashMap<>(clientIds.size());
        for (int i = 0, n = clientIds.size(); i < n; i++) {
            String clientId = clientIds.get(i);
            if (clientId == null || clientId.isBlank() || autoCancelInFlightClientIds.contains(clientId)) {
                continue;
            }
            PendingOrderState inFlight = pendingByClientId.get(clientId);
            if (inFlight != null && !inFlight.resolved.get()) {
                inFlight.cancelRequested.set(true);
                continue;
            }
            String explicitClob = (explicitClobIds != null && i < explicitClobIds.size()) ? explicitClobIds.get(i) : "";
            String clobId = resolveClobOrderId(clientId, explicitClob);
            if (clobId != null && !clobId.isBlank()) {
                batchClobToClient.putIfAbsent(clobId.trim(), clientId);
            } else {
                Log.debugf("Skipping LIVE batch cancel item %s (%s): no CLOB order ID mapped yet",
                        clientId, task.instanceId());
            }
        }
        if (batchClobToClient.isEmpty()) {
            return;
        }
        if (batchClobToClient.size() == 1) {
            Map.Entry<String, String> only = batchClobToClient.entrySet().iterator().next();
            handleCancel(new LiveExecutionTask.CancelOrderTask(
                    task.instanceId(),
                    only.getValue(),
                    only.getKey(),
                    task.cancelTimestampMs(),
                    task.marketContext()
            ));
            return;
        }

        List<String> batch = List.copyOf(batchClobToClient.keySet());
        long startMs = System.currentTimeMillis();
        long t1Ns = System.nanoTime();
        if (latencyTracker != null) {
            LiveMarketTelemetryContext mktCtx = task.marketContext();
            for (int i = 0, n = batch.size(); i < n; i++) {
                latencyTracker.registerInFlight(
                        batch.get(i),
                        OrderLatencyCategory.MAKER_CANCEL,
                        OrderLatencySource.LIVE_ORDER,
                        task.instanceId(),
                        mktCtx.timeframe(),
                        mktCtx.tauMs(),
                        mktCtx.wsMarketLagMs(),
                        t1Ns,
                        t1Ns,
                        true
                );
            }
        }
        inFlightHttpCount.incrementAndGet();
        clobRestClient.cancelOrdersAsync(batch).whenComplete((resp, ex) -> {
            long t2Ns = System.nanoTime();
            inFlightHttpCount.decrementAndGet();
            long finishMs = System.currentTimeMillis();
            long rttMs = Math.max(0L, finishMs - startMs);
            if (latencyTracker != null) {
                for (int i = 0, n = batch.size(); i < n; i++) {
                    String reqClobId = batch.get(i);
                    boolean cancelOk = ex == null && resp != null
                            && (resp.isCanceled(reqClobId) || resp.isAlreadyGoneFromBook(reqClobId));
                    String outcome = cancelOk ? "OK" : (ex != null ? "ERROR" : "CANCEL_REJECTED");
                    latencyTracker.onHttpCompleted(reqClobId, OrderLatencyCategory.MAKER_CANCEL, t2Ns, cancelOk, outcome);
                }
            }
            if (ex != null) {
                Log.errorf("Failed to batch-cancel %d orders for %s via DELETE /orders: %s",
                        batch.size(), task.instanceId(), ex.getMessage());
                String errMsg = ex.getMessage() != null ? ex.getMessage() : "Batch cancel transport error";
                for (Map.Entry<String, String> entry : batchClobToClient.entrySet()) {
                    emitReport(task.instanceId(), new ExecutionReport(
                            entry.getValue(),
                            entry.getKey(),
                            "CANCEL_REJECTED",
                            BigDecimal.ZERO,
                            BigDecimal.ZERO,
                            finishMs,
                            errMsg,
                            false
                    ), rttMs);
                }
                return;
            }
            for (Map.Entry<String, String> entry : batchClobToClient.entrySet()) {
                String reqClobId = entry.getKey();
                String clientOrderId = entry.getValue();
                if (resp != null && (resp.isCanceled(reqClobId) || resp.isAlreadyGoneFromBook(reqClobId))) {
                    clearOrderMapping(clientOrderId, reqClobId);
                    emitReport(task.instanceId(), new ExecutionReport(
                            clientOrderId,
                            reqClobId,
                            "CANCELLED",
                            BigDecimal.ZERO,
                            BigDecimal.ZERO,
                            finishMs,
                            "Orders batch-cancelled on Polymarket CLOB",
                            false
                    ), rttMs);
                } else {
                    String reason = resp != null ? resp.notCanceledReason(reqClobId) : "Unknown batch cancel error";
                    emitReport(task.instanceId(), new ExecutionReport(
                            clientOrderId,
                            reqClobId,
                            "CANCEL_REJECTED",
                            BigDecimal.ZERO,
                            BigDecimal.ZERO,
                            finishMs,
                            reason != null ? reason : "Batch cancel rejected",
                            false
                    ), rttMs);
                }
            }
        });
    }

    private void handleCancelStrategy(LiveExecutionTask.CancelStrategyOrdersTask task) {
        Set<String> clobIds = new LinkedHashSet<>();
        if (task.knownClobOrderIds() != null) {
            for (String id : task.knownClobOrderIds()) {
                if (id != null && !id.isBlank()) {
                    clobIds.add(id.trim());
                }
            }
        }
        if (task.clientOrderIds() != null) {
            for (String clientId : task.clientOrderIds()) {
                PendingOrderState inFlight = pendingByClientId.get(clientId);
                if (inFlight != null && !inFlight.resolved.get()) {
                    inFlight.cancelRequested.set(true);
                    continue;
                }
                String resolved = resolveClobOrderId(clientId, "");
                if (resolved != null && !resolved.isBlank()) {
                    clobIds.add(resolved);
                }
            }
        }
        if (task.instanceId() != null) {
            for (Map.Entry<String, OrderOwner> entry : clobToOwner.entrySet()) {
                OrderOwner owner = entry.getValue();
                if (task.instanceId().equals(owner.instanceId())) {
                    PendingOrderState inFlight = pendingByClientId.get(owner.clientOrderId());
                    if (inFlight != null && !inFlight.resolved.get()) {
                        inFlight.cancelRequested.set(true);
                        continue;
                    }
                    String exactClobId = clientToClobOrderId.getOrDefault(owner.clientOrderId(), entry.getKey());
                    clobIds.add(exactClobId);
                }
            }
        }
        if (clobIds.isEmpty()) {
            return;
        }

        List<String> batch = new ArrayList<>(clobIds);
        long startMs = System.currentTimeMillis();
        long t1Ns = System.nanoTime();
        if (latencyTracker != null) {
            LiveMarketTelemetryContext mktCtx = task.marketContext();
            for (String reqClobId : batch) {
                latencyTracker.registerInFlight(
                        reqClobId,
                        OrderLatencyCategory.MAKER_CANCEL,
                        OrderLatencySource.LIVE_ORDER,
                        task.instanceId(),
                        mktCtx.timeframe(),
                        mktCtx.tauMs(),
                        mktCtx.wsMarketLagMs(),
                        t1Ns,
                        t1Ns,
                        true
                );
            }
        }
        inFlightHttpCount.incrementAndGet();
        clobRestClient.cancelOrdersAsync(batch).whenComplete((resp, ex) -> {
            long t2Ns = System.nanoTime();
            inFlightHttpCount.decrementAndGet();
            long finishMs = System.currentTimeMillis();
            long rttMs = Math.max(0L, finishMs - startMs);
            if (latencyTracker != null) {
                for (String reqClobId : batch) {
                    boolean cancelOk = ex == null && resp != null
                            && (resp.isCanceled(reqClobId) || resp.isAlreadyGoneFromBook(reqClobId));
                    String outcome = cancelOk ? "OK" : (ex != null ? "ERROR" : "CANCEL_REJECTED");
                    latencyTracker.onHttpCompleted(reqClobId, OrderLatencyCategory.MAKER_CANCEL, t2Ns, cancelOk, outcome);
                }
            }
            if (ex != null) {
                Log.errorf("Failed to batch-cancel orders for instance %s via DELETE /orders: %s",
                        task.instanceId(), ex.getMessage());
                for (String reqClobId : batch) {
                    OrderOwner owner = resolveOwner(reqClobId);
                    String resolvedClientId = owner != null ? owner.clientOrderId() : findClientIdForClob(reqClobId);
                    String resolvedInstanceId = owner != null ? owner.instanceId() : task.instanceId();
                    if (resolvedClientId != null) {
                        emitReport(resolvedInstanceId, new ExecutionReport(
                                resolvedClientId,
                                reqClobId,
                                "CANCEL_REJECTED",
                                BigDecimal.ZERO,
                                BigDecimal.ZERO,
                                finishMs,
                                ex.getMessage() != null ? ex.getMessage() : "Batch cancel transport error",
                                false
                        ), rttMs);
                    }
                }
                return;
            }
            if (resp != null) {
                for (String reqClobId : batch) {
                    OrderOwner owner = resolveOwner(reqClobId);
                    String resolvedClientId = owner != null ? owner.clientOrderId() : findClientIdForClob(reqClobId);
                    String resolvedInstanceId = owner != null ? owner.instanceId() : task.instanceId();
                    if (resp.isCanceled(reqClobId) || resp.isAlreadyGoneFromBook(reqClobId)) {
                        clearOrderMapping(resolvedClientId, reqClobId);
                        if (resolvedClientId != null) {
                            emitReport(resolvedInstanceId, new ExecutionReport(
                                    resolvedClientId,
                                    reqClobId,
                                    "CANCELLED",
                                    BigDecimal.ZERO,
                                    BigDecimal.ZERO,
                                    finishMs,
                                    "Strategy batch cancelled via DELETE /orders",
                                    false
                            ), rttMs);
                        }
                    } else if (resolvedClientId != null) {
                        String reason = resp.notCanceledReason(reqClobId);
                        emitReport(resolvedInstanceId, new ExecutionReport(
                                resolvedClientId,
                                reqClobId,
                                "CANCEL_REJECTED",
                                BigDecimal.ZERO,
                                BigDecimal.ZERO,
                                finishMs,
                                reason != null ? reason : "Batch cancel rejected",
                                false
                        ), rttMs);
                    }
                }
            }
        });
    }

    private void handleCancelAllGlobal(LiveExecutionTask.CancelAllGlobalOrdersTask task) {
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
                        outcome
                ));
            }
            if (ex != null) {
                Log.errorf("Failed to cancel all global CLOB orders via DELETE /cancel-all: %s", ex.getMessage());
                return;
            }
            if (resp != null && resp.canceled() != null) {
                for (String canceledClobId : resp.canceled()) {
                    OrderOwner owner = clobToOwner.remove(normalizeClobId(canceledClobId));
                    if (owner != null) {
                        clientToClobOrderId.remove(owner.clientOrderId());
                        pendingByClientId.remove(owner.clientOrderId());
                        emitReport(owner.instanceId(), new ExecutionReport(
                                owner.clientOrderId(),
                                canceledClobId,
                                "CANCELLED",
                                BigDecimal.ZERO,
                                BigDecimal.ZERO,
                                finishMs,
                                "Global cancel via DELETE /cancel-all",
                                false
                        ), rttMs);
                    }
                }
            }
        });
    }

    private String resolveClobOrderId(String clientOrderId, String explicitClobOrderId) {
        if (explicitClobOrderId != null && !explicitClobOrderId.isBlank()) {
            return explicitClobOrderId.trim();
        }
        String mapped = clientOrderId != null ? clientToClobOrderId.get(clientOrderId) : null;
        if (mapped != null && !mapped.isBlank()) {
            return mapped;
        }
        PendingOrderState pending = clientOrderId != null ? pendingByClientId.get(clientOrderId) : null;
        return pending != null ? pending.clobOrderId.get() : "";
    }

    private String findClientIdForClob(String clobOrderId) {
        String norm = normalizeClobId(clobOrderId);
        if (norm.isEmpty()) {
            return null;
        }
        for (Map.Entry<String, String> entry : clientToClobOrderId.entrySet()) {
            if (norm.equals(normalizeClobId(entry.getValue()))) {
                return entry.getKey();
            }
        }
        return null;
    }

    private void registerOrderOwner(String instanceId, String clientOrderId, String clobOrderId) {
        clientToClobOrderId.put(clientOrderId, clobOrderId);
        clobToOwner.put(normalizeClobId(clobOrderId), new OrderOwner(instanceId, clientOrderId));
    }

    private static OrderLatencyCategory classifyOrderCategory(OrderCommand command) {
        return (command != null && command.orderType() != null && command.orderType().isRestingCapable())
                ? OrderLatencyCategory.MAKER_PLACE
                : OrderLatencyCategory.TAKER_ORDER;
    }

    private static String normalizeClobId(String id) {
        return id == null ? "" : id.trim().toLowerCase(Locale.ROOT);
    }

    private void emitReport(String instanceId, ExecutionReport report, long rttMs) {
        long ts = report.timestampMs() > 0L ? report.timestampMs() : System.currentTimeMillis();
        reportQueue.offer(new CompletedExecution(instanceId, report, ts, rttMs));
        if (reportQueueWakeup != null) {
            reportQueueWakeup.run();
        }
    }
}
