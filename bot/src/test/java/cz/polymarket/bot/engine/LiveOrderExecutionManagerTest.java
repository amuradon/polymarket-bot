package cz.polymarket.bot.engine;

import com.fasterxml.jackson.databind.ObjectMapper;
import cz.polymarket.bot.collector.storage.DailyOrderLatencyStorageManager;
import cz.polymarket.bot.connector.polymarket.auth.PolymarketCredentials;
import cz.polymarket.bot.connector.polymarket.clob.ClobCancelResponse;
import cz.polymarket.bot.connector.polymarket.clob.ClobOrderEnvelope;
import cz.polymarket.bot.connector.polymarket.clob.ClobOrderResponse;
import cz.polymarket.bot.connector.polymarket.clob.PolymarketClobRestClient;
import cz.polymarket.bot.connector.polymarket.clob.PolymarketEip712Signer;
import cz.polymarket.bot.domain.Timeframe;
import cz.polymarket.bot.engine.clob.ClobWireProtocol.ClobWireUserTradeEvent;
import cz.polymarket.bot.monitoring.OrderLatencyTracker;
import cz.polymarket.bot.strategy.OrderCommand;
import cz.polymarket.bot.strategy.OrderType;
import cz.polymarket.bot.strategy.TradeDirection;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.net.http.HttpClient;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Deterministic unit tests for {@link LiveOrderExecutionManager} batch cancellation ({@code DELETE /orders})
 * and asynchronous order lifecycle routing.
 */
class LiveOrderExecutionManagerTest {

    private static final String TEST_PRIV_KEY = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    private static final String TEST_TOKEN_UP = "123456789012345678901234567890";

    private static final class RecordingClobRestClient extends PolymarketClobRestClient {
        final List<String> singleCancelIds = new ArrayList<>();
        final List<List<String>> batchCancelCalls = new ArrayList<>();
        CompletableFuture<ClobOrderResponse> nextSingleSubmitFuture;
        CompletableFuture<List<ClobOrderResponse>> nextBatchSubmitFuture;
        CompletableFuture<ClobCancelResponse> nextBatchCancelFuture;
        CompletableFuture<ClobCancelResponse> nextSingleCancelFuture;
        ClobOrderEnvelope lastSubmittedSingleEnvelope;
        List<ClobOrderEnvelope> lastSubmittedBatchEnvelopes = List.of();

        RecordingClobRestClient() {
            super("http://127.0.0.1:9999", HttpClient.newHttpClient(), new ObjectMapper(), null);
        }

        @Override
        public CompletableFuture<ClobOrderResponse> submitOrderAsync(ClobOrderEnvelope envelope) {
            this.lastSubmittedSingleEnvelope = envelope;
            if (nextSingleSubmitFuture != null) {
                CompletableFuture<ClobOrderResponse> f = nextSingleSubmitFuture;
                nextSingleSubmitFuture = null;
                return f;
            }
            PolymarketEip712Signer signer = new PolymarketEip712Signer(TEST_PRIV_KEY);
            String id = signer.computeOrderId(envelope.order());
            return CompletableFuture.completedFuture(new ClobOrderResponse("", id, "0", "0", "live", List.of(), true));
        }

        @Override
        public CompletableFuture<List<ClobOrderResponse>> submitOrdersAsync(List<ClobOrderEnvelope> envelopes) {
            this.lastSubmittedBatchEnvelopes = List.copyOf(envelopes);
            if (nextBatchSubmitFuture != null) {
                CompletableFuture<List<ClobOrderResponse>> f = nextBatchSubmitFuture;
                nextBatchSubmitFuture = null;
                return f;
            }
            PolymarketEip712Signer signer = new PolymarketEip712Signer(TEST_PRIV_KEY);
            List<ClobOrderResponse> out = new ArrayList<>(envelopes.size());
            for (ClobOrderEnvelope env : envelopes) {
                String id = signer.computeOrderId(env.order());
                out.add(new ClobOrderResponse("", id, "0", "0", "live", List.of(), true));
            }
            return CompletableFuture.completedFuture(out);
        }

        @Override
        public CompletableFuture<ClobCancelResponse> cancelOrderAsync(String orderId) {
            singleCancelIds.add(orderId);
            if (nextSingleCancelFuture != null) {
                CompletableFuture<ClobCancelResponse> f = nextSingleCancelFuture;
                nextSingleCancelFuture = null;
                return f;
            }
            return CompletableFuture.completedFuture(new ClobCancelResponse(List.of(orderId), Map.of()));
        }

        @Override
        public CompletableFuture<ClobCancelResponse> cancelOrdersAsync(List<String> orderIds) {
            batchCancelCalls.add(List.copyOf(orderIds));
            if (nextBatchCancelFuture != null) {
                CompletableFuture<ClobCancelResponse> f = nextBatchCancelFuture;
                nextBatchCancelFuture = null;
                return f;
            }
            return CompletableFuture.completedFuture(new ClobCancelResponse(List.copyOf(orderIds), Map.of()));
        }
    }

    private static PolymarketCredentials testCredentials(PolymarketEip712Signer signer) {
        String eoa = signer.getSignerEoaAddress();
        return new PolymarketCredentials(
                TEST_PRIV_KEY,
                "00000000-0000-0000-0000-000000000001",
                "pass",
                "c2VjcmV0",
                eoa,
                eoa,
                eoa,
                ""
        );
    }

    @Test
    void enqueueCancelBatchDispatchesSingleDeleteOrdersCallAndEmitsPerOrderReports(@TempDir Path tempDir) {
        RecordingClobRestClient restClient = new RecordingClobRestClient();
        PolymarketEip712Signer signer = new PolymarketEip712Signer(TEST_PRIV_KEY);
        PolymarketCredentials creds = testCredentials(signer);
        ConcurrentLinkedQueue<LiveOrderExecutionManager.CompletedExecution> reports = new ConcurrentLinkedQueue<>();
        OrderLatencyTracker tracker = new OrderLatencyTracker(
                new DailyOrderLatencyStorageManager(tempDir.toString(), new ObjectMapper()));

        // Run inline (worker not started) for 100% deterministic single-threaded execution
        LiveOrderExecutionManager mgr = new LiveOrderExecutionManager(
                restClient,
                () -> creds,
                () -> signer,
                reports,
                () -> {
                },
                fill -> {
                },
                tracker
        );

        long t0 = 1_796_770_000_000L;
        LiveOrderExecutionManager.LiveMarketTelemetryContext mktCtx =
                new LiveOrderExecutionManager.LiveMarketTelemetryContext("5m", 120_000L, 12L);

        List<LiveOrderExecutionManager.LiveExecutionTask.SubmitOrderTask> submits = new ArrayList<>();
        for (int i = 1; i <= 3; i++) {
            OrderCommand cmd = new OrderCommand(
                    "pm5-u-" + i, "mkt", "UP", Timeframe.FIVE_MINUTES, "BUY",
                    BigDecimal.valueOf(0.50 - i * 0.01), BigDecimal.valueOf(6), OrderType.GTC_POST_ONLY);
            submits.add(new LiveOrderExecutionManager.LiveExecutionTask.SubmitOrderTask(
                    "inst-5m", cmd, TradeDirection.UP, true, 500 - i * 10, 6.0, t0, TEST_TOKEN_UP, mktCtx));
        }
        mgr.enqueueSubmitBatch(new LiveOrderExecutionManager.LiveExecutionTask.SubmitOrdersBatchTask("inst-5m", submits, t0));
        assertThat(reports).hasSize(3);
        List<String> clobIds = reports.stream().map(c -> c.report().exchangeOrderId()).toList();
        reports.clear();

        // Simulate partial race: order 1 & 2 canceled, order 3 rejected with transient error
        CompletableFuture<ClobCancelResponse> batchCancelFuture = new CompletableFuture<>();
        restClient.nextBatchCancelFuture = batchCancelFuture;

        mgr.enqueueCancelBatch(new LiveOrderExecutionManager.LiveExecutionTask.CancelOrdersBatchTask(
                "inst-5m",
                List.of("pm5-u-1", "pm5-u-2", "pm5-u-3"),
                clobIds,
                t0 + 200L,
                mktCtx
        ));

        assertThat(restClient.singleCancelIds).isEmpty();
        assertThat(restClient.batchCancelCalls).hasSize(1);
        assertThat(restClient.batchCancelCalls.getFirst()).containsExactlyElementsOf(clobIds);

        batchCancelFuture.complete(new ClobCancelResponse(
                List.of(clobIds.get(0)),
                Map.of(
                        clobIds.get(1), "order already matched",
                        clobIds.get(2), "internal rate limit"
                )
        ));

        // Order 1 explicitly canceled -> CANCELLED immediately; Order 2 ("already matched") -> held in AWAITING_WS_RESOLUTION
        // (emitting NEITHER premature CANCELLED nor CANCEL_REJECTED!); Order 3 ("internal rate limit") -> CANCEL_REJECTED.
        assertThat(reports).hasSize(2);
        assertThat(reports).extracting(c -> c.report().clientOrderId() + ":" + c.report().status())
                .containsExactly("pm5-u-1:CANCELLED", "pm5-u-3:CANCEL_REJECTED");
        assertThat(mgr.getProtocolCoordinator().getAmbiguousCancelCount()).isEqualTo(1L);

        // Late /ws/user TRADE for Order 2 arrives -> resolves AWAITING_WS_RESOLUTION into FILLED (zero orphaned shares!)
        assertThat(mgr.onUserTradeEvent(new ClobWireUserTradeEvent(
                "tr-u2", clobIds.get(1), TEST_TOKEN_UP, true, true, 0.48, 6.0, 0, "MATCHED", t0 + 350L))).isTrue();
        assertThat(reports).hasSize(3);
        assertThat(reports).extracting(c -> c.report().clientOrderId() + ":" + c.report().status())
                .containsExactly("pm5-u-1:CANCELLED", "pm5-u-3:CANCEL_REJECTED", "pm5-u-2:FILLED");

        // Deliver /ws/user acks so OrderLatencyTracker finalizes all 3 MAKER_CANCEL samples immediately
        long wsNs = System.nanoTime();
        tracker.onUserWsEvent(clobIds.get(0), "CANCELLATION", wsNs);
        tracker.onUserWsEvent(clobIds.get(1), "TRADE", wsNs);
        int recordedMakerCancels = tracker.query(
                        0L, System.currentTimeMillis() + 5_000L, "LIVE_ORDER", "5m", "RAW", 0, false, 10, false, null)
                .summary().get("MAKER_CANCEL").count();
        assertThat(recordedMakerCancels).isEqualTo(3);
    }

    @Test
    void mixedInFlightAndRestingBatchCombinesIntoSingleDeleteOrdersAndPreservesMappingOnTransportError(
            @TempDir Path tempDir) {
        RecordingClobRestClient restClient = new RecordingClobRestClient();
        PolymarketEip712Signer signer = new PolymarketEip712Signer(TEST_PRIV_KEY);
        PolymarketCredentials creds = testCredentials(signer);
        ConcurrentLinkedQueue<LiveOrderExecutionManager.CompletedExecution> reports = new ConcurrentLinkedQueue<>();
        OrderLatencyTracker tracker = new OrderLatencyTracker(
                new DailyOrderLatencyStorageManager(tempDir.toString(), new ObjectMapper()));

        LiveOrderExecutionManager mgr = new LiveOrderExecutionManager(
                restClient, () -> creds, () -> signer, reports, () -> {
                }, fill -> {
                }, tracker);

        long t0 = 1_796_770_100_000L;
        LiveOrderExecutionManager.LiveMarketTelemetryContext mktCtx =
                new LiveOrderExecutionManager.LiveMarketTelemetryContext("5m", 100_000L, 10L);

        // 1. Place 2 resting orders first so we can also test transport-exception retry
        List<LiveOrderExecutionManager.LiveExecutionTask.SubmitOrderTask> restingSubmits = List.of(
                new LiveOrderExecutionManager.LiveExecutionTask.SubmitOrderTask(
                        "inst-5m",
                        new OrderCommand("pm5-r-1", "mkt", "UP", Timeframe.FIVE_MINUTES, "BUY",
                                BigDecimal.valueOf(0.45), BigDecimal.valueOf(6), OrderType.GTC_POST_ONLY),
                        TradeDirection.UP, true, 450, 6.0, t0, TEST_TOKEN_UP, mktCtx),
                new LiveOrderExecutionManager.LiveExecutionTask.SubmitOrderTask(
                        "inst-5m",
                        new OrderCommand("pm5-r-2", "mkt", "UP", Timeframe.FIVE_MINUTES, "BUY",
                                BigDecimal.valueOf(0.44), BigDecimal.valueOf(6), OrderType.GTC_POST_ONLY),
                        TradeDirection.UP, true, 440, 6.0, t0, TEST_TOKEN_UP, mktCtx)
        );
        mgr.enqueueSubmitBatch(new LiveOrderExecutionManager.LiveExecutionTask.SubmitOrdersBatchTask("inst-5m", restingSubmits, t0));
        assertThat(reports).hasSize(2);
        List<String> restingClobIds = reports.stream().map(c -> c.report().exchangeOrderId()).toList();
        reports.clear();

        // Transport failure on batch cancel emits CANCEL_REJECTED while retaining ID mappings for subsequent retry
        CompletableFuture<ClobCancelResponse> failedBatch = new CompletableFuture<>();
        failedBatch.completeExceptionally(new IllegalStateException("Simulated socket reset"));
        restClient.nextBatchCancelFuture = failedBatch;
        mgr.enqueueCancelBatch(new LiveOrderExecutionManager.LiveExecutionTask.CancelOrdersBatchTask(
                "inst-5m", List.of("pm5-r-1", "pm5-r-2"), List.of("", ""), t0 + 50L, mktCtx));
        assertThat(reports).extracting(c -> c.report().clientOrderId() + ":" + c.report().status())
                .containsExactly("pm5-r-1:CANCEL_REJECTED", "pm5-r-2:CANCEL_REJECTED");
        reports.clear();

        // Retry with empty explicit CLOB IDs resolves preserved internal mappings and succeeds
        mgr.enqueueCancelBatch(new LiveOrderExecutionManager.LiveExecutionTask.CancelOrdersBatchTask(
                "inst-5m", List.of("pm5-r-1", "pm5-r-2"), List.of("", ""), t0 + 100L, mktCtx));
        assertThat(reports).extracting(c -> c.report().clientOrderId() + ":" + c.report().status())
                .containsExactly("pm5-r-1:CANCELLED", "pm5-r-2:CANCELLED");
        assertThat(restClient.batchCancelCalls).hasSize(2);
        assertThat(restClient.batchCancelCalls.get(1)).containsExactlyElementsOf(restingClobIds);
        reports.clear();
        restClient.singleCancelIds.clear();
        restClient.batchCancelCalls.clear();

        // 2. Place 1 resting order (pm5-m-1) and 2 signed in-flight orders (pm5-m-2, pm5-m-3)
        mgr.enqueueSubmit(new LiveOrderExecutionManager.LiveExecutionTask.SubmitOrderTask(
                "inst-5m",
                new OrderCommand("pm5-m-1", "mkt", "UP", Timeframe.FIVE_MINUTES, "BUY",
                        BigDecimal.valueOf(0.43), BigDecimal.valueOf(6), OrderType.GTC_POST_ONLY),
                TradeDirection.UP, true, 430, 6.0, t0 + 150L, TEST_TOKEN_UP, mktCtx));
        assertThat(reports).hasSize(1);
        String m1ClobId = reports.poll().report().exchangeOrderId();

        CompletableFuture<List<ClobOrderResponse>> slowSubmit = new CompletableFuture<>();
        restClient.nextBatchSubmitFuture = slowSubmit;
        mgr.enqueueSubmitBatch(new LiveOrderExecutionManager.LiveExecutionTask.SubmitOrdersBatchTask(
                "inst-5m",
                List.of(
                        new LiveOrderExecutionManager.LiveExecutionTask.SubmitOrderTask(
                                "inst-5m",
                                new OrderCommand("pm5-m-2", "mkt", "UP", Timeframe.FIVE_MINUTES, "BUY",
                                        BigDecimal.valueOf(0.42), BigDecimal.valueOf(6), OrderType.GTC_POST_ONLY),
                                TradeDirection.UP, true, 420, 6.0, t0 + 160L, TEST_TOKEN_UP, mktCtx),
                        new LiveOrderExecutionManager.LiveExecutionTask.SubmitOrderTask(
                                "inst-5m",
                                new OrderCommand("pm5-m-3", "mkt", "UP", Timeframe.FIVE_MINUTES, "BUY",
                                        BigDecimal.valueOf(0.41), BigDecimal.valueOf(6), OrderType.GTC_POST_ONLY),
                                TradeDirection.UP, true, 410, 6.0, t0 + 160L, TEST_TOKEN_UP, mktCtx)
                ),
                t0 + 160L));

        String m2PreId = signer.computeOrderId(restClient.lastSubmittedBatchEnvelopes.get(0).order());
        String m3PreId = signer.computeOrderId(restClient.lastSubmittedBatchEnvelopes.get(1).order());

        // Batch cancel [pm5-m-1 (resting), pm5-m-2 (in-flight)] -> Phase 3 combines BOTH into ONE atomic DELETE /orders!
        mgr.enqueueCancelBatch(new LiveOrderExecutionManager.LiveExecutionTask.CancelOrdersBatchTask(
                "inst-5m", List.of("pm5-m-1", "pm5-m-2"), List.of(m1ClobId, ""), t0 + 170L, mktCtx));
        assertThat(restClient.singleCancelIds).isEmpty();
        assertThat(restClient.batchCancelCalls).hasSize(1);
        assertThat(restClient.batchCancelCalls.getFirst()).containsExactly(m1ClobId, m2PreId);
        // Both pm5-m-1 AND in-flight pm5-m-2 emit CANCELLED immediately without waiting for slowSubmit!
        assertThat(reports).extracting(c -> c.report().clientOrderId() + ":" + c.report().status())
                .containsExactly("pm5-m-1:CANCELLED", "pm5-m-2:CANCELLED");
        reports.clear();
        restClient.batchCancelCalls.clear();

        // When slowSubmit completes later, already-cancelled pm5-m-2 produces ZERO ghost NEW report and ZERO second DELETE!
        slowSubmit.complete(List.of(
                new ClobOrderResponse("", m2PreId, "0", "0", "live", List.of(), true),
                new ClobOrderResponse("", m3PreId, "0", "0", "live", List.of(), true)
        ));
        assertThat(restClient.singleCancelIds).isEmpty();
        assertThat(restClient.batchCancelCalls).isEmpty();
        assertThat(reports).extracting(c -> c.report().clientOrderId() + ":" + c.report().status())
                .containsExactly("pm5-m-3:NEW");
        assertThat(mgr.getProtocolCoordinator().resolveActiveOwner(m2PreId)).isNull();
        assertThat(mgr.getProtocolCoordinator().resolveActiveOwner(m3PreId)).isNotNull();
    }

    @Test
    void shortCircuitsPreSendCancelsWithZeroHttpTrafficAndClosesEarlyDeleteBeforePostRacesViaBackstop(
            @TempDir Path tempDir) throws Exception {
        RecordingClobRestClient restClient = new RecordingClobRestClient();
        PolymarketEip712Signer signer = new PolymarketEip712Signer(TEST_PRIV_KEY);
        PolymarketCredentials creds = testCredentials(signer);
        ConcurrentLinkedQueue<LiveOrderExecutionManager.CompletedExecution> reports = new ConcurrentLinkedQueue<>();
        OrderLatencyTracker tracker = new OrderLatencyTracker(
                new DailyOrderLatencyStorageManager(tempDir.toString(), new ObjectMapper()));

        long t0 = 1_796_770_200_000L;
        LiveOrderExecutionManager.LiveMarketTelemetryContext mktCtx =
                new LiveOrderExecutionManager.LiveMarketTelemetryContext("5m", 90_000L, 11L);

        // (A) Pre-send zero-network short-circuit on worker thread:
        //     Hold worker inside credentialsSupplier on a barrier task, enqueue a 2-order batch + cancel for order 1,
        //     then release worker -> order 1 is short-circuited with 0 HTTP calls, only order 2 is POSTed!
        java.util.concurrent.CountDownLatch workerEnteredBarrier = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch releaseBarrier = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.atomic.AtomicBoolean holdNextCreds = new java.util.concurrent.atomic.AtomicBoolean(true);

        LiveOrderExecutionManager workerMgr = new LiveOrderExecutionManager(
                restClient,
                () -> {
                    if (holdNextCreds.compareAndSet(true, false)) {
                        workerEnteredBarrier.countDown();
                        try {
                            releaseBarrier.await();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    return creds;
                },
                () -> signer,
                reports,
                () -> {
                },
                fill -> {
                },
                tracker
        );
        workerMgr.start();
        try {
            workerMgr.enqueueSubmit(new LiveOrderExecutionManager.LiveExecutionTask.SubmitOrderTask(
                    "inst-5m",
                    new OrderCommand("pm5-barrier", "mkt", "UP", Timeframe.FIVE_MINUTES, "BUY",
                            BigDecimal.valueOf(0.40), BigDecimal.valueOf(6), OrderType.GTC_POST_ONLY),
                    TradeDirection.UP, true, 400, 6.0, t0, TEST_TOKEN_UP, mktCtx));
            workerEnteredBarrier.await();

            // While worker is busy on pm5-barrier, enqueue batch [pm5-pre-1, pm5-pre-2] AND cancel pm5-pre-1!
            workerMgr.enqueueSubmitBatch(new LiveOrderExecutionManager.LiveExecutionTask.SubmitOrdersBatchTask(
                    "inst-5m",
                    List.of(
                            new LiveOrderExecutionManager.LiveExecutionTask.SubmitOrderTask(
                                    "inst-5m",
                                    new OrderCommand("pm5-pre-1", "mkt", "UP", Timeframe.FIVE_MINUTES, "BUY",
                                            BigDecimal.valueOf(0.45), BigDecimal.valueOf(6), OrderType.GTC_POST_ONLY),
                                    TradeDirection.UP, true, 450, 6.0, t0 + 5L, TEST_TOKEN_UP, mktCtx),
                            new LiveOrderExecutionManager.LiveExecutionTask.SubmitOrderTask(
                                    "inst-5m",
                                    new OrderCommand("pm5-pre-2", "mkt", "UP", Timeframe.FIVE_MINUTES, "BUY",
                                            BigDecimal.valueOf(0.44), BigDecimal.valueOf(6), OrderType.GTC_POST_ONLY),
                                    TradeDirection.UP, true, 440, 6.0, t0 + 5L, TEST_TOKEN_UP, mktCtx)
                    ),
                    t0 + 5L));
            workerMgr.enqueueCancel(new LiveOrderExecutionManager.LiveExecutionTask.CancelOrderTask(
                    "inst-5m", "pm5-pre-1", "", t0 + 6L, mktCtx));

            releaseBarrier.countDown();
            workerMgr.awaitDrain(2_000L);
        } finally {
            workerMgr.stop();
        }

        // Only 1 envelope (pm5-pre-2) survived pre-send short-circuit and was dispatched via single POST /order;
        // pm5-pre-1 never hit HTTP POST or HTTP DELETE!
        assertThat(restClient.lastSubmittedBatchEnvelopes).isEmpty();
        assertThat(restClient.lastSubmittedSingleEnvelope).isNotNull();
        assertThat(restClient.singleCancelIds).isEmpty();
        assertThat(restClient.batchCancelCalls).isEmpty();
        assertThat(reports).extracting(c -> c.report().clientOrderId() + ":" + c.report().status())
                .contains("pm5-barrier:NEW", "pm5-pre-1:CANCELLED", "pm5-pre-2:NEW");

        // Switch to deterministic inline manager for exact completion-order race verification (B & C)
        reports.clear();
        restClient.singleCancelIds.clear();
        restClient.batchCancelCalls.clear();
        LiveOrderExecutionManager mgr = new LiveOrderExecutionManager(
                restClient, () -> creds, () -> signer, reports, () -> {
                }, fill -> {
                }, tracker);

        // (B) Race 1: Overlapped DELETE beats slow POST to matching engine ("order can't be found") BEFORE POST finishes ->
        //     No premature CANCEL_REJECTED; when POST finishes "live", backstop auto-cancel immediately cancels it!
        //     Plus item 2 in same batch times out (HTTP 500) -> emits REJECTED with 0 backstop DELETE!
        CompletableFuture<List<ClobOrderResponse>> race1Post = new CompletableFuture<>();
        CompletableFuture<ClobCancelResponse> race1EarlyDelete = new CompletableFuture<>();
        restClient.nextBatchSubmitFuture = race1Post;
        restClient.nextBatchCancelFuture = race1EarlyDelete;

        mgr.enqueueSubmitBatch(new LiveOrderExecutionManager.LiveExecutionTask.SubmitOrdersBatchTask(
                "inst-5m",
                List.of(
                        new LiveOrderExecutionManager.LiveExecutionTask.SubmitOrderTask(
                                "inst-5m",
                                new OrderCommand("pm5-race-live", "mkt", "UP", Timeframe.FIVE_MINUTES, "BUY",
                                        BigDecimal.valueOf(0.46), BigDecimal.valueOf(6), OrderType.GTC_POST_ONLY),
                                TradeDirection.UP, true, 460, 6.0, t0 + 100L, TEST_TOKEN_UP, mktCtx),
                        new LiveOrderExecutionManager.LiveExecutionTask.SubmitOrderTask(
                                "inst-5m",
                                new OrderCommand("pm5-race-timeout", "mkt", "UP", Timeframe.FIVE_MINUTES, "BUY",
                                        BigDecimal.valueOf(0.45), BigDecimal.valueOf(6), OrderType.GTC_POST_ONLY),
                                TradeDirection.UP, true, 450, 6.0, t0 + 100L, TEST_TOKEN_UP, mktCtx)
                ),
                t0 + 100L));
        String raceLivePreId = signer.computeOrderId(restClient.lastSubmittedBatchEnvelopes.get(0).order());
        String raceTimeoutPreId = signer.computeOrderId(restClient.lastSubmittedBatchEnvelopes.get(1).order());

        mgr.enqueueCancelBatch(new LiveOrderExecutionManager.LiveExecutionTask.CancelOrdersBatchTask(
                "inst-5m", List.of("pm5-race-live", "pm5-race-timeout"), List.of("", ""), t0 + 110L, mktCtx));
        assertThat(restClient.batchCancelCalls).hasSize(1);

        // Early DELETE arrives before POST on CLOB -> both return "order can't be found"
        race1EarlyDelete.complete(new ClobCancelResponse(
                List.of(),
                Map.of(
                        raceLivePreId, "order can't be found",
                        raceTimeoutPreId, "order can't be found"
                )));
        // ZERO premature CANCEL_REJECTED while POST is still in flight!
        assertThat(reports).isEmpty();

        // Now POST completes: pm5-race-live lands "live", pm5-race-timeout fails with HTTP 500 timeout
        race1Post.complete(List.of(
                new ClobOrderResponse("", raceLivePreId, "0", "0", "live", List.of(), true),
                new ClobOrderResponse("HTTP 500: {\"error\":\"order timed out\"}", "", "0", "0", "rejected", List.of(), false)
        ));
        // Backstop cancel fired ONLY for pm5-race-live (NOT for timed-out pm5-race-timeout)!
        assertThat(restClient.singleCancelIds).containsExactly(raceLivePreId);
        assertThat(reports).extracting(c -> c.report().clientOrderId() + ":" + c.report().status())
                .containsExactly("pm5-race-live:NEW", "pm5-race-live:CANCELLED", "pm5-race-timeout:REJECTED");
        assertThat(mgr.getProtocolCoordinator().resolveActiveOwner(raceLivePreId)).isNull();
        assertThat(mgr.getProtocolCoordinator().resolveOwner(raceLivePreId)).isNotNull();

        // (C) Race 2 (Inverted network arrival): POST completes "live" WHILE early DELETE is still in flight,
        //     and THEN early DELETE returns "order can't be found" -> completeEarlyCancelItem triggers backstop!
        reports.clear();
        restClient.singleCancelIds.clear();
        restClient.batchCancelCalls.clear();

        CompletableFuture<List<ClobOrderResponse>> race2Post = new CompletableFuture<>();
        CompletableFuture<ClobCancelResponse> race2EarlyDelete = new CompletableFuture<>();
        restClient.nextBatchSubmitFuture = race2Post;
        restClient.nextSingleCancelFuture = race2EarlyDelete;

        mgr.enqueueSubmitBatch(new LiveOrderExecutionManager.LiveExecutionTask.SubmitOrdersBatchTask(
                "inst-5m",
                List.of(
                        new LiveOrderExecutionManager.LiveExecutionTask.SubmitOrderTask(
                                "inst-5m",
                                new OrderCommand("pm5-inv-1", "mkt", "UP", Timeframe.FIVE_MINUTES, "BUY",
                                        BigDecimal.valueOf(0.47), BigDecimal.valueOf(6), OrderType.GTC_POST_ONLY),
                                TradeDirection.UP, true, 470, 6.0, t0 + 500L, TEST_TOKEN_UP, mktCtx),
                        new LiveOrderExecutionManager.LiveExecutionTask.SubmitOrderTask(
                                "inst-5m",
                                new OrderCommand("pm5-inv-2", "mkt", "UP", Timeframe.FIVE_MINUTES, "BUY",
                                        BigDecimal.valueOf(0.46), BigDecimal.valueOf(6), OrderType.GTC_POST_ONLY),
                                TradeDirection.UP, true, 460, 6.0, t0 + 500L, TEST_TOKEN_UP, mktCtx)
                ),
                t0 + 500L));
        String inv1PreId = signer.computeOrderId(restClient.lastSubmittedBatchEnvelopes.get(0).order());
        String inv2PreId = signer.computeOrderId(restClient.lastSubmittedBatchEnvelopes.get(1).order());

        mgr.enqueueCancel(new LiveOrderExecutionManager.LiveExecutionTask.CancelOrderTask(
                "inst-5m", "pm5-inv-1", "", t0 + 510L, mktCtx));
        assertThat(restClient.singleCancelIds).containsExactly(inv1PreId);

        // POST finishes FIRST while race2EarlyDelete is still pending -> defers to race2EarlyDelete (still 1 singleCancel)
        race2Post.complete(List.of(
                new ClobOrderResponse("", inv1PreId, "0", "0", "live", List.of(), true),
                new ClobOrderResponse("", inv2PreId, "0", "0", "live", List.of(), true)
        ));
        assertThat(restClient.singleCancelIds).hasSize(1);

        // Strategy cancel with knownClobOrderIds (including uppercase hex) while race2EarlyDelete is still in flight
        // MUST NOT re-add inv1PreId via Loop 3, and MUST cancel only resting pm5-inv-2!
        mgr.enqueueCancelStrategy(new LiveOrderExecutionManager.LiveExecutionTask.CancelStrategyOrdersTask(
                "inst-5m",
                List.of("pm5-inv-1", "pm5-inv-2"),
                List.of(inv1PreId.toUpperCase(), inv2PreId.toUpperCase()),
                t0 + 520L,
                mktCtx));
        assertThat(restClient.batchCancelCalls).hasSize(1);
        assertThat(restClient.batchCancelCalls.getFirst()).containsExactly(inv2PreId);

        // Hold backstop single cancel so we also verify strategy cancel suppresses active backstop in Loop 3
        CompletableFuture<ClobCancelResponse> backstopDelete = new CompletableFuture<>();
        restClient.nextSingleCancelFuture = backstopDelete;

        // Now race2EarlyDelete returns "order can't be found" -> completeEarlyCancelItem immediately claims & triggers backstop!
        race2EarlyDelete.complete(new ClobCancelResponse(List.of(), Map.of(inv1PreId, "order can't be found")));
        assertThat(restClient.singleCancelIds).containsExactly(inv1PreId, inv1PreId);

        // Concurrent strategy cancel with knownClobOrderIds while backstop is in flight dispatches ZERO duplicate DELETEs!
        restClient.batchCancelCalls.clear();
        mgr.enqueueCancelStrategy(new LiveOrderExecutionManager.LiveExecutionTask.CancelStrategyOrdersTask(
                "inst-5m",
                List.of("pm5-inv-1"),
                List.of(inv1PreId),
                t0 + 530L,
                mktCtx));
        assertThat(restClient.batchCancelCalls).isEmpty();
        assertThat(restClient.singleCancelIds).hasSize(2);

        backstopDelete.complete(new ClobCancelResponse(List.of(inv1PreId), Map.of()));
        assertThat(reports).extracting(c -> c.report().clientOrderId() + ":" + c.report().status())
                .contains("pm5-inv-1:NEW", "pm5-inv-2:NEW", "pm5-inv-2:CANCELLED", "pm5-inv-1:CANCELLED");
        assertThat(mgr.getProtocolCoordinator().resolveActiveOwner(inv1PreId)).isNull();
        assertThat(mgr.getProtocolCoordinator().resolveOwner(inv1PreId)).isNotNull();
    }

    @Test
    void preservesGtcPartialTakerFillBeforeDeferredEarlyCancelAndSuppressesOverlappedDeleteForInFlightFak(
            @TempDir Path tempDir) {
        RecordingClobRestClient restClient = new RecordingClobRestClient();
        PolymarketEip712Signer signer = new PolymarketEip712Signer(TEST_PRIV_KEY);
        PolymarketCredentials creds = testCredentials(signer);
        ConcurrentLinkedQueue<LiveOrderExecutionManager.CompletedExecution> reports = new ConcurrentLinkedQueue<>();
        List<LiveOrderExecutionManager.LocalRestFill> localFills = new ArrayList<>();
        OrderLatencyTracker tracker = new OrderLatencyTracker(
                new DailyOrderLatencyStorageManager(tempDir.toString(), new ObjectMapper()));
        LiveOrderExecutionManager mgr = new LiveOrderExecutionManager(
                restClient, () -> creds, () -> signer, reports, () -> {
                }, localFills::add, tracker);

        long t0 = 1_796_770_800_000L;
        LiveOrderExecutionManager.LiveMarketTelemetryContext mktCtx =
                new LiveOrderExecutionManager.LiveMarketTelemetryContext("5m", 80_000L, 9L);

        // 1. Non-postOnly OrderType.GTC (20 shares @ $0.50): overlapped DELETE returns explicit cancel BEFORE POST ack
        //    returns a 6-share partial taker match + 14-share resting remainder.
        CompletableFuture<ClobOrderResponse> gtcPost = new CompletableFuture<>();
        CompletableFuture<ClobCancelResponse> gtcEarlyDelete = new CompletableFuture<>();
        restClient.nextSingleSubmitFuture = gtcPost;
        restClient.nextSingleCancelFuture = gtcEarlyDelete;

        mgr.enqueueSubmit(new LiveOrderExecutionManager.LiveExecutionTask.SubmitOrderTask(
                "inst-5m",
                new OrderCommand("gtc-partial-1", "mkt", "UP", Timeframe.FIVE_MINUTES, "BUY",
                        BigDecimal.valueOf(0.50), BigDecimal.valueOf(20), OrderType.GTC),
                TradeDirection.UP, true, 500, 20.0, t0, TEST_TOKEN_UP, mktCtx));
        String gtcPreId = signer.computeOrderId(restClient.lastSubmittedSingleEnvelope.order());

        mgr.enqueueCancel(new LiveOrderExecutionManager.LiveExecutionTask.CancelOrderTask(
                "inst-5m", "gtc-partial-1", "", t0 + 5L, mktCtx));
        assertThat(restClient.singleCancelIds).containsExactly(gtcPreId);

        // Early DELETE returns explicit cancel BEFORE POST response arrives -> deferred until POST reports any partial fill!
        gtcEarlyDelete.complete(new ClobCancelResponse(List.of(gtcPreId), Map.of()));
        assertThat(reports).isEmpty();

        // POST response returns 6-share partial taker fill ("takingAmount"="6", "makingAmount"="3", status="live")
        gtcPost.complete(new ClobOrderResponse("", gtcPreId, "6", "3", "live", List.of("0xtx1"), true));
        assertThat(localFills).hasSize(1);
        assertThat(localFills.getFirst().shares()).isEqualTo(6.0);
        assertThat(reports).extracting(c -> c.report().clientOrderId() + ":" + c.report().status())
                .containsExactly("gtc-partial-1:PARTIALLY_FILLED", "gtc-partial-1:CANCELLED");
        assertThat(restClient.singleCancelIds).containsExactly(gtcPreId);
        assertThat(mgr.getProtocolCoordinator().resolveActiveOwner(gtcPreId)).isNull();
        assertThat(mgr.getProtocolCoordinator().resolveOwner(gtcPreId)).isNotNull();

        // 2. Non-resting OrderType.FAK in flight: cancelling after POST dispatch must NOT send overlapped HTTP DELETE!
        reports.clear();
        restClient.singleCancelIds.clear();
        restClient.batchCancelCalls.clear();
        CompletableFuture<ClobOrderResponse> fakPost = new CompletableFuture<>();
        restClient.nextSingleSubmitFuture = fakPost;

        mgr.enqueueSubmit(new LiveOrderExecutionManager.LiveExecutionTask.SubmitOrderTask(
                "inst-5m",
                new OrderCommand("fak-1", "mkt", "UP", Timeframe.FIVE_MINUTES, "BUY",
                        BigDecimal.valueOf(0.52), BigDecimal.valueOf(10), OrderType.FAK),
                TradeDirection.UP, true, 520, 10.0, t0 + 100L, TEST_TOKEN_UP, mktCtx));
        String fakPreId = signer.computeOrderId(restClient.lastSubmittedSingleEnvelope.order());

        mgr.enqueueCancel(new LiveOrderExecutionManager.LiveExecutionTask.CancelOrderTask(
                "inst-5m", "fak-1", "", t0 + 105L, mktCtx));
        mgr.enqueueCancelStrategy(new LiveOrderExecutionManager.LiveExecutionTask.CancelStrategyOrdersTask(
                "inst-5m", List.of("fak-1"), List.of(), t0 + 106L, mktCtx));
        assertThat(restClient.singleCancelIds).isEmpty();
        assertThat(restClient.batchCancelCalls).isEmpty();

        fakPost.complete(new ClobOrderResponse("", fakPreId, "10", "5.2", "matched", List.of("0xtx2"), true));
        assertThat(reports).extracting(c -> c.report().clientOrderId() + ":" + c.report().status())
                .containsExactly("fak-1:FILLED");

        // 3. Tombstone "Already canceled" HTTP 400 on POST /order:
        //    (a) When cancel WAS requested (early DELETE returned EARLY_MISS before POST hit matching engine),
        //        POST returning HTTP 400 "Already canceled." emits CANCELLED (NOT REJECTED) and records ALREADY_CANCELED!
        reports.clear();
        restClient.singleCancelIds.clear();
        CompletableFuture<ClobOrderResponse> tombPost = new CompletableFuture<>();
        CompletableFuture<ClobCancelResponse> tombEarlyDelete = new CompletableFuture<>();
        restClient.nextSingleSubmitFuture = tombPost;
        restClient.nextSingleCancelFuture = tombEarlyDelete;

        mgr.enqueueSubmit(new LiveOrderExecutionManager.LiveExecutionTask.SubmitOrderTask(
                "inst-5m",
                new OrderCommand("pm5-tomb-1", "mkt", "UP", Timeframe.FIVE_MINUTES, "BUY",
                        BigDecimal.valueOf(0.44), BigDecimal.valueOf(10), OrderType.GTC_POST_ONLY),
                TradeDirection.UP, true, 440, 10.0, t0 + 200L, TEST_TOKEN_UP, mktCtx));
        String tombPreId = signer.computeOrderId(restClient.lastSubmittedSingleEnvelope.order());

        mgr.enqueueCancel(new LiveOrderExecutionManager.LiveExecutionTask.CancelOrderTask(
                "inst-5m", "pm5-tomb-1", "", t0 + 230L, mktCtx));
        tombEarlyDelete.complete(new ClobCancelResponse(List.of(), Map.of(tombPreId, "order can't be found")));
        assertThat(reports).isEmpty();

        ClobOrderResponse tombResp = new ClobOrderResponse(
                "HTTP 400: {\"error\":\"order " + tombPreId + " is invalid. Already canceled.\"}",
                "", "0", "0", "rejected", List.of(), false);
        assertThat(OrderLatencyTracker.classifyOrderOutcome(tombResp, null, false, false))
                .isEqualTo("ALREADY_CANCELED");
        tombPost.complete(tombResp);
        assertThat(reports).extracting(c -> c.report().clientOrderId() + ":" + c.report().status())
                .containsExactly("pm5-tomb-1:CANCELLED");
        assertThat(mgr.getProtocolCoordinator().resolveActiveOwner(tombPreId)).isNull();

        //    (b) Fail-fast guard: if cancel was NEVER requested by us, an unexpected "Already canceled." still emits REJECTED!
        reports.clear();
        CompletableFuture<ClobOrderResponse> unreqPost = new CompletableFuture<>();
        restClient.nextSingleSubmitFuture = unreqPost;
        mgr.enqueueSubmit(new LiveOrderExecutionManager.LiveExecutionTask.SubmitOrderTask(
                "inst-5m",
                new OrderCommand("pm5-unreq-1", "mkt", "UP", Timeframe.FIVE_MINUTES, "BUY",
                        BigDecimal.valueOf(0.43), BigDecimal.valueOf(10), OrderType.GTC_POST_ONLY),
                TradeDirection.UP, true, 430, 10.0, t0 + 300L, TEST_TOKEN_UP, mktCtx));
        String unreqPreId = signer.computeOrderId(restClient.lastSubmittedSingleEnvelope.order());
        unreqPost.complete(new ClobOrderResponse(
                "HTTP 400: {\"error\":\"order " + unreqPreId + " is invalid. Already canceled.\"}",
                "", "0", "0", "rejected", List.of(), false));
        assertThat(reports).extracting(c -> c.report().clientOrderId() + ":" + c.report().status())
                .containsExactly("pm5-unreq-1:REJECTED");
    }

    @Test
    void batchSigningFailureMustReportMillisecondElapsedRttNotNanoTimeDifference(@TempDir Path tempDir) {
        RecordingClobRestClient restClient = new RecordingClobRestClient();
        PolymarketEip712Signer signer = new PolymarketEip712Signer(TEST_PRIV_KEY);
        PolymarketCredentials creds = testCredentials(signer);
        ConcurrentLinkedQueue<LiveOrderExecutionManager.CompletedExecution> reports = new ConcurrentLinkedQueue<>();
        OrderLatencyTracker tracker = new OrderLatencyTracker(
                new DailyOrderLatencyStorageManager(tempDir.toString(), new ObjectMapper()));

        LiveOrderExecutionManager mgr = new LiveOrderExecutionManager(
                restClient, () -> creds, () -> signer, reports, () -> {
                }, fill -> {
                }, tracker);

        long t0 = System.currentTimeMillis();
        LiveOrderExecutionManager.LiveMarketTelemetryContext mktCtx =
                new LiveOrderExecutionManager.LiveMarketTelemetryContext("5m", 100_000L, 10L);
        // Non-numeric clobTokenId triggers a real signing exception inside signOrderEnvelope(...)
        List<LiveOrderExecutionManager.LiveExecutionTask.SubmitOrderTask> batch = List.of(
                new LiveOrderExecutionManager.LiveExecutionTask.SubmitOrderTask(
                        "inst-5m",
                        new OrderCommand("sign-err-1", "mkt", "UP", Timeframe.FIVE_MINUTES, "BUY",
                                BigDecimal.valueOf(0.45), BigDecimal.valueOf(6), OrderType.GTC_POST_ONLY),
                        TradeDirection.UP, true, 450, 6.0, t0, "invalid-non-numeric-token-1", mktCtx),
                new LiveOrderExecutionManager.LiveExecutionTask.SubmitOrderTask(
                        "inst-5m",
                        new OrderCommand("sign-err-2", "mkt", "DOWN", Timeframe.FIVE_MINUTES, "BUY",
                                BigDecimal.valueOf(0.45), BigDecimal.valueOf(6), OrderType.GTC_POST_ONLY),
                        TradeDirection.DOWN, true, 450, 6.0, t0, "invalid-non-numeric-token-2", mktCtx)
        );
        mgr.enqueueSubmitBatch(new LiveOrderExecutionManager.LiveExecutionTask.SubmitOrdersBatchTask("inst-5m", batch, t0));
        assertThat(reports).hasSize(2);
        for (LiveOrderExecutionManager.CompletedExecution exec : reports) {
            assertThat(exec.report().status()).isEqualTo("REJECTED");
            assertThat(exec.rttMs()).isBetween(0L, 5_000L);
        }
    }
}
