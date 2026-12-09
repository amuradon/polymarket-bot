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
        CompletableFuture<List<ClobOrderResponse>> nextBatchSubmitFuture;
        CompletableFuture<ClobCancelResponse> nextBatchCancelFuture;
        CompletableFuture<ClobCancelResponse> nextSingleCancelFuture;
        List<ClobOrderEnvelope> lastSubmittedBatchEnvelopes = List.of();

        RecordingClobRestClient() {
            super("http://127.0.0.1:9999", HttpClient.newHttpClient(), new ObjectMapper(), null);
        }

        @Override
        public CompletableFuture<ClobOrderResponse> submitOrderAsync(ClobOrderEnvelope envelope) {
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

        assertThat(reports).hasSize(3);
        assertThat(reports).extracting(c -> c.report().clientOrderId() + ":" + c.report().status())
                .containsExactly("pm5-u-1:CANCELLED", "pm5-u-2:CANCELLED", "pm5-u-3:CANCEL_REJECTED");

        // Deliver /ws/user CANCELLATION acks so OrderLatencyTracker finalizes all 3 MAKER_CANCEL samples immediately
        long wsNs = System.nanoTime();
        for (String id : clobIds) {
            tracker.onUserWsEvent(id, "CANCELLATION", wsNs);
        }
        int recordedMakerCancels = tracker.query(0L, System.currentTimeMillis() + 5_000L, "LIVE_ORDER", "5m", "RAW", 0, false, 10)
                .summary().get("MAKER_CANCEL").count();
        assertThat(recordedMakerCancels).isEqualTo(3);
    }

    @Test
    void mixedInFlightAndRestingBatchFallsBackToSingleCancelAvoidsDuplicateAutoCancelAndPreservesMappingOnTransportError(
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

        // 2. Place 1 resting order (pm5-m-1) and 2 in-flight orders (pm5-m-2, pm5-m-3)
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

        // Batch cancel [pm5-m-1, pm5-m-2] -> only pm5-m-1 is resting, so it falls back to 1 singleCancel; pm5-m-2 is flagged cancelRequested
        mgr.enqueueCancelBatch(new LiveOrderExecutionManager.LiveExecutionTask.CancelOrdersBatchTask(
                "inst-5m", List.of("pm5-m-1", "pm5-m-2"), List.of(m1ClobId, ""), t0 + 170L, mktCtx));
        assertThat(restClient.batchCancelCalls).isEmpty();
        assertThat(restClient.singleCancelIds).containsExactly(m1ClobId);
        assertThat(reports).extracting(c -> c.report().clientOrderId() + ":" + c.report().status())
                .containsExactly("pm5-m-1:CANCELLED");
        reports.clear();
        restClient.singleCancelIds.clear();

        // Hold auto-cancel in flight when slowSubmit completes, and verify a concurrent cancel for pm5-m-2 does NOT send a duplicate cancel!
        CompletableFuture<ClobCancelResponse> autoCancelFuture = new CompletableFuture<>();
        restClient.nextSingleCancelFuture = autoCancelFuture;

        List<ClobOrderResponse> slowResponses = new ArrayList<>();
        for (ClobOrderEnvelope env : restClient.lastSubmittedBatchEnvelopes) {
            slowResponses.add(new ClobOrderResponse("", signer.computeOrderId(env.order()), "0", "0", "live", List.of(), true));
        }
        slowSubmit.complete(slowResponses);

        assertThat(restClient.singleCancelIds).hasSize(1);
        String m2ClobId = restClient.singleCancelIds.getFirst();

        // Concurrent follow-up cancel while auto-cancel is still in flight must be deduplicated!
        mgr.enqueueCancel(new LiveOrderExecutionManager.LiveExecutionTask.CancelOrderTask(
                "inst-5m", "pm5-m-2", m2ClobId, t0 + 250L, mktCtx));
        assertThat(restClient.singleCancelIds).hasSize(1);

        autoCancelFuture.complete(new ClobCancelResponse(List.of(m2ClobId), Map.of()));
        assertThat(reports).extracting(c -> c.report().clientOrderId() + ":" + c.report().status())
                .contains("pm5-m-2:NEW", "pm5-m-3:NEW", "pm5-m-2:CANCELLED");
    }
}
