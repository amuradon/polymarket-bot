package cz.polymarket.bot.monitoring;

import com.fasterxml.jackson.databind.ObjectMapper;
import cz.polymarket.bot.collector.storage.DailyOrderLatencyStorageManager;
import cz.polymarket.bot.connector.polymarket.auth.PolymarketCredentials;
import cz.polymarket.bot.connector.polymarket.clob.ClobCancelResponse;
import cz.polymarket.bot.connector.polymarket.clob.ClobOrderEnvelope;
import cz.polymarket.bot.connector.polymarket.clob.ClobOrderResponse;
import cz.polymarket.bot.connector.polymarket.clob.PolymarketClobRestClient;
import cz.polymarket.bot.connector.polymarket.clob.PolymarketClobRestClient.HeartbeatResult;
import cz.polymarket.bot.connector.polymarket.clob.PolymarketEip712Signer;
import cz.polymarket.bot.engine.StrategyTradingEngine;
import cz.polymarket.bot.engine.StrategyTradingEngine.ProbeTargetSnapshot;
import cz.polymarket.bot.web.OrderLatencyQueryDto;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Deterministic unit tests for {@link ClobLatencyProbeService} verifying all 4 probe legs,
 * favorite-side token selection, L2 freshness/hint/lag/complementarity/empty-book guards,
 * expiry cutoffs, lingering cancel cleanup, and the latched unexpected-fill circuit breaker
 * (both HTTP and {@code /ws/user}).
 */
class ClobLatencyProbeServiceTest {

    private static final String TEST_SIGNER_KEY =
            "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";
    private static final String TEST_MAKER_ADDR = "0x70997970C51812dc3A010C7d01b50e0d17dc79C8";
    private static final String TEST_SIGNER_ADDR = "0x2c7536E3605D9C16a7a3D7b1898e529396a65c23";

    @TempDir
    Path tempDir;

    private static ProbeTargetSnapshot healthySnapshot(
            String tf, String upToken, String downToken,
            double bidUp, double askUp, double bidDown, double askDown,
            long tauMs, long wsLagMs) {
        return new ProbeTargetSnapshot(
                tf, upToken, downToken,
                bidUp, askUp, bidDown, askDown,
                bidUp, askUp, bidDown, askDown,
                tauMs, wsLagMs, 50L, wsLagMs, true, false);
    }

    @Test
    void shouldExecuteBaselineMakerCancelAndFokProbesWhenBboAndIntegrityAreSafe() {
        PolymarketClobRestClient restClient = mock(PolymarketClobRestClient.class);
        StrategyTradingEngine engine = mock(StrategyTradingEngine.class);
        DailyOrderLatencyStorageManager storage =
                new DailyOrderLatencyStorageManager(tempDir.toString(), new ObjectMapper());
        OrderLatencyTracker tracker = new OrderLatencyTracker(storage);

        PolymarketCredentials creds = new PolymarketCredentials(
                TEST_SIGNER_KEY, "api-key-1", "pass-1", "c2VjcmV0", TEST_MAKER_ADDR, TEST_MAKER_ADDR, TEST_SIGNER_ADDR, "");
        PolymarketEip712Signer signer = new PolymarketEip712Signer(TEST_SIGNER_KEY);

        when(engine.isLatencyProbeReady()).thenReturn(true);
        when(engine.hasProbeCredentials()).thenReturn(true);
        when(engine.getCredentials()).thenReturn(creds);
        when(engine.getEip712Signer()).thenReturn(signer);
        when(engine.getActiveProbeTargets()).thenReturn(List.of(
                healthySnapshot("5m", "10001", "10002", 0.52, 0.54, 0.46, 0.48, 60_000L, 12L),
                healthySnapshot("15m", "20001", "20002", 0.61, 0.63, 0.37, 0.39, 180_000L, 14L)
        ));

        when(restClient.pingKeepaliveAsync()).thenReturn(CompletableFuture.completedFuture(200));
        when(engine.sendCoordinatedHeartbeatAsync()).thenReturn(
                CompletableFuture.completedFuture(new HeartbeatResult(200, "hb-next", 0.45, 28.0, null)));
        when(restClient.submitProbeOrderAsync(any(ClobOrderEnvelope.class))).thenAnswer(inv -> {
            ClobOrderEnvelope env = inv.getArgument(0);
            String orderId = signer.computeOrderId(env.order());
            if ("FOK".equals(env.orderType())) {
                return CompletableFuture.completedFuture(new ClobOrderResponse(
                        "HTTP 400: no orders found to match with FOK order", "", "0", "0", "rejected", List.of(), false));
            }
            tracker.onUserWsEvent(orderId, "PLACEMENT", System.nanoTime());
            return CompletableFuture.completedFuture(new ClobOrderResponse(
                    "", orderId, "0", "0", "live", List.of(), true));
        });
        when(restClient.cancelOrderAsync(anyString())).thenAnswer(inv -> {
            String orderId = inv.getArgument(0);
            tracker.onUserWsEvent(orderId, "CANCELLATION", System.nanoTime());
            return CompletableFuture.completedFuture(new ClobCancelResponse(List.of(orderId), Map.of()));
        });

        ClobLatencyProbeService probeService = new ClobLatencyProbeService(
                restClient, engine, tracker, true, true, "10s", 0.45);

        probeService.runTimeBaselineProbe();
        probeService.runHeartbeatBaselineProbe();
        probeService.runMakerCanaryProbe("5m");
        probeService.runTakerFokProbe("5m");
        probeService.runMakerCanaryProbe("15m");
        probeService.runTakerFokProbe("15m");

        verify(restClient, times(4)).submitProbeOrderAsync(any());
        verify(restClient, never()).submitOrderAsync(any());
        assertThat(probeService.isOrderProbesTripped()).isFalse();

        OrderLatencyQueryDto dto = tracker.query(null, null, "PROBE", "ALL", "RAW", 0, true, 10, false, "");
        assertThat(dto.summary().get("BASELINE_TIME").count()).isEqualTo(1);
        assertThat(dto.summary().get("BASELINE_HEARTBEAT").count()).isEqualTo(1);
        assertThat(dto.summary().get("MAKER_PLACE").count()).isEqualTo(2);
        assertThat(dto.summary().get("MAKER_CANCEL").count()).isEqualTo(2);
        assertThat(dto.summary().get("TAKER_ORDER").count()).isEqualTo(2);
        assertThat(dto.points())
                .filteredOn(p -> "TAKER_ORDER".equals(p.cat()))
                .hasSize(2)
                .allSatisfy(p -> {
                    assertThat(p.ok()).isTrue();
                    assertThat(p.out()).isEqualTo("FOK_MISS");
                });
        probeService.shutdownCleanup();
        storage.close();
    }

    @Test
    void shouldAlwaysSelectHigherPricedFavoriteSideTokenPreventingDec06AndDec08CheapSideFills() {
        PolymarketClobRestClient restClient = mock(PolymarketClobRestClient.class);
        StrategyTradingEngine engine = mock(StrategyTradingEngine.class);
        DailyOrderLatencyStorageManager storage =
                new DailyOrderLatencyStorageManager(tempDir.toString(), new ObjectMapper());
        OrderLatencyTracker tracker = new OrderLatencyTracker(storage);

        PolymarketCredentials creds = new PolymarketCredentials(
                TEST_SIGNER_KEY, "api-key-1", "pass-1", "c2VjcmV0", TEST_MAKER_ADDR, TEST_MAKER_ADDR, TEST_SIGNER_ADDR, "");
        PolymarketEip712Signer signer = new PolymarketEip712Signer(TEST_SIGNER_KEY);

        when(engine.getCredentials()).thenReturn(creds);
        when(engine.getEip712Signer()).thenReturn(signer);
        // Dec 06 / Dec 08 scenario: UP is cheaper ($0.46/$0.47 or $0.20/$0.21), DOWN is favorite ($0.53/$0.54 or $0.79/$0.80)
        when(engine.getActiveProbeTargets()).thenReturn(List.of(
                healthySnapshot("5m", "10001", "10002", 0.20, 0.21, 0.79, 0.80, 90_000L, 8L),
                healthySnapshot("15m", "20001", "20002", 0.46, 0.47, 0.53, 0.54, 180_000L, 10L)
        ));
        when(restClient.submitProbeOrderAsync(any(ClobOrderEnvelope.class))).thenReturn(
                CompletableFuture.completedFuture(new ClobOrderResponse(
                        "HTTP 400: no orders found to match with FOK order", "", "0", "0", "rejected", List.of(), false)));

        ClobLatencyProbeService probeService = new ClobLatencyProbeService(
                restClient, engine, tracker, true, true, "10s", 0.45);

        probeService.runTakerFokProbe("5m");
        probeService.runTakerFokProbe("15m");

        ArgumentCaptor<ClobOrderEnvelope> captor = ArgumentCaptor.forClass(ClobOrderEnvelope.class);
        verify(restClient, times(2)).submitProbeOrderAsync(captor.capture());
        assertThat(captor.getAllValues())
                .extracting(env -> env.order().tokenId())
                .containsExactly("10002", "20002"); // BOTH picked DOWN (favorite), NEVER UP!
        probeService.shutdownCleanup();
        storage.close();
    }

    @Test
    void shouldBlockProbesOnDec16SplitBrainStaleDepthHighLagEmptyBookWideStubAndExpiryCutoffs() {
        PolymarketClobRestClient restClient = mock(PolymarketClobRestClient.class);
        StrategyTradingEngine engine = mock(StrategyTradingEngine.class);
        DailyOrderLatencyStorageManager storage =
                new DailyOrderLatencyStorageManager(tempDir.toString(), new ObjectMapper());
        OrderLatencyTracker tracker = new OrderLatencyTracker(storage);

        PolymarketCredentials creds = new PolymarketCredentials(
                TEST_SIGNER_KEY, "api-key-1", "pass-1", "c2VjcmV0", TEST_MAKER_ADDR, TEST_MAKER_ADDR, TEST_SIGNER_ADDR, "");
        PolymarketEip712Signer signer = new PolymarketEip712Signer(TEST_SIGNER_KEY);

        when(engine.getCredentials()).thenReturn(creds);
        when(engine.getEip712Signer()).thenReturn(signer);

        ClobLatencyProbeService probeService = new ClobLatencyProbeService(
                restClient, engine, tracker, true, true, "10s", 0.45);

        // 1. Exact Dec 16 split-brain snapshot: missing UP direct depth, 8m stale depth, phantom UP ask $0.34 vs hint $0.008, askSum=1.332
        when(engine.getActiveProbeTargets()).thenReturn(List.of(new ProbeTargetSnapshot(
                "15m", "20001", "20002",
                0.008, 0.34, 0.66, 0.992,
                0.007, 0.008, 0.992, 0.993,
                285_000L, 4L, 493_000L, 4L, false, true)));
        probeService.runMakerCanaryProbe("15m");
        probeService.runTakerFokProbe("15m");

        // 2. Hint divergence > $0.05 even if depthAgeMs looks fresh and direct depth exists
        when(engine.getActiveProbeTargets()).thenReturn(List.of(new ProbeTargetSnapshot(
                "15m", "20001", "20002",
                0.55, 0.56, 0.44, 0.45,
                0.45, 0.46, 0.54, 0.55,
                180_000L, 4L, 50L, 4L, true, false)));
        probeService.runMakerCanaryProbe("15m");
        probeService.runTakerFokProbe("15m");

        // 3. High WS lag (Dec 15: 3,847 ms)
        when(engine.getActiveProbeTargets()).thenReturn(List.of(
                healthySnapshot("15m", "20001", "20002", 0.60, 0.62, 0.38, 0.40, 180_000L, 3_847L)));
        probeService.runMakerCanaryProbe("15m");
        probeService.runTakerFokProbe("15m");

        // 4. Zombie depth server lag (Dec 14 / Dec 17: 27,000 ms)
        when(engine.getActiveProbeTargets()).thenReturn(List.of(new ProbeTargetSnapshot(
                "15m", "20001", "20002",
                0.60, 0.62, 0.38, 0.40,
                0.60, 0.62, 0.38, 0.40,
                180_000L, 5L, 50L, 27_000L, true, false)));
        probeService.runMakerCanaryProbe("15m");
        probeService.runTakerFokProbe("15m");

        // 5. Wide/stub 0.01 / 0.99 book (bid below minSafeBbo 0.45)
        when(engine.getActiveProbeTargets()).thenReturn(List.of(
                healthySnapshot("5m", "10001", "10002", 0.01, 0.99, 0.01, 0.99, 120_000L, 5L)));
        probeService.runMakerCanaryProbe("5m");
        probeService.runTakerFokProbe("5m");

        // 6. Expiry cutoffs: tau=30s skips FOK (< 45s); tau=10s skips both maker (< 15s) and FOK (< 45s)
        when(engine.getActiveProbeTargets()).thenReturn(List.of(
                healthySnapshot("5m", "10001", "10002", 0.55, 0.56, 0.44, 0.45, 30_000L, 5L)));
        probeService.runTakerFokProbe("5m");

        when(engine.getActiveProbeTargets()).thenReturn(List.of(
                healthySnapshot("5m", "10001", "10002", 0.55, 0.56, 0.44, 0.45, 10_000L, 5L)));
        probeService.runMakerCanaryProbe("5m");
        probeService.runTakerFokProbe("5m");

        verify(restClient, never()).submitProbeOrderAsync(any());
        verify(restClient, never()).submitOrderAsync(any());
        probeService.shutdownCleanup();
        storage.close();
    }

    @Test
    void shouldTripLatchedCircuitBreakerOnFirstUnexpectedFillAndResumeOnlyAfterExplicitReset() {
        PolymarketClobRestClient restClient = mock(PolymarketClobRestClient.class);
        StrategyTradingEngine engine = mock(StrategyTradingEngine.class);
        DailyOrderLatencyStorageManager storage =
                new DailyOrderLatencyStorageManager(tempDir.toString(), new ObjectMapper());
        OrderLatencyTracker tracker = new OrderLatencyTracker(storage);

        PolymarketCredentials creds = new PolymarketCredentials(
                TEST_SIGNER_KEY, "api-key-1", "pass-1", "c2VjcmV0", TEST_MAKER_ADDR, TEST_MAKER_ADDR, TEST_SIGNER_ADDR, "");
        PolymarketEip712Signer signer = new PolymarketEip712Signer(TEST_SIGNER_KEY);

        when(engine.getCredentials()).thenReturn(creds);
        when(engine.getEip712Signer()).thenReturn(signer);
        when(engine.getActiveProbeTargets()).thenReturn(List.of(
                healthySnapshot("15m", "20001", "20002", 0.60, 0.61, 0.39, 0.40, 180_000L, 4L)
        ));
        when(restClient.pingKeepaliveAsync()).thenReturn(CompletableFuture.completedFuture(200));

        // Simulate an unexpected FOK fill on probe #1
        when(restClient.submitProbeOrderAsync(any(ClobOrderEnvelope.class))).thenReturn(
                CompletableFuture.completedFuture(new ClobOrderResponse(
                        "", "0xfilled-fok-1", "100", "1.00", "matched", List.of("0xtx1"), true)));

        ClobLatencyProbeService probeService = new ClobLatencyProbeService(
                restClient, engine, tracker, true, true, "10s", 0.45);

        probeService.runTakerFokProbe("15m");
        assertThat(probeService.isOrderProbesTripped()).isTrue();
        assertThat(probeService.getOrderProbesTripReason()).contains("TAKER_FOK_UNEXPECTED_FILL");

        // Subsequent FOK AND Maker probes MUST be blocked completely while tripped!
        probeService.runTakerFokProbe("15m");
        probeService.runMakerCanaryProbe("15m");
        verify(restClient, times(1)).submitProbeOrderAsync(any());

        // Read-only baseline GET /time continues even while order probes are tripped
        probeService.runTimeBaselineProbe();
        verify(restClient, times(1)).pingKeepaliveAsync();

        // Explicit operator reset via setEnabled(true) clears circuit breaker
        when(restClient.submitProbeOrderAsync(any(ClobOrderEnvelope.class))).thenReturn(
                CompletableFuture.completedFuture(new ClobOrderResponse(
                        "HTTP 400: no orders found to match with FOK order", "", "0", "0", "rejected", List.of(), false)));
        probeService.setEnabled(true);
        assertThat(probeService.isOrderProbesTripped()).isFalse();
        assertThat(probeService.getOrderProbesTripReason()).isEmpty();

        probeService.runTakerFokProbe("15m");
        verify(restClient, times(2)).submitProbeOrderAsync(any());

        // Async /ws/user TRADE event on a probe order ID ALSO trips circuit breaker immediately
        tracker.registerInFlight("0xmaker-probe-ws", OrderLatencyCategory.MAKER_PLACE, OrderLatencySource.PROBE,
                "", "15m", 150_000L, 4L, 1_000L, 2_000L, true);
        tracker.onUserWsEvent("0xmaker-probe-ws", "TRADE", 3_000L);
        assertThat(probeService.isOrderProbesTripped()).isTrue();
        assertThat(probeService.getOrderProbesTripReason()).contains("WS_USER_TRADE");

        probeService.runTakerFokProbe("15m");
        verify(restClient, times(2)).submitProbeOrderAsync(any());

        probeService.shutdownCleanup();
        storage.close();
    }

    @Test
    void shouldRetainLingeringProbeOrderIdOnFailedCancelAndSkipTakerFokWhenDisabled() {
        PolymarketClobRestClient restClient = mock(PolymarketClobRestClient.class);
        StrategyTradingEngine engine = mock(StrategyTradingEngine.class);
        DailyOrderLatencyStorageManager storage =
                new DailyOrderLatencyStorageManager(tempDir.toString(), new ObjectMapper());
        OrderLatencyTracker tracker = new OrderLatencyTracker(storage);

        PolymarketCredentials creds = new PolymarketCredentials(
                TEST_SIGNER_KEY, "api-key-1", "pass-1", "c2VjcmV0", TEST_MAKER_ADDR, TEST_MAKER_ADDR, TEST_SIGNER_ADDR, "");
        PolymarketEip712Signer signer = new PolymarketEip712Signer(TEST_SIGNER_KEY);

        when(engine.isLatencyProbeReady()).thenReturn(true);
        when(engine.hasProbeCredentials()).thenReturn(true);
        when(engine.getCredentials()).thenReturn(creds);
        when(engine.getEip712Signer()).thenReturn(signer);
        when(engine.getActiveProbeTargets()).thenReturn(List.of(
                healthySnapshot("5m", "10001", "10002", 0.52, 0.54, 0.46, 0.48, 60_000L, 12L)
        ));

        String serverOrderId = "0x-server-assigned-canary-id";
        when(restClient.submitProbeOrderAsync(any(ClobOrderEnvelope.class))).thenReturn(
                CompletableFuture.completedFuture(new ClobOrderResponse("", serverOrderId, "0", "0", "live", List.of(), true)));
        when(restClient.cancelOrderAsync(serverOrderId)).thenReturn(
                CompletableFuture.completedFuture(new ClobCancelResponse(List.of(), Map.of(serverOrderId, "matching engine busy"))));
        when(restClient.cancelOrdersAsync(List.of(serverOrderId))).thenReturn(
                CompletableFuture.completedFuture(new ClobCancelResponse(List.of(serverOrderId), Map.of())));

        ClobLatencyProbeService probeService = new ClobLatencyProbeService(
                restClient, engine, tracker, true, false, "10s", 0.45);

        probeService.runTakerFokProbe("5m");
        verify(restClient, never()).submitProbeOrderAsync(any());

        probeService.runMakerCanaryProbe("5m");
        verify(restClient, times(1)).submitProbeOrderAsync(any());
        verify(restClient, times(1)).cancelOrderAsync(serverOrderId);

        probeService.shutdownCleanup();
        verify(restClient, times(1)).cancelOrdersAsync(List.of(serverOrderId));
        storage.close();
    }

    @Test
    void shouldSuppressAllProbesIncludingTimeBaselineWhenDisabledViaSetEnabledFalse() {
        PolymarketClobRestClient restClient = mock(PolymarketClobRestClient.class);
        StrategyTradingEngine engine = mock(StrategyTradingEngine.class);
        DailyOrderLatencyStorageManager storage =
                new DailyOrderLatencyStorageManager(tempDir.toString(), new ObjectMapper());
        OrderLatencyTracker tracker = new OrderLatencyTracker(storage);

        PolymarketCredentials creds = new PolymarketCredentials(
                TEST_SIGNER_KEY, "api-key-1", "pass-1", "c2VjcmV0", TEST_MAKER_ADDR, TEST_MAKER_ADDR, TEST_SIGNER_ADDR, "");
        PolymarketEip712Signer signer = new PolymarketEip712Signer(TEST_SIGNER_KEY);

        when(engine.isLatencyProbeReady()).thenReturn(true);
        when(engine.hasProbeCredentials()).thenReturn(true);
        when(engine.getCredentials()).thenReturn(creds);
        when(engine.getEip712Signer()).thenReturn(signer);
        when(engine.getActiveProbeTargets()).thenReturn(List.of(
                healthySnapshot("15m", "30001", "30002", 0.55, 0.56, 0.44, 0.45, 180_000L, 4L)
        ));
        when(restClient.pingKeepaliveAsync()).thenReturn(CompletableFuture.completedFuture(200));

        ClobLatencyProbeService probeService = new ClobLatencyProbeService(
                restClient, engine, tracker, true, true, "10s", 0.45);

        probeService.setEnabled(false);
        assertThat(probeService.isEnabled()).isFalse();
        probeService.runTimeBaselineProbe();
        probeService.runMakerCanaryProbe("15m");
        probeService.runTakerFokProbe("15m");
        verify(restClient, never()).pingKeepaliveAsync();
        verify(restClient, never()).submitProbeOrderAsync(any());

        probeService.setEnabled(true);
        assertThat(probeService.isEnabled()).isTrue();
        probeService.runTimeBaselineProbe();
        verify(restClient, times(1)).pingKeepaliveAsync();

        probeService.shutdownCleanup();
        storage.close();
    }
}
