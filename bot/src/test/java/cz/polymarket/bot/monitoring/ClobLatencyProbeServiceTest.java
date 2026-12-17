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
 * the {@code >= $0.15} BBO safety guard, {@code $0.05} maker + cancel execution,
 * {@code $1.00} FOK miss classification, and runtime toggle behavior.
 */
class ClobLatencyProbeServiceTest {

    private static final String TEST_SIGNER_KEY =
            "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";
    private static final String TEST_MAKER_ADDR = "0x70997970C51812dc3A010C7d01b50e0d17dc79C8";
    private static final String TEST_SIGNER_ADDR = "0x2c7536E3605D9C16a7a3D7b1898e529396a65c23";

    @TempDir
    Path tempDir;

    @Test
    void shouldExecuteBaselineMakerCancelAndFokProbesWhenBboIsSafe() {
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
                new ProbeTargetSnapshot("5m", "10001", "10002", 0.52, 0.54, 0.46, 0.48, 45_000L, 12L),
                new ProbeTargetSnapshot("15m", "20001", "20002", 0.61, 0.63, 0.37, 0.39, 180_000L, 14L)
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
            // Simulate /ws/user arriving synchronously right after placement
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
                restClient, engine, tracker, true, true, "10s", 0.15);

        probeService.runTimeBaselineProbe();
        probeService.runHeartbeatBaselineProbe();
        probeService.runMakerCanaryProbe("5m");
        probeService.runTakerFokProbe("5m");
        probeService.runMakerCanaryProbe("15m");
        probeService.runTakerFokProbe("15m");

        verify(restClient, times(4)).submitProbeOrderAsync(any());
        verify(restClient, never()).submitOrderAsync(any());

        OrderLatencyQueryDto dto = tracker.query(null, null, "PROBE", "ALL", "RAW", 0, true, 10);
        assertThat(dto.summary().get("BASELINE_TIME").count()).isEqualTo(1);
        assertThat(dto.summary().get("BASELINE_HEARTBEAT").count()).isEqualTo(1);
        assertThat(dto.summary().get("MAKER_PLACE").count()).isEqualTo(2);
        assertThat(dto.summary().get("MAKER_CANCEL").count()).isEqualTo(2);
        assertThat(dto.summary().get("TAKER_ORDER").count()).isEqualTo(2);
        assertThat(dto.timeframeSummary().get("5m").get("MAKER_PLACE").count()).isEqualTo(1);
        assertThat(dto.timeframeSummary().get("15m").get("MAKER_PLACE").count()).isEqualTo(1);
        assertThat(dto.timeframeSummary().get("5m").get("TAKER_ORDER").count()).isEqualTo(1);
        assertThat(dto.timeframeSummary().get("15m").get("TAKER_ORDER").count()).isEqualTo(1);
        assertThat(dto.summary().get("MAKER_PLACE").avgAppSignMs()).isGreaterThan(0.0);
        assertThat(dto.summary().get("MAKER_PLACE").avgWsAckMs()).isNotNull();
        assertThat(dto.summary().get("MAKER_CANCEL").avgWsAckMs()).isNotNull();
        assertThat(dto.points())
                .filteredOn(p -> "TAKER_ORDER".equals(p.cat()))
                .hasSize(2)
                .allSatisfy(p -> {
                    assertThat(p.ok()).isTrue();
                    assertThat(p.out()).isEqualTo("FOK_MISS");
                });
        storage.close();
    }

    @Test
    void shouldSkipMakerAndTakerProbesWhenBboIsBelowSafeThresholdOrDisabled() {
        PolymarketClobRestClient restClient = mock(PolymarketClobRestClient.class);
        StrategyTradingEngine engine = mock(StrategyTradingEngine.class);
        DailyOrderLatencyStorageManager storage =
                new DailyOrderLatencyStorageManager(tempDir.toString(), new ObjectMapper());
        OrderLatencyTracker tracker = new OrderLatencyTracker(storage);

        when(engine.getActiveProbeTargets()).thenReturn(List.of(
                new ProbeTargetSnapshot("5m", "10001", "10002", 0.05, 0.08, 0.04, 0.06, 5_000L, 10L)
        ));

        ClobLatencyProbeService probeService = new ClobLatencyProbeService(
                restClient, engine, tracker, true, true, "10s", 0.15);

        probeService.runMakerCanaryProbe("5m");
        probeService.runTakerFokProbe("5m");
        probeService.runMakerCanaryProbe("15m"); // inactive timeframe
        verify(restClient, never()).submitProbeOrderAsync(any());
        verify(restClient, never()).submitOrderAsync(any());

        probeService.setEnabled(false);
        verify(engine).setLatencyProbeEnabled(false);
        assertThat(probeService.isEnabled()).isFalse();
        probeService.runTimeBaselineProbe();
        verify(restClient, never()).pingKeepaliveAsync();
        probeService.shutdownCleanup();
        storage.close();
    }

    @Test
    void shouldSkipTakerFokProbeDuringFinal20SecondsOfCandleEvenWhenBboIsHigh() {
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
                new ProbeTargetSnapshot("5m", "10001", "10002", 0.50, 0.52, 0.48, 0.50, 12_000L, 10L)
        ));

        ClobLatencyProbeService probeService = new ClobLatencyProbeService(
                restClient, engine, tracker, true, true, "10s", 0.15);

        probeService.runTakerFokProbe("5m");
        verify(restClient, never()).submitProbeOrderAsync(any());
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
                new ProbeTargetSnapshot("5m", "10001", "10002", 0.52, 0.54, 0.46, 0.48, 45_000L, 12L)
        ));

        String serverOrderId = "0x-server-assigned-canary-id";
        when(restClient.submitProbeOrderAsync(any(ClobOrderEnvelope.class))).thenReturn(
                CompletableFuture.completedFuture(new ClobOrderResponse("", serverOrderId, "0", "0", "live", List.of(), true)));
        // Initial cancel fails with CANCEL_REJECTED -> serverOrderId MUST stay tracked for lingering cleanup!
        when(restClient.cancelOrderAsync(serverOrderId)).thenReturn(
                CompletableFuture.completedFuture(new ClobCancelResponse(List.of(), Map.of(serverOrderId, "matching engine busy"))));
        when(restClient.cancelOrdersAsync(List.of(serverOrderId))).thenReturn(
                CompletableFuture.completedFuture(new ClobCancelResponse(List.of(serverOrderId), Map.of())));

        ClobLatencyProbeService probeService = new ClobLatencyProbeService(
                restClient, engine, tracker, true, false, "10s", 0.15);

        // takerFokEnabled = false -> FOK probe is skipped completely
        probeService.runTakerFokProbe("5m");
        verify(restClient, never()).submitProbeOrderAsync(any());

        // Maker canary places order; failed cancel retains serverOrderId until shutdownCleanup confirms cancelOrdersAsync
        probeService.runMakerCanaryProbe("5m");
        verify(restClient, times(1)).submitProbeOrderAsync(any());
        verify(restClient, times(1)).cancelOrderAsync(serverOrderId);

        probeService.shutdownCleanup();
        verify(restClient, times(1)).cancelOrdersAsync(List.of(serverOrderId));
        storage.close();
    }
}
