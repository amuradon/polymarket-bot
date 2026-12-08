package cz.polymarket.bot.connector.polymarket.clob;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import cz.polymarket.bot.connector.polymarket.auth.PolymarketSecretsResolver;
import cz.polymarket.bot.connector.polymarket.clob.PolymarketClobRestClient.HeartbeatResult;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Contract tests for asynchronous latency probes ({@code GET /time}, {@code POST /v1/heartbeats},
 * and {@link PolymarketClobRestClient#submitProbeOrderAsync(ClobOrderEnvelope)}) verifying
 * probe {@code ERROR}-log suppression, {@code WARN}-level non-2xx HTTP status logging on real orders,
 * and {@code ERROR}-log preservation on real-order transport/parse failures.
 */
class PolymarketClobRestClientAsyncProbeTest {

    private static final String TEST_SIGNER_KEY =
            "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";
    private static final String TEST_MAKER_ADDR = "0x70997970C51812dc3A010C7d01b50e0d17dc79C8";
    private static final String TEST_SIGNER_ADDR = "0x2c7536E3605D9C16a7a3D7b1898e529396a65c23";

    private HttpServer server;

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.stop(0);
        }
    }

    @Test
    void shouldExecuteAsyncTimeAndHeartbeatWithMismatchResync() throws Exception {
        AtomicInteger hbCalls = new AtomicInteger(0);
        server = HttpServer.create(new InetSocketAddress(0), 0);
        server.createContext("/time", exchange -> {
            byte[] body = "{\"time\":1796488000}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        });
        server.createContext("/v1/heartbeats", exchange -> {
            int call = hbCalls.incrementAndGet();
            if (call == 1) {
                byte[] err = "{\"error\":\"Invalid Heartbeat ID\",\"heartbeat_id\":\"srv-expected-1\"}"
                        .getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(400, err.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(err);
                }
            } else {
                byte[] ok = "{\"heartbeat_id\":\"srv-next-2\"}".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, ok.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(ok);
                }
            }
        });
        server.start();

        PolymarketClobRestClient client = createClient("http://localhost:" + server.getAddress().getPort());

        int timeStatus = client.pingKeepaliveAsync().join();
        assertThat(timeStatus).isEqualTo(200);

        HeartbeatResult hb = client.sendOrderHeartbeatAsync("stale-id").join();
        assertThat(hb.isSuccess()).isTrue();
        assertThat(hb.httpStatus()).isEqualTo(200);
        assertThat(hb.nextHeartbeatId()).isEqualTo("srv-next-2");
        assertThat(hb.appSignMs()).isGreaterThanOrEqualTo(0.0);
        assertThat(hb.httpTransitMs()).isGreaterThanOrEqualTo(0.0);
        assertThat(hbCalls.get()).isEqualTo(2);
    }

    @Test
    void shouldSuppressErrorLogsForProbeOrdersWhilePreservingErrorLogsForRealOrders() throws Exception {
        AtomicInteger statusCode = new AtomicInteger(400);
        AtomicReference<String> responseBody = new AtomicReference<>(
                "{\"error\":\"order couldn't be fully filled, FOK orders are fully filled or killed\"}"
        );
        server = HttpServer.create(new InetSocketAddress(0), 0);
        server.createContext("/order", exchange -> {
            byte[] body = responseBody.get().getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(statusCode.get(), body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        });
        server.start();

        String baseUrl = "http://localhost:" + server.getAddress().getPort();
        PolymarketClobRestClient client = createClient(baseUrl);
        PolymarketEip712Signer signer = new PolymarketEip712Signer(TEST_SIGNER_KEY);
        ClobOrderEnvelope env = signer.buildSignedBuyOrder(
                TEST_MAKER_ADDR,
                "550e8400-e29b-41d4-a716-446655440000",
                "10001", 10, 100L, "FOK", false);

        List<LogRecord> captured = new CopyOnWriteArrayList<>();
        Logger restLogger = Logger.getLogger(PolymarketClobRestClient.class.getName());
        Handler handler = new Handler() {
            @Override
            public void publish(LogRecord record) {
                if (record != null) {
                    captured.add(record);
                }
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        restLogger.addHandler(handler);
        try {
            // 1. Probe HTTP 400 FOK miss -> suppressed below WARNING (DEBUG)
            ClobOrderResponse probe400 = client.submitProbeOrderAsync(env).join();
            assertThat(probe400.success()).isFalse();
            assertThat(probe400.status()).isEqualTo("rejected");
            assertThat(probe400.errorMsg()).contains("HTTP 400");
            assertThat(captured).noneMatch(r -> r.getLevel().intValue() >= Level.WARNING.intValue());

            // 2. Real order non-2xx HTTP responses (400 FOK rejection & 500 timeout) -> logs WARNING (unified with POST /orders)
            captured.clear();
            ClobOrderResponse real400 = client.submitOrderAsync(env).join();
            assertThat(real400.success()).isFalse();
            assertThat(captured).noneMatch(r -> r.getLevel().intValue() >= Level.SEVERE.intValue());
            assertThat(captured).anyMatch(r -> r.getLevel().intValue() == Level.WARNING.intValue()
                    && r.getMessage() != null && r.getMessage().contains("HTTP 400"));

            captured.clear();
            statusCode.set(500);
            responseBody.set("{\"error\":\"order timed out\"}");
            ClobOrderResponse real500 = client.submitOrderAsync(env).join();
            assertThat(real500.success()).isFalse();
            assertThat(captured).noneMatch(r -> r.getLevel().intValue() >= Level.SEVERE.intValue());
            assertThat(captured).anyMatch(r -> r.getLevel().intValue() == Level.WARNING.intValue()
                    && r.getMessage() != null && r.getMessage().contains("HTTP 500"));

            // 3. Probe HTTP 429 & 500 -> WARNING (never SEVERE)
            for (int code : List.of(429, 500)) {
                captured.clear();
                statusCode.set(code);
                responseBody.set("{\"error\":\"limit or upstream error\"}");
                ClobOrderResponse probeErr = client.submitProbeOrderAsync(env).join();
                assertThat(probeErr.success()).isFalse();
                assertThat(captured).noneMatch(r -> r.getLevel().intValue() >= Level.SEVERE.intValue());
                assertThat(captured).anyMatch(r -> r.getLevel().intValue() == Level.WARNING.intValue());
            }

            // 4. Probe malformed JSON parse error -> WARNING (never SEVERE); Real order -> SEVERE
            statusCode.set(200);
            responseBody.set("{not-valid-json");
            captured.clear();
            assertThatThrownBy(() -> client.submitProbeOrderAsync(env).join())
                    .isInstanceOf(CompletionException.class);
            assertThat(captured).noneMatch(r -> r.getLevel().intValue() >= Level.SEVERE.intValue());
            assertThat(captured).anyMatch(r -> r.getLevel().intValue() == Level.WARNING.intValue());

            captured.clear();
            assertThatThrownBy(() -> client.submitOrderAsync(env).join())
                    .isInstanceOf(CompletionException.class);
            assertThat(captured).anyMatch(r -> r.getLevel().intValue() >= Level.SEVERE.intValue());

            // 5. Transport failure (stopped server) -> Probe WARNING (never SEVERE); Real order -> SEVERE
            server.stop(0);
            server = null;

            captured.clear();
            assertThatThrownBy(() -> client.submitProbeOrderAsync(env).join())
                    .isInstanceOf(CompletionException.class);
            assertThat(captured).noneMatch(r -> r.getLevel().intValue() >= Level.SEVERE.intValue());
            assertThat(captured).anyMatch(r -> r.getLevel().intValue() == Level.WARNING.intValue());

            captured.clear();
            assertThatThrownBy(() -> client.submitOrderAsync(env).join())
                    .isInstanceOf(CompletionException.class);
            assertThat(captured).anyMatch(r -> r.getLevel().intValue() >= Level.SEVERE.intValue());
        } finally {
            restLogger.removeHandler(handler);
        }
    }

    private static PolymarketClobRestClient createClient(String baseUrl) {
        PolymarketSecretsResolver resolver = new PolymarketSecretsResolver(
                Optional.of(TEST_SIGNER_KEY),
                Optional.of("550e8400-e29b-41d4-a716-446655440000"),
                Optional.of("test_passphrase"),
                Optional.of("c2VjcmV0X2tleV9mb3JfdGVzdGluZ19wb2x5bWFya2V0X2htYWM="),
                Optional.of(TEST_MAKER_ADDR),
                Optional.of(TEST_SIGNER_ADDR),
                Optional.empty()
        );
        return new PolymarketClobRestClient(
                baseUrl, HttpClient.newHttpClient(), new ObjectMapper(), resolver);
    }
}
