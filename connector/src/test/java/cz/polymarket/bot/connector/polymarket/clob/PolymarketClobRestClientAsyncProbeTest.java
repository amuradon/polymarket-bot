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
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Contract tests for asynchronous baseline probes ({@code GET /time} and {@code POST /v1/heartbeats})
 * on {@link PolymarketClobRestClient}.
 */
class PolymarketClobRestClientAsyncProbeTest {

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

        String baseUrl = "http://localhost:" + server.getAddress().getPort();
        PolymarketSecretsResolver resolver = new PolymarketSecretsResolver(
                Optional.of("0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318"),
                Optional.of("550e8400-e29b-41d4-a716-446655440000"),
                Optional.of("test_passphrase"),
                Optional.of("c2VjcmV0X2tleV9mb3JfdGVzdGluZ19wb2x5bWFya2V0X2htYWM="),
                Optional.of("0x70997970C51812dc3A010C7d01b50e0d17dc79C8"),
                Optional.of("0x2c7536E3605D9C16a7a3D7b1898e529396a65c23"),
                Optional.empty()
        );
        PolymarketClobRestClient client = new PolymarketClobRestClient(
                baseUrl, HttpClient.newHttpClient(), new ObjectMapper(), resolver);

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
}
