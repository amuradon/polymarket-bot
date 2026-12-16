package cz.polymarket.bot.connector.spot;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Locale;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * Offline synthetic HTTP tests for {@link SpotHistoryBackfillClient} verifying parallel multi-venue
 * fetching, chronological merge, side mapping, and fail-soft degradation on single-venue outage.
 */
class SpotHistoryBackfillClientTest {

    private HttpServer server;
    private String baseUrl;
    private SpotHistoryBackfillClient client;

    @BeforeEach
    void setUp() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.start();
        baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
        client = new SpotHistoryBackfillClient(
                HttpClient.newHttpClient(),
                new ObjectMapper(),
                baseUrl,
                baseUrl,
                baseUrl
        );
    }

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.stop(0);
        }
    }

    @Test
    void shouldFetchAndChronologicallyMergeAllFourSpotFeeds() {
        long t0 = 1_796_500_000_000L;
        long tEnd = t0 + 900_000L;

        server.createContext("/api/v3/aggTrades", ex -> {
            String body = """
                    [
                      {"a": 10, "p": "60010.00", "q": "0.5", "T": %d, "m": false},
                      {"a": 11, "p": "60020.00", "q": "1.2", "T": %d, "m": true}
                    ]
                    """.formatted(t0 + 2_000L, t0 + 5_000L);
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(200, bytes.length);
            ex.getResponseBody().write(bytes);
            ex.close();
        });

        server.createContext("/0/public/Trades", ex -> {
            String query = ex.getRequestURI().getQuery();
            String body;
            if (query != null && query.contains("USDTUSD")) {
                body = String.format(Locale.ROOT,
                        "{\"error\":[],\"result\":{\"USDTZUSD\":[[\"0.9994\",\"250.0\",%.3f,\"b\",\"m\",\"\"]],\"last\":\"%d\"}}",
                        (t0 + 1_000L) / 1_000.0, (t0 + 1_000L) * 1_000_000L);
            } else {
                body = String.format(Locale.ROOT,
                        "{\"error\":[],\"result\":{\"XXBTZUSD\":[[\"60005.00\",\"0.25\",%.3f,\"s\",\"m\",\"\"]],\"last\":\"%d\"}}",
                        (t0 + 3_000L) / 1_000.0, (t0 + 3_000L) * 1_000_000L);
            }
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(200, bytes.length);
            ex.getResponseBody().write(bytes);
            ex.close();
        });

        server.createContext("/products/BTC-USD/trades", ex -> {
            String body = """
                    [
                      {"time": "%s", "trade_id": 500, "price": "60015.00", "size": "0.4", "side": "sell"}
                    ]
                    """.formatted(Instant.ofEpochMilli(t0 + 4_000L));
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(200, bytes.length);
            ex.getResponseBody().write(bytes);
            ex.close();
        });

        List<SpotHistoryBackfillClient.HistoricalSpotTrade> trades =
                client.fetchRecentTrades("BTCUSDT", t0, tEnd);

        assertThat(trades).hasSize(5);
        assertThat(trades).extracting(SpotHistoryBackfillClient.HistoricalSpotTrade::venueCode)
                .containsExactly(
                        SpotHistoryBackfillClient.VENUE_KRAKEN_USDT_USD,
                        SpotHistoryBackfillClient.VENUE_BINANCE_USDT,
                        SpotHistoryBackfillClient.VENUE_KRAKEN_USD,
                        SpotHistoryBackfillClient.VENUE_COINBASE_USD,
                        SpotHistoryBackfillClient.VENUE_BINANCE_USDT
                );
        assertThat(trades.get(0).price()).isCloseTo(0.9994, within(1e-9));
        assertThat(trades.get(1).isTakerBuy()).isTrue();
        assertThat(trades.get(2).isTakerBuy()).isFalse();
        assertThat(trades.get(3).isTakerBuy()).isTrue(); // Coinbase "sell" -> buyer taker
        assertThat(trades.get(4).isTakerBuy()).isFalse();
    }

    @Test
    void shouldDegradeGracefullyWhenOneVenueFails() {
        long t0 = 1_796_500_000_000L;
        long tEnd = t0 + 60_000L;

        server.createContext("/api/v3/aggTrades", ex -> {
            String body = "[{\"a\": 1, \"p\": \"3500.0\", \"q\": \"1.0\", \"T\": " + (t0 + 1_000L) + ", \"m\": false}]";
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(200, bytes.length);
            ex.getResponseBody().write(bytes);
            ex.close();
        });
        server.createContext("/0/public/Trades", ex -> {
            ex.sendResponseHeaders(503, -1);
            ex.close();
        });
        server.createContext("/products/ETH-USD/trades", ex -> {
            ex.sendResponseHeaders(500, -1);
            ex.close();
        });

        List<SpotHistoryBackfillClient.HistoricalSpotTrade> trades =
                client.fetchRecentTrades("ETHUSDT", t0, tEnd);
        assertThat(trades).hasSize(1);
        assertThat(trades.getFirst().venueCode()).isEqualTo(SpotHistoryBackfillClient.VENUE_BINANCE_USDT);
        assertThat(trades.getFirst().price()).isCloseTo(3500.0, within(1e-9));
    }
}
