package cz.polymarket.bot.connector.polymarket;

import cz.polymarket.bot.connector.polymarket.auth.PolymarketCredentials;
import cz.polymarket.bot.connector.ws.ConnectionState;
import cz.polymarket.bot.connector.ws.MarketWebSocketRuntime;
import cz.polymarket.bot.connector.ws.RawWebSocketListener;
import cz.polymarket.bot.connector.ws.StreamRedundancyStatus;
import cz.polymarket.bot.connector.ws.TimestampedFrame;
import cz.polymarket.bot.connector.ws.WebSocketStreamTelemetry;
import io.vertx.core.Vertx;
import io.vertx.core.http.HttpServer;
import io.vertx.core.http.ServerWebSocket;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link PolymarketClobClient} verifying isolated single-leg collector streams,
 * dual Active-Active deduplicated strategy streams, zero collector duplication, and clean
 * strategy stream shutdown in {@code OFF} mode without disturbing active collector recording.
 */
class PolymarketClobClientTest {

    private Vertx vertx;
    private MarketWebSocketRuntime marketWsRuntime;
    private HttpServer server;

    @BeforeEach
    void setUp() {
        vertx = Vertx.vertx();
        marketWsRuntime = new MarketWebSocketRuntime(30L);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (marketWsRuntime != null) {
            marketWsRuntime.destroy();
        }
        if (server != null) {
            server.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
        if (vertx != null) {
            vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void shouldOpenAndCloseCollectorMarketStreamDeliveringRawMessages() throws Exception {
        List<String> receivedSubMessages = new CopyOnWriteArrayList<>();

        server = vertx.createHttpServer()
                .webSocketHandler(ws -> ws.textMessageHandler(msg -> {
                    receivedSubMessages.add(msg);
                    if (msg.contains("token_up_1")) {
                        ws.writeTextMessage("""
                                [{"event_type":"book","asset_id":"token_up_1","bids":[{"price":"0.49","size":"100"}],"asks":[{"price":"0.51","size":"100"}]}]
                                """.strip());
                        ws.writeTextMessage("""
                                {"event_type":"price_change","price_changes":[{"asset_id":"token_up_1","price":"0.50","size":"50","side":"BUY"}]}
                                """.strip());
                        ws.writeTextMessage("""
                                {"event_type":"last_trade_price","asset_id":"token_down_1","price":"0.50","size":"25","side":"BUY"}
                                """.strip());
                    }
                }));

        int port = server.listen(0).toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS).actualPort();
        PolymarketClobClient client = new PolymarketClobClient(
                vertx,
                marketWsRuntime,
                "ws://localhost:" + port + "/ws/market",
                200L,
                5000L
        );

        String slug = "btc-updown-15m-1789041600";
        List<String> rawEvents = new CopyOnWriteArrayList<>();
        client.openCollectorMarketStream(
                slug,
                List.of("token_up_1", "token_down_1"),
                (rawJson, recvTs) -> rawEvents.add(rawJson),
                null,
                null
        );

        Awaitility.await()
                .atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> {
                    assertThat(receivedSubMessages).isNotEmpty();
                    assertThat(client.getCollectorConnectionStates()).containsEntry(slug, ConnectionState.CONNECTED);
                    assertThat(rawEvents).hasSize(3);
                    assertThat(rawEvents.get(0)).contains("\"event_type\":\"book\"");
                    assertThat(rawEvents.get(1)).contains("\"event_type\":\"price_change\"");
                    assertThat(rawEvents.get(2)).contains("\"event_type\":\"last_trade_price\"");
                });

        client.closeCollectorMarketStream(slug);
        assertThat(client.getCollectorConnectionStates()).doesNotContainKey(slug);
        client.stopAll();
    }

    @Test
    void shouldCloseCollectorStreamCleanlyAndInvokeNormalCloseListenerWhenServerClosesWithCode1000() throws Exception {
        AtomicInteger connectionCount = new AtomicInteger(0);
        server = vertx.createHttpServer()
                .webSocketHandler(ws -> {
                    connectionCount.incrementAndGet();
                    ws.textMessageHandler(msg -> {
                        if (msg.contains("token_up_1")) {
                            ws.writeTextMessage("""
                                    [{"event_type":"book","asset_id":"token_up_1","bids":[{"price":"0.49","size":"100"}]}]
                                    """.strip());
                            ws.writeTextMessage("""
                                    {"event_type":"market_resolved","winning_asset_id":"token_up_1","winning_outcome":"Up"}
                                    """.strip());
                            ws.close((short) 1000, "all subscribed assets resolved");
                        }
                    });
                });

        int port = server.listen(0).toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS).actualPort();
        PolymarketClobClient client = new PolymarketClobClient(
                vertx,
                marketWsRuntime,
                "ws://localhost:" + port + "/ws/market",
                80L,
                5000L
        );

        List<WebSocketStreamTelemetry> unexpectedDisconnects = new CopyOnWriteArrayList<>();
        List<WebSocketStreamTelemetry> normalCloses = new CopyOnWriteArrayList<>();
        List<String> rawEvents = new CopyOnWriteArrayList<>();
        client.setDisconnectListener(unexpectedDisconnects::add);

        String slug = "btc-updown-15m-1789041600";
        client.openCollectorMarketStream(
                slug,
                List.of("token_up_1", "token_down_1"),
                (rawJson, recvTs) -> rawEvents.add(rawJson),
                normalCloses::add,
                null
        );

        Awaitility.await()
                .atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> {
                    assertThat(normalCloses).hasSize(1);
                    assertThat(rawEvents).hasSize(2);
                    assertThat(rawEvents.get(1)).contains("\"event_type\":\"market_resolved\"");
                    assertThat(client.getCollectorConnectionStates()).doesNotContainKey(slug);
                });

        Thread.sleep(150L);
        assertThat(connectionCount.get()).isEqualTo(1);
        assertThat(unexpectedDisconnects).isEmpty();
        assertThat(normalCloses.getFirst().lastCloseCode()).isEqualTo(1000);
        assertThat(normalCloses.getFirst().lastCloseReason()).isEqualTo("all subscribed assets resolved");

        client.stopAll();
    }

    @Test
    void shouldNotReconnectCollectorStreamAndInvokeCloseListenerWhenDisconnectedAfterMarketIntervalEnd() throws Exception {
        AtomicInteger connectionCount = new AtomicInteger(0);
        server = vertx.createHttpServer()
                .webSocketHandler(ws -> {
                    connectionCount.incrementAndGet();
                    ws.textMessageHandler(msg -> {
                        if (msg.contains("token_up_1")) {
                            ws.writeTextMessage("""
                                    [{"event_type":"book","asset_id":"token_up_1","bids":[{"price":"0.49","size":"100"}]}]
                                    """.strip());
                            ws.close((short) 1001, "going away after market end");
                        }
                    });
                });

        int port = server.listen(0).toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS).actualPort();
        PolymarketClobClient client = new PolymarketClobClient(
                vertx,
                marketWsRuntime,
                "ws://localhost:" + port + "/ws/market",
                60L,
                5000L
        );

        List<WebSocketStreamTelemetry> unexpectedDisconnects = new CopyOnWriteArrayList<>();
        List<WebSocketStreamTelemetry> terminalCloses = new CopyOnWriteArrayList<>();
        List<String> rawEvents = new CopyOnWriteArrayList<>();
        client.setDisconnectListener(unexpectedDisconnects::add);

        String slug = "btc-updown-15m-1789041600";
        client.openCollectorMarketStream(
                slug,
                List.of("token_up_1", "token_down_1"),
                (rawJson, recvTs) -> rawEvents.add(rawJson),
                terminalCloses::add,
                () -> false
        );

        Awaitility.await()
                .atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> {
                    assertThat(terminalCloses).hasSize(1);
                    assertThat(rawEvents).hasSize(1);
                    assertThat(client.getCollectorConnectionStates()).doesNotContainKey(slug);
                });

        Thread.sleep(150L);
        assertThat(connectionCount.get()).isEqualTo(1);
        assertThat(unexpectedDisconnects).isEmpty();
        assertThat(terminalCloses.getFirst().lastCloseCode()).isEqualTo(1001);
        assertThat(terminalCloses.getFirst().lastCloseReason()).isEqualTo("going away after market end");

        client.stopAll();
    }

    @Test
    void shouldSharePrimaryStreamBetweenCollectorAndStrategyOpenBackupOnlyWhileStrategyActiveAndNeverDuplicateCollectorRecords() throws Exception {
        List<ServerWebSocket> serverSockets = new CopyOnWriteArrayList<>();

        server = vertx.createHttpServer()
                .webSocketHandler(ws -> {
                    serverSockets.add(ws);
                    ws.textMessageHandler(msg -> {
                        if (msg.contains("token_up_1")) {
                            ws.writeTextMessage("{\"event_type\":\"book\",\"seq\":1}");
                        }
                    });
                });

        int port = server.listen(0).toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS).actualPort();
        PolymarketClobClient client = new PolymarketClobClient(
                vertx,
                marketWsRuntime,
                "ws://localhost:" + port + "/ws/market",
                80L,
                0L
        );

        String slug = "btc-updown-15m-1795000000";
        List<String> collectorPayloads = new CopyOnWriteArrayList<>();
        List<String> strategyPayloads = new CopyOnWriteArrayList<>();
        List<WebSocketStreamTelemetry> normalCloses = new CopyOnWriteArrayList<>();

        // 1. Collector opens single-leg lookahead stream first -> strictly 1 socket
        client.openCollectorMarketStream(
                slug,
                List.of("token_up_1", "token_down_1"),
                new RawWebSocketListener() {
                    @Override
                    public void onMessage(String rawJson, long recvTs) {
                        collectorPayloads.add(rawJson);
                    }

                    @Override
                    public void onMessageBytes(TimestampedFrame frame) {
                        collectorPayloads.add(new String(frame.rawUtf8Bytes(), StandardCharsets.UTF_8));
                    }
                },
                normalCloses::add,
                null
        );

        Awaitility.await()
                .atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> {
                    assertThat(serverSockets).hasSize(1);
                    assertThat(collectorPayloads).containsExactly("{\"event_type\":\"book\",\"seq\":1}");
                    assertThat(client.getCollectorConnectionStates()).containsEntry(slug, ConnectionState.CONNECTED);
                    assertThat(client.describeMarketStreamRedundancy("POLYMARKET-CLOB-" + slug))
                            .isEqualTo(StreamRedundancyStatus.NONE);
                });

        // 2. Strategy attaches to the SAME slug: reuses PRIMARY and opens ONLY BACKUP -> strictly 2 sockets total (not 3!)
        Thread dummyStrategyWorker = Thread.ofPlatform().daemon(true).name("dummy-strat-worker").unstarted(() -> {});
        client.openMarketStreamBatch(
                slug,
                List.of("token_up_1", "token_down_1"),
                batch -> {
                    for (TimestampedFrame f : batch) {
                        strategyPayloads.add(f.rawText());
                    }
                },
                dummyStrategyWorker
        );

        List<TimestampedFrame> scratch = new ArrayList<>(16);
        Awaitility.await()
                .atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> {
                    assertThat(serverSockets).hasSize(2); // 1 shared PRIMARY + 1 BACKUP
                    assertThat(client.getStreamTelemetries()).hasSize(2);
                    client.drainMarketStreams(scratch);
                    assertThat(strategyPayloads).containsExactly("{\"event_type\":\"book\",\"seq\":1}");
                    // Collector deduplicator filters BACKUP's duplicate initial book -> still strictly 1 copy!
                    assertThat(collectorPayloads).containsExactly("{\"event_type\":\"book\",\"seq\":1}");
                });

        // 3. Both PRIMARY and BACKUP broadcast seq:2 simultaneously -> Strategy AND Collector each get strictly 1 copy
        for (ServerWebSocket ws : serverSockets) {
            ws.writeTextMessage("{\"event_type\":\"price_change\",\"seq\":2}");
        }

        Awaitility.await()
                .atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> {
                    client.drainMarketStreams(scratch);
                    assertThat(strategyPayloads).containsExactly(
                            "{\"event_type\":\"book\",\"seq\":1}",
                            "{\"event_type\":\"price_change\",\"seq\":2}"
                    );
                    assertThat(collectorPayloads).containsExactly(
                            "{\"event_type\":\"book\",\"seq\":1}",
                            "{\"event_type\":\"price_change\",\"seq\":2}"
                    );
                });

        // 4. Switch Strategy to OFF (stopAllStrategyStreams): BACKUP closes immediately, PRIMARY stays open for Collector
        client.stopAllStrategyStreams();
        assertThat(client.getConnectionStates()).isEmpty();
        assertThat(client.getCollectorConnectionStates()).containsEntry(slug, ConnectionState.CONNECTED);

        Awaitility.await()
                .atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> {
                    assertThat(serverSockets.get(1).isClosed()).isTrue();
                    assertThat(serverSockets.get(0).isClosed()).isFalse();
                    assertThat(client.getStreamTelemetries()).hasSize(1);
                });

        // 5. Remaining PRIMARY leg receives seq:3 + market_resolved + closeCode=1000 while Strategy queues stay empty
        serverSockets.get(0).writeTextMessage("{\"event_type\":\"price_change\",\"seq\":3}");
        serverSockets.get(0).writeTextMessage("{\"event_type\":\"market_resolved\",\"winning_outcome\":\"Up\"}");
        serverSockets.get(0).close((short) 1000, "all subscribed assets resolved");

        Awaitility.await()
                .atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> {
                    assertThat(normalCloses).hasSize(1);
                    assertThat(collectorPayloads).containsExactly(
                            "{\"event_type\":\"book\",\"seq\":1}",
                            "{\"event_type\":\"price_change\",\"seq\":2}",
                            "{\"event_type\":\"price_change\",\"seq\":3}",
                            "{\"event_type\":\"market_resolved\",\"winning_outcome\":\"Up\"}"
                    );
                    assertThat(client.getCollectorConnectionStates()).doesNotContainKey(slug);
                });

        // Strategy queues must remain 100% empty while strategy is OFF
        assertThat(client.hasQueuedMarketFrames()).isFalse();
        assertThat(client.drainMarketStreams(scratch)).isZero();
        assertThat(strategyPayloads).hasSize(2);

        client.stopAll();
    }

    @Test
    void shouldOpenAndCloseAuthenticatedUserStreamDeliveringOrderAndTradeEvents() throws Exception {
        List<String> receivedUserSubMessages = new CopyOnWriteArrayList<>();

        server = vertx.createHttpServer()
                .webSocketHandler(ws -> {
                    if ("/ws/user".equals(ws.path())) {
                        ws.textMessageHandler(msg -> {
                            receivedUserSubMessages.add(msg);
                            if (msg.contains("\"type\":\"user\"") && msg.contains("\"apiKey\":\"api-key-1\"")) {
                                ws.writeTextMessage("""
                                        {"event_type":"trade","status":"MATCHED","id":"trade-1","market":"0xcond1"}
                                        """.strip());
                            }
                        });
                    }
                });

        int port = server.listen(0).toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS).actualPort();
        PolymarketClobClient client = new PolymarketClobClient(
                vertx,
                marketWsRuntime,
                "ws://localhost:" + port + "/ws/market",
                200L,
                5000L
        );

        PolymarketCredentials credentials = new PolymarketCredentials(
                "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318",
                "api-key-1",
                "passphrase-1",
                "c2VjcmV0X2tleV9mb3JfdGVzdGluZ19wb2x5bWFya2V0X2htYWM=",
                "0x70997970C51812dc3A010C7d01b50e0d17dc79C8",
                "0x70997970C51812dc3A010C7d01b50e0d17dc79C8",
                "0x2c7536E3605D9C16a7a3D7b1898e529396a65c23",
                ""
        );

        List<String> userEvents = new CopyOnWriteArrayList<>();
        client.openUserStream(credentials, (rawJson, recvTs) -> userEvents.add(rawJson), null);

        Awaitility.await()
                .atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> {
                    assertThat(receivedUserSubMessages).isNotEmpty();
                    assertThat(client.getConnectionStates())
                            .containsEntry(PolymarketClobClient.USER_STREAM_KEY, ConnectionState.CONNECTED);
                    assertThat(userEvents).hasSize(1);
                    assertThat(userEvents.get(0)).contains("\"event_type\":\"trade\"");
                });

        client.closeUserStream();
        assertThat(client.getConnectionStates()).doesNotContainKey(PolymarketClobClient.USER_STREAM_KEY);
        client.stopAll();
    }

    @Test
    void shouldMaintainDualActiveActiveStreamsWithDeduplicationAndZeroInterruptionOnPrimaryDisconnect() throws Exception {
        List<ServerWebSocket> activeServerSockets = new CopyOnWriteArrayList<>();
        AtomicInteger subscribedSocketCount = new AtomicInteger(0);

        String duplicateFrame1 = """
                {"event_type":"price_change","price_changes":[{"asset_id":"token_up_1","price":"0.52","size":"100","side":"BUY"}],"timestamp":"1794221100100"}
                """.strip();
        String backupOnlyFrame2 = """
                {"event_type":"price_change","price_changes":[{"asset_id":"token_up_1","price":"0.54","size":"150","side":"BUY"}],"timestamp":"1794221100200"}
                """.strip();

        server = vertx.createHttpServer()
                .webSocketHandler(ws -> {
                    activeServerSockets.add(ws);
                    ws.textMessageHandler(msg -> {
                        if (msg.contains("token_up_1")) {
                            int count = subscribedSocketCount.incrementAndGet();
                            ws.writeTextMessage(duplicateFrame1);
                            if (count == 2) {
                                ServerWebSocket primaryWs = activeServerSockets.get(0);
                                ServerWebSocket backupWs = activeServerSockets.get(1);
                                vertx.setTimer(30L, id -> {
                                    primaryWs.close((short) 1013, "slow consumer: send buffer full");
                                    backupWs.writeTextMessage(backupOnlyFrame2);
                                });
                            }
                        }
                    });
                });

        int port = server.listen(0).toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS).actualPort();
        PolymarketClobClient client = new PolymarketClobClient(
                vertx,
                marketWsRuntime,
                "ws://localhost:" + port + "/ws/market",
                3000L,
                0L
        );

        String slug = "btc-updown-15m-1794221100";
        List<String> deliveredUniquePayloads = new CopyOnWriteArrayList<>();
        client.openMarketStreamBatch(
                slug,
                List.of("token_up_1", "token_down_1"),
                batch -> {
                    for (TimestampedFrame frame : batch) {
                        deliveredUniquePayloads.add(frame.rawText());
                    }
                },
                null
        );

        Awaitility.await()
                .atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> {
                    assertThat(subscribedSocketCount.get()).isGreaterThanOrEqualTo(2);
                    assertThat(client.getConnectionStates()).containsEntry(slug, ConnectionState.CONNECTED);
                    assertThat(deliveredUniquePayloads).containsExactly(duplicateFrame1, backupOnlyFrame2);
                });

        List<WebSocketStreamTelemetry> telemetries = client.getStreamTelemetries();
        assertThat(telemetries).hasSize(2);
        long totalCoalescedOrDeduped = telemetries.stream()
                .mapToLong(WebSocketStreamTelemetry::coalescedFramesCount)
                .sum();
        assertThat(totalCoalescedOrDeduped).isGreaterThanOrEqualTo(1L);

        StreamRedundancyStatus primaryRedundancy =
                client.describeMarketStreamRedundancy("POLYMARKET-CLOB-" + slug);
        assertThat(primaryRedundancy.dualStream()).isTrue();
        assertThat(primaryRedundancy.peerStreamName()).isEqualTo("POLYMARKET-CLOB-" + slug + "-BACKUP");
        assertThat(primaryRedundancy.peerState()).isEqualTo(ConnectionState.CONNECTED);
        assertThat(primaryRedundancy.failoverActive()).isTrue();

        client.closeMarketStream(slug);
        client.stopAll();
    }

    @Test
    void shouldComputeDistinct64BitFingerprintsForShortAndLargePayloads() {
        byte[] empty = new byte[0];
        assertThat(PolymarketClobClient.PayloadDeduplicator.computeFingerprint(null)).isZero();
        assertThat(PolymarketClobClient.PayloadDeduplicator.computeFingerprint(empty)).isZero();

        byte[] shortA = "PING".getBytes(StandardCharsets.UTF_8);
        byte[] shortB = "PONG".getBytes(StandardCharsets.UTF_8);
        byte[] oddLen = "{\"event_type\":\"book\"}".getBytes(StandardCharsets.UTF_8);
        assertThat(PolymarketClobClient.PayloadDeduplicator.computeFingerprint(shortA))
                .isNotZero()
                .isNotEqualTo(PolymarketClobClient.PayloadDeduplicator.computeFingerprint(shortB));
        assertThat(PolymarketClobClient.PayloadDeduplicator.computeFingerprint(oddLen)).isNotZero();

        byte[] large1 = new byte[16_387];
        for (int i = 0; i < large1.length; i++) {
            large1[i] = (byte) ('0' + (i % 10));
        }
        byte[] large2 = large1.clone();
        large2[large2.length - 1] = 'X';
        byte[] large3 = large1.clone();
        large3[8_192] = 'Y';

        long fp1 = PolymarketClobClient.PayloadDeduplicator.computeFingerprint(large1);
        long fp2 = PolymarketClobClient.PayloadDeduplicator.computeFingerprint(large2);
        long fp3 = PolymarketClobClient.PayloadDeduplicator.computeFingerprint(large3);
        assertThat(fp1).isNotZero();
        assertThat(fp1).isNotEqualTo(fp2);
        assertThat(fp1).isNotEqualTo(fp3);
        assertThat(fp2).isNotEqualTo(fp3);
    }

    @Test
    void shouldFilterUniqueFramesInPlaceWithoutConcurrentBatchMutationWhenPrimaryAndBackupDrainSimultaneously() throws Exception {
        List<ServerWebSocket> activeServerSockets = new CopyOnWriteArrayList<>();
        AtomicInteger subscribedSocketCount = new AtomicInteger(0);

        server = vertx.createHttpServer()
                .webSocketHandler(ws -> {
                    activeServerSockets.add(ws);
                    ws.textMessageHandler(msg -> {
                        if (msg.contains("token_up_1")) {
                            int count = subscribedSocketCount.incrementAndGet();
                            if (count == 2) {
                                ServerWebSocket s0 = activeServerSockets.get(0);
                                ServerWebSocket s1 = activeServerSockets.get(1);
                                for (int i = 0; i < 20; i++) {
                                    String frame = "{\"event_type\":\"price_change\",\"seq\":" + i + "}";
                                    s0.writeTextMessage(frame);
                                    s1.writeTextMessage(frame);
                                }
                            }
                        }
                    });
                });

        int port = server.listen(0).toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS).actualPort();
        PolymarketClobClient client = new PolymarketClobClient(
                vertx,
                marketWsRuntime,
                "ws://localhost:" + port + "/ws/market",
                3000L,
                0L
        );

        String slug = "btc-updown-15m-1794849300";
        List<String> deliveredPayloads = new CopyOnWriteArrayList<>();
        List<Throwable> callbackErrors = new CopyOnWriteArrayList<>();

        client.openMarketStreamBatch(
                slug,
                List.of("token_up_1", "token_down_1"),
                batch -> {
                    try {
                        int n = batch.size();
                        for (int i = 0; i < n; i++) {
                            if (i == 0 && n > 1) {
                                Thread.sleep(2L);
                            }
                            deliveredPayloads.add(batch.get(i).rawText());
                        }
                    } catch (Throwable t) {
                        callbackErrors.add(t);
                    }
                },
                null
        );

        Awaitility.await()
                .atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> {
                    assertThat(callbackErrors).isEmpty();
                    assertThat(deliveredPayloads).hasSize(20);
                });

        client.stopAll();
    }

    @Test
    void shouldComputeIdenticalFingerprintRegardlessOfStructuralJsonWhitespaceWhilePreservingStringWhitespace() {
        String compactTrade = "{\"market\":\"0xabc\",\"asset_id\":\"123\",\"price\":\"0.33\",\"size\":\"12.5\",\"side\":\"SELL\",\"timestamp\":\"1796561701625\",\"event_type\":\"last_trade_price\"}";
        String spacedTrade = "{\"market\":\"0xabc\", \"asset_id\":\"123\", \"price\":\"0.33\", \"size\":\"12.5\", \"side\":\"SELL\", \"timestamp\":\"1796561701625\", \"event_type\":\"last_trade_price\"}";
        String prettyTrade = "{\n\t\"market\" : \"0xabc\",\r\n  \"asset_id\": \"123\",\n  \"price\": \"0.33\", \"size\": \"12.5\", \"side\": \"SELL\", \"timestamp\": \"1796561701625\", \"event_type\": \"last_trade_price\"\n}";

        long fpCompactTrade = PolymarketClobClient.PayloadDeduplicator.computeFingerprint(compactTrade.getBytes(StandardCharsets.UTF_8));
        long fpSpacedTrade = PolymarketClobClient.PayloadDeduplicator.computeFingerprint(spacedTrade.getBytes(StandardCharsets.UTF_8));
        long fpPrettyTrade = PolymarketClobClient.PayloadDeduplicator.computeFingerprint(prettyTrade.getBytes(StandardCharsets.UTF_8));
        assertThat(fpCompactTrade).isNotZero().isEqualTo(fpSpacedTrade).isEqualTo(fpPrettyTrade);

        String compactBook = "{\"event_type\":\"book\",\"asset_id\":\"123\",\"bids\":[{\"price\":\"0.01\",\"size\":\"100\"},{\"price\":\"0.02\",\"size\":\"200\"}]}";
        String spacedBook = "{\"event_type\":\"book\", \"asset_id\":\"123\", \"bids\":[{\"price\":\"0.01\", \"size\":\"100\"}, {\"price\":\"0.02\", \"size\":\"200\"}]}";
        assertThat(PolymarketClobClient.PayloadDeduplicator.computeFingerprint(compactBook.getBytes(StandardCharsets.UTF_8)))
                .isEqualTo(PolymarketClobClient.PayloadDeduplicator.computeFingerprint(spacedBook.getBytes(StandardCharsets.UTF_8)));

        String compactPc = "{\"event_type\":\"price_change\",\"price_changes\":[{\"asset_id\":\"123\",\"price\":\"0.5\",\"size\":\"94\"}],\"timestamp\":\"1796561701626\"}";
        String spacedPc = "{\"event_type\":\"price_change\", \"price_changes\":[{\"asset_id\":\"123\", \"price\":\"0.5\", \"size\":\"94\"}], \"timestamp\":\"1796561701626\"}";
        assertThat(PolymarketClobClient.PayloadDeduplicator.computeFingerprint(compactPc.getBytes(StandardCharsets.UTF_8)))
                .isEqualTo(PolymarketClobClient.PayloadDeduplicator.computeFingerprint(spacedPc.getBytes(StandardCharsets.UTF_8)));

        String compactBba = "{\"event_type\":\"best_bid_ask\",\"asset_id\":\"123\",\"best_bid\":\"0.33\",\"best_ask\":\"0.34\",\"timestamp\":\"1796561701627\"}";
        String spacedBba = "{\"event_type\":\"best_bid_ask\", \"asset_id\":\"123\", \"best_bid\":\"0.33\", \"best_ask\":\"0.34\", \"timestamp\":\"1796561701627\"}";
        assertThat(PolymarketClobClient.PayloadDeduplicator.computeFingerprint(compactBba.getBytes(StandardCharsets.UTF_8)))
                .isEqualTo(PolymarketClobClient.PayloadDeduplicator.computeFingerprint(spacedBba.getBytes(StandardCharsets.UTF_8)));

        // Whitespace inside JSON string literals must remain significant (with proper escape handling)
        String strWithSpace = "{\"msg\":\"hello world\",\"escaped\":\"a \\\" b \\\\ c\"}";
        String strWithoutSpace = "{\"msg\":\"helloworld\",\"escaped\":\"a \\\" b \\\\ c\"}";
        String strEscapedSpacedOutside = "{\"msg\":\"hello world\", \"escaped\":\"a \\\" b \\\\ c\"}";
        long fpStrSpace = PolymarketClobClient.PayloadDeduplicator.computeFingerprint(strWithSpace.getBytes(StandardCharsets.UTF_8));
        long fpStrNoSpace = PolymarketClobClient.PayloadDeduplicator.computeFingerprint(strWithoutSpace.getBytes(StandardCharsets.UTF_8));
        long fpStrSpacedOutside = PolymarketClobClient.PayloadDeduplicator.computeFingerprint(strEscapedSpacedOutside.getBytes(StandardCharsets.UTF_8));
        assertThat(fpStrSpace).isNotEqualTo(fpStrNoSpace);
        assertThat(fpStrSpace).isEqualTo(fpStrSpacedOutside);

        // All-whitespace payload has zero significant bytes -> 0L
        assertThat(PolymarketClobClient.PayloadDeduplicator.computeFingerprint("  \t\r\n ".getBytes(StandardCharsets.UTF_8)))
                .isZero();
    }

    @Test
    void shouldDeduplicateWhitespaceDivergentFramesAcrossPrimaryAndBackupForBothCollectorAndStrategy() throws Exception {
        List<ServerWebSocket> serverSockets = new CopyOnWriteArrayList<>();
        AtomicInteger subscribedCount = new AtomicInteger(0);

        String compactTrade = "{\"market\":\"0xabc\",\"asset_id\":\"token_up_1\",\"price\":\"0.48\",\"size\":\"25\",\"side\":\"BUY\",\"timestamp\":\"1796561701625\",\"event_type\":\"last_trade_price\"}";
        String spacedTrade = "{\"market\":\"0xabc\", \"asset_id\":\"token_up_1\", \"price\":\"0.48\", \"size\":\"25\", \"side\":\"BUY\", \"timestamp\":\"1796561701625\", \"event_type\":\"last_trade_price\"}";
        String compactBba = "{\"event_type\":\"best_bid_ask\",\"asset_id\":\"token_up_1\",\"best_bid\":\"0.48\",\"best_ask\":\"0.49\",\"timestamp\":\"1796561701626\"}";
        String spacedBba = "{\"event_type\":\"best_bid_ask\", \"asset_id\":\"token_up_1\", \"best_bid\":\"0.48\", \"best_ask\":\"0.49\", \"timestamp\":\"1796561701626\"}";

        server = vertx.createHttpServer()
                .webSocketHandler(ws -> {
                    serverSockets.add(ws);
                    ws.textMessageHandler(msg -> {
                        if (msg.contains("token_up_1") && subscribedCount.incrementAndGet() == 2) {
                            ServerWebSocket primaryWs = serverSockets.get(0);
                            ServerWebSocket backupWs = serverSockets.get(1);
                            primaryWs.writeTextMessage(compactTrade);
                            backupWs.writeTextMessage(spacedTrade);
                            primaryWs.writeTextMessage(spacedBba);
                            backupWs.writeTextMessage(compactBba);
                        }
                    });
                });

        int port = server.listen(0).toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS).actualPort();
        PolymarketClobClient client = new PolymarketClobClient(
                vertx,
                marketWsRuntime,
                "ws://localhost:" + port + "/ws/market",
                3000L,
                0L
        );

        String slug = "btc-updown-5m-1796561700";
        List<String> collectorPayloads = new CopyOnWriteArrayList<>();
        List<String> strategyPayloads = new CopyOnWriteArrayList<>();

        client.openCollectorMarketStream(
                slug,
                List.of("token_up_1", "token_down_1"),
                new RawWebSocketListener() {
                    @Override
                    public void onMessage(String rawJson, long recvTs) {
                        collectorPayloads.add(rawJson);
                    }

                    @Override
                    public void onMessageBytes(TimestampedFrame frame) {
                        collectorPayloads.add(new String(frame.rawUtf8Bytes(), StandardCharsets.UTF_8));
                    }
                },
                null,
                null
        );

        client.openMarketStreamBatch(
                slug,
                List.of("token_up_1", "token_down_1"),
                batch -> {
                    for (TimestampedFrame f : batch) {
                        strategyPayloads.add(f.rawText());
                    }
                },
                null
        );

        Awaitility.await()
                .atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> {
                    assertThat(subscribedCount.get()).isEqualTo(2);
                    assertThat(collectorPayloads).hasSize(2);
                    assertThat(strategyPayloads).hasSize(2);
                });

        // Wait briefly to confirm duplicate whitespace-divergent frames are suppressed on both paths
        Thread.sleep(150L);
        assertThat(collectorPayloads).hasSize(2);
        assertThat(strategyPayloads).hasSize(2);

        client.closeMarketStream(slug);
        client.closeCollectorMarketStream(slug);
        client.stopAll();
    }

    @Test
    void shouldStaggerBackupReconnectAndSuppressUnexpectedDisconnectOnForceReconnectMarketStream() throws Exception {
        AtomicInteger connectionCount = new AtomicInteger(0);
        List<Long> closeTimestampsMs = new CopyOnWriteArrayList<>();
        List<WebSocketStreamTelemetry> unexpectedDisconnects = new CopyOnWriteArrayList<>();

        server = vertx.createHttpServer()
                .webSocketHandler(ws -> {
                    connectionCount.incrementAndGet();
                    ws.closeHandler(v -> closeTimestampsMs.add(System.currentTimeMillis()));
                    ws.textMessageHandler(msg -> ws.writeTextMessage("{\"event_type\":\"book\"}"));
                });

        int port = server.listen(0).toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS).actualPort();
        PolymarketClobClient client = new PolymarketClobClient(
                vertx,
                marketWsRuntime,
                "ws://127.0.0.1:" + port + "/ws/market",
                60L,
                0L
        );
        client.setDisconnectListener(unexpectedDisconnects::add);

        String slug = "btc-updown-5m-stagger-test";
        client.openMarketStreamBatch(slug, List.of("up_tok", "down_tok"), batch -> {}, null);

        Awaitility.await()
                .atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> assertThat(connectionCount.get()).isEqualTo(2));

        assertThat(client.forceReconnectMarketStream(slug, "degraded_clob_book")).isTrue();

        Awaitility.await()
                .atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> {
                    assertThat(closeTimestampsMs).hasSize(2);
                    assertThat(connectionCount.get()).isGreaterThanOrEqualTo(4);
                });

        // BACKUP reconnect must be staggered after PRIMARY rather than dropping in the same millisecond
        long staggerDeltaMs = closeTimestampsMs.get(1) - closeTimestampsMs.get(0);
        assertThat(staggerDeltaMs).isGreaterThanOrEqualTo(150L);
        assertThat(unexpectedDisconnects).isEmpty();

        client.stopAll();
    }
}
