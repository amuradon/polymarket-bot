package cz.polymarket.bot.connector.polymarket.clob;

import com.fasterxml.jackson.databind.ObjectMapper;
import cz.polymarket.bot.connector.polymarket.auth.PolymarketCredentials;
import cz.polymarket.bot.connector.polymarket.auth.PolymarketSecretsResolver;
import io.vertx.core.Vertx;
import io.vertx.core.http.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Contract tests for {@link PolymarketClobRestClient} verifying exact parity with
 * {@code clob_order_buy_fak.json}, {@code clob_order_sell_fak.json}, {@code clob_order_cancel.json},
 * {@code clob_balance_allowance.json}, and {@code clob_time.json} from {@code polymarket-stale-order-sniper}.
 */
class PolymarketClobRestClientContractTest {

    private static final String TEST_PRIVATE_KEY_HEX =
            "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";
    private static final String TEST_SIGNER_ADDR =
            "0x2c7536E3605D9C16a7a3D7b1898e529396a65c23";
    private static final String TEST_MAKER_ADDR =
            "0x90F8bf6A479f320ead074411a4B0e7944Ea8c9C1";
    private static final String TEST_API_KEY =
            "550e8400-e29b-41d4-a716-446655440000";
    private static final String TEST_SECRET =
            "c2VjcmV0X2tleV9mb3JfdGVzdGluZ19wb2x5bWFya2V0X2htYWM=";
    private static final String TEST_PASSPHRASE =
            "test_passphrase_123";
    private static final String TEST_TOKEN_ID_NO =
            "100885549506856203411133717430816201540241829528439305131467520579115934905068";
    private static final String TEST_V2_POSITION_ID_UP = new java.math.BigInteger(
            "0135f08f990fbcf81d994d8dbbe5a3f477000000000000000000000000000000", 16).toString(10);

    private Vertx vertx;
    private HttpServer server;

    @BeforeEach
    void setUp() {
        vertx = Vertx.vertx();
    }

    @AfterEach
    void tearDown() throws Exception {
        if (server != null) {
            server.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
        if (vertx != null) {
            vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void shouldSubmitBuyAndSellFakOrdersWithValidL2HmacHeaders() throws Exception {
        AtomicReference<String> lastMethod = new AtomicReference<>();
        AtomicReference<String> lastPath = new AtomicReference<>();

        server = vertx.createHttpServer()
                .requestHandler(req -> req.bodyHandler(bodyBuf -> {
                    String method = req.method().name();
                    String path = req.path();
                    byte[] bodyBytes = bodyBuf.getBytes();
                    lastMethod.set(method);
                    lastPath.set(path);

                    assertThat(req.getHeader("POLY_ADDRESS")).isEqualTo(TEST_SIGNER_ADDR);
                    assertThat(req.getHeader("POLY_API_KEY")).isEqualTo(TEST_API_KEY);
                    assertThat(req.getHeader("POLY_PASSPHRASE")).isEqualTo(TEST_PASSPHRASE);
                    String ts = req.getHeader("POLY_TIMESTAMP");
                    String sig = req.getHeader("POLY_SIGNATURE");
                    assertThat(verifyL2Hmac(method, path, ts, sig, bodyBytes)).isTrue();

                    String bodyStr = new String(bodyBytes, StandardCharsets.UTF_8);
                    if (bodyStr.contains("\"side\":\"BUY\"")) {
                        req.response()
                                .putHeader("Content-Type", "application/json")
                                .end("""
                                        {
                                          "errorMsg": "",
                                          "orderID": "0x53c759df593d3fe70f949985f373e3a561952baafe87d14096f165fa390de9ce",
                                          "takingAmount": "5",
                                          "makingAmount": "3.45",
                                          "status": "matched",
                                          "transactionsHashes": [
                                            "0x154ed153f5ce5c1a9f0eb72c2a1b2fb566ee26b0c82e812fa8fa284d2a1b9c89"
                                          ],
                                          "success": true
                                        }
                                        """);
                    } else {
                        req.response()
                                .putHeader("Content-Type", "application/json")
                                .end("""
                                        {
                                          "errorMsg": "",
                                          "orderID": "0x8a91b22df4c3a7e102f949985f373e3a561952baafe87d14096f165fa3901122",
                                          "takingAmount": "3.25",
                                          "makingAmount": "5",
                                          "status": "matched",
                                          "transactionsHashes": [
                                            "0x99887766554433221100aabbccddeeff00112233445566778899aabbccddeeff"
                                          ],
                                          "success": true
                                        }
                                        """);
                    }
                }));

        int port = server.listen(0).toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS).actualPort();
        PolymarketClobRestClient client = createClient(port);
        PolymarketEip712Signer signer = new PolymarketEip712Signer(TEST_PRIVATE_KEY_HEX);

        ClobOrderEnvelope buyEnvelope = signer.buildSignedBuyOrder(
                TEST_MAKER_ADDR, TEST_API_KEY, TEST_TOKEN_ID_NO, 690, 5L, "FAK", false, 5423363231144297L, 1792741778193L
        );
        ClobOrderResponse buyResp = client.submitOrder(buyEnvelope);
        assertThat(lastMethod.get()).isEqualTo("POST");
        assertThat(lastPath.get()).isEqualTo("/order");
        assertThat(buyResp.success()).isTrue();
        assertThat(buyResp.orderID()).isEqualTo("0x53c759df593d3fe70f949985f373e3a561952baafe87d14096f165fa390de9ce");
        assertThat(buyResp.status()).isEqualTo("matched");
        assertThat(buyResp.filledShares("BUY")).isEqualTo(5.0);
        assertThat(buyResp.avgPriceMc("BUY")).isEqualTo(690);

        ClobOrderEnvelope sellEnvelope = signer.buildSignedSellOrder(
                TEST_MAKER_ADDR, TEST_API_KEY, TEST_TOKEN_ID_NO, 650, 5_000_000L, "FAK", false, 5423363231144297L, 1792741778193L
        );
        ClobOrderResponse sellResp = client.submitOrder(sellEnvelope);
        assertThat(sellResp.success()).isTrue();
        assertThat(sellResp.orderID()).isEqualTo("0x8a91b22df4c3a7e102f949985f373e3a561952baafe87d14096f165fa3901122");
        assertThat(sellResp.filledShares("SELL")).isEqualTo(5.0);
        assertThat(sellResp.avgPriceMc("SELL")).isEqualTo(650);
    }

    @Test
    void shouldCancelOrderAndQueryBalanceAllowanceAndTimeMatchingContracts() throws Exception {
        String targetOrderId = "0x53c759df593d3fe70f949985f373e3a561952baafe87d14096f165fa390de9ce";

        server = vertx.createHttpServer()
                .requestHandler(req -> req.bodyHandler(bodyBuf -> {
                    String method = req.method().name();
                    String path = req.path();
                    String query = req.query();
                    byte[] bodyBytes = bodyBuf.getBytes();

                    if ("DELETE".equals(method) && "/order".equals(path)) {
                        String ts = req.getHeader("POLY_TIMESTAMP");
                        String sig = req.getHeader("POLY_SIGNATURE");
                        assertThat(verifyL2Hmac("DELETE", "/order", ts, sig, bodyBytes)).isTrue();
                        assertThat(new String(bodyBytes, StandardCharsets.UTF_8))
                                .isEqualTo("{\"orderID\":\"" + targetOrderId + "\"}");
                        req.response()
                                .putHeader("Content-Type", "application/json")
                                .end("""
                                        {
                                          "canceled": ["0x53c759df593d3fe70f949985f373e3a561952baafe87d14096f165fa390de9ce"],
                                          "not_canceled": {}
                                        }
                                        """);
                    } else if ("DELETE".equals(method) && "/cancel-all".equals(path)) {
                        String ts = req.getHeader("POLY_TIMESTAMP");
                        String sig = req.getHeader("POLY_SIGNATURE");
                        assertThat(verifyL2Hmac("DELETE", "/cancel-all", ts, sig, new byte[0])).isTrue();
                        assertThat(bodyBytes).isEmpty();
                        req.response()
                                .putHeader("Content-Type", "application/json")
                                .end("""
                                        {
                                          "canceled": ["0xorder-a", "0xorder-b"],
                                          "not_canceled": {}
                                        }
                                        """);
                    } else if ("GET".equals(method) && "/balance-allowance".equals(path)) {
                        String ts = req.getHeader("POLY_TIMESTAMP");
                        String sig = req.getHeader("POLY_SIGNATURE");
                        // Critical contract rule: L2 HMAC uses clean path "/balance-allowance" without query string
                        assertThat(verifyL2Hmac("GET", "/balance-allowance", ts, sig, new byte[0])).isTrue();
                        if ("asset_type=COLLATERAL&signature_type=3".equals(query)) {
                            req.response()
                                    .putHeader("Content-Type", "application/json")
                                    .end("""
                                            {
                                              "balance": "2328000000",
                                              "allowances": {
                                                "0xE111180000d2663C0091e4f400237545B87B996B": "115792089237316195423570985008687907853269984665640564039457584007913129639935"
                                              }
                                            }
                                            """);
                        } else if (("asset_type=CONDITIONAL&signature_type=3&token_id=" + TEST_TOKEN_ID_NO).equals(query)) {
                            req.response()
                                    .putHeader("Content-Type", "application/json")
                                    .end("""
                                            {
                                              "balance": "5000000",
                                              "allowances": {
                                                "0xE111180000d2663C0091e4f400237545B87B996B": "115792089237316195423570985008687907853269984665640564039457584007913129639935"
                                              }
                                            }
                                            """);
                        } else {
                            assertThat(query).isEqualTo("asset_type=CONDITIONAL-V2&signature_type=3&token_id=" + TEST_V2_POSITION_ID_UP);
                            req.response()
                                    .putHeader("Content-Type", "application/json")
                                    .end("""
                                            {
                                              "balance": "9000000",
                                              "allowances": {
                                                "0xe3333700cA9d93003F00f0F71f8515005F6c00Aa": "1"
                                              }
                                            }
                                            """);
                        }
                    } else if ("GET".equals(method) && "/balance-allowance/update".equals(path)) {
                        String ts = req.getHeader("POLY_TIMESTAMP");
                        String sig = req.getHeader("POLY_SIGNATURE");
                        assertThat(verifyL2Hmac("GET", "/balance-allowance/update", ts, sig, new byte[0])).isTrue();
                        assertThat(query).isEqualTo("asset_type=COLLATERAL&signature_type=3");
                        req.response().putHeader("Content-Type", "application/json").end("{}");
                    } else if ("GET".equals(method) && "/time".equals(path)) {
                        req.response()
                                .putHeader("Content-Type", "application/json")
                                .end("{\"serverTime\":1792741777000}");
                    } else {
                        req.response().setStatusCode(404).end();
                    }
                }));

        int port = server.listen(0).toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS).actualPort();
        PolymarketClobRestClient client = createClient(port);

        ClobCancelResponse cancelResp = client.cancelOrder(targetOrderId);
        assertThat(cancelResp.isExplicitlyCanceled(targetOrderId)).isTrue();
        assertThat(cancelResp.canceled()).containsExactly(targetOrderId);

        ClobCancelResponse cancelAllResp = client.cancelAllOrders();
        assertThat(cancelAllResp.canceled()).containsExactly("0xorder-a", "0xorder-b");

        long microShares = client.getConditionalTokenBalanceMicroShares(TEST_TOKEN_ID_NO);
        assertThat(microShares).isEqualTo(5_000_000L);
        assertThat(client.getConditionalTokenBalanceMicroSharesAsync(TEST_TOKEN_ID_NO).get(5, TimeUnit.SECONDS))
                .isEqualTo(5_000_000L);

        long v2MicroShares = client.getConditionalTokenBalanceMicroShares(TEST_V2_POSITION_ID_UP);
        assertThat(v2MicroShares).isEqualTo(9_000_000L);
        assertThat(client.getConditionalTokenBalanceMicroSharesAsync(TEST_V2_POSITION_ID_UP).get(5, TimeUnit.SECONDS))
                .isEqualTo(9_000_000L);

        assertThat(client.updateBalanceAllowanceAsync("COLLATERAL", null).get(5, TimeUnit.SECONDS)).isTrue();

        long collateralMicroUsdc = client.getCollateralBalanceMicroUsdc();
        assertThat(collateralMicroUsdc).isEqualTo(2_328_000_000L);
        assertThat(client.getCollateralBalanceUsd()).isEqualTo(2328.0);

        assertThat(client.pingKeepalive()).isTrue();
    }

    @Test
    void shouldLogDebugOnExpectedMicrostructureHttp400AndWarnOnHttp500() throws Exception {
        List<java.util.logging.LogRecord> captured = new java.util.concurrent.CopyOnWriteArrayList<>();
        java.util.logging.Logger restLogger = java.util.logging.Logger.getLogger(PolymarketClobRestClient.class.getName());
        java.util.logging.Handler handler = new java.util.logging.Handler() {
            @Override
            public void publish(java.util.logging.LogRecord record) {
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
            AtomicReference<Integer> statusToReturn = new AtomicReference<>(400);
            AtomicReference<String> bodyToReturn = new AtomicReference<>(
                    "{\"error\":\"no orders found to match with FAK order. FAK orders are partially filled or killed if no match is found.\"}"
            );

            server = vertx.createHttpServer()
                    .requestHandler(req -> req.bodyHandler(buf -> req.response()
                            .setStatusCode(statusToReturn.get())
                            .putHeader("Content-Type", "application/json")
                            .end(bodyToReturn.get())));

            int port = server.listen(0).toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS).actualPort();
            PolymarketClobRestClient client = createClient(port);
            PolymarketEip712Signer signer = new PolymarketEip712Signer(TEST_PRIVATE_KEY_HEX);
            ClobOrderEnvelope buyEnvelope = signer.buildSignedBuyOrder(
                    TEST_MAKER_ADDR, TEST_API_KEY, TEST_TOKEN_ID_NO, 690, 5L, "FAK", false, 5423363231144297L, 1792741778193L
            );

            ClobOrderResponse fakMissResp = client.submitOrder(buyEnvelope);
            assertThat(fakMissResp.success()).isFalse();
            assertThat(fakMissResp.errorMsg()).contains("no orders found to match with FAK order");
            assertThat(captured)
                    .noneMatch(r -> r.getLevel().intValue() >= java.util.logging.Level.WARNING.intValue());

            captured.clear();
            bodyToReturn.set("{\"error\":\"invalid post-only order: order crosses book\"}");
            ClobOrderEnvelope postOnlyEnvelope = signer.buildSignedBuyOrder(
                    TEST_MAKER_ADDR, TEST_API_KEY, TEST_TOKEN_ID_NO, 690, 5L, "GTC", true, 5423363231144297L, 1792741778193L
            );
            ClobOrderResponse postOnlyErrResp = client.submitOrder(postOnlyEnvelope);
            assertThat(postOnlyErrResp.success()).isFalse();
            assertThat(postOnlyErrResp.errorMsg()).contains("post-only");
            assertThat(captured)
                    .noneMatch(r -> r.getLevel().intValue() >= java.util.logging.Level.WARNING.intValue());

            captured.clear();
            statusToReturn.set(500);
            bodyToReturn.set("{\"error\":\"order timed out\"}");

            ClobOrderResponse serverErrResp = client.submitOrder(buyEnvelope);
            assertThat(serverErrResp.success()).isFalse();
            assertThat(captured)
                    .noneMatch(r -> r.getLevel().intValue() >= java.util.logging.Level.SEVERE.intValue());
            assertThat(captured)
                    .anyMatch(r -> r.getLevel().intValue() == java.util.logging.Level.WARNING.intValue()
                            && r.getMessage() != null
                            && r.getMessage().contains("HTTP 500"));
        } finally {
            restLogger.removeHandler(handler);
        }
    }

    @Test
    void shouldExecuteConcurrentAsyncSubmitBulkCancelGlobalCancelAllAndOpenOrdersQuery() throws Exception {
        List<String> observedRequests = new CopyOnWriteArrayList<>();
        AtomicReference<String> cancelOrdersBody = new AtomicReference<>();

        server = vertx.createHttpServer()
                .requestHandler(req -> req.bodyHandler(bodyBuf -> {
                    String method = req.method().name();
                    String path = req.path();
                    byte[] bodyBytes = bodyBuf.getBytes();
                    assertThat(verifyL2Hmac(method, path, req.getHeader("POLY_TIMESTAMP"),
                            req.getHeader("POLY_SIGNATURE"), bodyBytes)).isTrue();
                    observedRequests.add(method + " " + path);

                    if ("POST".equals(method) && "/order".equals(path)) {
                        req.response().putHeader("Content-Type", "application/json").end("""
                                {"errorMsg":"","orderID":"0xasync-1","takingAmount":"0","makingAmount":"0","status":"live","success":true}
                                """);
                    } else if ("DELETE".equals(method) && "/orders".equals(path)) {
                        cancelOrdersBody.set(new String(bodyBytes, StandardCharsets.UTF_8));
                        req.response().putHeader("Content-Type", "application/json").end("""
                                {"canceled":["0xord-1","0xord-2"],"not_canceled":{}}
                                """);
                    } else if ("DELETE".equals(method) && "/cancel-all".equals(path)) {
                        req.response().putHeader("Content-Type", "application/json").end("""
                                {"canceled":["0xord-3"],"not_canceled":{}}
                                """);
                    } else if ("GET".equals(method) && "/data/orders".equals(path)) {
                        req.response().putHeader("Content-Type", "application/json").end("""
                                [
                                  {
                                    "id":"0xopen-1",
                                    "status":"LIVE",
                                    "asset_id":"123456",
                                    "side":"BUY",
                                    "price":"0.48",
                                    "original_size":"25.0",
                                    "size_matched":"5.0"
                                  }
                                ]
                                """);
                    } else {
                        req.response().setStatusCode(404).end();
                    }
                }));

        int port = server.listen(0).toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS).actualPort();
        PolymarketClobRestClient client = createClient(port);
        PolymarketEip712Signer signer = new PolymarketEip712Signer(TEST_PRIVATE_KEY_HEX);
        ClobOrderEnvelope env1 = signer.buildSignedBuyOrder(
                TEST_MAKER_ADDR, TEST_API_KEY, TEST_TOKEN_ID_NO, 480, 10L, "GTC", true, 5423363231144297L, 1792741778193L);
        ClobOrderEnvelope env2 = signer.buildSignedBuyOrder(
                TEST_MAKER_ADDR, TEST_API_KEY, TEST_TOKEN_ID_NO, 470, 10L, "GTC", true, 5423363231144298L, 1792741778194L);

        CompletableFuture<ClobOrderResponse> f1 = client.submitOrderAsync(env1);
        CompletableFuture<ClobOrderResponse> f2 = client.submitOrderAsync(env2);
        CompletableFuture.allOf(f1, f2).get(5, TimeUnit.SECONDS);
        assertThat(f1.join().success()).isTrue();
        assertThat(f2.join().success()).isTrue();

        ClobCancelResponse batchCancel = client.cancelOrdersAsync(List.of("0xord-1", "0xord-2")).get(5, TimeUnit.SECONDS);
        assertThat(batchCancel.canceled()).containsExactly("0xord-1", "0xord-2");
        assertThat(cancelOrdersBody.get()).isEqualTo("[\"0xord-1\",\"0xord-2\"]");

        ClobCancelResponse globalCancel = client.cancelAllOrdersAsync().get(5, TimeUnit.SECONDS);
        assertThat(globalCancel.canceled()).containsExactly("0xord-3");

        List<ClobOpenOrder> openOrders = client.getOpenOrders();
        assertThat(openOrders).hasSize(1);
        assertThat(openOrders.getFirst().orderId()).isEqualTo("0xopen-1");
        assertThat(openOrders.getFirst().assetId()).isEqualTo("123456");
        assertThat(openOrders.getFirst().side()).isEqualTo("BUY");
        assertThat(openOrders.getFirst().price()).isEqualTo("0.48");
        assertThat(openOrders.getFirst().originalSize()).isEqualTo("25.0");
        assertThat(openOrders.getFirst().sizeMatched()).isEqualTo("5.0");
        assertThat(observedRequests).contains("DELETE /orders", "DELETE /cancel-all", "GET /data/orders");
    }

    @Test
    void shouldSendOrderHeartbeatAndResynchronizeOnInvalidHeartbeatId() throws Exception {
        List<String> heartbeatBodies = new CopyOnWriteArrayList<>();
        server = vertx.createHttpServer()
                .requestHandler(req -> req.bodyHandler(buf -> {
                    byte[] bodyBytes = buf.getBytes();
                    assertThat(verifyL2Hmac(
                            req.method().name(),
                            req.path(),
                            req.getHeader("POLY_TIMESTAMP"),
                            req.getHeader("POLY_SIGNATURE"),
                            bodyBytes)).isTrue();
                    String body = new String(bodyBytes, StandardCharsets.UTF_8);
                    heartbeatBodies.add(body);
                    if (body.contains("\"stale-hb\"")) {
                        req.response()
                                .setStatusCode(400)
                                .putHeader("Content-Type", "application/json")
                                .end("""
                                        {"error_msg":"Invalid Heartbeat ID","heartbeat_id":"expected-hb-42"}
                                        """);
                    } else if (body.contains("\"expected-hb-42\"")) {
                        req.response()
                                .putHeader("Content-Type", "application/json")
                                .end("""
                                        {"heartbeat_id":"next-hb-43"}
                                        """);
                    } else {
                        req.response()
                                .putHeader("Content-Type", "application/json")
                                .end("""
                                        {"heartbeat_id":"initial-hb-1"}
                                        """);
                    }
                }));

        int port = server.listen(0).toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS).actualPort();
        PolymarketClobRestClient client = createClient(port);

        assertThat(client.sendOrderHeartbeatAsync("").join().nextHeartbeatId()).isEqualTo("initial-hb-1");
        assertThat(client.sendOrderHeartbeatAsync("stale-hb").join().nextHeartbeatId()).isEqualTo("next-hb-43");
        assertThat(heartbeatBodies).hasSize(3);
    }

    @Test
    void shouldSubmitBatchOrdersViaPostOrdersEndpoint() throws Exception {
        AtomicReference<String> observedBody = new AtomicReference<>("");
        server = vertx.createHttpServer()
                .requestHandler(req -> req.bodyHandler(buf -> {
                    byte[] bodyBytes = buf.getBytes();
                    assertThat(req.method().name()).isEqualTo("POST");
                    assertThat(req.path()).isEqualTo("/orders");
                    assertThat(verifyL2Hmac(
                            "POST", "/orders", req.getHeader("POLY_TIMESTAMP"), req.getHeader("POLY_SIGNATURE"), bodyBytes))
                            .isTrue();
                    observedBody.set(new String(bodyBytes, StandardCharsets.UTF_8));
                    req.response().putHeader("Content-Type", "application/json").end("""
                            [
                              {"errorMsg":"","orderID":"0xbatch-1","takingAmount":"0","makingAmount":"0","status":"live","success":true},
                              {"errorMsg":"","orderID":"0xbatch-2","takingAmount":"0","makingAmount":"0","status":"live","success":true}
                            ]
                            """);
                }));

        int port = server.listen(0).toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS).actualPort();
        PolymarketClobRestClient client = createClient(port);
        PolymarketEip712Signer signer = new PolymarketEip712Signer(TEST_PRIVATE_KEY_HEX);
        ClobOrderEnvelope env1 = signer.buildSignedBuyOrder(
                TEST_MAKER_ADDR, TEST_API_KEY, TEST_TOKEN_ID_NO, 480, 5L, "GTC", true, 1001L, 1792741778193L);
        ClobOrderEnvelope env2 = signer.buildSignedBuyOrder(
                TEST_MAKER_ADDR, TEST_API_KEY, TEST_TOKEN_ID_NO, 470, 5L, "GTC", true, 1002L, 1792741778194L);

        List<ClobOrderResponse> responses = client.submitOrdersAsync(List.of(env1, env2)).get(5, TimeUnit.SECONDS);
        assertThat(responses).hasSize(2);
        assertThat(responses.get(0).orderID()).isEqualTo("0xbatch-1");
        assertThat(responses.get(1).orderID()).isEqualTo("0xbatch-2");
        assertThat(responses.get(0).isAlreadyCanceledRejection()).isFalse();
        assertThat(observedBody.get()).startsWith("[");
    }

    @Test
    void submitOrderMapsAlreadyCanceledHttp400ToExpectedAlreadyCanceledRejection() throws Exception {
        server = vertx.createHttpServer();
        server.requestHandler(req -> req.response()
                .setStatusCode(400)
                .putHeader("Content-Type", "application/json")
                .end("{\"error\":\"order 0x8131ca1510fb143b182f27d45b3e6ebb4d1fc3f8887af147cde726e7f8ffa770 is invalid. Already canceled.\"}"));

        int port = server.listen(0).toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS).actualPort();
        PolymarketClobRestClient client = createClient(port);
        PolymarketEip712Signer signer = new PolymarketEip712Signer(TEST_PRIVATE_KEY_HEX);
        ClobOrderEnvelope env = signer.buildSignedBuyOrder(
                TEST_MAKER_ADDR, TEST_API_KEY, TEST_TOKEN_ID_NO, 440, 10L, "GTC", true, 2001L, 1792741778200L);

        ClobOrderResponse resp = client.submitOrderAsync(env).get(5, TimeUnit.SECONDS);
        assertThat(resp.success()).isFalse();
        assertThat(resp.isAlreadyCanceledRejection()).isTrue();
    }

    @Test
    void getOrderAsyncQueriesSignedSingleOrderEndpointAndMaps404ToEmpty() throws Exception {
        server = vertx.createHttpServer()
                .requestHandler(req -> req.bodyHandler(buf -> {
                    String method = req.method().name();
                    String path = req.path();
                    byte[] bodyBytes = buf.getBytes();
                    assertThat(method).isEqualTo("GET");
                    assertThat(verifyL2Hmac(method, path, req.getHeader("POLY_TIMESTAMP"),
                            req.getHeader("POLY_SIGNATURE"), bodyBytes)).isTrue();
                    if ("/data/order/0xmatched-123".equals(path)) {
                        req.response().putHeader("Content-Type", "application/json").end("""
                                {
                                  "id": "0xmatched-123",
                                  "status": "MATCHED",
                                  "asset_id": "987654",
                                  "side": "BUY",
                                  "price": "0.80",
                                  "original_size": "10.0",
                                  "size_matched": "10.0",
                                  "order_type": "GTC"
                                }
                                """);
                    } else if ("/data/order/0xnull-body".equals(path)) {
                        req.response().putHeader("Content-Type", "application/json").end("null");
                    } else {
                        req.response().setStatusCode(404).end("{\"error\":\"order not found\"}");
                    }
                }));

        int port = server.listen(0).toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS).actualPort();
        PolymarketClobRestClient client = createClient(port);

        Optional<ClobOpenOrder> matched = client.getOrderAsync("0xmatched-123").get(5, TimeUnit.SECONDS);
        assertThat(matched).isPresent();
        assertThat(matched.get().orderId()).isEqualTo("0xmatched-123");
        assertThat(matched.get().status()).isEqualTo("MATCHED");
        assertThat(matched.get().originalSize()).isEqualTo("10.0");
        assertThat(matched.get().sizeMatched()).isEqualTo("10.0");
        assertThat(matched.get().price()).isEqualTo("0.80");

        assertThat(client.getOrderAsync("0xnull-body").get(5, TimeUnit.SECONDS)).isEmpty();
        assertThat(client.getOrderAsync("0xmissing-999").get(5, TimeUnit.SECONDS)).isEmpty();
    }

    private PolymarketClobRestClient createClient(int port) {
        PolymarketSecretsResolver resolver = new PolymarketSecretsResolver(
                Optional.of(TEST_PRIVATE_KEY_HEX),
                Optional.of(TEST_API_KEY),
                Optional.of(TEST_PASSPHRASE),
                Optional.of(TEST_SECRET),
                Optional.of(TEST_MAKER_ADDR),
                Optional.of(TEST_SIGNER_ADDR),
                Optional.empty()
        );
        return new PolymarketClobRestClient(
                "http://localhost:" + port,
                HttpClient.newHttpClient(),
                new ObjectMapper(),
                resolver
        );
    }

    private static boolean verifyL2Hmac(String method, String cleanPath, String timestamp, String signature, byte[] body) {
        try {
            byte[] key = Base64.getUrlDecoder().decode(TEST_SECRET);
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            mac.update(timestamp.getBytes(StandardCharsets.UTF_8));
            mac.update(method.getBytes(StandardCharsets.UTF_8));
            mac.update(cleanPath.getBytes(StandardCharsets.UTF_8));
            if (body != null && body.length > 0) {
                mac.update(body);
            }
            String expected = Base64.getUrlEncoder().encodeToString(mac.doFinal());
            return expected.equals(signature);
        } catch (Exception e) {
            return false;
        }
    }
}
