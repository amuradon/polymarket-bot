package cz.polymarket.bot.engine;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import cz.polymarket.bot.calculator.PerformanceMetricsCalculator;
import cz.polymarket.bot.collector.PolymarketLifecycleCoordinator;
import cz.polymarket.bot.collector.storage.DailyOrderLatencyStorageManager;
import cz.polymarket.bot.collector.storage.PolymarketMarketStorageManager;
import cz.polymarket.bot.connector.binance.BinanceStreamConnector;
import cz.polymarket.bot.connector.coinbase.CoinbaseStreamConnector;
import cz.polymarket.bot.connector.kraken.KrakenStreamConnector;
import cz.polymarket.bot.connector.polymarket.PolymarketClobClient;
import cz.polymarket.bot.connector.polymarket.PolymarketGammaClient;
import cz.polymarket.bot.connector.polymarket.PolymarketPolyBoltClient;
import cz.polymarket.bot.connector.polymarket.auth.PolymarketSecretsResolver;
import cz.polymarket.bot.connector.polymarket.clob.ClobOrderPayload;
import cz.polymarket.bot.connector.polymarket.clob.PolymarketClobRestClient;
import cz.polymarket.bot.connector.polymarket.clob.PolymarketEip712Signer;
import cz.polymarket.bot.connector.polymarket.relayer.PolymarketRelayerClient;
import cz.polymarket.bot.connector.polymarket.stream.PolymarketStreamParser;
import cz.polymarket.bot.connector.spot.SpotHistoryBackfillClient;
import cz.polymarket.bot.connector.ws.MarketWebSocketRuntime;
import cz.polymarket.bot.domain.OrderBookQuote;
import cz.polymarket.bot.domain.Timeframe;
import cz.polymarket.bot.indicators.FastSpotMicroIndicator;
import cz.polymarket.bot.indicators.FastSpotMicroIndicatorConfig;
import cz.polymarket.bot.indicators.SpotTwapIndicator;
import cz.polymarket.bot.monitoring.CloudWatchEmfMetricsPublisher;
import cz.polymarket.bot.monitoring.OrderLatencyTracker;
import cz.polymarket.bot.monitoring.SystemNetworkTelemetryMonitor;
import cz.polymarket.bot.state.RuntimeStateSnapshot;
import cz.polymarket.bot.state.RuntimeStateStore;
import cz.polymarket.bot.storage.TradeHistoryRepository;
import cz.polymarket.bot.strategy.ExecutionReport;
import cz.polymarket.bot.strategy.OrderCommand;
import cz.polymarket.bot.strategy.OrderType;
import cz.polymarket.bot.strategy.StrategyContext;
import cz.polymarket.bot.strategy.StrategyParameterService;
import cz.polymarket.bot.strategy.StrategyRegistry;
import cz.polymarket.bot.strategy.TradeDirection;
import cz.polymarket.bot.strategy.TradingStrategy;
import cz.polymarket.bot.stream.SpotTwapProcessor;
import cz.polymarket.bot.web.StrategyInstanceRequestDto;
import cz.polymarket.bot.web.StrategyInstanceStatusDto;
import io.vertx.core.Vertx;
import io.vertx.core.http.HttpServer;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.handler.BodyHandler;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.http.HttpClient;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * Deterministic verification suite for {@code /ws/user} Maker fill reconciliation (Bugs 3a-3g),
 * pre-registered EIP-712 {@code orderId} WS-before-HTTP race handling, {@code FAILED} on-chain revert,
 * {@code not_canceled} vs {@code CANCEL_REJECTED} recovery, {@code tfCtx.liveOrderBook.clear()} on candle rotation,
 * and {@code LIVE} persistence across restarts.
 */
class StrategyTradingEngineUserWsMakerTest {

    private static final String TEST_PRIVATE_KEY =
            "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";
    private static final String TEST_EOA_ADDRESS =
            "0x2c7536E3605D9C16a7a3D7b1898e529396a65c23";
    private static final String TEST_MAKER_ADDRESS =
            "0x70997970C51812dc3A010C7d01b50e0d17dc79C8";
    private static final String TEST_API_KEY = "api-key-live";
    private static final String TOKEN_UP_C1 =
            "50942702967128588059751532145364262040082665861951814492817689719364041142318";
    private static final String TOKEN_DOWN_C1 =
            "50942702967128588059751532145364262040082665861951814492817689719364041142319";
    private static final String TOKEN_UP_C2 =
            "70942702967128588059751532145364262040082665861951814492817689719364041142318";
    private static final String TOKEN_DOWN_C2 =
            "70942702967128588059751532145364262040082665861951814492817689719364041142319";
    private static final String V2_COND31_C1_HEX =
            "0135f08f990fbcf81d994d8dbbe5a3f4770000000000000000000000000000";
    private static final String V2_POS_UP_C1 = new BigInteger(V2_COND31_C1_HEX + "00", 16).toString(10);
    private static final String V2_POS_DOWN_C1 = new BigInteger(V2_COND31_C1_HEX + "01", 16).toString(10);

    @TempDir
    Path tempDir;

    private Vertx vertx;
    private MarketWebSocketRuntime marketWsRuntime;
    private HttpServer mockServer;
    private int port;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private PolymarketEip712Signer signer;
    private BinanceStreamConnector binanceConnector;
    private KrakenStreamConnector krakenConnector;
    private CoinbaseStreamConnector coinbaseConnector;
    private SpotTwapProcessor spotStreamProcessor;
    private TradeHistoryRepository tradeHistoryRepository;
    private RuntimeStateStore stateStore;
    private final List<StrategyTradingEngine> createdEngines = new CopyOnWriteArrayList<>();

    private final AtomicLong postOrderDelayMs = new AtomicLong(0L);
    private final AtomicReference<String> customOrderResponseMode = new AtomicReference<>("EIP712_LIVE");
    private final AtomicReference<String> customCancelResponseMode = new AtomicReference<>("OK");
    private final AtomicReference<String> lastComputedServerOrderId = new AtomicReference<>("");
    private volatile CountDownLatch orderReceivedOnServerLatch = new CountDownLatch(1);
    private final List<ExecutionReport> recordedReports = new CopyOnWriteArrayList<>();
    private final List<String> batchOrderBodies = new CopyOnWriteArrayList<>();
    private final List<String> relayerSubmitBodies = new CopyOnWriteArrayList<>();
    private final List<String> balanceAllowanceUpdateQueries = new CopyOnWriteArrayList<>();
    private final AtomicReference<String> mockSingleOrderResponseJson = new AtomicReference<>("404");
    private final AtomicLong mockStrandedWinBalanceMicro = new AtomicLong(0L);
    private final AtomicBoolean mockV2ApprovalsConfirmed = new AtomicBoolean(true);
    private final AtomicBoolean mockV2MergedYet = new AtomicBoolean(false);
    private final AtomicInteger relayerFailuresRemaining = new AtomicInteger(0);
    private final AtomicLong relayerSubmitDelayMs = new AtomicLong(0L);

    @BeforeEach
    void setUp() throws Exception {
        recordedReports.clear();
        batchOrderBodies.clear();
        relayerSubmitBodies.clear();
        balanceAllowanceUpdateQueries.clear();
        mockSingleOrderResponseJson.set("404");
        mockStrandedWinBalanceMicro.set(0L);
        mockV2ApprovalsConfirmed.set(true);
        mockV2MergedYet.set(false);
        relayerFailuresRemaining.set(0);
        relayerSubmitDelayMs.set(0L);
        createdEngines.clear();
        postOrderDelayMs.set(0L);
        customOrderResponseMode.set("EIP712_LIVE");
        customCancelResponseMode.set("OK");
        lastComputedServerOrderId.set("");
        orderReceivedOnServerLatch = new CountDownLatch(1);
        signer = new PolymarketEip712Signer(TEST_PRIVATE_KEY);

        vertx = Vertx.vertx();
        marketWsRuntime = new MarketWebSocketRuntime(30L);
        tradeHistoryRepository = new TradeHistoryRepository(
                tempDir.resolve("trading").toString(),
                1_000.0,
                objectMapper,
                new PerformanceMetricsCalculator()
        );
        stateStore = new RuntimeStateStore(
                tempDir.resolve("state/runtime-state.json").toString(),
                objectMapper
        );

        Router router = Router.router(vertx);
        router.route().handler(BodyHandler.create());

        router.get("/markets").handler(ctx -> {
            String query = ctx.request().query() != null ? ctx.request().query() : "";
            if (query.contains("slug=btc-updown-5m-1796850900")) {
                ctx.response().putHeader("Content-Type", "application/json").end("""
                        [
                          {
                            "id": "850900",
                            "slug": "btc-updown-5m-1796850900",
                            "conditionId": "0x8509008509008509008509008509008509008509008509008509008509008509",
                            "clobTokenIds": "[\\"85090011111111111111\\", \\"85090022222222222222\\"]",
                            "outcomes": "[\\"Up\\", \\"Down\\"]",
                            "outcomePrices": "[\\"1\\", \\"0\\"]",
                            "closed": true
                          }
                        ]
                        """);
            } else {
                ctx.response().putHeader("Content-Type", "application/json").end("[]");
            }
        });

        router.get("/data/order/:id").handler(ctx -> {
            String resp = mockSingleOrderResponseJson.get();
            if ("404".equals(resp)) {
                ctx.response().setStatusCode(404).end("{\"error\":\"not found\"}");
            } else {
                ctx.response().putHeader("Content-Type", "application/json").end(resp);
            }
        });

        router.get("/balance-allowance").handler(ctx -> {
            String q = ctx.request().query() != null ? ctx.request().query() : "";
            if (q.contains("token_id=85090011111111111111")) {
                ctx.response().putHeader("Content-Type", "application/json")
                        .end("{\"balance\":\"" + mockStrandedWinBalanceMicro.get() + "\",\"allowances\":{}}");
            } else if (q.contains("asset_type=COLLATERAL")) {
                ctx.response().putHeader("Content-Type", "application/json")
                        .end("{\"balance\":\"210000000\",\"allowances\":{}}");
            } else {
                ctx.response().putHeader("Content-Type", "application/json")
                        .end("{\"balance\":\"0\",\"allowances\":{}}");
            }
        });

        router.get("/markets/slug/:slug").handler(ctx -> {
            String slug = ctx.pathParam("slug");
            if (slug.endsWith("-1795400100")) {
                ctx.response()
                        .putHeader("Content-Type", "application/json")
                        .end("""
                                {
                                  "id": "15002",
                                  "slug": "%s",
                                  "conditionId": "0x%s00",
                                  "clobTokenIds": "[]",
                                  "positionIds": "[\\"%s\\", \\"%s\\"]",
                                  "outcomes": "[\\"Up\\", \\"Down\\"]",
                                  "closed": false
                                }
                                """.formatted(slug, V2_COND31_C1_HEX, V2_POS_UP_C1, V2_POS_DOWN_C1));
                return;
            }
            boolean secondCandle = slug.endsWith("-1795200300") || slug.endsWith("-1795401000");
            String upTok = secondCandle ? TOKEN_UP_C2 : TOKEN_UP_C1;
            String downTok = secondCandle ? TOKEN_DOWN_C2 : TOKEN_DOWN_C1;
            ctx.response()
                    .putHeader("Content-Type", "application/json")
                    .end("""
                            {
                              "id": "15001",
                              "slug": "%s",
                              "conditionId": "0xabcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789",
                              "clobTokenIds": "[\\"%s\\", \\"%s\\"]",
                              "outcomes": "[\\"Up\\", \\"Down\\"]",
                              "closed": false
                            }
                            """.formatted(slug, upTok, downTok));
        });

        router.post("/order").handler(ctx -> {
            try {
                JsonNode root = objectMapper.readTree(ctx.body().asString());
                ClobOrderPayload payload = objectMapper.treeToValue(root.get("order"), ClobOrderPayload.class);
                String exactEip712Id = signer.computeOrderId(payload);
                lastComputedServerOrderId.set(exactEip712Id);
                orderReceivedOnServerLatch.countDown();

                String mode = customOrderResponseMode.get();
                String respJson;
                if ("PARTIAL_TAKER_GTC".equals(mode)) {
                    // 5 shares filled out of 10 @ $0.50 ($2.50 spent)
                    respJson = """
                            {
                              "success": true,
                              "errorMsg": "",
                              "orderID": "%s",
                              "transactionsHashes": ["0xtaker-part"],
                              "status": "live",
                              "takingAmount": "5",
                              "makingAmount": "2.5"
                            }
                            """.formatted(exactEip712Id);
                } else if ("FAK_MATCHED_5_AT_50C".equals(mode)) {
                    respJson = """
                            {
                              "success": true,
                              "errorMsg": "",
                              "orderID": "%s",
                              "transactionsHashes": ["0xtaker-fak"],
                              "status": "matched",
                              "takingAmount": "5",
                              "makingAmount": "2.5"
                            }
                            """.formatted(exactEip712Id);
                } else {
                    respJson = """
                            {
                              "success": true,
                              "errorMsg": "",
                              "orderID": "%s",
                              "transactionsHashes": [],
                              "status": "live",
                              "takingAmount": "0",
                              "makingAmount": "0"
                            }
                            """.formatted(exactEip712Id);
                }

                long delay = postOrderDelayMs.get();
                if (delay > 0L) {
                    vertx.setTimer(delay, id -> ctx.response()
                            .putHeader("Content-Type", "application/json")
                            .end(respJson));
                } else {
                    ctx.response()
                            .putHeader("Content-Type", "application/json")
                            .end(respJson);
                }
            } catch (Exception e) {
                ctx.response().setStatusCode(500).end(e.getMessage());
            }
        });

        router.delete("/order").handler(ctx -> {
            String mode = customCancelResponseMode.get();
            if ("HTTP_500".equals(mode)) {
                ctx.response().setStatusCode(500).end("Internal Server Error");
                return;
            }
            if ("ALREADY_GONE".equals(mode)) {
                String id = lastComputedServerOrderId.get();
                ctx.response().putHeader("Content-Type", "application/json").end("""
                        {"canceled":[],"not_canceled":{"%s":"Order can't be found - already canceled or matched"}}
                        """.formatted(id));
                return;
            }
            String id = lastComputedServerOrderId.get();
            ctx.response().putHeader("Content-Type", "application/json").end("""
                    {"canceled":["%s"],"not_canceled":{}}
                    """.formatted(id));
        });

        router.delete("/orders").handler(ctx -> {
            String id = lastComputedServerOrderId.get();
            ctx.response().putHeader("Content-Type", "application/json").end("""
                    {"canceled":["%s"],"not_canceled":{}}
                    """.formatted(id));
        });

        router.post("/orders").handler(ctx -> {
            try {
                String raw = ctx.body().asString();
                batchOrderBodies.add(raw);
                JsonNode arr = objectMapper.readTree(raw);
                StringBuilder sb = new StringBuilder("[");
                for (int i = 0; i < arr.size(); i++) {
                    if (i > 0) sb.append(',');
                    ClobOrderPayload payload = objectMapper.treeToValue(arr.get(i).get("order"), ClobOrderPayload.class);
                    String id = signer.computeOrderId(payload);
                    sb.append("""
                            {"success":true,"errorMsg":"","orderID":"%s","transactionsHashes":[],"status":"live","takingAmount":"0","makingAmount":"0"}
                            """.formatted(id));
                }
                sb.append(']');
                ctx.response().putHeader("Content-Type", "application/json").end(sb.toString());
            } catch (Exception e) {
                ctx.response().setStatusCode(500).end(e.getMessage());
            }
        });

        router.get("/balance-allowance/update").handler(ctx -> {
            balanceAllowanceUpdateQueries.add(ctx.request().query() == null ? "" : ctx.request().query());
            ctx.response()
                    .putHeader("Content-Type", "application/json")
                    .end("{\"updated\":true}");
        });
        router.post("/rpc").handler(ctx -> {
            try {
                JsonNode rpc = objectMapper.readTree(ctx.body().asString());
                String data = rpc.path("params").get(0).path("data").asText("").toLowerCase();
                String resultHex;
                if (data.startsWith("0x4e1273f4")) {
                    // Protocol V2 balanceOfBatch: before merge 5M UP / 10M DOWN; after merge 0 UP / 5M DOWN
                    resultHex = mockV2MergedYet.get()
                            ? "0x0000000000000000000000000000000000000000000000000000000000000020"
                                + "0000000000000000000000000000000000000000000000000000000000000002"
                                + "0000000000000000000000000000000000000000000000000000000000000000"
                                + "00000000000000000000000000000000000000000000000000000000004c4b40"
                            : "0x0000000000000000000000000000000000000000000000000000000000000020"
                                + "0000000000000000000000000000000000000000000000000000000000000002"
                                + "00000000000000000000000000000000000000000000000000000000004c4b40"
                                + "0000000000000000000000000000000000000000000000000000000000989680";
                } else if (data.startsWith("0xdd62ed3e")) {
                    resultHex = mockV2ApprovalsConfirmed.get()
                            ? "0xffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
                            : "0x0000000000000000000000000000000000000000000000000000000000000000";
                } else if (data.startsWith("0xe985e9c5")) {
                    resultHex = mockV2ApprovalsConfirmed.get()
                            ? "0x0000000000000000000000000000000000000000000000000000000000000001"
                            : "0x0000000000000000000000000000000000000000000000000000000000000000";
                } else {
                    resultHex = "0x0000000000000000000000000000000000000000000000000000000000000000";
                }
                ctx.response().putHeader("Content-Type", "application/json")
                        .end("{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":\"" + resultHex + "\"}");
            } catch (Exception e) {
                ctx.response().setStatusCode(500).end(e.getMessage());
            }
        });
        router.get("/v1/account/transactions/params").handler(ctx -> ctx.response()
                .putHeader("Content-Type", "application/json")
                .end("{\"address\":\"%s\",\"nonce\":\"1\"}".formatted(TEST_EOA_ADDRESS)));
        router.post("/submit").handler(ctx -> {
            String rawBody = ctx.body().asString();
            relayerSubmitBodies.add(rawBody);
            int remainingFail = relayerFailuresRemaining.getAndUpdate(v -> v > 0 ? v - 1 : 0);
            if (remainingFail > 0) {
                ctx.response().setStatusCode(400)
                        .putHeader("Content-Type", "application/json")
                        .end("{\"error\":\"execution reverted: ERC1155: insufficient balance for transfer\"}");
                return;
            }
            mockV2ApprovalsConfirmed.set(true);
            if (rawBody.contains("5b63685e")) {
                mockV2MergedYet.set(true);
            }
            String okBody = "{\"state\":\"STATE_CONFIRMED\",\"transactionID\":\"relayer-tx-1\",\"transactionHash\":\"0xfeedface\"}";
            long delay = relayerSubmitDelayMs.get();
            if (delay > 0L) {
                vertx.setTimer(delay, id -> ctx.response()
                        .putHeader("Content-Type", "application/json")
                        .end(okBody));
            } else {
                ctx.response()
                        .putHeader("Content-Type", "application/json")
                        .end(okBody);
            }
        });
        router.get("/v1/account/transactions/:id").handler(ctx -> ctx.response()
                .putHeader("Content-Type", "application/json")
                .end("{\"state\":\"STATE_CONFIRMED\",\"transaction_id\":\"relayer-tx-1\",\"transaction_hash\":\"0xfeedface\"}"));

        mockServer = vertx.createHttpServer().requestHandler(router);
        mockServer.listen(0).toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        port = mockServer.actualPort();

        binanceConnector = new BinanceStreamConnector(
                marketWsRuntime, "ws://localhost:" + port + "/binance/spot",
                "ws://localhost:" + port + "/binance/futures", 1000L, 10000L);
        krakenConnector = new KrakenStreamConnector(
                marketWsRuntime, "ws://localhost:" + port + "/kraken/ws/v2", 1000L, 10000L);
        coinbaseConnector = new CoinbaseStreamConnector(
                marketWsRuntime, "ws://localhost:" + port + "/coinbase/ws", 1000L, 10000L);
        FastSpotMicroIndicator fastSpotMicroIndicator =
                new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults());
        spotStreamProcessor = new SpotTwapProcessor(
                objectMapper,
                List.of(
                        new SpotTwapIndicator(),
                        fastSpotMicroIndicator,
                        new cz.polymarket.bot.indicators.SpotVolatilityIndicator(fastSpotMicroIndicator)
                ),
                "BTCUSDT");
    }

    @AfterEach
    void tearDown() throws Exception {
        for (StrategyTradingEngine e : createdEngines) {
            e.stopStrategyStreams();
        }
        if (mockServer != null) {
            mockServer.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
        if (vertx != null) {
            vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void shouldIgnoreForeignMakerOrdersInUserStreamAndPreventWalletGuardCorruption() {
        StrategyTradingEngine engine = createEngine();
        engine.initializeCredentialsAndSigner();
        engine.syncAccountBalance(200.0);

        String instId = createLiveProbeInstance(engine, 200.0);
        rotateAndSeedBook(engine, 1795200000L, TOKEN_UP_C1, TOKEN_DOWN_C1);

        CoreTradingEngine core = engine.getCoreEngine(instId);
        core.submitOrder(new OrderCommand(
                "maker-own-1", "mkt-15m", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", BigDecimal.valueOf(0.48), BigDecimal.valueOf(5.0), OrderType.GTC_POST_ONLY
        ));
        Awaitility.await().atMost(Duration.ofSeconds(2))
                .untilAsserted(() -> assertThat(core.getOpenOrders())
                        .anyMatch(o -> o.status() == OpenOrder.OrderStatus.OPEN));
        String ourOrderId = lastComputedServerOrderId.get();

        // /ws/user trade containing BOTH a foreign 500-share maker leg and our 5-share maker leg
        String userTradeJson = """
                {
                  "event_type": "trade",
                  "id": "trade-multi-maker-1",
                  "status": "MATCHED",
                  "side": "SELL",
                  "size": "505",
                  "price": "0.48",
                  "maker_orders": [
                    {
                      "order_id": "0xforeign9999999999999999999999999999999999999999999999999999999999",
                      "maker_address": "0x1111111111111111111111111111111111111111",
                      "owner": "foreign-api-key",
                      "matched_amount": "500",
                      "price": "0.48",
                      "fee_rate_bps": "0",
                      "side": "BUY"
                    },
                    {
                      "order_id": "%s",
                      "maker_address": "%s",
                      "owner": "%s",
                      "matched_amount": "5",
                      "price": "0.48",
                      "fee_rate_bps": "0",
                      "side": "BUY"
                    }
                  ]
                }
                """.formatted(ourOrderId, TEST_MAKER_ADDRESS, TEST_API_KEY);
        engine.onRawUserFrame(userTradeJson, System.currentTimeMillis());

        // Wallet balance must decrease ONLY by our 5 * $0.48 = $2.40 (to $197.60), NOT by foreign 500 * $0.48 ($240)!
        assertThat(engine.getSharedLiveWalletGuard().getWalletBalanceUsd()).isCloseTo(197.60, within(1e-6));
        assertThat(core.getOpenShares(TradeDirection.UP)).isCloseTo(5.0, within(1e-6));
        assertThat(core.getOpenOrders()).isEmpty();
        assertThat(recordedReports).anyMatch(r -> "FILLED".equals(r.status()) && r.makerFill());
    }

    @Test
    void shouldHandleWsMatchedBeforeHttpOrderAckViaPrecomputedOrderIdAndIgnoreLateNew() throws Exception {
        StrategyTradingEngine engine = createEngine();
        engine.initializeCredentialsAndSigner();
        engine.syncAccountBalance(200.0);

        String instId = createLiveProbeInstance(engine, 200.0);
        rotateAndSeedBook(engine, 1795200000L, TOKEN_UP_C1, TOKEN_DOWN_C1);

        // Delay HTTP POST /order response by 300ms so /ws/user MATCHED arrives FIRST
        postOrderDelayMs.set(300L);
        CoreTradingEngine core = engine.getCoreEngine(instId);
        core.submitOrder(new OrderCommand(
                "race-ws-first", "mkt-15m", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", BigDecimal.valueOf(0.48), BigDecimal.valueOf(5.0), OrderType.GTC_POST_ONLY
        ));

        assertThat(orderReceivedOnServerLatch.await(2, TimeUnit.SECONDS)).isTrue();
        String precomputedId = lastComputedServerOrderId.get();
        assertThat(precomputedId).startsWith("0x").hasSize(66);

        // Inject /ws/user MATCHED BEFORE the 300ms HTTP POST /order response returns
        engine.onRawUserFrame("""
                {
                  "event_type": "trade",
                  "id": "trade-ws-race-1",
                  "status": "MATCHED",
                  "side": "SELL",
                  "maker_orders": [
                    {
                      "order_id": "%s",
                      "maker_address": "%s",
                      "owner": "%s",
                      "matched_amount": "5",
                      "price": "0.48",
                      "fee_rate_bps": "0",
                      "side": "BUY"
                    }
                  ]
                }
                """.formatted(precomputedId, TEST_MAKER_ADDRESS, TEST_API_KEY), System.currentTimeMillis());

        assertThat(core.getOpenShares(TradeDirection.UP)).isCloseTo(5.0, within(1e-6));
        assertThat(core.getOpenOrders()).isEmpty();

        // Wait past the 300ms HTTP response and verify late HTTP "live" does NOT emit "NEW" or resurrect order state
        Thread.sleep(380L);
        assertThat(core.getOpenOrders()).isEmpty();
        assertThat(recordedReports).extracting(ExecutionReport::status).containsExactly("FILLED");
    }

    @Test
    void shouldEmitPartialThenFilledAndRevertPositionAndWalletOnFailedOnChainSettlement() {
        StrategyTradingEngine engine = createEngine();
        engine.initializeCredentialsAndSigner();
        engine.syncAccountBalance(100.0);

        String instId = createLiveProbeInstance(engine, 100.0);
        rotateAndSeedBook(engine, 1795200000L, TOKEN_UP_C1, TOKEN_DOWN_C1);

        CoreTradingEngine core = engine.getCoreEngine(instId);
        core.submitOrder(new OrderCommand(
                "maker-10sh", "mkt-15m", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", BigDecimal.valueOf(0.48), BigDecimal.valueOf(10.0), OrderType.GTC_POST_ONLY
        ));
        Awaitility.await().atMost(Duration.ofSeconds(2))
                .untilAsserted(() -> assertThat(core.getOpenOrders())
                        .anyMatch(o -> o.status() == OpenOrder.OrderStatus.OPEN));
        String orderId = lastComputedServerOrderId.get();

        // Fill #1: 4 shares -> PARTIALLY_FILLED
        engine.onRawUserFrame("""
                {
                  "event_type": "trade",
                  "id": "tx-part-1",
                  "status": "MATCHED",
                  "maker_orders": [{
                    "order_id": "%s",
                    "maker_address": "%s",
                    "matched_amount": "4",
                    "price": "0.48",
                    "fee_rate_bps": "0",
                    "side": "BUY"
                  }]
                }
                """.formatted(orderId, TEST_MAKER_ADDRESS), System.currentTimeMillis());
        assertThat(core.getOpenOrders()).hasSize(1);
        assertThat(core.getOpenShares(TradeDirection.UP)).isCloseTo(4.0, within(1e-6));

        // Fill #2: remaining 6 shares -> FILLED (and clears clobToOwner)
        engine.onRawUserFrame("""
                {
                  "event_type": "trade",
                  "id": "tx-part-2",
                  "status": "MATCHED",
                  "maker_orders": [{
                    "order_id": "%s",
                    "maker_address": "%s",
                    "matched_amount": "6",
                    "price": "0.48",
                    "fee_rate_bps": "0",
                    "side": "BUY"
                  }]
                }
                """.formatted(orderId, TEST_MAKER_ADDRESS), System.currentTimeMillis());
        assertThat(core.getOpenOrders()).isEmpty();
        assertThat(core.getOpenShares(TradeDirection.UP)).isCloseTo(10.0, within(1e-6));
        assertThat(core.getCashBalanceUsd()).isCloseTo(95.20, within(1e-6));
        assertThat(engine.getSharedLiveWalletGuard().getWalletBalanceUsd()).isCloseTo(95.20, within(1e-6));
        assertThat(recordedReports).extracting(ExecutionReport::status)
                .containsExactly("NEW", "PARTIALLY_FILLED", "FILLED");

        // On-chain settlement of tx-part-2 FAILS 10s later -> reverts 6 shares & $2.88 even after clobToOwner cleared
        engine.onRawUserFrame("""
                {
                  "event_type": "trade",
                  "id": "tx-part-2",
                  "status": "FAILED",
                  "maker_orders": [{
                    "order_id": "%s",
                    "maker_address": "%s",
                    "matched_amount": "6",
                    "price": "0.48",
                    "fee_rate_bps": "0",
                    "side": "BUY"
                  }]
                }
                """.formatted(orderId, TEST_MAKER_ADDRESS), System.currentTimeMillis() + 10_000L);
        assertThat(core.getOpenShares(TradeDirection.UP)).isCloseTo(4.0, within(1e-6));
        assertThat(core.getCashBalanceUsd()).isCloseTo(98.08, within(1e-6));
        assertThat(engine.getSharedLiveWalletGuard().getWalletBalanceUsd()).isCloseTo(98.08, within(1e-6));
    }

    @Test
    void shouldNotDoubleCountPartialTakerGtcOrderWhenTakerTradeArrivesOnUserWs() {
        customOrderResponseMode.set("PARTIAL_TAKER_GTC");
        StrategyTradingEngine engine = createEngine();
        engine.initializeCredentialsAndSigner();
        engine.syncAccountBalance(100.0);

        String instId = createLiveProbeInstance(engine, 100.0);
        rotateAndSeedBook(engine, 1795200000L, TOKEN_UP_C1, TOKEN_DOWN_C1);

        CoreTradingEngine core = engine.getCoreEngine(instId);
        core.submitOrder(new OrderCommand(
                "taker-gtc-1", "mkt-15m", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", BigDecimal.valueOf(0.50), BigDecimal.valueOf(10.0), OrderType.GTC
        ));
        Awaitility.await().atMost(Duration.ofSeconds(2))
                .untilAsserted(() -> assertThat(core.getOpenShares(TradeDirection.UP)).isCloseTo(5.0, within(1e-6)));
        String orderId = lastComputedServerOrderId.get();

        // /ws/user emits the Taker trade event (taker_order_id = orderId, isMaker = false)
        engine.onRawUserFrame("""
                {
                  "event_type": "trade",
                  "id": "tx-taker-gtc-1",
                  "taker_order_id": "%s",
                  "status": "MATCHED",
                  "side": "BUY",
                  "size": "5",
                  "price": "0.50",
                  "fee_rate_bps": "500"
                }
                """.formatted(orderId), System.currentTimeMillis());

        // Must remain 5.0 shares (NOT double-counted to 10.0 shares!)
        assertThat(core.getOpenShares(TradeDirection.UP)).isCloseTo(5.0, within(1e-6));
        assertThat(core.getOpenOrders()).hasSize(1);
    }

    @Test
    void shouldRecoverPendingCancelOnTransportErrorAndCleanUpNotCanceledAlreadyGone() {
        StrategyTradingEngine engine = createEngine();
        engine.initializeCredentialsAndSigner();
        engine.syncAccountBalance(100.0);

        String instId = createLiveProbeInstance(engine, 100.0);
        rotateAndSeedBook(engine, 1795200000L, TOKEN_UP_C1, TOKEN_DOWN_C1);

        CoreTradingEngine core = engine.getCoreEngine(instId);
        core.submitOrder(new OrderCommand(
                "cancel-recover-1", "mkt-15m", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", BigDecimal.valueOf(0.48), BigDecimal.valueOf(5.0), OrderType.GTC_POST_ONLY
        ));
        Awaitility.await().atMost(Duration.ofSeconds(2))
                .untilAsserted(() -> assertThat(core.getOpenOrders())
                        .anyMatch(o -> o.status() == OpenOrder.OrderStatus.OPEN));

        // 1. Simulate HTTP 500 on DELETE /order -> PENDING_CANCEL recovers back to OPEN!
        customCancelResponseMode.set("HTTP_500");
        core.cancelOrder("cancel-recover-1");
        Awaitility.await().atMost(Duration.ofSeconds(2))
                .untilAsserted(() -> assertThat(core.getOpenOrders().getFirst().status())
                        .isEqualTo(OpenOrder.OrderStatus.OPEN));

        // 2. Retry cancel with not_canceled "already canceled or matched" -> holds in PENDING_CANCEL (AWAITING_WS_RESOLUTION)
        //    preserving collateral reservation until /ws/user CANCELLATION (or TRADE / GET /data/order fallback) arrives!
        customCancelResponseMode.set("ALREADY_GONE");
        core.cancelOrder("cancel-recover-1");
        String orderId = lastComputedServerOrderId.get();
        Awaitility.await().atMost(Duration.ofSeconds(2))
                .untilAsserted(() -> assertThat(core.getOpenOrders().getFirst().status())
                        .isEqualTo(OpenOrder.OrderStatus.PENDING_CANCEL));
        assertThat(core.getReservedBuyCollateralUsd()).isGreaterThan(0.0);

        // /ws/user CANCELLATION confirms the order was actually cancelled (not matched) -> releases slot and collateral!
        engine.onRawUserFrame("""
                {"event_type":"order","type":"CANCELLATION","id":"%s","status":"CANCELED"}
                """.formatted(orderId), System.currentTimeMillis());
        Awaitility.await().atMost(Duration.ofSeconds(2))
                .untilAsserted(() -> assertThat(core.getOpenOrders()).isEmpty());
        assertThat(core.getReservedBuyCollateralUsd()).isCloseTo(0.0, within(1e-6));
    }

    @Test
    void shouldBookLateMakerFillAfterAmbiguousCancelAndSweepStrandedWinningTokensFrom1796850900() throws Exception {
        mockStrandedWinBalanceMicro.set(10_000_000L); // 10.00 stranded winning UP shares ($10.00) on btc-updown-5m-1796850900
        StrategyTradingEngine engine = createEngine();
        engine.initializeCredentialsAndSigner();
        engine.syncAccountBalance(200.0);

        StrategyInstanceStatusDto dto5m = engine.createInstance(new StrategyInstanceRequestDto(
                null, "Probe-Live-5m", "ProbeStrategy", "5m", "LIVE", 200.0,
                0.0, 5_000L, 0L, 0L, 0L, Map.of()
        ));
        String instId = dto5m.config().instanceId();
        engine.discoverAndRotateMarket(Timeframe.FIVE_MINUTES, 1_796_851_201L);
        long tBook = System.currentTimeMillis();
        engine.onRawClobFrame(Timeframe.FIVE_MINUTES, """
                [
                  {"event_type":"book","asset_id":"%s","timestamp":"%d","bids":[{"price":"0.48","size":"100"}],"asks":[{"price":"0.52","size":"100"}]},
                  {"event_type":"book","asset_id":"%s","timestamp":"%d","bids":[{"price":"0.48","size":"100"}],"asks":[{"price":"0.52","size":"100"}]}
                ]
                """.formatted(TOKEN_UP_C1, tBook, TOKEN_DOWN_C1, tBook), tBook);

        CoreTradingEngine core = engine.getCoreEngine(instId);
        core.submitOrder(new OrderCommand(
                "ambig-fill-1", "mkt-5m", "BTC-UP", Timeframe.FIVE_MINUTES,
                "BUY", BigDecimal.valueOf(0.80), BigDecimal.valueOf(10.0), OrderType.GTC_POST_ONLY));
        Awaitility.await().atMost(Duration.ofSeconds(2))
                .untilAsserted(() -> assertThat(core.getOpenOrders())
                        .anyMatch(o -> o.status() == OpenOrder.OrderStatus.OPEN));
        String clobId = lastComputedServerOrderId.get();

        // Fast DELETE returns "already canceled or matched" BEFORE /ws/user TRADE arrives!
        customCancelResponseMode.set("ALREADY_GONE");
        core.cancelOrder("ambig-fill-1");
        Thread.sleep(60L);
        // Must NOT drop the slot or free collateral prematurely
        assertThat(core.getOpenOrders()).hasSize(1);
        assertThat(core.getOpenShares(TradeDirection.UP)).isZero();

        // Late /ws/user TRADE arrives -> books all 10.0 shares into CoreTradingEngine (zero orphans!)
        engine.onRawUserFrame("""
                {
                  "event_type": "trade",
                  "id": "tx-ambig-late-1",
                  "status": "MATCHED",
                  "maker_orders": [{
                    "order_id": "%s",
                    "maker_address": "%s",
                    "matched_amount": "10",
                    "price": "0.80",
                    "fee_rate_bps": "0",
                    "side": "BUY"
                  }]
                }
                """.formatted(clobId, TEST_MAKER_ADDRESS), System.currentTimeMillis());
        Awaitility.await().atMost(Duration.ofSeconds(2)).untilAsserted(() -> {
            assertThat(core.getOpenOrders()).isEmpty();
            assertThat(core.getOpenShares(TradeDirection.UP)).isCloseTo(10.0, within(1e-6));
        });

        // Also verify 2,000ms GET /data/order/{id} fallback when /ws/user frame is dropped on reconnect!
        customCancelResponseMode.set("ALREADY_GONE");
        core.submitOrder(new OrderCommand(
                "ambig-rest-fallback-1", "mkt-5m", "BTC-UP", Timeframe.FIVE_MINUTES,
                "BUY", BigDecimal.valueOf(0.75), BigDecimal.valueOf(5.0), OrderType.GTC_POST_ONLY));
        Awaitility.await().atMost(Duration.ofSeconds(2))
                .untilAsserted(() -> assertThat(core.getOpenOrders())
                        .anyMatch(o -> o.status() == OpenOrder.OrderStatus.OPEN));
        String fbOrderId = lastComputedServerOrderId.get();
        mockSingleOrderResponseJson.set("""
                {"id":"%s","status":"MATCHED","original_size":"5","size_matched":"5","price":"0.75"}
                """.formatted(fbOrderId));
        core.cancelOrder("ambig-rest-fallback-1");
        Thread.sleep(60L);
        assertThat(core.getOpenOrders()).hasSize(1);
        // Simulate /ws/user disconnect triggering immediate GET /data/order/{id} resync!
        engine.onStreamUnexpectedDisconnect(new cz.polymarket.bot.connector.ws.WebSocketStreamTelemetry(
                "POLYMARKET-CLOB-USER", cz.polymarket.bot.connector.ws.ConnectionState.RECONNECTING,
                "127.0.0.1", 0, 0, 0L, 0L, 0L, 0L, 0L, 0L, 1L, 0L, 1006, "error(-104)"));
        Awaitility.await().atMost(Duration.ofSeconds(2)).untilAsserted(() -> {
            assertThat(core.getOpenOrders()).isEmpty();
            assertThat(core.getOpenShares(TradeDirection.UP)).isCloseTo(15.0, within(1e-6));
        });

        // Historical stranded winning token sweep automatically finds & redeems btc-updown-5m-1796850900 ($10.00)!
        int swept = engine.sweepHistoricalStrandedWinningTokens(1_796_851_500L, 3_600L);
        assertThat(swept).isEqualTo(1);
        Awaitility.await().atMost(Duration.ofSeconds(2))
                .untilAsserted(() -> assertThat(relayerSubmitBodies).hasSize(1));
        assertThat(engine.sweepHistoricalStrandedWinningTokens(1_796_851_500L, 3_600L)).isZero();
    }

    @Test
    void shouldClearLiveOrderBookOnCandleRotationAndPreserveLiveBalanceAcrossRestarts() {
        StrategyTradingEngine engine = createEngine();
        engine.initializeCredentialsAndSigner();
        engine.syncAccountBalance(150.0);

        String instId = createLiveProbeInstance(engine, 100.0);
        rotateAndSeedBook(engine, 1795199400L, TOKEN_UP_C1, TOKEN_DOWN_C1);
        assertThat(engine.getMarketStatuses().get("15m").bestBidUp()).isCloseTo(0.48, within(1e-6));

        // Rotate to next 15m candle (1795199400 + 900 = 1795200300) BEFORE any book snapshot arrives for C2:
        // stale levels from C1 MUST be cleared immediately!
        engine.discoverAndRotateMarket(Timeframe.FIFTEEN_MINUTES, 1795200301L);
        assertThat(engine.getMarketStatuses().get("15m").bestBidUp()).isNaN();
        assertThat(engine.getMarketStatuses().get("15m").bestAskUp()).isNaN();

        // Simulate realized profit (+$12.50 -> $112.50) and snapshot restore on a subsequent candle
        CoreTradingEngine core = engine.getCoreEngine(instId);
        core.restoreAccountBalances(112.50, 112.50);
        RuntimeStateSnapshot snap = engine.captureStateSnapshot();

        StrategyTradingEngine restoredEngine = createEngine();
        restoredEngine.restoreStateSnapshot(snap, 1795201205L); // later candle (between-candle restart)
        assertThat(restoredEngine.getCoreEngine(instId).getRealizedEquityUsd()).isCloseTo(112.50, within(1e-6));
        assertThat(restoredEngine.getCoreEngine(instId).getCashBalanceUsd()).isCloseTo(112.50, within(1e-6));
    }

    @Test
    void shouldEvaluatePaperBookMutationOnceAtEndOfMultiLevelPriceChangeFrame() {
        AtomicInteger quoteCallbacks = new AtomicInteger(0);
        StrategyTradingEngine engine = createEngineWithCustomStrategy(
                new ProbeStrategy(recordedReports, quoteCallbacks), false, "");
        StrategyInstanceStatusDto paper = engine.createInstance(new StrategyInstanceRequestDto(
                "paper-frame-1", "Paper-Frame", "ProbeStrategy", "15m", "PAPER", 100.0,
                0.0, 5_000L, 0L, 0L, 0L, Map.of()
        ));
        rotateAndSeedBook(engine, 1795200000L, TOKEN_UP_C1, TOKEN_DOWN_C1);

        CoreTradingEngine core = engine.getCoreEngine(paper.config().instanceId());
        // Resting BUY UP 5 sh @ $0.48 behind 100 sh queueAhead
        core.submitOrder(new OrderCommand(
                "paper-rest-1", "mkt-15m", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", BigDecimal.valueOf(0.48), BigDecimal.valueOf(5.0), OrderType.GTC_POST_ONLY
        ));
        assertThat(core.getOpenOrders()).hasSize(1);

        // Single price_change frame updating BOTH UP ask ($0.52 -> $0.47 cross-through) and DOWN bid ($0.48 -> $0.53)
        long ts = System.currentTimeMillis() + 50L;
        engine.onRawClobFrame(Timeframe.FIFTEEN_MINUTES, """
                {
                  "event_type": "price_change",
                  "timestamp": "%d",
                  "price_changes": [
                    {"asset_id": "%s", "side": "SELL", "price": "0.52", "size": "0", "best_bid": "0.46", "best_ask": "0.47"},
                    {"asset_id": "%s", "side": "SELL", "price": "0.47", "size": "50", "best_bid": "0.46", "best_ask": "0.47"},
                    {"asset_id": "%s", "side": "BUY", "price": "0.48", "size": "0", "best_bid": "0.46", "best_ask": "0.47"},
                    {"asset_id": "%s", "side": "BUY", "price": "0.53", "size": "50", "best_bid": "0.53", "best_ask": "0.54"}
                  ]
                }
                """.formatted(ts, TOKEN_UP_C1, TOKEN_UP_C1, TOKEN_UP_C1, TOKEN_DOWN_C1), ts);

        assertThat(core.getOpenOrders()).isEmpty();
        assertThat(core.getOpenShares(TradeDirection.UP)).isCloseTo(5.0, within(1e-6));
    }

    @Test
    void shouldExecuteLiveBatchSubmitOrdersMergeAndPostCandleRedeemViaRelayer() {
        StrategyTradingEngine engine = createEngine();
        engine.initializeCredentialsAndSigner();
        engine.syncAccountBalance(200.0);

        String instId = createLiveProbeInstance(engine, 200.0);
        rotateAndSeedBook(engine, 1795199400L, TOKEN_UP_C1, TOKEN_DOWN_C1);
        CoreTradingEngine core = engine.getCoreEngine(instId);

        // 1. Atomic 2-sided batch submission via POST /orders (5 sh UP @ $0.47 + 10 sh DOWN @ $0.47)
        OrderCommand upCmd = new OrderCommand(
                "batch-up-1", "mkt-15m", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", BigDecimal.valueOf(0.47), BigDecimal.valueOf(5.0), OrderType.GTC_POST_ONLY);
        OrderCommand downCmd = new OrderCommand(
                "batch-down-1", "mkt-15m", "BTC-DOWN", Timeframe.FIFTEEN_MINUTES,
                "BUY", BigDecimal.valueOf(0.47), BigDecimal.valueOf(10.0), OrderType.GTC_POST_ONLY);
        core.submitOrders(List.of(upCmd, downCmd));

        Awaitility.await().atMost(Duration.ofSeconds(2)).untilAsserted(() -> {
            assertThat(batchOrderBodies).hasSize(1);
            assertThat(core.getOpenOrders())
                    .filteredOn(o -> o.status() == OpenOrder.OrderStatus.OPEN)
                    .hasSize(2);
        });

        String upClobId = core.getOpenOrders().stream()
                .filter(o -> "batch-up-1".equals(o.clientOrderId())).findFirst().orElseThrow().clobOrderId();
        String downClobId = core.getOpenOrders().stream()
                .filter(o -> "batch-down-1".equals(o.clientOrderId())).findFirst().orElseThrow().clobOrderId();

        // Fill both orders on /ws/user: 5 UP @ $0.47 ($2.35) + 10 DOWN @ $0.47 ($4.70) = $7.05 spent -> $192.95 cash
        engine.onRawUserFrame("""
                {
                  "event_type": "trade",
                  "id": "tx-pair-1",
                  "status": "MATCHED",
                  "maker_orders": [
                    {"order_id":"%s","maker_address":"%s","matched_amount":"5","price":"0.47","fee_rate_bps":"0","side":"BUY"},
                    {"order_id":"%s","maker_address":"%s","matched_amount":"10","price":"0.47","fee_rate_bps":"0","side":"BUY"}
                  ]
                }
                """.formatted(upClobId, TEST_MAKER_ADDRESS, downClobId, TEST_MAKER_ADDRESS), System.currentTimeMillis());

        assertThat(core.getOpenShares(TradeDirection.UP)).isCloseTo(5.0, within(1e-6));
        assertThat(core.getOpenShares(TradeDirection.DOWN)).isCloseTo(10.0, within(1e-6));
        assertThat(core.getCashBalanceUsd()).isCloseTo(192.95, within(1e-6));
        assertThat(engine.getSharedLiveWalletGuard().getWalletBalanceUsd()).isCloseTo(192.95, within(1e-6));

        // Subsequent MINED and CONFIRMED echoes after terminal fill cleanup must NEVER double-deduct SharedLiveWalletGuard!
        for (String statusEcho : List.of("MINED", "CONFIRMED")) {
            engine.onRawUserFrame("""
                    {
                      "event_type": "trade",
                      "id": "tx-pair-1",
                      "status": "%s",
                      "maker_orders": [
                        {"order_id":"%s","maker_address":"%s","matched_amount":"5","price":"0.47","fee_rate_bps":"0","side":"BUY"},
                        {"order_id":"%s","maker_address":"%s","matched_amount":"10","price":"0.47","fee_rate_bps":"0","side":"BUY"}
                      ]
                    }
                    """.formatted(statusEcho, upClobId, TEST_MAKER_ADDRESS, downClobId, TEST_MAKER_ADDRESS),
                    System.currentTimeMillis());
        }
        assertThat(engine.getSharedLiveWalletGuard().getWalletBalanceUsd()).isCloseTo(192.95, within(1e-6));

        // 2. Simulate first 2 Relayer /submit calls failing (MATCHED not yet MINED on Polygon), then succeeding on retry!
        relayerFailuresRemaining.set(2);
        long merged = core.requestMergePairedPositions();
        assertThat(merged).isEqualTo(5L);
        Awaitility.await().atMost(Duration.ofSeconds(3)).untilAsserted(() -> {
            assertThat(relayerSubmitBodies).hasSize(3);
            assertThat(core.getCashBalanceUsd()).isCloseTo(197.95, within(1e-6));
            assertThat(engine.getSharedLiveWalletGuard().getWalletBalanceUsd()).isCloseTo(197.95, within(1e-6));
        });
        assertThat(core.getOpenShares(TradeDirection.UP)).isCloseTo(0.0, within(1e-6));
        assertThat(core.getOpenShares(TradeDirection.DOWN)).isCloseTo(5.0, within(1e-6));

        // 3. Resolve candle and immediately request cooperative restart: engine must stay STOPPING_FOR_RESTART while REDEEM is pending!
        relayerSubmitDelayMs.set(250L);
        core.resolveCandle(TradeDirection.DOWN, 89_900.0, System.currentTimeMillis());
        assertThat(core.getPendingSettlementUsd()).isCloseTo(5.00, within(1e-6));
        assertThat(engine.prepareRestart().readyForRestart()).isFalse();

        Awaitility.await().atMost(Duration.ofSeconds(3)).untilAsserted(() -> {
            assertThat(relayerSubmitBodies).hasSize(4);
            assertThat(core.getCashBalanceUsd()).isCloseTo(202.95, within(1e-6));
            assertThat(engine.getSharedLiveWalletGuard().getWalletBalanceUsd()).isCloseTo(202.95, within(1e-6));
            assertThat(core.getPendingSettlementUsd()).isCloseTo(0.0, within(1e-6));
            assertThat(engine.getRestartStatus().readyForRestart()).isTrue();
        });
    }

    @Test
    void shouldNotDoubleDeductWalletGuardWhenTakerWsMatchedArrivesBeforeHttpPostResponse() throws Exception {
        StrategyTradingEngine engine = createEngine();
        engine.initializeCredentialsAndSigner();
        engine.syncAccountBalance(100.0);

        String instId = createLiveProbeInstance(engine, 100.0);
        rotateAndSeedBook(engine, 1795199400L, TOKEN_UP_C1, TOKEN_DOWN_C1);
        CoreTradingEngine core = engine.getCoreEngine(instId);

        customOrderResponseMode.set("FAK_MATCHED_5_AT_50C");
        postOrderDelayMs.set(250L);
        orderReceivedOnServerLatch = new CountDownLatch(1);

        // Submit 5 sh @ $0.50 FAK BUY ($2.50 + $0.0625 taker fee at 5% = $2.5625)
        core.submitOrder(new OrderCommand(
                "fak-race-1", "mkt-15m", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", BigDecimal.valueOf(0.50), BigDecimal.valueOf(5.0), OrderType.FAK));

        assertThat(orderReceivedOnServerLatch.await(2, TimeUnit.SECONDS)).isTrue();
        String exactOrderId = lastComputedServerOrderId.get();

        // Deliver /ws/user Taker MATCHED BEFORE HTTP POST /order completes!
        engine.onRawUserFrame("""
                {
                  "event_type": "trade",
                  "id": "trade-fak-race-1",
                  "taker_order_id": "%s",
                  "asset_id": "%s",
                  "side": "BUY",
                  "size": "5",
                  "price": "0.50",
                  "fee_rate_bps": "500",
                  "status": "MATCHED",
                  "trader_side": "TAKER"
                }
                """.formatted(exactOrderId, TOKEN_UP_C1), System.currentTimeMillis());

        // Wait for HTTP POST /order response + report delivery
        Awaitility.await().atMost(Duration.ofSeconds(2)).untilAsserted(() -> {
            assertThat(core.getOpenShares(TradeDirection.UP)).isCloseTo(5.0, within(1e-6));
            assertThat(core.getCashBalanceUsd()).isCloseTo(97.4375, within(1e-6));
            // Must be deducted ONCE ($100.00 - $2.5625 = $97.4375), NOT twice ($94.875)!
            assertThat(engine.getSharedLiveWalletGuard().getWalletBalanceUsd()).isCloseTo(97.4375, within(1e-6));
        });
    }

    @Test
    void shouldEnsureV2TradingApprovalsAndRefreshClobCollateralAllowanceOnLiveStart() {
        mockV2ApprovalsConfirmed.set(false);
        StrategyTradingEngine engine = createEngineWithCustomStrategy(
                new ProbeStrategy(recordedReports, new AtomicInteger()),
                true,
                "http://localhost:" + port + "/rpc");
        engine.initializeCredentialsAndSigner();
        engine.syncAccountBalance(200.0);

        createLiveProbeInstance(engine, 200.0);

        Awaitility.await().atMost(Duration.ofSeconds(3)).untilAsserted(() -> {
            assertThat(relayerSubmitBodies).hasSize(1);
            JsonNode submitJson = objectMapper.readTree(relayerSubmitBodies.getFirst());
            assertThat(submitJson.path("depositWalletParams").path("calls").size()).isEqualTo(4);
            assertThat(balanceAllowanceUpdateQueries).anyMatch(q -> q.contains("asset_type=COLLATERAL"));
        });
    }

    @Test
    void shouldRouteProtocolV2MergeAndRedeemViaRouterAcrossCandleRollover() throws Exception {
        mockV2ApprovalsConfirmed.set(true);
        mockV2MergedYet.set(false);
        StrategyTradingEngine engine = createEngineWithCustomStrategy(
                new ProbeStrategy(recordedReports, new AtomicInteger()),
                false,
                "http://localhost:" + port + "/rpc");
        engine.initializeCredentialsAndSigner();
        engine.syncAccountBalance(200.0);

        String instId = createLiveProbeInstance(engine, 200.0);
        // Candle 1 uses Gamma `positionIds` fallback with Protocol V2 PositionIds
        rotateAndSeedBook(engine, 1795400100L, V2_POS_UP_C1, V2_POS_DOWN_C1);
        CoreTradingEngine core = engine.getCoreEngine(instId);

        core.submitOrders(List.of(
                new OrderCommand("v2-up-1", "mkt-15m", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                        "BUY", BigDecimal.valueOf(0.47), BigDecimal.valueOf(5.0), OrderType.GTC_POST_ONLY),
                new OrderCommand("v2-down-1", "mkt-15m", "BTC-DOWN", Timeframe.FIFTEEN_MINUTES,
                        "BUY", BigDecimal.valueOf(0.47), BigDecimal.valueOf(10.0), OrderType.GTC_POST_ONLY)
        ));
        Awaitility.await().atMost(Duration.ofSeconds(2)).untilAsserted(() ->
                assertThat(core.getOpenOrders()).filteredOn(o -> o.status() == OpenOrder.OrderStatus.OPEN).hasSize(2));

        String upClobId = core.getOpenOrders().stream()
                .filter(o -> "v2-up-1".equals(o.clientOrderId())).findFirst().orElseThrow().clobOrderId();
        String downClobId = core.getOpenOrders().stream()
                .filter(o -> "v2-down-1".equals(o.clientOrderId())).findFirst().orElseThrow().clobOrderId();

        engine.onRawUserFrame("""
                {
                  "event_type": "trade",
                  "id": "tx-v2-pair-1",
                  "status": "MATCHED",
                  "maker_orders": [
                    {"order_id":"%s","maker_address":"%s","matched_amount":"5","price":"0.47","fee_rate_bps":"0","side":"BUY"},
                    {"order_id":"%s","maker_address":"%s","matched_amount":"10","price":"0.47","fee_rate_bps":"0","side":"BUY"}
                  ]
                }
                """.formatted(upClobId, TEST_MAKER_ADDRESS, downClobId, TEST_MAKER_ADDRESS), System.currentTimeMillis());

        long merged = core.requestMergePairedPositions();
        assertThat(merged).isEqualTo(5L);
        Awaitility.await().atMost(Duration.ofSeconds(2)).untilAsserted(() -> {
            assertThat(relayerSubmitBodies).hasSize(1);
            JsonNode mergeCall = objectMapper.readTree(relayerSubmitBodies.getFirst())
                    .path("depositWalletParams").path("calls").get(0);
            assertThat(mergeCall.path("target").asText()).isEqualTo(PolymarketRelayerClient.PROTOCOL_V2_ROUTER);
            assertThat(mergeCall.path("data").asText())
                    .isEqualTo(PolymarketRelayerClient.encodeV2RouterMergeCall(V2_POS_UP_C1, 5_000_000L).dataHex());
        });

        // Resolve candle 1 and immediately rotate activeMarketInfo to candle 2 (legacy tokens) before delayed REDEEM runs!
        core.resolveCandle(TradeDirection.DOWN, 90_000.0, System.currentTimeMillis());
        rotateAndSeedBook(engine, 1795401000L, TOKEN_UP_C2, TOKEN_DOWN_C2);

        Awaitility.await().atMost(Duration.ofSeconds(2)).untilAsserted(() -> {
            assertThat(relayerSubmitBodies).hasSize(2);
            JsonNode redeemCalls = objectMapper.readTree(relayerSubmitBodies.get(1))
                    .path("depositWalletParams").path("calls");
            assertThat(redeemCalls.size()).isEqualTo(1);
            assertThat(redeemCalls.get(0).path("target").asText())
                    .isEqualTo(PolymarketRelayerClient.PROTOCOL_V2_ROUTER);
            assertThat(redeemCalls.get(0).path("data").asText())
                    .isEqualTo(PolymarketRelayerClient.encodeV2RouterRedeemCall(V2_POS_UP_C1, 1, 5_000_000L).dataHex());
        });
    }

    @Test
    void concurrentLiveInstancesOnSameCandleShouldShareSingleDeduplicatedRelayerRedeemTransaction() {
        StrategyTradingEngine engine = createEngine();
        engine.initializeCredentialsAndSigner();
        engine.syncAccountBalance(2_000.0);
        String instA = createLiveProbeInstance(engine, 1_000.0);
        String instB = createLiveProbeInstance(engine, 1_000.0);
        long cycle1 = 1_795_199_400L;
        rotateAndSeedBook(engine, cycle1, TOKEN_UP_C1, TOKEN_DOWN_C1);
        long t0 = cycle1 * 1_000L + 5_000L;
        CoreTradingEngine coreA = engine.getCoreEngine(instA);
        CoreTradingEngine coreB = engine.getCoreEngine(instB);
        coreA.beginCandleCycle(cycle1, cycle1 + 900L, 90_000.0, TOKEN_UP_C1, TOKEN_DOWN_C1, false);
        coreB.beginCandleCycle(cycle1, cycle1 + 900L, 90_000.0, TOKEN_UP_C1, TOKEN_DOWN_C1, false);

        // Both LIVE instances hold winning UP positions on the SAME market candle
        coreA.submitOrder(new OrderCommand(
                "redeem-a", "mkt", TOKEN_UP_C1, Timeframe.FIFTEEN_MINUTES, "BUY",
                BigDecimal.valueOf(0.40), BigDecimal.valueOf(10), OrderType.GTC_POST_ONLY));
        coreA.onExecutionReport(new ExecutionReport(
                "redeem-a", "0xa", "FILLED", BigDecimal.valueOf(0.40), BigDecimal.valueOf(10),
                t0 + 100L, "", true), t0 + 100L, 5L);

        coreB.submitOrder(new OrderCommand(
                "redeem-b", "mkt", TOKEN_UP_C1, Timeframe.FIFTEEN_MINUTES, "BUY",
                BigDecimal.valueOf(0.45), BigDecimal.valueOf(20), OrderType.GTC_POST_ONLY));
        coreB.onExecutionReport(new ExecutionReport(
                "redeem-b", "0xb", "FILLED", BigDecimal.valueOf(0.45), BigDecimal.valueOf(20),
                t0 + 120L, "", true), t0 + 120L, 5L);

        // Both resolve UP simultaneously -> scheduleRedeemPositions called twice, but ONLY 1 Relayer tx must fire!
        coreA.resolveCandle(TradeDirection.UP, 90_500.0, (cycle1 + 900L) * 1_000L);
        coreB.resolveCandle(TradeDirection.UP, 90_500.0, (cycle1 + 900L) * 1_000L);

        Awaitility.await().atMost(Duration.ofSeconds(3)).untilAsserted(() -> {
            assertThat(coreA.getCashBalanceUsd()).isCloseTo(1_006.0, within(1e-6));
            assertThat(coreB.getCashBalanceUsd()).isCloseTo(1_011.0, within(1e-6));
            assertThat(coreA.getPendingSettlementUsd()).isCloseTo(0.0, within(1e-6));
            assertThat(coreB.getPendingSettlementUsd()).isCloseTo(0.0, within(1e-6));
        });
        assertThat(relayerSubmitBodies).hasSize(1);
    }

    private String createLiveProbeInstance(StrategyTradingEngine engine, double capitalUsd) {
        StrategyInstanceStatusDto dto = engine.createInstance(new StrategyInstanceRequestDto(
                null, "Probe-Live", "ProbeStrategy", "15m", "LIVE", capitalUsd,
                0.0, 5_000L, 0L, 0L, 0L, Map.of()
        ));
        return dto.config().instanceId();
    }

    private void rotateAndSeedBook(StrategyTradingEngine engine, long cycleSec, String upTok, String downTok) {
        engine.discoverAndRotateMarket(Timeframe.FIFTEEN_MINUTES, cycleSec + 1L);
        long tBook = System.currentTimeMillis();
        engine.onRawClobFrame(Timeframe.FIFTEEN_MINUTES, """
                [
                  {"event_type":"book","asset_id":"%s","timestamp":"%d","bids":[{"price":"0.48","size":"100"}],"asks":[{"price":"0.52","size":"100"}]},
                  {"event_type":"book","asset_id":"%s","timestamp":"%d","bids":[{"price":"0.48","size":"100"}],"asks":[{"price":"0.52","size":"100"}]}
                ]
                """.formatted(upTok, tBook, downTok, tBook), tBook);
    }

    private StrategyTradingEngine createEngine() {
        return createEngineWithCustomStrategy(new ProbeStrategy(recordedReports, new AtomicInteger()), false, "");
    }

    private StrategyTradingEngine createEngineWithCustomStrategy(
            TradingStrategy probe,
            boolean streamsEnabled,
            String polygonRpcUrl) {
        PolymarketSecretsResolver secretsResolver = new PolymarketSecretsResolver(
                Optional.of(TEST_PRIVATE_KEY),
                Optional.of(TEST_API_KEY),
                Optional.of("passphrase-live"),
                Optional.of("MTIzNDU2Nzg5MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTI="),
                Optional.of(TEST_MAKER_ADDRESS),
                Optional.of(TEST_EOA_ADDRESS),
                Optional.of("test-relayer-key")
        );
        HttpClient httpClient = HttpClient.newHttpClient();
        String baseHttpUrl = "http://localhost:" + port;
        StrategyParameterService paramService = new StrategyParameterService(
                new StrategyRegistry(Map.of(probe.getName(), probe)));
        PolymarketGammaClient gammaClient = new PolymarketGammaClient(baseHttpUrl, httpClient, objectMapper);
        PolymarketClobClient clobClient = new PolymarketClobClient(
                vertx, marketWsRuntime, "ws://localhost:" + port + "/ws/clob", 1000L, 10000L);
        StrategyTradingEngine engine = new StrategyTradingEngine(
                paramService,
                secretsResolver,
                new PolymarketClobRestClient(baseHttpUrl, httpClient, objectMapper, secretsResolver),
                new PolymarketRelayerClient(baseHttpUrl, polygonRpcUrl, httpClient, objectMapper, secretsResolver, 20L, 5),
                gammaClient,
                clobClient,
                new PolymarketPolyBoltClient(
                        marketWsRuntime, "ws://localhost:" + port + "/ws/polybolt",
                        Optional.of(TEST_API_KEY),
                        Optional.of("MTIzNDU2Nzg5MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTI="),
                        Optional.of("passphrase-live"),
                        Optional.of("test-chainlink-key"),
                        "auto",
                        1000L, 10000L, 30_000L),
                binanceConnector,
                krakenConnector,
                coinbaseConnector,
                new SpotHistoryBackfillClient(httpClient, objectMapper, baseHttpUrl, baseHttpUrl, baseHttpUrl),
                new PolymarketLifecycleCoordinator(gammaClient, clobClient,
                        new PolymarketMarketStorageManager(tempDir.resolve("collector-ws").toString()),
                        "BTCUSDT", List.of("15m", "5m"), 1),
                new PolymarketStreamParser(objectMapper, "BTCUSDT"),
                spotStreamProcessor,
                tradeHistoryRepository,
                stateStore,
                new SystemNetworkTelemetryMonitor(),
                new CloudWatchEmfMetricsPublisher(false, "127.0.0.1", 25888, "/test", "emf", "PolymarketBot/App", "polymarket-bot"),
                new OrderLatencyTracker(new DailyOrderLatencyStorageManager(tempDir.resolve("latency-ws").toString(), objectMapper)),
                vertx,
                "BTCUSDT",
                streamsEnabled,
                false,
                15,
                false,
                0.0,
                5_000L,
                1_000.0,
                0L,
                0L,
                0L,
                0L,
                "STATIC",
                "EMPIRICAL",
                15L
        );
        createdEngines.add(engine);
        return engine;
    }

    private static final class ProbeStrategy implements TradingStrategy {
        private final List<ExecutionReport> reports;
        private final AtomicInteger quoteCalls;
        private Timeframe timeframe = Timeframe.FIFTEEN_MINUTES;

        ProbeStrategy(List<ExecutionReport> reports, AtomicInteger quoteCalls) {
            this.reports = reports;
            this.quoteCalls = quoteCalls;
        }

        @Override
        public String getName() {
            return "ProbeStrategy";
        }

        @Override
        public Timeframe getTimeframe() {
            return timeframe;
        }

        @Override
        public TradingStrategy createInstance() {
            return new ProbeStrategy(reports, quoteCalls);
        }

        @Override
        public boolean requiresAllBookMutations() {
            return true;
        }

        @Override
        public void init(StrategyContext context) {
        }

        @Override
        public void onOrderBookQuote(OrderBookQuote quote) {
            quoteCalls.incrementAndGet();
        }

        @Override
        public void onExecutionReport(ExecutionReport report) {
            reports.add(report);
        }

        @Override
        public void onCandleResolution(TradeDirection winningSide) {
        }

        @Override
        public void reset() {
        }
    }
}
