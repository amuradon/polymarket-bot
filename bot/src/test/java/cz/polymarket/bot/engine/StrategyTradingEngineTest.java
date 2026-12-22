package cz.polymarket.bot.engine;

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
import cz.polymarket.bot.connector.polymarket.PolymarketMarketInfo;
import cz.polymarket.bot.connector.polymarket.PolymarketPolyBoltClient;
import cz.polymarket.bot.connector.polymarket.auth.PolymarketSecretsResolver;
import cz.polymarket.bot.connector.polymarket.clob.PolymarketClobRestClient;
import cz.polymarket.bot.connector.polymarket.relayer.PolymarketRelayerClient;
import cz.polymarket.bot.connector.polymarket.stream.PolymarketStreamParser;
import cz.polymarket.bot.connector.spot.SpotHistoryBackfillClient;
import cz.polymarket.bot.connector.ws.ConnectionState;
import cz.polymarket.bot.connector.ws.MarketWebSocketRuntime;
import cz.polymarket.bot.domain.Timeframe;
import cz.polymarket.bot.indicators.FastSpotMicroIndicator;
import cz.polymarket.bot.indicators.FastSpotMicroIndicatorConfig;
import cz.polymarket.bot.indicators.SpotTwapIndicator;
import cz.polymarket.bot.monitoring.CloudWatchEmfMetricsPublisher;
import cz.polymarket.bot.monitoring.OrderLatencyTracker;
import cz.polymarket.bot.monitoring.SystemNetworkTelemetryMonitor;
import cz.polymarket.bot.state.RuntimeStateSnapshot;
import cz.polymarket.bot.state.RuntimeStateStore;
import cz.polymarket.bot.state.StrategyInstanceStateSnapshot;
import cz.polymarket.bot.state.TimeframeStateSnapshot;
import cz.polymarket.bot.storage.TradeHistoryRepository;
import cz.polymarket.bot.strategy.LatencyDataCollectingNoopStrategy;
import cz.polymarket.bot.strategy.LatencyDataCollectingNoopStrategyConfig;
import cz.polymarket.bot.strategy.OrderCommand;
import cz.polymarket.bot.strategy.OrderType;
import cz.polymarket.bot.strategy.StrategyParameterService;
import cz.polymarket.bot.strategy.StrategyRegistry;
import cz.polymarket.bot.strategy.TradeDirection;
import cz.polymarket.bot.stream.SpotTwapProcessor;
import cz.polymarket.bot.web.CancelResultDto;
import cz.polymarket.bot.web.RestartStatusDto;
import cz.polymarket.bot.web.StrategyInstanceRequestDto;
import cz.polymarket.bot.web.StrategyInstanceStatusDto;
import io.vertx.core.Vertx;
import io.vertx.core.http.HttpServer;
import io.vertx.core.http.ServerWebSocket;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.handler.BodyHandler;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.net.http.HttpClient;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

/**
 * Comprehensive synthetic tests for the multi-strategy, multi-timeframe {@link StrategyTradingEngine}:
 * <ul>
 *   <li>Collector-Only mode (0 instances) and dynamic runtime creation</li>
 *   <li>Concurrent 5m + 15m mixed LIVE and PAPER execution without HTTP blocking (CPU #3 async)</li>
 *   <li>PAPER vs LIVE L2 orderbook isolation</li>
 *   <li>Per-instance ({@code DELETE /orders}) vs global ({@code DELETE /cancel-all}) cancellation + {@code PENDING_NEW} auto-cancel race guard</li>
 *   <li>Cooperative graceful restart handshake ({@code STOPPING_FOR_RESTART} -> {@code WAITING_FOR_RESTART} -> snapshot / cancel)</li>
 *   <li>Startup CLOB reconciliation (orphan cancellation and conditional token balance mismatch fail-safe to {@code OFF})</li>
 *   <li>Paper L2 sweep, taker speed bump cancellation, and {@code last_trade_price} maker fills</li>
 * </ul>
 */
class StrategyTradingEngineTest {

    private static final String TEST_PRIVATE_KEY =
            "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";
    private static final String TEST_EOA_ADDRESS =
            "0x2c7536E3605D9C16a7a3D7b1898e529396a65c23";
    private static final String TEST_MAKER_ADDRESS =
            "0x70997970C51812dc3A010C7d01b50e0d17dc79C8";
    private static final String TEST_TOKEN_UP_15M =
            "50942702967128588059751532145364262040082665861951814492817689719364041142318";
    private static final String TEST_TOKEN_DOWN_15M =
            "50942702967128588059751532145364262040082665861951814492817689719364041142319";
    private static final String TEST_TOKEN_UP_5M =
            "60942702967128588059751532145364262040082665861951814492817689719364041142318";
    private static final String TEST_TOKEN_DOWN_5M =
            "60942702967128588059751532145364262040082665861951814492817689719364041142319";

    @TempDir
    Path tempDir;

    private Vertx vertx;
    private MarketWebSocketRuntime marketWsRuntime;
    private HttpServer mockServer;
    private int port;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private BinanceStreamConnector binanceConnector;
    private KrakenStreamConnector krakenConnector;
    private CoinbaseStreamConnector coinbaseConnector;
    private SpotTwapProcessor spotStreamProcessor;
    private TradeHistoryRepository tradeHistoryRepository;
    private RuntimeStateStore stateStore;
    private final List<StrategyTradingEngine> createdEngines = new CopyOnWriteArrayList<>();

    private final List<String> orderBodies = new CopyOnWriteArrayList<>();
    private final List<String> cancelPathsAndBodies = new CopyOnWriteArrayList<>();
    private final AtomicLong mockOrderResponseDelayMs = new AtomicLong(0L);
    private final AtomicLong mockCollateralMicroUsdc = new AtomicLong(2_000_000_000L);
    private final AtomicLong mockConditionalTokenMicroShares = new AtomicLong(100_000_000L);
    private final AtomicReference<String> mockOpenOrdersJson = new AtomicReference<>("[]");
    private final AtomicReference<String> mockOrderIdPrefix = new AtomicReference<>("0xorder-live-maker-");
    private final AtomicLong orderSeq = new AtomicLong(1L);
    private final List<ServerWebSocket> wsClients = new CopyOnWriteArrayList<>();
    private final ConcurrentHashMap<String, Double> mockGammaPriceToBeatBySlug = new ConcurrentHashMap<>();
    private final AtomicLong gammaRequestCount = new AtomicLong(0L);

    @BeforeEach
    void setUp() throws Exception {
        orderBodies.clear();
        cancelPathsAndBodies.clear();
        wsClients.clear();
        createdEngines.clear();
        mockOrderResponseDelayMs.set(0L);
        mockCollateralMicroUsdc.set(2_000_000_000L);
        mockConditionalTokenMicroShares.set(100_000_000L);
        mockOpenOrdersJson.set("[]");
        orderSeq.set(1L);
        mockGammaPriceToBeatBySlug.clear();
        gammaRequestCount.set(0L);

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

        router.get("/balance-allowance").handler(ctx -> {
            String assetType = ctx.queryParams().get("asset_type");
            long val = "CONDITIONAL".equalsIgnoreCase(assetType)
                    ? mockConditionalTokenMicroShares.get()
                    : mockCollateralMicroUsdc.get();
            ctx.response()
                    .putHeader("Content-Type", "application/json")
                    .end("""
                            {"balance":"%d","allowances":{}}
                            """.formatted(val));
        });

        router.get("/markets/slug/:slug").handler(ctx -> {
            gammaRequestCount.incrementAndGet();
            String slug = ctx.pathParam("slug");
            boolean is5m = slug.contains("-5m-");
            String upTok = is5m ? TEST_TOKEN_UP_5M : TEST_TOKEN_UP_15M;
            String downTok = is5m ? TEST_TOKEN_DOWN_5M : TEST_TOKEN_DOWN_15M;
            Double priceToBeat = mockGammaPriceToBeatBySlug.get(slug);
            String eventsJson = priceToBeat != null
                    ? ",\"events\":[{\"slug\":\"" + slug + "\",\"eventMetadata\":{\"priceToBeat\":" + priceToBeat + "}}]"
                    : "";
            ctx.response()
                    .putHeader("Content-Type", "application/json")
                    .end("""
                            {
                              "id": "%s",
                              "slug": "%s",
                              "conditionId": "0xcond-%s",
                              "clobTokenIds": "[\\"%s\\", \\"%s\\"]",
                              "outcomes": "[\\"Up\\", \\"Down\\"]",
                              "closed": false%s
                            }
                            """.formatted(is5m ? "5001" : "15001", slug, is5m ? "5m" : "15m", upTok, downTok, eventsJson));
        });

        router.get("/time").handler(ctx -> ctx.response()
                .putHeader("Content-Type", "application/json")
                .end("1795000000"));

        router.get("/data/orders").handler(ctx -> ctx.response()
                .putHeader("Content-Type", "application/json")
                .end(mockOpenOrdersJson.get()));

        router.post("/order").handler(ctx -> {
            String body = ctx.body().asString();
            orderBodies.add(body);
            boolean isSell = body.contains("\"side\":\"SELL\"");
            boolean isPostOnly = body.contains("\"postOnly\":true");
            long seq = orderSeq.getAndIncrement();
            String responseBody;
            if (isPostOnly) {
                responseBody = """
                        {
                          "success": true,
                          "errorMsg": "",
                          "orderID": "%s%d",
                          "transactionsHashes": [],
                          "status": "live",
                          "takingAmount": "0",
                          "makingAmount": "0"
                        }
                        """.formatted(mockOrderIdPrefix.get(), seq);
            } else {
                responseBody = """
                        {
                          "success": true,
                          "errorMsg": "",
                          "orderID": "0xorder-live-filled-%d",
                          "transactionsHashes": ["0xtx-%d"],
                          "status": "matched",
                          "takingAmount": "%s",
                          "makingAmount": "%s"
                        }
                        """.formatted(seq, seq, isSell ? "70" : "100", isSell ? "100" : "55");
            }
            long delayMs = mockOrderResponseDelayMs.get();
            if (delayMs > 0L) {
                vertx.setTimer(delayMs, id -> ctx.response()
                        .putHeader("Content-Type", "application/json")
                        .end(responseBody));
            } else {
                ctx.response()
                        .putHeader("Content-Type", "application/json")
                        .end(responseBody);
            }
        });

        router.delete("/order").handler(ctx -> {
            String raw = ctx.body().asString();
            cancelPathsAndBodies.add("DELETE /order " + raw);
            String orderId = "ok";
            try {
                String parsed = objectMapper.readTree(raw).path("orderID").asText("");
                if (!parsed.isEmpty()) {
                    orderId = parsed;
                }
            } catch (Exception ignored) {
            }
            ctx.response().putHeader("Content-Type", "application/json")
                    .end("{\"canceled\":[\"" + orderId + "\"],\"not_canceled\":{}}");
        });

        router.delete("/orders").handler(ctx -> {
            String raw = ctx.body().asString();
            cancelPathsAndBodies.add("DELETE /orders " + raw);
            List<String> canceled = new ArrayList<>();
            Map<String, String> notCanceled = new LinkedHashMap<>();
            try {
                var arr = objectMapper.readTree(raw);
                if (arr != null && arr.isArray()) {
                    for (var n : arr) {
                        String id = n.asText("");
                        if (id.startsWith(mockOrderIdPrefix.get())) {
                            canceled.add(id);
                        } else if (!id.isEmpty()) {
                            notCanceled.put(id, "order can't be found");
                        }
                    }
                }
            } catch (Exception ignored) {
            }
            try {
                ctx.response().putHeader("Content-Type", "application/json")
                        .end(objectMapper.writeValueAsString(Map.of("canceled", canceled, "not_canceled", notCanceled)));
            } catch (Exception e) {
                ctx.response().setStatusCode(500).end(e.getMessage());
            }
        });

        router.delete("/cancel-all").handler(ctx -> {
            cancelPathsAndBodies.add("DELETE /cancel-all");
            ctx.response().putHeader("Content-Type", "application/json")
                    .end("{\"canceled\":[\"all\"],\"not_canceled\":{}}");
        });

        mockServer = vertx.createHttpServer();
        mockServer.requestHandler(req -> {
            if ("websocket".equalsIgnoreCase(req.getHeader("Upgrade"))) {
                req.toWebSocket().onSuccess(ws -> {
                    wsClients.add(ws);
                    ws.textMessageHandler(msg -> {
                        if (msg.contains("\"op\":\"auth\"")) {
                            ws.writeTextMessage("{\"op\":\"authed\"}");
                        } else if (msg.contains("\"op\":\"ping\"")) {
                            ws.writeTextMessage("{\"op\":\"pong\"}");
                        }
                    });
                });
                return;
            }
            router.handle(req);
        });
        mockServer.listen(0).toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        port = mockServer.actualPort();

        binanceConnector = new BinanceStreamConnector(
                marketWsRuntime, "ws://localhost:" + port + "/binance/spot",
                "ws://localhost:" + port + "/binance/futures", 1000L, 10000L);
        krakenConnector = new KrakenStreamConnector(
                marketWsRuntime, "ws://localhost:" + port + "/kraken/ws/v2", 1000L, 10000L);
        coinbaseConnector = new CoinbaseStreamConnector(
                marketWsRuntime, "ws://localhost:" + port + "/coinbase/ws", 1000L, 10000L);
        SpotTwapIndicator spotTwapIndicator = new SpotTwapIndicator();
        FastSpotMicroIndicator fastSpotMicroIndicator =
                new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults());
        cz.polymarket.bot.indicators.SpotVolatilityIndicator spotVolatilityIndicator =
                new cz.polymarket.bot.indicators.SpotVolatilityIndicator(fastSpotMicroIndicator);
        spotStreamProcessor = new SpotTwapProcessor(
                objectMapper, List.of(spotTwapIndicator, fastSpotMicroIndicator, spotVolatilityIndicator), "BTCUSDT");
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
    void shouldStartInCollectorOnlyModeWithZeroInstancesAndDynamicallyAdd5mInstance() {
        StrategyTradingEngine engine = createEngine(false, 5_000L, 0L);
        long nowSec = (System.currentTimeMillis() / 1_000L);
        engine.startConfiguredInstances(nowSec);

        assertThat(engine.getInstanceStatuses()).isEmpty();
        assertThat(engine.countActiveInstances()).isZero();
        assertThat(engine.evaluateStrategyHealth(new java.util.ArrayList<>())).isTrue();

        StrategyInstanceStatusDto created = engine.createInstance(new StrategyInstanceRequestDto(
                null, "LatencyNoop-5m", "LatencyDataCollectingNoopStrategy", "5m", "PAPER", 500.0,
                null, null, null, null, null, Map.of()
        ));
        assertThat(created.config().timeframe()).isEqualTo(Timeframe.FIVE_MINUTES);
        assertThat(created.runtimeState()).isEqualTo(StrategyRuntimeState.RUNNING);
        assertThat(engine.countActiveInstances()).isEqualTo(1);
    }

    @Test
    void shouldExecuteConcurrent5mAnd15mMixedLiveAndPaperWithoutHttpBlockingAndIsolateCancellations() {
        StrategyTradingEngine engine = createEngine(false, 5_000L, 0L);
        engine.initializeCredentialsAndSigner();
        engine.syncAccountBalance(500.0);

        StrategyInstanceStatusDto live15m = engine.createInstance(new StrategyInstanceRequestDto(
                null, "Live-15m", "LatencyDataCollectingNoopStrategy", "15m", "LIVE", 1000.0,
                null, null, null, null, null, Map.of()
        ));
        StrategyInstanceStatusDto paper5m = engine.createInstance(new StrategyInstanceRequestDto(
                null, "Paper-5m", "LatencyDataCollectingNoopStrategy", "5m", "PAPER", 1000.0,
                null, null, null, null, null, Map.of()
        ));
        String liveId = live15m.config().instanceId();
        String paperId = paper5m.config().instanceId();

        long cycle15m = (System.currentTimeMillis() / 1_000L / 900L) * 900L;
        long cycle5m = (System.currentTimeMillis() / 1_000L / 300L) * 300L;
        engine.discoverAndRotateMarket(Timeframe.FIFTEEN_MINUTES, cycle15m + 1L);
        engine.discoverAndRotateMarket(Timeframe.FIVE_MINUTES, cycle5m + 1L);

        long tBook = System.currentTimeMillis();
        engine.onRawClobFrame(Timeframe.FIFTEEN_MINUTES, """
                [
                  {"event_type":"book","asset_id":"%s","timestamp":"%d","bids":[{"price":"0.48","size":"100"}],"asks":[{"price":"0.52","size":"100"}]},
                  {"event_type":"book","asset_id":"%s","timestamp":"%d","bids":[{"price":"0.47","size":"100"}],"asks":[{"price":"0.53","size":"100"}]}
                ]
                """.formatted(TEST_TOKEN_UP_15M, tBook, TEST_TOKEN_DOWN_15M, tBook), tBook);
        engine.onRawClobFrame(Timeframe.FIVE_MINUTES, """
                [
                  {"event_type":"book","asset_id":"%s","timestamp":"%d","bids":[{"price":"0.49","size":"100"}],"asks":[{"price":"0.51","size":"50"}]},
                  {"event_type":"book","asset_id":"%s","timestamp":"%d","bids":[{"price":"0.48","size":"100"}],"asks":[{"price":"0.52","size":"100"}]}
                ]
                """.formatted(TEST_TOKEN_UP_5M, tBook, TEST_TOKEN_DOWN_5M, tBook), tBook);

        // Make LIVE CLOB HTTP take 300ms
        mockOrderResponseDelayMs.set(300L);
        CoreTradingEngine liveCore = engine.getCoreEngine(liveId);
        CoreTradingEngine paperCore = engine.getCoreEngine(paperId);

        long startMs = System.currentTimeMillis();
        // 1. Dispatch LIVE GTC maker order (slow 300ms HTTP) + PAPER GTC maker order & FAK order immediately
        liveCore.submitOrder(new OrderCommand(
                "live-maker-1", "mkt-15m", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", BigDecimal.valueOf(0.48), BigDecimal.valueOf(20.0), OrderType.GTC_POST_ONLY
        ));
        paperCore.submitOrder(new OrderCommand(
                "paper-maker-5m", "mkt-5m", "BTC-UP", Timeframe.FIVE_MINUTES,
                "BUY", BigDecimal.valueOf(0.49), BigDecimal.valueOf(10.0), OrderType.GTC_POST_ONLY
        ));
        paperCore.submitOrder(new OrderCommand(
                "paper-fak-5m", "mkt-5m", "BTC-UP", Timeframe.FIVE_MINUTES,
                "BUY", BigDecimal.valueOf(0.51), BigDecimal.valueOf(20.0), OrderType.FAK
        ));
        long submitElapsedMs = System.currentTimeMillis() - startMs;

        // Caller returned non-blocking well under 300ms HTTP delay, and 5m PAPER filled immediately
        assertThat(submitElapsedMs).isLessThan(200L);
        assertThat(paperCore.getOpenPositions()).hasSize(1);
        assertThat(paperCore.getOpenOrders()).hasSize(1);
        // PAPER book has W_bid = 100 (UP @ 0.49) + 50 (mirrored DOWN ask 100 @ 0.52 => UP bid @ 0.48, w=0.5) = 150,
        // and W_ask = 30 (remaining UP @ 0.51) + 50 (mirrored DOWN bid 100 @ 0.48 => UP ask @ 0.52, w=0.5) = 80:
        // paperGw.isSimulated() == true must NOT subtract our 10 simulated resting shares @ 0.49 from the 100 peer shares!
        assertThat(paperCore.computePeerBookImbalance(cz.polymarket.bot.strategy.TradeDirection.UP, 300, 100.0, 25.0))
                .isCloseTo((150.0 - 80.0) / (150.0 + 80.0 + 25.0), org.assertj.core.api.Assertions.within(1e-9));
        // Raw 5m book still has full 150 canonical 1c ask shares (50 UP @ 0.51 + 100 mirrored DOWN bid @ 0.48 => UP ask @ 0.52)
        // untouched even though 5m PAPER depleted 20 on its private paper book (leaving 30 @ 0.51)
        assertThat(paperCore.getRestingDepthAtTick(cz.polymarket.bot.strategy.TradeDirection.UP, false, 5100))
                .isCloseTo(30.0, org.assertj.core.api.Assertions.within(1e-9));
        assertThat(engine.getMarketStatuses().get("5m").depth1cUp()).isEqualTo(150.0);

        // Wait for async 300ms LIVE POST /order response to arrive
        Awaitility.await()
                .atMost(Duration.ofSeconds(3))
                .untilAsserted(() -> assertThat(liveCore.getOpenOrders())
                        .anyMatch(o -> !o.clobOrderId().isBlank()));

        // Per-instance cancel on LIVE uses DELETE /orders and leaves 5m PAPER open order untouched
        CancelResultDto instCancel = engine.cancelInstanceOrders(liveId);
        assertThat(instCancel.scope()).isEqualTo("INSTANCE");
        Awaitility.await()
                .atMost(Duration.ofSeconds(2))
                .untilAsserted(() -> assertThat(cancelPathsAndBodies)
                        .anyMatch(s -> s.startsWith("DELETE /orders ") && s.contains("0xorder-live-maker-")));
        assertThat(cancelPathsAndBodies).noneMatch(s -> s.equals("DELETE /cancel-all"));
        assertThat(paperCore.getOpenOrders()).hasSize(1);

        // Global cancel hits DELETE /cancel-all AND cancels 5m PAPER open order
        CancelResultDto globalCancel = engine.cancelAllGlobalOrders();
        assertThat(globalCancel.scope()).isEqualTo("GLOBAL");
        Awaitility.await()
                .atMost(Duration.ofSeconds(2))
                .untilAsserted(() -> assertThat(cancelPathsAndBodies).contains("DELETE /cancel-all"));
        assertThat(paperCore.getOpenOrders()).isEmpty();
    }

    @Test
    void shouldAutoCancelInFlightPendingNewLiveOrderIfCancelledBeforeHttpAckReturns() {
        StrategyTradingEngine engine = createEngine(false, 5_000L, 0L);
        engine.initializeCredentialsAndSigner();
        engine.syncAccountBalance(500.0);

        StrategyInstanceStatusDto live = engine.createInstance(new StrategyInstanceRequestDto(
                null, "Race-Live", "LatencyDataCollectingNoopStrategy", "15m", "LIVE", 1000.0,
                null, null, null, null, null, Map.of()
        ));
        String liveId = live.config().instanceId();
        long cycleSec = (System.currentTimeMillis() / 1_000L / 900L) * 900L;
        engine.discoverAndRotateMarket(Timeframe.FIFTEEN_MINUTES, cycleSec + 1L);

        long tBook = System.currentTimeMillis();
        engine.onRawClobFrame(Timeframe.FIFTEEN_MINUTES, """
                [
                  {"event_type":"book","asset_id":"%s","timestamp":"%d","bids":[{"price":"0.48","size":"100"}],"asks":[{"price":"0.52","size":"100"}]},
                  {"event_type":"book","asset_id":"%s","timestamp":"%d","bids":[{"price":"0.47","size":"100"}],"asks":[{"price":"0.53","size":"100"}]}
                ]
                """.formatted(TEST_TOKEN_UP_15M, tBook, TEST_TOKEN_DOWN_15M, tBook), tBook);

        mockOrderResponseDelayMs.set(220L);
        CoreTradingEngine core = engine.getCoreEngine(liveId);
        core.submitOrder(new OrderCommand(
                "race-order-1", "mkt-15m", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", BigDecimal.valueOf(0.48), BigDecimal.valueOf(20.0), OrderType.GTC_POST_ONLY
        ));
        Awaitility.await()
                .atMost(Duration.ofSeconds(2))
                .until(() -> !orderBodies.isEmpty());
        assertThat(core.getOpenOrders()).hasSize(1);
        assertThat(core.getOpenOrders().getFirst().status()).isEqualTo(OpenOrder.OrderStatus.PENDING_NEW);

        // Cancel WHILE POST /order is still in flight on the wire (before 220ms HTTP ack returns)
        engine.cancelInstanceOrders(liveId);
        assertThat(core.getOpenOrders().getFirst().status()).isEqualTo(OpenOrder.OrderStatus.PENDING_CANCEL);

        // Manager immediately sends overlapped DELETE /orders with precomputed EIP-712 hash, and since mock DELETE /orders
        // does not echo the hash in "canceled", backstop DELETE /order cleans up 0xorder-live-maker-1 once POST ack arrives
        Awaitility.await()
                .atMost(Duration.ofSeconds(3))
                .untilAsserted(() -> {
                    assertThat(cancelPathsAndBodies)
                            .anyMatch(s -> s.startsWith("DELETE /orders ") && s.contains("0x"));
                    assertThat(cancelPathsAndBodies)
                            .anyMatch(s -> (s.startsWith("DELETE /order ") || s.startsWith("DELETE /orders "))
                                    && s.contains("0xorder-live-maker-"));
                    assertThat(core.getOpenOrders()).isEmpty();
                });
    }

    @Test
    void shouldCoordinateCooperativeRestartWaitingForRestartSnapshotAndCancelRestart() {
        StrategyTradingEngine engine = createEngine(false, 5_000L, 0L);
        StrategyInstanceStatusDto inst = engine.createInstance(new StrategyInstanceRequestDto(
                null, "Exposure-Restart", "ExposureAwareTestStrategy", "15m", "PAPER", 1000.0,
                null, null, null, null, null, Map.of()
        ));
        String id = inst.config().instanceId();

        long cycleSec = (System.currentTimeMillis() / 1_000L / 900L) * 900L;
        engine.discoverAndRotateMarket(Timeframe.FIFTEEN_MINUTES, cycleSec + 1L);
        long tBook = System.currentTimeMillis();
        engine.onRawClobFrame(Timeframe.FIFTEEN_MINUTES, """
                [
                  {"event_type":"book","asset_id":"%s","timestamp":"%d","bids":[{"price":"0.48","size":"100"}],"asks":[{"price":"0.52","size":"100"}]},
                  {"event_type":"book","asset_id":"%s","timestamp":"%d","bids":[{"price":"0.47","size":"100"}],"asks":[{"price":"0.53","size":"100"}]}
                ]
                """.formatted(TEST_TOKEN_UP_15M, tBook, TEST_TOKEN_DOWN_15M, tBook), tBook);

        // Open a paper position so LatencyDataCollectingNoopStrategy has exposure (isSafeToRestart=false until candle ends)
        CoreTradingEngine core = engine.getCoreEngine(id);
        core.submitOrder(new OrderCommand(
                "pos-hold-1", "mkt-15m", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", BigDecimal.valueOf(0.52), BigDecimal.valueOf(10.0), OrderType.FAK
        ));
        assertThat(core.getOpenPositions()).hasSize(1);

        RestartStatusDto initialRestart = engine.prepareRestart();
        assertThat(initialRestart.restartRequested()).isTrue();
        assertThat(initialRestart.readyForRestart()).isFalse();
        assertThat(engine.getInstanceStatus(id).runtimeState()).isEqualTo(StrategyRuntimeState.STOPPING_FOR_RESTART);

        // Simulate candle boundary settlement clearing exposure and releasing the 31s paper redeem settlement queue
        long nextCycle = cycleSec + 900L;
        engine.onPolymarketCryptoTwap60s(cycleSec * 1000L, "btcusd", "chainlink", 90_000.0, 60, cycleSec * 1000L);
        engine.discoverAndRotateMarket(Timeframe.FIFTEEN_MINUTES, nextCycle + 1L);
        engine.onPolymarketCryptoTwap60s(nextCycle * 1000L + 500L, "btcusd", "chainlink", 90_100.0, 60, nextCycle * 1000L + 500L);
        engine.onPolymarketCryptoTwap60s(nextCycle * 1000L + 35_000L, "btcusd", "chainlink", 90_100.0, 60, nextCycle * 1000L + 35_000L);

        RestartStatusDto ready = engine.getRestartStatus();
        assertThat(ready.restartRequested()).isTrue();
        assertThat(ready.readyForRestart()).isTrue();
        assertThat(engine.getInstanceStatus(id).runtimeState()).isEqualTo(StrategyRuntimeState.WAITING_FOR_RESTART);

        // Snapshot persisted during WAITING_FOR_RESTART keeps configured mode PAPER -> RUNNING after upgrade
        RuntimeStateSnapshot snap = engine.captureStateSnapshot();
        assertThat(snap.instances()).hasSize(1);
        assertThat(snap.instances().getFirst().config().mode()).isEqualTo(StrategyMode.PAPER);

        // Cancelling restart resumes RUNNING state
        RestartStatusDto cancelled = engine.cancelRestart();
        assertThat(cancelled.restartRequested()).isFalse();
        assertThat(engine.getInstanceStatus(id).runtimeState()).isEqualTo(StrategyRuntimeState.RUNNING);
    }

    @Test
    void shouldReconcileOrphanClobOrdersAndDowngradeToOffOnTokenBalanceMismatchAtStartup() {
        long cycleSec = (System.currentTimeMillis() / 1_000L / 900L) * 900L;

        // Case A: orphan order on GET /data/orders -> cancelled via DELETE /orders, instance remains LIVE
        StrategyTradingEngine engineA = createEngine(false, 5_000L, 0L);
        engineA.initializeCredentialsAndSigner();
        StrategyInstanceStatusDto instA = engineA.createInstance(new StrategyInstanceRequestDto(
                "live-reconcile", "Live-Reconcile", "LatencyDataCollectingNoopStrategy", "15m", "LIVE", 1000.0,
                null, null, null, null, null, Map.of()
        ));
        engineA.discoverAndRotateMarket(Timeframe.FIFTEEN_MINUTES, cycleSec + 1L);
        mockOpenOrdersJson.set("""
                [
                  {"id":"0xorphan-1","status":"LIVE","asset_id":"%s","side":"BUY","price":"0.48","original_size":"10","size_matched":"0"}
                ]
                """.formatted(TEST_TOKEN_UP_15M));

        engineA.reconcileLiveStateOnStartup();
        assertThat(cancelPathsAndBodies).anyMatch(s -> s.startsWith("DELETE /orders ") && s.contains("0xorphan-1"));
        StrategyInstanceStatusDto statusA = engineA.getInstanceStatus(instA.config().instanceId());
        assertThat(statusA.config().mode()).isEqualTo(StrategyMode.LIVE);

        // Case B: restored LIVE open Position has fewer conditional tokens on CLOB than expected -> fail-safe to OFF
        cancelPathsAndBodies.clear();
        mockOpenOrdersJson.set("[]");
        mockConditionalTokenMicroShares.set(0L);
        StrategyTradingEngine engineB = createEngine(false, 5_000L, 0L);
        engineB.initializeCredentialsAndSigner();
        Position restoredPos = new Position(
                "client-restored-1", "0xclob-r1", TradeDirection.UP, 0.55, 100.0, 55.0, 0.0,
                cycleSec * 1_000L + 5_000L, cycleSec, "BTC-UP", TEST_TOKEN_UP_15M,
                0.70, 0.55, 0.15
        );
        StrategyInstanceConfig cfgB = new StrategyInstanceConfig(
                "live-mismatch", "Live-Mismatch", "LatencyDataCollectingNoopStrategy", Timeframe.FIFTEEN_MINUTES,
                StrategyMode.LIVE, StrategyMode.LIVE, 1000.0, 0.0, 5_000L, 0L, 0L, 0L, Map.of()
        );
        RuntimeStateSnapshot snap = new RuntimeStateSnapshot(
                RuntimeStateSnapshot.CURRENT_SCHEMA_VERSION,
                "BTCUSDT",
                cycleSec * 1_000L + 6_000L,
                Map.of("15m", new TimeframeStateSnapshot(
                        "15m", cycleSec, cycleSec + 900L, 90_000.0, 90_050.0,
                        TEST_TOKEN_UP_15M, TEST_TOKEN_DOWN_15M, "0xcond-15m")),
                List.of(new StrategyInstanceStateSnapshot(
                        cfgB, 945.0, 1000.0, cycleSec, List.of(restoredPos), "", 0.0, Map.of(), 0.0, 0.0))
        );
        engineB.restoreStateSnapshot(snap, cycleSec + 10L);
        engineB.discoverAndRotateMarket(Timeframe.FIFTEEN_MINUTES, cycleSec + 10L);
        engineB.reconcileLiveStateOnStartup();

        StrategyInstanceStatusDto statusB = engineB.getInstanceStatus("live-mismatch");
        assertThat(statusB.config().mode()).isEqualTo(StrategyMode.OFF);
        assertThat(statusB.runtimeState()).isEqualTo(StrategyRuntimeState.STOPPED);
        assertThat(statusB.reconciliationWarning()).containsIgnoringCase("mismatch");
    }

    @Test
    void shouldSimulatePaperMakerLastTradeFillsAndSpeedBumpInMultiStrategyEngine() throws Exception {
        StrategyTradingEngine engine = createEngine(false, 5_000L, 120L);
        StrategyInstanceStatusDto inst = engine.createInstance(new StrategyInstanceRequestDto(
                null, "Paper-Maker", "LatencyDataCollectingNoopStrategy", "15m", "PAPER", 1000.0,
                null, null, null, null, null, Map.of()
        ));
        String id = inst.config().instanceId();
        CoreTradingEngine core = engine.getCoreEngine(id);

        long cycleSec = (System.currentTimeMillis() / 1_000L / 900L) * 900L;
        engine.discoverAndRotateMarket(Timeframe.FIFTEEN_MINUTES, cycleSec + 1L);
        long tBook = System.currentTimeMillis();
        engine.onRawClobFrame(Timeframe.FIFTEEN_MINUTES, """
                [
                  {"event_type":"book","asset_id":"%s","timestamp":"%d","bids":[{"price":"0.48","size":"10"}],"asks":[{"price":"0.50","size":"50"}]},
                  {"event_type":"book","asset_id":"%s","timestamp":"%d","bids":[{"price":"0.48","size":"10"}],"asks":[{"price":"0.53","size":"100"}]}
                ]
                """.formatted(TEST_TOKEN_UP_15M, tBook, TEST_TOKEN_DOWN_15M, tBook), tBook);

        // 1. Speed bump cancellation removes matching ask during 120ms delay -> rejected
        core.submitOrder(new OrderCommand(
                "speedbump-1", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", BigDecimal.valueOf(0.50), BigDecimal.valueOf(30.0), OrderType.FAK
        ));
        Thread.sleep(25L);
        long cancelTs = System.currentTimeMillis();
        engine.onRawClobFrame(Timeframe.FIFTEEN_MINUTES, """
                {"event_type":"price_change","timestamp":"%d","price_changes":[{"asset_id":"%s","price":"0.50","size":"0","side":"SELL","best_bid":"0.48","best_ask":"0.55"}]}
                """.formatted(cancelTs, TEST_TOKEN_UP_15M), cancelTs);
        Awaitility.await()
                .atMost(Duration.ofSeconds(2))
                .untilAsserted(() -> assertThat(engine.getInstanceStatus(id).ordersRejected()).isEqualTo(1L));

        // 2. Resting GTC_POST_ONLY BUY UP @ 0.48 fills passively on last_trade_price SELL @ 0.48 with zero maker fee
        core.submitOrder(new OrderCommand(
                "maker-up-1", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", BigDecimal.valueOf(0.48), BigDecimal.valueOf(20.0), OrderType.GTC_POST_ONLY
        ));
        Awaitility.await()
                .atMost(Duration.ofSeconds(2))
                .untilAsserted(() -> assertThat(core.getOpenOrders())
                        .anyMatch(o -> o.status() == OpenOrder.OrderStatus.OPEN));
        long tradeTs = System.currentTimeMillis() + 200L;
        engine.onRawClobFrame(Timeframe.FIFTEEN_MINUTES, """
                {"event_type":"last_trade_price","asset_id":"%s","side":"SELL","price":"0.48","size":"25","timestamp":"%d"}
                """.formatted(TEST_TOKEN_UP_15M, tradeTs), tradeTs);
        Awaitility.await()
                .atMost(Duration.ofSeconds(2))
                .untilAsserted(() -> {
                    assertThat(core.getOpenPositions()).hasSize(1);
                    assertThat(core.getOpenPositions().getFirst().side()).isEqualTo(TradeDirection.UP);
                    assertThat(core.getOpenPositions().getFirst().shares()).isCloseTo(15.0, org.assertj.core.data.Offset.offset(1e-6));
                    assertThat(core.getOpenPositions().getFirst().entryFee()).isZero();
                });
    }

    @Test
    void shouldFailFastWhenLaunchingLiveStrategyWithoutCredentials() {
        PolymarketSecretsResolver emptyResolver = new PolymarketSecretsResolver(
                Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), Optional.empty()
        );
        HttpClient httpClient = HttpClient.newHttpClient();
        String baseHttpUrl = "http://localhost:" + port;
        StrategyParameterService paramService = createParameterService();
        PolymarketGammaClient gammaClient = new PolymarketGammaClient(baseHttpUrl, httpClient, objectMapper);
        PolymarketClobClient clobClient = new PolymarketClobClient(
                vertx, marketWsRuntime, "ws://localhost:" + port + "/ws/clob", 1000L, 10000L);
        StrategyTradingEngine unconfiguredEngine = new StrategyTradingEngine(
                paramService, emptyResolver,
                new PolymarketClobRestClient(baseHttpUrl, httpClient, objectMapper, emptyResolver),
                new PolymarketRelayerClient(baseHttpUrl, "", httpClient, objectMapper, emptyResolver, 20L, 2),
                gammaClient,
                clobClient,
                new PolymarketPolyBoltClient(marketWsRuntime, "ws://localhost:" + port + "/ws/polybolt",
                        Optional.empty(), Optional.empty(), Optional.empty(), false, Optional.empty(), 1000L, 10000L, 30_000L),
                binanceConnector, krakenConnector, coinbaseConnector,
                new SpotHistoryBackfillClient(httpClient, objectMapper, baseHttpUrl, baseHttpUrl, baseHttpUrl),
                new PolymarketLifecycleCoordinator(gammaClient, clobClient,
                        new PolymarketMarketStorageManager(tempDir.resolve("collector-unconf").toString()),
                        "BTCUSDT", List.of("15m", "5m"), 1),
                new PolymarketStreamParser(objectMapper, "BTCUSDT"),
                spotStreamProcessor, tradeHistoryRepository, stateStore,
                new SystemNetworkTelemetryMonitor(),
                new CloudWatchEmfMetricsPublisher(false, "127.0.0.1", 25888, "/test", "emf", "PolymarketBot/App", "polymarket-bot"),
                new OrderLatencyTracker(new DailyOrderLatencyStorageManager(tempDir.resolve("latency-1").toString(), objectMapper)),
                vertx,
                "BTCUSDT", false, false, 15, false, 0.0, 250L, 1000.0, 0L, 0L, 0L, 0L, "STATIC", "EMPIRICAL", 15L
        );
        createdEngines.add(unconfiguredEngine);
        assertThatThrownBy(() -> unconfiguredEngine.createInstance(new StrategyInstanceRequestDto(
                null, "No-Creds-Live", "LatencyDataCollectingNoopStrategy", "15m", "LIVE", 1000.0,
                null, null, null, null, null, Map.of()
        ))).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("credentials");
    }

    @Test
    void shouldPreserveAllocatedInitialCapitalAcrossPersistedPaperAndLiveRestarts() {
        tradeHistoryRepository.getOrCreateStore("paper-restart-cap", StrategyMode.PAPER, 1_000.0);
        tradeHistoryRepository.recordTrade("paper-restart-cap", StrategyMode.PAPER, new cz.polymarket.bot.domain.TradeRecord(
                "2026-11-28T12:00:00Z", 1_795_867_200L, TradeDirection.UP,
                0.50, 1.00, 500.0, 1_000.0, 0.0, 500.0, "REDEEM",
                0.85, 0.50, 0.35, true, 1_500.0
        ));

        StrategyTradingEngine engine = createEngine(false, 5_000L, 0L);
        engine.createInstance(new StrategyInstanceRequestDto(
                "paper-restart-cap", "Paper-Restart-Cap", "LatencyDataCollectingNoopStrategy", "15m", "PAPER", 1_000.0,
                null, null, null, null, null, Map.of()
        ));
        CoreTradingEngine paperCore = engine.getCoreEngine("paper-restart-cap");
        assertThat(paperCore.getAccountBalanceUsd()).isCloseTo(1_500.0, org.assertj.core.data.Offset.offset(1e-6));
        assertThat(paperCore.getInitialCapitalUsd()).isCloseTo(1_000.0, org.assertj.core.data.Offset.offset(1e-6));

        StrategyTradingEngine liveRestartEngine = createEngine(false, 5_000L, 0L);
        StrategyInstanceConfig liveCfg = new StrategyInstanceConfig(
                "live-restart-cap", "Live-Restart-Cap", "LatencyDataCollectingNoopStrategy",
                Timeframe.FIFTEEN_MINUTES, StrategyMode.LIVE, StrategyMode.LIVE, 1_000.0,
                0.0, 5_000L, 0L, 0L, 0L, Map.of()
        );
        long cycleSec = (System.currentTimeMillis() / 1_000L / 900L) * 900L;
        RuntimeStateSnapshot snap = new RuntimeStateSnapshot(
                RuntimeStateSnapshot.CURRENT_SCHEMA_VERSION,
                "BTCUSDT",
                cycleSec * 1_000L + 5_000L,
                Map.of("15m", new TimeframeStateSnapshot(
                        "15m", cycleSec, cycleSec + 900L, 90_000.0, 90_010.0,
                        TEST_TOKEN_UP_15M, TEST_TOKEN_DOWN_15M, "0xcond-live")),
                List.of(new StrategyInstanceStateSnapshot(
                        liveCfg, 1_450.0, 1_450.0, 0L, List.of(), "", 0.0, Map.of(), 0.0, 0.0))
        );
        liveRestartEngine.restoreStateSnapshot(snap, cycleSec + 10L);
        CoreTradingEngine liveCore = liveRestartEngine.getCoreEngine("live-restart-cap");
        assertThat(liveCore.getCashBalanceUsd()).isCloseTo(1_450.0, org.assertj.core.data.Offset.offset(1e-6));
        assertThat(liveCore.getInitialCapitalUsd()).isCloseTo(1_000.0, org.assertj.core.data.Offset.offset(1e-6));
    }

    @Test
    void shouldFailFastOnNegativePaperMaxLatencyAndScaleDynamicPaperSpeedBumpUnderClobBurst() throws Exception {
        assertThatThrownBy(() -> createEngineWithPaperMaxLatency(false, 5_000L, 50L, -1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("defaultPaperMaxTakerClobLatencyMs");

        StrategyTradingEngine engine = createEngineWithPaperMaxLatency(false, 5_000L, 50L, 650L);
        long nowSec = (System.currentTimeMillis() / 1_000L / 900L) * 900L;
        engine.startConfiguredInstances(nowSec);
        engine.createInstance(new StrategyInstanceRequestDto(
                "paper-dyn-bump", "Paper-Dyn-Bump", "LatencyDataCollectingNoopStrategy", "15m", "PAPER", 1_000.0,
                null, null, 50L, 10L, 0L, Map.of()
        ));
        engine.discoverAndRotateMarket(Timeframe.FIFTEEN_MINUTES, nowSec + 1L);

        long tBook = System.currentTimeMillis();
        engine.onRawClobFrame(Timeframe.FIFTEEN_MINUTES, """
                [
                  {"event_type":"book","asset_id":"%s","timestamp":"%d","bids":[{"price":"0.48","size":"100"}],"asks":[{"price":"0.52","size":"100"}]},
                  {"event_type":"book","asset_id":"%s","timestamp":"%d","bids":[{"price":"0.47","size":"100"}],"asks":[{"price":"0.53","size":"100"}]}
                ]
                """.formatted(TEST_TOKEN_UP_15M, tBook, TEST_TOKEN_DOWN_15M, tBook), tBook);

        // Inject 35 CLOB price_change events in the trailing 1s so dynamic paper speed bump stretches from 50ms -> 450ms!
        for (int i = 0; i < 35; i++) {
            long ts = tBook + i;
            int sz = 100 + (i % 5);
            engine.onRawClobFrame(Timeframe.FIFTEEN_MINUTES, """
                    {"event_type":"price_change","timestamp":"%d","price_changes":[{"asset_id":"%s","price":"0.52","size":"%d","side":"SELL"}]}
                    """.formatted(ts, TEST_TOKEN_UP_15M, sz), ts);
        }

        CoreTradingEngine paperCore = engine.getCoreEngine("paper-dyn-bump");
        paperCore.submitOrder(new OrderCommand(
                "paper-burst-fak", "mkt-15m", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", BigDecimal.valueOf(0.52), BigDecimal.valueOf(10.0), OrderType.FAK
        ));

        // At +140ms (well past base 50ms latency, well before ~450ms dynamic speed bump), order is still in flight!
        Thread.sleep(140L);
        assertThat(paperCore.getOpenPositions()).isEmpty();
        assertThat(paperCore.getOpenOrders()).hasSize(1);

        // Once the ~450ms dynamic speed bump completes, the PAPER FAK order fills cleanly
        Awaitility.await()
                .atMost(Duration.ofSeconds(2))
                .untilAsserted(() -> assertThat(paperCore.getOpenPositions()).hasSize(1));
    }

    @Test
    void shouldLockBoundaryTwapByOracleTimestampAndReconcileWithGammaPriceToBeat() {
        StrategyTradingEngine engine = createEngine(false, 5_000L, 0L);
        long t5mStartSec = 1_796_473_800L;
        long t5mStartMs = t5mStartSec * 1_000L;
        String slug5m = "btc-updown-5m-" + t5mStartSec;
        String slug15m = "btc-updown-15m-" + t5mStartSec;

        engine.startConfiguredInstances(t5mStartSec - 5L);
        engine.createInstance(new StrategyInstanceRequestDto(
                "paper-5m-target", "Paper-5m-Target", "LatencyDataCollectingNoopStrategy", "5m", "PAPER", 1_000.0,
                null, null, 0L, 0L, 0L, Map.of()
        ));
        engine.discoverAndRotateMarket(Timeframe.FIVE_MINUTES, t5mStartSec);

        // Reproduce exact btc-updown-5m-1796473800 sequence:
        // seq 21496: oracle_ts = T - 1s, recv_ts = T + 419ms, value = 42073.0777677184 (must NOT lock)
        engine.onPolymarketCryptoTwap60s(
                t5mStartMs + 419L, "btcusd", "chainlink", 42_073.0777677184, 60, t5mStartMs - 1_000L);
        assertThat(engine.getTwapOpenPrices().get("5m")).isZero();
        assertThat(engine.getCoreEngine("paper-5m-target").getTwapOpenPrice()).isZero();

        // seq 21497: oracle_ts = T = 0s, recv_ts = T + 952ms, value = 42070.6560981891 (exact match)
        engine.onPolymarketCryptoTwap60s(
                t5mStartMs + 952L, "btcusd", "chainlink", 42_070.6560981891, 60, t5mStartMs);
        assertThat(engine.getTwapOpenPrices().get("5m")).isCloseTo(42_070.6560981891, within(1e-9));
        assertThat(engine.getMarketStatuses().get("5m").twapOpenPrice()).isCloseTo(42_070.6560981891, within(1e-9));
        assertThat(engine.getCoreEngine("paper-5m-target").getTwapOpenPrice()).isCloseTo(42_070.6560981891, within(1e-9));

        // Gamma polling: before T + 15s delay -> skipped (0 HTTP requests beyond initial discovery)
        long requestsAfterDiscovery = gammaRequestCount.get();
        assertThat(engine.pollGammaPriceToBeat(Timeframe.FIVE_MINUTES, t5mStartSec + 14L)).isFalse();
        assertThat(gammaRequestCount.get()).isEqualTo(requestsAfterDiscovery);

        // At T + 20s Gamma publishes priceToBeat within $0.01 -> verified, local price kept, subsequent polls skipped
        mockGammaPriceToBeatBySlug.put(slug5m, 42_070.656098189094);
        assertThat(engine.pollGammaPriceToBeat(Timeframe.FIVE_MINUTES, t5mStartSec + 20L)).isTrue();
        assertThat(gammaRequestCount.get()).isEqualTo(requestsAfterDiscovery + 1L);
        assertThat(engine.getTwapOpenPrices().get("5m")).isCloseTo(42_070.6560981891, within(1e-9));

        // Second poll in the same verified candle must be skipped
        assertThat(engine.pollGammaPriceToBeat(Timeframe.FIVE_MINUTES, t5mStartSec + 30L)).isFalse();
        assertThat(gammaRequestCount.get()).isEqualTo(requestsAfterDiscovery + 1L);

        // Next 5m candle (T + 300s): local PolyBolt drifted by $2.42 (> $0.01) -> Gamma overrides local + coreEngine + stateStore
        long next5mStartSec = t5mStartSec + 300L;
        long next5mStartMs = next5mStartSec * 1_000L;
        String nextSlug5m = "btc-updown-5m-" + next5mStartSec;
        engine.discoverAndRotateMarket(Timeframe.FIVE_MINUTES, next5mStartSec + 1L);
        engine.onPolymarketCryptoTwap60s(
                next5mStartMs + 1_200L, "btcusd", "chainlink", 42_240.23, 60, next5mStartMs + 1_000L);
        assertThat(engine.getTwapOpenPrices().get("5m")).isCloseTo(42_240.23, within(1e-9));

        mockGammaPriceToBeatBySlug.put(nextSlug5m, 42_237.81204216716);
        assertThat(engine.pollGammaPriceToBeat(Timeframe.FIVE_MINUTES, next5mStartSec + 20L)).isTrue();
        assertThat(engine.getTwapOpenPrices().get("5m")).isCloseTo(42_237.81204216716, within(1e-9));
        assertThat(engine.getCoreEngine("paper-5m-target").getTwapOpenPrice())
                .isCloseTo(42_237.81204216716, within(1e-9));
        assertThat(stateStore.load().orElseThrow().timeframes().get("5m").twapOpenPrice())
                .isCloseTo(42_237.81204216716, within(1e-9));

        // Mid-candle startup when PolyBolt boundary was missed: discoverAndRotateMarket + pollGammaPriceToBeat populate missing target
        engine.createInstance(new StrategyInstanceRequestDto(
                "paper-15m-mid", "Paper-15m-Mid", "LatencyDataCollectingNoopStrategy", "15m", "PAPER", 1_000.0,
                null, null, 0L, 0L, 0L, Map.of()
        ));
        mockGammaPriceToBeatBySlug.put(slug15m, 42_070.656098189094);
        engine.discoverAndRotateMarket(Timeframe.FIFTEEN_MINUTES, t5mStartSec + 45L);
        assertThat(engine.getTwapOpenPrices().get("15m")).isCloseTo(42_070.656098189094, within(1e-9));
        assertThat(engine.getCoreEngine("paper-15m-mid").getTwapOpenPrice())
                .isCloseTo(42_070.656098189094, within(1e-9));

        // Lagging instance rollover recovery: instance still on next5mStartSec when Gamma verifies (next5mStartSec + 300s)
        // receives a late PolyBolt tick at T + 25s (offset > 10s) and must inherit Gamma's verified target price on rollover.
        long third5mStartSec = next5mStartSec + 300L;
        long third5mStartMs = third5mStartSec * 1_000L;
        String thirdSlug5m = "btc-updown-5m-" + third5mStartSec;
        mockGammaPriceToBeatBySlug.put(thirdSlug5m, 42_310.55);
        assertThat(engine.pollGammaPriceToBeat(Timeframe.FIVE_MINUTES, third5mStartSec + 20L)).isTrue();
        assertThat(engine.getCoreEngine("paper-5m-target").getActiveCandleStartSec()).isEqualTo(next5mStartSec);

        engine.onPolymarketCryptoTwap60s(
                third5mStartMs + 25_000L, "btcusd", "chainlink", 42_319.99, 60, third5mStartMs + 25_000L);
        assertThat(engine.getCoreEngine("paper-5m-target").getActiveCandleStartSec()).isEqualTo(third5mStartSec);
        assertThat(engine.getCoreEngine("paper-5m-target").getTwapOpenPrice())
                .isCloseTo(42_310.55, within(1e-9));

        // Verify verified-candle immutability: a late PolyBolt boundary tick for third5mStartSec must NOT overwrite tfCtx
        engine.onPolymarketCryptoTwap60s(
                third5mStartMs + 26_000L, "btcusd", "chainlink", 42_399.99, 60, third5mStartMs);
        assertThat(engine.getTwapOpenPrices().get("5m")).isCloseTo(42_310.55, within(1e-9));

        // Rotate to fourth 5m candle BEFORE any boundary TWAP / Gamma priceToBeat arrives for fourth5mStartSec:
        // seeding a new instance mid-gap and captureStateSnapshot() must NOT inherit third5mStartSec's strike!
        long fourth5mStartSec = third5mStartSec + 300L;
        long fourth5mStartMs = fourth5mStartSec * 1_000L;
        String fourthSlug5m = "btc-updown-5m-" + fourth5mStartSec;
        engine.discoverAndRotateMarket(Timeframe.FIVE_MINUTES, fourth5mStartSec + 1L);
        assertThat(engine.captureStateSnapshot().timeframes().get("5m").twapOpenPrice()).isZero();

        engine.createInstance(new StrategyInstanceRequestDto(
                "paper-5m-clean-seed", "Paper-5m-CleanSeed", "LatencyDataCollectingNoopStrategy", "5m", "PAPER", 1_000.0,
                null, null, 0L, 0L, 0L, Map.of()
        ));
        assertThat(engine.getCoreEngine("paper-5m-clean-seed").getTwapOpenPrice()).isZero();

        // Cooperative restart + Gamma verification while WAITING_FOR_RESTART -> cancelRestart() must reconcile target
        engine.prepareRestart();
        assertThat(engine.getInstanceStatus("paper-5m-clean-seed").runtimeState())
                .isEqualTo(StrategyRuntimeState.WAITING_FOR_RESTART);
        mockGammaPriceToBeatBySlug.put(fourthSlug5m, 42_412.34);
        assertThat(engine.pollGammaPriceToBeat(Timeframe.FIVE_MINUTES, fourth5mStartSec + 20L)).isTrue();
        engine.cancelRestart();
        assertThat(engine.getCoreEngine("paper-5m-clean-seed").getTwapOpenPrice())
                .isCloseTo(42_412.34, within(1e-9));
        // Sticky Gamma target on resumed instance: non-Gamma T=0s tick must NOT overwrite 42412.34
        engine.onPolymarketCryptoTwap60s(
                fourth5mStartMs + 25_000L, "btcusd", "chainlink", 42_499.99, 60, fourth5mStartMs);
        assertThat(engine.getCoreEngine("paper-5m-clean-seed").getTwapOpenPrice())
                .isCloseTo(42_412.34, within(1e-9));
    }

    @Test
    void paperInstanceDelegatesCancelOrdersDirectlyToSimulatedClobExecutionEngine() {
        StrategyTradingEngine engine = createEngine(false, 5_000L, 0L);
        engine.createInstance(new StrategyInstanceRequestDto(
                "paper-batch-cancel", "Paper-Batch", "LatencyDataCollectingNoopStrategy", "5m", "PAPER", 1_000.0,
                null, null, 0L, 0L, 0L, Map.of()
        ));
        CoreTradingEngine core = engine.getCoreEngine("paper-batch-cancel");
        assertThat(core).isNotNull();
        core.beginCandleCycle(1_796_400_000L, 1_796_400_300L, 50_000.0, "UP-TOK", "DOWN-TOK", true);
        core.submitOrders(List.of(
                new OrderCommand("pb-1", "mkt", "UP-TOK", Timeframe.FIVE_MINUTES, "BUY",
                        BigDecimal.valueOf(0.45), BigDecimal.valueOf(10), OrderType.GTC_POST_ONLY),
                new OrderCommand("pb-2", "mkt", "UP-TOK", Timeframe.FIVE_MINUTES, "BUY",
                        BigDecimal.valueOf(0.44), BigDecimal.valueOf(10), OrderType.GTC_POST_ONLY)
        ));
        assertThat(core.getOpenOrderCount()).isEqualTo(2);

        core.cancelOrders(List.of("pb-1", "pb-2"));
        assertThat(core.getOpenOrderCount()).isZero();
    }

    @Test
    void shouldPropagateServerTimestampOnLastTradeAndWirePaperLiveLatencyFeedback() {
        OrderLatencyTracker sharedTracker = new OrderLatencyTracker(
                new DailyOrderLatencyStorageManager(tempDir.resolve("latency-parity").toString(), objectMapper));
        StrategyTradingEngine engine = createEngineWithLatencyConfig(
                false, 5_000L, 100L, 0L, "REPLAY_WITH_HEURISTIC_FALLBACK", "EMPIRICAL", sharedTracker);

        // 1. Negative makerFeeRate (rebate) is accepted identically to BacktestEngine
        engine.createInstance(new StrategyInstanceRequestDto(
                "paper-parity", "Paper-Parity", "LatencyDataCollectingNoopStrategy", "5m", "PAPER", 1_000.0,
                -0.005, 5_000L, 100L, 25L, 0L, Map.of()
        ));
        CoreTradingEngine paperCore = engine.getCoreEngine("paper-parity");
        assertThat(paperCore.getMakerFeeRate()).isCloseTo(-0.005, org.assertj.core.data.Offset.offset(1e-9));

        long tStartSec = 1_796_500_200L;
        long tEndSec = tStartSec + 300L;
        engine.setActiveMarketInfo(Timeframe.FIVE_MINUTES, new PolymarketMarketInfo(
                "btc-updown-5m-" + tStartSec,
                "cond-parity",
                tStartSec,
                tEndSec,
                List.of("UP-PARITY", "DOWN-PARITY"),
                true,
                60_000.0,
                ""
        ));

        // 2. last_trade_price serverTimestampMs is propagated into BOTH liveOrderBook and PAPER privatePaperBook
        long serverTsMs = tStartSec * 1_000L + 2_500L;
        long recvTsMs = serverTsMs + 18L;
        String lastTradeFrame = """
                {
                  "event_type": "last_trade_price",
                  "asset_id": "UP-PARITY",
                  "side": "SELL",
                  "price": "0.51",
                  "size": "25.0",
                  "timestamp": "%d"
                }
                """.formatted(serverTsMs);
        engine.onRawClobFrame(Timeframe.FIVE_MINUTES, lastTradeFrame, recvTsMs);
        assertThat(paperCore.getOrderBook().getLastTradeServerTimestampMs()).isEqualTo(serverTsMs);
        assertThat(paperCore.getOrderBook().getLastTradeReceiptTimestampMs()).isEqualTo(recvTsMs);

        // 3. Live OrderLatencyTracker PROBE congestion spike feeds PAPER ReplayClobLatencyModel AND PAPER ClobCongestionTracker
        long nowMs = System.currentTimeMillis();
        long t0Ns = System.nanoTime();
        sharedTracker.registerInFlight(
                "0xprobe-cong-1",
                cz.polymarket.bot.monitoring.OrderLatencyCategory.MAKER_PLACE,
                cz.polymarket.bot.monitoring.OrderLatencySource.PROBE,
                "",
                "5m",
                120_000L,
                15L,
                t0Ns,
                t0Ns + 1_000_000L,
                true);
        sharedTracker.onHttpCompleted(
                "0xprobe-cong-1",
                cz.polymarket.bot.monitoring.OrderLatencyCategory.MAKER_PLACE,
                t0Ns + 2_500_000_000L, // 2500ms RTT spike -> trips ClobCongestionTracker
                true,
                "OK");
        assertThat(paperCore.isClobCongested(nowMs + 100L, 1_500L, 1_000L, 600L, 15_000L)).isTrue();
        assertThat(paperCore.getClobCongestionTripCount()).isGreaterThanOrEqualTo(1L);
        assertThat(paperCore.getLastClobOrderRttMs()).isEqualTo(2_500L);

        // 4. Seed BASELINE_TIME (16ms -> 8ms one-way) before creating paper-clean-15m, then forward live BASELINE_TIME & PROBE RTT
        sharedTracker.recordImmediate(new cz.polymarket.bot.monitoring.OrderLatencySample(
                nowMs - 5_000L,
                cz.polymarket.bot.monitoring.OrderLatencyCategory.BASELINE_TIME,
                cz.polymarket.bot.monitoring.OrderLatencySource.PROBE,
                "", "", -1L, 0.0, 16.0, 16.0, null, -1L, true, "OK"));
        engine.createInstance(new StrategyInstanceRequestDto(
                "paper-clean-15m", "Paper-Clean-15m", "LatencyDataCollectingNoopStrategy", "15m", "PAPER", 1_000.0,
                0.0, 5_000L, 100L, 25L, 0L, Map.of()
        ));
        CoreTradingEngine clean15m = engine.getCoreEngine("paper-clean-15m");
        // Live BASELINE_TIME updates PAPER ReplayClobLatencyModel without tripping ClobCongestionTracker
        sharedTracker.recordImmediate(new cz.polymarket.bot.monitoring.OrderLatencySample(
                nowMs,
                cz.polymarket.bot.monitoring.OrderLatencyCategory.BASELINE_TIME,
                cz.polymarket.bot.monitoring.OrderLatencySource.PROBE,
                "", "", -1L, 0.0, 18.0, 18.0, null, -1L, true, "OK"));
        assertThat(clean15m.isClobCongested(nowMs + 50L, 1_500L, 1_000L, 600L, 15_000L)).isFalse();
        assertThat(clean15m.getLastClobOrderRttMs()).isZero();
        long t15Start = (nowMs / 1_000L / 900L) * 900L;
        engine.setActiveMarketInfo(Timeframe.FIFTEEN_MINUTES, new PolymarketMarketInfo(
                "btc-updown-15m-" + t15Start,
                "cond-15m",
                t15Start,
                t15Start + 900L,
                List.of("UP-15M", "DOWN-15M"),
                true,
                60_000.0,
                ""
        ));
        // TAKER_ORDER PROBE MUST NOT trip maker ClobCongestionTracker on clean15m
        sharedTracker.registerInFlight(
                "0xfok-probe-15m",
                cz.polymarket.bot.monitoring.OrderLatencyCategory.TAKER_ORDER,
                cz.polymarket.bot.monitoring.OrderLatencySource.PROBE,
                "",
                "15m",
                200_000L,
                15L,
                t0Ns,
                t0Ns + 1_000_000L,
                false);
        sharedTracker.onHttpCompleted(
                "0xfok-probe-15m",
                cz.polymarket.bot.monitoring.OrderLatencyCategory.TAKER_ORDER,
                t0Ns + 1_800_000_000L,
                true,
                "FOK_MISS");
        assertThat(clean15m.isClobCongested(nowMs + 100L, 1_500L, 1_000L, 600L, 15_000L)).isFalse();

        // Feed a 120ms MAKER_PLACE PROBE on 15m and verify a simulated PAPER maker order reports ~120ms RTT (not static 40ms)
        sharedTracker.registerInFlight(
                "0xmaker-probe-15m",
                cz.polymarket.bot.monitoring.OrderLatencyCategory.MAKER_PLACE,
                cz.polymarket.bot.monitoring.OrderLatencySource.PROBE,
                "",
                "15m",
                200_000L,
                15L,
                t0Ns,
                t0Ns + 1_000_000L,
                true);
        sharedTracker.onHttpCompleted(
                "0xmaker-probe-15m",
                cz.polymarket.bot.monitoring.OrderLatencyCategory.MAKER_PLACE,
                t0Ns + 120_000_000L,
                true,
                "OK");
        clean15m.setCurrentClockMs(System.currentTimeMillis());
        clean15m.submitOrder(new OrderCommand(
                "cid-paper-rtt", "cond-15m", "UP-15M", Timeframe.FIFTEEN_MINUTES, "BUY",
                BigDecimal.valueOf(0.45), BigDecimal.valueOf(10), OrderType.GTC_POST_ONLY));
        Awaitility.await().atMost(Duration.ofSeconds(3))
                .untilAsserted(() -> assertThat(clean15m.getLastOrderRttMs()).isEqualTo(120L));

        // 5. STATIC PAPER engine MUST ignore live OrderLatencyTracker probe congestion feedback (matching BacktestEngine)
        OrderLatencyTracker staticTracker = new OrderLatencyTracker(
                new DailyOrderLatencyStorageManager(tempDir.resolve("latency-static").toString(), objectMapper));
        StrategyTradingEngine staticEngine = createEngineWithLatencyConfig(
                false, 5_000L, 100L, 0L, "STATIC", "EMPIRICAL", staticTracker);
        staticEngine.createInstance(new StrategyInstanceRequestDto(
                "paper-static-5m", "Paper-Static-5m", "LatencyDataCollectingNoopStrategy", "5m", "PAPER", 1_000.0,
                0.0, 5_000L, 100L, 25L, 0L, Map.of()
        ));
        CoreTradingEngine staticCore = staticEngine.getCoreEngine("paper-static-5m");
        staticTracker.registerInFlight(
                "0xprobe-static-ignore",
                cz.polymarket.bot.monitoring.OrderLatencyCategory.MAKER_PLACE,
                cz.polymarket.bot.monitoring.OrderLatencySource.PROBE,
                "",
                "5m",
                120_000L,
                15L,
                t0Ns,
                t0Ns + 1_000_000L,
                true);
        staticTracker.onHttpCompleted(
                "0xprobe-static-ignore",
                cz.polymarket.bot.monitoring.OrderLatencyCategory.MAKER_PLACE,
                t0Ns + 3_000_000_000L,
                true,
                "OK");
        assertThat(staticCore.isClobCongested(nowMs + 100L, 1_500L, 1_000L, 600L, 15_000L)).isFalse();
        assertThat(staticCore.getClobCongestionTripCount()).isZero();
        assertThat(staticCore.getLastClobOrderRttMs()).isZero();
    }

    private StrategyTradingEngine createEngine(boolean streamsEnabled, long maxQuoteAgeMs, long paperTakerClobLatencyMs) {
        return createEngineWithPaperMaxLatency(streamsEnabled, maxQuoteAgeMs, paperTakerClobLatencyMs, 0L);
    }

    private StrategyTradingEngine createEngineWithPaperMaxLatency(
            boolean streamsEnabled,
            long maxQuoteAgeMs,
            long paperTakerClobLatencyMs,
            long paperMaxTakerClobLatencyMs) {
        return createEngineWithLatencyConfig(
                streamsEnabled, maxQuoteAgeMs, paperTakerClobLatencyMs, paperMaxTakerClobLatencyMs,
                "STATIC", "EMPIRICAL",
                new OrderLatencyTracker(new DailyOrderLatencyStorageManager(tempDir.resolve("latency-2").toString(), objectMapper)));
    }

    @Test
    void shouldIsolatePaperPeerBookAndQueueFromConcurrentLiveRestingOrdersOnSameTimeframe() {
        StrategyTradingEngine engine = createEngine(false, 5_000L, 0L);
        engine.syncAccountBalance(5_000.0);
        engine.createInstance(new StrategyInstanceRequestDto(
                "live-iso-15m", "Live-Iso", "LatencyDataCollectingNoopStrategy", "15m", "LIVE", 1_000.0,
                null, null, null, null, null, Map.of()
        ));
        engine.createInstance(new StrategyInstanceRequestDto(
                "paper-iso-15m", "Paper-Iso", "LatencyDataCollectingNoopStrategy", "15m", "PAPER", 1_000.0,
                null, null, null, null, null, Map.of()
        ));
        long startSec = 1_795_867_200L;
        PolymarketMarketInfo market = new PolymarketMarketInfo(
                "btc-updown-15m-" + startSec, "cond-iso", startSec, startSec + 900L,
                List.of(TEST_TOKEN_UP_15M, TEST_TOKEN_DOWN_15M), false, 85_000.0, null);
        engine.setActiveMarketInfo(Timeframe.FIFTEEN_MINUTES, market);

        CoreTradingEngine liveCore = engine.getCoreEngine("live-iso-15m");
        CoreTradingEngine paperCore = engine.getCoreEngine("paper-iso-15m");
        long t0 = startSec * 1_000L + 5_000L;
        engine.onRawClobFrame(Timeframe.FIFTEEN_MINUTES, """
                {"event_type":"book","asset_id":"%s","timestamp":"%d",
                 "bids":[{"price":"0.50","size":"40"},{"price":"0.49","size":"30"}],
                 "asks":[{"price":"0.52","size":"50"}]}
                """.formatted(TEST_TOKEN_UP_15M, t0), t0);

        // Rest a LIVE BUY order at 0.50 for 40 shares (acknowledged via ExecutionReport)
        liveCore.setCurrentClockMs(t0 + 10L);
        liveCore.submitOrder(new OrderCommand(
                "live-rest-up", "BTCUSDT", TEST_TOKEN_UP_15M, Timeframe.FIFTEEN_MINUTES, "BUY",
                BigDecimal.valueOf(0.50), BigDecimal.valueOf(40.0), OrderType.GTC_POST_ONLY));
        liveCore.onExecutionReport(new cz.polymarket.bot.strategy.ExecutionReport(
                "live-rest-up", "ex-live-1", "NEW",
                BigDecimal.ZERO, BigDecimal.ZERO, t0 + 15L, "", true), t0 + 15L, 5L);

        // PAPER must subtract LIVE's 40 resting shares from its own peer BBO and depth queries
        assertThat(paperCore.getPeerRestingDepthAtTick(TradeDirection.UP, true, 5_000))
                .isCloseTo(0.0, org.assertj.core.data.Offset.offset(1e-6));
        assertThat(paperCore.getPeerBestBid(TradeDirection.UP))
                .isCloseTo(0.49, org.assertj.core.data.Offset.offset(1e-6));

        // PAPER submits GTC_POST_ONLY BUY @ 0.50 for 10 shares -> 0 peer shares ahead -> fills on 10-share SELL
        paperCore.setCurrentClockMs(t0 + 20L);
        paperCore.submitOrder(new OrderCommand(
                "paper-rest-up", "BTCUSDT", TEST_TOKEN_UP_15M, Timeframe.FIFTEEN_MINUTES, "BUY",
                BigDecimal.valueOf(0.50), BigDecimal.valueOf(10.0), OrderType.GTC_POST_ONLY));
        engine.onRawClobFrame(Timeframe.FIFTEEN_MINUTES, """
                {"event_type":"last_trade_price","asset_id":"%s","side":"SELL","price":"0.50","size":"10","timestamp":"%d"}
                """.formatted(TEST_TOKEN_UP_15M, t0 + 40L), t0 + 40L);

        assertThat(paperCore.getOpenPositions()).hasSize(1);
        assertThat(paperCore.getOpenPositions().getFirst().shares())
                .isCloseTo(10.0, org.assertj.core.data.Offset.offset(1e-6));
    }

    @Test
    void shouldReconcileTightCandleFlipAndMissedRolloverToExactCentInEngineAndRepository() {
        StrategyTradingEngine engine = createEngine(false, 5_000L, 0L);
        engine.createInstance(new StrategyInstanceRequestDto(
                "paper-recon-15m", "Paper-Recon", "LatencyDataCollectingNoopStrategy", "15m", "PAPER", 1_000.0,
                null, null, null, null, null, Map.of()
        ));
        CoreTradingEngine paperCore = engine.getCoreEngine("paper-recon-15m");
        paperCore.setMergeSettlementDelayMs(0L);
        paperCore.setRedeemSettlementDelayMs(0L);

        long candle1Start = 1_795_867_200L;
        PolymarketMarketInfo m1 = new PolymarketMarketInfo(
                "btc-updown-15m-" + candle1Start, "cond-1", candle1Start, candle1Start + 900L,
                List.of(TEST_TOKEN_UP_15M, TEST_TOKEN_DOWN_15M), false, 85_000.0, null);
        engine.setActiveMarketInfo(Timeframe.FIFTEEN_MINUTES, m1);

        long t0 = candle1Start * 1_000L + 1_000L;
        engine.onPolymarketCryptoTwap60s(t0, "btcusd", "polybolt", 85_000.0, 60, t0);
        engine.onRawClobFrame(Timeframe.FIFTEEN_MINUTES, """
                {"event_type":"book","asset_id":"%s","timestamp":"%d",
                 "bids":[{"price":"0.39","size":"50"}],
                 "asks":[{"price":"0.42","size":"50"}]}
                """.formatted(TEST_TOKEN_UP_15M, t0 + 100L), t0 + 100L);

        paperCore.setCurrentClockMs(t0 + 200L);
        paperCore.submitOrder(new OrderCommand(
                "paper-buy-up", "BTCUSDT", TEST_TOKEN_UP_15M, Timeframe.FIFTEEN_MINUTES, "BUY",
                BigDecimal.valueOf(0.40), BigDecimal.valueOf(10.0), OrderType.GTC_POST_ONLY));
        engine.onRawClobFrame(Timeframe.FIFTEEN_MINUTES, """
                {"event_type":"last_trade_price","asset_id":"%s","side":"SELL","price":"0.40","size":"10","timestamp":"%d"}
                """.formatted(TEST_TOKEN_UP_15M, t0 + 300L), t0 + 300L);
        assertThat(paperCore.getOpenPositions()).hasSize(1);

        // Settle tightly as DOWN via PolyBolt boundary rollover (84_999.99 < 85_000.00)
        long candle2Start = candle1Start + 900L;
        long rolloverTs = candle2Start * 1_000L + 1_000L;
        engine.onPolymarketCryptoTwap60s(rolloverTs, "btcusd", "polybolt", 84_999.99, 60, rolloverTs);
        assertThat(paperCore.getRealizedEquityUsd()).isCloseTo(996.0, org.assertj.core.data.Offset.offset(1e-6));
        assertThat(tradeHistoryRepository.getCurrentBalance("paper-recon-15m", StrategyMode.PAPER, 1_000.0))
                .isCloseTo(996.0, org.assertj.core.data.Offset.offset(1e-6));

        // Gamma resolves candle1 as UP -> full cent-exact reconciliation
        int reconciled = engine.reconcileCandleWithAuthoritativeOutcome(
                Timeframe.FIFTEEN_MINUTES, candle1Start, TradeDirection.UP, m1);
        assertThat(reconciled).isEqualTo(1);
        assertThat(paperCore.getRealizedEquityUsd()).isCloseTo(1_006.0, org.assertj.core.data.Offset.offset(1e-6));
        assertThat(paperCore.getCashBalanceUsd()).isCloseTo(1_006.0, org.assertj.core.data.Offset.offset(1e-6));
        assertThat(tradeHistoryRepository.getCurrentBalance("paper-recon-15m", StrategyMode.PAPER, 1_000.0))
                .isCloseTo(1_006.0, org.assertj.core.data.Offset.offset(1e-6));
        assertThat(tradeHistoryRepository.getTradesReadOnly("paper-recon-15m", StrategyMode.PAPER, 1_000.0)).hasSize(1);
        assertThat(tradeHistoryRepository.getTradesReadOnly("paper-recon-15m", StrategyMode.PAPER, 1_000.0).getFirst().netPnl())
                .isCloseTo(6.0, org.assertj.core.data.Offset.offset(1e-6));

        // Now open a position in candle 2 and simulate a missed PolyBolt rollover (>10s late)
        engine.onRawClobFrame(Timeframe.FIFTEEN_MINUTES, """
                {"event_type":"book","asset_id":"%s","timestamp":"%d",
                 "bids":[{"price":"0.49","size":"50"}],
                 "asks":[{"price":"0.52","size":"50"}]}
                """.formatted(TEST_TOKEN_UP_15M, rolloverTs + 400L), rolloverTs + 400L);
        paperCore.setCurrentClockMs(rolloverTs + 500L);
        paperCore.submitOrder(new OrderCommand(
                "paper-buy-up-2", "BTCUSDT", TEST_TOKEN_UP_15M, Timeframe.FIFTEEN_MINUTES, "BUY",
                BigDecimal.valueOf(0.50), BigDecimal.valueOf(10.0), OrderType.GTC_POST_ONLY));
        engine.onRawClobFrame(Timeframe.FIFTEEN_MINUTES, """
                {"event_type":"last_trade_price","asset_id":"%s","side":"SELL","price":"0.50","size":"10","timestamp":"%d"}
                """.formatted(TEST_TOKEN_UP_15M, rolloverTs + 600L), rolloverTs + 600L);
        assertThat(paperCore.getOpenPositions()).hasSize(1);

        long candle3Start = candle2Start + 900L;
        long missedRolloverTs = candle3Start * 1_000L + 30_000L; // > 10s late -> deferred
        engine.onPolymarketCryptoTwap60s(missedRolloverTs, "btcusd", "polybolt", 85_500.0, 60, missedRolloverTs);
        assertThat(paperCore.getOpenPositions()).isEmpty();
        // Equity unchanged while deferred awaiting authoritative Gamma settlement
        assertThat(paperCore.getRealizedEquityUsd()).isCloseTo(1_006.0, org.assertj.core.data.Offset.offset(1e-6));

        int settledDeferred = engine.reconcileCandleWithAuthoritativeOutcome(
                Timeframe.FIFTEEN_MINUTES, candle2Start, TradeDirection.UP, null);
        assertThat(settledDeferred).isEqualTo(1);
        // Idempotent on duplicate Gamma notification with same outcome
        assertThat(engine.reconcileCandleWithAuthoritativeOutcome(
                Timeframe.FIFTEEN_MINUTES, candle2Start, TradeDirection.UP, null)).isZero();
        // Paid $5.00, won $10.00 -> +$5.00 net => $1,006.00 + $5.00 = $1,011.00
        assertThat(paperCore.getRealizedEquityUsd()).isCloseTo(1_011.0, org.assertj.core.data.Offset.offset(1e-6));
        assertThat(tradeHistoryRepository.getCurrentBalance("paper-recon-15m", StrategyMode.PAPER, 1_000.0))
                .isCloseTo(1_011.0, org.assertj.core.data.Offset.offset(1e-6));
    }

    @Test
    void delayedMissedRolloverSettlementMustNotDestroyActivePaperMakerOrdersOnNewCandle() {
        StrategyTradingEngine engine = createEngine(false, 5_000L, 0L);
        engine.createInstance(new StrategyInstanceRequestDto(
                "paper-missed-15m", "Paper-Missed-15m", "LatencyDataCollectingNoopStrategy", "15m", "PAPER", 1_000.0,
                0.0, 5_000L, 0L, 0L, 0L, Map.of()
        ));
        CoreTradingEngine paperCore = engine.getCoreEngine("paper-missed-15m");
        long c1Start = 1_795_867_200L;
        long c2Start = c1Start + 900L;
        PolymarketMarketInfo m1 = new PolymarketMarketInfo(
                "btc-updown-15m-" + c1Start, "cond-missed-1", c1Start, c2Start,
                List.of(TEST_TOKEN_UP_15M, TEST_TOKEN_DOWN_15M), false, 85_000.0, null);
        engine.setActiveMarketInfo(Timeframe.FIFTEEN_MINUTES, m1);

        engine.onPolymarketCryptoTwap60s(c1Start * 1_000L + 500L, "btcusd", "polybolt", 85_000.0, 60, c1Start * 1_000L + 500L);
        engine.onRawClobFrame(Timeframe.FIFTEEN_MINUTES, """
                {"event_type":"book","asset_id":"%s","timestamp":"%d",
                 "bids":[{"price":"0.45","size":"50"}],"asks":[{"price":"0.52","size":"50"}]}
                """.formatted(TEST_TOKEN_UP_15M, c1Start * 1_000L + 600L), c1Start * 1_000L + 600L);
        paperCore.setCurrentClockMs(c1Start * 1_000L + 700L);
        paperCore.submitOrder(new OrderCommand(
                "c1-buy", "BTCUSDT", TEST_TOKEN_UP_15M, Timeframe.FIFTEEN_MINUTES, "BUY",
                BigDecimal.valueOf(0.48), BigDecimal.valueOf(10.0), OrderType.GTC_POST_ONLY));
        engine.onRawClobFrame(Timeframe.FIFTEEN_MINUTES, """
                {"event_type":"last_trade_price","asset_id":"%s","side":"SELL","price":"0.48","size":"10","timestamp":"%d"}
                """.formatted(TEST_TOKEN_UP_15M, c1Start * 1_000L + 800L), c1Start * 1_000L + 800L);
        assertThat(paperCore.getOpenPositions()).hasSize(1);

        // Miss rollover into C2 (> 10s late) -> C1 deferred
        long c2Ts = c2Start * 1_000L + 25_000L;
        engine.onPolymarketCryptoTwap60s(c2Ts, "btcusd", "polybolt", 85_100.0, 60, c2Ts);
        assertThat(paperCore.getActiveCandleStartSec()).isEqualTo(c2Start);

        // Place an active resting maker order on the NEW candle C2
        engine.onRawClobFrame(Timeframe.FIFTEEN_MINUTES, """
                {"event_type":"book","asset_id":"%s","timestamp":"%d",
                 "bids":[{"price":"0.40","size":"50"}],"asks":[{"price":"0.55","size":"50"}]}
                """.formatted(TEST_TOKEN_UP_15M, c2Ts + 100L), c2Ts + 100L);
        paperCore.setCurrentClockMs(c2Ts + 200L);
        paperCore.submitOrder(new OrderCommand(
                "c2-resting", "BTCUSDT", TEST_TOKEN_UP_15M, Timeframe.FIFTEEN_MINUTES, "BUY",
                BigDecimal.valueOf(0.45), BigDecimal.valueOf(10.0), OrderType.GTC_POST_ONLY));
        assertThat(paperCore.getOpenOrders()).hasSize(1);

        // Now Gamma authoritatively settles OLD candle C1 while C2 is active!
        int settled = engine.reconcileCandleWithAuthoritativeOutcome(
                Timeframe.FIFTEEN_MINUTES, c1Start, TradeDirection.UP, null);
        assertThat(settled).isEqualTo(1);

        // Active PAPER resting order on C2 MUST still be live in the simulator and fill when traded!
        engine.onRawClobFrame(Timeframe.FIFTEEN_MINUTES, """
                {"event_type":"last_trade_price","asset_id":"%s","side":"SELL","price":"0.45","size":"10","timestamp":"%d"}
                """.formatted(TEST_TOKEN_UP_15M, c2Ts + 500L), c2Ts + 500L);
        assertThat(paperCore.getOpenOrders()).isEmpty();
        assertThat(paperCore.getOpenPositions()).hasSize(1);
        assertThat(paperCore.getOpenPositions().getFirst().clientOrderId()).isEqualTo("c2-resting");
    }

    @Test
    void globalTelemetryMustAggregateOnlyLiveInstancesAndResetMustWorkInOffMode() {
        StrategyTradingEngine engine = createEngine(false, 5_000L, 0L);
        engine.createInstance(new StrategyInstanceRequestDto(
                "paper-only-15m", "Paper-Only", "LatencyDataCollectingNoopStrategy", "15m", "PAPER", 1_000.0,
                0.0, 5_000L, 0L, 0L, 0L, Map.of()
        ));
        CoreTradingEngine paperCore = engine.getCoreEngine("paper-only-15m");
        long c1Start = 1_796_500_200L;
        engine.setActiveMarketInfo(Timeframe.FIFTEEN_MINUTES, new PolymarketMarketInfo(
                "btc-updown-15m-" + c1Start, "cond-tel-1", c1Start, c1Start + 900L,
                List.of(TEST_TOKEN_UP_15M, TEST_TOKEN_DOWN_15M), false, 85_000.0, null));
        engine.onPolymarketCryptoTwap60s(c1Start * 1_000L + 500L, "btcusd", "polybolt", 85_000.0, 60, c1Start * 1_000L + 500L);
        engine.onRawClobFrame(Timeframe.FIFTEEN_MINUTES, """
                {"event_type":"book","asset_id":"%s","timestamp":"%d",
                 "bids":[{"price":"0.45","size":"50"}],"asks":[{"price":"0.52","size":"50"}]}
                """.formatted(TEST_TOKEN_UP_15M, c1Start * 1_000L + 600L), c1Start * 1_000L + 600L);
        paperCore.setCurrentClockMs(c1Start * 1_000L + 700L);
        paperCore.submitOrder(new OrderCommand(
                "paper-ord-1", "BTCUSDT", TEST_TOKEN_UP_15M, Timeframe.FIFTEEN_MINUTES, "BUY",
                BigDecimal.valueOf(0.52), BigDecimal.valueOf(10.0), OrderType.FAK));
        assertThat(paperCore.getOrdersSubmitted()).isEqualTo(1L);

        // Global TelemetryDto must NOT be polluted by PAPER orders/RTTs/maker counters
        cz.polymarket.bot.web.TelemetryDto telemetry = engine.getTelemetry();
        assertThat(telemetry.ordersSubmitted()).isZero();
        assertThat(telemetry.ordersFilled()).isZero();
        assertThat(telemetry.fillEvents()).isZero();
        assertThat(telemetry.ordersCancelled()).isZero();
        assertThat(telemetry.ordersRejectedLocal()).isZero();
        assertThat(telemetry.latePostCancelFills()).isZero();
        assertThat(telemetry.pendingSettlementUsd()).isZero();

        // Instance status exposes maker counters and metrics even while PAPER/OFF
        cz.polymarket.bot.web.StrategyInstanceStatusDto paperStatus = engine.getInstanceStatus("paper-only-15m");
        assertThat(paperStatus.ordersSubmitted()).isEqualTo(1L);
        assertThat(paperStatus.metrics()).isNotNull();
        assertThat(paperStatus.pendingSettlementUsd()).isGreaterThanOrEqualTo(0.0);

        // Record a trade, turn instance OFF, then resetInstance(..., true) MUST wipe persisted Zstd history in OFF mode
        tradeHistoryRepository.recordTrade("paper-only-15m", StrategyMode.PAPER, new cz.polymarket.bot.domain.TradeRecord(
                "2026-12-17T12:00:00Z", c1Start, TradeDirection.UP,
                0.50, 1.00, 5.0, 10.0, 0.0, 5.0, "Resolution (TWAP Oracle)",
                0.70, 0.50, 0.20, true, 1_005.0
        ));
        assertThat(tradeHistoryRepository.getTradesReadOnly("paper-only-15m", StrategyMode.PAPER, 1_000.0)).hasSize(1);
        engine.switchInstanceMode("paper-only-15m", StrategyMode.OFF, c1Start + 10L);
        // Switching PAPER instance to LIVE must fail with IllegalStateException
        assertThatThrownBy(() -> engine.switchInstanceMode("paper-only-15m", StrategyMode.LIVE, c1Start + 11L))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("immutable");

        engine.resetInstance("paper-only-15m", true);
        assertThat(tradeHistoryRepository.getTradesReadOnly("paper-only-15m", StrategyMode.PAPER, 1_000.0)).isEmpty();
        assertThat(engine.getCoreEngine("paper-only-15m").getOrdersSubmitted()).isZero();
    }

    @Test
    void sharedLiveWalletGuardAdjustWalletBalanceUsdMustBeAtomicUnderConcurrency() throws Exception {
        SharedLiveWalletGuard guard = new SharedLiveWalletGuard();
        guard.syncWalletBalanceUsd(1_000.0);
        int threads = 8;
        int iterations = 1_000;
        List<Thread> workers = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            final double delta = (t % 2 == 0) ? 1.0 : -0.5;
            Thread th = Thread.ofPlatform().start(() -> {
                for (int i = 0; i < iterations; i++) {
                    guard.adjustWalletBalanceUsd(delta);
                }
            });
            workers.add(th);
        }
        for (Thread w : workers) {
            w.join();
        }
        // 4 threads * (+1000) + 4 threads * (-500) = +2000 -> 1000 + 2000 = 3000
        assertThat(guard.getWalletBalanceUsd()).isCloseTo(3_000.0, org.assertj.core.data.Offset.offset(1e-9));
    }

    @Test
    void paperMidCandleRestartMustNotDoubleCountQueuedSettlementUsd() {
        long cycleSec = (System.currentTimeMillis() / 1_000L / 900L) * 900L;
        tradeHistoryRepository.getOrCreateStore("paper-queued-15m", StrategyMode.PAPER, 1_000.0);
        // Simulate a settled $25 trade (equity = $1,025) whose simulated 31s settlement payout was still queued at crash
        tradeHistoryRepository.recordTrade("paper-queued-15m", StrategyMode.PAPER, new cz.polymarket.bot.domain.TradeRecord(
                "2026-12-17T12:00:00Z", cycleSec - 900L, TradeDirection.UP,
                0.50, 1.00, 25.0, 50.0, 0.0, 25.0, "Resolution (TWAP Oracle)",
                0.70, 0.50, 0.20, true, 1_025.0
        ));

        StrategyTradingEngine engine = createEngine(false, 5_000L, 0L);
        StrategyInstanceConfig paperCfg = new StrategyInstanceConfig(
                "paper-queued-15m", "Paper-Queued", "LatencyDataCollectingNoopStrategy", Timeframe.FIFTEEN_MINUTES,
                StrategyMode.PAPER, StrategyMode.PAPER, 1_000.0,
                0.0, 5_000L, 0L, 0L, 0L, Map.of()
        );
        long savedAtMs = System.currentTimeMillis();
        RuntimeStateSnapshot snap = new RuntimeStateSnapshot(
                RuntimeStateSnapshot.CURRENT_SCHEMA_VERSION,
                "BTCUSDT",
                savedAtMs,
                Map.of("15m", new TimeframeStateSnapshot(
                        "15m", cycleSec, cycleSec + 900L, 90_000.0, 90_010.0,
                        TEST_TOKEN_UP_15M, TEST_TOKEN_DOWN_15M, "0xcond-q")),
                List.of(new StrategyInstanceStateSnapshot(
                        paperCfg, 975.0, 1_025.0, cycleSec, List.of(), "", 0.0, Map.of(), 0.0, 50.0))
        );
        engine.restoreStateSnapshot(snap, cycleSec + 10L);
        CoreTradingEngine core = engine.getCoreEngine("paper-queued-15m");
        // Immediately after restore: cash ($975) + queued ($50) == equity ($1,025)
        assertThat(core.getRealizedEquityUsd()).isCloseTo(1_025.0, org.assertj.core.data.Offset.offset(1e-6));
        assertThat(core.getCashBalanceUsd()).isCloseTo(975.0, org.assertj.core.data.Offset.offset(1e-6));
        assertThat(core.getQueuedSettlementUsd()).isCloseTo(50.0, org.assertj.core.data.Offset.offset(1e-6));

        // After simulated 31s settlement matures, cash MUST equal $1,025 (NOT $1,075!)
        core.advanceAndFlushSettlements(System.currentTimeMillis() + 60_000L);
        assertThat(core.getQueuedSettlementUsd()).isCloseTo(0.0, org.assertj.core.data.Offset.offset(1e-6));
        assertThat(core.getCashBalanceUsd()).isCloseTo(1_025.0, org.assertj.core.data.Offset.offset(1e-6));
        assertThat(core.getRealizedEquityUsd()).isCloseTo(1_025.0, org.assertj.core.data.Offset.offset(1e-6));
    }

    @Test
    void cachedGammaOutcomeMustSettleLateMissedRolloverFillOnSiblingInstance() {
        StrategyTradingEngine engine = createEngine(false, 5_000L, 0L);
        engine.createInstance(new StrategyInstanceRequestDto(
                "paper-sib-a", "Sib-A", "LatencyDataCollectingNoopStrategy", "15m", "PAPER", 1_000.0,
                0.0, 5_000L, 0L, 0L, 0L, Map.of()
        ));
        engine.createInstance(new StrategyInstanceRequestDto(
                "paper-sib-b", "Sib-B", "LatencyDataCollectingNoopStrategy", "15m", "PAPER", 1_000.0,
                0.0, 5_000L, 0L, 0L, 0L, Map.of()
        ));
        CoreTradingEngine coreB = engine.getCoreEngine("paper-sib-b");
        long c1Start = 1_795_867_200L;
        long c2Start = c1Start + 900L;
        PolymarketMarketInfo m1 = new PolymarketMarketInfo(
                "btc-updown-15m-" + c1Start, "cond-sib-1", c1Start, c2Start,
                List.of(TEST_TOKEN_UP_15M, TEST_TOKEN_DOWN_15M), false, 85_000.0, null);
        engine.setActiveMarketInfo(Timeframe.FIFTEEN_MINUTES, m1);

        // Start C1, submit resting order on B (still unfilled at rollover)
        engine.onPolymarketCryptoTwap60s(c1Start * 1_000L + 500L, "btcusd", "polybolt", 85_000.0, 60, c1Start * 1_000L + 500L);
        engine.onRawClobFrame(Timeframe.FIFTEEN_MINUTES, """
                {"event_type":"book","asset_id":"%s","timestamp":"%d",
                 "bids":[{"price":"0.40","size":"50"}],"asks":[{"price":"0.55","size":"50"}]}
                """.formatted(TEST_TOKEN_UP_15M, c1Start * 1_000L + 600L), c1Start * 1_000L + 600L);
        coreB.setCurrentClockMs(c1Start * 1_000L + 700L);
        coreB.submitOrder(new OrderCommand(
                "sib-b-late", "BTCUSDT", TEST_TOKEN_UP_15M, Timeframe.FIFTEEN_MINUTES, "BUY",
                BigDecimal.valueOf(0.40), BigDecimal.valueOf(10.0), OrderType.GTC_POST_ONLY));

        // Missed rollover into C2 (> 10s late); Gamma resolves C1 as UP (caches authoritative outcome)
        long c2Ts = c2Start * 1_000L + 25_000L;
        engine.onPolymarketCryptoTwap60s(c2Ts, "btcusd", "polybolt", 85_100.0, 60, c2Ts);
        engine.reconcileCandleWithAuthoritativeOutcome(Timeframe.FIFTEEN_MINUTES, c1Start, TradeDirection.UP, m1);

        // Now a late /ws/user BUY fill from C1 arrives on sibling B AFTER Gamma already cached C1
        coreB.onExecutionReport(new cz.polymarket.bot.strategy.ExecutionReport(
                "sib-b-late", "0xsib-b", "FILLED", BigDecimal.valueOf(0.40), BigDecimal.valueOf(10.0),
                c2Ts + 1_000L, "late fill", true), c2Ts + 1_000L, 5L);

        // Cached Gamma outcome must settle B's deferred position asynchronously instead of stranding!
        Awaitility.await().atMost(Duration.ofSeconds(3)).untilAsserted(() -> {
            assertThat(coreB.getOpenPositions()).isEmpty();
            assertThat(coreB.getRealizedEquityUsd()).isCloseTo(1_006.0, org.assertj.core.data.Offset.offset(1e-6));
        });
    }

    private StrategyTradingEngine createEngineWithLatencyConfig(
            boolean streamsEnabled,
            long maxQuoteAgeMs,
            long paperTakerClobLatencyMs,
            long paperMaxTakerClobLatencyMs,
            String paperClobLatencyMode,
            String paperClobLatencyPreset,
            OrderLatencyTracker tracker) {
        PolymarketSecretsResolver secretsResolver = new PolymarketSecretsResolver(
                Optional.of(TEST_PRIVATE_KEY),
                Optional.of("api-key-live"),
                Optional.of("passphrase-live"),
                Optional.of("MTIzNDU2Nzg5MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTI="),
                Optional.of(TEST_MAKER_ADDRESS),
                Optional.of(TEST_EOA_ADDRESS),
                Optional.empty()
        );
        HttpClient httpClient = HttpClient.newHttpClient();
        String baseHttpUrl = "http://localhost:" + port;
        PolymarketGammaClient gammaClient = new PolymarketGammaClient(baseHttpUrl, httpClient, objectMapper);
        PolymarketClobClient clobClient = new PolymarketClobClient(
                vertx, marketWsRuntime, "ws://localhost:" + port + "/ws/clob", 1000L, 10000L);
        StrategyTradingEngine engine = new StrategyTradingEngine(
                createParameterService(),
                secretsResolver,
                new PolymarketClobRestClient(baseHttpUrl, httpClient, objectMapper, secretsResolver),
                new PolymarketRelayerClient(baseHttpUrl, "", httpClient, objectMapper, secretsResolver, 20L, 2),
                gammaClient,
                clobClient,
                new PolymarketPolyBoltClient(
                        marketWsRuntime, "ws://localhost:" + port + "/ws/polybolt",
                        Optional.of("api-key-live"),
                        Optional.of("MTIzNDU2Nzg5MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTI="),
                        Optional.of("passphrase-live"),
                        true,
                        Optional.of("test-chainlink-key"),
                        1000L, 10000L, 30_000L),
                binanceConnector,
                krakenConnector,
                coinbaseConnector,
                new SpotHistoryBackfillClient(httpClient, objectMapper, baseHttpUrl, baseHttpUrl, baseHttpUrl),
                new PolymarketLifecycleCoordinator(gammaClient, clobClient,
                        new PolymarketMarketStorageManager(tempDir.resolve("collector-test").toString()),
                        "BTCUSDT", List.of("15m", "5m"), 1),
                new PolymarketStreamParser(objectMapper, "BTCUSDT"),
                spotStreamProcessor,
                tradeHistoryRepository,
                stateStore,
                new SystemNetworkTelemetryMonitor(),
                new CloudWatchEmfMetricsPublisher(false, "127.0.0.1", 25888, "/test", "emf", "PolymarketBot/App", "polymarket-bot"),
                tracker,
                vertx,
                "BTCUSDT",
                streamsEnabled,
                false,
                15,
                false,
                0.0,
                maxQuoteAgeMs,
                1000.0,
                paperTakerClobLatencyMs,
                paperMaxTakerClobLatencyMs,
                0L,
                0L,
                paperClobLatencyMode,
                paperClobLatencyPreset,
                15L
        );
        createdEngines.add(engine);
        return engine;
    }

    @Test
    void shouldAllowZeroMaxQuoteAgeMsRejectLiveResetAndPreserveOmittedFieldsOnUpdate() {
        StrategyTradingEngine engine = createEngine(false, 0L, 100L);
        // 1. maxQuoteAgeMs = 0 is valid (disables engine staleness gate); < 0 fails fast
        StrategyInstanceStatusDto paper = engine.createInstance(new StrategyInstanceRequestDto(
                null, "Paper-Zero-Age", "LatencyDataCollectingNoopStrategy", "5m", "PAPER",
                1_000.0, -0.005, 0L, 130L, 40L, 20L, Map.of()));
        assertThat(paper.config().maxQuoteAgeMs()).isZero();
        assertThat(paper.config().makerFeeRate()).isEqualTo(-0.005);

        assertThatThrownBy(() -> engine.createInstance(new StrategyInstanceRequestDto(
                null, "Invalid-Neg-Age", "LatencyDataCollectingNoopStrategy", "5m", "PAPER",
                1_000.0, 0.0, -1L, null, null, null, Map.of())))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxQuoteAgeMs");

        // 2. Updating OFF instance with omitted optional fields preserves existing config instead of clobbering with defaults
        engine.switchInstanceMode(paper.config().instanceId(), StrategyMode.OFF, 1_795_000_010L);
        StrategyInstanceStatusDto updated = engine.updateInstance(
                paper.config().instanceId(),
                new StrategyInstanceRequestDto(
                        null, "Paper-Renamed", "LatencyDataCollectingNoopStrategy", null, null,
                        null, null, null, null, null, null, Map.of()));
        assertThat(updated.config().timeframe()).isEqualTo(Timeframe.FIVE_MINUTES);
        assertThat(updated.config().mode()).isEqualTo(StrategyMode.OFF);
        assertThat(updated.config().allocatedCapitalUsd()).isEqualTo(1_000.0);
        assertThat(updated.config().makerFeeRate()).isEqualTo(-0.005);
        assertThat(updated.config().maxQuoteAgeMs()).isZero();
        assertThat(updated.config().paperTakerClobLatencyMs()).isEqualTo(130L);
        assertThat(updated.config().paperMakerClobLatencyMs()).isEqualTo(40L);
        assertThat(updated.config().paperUserWsLatencyMs()).isEqualTo(20L);

        // 3. Resetting a LIVE instance is strictly forbidden (409 Conflict at REST layer)
        StrategyInstanceStatusDto live = engine.createInstance(new StrategyInstanceRequestDto(
                null, "Live-No-Reset", "LatencyDataCollectingNoopStrategy", "5m", "LIVE",
                500.0, 0.0, 0L, null, null, null, Map.of()));
        assertThatThrownBy(() -> engine.resetInstance(live.config().instanceId(), true))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Reset is only supported for PAPER instances");
    }

    @Test
    void degradedClobBookWatchdogForcesReconnectAfterPersistenceAndRespectsCooldown() {
        List<String> forcedReconnects = new CopyOnWriteArrayList<>();
        PolymarketSecretsResolver secretsResolver = new PolymarketSecretsResolver(
                Optional.of(TEST_PRIVATE_KEY),
                Optional.of("api-key-live"),
                Optional.of("passphrase-live"),
                Optional.of("MTIzNDU2Nzg5MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTI="),
                Optional.of(TEST_MAKER_ADDRESS),
                Optional.of(TEST_EOA_ADDRESS),
                Optional.empty()
        );
        HttpClient httpClient = HttpClient.newHttpClient();
        String baseHttpUrl = "http://localhost:" + port;
        PolymarketGammaClient gammaClient = new PolymarketGammaClient(baseHttpUrl, httpClient, objectMapper);
        PolymarketClobClient recordingClobClient = new PolymarketClobClient(
                vertx, marketWsRuntime, "ws://localhost:" + port + "/ws/clob", 1000L, 10000L) {
            @Override
            public synchronized void openMarketStreamBatch(
                    String marketSlug,
                    List<String> tokenIds,
                    cz.polymarket.bot.connector.ws.RawWebSocketBatchListener batchListener,
                    Thread externalWorker) {
                // No-op in unit test; synthetic frames are injected deterministically via onRawClobFrame
            }

            @Override
            public boolean forceReconnectMarketStream(String marketSlug, String reason) {
                forcedReconnects.add(marketSlug + "|" + reason);
                return true;
            }
        };
        StrategyTradingEngine engine = new StrategyTradingEngine(
                createParameterService(),
                secretsResolver,
                new PolymarketClobRestClient(baseHttpUrl, httpClient, objectMapper, secretsResolver),
                new PolymarketRelayerClient(baseHttpUrl, "", httpClient, objectMapper, secretsResolver, 20L, 2),
                gammaClient,
                recordingClobClient,
                new PolymarketPolyBoltClient(
                        marketWsRuntime, "ws://localhost:" + port + "/ws/polybolt",
                        Optional.of("api-key-live"),
                        Optional.of("MTIzNDU2Nzg5MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTI="),
                        Optional.of("passphrase-live"),
                        true,
                        Optional.of("test-chainlink-key"),
                        1000L, 10000L, 30_000L),
                binanceConnector,
                krakenConnector,
                coinbaseConnector,
                new SpotHistoryBackfillClient(httpClient, objectMapper, baseHttpUrl, baseHttpUrl, baseHttpUrl),
                new PolymarketLifecycleCoordinator(gammaClient, recordingClobClient,
                        new PolymarketMarketStorageManager(tempDir.resolve("collector-wd").toString()),
                        "BTCUSDT", List.of("15m", "5m"), 1),
                new PolymarketStreamParser(objectMapper, "BTCUSDT"),
                spotStreamProcessor,
                tradeHistoryRepository,
                stateStore,
                new SystemNetworkTelemetryMonitor(),
                new CloudWatchEmfMetricsPublisher(false, "127.0.0.1", 25888, "/test", "emf", "PolymarketBot/App", "polymarket-bot"),
                new OrderLatencyTracker(new DailyOrderLatencyStorageManager(tempDir.resolve("lat-wd").toString(), objectMapper)),
                vertx,
                "BTCUSDT",
                true,
                false,
                15,
                false,
                0.0,
                5_000L,
                1000.0,
                0L,
                0L,
                0L,
                0L,
                "STATIC",
                "EMPIRICAL",
                15L
        );
        createdEngines.add(engine);

        engine.createInstance(new StrategyInstanceRequestDto(
                null, "Paper-Watchdog-15m", "LatencyDataCollectingNoopStrategy", "15m", "PAPER",
                1_000.0, 0.0, 5_000L, null, null, null, Map.of()));

        // Use a future candle window so the background 1s maintenance timer stays in start-grace and never races
        long futureCycleStartSec = ((System.currentTimeMillis() / 1_000L / 900L) + 4L) * 900L;
        engine.discoverAndRotateMarket(Timeframe.FIFTEEN_MINUTES, futureCycleStartSec + 1L);

        long t0 = (futureCycleStartSec + 60L) * 1_000L;
        engine.onRawClobFrame(Timeframe.FIFTEEN_MINUTES, """
                [
                  {"event_type":"book","asset_id":"%s","timestamp":"%d","bids":[{"price":"0.33","size":"100"}],"asks":[{"price":"0.34","size":"100"}]},
                  {"event_type":"book","asset_id":"%s","timestamp":"%d","bids":[{"price":"0.66","size":"100"}],"asks":[{"price":"0.67","size":"100"}]}
                ]
                """.formatted(TEST_TOKEN_UP_15M, t0, TEST_TOKEN_DOWN_15M, t0), t0);

        // Healthy book -> watchdog stays silent
        engine.checkDegradedClobBookWatchdog(t0 + 500L);
        assertThat(forcedReconnects).isEmpty();
        assertThat(engine.getActiveProbeTargets()).isNotEmpty();

        // Near-resolved healthy one-sided book (UP bid=0.99 / ba=1 empty ask, DOWN bb=0 empty bid / ask=0.01)
        // with fresh L2 updates must NOT trigger false watchdog reconnects!
        long tOneSided = t0 + 700L;
        engine.onRawClobFrame(Timeframe.FIFTEEN_MINUTES, """
                [
                  {"event_type":"book","asset_id":"%s","timestamp":"%d","bids":[{"price":"0.99","size":"500"}],"asks":[]},
                  {"event_type":"book","asset_id":"%s","timestamp":"%d","bids":[],"asks":[{"price":"0.01","size":"500"}]}
                ]
                """.formatted(TEST_TOKEN_UP_15M, tOneSided, TEST_TOKEN_DOWN_15M, tOneSided), tOneSided);
        engine.onRawClobFrame(Timeframe.FIFTEEN_MINUTES, """
                {"event_type":"price_change","timestamp":"%d","price_changes":[
                  {"asset_id":"%s","side":"BUY","price":"0.99","size":"500","best_bid":"0.99","best_ask":"1"},
                  {"asset_id":"%s","side":"SELL","price":"0.01","size":"500","best_bid":"0","best_ask":"0.01"}
                ]}
                """.formatted(tOneSided + 10L, TEST_TOKEN_UP_15M, TEST_TOKEN_DOWN_15M), tOneSided + 10L);
        engine.checkDegradedClobBookWatchdog(tOneSided + 20L);
        engine.checkDegradedClobBookWatchdog(tOneSided + 4_000L);
        assertThat(forcedReconnects).isEmpty();

        // Restore two-sided book before simulating Dec 16 split-brain degradation
        long tReset = tOneSided + 4_100L;
        engine.onRawClobFrame(Timeframe.FIFTEEN_MINUTES, """
                [
                  {"event_type":"book","asset_id":"%s","timestamp":"%d","bids":[{"price":"0.33","size":"100"}],"asks":[{"price":"0.34","size":"100"}]},
                  {"event_type":"book","asset_id":"%s","timestamp":"%d","bids":[{"price":"0.66","size":"100"}],"asks":[{"price":"0.67","size":"100"}]}
                ]
                """.formatted(TEST_TOKEN_UP_15M, tReset, TEST_TOKEN_DOWN_15M, tReset), tReset);

        // Dec 16 signature: frozen L2 depth + >$0.05 divergent exchange best_bid_ask hints
        long tDeg = tReset + 1_000L;
        engine.onRawClobFrame(Timeframe.FIFTEEN_MINUTES, """
                {"event_type":"best_bid_ask","asset_id":"%s","best_bid":"0.007","best_ask":"0.008","timestamp":"%d"}
                """.formatted(TEST_TOKEN_UP_15M, tDeg), tDeg);
        engine.onRawClobFrame(Timeframe.FIFTEEN_MINUTES, """
                {"event_type":"best_bid_ask","asset_id":"%s","best_bid":"0.992","best_ask":"0.993","timestamp":"%d"}
                """.formatted(TEST_TOKEN_DOWN_15M, tDeg), tDeg);

        // First detection arms degradedSinceMs; at +2.0s (< 3.0s) still no reconnect
        engine.checkDegradedClobBookWatchdog(tDeg);
        engine.checkDegradedClobBookWatchdog(tDeg + 2_000L);
        assertThat(forcedReconnects).isEmpty();

        // At +3.5s (>= 3.0s) triggers forced WS reconnect and clears published probe snapshot
        engine.checkDegradedClobBookWatchdog(tDeg + 3_500L);
        assertThat(forcedReconnects).hasSize(1);
        assertThat(forcedReconnects.get(0)).contains("btc-updown-15m-" + futureCycleStartSec);
        assertThat(forcedReconnects.get(0)).contains("degraded_clob_book");
        assertThat(engine.getActiveProbeTargets()).isEmpty();

        // Inside 30s cooldown -> second reconnect must be suppressed even if still degraded
        engine.checkDegradedClobBookWatchdog(tDeg + 10_000L);
        engine.checkDegradedClobBookWatchdog(tDeg + 15_000L);
        assertThat(forcedReconnects).hasSize(1);

        // After 30s cooldown + 3s continuous degradation -> second reconnect fires
        engine.checkDegradedClobBookWatchdog(tDeg + 34_000L);
        assertThat(forcedReconnects).hasSize(2);
    }

    @Test
    void shouldRolloverCandleWithoutTwapOnMarketRotationAndEvaluateHealthWithDisabledTwap() {
        PolymarketSecretsResolver secretsResolver = new PolymarketSecretsResolver(
                Optional.of(TEST_PRIVATE_KEY),
                Optional.of("api-key-live"),
                Optional.of("passphrase-live"),
                Optional.of("MTIzNDU2Nzg5MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTI="),
                Optional.of(TEST_MAKER_ADDRESS),
                Optional.of(TEST_EOA_ADDRESS),
                Optional.empty()
        );
        HttpClient httpClient = HttpClient.newHttpClient();
        String baseHttpUrl = "http://localhost:" + port;

        long c1Start = ((System.currentTimeMillis() / 1_000L / 300L) + 10L) * 300L;
        long c2Start = c1Start + 300L;
        String c1Slug = "btc-updown-5m-" + c1Start;
        String c2Slug = "btc-updown-5m-" + c2Start;

        PolymarketMarketInfo c1Market = new PolymarketMarketInfo(
                c1Slug, "cond-c1", c1Start, c1Start + 300L, List.of("C1-UP", "C1-DOWN"), false, 45_100.0, "{}");
        PolymarketMarketInfo c2Market = new PolymarketMarketInfo(
                c2Slug, "cond-c2", c2Start, c2Start + 300L, List.of("C2-UP", "C2-DOWN"), false, 45_300.0, "{}");

        PolymarketGammaClient stubGamma = new PolymarketGammaClient(baseHttpUrl, httpClient, objectMapper) {
            @Override
            public Optional<PolymarketMarketInfo> fetchMarketBySlug(String slug, long durationSeconds) {
                if (c1Slug.equals(slug)) {
                    return Optional.of(c1Market);
                }
                if (c2Slug.equals(slug)) {
                    return Optional.of(c2Market);
                }
                return Optional.empty();
            }
        };

        PolymarketClobClient stubClob = new PolymarketClobClient(
                vertx, marketWsRuntime, "ws://localhost:" + port + "/ws/clob", 1000L, 10000L) {
            @Override
            public synchronized void openMarketStreamBatch(
                    String marketSlug, List<String> tokenIds,
                    cz.polymarket.bot.connector.ws.RawWebSocketBatchListener batchListener, Thread externalWorker) {
            }

            @Override
            public Map<String, ConnectionState> getConnectionStates() {
                return Map.of(c1Slug, ConnectionState.CONNECTED, c2Slug, ConnectionState.CONNECTED);
            }
        };

        PolymarketPolyBoltClient disabledPolyBolt = new PolymarketPolyBoltClient(
                marketWsRuntime, "ws://localhost:" + port + "/ws/polybolt",
                Optional.of("api-key-live"),
                Optional.of("MTIzNDU2Nzg5MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTI="),
                Optional.of("passphrase-live"),
                false,
                Optional.empty(),
                1000L, 10000L, 30_000L);
        assertThat(disabledPolyBolt.isEnabled()).isFalse();

        BinanceStreamConnector stubBinance = org.mockito.Mockito.mock(BinanceStreamConnector.class);
        org.mockito.Mockito.when(stubBinance.getSpotAggTradesState()).thenReturn(ConnectionState.CONNECTED);
        KrakenStreamConnector stubKraken = org.mockito.Mockito.mock(KrakenStreamConnector.class);
        org.mockito.Mockito.when(stubKraken.getConnectionStates())
                .thenReturn(Map.of("BTC/USD", ConnectionState.CONNECTED));
        CoinbaseStreamConnector stubCoinbase = org.mockito.Mockito.mock(CoinbaseStreamConnector.class);
        org.mockito.Mockito.when(stubCoinbase.getState()).thenReturn(ConnectionState.CONNECTED);

        StrategyTradingEngine engine = new StrategyTradingEngine(
                createParameterService(),
                secretsResolver,
                new PolymarketClobRestClient(baseHttpUrl, httpClient, objectMapper, secretsResolver),
                new PolymarketRelayerClient(baseHttpUrl, "", httpClient, objectMapper, secretsResolver, 20L, 2),
                stubGamma,
                stubClob,
                disabledPolyBolt,
                stubBinance,
                stubKraken,
                stubCoinbase,
                new SpotHistoryBackfillClient(httpClient, objectMapper, baseHttpUrl, baseHttpUrl, baseHttpUrl),
                new PolymarketLifecycleCoordinator(stubGamma, stubClob,
                        new PolymarketMarketStorageManager(tempDir.resolve("collector-notwap").toString()),
                        "BTCUSDT", List.of("15m", "5m"), 1),
                new PolymarketStreamParser(objectMapper, "BTCUSDT"),
                spotStreamProcessor,
                tradeHistoryRepository,
                stateStore,
                new SystemNetworkTelemetryMonitor(),
                new CloudWatchEmfMetricsPublisher(false, "127.0.0.1", 25888, "/test", "emf", "PolymarketBot/App", "polymarket-bot"),
                new OrderLatencyTracker(new DailyOrderLatencyStorageManager(tempDir.resolve("lat-notwap").toString(), objectMapper)),
                vertx,
                "BTCUSDT",
                true, false, 15, false, 0.0, 0L, 1000.0, 0L, 0L, 0L, 0L, "STATIC", "EMPIRICAL", 15L
        );
        createdEngines.add(engine);

        engine.createInstance(new StrategyInstanceRequestDto(
                "paper-notwap-5m", "Paper-NoTwap-5m", "LatencyDataCollectingNoopStrategy", "5m", "PAPER",
                1_000.0, 0.0, 0L, null, null, null, Map.of()));
        CoreTradingEngine core = engine.getCoreEngine("paper-notwap-5m");

        // 1. Candle 1 opens and locks Gamma priceToBeat ($45,100) on the instance's CoreTradingEngine
        engine.discoverAndRotateMarket(Timeframe.FIVE_MINUTES, c1Start + 1L);
        assertThat(core.getActiveCandleStartSec()).isEqualTo(c1Start);
        assertThat(core.getTwapOpenPrice()).isCloseTo(45_100.0, org.assertj.core.data.Offset.offset(1e-6));

        // 2. Health check passes with BOTH PolyBolt streams DISABLED (DISCONNECTED) and zero PolyBolt sockets opened
        assertThat(disabledPolyBolt.isStreamsActive()).isFalse();
        List<String> issues = new ArrayList<>();
        assertThat(engine.evaluateStrategyHealth(issues)).isTrue();
        assertThat(issues).isEmpty();

        // 3. Candle 2 rotates WITHOUT any PolyBolt tick -> rolls CoreTradingEngine candle forward and locks new Gamma priceToBeat ($45,300)!
        engine.discoverAndRotateMarket(Timeframe.FIVE_MINUTES, c2Start + 1L);
        assertThat(core.getActiveCandleStartSec()).isEqualTo(c2Start);
        assertThat(core.getTwapOpenPrice()).isCloseTo(45_300.0, org.assertj.core.data.Offset.offset(1e-6));
        assertThat(engine.captureStateSnapshot().instances().getFirst().activeCandleStartSec()).isEqualTo(c2Start);
    }

    @Test
    void shouldPublishProbeTargetsForBoth5mAnd15mWithLatencyDataCollectingNoopStrategyAndDisabledPolyBolt() {
        StrategyTradingEngine engine = createEngine(true, 5_000L, 0L);
        engine.createInstance(new StrategyInstanceRequestDto(
                "latency-5m", "Latency-5m", "LatencyDataCollectingNoopStrategy", "5m", "PAPER",
                1_000.0, 0.0, 5_000L, null, null, null, Map.of()));
        engine.createInstance(new StrategyInstanceRequestDto(
                "latency-15m", "Latency-15m", "LatencyDataCollectingNoopStrategy", "15m", "PAPER",
                1_000.0, 0.0, 5_000L, null, null, null, Map.of()));

        long future5m = ((System.currentTimeMillis() / 1_000L / 300L) + 4L) * 300L;
        long future15m = ((System.currentTimeMillis() / 1_000L / 900L) + 4L) * 900L;
        engine.discoverAndRotateMarket(Timeframe.FIVE_MINUTES, future5m + 1L);
        engine.discoverAndRotateMarket(Timeframe.FIFTEEN_MINUTES, future15m + 1L);

        long nowMs = System.currentTimeMillis();
        engine.onRawClobFrame(Timeframe.FIVE_MINUTES, """
                [
                  {"event_type":"book","asset_id":"%s","timestamp":"%d","bids":[{"price":"0.48","size":"100"}],"asks":[{"price":"0.52","size":"100"}]},
                  {"event_type":"book","asset_id":"%s","timestamp":"%d","bids":[{"price":"0.48","size":"100"}],"asks":[{"price":"0.52","size":"100"}]}
                ]
                """.formatted(TEST_TOKEN_UP_5M, nowMs, TEST_TOKEN_DOWN_5M, nowMs), nowMs);
        engine.onRawClobFrame(Timeframe.FIFTEEN_MINUTES, """
                [
                  {"event_type":"book","asset_id":"%s","timestamp":"%d","bids":[{"price":"0.46","size":"100"}],"asks":[{"price":"0.54","size":"100"}]},
                  {"event_type":"book","asset_id":"%s","timestamp":"%d","bids":[{"price":"0.46","size":"100"}],"asks":[{"price":"0.54","size":"100"}]}
                ]
                """.formatted(TEST_TOKEN_UP_15M, nowMs, TEST_TOKEN_DOWN_15M, nowMs), nowMs);

        List<StrategyTradingEngine.ProbeTargetSnapshot> targets = engine.getActiveProbeTargets();
        assertThat(targets)
                .extracting(StrategyTradingEngine.ProbeTargetSnapshot::timeframe)
                .containsExactly("5m", "15m");
        assertThat(engine.getCoreEngine("latency-5m").getOrdersSubmitted()).isZero();
        assertThat(engine.getCoreEngine("latency-15m").getOrdersSubmitted()).isZero();
    }

    private StrategyParameterService createParameterService() {
        LatencyDataCollectingNoopStrategy noop =
                new LatencyDataCollectingNoopStrategy(LatencyDataCollectingNoopStrategyConfig.defaults());
        ExposureAwareTestStrategy exposureAware = new ExposureAwareTestStrategy();
        return new StrategyParameterService(new StrategyRegistry(Map.of(
                noop.getName(), noop,
                exposureAware.getName(), exposureAware
        )));
    }

    private static final class ExposureAwareTestStrategy implements cz.polymarket.bot.strategy.TradingStrategy {
        private cz.polymarket.bot.strategy.StrategyContext context;

        @Override
        public String getName() {
            return "ExposureAwareTestStrategy";
        }

        @Override
        public cz.polymarket.bot.strategy.TradingStrategy createInstance() {
            return new ExposureAwareTestStrategy();
        }

        @Override
        public void init(cz.polymarket.bot.strategy.StrategyContext context) {
            this.context = context;
        }

        @Override
        public void onExecutionReport(cz.polymarket.bot.strategy.ExecutionReport report) {
        }

        @Override
        public boolean isSafeToRestart() {
            if (context == null) {
                return true;
            }
            return context.getOpenOrderCount() == 0
                    && context.getOpenShares(TradeDirection.UP) <= 1e-6
                    && context.getOpenShares(TradeDirection.DOWN) <= 1e-6
                    && context.getPendingSettlementUsd() <= 1e-6;
        }
    }
}
