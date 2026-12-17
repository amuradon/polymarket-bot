package cz.polymarket.bot.web;

import io.quarkus.test.junit.QuarkusTest;
import io.restassured.http.ContentType;
import org.junit.jupiter.api.Test;

import static io.restassured.RestAssured.given;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.notNullValue;

/**
 * Component tests for {@link DashboardResource} verifying the Qute multi-strategy HTML UI,
 * strategy catalog discovery, concurrent 5m/15m instance CRUD, mode switching, global/per-instance
 * order cancellation, cooperative restart endpoints, and Data Collector status endpoints.
 */
@QuarkusTest
class DashboardResourceTest {

    @Test
    void shouldManageMultiStrategyLifecycleCancelAndCooperativeRestartViaRestAndHtmlUi() {
        // 1. Starts in Collector-Only Mode (0 configured strategy instances)
        given()
                .when().get("/api/health")
                .then()
                .statusCode(200)
                .body("healthy", equalTo(true))
                .body("activeInstances", equalTo(0))
                .body("collectorHealthy", equalTo(true))
                .body("strategyHealthy", equalTo(true));

        given()
                .when().get("/api/strategies/catalog")
                .then()
                .statusCode(200)
                .body("size()", greaterThanOrEqualTo(1))
                .body("name", hasItem("AlmachMakerStrategy"));

        given()
                .when().get("/")
                .then()
                .statusCode(200)
                .body(containsString("Polymarket Bot"))
                .body(containsString("BTCUSDT"))
                .body(containsString("Managed Strategy Instances"))
                .body(containsString("strategyDialog"))
                .body(containsString("Data Collector"));

        // 2. Create two concurrent instances across 5m and 15m
        String inst5mId = given()
                .contentType(ContentType.JSON)
                .body("""
                        {
                          "label": "Almach-5m",
                          "strategyName": "AlmachMakerStrategy",
                          "timeframe": "5m",
                          "mode": "PAPER",
                          "allocatedCapitalUsd": 500.0,
                          "strategyParams": {
                            "entryEdgeMargin": 0.025
                          }
                        }
                        """)
                .when().post("/api/strategies")
                .then()
                .statusCode(201)
                .body("config.instanceId", notNullValue())
                .body("config.timeframe", equalTo("5m"))
                .body("config.mode", equalTo("PAPER"))
                .body("appliedOverrides.entryEdgeMargin", equalTo(0.025f))
                .extract().path("config.instanceId");

        String inst15mId = given()
                .contentType(ContentType.JSON)
                .body("""
                        {
                          "label": "Almach-15m",
                          "strategyName": "AlmachMakerStrategy",
                          "timeframe": "15m",
                          "mode": "PAPER",
                          "allocatedCapitalUsd": 1000.0,
                          "strategyParams": {}
                        }
                        """)
                .when().post("/api/strategies")
                .then()
                .statusCode(201)
                .body("config.timeframe", equalTo("15m"))
                .extract().path("config.instanceId");

        try {
            given()
                    .when().get("/api/status")
                    .then()
                    .statusCode(200)
                    .body("instances.size()", equalTo(2))
                    .body("markets.'5m'", notNullValue())
                    .body("markets.'15m'", notNullValue())
                    .body("collector.lookaheadCount", equalTo(1))
                    .body("collector.binanceSpotBookTickerEnabled", equalTo(true))
                    .body("collector.binanceFuturesBookTickerEnabled", equalTo(true));

            given()
                    .when().get("/api/health")
                    .then()
                    .statusCode(200)
                    .body("activeInstances", equalTo(2))
                    .body("paperInstances", equalTo(2))
                    .body("liveInstances", equalTo(0));

            // 3. Updating a running instance returns 409; switch OFF first, then update, then resume PAPER
            given()
                    .contentType(ContentType.JSON)
                    .body("""
                            {
                              "label": "Almach-5m-Updated",
                              "strategyName": "AlmachMakerStrategy",
                              "timeframe": "5m",
                              "mode": "OFF",
                              "allocatedCapitalUsd": 600.0,
                              "strategyParams": {
                                "entryEdgeMargin": 0.03
                              }
                            }
                            """)
                    .when().put("/api/strategies/" + inst5mId)
                    .then()
                    .statusCode(409);

            given()
                    .contentType(ContentType.JSON)
                    .body("""
                            {"mode": "OFF"}
                            """)
                    .when().post("/api/strategies/" + inst5mId + "/mode")
                    .then()
                    .statusCode(200)
                    .body("config.mode", equalTo("OFF"))
                    .body("runtimeState", equalTo("STOPPED"));

            given()
                    .contentType(ContentType.JSON)
                    .body("""
                            {"mode": "LIVE"}
                            """)
                    .when().post("/api/strategies/" + inst5mId + "/mode")
                    .then()
                    .statusCode(409)
                    .body("error", containsString("immutable"));

            given()
                    .contentType(ContentType.JSON)
                    .body("""
                            {
                              "label": "Invalid-Off-Create",
                              "strategyName": "AlmachMakerStrategy",
                              "timeframe": "5m",
                              "mode": "OFF",
                              "allocatedCapitalUsd": 500.0
                            }
                            """)
                    .when().post("/api/strategies")
                    .then()
                    .statusCode(400);

            given()
                    .contentType(ContentType.JSON)
                    .body("""
                            {
                              "label": "Almach-5m-Updated",
                              "strategyName": "AlmachMakerStrategy",
                              "timeframe": "5m",
                              "mode": "LIVE",
                              "allocatedCapitalUsd": 600.0
                            }
                            """)
                    .when().put("/api/strategies/" + inst5mId)
                    .then()
                    .statusCode(409)
                    .body("error", containsString("immutable"));

            given()
                    .contentType(ContentType.JSON)
                    .body("""
                            {
                              "label": "Almach-5m-Custom",
                              "strategyName": "AlmachMakerStrategy",
                              "timeframe": "5m",
                              "mode": "OFF",
                              "allocatedCapitalUsd": 600.0,
                              "makerFeeRate": -0.005,
                              "maxQuoteAgeMs": 0,
                              "paperTakerClobLatencyMs": 140,
                              "paperMakerClobLatencyMs": 35,
                              "paperUserWsLatencyMs": 45,
                              "strategyParams": {
                                "entryEdgeMargin": 0.03
                              }
                            }
                            """)
                    .when().put("/api/strategies/" + inst5mId)
                    .then()
                    .statusCode(200)
                    .body("config.makerFeeRate", equalTo(-0.005f))
                    .body("config.maxQuoteAgeMs", equalTo(0))
                    .body("config.paperTakerClobLatencyMs", equalTo(140))
                    .body("config.paperMakerClobLatencyMs", equalTo(35))
                    .body("config.paperUserWsLatencyMs", equalTo(45));

            // Subsequent update omitting optional instance fields MUST preserve existing values instead of resetting to defaults
            given()
                    .contentType(ContentType.JSON)
                    .body("""
                            {
                              "label": "Almach-5m-Updated",
                              "strategyName": "AlmachMakerStrategy",
                              "timeframe": "5m",
                              "mode": "OFF",
                              "allocatedCapitalUsd": 600.0,
                              "strategyParams": {
                                "entryEdgeMargin": 0.03
                              }
                            }
                            """)
                    .when().put("/api/strategies/" + inst5mId)
                    .then()
                    .statusCode(200)
                    .body("config.label", equalTo("Almach-5m-Updated"))
                    .body("config.executionMode", equalTo("PAPER"))
                    .body("config.makerFeeRate", equalTo(-0.005f))
                    .body("config.maxQuoteAgeMs", equalTo(0))
                    .body("config.paperTakerClobLatencyMs", equalTo(140))
                    .body("config.paperMakerClobLatencyMs", equalTo(35))
                    .body("config.paperUserWsLatencyMs", equalTo(45))
                    .body("appliedOverrides.entryEdgeMargin", equalTo(0.03f));

            given()
                    .contentType(ContentType.JSON)
                    .body("""
                            {"mode": "PAPER"}
                            """)
                    .when().post("/api/strategies/" + inst5mId + "/mode")
                    .then()
                    .statusCode(200)
                    .body("config.mode", equalTo("PAPER"))
                    .body("runtimeState", equalTo("RUNNING"));

            // 4. Per-instance and global order cancellation + paper inspection + reset
            given()
                    .when().post("/api/strategies/" + inst5mId + "/cancel-all")
                    .then()
                    .statusCode(200)
                    .body("scope", equalTo("INSTANCE"));

            given()
                    .when().post("/api/orders/cancel-all")
                    .then()
                    .statusCode(200)
                    .body("scope", equalTo("GLOBAL"));

            given()
                    .when().get("/api/strategies/" + inst15mId + "/positions")
                    .then()
                    .statusCode(200)
                    .body("$", empty());

            given()
                    .when().get("/api/strategies/" + inst15mId + "/orders")
                    .then()
                    .statusCode(200)
                    .body("$", empty());

            given()
                    .when().get("/api/strategies/" + inst15mId + "/metrics")
                    .then()
                    .statusCode(200)
                    .body("tradedCandles", equalTo(0))
                    .body("totalFills", equalTo(0));

            given()
                    .when().get("/api/strategies/" + inst15mId)
                    .then()
                    .statusCode(200)
                    .body("metrics.tradedCandles", equalTo(0))
                    .body("ordersCancelled", equalTo(0))
                    .body("ordersRejectedLocal", equalTo(0))
                    .body("fillEvents", equalTo(0))
                    .body("latePostCancelFills", equalTo(0));

            given()
                    .when().get("/api/strategies/" + inst15mId + "/trades")
                    .then()
                    .statusCode(200)
                    .body("$", empty());

            given()
                    .when().post("/api/strategies/" + inst15mId + "/reset")
                    .then()
                    .statusCode(200)
                    .body("cashBalanceUsd", equalTo(1000.0f));

            // 4b. Resetting an OFF PAPER instance without ?paper=true MUST clear persisted TradeHistoryRepository
            cz.polymarket.bot.storage.TradeHistoryRepository historyRepo = io.quarkus.arc.Arc.container()
                    .instance(cz.polymarket.bot.storage.TradeHistoryRepository.class).get();
            historyRepo.recordTrade(inst15mId, cz.polymarket.bot.engine.StrategyMode.PAPER,
                    new cz.polymarket.bot.domain.TradeRecord(
                            "2026-12-17T12:00:00Z", 1_795_867_200L, cz.polymarket.bot.strategy.TradeDirection.UP,
                            0.40, 1.00, 4.0, 10.0, 0.0, 6.0, "Resolution (TWAP Oracle)",
                            0.70, 0.40, 0.30, true, 1_006.0));
            given()
                    .contentType(ContentType.JSON)
                    .body("""
                            {"mode": "OFF"}
                            """)
                    .when().post("/api/strategies/" + inst15mId + "/mode")
                    .then()
                    .statusCode(200)
                    .body("config.mode", equalTo("OFF"));
            given()
                    .when().post("/api/strategies/" + inst15mId + "/reset")
                    .then()
                    .statusCode(200);
            given()
                    .when().get("/api/strategies/" + inst15mId + "/trades")
                    .then()
                    .statusCode(200)
                    .body("$", empty());
            given()
                    .contentType(ContentType.JSON)
                    .body("""
                            {"mode": "PAPER"}
                            """)
                    .when().post("/api/strategies/" + inst15mId + "/mode")
                    .then()
                    .statusCode(200)
                    .body("cashBalanceUsd", equalTo(1000.0f));

            // 5. Cooperative graceful restart prepare -> status -> cancel handshake
            given()
                    .when().post("/api/deploy/prepare-restart")
                    .then()
                    .statusCode(200)
                    .body("restartRequested", equalTo(true));

            given()
                    .when().get("/api/deploy/restart-status")
                    .then()
                    .statusCode(200)
                    .body("restartRequested", equalTo(true));

            given()
                    .when().post("/api/deploy/cancel-restart")
                    .then()
                    .statusCode(200)
                    .body("restartRequested", equalTo(false));
        } finally {
            given().contentType(ContentType.JSON).body("{\"mode\":\"OFF\"}")
                    .when().post("/api/strategies/" + inst5mId + "/mode").then().statusCode(200);
            given().contentType(ContentType.JSON).body("{\"mode\":\"OFF\"}")
                    .when().post("/api/strategies/" + inst15mId + "/mode").then().statusCode(200);
            given().when().delete("/api/strategies/" + inst5mId).then().statusCode(200).body("deleted", equalTo(true));
            given().when().delete("/api/strategies/" + inst15mId).then().statusCode(200).body("deleted", equalTo(true));
        }

        given()
                .when().get("/api/strategies")
                .then()
                .statusCode(200)
                .body("size()", equalTo(0));

        // 6. Order & Network Latency Monitor API, runtime probe toggle, and static ECharts assets
        given()
                .when().get("/")
                .then()
                .statusCode(200)
                .body(containsString("CLOB Order &amp; Network Latency Monitor"))
                .body(containsString("latencyTimeframeSelect"))
                .body(containsString("/vendor/echarts.min.js"))
                .body(containsString("/js/latency-monitor.js?v="));

        given()
                .when().get("/vendor/echarts.min.js")
                .then()
                .statusCode(200);

        given()
                .when().get("/js/latency-monitor.js")
                .then()
                .statusCode(200)
                .body(containsString("orderLatencyMainChart"))
                .body(containsString("legendselectchanged"));

        given()
                .when().get("/api/telemetry/order-latency?source=ALL&timeframe=5m&stat=P95&bucketSec=60")
                .then()
                .statusCode(200)
                .body("stat", equalTo("P95"))
                .body("probeIntervalSec", equalTo(10))
                .body("summary.MAKER_PLACE", notNullValue())
                .body("summary.BASELINE_TIME", notNullValue())
                .body("timeframeSummary.5m.MAKER_PLACE", notNullValue())
                .body("timeframeSummary.15m.MAKER_PLACE", notNullValue());

        given()
                .when().post("/api/telemetry/order-latency/probe?enabled=true")
                .then()
                .statusCode(200)
                .body("enabled", equalTo(true));

        given()
                .when().post("/api/telemetry/order-latency/probe?enabled=false")
                .then()
                .statusCode(200)
                .body("enabled", equalTo(false));
    }
}
