package cz.polymarket.bot.backtest;

import cz.polymarket.bot.backtest.TypedClobParquetTestHelper.ClobRow;
import cz.polymarket.bot.backtest.TypedClobParquetTestHelper.GammaMetadataRow;
import cz.polymarket.bot.backtest.data.BacktestJob;
import cz.polymarket.bot.backtest.data.BacktestRunRequest;
import cz.polymarket.bot.backtest.service.BacktestJobManager;
import cz.polymarket.bot.backtest.service.CollectorParquetDatasetService;
import cz.polymarket.bot.domain.Timeframe;
import cz.polymarket.bot.strategy.StrategyParameterService;
import io.quarkus.test.junit.QuarkusTest;
import io.restassured.http.ContentType;
import jakarta.inject.Inject;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.restassured.RestAssured.given;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.notNullValue;

@QuarkusTest
class BacktestResourceTest {

    @Inject
    CollectorParquetDatasetService datasetService;

    @Test
    @DisplayName("GET / and /vendor/echarts.min.js should serve light-theme Web UI and local ECharts")
    void shouldServeLightThemeWebUiAndEcharts() {
        given()
                .when().get("/")
                .then()
                .statusCode(200)
                .contentType(ContentType.HTML)
                .body(containsString("Polymarket Backtest Studio"))
                .body(containsString("<meta name=\"color-scheme\" content=\"light\">"));

        given()
                .when().get("/vendor/echarts.min.js")
                .then()
                .statusCode(200)
                .body(containsString("echarts"));
    }

    @Test
    @DisplayName("GET /api/status should return backtest engine readiness status")
    void shouldReturnBacktestEngineStatus() {
        given()
                .when().get("/api/status")
                .then()
                .statusCode(200)
                .contentType(ContentType.JSON)
                .body("status", equalTo("READY"))
                .body("module", equalTo("backtest"))
                .body("engine", equalTo("In-Memory Simulation Engine"));
    }

    @Test
    @DisplayName("GET /api/backtest/metadata should return all registered strategies and engine defaults")
    void shouldReturnMetadata() {
        given()
                .when().get("/api/backtest/metadata")
                .then()
                .statusCode(200)
                .contentType(ContentType.JSON)
                .body("defaultStrategy", equalTo("OraclePulseLockStrategy"))
                .body("defaultInitialCapital", equalTo(10000.0f))
                .body("defaultNetworkLatencyMs", equalTo(15))
                .body("defaultTakerClobLatencyMs", equalTo(190))
                .body("defaultMakerClobLatencyMs", equalTo(10))
                .body("defaultMakerFeeRate", equalTo(0.0f))
                .body("timeframes", org.hamcrest.Matchers.contains("15m", "5m"))
                .body("strategies.size()", greaterThanOrEqualTo(9));
    }

    @Test
    @DisplayName("POST /api/backtest/run should validate strategy, strategyParams, dates, latency, and exchange delays fail-fast")
    void shouldValidateRunRequestsFailFast() {
        given()
                .contentType(ContentType.JSON)
                .body(Map.of("startDate", "2026-08-10", "endDate", "2026-08-01"))
                .when().post("/api/backtest/run")
                .then()
                .statusCode(400)
                .body("error", containsString("startDate must not be after endDate"));

        given()
                .contentType(ContentType.JSON)
                .body(Map.of("strategyName", "NonExistentStrategy"))
                .when().post("/api/backtest/run")
                .then()
                .statusCode(400)
                .body("error", containsString("Unknown strategy"));

        given()
                .contentType(ContentType.JSON)
                .body(Map.of(
                        "strategyName", "OraclePulseLockStrategy",
                        "strategyParams", Map.of("unknownParam", 123)))
                .when().post("/api/backtest/run")
                .then()
                .statusCode(400)
                .body("error", containsString("Unknown strategy parameter"));

        given()
                .contentType(ContentType.JSON)
                .body(Map.of(
                        "strategyName", "UtterParameciumStrategy",
                        "networkLatencyMs", -10))
                .when().post("/api/backtest/run")
                .then()
                .statusCode(400)
                .body("error", containsString("networkLatencyMs must be non-negative"));

        given()
                .contentType(ContentType.JSON)
                .body(Map.of(
                        "strategyName", "UtterParameciumStrategy",
                        "takerClobLatencyMs", -10))
                .when().post("/api/backtest/run")
                .then()
                .statusCode(400)
                .body("error", containsString("takerClobLatencyMs must be non-negative"));

        given()
                .contentType(ContentType.JSON)
                .body(Map.of(
                        "strategyName", "UtterParameciumStrategy",
                        "makerClobLatencyMs", -5))
                .when().post("/api/backtest/run")
                .then()
                .statusCode(400)
                .body("error", containsString("makerClobLatencyMs must be non-negative"));

        given()
                .contentType(ContentType.JSON)
                .body(Map.of(
                        "strategyName", "UtterParameciumStrategy",
                        "maxTakerClobLatencyMs", -5))
                .when().post("/api/backtest/run")
                .then()
                .statusCode(400)
                .body("error", containsString("maxTakerClobLatencyMs must be non-negative"));

        given()
                .contentType(ContentType.JSON)
                .body(Map.of(
                        "strategyName", "UtterParameciumStrategy",
                        "timeframe", "10m"))
                .when().post("/api/backtest/run")
                .then()
                .statusCode(400)
                .body("error", containsString("Unsupported timeframe"));

        given()
                .contentType(ContentType.JSON)
                .body(Map.of(
                        "strategyName", "UtterParameciumStrategy",
                        "binanceDelayMs", -5))
                .when().post("/api/backtest/run")
                .then()
                .statusCode(400)
                .body("error", containsString("binanceDelayMs must be non-negative"));
    }

    @Test
    @DisplayName("GET /api/backtest/run/{jobId} should return 404 for unknown job ID")
    void shouldReturn404ForUnknownJob() {
        given()
                .when().get("/api/backtest/run/unknown-job-id")
                .then()
                .statusCode(404)
                .contentType(ContentType.JSON)
                .body("error", containsString("Job not found"));
    }

    @Test
    @DisplayName("Full lifecycle: run backtest asynchronously, persist to DuckDB, compare DAY & MARKET curves, rename, query trades, and delete")
    void shouldExecutePersistCompareRenameAndDeleteBacktest() throws Exception {
        long tStart = 1785542400L; // 2026-08-01 00:00:00 UTC
        Path pmFile = datasetService.getPolymarketMarketFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, tStart);
        Path twapFile = datasetService.getPolymarketCryptoTwap60sFile("BTCUSDT", "2026-08-01");
        Files.createDirectories(pmFile.getParent());
        Files.createDirectories(twapFile.getParent());

        if (!Files.exists(pmFile) || !Files.exists(twapFile)) {
            try (Connection conn = datasetService.getDuckDbSessionManager().openSession();
                 Statement stmt = conn.createStatement()) {
                TypedClobParquetTestHelper.writeParquet(stmt, pmFile, List.of(
                        ClobRow.discovered(tStart * 1000L - 2000L, "101", "102"),
                        ClobRow.bookLevel(tStart * 1000L + 1000L, tStart * 1000L + 990L, 8, true, true, 4900, 300.0),
                        ClobRow.bookLevel(tStart * 1000L + 1000L, tStart * 1000L + 990L, 8, true, false, 5100, 300.0)
                ));

                String normTwap = twapFile.toAbsolutePath().toString().replace('\\', '/');
                stmt.execute("COPY (SELECT * FROM (VALUES " +
                        "(" + (tStart * 1000L) + "::UBIGINT, 1::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60000.0::DOUBLE, '60000.0'::VARCHAR, 60::INT, " + (tStart * 1000L) + "::UBIGINT), " +
                        "(" + ((tStart + 900L) * 1000L) + "::UBIGINT, 2::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60050.0::DOUBLE, '60050.0'::VARCHAR, 60::INT, " + ((tStart + 900L) * 1000L) + "::UBIGINT)" +
                        ") AS t(ts, seq, symbol, source, twap_price, full_accuracy_twap_price, window_seconds, twap_timestamp)) TO '" + normTwap + "' (FORMAT PARQUET)");
            }
        }
        try (Connection conn = datasetService.getDuckDbSessionManager().openSession();
             Statement stmt = conn.createStatement()) {
            TypedClobParquetTestHelper.ensureMinimalRequiredDayStreams(
                    stmt,
                    datasetService,
                    "BTCUSDT",
                    Timeframe.FIFTEEN_MINUTES,
                    "2026-08-01",
                    (tStart - 7_200L) * 1_000L,
                    60_000.0,
                    List.of(GammaMetadataRow.of("BTCUSDT", tStart, 900L, "101", "102", 60_000.0, 60_050.0))
            );
        }

        var submitResp = given()
                .contentType(ContentType.JSON)
                .body(Map.of(
                        "label", "Integration Test Run",
                        "strategyName", "UtterParameciumStrategy",
                        "symbol", "BTCUSDT",
                        "startDate", "2026-08-01",
                        "endDate", "2026-08-01",
                        "initialCapital", 5000.0,
                        "strategyParams", Map.of("minEdgeMc", 25)
                ))
                .when().post("/api/backtest/run")
                .then()
                .statusCode(202)
                .contentType(ContentType.JSON)
                .body("jobId", notNullValue())
                .body("runId", notNullValue())
                .body("label", equalTo("Integration Test Run"))
                .body("strategyName", equalTo("UtterParameciumStrategy"))
                .body("symbol", equalTo("BTCUSDT"))
                .body("timeframe", equalTo("15m"))
                .extract();

        String jobId = submitResp.path("jobId");
        String runId = submitResp.path("runId");
        assertThat(jobId).isNotBlank();
        assertThat(runId).isNotBlank();

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            String status = given()
                    .when().get("/api/backtest/run/" + jobId)
                    .then()
                    .statusCode(200)
                    .contentType(ContentType.JSON)
                    .extract().path("status");
            assertThat(status).isEqualTo("COMPLETED");
        });

        // Re-running identical config without forceNewRun merges into existing runId & skips stored days
        var mergedSubmit = given()
                .contentType(ContentType.JSON)
                .body(Map.of(
                        "strategyName", "UtterParameciumStrategy",
                        "symbol", "BTCUSDT",
                        "startDate", "2026-08-01",
                        "endDate", "2026-08-01",
                        "initialCapital", 5000.0,
                        "strategyParams", Map.of("minEdgeMc", 25)
                ))
                .when().post("/api/backtest/run")
                .then()
                .statusCode(202)
                .extract();
        String mergedJobId = mergedSubmit.path("jobId");

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            var poll = given()
                    .when().get("/api/backtest/run/" + mergedJobId)
                    .then()
                    .statusCode(200)
                    .extract();
            assertThat(poll.<String>path("status")).isEqualTo("COMPLETED");
            assertThat(poll.<String>path("runId")).isEqualTo(runId);
            assertThat(poll.<Boolean>path("mergedIntoExisting")).isTrue();
            assertThat(poll.<Integer>path("skippedDays")).isGreaterThanOrEqualTo(1);
        });

        // Explicit forceNewRun=true creates a distinct runId
        var forcedSubmit = given()
                .contentType(ContentType.JSON)
                .body(Map.of(
                        "strategyName", "UtterParameciumStrategy",
                        "symbol", "BTCUSDT",
                        "startDate", "2026-08-01",
                        "endDate", "2026-08-01",
                        "initialCapital", 5000.0,
                        "strategyParams", Map.of("minEdgeMc", 25),
                        "forceNewRun", true
                ))
                .when().post("/api/backtest/run")
                .then()
                .statusCode(202)
                .extract();
        String forcedJobId = forcedSubmit.path("jobId");
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            var poll = given()
                    .when().get("/api/backtest/run/" + forcedJobId)
                    .then()
                    .statusCode(200)
                    .extract();
            assertThat(poll.<String>path("status")).isEqualTo("COMPLETED");
            assertThat(poll.<Boolean>path("mergedIntoExisting")).isFalse();
            assertThat(poll.<String>path("runId")).isNotEqualTo(runId);
        });
        String forcedRunId = given().when().get("/api/backtest/run/" + forcedJobId).then().extract().path("runId");

        given()
                .when().get("/api/backtest/jobs")
                .then()
                .statusCode(200)
                .body("size()", greaterThanOrEqualTo(1));

        given()
                .when().get("/api/backtest/runs/" + runId)
                .then()
                .statusCode(200)
                .body("summary.runId", equalTo(runId))
                .body("summary.label", equalTo("Integration Test Run"))
                .body("summary.timeframe", equalTo("15m"))
                .body("config.timeframe", equalTo("15m"))
                .body("config.initialCapital", equalTo(5000.0f))
                .body("config.strategyOverrides.minEdgeMc", equalTo(25));

        given()
                .queryParam("timeframe", "15m")
                .when().get("/api/backtest/runs")
                .then()
                .statusCode(200)
                .body("runId", org.hamcrest.Matchers.hasItem(runId));

        given()
                .queryParam("timeframe", "5m")
                .when().get("/api/backtest/runs")
                .then()
                .statusCode(200)
                .body("runId", org.hamcrest.Matchers.not(org.hamcrest.Matchers.hasItem(runId)));

        given()
                .contentType(ContentType.JSON)
                .body(Map.of("runIds", List.of(runId), "granularity", "MARKET"))
                .when().post("/api/backtest/compare")
                .then()
                .statusCode(200)
                .body("granularity", equalTo("MARKET"))
                .body("series.size()", equalTo(1))
                .body("series[0].points.size()", equalTo(1));

        given()
                .contentType(ContentType.JSON)
                .body(Map.of("label", "Renamed Integration Run"))
                .when().patch("/api/backtest/runs/" + runId)
                .then()
                .statusCode(200)
                .body("label", equalTo("Renamed Integration Run"));

        given()
                .when().get("/api/backtest/runs/" + runId + "/trades")
                .then()
                .statusCode(200)
                .body("runId", equalTo(runId));

        given()
                .when().delete("/api/backtest/runs/" + forcedRunId)
                .then()
                .statusCode(204);

        given()
                .when().delete("/api/backtest/runs/" + runId)
                .then()
                .statusCode(204);

        given()
                .when().get("/api/backtest/runs/" + runId)
                .then()
                .statusCode(404);
    }

    @Test
    @DisplayName("POST /api/backtest/run with timeframe=5m should auto-adapt maxTauMs and persist 5m run")
    void shouldRunFiveMinuteBacktestWithAutoAdaptedMaxTauMs() throws Exception {
        long tStart5m = 1785542400L; // 2026-08-01 00:00:00 UTC
        Path pm5mFile = datasetService.getPolymarketMarketFile("BTCUSDT", Timeframe.FIVE_MINUTES, tStart5m);
        Path twapFile = datasetService.getPolymarketCryptoTwap60sFile("BTCUSDT", "2026-08-01");
        Files.createDirectories(pm5mFile.getParent());
        Files.createDirectories(twapFile.getParent());

        try (Connection conn = datasetService.getDuckDbSessionManager().openSession();
             Statement stmt = conn.createStatement()) {
            TypedClobParquetTestHelper.writeParquet(stmt, pm5mFile, List.of(
                    ClobRow.discovered(tStart5m * 1000L - 2000L, "501", "502"),
                    ClobRow.bookLevel(tStart5m * 1000L + 1000L, tStart5m * 1000L + 990L, 8, true, true, 4900, 300.0),
                    ClobRow.bookLevel(tStart5m * 1000L + 1000L, tStart5m * 1000L + 990L, 8, true, false, 5100, 300.0)
            ));
            if (!Files.exists(twapFile)) {
                String normTwap = twapFile.toAbsolutePath().toString().replace('\\', '/');
                stmt.execute("COPY (SELECT * FROM (VALUES " +
                        "(" + (tStart5m * 1000L) + "::UBIGINT, 1::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60000.0::DOUBLE, '60000.0'::VARCHAR, 60::INT, " + (tStart5m * 1000L) + "::UBIGINT), " +
                        "(" + ((tStart5m + 300L) * 1000L) + "::UBIGINT, 2::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60050.0::DOUBLE, '60050.0'::VARCHAR, 60::INT, " + ((tStart5m + 300L) * 1000L) + "::UBIGINT)" +
                        ") AS t(ts, seq, symbol, source, twap_price, full_accuracy_twap_price, window_seconds, twap_timestamp)) TO '" + normTwap + "' (FORMAT PARQUET)");
            }
            TypedClobParquetTestHelper.ensureMinimalRequiredDayStreams(
                    stmt,
                    datasetService,
                    "BTCUSDT",
                    Timeframe.FIVE_MINUTES,
                    "2026-08-01",
                    (tStart5m - 7_200L) * 1_000L,
                    60_000.0,
                    List.of(GammaMetadataRow.of("BTCUSDT", tStart5m, 300L, "501", "502", 60_000.0, 60_050.0))
            );
        }

        var submitResp = given()
                .contentType(ContentType.JSON)
                .body(Map.of(
                        "strategyName", "AlmachMakerStrategy",
                        "symbol", "BTCUSDT",
                        "timeframe", "5m",
                        "startDate", "2026-08-01",
                        "endDate", "2026-08-01",
                        "initialCapital", 5000.0,
                        "forceNewRun", true
                ))
                .when().post("/api/backtest/run")
                .then()
                .statusCode(202)
                .body("timeframe", equalTo("5m"))
                .body("label", containsString("[5m]"))
                .extract();

        String jobId = submitResp.path("jobId");
        String runId = submitResp.path("runId");

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            String status = given()
                    .when().get("/api/backtest/run/" + jobId)
                    .then()
                    .statusCode(200)
                    .body("timeframe", equalTo("5m"))
                    .extract().path("status");
            assertThat(status).isEqualTo("COMPLETED");
        });

        given()
                .when().get("/api/backtest/runs/" + runId)
                .then()
                .statusCode(200)
                .body("summary.timeframe", equalTo("5m"))
                .body("config.timeframe", equalTo("5m"))
                .body("config.strategyParams.timeframeCode", equalTo("5m"))
                .body("config.strategyParams.maxTauMs", equalTo(285000));

        given()
                .queryParam("timeframe", "5m")
                .when().get("/api/backtest/runs")
                .then()
                .statusCode(200)
                .body("runId", org.hamcrest.Matchers.hasItem(runId));

        given()
                .when().delete("/api/backtest/runs/" + runId)
                .then()
                .statusCode(204);
    }

    @Test
    @DisplayName("POST /api/backtest/run should reject incomplete dataset ranges with HTTP 400 and missing category details")
    void shouldRejectIncompleteDatasetWithHttp400() {
        given()
                .contentType(ContentType.JSON)
                .body(Map.of(
                        "strategyName", "UtterParameciumStrategy",
                        "symbol", "BTCUSDT",
                        "timeframe", "15m",
                        "startDate", "2026-09-20",
                        "endDate", "2026-09-20",
                        "initialCapital", 1000.0
                ))
                .when().post("/api/backtest/run")
                .then()
                .statusCode(400)
                .contentType(ContentType.JSON)
                .body("error", containsString("Missing required backtest data"))
                .body("error", containsString("Polymarket Gamma metadata"))
                .body("error", containsString("Binance spot"))
                .body("missing.size()", greaterThanOrEqualTo(5));
    }

    @Test
    @DisplayName("listJobs and getJobStatus should return null totalMarkets without NPE when job is still QUEUED")
    void shouldReturnNullTotalMarketsWithoutNpeForQueuedJob() {
        BacktestJob queuedJob = new BacktestJob(new BacktestRunRequest(
                null, "OraclePulseLockStrategy", "BTCUSDT", "15m", "2026-10-12", "2026-11-21",
                false, 10000.0, 15L, 190L, null, 10L, 0L, null, null, null, 0.0, 100L, 50L, 50L, Map.of(), false, false
        ));

        BacktestJobManager mockJobManager = Mockito.mock(BacktestJobManager.class);
        Mockito.when(mockJobManager.listJobs()).thenReturn(List.of(queuedJob));
        Mockito.when(mockJobManager.getJob(queuedJob.jobId())).thenReturn(Optional.of(queuedJob));

        BacktestResource directResource = new BacktestResource(
                mockJobManager,
                Mockito.mock(StrategyParameterService.class),
                datasetService,
                "OraclePulseLockStrategy",
                "2026-10-12",
                10000.0,
                15L,
                190L,
                10L,
                0L,
                "REPLAY_WITH_HEURISTIC_FALLBACK",
                "EMPIRICAL",
                0.0,
                100L,
                50L,
                50L
        );

        List<BacktestResource.BacktestJobStatusResponse> jobs = directResource.listJobs();
        assertThat(jobs).hasSize(1);
        BacktestResource.BacktestJobStatusResponse listed = jobs.getFirst();
        assertThat(listed.status()).isEqualTo("QUEUED");
        assertThat(listed.totalMarkets()).isNull();
        assertThat(listed.tradeCount()).isNull();
        assertThat(listed.durationMs()).isNull();
        assertThat(listed.metrics()).isNull();

        try (var response = directResource.getJobStatus(queuedJob.jobId())) {
            assertThat(response.getStatus()).isEqualTo(200);
            BacktestResource.BacktestJobStatusResponse entity =
                    (BacktestResource.BacktestJobStatusResponse) response.getEntity();
            assertThat(entity.status()).isEqualTo("QUEUED");
            assertThat(entity.totalMarkets()).isNull();
            assertThat(entity.tradeCount()).isNull();
            assertThat(entity.durationMs()).isNull();
            assertThat(entity.metrics()).isNull();
        }
    }

    @Test
    @DisplayName("POST /api/backtest/run should reject invalid clobLatencyMode or clobLatencyPreset with HTTP 400")
    void shouldRejectInvalidClobLatencyModeOrPreset() {
        given()
                .contentType(ContentType.JSON)
                .body("""
                        {
                          "strategyName": "OraclePulseLockStrategy",
                          "symbol": "BTCUSDT",
                          "startDate": "2026-08-01",
                          "endDate": "2026-08-01",
                          "clobLatencyMode": "BOGUS_MODE"
                        }
                        """)
                .when()
                .post("/api/backtest/run")
                .then()
                .statusCode(400)
                .body("error", containsString("Unsupported ClobLatencyMode"));

        given()
                .contentType(ContentType.JSON)
                .body("""
                        {
                          "strategyName": "OraclePulseLockStrategy",
                          "symbol": "BTCUSDT",
                          "startDate": "2026-08-01",
                          "endDate": "2026-08-01",
                          "clobLatencyMode": "HEURISTIC_ONLY",
                          "clobLatencyPreset": "BOGUS_PRESET"
                        }
                        """)
                .when()
                .post("/api/backtest/run")
                .then()
                .statusCode(400)
                .body("error", containsString("Unsupported HeuristicLatencyPreset"));
    }
}
