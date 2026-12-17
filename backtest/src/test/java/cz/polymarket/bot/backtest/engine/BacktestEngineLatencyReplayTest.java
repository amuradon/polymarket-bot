package cz.polymarket.bot.backtest.engine;

import com.fasterxml.jackson.databind.ObjectMapper;
import cz.polymarket.bot.backtest.TypedClobParquetTestHelper;
import cz.polymarket.bot.backtest.TypedClobParquetTestHelper.ClobRow;
import cz.polymarket.bot.backtest.TypedClobParquetTestHelper.GammaMetadataRow;
import cz.polymarket.bot.backtest.data.BacktestProgressListener;
import cz.polymarket.bot.backtest.data.BacktestRunRequest;
import cz.polymarket.bot.backtest.service.BacktestHistoryRepository;
import cz.polymarket.bot.backtest.service.CollectorParquetDatasetService;
import cz.polymarket.bot.backtest.service.CollectorParquetDatasetService.DailyOrderLatencyData;
import cz.polymarket.bot.backtest.service.DuckDbSessionManager;
import cz.polymarket.bot.calculator.PerformanceMetricsCalculator;
import cz.polymarket.bot.domain.OrderBookQuote;
import cz.polymarket.bot.domain.Timeframe;
import cz.polymarket.bot.engine.ReplayClobLatencyModel;
import cz.polymarket.bot.indicators.FastSpotMicroIndicatorConfig;
import cz.polymarket.bot.indicators.SpotFlowToxicityIndicatorConfig;
import cz.polymarket.bot.indicators.SpotTwapIndicatorConfig;
import cz.polymarket.bot.indicators.SpotVolatilityIndicatorConfig;
import cz.polymarket.bot.strategy.ExecutionReport;
import cz.polymarket.bot.strategy.OrderCommand;
import cz.polymarket.bot.strategy.OrderType;
import cz.polymarket.bot.strategy.StrategyContext;
import cz.polymarket.bot.strategy.StrategyParameterService;
import cz.polymarket.bot.strategy.StrategyRegistry;
import cz.polymarket.bot.strategy.TradeDirection;
import cz.polymarket.bot.strategy.TradingStrategy;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies causal {@code order_latency} Parquet loading, historical probe replay tripping the shared
 * CLOB Congestion Circuit Breaker inside {@link BacktestEngine}, and standalone {@code HEURISTIC_ONLY}
 * mode with distinct {@code configHash} isolation.
 */
class BacktestEngineLatencyReplayTest {

    private static final long ALIGNED_START_SEC = (1_796_515_200L / 300L) * 300L; // 2026-12-06T00:00:00Z
    private static final String TEST_DATE = "2026-12-06";

    @Test
    @DisplayName("Should replay recorded order_latency probes to trip CLOB Congestion Circuit Breaker and isolate HEURISTIC_ONLY/STATIC config hashes")
    void shouldReplayOrderLatencyProbesAndSupportHeuristicOnlyMode(@TempDir Path tempDir) throws Exception {
        try (DuckDbSessionManager duckDb = new DuckDbSessionManager("256MB", 1, "target/test-data/duckdb-lat-replay")) {
            Path collectorDir = tempDir.resolve("collector_lat");
            CollectorParquetDatasetService datasetService =
                    new CollectorParquetDatasetService(collectorDir.toString(), duckDb);

            long cStartMs = ALIGNED_START_SEC * 1_000L;
            long cEndMs = (ALIGNED_START_SEC + 300L) * 1_000L;

            Path pmFile = datasetService.getPolymarketMarketFile("BTCUSDT", Timeframe.FIVE_MINUTES, ALIGNED_START_SEC);
            Path twapFile = datasetService.getPolymarketCryptoTwap60sFile("BTCUSDT", TEST_DATE);
            Path latencyFile = datasetService.getOrderLatencyFile(TEST_DATE);
            Files.createDirectories(pmFile.getParent());
            Files.createDirectories(twapFile.getParent());
            Files.createDirectories(latencyFile.getParent());

            try (Connection conn = duckDb.openSession();
                 Statement stmt = conn.createStatement()) {
                TypedClobParquetTestHelper.writeParquet(stmt, pmFile, List.of(
                        ClobRow.discovered(cStartMs - 5_000L, "UP-5M", "DOWN-5M"),
                        ClobRow.bookLevel(cStartMs + 5_000L, cStartMs + 4_990L, 1, true, true, 5000, 100.0),
                        ClobRow.bookLevel(cStartMs + 5_000L, cStartMs + 4_990L, 1, true, false, 5200, 100.0),
                        ClobRow.bookLevel(cStartMs + 5_000L, cStartMs + 4_990L, 1, false, true, 4800, 100.0),
                        ClobRow.bookLevel(cStartMs + 5_000L, cStartMs + 4_990L, 1, false, false, 5000, 100.0),
                        // Second quote at +10s (after the 2,200ms congested PROBE completes at +4.2s!)
                        ClobRow.priceChange(cStartMs + 10_000L, cStartMs + 9_990L, 2, true, true, 5100, 50.0),
                        ClobRow.priceChange(cStartMs + 10_000L, cStartMs + 9_990L, 2, false, false, 4900, 50.0)
                ));

                String normTwap = twapFile.toAbsolutePath().toString().replace('\\', '/');
                stmt.execute("COPY (SELECT * FROM (VALUES " +
                        "(" + cStartMs + "::UBIGINT, 1::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 90000.0::DOUBLE, '90000.0'::VARCHAR, 60::INT, " + cStartMs + "::UBIGINT), " +
                        "(" + cEndMs + "::UBIGINT, 2::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 90100.0::DOUBLE, '90100.0'::VARCHAR, 60::INT, " + cEndMs + "::UBIGINT)" +
                        ") AS t(ts, seq, symbol, source, twap_price, full_accuracy_twap_price, window_seconds, twap_timestamp)) TO '" + normTwap + "' (FORMAT PARQUET)");

                // Write synthetic order_latency Parquet with:
                // 1) BASELINE_TIME success=true (must load as CAT_BASELINE_TIME for causal one-way network latency without tripping breaker)
                // 2) BASELINE_TIME success=false and BASELINE_HEARTBEAT (must be filtered out)
                // 3) 15m probe (must be filtered out for 5m)
                // 4) 5m PROBE MAKER_PLACE at cStartMs + 2_000ms with totalRttMs=2200ms (completes at +4_200ms -> trips breaker before +5_000ms quote!)
                // 5) 5m LIVE_ORDER MAKER_PLACE HTTP 500 timeout at cStartMs + 20_000ms (outcome=REJECTED, totalRttMs=4040ms)
                String normLat = latencyFile.toAbsolutePath().toString().replace('\\', '/');
                stmt.execute("COPY (SELECT * FROM (VALUES " +
                        "(" + (cStartMs + 1_000L) + "::UBIGINT, 'BASELINE_TIME'::VARCHAR, 'PROBE'::VARCHAR, ''::VARCHAR, ''::VARCHAR, -1::BIGINT, 0.0::DOUBLE, 16.0::DOUBLE, 16.0::DOUBLE, NULL::DOUBLE, -1::BIGINT, TRUE, 'OK'::VARCHAR), " +
                        "(" + (cStartMs + 1_100L) + "::UBIGINT, 'BASELINE_TIME'::VARCHAR, 'PROBE'::VARCHAR, ''::VARCHAR, ''::VARCHAR, -1::BIGINT, 0.0::DOUBLE, 4500.0::DOUBLE, 4500.0::DOUBLE, NULL::DOUBLE, -1::BIGINT, FALSE, 'ERROR'::VARCHAR), " +
                        "(" + (cStartMs + 1_200L) + "::UBIGINT, 'BASELINE_HEARTBEAT'::VARCHAR, 'PROBE'::VARCHAR, ''::VARCHAR, ''::VARCHAR, -1::BIGINT, 0.0::DOUBLE, 18.0::DOUBLE, 18.0::DOUBLE, NULL::DOUBLE, -1::BIGINT, TRUE, 'OK'::VARCHAR), " +
                        "(" + (cStartMs + 1_500L) + "::UBIGINT, 'MAKER_PLACE'::VARCHAR, 'PROBE'::VARCHAR, ''::VARCHAR, '15m'::VARCHAR, 60000::BIGINT, 1.0::DOUBLE, 100.0::DOUBLE, 101.0::DOUBLE, 110.0::DOUBLE, 10::BIGINT, TRUE, 'OK'::VARCHAR), " +
                        "(" + (cStartMs + 2_000L) + "::UBIGINT, 'MAKER_PLACE'::VARCHAR, 'PROBE'::VARCHAR, ''::VARCHAR, '5m'::VARCHAR, 298000::BIGINT, 1.0::DOUBLE, 2199.0::DOUBLE, 2200.0::DOUBLE, 2600.0::DOUBLE, 12::BIGINT, TRUE, 'OK'::VARCHAR), " +
                        "(" + (cStartMs + 20_000L) + "::UBIGINT, 'MAKER_PLACE'::VARCHAR, 'LIVE_ORDER'::VARCHAR, 'inst-1'::VARCHAR, '5m'::VARCHAR, 280000::BIGINT, 1.0::DOUBLE, 4039.0::DOUBLE, 4040.0::DOUBLE, NULL::DOUBLE, 15::BIGINT, FALSE, 'REJECTED'::VARCHAR)" +
                        ") AS t(timestampMs, category, source, instanceId, timeframe, tauMs, appSignMs, httpTransitMs, totalRttMs, wsAckMs, wsMarketLagMs, success, outcome)) TO '" + normLat + "' (FORMAT PARQUET)");

                TypedClobParquetTestHelper.ensureMinimalRequiredDayStreams(
                        stmt,
                        datasetService,
                        "BTCUSDT",
                        Timeframe.FIVE_MINUTES,
                        TEST_DATE,
                        (ALIGNED_START_SEC - 7_200L) * 1_000L,
                        90_000.0,
                        List.of(GammaMetadataRow.of("BTCUSDT", ALIGNED_START_SEC, 300L, "UP-5M", "DOWN-5M", 90_000.0, 90_100.0))
                );
            }

            // 1. Verify CollectorParquetDatasetService.loadDailyOrderLatencyWindow loads successful BASELINE_TIME and filters category & timeframe cleanly
            DailyOrderLatencyData loaded = datasetService.loadDailyOrderLatencyWindow(
                    TEST_DATE, Timeframe.FIVE_MINUTES, cStartMs, cEndMs);
            assertThat(loaded.size()).isEqualTo(3);
            assertThat(loaded.tsMs()[0]).isEqualTo(cStartMs + 1_000L);
            assertThat(loaded.catCodes()[0]).isEqualTo(ReplayClobLatencyModel.CAT_BASELINE_TIME);
            assertThat(loaded.totalRttMs()[0]).isEqualTo(16);
            assertThat(loaded.tsMs()[1]).isEqualTo(cStartMs + 2_000L);
            assertThat(loaded.catCodes()[1]).isEqualTo(ReplayClobLatencyModel.CAT_MAKER_PLACE);
            assertThat(loaded.srcCodes()[1]).isEqualTo(ReplayClobLatencyModel.SRC_PROBE);
            assertThat(loaded.totalRttMs()[1]).isEqualTo(2_200);
            assertThat(loaded.wsExtraLagMs()[1]).isEqualTo(400);
            assertThat(loaded.outcomeFlags()[1]).isEqualTo(ReplayClobLatencyModel.OUTCOME_NORMAL);
            assertThat(loaded.tsMs()[2]).isEqualTo(cStartMs + 20_000L);
            assertThat(loaded.srcCodes()[2]).isEqualTo(ReplayClobLatencyModel.SRC_LIVE_ORDER);
            assertThat(loaded.totalRttMs()[2]).isEqualTo(4_040);
            assertThat(loaded.outcomeFlags()[2]).isEqualTo(ReplayClobLatencyModel.OUTCOME_TIMEOUT_500);

            PerformanceMetricsCalculator calc = new PerformanceMetricsCalculator();
            try (BacktestHistoryRepository history = new BacktestHistoryRepository(
                    tempDir.resolve("hist-replay.duckdb"), new ObjectMapper(), calc)) {

                // 2. REPLAY_WITH_HEURISTIC_FALLBACK: recorded 2,200ms probe trips breaker -> 0 orders submitted!
                AtomicInteger replayOrders = new AtomicInteger();
                TradingStrategy replayStrategy = createBreakerAwareStrategy(replayOrders);
                BacktestEngine engine = createEngine(datasetService, history, calc, replayStrategy);
                BacktestResult replayRes = engine.runBacktest(null, new BacktestRunRequest(
                        "Replay Run", replayStrategy.getName(), "BTCUSDT", "5m", TEST_DATE, TEST_DATE,
                        false, 10_000.0, 100L, null, 25L, 0L,
                        "REPLAY_WITH_HEURISTIC_FALLBACK", "EMPIRICAL", null,
                        0.0, 106L, 14L, 53L, null, false, false), BacktestProgressListener.NOOP);

                assertThat(replayOrders.get()).isZero();
                assertThat(replayRes.config().clobLatencyMode()).isEqualTo("REPLAY_WITH_HEURISTIC_FALLBACK");
                assertThat(replayRes.config().clobLatencyPreset()).isEqualTo("EMPIRICAL");

                // 3. STATIC mode on the exact same day: breaker never tripped -> submits order, distinct configHash!
                AtomicInteger staticOrders = new AtomicInteger();
                TradingStrategy staticStrategy = createBreakerAwareStrategy(staticOrders);
                BacktestEngine staticEngine = createEngine(datasetService, history, calc, staticStrategy);
                BacktestResult staticRes = staticEngine.runBacktest(null, new BacktestRunRequest(
                        "Static Run", staticStrategy.getName(), "BTCUSDT", "5m", TEST_DATE, TEST_DATE,
                        false, 10_000.0, 100L, null, 25L, 0L,
                        "STATIC", "EMPIRICAL", null,
                        0.0, 106L, 14L, 53L, null, false, false), BacktestProgressListener.NOOP);

                assertThat(staticOrders.get()).isEqualTo(1);
                assertThat(staticRes.runId()).isNotEqualTo(replayRes.runId());
                assertThat(staticRes.config().configHash()).isNotEqualTo(replayRes.config().configHash());

                // 4. HEURISTIC_ONLY (SEVERE preset) ignores recorded order_latency and gets its own distinct configHash
                AtomicInteger heuristicOrders = new AtomicInteger();
                TradingStrategy heuristicStrategy = createBreakerAwareStrategy(heuristicOrders);
                BacktestEngine heuristicEngine = createEngine(datasetService, history, calc, heuristicStrategy);
                BacktestResult heuristicRes = heuristicEngine.runBacktest(null, new BacktestRunRequest(
                        "Severe Heuristic Run", heuristicStrategy.getName(), "BTCUSDT", "5m", TEST_DATE, TEST_DATE,
                        false, 10_000.0, 100L, null, 25L, 0L,
                        "HEURISTIC_ONLY", "SEVERE", Map.of("seed", 99L),
                        0.0, 106L, 14L, 53L, null, false, false), BacktestProgressListener.NOOP);

                assertThat(heuristicRes.runId()).isNotEqualTo(replayRes.runId());
                assertThat(heuristicRes.runId()).isNotEqualTo(staticRes.runId());
                assertThat(heuristicRes.config().clobLatencyMode()).isEqualTo("HEURISTIC_ONLY");
                assertThat(heuristicRes.config().clobLatencyPreset()).isEqualTo("SEVERE");
                assertThat(heuristicRes.config().clobLatencyParams()).containsEntry("seed", 99L);
            }
        }
    }

    private static BacktestEngine createEngine(
            CollectorParquetDatasetService datasetService,
            BacktestHistoryRepository history,
            PerformanceMetricsCalculator calc,
            TradingStrategy strategy) {
        return new BacktestEngine(
                datasetService,
                new StrategyParameterService(new StrategyRegistry(Map.of(strategy.getName(), strategy))),
                calc,
                history,
                SpotTwapIndicatorConfig.defaults(),
                FastSpotMicroIndicatorConfig.defaults(),
                SpotVolatilityIndicatorConfig.defaults(),
                SpotFlowToxicityIndicatorConfig.defaults(),
                strategy.getName(),
                TEST_DATE,
                10_000.0,
                100L,
                0L,
                25L,
                0L,
                0.0,
                106L,
                14L,
                53L,
                0L
        );
    }

    private static TradingStrategy createBreakerAwareStrategy(AtomicInteger submittedCounter) {
        return new TradingStrategy() {
            private StrategyContext ctx;
            private boolean submitted;

            @Override
            public String getName() {
                return "BreakerAware5mProbe";
            }

            @Override
            public Timeframe getTimeframe() {
                return Timeframe.FIVE_MINUTES;
            }

            @Override
            public void init(StrategyContext context) {
                this.ctx = context;
            }

            @Override
            public void reset() {
                this.submitted = false;
            }

            @Override
            public void onOrderBookQuote(OrderBookQuote quote) {
                if (submitted || ctx == null) {
                    return;
                }
                if (ctx.isClobCongested(quote.timestampMs(), 650L, 600L, 300L, 15_000L)) {
                    return;
                }
                submitted = true;
                submittedCounter.incrementAndGet();
                ctx.getExecutionRouter().submitOrder(new OrderCommand(
                        "cid-probe-" + quote.timestampMs(),
                        "mkt-5m",
                        "BTC-UP",
                        Timeframe.FIVE_MINUTES,
                        "BUY",
                        BigDecimal.valueOf(0.50),
                        BigDecimal.valueOf(5.0),
                        OrderType.GTC_POST_ONLY
                ));
            }
            @Override
            public void onExecutionReport(ExecutionReport report) {
            }

            @Override
            public void onCandleResolution(TradeDirection actualOutcome) {
            }
        };
    }
}
