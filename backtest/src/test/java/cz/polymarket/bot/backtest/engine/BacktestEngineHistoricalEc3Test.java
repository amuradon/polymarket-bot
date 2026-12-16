package cz.polymarket.bot.backtest.engine;

import com.fasterxml.jackson.databind.ObjectMapper;
import cz.polymarket.bot.backtest.TypedClobParquetTestHelper;
import cz.polymarket.bot.backtest.TypedClobParquetTestHelper.ClobRow;
import cz.polymarket.bot.backtest.TypedClobParquetTestHelper.GammaMetadataRow;
import cz.polymarket.bot.backtest.data.BacktestProgressListener;
import cz.polymarket.bot.backtest.data.BacktestRunRequest;
import cz.polymarket.bot.backtest.service.BacktestHistoryRepository;
import cz.polymarket.bot.backtest.service.CollectorParquetDatasetService;
import cz.polymarket.bot.backtest.service.DuckDbSessionManager;
import cz.polymarket.bot.calculator.PerformanceMetricsCalculator;
import cz.polymarket.bot.domain.OrderBookQuote;
import cz.polymarket.bot.domain.Timeframe;
import cz.polymarket.bot.engine.SimulatedClobExecutionEngine.HistoricalMakerFillMode;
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
import cz.polymarket.bot.strategy.TradingStrategy;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

class BacktestEngineHistoricalEc3Test {

    private static final long CANDLE_START_SEC = 1_795_000_200L; // 2026-11-18T11:10:00Z -> align to 900s: 1794999600
    private static final long ALIGNED_START_SEC = (CANDLE_START_SEC / 900L) * 900L;
    private static final String TEST_DATE = "2026-11-18";

    @Test
    @DisplayName("Should fill maker orders from historical Parquet with NULL event_code=3 columns in both TRADE_CORRELATED_FIFO and CONSERVATIVE_LOWER_BOUND")
    void shouldFillHistoricalUntypedEc3ParquetInBothModes(@TempDir Path tempDir) throws Exception {
        try (DuckDbSessionManager duckDb = new DuckDbSessionManager("256MB", 1, "target/test-data/duckdb-hist-ec3")) {
            Path collectorDir = tempDir.resolve("collector_hist");
            CollectorParquetDatasetService datasetService =
                    new CollectorParquetDatasetService(collectorDir.toString(), duckDb);

            long cStartMs = ALIGNED_START_SEC * 1_000L;
            long cEndMs = (ALIGNED_START_SEC + 900L) * 1_000L;

            Path pmFile = datasetService.getPolymarketMarketFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, ALIGNED_START_SEC);
            Path twapFile = datasetService.getPolymarketCryptoTwap60sFile("BTCUSDT", TEST_DATE);
            Files.createDirectories(pmFile.getParent());
            Files.createDirectories(twapFile.getParent());

            try (Connection conn = duckDb.openSession();
                 Statement stmt = conn.createStatement()) {
                TypedClobParquetTestHelper.writeParquet(stmt, pmFile, List.of(
                        ClobRow.discovered(cStartMs - 5_000L, "UP-HIST", "DOWN-HIST"),
                        // Initial book: UP bid @ 0.48 (queue 20) & @ 0.47 (90), UP ask @ 0.52 (100)
                        ClobRow.bookLevel(cStartMs + 5_000L, cStartMs + 4_990L, 1, true, true, 4800, 20.0),
                        ClobRow.bookLevel(cStartMs + 5_000L, cStartMs + 4_990L, 1, true, true, 4700, 90.0),
                        ClobRow.bookLevel(cStartMs + 5_000L, cStartMs + 4_990L, 1, true, false, 5200, 100.0),
                        ClobRow.bookLevel(cStartMs + 5_000L, cStartMs + 4_990L, 1, false, true, 4800, 100.0),
                        ClobRow.bookLevel(cStartMs + 5_000L, cStartMs + 4_990L, 1, false, false, 5200, 20.0),
                        ClobRow.bookLevel(cStartMs + 5_000L, cStartMs + 4_990L, 1, false, false, 5300, 90.0),

                        // Uncorrelated maker cancel (no event_code=3): 4800 drops 20 -> 10
                        ClobRow.priceChange(cStartMs + 15_000L, cStartMs + 14_990L, 2, true, true, 4800, 10.0),
                        ClobRow.priceChange(cStartMs + 15_000L, cStartMs + 14_990L, 2, false, false, 5200, 10.0),

                        // Historical untyped event_code=3 (NULL tick/size/is_up!) paired with a 20-share sweep across
                        // 4800 (10 -> 0) and 4700 (90 -> 80) arriving 25ms before event_code=3 (median real lag!)
                        ClobRow.priceChange(cStartMs + 25_000L, cStartMs + 24_990L, 3, true, true, 4800, 0.0),
                        ClobRow.priceChange(cStartMs + 25_000L, cStartMs + 24_990L, 3, false, false, 5200, 0.0),
                        ClobRow.priceChange(cStartMs + 25_000L, cStartMs + 24_990L, 3, true, true, 4700, 80.0),
                        ClobRow.priceChange(cStartMs + 25_000L, cStartMs + 24_990L, 3, false, false, 5300, 80.0),
                        ClobRow.lastTrade(cStartMs + 25_025L, cStartMs + 25_015L, 4),

                        // Later at +40s, bestAsk strictly crosses below 0.48 to 0.47 (triggers CONSERVATIVE_LOWER_BOUND)
                        ClobRow.priceChange(cStartMs + 40_000L, cStartMs + 39_990L, 5, true, false, 4700, 50.0)
                ));

                String normTwap = twapFile.toAbsolutePath().toString().replace('\\', '/');
                stmt.execute("COPY (SELECT * FROM (VALUES " +
                        "(" + cStartMs + "::UBIGINT, 1::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 70000.0::DOUBLE, '70000.0'::VARCHAR, 60::INT, " + cStartMs + "::UBIGINT), " +
                        "(" + cEndMs + "::UBIGINT, 2::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 70120.0::DOUBLE, '70120.0'::VARCHAR, 60::INT, " + cEndMs + "::UBIGINT)" +
                        ") AS t(ts, seq, symbol, source, twap_price, full_accuracy_twap_price, window_seconds, twap_timestamp)) TO '" + normTwap + "' (FORMAT PARQUET)");

                TypedClobParquetTestHelper.ensureMinimalRequiredDayStreams(
                        stmt,
                        datasetService,
                        "BTCUSDT",
                        Timeframe.FIFTEEN_MINUTES,
                        TEST_DATE,
                        (ALIGNED_START_SEC - 7_200L) * 1_000L,
                        70_000.0,
                        List.of(GammaMetadataRow.of("BTCUSDT", ALIGNED_START_SEC, 900L, "UP-HIST", "DOWN-HIST", 70_000.0, 70_120.0))
                );
            }

            List<ExecutionReport> fifoFillReports = new ArrayList<>();
            TradingStrategy probeStrategy = createSingleClipMakerStrategy(fifoFillReports);
            PerformanceMetricsCalculator calc = new PerformanceMetricsCalculator();

            // 1. Default TRADE_CORRELATED_FIFO fills at ~+25.004s (reportTs = +25.024s with 40ms maker latency -> 20ms return)
            try (BacktestHistoryRepository history1 = new BacktestHistoryRepository(
                    tempDir.resolve("hist1.duckdb"), new ObjectMapper(), calc)) {
                BacktestEngine engineFifo = new BacktestEngine(
                        datasetService,
                        new StrategyParameterService(new StrategyRegistry(Map.of(probeStrategy.getName(), probeStrategy))),
                        calc,
                        history1,
                        SpotTwapIndicatorConfig.defaults(),
                        FastSpotMicroIndicatorConfig.defaults(),
                        SpotVolatilityIndicatorConfig.defaults(),
                        SpotFlowToxicityIndicatorConfig.defaults(),
                        probeStrategy.getName(),
                        TEST_DATE,
                        1_000.0,
                        15L,
                        190L,
                        0L,
                        10L,
                        0L,
                        0.0,
                        100L,
                        50L,
                        50L,
                        0L
                );
                BacktestResult resFifo = engineFifo.runBacktest(null, new BacktestRunRequest(
                        "FIFO Run", probeStrategy.getName(), "BTCUSDT", null, TEST_DATE, TEST_DATE,
                        false, 1_000.0, 15L, 190L, null, 10L, 0L, null, null, null, 0.0, 100L, 50L, 50L, null, true, true),
                        BacktestProgressListener.NOOP);

                assertThat(resFifo.trades()).hasSize(1);
                assertThat(resFifo.trades().getFirst().shares()).isCloseTo(5.0, within(1e-6));
                ExecutionReport filled = fifoFillReports.stream()
                        .filter(r -> "FILLED".equals(r.status()))
                        .findFirst().orElseThrow();
                assertThat(filled.timestampMs()).isBetween(cStartMs + 25_000L, cStartMs + 26_000L);

                // 2. CONSERVATIVE_LOWER_BOUND in the SAME DuckDB history file with forceNewRun=false must NOT collide on configHash!
                List<ExecutionReport> lbFillReports = new ArrayList<>();
                TradingStrategy lbStrategy = createSingleClipMakerStrategy(lbFillReports);
                BacktestEngine engineLb = new BacktestEngine(
                        datasetService,
                        new StrategyParameterService(new StrategyRegistry(Map.of(lbStrategy.getName(), lbStrategy))),
                        calc,
                        history1,
                        SpotTwapIndicatorConfig.defaults(),
                        FastSpotMicroIndicatorConfig.defaults(),
                        SpotVolatilityIndicatorConfig.defaults(),
                        SpotFlowToxicityIndicatorConfig.defaults(),
                        lbStrategy.getName(),
                        TEST_DATE,
                        1_000.0,
                        15L,
                        190L,
                        0L,
                        10L,
                        0L,
                        0.0,
                        100L,
                        50L,
                        50L,
                        0L
                );
                engineLb.setDefaultHistoricalMakerFillMode(HistoricalMakerFillMode.CONSERVATIVE_LOWER_BOUND);
                BacktestResult resLb = engineLb.runBacktest(null, new BacktestRunRequest(
                        "LB Run", lbStrategy.getName(), "BTCUSDT", null, TEST_DATE, TEST_DATE,
                        false, 1_000.0, 15L, 190L, null, 10L, 0L, null, null, null, 0.0, 100L, 50L, 50L, null, false, false),
                        BacktestProgressListener.NOOP);

                assertThat(resLb.runId()).isNotEqualTo(resFifo.runId());
                assertThat(resLb.config().configHash()).isNotEqualTo(resFifo.config().configHash());
                assertThat(resLb.trades()).hasSize(1);
                ExecutionReport lbFilled = lbFillReports.stream()
                        .filter(r -> "FILLED".equals(r.status()))
                        .findFirst().orElseThrow();
                assertThat(lbFilled.timestampMs()).isBetween(cStartMs + 40_000L, cStartMs + 41_000L);
            }
        }
    }

    private static TradingStrategy createSingleClipMakerStrategy(List<ExecutionReport> sink) {
        return new TradingStrategy() {
            private StrategyContext ctx;
            private boolean submitted;

            @Override
            public String getName() {
                return "HistoricalEc3MakerProbe";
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
                if (!submitted && !Double.isNaN(quote.bestBidUp())) {
                    submitted = true;
                    ctx.getExecutionRouter().submitOrder(new OrderCommand(
                            "hist-mk-1", "mkt-hist", "UP-HIST", Timeframe.FIFTEEN_MINUTES,
                            "BUY", new BigDecimal("0.480"), new BigDecimal("5"), OrderType.GTC_POST_ONLY
                    ));
                }
            }

            @Override
            public void onExecutionReport(ExecutionReport report) {
                sink.add(report);
            }
        };
    }
}
