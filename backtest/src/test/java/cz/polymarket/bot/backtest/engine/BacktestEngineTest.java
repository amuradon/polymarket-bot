package cz.polymarket.bot.backtest.engine;

import com.fasterxml.jackson.databind.ObjectMapper;
import cz.polymarket.bot.backtest.TypedClobParquetTestHelper;
import cz.polymarket.bot.backtest.TypedClobParquetTestHelper.ClobRow;
import cz.polymarket.bot.backtest.TypedClobParquetTestHelper.GammaMetadataRow;
import cz.polymarket.bot.backtest.data.BacktestProgressListener;
import cz.polymarket.bot.backtest.data.BacktestRunRequest;
import cz.polymarket.bot.backtest.data.MarketEquityPoint;
import cz.polymarket.bot.backtest.service.BacktestHistoryRepository;
import cz.polymarket.bot.backtest.service.CollectorParquetDatasetService;
import cz.polymarket.bot.backtest.service.DuckDbSessionManager;
import cz.polymarket.bot.strategy.StrategyParameterService;
import cz.polymarket.bot.calculator.PerformanceMetricsCalculator;
import cz.polymarket.bot.domain.OrderBookQuote;
import cz.polymarket.bot.domain.Timeframe;
import cz.polymarket.bot.domain.TradeRecord;
import cz.polymarket.bot.engine.CoreTradingEngine;
import cz.polymarket.bot.engine.SimulatedClobExecutionEngine;
import cz.polymarket.bot.indicators.FastSpotMicroIndicator;
import cz.polymarket.bot.indicators.FastSpotMicroIndicatorConfig;
import cz.polymarket.bot.indicators.FastSpotMicroListener;
import cz.polymarket.bot.indicators.SpotFlowToxicityIndicatorConfig;
import cz.polymarket.bot.indicators.SpotFlowToxicityListener;
import cz.polymarket.bot.indicators.SpotTwapIndicator;
import cz.polymarket.bot.indicators.SpotTwapIndicatorConfig;
import cz.polymarket.bot.indicators.SpotTwapListener;
import cz.polymarket.bot.indicators.SpotVolatilityIndicatorConfig;
import cz.polymarket.bot.indicators.SpotVolatilityIndicatorListener;
import cz.polymarket.bot.orderbook.PolymarketOrderBook;
import cz.polymarket.bot.strategy.ExecutionReport;
import cz.polymarket.bot.strategy.OrderCommand;
import cz.polymarket.bot.strategy.OrderType;
import cz.polymarket.bot.strategy.AlmachMakerStrategy;
import cz.polymarket.bot.strategy.AlmachMakerStrategyConfig;
import cz.polymarket.bot.strategy.StrategyContext;
import cz.polymarket.bot.strategy.StrategyRegistry;
import cz.polymarket.bot.strategy.TradeDirection;
import cz.polymarket.bot.strategy.TradingStrategy;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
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
import java.util.PriorityQueue;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

class BacktestEngineTest {

    private DuckDbSessionManager duckDbSessionManager;
    private CollectorParquetDatasetService datasetService;
    private BacktestHistoryRepository historyRepository;
    private BacktestEngine backtestEngine;
    private final AtomicInteger polymarketCryptoPriceCount = new AtomicInteger();
    private final AtomicInteger polymarketTwap60sCount = new AtomicInteger();

    private static final long BASE_START = 1785542400L; // 2026-08-01 00:00:00 UTC

    @BeforeEach
    void setUp(@TempDir Path tempDir) throws Exception {
        duckDbSessionManager = new DuckDbSessionManager("256MB", 1, "target/test-data/duckdb-tmp");
        Path collectorDir = tempDir.resolve("collector");
        datasetService = new CollectorParquetDatasetService(collectorDir.toString(), duckDbSessionManager);

        long c1Start = BASE_START;
        long c2Start = BASE_START + 900L;
        long c3Start = BASE_START + 1800L;

        Path pmFile1 = datasetService.getPolymarketMarketFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, c1Start);
        Path pmFile2 = datasetService.getPolymarketMarketFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, c2Start);
        Path pmFile3 = datasetService.getPolymarketMarketFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, c3Start);
        Path cryptoPriceFile = datasetService.getPolymarketCryptoPriceFile("BTCUSDT", "2026-08-01");
        Path twap60sFile = datasetService.getPolymarketCryptoTwap60sFile("BTCUSDT", "2026-08-01");
        Path spotFile = datasetService.getBinanceSpotAggTradesFile("BTCUSDT", "2026-08-01");

        Files.createDirectories(pmFile1.getParent());
        Files.createDirectories(cryptoPriceFile.getParent());
        Files.createDirectories(twap60sFile.getParent());
        Files.createDirectories(spotFile.getParent());

        try (Connection conn = duckDbSessionManager.openSession();
             Statement stmt = conn.createStatement()) {

            String normTwap = twap60sFile.toAbsolutePath().toString().replace('\\', '/');
            stmt.execute("COPY (SELECT * FROM (VALUES " +
                    "(" + (c1Start * 1000L) + "::UBIGINT, 1::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60000.0::DOUBLE, '60000.0'::VARCHAR, 60::INT, " + (c1Start * 1000L) + "::UBIGINT), " +
                    "(" + (c2Start * 1000L) + "::UBIGINT, 2::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60000.0::DOUBLE, '60000.0'::VARCHAR, 60::INT, " + (c2Start * 1000L) + "::UBIGINT), " +
                    "(" + (c3Start * 1000L) + "::UBIGINT, 3::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60150.0::DOUBLE, '60150.0'::VARCHAR, 60::INT, " + (c3Start * 1000L) + "::UBIGINT), " +
                    "(" + ((c3Start + 900L) * 1000L) + "::UBIGINT, 4::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 59850.0::DOUBLE, '59850.0'::VARCHAR, 60::INT, " + ((c3Start + 900L) * 1000L) + "::UBIGINT)" +
                    ") AS t(ts, seq, symbol, source, twap_price, full_accuracy_twap_price, window_seconds, twap_timestamp)) TO '" + normTwap + "' (FORMAT PARQUET)");

            String normCrypto = cryptoPriceFile.toAbsolutePath().toString().replace('\\', '/');
            stmt.execute("COPY (SELECT * FROM (VALUES " +
                    "(" + ((c1Start + 60L) * 1000L) + "::UBIGINT, 1::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60000.0::DOUBLE, '60000.0'::VARCHAR, " + ((c1Start + 60L) * 1000L - 5L) + "::UBIGINT), " +
                    "(" + ((c2Start + 60L) * 1000L) + "::UBIGINT, 2::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60150.0::DOUBLE, '60150.0'::VARCHAR, " + ((c2Start + 60L) * 1000L - 5L) + "::UBIGINT), " +
                    "(" + ((c3Start + 60L) * 1000L) + "::UBIGINT, 3::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 59850.0::DOUBLE, '59850.0'::VARCHAR, " + ((c3Start + 60L) * 1000L - 5L) + "::UBIGINT)" +
                    ") AS t(ts, seq, symbol, source, price, full_accuracy_price, price_timestamp)) TO '" + normCrypto + "' (FORMAT PARQUET)");

            String normSpot = spotFile.toAbsolutePath().toString().replace('\\', '/');
            stmt.execute("COPY (SELECT * FROM (VALUES " +
                    "(NULL::UBIGINT, 1::BIGINT, 'BTCUSDT'::VARCHAR, 60000.0::DOUBLE, 5.0::DOUBLE, 1::BIGINT, 1::BIGINT, " + (c1Start * 1000L + 100L) + "::UBIGINT, false::BOOLEAN, true::BOOLEAN), " +
                    "(NULL::UBIGINT, 2::BIGINT, 'BTCUSDT'::VARCHAR, 60000.0::DOUBLE, 5.0::DOUBLE, 2::BIGINT, 2::BIGINT, " + ((c1Start + 60L) * 1000L) + "::UBIGINT, true::BOOLEAN, true::BOOLEAN), " +
                    "(NULL::UBIGINT, 3::BIGINT, 'BTCUSDT'::VARCHAR, 60000.0::DOUBLE, 5.0::DOUBLE, 3::BIGINT, 3::BIGINT, " + (c2Start * 1000L + 100L) + "::UBIGINT, false::BOOLEAN, true::BOOLEAN), " +
                    "(NULL::UBIGINT, 4::BIGINT, 'BTCUSDT'::VARCHAR, 60150.0::DOUBLE, 15.0::DOUBLE, 4::BIGINT, 4::BIGINT, " + ((c2Start + 60L) * 1000L) + "::UBIGINT, false::BOOLEAN, true::BOOLEAN), " +
                    "(NULL::UBIGINT, 5::BIGINT, 'BTCUSDT'::VARCHAR, 60000.0::DOUBLE, 5.0::DOUBLE, 5::BIGINT, 5::BIGINT, " + (c3Start * 1000L + 100L) + "::UBIGINT, true::BOOLEAN, true::BOOLEAN), " +
                    "(NULL::UBIGINT, 6::BIGINT, 'BTCUSDT'::VARCHAR, 59850.0::DOUBLE, 20.0::DOUBLE, 6::BIGINT, 6::BIGINT, " + ((c3Start + 60L) * 1000L) + "::UBIGINT, true::BOOLEAN, true::BOOLEAN)" +
                    ") AS t(event_time, aggregate_trade_id, symbol, price, quantity, first_trade_id, last_trade_id, trade_time, is_buyer_maker, is_best_match)) TO '" + normSpot + "' (FORMAT PARQUET)");

            TypedClobParquetTestHelper.writeParquet(stmt, pmFile1, List.of(
                    ClobRow.discovered(c1Start * 1000L - 5000L, "101", "102"),
                    ClobRow.bookLevel((c1Start + 60L) * 1000L + 10L, (c1Start + 60L) * 1000L, 4, true, true, 4900, 300.0),
                    ClobRow.bookLevel((c1Start + 60L) * 1000L + 10L, (c1Start + 60L) * 1000L, 4, true, false, 5000, 300.0)
            ));

            TypedClobParquetTestHelper.writeParquet(stmt, pmFile2, List.of(
                    ClobRow.discovered(c2Start * 1000L - 5000L, "201", "202"),
                    ClobRow.bookLevel((c2Start + 60L) * 1000L + 10L, (c2Start + 60L) * 1000L, 4, true, true, 5000, 300.0),
                    ClobRow.bookLevel((c2Start + 60L) * 1000L + 10L, (c2Start + 60L) * 1000L, 4, true, false, 5200, 300.0)
            ));

            TypedClobParquetTestHelper.writeParquet(stmt, pmFile3, List.of(
                    ClobRow.discovered(c3Start * 1000L - 5000L, "301", "302"),
                    ClobRow.bookLevel((c3Start + 60L) * 1000L + 10L, (c3Start + 60L) * 1000L, 4, true, true, 5000, 300.0),
                    ClobRow.bookLevel((c3Start + 60L) * 1000L + 10L, (c3Start + 60L) * 1000L, 4, true, false, 5200, 300.0)
            ));

            TypedClobParquetTestHelper.ensureMinimalRequiredDayStreams(
                    stmt,
                    datasetService,
                    "BTCUSDT",
                    Timeframe.FIFTEEN_MINUTES,
                    "2026-08-01",
                    (c1Start - 7_200L) * 1_000L,
                    60_000.0,
                    List.of(
                            GammaMetadataRow.of("BTCUSDT", c1Start, 900L, "101", "102", 60_000.0, 60_000.0),
                            GammaMetadataRow.of("BTCUSDT", c2Start, 900L, "201", "202", 60_000.0, 60_150.0),
                            GammaMetadataRow.of("BTCUSDT", c3Start, 900L, "301", "302", 60_150.0, 59_850.0)
                    )
            );
        }

        PerformanceMetricsCalculator metricsCalculator = new PerformanceMetricsCalculator();
        historyRepository = new BacktestHistoryRepository(
                tempDir.resolve("history.duckdb"), new ObjectMapper(), metricsCalculator);

        class PolymarketOnlyBatchStrategy implements TradingStrategy {
            private StrategyContext ctx;
            private boolean orderedInCandle = false;
            private int seq = 0;

            @Override
            public String getName() {
                return "PolymarketOnlyStrategy";
            }

            @Override
            public TradingStrategy createInstance() {
                return new PolymarketOnlyBatchStrategy();
            }

            @Override
            public void init(StrategyContext context) {
                this.ctx = context;
            }

            @Override
            public void reset() {
                this.orderedInCandle = false;
                this.seq = 0;
            }

            @Override
            public void onPolymarketCryptoPrice(long timestampMs, String symbol, String source, double price, long priceTimestampMs) {
                polymarketCryptoPriceCount.incrementAndGet();
            }

            @Override
            public void onPolymarketCryptoTwap60s(long timestampMs, String symbol, String source, double twapPrice, int windowSeconds, long twapTimestampMs) {
                polymarketTwap60sCount.incrementAndGet();
            }

            @Override
            public void onOrderBookQuote(OrderBookQuote quote) {
                if (!orderedInCandle && !Double.isNaN(quote.bestAskUp())) {
                    orderedInCandle = true;
                    ctx.getExecutionRouter().submitOrder(new OrderCommand(
                            "pm-only-" + (++seq), "mkt", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                            "BUY", BigDecimal.valueOf(quote.bestAskUp()), BigDecimal.valueOf(25.0), OrderType.FAK
                    ));
                    ctx.getExecutionRouter().submitOrder(new OrderCommand(
                            "pm-only-" + (++seq), "mkt", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                            "BUY", BigDecimal.valueOf(quote.bestAskUp()), BigDecimal.valueOf(25.0), OrderType.FAK
                    ));
                }
            }

            @Override
            public void onCandleResolution(TradeDirection actualOutcome) {
                orderedInCandle = false;
            }

            @Override
            public void onExecutionReport(ExecutionReport report) {
            }
        }

        TradingStrategy polymarketOnlyStrategy = new PolymarketOnlyBatchStrategy();
        AlmachMakerStrategy almachStrategy = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());

        StrategyRegistry strategyRegistry = new StrategyRegistry(Map.of(
                polymarketOnlyStrategy.getName(), polymarketOnlyStrategy,
                almachStrategy.getName(), almachStrategy
        ));

        backtestEngine = new BacktestEngine(
                datasetService,
                new StrategyParameterService(strategyRegistry),
                metricsCalculator,
                historyRepository,
                SpotTwapIndicatorConfig.defaults(),
                FastSpotMicroIndicatorConfig.defaults(),
                SpotVolatilityIndicatorConfig.defaults(),
                SpotFlowToxicityIndicatorConfig.defaults(),
                "AlmachMakerStrategy",
                "2026-08-01",
                10000.0,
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

    @AfterEach
    void tearDown() {
        if (historyRepository != null) {
            historyRepository.close();
        }
        if (duckDbSessionManager != null) {
            duckDbSessionManager.close();
        }
    }

    @Test
    @DisplayName("Should run backtest over collector Parquet archives, record per-market equity points, and persist to DuckDB")
    void shouldRunBacktestOverCollectorParquetArchives() {
        BacktestRunRequest req = new BacktestRunRequest(
                "PM Only 330ms", "PolymarketOnlyStrategy", "BTCUSDT", null,
                "2026-08-01", "2026-08-01", false, 10000.0, 300L, null, null, null, null, null, null, null, null, null, null, null, false, false);
        BacktestResult result = backtestEngine.runBacktest(null, req, BacktestProgressListener.NOOP);

        assertThat(result).isNotNull();
        assertThat(result.strategyName()).isEqualTo("PolymarketOnlyStrategy");
        assertThat(result.totalMarkets()).isEqualTo(3);
        assertThat(result.marketPoints()).hasSize(3);
        assertThat(result.marketPoints()).extracting(MarketEquityPoint::evaluated).containsOnly(true);

        assertThat(result.trades()).isNotEmpty();
        assertThat(result.metrics().totalFills()).isEqualTo(result.trades().size());
        assertThat(result.metrics().tradedCandles()).isEqualTo(3);
        assertThat(result.executionMetrics()).isNotNull();
        assertThat(result.executionMetrics().ordersSubmitted()).isGreaterThanOrEqualTo(result.executionMetrics().ordersFilled());
        assertThat(result.metrics().totalNetPnl()).isGreaterThan(0.0);
        assertThat(historyRepository.getRun(result.runId())).isPresent();
    }

    @Test
    @DisplayName("Should execute Polymarket-only strategy across multiple markets without inter-candle reset")
    void shouldExecutePolymarketOnlyBatchStrategy() {
        polymarketCryptoPriceCount.set(0);
        polymarketTwap60sCount.set(0);

        BacktestRunRequest req = new BacktestRunRequest(
                null, "PolymarketOnlyStrategy", "BTCUSDT", null,
                "2026-08-01", "2026-08-01", false, 10000.0, 100L, null, null, null, null, null, null, null, null, null, null, null, false, false);
        BacktestResult result = backtestEngine.runBacktest(null, req, BacktestProgressListener.NOOP);

        assertThat(result).isNotNull();
        assertThat(result.totalMarkets()).isEqualTo(3);
        assertThat(result.trades()).hasSize(6);
        assertThat(polymarketCryptoPriceCount.get()).isEqualTo(3);
        // 3 authoritative Gamma-API boundary locks (one per CANDLE_START) + 3 PolyBolt TWAP stream updates
        assertThat(polymarketTwap60sCount.get()).isEqualTo(6);
    }

    @Test
    @DisplayName("Zero-Discrepancy: Bounded 76s CLOB lookback window must produce 100% identical trades and PnL as full 15m CLOB replay")
    void shouldProduceZeroDiscrepancyBetweenBoundedClobWindowAndFullCandleReplay(@TempDir Path tempDir) throws Exception {
        try (DuckDbSessionManager localDuckDb = new DuckDbSessionManager("256MB", 1, "target/test-data/duckdb-tmp")) {
            Path collectorDir = tempDir.resolve("collector_equivalence");
            CollectorParquetDatasetService localDataset = new CollectorParquetDatasetService(collectorDir.toString(), localDuckDb);

            long c1Start = BASE_START;
            Path pmFile1 = localDataset.getPolymarketMarketFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, c1Start);
            Path cryptoPriceFile = localDataset.getPolymarketCryptoPriceFile("BTCUSDT", "2026-08-01");
            Path twap60sFile = localDataset.getPolymarketCryptoTwap60sFile("BTCUSDT", "2026-08-01");

            Files.createDirectories(pmFile1.getParent());
            Files.createDirectories(cryptoPriceFile.getParent());
            Files.createDirectories(twap60sFile.getParent());

            try (Connection conn = localDuckDb.openSession();
                 Statement stmt = conn.createStatement()) {

                String normTwap = twap60sFile.toAbsolutePath().toString().replace('\\', '/');
                stmt.execute("COPY (SELECT * FROM (VALUES " +
                        "(" + (c1Start * 1000L - 300L) + "::UBIGINT, 1::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60000.0::DOUBLE, '60000.0'::VARCHAR, 60::INT, " + (c1Start * 1000L - 300L) + "::UBIGINT), " +
                        "(" + ((c1Start + 900L) * 1000L) + "::UBIGINT, 2::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60060.0::DOUBLE, '60060.0'::VARCHAR, 60::INT, " + ((c1Start + 900L) * 1000L) + "::UBIGINT)" +
                        ") AS t(ts, seq, symbol, source, twap_price, full_accuracy_twap_price, window_seconds, twap_timestamp)) TO '" + normTwap + "' (FORMAT PARQUET)");

                String normCrypto = cryptoPriceFile.toAbsolutePath().toString().replace('\\', '/');
                StringBuilder cryptoValues = new StringBuilder();
                int seq = 0;
                for (int sec = 0; sec <= 895; sec += (sec < 780 ? 5 : 1)) {
                    if (seq > 0) {
                        cryptoValues.append(", ");
                    }
                    seq++;
                    long tsMs = (c1Start + sec) * 1000L;
                    double price = sec < 820 ? 60005.0 + (sec % 3) : 60060.0 + (sec % 2 == 0 ? 1.0 : -1.0);
                    cryptoValues.append("(")
                            .append(tsMs).append("::UBIGINT, ")
                            .append(seq).append("::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, ")
                            .append(price).append("::DOUBLE, '").append(price).append("'::VARCHAR, ")
                            .append(tsMs).append("::UBIGINT)");
                }
                stmt.execute("COPY (SELECT * FROM (VALUES " + cryptoValues +
                        ") AS t(ts, seq, symbol, source, price, full_accuracy_price, price_timestamp)) TO '" + normCrypto + "' (FORMAT PARQUET)");

                List<ClobRow> clobRows = new ArrayList<>();
                clobRows.add(ClobRow.discovered(c1Start * 1000L - 5000L, "101", "102"));
                int frameId = 4;
                for (int sec = 0; sec <= 885; sec += 3) {
                    long ts = (c1Start + sec) * 1000L;
                    long srvTs = ts - (11L + (sec % 7));
                    if (sec % 30 == 0 || sec == 816) {
                        clobRows.add(ClobRow.bookLevel(ts, srvTs, frameId, true, true, 5200, 250.0));
                        clobRows.add(ClobRow.bookLevel(ts, srvTs, frameId, true, false, 5400, 250.0));
                        frameId += 4;
                        clobRows.add(ClobRow.bookLevel(ts + 5L, srvTs + 5L, frameId, false, true, 4600, 250.0));
                        clobRows.add(ClobRow.bookLevel(ts + 5L, srvTs + 5L, frameId, false, false, 4800, 250.0));
                        frameId += 4;
                    } else {
                        int askTick = sec >= 820 ? 5500 : 5400 + (sec % 20);
                        clobRows.add(ClobRow.priceChange(ts, srvTs, frameId, true, false, askTick, 320.0));
                        clobRows.add(ClobRow.priceChange(ts, srvTs, frameId, false, true, 10_000 - askTick, 320.0));
                        frameId += 4;
                    }
                }
                TypedClobParquetTestHelper.writeParquet(stmt, pmFile1, clobRows, 25);

                TypedClobParquetTestHelper.ensureMinimalRequiredDayStreams(
                        stmt,
                        localDataset,
                        "BTCUSDT",
                        Timeframe.FIFTEEN_MINUTES,
                        "2026-08-01",
                        (c1Start - 7_200L) * 1_000L,
                        60_000.0,
                        List.of(GammaMetadataRow.of("BTCUSDT", c1Start, 900L, "101", "102", 60_000.0, 60_050.0))
                );
            }

            class FinalMinuteWindowStrategy implements TradingStrategy {
                private final String name;
                private final long lookbackMs;
                private StrategyContext ctx;
                private double targetPrice;
                private double lastOraclePrice;
                private boolean traded;
                private int orderSeq;

                FinalMinuteWindowStrategy(String name, long lookbackMs) {
                    this.name = name;
                    this.lookbackMs = lookbackMs;
                }

                @Override
                public String getName() {
                    return name;
                }

                @Override
                public long getRequiredClobLookbackMs() {
                    return lookbackMs;
                }

                @Override
                public void init(StrategyContext context) {
                    this.ctx = context;
                }

                @Override
                public void onPolymarketCryptoTwap60s(long tsMs, String symbol, String source,
                                                       double twap60s, int sampleCount, long windowEndMs) {
                    if (windowEndMs % 900_000L == 0L) {
                        this.targetPrice = twap60s;
                        this.traded = false;
                    }
                }

                @Override
                public void onPolymarketCryptoPrice(long tsMs, String symbol, String source,
                                                    double price, long priceTimestampMs) {
                    this.lastOraclePrice = price;
                }

                @Override
                public void onOrderBookQuote(OrderBookQuote quote) {
                    long candleEndMs = ((quote.timestampMs() / 900_000L) + 1L) * 900_000L;
                    long tauMs = candleEndMs - quote.timestampMs();
                    if (!traded && targetPrice > 0.0 && lastOraclePrice > targetPrice + 10.0
                            && tauMs <= 60_000L && tauMs >= 5_000L
                            && quote.bestAskUp() > 0.0 && quote.bestAskUp() < 0.90) {
                        traded = true;
                        ctx.getExecutionRouter().submitOrder(new OrderCommand(
                                name + "-" + (++orderSeq), "BTC-15m", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                                "BUY", BigDecimal.valueOf(quote.bestAskUp()), BigDecimal.valueOf(15.0), OrderType.FAK));
                    }
                }

                @Override
                public void onExecutionReport(ExecutionReport report) {}

                @Override
                public TradingStrategy createInstance() {
                    return new FinalMinuteWindowStrategy(name, lookbackMs);
                }
            }

            TradingStrategy windowedStrategy = new FinalMinuteWindowStrategy("BoundedWindowStrategy", 76_000L);
            TradingStrategy fullReplayStrategy = new FinalMinuteWindowStrategy("FullReplayStrategy", Long.MAX_VALUE);

            StrategyRegistry registry = new StrategyRegistry(Map.of(
                    windowedStrategy.getName(), windowedStrategy,
                    fullReplayStrategy.getName(), fullReplayStrategy
            ));
            PerformanceMetricsCalculator eqCalc = new PerformanceMetricsCalculator();
            try (BacktestHistoryRepository eqHistory = new BacktestHistoryRepository(
                    tempDir.resolve("history_eq.duckdb"), new ObjectMapper(), eqCalc)) {
                BacktestEngine engine = new BacktestEngine(
                        localDataset,
                        new StrategyParameterService(registry),
                        eqCalc,
                        eqHistory,
                        SpotTwapIndicatorConfig.defaults(),
                        FastSpotMicroIndicatorConfig.defaults(),
                        SpotVolatilityIndicatorConfig.defaults(),
                        SpotFlowToxicityIndicatorConfig.defaults(),
                        windowedStrategy.getName(),
                        "2026-08-01",
                        10000.0,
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

                BacktestResult windowedRes = engine.runBacktest(null, new BacktestRunRequest(
                        null, windowedStrategy.getName(), "BTCUSDT", null, "2026-08-01", "2026-08-01",
                        false, 10000.0, 100L, null, null, null, null, null, null, null, null, null, null, null, false, false), BacktestProgressListener.NOOP);
                BacktestResult fullRes = engine.runBacktest(null, new BacktestRunRequest(
                        null, fullReplayStrategy.getName(), "BTCUSDT", null, "2026-08-01", "2026-08-01",
                        false, 10000.0, 100L, null, null, null, null, null, null, null, null, null, null, null, false, false), BacktestProgressListener.NOOP);

                assertThat(windowedRes.trades()).isNotEmpty();
                assertThat(windowedRes.trades()).hasSameSizeAs(fullRes.trades());
                for (int i = 0; i < windowedRes.trades().size(); i++) {
                    assertThat(windowedRes.trades().get(i)).isEqualTo(fullRes.trades().get(i));
                }
                assertThat(windowedRes.metrics()).isEqualTo(fullRes.metrics());
            }
        }
    }

    @Test
    @DisplayName("Should warm up SpotTwap & FastSpotMicro over 15m pre-run window and preserve cross-candle strategy state without reset()")
    void shouldWarmUpSpotIndicatorsAndPreserveCrossCandleStrategyState(@TempDir Path tempDir) throws Exception {
        try (DuckDbSessionManager localDuckDb = new DuckDbSessionManager("256MB", 1, "target/test-data/duckdb-tmp")) {
            Path collectorDir = tempDir.resolve("collector_warmup");
            CollectorParquetDatasetService localDataset = new CollectorParquetDatasetService(collectorDir.toString(), localDuckDb);

            long c1Start = BASE_START;          // 2026-08-01 00:00:00 UTC
            long c2Start = BASE_START + 900L;   // 2026-08-01 00:15:00 UTC
            String prevDate = "2026-07-31";
            String curDate = "2026-08-01";

            Path pmFile1 = localDataset.getPolymarketMarketFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, c1Start);
            Path pmFile2 = localDataset.getPolymarketMarketFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, c2Start);
            Path twapFile = localDataset.getPolymarketCryptoTwap60sFile("BTCUSDT", curDate);
            Path prevCbFile = localDataset.getCoinbaseSpotTradesFile("BTCUSDT", prevDate);
            Path curCbFile = localDataset.getCoinbaseSpotTradesFile("BTCUSDT", curDate);
            Path curKrFile = localDataset.getKrakenSpotTradesFile("BTCUSDT", curDate);
            Path curBnFile = localDataset.getBinanceSpotAggTradesFile("BTCUSDT", curDate);

            Files.createDirectories(pmFile1.getParent());
            Files.createDirectories(twapFile.getParent());
            Files.createDirectories(prevCbFile.getParent());
            Files.createDirectories(curKrFile.getParent());
            Files.createDirectories(curBnFile.getParent());

            try (Connection conn = localDuckDb.openSession();
                 Statement stmt = conn.createStatement()) {
                // Previous day (2026-07-31 23:55:00 UTC) warm-up trade within the 15-minute pre-run window
                String normPrevCb = prevCbFile.toAbsolutePath().toString().replace('\\', '/');
                stmt.execute("COPY (SELECT * FROM (VALUES " +
                        "(" + (c1Start * 1000L - 300_000L) + "::UBIGINT, 'BTC-USD'::VARCHAR, 1::BIGINT, 'sell'::VARCHAR, 59980.0::DOUBLE, 1.5::DOUBLE, '2026-07-31T23:55:00Z'::VARCHAR)" +
                        ") AS t(trade_timestamp, symbol, trade_id, side, price, qty, timestamp)) TO '" + normPrevCb + "' (FORMAT PARQUET)");

                String normCurCb = curCbFile.toAbsolutePath().toString().replace('\\', '/');
                stmt.execute("COPY (SELECT * FROM (VALUES " +
                        "(" + (c1Start * 1000L + 500L) + "::UBIGINT, 'BTC-USD'::VARCHAR, 2::BIGINT, 'sell'::VARCHAR, 60050.0::DOUBLE, 2.0::DOUBLE, '2026-08-01T00:00:00.500Z'::VARCHAR)" +
                        ") AS t(trade_timestamp, symbol, trade_id, side, price, qty, timestamp)) TO '" + normCurCb + "' (FORMAT PARQUET)");

                String normCurKr = curKrFile.toAbsolutePath().toString().replace('\\', '/');
                stmt.execute("COPY (SELECT * FROM (VALUES " +
                        "(" + (c1Start * 1000L + 500L) + "::UBIGINT, 'BTC/USD'::VARCHAR, 1::BIGINT, 'buy'::VARCHAR, 'market'::VARCHAR, 60060.0::DOUBLE, 1.5::DOUBLE, '2026-08-01T00:00:00.500Z'::VARCHAR)" +
                        ") AS t(trade_timestamp, symbol, trade_id, side, ord_type, price, qty, timestamp)) TO '" + normCurKr + "' (FORMAT PARQUET)");

                String normCurBn = curBnFile.toAbsolutePath().toString().replace('\\', '/');
                stmt.execute("COPY (SELECT * FROM (VALUES " +
                        "(NULL::UBIGINT, 1::BIGINT, 'BTCUSDT'::VARCHAR, 60040.0::DOUBLE, 2.5::DOUBLE, 1::BIGINT, 1::BIGINT, " + (c1Start * 1000L + 450L) + "::UBIGINT, false::BOOLEAN, true::BOOLEAN)" +
                        ") AS t(event_time, aggregate_trade_id, symbol, price, quantity, first_trade_id, last_trade_id, trade_time, is_buyer_maker, is_best_match)) TO '" + normCurBn + "' (FORMAT PARQUET)");

                String normTwap = twapFile.toAbsolutePath().toString().replace('\\', '/');
                stmt.execute("COPY (SELECT * FROM (VALUES " +
                        "(" + (c1Start * 1000L) + "::UBIGINT, 1::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60000.0::DOUBLE, '60000.0'::VARCHAR, 60::INT, " + (c1Start * 1000L) + "::UBIGINT), " +
                        "(" + (c2Start * 1000L) + "::UBIGINT, 2::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60100.0::DOUBLE, '60100.0'::VARCHAR, 60::INT, " + (c2Start * 1000L) + "::UBIGINT), " +
                        "(" + ((c2Start + 900L) * 1000L) + "::UBIGINT, 3::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60200.0::DOUBLE, '60200.0'::VARCHAR, 60::INT, " + ((c2Start + 900L) * 1000L) + "::UBIGINT)" +
                        ") AS t(ts, seq, symbol, source, twap_price, full_accuracy_twap_price, window_seconds, twap_timestamp)) TO '" + normTwap + "' (FORMAT PARQUET)");

                TypedClobParquetTestHelper.writeParquet(stmt, pmFile1, List.of(
                        ClobRow.discovered(c1Start * 1000L - 5000L, "101", "102"),
                        ClobRow.bookLevel(c1Start * 1000L + 2000L, c1Start * 1000L + 1990L, 4, true, true, 4900, 300.0),
                        ClobRow.bookLevel(c1Start * 1000L + 2000L, c1Start * 1000L + 1990L, 4, true, false, 5100, 300.0)
                ));
                TypedClobParquetTestHelper.writeParquet(stmt, pmFile2, List.of(
                        ClobRow.discovered(c2Start * 1000L - 5000L, "201", "202"),
                        ClobRow.bookLevel(c2Start * 1000L + 2000L, c2Start * 1000L + 1990L, 4, true, true, 4900, 300.0),
                        ClobRow.bookLevel(c2Start * 1000L + 2000L, c2Start * 1000L + 1990L, 4, true, false, 5100, 300.0)
                ));

                TypedClobParquetTestHelper.ensureMinimalRequiredDayStreams(
                        stmt,
                        localDataset,
                        "BTCUSDT",
                        Timeframe.FIFTEEN_MINUTES,
                        curDate,
                        (c1Start - 7_200L) * 1_000L,
                        60_000.0,
                        List.of(
                                GammaMetadataRow.of("BTCUSDT", c1Start, 900L, "101", "102", 60_000.0, 60_100.0),
                                GammaMetadataRow.of("BTCUSDT", c2Start, 900L, "201", "202", 60_100.0, 60_200.0)
                        )
                );
            }

            AtomicInteger resetCount = new AtomicInteger(0);
            List<Integer> observedCrossCandleMemory = new ArrayList<>();
            List<double[]> observedFastTicks = new ArrayList<>();

            class StatefulCrossCandleStrategy implements TradingStrategy, SpotTwapListener, FastSpotMicroListener {
                private int rollingMemoryCounter = 0;

                @Override
                public String getName() {
                    return "StatefulCrossCandleStrategy";
                }

                @Override
                public void init(StrategyContext context) {}

                @Override
                public void reset() {
                    resetCount.incrementAndGet();
                    rollingMemoryCounter = 0;
                }

                @Override
                public void onSpotTwap(long timestampMs, String symbol, double spotPrice, double twap60sPrice) {
                    rollingMemoryCounter++;
                }

                @Override
                public void onFastSpotMicro(long timestampMs, String symbol, double fastDirectUsd, double signedOfi1s, double syncMove500Usd) {
                    observedFastTicks.add(new double[]{timestampMs, fastDirectUsd, signedOfi1s});
                }

                @Override
                public void onOrderBookQuote(OrderBookQuote quote) {
                    observedCrossCandleMemory.add(rollingMemoryCounter);
                }

                @Override
                public void onExecutionReport(ExecutionReport report) {}
            }

            StatefulCrossCandleStrategy stateful = new StatefulCrossCandleStrategy();
            StrategyRegistry localRegistry = new StrategyRegistry(Map.of(stateful.getName(), stateful));
            PerformanceMetricsCalculator localCalc = new PerformanceMetricsCalculator();

            try (BacktestHistoryRepository localHistory = new BacktestHistoryRepository(
                    tempDir.resolve("history_warmup.duckdb"), new ObjectMapper(), localCalc)) {
                BacktestEngine localEngine = new BacktestEngine(
                        localDataset,
                        new StrategyParameterService(localRegistry),
                        localCalc,
                        localHistory,
                        SpotTwapIndicatorConfig.defaults(),
                        FastSpotMicroIndicatorConfig.defaults(),
                        SpotVolatilityIndicatorConfig.defaults(),
                        SpotFlowToxicityIndicatorConfig.defaults(),
                        stateful.getName(),
                        curDate,
                        10000.0,
                        100L,
                        0L,
                        25L,
                        0L,
                        0.0,
                        100L,
                        50L,
                        50L,
                        0L
                );

                localEngine.runBacktest(null, new BacktestRunRequest(
                        null, stateful.getName(), "BTCUSDT", null, curDate, curDate,
                        false, 10000.0, 100L, null, null, null, null, null, null, null, null, null, null, null, false, false), BacktestProgressListener.NOOP);

                // reset() was called strictly ONCE at backtest start, NEVER between candle 1 and candle 2!
                assertThat(resetCount.get()).isEqualTo(1);
                // 1 warm-up tick from 2026-07-31 + 3 ticks in candle 1 = 4, preserved across candle 2!
                assertThat(observedCrossCandleMemory).containsExactly(4, 4);
                assertThat(observedFastTicks).hasSize(4);
                double[] latestFast = observedFastTicks.getLast();
                assertThat(latestFast[1]).isCloseTo(0.70 * 60050.0 + 0.30 * 60060.0, within(1e-4));
                assertThat(latestFast[2]).isBetween(0.95, 1.0);
            }
        }
    }

    @Test
    @DisplayName("Should reject FAK order during simulated ~196ms Polymarket speed bump when maker cancels best ask before matching")
    void shouldRejectFakOrderWhenMakerCancelsLiquidityDuringSpeedBump(@TempDir Path tempDir) throws Exception {
        try (DuckDbSessionManager localDuckDb = new DuckDbSessionManager("256MB", 1, "target/test-data/duckdb-tmp")) {
            Path collectorDir = tempDir.resolve("collector_speedbump");
            CollectorParquetDatasetService localDataset = new CollectorParquetDatasetService(collectorDir.toString(), localDuckDb);

            long c1Start = BASE_START;
            long baseMs = c1Start * 1000L;
            String curDate = "2026-08-01";

            Path pmFile1 = localDataset.getPolymarketMarketFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, c1Start);
            Path twapFile = localDataset.getPolymarketCryptoTwap60sFile("BTCUSDT", curDate);
            Files.createDirectories(pmFile1.getParent());
            Files.createDirectories(twapFile.getParent());

            try (Connection conn = localDuckDb.openSession();
                 Statement stmt = conn.createStatement()) {
                String normTwap = twapFile.toAbsolutePath().toString().replace('\\', '/');
                stmt.execute("COPY (SELECT * FROM (VALUES " +
                        "(" + baseMs + "::UBIGINT, 1::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60000.0::DOUBLE, '60000.0'::VARCHAR, 60::INT, " + baseMs + "::UBIGINT), " +
                        "(" + (baseMs + 900_000L) + "::UBIGINT, 2::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60100.0::DOUBLE, '60100.0'::VARCHAR, 60::INT, " + (baseMs + 900_000L) + "::UBIGINT)" +
                        ") AS t(ts, seq, symbol, source, twap_price, full_accuracy_twap_price, window_seconds, twap_timestamp)) TO '" + normTwap + "' (FORMAT PARQUET)");

                // At +1000ms ask is 0.50 (50 shares). Strategy submits FAK BUY @ 0.50.
                // At +1080ms (< +1196ms speed-bump match time!), maker cancels 0.50 ask and reprices to 0.56!
                TypedClobParquetTestHelper.writeParquet(stmt, pmFile1, List.of(
                        ClobRow.discovered(baseMs - 5000L, "101", "102"),
                        ClobRow.bookLevel(baseMs + 1000L, baseMs + 990L, 4, true, true, 4800, 100.0),
                        ClobRow.bookLevel(baseMs + 1000L, baseMs + 990L, 4, true, false, 5000, 50.0),
                        ClobRow.priceChange(baseMs + 1080L, baseMs + 1070L, 8, true, false, 5000, 0.0),
                        ClobRow.priceChange(baseMs + 1080L, baseMs + 1070L, 8, true, false, 5600, 100.0)
                ));

                TypedClobParquetTestHelper.ensureMinimalRequiredDayStreams(
                        stmt,
                        localDataset,
                        "BTCUSDT",
                        Timeframe.FIFTEEN_MINUTES,
                        curDate,
                        (c1Start - 7_200L) * 1_000L,
                        60_000.0,
                        List.of(GammaMetadataRow.of("BTCUSDT", c1Start, 900L, "101", "102", 60_000.0, 60_100.0))
                );
            }

            List<ExecutionReport> reports = new ArrayList<>();
            TradingStrategy sniper = new TradingStrategy() {
                private StrategyContext ctx;
                private boolean sent = false;

                @Override
                public String getName() {
                    return "SpeedBumpTestStrategy";
                }

                @Override
                public void init(StrategyContext context) {
                    this.ctx = context;
                }

                @Override
                public void onOrderBookQuote(OrderBookQuote quote) {
                    if (!sent && quote.bestAskUp() <= 0.50) {
                        sent = true;
                        ctx.getExecutionRouter().submitOrder(new OrderCommand(
                                "fak-1", "mkt", "101", Timeframe.FIFTEEN_MINUTES,
                                "BUY", BigDecimal.valueOf(0.50), BigDecimal.valueOf(20.0), OrderType.FAK
                        ));
                    }
                }

                @Override
                public void onExecutionReport(ExecutionReport report) {
                    reports.add(report);
                }
            };

            PerformanceMetricsCalculator calc = new PerformanceMetricsCalculator();
            try (BacktestHistoryRepository localHistory = new BacktestHistoryRepository(
                    tempDir.resolve("history_sb.duckdb"), new ObjectMapper(), calc)) {
                BacktestEngine engine = new BacktestEngine(
                        localDataset,
                        new StrategyParameterService(new StrategyRegistry(Map.of(sniper.getName(), sniper))),
                        calc,
                        localHistory,
                        SpotTwapIndicatorConfig.defaults(),
                        FastSpotMicroIndicatorConfig.defaults(),
                        SpotVolatilityIndicatorConfig.defaults(),
                        SpotFlowToxicityIndicatorConfig.defaults(),
                        sniper.getName(),
                        curDate,
                        10000.0,
                        190L,
                        0L,
                        25L,
                        0L,
                        0.0,
                        106L,
                        14L,
                        53L,
                        0L
                );

                BacktestResult res = engine.runBacktest(null, new BacktestRunRequest(
                        null, sniper.getName(), "BTCUSDT", null, curDate, curDate,
                        false, 10000.0, 190L, null, null, null, null, null, null, null, null, null, null, null, false, false), BacktestProgressListener.NOOP);

                assertThat(res.trades()).isEmpty();
                assertThat(reports).hasSize(1);
                assertThat(reports.getFirst().status()).isEqualTo("REJECTED");
                assertThat(reports.getFirst().message()).contains("no orders found to match with FAK order");
            }
        }
    }

    @Test
    @DisplayName("Exact PAPER == BACKTEST Parity: identical strategy produces 100% bit-for-bit identical trades, fees, and equity in PAPER and BACKTEST")
    void shouldProduceExactBitForBitParityBetweenPaperEngineAndBacktestEngine(@TempDir Path tempDir) throws Exception {
        try (DuckDbSessionManager localDuckDb = new DuckDbSessionManager("256MB", 1, "target/test-data/duckdb-tmp")) {
            Path collectorDir = tempDir.resolve("collector_parity");
            CollectorParquetDatasetService localDataset = new CollectorParquetDatasetService(collectorDir.toString(), localDuckDb);

            long c1Start = BASE_START;
            long c2Start = BASE_START + 900L;
            long c1Ms = c1Start * 1000L;
            long c2Ms = c2Start * 1000L;
            long c2EndMs = (c2Start + 900L) * 1000L;
            String curDate = "2026-08-01";

            Path pmFile1 = localDataset.getPolymarketMarketFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, c1Start);
            Path pmFile2 = localDataset.getPolymarketMarketFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, c2Start);
            Path cryptoFile = localDataset.getPolymarketCryptoPriceFile("BTCUSDT", curDate);
            Path twapFile = localDataset.getPolymarketCryptoTwap60sFile("BTCUSDT", curDate);
            Path cbFile = localDataset.getCoinbaseSpotTradesFile("BTCUSDT", curDate);

            Files.createDirectories(pmFile1.getParent());
            Files.createDirectories(cryptoFile.getParent());
            Files.createDirectories(twapFile.getParent());
            Files.createDirectories(cbFile.getParent());

            record TimedAction(long ts, int priority, long seq, Runnable task) implements Comparable<TimedAction> {
                @Override
                public int compareTo(TimedAction o) {
                    int c = Long.compare(ts, o.ts);
                    if (c != 0) return c;
                    int p = Integer.compare(priority, o.priority);
                    return p != 0 ? p : Long.compare(seq, o.seq);
                }
            }

            class ParityImpulseStrategy implements TradingStrategy, FastSpotMicroListener {
                private StrategyContext ctx;
                private long activeCandleStartMs = -1L;
                private double targetPrice;
                private double lastFastSpot;
                private OrderBookQuote lastQuote;
                private boolean tradedInCandle;
                private int seqNum;

                @Override
                public String getName() {
                    return "ParityImpulseStrategy";
                }

                @Override
                public void init(StrategyContext context) {
                    this.ctx = context;
                }

                @Override
                public void onPolymarketCryptoTwap60s(long tsMs, String symbol, String source,
                                                       double twap60s, int sampleCount, long windowEndMs) {
                    if (windowEndMs % 900_000L == 0L && windowEndMs != activeCandleStartMs) {
                        activeCandleStartMs = windowEndMs;
                        targetPrice = twap60s;
                        tradedInCandle = false;
                    }
                }

                @Override
                public void onFastSpotMicro(long timestampMs, String symbol, double fastDirectUsd,
                                            double ofiScore, double syncImpulseUsd) {
                    this.lastFastSpot = fastDirectUsd;
                    maybeTrade(timestampMs);
                }

                @Override
                public void onOrderBookQuote(OrderBookQuote quote) {
                    this.lastQuote = quote;
                    maybeTrade(quote.timestampMs());
                }

                private void maybeTrade(long nowMs) {
                    if (tradedInCandle || activeCandleStartMs < 0L || targetPrice <= 0.0 || lastFastSpot <= 0.0) {
                        return;
                    }
                    long candleEndMs = activeCandleStartMs + 900_000L;
                    long tauMs = candleEndMs - nowMs;
                    if (tauMs > 30_000L || tauMs < 5_000L) {
                        return;
                    }
                    OrderBookQuote q = lastQuote;
                    if (q == null) {
                        return;
                    }
                    double delta = lastFastSpot - targetPrice;
                    if (delta > 100.0 && q.bestAskUp() > 0.0 && q.bestAskUp() < 0.80) {
                        tradedInCandle = true;
                        ctx.getExecutionRouter().submitOrder(new OrderCommand(
                                "parity-" + (++seqNum), "BTC-15m", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                                "BUY", BigDecimal.valueOf(q.bestAskUp()), BigDecimal.valueOf(20.0), OrderType.FAK));
                    } else if (delta < -100.0 && q.bestAskDown() > 0.0 && q.bestAskDown() < 0.80) {
                        tradedInCandle = true;
                        ctx.getExecutionRouter().submitOrder(new OrderCommand(
                                "parity-" + (++seqNum), "BTC-15m", "BTC-DOWN", Timeframe.FIFTEEN_MINUTES,
                                "BUY", BigDecimal.valueOf(q.bestAskDown()), BigDecimal.valueOf(20.0), OrderType.FAK));
                    }
                }

                @Override
                public void onExecutionReport(ExecutionReport report) {}

                @Override
                public TradingStrategy createInstance() {
                    return new ParityImpulseStrategy();
                }
            }

            // Build an identical 2-candle realistic scenario for both Parquet BACKTEST and direct PAPER
            TradingStrategy paperStrategy = new ParityImpulseStrategy();
            PolymarketOrderBook paperBook = new PolymarketOrderBook();
            FastSpotMicroIndicator paperFastMicro = new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults());
            CoreTradingEngine paperEngine = new CoreTradingEngine(
                    paperBook,
                    List.of(
                            new SpotTwapIndicator(),
                            paperFastMicro,
                            new cz.polymarket.bot.indicators.SpotVolatilityIndicator(paperFastMicro)
                    ),
                    paperStrategy,
                    "BTCUSDT",
                    10_000.0
            );
            SimulatedClobExecutionEngine paperSim = new SimulatedClobExecutionEngine(paperBook, 100L, 25L, 0L);
            paperEngine.setExecutionGateway(paperSim);

            PriorityQueue<TimedAction> paperQueue = new PriorityQueue<>();
            AtomicInteger actionSeq = new AtomicInteger();
            paperSim.bind(
                    (targetTs, action) -> paperQueue.add(new TimedAction(targetTs, 1, actionSeq.incrementAndGet(), action)),
                    paperEngine::onExecutionReport
            );

            List<String> twapValuesSql = new ArrayList<>();
            List<String> cryptoValuesSql = new ArrayList<>();
            List<String> cbValuesSql = new ArrayList<>();
            List<ClobRow> c1ClobRows = new ArrayList<>();
            List<ClobRow> c2ClobRows = new ArrayList<>();

            c1ClobRows.add(ClobRow.discovered(c1Ms - 5000L, "101", "102"));
            c2ClobRows.add(ClobRow.discovered(c2Ms - 5000L, "201", "202"));

            // Candle 1: opens at 60,000, quiet volatility around 60,002 for 870s, then strong +$180 spot + oracle impulse at +875s while ask is still 0.54!
            twapValuesSql.add("(" + c1Ms + "::UBIGINT, 1::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60000.0::DOUBLE, '60000.0'::VARCHAR, 60::INT, " + c1Ms + "::UBIGINT)");
            twapValuesSql.add("(" + c2Ms + "::UBIGINT, 2::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60180.0::DOUBLE, '60180.0'::VARCHAR, 60::INT, " + c2Ms + "::UBIGINT)");
            twapValuesSql.add("(" + c2EndMs + "::UBIGINT, 3::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60040.0::DOUBLE, '60040.0'::VARCHAR, 60::INT, " + c2EndMs + "::UBIGINT)");

            paperQueue.add(new TimedAction(c1Ms, 0, actionSeq.incrementAndGet(),
                    () -> paperEngine.beginCandleCycle(c1Start, c2Start, 60000.0, "101", "102", true)));
            paperQueue.add(new TimedAction(c1Ms, 9, actionSeq.incrementAndGet(),
                    () -> paperEngine.onPolyBoltCryptoTwap60s(c1Ms, "btcusd", "chainlink", 60000.0, 60, c1Ms)));

            int seq = 0;
            for (int sec = 800; sec <= 885; sec++) {
                long ts = c1Ms + sec * 1000L;
                double p = sec < 872 ? (60002.0 + (sec % 2)) : 60180.0;
                seq++;
                cryptoValuesSql.add("(" + ts + "::UBIGINT, " + seq + "::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, "
                        + p + "::DOUBLE, '" + p + "'::VARCHAR, " + ts + "::UBIGINT)");
                paperQueue.add(new TimedAction(ts, 8, seq,
                        () -> paperEngine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", p, ts)));

                long cbSrvTs = ts - 50L; // +50ms coinbase delay => arrives at ts
                int cbId = seq;
                cbValuesSql.add("(" + cbSrvTs + "::UBIGINT, 'BTC-USD'::VARCHAR, " + cbId + "::BIGINT, 'sell'::VARCHAR, "
                        + p + "::DOUBLE, 2.5::DOUBLE, '2026-08-01T00:14:00Z'::VARCHAR)");
                paperQueue.add(new TimedAction(ts, 7, cbId,
                        () -> paperEngine.onCoinbaseUsdTrade(ts, p, 2.5, true)));
            }

            long c1Book1Ts = c1Ms + 870_000L;
            long c1Book2Ts = c1Ms + 875_050L;
            c1ClobRows.add(ClobRow.bookLevel(c1Book1Ts, c1Book1Ts - 12L, 4, true, true, 5200, 400.0));
            c1ClobRows.add(ClobRow.bookLevel(c1Book1Ts, c1Book1Ts - 12L, 4, true, false, 5400, 400.0));
            c1ClobRows.add(ClobRow.priceChange(c1Book2Ts, c1Book2Ts - 12L, 8, true, false, 5500, 400.0));
            c1ClobRows.add(ClobRow.bboHint(c1Book2Ts, c1Book2Ts - 12L, 8, true, false, 5500));

            paperQueue.add(new TimedAction(c1Book1Ts, 5, actionSeq.incrementAndGet(), () -> {
                paperBook.updateObservedLatency(c1Book1Ts, c1Book1Ts - 12L);
                paperBook.tryAcceptServerTimestamp(true, c1Book1Ts - 12L);
                paperBook.clearSideForSnapshot(true);
                paperBook.setSnapshotLevel(true, true, 5200, 400.0);
                paperBook.setSnapshotLevel(true, false, 5400, 400.0);
                paperBook.finishBookSnapshot(true, c1Book1Ts);
                paperEngine.onOrderBookUpdated(c1Book1Ts);
            }));
            paperQueue.add(new TimedAction(c1Book2Ts, 5, actionSeq.incrementAndGet(), () -> {
                paperBook.updateObservedLatency(c1Book2Ts, c1Book2Ts - 12L);
                paperBook.tryAcceptServerTimestamp(true, c1Book2Ts - 12L);
                paperBook.applyTickDelta(true, false, 5500, 400.0, c1Book2Ts);
                paperBook.applyBboHint(true, -1, 5500, c1Book2Ts);
                paperEngine.onOrderBookUpdated(c1Book2Ts);
            }));
            paperQueue.add(new TimedAction(c2Ms, 99, actionSeq.incrementAndGet(),
                    () -> paperEngine.resolveCandle(TradeDirection.UP, 60180.0, c2Ms)));

            // Candle 2: opens at 60,180, drops sharply to 60,040 (-$140 DOWN impulse) at +875s while DOWN ask is 0.54!
            paperQueue.add(new TimedAction(c2Ms + 1L, 0, actionSeq.incrementAndGet(), () -> {})); // ordering anchor
            // Note: in BacktestEngine, c2 CANDLE_START runs right after c1 CANDLE_CLOSE at timestamp c2Ms:
            List<TimedAction> candle2PaperActions = new ArrayList<>();
            candle2PaperActions.add(new TimedAction(c2Ms, 0, actionSeq.incrementAndGet(),
                    () -> paperEngine.beginCandleCycle(c2Start, c2Start + 900L, 60180.0, "201", "202", true)));
            candle2PaperActions.add(new TimedAction(c2Ms, 9, actionSeq.incrementAndGet(),
                    () -> paperEngine.onPolyBoltCryptoTwap60s(c2Ms, "btcusd", "chainlink", 60180.0, 60, c2Ms)));

            for (int sec = 800; sec <= 885; sec++) {
                long ts = c2Ms + sec * 1000L;
                double p = sec < 872 ? (60178.0 - (sec % 2)) : 60040.0;
                seq++;
                cryptoValuesSql.add("(" + ts + "::UBIGINT, " + seq + "::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, "
                        + p + "::DOUBLE, '" + p + "'::VARCHAR, " + ts + "::UBIGINT)");
                int s = seq;
                candle2PaperActions.add(new TimedAction(ts, 8, s,
                        () -> paperEngine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", p, ts)));

                long cbSrvTs = ts - 50L;
                cbValuesSql.add("(" + cbSrvTs + "::UBIGINT, 'BTC-USD'::VARCHAR, " + s + "::BIGINT, 'buy'::VARCHAR, "
                        + p + "::DOUBLE, 2.5::DOUBLE, '2026-08-01T00:29:00Z'::VARCHAR)");
                candle2PaperActions.add(new TimedAction(ts, 7, s,
                        () -> paperEngine.onCoinbaseUsdTrade(ts, p, 2.5, false)));
            }

            long c2BookTs = c2Ms + 875_050L;
            c2ClobRows.add(ClobRow.bookLevel(c2BookTs, c2BookTs - 12L, 4, false, true, 5200, 400.0));
            c2ClobRows.add(ClobRow.bookLevel(c2BookTs, c2BookTs - 12L, 4, false, false, 5400, 400.0));
            candle2PaperActions.add(new TimedAction(c2BookTs, 5, actionSeq.incrementAndGet(), () -> {
                paperBook.updateObservedLatency(c2BookTs, c2BookTs - 12L);
                paperBook.tryAcceptServerTimestamp(false, c2BookTs - 12L);
                paperBook.clearSideForSnapshot(false);
                paperBook.setSnapshotLevel(false, true, 5200, 400.0);
                paperBook.setSnapshotLevel(false, false, 5400, 400.0);
                paperBook.finishBookSnapshot(false, c2BookTs);
                paperEngine.onOrderBookUpdated(c2BookTs);
            }));
            candle2PaperActions.add(new TimedAction(c2EndMs, 99, actionSeq.incrementAndGet(),
                    () -> paperEngine.resolveCandle(TradeDirection.DOWN, 60040.0, c2EndMs)));

            // Execute Candle 1 on PAPER engine, then Candle 2 on PAPER engine
            while (!paperQueue.isEmpty()) {
                TimedAction act = paperQueue.poll();
                paperEngine.setCurrentClockMs(act.ts());
                act.task().run();
            }
            paperQueue.addAll(candle2PaperActions);
            while (!paperQueue.isEmpty()) {
                TimedAction act = paperQueue.poll();
                paperEngine.setCurrentClockMs(act.ts());
                act.task().run();
            }

            // Persist identical Parquet archives and run BacktestEngine
            try (Connection conn = localDuckDb.openSession();
                 Statement stmt = conn.createStatement()) {
                stmt.execute("COPY (SELECT * FROM (VALUES " + String.join(", ", twapValuesSql)
                        + ") AS t(ts, seq, symbol, source, twap_price, full_accuracy_twap_price, window_seconds, twap_timestamp)) TO '"
                        + twapFile.toAbsolutePath().toString().replace('\\', '/') + "' (FORMAT PARQUET)");
                stmt.execute("COPY (SELECT * FROM (VALUES " + String.join(", ", cryptoValuesSql)
                        + ") AS t(ts, seq, symbol, source, price, full_accuracy_price, price_timestamp)) TO '"
                        + cryptoFile.toAbsolutePath().toString().replace('\\', '/') + "' (FORMAT PARQUET)");
                stmt.execute("COPY (SELECT * FROM (VALUES " + String.join(", ", cbValuesSql)
                        + ") AS t(trade_timestamp, symbol, trade_id, side, price, qty, timestamp)) TO '"
                        + cbFile.toAbsolutePath().toString().replace('\\', '/') + "' (FORMAT PARQUET)");

                TypedClobParquetTestHelper.writeParquet(stmt, pmFile1, c1ClobRows);
                TypedClobParquetTestHelper.writeParquet(stmt, pmFile2, c2ClobRows);

                TypedClobParquetTestHelper.ensureMinimalRequiredDayStreams(
                        stmt,
                        localDataset,
                        "BTCUSDT",
                        Timeframe.FIFTEEN_MINUTES,
                        curDate,
                        (c1Start - 7_200L) * 1_000L,
                        60_000.0,
                        List.of(
                                GammaMetadataRow.of("BTCUSDT", c1Start, 900L, "101", "102", 60_000.0, 60_180.0),
                                GammaMetadataRow.of("BTCUSDT", c2Start, 900L, "201", "202", 60_180.0, 60_040.0)
                        )
                );
            }

            TradingStrategy btStrategy = new ParityImpulseStrategy();
            PerformanceMetricsCalculator calc = new PerformanceMetricsCalculator();
            try (BacktestHistoryRepository localHistory = new BacktestHistoryRepository(
                    tempDir.resolve("history_parity.duckdb"), new ObjectMapper(), calc)) {
                BacktestEngine btEngine = new BacktestEngine(
                        localDataset,
                        new StrategyParameterService(new StrategyRegistry(Map.of(btStrategy.getName(), btStrategy))),
                        calc,
                        localHistory,
                        SpotTwapIndicatorConfig.defaults(),
                        FastSpotMicroIndicatorConfig.defaults(),
                        SpotVolatilityIndicatorConfig.defaults(),
                        SpotFlowToxicityIndicatorConfig.defaults(),
                        btStrategy.getName(),
                        curDate,
                        10_000.0,
                        100L,
                        0L,
                        25L,
                        0L,
                        0.0,
                        100L,
                        50L,
                        50L,
                        0L
                );

                BacktestResult btResult = btEngine.runBacktest(null, new BacktestRunRequest(
                        null, btStrategy.getName(), "BTCUSDT", null, curDate, curDate,
                        false, 10_000.0, 100L, null, 25L, 0L, null, null, null, 0.0, 100L, 50L, 50L, null, false, false), BacktestProgressListener.NOOP);

                List<TradeRecord> paperTrades = paperEngine.getCompletedTradesHistory();
                assertThat(btResult.trades()).isNotEmpty();
                assertThat(btResult.trades()).isEqualTo(paperTrades);
                assertThat(btResult.metrics().finalBalance()).isCloseTo(paperEngine.getRealizedEquityUsd(), within(1e-9));
            }
        }
    }

    @Test
    @DisplayName("Should throw IllegalArgumentException when unknown strategy requested")
    void shouldThrowWhenUnknownStrategy() {
        BacktestRunRequest req = new BacktestRunRequest(
                null, "UnknownStrategy", "BTCUSDT", null, null, null, false, 10000.0, null, null, null, null, null, null, null, null, null, null, null, null, false, false);
        assertThatThrownBy(() -> backtestEngine.runBacktest(null, req, BacktestProgressListener.NOOP))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unknown strategy");
    }

    @Test
    @DisplayName("Should throw IllegalArgumentException when required backtest data is missing for symbol")
    void shouldThrowWhenNoMarketRowsAvailable() {
        BacktestRunRequest req = new BacktestRunRequest(
                null, "AlmachMakerStrategy", "UNKNOWN_SYMBOL", null, null, null, false, 10000.0, null, null, null, null, null, null, null, null, null, null, null, null, false, false);
        assertThatThrownBy(() -> backtestEngine.runBacktest(null, req, BacktestProgressListener.NOOP))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Missing required backtest data");
    }

    @Test
    @DisplayName("Should resolve default strategy, default startDate, current UTC endDate, default capital, and support fullRange & strategyParams")
    void shouldResolveDefaultParametersWhenOmitted() {
        BacktestRunRequest req = new BacktestRunRequest(
                null, null, "BTCUSDT", null, null, null, true, null, null, null, null, null, null, null, null, null, null, null, null,
                Map.of("minTauMs", 4000L), false, false);
        BacktestResult result = backtestEngine.runBacktest(null, req, BacktestProgressListener.NOOP);

        assertThat(result).isNotNull();
        assertThat(result.strategyName()).isEqualTo("AlmachMakerStrategy");
        assertThat(result.totalMarkets()).isEqualTo(3);
        assertThat(result.metrics().initialCapital()).isEqualTo(10000.0);
        assertThat(result.config().takerClobLatencyMs()).isEqualTo(100L);
        assertThat(result.config().makerClobLatencyMs()).isEqualTo(25L);
        assertThat(result.config().makerFeeRate()).isEqualTo(0.0);
        assertThat(result.config().strategyOverrides()).containsEntry("minTauMs", 4000L);
        assertThat(result.marketPoints()).hasSize(3);
    }

    @Test
    @DisplayName("Should throw IllegalArgumentException when startDate is after endDate")
    void shouldThrowWhenStartDateIsAfterEndDate() {
        BacktestRunRequest req = new BacktestRunRequest(
                null, "AlmachMakerStrategy", "BTCUSDT", null, "2026-08-10", "2026-08-01",
                false, 10000.0, null, null, null, null, null, null, null, null, null, null, null, null, false, false);
        assertThatThrownBy(() -> backtestEngine.runBacktest(null, req, BacktestProgressListener.NOOP))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("startDate must not be after endDate");
    }

    @Test
    @DisplayName("Should support cooperative cancellation via BacktestProgressListener")
    void shouldCancelBacktestCooperatively() {
        BacktestRunRequest req = new BacktestRunRequest(
                null, "PolymarketOnlyStrategy", "BTCUSDT", null, "2026-08-01", "2026-08-01",
                false, 10000.0, null, null, null, null, null, null, null, null, null, null, null, null, false, false);
        BacktestProgressListener cancelledListener = new BacktestProgressListener() {
            @Override
            public boolean isCancelled() {
                return true;
            }
        };
        assertThatThrownBy(() -> backtestEngine.runBacktest(null, req, cancelledListener))
                .isInstanceOf(BacktestCancelledException.class)
                .hasMessageContaining("cancelled");
    }

    @Test
    @DisplayName("Should throw IllegalArgumentException when any configured gateway or exchange delay is negative")
    void shouldThrowWhenDelayIsNegative(@TempDir Path tempDir) {
        CollectorParquetDatasetService localDataset = new CollectorParquetDatasetService(tempDir.toString(), duckDbSessionManager);
        StrategyParameterService paramService = new StrategyParameterService(new StrategyRegistry(Map.of()));
        PerformanceMetricsCalculator calc = new PerformanceMetricsCalculator();

        SpotTwapIndicatorConfig stCfg = SpotTwapIndicatorConfig.defaults();
        FastSpotMicroIndicatorConfig fmCfg = FastSpotMicroIndicatorConfig.defaults();
        SpotVolatilityIndicatorConfig svCfg = SpotVolatilityIndicatorConfig.defaults();
        SpotFlowToxicityIndicatorConfig sftCfg = SpotFlowToxicityIndicatorConfig.defaults();

        assertThatThrownBy(() -> new BacktestEngine(
                localDataset, paramService, calc, historyRepository, null, fmCfg, svCfg, sftCfg,
                "AlmachMakerStrategy", "2026-08-01", 10000.0, 100L, 0L,
                25L, 0L, 0.0, 106L, 14L, 53L, 0L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("spotTwapIndicatorConfig");

        assertThatThrownBy(() -> new BacktestEngine(
                localDataset, paramService, calc, historyRepository, stCfg, null, svCfg, sftCfg,
                "AlmachMakerStrategy", "2026-08-01", 10000.0, 100L, 0L,
                25L, 0L, 0.0, 106L, 14L, 53L, 0L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("fastSpotMicroIndicatorConfig");

        assertThatThrownBy(() -> new BacktestEngine(
                localDataset, paramService, calc, historyRepository, stCfg, fmCfg, null, sftCfg,
                "AlmachMakerStrategy", "2026-08-01", 10000.0, 100L, 0L,
                25L, 0L, 0.0, 106L, 14L, 53L, 0L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("spotVolatilityIndicatorConfig");

        assertThatThrownBy(() -> new BacktestEngine(
                localDataset, paramService, calc, historyRepository, stCfg, fmCfg, svCfg, null,
                "AlmachMakerStrategy", "2026-08-01", 10000.0, 100L, 0L,
                25L, 0L, 0.0, 106L, 14L, 53L, 0L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("spotFlowToxicityIndicatorConfig");

        assertThatThrownBy(() -> new BacktestEngine(
                localDataset, paramService, calc, historyRepository, stCfg, fmCfg, svCfg, sftCfg,
                "AlmachMakerStrategy", "2026-08-01", 10000.0, -1L, 0L,
                25L, 0L, 0.0, 106L, 14L, 53L, 0L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("defaultTakerClobLatencyMs");

        assertThatThrownBy(() -> new BacktestEngine(
                localDataset, paramService, calc, historyRepository, stCfg, fmCfg, svCfg, sftCfg,
                "AlmachMakerStrategy", "2026-08-01", 10000.0, 100L, -1L,
                25L, 0L, 0.0, 106L, 14L, 53L, 0L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("defaultMaxTakerClobLatencyMs");

        assertThatThrownBy(() -> new BacktestEngine(
                localDataset, paramService, calc, historyRepository, stCfg, fmCfg, svCfg, sftCfg,
                "AlmachMakerStrategy", "2026-08-01", 10000.0, 100L, 0L,
                -1L, 0L, 0.0, 106L, 14L, 53L, 0L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("defaultMakerClobLatencyMs");

        assertThatThrownBy(() -> new BacktestEngine(
                localDataset, paramService, calc, historyRepository, stCfg, fmCfg, svCfg, sftCfg,
                "AlmachMakerStrategy", "2026-08-01", 10000.0, 100L, 0L,
                25L, -1L, 0.0, 106L, 14L, 53L, 0L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("defaultUserWsLatencyMs");

        assertThatThrownBy(() -> new BacktestEngine(
                localDataset, paramService, calc, historyRepository, stCfg, fmCfg, svCfg, sftCfg,
                "AlmachMakerStrategy", "2026-08-01", 10000.0, 100L, 0L,
                25L, 0L, 0.0, -1L, 14L, 53L, 0L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("binanceDelayMs");

        assertThatThrownBy(() -> new BacktestEngine(
                localDataset, paramService, calc, historyRepository, stCfg, fmCfg, svCfg, sftCfg,
                "AlmachMakerStrategy", "2026-08-01", 10000.0, 100L, 0L,
                25L, 0L, 0.0, 106L, -1L, 53L, 0L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("krakenDelayMs");

        assertThatThrownBy(() -> new BacktestEngine(
                localDataset, paramService, calc, historyRepository, stCfg, fmCfg, svCfg, sftCfg,
                "AlmachMakerStrategy", "2026-08-01", 10000.0, 100L, 0L,
                25L, 0L, 0.0, 106L, 14L, -1L, 0L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("coinbaseDelayMs");
    }

    @Test
    @DisplayName("Should auto-merge new days, skip stored days by default, overwrite on flag, and create distinct run when forceNewRun=true")
    void shouldAutoMergeNewDaysSkipExistingOverwriteAndForceNewRun() throws Exception {
        BacktestResult run1 = backtestEngine.runBacktest(null, new BacktestRunRequest(
                "Incremental Test", "PolymarketOnlyStrategy", "BTCUSDT", null,
                "2026-08-01", "2026-08-01", false, 10000.0, 100L, null, null, null, null, null, null, null, null, null, null, null, false, false),
                BacktestProgressListener.NOOP);
        assertThat(run1.mergedIntoExisting()).isFalse();
        assertThat(run1.skippedDays()).isZero();
        assertThat(run1.totalMarkets()).isEqualTo(3);
        int initialTrades = run1.trades().size();

        BacktestResult allSkipped = backtestEngine.runBacktest(null, new BacktestRunRequest(
                null, "PolymarketOnlyStrategy", "BTCUSDT", null,
                "2026-08-01", "2026-08-01", false, 10000.0, 100L, null, null, null, null, null, null, null, null, null, null, null, false, false),
                BacktestProgressListener.NOOP);
        assertThat(allSkipped.runId()).isEqualTo(run1.runId());
        assertThat(allSkipped.label()).isEqualTo("Incremental Test");
        assertThat(allSkipped.mergedIntoExisting()).isTrue();
        assertThat(allSkipped.skippedDays()).isEqualTo(1);
        assertThat(allSkipped.totalMarkets()).isEqualTo(3);

        long day2Start = BASE_START + 86_400L;
        Path pmFileDay2 = datasetService.getPolymarketMarketFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, day2Start);
        Path cryptoPriceDay2 = datasetService.getPolymarketCryptoPriceFile("BTCUSDT", "2026-08-02");
        Path twap60sDay2 = datasetService.getPolymarketCryptoTwap60sFile("BTCUSDT", "2026-08-02");
        Path spotDay2 = datasetService.getBinanceSpotAggTradesFile("BTCUSDT", "2026-08-02");
        Files.createDirectories(pmFileDay2.getParent());
        Files.createDirectories(cryptoPriceDay2.getParent());
        Files.createDirectories(twap60sDay2.getParent());
        Files.createDirectories(spotDay2.getParent());

        try (Connection conn = duckDbSessionManager.openSession();
             Statement stmt = conn.createStatement()) {
            String normTwap = twap60sDay2.toAbsolutePath().toString().replace('\\', '/');
            stmt.execute("COPY (SELECT * FROM (VALUES " +
                    "(" + (day2Start * 1000L) + "::UBIGINT, 1::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60000.0::DOUBLE, '60000.0'::VARCHAR, 60::INT, " + (day2Start * 1000L) + "::UBIGINT), " +
                    "(" + ((day2Start + 900L) * 1000L) + "::UBIGINT, 2::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60120.0::DOUBLE, '60120.0'::VARCHAR, 60::INT, " + ((day2Start + 900L) * 1000L) + "::UBIGINT)" +
                    ") AS t(ts, seq, symbol, source, twap_price, full_accuracy_twap_price, window_seconds, twap_timestamp)) TO '" + normTwap + "' (FORMAT PARQUET)");

            String normCrypto = cryptoPriceDay2.toAbsolutePath().toString().replace('\\', '/');
            stmt.execute("COPY (SELECT * FROM (VALUES " +
                    "(" + ((day2Start + 60L) * 1000L) + "::UBIGINT, 1::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60120.0::DOUBLE, '60120.0'::VARCHAR, " + ((day2Start + 60L) * 1000L - 5L) + "::UBIGINT)" +
                    ") AS t(ts, seq, symbol, source, price, full_accuracy_price, price_timestamp)) TO '" + normCrypto + "' (FORMAT PARQUET)");

            String normSpot = spotDay2.toAbsolutePath().toString().replace('\\', '/');
            stmt.execute("COPY (SELECT * FROM (VALUES " +
                    "(NULL::UBIGINT, 1::BIGINT, 'BTCUSDT'::VARCHAR, 60000.0::DOUBLE, 5.0::DOUBLE, 1::BIGINT, 1::BIGINT, " + (day2Start * 1000L + 100L) + "::UBIGINT, false::BOOLEAN, true::BOOLEAN)" +
                    ") AS t(event_time, aggregate_trade_id, symbol, price, quantity, first_trade_id, last_trade_id, trade_time, is_buyer_maker, is_best_match)) TO '" + normSpot + "' (FORMAT PARQUET)");

            TypedClobParquetTestHelper.writeParquet(stmt, pmFileDay2, List.of(
                    ClobRow.discovered(day2Start * 1000L - 5000L, "401", "402"),
                    ClobRow.bookLevel((day2Start + 60L) * 1000L + 10L, (day2Start + 60L) * 1000L, 4, true, true, 4900, 300.0),
                    ClobRow.bookLevel((day2Start + 60L) * 1000L + 10L, (day2Start + 60L) * 1000L, 4, true, false, 5000, 300.0)
            ));

            TypedClobParquetTestHelper.ensureMinimalRequiredDayStreams(
                    stmt,
                    datasetService,
                    "BTCUSDT",
                    Timeframe.FIFTEEN_MINUTES,
                    "2026-08-02",
                    (day2Start - 7_200L) * 1_000L,
                    60_000.0,
                    List.of(GammaMetadataRow.of("BTCUSDT", day2Start, 900L, "401", "402", 60_000.0, 60_120.0))
            );
        }

        BacktestResult merged = backtestEngine.runBacktest(null, new BacktestRunRequest(
                null, "PolymarketOnlyStrategy", "BTCUSDT", null,
                "2026-08-01", "2026-08-02", false, 10000.0, 100L, null, null, null, null, null, null, null, null, null, null, null, false, false),
                BacktestProgressListener.NOOP);
        assertThat(merged.runId()).isEqualTo(run1.runId());
        assertThat(merged.label()).isEqualTo("Incremental Test");
        assertThat(merged.mergedIntoExisting()).isTrue();
        assertThat(merged.skippedDays()).isEqualTo(1);
        assertThat(merged.totalMarkets()).isEqualTo(4);
        assertThat(merged.config().startDate()).isEqualTo("2026-08-01");
        assertThat(merged.config().endDate()).isEqualTo("2026-08-02");
        assertThat(merged.trades().size()).isGreaterThan(initialTrades);

        BacktestResult overwritten = backtestEngine.runBacktest(null, new BacktestRunRequest(
                null, "PolymarketOnlyStrategy", "BTCUSDT", null,
                "2026-08-02", "2026-08-02", false, 10000.0, 100L, null, null, null, null, null, null, null, null, null, null, null, false, true),
                BacktestProgressListener.NOOP);
        assertThat(overwritten.runId()).isEqualTo(run1.runId());
        assertThat(overwritten.mergedIntoExisting()).isTrue();
        assertThat(overwritten.skippedDays()).isZero();
        assertThat(overwritten.totalMarkets()).isEqualTo(4);
        assertThat(overwritten.trades()).hasSameSizeAs(merged.trades());

        BacktestResult forced = backtestEngine.runBacktest(null, new BacktestRunRequest(
                "Forced Run", "PolymarketOnlyStrategy", "BTCUSDT", null,
                "2026-08-02", "2026-08-02", false, 10000.0, 100L, null, null, null, null, null, null, null, null, null, null, null, true, false),
                BacktestProgressListener.NOOP);
        assertThat(forced.runId()).isNotEqualTo(run1.runId());
        assertThat(forced.label()).isEqualTo("Forced Run");
        assertThat(forced.mergedIntoExisting()).isFalse();
        assertThat(forced.skippedDays()).isZero();
        assertThat(forced.totalMarkets()).isEqualTo(1);

        // Dynamic maxTakerClobLatencyMs > takerClobLatencyMs must produce a distinct configHash via first-class field (zero _ keys)
        BacktestResult dynamicCongestion = backtestEngine.runBacktest(null, new BacktestRunRequest(
                "Dynamic Congestion Run", "PolymarketOnlyStrategy", "BTCUSDT", null,
                "2026-08-02", "2026-08-02", false, 10000.0, 100L, 3000L, null, null, null, null, null, null, null, null, null, null, false, false),
                BacktestProgressListener.NOOP);
        assertThat(dynamicCongestion.runId()).isNotEqualTo(run1.runId());
        assertThat(dynamicCongestion.config().configHash()).isNotEqualTo(run1.config().configHash());
        assertThat(dynamicCongestion.config().maxTakerClobLatencyMs()).isEqualTo(3000L);
        assertThat(dynamicCongestion.config().strategyParams().keySet()).noneMatch(k -> k.startsWith("_"));

        // Outside STATIC mode, maxTakerClobLatencyMs is inactive and MUST normalize to 0 so identical heuristic runs share configHash
        BacktestResult heuristicNoMax = backtestEngine.runBacktest(null, new BacktestRunRequest(
                "Heuristic Base", "PolymarketOnlyStrategy", "BTCUSDT", null,
                "2026-08-02", "2026-08-02", false, 10000.0, 100L, null, null, null, "HEURISTIC_ONLY", "EMPIRICAL", null, null, null, null, null, null, false, false),
                BacktestProgressListener.NOOP);
        BacktestResult heuristicWithUnusedMax = backtestEngine.runBacktest(null, new BacktestRunRequest(
                "Heuristic Unused Max", "PolymarketOnlyStrategy", "BTCUSDT", null,
                "2026-08-02", "2026-08-02", false, 10000.0, 100L, 3000L, null, null, "HEURISTIC_ONLY", "EMPIRICAL", null, null, null, null, null, null, true, false),
                BacktestProgressListener.NOOP);
        assertThat(heuristicNoMax.config().maxTakerClobLatencyMs()).isZero();
        assertThat(heuristicWithUnusedMax.config().maxTakerClobLatencyMs()).isZero();
        assertThat(heuristicWithUnusedMax.config().configHash()).isEqualTo(heuristicNoMax.config().configHash());

        assertThatThrownBy(() -> backtestEngine.runBacktest(null, new BacktestRunRequest(
                null, "PolymarketOnlyStrategy", "BTCUSDT", null,
                "2026-08-02", "2026-08-02", false, 10000.0, 100L, -1L, null, null, null, null, null, null, null, null, null, null, false, false),
                BacktestProgressListener.NOOP))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxTakerClobLatencyMs");
    }

    @Test
    @DisplayName("Should fill passive GTC_POST_ONLY maker orders from Parquet EVENT_LAST_TRADE rows with configurable maker rebate")
    void shouldSimulateMakerOrdersWithParquetLastTradeAndRebates(@TempDir Path tempDir) throws Exception {
        try (DuckDbSessionManager localDuckDb = new DuckDbSessionManager("256MB", 1, "target/test-data/duckdb-tmp")) {
            Path collectorDir = tempDir.resolve("collector_maker");
            CollectorParquetDatasetService localDataset =
                    new CollectorParquetDatasetService(collectorDir.toString(), localDuckDb);

            String curDate = "2026-08-01";
            long c1Start = BASE_START;
            long c1Ms = c1Start * 1000L;
            long c2Ms = (c1Start + 900L) * 1000L;

            Path pmFile1 = localDataset.getPolymarketMarketFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, c1Start);
            Path twapFile = localDataset.getPolymarketCryptoTwap60sFile("BTCUSDT", curDate);
            Files.createDirectories(pmFile1.getParent());
            Files.createDirectories(twapFile.getParent());

            try (Connection conn = localDuckDb.openSession();
                 Statement stmt = conn.createStatement()) {
                TypedClobParquetTestHelper.writeParquet(stmt, pmFile1, List.of(
                        ClobRow.discovered(c1Ms - 5_000L, "101", "102"),
                        // Initial book: UP bid @ 0.48 (queue 10), UP ask @ 0.52 (100)
                        ClobRow.bookLevel(c1Ms + 10_000L, c1Ms + 9_990L, 1, true, true, 4800, 10.0),
                        ClobRow.bookLevel(c1Ms + 10_000L, c1Ms + 9_990L, 1, true, false, 5200, 100.0),
                        ClobRow.bookLevel(c1Ms + 10_000L, c1Ms + 9_990L, 1, false, true, 4700, 100.0),
                        // Aggressive sell trade hits UP bid @ 0.48 with 30 shares -> consumes 10 queue + fills all 20 maker shares!
                        ClobRow.lastTrade(c1Ms + 20_000L, c1Ms + 19_990L, 2, true, false, 4800, 30.0)
                ));

                String normTwap = twapFile.toAbsolutePath().toString().replace('\\', '/');
                stmt.execute("COPY (SELECT * FROM (VALUES " +
                        "(" + c1Ms + "::UBIGINT, 1::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60000.0::DOUBLE, '60000.0'::VARCHAR, 60::INT, " + c1Ms + "::UBIGINT), " +
                        "(" + c2Ms + "::UBIGINT, 2::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60100.0::DOUBLE, '60100.0'::VARCHAR, 60::INT, " + c2Ms + "::UBIGINT)" +
                        ") AS t(ts, seq, symbol, source, twap_price, full_accuracy_twap_price, window_seconds, twap_timestamp)) TO '" + normTwap + "' (FORMAT PARQUET)");

                TypedClobParquetTestHelper.ensureMinimalRequiredDayStreams(
                        stmt,
                        localDataset,
                        "BTCUSDT",
                        Timeframe.FIFTEEN_MINUTES,
                        curDate,
                        (c1Start - 7_200L) * 1_000L,
                        60_000.0,
                        List.of(GammaMetadataRow.of("BTCUSDT", c1Start, 900L, "101", "102", 60_000.0, 60_100.0))
                );
            }

            List<ExecutionReport> reports = new ArrayList<>();
            TradingStrategy makerStrategy = new TradingStrategy() {
                private StrategyContext ctx;
                private boolean quoted = false;

                @Override
                public String getName() {
                    return "SyntheticMakerStrategy";
                }

                @Override
                public void init(StrategyContext context) {
                    this.ctx = context;
                }

                @Override
                public void reset() {
                    this.quoted = false;
                }

                @Override
                public void onOrderBookQuote(OrderBookQuote quote) {
                    if (!quoted && !Double.isNaN(quote.bestBidUp())) {
                        quoted = true;
                        ctx.getExecutionRouter().submitOrder(new OrderCommand(
                                "bt-maker-1", "mkt-1", "101", Timeframe.FIFTEEN_MINUTES,
                                "BUY", BigDecimal.valueOf(0.48), BigDecimal.valueOf(20.0), OrderType.GTC_POST_ONLY
                        ));
                    }
                }

                @Override
                public void onExecutionReport(ExecutionReport report) {
                    reports.add(report);
                }
            };

            PerformanceMetricsCalculator calc = new PerformanceMetricsCalculator();
            try (BacktestHistoryRepository localHistory = new BacktestHistoryRepository(
                    tempDir.resolve("history_maker.duckdb"), new ObjectMapper(), calc)) {
                BacktestEngine makerEngine = new BacktestEngine(
                        localDataset,
                        new StrategyParameterService(new StrategyRegistry(Map.of(makerStrategy.getName(), makerStrategy))),
                        calc,
                        localHistory,
                        SpotTwapIndicatorConfig.defaults(),
                        FastSpotMicroIndicatorConfig.defaults(),
                        SpotVolatilityIndicatorConfig.defaults(),
                        SpotFlowToxicityIndicatorConfig.defaults(),
                        makerStrategy.getName(),
                        curDate,
                        10_000.0,
                        100L,
                        0L,
                        25L,
                        0L,
                        -0.02,
                        106L,
                        14L,
                        53L,
                        0L
                );

                BacktestResult result = makerEngine.runBacktest(null, new BacktestRunRequest(
                        "Maker Rebate Test", makerStrategy.getName(), "BTCUSDT", null, curDate, curDate,
                        false, 10_000.0, 100L, null, 25L, 0L, null, null, null, -0.02, null, null, null, null, false, false),
                        BacktestProgressListener.NOOP);

                assertThat(reports).anyMatch(r -> "FILLED".equals(r.status()) && r.makerFill());
                assertThat(result.trades()).hasSize(1);
                TradeRecord trade = result.trades().getFirst();
                assertThat(trade.entryPrice()).isCloseTo(0.48, within(1e-6));
                assertThat(trade.exitPrice()).isCloseTo(1.0, within(1e-6));
                // Negative maker fee rebate: 20 * (-0.02) * 0.48 * 0.52 = -0.09984
                assertThat(trade.feeUsd()).isCloseTo(-0.09984, within(1e-6));
                assertThat(trade.netPnl()).isCloseTo(20.0 * (1.0 - 0.48) + 0.09984, within(1e-5));
            }
        }
    }

    @Test
    @DisplayName("Should propagate custom indicator configs into multi-venue simulation, isolate configHash, and omit inactive overrides")
    void shouldPropagateCustomIndicatorConfigsIntoSimulationAndIsolateConfigHash(@TempDir Path tempDir) throws Exception {
        try (DuckDbSessionManager localDuckDb = new DuckDbSessionManager("256MB", 1, "target/test-data/duckdb-tmp")) {
            Path collectorDir = tempDir.resolve("collector_ind");
            CollectorParquetDatasetService localDataset =
                    new CollectorParquetDatasetService(collectorDir.toString(), localDuckDb);

            String curDate = "2026-08-01";
            long c1Start = BASE_START;
            long c1Ms = c1Start * 1000L;
            long c2Ms = (c1Start + 900L) * 1000L;

            Path pmFile = localDataset.getPolymarketMarketFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, c1Start);
            Path twapFile = localDataset.getPolymarketCryptoTwap60sFile("BTCUSDT", curDate);
            Path binanceFile = localDataset.getBinanceSpotAggTradesFile("BTCUSDT", curDate);
            Path coinbaseFile = localDataset.getCoinbaseSpotTradesFile("BTCUSDT", curDate);
            Path krakenFile = localDataset.getKrakenSpotTradesFile("BTCUSDT", curDate);
            Files.createDirectories(pmFile.getParent());
            Files.createDirectories(twapFile.getParent());
            Files.createDirectories(binanceFile.getParent());
            Files.createDirectories(coinbaseFile.getParent());
            Files.createDirectories(krakenFile.getParent());

            try (Connection conn = localDuckDb.openSession();
                 Statement stmt = conn.createStatement()) {
                TypedClobParquetTestHelper.writeParquet(stmt, pmFile, List.of(
                        ClobRow.discovered(c1Ms - 5_000L, "101", "102"),
                        ClobRow.bookLevel(c1Ms + 10_000L, c1Ms + 9_990L, 1, true, true, 4900, 100.0),
                        ClobRow.bookLevel(c1Ms + 10_000L, c1Ms + 9_990L, 1, true, false, 5100, 100.0)
                ));

                String normTwap = twapFile.toAbsolutePath().toString().replace('\\', '/');
                stmt.execute("COPY (SELECT * FROM (VALUES "
                        + "(" + c1Ms + "::UBIGINT, 1::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60000.0::DOUBLE, '60000.0'::VARCHAR, 60::INT, " + c1Ms + "::UBIGINT), "
                        + "(" + c2Ms + "::UBIGINT, 2::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60100.0::DOUBLE, '60100.0'::VARCHAR, 60::INT, " + c2Ms + "::UBIGINT)"
                        + ") AS t(ts, seq, symbol, source, twap_price, full_accuracy_twap_price, window_seconds, twap_timestamp)) TO '" + normTwap + "' (FORMAT PARQUET)");

                String normBinance = binanceFile.toAbsolutePath().toString().replace('\\', '/');
                stmt.execute("COPY (SELECT * FROM (VALUES "
                        + "(NULL::UBIGINT, 1::BIGINT, 'BTCUSDT'::VARCHAR, 60000.0::DOUBLE, 1.0::DOUBLE, 1::BIGINT, 1::BIGINT, " + (c1Ms + 1_000L) + "::UBIGINT, false::BOOLEAN, true::BOOLEAN)"
                        + ") AS t(event_time, aggregate_trade_id, symbol, price, quantity, first_trade_id, last_trade_id, trade_time, is_buyer_maker, is_best_match)) TO '" + normBinance + "' (FORMAT PARQUET)");

                String normCoinbase = coinbaseFile.toAbsolutePath().toString().replace('\\', '/');
                stmt.execute("COPY (SELECT * FROM (VALUES "
                        + "(1::BIGINT, 'BTC-USD'::VARCHAR, 60020.0::DOUBLE, 1.0::DOUBLE, 'sell'::VARCHAR, " + (c1Ms + 1_100L) + "::UBIGINT)"
                        + ") AS t(trade_id, symbol, price, qty, side, trade_timestamp)) TO '" + normCoinbase + "' (FORMAT PARQUET)");

                String normKraken = krakenFile.toAbsolutePath().toString().replace('\\', '/');
                stmt.execute("COPY (SELECT * FROM (VALUES "
                        + "(1::BIGINT, 'XBT/USD'::VARCHAR, 60030.0::DOUBLE, 1.0::DOUBLE, 'buy'::VARCHAR, " + (c1Ms + 1_200L) + "::UBIGINT)"
                        + ") AS t(trade_id, symbol, price, qty, side, trade_timestamp)) TO '" + normKraken + "' (FORMAT PARQUET)");

                TypedClobParquetTestHelper.ensureMinimalRequiredDayStreams(
                        stmt,
                        localDataset,
                        "BTCUSDT",
                        Timeframe.FIFTEEN_MINUTES,
                        curDate,
                        (c1Start - 7_200L) * 1_000L,
                        60_000.0,
                        List.of(GammaMetadataRow.of("BTCUSDT", c1Start, 900L, "101", "102", 60_000.0, 60_100.0))
                );
            }

            class IndicatorProbeStrategy implements
                    TradingStrategy,
                    SpotTwapListener,
                    FastSpotMicroListener,
                    SpotVolatilityIndicatorListener,
                    SpotFlowToxicityListener {
                double lastTwapAggSpot = Double.NaN;
                double lastFastDirectSpot = Double.NaN;
                double lastSigma1s = Double.NaN;
                double lastOfi5s = Double.NaN;

                @Override
                public String getName() {
                    return "IndicatorProbeStrategy";
                }

                @Override
                public void init(StrategyContext context) {
                }

                @Override
                public void reset() {
                }

                @Override
                public void onOrderBookQuote(OrderBookQuote quote) {
                }

                @Override
                public void onExecutionReport(ExecutionReport report) {
                }

                @Override
                public void onSpotTwap(long timestampMs, String symbol, double spotPrice, double twap60sPrice) {
                    this.lastTwapAggSpot = spotPrice;
                }

                @Override
                public void onFastSpotMicro(long timestampMs, String symbol, double directSpotPriceUsd, double signedOfi1s, double syncMove500msUsd) {
                    this.lastFastDirectSpot = directSpotPriceUsd;
                }

                @Override
                public void onSpotVolatility(long timestampMs, String symbol, double sigma1sUsd, double rollingRangeUsd, double rollingWhipsawUsd) {
                    this.lastSigma1s = sigma1sUsd;
                }

                @Override
                public void onSpotFlowToxicity(long timestampMs, String symbol, double crossVenueLeadUsd, double signedOfi5s, double signedToxicSurge) {
                    this.lastOfi5s = signedOfi5s;
                }
            }

            TradingStrategy nonSpotStrategy = new TradingStrategy() {
                @Override
                public String getName() {
                    return "NonSpotProbeStrategy";
                }

                @Override
                public void init(StrategyContext context) {
                }

                @Override
                public void reset() {
                }

                @Override
                public void onOrderBookQuote(OrderBookQuote quote) {
                }

                @Override
                public void onExecutionReport(ExecutionReport report) {
                }
            };

            IndicatorProbeStrategy defaultProbe = new IndicatorProbeStrategy();
            IndicatorProbeStrategy customProbe = new IndicatorProbeStrategy();
            PerformanceMetricsCalculator calc = new PerformanceMetricsCalculator();

            SpotTwapIndicatorConfig customTwapCfg = new SpotTwapIndicatorConfig(
                    0.20, 0.55, 0.25, 5_000.0, 50.0, 10_000.0, 5_000.0,
                    300_000L, 0.0001, 1.00, 0.00, 0.0010, 60_000L, 65_000L, 1_800_000L);
            FastSpotMicroIndicatorConfig customFastCfg = new FastSpotMicroIndicatorConfig(
                    0.25, 0.75, 1.00, 1.00, 1.00, 0.50, 0.20, 0.30,
                    5_000.0, 40.0, 1_000.0, 6_400.0, 500.0, 1_500.0, 30_000L, 25L, 65_000L, 1_800_000L);
            SpotVolatilityIndicatorConfig customVolCfg = new SpotVolatilityIndicatorConfig(
                    2_000L, 30.0, 240.0, 0.0045, 0.55, 30_000L, 6, 0.80, 0.45, 2.50);
            SpotFlowToxicityIndicatorConfig customToxCfg = new SpotFlowToxicityIndicatorConfig(
                    0.50, 0.50, 5_000.0, 50.0, 60_000.0, 4_000.0, 10_000.0, 1_000.0, 60_000.0, 8_000.0, 25_000.0, 5_000L);

            try (BacktestHistoryRepository sharedHistory = new BacktestHistoryRepository(
                    tempDir.resolve("history_ind_cfg.duckdb"), new ObjectMapper(), calc)) {
                BacktestEngine defaultEngine = new BacktestEngine(
                        localDataset,
                        new StrategyParameterService(new StrategyRegistry(Map.of(
                                defaultProbe.getName(), defaultProbe,
                                nonSpotStrategy.getName(), nonSpotStrategy))),
                        calc,
                        sharedHistory,
                        SpotTwapIndicatorConfig.defaults(),
                        FastSpotMicroIndicatorConfig.defaults(),
                        SpotVolatilityIndicatorConfig.defaults(),
                        SpotFlowToxicityIndicatorConfig.defaults(),
                        defaultProbe.getName(),
                        curDate,
                        10_000.0,
                        100L,
                        0L,
                        25L,
                        0L,
                        0.0,
                        0L,
                        0L,
                        0L,
                        0L);
                BacktestEngine customEngine = new BacktestEngine(
                        localDataset,
                        new StrategyParameterService(new StrategyRegistry(Map.of(
                                customProbe.getName(), customProbe,
                                nonSpotStrategy.getName(), nonSpotStrategy))),
                        calc,
                        sharedHistory,
                        customTwapCfg,
                        customFastCfg,
                        customVolCfg,
                        customToxCfg,
                        customProbe.getName(),
                        curDate,
                        10_000.0,
                        100L,
                        0L,
                        25L,
                        0L,
                        0.0,
                        0L,
                        0L,
                        0L,
                        0L);

                BacktestRunRequest probeReq = new BacktestRunRequest(
                        null, defaultProbe.getName(), "BTCUSDT", null, curDate, curDate,
                        false, 10_000.0, 100L, null, 25L, 0L, null, null, null, 0.0, 0L, 0L, 0L, null, false, false);
                BacktestResult defRes = defaultEngine.runBacktest(null, probeReq, BacktestProgressListener.NOOP);
                BacktestResult custRes = customEngine.runBacktest(null, probeReq, BacktestProgressListener.NOOP);

                // Verify genuine multi-venue indicator propagation into simulation callbacks:
                assertThat(defaultProbe.lastTwapAggSpot).isCloseTo(60_014.1, within(0.5));
                assertThat(customProbe.lastTwapAggSpot).isCloseTo(60_018.5, within(0.5));

                assertThat(defaultProbe.lastFastDirectSpot).isCloseTo(60_023.0, within(0.5));
                assertThat(customProbe.lastFastDirectSpot).isCloseTo(60_027.5, within(0.5));

                assertThat(defaultProbe.lastSigma1s).isLessThan(5.0);
                assertThat(customProbe.lastSigma1s).isGreaterThan(14.5);
                assertThat(defaultProbe.lastOfi5s).isFinite();
                assertThat(customProbe.lastOfi5s).isGreaterThan(defaultProbe.lastOfi5s);

                // Verify configHash isolation via first-class indicatorOverrides while keeping strategyParams/strategyOverrides 100% pure:
                assertThat(defRes.config().configHash()).isNotEqualTo(custRes.config().configHash());
                assertThat(custRes.mergedIntoExisting()).isFalse();
                assertThat(custRes.config().strategyOverrides()).isEmpty();
                assertThat(custRes.config().strategyParams().keySet()).noneMatch(k -> k.startsWith("_"));
                assertThat(custRes.config().indicatorOverrides())
                        .containsEntry("SpotTwapIndicator.binanceBaseWeight", 0.20)
                        .containsEntry("SpotTwapIndicator.coinbaseBaseWeight", 0.55)
                        .containsEntry("SpotTwapIndicator.krakenBaseWeight", 0.25)
                        .containsEntry("SpotTwapIndicator.baseWeightShare", 1.00)
                        .containsEntry("SpotTwapIndicator.volumeWeightShare", 0.00)
                        .containsEntry("SpotTwapIndicator.microVwapTauMs", 50.0)
                        .containsEntry("FastSpotMicroIndicator.coinbaseDirectWeight", 0.25)
                        .containsEntry("FastSpotMicroIndicator.krakenDirectWeight", 0.75)
                        .containsEntry("SpotVolatilityIndicator.minSigma1sBps", 2.50)
                        .containsEntry("SpotFlowToxicityIndicator.coinbaseDirectWeight", 0.50)
                        .containsEntry("SpotFlowToxicityIndicator.ofi5sTauMs", 4_000.0);

                // Verify non-spot strategies do not include unused indicator overrides:
                BacktestRunRequest nonSpotReq = new BacktestRunRequest(
                        null, nonSpotStrategy.getName(), "BTCUSDT", null, curDate, curDate,
                        false, 10_000.0, 100L, null, 25L, 0L, null, null, null, 0.0, 0L, 0L, 0L, null, false, false);
                BacktestResult nonSpotRes = customEngine.runBacktest(null, nonSpotReq, BacktestProgressListener.NOOP);
                assertThat(nonSpotRes.config().indicatorOverrides()).isEmpty();
                assertThat(nonSpotRes.config().strategyParams().keySet()).noneMatch(k -> k.startsWith("_"));
            }
        }
    }

    @Test
    @DisplayName("Should preserve initialCapitalUsd during tail-append merge so non-compounding sizing matches continuous run")
    void shouldPreserveInitialCapitalDuringTailAppendForNonCompoundingSizing(@TempDir Path tempDir) throws Exception {
        try (DuckDbSessionManager localDuckDb = new DuckDbSessionManager("256MB", 1, "target/test-data/duckdb-tmp")) {
            Path collectorDir = tempDir.resolve("collector_tail_cap");
            CollectorParquetDatasetService localDataset =
                    new CollectorParquetDatasetService(collectorDir.toString(), localDuckDb);

            String[] dates = {"2026-08-01", "2026-08-02"};
            long[] starts = {BASE_START, BASE_START + 86_400L};
            try (Connection conn = localDuckDb.openSession();
                 Statement stmt = conn.createStatement()) {
                for (int i = 0; i < dates.length; i++) {
                    long cStart = starts[i];
                    long cMs = cStart * 1_000L;
                    long cEndMs = (cStart + 900L) * 1_000L;
                    Path pmFile = localDataset.getPolymarketMarketFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, cStart);
                    Path twapFile = localDataset.getPolymarketCryptoTwap60sFile("BTCUSDT", dates[i]);
                    Files.createDirectories(pmFile.getParent());
                    Files.createDirectories(twapFile.getParent());

                    TypedClobParquetTestHelper.writeParquet(stmt, pmFile, List.of(
                            ClobRow.discovered(cMs - 5_000L, "up-" + i, "dn-" + i),
                            ClobRow.bookLevel(cMs + 10_000L, cMs + 9_990L, 1, true, true, 4900, 1_000.0),
                            ClobRow.bookLevel(cMs + 10_000L, cMs + 9_990L, 1, true, false, 5000, 1_000.0)
                    ));
                    String normTwap = twapFile.toAbsolutePath().toString().replace('\\', '/');
                    stmt.execute("COPY (SELECT * FROM (VALUES "
                            + "(" + cMs + "::UBIGINT, 1::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60000.0::DOUBLE, '60000.0'::VARCHAR, 60::INT, " + cMs + "::UBIGINT), "
                            + "(" + cEndMs + "::UBIGINT, 2::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60100.0::DOUBLE, '60100.0'::VARCHAR, 60::INT, " + cEndMs + "::UBIGINT)"
                            + ") AS t(ts, seq, symbol, source, twap_price, full_accuracy_twap_price, window_seconds, twap_timestamp)) TO '" + normTwap + "' (FORMAT PARQUET)");

                    TypedClobParquetTestHelper.ensureMinimalRequiredDayStreams(
                            stmt,
                            localDataset,
                            "BTCUSDT",
                            Timeframe.FIFTEEN_MINUTES,
                            dates[i],
                            (cStart - 7_200L) * 1_000L,
                            60_000.0,
                            List.of(GammaMetadataRow.of("BTCUSDT", cStart, 900L, "up-" + i, "dn-" + i, 60_000.0, 60_100.0))
                    );
                }
            }

            class NonCompoundingProbeStrategy implements TradingStrategy {
                private StrategyContext ctx;
                private boolean submittedInCandle = false;

                @Override
                public String getName() {
                    return "NonCompoundingProbeStrategy";
                }

                @Override
                public TradingStrategy createInstance() {
                    return new NonCompoundingProbeStrategy();
                }

                @Override
                public void init(StrategyContext context) {
                    this.ctx = context;
                }

                @Override
                public void reset() {
                    this.submittedInCandle = false;
                }

                @Override
                public void onCandleResolution(TradeDirection actualOutcome) {
                    this.submittedInCandle = false;
                }

                @Override
                public void onOrderBookQuote(OrderBookQuote quote) {
                    if (submittedInCandle || ctx == null || quote.bestAskUp() <= 0.0) {
                        return;
                    }
                    submittedInCandle = true;
                    double sizingEq = Math.min(ctx.getAccountBalanceUsd(), ctx.getInitialCapitalUsd());
                    int shares = (int) Math.floor((sizingEq * 0.20) / quote.bestAskUp());
                    ctx.getExecutionRouter().submitOrder(new OrderCommand(
                            "nc-" + quote.timestampMs(),
                            "pm-btc-15m",
                            "BTC-UP",
                            ctx.getTimeframe(),
                            "BUY",
                            java.math.BigDecimal.valueOf(quote.bestAskUp()),
                            java.math.BigDecimal.valueOf(shares),
                            OrderType.FAK
                    ));
                }

                @Override
                public void onExecutionReport(ExecutionReport report) {
                }
            }

            NonCompoundingProbeStrategy prototype = new NonCompoundingProbeStrategy();
            PerformanceMetricsCalculator calc = new PerformanceMetricsCalculator();
            try (BacktestHistoryRepository localHistory = new BacktestHistoryRepository(
                    tempDir.resolve("history_tail_cap.duckdb"), new ObjectMapper(), calc)) {
                BacktestEngine localEngine = new BacktestEngine(
                        localDataset,
                        new StrategyParameterService(new StrategyRegistry(Map.of(prototype.getName(), prototype))),
                        calc,
                        localHistory,
                        SpotTwapIndicatorConfig.defaults(),
                        FastSpotMicroIndicatorConfig.defaults(),
                        SpotVolatilityIndicatorConfig.defaults(),
                        SpotFlowToxicityIndicatorConfig.defaults(),
                        prototype.getName(),
                        "2026-08-01",
                        1_000.0,
                        0L,
                        0L,
                        0L,
                        0L,
                        0.0,
                        0L,
                        0L,
                        0L,
                        0L);

                // Step 1: Run Day 1 alone (400 sh @ $0.50 -> REDEEM $1.00 -> finalBalance grows above $1,000)
                BacktestResult day1 = localEngine.runBacktest(null, new BacktestRunRequest(
                        "Tail-Cap", prototype.getName(), "BTCUSDT", null, "2026-08-01", "2026-08-01",
                        false, 1_000.0, 0L, null, 0L, 0L, null, null, null, 0.0, 0L, 0L, 0L, null, false, false),
                        BacktestProgressListener.NOOP);
                assertThat(day1.trades()).hasSize(1);
                assertThat(day1.metrics().finalBalance()).isGreaterThan(1_150.0);

                // Step 2: Tail-append Day 2 onto Day 1
                BacktestResult appended = localEngine.runBacktest(null, new BacktestRunRequest(
                        null, prototype.getName(), "BTCUSDT", null, "2026-08-01", "2026-08-02",
                        false, 1_000.0, 0L, null, 0L, 0L, null, null, null, 0.0, 0L, 0L, 0L, null, false, false),
                        BacktestProgressListener.NOOP);
                assertThat(appended.mergedIntoExisting()).isTrue();
                assertThat(appended.trades()).hasSize(2);

                // Step 3: Compare against fresh continuous 2-day run
                BacktestResult continuous = localEngine.runBacktest(null, new BacktestRunRequest(
                        "Continuous-Cap", prototype.getName(), "BTCUSDT", null, "2026-08-01", "2026-08-02",
                        false, 1_000.0, 0L, null, 0L, 0L, null, null, null, 0.0, 0L, 0L, 0L, null, true, false),
                        BacktestProgressListener.NOOP);
                assertThat(appended.trades().get(1).shares())
                        .isCloseTo(400.0, within(1e-6))
                        .isCloseTo(continuous.trades().get(1).shares(), within(1e-6));
                assertThat(appended.metrics().totalNetPnl())
                        .isCloseTo(continuous.metrics().totalNetPnl(), within(1e-6));
            }
        }
    }

    @Test
    @DisplayName("Should execute 5-minute strategy against btc-updown-5m Parquet archives with 300s TWAP settlement")
    void shouldExecuteFiveMinuteStrategyAgainstUpdown5mArchives(@TempDir Path tempDir) throws Exception {
        try (DuckDbSessionManager localDuckDb = new DuckDbSessionManager("256MB", 1, "target/test-data/duckdb-tmp")) {
            Path collectorDir = tempDir.resolve("collector_5m");
            CollectorParquetDatasetService localDataset =
                    new CollectorParquetDatasetService(collectorDir.toString(), localDuckDb);

            String curDate = "2026-08-01";
            long c1Start = BASE_START;
            long c2Start = BASE_START + 300L;
            long c2End = c2Start + 300L;

            Path pm5File1 = localDataset.getPolymarketMarketFile("BTCUSDT", Timeframe.FIVE_MINUTES, c1Start);
            Path pm5File2 = localDataset.getPolymarketMarketFile("BTCUSDT", Timeframe.FIVE_MINUTES, c2Start);
            Path twapFile = localDataset.getPolymarketCryptoTwap60sFile("BTCUSDT", curDate);
            Files.createDirectories(pm5File1.getParent());
            Files.createDirectories(twapFile.getParent());

            try (Connection conn = localDuckDb.openSession();
                 Statement stmt = conn.createStatement()) {
                TypedClobParquetTestHelper.writeParquet(stmt, pm5File1, List.of(
                        ClobRow.discovered(c1Start * 1_000L - 2_000L, "up-5m-1", "dn-5m-1"),
                        ClobRow.bookLevel(c1Start * 1_000L + 5_000L, c1Start * 1_000L + 4_990L, 1, true, true, 4900, 500.0),
                        ClobRow.bookLevel(c1Start * 1_000L + 5_000L, c1Start * 1_000L + 4_990L, 1, true, false, 5000, 500.0)
                ));
                TypedClobParquetTestHelper.writeParquet(stmt, pm5File2, List.of(
                        ClobRow.discovered(c2Start * 1_000L - 2_000L, "up-5m-2", "dn-5m-2"),
                        ClobRow.bookLevel(c2Start * 1_000L + 5_000L, c2Start * 1_000L + 4_990L, 1, true, true, 4900, 500.0),
                        ClobRow.bookLevel(c2Start * 1_000L + 5_000L, c2Start * 1_000L + 4_990L, 1, true, false, 5000, 500.0)
                ));

                String normTwap = twapFile.toAbsolutePath().toString().replace('\\', '/');
                stmt.execute("COPY (SELECT * FROM (VALUES "
                        + "(" + (c1Start * 1_000L) + "::UBIGINT, 1::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60000.0::DOUBLE, '60000.0'::VARCHAR, 60::INT, " + (c1Start * 1_000L) + "::UBIGINT), "
                        + "(" + (c2Start * 1_000L) + "::UBIGINT, 2::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60080.0::DOUBLE, '60080.0'::VARCHAR, 60::INT, " + (c2Start * 1_000L) + "::UBIGINT), "
                        + "(" + (c2End * 1_000L) + "::UBIGINT, 3::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 59990.0::DOUBLE, '59990.0'::VARCHAR, 60::INT, " + (c2End * 1_000L) + "::UBIGINT)"
                        + ") AS t(ts, seq, symbol, source, twap_price, full_accuracy_twap_price, window_seconds, twap_timestamp)) TO '" + normTwap + "' (FORMAT PARQUET)");

                TypedClobParquetTestHelper.ensureMinimalRequiredDayStreams(
                        stmt,
                        localDataset,
                        "BTCUSDT",
                        Timeframe.FIVE_MINUTES,
                        curDate,
                        (c1Start - 7_200L) * 1_000L,
                        60_000.0,
                        List.of(
                                GammaMetadataRow.of("BTCUSDT", c1Start, 300L, "up-5m-1", "dn-5m-1", 60_000.0, 60_080.0),
                                GammaMetadataRow.of("BTCUSDT", c2Start, 300L, "up-5m-2", "dn-5m-2", 60_080.0, 59_990.0)
                        )
                );
            }

            TradingStrategy fiveMinStrategy = new TradingStrategy() {
                private StrategyContext ctx;
                private boolean submittedInCandle = false;

                @Override
                public String getName() {
                    return "FiveMinProbeStrategy";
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
                    this.submittedInCandle = false;
                }

                @Override
                public void onCandleResolution(TradeDirection actualOutcome) {
                    this.submittedInCandle = false;
                }

                @Override
                public void onOrderBookQuote(OrderBookQuote quote) {
                    if (submittedInCandle || ctx == null || quote.bestAskUp() <= 0.0) {
                        return;
                    }
                    assertThat(ctx.getTimeframe()).isEqualTo(Timeframe.FIVE_MINUTES);
                    submittedInCandle = true;
                    String tokenId = (quote.timestampMs() < c2Start * 1_000L) ? "up-5m-1" : "up-5m-2";
                    ctx.getExecutionRouter().submitOrder(new OrderCommand(
                            "m5-" + quote.timestampMs(),
                            "pm-btc-5m",
                            tokenId,
                            Timeframe.FIVE_MINUTES,
                            "BUY",
                            BigDecimal.valueOf(quote.bestAskUp()),
                            BigDecimal.valueOf(20.0),
                            OrderType.FAK
                    ));
                }

                @Override
                public void onExecutionReport(ExecutionReport report) {
                }
            };

            PerformanceMetricsCalculator calc = new PerformanceMetricsCalculator();
            try (BacktestHistoryRepository localHistory = new BacktestHistoryRepository(
                    tempDir.resolve("history_5m.duckdb"), new ObjectMapper(), calc)) {
                BacktestEngine localEngine = new BacktestEngine(
                        localDataset,
                        new StrategyParameterService(new StrategyRegistry(Map.of(fiveMinStrategy.getName(), fiveMinStrategy))),
                        calc,
                        localHistory,
                        SpotTwapIndicatorConfig.defaults(),
                        FastSpotMicroIndicatorConfig.defaults(),
                        SpotVolatilityIndicatorConfig.defaults(),
                        SpotFlowToxicityIndicatorConfig.defaults(),
                        fiveMinStrategy.getName(),
                        curDate,
                        1_000.0,
                        0L,
                        0L,
                        0L,
                        0L,
                        0.0,
                        0L,
                        0L,
                        0L,
                        0L);

                BacktestResult res = localEngine.runBacktest(null, new BacktestRunRequest(
                        "FiveMin Run", fiveMinStrategy.getName(), "BTCUSDT", "5m", null, null,
                        true, 1_000.0, 0L, null, 0L, 0L, null, null, null, 0.0, 0L, 0L, 0L, null, false, false),
                        BacktestProgressListener.NOOP);

                assertThat(res.totalMarkets()).isEqualTo(2);
                assertThat(res.marketPoints()).hasSize(2);
                assertThat(res.trades()).hasSize(2);
                // Candle 1: 60000 -> 60080 (UP wins), Candle 2: 60080 -> 59990 (DOWN wins -> UP loses)
                assertThat(res.trades().get(0).isWin()).isTrue();
                assertThat(res.trades().get(1).isWin()).isFalse();
                assertThat(res.config().timeframe()).isEqualTo("5m");
                assertThat(res.config().strategyParams().keySet()).noneMatch(k -> k.startsWith("_"));

                // Also verify configurable 15m-default strategy auto-adapts maxTauMs to 285000 when requested with timeframe="5m"
                StrategyParameterService realParamService = new StrategyParameterService(new StrategyRegistry(Map.of(
                        "AlmachMakerStrategy",
                        new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults())
                )));
                BacktestEngine real5mEngine = new BacktestEngine(
                        localDataset,
                        realParamService,
                        calc,
                        localHistory,
                        SpotTwapIndicatorConfig.defaults(),
                        FastSpotMicroIndicatorConfig.defaults(),
                        SpotVolatilityIndicatorConfig.defaults(),
                        SpotFlowToxicityIndicatorConfig.defaults(),
                        "AlmachMakerStrategy",
                        curDate,
                        1_000.0,
                        0L,
                        0L,
                        0L,
                        0L,
                        0.0,
                        0L,
                        0L,
                        0L,
                        0L);
                BacktestResult adaptedRes = real5mEngine.runBacktest(null, new BacktestRunRequest(
                        null, "AlmachMakerStrategy", "BTCUSDT", "5m", null, null,
                        true, 1_000.0, 0L, null, 0L, 0L, null, null, null, 0.0, 0L, 0L, 0L, null, true, false),
                        BacktestProgressListener.NOOP);
                assertThat(adaptedRes.label()).contains("[5m]");
                assertThat(adaptedRes.config().timeframe()).isEqualTo("5m");
                assertThat(adaptedRes.config().strategyParams()).containsEntry("timeframeCode", "5m");
                assertThat(adaptedRes.config().strategyParams()).containsEntry("maxTauMs", 285_000L);
            }
        }
    }

    @Test
    @DisplayName("Should fail fast before simulation when Gamma metadata or CEX spot files are missing")
    void shouldFailFastWhenRequiredDatasetFilesAreMissing() throws Exception {
        Path gammaFile = datasetService.getPolymarketMetadataFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, "2026-08-01");
        Files.deleteIfExists(gammaFile);

        BacktestRunRequest req = new BacktestRunRequest(
                null, "PolymarketOnlyStrategy", "BTCUSDT", null,
                "2026-08-01", "2026-08-01", false, 10000.0, null, null, null, null, null, null, null, null, null, null, null, null, false, false);
        assertThatThrownBy(() -> backtestEngine.runBacktest(null, req, BacktestProgressListener.NOOP))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Missing required backtest data")
                .hasMessageContaining("Polymarket Gamma metadata");
    }

    @Test
    @DisplayName("Should preserve cross-candle and post-final-candle late /ws/user maker fills across clearCandleSlice")
    void shouldPreserveCrossCandleAndPostFinalCandleLateUserWsMakerFills(@TempDir Path tempDir) throws Exception {
        try (DuckDbSessionManager localDuckDb = new DuckDbSessionManager("256MB", 1, "target/test-data/duckdb-tmp")) {
            Path collectorDir = tempDir.resolve("collector_late_ws");
            CollectorParquetDatasetService localDataset =
                    new CollectorParquetDatasetService(collectorDir.toString(), localDuckDb);

            String curDate = "2026-08-01";
            long c1Start = BASE_START;
            long c1End = c1Start + 300L;
            long c2Start = c1End;
            long c2End = c2Start + 300L;
            long c1StartMs = c1Start * 1_000L;
            long c1EndMs = c1End * 1_000L;
            long c2StartMs = c2Start * 1_000L;
            long c2EndMs = c2End * 1_000L;

            Path pm5File1 = localDataset.getPolymarketMarketFile("BTCUSDT", Timeframe.FIVE_MINUTES, c1Start);
            Path pm5File2 = localDataset.getPolymarketMarketFile("BTCUSDT", Timeframe.FIVE_MINUTES, c2Start);
            Path twapFile = localDataset.getPolymarketCryptoTwap60sFile("BTCUSDT", curDate);
            Files.createDirectories(pm5File1.getParent());
            Files.createDirectories(twapFile.getParent());

            try (Connection conn = localDuckDb.openSession();
                 Statement stmt = conn.createStatement()) {
                // Candle 1: resting UP bid @ 0.45 is hit at c1EndMs - 5ms; with default network=7ms + userWs=80ms,
                // /ws/user trade arrives at c1EndMs + 82ms (strictly AFTER c1EndMs and clearCandleSlice!)
                TypedClobParquetTestHelper.writeParquet(stmt, pm5File1, List.of(
                        ClobRow.discovered(c1StartMs - 2_000L, "up-late-1", "dn-late-1"),
                        ClobRow.bookLevel(c1StartMs + 5_000L, c1StartMs + 4_990L, 1, true, true, 4400, 100.0),
                        ClobRow.bookLevel(c1StartMs + 5_000L, c1StartMs + 4_990L, 1, true, false, 5200, 100.0),
                        ClobRow.lastTrade(c1EndMs - 5L, c1EndMs - 10L, 2, true, false, 4500, 20.0)
                ));
                // Candle 2 (final candle of run): resting UP bid @ 0.45 is hit at c2EndMs - 5ms;
                // /ws/user trade arrives at c2EndMs + 90ms (strictly AFTER the final candle ends!)
                TypedClobParquetTestHelper.writeParquet(stmt, pm5File2, List.of(
                        ClobRow.discovered(c2StartMs - 2_000L, "up-late-2", "dn-late-2"),
                        ClobRow.bookLevel(c2StartMs + 5_000L, c2StartMs + 4_990L, 1, true, true, 4400, 100.0),
                        ClobRow.bookLevel(c2StartMs + 5_000L, c2StartMs + 4_990L, 1, true, false, 5200, 100.0),
                        ClobRow.lastTrade(c2EndMs - 5L, c2EndMs - 10L, 2, true, false, 4500, 20.0)
                ));

                String normTwap = twapFile.toAbsolutePath().toString().replace('\\', '/');
                stmt.execute("COPY (SELECT * FROM (VALUES "
                        + "(" + c1StartMs + "::UBIGINT, 1::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60000.0::DOUBLE, '60000.0'::VARCHAR, 60::INT, " + c1StartMs + "::UBIGINT), "
                        + "(" + c2StartMs + "::UBIGINT, 2::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60100.0::DOUBLE, '60100.0'::VARCHAR, 60::INT, " + c2StartMs + "::UBIGINT), "
                        + "(" + c2EndMs + "::UBIGINT, 3::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 59900.0::DOUBLE, '59900.0'::VARCHAR, 60::INT, " + c2EndMs + "::UBIGINT)"
                        + ") AS t(ts, seq, symbol, source, twap_price, full_accuracy_twap_price, window_seconds, twap_timestamp)) TO '" + normTwap + "' (FORMAT PARQUET)");

                TypedClobParquetTestHelper.ensureMinimalRequiredDayStreams(
                        stmt,
                        localDataset,
                        "BTCUSDT",
                        Timeframe.FIVE_MINUTES,
                        curDate,
                        (c1Start - 7_200L) * 1_000L,
                        60_000.0,
                        List.of(
                                GammaMetadataRow.of("BTCUSDT", c1Start, 300L, "up-late-1", "dn-late-1", 60_000.0, 60_100.0),
                                GammaMetadataRow.of("BTCUSDT", c2Start, 300L, "up-late-2", "dn-late-2", 60_100.0, 59_900.0)
                        )
                );
            }

            TradingStrategy lateMakerStrategy = new TradingStrategy() {
                private StrategyContext ctx;
                private boolean placedInCandle = false;

                @Override
                public String getName() {
                    return "LateUserWsMakerProbeStrategy";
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
                    this.placedInCandle = false;
                }

                @Override
                public void onCandleResolution(TradeDirection actualOutcome) {
                    this.placedInCandle = false;
                }

                @Override
                public void onOrderBookQuote(OrderBookQuote quote) {
                    if (placedInCandle || ctx == null) {
                        return;
                    }
                    placedInCandle = true;
                    String tokenId = (quote.timestampMs() < c2StartMs) ? "up-late-1" : "up-late-2";
                    ctx.getExecutionRouter().submitOrder(new OrderCommand(
                            "late-mk-" + quote.timestampMs(),
                            "pm-btc-5m",
                            tokenId,
                            Timeframe.FIVE_MINUTES,
                            "BUY",
                            BigDecimal.valueOf(0.45),
                            BigDecimal.valueOf(20.0),
                            OrderType.GTC_POST_ONLY
                    ));
                }

                @Override
                public void onExecutionReport(ExecutionReport report) {
                }
            };

            PerformanceMetricsCalculator calc = new PerformanceMetricsCalculator();
            try (BacktestHistoryRepository localHistory = new BacktestHistoryRepository(
                    tempDir.resolve("history_late_ws.duckdb"), new ObjectMapper(), calc)) {
                BacktestEngine localEngine = new BacktestEngine(
                        localDataset,
                        new StrategyParameterService(new StrategyRegistry(Map.of(lateMakerStrategy.getName(), lateMakerStrategy))),
                        calc,
                        localHistory,
                        SpotTwapIndicatorConfig.defaults(),
                        FastSpotMicroIndicatorConfig.defaults(),
                        SpotVolatilityIndicatorConfig.defaults(),
                        SpotFlowToxicityIndicatorConfig.defaults(),
                        lateMakerStrategy.getName(),
                        curDate,
                        1_000.0,
                        100L,
                        0L,
                        25L,
                        80L,
                        0.0,
                        0L,
                        0L,
                        0L,
                        0L);

                // Out-of-range makerFeeRate fails fast identically to bot StrategyInstanceConfig
                assertThatThrownBy(() -> localEngine.runBacktest(null, new BacktestRunRequest(
                        "Invalid Fee", lateMakerStrategy.getName(), "BTCUSDT", "5m", null, null,
                        true, 1_000.0, 100L, null, 25L, 80L, "STATIC", null, null, -0.15, 0L, 0L, 0L, null, false, false),
                        BacktestProgressListener.NOOP))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("makerFeeRate");

                BacktestResult res = localEngine.runBacktest(null, new BacktestRunRequest(
                        "Late WS Maker Run", lateMakerStrategy.getName(), "BTCUSDT", "5m", null, null,
                        true, 1_000.0, 100L, null, 25L, 80L, "STATIC", null, null, 0.0, 0L, 0L, 0L, null, false, false),
                        BacktestProgressListener.NOOP);

                // BOTH late /ws/user maker fills (cross-candle on C1 AND post-final-candle on C2) MUST be preserved & settled!
                assertThat(res.trades()).hasSize(2);
                // Candle 1: UP wins -> 20 shares @ 0.45 -> +$11.00 net PnL
                assertThat(res.trades().get(0).intervalStartSec()).isEqualTo(c1Start);
                assertThat(res.trades().get(0).isWin()).isTrue();
                assertThat(res.trades().get(0).netPnl()).isCloseTo(11.0, within(1e-6));
                // Candle 2: DOWN wins -> UP loses -> 20 shares @ 0.45 -> -$9.00 net PnL
                assertThat(res.trades().get(1).intervalStartSec()).isEqualTo(c2Start);
                assertThat(res.trades().get(1).isWin()).isFalse();
                assertThat(res.trades().get(1).netPnl()).isCloseTo(-9.0, within(1e-6));

                // MarketEquityPoints attribute each late trade AND drained execution counters back to its originating candle
                assertThat(res.marketPoints()).hasSize(2);
                assertThat(res.marketPoints().get(0).tradesCount()).isEqualTo(1);
                assertThat(res.marketPoints().get(0).netPnl()).isCloseTo(11.0, within(1e-6));
                assertThat(res.marketPoints().get(0).ordersSubmitted()).isEqualTo(1);
                assertThat(res.marketPoints().get(0).ordersFilled()).isEqualTo(1);
                assertThat(res.marketPoints().get(0).fillEvents()).isEqualTo(1);
                assertThat(res.marketPoints().get(0).latePostCancelFills()).isEqualTo(1);
                assertThat(res.marketPoints().get(1).tradesCount()).isEqualTo(1);
                assertThat(res.marketPoints().get(1).netPnl()).isCloseTo(-9.0, within(1e-6));
                assertThat(res.marketPoints().get(1).ordersSubmitted()).isEqualTo(1);
                assertThat(res.marketPoints().get(1).ordersFilled()).isEqualTo(1);
                assertThat(res.marketPoints().get(1).fillEvents()).isEqualTo(1);
                assertThat(res.marketPoints().get(1).latePostCancelFills()).isEqualTo(1);
                assertThat(res.metrics().totalNetPnl()).isCloseTo(2.0, within(1e-6));

                // Exact conservation between SUM(marketPoints.*), result.executionMetrics(), and DuckDB compareRuns()
                var em = res.executionMetrics();
                assertThat(res.marketPoints().stream().mapToLong(MarketEquityPoint::ordersSubmitted).sum()).isEqualTo(em.ordersSubmitted());
                assertThat(res.marketPoints().stream().mapToLong(MarketEquityPoint::ordersFilled).sum()).isEqualTo(em.ordersFilled());
                assertThat(res.marketPoints().stream().mapToLong(MarketEquityPoint::fillEvents).sum()).isEqualTo(em.fillEvents());
                assertThat(res.marketPoints().stream().mapToLong(MarketEquityPoint::ordersCancelled).sum()).isEqualTo(em.ordersCancelled());
                assertThat(res.marketPoints().stream().mapToLong(MarketEquityPoint::ordersRejected).sum()).isEqualTo(em.ordersRejected());
                assertThat(res.marketPoints().stream().mapToLong(MarketEquityPoint::ordersRejectedLocal).sum()).isEqualTo(em.ordersRejectedLocal());
                assertThat(res.marketPoints().stream().mapToLong(MarketEquityPoint::latePostCancelFills).sum()).isEqualTo(em.latePostCancelFills());

                var compared = localHistory.compareRuns(
                        List.of(res.runId()),
                        BacktestHistoryRepository.EquityGranularity.MARKET,
                        null,
                        null);
                assertThat(compared.series().get(0).sliceExecutionMetrics()).isEqualTo(em);
            }
        }
    }

    @Test
    @DisplayName("Should reconcile drained execution counters across inter-market gaps, local rejects, and post-final-candle drains")
    void shouldReconcileDrainedExecutionCountersAcrossInterMarketGapAndPostFinalCandle(@TempDir Path tempDir) throws Exception {
        try (DuckDbSessionManager localDuckDb = new DuckDbSessionManager("256MB", 1, "target/test-data/duckdb-tmp")) {
            Path collectorDir = tempDir.resolve("collector_gap_drain");
            CollectorParquetDatasetService localDataset =
                    new CollectorParquetDatasetService(collectorDir.toString(), localDuckDb);

            String curDate = "2026-08-01";
            long c1Start = BASE_START;
            long c1End = c1Start + 300L;
            // Deliberate 5-minute inter-market gap so drainScheduledActionsAndReconcile executes before C3 warm-up
            long c3Start = c1End + 300L;
            long c3End = c3Start + 300L;
            long c1StartMs = c1Start * 1_000L;
            long c1EndMs = c1End * 1_000L;
            long c3StartMs = c3Start * 1_000L;
            long c3EndMs = c3End * 1_000L;

            Path pm5File1 = localDataset.getPolymarketMarketFile("BTCUSDT", Timeframe.FIVE_MINUTES, c1Start);
            Path pm5File3 = localDataset.getPolymarketMarketFile("BTCUSDT", Timeframe.FIVE_MINUTES, c3Start);
            Path twapFile = localDataset.getPolymarketCryptoTwap60sFile("BTCUSDT", curDate);
            Files.createDirectories(pm5File1.getParent());
            Files.createDirectories(twapFile.getParent());

            try (Connection conn = localDuckDb.openSession();
                 Statement stmt = conn.createStatement()) {
                TypedClobParquetTestHelper.writeParquet(stmt, pm5File1, List.of(
                        ClobRow.discovered(c1StartMs - 2_000L, "up-gap-1", "dn-gap-1"),
                        ClobRow.bookLevel(c1StartMs + 5_000L, c1StartMs + 4_990L, 1, true, true, 4400, 100.0),
                        ClobRow.bookLevel(c1StartMs + 5_000L, c1StartMs + 4_990L, 1, true, false, 5200, 100.0),
                        ClobRow.lastTrade(c1EndMs - 5L, c1EndMs - 10L, 2, true, false, 4500, 20.0)
                ));
                TypedClobParquetTestHelper.writeParquet(stmt, pm5File3, List.of(
                        ClobRow.discovered(c3StartMs - 2_000L, "up-gap-3", "dn-gap-3"),
                        ClobRow.bookLevel(c3StartMs + 5_000L, c3StartMs + 4_990L, 1, true, true, 4400, 100.0),
                        ClobRow.bookLevel(c3StartMs + 5_000L, c3StartMs + 4_990L, 1, true, false, 5200, 100.0),
                        ClobRow.lastTrade(c3EndMs - 5L, c3EndMs - 10L, 2, true, false, 4500, 20.0)
                ));

                String normTwap = twapFile.toAbsolutePath().toString().replace('\\', '/');
                stmt.execute("COPY (SELECT * FROM (VALUES "
                        + "(" + c1StartMs + "::UBIGINT, 1::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60000.0::DOUBLE, '60000.0'::VARCHAR, 60::INT, " + c1StartMs + "::UBIGINT), "
                        + "(" + c1EndMs + "::UBIGINT, 2::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60100.0::DOUBLE, '60100.0'::VARCHAR, 60::INT, " + c1EndMs + "::UBIGINT), "
                        + "(" + c3StartMs + "::UBIGINT, 3::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60100.0::DOUBLE, '60100.0'::VARCHAR, 60::INT, " + c3StartMs + "::UBIGINT), "
                        + "(" + c3EndMs + "::UBIGINT, 4::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 60200.0::DOUBLE, '60200.0'::VARCHAR, 60::INT, " + c3EndMs + "::UBIGINT)"
                        + ") AS t(ts, seq, symbol, source, twap_price, full_accuracy_twap_price, window_seconds, twap_timestamp)) TO '" + normTwap + "' (FORMAT PARQUET)");

                TypedClobParquetTestHelper.ensureMinimalRequiredDayStreams(
                        stmt,
                        localDataset,
                        "BTCUSDT",
                        Timeframe.FIVE_MINUTES,
                        curDate,
                        (c1Start - 7_200L) * 1_000L,
                        60_000.0,
                        List.of(
                                GammaMetadataRow.of("BTCUSDT", c1Start, 300L, "up-gap-1", "dn-gap-1", 60_000.0, 60_100.0),
                                GammaMetadataRow.of("BTCUSDT", c3Start, 300L, "up-gap-3", "dn-gap-3", 60_100.0, 60_200.0)
                        )
                );
            }

            TradingStrategy gapDrainStrategy = new TradingStrategy() {
                private StrategyContext ctx;
                private boolean placedInCandle = false;

                @Override
                public String getName() {
                    return "GapDrainMakerProbeStrategy";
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
                    this.placedInCandle = false;
                }

                @Override
                public void onCandleResolution(TradeDirection actualOutcome) {
                    this.placedInCandle = false;
                }

                @Override
                public void onOrderBookQuote(OrderBookQuote quote) {
                    if (placedInCandle || ctx == null) {
                        return;
                    }
                    placedInCandle = true;
                    boolean firstCandle = quote.timestampMs() < c3StartMs;
                    String tokenId = firstCandle ? "up-gap-1" : "up-gap-3";
                    if (firstCandle) {
                        // Intentionally below Polymarket 5-share minimum to trigger pre-submit local reject
                        ctx.getExecutionRouter().submitOrder(new OrderCommand(
                                "local-rej-" + quote.timestampMs(),
                                "pm-btc-5m",
                                tokenId,
                                Timeframe.FIVE_MINUTES,
                                "BUY",
                                BigDecimal.valueOf(0.45),
                                BigDecimal.valueOf(2.0),
                                OrderType.GTC_POST_ONLY
                        ));
                    }
                    ctx.getExecutionRouter().submitOrder(new OrderCommand(
                            "gap-mk-" + quote.timestampMs(),
                            "pm-btc-5m",
                            tokenId,
                            Timeframe.FIVE_MINUTES,
                            "BUY",
                            BigDecimal.valueOf(0.45),
                            BigDecimal.valueOf(20.0),
                            OrderType.GTC_POST_ONLY
                    ));
                }

                @Override
                public void onExecutionReport(ExecutionReport report) {
                }
            };

            PerformanceMetricsCalculator calc = new PerformanceMetricsCalculator();
            try (BacktestHistoryRepository localHistory = new BacktestHistoryRepository(
                    tempDir.resolve("history_gap_drain.duckdb"), new ObjectMapper(), calc)) {
                BacktestEngine localEngine = new BacktestEngine(
                        localDataset,
                        new StrategyParameterService(new StrategyRegistry(Map.of(gapDrainStrategy.getName(), gapDrainStrategy))),
                        calc,
                        localHistory,
                        SpotTwapIndicatorConfig.defaults(),
                        FastSpotMicroIndicatorConfig.defaults(),
                        SpotVolatilityIndicatorConfig.defaults(),
                        SpotFlowToxicityIndicatorConfig.defaults(),
                        gapDrainStrategy.getName(),
                        curDate,
                        1_000.0,
                        100L,
                        0L,
                        25L,
                        80L,
                        0.0,
                        0L,
                        0L,
                        0L,
                        0L);

                BacktestResult res = localEngine.runBacktest(null, new BacktestRunRequest(
                        "Gap Drain Run", gapDrainStrategy.getName(), "BTCUSDT", "5m", null, null,
                        true, 1_000.0, 100L, null, 25L, 80L, "STATIC", null, null, 0.0, 0L, 0L, 0L, null, false, false),
                        BacktestProgressListener.NOOP);

                assertThat(res.trades()).hasSize(2);
                assertThat(res.marketPoints()).hasSize(2);
                MarketEquityPoint p1 = res.marketPoints().get(0);
                MarketEquityPoint p3 = res.marketPoints().get(1);

                // Candle 1: drained across inter-market gap (plus 1 pre-submit local reject)
                assertThat(p1.ordersSubmitted()).isEqualTo(1);
                assertThat(p1.ordersFilled()).isEqualTo(1);
                assertThat(p1.fillEvents()).isEqualTo(1);
                assertThat(p1.ordersRejectedLocal()).isEqualTo(1);
                assertThat(p1.latePostCancelFills()).isEqualTo(1);

                // Candle 3: drained after final candle
                assertThat(p3.ordersSubmitted()).isEqualTo(1);
                assertThat(p3.ordersFilled()).isEqualTo(1);
                assertThat(p3.fillEvents()).isEqualTo(1);
                assertThat(p3.ordersRejectedLocal()).isZero();
                assertThat(p3.latePostCancelFills()).isEqualTo(1);

                var em = res.executionMetrics();
                assertThat(em.ordersSubmitted()).isEqualTo(2L);
                assertThat(em.ordersFilled()).isEqualTo(2L);
                assertThat(em.fillEvents()).isEqualTo(2L);
                assertThat(em.ordersRejectedLocal()).isEqualTo(1L);
                assertThat(em.latePostCancelFills()).isEqualTo(2L);

                var compared = localHistory.compareRuns(
                        List.of(res.runId()),
                        BacktestHistoryRepository.EquityGranularity.MARKET,
                        null,
                        null);
                assertThat(compared.series().get(0).sliceExecutionMetrics()).isEqualTo(em);
            }
        }
    }

    @Test
    @DisplayName("Should replay recorded price_to_beat_confirmed (event_code=5) at exact timestamp and fall back to Gamma metadata at +25s only on outage")
    void shouldReplayRecordedPriceToBeatConfirmedAtExactTimestampAndFallbackAt25sOnOutage(@TempDir Path tempDir) throws Exception {
        try (DuckDbSessionManager localDuckDb = new DuckDbSessionManager("256MB", 1, "target/test-data/duckdb-tmp")) {
            Path collectorDir = tempDir.resolve("collector_ptb");
            CollectorParquetDatasetService localDataset =
                    new CollectorParquetDatasetService(collectorDir.toString(), localDuckDb);

            String curDate = "2026-08-01";
            long c1Start = BASE_START;
            long c1End = c1Start + 300L;
            long c2Start = c1End;
            long c2End = c2Start + 300L;
            long c1StartMs = c1Start * 1_000L;
            long c2StartMs = c2Start * 1_000L;

            Path pm5File1 = localDataset.getPolymarketMarketFile("BTCUSDT", Timeframe.FIVE_MINUTES, c1Start);
            Path pm5File2 = localDataset.getPolymarketMarketFile("BTCUSDT", Timeframe.FIVE_MINUTES, c2Start);
            Files.createDirectories(pm5File1.getParent());

            try (Connection conn = localDuckDb.openSession();
                 Statement stmt = conn.createStatement()) {
                // Candle 1: has recorded event_code=5 at +16s with priceToBeat=60_012.34 (metadata has 60_099.00 -> must NOT overwrite at +25s!)
                TypedClobParquetTestHelper.writeParquet(stmt, pm5File1, List.of(
                        ClobRow.discovered(c1StartMs - 2_000L, "up-ptb-1", "dn-ptb-1"),
                        ClobRow.bookLevel(c1StartMs + 5_000L, c1StartMs + 4_990L, 1, true, true, 4900, 100.0),
                        ClobRow.bookLevel(c1StartMs + 5_000L, c1StartMs + 4_990L, 1, true, false, 5100, 100.0),
                        ClobRow.priceToBeatConfirmed(c1StartMs + 16_000L, c1Start, 2, 60_012.34),
                        ClobRow.priceChange(c1StartMs + 20_000L, c1StartMs + 19_990L, 3, true, true, 4900, 110.0),
                        ClobRow.priceChange(c1StartMs + 30_000L, c1StartMs + 29_990L, 4, true, true, 4900, 120.0)
                ));
                // Candle 2: NO event_code=5 (simulated Gamma/collector outage) -> must wait until +25s fallback to apply metadata 60_250.00!
                TypedClobParquetTestHelper.writeParquet(stmt, pm5File2, List.of(
                        ClobRow.discovered(c2StartMs - 2_000L, "up-ptb-2", "dn-ptb-2"),
                        ClobRow.bookLevel(c2StartMs + 5_000L, c2StartMs + 4_990L, 1, true, true, 4900, 100.0),
                        ClobRow.bookLevel(c2StartMs + 5_000L, c2StartMs + 4_990L, 1, true, false, 5100, 100.0),
                        ClobRow.priceChange(c2StartMs + 20_000L, c2StartMs + 19_990L, 2, true, true, 4900, 110.0),
                        ClobRow.priceChange(c2StartMs + 30_000L, c2StartMs + 29_990L, 3, true, true, 4900, 120.0)
                ));

                TypedClobParquetTestHelper.ensureMinimalRequiredDayStreams(
                        stmt,
                        localDataset,
                        "BTCUSDT",
                        Timeframe.FIVE_MINUTES,
                        curDate,
                        (c1Start - 7_200L) * 1_000L,
                        60_000.0,
                        List.of(
                                GammaMetadataRow.of("BTCUSDT", c1Start, 300L, "up-ptb-1", "dn-ptb-1", 60_099.00, 60_150.0),
                                GammaMetadataRow.of("BTCUSDT", c2Start, 300L, "up-ptb-2", "dn-ptb-2", 60_250.00, 60_300.0)
                        )
                );
            }

            Map<Long, Double> targetPriceAtQuoteTs = new java.util.LinkedHashMap<>();
            List<double[]> targetCallbacks = new ArrayList<>();
            TradingStrategy probeStrategy = new TradingStrategy() {
                private double observedTargetPrice = 0.0;

                @Override
                public String getName() {
                    return "PriceToBeatTimingProbeStrategy";
                }

                @Override
                public Timeframe getTimeframe() {
                    return Timeframe.FIVE_MINUTES;
                }

                @Override
                public void init(StrategyContext context) {
                }

                @Override
                public void onPolymarketCryptoTwap60s(
                        long timestampMs,
                        String symbol,
                        String source,
                        double twapPrice,
                        int windowSeconds,
                        long twapTimestampMs) {
                    if ("gamma-api".equals(source)) {
                        observedTargetPrice = twapPrice;
                        targetCallbacks.add(new double[]{timestampMs, twapPrice});
                    }
                }

                @Override
                public void onCandleResolution(TradeDirection actualOutcome) {
                    observedTargetPrice = 0.0;
                }

                @Override
                public void onOrderBookQuote(OrderBookQuote quote) {
                    targetPriceAtQuoteTs.put(quote.timestampMs(), observedTargetPrice);
                }

                @Override
                public void onExecutionReport(ExecutionReport report) {
                }
            };

            PerformanceMetricsCalculator calc = new PerformanceMetricsCalculator();
            try (BacktestHistoryRepository localHistory = new BacktestHistoryRepository(
                    tempDir.resolve("history_ptb.duckdb"), new ObjectMapper(), calc)) {
                BacktestEngine ptbEngine = new BacktestEngine(
                        localDataset,
                        new StrategyParameterService(new StrategyRegistry(Map.of(probeStrategy.getName(), probeStrategy))),
                        calc,
                        localHistory,
                        SpotTwapIndicatorConfig.defaults(),
                        FastSpotMicroIndicatorConfig.defaults(),
                        SpotVolatilityIndicatorConfig.defaults(),
                        SpotFlowToxicityIndicatorConfig.defaults(),
                        probeStrategy.getName(),
                        curDate,
                        1_000.0,
                        0L,
                        0L,
                        0L,
                        0L,
                        0.0,
                        0L,
                        0L,
                        0L,
                        25L);

                BacktestResult res = ptbEngine.runBacktest(null, new BacktestRunRequest(
                        "PTB Replay Run", probeStrategy.getName(), "BTCUSDT", "5m", null, null,
                        true, 1_000.0, 0L, null, 0L, 0L, "STATIC", null, null, 0.0, 0L, 0L, 0L, null, false, false),
                        BacktestProgressListener.NOOP);

                assertThat(res.marketPoints()).hasSize(2);
                // Candle 1: at +5s no target price yet; at +16s event_code=5 confirms 60_012.34; +25s fallback suppressed!
                assertThat(targetPriceAtQuoteTs.get(c1StartMs + 5_000L)).isCloseTo(0.0, within(1e-9));
                assertThat(targetPriceAtQuoteTs.get(c1StartMs + 20_000L)).isCloseTo(60_012.34, within(1e-6));
                assertThat(targetPriceAtQuoteTs.get(c1StartMs + 30_000L)).isCloseTo(60_012.34, within(1e-6));

                // Candle 2: no event_code=5 -> at +5s and +20s still 0.0; at +25s metadata fallback applies 60_250.00!
                assertThat(targetPriceAtQuoteTs.get(c2StartMs + 5_000L)).isCloseTo(0.0, within(1e-9));
                assertThat(targetPriceAtQuoteTs.get(c2StartMs + 20_000L)).isCloseTo(0.0, within(1e-9));
                assertThat(targetPriceAtQuoteTs.get(c2StartMs + 30_000L)).isCloseTo(60_250.00, within(1e-6));

                assertThat(targetCallbacks).hasSize(2);
                assertThat((long) targetCallbacks.get(0)[0]).isEqualTo(c1StartMs + 16_000L);
                assertThat(targetCallbacks.get(0)[1]).isCloseTo(60_012.34, within(1e-6));
                assertThat((long) targetCallbacks.get(1)[0]).isEqualTo(c2StartMs + 25_000L);
                assertThat(targetCallbacks.get(1)[1]).isCloseTo(60_250.00, within(1e-6));
            }
        }
    }

    @Test
    @DisplayName("Should propagate late cross-candle trade PnL to all subsequent MarketEquityPoints and report totalMarkets == evaluatedCount")
    void shouldPropagateLateTradeNetPnlToSubsequentMarketEquityPoints(@TempDir Path tempDir) throws Exception {
        try (DuckDbSessionManager localDuckDb = new DuckDbSessionManager("256MB", 1, "target/test-data/duckdb-tmp")) {
            Path collectorDir = tempDir.resolve("collector_late_pnl_prop");
            CollectorParquetDatasetService localDataset =
                    new CollectorParquetDatasetService(collectorDir.toString(), localDuckDb);

            String curDate = "2026-08-01";
            long c1Start = BASE_START;
            long c2Start = c1Start + 300L;
            long c3Start = c2Start + 300L;
            long c1Ms = c1Start * 1_000L;
            long c2Ms = c2Start * 1_000L;
            long c3Ms = c3Start * 1_000L;

            Path pmFile1 = localDataset.getPolymarketMarketFile("BTCUSDT", Timeframe.FIVE_MINUTES, c1Start);
            Path pmFile2 = localDataset.getPolymarketMarketFile("BTCUSDT", Timeframe.FIVE_MINUTES, c2Start);
            Path pmFile3 = localDataset.getPolymarketMarketFile("BTCUSDT", Timeframe.FIVE_MINUTES, c3Start);
            Files.createDirectories(pmFile1.getParent());

            try (Connection conn = localDuckDb.openSession();
                 Statement stmt = conn.createStatement()) {
                // Candle 1: maker UP bid @ 0.40 fills via last_trade at c1End - 1s; with userWsLatencyMs=310s, push arrives inside Candle 3!
                TypedClobParquetTestHelper.writeParquet(stmt, pmFile1, List.of(
                        ClobRow.discovered(c1Ms - 2_000L, "up-c1", "dn-c1"),
                        ClobRow.bookLevel(c1Ms + 10_000L, c1Ms + 9_990L, 1, true, true, 4000, 10.0),
                        ClobRow.bookLevel(c1Ms + 10_000L, c1Ms + 9_990L, 1, true, false, 6000, 100.0),
                        ClobRow.lastTrade(c1Ms + 299_000L, c1Ms + 298_990L, 2, true, false, 4000, 30.0)
                ));
                // Candle 2: no trades at all (must receive +6.0 propagation when Candle 1's late trade settles inside Candle 3)
                TypedClobParquetTestHelper.writeParquet(stmt, pmFile2, List.of(
                        ClobRow.discovered(c2Ms - 2_000L, "up-c2", "dn-c2"),
                        ClobRow.bookLevel(c2Ms + 10_000L, c2Ms + 9_990L, 1, true, true, 4900, 100.0),
                        ClobRow.bookLevel(c2Ms + 10_000L, c2Ms + 9_990L, 1, true, false, 5100, 100.0)
                ));
                // Candle 3: book update at +20s after Candle 1's delayed /ws/user fill arrives at c1Ms + 609s (= c3Ms + 9s)
                TypedClobParquetTestHelper.writeParquet(stmt, pmFile3, List.of(
                        ClobRow.discovered(c3Ms - 2_000L, "up-c3", "dn-c3"),
                        ClobRow.bookLevel(c3Ms + 5_000L, c3Ms + 4_990L, 1, true, true, 4900, 100.0),
                        ClobRow.bookLevel(c3Ms + 5_000L, c3Ms + 4_990L, 1, true, false, 5100, 100.0),
                        ClobRow.priceChange(c3Ms + 20_000L, c3Ms + 19_990L, 2, true, true, 4900, 120.0)
                ));

                TypedClobParquetTestHelper.ensureMinimalRequiredDayStreams(
                        stmt,
                        localDataset,
                        "BTCUSDT",
                        Timeframe.FIVE_MINUTES,
                        curDate,
                        (c1Start - 7_200L) * 1_000L,
                        60_000.0,
                        List.of(
                                GammaMetadataRow.of("BTCUSDT", c1Start, 300L, "up-c1", "dn-c1", 60_000.0, 60_100.0),
                                GammaMetadataRow.of("BTCUSDT", c2Start, 300L, "up-c2", "dn-c2", 60_100.0, 60_050.0),
                                GammaMetadataRow.of("BTCUSDT", c3Start, 300L, "up-c3", "dn-c3", 60_050.0, 60_120.0)
                        )
                );
            }

            TradingStrategy lateMakerStrategy = new TradingStrategy() {
                private StrategyContext ctx;
                private boolean placed;

                @Override
                public String getName() {
                    return "LateMakerPropagateStrategy";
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
                public void onOrderBookQuote(OrderBookQuote quote) {
                    if (!placed && quote.timestampMs() < c2Ms && !Double.isNaN(quote.bestBidUp())) {
                        placed = true;
                        ctx.getExecutionRouter().submitOrder(new OrderCommand(
                                "late-mk-1",
                                "mkt-1",
                                "up-c1",
                                Timeframe.FIVE_MINUTES,
                                "BUY",
                                BigDecimal.valueOf(0.40),
                                BigDecimal.valueOf(10.0),
                                OrderType.GTC_POST_ONLY
                        ));
                    }
                }

                @Override
                public void onExecutionReport(ExecutionReport report) {
                }
            };

            PerformanceMetricsCalculator calc = new PerformanceMetricsCalculator();
            try (BacktestHistoryRepository localHistory = new BacktestHistoryRepository(
                    tempDir.resolve("history_late_prop.duckdb"), new ObjectMapper(), calc)) {
                BacktestEngine lateEngine = new BacktestEngine(
                        localDataset,
                        new StrategyParameterService(new StrategyRegistry(Map.of(lateMakerStrategy.getName(), lateMakerStrategy))),
                        calc,
                        localHistory,
                        SpotTwapIndicatorConfig.defaults(),
                        FastSpotMicroIndicatorConfig.defaults(),
                        SpotVolatilityIndicatorConfig.defaults(),
                        SpotFlowToxicityIndicatorConfig.defaults(),
                        lateMakerStrategy.getName(),
                        curDate,
                        1_000.0,
                        0L,
                        0L,
                        0L,
                        310_000L,
                        0.0,
                        0L,
                        0L,
                        0L,
                        25L);

                BacktestResult res = lateEngine.runBacktest(null, new BacktestRunRequest(
                        "Late PnL Prop", lateMakerStrategy.getName(), "BTCUSDT", "5m", null, null,
                        true, 1_000.0, 0L, null, 0L, 310_000L, "STATIC", null, null, 0.0, 0L, 0L, 0L, null, false, false),
                        BacktestProgressListener.NOOP);

                assertThat(res.totalMarkets()).isEqualTo(res.marketPoints().size()).isEqualTo(3);
                assertThat(res.trades()).hasSize(1);
                // 10 shares bought @ 0.40, UP won -> payout 10.0, cost 4.0, netPnl = +6.0
                assertThat(res.trades().get(0).intervalStartSec()).isEqualTo(c1Start);
                assertThat(res.trades().get(0).netPnl()).isCloseTo(6.0, within(1e-6));
                assertThat(res.marketPoints().get(0).balanceAfter()).isCloseTo(1_006.0, within(1e-6));
                // Candle 2 point (emitted BEFORE Candle 1's delayed fill arrived in Candle 3) MUST have +6.0 propagated!
                assertThat(res.marketPoints().get(1).balanceAfter()).isCloseTo(1_006.0, within(1e-6));
                assertThat(res.marketPoints().get(2).balanceAfter()).isCloseTo(1_006.0, within(1e-6));
                assertThat(res.metrics().finalBalance()).isCloseTo(1_006.0, within(1e-6));
            }
        }
    }
}
