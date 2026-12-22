package cz.polymarket.bot.backtest.service;

import cz.polymarket.bot.backtest.TypedClobParquetTestHelper;
import cz.polymarket.bot.backtest.TypedClobParquetTestHelper.ClobRow;
import cz.polymarket.bot.backtest.TypedClobParquetTestHelper.GammaMetadataRow;
import cz.polymarket.bot.backtest.data.CollectorMarketMetadata;
import cz.polymarket.bot.backtest.data.DatasetSymbolSummary;
import cz.polymarket.bot.backtest.service.CollectorParquetDatasetService.DatasetValidationResult;
import cz.polymarket.bot.backtest.service.CollectorParquetDatasetService.DailyOrderLatencyData;
import cz.polymarket.bot.backtest.service.CollectorParquetDatasetService.DateBounds;
import cz.polymarket.bot.backtest.service.CollectorParquetDatasetService.GammaMarketPrices;
import cz.polymarket.bot.domain.Timeframe;
import cz.polymarket.bot.engine.ReplayClobLatencyModel;
import cz.polymarket.bot.strategy.TradeDirection;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

class CollectorParquetDatasetServiceTest {

    @Test
    @DisplayName("Should discover market files purely by filename timestamp without reading Parquet metadata")
    void shouldDiscoverMarketsByFilenameTimestampWithoutReadingParquet(@TempDir Path tempDir) throws Exception {
        try (DuckDbSessionManager duckDb = new DuckDbSessionManager("256MB", 1, "target/test-data/duckdb-tmp")) {
            CollectorParquetDatasetService service = new CollectorParquetDatasetService(tempDir.toString(), duckDb);

            long beforeRange = 1785542400L - 900L; // 2026-07-31 23:45:00 UTC
            long c1Start = 1785542400L;            // 2026-08-01 00:00:00 UTC
            long c2Start = c1Start + 900L;         // 2026-08-01 00:15:00 UTC
            long afterRange = 1785628800L;         // 2026-08-02 00:00:00 UTC

            Path pmFileBefore = service.getPolymarketMarketFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, beforeRange);
            Path pmFileC1 = service.getPolymarketMarketFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, c1Start);
            Path pmFileC2 = service.getPolymarketMarketFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, c2Start);
            Path pmFileAfter = service.getPolymarketMarketFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, afterRange);
            Files.createDirectories(pmFileBefore.getParent());
            Files.createDirectories(pmFileC1.getParent());
            Files.createDirectories(pmFileAfter.getParent());

            // Non-date directories and root-level files should be ignored cleanly
            Files.createDirectories(service.getPolymarketMarketDir("BTCUSDT", Timeframe.FIFTEEN_MINUTES).resolve("ignored-subdir"));

            // Create empty dummy files (not valid Parquet) to prove discoverMarkets does NOT read file contents
            Files.writeString(pmFileBefore, "dummy");
            Files.writeString(pmFileC2, "dummy");
            Files.writeString(pmFileC1, "dummy");
            Files.writeString(pmFileAfter, "dummy");

            List<CollectorMarketMetadata> markets = service.discoverMarkets(
                    "BTCUSDT", Timeframe.FIFTEEN_MINUTES, "2026-08-01", "2026-08-01");
            assertThat(markets).hasSize(2);

            CollectorMarketMetadata m1 = markets.get(0);
            assertThat(m1.tStart()).isEqualTo(c1Start);
            assertThat(m1.tEnd()).isEqualTo(c1Start + 900L);
            assertThat(m1.dateStr()).isEqualTo("2026-08-01");
            assertThat(m1.datetimeUtc()).isEqualTo("2026-08-01T00:00:00Z");
            assertThat(m1.upTokenId()).isNull();
            assertThat(m1.downTokenId()).isNull();
            assertThat(m1.twapOpen()).isNaN();
            assertThat(m1.twapClose()).isNaN();
            assertThat(m1.actualOutcome()).isNull();

            CollectorMarketMetadata m2 = markets.get(1);
            assertThat(m2.tStart()).isEqualTo(c2Start);
            assertThat(m2.tEnd()).isEqualTo(c2Start + 900L);
            assertThat(m2.upTokenId()).isNull();
            assertThat(m2.downTokenId()).isNull();
            assertThat(m2.twapOpen()).isNaN();
            assertThat(m2.twapClose()).isNaN();
            assertThat(m2.actualOutcome()).isNull();

            // Also verify 5-minute market discovery (tEnd = tStart + 300s) and fail-fast null checks
            long m5Start1 = 1785542400L;
            long m5Start2 = m5Start1 + 300L;
            Path pm5File1 = service.getPolymarketMarketFile("BTCUSDT", Timeframe.FIVE_MINUTES, m5Start1);
            Path pm5File2 = service.getPolymarketMarketFile("BTCUSDT", Timeframe.FIVE_MINUTES, m5Start2);
            Files.createDirectories(pm5File1.getParent());
            Files.writeString(pm5File1, "dummy");
            Files.writeString(pm5File2, "dummy");

            List<CollectorMarketMetadata> markets5m = service.discoverMarkets(
                    "BTCUSDT", Timeframe.FIVE_MINUTES, "2026-08-01", "2026-08-01");
            assertThat(markets5m).hasSize(2);
            assertThat(markets5m.get(0).tStart()).isEqualTo(m5Start1);
            assertThat(markets5m.get(0).tEnd()).isEqualTo(m5Start1 + 300L);
            assertThat(markets5m.get(1).tStart()).isEqualTo(m5Start2);
            assertThat(markets5m.get(1).tEnd()).isEqualTo(m5Start2 + 300L);

            assertThatThrownBy(() -> service.discoverMarkets("BTCUSDT", null, "2026-08-01", "2026-08-01"))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    @DisplayName("Should lazily load typed CLOB header and evaluate outcome strictly from 60s TWAP open vs close")
    void shouldLazyLoadTypedHeaderAndEvaluateOutcomeStrictlyFromTwap(@TempDir Path tempDir) throws Exception {
        try (DuckDbSessionManager duckDb = new DuckDbSessionManager("256MB", 1, "target/test-data/duckdb-tmp")) {
            CollectorParquetDatasetService service = new CollectorParquetDatasetService(tempDir.toString(), duckDb);

            long c1Start = 1785542400L;        // 2026-08-01 00:00:00 UTC (valid UP: 60000 -> 60120)
            long c2Start = c1Start + 900L;     // 2026-08-01 00:15:00 UTC (valid DOWN: 60120 -> 59950)
            long c3Start = c2Start + 900L;     // 2026-08-01 00:30:00 UTC (valid UP on tie: 59950 -> 59950)
            long c4Start = c3Start + 900L;     // 2026-08-01 00:45:00 UTC (missing event_code = 0 token IDs)
            long c5Start = c4Start + 900L;     // 2026-08-01 01:00:00 UTC (missing twapClose)
            long c6Start = c5Start + 900L;     // 2026-08-01 01:15:00 UTC (missing twapOpen)

            Path pmDayDir = service.getPolymarketMarketDayDir("BTCUSDT", Timeframe.FIFTEEN_MINUTES, "2026-08-01");
            Path twapDir = service.getPolymarketCryptoTwap60sDir("BTCUSDT");
            Files.createDirectories(pmDayDir);
            Files.createDirectories(twapDir);

            Path pmFile1 = service.getPolymarketMarketFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, c1Start);
            Path pmFile2 = service.getPolymarketMarketFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, c2Start);
            Path pmFile3 = service.getPolymarketMarketFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, c3Start);
            Path pmFile4 = service.getPolymarketMarketFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, c4Start);
            Path pmFile5 = service.getPolymarketMarketFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, c5Start);
            Path pmFile6 = service.getPolymarketMarketFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, c6Start);
            Path twapFile = service.getPolymarketCryptoTwap60sFile("BTCUSDT", "2026-08-01");

            try (Connection conn = duckDb.openSession();
                 Statement stmt = conn.createStatement()) {

                TypedClobParquetTestHelper.writeParquet(stmt, pmFile1, List.of(
                        ClobRow.discovered(c1Start * 1000L - 5000L, "10001", "10002")
                ));
                TypedClobParquetTestHelper.writeParquet(stmt, pmFile2, List.of(
                        ClobRow.discovered(c2Start * 1000L - 5000L, "20001", "20002")
                ));
                TypedClobParquetTestHelper.writeParquet(stmt, pmFile3, List.of(
                        ClobRow.discovered(c3Start * 1000L - 5000L, "30001", "30002")
                ));
                // c4: missing market_discovered (event_code = 0)
                TypedClobParquetTestHelper.writeParquet(stmt, pmFile4, List.of(
                        ClobRow.emptyBook(c4Start * 1000L + 1000L, c4Start * 1000L + 990L, 4, true)
                ));
                // c5: has market_discovered and twapOpen at c5Start, but no twapClose at c5Start + 900
                TypedClobParquetTestHelper.writeParquet(stmt, pmFile5, List.of(
                        ClobRow.discovered(c5Start * 1000L - 5000L, "50001", "50002")
                ));
                // c6: has market_discovered, but no twapOpen at c6Start
                TypedClobParquetTestHelper.writeParquet(stmt, pmFile6, List.of(
                        ClobRow.discovered(c6Start * 1000L - 5000L, "60001", "60002")
                ));

                // Deliberately put different TWAP values in twap_60s to prove loadMarketMetadata relies strictly on Gamma metadata
                String normTwap = twapFile.toAbsolutePath().toString().replace('\\', '/');
                stmt.execute("COPY (SELECT * FROM (VALUES " +
                        "(" + (c1Start * 1000L) + "::UBIGINT, 1::UBIGINT, 'btcusd'::VARCHAR, 'chainlink'::VARCHAR, 99999.0::DOUBLE, '99999.0'::VARCHAR, 60::INT, " + (c1Start * 1000L) + "::UBIGINT)" +
                        ") AS t(ts, seq, symbol, source, twap_price, full_accuracy_twap_price, window_seconds, twap_timestamp)) " +
                        "TO '" + normTwap + "' (FORMAT PARQUET)");

                Path metadataFile = service.getPolymarketMetadataFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, "2026-08-01");
                TypedClobParquetTestHelper.writeGammaMetadataParquet(stmt, metadataFile, List.of(
                        GammaMetadataRow.of("BTCUSDT", c1Start, 900L, "10001", "10002", 60000.0, 60120.0),
                        GammaMetadataRow.of("BTCUSDT", c2Start, 900L, "20001", "20002", 60120.0, 59950.0),
                        GammaMetadataRow.of("BTCUSDT", c3Start, 900L, "30001", "30002", 59950.0, 59950.0),
                        GammaMetadataRow.of("BTCUSDT", c4Start, 900L, "40001", "40002", 59950.0, 60010.0),
                        new GammaMetadataRow(c5Start, c5Start + 900L, "btc-updown-15m-" + c5Start, "cond-" + c5Start, "50001", "50002", 60010.0, Double.NaN, "UP", false),
                        new GammaMetadataRow(c6Start, c6Start + 900L, "btc-updown-15m-" + c6Start, "cond-" + c6Start, "60001", "60002", Double.NaN, 60080.0, "UP", true)
                ));
            }

            List<CollectorMarketMetadata> discovered = service.discoverMarkets(
                    "BTCUSDT", Timeframe.FIFTEEN_MINUTES, "2026-08-01", "2026-08-01");
            assertThat(discovered).hasSize(6);

            Map<Long, GammaMarketPrices> gammaMetadata = service.loadDailyGammaMetadata(
                    "BTCUSDT", Timeframe.FIFTEEN_MINUTES, "2026-08-01");

            Optional<CollectorMarketMetadata> loaded1 = service.loadMarketMetadata(discovered.get(0), gammaMetadata);
            assertThat(loaded1).isPresent();
            CollectorMarketMetadata m1 = loaded1.get();
            assertThat(m1.upTokenId()).isEqualTo("10001");
            assertThat(m1.downTokenId()).isEqualTo("10002");
            assertThat(m1.twapOpen()).isCloseTo(60000.0, within(0.01));
            assertThat(m1.twapClose()).isCloseTo(60120.0, within(0.01));
            assertThat(m1.actualOutcome()).isEqualTo(TradeDirection.UP);

            Optional<CollectorMarketMetadata> loaded2 = service.loadMarketMetadata(discovered.get(1), gammaMetadata);
            assertThat(loaded2).isPresent();
            CollectorMarketMetadata m2 = loaded2.get();
            assertThat(m2.upTokenId()).isEqualTo("20001");
            assertThat(m2.downTokenId()).isEqualTo("20002");
            assertThat(m2.twapOpen()).isCloseTo(60120.0, within(0.01));
            assertThat(m2.twapClose()).isCloseTo(59950.0, within(0.01));
            assertThat(m2.actualOutcome()).isEqualTo(TradeDirection.DOWN);

            Optional<CollectorMarketMetadata> loaded3 = service.loadMarketMetadata(discovered.get(2), gammaMetadata);
            assertThat(loaded3).isPresent();
            assertThat(loaded3.get().actualOutcome()).isEqualTo(TradeDirection.UP);

            // Missing token IDs -> skipped
            assertThat(service.loadMarketMetadata(discovered.get(3), gammaMetadata)).isEmpty();
            // Missing finalPrice -> skipped
            assertThat(service.loadMarketMetadata(discovered.get(4), gammaMetadata)).isEmpty();
            // Missing priceToBeat -> skipped
            assertThat(service.loadMarketMetadata(discovered.get(5), gammaMetadata)).isEmpty();
        }
    }

    @Test
    @DisplayName("Should discover available symbol+timeframe datasets separately and resolve bounds per timeframe")
    void shouldDiscoverAvailableDatasetsAndDateBounds(@TempDir Path tempDir) throws Exception {
        try (DuckDbSessionManager duckDb = new DuckDbSessionManager("256MB", 1, "target/test-data/duckdb-tmp")) {
            CollectorParquetDatasetService service = new CollectorParquetDatasetService(tempDir.toString(), duckDb);

            long day1 = 1785542400L; // 2026-08-01
            long day2 = 1785628800L; // 2026-08-02
            Path btcDay1File = service.getPolymarketMarketFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, day1);
            Path btcDay2File = service.getPolymarketMarketFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, day2);
            Path btc5mFile = service.getPolymarketMarketFile("BTCUSDT", Timeframe.FIVE_MINUTES, day2);
            Path ethDay1File = service.getPolymarketMarketFile("ETHUSDT", Timeframe.FIFTEEN_MINUTES, day1);
            Path sol5mOnlyFile = service.getPolymarketMarketFile("SOLUSDT", Timeframe.FIVE_MINUTES, day1);
            Files.createDirectories(btcDay1File.getParent());
            Files.createDirectories(btcDay2File.getParent());
            Files.createDirectories(btc5mFile.getParent());
            Files.createDirectories(ethDay1File.getParent());
            Files.createDirectories(sol5mOnlyFile.getParent());
            Files.writeString(btcDay1File, "dummy");
            Files.writeString(btcDay2File, "dummy");
            Files.writeString(btc5mFile, "dummy");
            Files.writeString(ethDay1File, "dummy");
            Files.writeString(sol5mOnlyFile, "dummy");

            List<DatasetSymbolSummary> datasets = service.discoverAvailableDatasets();
            assertThat(datasets).hasSize(4);
            assertThat(datasets.get(0).symbol()).isEqualTo("BTCUSDT");
            assertThat(datasets.get(0).timeframe()).isEqualTo("15m");
            assertThat(datasets.get(0).minDate()).isEqualTo("2026-08-01");
            assertThat(datasets.get(0).maxDate()).isEqualTo("2026-08-02");
            assertThat(datasets.get(0).dayCount()).isEqualTo(2);
            assertThat(datasets.get(0).marketCount()).isEqualTo(2);

            assertThat(datasets.get(1).symbol()).isEqualTo("BTCUSDT");
            assertThat(datasets.get(1).timeframe()).isEqualTo("5m");
            assertThat(datasets.get(1).minDate()).isEqualTo("2026-08-02");
            assertThat(datasets.get(1).maxDate()).isEqualTo("2026-08-02");
            assertThat(datasets.get(1).dayCount()).isEqualTo(1);
            assertThat(datasets.get(1).marketCount()).isEqualTo(1);

            assertThat(datasets.get(2).symbol()).isEqualTo("ETHUSDT");
            assertThat(datasets.get(2).timeframe()).isEqualTo("15m");
            assertThat(datasets.get(3).symbol()).isEqualTo("SOLUSDT");
            assertThat(datasets.get(3).timeframe()).isEqualTo("5m");

            Optional<DateBounds> btcBounds = service.resolveDateBounds("BTCUSDT", Timeframe.FIFTEEN_MINUTES);
            assertThat(btcBounds).isPresent();
            assertThat(btcBounds.get().minDate()).isEqualTo("2026-08-01");
            assertThat(btcBounds.get().maxDate()).isEqualTo("2026-08-02");

            Optional<DateBounds> btc5mBounds = service.resolveDateBounds("BTCUSDT", Timeframe.FIVE_MINUTES);
            assertThat(btc5mBounds).isPresent();
            assertThat(btc5mBounds.get().minDate()).isEqualTo("2026-08-02");
            assertThat(btc5mBounds.get().maxDate()).isEqualTo("2026-08-02");

            assertThat(service.resolveDateBounds("SOLUSDT", Timeframe.FIFTEEN_MINUTES)).isEmpty();
            assertThat(service.resolveDateBounds("SOLUSDT", Timeframe.FIVE_MINUTES)).isPresent();
        }
    }

    @Test
    @DisplayName("Should validate dataset completeness across all 5 categories and report exact missing categories")
    void shouldValidateDatasetCompletenessAndReportExactMissingCategories(@TempDir Path tempDir) throws Exception {
        try (DuckDbSessionManager duckDb = new DuckDbSessionManager("256MB", 1, "target/test-data/duckdb-tmp")) {
            CollectorParquetDatasetService service = new CollectorParquetDatasetService(tempDir.toString(), duckDb);
            String date = "2026-08-01";
            long tStart = 1785542400L;
            long offWindowTs = (tStart - 7_200L) * 1_000L;

            Path pmFile = service.getPolymarketMarketFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, tStart);
            Files.createDirectories(pmFile.getParent());
            try (Connection conn = duckDb.openSession();
                 Statement stmt = conn.createStatement()) {
                TypedClobParquetTestHelper.writeParquet(stmt, pmFile, List.of(
                        ClobRow.discovered(tStart * 1000L - 5000L, "10001", "10002")
                ));
                TypedClobParquetTestHelper.ensureMinimalRequiredDayStreams(
                        stmt,
                        service,
                        "BTCUSDT",
                        Timeframe.FIFTEEN_MINUTES,
                        date,
                        offWindowTs,
                        60_000.0,
                        List.of(GammaMetadataRow.of("BTCUSDT", tStart, 900L, "10001", "10002", 60_000.0, 60_100.0))
                );
            }

            DatasetValidationResult complete = service.validateDatasetCompleteness(
                    "BTCUSDT", Timeframe.FIFTEEN_MINUTES, date, date);
            assertThat(complete.valid()).isTrue();
            assertThat(complete.missingItems()).isEmpty();
            assertThat(complete.errorMessage()).isEmpty();

            List<Map.Entry<Path, String>> requiredFiles = List.of(
                    Map.entry(pmFile, "Polymarket CLOB markets"),
                    Map.entry(service.getPolymarketMetadataFile("BTCUSDT", Timeframe.FIFTEEN_MINUTES, date), "Polymarket Gamma metadata"),
                    Map.entry(service.getBinanceSpotAggTradesFile("BTCUSDT", date), "Binance spot"),
                    Map.entry(service.getCoinbaseSpotTradesFile("BTCUSDT", date), "Coinbase spot"),
                    Map.entry(service.getKrakenSpotTradesFile("BTCUSDT", date), "Kraken spot"),
                    Map.entry(service.getKrakenSpotUsdtUsdTradesFile(date), "Kraken USDT/USD spot")
            );

            for (Map.Entry<Path, String> req : requiredFiles) {
                byte[] backup = Files.readAllBytes(req.getKey());
                Files.delete(req.getKey());
                try {
                    DatasetValidationResult invalid = service.validateDatasetCompleteness(
                            "BTCUSDT", Timeframe.FIFTEEN_MINUTES, date, date);
                    assertThat(invalid.valid()).isFalse();
                    assertThat(invalid.errorMessage())
                            .contains("Missing required backtest data")
                            .contains(req.getValue())
                            .contains(date);
                    assertThat(invalid.missingItems()).anyMatch(item -> item.contains(req.getValue()) && item.contains(date));
                } finally {
                    Files.write(req.getKey(), backup);
                }
            }

            // PolyBolt Chainlink spot & 60s TWAP files are optional (disabled by default since 2026-12-22)
            Path polyBoltSpot = service.getPolymarketCryptoPriceFile("BTCUSDT", date);
            Path polyBoltTwap = service.getPolymarketCryptoTwap60sFile("BTCUSDT", date);
            byte[] spotBackup = Files.readAllBytes(polyBoltSpot);
            byte[] twapBackup = Files.readAllBytes(polyBoltTwap);
            Files.delete(polyBoltSpot);
            Files.delete(polyBoltTwap);
            try {
                DatasetValidationResult withoutPolyBolt = service.validateDatasetCompleteness(
                        "BTCUSDT", Timeframe.FIFTEEN_MINUTES, date, date);
                assertThat(withoutPolyBolt.valid()).isTrue();
                assertThat(withoutPolyBolt.missingItems()).isEmpty();
                assertThat(withoutPolyBolt.errorMessage()).isEmpty();
            } finally {
                Files.write(polyBoltSpot, spotBackup);
                Files.write(polyBoltTwap, twapBackup);
            }
        }
    }

    @Test
    @DisplayName("Should exclude EARLY_MISS overlapped cancel tombstone samples when loading order_latency Parquet window")
    void shouldExcludeEarlyMissSamplesFromOrderLatencyReplayWindow(@TempDir Path tempDir) throws Exception {
        try (DuckDbSessionManager duckDb = new DuckDbSessionManager("256MB", 1, "target/test-data/duckdb-tmp")) {
            CollectorParquetDatasetService service = new CollectorParquetDatasetService(tempDir.toString(), duckDb);
            String date = "2026-12-09";
            long baseTsMs = 1_796_774_400_000L; // 2026-12-09T00:00:00Z
            Path latencyFile = service.getOrderLatencyFile(date);
            Files.createDirectories(latencyFile.getParent());

            try (Connection conn = duckDb.openSession();
                 Statement stmt = conn.createStatement()) {
                String normLat = latencyFile.toAbsolutePath().toString().replace('\\', '/');
                stmt.execute("COPY (SELECT * FROM (VALUES " +
                        "(" + (baseTsMs + 500L) + "::UBIGINT, 'BASELINE_TIME'::VARCHAR, 'PROBE'::VARCHAR, ''::VARCHAR, ''::VARCHAR, -1::BIGINT, 0.0::DOUBLE, 15.6::DOUBLE, 15.6::DOUBLE, NULL::DOUBLE, -1::BIGINT, TRUE, 'OK'::VARCHAR), " +
                        "(" + (baseTsMs + 700L) + "::UBIGINT, 'BASELINE_TIME'::VARCHAR, 'PROBE'::VARCHAR, ''::VARCHAR, ''::VARCHAR, -1::BIGINT, 0.0::DOUBLE, 3100.0::DOUBLE, 3100.0::DOUBLE, NULL::DOUBLE, -1::BIGINT, FALSE, 'ERROR'::VARCHAR), " +
                        "(" + (baseTsMs + 800L) + "::UBIGINT, 'BASELINE_HEARTBEAT'::VARCHAR, 'PROBE'::VARCHAR, ''::VARCHAR, ''::VARCHAR, -1::BIGINT, 0.0::DOUBLE, 20.0::DOUBLE, 20.0::DOUBLE, NULL::DOUBLE, -1::BIGINT, TRUE, 'OK'::VARCHAR), " +
                        "(" + (baseTsMs + 1_000L) + "::UBIGINT, 'MAKER_CANCEL'::VARCHAR, 'LIVE_ORDER'::VARCHAR, 'inst-1'::VARCHAR, '5m'::VARCHAR, 250000::BIGINT, 0.2::DOUBLE, 31.3::DOUBLE, 31.5::DOUBLE, NULL::DOUBLE, 10::BIGINT, FALSE, 'EARLY_MISS'::VARCHAR), " +
                        "(" + (baseTsMs + 1_500L) + "::UBIGINT, 'MAKER_CANCEL'::VARCHAR, 'LIVE_ORDER'::VARCHAR, 'inst-1'::VARCHAR, '5m'::VARCHAR, 249500::BIGINT, 0.2::DOUBLE, 33.8::DOUBLE, 34.0::DOUBLE, NULL::DOUBLE, 10::BIGINT, FALSE, 'early_miss'::VARCHAR), " +
                        "(" + (baseTsMs + 2_000L) + "::UBIGINT, 'MAKER_CANCEL'::VARCHAR, 'LIVE_ORDER'::VARCHAR, 'inst-1'::VARCHAR, '5m'::VARCHAR, 249000::BIGINT, 0.2::DOUBLE, 160.5::DOUBLE, 161.0::DOUBLE, 181.0::DOUBLE, 10::BIGINT, TRUE, 'OK'::VARCHAR), " +
                        "(" + (baseTsMs + 3_000L) + "::UBIGINT, 'MAKER_PLACE'::VARCHAR, 'LIVE_ORDER'::VARCHAR, 'inst-1'::VARCHAR, '5m'::VARCHAR, 248000::BIGINT, 1.0::DOUBLE, 1149.0::DOUBLE, 1150.0::DOUBLE, NULL::DOUBLE, 12::BIGINT, FALSE, 'ALREADY_CANCELED'::VARCHAR)" +
                        ") AS t(timestampMs, category, source, instanceId, timeframe, tauMs, appSignMs, httpTransitMs, totalRttMs, wsAckMs, wsMarketLagMs, success, outcome)) TO '" + normLat + "' (FORMAT PARQUET)");
            }

            DailyOrderLatencyData loaded = service.loadDailyOrderLatencyWindow(
                    date, Timeframe.FIVE_MINUTES, baseTsMs, baseTsMs + 10_000L);
            assertThat(loaded.size()).isEqualTo(3);
            assertThat(loaded.catCodes()[0]).isEqualTo(ReplayClobLatencyModel.CAT_BASELINE_TIME);
            assertThat(loaded.totalRttMs()[0]).isEqualTo(16);
            assertThat(loaded.catCodes()[1]).isEqualTo(ReplayClobLatencyModel.CAT_MAKER_CANCEL);
            assertThat(loaded.totalRttMs()[1]).isEqualTo(161);
            assertThat(loaded.wsExtraLagMs()[1]).isEqualTo(20);
            assertThat(loaded.catCodes()[2]).isEqualTo(ReplayClobLatencyModel.CAT_MAKER_PLACE);
            assertThat(loaded.totalRttMs()[2]).isEqualTo(1_150);
            assertThat(loaded.outcomeFlags()[2]).isEqualTo(ReplayClobLatencyModel.OUTCOME_NORMAL);
        }
    }
}
