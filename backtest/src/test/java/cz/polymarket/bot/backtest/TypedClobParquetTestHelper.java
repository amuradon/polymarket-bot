package cz.polymarket.bot.backtest;

import cz.polymarket.bot.backtest.service.CollectorParquetDatasetService;
import cz.polymarket.bot.domain.Timeframe;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;

/**
 * Deterministic test fixture builder for the 10-column typed Polymarket CLOB Parquet schema
 * ({@code ts, server_ts, frame_id, event_code, is_up, is_bid, tick, size, up_token_id, down_token_id}).
 */
public final class TypedClobParquetTestHelper {

    private TypedClobParquetTestHelper() {
    }

    /**
     * Represents a single row in the 10-column typed CLOB Parquet schema.
     *
     * @param ts local EC2 receipt timestamp in milliseconds UTC
     * @param serverTs exchange server timestamp in milliseconds UTC
     * @param frameId monotonic WebSocket frame identifier
     * @param eventCode {@code 0 = market_discovered}, {@code 1 = book}, {@code 2 = price_change}, {@code 3 = last_trade_price}
     * @param isUp nullable UP/DOWN token flag
     * @param isBid nullable bid/ask side flag
     * @param tick nullable integer price tick {@code 0..10000}
     * @param size nullable share depth
     * @param upTokenId nullable UP token ID (populated on {@code eventCode == 0})
     * @param downTokenId nullable DOWN token ID (populated on {@code eventCode == 0})
     */
    public record ClobRow(
            long ts,
            long serverTs,
            int frameId,
            int eventCode,
            Boolean isUp,
            Boolean isBid,
            Integer tick,
            Double size,
            String upTokenId,
            String downTokenId
    ) {
        /**
         * Creates a {@code market_discovered} ({@code event_code = 0}) metadata row.
         */
        public static ClobRow discovered(long ts, String upTokenId, String downTokenId) {
            return new ClobRow(ts, 0L, 0, 0, null, null, null, null, upTokenId, downTokenId);
        }

        /**
         * Creates a {@code book} ({@code event_code = 1}) snapshot level row.
         */
        public static ClobRow bookLevel(long ts, long serverTs, int frameId, boolean isUp, boolean isBid, int tick, double size) {
            return new ClobRow(ts, serverTs, frameId, 1, isUp, isBid, tick, size, null, null);
        }

        /**
         * Creates an empty {@code book} ({@code event_code = 1}) snapshot sentinel row clearing a token side.
         */
        public static ClobRow emptyBook(long ts, long serverTs, int frameId, boolean isUp) {
            return new ClobRow(ts, serverTs, frameId, 1, isUp, null, null, 0.0, null, null);
        }

        /**
         * Creates a {@code price_change} ({@code event_code = 2}) delta item row.
         */
        public static ClobRow priceChange(long ts, long serverTs, int frameId, boolean isUp, boolean isBid, int tick, double size) {
            return new ClobRow(ts, serverTs, frameId, 2, isUp, isBid, tick, size, null, null);
        }

        /**
         * Creates a {@code last_trade_price} ({@code event_code = 3}) marker row without trade details.
         */
        public static ClobRow lastTrade(long ts, long serverTs, int frameId) {
            return new ClobRow(ts, serverTs, frameId, 3, null, null, null, null, null, null);
        }

        /**
         * Creates a {@code last_trade_price} ({@code event_code = 3}) trade print row with side, tick, and size.
         */
        public static ClobRow lastTrade(
                long ts, long serverTs, int frameId, boolean isUp, boolean isBid, int tick, double size) {
            return new ClobRow(ts, serverTs, frameId, 3, isUp, isBid, tick, size, null, null);
        }

        /**
         * Creates a {@code bbo_hint} ({@code event_code = 4}) non-fabricating top-of-book hint row.
         */
        public static ClobRow bboHint(long ts, long serverTs, int frameId, boolean isUp, boolean isBid, int tick) {
            return new ClobRow(ts, serverTs, frameId, 4, isUp, isBid, tick, 0.0, null, null);
        }

        /**
         * Creates a synthetic {@code price_to_beat_confirmed} ({@code event_code = 5}) confirmation row.
         */
        public static ClobRow priceToBeatConfirmed(long ts, long candleStartSec, int frameId, double priceToBeat) {
            return new ClobRow(ts, candleStartSec * 1_000L, frameId, 5, null, null, null, priceToBeat, null, null);
        }
    }

    /**
     * Writes sorted typed CLOB rows to a Parquet file using default {@code ROW_GROUP_SIZE = 100000}.
     *
     * @param stmt active DuckDB statement
     * @param destFile target Parquet path
     * @param rows synthetic typed CLOB rows
     * @throws SQLException if Parquet generation fails
     */
    public static void writeParquet(Statement stmt, Path destFile, List<ClobRow> rows) throws SQLException {
        writeParquet(stmt, destFile, rows, 100_000);
    }

    /**
     * Writes sorted typed CLOB rows to a Parquet file using an explicit {@code rowGroupSize}.
     *
     * @param stmt active DuckDB statement
     * @param destFile target Parquet path
     * @param rows synthetic typed CLOB rows
     * @param rowGroupSize maximum rows per Parquet row group
     * @throws SQLException if Parquet generation fails
     */
    public static void writeParquet(Statement stmt, Path destFile, List<ClobRow> rows, int rowGroupSize) throws SQLException {
        List<ClobRow> sorted = new ArrayList<>(rows);
        sorted.sort(Comparator.comparingLong(ClobRow::ts)
                .thenComparingInt(ClobRow::frameId)
                .thenComparingInt(ClobRow::eventCode));

        String normPath = destFile.toAbsolutePath().toString().replace('\\', '/');
        if (sorted.isEmpty()) {
            stmt.execute("COPY (SELECT " +
                    "0::UBIGINT AS ts, 0::UBIGINT AS server_ts, 0::UINTEGER AS frame_id, 0::UTINYINT AS event_code, " +
                    "NULL::BOOLEAN AS is_up, NULL::BOOLEAN AS is_bid, NULL::USMALLINT AS tick, NULL::DOUBLE AS size, " +
                    "NULL::VARCHAR AS up_token_id, NULL::VARCHAR AS down_token_id WHERE false) " +
                    "TO '" + normPath + "' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE " + rowGroupSize + ")");
            return;
        }

        StringBuilder sb = new StringBuilder(sorted.size() * 96);
        sb.append("COPY (SELECT * FROM (VALUES ");
        for (int i = 0; i < sorted.size(); i++) {
            if (i > 0) {
                sb.append(", ");
            }
            ClobRow r = sorted.get(i);
            sb.append('(')
                    .append(r.ts()).append("::UBIGINT, ")
                    .append(r.serverTs()).append("::UBIGINT, ")
                    .append(r.frameId()).append("::UINTEGER, ")
                    .append(r.eventCode()).append("::UTINYINT, ")
                    .append(r.isUp() != null ? r.isUp() + "::BOOLEAN" : "NULL::BOOLEAN").append(", ")
                    .append(r.isBid() != null ? r.isBid() + "::BOOLEAN" : "NULL::BOOLEAN").append(", ")
                    .append(r.tick() != null ? r.tick() + "::USMALLINT" : "NULL::USMALLINT").append(", ")
                    .append(r.size() != null ? r.size() + "::DOUBLE" : "NULL::DOUBLE").append(", ")
                    .append(r.upTokenId() != null ? "'" + r.upTokenId() + "'::VARCHAR" : "NULL::VARCHAR").append(", ")
                    .append(r.downTokenId() != null ? "'" + r.downTokenId() + "'::VARCHAR" : "NULL::VARCHAR")
                    .append(')');
        }
        sb.append(") AS t(ts, server_ts, frame_id, event_code, is_up, is_bid, tick, size, up_token_id, down_token_id)) ")
                .append("TO '").append(normPath).append("' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE ")
                .append(rowGroupSize).append(')');
        stmt.execute(sb.toString());
    }

    /**
     * Convenience overload opening a temporary DuckDB connection to write sorted typed CLOB rows.
     *
     * @param destFile target Parquet path
     * @param rows synthetic typed CLOB rows
     * @throws SQLException if Parquet generation fails
     */
    public static void writeParquet(Path destFile, List<ClobRow> rows) throws SQLException {
        try (Connection conn = DriverManager.getConnection("jdbc:duckdb:");
             Statement stmt = conn.createStatement()) {
            writeParquet(stmt, destFile, rows, 100_000);
        }
    }

    /**
     * Synthetic row matching the Polymarket Gamma daily metadata Parquet schema produced by
     * {@code scripts/download_polymarket_metadata.py}.
     */
    public record GammaMetadataRow(
            long tStart,
            long tEnd,
            String slug,
            String conditionId,
            String upTokenId,
            String downTokenId,
            double priceToBeat,
            double finalPrice,
            String outcome,
            boolean closed
    ) {
        /**
         * Creates a resolved Gamma metadata row for a synthetic candle.
         */
        public static GammaMetadataRow of(long tStart, long durationSec, double priceToBeat, double finalPrice) {
            return of("BTCUSDT", tStart, durationSec, "up-" + tStart, "down-" + tStart, priceToBeat, finalPrice);
        }

        /**
         * Creates a resolved Gamma metadata row for a synthetic candle with explicit symbol and tokens.
         */
        public static GammaMetadataRow of(
                String symbol,
                long tStart,
                long durationSec,
                String upTokenId,
                String downTokenId,
                double priceToBeat,
                double finalPrice) {
            String assetLower = CollectorParquetDatasetService.extractBaseAsset(symbol).toLowerCase(Locale.ROOT);
            String tfCode = durationSec <= 300L ? "5m" : "15m";
            String slug = assetLower + "-updown-" + tfCode + "-" + tStart;
            String outcome = finalPrice >= priceToBeat ? "UP" : "DOWN";
            return new GammaMetadataRow(
                    tStart,
                    tStart + durationSec,
                    slug,
                    "0xcond-" + tStart,
                    upTokenId,
                    downTokenId,
                    priceToBeat,
                    finalPrice,
                    outcome,
                    true
            );
        }
    }

    /**
     * Writes sorted Gamma metadata rows to a ZSTD Parquet file matching {@code download_polymarket_metadata.py}.
     */
    public static void writeGammaMetadataParquet(
            Statement stmt,
            Path destFile,
            List<GammaMetadataRow> rows) throws SQLException, IOException {
        Files.createDirectories(destFile.getParent());
        List<GammaMetadataRow> sorted = new ArrayList<>(rows);
        sorted.sort(Comparator.comparingLong(GammaMetadataRow::tStart));
        String normPath = destFile.toAbsolutePath().toString().replace('\\', '/').replace("'", "''");
        if (sorted.isEmpty()) {
            stmt.execute("COPY (SELECT 0::UBIGINT AS t_start, 0::UBIGINT AS t_end, ''::VARCHAR AS slug, "
                    + "''::VARCHAR AS condition_id, ''::VARCHAR AS up_token_id, ''::VARCHAR AS down_token_id, "
                    + "0.0::DOUBLE AS price_to_beat, 0.0::DOUBLE AS final_price, 'UP'::VARCHAR AS outcome, "
                    + "true::BOOLEAN AS closed WHERE false) TO '" + normPath + "' (FORMAT PARQUET, COMPRESSION ZSTD)");
            return;
        }

        StringBuilder sb = new StringBuilder(sorted.size() * 128);
        sb.append("COPY (SELECT * FROM (VALUES ");
        for (int i = 0; i < sorted.size(); i++) {
            if (i > 0) {
                sb.append(", ");
            }
            GammaMetadataRow r = sorted.get(i);
            sb.append('(')
                    .append(r.tStart()).append("::UBIGINT, ")
                    .append(r.tEnd()).append("::UBIGINT, ")
                    .append('\'').append(r.slug()).append("'::VARCHAR, ")
                    .append('\'').append(r.conditionId()).append("'::VARCHAR, ")
                    .append('\'').append(r.upTokenId()).append("'::VARCHAR, ")
                    .append('\'').append(r.downTokenId()).append("'::VARCHAR, ")
                    .append(Double.isFinite(r.priceToBeat()) ? r.priceToBeat() + "::DOUBLE, " : "NULL::DOUBLE, ")
                    .append(Double.isFinite(r.finalPrice()) ? r.finalPrice() + "::DOUBLE, " : "NULL::DOUBLE, ")
                    .append('\'').append(r.outcome()).append("'::VARCHAR, ")
                    .append(r.closed()).append("::BOOLEAN")
                    .append(')');
        }
        sb.append(") AS t(t_start, t_end, slug, condition_id, up_token_id, down_token_id, price_to_beat, final_price, outcome, closed)) ")
                .append("TO '").append(normPath).append("' (FORMAT PARQUET, COMPRESSION ZSTD)");
        stmt.execute(sb.toString());
    }

    /**
     * Ensures all non-market required daily Parquet files exist for {@code dateStr} so strict pre-run dataset
     * completeness validation succeeds in synthetic tests without overwriting custom files already created by the test.
     */
    public static void ensureMinimalRequiredDayStreams(
            Statement stmt,
            CollectorParquetDatasetService service,
            String symbol,
            Timeframe timeframe,
            String dateStr,
            long sampleTsMs,
            double spotPrice,
            List<GammaMetadataRow> metadataRows) throws SQLException, IOException {
        String baseAsset = CollectorParquetDatasetService.extractBaseAsset(symbol);
        String cryptoSym = baseAsset.toLowerCase(Locale.ROOT) + "usd";
        String binancePair = baseAsset + "USDT";
        String coinbasePair = baseAsset + "-USD";
        String krakenPair = baseAsset + "/USD";
        String isoTs = DateTimeFormatter.ISO_INSTANT.format(Instant.ofEpochMilli(sampleTsMs).atOffset(ZoneOffset.UTC));

        Path metadataFile = service.getPolymarketMetadataFile(symbol, timeframe, dateStr);
        if (metadataRows != null && !metadataRows.isEmpty() && !Files.exists(metadataFile)) {
            writeGammaMetadataParquet(stmt, metadataFile, metadataRows);
        }

        Path pbSpotFile = service.getPolymarketCryptoPriceFile(symbol, dateStr);
        if (!Files.exists(pbSpotFile)) {
            Files.createDirectories(pbSpotFile.getParent());
            String norm = pbSpotFile.toAbsolutePath().toString().replace('\\', '/');
            stmt.execute("COPY (SELECT * FROM (VALUES ("
                    + sampleTsMs + "::UBIGINT, 1::UBIGINT, '" + cryptoSym + "'::VARCHAR, 'chainlink'::VARCHAR, "
                    + spotPrice + "::DOUBLE, '" + spotPrice + "'::VARCHAR, " + sampleTsMs + "::UBIGINT"
                    + ")) AS t(ts, seq, symbol, source, price, full_accuracy_price, price_timestamp)) TO '"
                    + norm + "' (FORMAT PARQUET)");
        }

        Path pbTwapFile = service.getPolymarketCryptoTwap60sFile(symbol, dateStr);
        if (!Files.exists(pbTwapFile)) {
            Files.createDirectories(pbTwapFile.getParent());
            String norm = pbTwapFile.toAbsolutePath().toString().replace('\\', '/');
            stmt.execute("COPY (SELECT * FROM (VALUES ("
                    + sampleTsMs + "::UBIGINT, 1::UBIGINT, '" + cryptoSym + "'::VARCHAR, 'chainlink'::VARCHAR, "
                    + spotPrice + "::DOUBLE, '" + spotPrice + "'::VARCHAR, 60::INT, " + sampleTsMs + "::UBIGINT"
                    + ")) AS t(ts, seq, symbol, source, twap_price, full_accuracy_twap_price, window_seconds, twap_timestamp)) TO '"
                    + norm + "' (FORMAT PARQUET)");
        }

        Path binanceFile = service.getBinanceSpotAggTradesFile(symbol, dateStr);
        if (!Files.exists(binanceFile)) {
            Files.createDirectories(binanceFile.getParent());
            String norm = binanceFile.toAbsolutePath().toString().replace('\\', '/');
            stmt.execute("COPY (SELECT * FROM (VALUES ("
                    + sampleTsMs + "::UBIGINT, 1::BIGINT, '" + binancePair + "'::VARCHAR, "
                    + spotPrice + "::DOUBLE, 1.0::DOUBLE, 1::BIGINT, 1::BIGINT, " + sampleTsMs
                    + "::UBIGINT, false::BOOLEAN, true::BOOLEAN"
                    + ")) AS t(event_time, aggregate_trade_id, symbol, price, quantity, first_trade_id, last_trade_id, trade_time, is_buyer_maker, is_best_match)) TO '"
                    + norm + "' (FORMAT PARQUET)");
        }

        Path coinbaseFile = service.getCoinbaseSpotTradesFile(symbol, dateStr);
        if (!Files.exists(coinbaseFile)) {
            Files.createDirectories(coinbaseFile.getParent());
            String norm = coinbaseFile.toAbsolutePath().toString().replace('\\', '/');
            stmt.execute("COPY (SELECT * FROM (VALUES ("
                    + sampleTsMs + "::UBIGINT, '" + coinbasePair + "'::VARCHAR, 1::BIGINT, 'buy'::VARCHAR, "
                    + spotPrice + "::DOUBLE, 1.0::DOUBLE, '" + isoTs + "'::VARCHAR"
                    + ")) AS t(trade_timestamp, symbol, trade_id, side, price, qty, timestamp)) TO '"
                    + norm + "' (FORMAT PARQUET)");
        }

        Path krakenAssetFile = service.getKrakenSpotTradesFile(symbol, dateStr);
        if (!Files.exists(krakenAssetFile)) {
            Files.createDirectories(krakenAssetFile.getParent());
            String norm = krakenAssetFile.toAbsolutePath().toString().replace('\\', '/');
            stmt.execute("COPY (SELECT * FROM (VALUES ("
                    + sampleTsMs + "::UBIGINT, '" + krakenPair + "'::VARCHAR, 1::BIGINT, 'buy'::VARCHAR, 'limit'::VARCHAR, "
                    + spotPrice + "::DOUBLE, 1.0::DOUBLE, '" + isoTs + "'::VARCHAR"
                    + ")) AS t(trade_timestamp, symbol, trade_id, side, order_type, price, qty, timestamp)) TO '"
                    + norm + "' (FORMAT PARQUET)");
        }

        Path krakenUsdtFile = service.getKrakenSpotUsdtUsdTradesFile(dateStr);
        if (!Files.exists(krakenUsdtFile)) {
            Files.createDirectories(krakenUsdtFile.getParent());
            String norm = krakenUsdtFile.toAbsolutePath().toString().replace('\\', '/');
            stmt.execute("COPY (SELECT * FROM (VALUES ("
                    + sampleTsMs + "::UBIGINT, 'USDT/USD'::VARCHAR, 1::BIGINT, 'buy'::VARCHAR, 'limit'::VARCHAR, "
                    + "1.0::DOUBLE, 1000.0::DOUBLE, '" + isoTs + "'::VARCHAR"
                    + ")) AS t(trade_timestamp, symbol, trade_id, side, order_type, price, qty, timestamp)) TO '"
                    + norm + "' (FORMAT PARQUET)");
        }
    }
}
