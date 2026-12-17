package cz.polymarket.bot.backtest.service;

import cz.polymarket.bot.backtest.data.CollectorMarketMetadata;
import cz.polymarket.bot.backtest.data.DatasetSymbolSummary;
import cz.polymarket.bot.domain.Timeframe;
import cz.polymarket.bot.engine.ClobLatencyModel;
import cz.polymarket.bot.engine.ReplayClobLatencyModel;
import cz.polymarket.bot.strategy.TradeDirection;
import io.quarkus.logging.Log;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

/**
 * Service discovering and resolving historical Parquet archives captured by the data collector
 * in {@code /data/polymarket/collector}.
 * <p>
 * Mirrors the exact subdirectory hierarchy produced by the {@code data} collector module and
 * {@code scripts/convert-to-parquet.sh}, reading the typed 10-column CLOB Parquet metadata header
 * ({@code event_code = 0}) across configured {@link Timeframe} intervals ({@code 15m}, {@code 5m}),
 * resolving authoritative opening {@code priceToBeat} and closing {@code finalPrice} strictly from
 * Polymarket Gamma daily metadata Parquet files, and validating pre-run dataset completeness across
 * all required feeds.
 */
@ApplicationScoped
public class CollectorParquetDatasetService {

    private static final DateTimeFormatter DATE_FORMATTER = DateTimeFormatter.ISO_LOCAL_DATE.withZone(ZoneOffset.UTC);

    private final Path collectorRootDir;
    private final DuckDbSessionManager duckDbSessionManager;

    /**
     * Constructs the dataset service with the configured collector root directory and shared DuckDB session manager.
     *
     * @param collectorDir root path of converted collector Parquet files
     * @param duckDbSessionManager shared DuckDB session manager
     */
    @Inject
    public CollectorParquetDatasetService(
            @ConfigProperty(name = "polymarket.backtest.collector-dir", defaultValue = "/data/polymarket/collector")
            String collectorDir,
            DuckDbSessionManager duckDbSessionManager) {
        if (collectorDir == null || collectorDir.isBlank()) {
            Log.error("Invalid configuration in CollectorParquetDatasetService: collectorDir cannot be null or blank");
            throw new IllegalArgumentException("collectorDir cannot be null or blank");
        }
        if (duckDbSessionManager == null) {
            Log.error("Invalid configuration in CollectorParquetDatasetService: duckDbSessionManager cannot be null");
            throw new IllegalArgumentException("duckDbSessionManager cannot be null");
        }
        this.collectorRootDir = Path.of(collectorDir);
        this.duckDbSessionManager = duckDbSessionManager;
    }

    /**
     * Returns the configured collector root directory path.
     *
     * @return collector root {@link Path}
     */
    public Path getCollectorRootDir() {
        return collectorRootDir;
    }

    /**
     * Returns the shared DuckDB session manager used for reading Parquet archives.
     *
     * @return shared {@link DuckDbSessionManager}
     */
    public DuckDbSessionManager getDuckDbSessionManager() {
        return duckDbSessionManager;
    }

    /**
     * Extracts the uppercase base asset code (e.g. {@code "BTC"}, {@code "ETH"}, {@code "SOL"})
     * from a trading pair or symbol string.
     *
     * @param symbol trading symbol such as {@code "BTCUSDT"}, {@code "btcusd"}, or {@code "BTC"}
     * @return uppercase base asset code
     */
    public static String extractBaseAsset(String symbol) {
        if (symbol == null || symbol.isBlank()) {
            return "BTC";
        }
        String upper = symbol.trim().toUpperCase(Locale.ROOT);
        if (upper.endsWith("USDT") && upper.length() > 4) {
            return upper.substring(0, upper.length() - 4);
        }
        if (upper.endsWith("USD") && upper.length() > 3) {
            return upper.substring(0, upper.length() - 3);
        }
        return upper;
    }

    /**
     * Resolves the Polymarket market directory for the given symbol and candle timeframe
     * (e.g. {@code <collectorDir>/polymarket/btc-updown-15m} or {@code btc-updown-5m}).
     *
     * @param symbol trading symbol
     * @param timeframe target candle timeframe
     * @return directory path
     */
    public Path getPolymarketMarketDir(String symbol, Timeframe timeframe) {
        if (timeframe == null) {
            throw new IllegalArgumentException("timeframe cannot be null");
        }
        String assetLower = extractBaseAsset(symbol).toLowerCase(Locale.ROOT);
        return collectorRootDir.resolve("polymarket").resolve(assetLower + "-updown-" + timeframe.getCode());
    }

    /**
     * Resolves the UTC daily subdirectory for a Polymarket market series and candle timeframe
     * (e.g. {@code <collectorDir>/polymarket/btc-updown-15m/2026-10-15}).
     *
     * @param symbol trading symbol
     * @param timeframe target candle timeframe
     * @param dateStr UTC date string ({@code yyyy-MM-dd})
     * @return daily subdirectory path
     */
    public Path getPolymarketMarketDayDir(String symbol, Timeframe timeframe, String dateStr) {
        return getPolymarketMarketDir(symbol, timeframe).resolve(dateStr);
    }

    /**
     * Resolves the Polymarket Gamma metadata directory for the given symbol and candle timeframe
     * (e.g. {@code <collectorDir>/polymarket/btc-updown-15m_metadata}).
     *
     * @param symbol    trading symbol
     * @param timeframe target candle timeframe
     * @return metadata directory path
     */
    public Path getPolymarketMetadataDir(String symbol, Timeframe timeframe) {
        if (timeframe == null) {
            throw new IllegalArgumentException("timeframe cannot be null");
        }
        String assetLower = extractBaseAsset(symbol).toLowerCase(Locale.ROOT);
        return collectorRootDir.resolve("polymarket").resolve(assetLower + "-updown-" + timeframe.getCode() + "_metadata");
    }

    /**
     * Resolves the daily Polymarket Gamma metadata Parquet file for the given symbol, timeframe, and UTC date
     * (e.g. {@code <collectorDir>/polymarket/btc-updown-15m_metadata/btc-updown-15m-metadata-2026-12-04.parquet}).
     *
     * @param symbol    trading symbol
     * @param timeframe target candle timeframe
     * @param dateStr   UTC date string ({@code yyyy-MM-dd})
     * @return daily metadata Parquet file path
     */
    public Path getPolymarketMetadataFile(String symbol, Timeframe timeframe, String dateStr) {
        if (timeframe == null) {
            throw new IllegalArgumentException("timeframe cannot be null");
        }
        String assetLower = extractBaseAsset(symbol).toLowerCase(Locale.ROOT);
        return getPolymarketMetadataDir(symbol, timeframe)
                .resolve(assetLower + "-updown-" + timeframe.getCode() + "-metadata-" + dateStr + ".parquet");
    }

    /**
     * Resolves the Polymarket market Parquet file path inside its UTC daily subdirectory
     * (e.g. {@code <collectorDir>/polymarket/btc-updown-15m/2026-10-15/btc-updown-15m-1792022400.parquet}).
     *
     * @param symbol trading symbol
     * @param timeframe target candle timeframe
     * @param tStart candle start timestamp in epoch seconds UTC
     * @return Parquet file path
     */
    public Path getPolymarketMarketFile(String symbol, Timeframe timeframe, long tStart) {
        if (timeframe == null) {
            throw new IllegalArgumentException("timeframe cannot be null");
        }
        String assetLower = extractBaseAsset(symbol).toLowerCase(Locale.ROOT);
        String dateStr = DATE_FORMATTER.format(Instant.ofEpochSecond(tStart));
        return getPolymarketMarketDayDir(symbol, timeframe, dateStr)
                .resolve(assetLower + "-updown-" + timeframe.getCode() + "-" + tStart + ".parquet");
    }

    /**
     * Resolves the {@code polymarket/price_crypto} directory for the given symbol
     * (e.g. {@code <collectorDir>/polymarket/price_crypto/btcusd}).
     *
     * @param symbol trading symbol
     * @return directory path
     */
    public Path getPolymarketCryptoPriceDir(String symbol) {
        String cryptoSym = extractBaseAsset(symbol).toLowerCase(Locale.ROOT) + "usd";
        return collectorRootDir.resolve("polymarket").resolve("price_crypto").resolve(cryptoSym);
    }

    /**
     * Resolves the daily {@code polymarket/price_crypto} Parquet file for the given symbol and UTC date.
     *
     * @param symbol trading symbol
     * @param dateStr UTC date string ({@code yyyy-MM-dd})
     * @return Parquet file path
     */
    public Path getPolymarketCryptoPriceFile(String symbol, String dateStr) {
        String cryptoSym = extractBaseAsset(symbol).toLowerCase(Locale.ROOT) + "usd";
        return getPolymarketCryptoPriceDir(symbol).resolve(cryptoSym + "-price_crypto-" + dateStr + ".parquet");
    }

    /**
     * Resolves the {@code polymarket/price_crypto_twap_60s} directory for the given symbol
     * (e.g. {@code <collectorDir>/polymarket/price_crypto_twap_60s/btcusd}).
     *
     * @param symbol trading symbol
     * @return directory path
     */
    public Path getPolymarketCryptoTwap60sDir(String symbol) {
        String cryptoSym = extractBaseAsset(symbol).toLowerCase(Locale.ROOT) + "usd";
        return collectorRootDir.resolve("polymarket").resolve("price_crypto_twap_60s").resolve(cryptoSym);
    }

    /**
     * Resolves the daily {@code polymarket/price_crypto_twap_60s} Parquet file for the given symbol and UTC date.
     *
     * @param symbol trading symbol
     * @param dateStr UTC date string ({@code yyyy-MM-dd})
     * @return Parquet file path
     */
    public Path getPolymarketCryptoTwap60sFile(String symbol, String dateStr) {
        String cryptoSym = extractBaseAsset(symbol).toLowerCase(Locale.ROOT) + "usd";
        return getPolymarketCryptoTwap60sDir(symbol).resolve(cryptoSym + "-price_crypto_twap_60s-" + dateStr + ".parquet");
    }

    /**
     * Resolves the daily Binance Spot {@code aggTrades} Parquet file for the given symbol and UTC date.
     *
     * @param symbol trading symbol
     * @param dateStr UTC date string ({@code yyyy-MM-dd})
     * @return Parquet file path
     */
    public Path getBinanceSpotAggTradesFile(String symbol, String dateStr) {
        String pair = extractBaseAsset(symbol) + "USDT";
        return collectorRootDir.resolve("binance").resolve("spot").resolve(pair)
                .resolve("aggTrades").resolve(pair + "-aggTrades-" + dateStr + ".parquet");
    }

    /**
     * Resolves the daily Kraken Spot {@code USDTUSD} {@code trades} Parquet file for the given UTC date.
     *
     * @param dateStr UTC date string ({@code yyyy-MM-dd})
     * @return Parquet file path
     */
    public Path getKrakenSpotUsdtUsdTradesFile(String dateStr) {
        return collectorRootDir.resolve("kraken").resolve("spot").resolve("USDTUSD")
                .resolve("trades").resolve("USDTUSD-trades-" + dateStr + ".parquet");
    }

    /**
     * Resolves the daily Kraken Spot {@code <ASSET>USD} {@code trades} Parquet file for the given symbol and UTC date
     * (e.g. {@code <collectorDir>/kraken/spot/BTCUSD/trades/BTCUSD-trades-<dateStr>.parquet}).
     *
     * @param symbol trading symbol
     * @param dateStr UTC date string ({@code yyyy-MM-dd})
     * @return Parquet file path
     */
    public Path getKrakenSpotTradesFile(String symbol, String dateStr) {
        String pair = extractBaseAsset(symbol) + "USD";
        return collectorRootDir.resolve("kraken").resolve("spot").resolve(pair)
                .resolve("trades").resolve(pair + "-trades-" + dateStr + ".parquet");
    }

    /**
     * Resolves the daily Coinbase Spot {@code <ASSET>USD} {@code trades} Parquet file for the given symbol and UTC date
     * (e.g. {@code <collectorDir>/coinbase/spot/BTCUSD/trades/BTCUSD-trades-<dateStr>.parquet}).
     *
     * @param symbol trading symbol
     * @param dateStr UTC date string ({@code yyyy-MM-dd})
     * @return Parquet file path
     */
    public Path getCoinbaseSpotTradesFile(String symbol, String dateStr) {
        String pair = extractBaseAsset(symbol) + "USD";
        return collectorRootDir.resolve("coinbase").resolve("spot").resolve(pair)
                .resolve("trades").resolve(pair + "-trades-" + dateStr + ".parquet");
    }

    /**
     * Resolves the daily Polymarket CLOB order latency Parquet file for the given UTC date
     * (e.g. {@code <collectorDir>/latency/order_latency_2026-12-06.parquet}).
     *
     * @param dateStr UTC date string ({@code yyyy-MM-dd})
     * @return Parquet file path
     */
    public Path getOrderLatencyFile(String dateStr) {
        return collectorRootDir.resolve("latency").resolve("order_latency_" + dateStr + ".parquet");
    }

    /**
     * Primitive-array carrier for chronologically sorted daily {@code order_latency} samples
     * consumed by {@link ReplayClobLatencyModel} and historical probe scheduling in {@code BacktestEngine}.
     */
    public record DailyOrderLatencyData(
            long[] tsMs,
            byte[] catCodes,
            byte[] srcCodes,
            int[] totalRttMs,
            int[] wsExtraLagMs,
            byte[] outcomeFlags) {

        /** Shared empty instance returned on dates lacking recorded {@code order_latency} archives. */
        public static final DailyOrderLatencyData EMPTY = new DailyOrderLatencyData(
                new long[0], new byte[0], new byte[0], new int[0], new int[0], new byte[0]);

        /** Returns {@code true} when zero latency samples are present. */
        public boolean isEmpty() {
            return tsMs == null || tsMs.length == 0;
        }

        /** Returns the number of loaded samples. */
        public int size() {
            return tsMs == null ? 0 : tsMs.length;
        }
    }

    /**
     * Loads recorded Polymarket CLOB {@code order_latency} samples covering {@code [minTsMs, maxTsMs]}
     * across {@code prevDateStr} (when {@code minTsMs} precedes UTC midnight) and {@code dateStr} for
     * the specified {@link Timeframe}, sorted chronologically by submission timestamp {@code timestampMs}.
     * Pre-book overlapped cancel tombstone hits ({@code outcome = 'EARLY_MISS'}) are excluded so fast
     * tombstone responses do not understate resting {@code MAKER_CANCEL} matching-engine latency.
     * Returns {@link DailyOrderLatencyData#EMPTY} when no latency Parquet archive exists for the window.
     *
     * @param dateStr   primary UTC date string ({@code yyyy-MM-dd})
     * @param timeframe evaluated candle timeframe
     * @param minTsMs   inclusive minimum timestamp in epoch ms UTC
     * @param maxTsMs   inclusive maximum timestamp in epoch ms UTC
     * @return sorted primitive-array latency window (or {@link DailyOrderLatencyData#EMPTY})
     */
    public DailyOrderLatencyData loadDailyOrderLatencyWindow(
            String dateStr,
            Timeframe timeframe,
            long minTsMs,
            long maxTsMs) {
        if (dateStr == null || dateStr.isBlank() || timeframe == null) {
            return DailyOrderLatencyData.EMPTY;
        }
        LocalDate curDate = LocalDate.parse(dateStr.trim());
        long dayStartMs = curDate.atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli();
        List<Path> filesToRead = new ArrayList<>(2);
        if (minTsMs < dayStartMs) {
            Path prevFile = getOrderLatencyFile(curDate.minusDays(1).toString());
            if (Files.isRegularFile(prevFile)) {
                filesToRead.add(prevFile);
            }
        }
        Path curFile = getOrderLatencyFile(curDate.toString());
        if (Files.isRegularFile(curFile)) {
            filesToRead.add(curFile);
        }
        if (filesToRead.isEmpty()) {
            return DailyOrderLatencyData.EMPTY;
        }

        StringBuilder pathArraySql = new StringBuilder("[");
        for (int i = 0; i < filesToRead.size(); i++) {
            if (i > 0) {
                pathArraySql.append(", ");
            }
            String norm = filesToRead.get(i).toAbsolutePath().toString().replace('\\', '/').replace("'", "''");
            pathArraySql.append('\'').append(norm).append('\'');
        }
        pathArraySql.append(']');

        String tfLower = timeframe.getCode().toLowerCase(Locale.ROOT);
        String sql = "SELECT CAST(timestampMs AS BIGINT) AS ts_ms, "
                + "category, source, "
                + "CAST(ROUND(GREATEST(0.0, COALESCE(totalRttMs, 0.0))) AS INTEGER) AS total_rtt_ms, "
                + "CASE WHEN wsAckMs IS NOT NULL THEN CAST(ROUND(GREATEST(0.0, wsAckMs - COALESCE(totalRttMs, 0.0))) AS INTEGER) ELSE -1 END AS ws_extra_lag_ms, "
                + "COALESCE(outcome, '') AS outcome "
                + "FROM read_parquet(" + pathArraySql + ") "
                + "WHERE CAST(timestampMs AS BIGINT) >= " + minTsMs
                + " AND CAST(timestampMs AS BIGINT) <= " + maxTsMs
                + " AND (category IN ('MAKER_PLACE', 'MAKER_CANCEL', 'TAKER_ORDER') OR (category = 'BASELINE_TIME' AND success = true)) "
                + " AND UPPER(COALESCE(outcome, '')) <> 'EARLY_MISS' "
                + " AND (timeframe IS NULL OR timeframe = '' OR LOWER(timeframe) = '" + tfLower + "') "
                + "ORDER BY ts_ms ASC";

        int cap = 4_096;
        long[] tsArr = new long[cap];
        byte[] catArr = new byte[cap];
        byte[] srcArr = new byte[cap];
        int[] rttArr = new int[cap];
        int[] wsArr = new int[cap];
        byte[] outcomeArr = new byte[cap];
        int count = 0;

        try (Connection conn = duckDbSessionManager.openSession();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                String catStr = rs.getString(2);
                byte catCode;
                if ("MAKER_PLACE".equalsIgnoreCase(catStr)) {
                    catCode = ReplayClobLatencyModel.CAT_MAKER_PLACE;
                } else if ("MAKER_CANCEL".equalsIgnoreCase(catStr)) {
                    catCode = ReplayClobLatencyModel.CAT_MAKER_CANCEL;
                } else if ("TAKER_ORDER".equalsIgnoreCase(catStr)) {
                    catCode = ReplayClobLatencyModel.CAT_TAKER_ORDER;
                } else if ("BASELINE_TIME".equalsIgnoreCase(catStr)) {
                    catCode = ReplayClobLatencyModel.CAT_BASELINE_TIME;
                } else {
                    continue;
                }
                String srcStr = rs.getString(3);
                byte srcCode = "LIVE_ORDER".equalsIgnoreCase(srcStr)
                        ? ReplayClobLatencyModel.SRC_LIVE_ORDER
                        : ReplayClobLatencyModel.SRC_PROBE;
                int totalRtt = Math.max(0, rs.getInt(4));
                String outcomeStr = rs.getString(6);
                byte outcomeFlag = ("REJECTED".equalsIgnoreCase(outcomeStr)
                        && totalRtt >= ClobLatencyModel.SERVER_ORDER_TIMEOUT_MS)
                        ? ReplayClobLatencyModel.OUTCOME_TIMEOUT_500
                        : ReplayClobLatencyModel.OUTCOME_NORMAL;

                if (count == cap) {
                    cap <<= 1;
                    tsArr = Arrays.copyOf(tsArr, cap);
                    catArr = Arrays.copyOf(catArr, cap);
                    srcArr = Arrays.copyOf(srcArr, cap);
                    rttArr = Arrays.copyOf(rttArr, cap);
                    wsArr = Arrays.copyOf(wsArr, cap);
                    outcomeArr = Arrays.copyOf(outcomeArr, cap);
                }
                tsArr[count] = rs.getLong(1);
                catArr[count] = catCode;
                srcArr[count] = srcCode;
                rttArr[count] = totalRtt;
                wsArr[count] = rs.getInt(5);
                outcomeArr[count] = outcomeFlag;
                count++;
            }
        } catch (SQLException e) {
            Log.warnf("Failed loading order_latency Parquet window for %s (%s): %s",
                    dateStr, timeframe.getCode(), e.getMessage());
            return DailyOrderLatencyData.EMPTY;
        }

        if (count == 0) {
            return DailyOrderLatencyData.EMPTY;
        }
        return new DailyOrderLatencyData(
                Arrays.copyOf(tsArr, count),
                Arrays.copyOf(catArr, count),
                Arrays.copyOf(srcArr, count),
                Arrays.copyOf(rttArr, count),
                Arrays.copyOf(wsArr, count),
                Arrays.copyOf(outcomeArr, count));
    }

    /**
     * Discovers all Polymarket market archives for the requested symbol, candle timeframe, and date range
     * across daily {@code yyyy-MM-dd} subdirectories, sorted chronologically by candle start timestamp
     * {@code tStart} ascending.
     * <p>
     * Discovery relies strictly on {@code <yyyy-MM-dd>/<asset>-updown-<timeframe>-<timestamp>.parquet} paths
     * without reading any Parquet metadata. Market metadata is read lazily via
     * {@link #loadMarketMetadata(CollectorMarketMetadata, Map)} when each market is processed.
     *
     * @param symbol trading symbol (e.g. {@code "BTCUSDT"})
     * @param timeframe target candle timeframe (e.g. {@link Timeframe#FIFTEEN_MINUTES} or {@link Timeframe#FIVE_MINUTES})
     * @param startDate optional start date filter ({@code yyyy-MM-dd}, inclusive)
     * @param endDate optional end date filter ({@code yyyy-MM-dd}, inclusive)
     * @return chronologically ordered list of discovered market descriptors
     */
    public List<CollectorMarketMetadata> discoverMarkets(
            String symbol,
            Timeframe timeframe,
            String startDate,
            String endDate) {
        if (timeframe == null) {
            throw new IllegalArgumentException("timeframe cannot be null");
        }
        Path marketDir = getPolymarketMarketDir(symbol, timeframe);
        if (!Files.isDirectory(marketDir)) {
            Log.warnf("Collector market directory does not exist for symbol %s (%s): %s",
                    symbol, timeframe.getCode(), marketDir);
            return List.of();
        }

        if (Log.isInfoEnabled()) {
            Log.infof("Discovering markets for symbol=%s, timeframe=%s in %s (startDate=%s, endDate=%s)",
                    symbol, timeframe.getCode(), marketDir,
                    startDate != null ? startDate : "ALL", endDate != null ? endDate : "ALL");
        }

        String assetLower = extractBaseAsset(symbol).toLowerCase(Locale.ROOT);
        String filePrefix = assetLower + "-updown-" + timeframe.getCode() + "-";
        String fileSuffix = ".parquet";
        long candleDurationSec = timeframe.getDurationSeconds();

        LocalDate startLocalDate = (startDate != null && !startDate.isBlank())
                ? LocalDate.parse(startDate.trim())
                : null;
        LocalDate endLocalDate = (endDate != null && !endDate.isBlank())
                ? LocalDate.parse(endDate.trim())
                : null;

        long minStartEpoch = startLocalDate != null
                ? startLocalDate.atStartOfDay(ZoneOffset.UTC).toEpochSecond()
                : Long.MIN_VALUE;
        long maxStartEpoch = endLocalDate != null
                ? endLocalDate.plusDays(1).atStartOfDay(ZoneOffset.UTC).toEpochSecond() - 1L
                : Long.MAX_VALUE;

        record CandidateFile(long tStart, Path path) {}
        List<CandidateFile> candidates = new ArrayList<>();

        try (Stream<Path> dayDirs = Files.list(marketDir)) {
            Iterable<Path> dirIter = dayDirs::iterator;
            for (Path dayDir : dirIter) {
                if (!Files.isDirectory(dayDir)) {
                    continue;
                }
                LocalDate dirDate = parseDateDirectoryName(dayDir);
                if (dirDate == null) {
                    continue;
                }
                if (startLocalDate != null && dirDate.isBefore(startLocalDate)) {
                    continue;
                }
                if (endLocalDate != null && dirDate.isAfter(endLocalDate)) {
                    continue;
                }
                try (Stream<Path> files = Files.list(dayDir)) {
                    files.filter(Files::isRegularFile).forEach(path -> {
                        String name = path.getFileName().toString();
                        if (name.startsWith(filePrefix) && name.endsWith(fileSuffix)) {
                            String epochPart = name.substring(filePrefix.length(), name.length() - fileSuffix.length());
                            try {
                                long tStart = Long.parseLong(epochPart);
                                if (tStart >= minStartEpoch && tStart <= maxStartEpoch) {
                                    candidates.add(new CandidateFile(tStart, path));
                                }
                            } catch (NumberFormatException e) {
                                Log.warnf("Skipping market file with invalid epoch timestamp in filename: %s", path);
                            }
                        }
                    });
                }
            }
        } catch (IOException e) {
            Log.warnf("Failed to list collector market directory %s: %s", marketDir, e.getMessage());
            return List.of();
        }

        if (candidates.isEmpty()) {
            Log.warnf("No candidate market files found for symbol %s (%s) in date range [%s, %s]",
                    symbol, timeframe.getCode(), startDate, endDate);
            return List.of();
        }

        candidates.sort(Comparator.comparingLong(CandidateFile::tStart));

        List<CollectorMarketMetadata> result = new ArrayList<>(candidates.size());
        for (CandidateFile candidate : candidates) {
            long tStart = candidate.tStart();
            long tEnd = tStart + candleDurationSec;
            Instant startInstant = Instant.ofEpochSecond(tStart);
            String datetimeUtc = startInstant.toString();
            String dateStr = DATE_FORMATTER.format(startInstant);

            result.add(CollectorMarketMetadata.discovered(
                    tStart,
                    tEnd,
                    datetimeUtc,
                    dateStr,
                    candidate.path()
            ));
        }

        if (Log.isInfoEnabled()) {
            Log.infof("Discovered %d markets for symbol=%s, timeframe=%s",
                    result.size(), symbol, timeframe.getCode());
        }
        return result;
    }

    /**
     * Scans {@code <collectorDir>/polymarket/*-updown-<timeframe>} directories to discover all available
     * {@code (symbol, timeframe)} datasets together with their earliest/latest UTC dates, market counts,
     * and day counts.
     *
     * @return list of discovered {@link DatasetSymbolSummary} sorted with BTCUSDT first, then symbol alphabetically,
     *         and longer timeframes (15m) before shorter ones (5m)
     */
    public List<DatasetSymbolSummary> discoverAvailableDatasets() {
        Path polymarketDir = collectorRootDir.resolve("polymarket");
        if (!Files.isDirectory(polymarketDir)) {
            return List.of();
        }

        Set<String> discoveredBaseAssets = new LinkedHashSet<>();
        Timeframe[] timeframes = Timeframe.values();
        try (Stream<Path> dirs = Files.list(polymarketDir)) {
            dirs.filter(Files::isDirectory).forEach(dir -> {
                String dirName = dir.getFileName().toString();
                for (Timeframe tf : timeframes) {
                    String suffix = "-updown-" + tf.getCode();
                    if (dirName.endsWith(suffix) && dirName.length() > suffix.length()) {
                        String assetLower = dirName.substring(0, dirName.length() - suffix.length());
                        discoveredBaseAssets.add(assetLower.toUpperCase(Locale.ROOT));
                        break;
                    }
                }
            });
        } catch (IOException e) {
            Log.warnf("Failed scanning available datasets in %s: %s", polymarketDir, e.getMessage());
            return List.of();
        }

        List<DatasetSymbolSummary> summaries = new ArrayList<>(discoveredBaseAssets.size() * timeframes.length);
        for (String baseAsset : discoveredBaseAssets) {
            String symbol = baseAsset + "USDT";
            for (Timeframe tf : timeframes) {
                resolveDateBounds(symbol, tf).ifPresent(bounds -> summaries.add(new DatasetSymbolSummary(
                        symbol,
                        baseAsset,
                        tf.getCode(),
                        bounds.minDate(),
                        bounds.maxDate(),
                        bounds.marketCount(),
                        bounds.dayCount()
                )));
            }
        }

        summaries.sort((a, b) -> {
            if ("BTCUSDT".equals(a.symbol()) && !"BTCUSDT".equals(b.symbol())) {
                return -1;
            }
            if (!"BTCUSDT".equals(a.symbol()) && "BTCUSDT".equals(b.symbol())) {
                return 1;
            }
            int symCmp = a.symbol().compareTo(b.symbol());
            if (symCmp != 0) {
                return symCmp;
            }
            long durA = Timeframe.fromCode(a.timeframe()).getDurationSeconds();
            long durB = Timeframe.fromCode(b.timeframe()).getDurationSeconds();
            return Long.compare(durB, durA);
        });
        return List.copyOf(summaries);
    }

    /**
     * Resolves the inclusive earliest and latest UTC dates available for the specified symbol and timeframe
     * purely from {@code <yyyy-MM-dd>/<asset>-updown-<timeframe>-<epoch>.parquet} paths.
     *
     * @param symbol trading symbol (e.g. {@code "BTCUSDT"})
     * @param timeframe target candle timeframe
     * @return optional {@link DateBounds}, or empty if no market files exist
     */
    public Optional<DateBounds> resolveDateBounds(String symbol, Timeframe timeframe) {
        if (timeframe == null) {
            throw new IllegalArgumentException("timeframe cannot be null");
        }
        Path marketDir = getPolymarketMarketDir(symbol, timeframe);
        if (!Files.isDirectory(marketDir)) {
            return Optional.empty();
        }

        String assetLower = extractBaseAsset(symbol).toLowerCase(Locale.ROOT);
        String filePrefix = assetLower + "-updown-" + timeframe.getCode() + "-";
        String fileSuffix = ".parquet";

        long minEpoch = Long.MAX_VALUE;
        long maxEpoch = Long.MIN_VALUE;
        int count = 0;
        Set<String> days = new HashSet<>();

        try (Stream<Path> dayDirs = Files.list(marketDir)) {
            Iterable<Path> dirIter = dayDirs::iterator;
            for (Path dayDir : dirIter) {
                if (!Files.isDirectory(dayDir) || parseDateDirectoryName(dayDir) == null) {
                    continue;
                }
                try (Stream<Path> stream = Files.list(dayDir)) {
                    Iterable<Path> files = stream::iterator;
                    for (Path path : files) {
                        if (!Files.isRegularFile(path)) {
                            continue;
                        }
                        String name = path.getFileName().toString();
                        if (name.startsWith(filePrefix) && name.endsWith(fileSuffix)) {
                            String epochPart = name.substring(filePrefix.length(), name.length() - fileSuffix.length());
                            try {
                                long tStart = Long.parseLong(epochPart);
                                if (tStart < minEpoch) {
                                    minEpoch = tStart;
                                }
                                if (tStart > maxEpoch) {
                                    maxEpoch = tStart;
                                }
                                days.add(DATE_FORMATTER.format(Instant.ofEpochSecond(tStart)));
                                count++;
                            } catch (NumberFormatException ignored) {
                                // Ignore malformed filenames
                            }
                        }
                    }
                }
            }
        } catch (IOException e) {
            Log.warnf("Failed resolving date bounds in %s: %s", marketDir, e.getMessage());
            return Optional.empty();
        }

        if (count == 0) {
            return Optional.empty();
        }
        String minDate = DATE_FORMATTER.format(Instant.ofEpochSecond(minEpoch));
        String maxDate = DATE_FORMATTER.format(Instant.ofEpochSecond(maxEpoch));
        return Optional.of(new DateBounds(minDate, maxDate, count, days.size()));
    }

    private static LocalDate parseDateDirectoryName(Path dir) {
        Path fileName = dir.getFileName();
        if (fileName == null) {
            return null;
        }
        String name = fileName.toString();
        if (name.length() != 10) {
            return null;
        }
        try {
            return LocalDate.parse(name);
        } catch (RuntimeException e) {
            return null;
        }
    }

    /**
     * Summary of date bounds and file counts for a single symbol and timeframe's Polymarket archives.
     *
     * @param minDate earliest UTC date ({@code yyyy-MM-dd})
     * @param maxDate latest UTC date ({@code yyyy-MM-dd})
     * @param marketCount count of market Parquet files for the timeframe
     * @param dayCount count of distinct UTC days
     */
    public record DateBounds(String minDate, String maxDate, int marketCount, int dayCount) {
    }

    /**
     * Authoritative opening and closing 60s Chainlink TWAP prices downloaded from Polymarket Gamma API.
     *
     * @param tStart      candle start timestamp in epoch seconds UTC
     * @param priceToBeat authoritative opening 60s TWAP target price ({@code eventMetadata.priceToBeat})
     * @param finalPrice  authoritative closing 60s TWAP settlement price ({@code eventMetadata.finalPrice})
     */
    public record GammaMarketPrices(long tStart, double priceToBeat, double finalPrice) {
    }

    /**
     * Result of pre-run backtest dataset completeness validation across all required UTC days and feeds.
     *
     * @param valid        {@code true} if all required files exist for every UTC day in range
     * @param missingItems per-category list of missing data items with UTC dates
     * @param errorMessage formatted summary error message suitable for API and log reporting
     */
    public record DatasetValidationResult(boolean valid, List<String> missingItems, String errorMessage) {
    }

    /**
     * Validates that all required backtest datasets exist and are non-empty for every UTC day in
     * {@code [startDate, endDate]} inclusive:
     * Polymarket CLOB markets, Polymarket Gamma metadata, PolyBolt spot, PolyBolt 60s TWAP,
     * and CEX spot prices (Binance, Coinbase, Kraken asset/USD, and Kraken USDT/USD).
     *
     * @param symbol    trading symbol (e.g. {@code "BTCUSDT"})
     * @param timeframe target candle timeframe
     * @param startDate inclusive start UTC date ({@code yyyy-MM-dd})
     * @param endDate   inclusive end UTC date ({@code yyyy-MM-dd})
     * @return {@link DatasetValidationResult} detailing any missing categories and dates
     */
    public DatasetValidationResult validateDatasetCompleteness(
            String symbol,
            Timeframe timeframe,
            String startDate,
            String endDate) {
        if (timeframe == null) {
            throw new IllegalArgumentException("timeframe cannot be null");
        }
        if (startDate == null || startDate.isBlank() || endDate == null || endDate.isBlank()) {
            throw new IllegalArgumentException("startDate and endDate must not be blank");
        }

        LocalDate start = LocalDate.parse(startDate.trim());
        LocalDate end = LocalDate.parse(endDate.trim());
        if (start.isAfter(end)) {
            throw new IllegalArgumentException("startDate must not be after endDate");
        }

        String baseAsset = extractBaseAsset(symbol);
        String assetLower = baseAsset.toLowerCase(Locale.ROOT);
        String cryptoSym = assetLower + "usd";
        String binancePair = baseAsset + "USDT";
        String usdPair = baseAsset + "USD";
        String seriesPrefix = assetLower + "-updown-" + timeframe.getCode();
        String marketFilePrefix = seriesPrefix + "-";

        Map<String, List<String>> missingByCategory = new LinkedHashMap<>();
        String catMarkets = "Polymarket CLOB markets (" + seriesPrefix + ")";
        String catMetadata = "Polymarket Gamma metadata (" + seriesPrefix + "_metadata)";
        String catPbSpot = "PolyBolt spot (" + cryptoSym + "-price_crypto)";
        String catPbTwap = "PolyBolt 60s TWAP (" + cryptoSym + "-price_crypto_twap_60s)";
        String catBinance = "Binance spot (" + binancePair + "-aggTrades)";
        String catCoinbase = "Coinbase spot (" + usdPair + "-trades)";
        String catKrakenAsset = "Kraken spot (" + usdPair + "-trades)";
        String catKrakenUsdt = "Kraken USDT/USD spot (USDTUSD-trades)";

        for (LocalDate d = start; !d.isAfter(end); d = d.plusDays(1)) {
            String dateStr = d.toString();
            if (!hasMarketParquetFiles(getPolymarketMarketDayDir(symbol, timeframe, dateStr), marketFilePrefix)) {
                missingByCategory.computeIfAbsent(catMarkets, k -> new ArrayList<>()).add(dateStr);
            }
            if (!isNonEmptyRegularFile(getPolymarketMetadataFile(symbol, timeframe, dateStr))) {
                missingByCategory.computeIfAbsent(catMetadata, k -> new ArrayList<>()).add(dateStr);
            }
            if (!isNonEmptyRegularFile(getPolymarketCryptoPriceFile(symbol, dateStr))) {
                missingByCategory.computeIfAbsent(catPbSpot, k -> new ArrayList<>()).add(dateStr);
            }
            if (!isNonEmptyRegularFile(getPolymarketCryptoTwap60sFile(symbol, dateStr))) {
                missingByCategory.computeIfAbsent(catPbTwap, k -> new ArrayList<>()).add(dateStr);
            }
            if (!isNonEmptyRegularFile(getBinanceSpotAggTradesFile(symbol, dateStr))) {
                missingByCategory.computeIfAbsent(catBinance, k -> new ArrayList<>()).add(dateStr);
            }
            if (!isNonEmptyRegularFile(getCoinbaseSpotTradesFile(symbol, dateStr))) {
                missingByCategory.computeIfAbsent(catCoinbase, k -> new ArrayList<>()).add(dateStr);
            }
            if (!isNonEmptyRegularFile(getKrakenSpotTradesFile(symbol, dateStr))) {
                missingByCategory.computeIfAbsent(catKrakenAsset, k -> new ArrayList<>()).add(dateStr);
            }
            if (!isNonEmptyRegularFile(getKrakenSpotUsdtUsdTradesFile(dateStr))) {
                missingByCategory.computeIfAbsent(catKrakenUsdt, k -> new ArrayList<>()).add(dateStr);
            }
        }

        if (missingByCategory.isEmpty()) {
            return new DatasetValidationResult(true, List.of(), "");
        }

        List<String> missingItems = new ArrayList<>(missingByCategory.size());
        for (Map.Entry<String, List<String>> entry : missingByCategory.entrySet()) {
            missingItems.add(entry.getKey() + ": " + entry.getValue());
        }
        String errorMessage = "Missing required backtest data for " + binancePair
                + " [" + timeframe.getCode() + "] (" + start + " .. " + end + "): "
                + String.join("; ", missingItems);
        return new DatasetValidationResult(false, List.copyOf(missingItems), errorMessage);
    }

    private static boolean isNonEmptyRegularFile(Path file) {
        if (file == null || !Files.isRegularFile(file)) {
            return false;
        }
        try {
            return Files.size(file) > 0L;
        } catch (IOException e) {
            return false;
        }
    }

    private static boolean hasMarketParquetFiles(Path dayDir, String filePrefix) {
        if (dayDir == null || !Files.isDirectory(dayDir)) {
            return false;
        }
        try (Stream<Path> files = Files.list(dayDir)) {
            return files.anyMatch(path -> {
                if (!isNonEmptyRegularFile(path)) {
                    return false;
                }
                String name = path.getFileName().toString();
                return name.startsWith(filePrefix) && name.endsWith(".parquet");
            });
        } catch (IOException e) {
            return false;
        }
    }

    /**
     * Loads authoritative Gamma API opening ({@code price_to_beat}) and closing ({@code final_price})
     * prices for all markets on a single UTC day from the daily Gamma metadata Parquet file.
     *
     * @param symbol    trading symbol
     * @param timeframe target candle timeframe
     * @param dateStr   UTC date string ({@code yyyy-MM-dd})
     * @return map keyed by {@code tStart} epoch seconds UTC (empty map if file missing or unreadable)
     */
    public Map<Long, GammaMarketPrices> loadDailyGammaMetadata(
            String symbol,
            Timeframe timeframe,
            String dateStr) {
        Path metadataFile = getPolymarketMetadataFile(symbol, timeframe, dateStr);
        if (!isNonEmptyRegularFile(metadataFile)) {
            Log.warnf("Gamma metadata Parquet file missing or empty: %s", metadataFile);
            return Map.of();
        }
        String normPath = metadataFile.toAbsolutePath().toString().replace('\\', '/').replace("'", "''");
        String sql = "SELECT t_start, price_to_beat, final_price FROM read_parquet('" + normPath + "')";
        Map<Long, GammaMarketPrices> result = new HashMap<>(256);
        try (Connection conn = duckDbSessionManager.openSession();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                long tStart = rs.getLong(1);
                double priceToBeat = rs.getDouble(2);
                boolean openNull = rs.wasNull();
                double finalPrice = rs.getDouble(3);
                boolean closeNull = rs.wasNull();
                if (tStart > 0L
                        && !openNull && Double.isFinite(priceToBeat) && priceToBeat > 0.0
                        && !closeNull && Double.isFinite(finalPrice) && finalPrice > 0.0) {
                    result.put(tStart, new GammaMarketPrices(tStart, priceToBeat, finalPrice));
                }
            }
        } catch (SQLException e) {
            Log.warnf("Could not read Gamma metadata from %s: %s", metadataFile, e.getMessage());
            return Map.of();
        }
        return result;
    }

    /**
     * Lazily loads and validates the metadata for a single discovered market when the market is processed.
     * <p>
     * Extracts authoritative {@code twapOpen} ({@code priceToBeat}) and {@code twapClose} ({@code finalPrice})
     * strictly from the pre-loaded daily Gamma API metadata map, queries the typed CLOB Parquet header row
     * ({@code event_code = 0}) via DuckDB for {@code up_token_id} and {@code down_token_id}, and evaluates
     * market resolution strictly as {@code twapClose >= twapOpen ? UP : DOWN}.
     * If Gamma metadata or the token IDs are missing, logs a warning and returns {@link Optional#empty()}.
     *
     * @param discoveredMarket  initial market descriptor returned by {@link #discoverMarkets}
     * @param dailyGammaMetadata pre-loaded daily Gamma API metadata keyed by {@code tStart} epoch seconds
     * @return resolved {@link CollectorMarketMetadata}, or {@link Optional#empty()} if metadata is incomplete
     */
    public Optional<CollectorMarketMetadata> loadMarketMetadata(
            CollectorMarketMetadata discoveredMarket,
            Map<Long, GammaMarketPrices> dailyGammaMetadata) {

        if (discoveredMarket == null || discoveredMarket.marketParquetFile() == null) {
            Log.warn("Skipping market: discovered market descriptor or file path is null");
            return Optional.empty();
        }

        long tStart = discoveredMarket.tStart();
        long tEnd = discoveredMarket.tEnd();
        String datetimeUtc = discoveredMarket.datetimeUtc();
        String dateStr = discoveredMarket.dateStr();
        Path parquetFile = discoveredMarket.marketParquetFile();

        if (!Files.isRegularFile(parquetFile)) {
            Log.warnf("Skipping market at %d (%s): market Parquet file does not exist: %s",
                    tStart, datetimeUtc, parquetFile);
            return Optional.empty();
        }

        GammaMarketPrices gammaPrices = dailyGammaMetadata != null ? dailyGammaMetadata.get(tStart) : null;
        if (gammaPrices == null
                || !Double.isFinite(gammaPrices.priceToBeat()) || gammaPrices.priceToBeat() <= 0.0
                || !Double.isFinite(gammaPrices.finalPrice()) || gammaPrices.finalPrice() <= 0.0) {
            Log.warnf("Skipping market at %d (%s): authoritative Gamma metadata (priceToBeat/finalPrice) is missing for %s",
                    tStart, datetimeUtc, parquetFile);
            return Optional.empty();
        }

        double twapOpen = gammaPrices.priceToBeat();
        double twapClose = gammaPrices.finalPrice();

        ParsedMarketHeader header = readMarketHeader(parquetFile);
        if (header == null
                || header.upTokenId() == null || header.upTokenId().isBlank()
                || header.downTokenId() == null || header.downTokenId().isBlank()) {
            Log.warnf("Skipping market at %d (%s): missing CLOB token IDs (event_code=0) in %s",
                    tStart, datetimeUtc, parquetFile);
            return Optional.empty();
        }

        TradeDirection outcome = (twapClose >= twapOpen) ? TradeDirection.UP : TradeDirection.DOWN;

        return Optional.of(new CollectorMarketMetadata(
                tStart,
                tEnd,
                datetimeUtc,
                dateStr,
                parquetFile,
                header.upTokenId(),
                header.downTokenId(),
                twapOpen,
                twapClose,
                outcome
        ));
    }

    private record ParsedMarketHeader(String upTokenId, String downTokenId) {}

    private ParsedMarketHeader readMarketHeader(Path parquetFile) {
        String normPath = parquetFile.toAbsolutePath().toString().replace('\\', '/').replace("'", "''");
        String sql = "SELECT up_token_id, down_token_id FROM read_parquet('" + normPath + "') WHERE event_code = 0 LIMIT 1";

        try (Connection conn = duckDbSessionManager.openSession();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            if (rs.next()) {
                return new ParsedMarketHeader(rs.getString(1), rs.getString(2));
            }
        } catch (SQLException e) {
            Log.warnf("Could not read metadata row from %s: %s", parquetFile, e.getMessage());
            return null;
        }

        return null;
    }
}
