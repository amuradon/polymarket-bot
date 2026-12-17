package cz.polymarket.bot.backtest.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import cz.polymarket.bot.backtest.data.BacktestRunConfig;
import cz.polymarket.bot.backtest.data.MarketEquityPoint;
import cz.polymarket.bot.backtest.engine.BacktestResult;
import cz.polymarket.bot.calculator.ExecutionMetrics;
import cz.polymarket.bot.calculator.PerformanceMetrics;
import cz.polymarket.bot.calculator.PerformanceMetricsCalculator;
import cz.polymarket.bot.domain.Timeframe;
import cz.polymarket.bot.domain.TradeRecord;
import cz.polymarket.bot.strategy.TradeDirection;
import io.quarkus.logging.Log;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Persistent DuckDB repository storing backtest runs, full engine/strategy configuration snapshots,
 * per-market equity progression, and trade histories, and serving fast time-sliced comparisons
 * rebased from zero with recalculated quantitative metrics.
 */
@ApplicationScoped
public class BacktestHistoryRepository implements AutoCloseable {

    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {};
    private static final DateTimeFormatter DATE_FMT = DateTimeFormatter.ISO_LOCAL_DATE.withZone(ZoneOffset.UTC);

    private static final String SUMMARY_SELECT_COLUMNS = """
            run_id, label, strategy_name, symbol, timeframe,
            start_date, end_date,
            initial_capital, taker_clob_latency_ms, max_taker_clob_latency_ms, maker_clob_latency_ms, user_ws_latency_ms,
            clob_latency_mode, clob_latency_preset, clob_latency_params_json, maker_fee_rate,
            binance_delay_ms, kraken_delay_ms, coinbase_delay_ms,
            historical_maker_fill_mode, price_to_beat_fallback_delay_sec, indicator_overrides_json,
            strategy_overrides_json, total_markets,
            traded_candles, winning_candles, losing_candles, breakeven_candles, total_fills,
            win_rate_pct, total_net_pnl, total_fees, gross_pnl, gross_profit, gross_loss,
            profit_factor, max_drawdown_usd, max_drawdown_pct, expected_value_per_candle, avg_edge_at_fill,
            sharpe_ratio, sortino_ratio, final_balance,
            orders_submitted, orders_filled, fill_events, orders_cancelled, orders_rejected, orders_rejected_local, late_post_cancel_fills,
            execution_time_utc, duration_ms""";

    private static final String DETAIL_SELECT_COLUMNS = """
            run_id, label, strategy_name, symbol, timeframe,
            start_date, end_date,
            initial_capital, taker_clob_latency_ms, max_taker_clob_latency_ms, maker_clob_latency_ms, user_ws_latency_ms,
            clob_latency_mode, clob_latency_preset, clob_latency_params_json, maker_fee_rate,
            binance_delay_ms, kraken_delay_ms, coinbase_delay_ms,
            historical_maker_fill_mode, price_to_beat_fallback_delay_sec, indicator_overrides_json,
            strategy_params_json, strategy_overrides_json, total_markets,
            traded_candles, winning_candles, losing_candles, breakeven_candles, total_fills,
            win_rate_pct, total_net_pnl, total_fees, gross_pnl, gross_profit, gross_loss,
            profit_factor, max_drawdown_usd, max_drawdown_pct, expected_value_per_candle, avg_edge_at_fill,
            sharpe_ratio, sortino_ratio, final_balance,
            orders_submitted, orders_filled, fill_events, orders_cancelled, orders_rejected, orders_rejected_local, late_post_cancel_fills,
            execution_time_utc, duration_ms""";

    static {
        try {
            Class.forName("org.duckdb.DuckDBDriver");
        } catch (ClassNotFoundException e) {
            Log.fatal("Fatal error: DuckDB JDBC driver not found on classpath; history repository cannot run", e);
        }
    }

    private final Path historyDbPath;
    private final ObjectMapper objectMapper;
    private final PerformanceMetricsCalculator metricsCalculator;
    private final ReentrantLock dbLock = new ReentrantLock();
    private Connection connection;
    private boolean schemaInitialized;

    /**
     * CDI constructor injecting Jackson mapper, metrics calculator, and configured DuckDB file path.
     *
     * @param objectMapper Jackson mapper for configuration JSON serialization
     * @param metricsCalculator quantitative performance metrics calculator
     * @param historyDbPath filesystem path to the persistent DuckDB database file
     */
    @Inject
    public BacktestHistoryRepository(
            ObjectMapper objectMapper,
            PerformanceMetricsCalculator metricsCalculator,
            @ConfigProperty(name = "polymarket.backtest.history-db-path",
                    defaultValue = "/data/polymarket/duckdb/backtest-history.duckdb")
            String historyDbPath) {
        this(
                Path.of(validateNonBlank(historyDbPath, "historyDbPath")),
                objectMapper,
                metricsCalculator
        );
    }

    /**
     * Programmatic constructor for isolated unit tests using temporary DuckDB files.
     *
     * @param historyDbPath filesystem path to the persistent DuckDB database file
     * @param objectMapper Jackson mapper
     * @param metricsCalculator quantitative performance metrics calculator
     */
    public BacktestHistoryRepository(
            Path historyDbPath,
            ObjectMapper objectMapper,
            PerformanceMetricsCalculator metricsCalculator) {
        if (historyDbPath == null) {
            throw new IllegalArgumentException("historyDbPath cannot be null");
        }
        if (objectMapper == null) {
            throw new IllegalArgumentException("objectMapper cannot be null");
        }
        if (metricsCalculator == null) {
            throw new IllegalArgumentException("metricsCalculator cannot be null");
        }
        this.historyDbPath = historyDbPath.toAbsolutePath();
        this.objectMapper = objectMapper;
        this.metricsCalculator = metricsCalculator;
    }

    /**
     * Returns the absolute path to the persistent DuckDB history database file.
     *
     * @return database file path
     */
    public Path getHistoryDbPath() {
        return historyDbPath;
    }

    /**
     * Persists a completed backtest run together with all evaluated market points and executed trades
     * atomically inside a single DuckDB transaction.
     *
     * @param result completed {@link BacktestResult}
     */
    public void saveRun(BacktestResult result) {
        if (result == null) {
            throw new IllegalArgumentException("result cannot be null");
        }
        BacktestRunConfig cfg = result.config();
        PerformanceMetrics m = result.metrics();
        ExecutionMetrics em = result.executionMetrics() != null ? result.executionMetrics() : ExecutionMetrics.EMPTY;
        List<MarketEquityPoint> marketPoints = result.marketPoints() != null ? result.marketPoints() : List.of();
        List<TradeRecord> trades = result.trades() != null ? result.trades() : List.of();

        String paramsJson = serializeMap(cfg != null ? cfg.strategyParams() : Map.of());
        String overridesJson = serializeMap(cfg != null ? cfg.strategyOverrides() : Map.of());
        String indicatorOverridesJson = serializeMap(cfg != null ? cfg.indicatorOverrides() : Map.of());
        String clobLatencyMode = (cfg != null && cfg.clobLatencyMode() != null && !cfg.clobLatencyMode().isBlank())
                ? cfg.clobLatencyMode().trim().toUpperCase(Locale.ROOT)
                : "STATIC";
        String clobLatencyPreset = (cfg != null && cfg.clobLatencyPreset() != null && !cfg.clobLatencyPreset().isBlank())
                ? cfg.clobLatencyPreset().trim().toUpperCase(Locale.ROOT)
                : "EMPIRICAL";
        String clobLatencyParamsJson = serializeMap(cfg != null ? cfg.clobLatencyParams() : Map.of());
        String historicalMakerFillMode = (cfg != null && cfg.historicalMakerFillMode() != null && !cfg.historicalMakerFillMode().isBlank())
                ? cfg.historicalMakerFillMode().trim().toUpperCase(Locale.ROOT)
                : "TRADE_CORRELATED_FIFO";
        long priceToBeatFallbackDelaySec = cfg != null ? Math.max(0L, cfg.priceToBeatFallbackDelaySec()) : 25L;
        String configHash = cfg != null ? cfg.configHash() : "";

        dbLock.lock();
        try {
            Connection conn = ensureConnected();
            boolean prevAutoCommit = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                String insertRunSql = """
                        INSERT INTO backtest_runs (
                            run_id, label, strategy_name, symbol, timeframe, start_date, end_date,
                            initial_capital, taker_clob_latency_ms, max_taker_clob_latency_ms, maker_clob_latency_ms, user_ws_latency_ms,
                            clob_latency_mode, clob_latency_preset, clob_latency_params_json, maker_fee_rate,
                            binance_delay_ms, kraken_delay_ms, coinbase_delay_ms,
                            historical_maker_fill_mode, price_to_beat_fallback_delay_sec, indicator_overrides_json,
                            strategy_params_json, strategy_overrides_json,
                            total_markets, traded_candles, winning_candles, losing_candles, breakeven_candles, total_fills,
                            win_rate_pct, total_net_pnl, total_fees, gross_pnl, gross_profit, gross_loss,
                            profit_factor, max_drawdown_usd, max_drawdown_pct, expected_value_per_candle, avg_edge_at_fill,
                            sharpe_ratio, sortino_ratio, final_balance,
                            orders_submitted, orders_filled, fill_events, orders_cancelled, orders_rejected, orders_rejected_local, late_post_cancel_fills,
                            execution_time_utc, duration_ms, config_hash
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """;
                String resolvedTimeframe = resolveTimeframeCode(
                        cfg != null ? cfg.timeframe() : null,
                        cfg != null ? cfg.strategyParams() : null);
                try (PreparedStatement ps = conn.prepareStatement(insertRunSql)) {
                    ps.setString(1, result.runId());
                    ps.setString(2, result.label());
                    ps.setString(3, result.strategyName());
                    ps.setString(4, result.symbol());
                    ps.setString(5, resolvedTimeframe);
                    ps.setString(6, cfg != null ? cfg.startDate() : "");
                    ps.setString(7, cfg != null ? cfg.endDate() : "");
                    ps.setDouble(8, m.initialCapital());
                    ps.setLong(9, cfg != null ? cfg.takerClobLatencyMs() : 100L);
                    ps.setLong(10, cfg != null ? cfg.maxTakerClobLatencyMs() : 0L);
                    ps.setLong(11, cfg != null ? cfg.makerClobLatencyMs() : 25L);
                    ps.setLong(12, cfg != null ? cfg.userWsLatencyMs() : 0L);
                    ps.setString(13, clobLatencyMode);
                    ps.setString(14, clobLatencyPreset);
                    ps.setString(15, clobLatencyParamsJson);
                    ps.setDouble(16, cfg != null ? cfg.makerFeeRate() : 0.0);
                    ps.setLong(17, cfg != null ? cfg.binanceDelayMs() : 106L);
                    ps.setLong(18, cfg != null ? cfg.krakenDelayMs() : 14L);
                    ps.setLong(19, cfg != null ? cfg.coinbaseDelayMs() : 53L);
                    ps.setString(20, historicalMakerFillMode);
                    ps.setLong(21, priceToBeatFallbackDelaySec);
                    ps.setString(22, indicatorOverridesJson);
                    ps.setString(23, paramsJson);
                    ps.setString(24, overridesJson);
                    ps.setInt(25, result.totalMarkets());
                    ps.setInt(26, m.tradedCandles());
                    ps.setInt(27, m.winningCandles());
                    ps.setInt(28, m.losingCandles());
                    ps.setInt(29, m.breakevenCandles());
                    ps.setInt(30, m.totalFills());
                    ps.setDouble(31, m.winRatePct());
                    ps.setDouble(32, m.totalNetPnl());
                    ps.setDouble(33, m.totalFees());
                    ps.setDouble(34, m.grossPnl());
                    ps.setDouble(35, m.grossProfit());
                    ps.setDouble(36, m.grossLoss());
                    ps.setDouble(37, m.profitFactor());
                    ps.setDouble(38, m.maxDrawdownUsd());
                    ps.setDouble(39, m.maxDrawdownPct());
                    ps.setDouble(40, m.expectedValuePerCandle());
                    ps.setDouble(41, m.avgEdgeAtFill());
                    ps.setDouble(42, m.sharpeRatio());
                    ps.setDouble(43, m.sortinoRatio());
                    ps.setDouble(44, m.finalBalance());
                    ps.setLong(45, em.ordersSubmitted());
                    ps.setLong(46, em.ordersFilled());
                    ps.setLong(47, em.fillEvents());
                    ps.setLong(48, em.ordersCancelled());
                    ps.setLong(49, em.ordersRejected());
                    ps.setLong(50, em.ordersRejectedLocal());
                    ps.setLong(51, em.latePostCancelFills());
                    ps.setString(52, result.executionTimeUtc().toString());
                    ps.setLong(53, result.durationMs());
                    ps.setString(54, configHash);
                    ps.executeUpdate();
                }

                insertMarketPoints(conn, result.runId(), marketPoints);
                insertTrades(conn, result.runId(), trades);

                conn.commit();
                if (Log.isInfoEnabled()) {
                    Log.infof("Saved backtest run %s (%s) to DuckDB history: markets=%d, trades=%d",
                            result.runId(), result.label(), marketPoints.size(), trades.size());
                }
            } catch (SQLException e) {
                try {
                    conn.rollback();
                } catch (SQLException ignored) {
                }
                throw e;
            } finally {
                try {
                    conn.setAutoCommit(prevAutoCommit);
                } catch (SQLException ignored) {
                }
            }
        } catch (SQLException e) {
            resetConnectionIfFatal(e);
            Log.errorf(e, "Failed saving backtest run %s to DuckDB: %s", result.runId(), e.getMessage());
            throw new IllegalStateException("Failed saving backtest run to DuckDB: " + e.getMessage(), e);
        } finally {
            dbLock.unlock();
        }
    }

    /**
     * Lists persisted backtest runs ordered newest first, optionally filtered by strategy, symbol, and timeframe.
     *
     * @param strategyFilter optional strategy name filter
     * @param symbolFilter optional symbol filter
     * @param timeframeFilter optional timeframe filter ({@code "5m"} or {@code "15m"})
     * @return list of {@link RunSummaryDto}
     */
    public List<RunSummaryDto> listRuns(String strategyFilter, String symbolFilter, String timeframeFilter) {
        StringBuilder sql = new StringBuilder("SELECT ").append(SUMMARY_SELECT_COLUMNS)
                .append(" FROM backtest_runs WHERE 1=1");
        List<Object> params = new ArrayList<>(3);
        if (strategyFilter != null && !strategyFilter.isBlank()) {
            sql.append(" AND strategy_name = ?");
            params.add(strategyFilter.trim());
        }
        if (symbolFilter != null && !symbolFilter.isBlank()) {
            sql.append(" AND symbol = ?");
            params.add(symbolFilter.trim().toUpperCase(Locale.ROOT));
        }
        if (timeframeFilter != null && !timeframeFilter.isBlank()) {
            sql.append(" AND LOWER(timeframe) = LOWER(?)");
            params.add(timeframeFilter.trim());
        }
        sql.append(" ORDER BY execution_time_utc DESC");

        dbLock.lock();
        try {
            Connection conn = ensureConnected();
            try (PreparedStatement ps = conn.prepareStatement(sql.toString())) {
                for (int i = 0; i < params.size(); i++) {
                    ps.setObject(i + 1, params.get(i));
                }
                List<RunSummaryDto> runs = new ArrayList<>();
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        runs.add(mapSummaryRow(rs));
                    }
                }
                return Collections.unmodifiableList(runs);
            }
        } catch (SQLException e) {
            resetConnectionIfFatal(e);
            Log.errorf(e, "Failed listing backtest runs from DuckDB: %s", e.getMessage());
            throw new IllegalStateException("Failed listing backtest runs: " + e.getMessage(), e);
        } finally {
            dbLock.unlock();
        }
    }

    /**
     * Loads full metadata and resolved configuration for a single persisted run.
     *
     * @param runId unique run identifier
     * @return optional {@link RunDetailDto}
     */
    public Optional<RunDetailDto> getRun(String runId) {
        if (runId == null || runId.isBlank()) {
            return Optional.empty();
        }
        String sql = "SELECT " + DETAIL_SELECT_COLUMNS + " FROM backtest_runs WHERE run_id = ?";
        dbLock.lock();
        try {
            Connection conn = ensureConnected();
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                ps.setString(1, runId.trim());
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        return Optional.empty();
                    }
                    return Optional.of(mapDetailRow(rs));
                }
            }
        } catch (SQLException e) {
            resetConnectionIfFatal(e);
            Log.errorf(e, "Failed loading backtest run %s: %s", runId, e.getMessage());
            throw new IllegalStateException("Failed loading backtest run: " + e.getMessage(), e);
        } finally {
            dbLock.unlock();
        }
    }

    /**
     * Finds the newest persisted run matching the given deterministic configuration hash.
     *
     * @param configHash 64-character SHA-256 configuration hash
     * @return optional matching {@link RunSummaryDto}
     */
    public Optional<RunSummaryDto> findLatestRunByConfigHash(String configHash) {
        if (configHash == null || configHash.isBlank()) {
            return Optional.empty();
        }
        String sql = "SELECT " + SUMMARY_SELECT_COLUMNS
                + " FROM backtest_runs WHERE config_hash = ? ORDER BY execution_time_utc DESC LIMIT 1";
        dbLock.lock();
        try {
            Connection conn = ensureConnected();
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                ps.setString(1, configHash.trim());
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        return Optional.empty();
                    }
                    return Optional.of(mapSummaryRow(rs));
                }
            }
        } catch (SQLException e) {
            resetConnectionIfFatal(e);
            Log.errorf(e, "Failed querying run by configHash %s: %s", configHash, e.getMessage());
            throw new IllegalStateException("Failed querying run by configHash: " + e.getMessage(), e);
        } finally {
            dbLock.unlock();
        }
    }

    /**
     * Returns the set of distinct UTC dates ({@code yyyy-MM-dd}) already stored in {@code backtest_market_points}
     * for the specified run.
     *
     * @param runId target run identifier
     * @return set of stored UTC date strings
     */
    public Set<String> getStoredDatesForRun(String runId) {
        if (runId == null || runId.isBlank()) {
            return Set.of();
        }
        dbLock.lock();
        try {
            Connection conn = ensureConnected();
            Set<String> dates = new LinkedHashSet<>();
            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT DISTINCT date_utc FROM backtest_market_points WHERE run_id = ?")) {
                ps.setString(1, runId.trim());
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        String d = rs.getString(1);
                        if (d != null && !d.isBlank()) {
                            dates.add(d);
                        }
                    }
                }
            }
            return Collections.unmodifiableSet(dates);
        } catch (SQLException e) {
            resetConnectionIfFatal(e);
            Log.errorf(e, "Failed loading stored dates for run %s: %s", runId, e.getMessage());
            throw new IllegalStateException("Failed loading stored dates: " + e.getMessage(), e);
        } finally {
            dbLock.unlock();
        }
    }

    /**
     * Loads a complete {@link BacktestResult} (summary, config, market points, and trades) from DuckDB
     * for an existing run without re-running simulation.
     *
     * @param runId target run identifier
     * @param mergedIntoExisting whether this result reflects an incremental merge operation
     * @param skippedDays count of UTC days skipped as already present
     * @return optional {@link BacktestResult}
     */
    public Optional<BacktestResult> loadFullResult(String runId, boolean mergedIntoExisting, int skippedDays) {
        if (runId == null || runId.isBlank()) {
            return Optional.empty();
        }
        String trimmed = runId.trim();
        dbLock.lock();
        try {
            Connection conn = ensureConnected();
            Optional<RunDetailDto> detailOpt = loadRunDetailInternal(conn, trimmed);
            if (detailOpt.isEmpty()) {
                return Optional.empty();
            }
            RunDetailDto detail = detailOpt.get();
            List<MarketEquityPoint> points = loadMarketPointsInternal(conn, trimmed, Set.of());
            List<TradeRecord> trades = loadTradesInternal(conn, trimmed, Set.of());
            RunSummaryDto s = detail.summary();
            return Optional.of(new BacktestResult(
                    s.runId(),
                    s.label(),
                    s.strategyName(),
                    s.symbol(),
                    Instant.parse(s.executionTimeUtc()),
                    s.durationMs(),
                    s.totalMarkets(),
                    detail.config(),
                    s.metrics(),
                    s.executionMetrics(),
                    Collections.unmodifiableList(points),
                    Collections.unmodifiableList(trades),
                    mergedIntoExisting,
                    skippedDays
            ));
        } catch (SQLException e) {
            resetConnectionIfFatal(e);
            Log.errorf(e, "Failed loading full result for run %s: %s", runId, e.getMessage());
            throw new IllegalStateException("Failed loading full result: " + e.getMessage(), e);
        } finally {
            dbLock.unlock();
        }
    }

    /**
     * Merges newly simulated market points and trades into an existing persisted run atomically,
     * optionally overwriting specified UTC days, chronologically replaying account balances,
     * and recomputing full-period {@link PerformanceMetrics}.
     *
     * @param existingRunId target run identifier in DuckDB
     * @param explicitLabel optional explicit user label (when null/blank, preserves custom label or refreshes auto-generated date span)
     * @param latestConfig resolved configuration snapshot of the incremental execution
     * @param newMarketPoints newly simulated per-market equity points
     * @param newTrades newly simulated trade records
     * @param overwrittenDates UTC dates to replace rather than preserve from existing storage
     * @param durationMs incremental simulation wall-clock duration in milliseconds
     * @param skippedDays count of UTC days skipped because they were already stored
     * @return updated full {@link BacktestResult} reflecting the merged timeline
     */
    public BacktestResult mergeRunDays(
            String existingRunId,
            String explicitLabel,
            BacktestRunConfig latestConfig,
            List<MarketEquityPoint> newMarketPoints,
            List<TradeRecord> newTrades,
            Set<String> overwrittenDates,
            long durationMs,
            int skippedDays) {
        if (existingRunId == null || existingRunId.isBlank()) {
            throw new IllegalArgumentException("existingRunId cannot be null or blank");
        }
        if (latestConfig == null) {
            throw new IllegalArgumentException("latestConfig cannot be null");
        }
        String runId = existingRunId.trim();
        Set<String> excludedDates = overwrittenDates != null ? overwrittenDates : Set.of();

        dbLock.lock();
        try {
            Connection conn = ensureConnected();
            RunDetailDto existingDetail = loadRunDetailInternal(conn, runId)
                    .orElseThrow(() -> new IllegalArgumentException("Run not found for merge: " + runId));

            List<MarketEquityPoint> existingPoints = loadMarketPointsInternal(conn, runId, excludedDates);
            List<TradeRecord> existingTrades = loadTradesInternal(conn, runId, excludedDates);

            // Merge market points chronologically by tStart (new overwrites existing on same tStart)
            Map<Long, MarketEquityPoint> mergedPointsByTStart = new LinkedHashMap<>();
            for (MarketEquityPoint mp : existingPoints) {
                mergedPointsByTStart.put(mp.tStart(), mp);
            }
            Set<Long> newMarketTStarts = new LinkedHashSet<>();
            if (newMarketPoints != null) {
                for (MarketEquityPoint mp : newMarketPoints) {
                    mergedPointsByTStart.put(mp.tStart(), mp);
                    newMarketTStarts.add(mp.tStart());
                }
            }
            List<MarketEquityPoint> sortedRawPoints = new ArrayList<>(mergedPointsByTStart.values());
            sortedRawPoints.sort(java.util.Comparator.comparingLong(MarketEquityPoint::tStart));

            // Group existing & new trades by intervalStartSec (new trades replace same-market trades)
            Map<Long, List<TradeRecord>> tradesByMarket = new LinkedHashMap<>();
            for (TradeRecord tr : existingTrades) {
                if (!newMarketTStarts.contains(tr.intervalStartSec())) {
                    tradesByMarket.computeIfAbsent(tr.intervalStartSec(), k -> new ArrayList<>()).add(tr);
                }
            }
            if (newTrades != null) {
                for (TradeRecord tr : newTrades) {
                    tradesByMarket.computeIfAbsent(tr.intervalStartSec(), k -> new ArrayList<>()).add(tr);
                }
            }

            // Deterministic chronological balance & per-market execution counter replay across merged timeline
            double initialCapital = latestConfig.initialCapital();
            double runningBalance = initialCapital;
            long mergedSubmitted = 0L;
            long mergedFilled = 0L;
            long mergedFillEvents = 0L;
            long mergedCancelled = 0L;
            long mergedRejected = 0L;
            long mergedRejectedLocal = 0L;
            long mergedLateFills = 0L;

            List<MarketEquityPoint> finalizedPoints = new ArrayList<>(sortedRawPoints.size());
            List<TradeRecord> finalizedTrades = new ArrayList<>();
            String mergedStartDate = null;
            String mergedEndDate = null;

            for (MarketEquityPoint mp : sortedRawPoints) {
                if (mergedStartDate == null || mp.dateUtc().compareTo(mergedStartDate) < 0) {
                    mergedStartDate = mp.dateUtc();
                }
                if (mergedEndDate == null || mp.dateUtc().compareTo(mergedEndDate) > 0) {
                    mergedEndDate = mp.dateUtc();
                }

                List<TradeRecord> mTrades = tradesByMarket.remove(mp.tStart());
                if (mTrades != null) {
                    for (TradeRecord tr : mTrades) {
                        runningBalance += tr.netPnl();
                        finalizedTrades.add(new TradeRecord(
                                tr.entryTimeUtc(),
                                tr.intervalStartSec(),
                                tr.side(),
                                tr.entryPrice(),
                                tr.exitPrice(),
                                tr.sizeUsd(),
                                tr.shares(),
                                tr.feeUsd(),
                                tr.netPnl(),
                                tr.exitReason(),
                                tr.modelProbability(),
                                tr.marketPrice(),
                                tr.edge(),
                                tr.isWin(),
                                runningBalance
                        ));
                    }
                }

                mergedSubmitted += mp.ordersSubmitted();
                mergedFilled += mp.ordersFilled();
                mergedFillEvents += mp.fillEvents();
                mergedCancelled += mp.ordersCancelled();
                mergedRejected += mp.ordersRejected();
                mergedRejectedLocal += mp.ordersRejectedLocal();
                mergedLateFills += mp.latePostCancelFills();
                finalizedPoints.add(new MarketEquityPoint(
                        mp.tStart(),
                        mp.dateUtc(),
                        mp.tradesCount(),
                        mp.winningTrades(),
                        mp.netPnl(),
                        mp.feesUsd(),
                        mp.ordersSubmitted(),
                        mp.ordersFilled(),
                        mp.fillEvents(),
                        mp.ordersCancelled(),
                        mp.ordersRejected(),
                        mp.ordersRejectedLocal(),
                        mp.latePostCancelFills(),
                        mp.evaluated(),
                        runningBalance
                ));
            }

            // Preserve any orphan trades not matched to a market point in chronological order
            if (!tradesByMarket.isEmpty()) {
                List<Long> remainingStarts = new ArrayList<>(tradesByMarket.keySet());
                Collections.sort(remainingStarts);
                for (Long tStart : remainingStarts) {
                    for (TradeRecord tr : tradesByMarket.get(tStart)) {
                        runningBalance += tr.netPnl();
                        finalizedTrades.add(new TradeRecord(
                                tr.entryTimeUtc(),
                                tr.intervalStartSec(),
                                tr.side(),
                                tr.entryPrice(),
                                tr.exitPrice(),
                                tr.sizeUsd(),
                                tr.shares(),
                                tr.feeUsd(),
                                tr.netPnl(),
                                tr.exitReason(),
                                tr.modelProbability(),
                                tr.marketPrice(),
                                tr.edge(),
                                tr.isWin(),
                                runningBalance
                        ));
                    }
                }
            }

            if (mergedStartDate == null) {
                mergedStartDate = latestConfig.startDate();
            }
            if (mergedEndDate == null) {
                mergedEndDate = latestConfig.endDate();
            }

            String tf = resolveTimeframeCode(latestConfig.timeframe(), latestConfig.strategyParams());
            long tfSec = resolveTimeframeDurationSeconds(tf);
            double durationDays = computePointsDurationDays(finalizedPoints, tfSec, mergedStartDate, mergedEndDate);
            PerformanceMetrics mergedMetrics = metricsCalculator.calculate(
                    finalizedTrades, initialCapital, durationDays);

            ExecutionMetrics mergedExecutionMetrics = new ExecutionMetrics(
                    mergedSubmitted,
                    mergedFilled,
                    mergedFillEvents,
                    mergedCancelled,
                    mergedRejected,
                    mergedRejectedLocal,
                    mergedLateFills
            );

            String existingLabel = existingDetail.summary().label();
            String autoPrefixLegacy = latestConfig.strategyName() + " (";
            String autoPrefixTf = latestConfig.strategyName() + " [" + tf + "] (";
            String resolvedLabel;
            if (explicitLabel != null && !explicitLabel.isBlank()) {
                resolvedLabel = explicitLabel.trim();
            } else if (existingLabel != null && existingLabel.endsWith(")")
                    && (existingLabel.startsWith(autoPrefixTf) || existingLabel.startsWith(autoPrefixLegacy))) {
                resolvedLabel = latestConfig.strategyName() + " [" + tf + "] (" + mergedStartDate + " .. " + mergedEndDate + ")";
            } else {
                resolvedLabel = (existingLabel != null && !existingLabel.isBlank())
                        ? existingLabel
                        : latestConfig.strategyName() + " [" + tf + "] (" + mergedStartDate + " .. " + mergedEndDate + ")";
            }

            Instant completedAt = Instant.now();
            BacktestRunConfig mergedConfig = new BacktestRunConfig(
                    latestConfig.strategyName(),
                    latestConfig.symbol(),
                    tf,
                    mergedStartDate,
                    mergedEndDate,
                    latestConfig.initialCapital(),
                    latestConfig.takerClobLatencyMs(),
                    latestConfig.maxTakerClobLatencyMs(),
                    latestConfig.makerClobLatencyMs(),
                    latestConfig.userWsLatencyMs(),
                    latestConfig.clobLatencyMode(),
                    latestConfig.clobLatencyPreset(),
                    latestConfig.clobLatencyParams(),
                    latestConfig.makerFeeRate(),
                    latestConfig.binanceDelayMs(),
                    latestConfig.krakenDelayMs(),
                    latestConfig.coinbaseDelayMs(),
                    latestConfig.historicalMakerFillMode(),
                    latestConfig.priceToBeatFallbackDelaySec(),
                    latestConfig.indicatorOverrides(),
                    latestConfig.strategyParams(),
                    latestConfig.strategyOverrides()
            );

            boolean prevAutoCommit = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                try (PreparedStatement ps = conn.prepareStatement("DELETE FROM backtest_trades WHERE run_id = ?")) {
                    ps.setString(1, runId);
                    ps.executeUpdate();
                }
                try (PreparedStatement ps = conn.prepareStatement("DELETE FROM backtest_market_points WHERE run_id = ?")) {
                    ps.setString(1, runId);
                    ps.executeUpdate();
                }
                String updateRunSql = """
                        UPDATE backtest_runs SET
                            label = ?, timeframe = ?, start_date = ?, end_date = ?,
                            total_markets = ?, traded_candles = ?, winning_candles = ?, losing_candles = ?, breakeven_candles = ?, total_fills = ?,
                            win_rate_pct = ?, total_net_pnl = ?, total_fees = ?, gross_pnl = ?, gross_profit = ?, gross_loss = ?,
                            profit_factor = ?, max_drawdown_usd = ?, max_drawdown_pct = ?, expected_value_per_candle = ?, avg_edge_at_fill = ?,
                            sharpe_ratio = ?, sortino_ratio = ?, final_balance = ?,
                            orders_submitted = ?, orders_filled = ?, fill_events = ?, orders_cancelled = ?, orders_rejected = ?, orders_rejected_local = ?, late_post_cancel_fills = ?,
                            execution_time_utc = ?, duration_ms = ?, config_hash = ?
                        WHERE run_id = ?
                        """;
                try (PreparedStatement ps = conn.prepareStatement(updateRunSql)) {
                    ps.setString(1, resolvedLabel);
                    ps.setString(2, tf);
                    ps.setString(3, mergedStartDate);
                    ps.setString(4, mergedEndDate);
                    ps.setInt(5, finalizedPoints.size());
                    ps.setInt(6, mergedMetrics.tradedCandles());
                    ps.setInt(7, mergedMetrics.winningCandles());
                    ps.setInt(8, mergedMetrics.losingCandles());
                    ps.setInt(9, mergedMetrics.breakevenCandles());
                    ps.setInt(10, mergedMetrics.totalFills());
                    ps.setDouble(11, mergedMetrics.winRatePct());
                    ps.setDouble(12, mergedMetrics.totalNetPnl());
                    ps.setDouble(13, mergedMetrics.totalFees());
                    ps.setDouble(14, mergedMetrics.grossPnl());
                    ps.setDouble(15, mergedMetrics.grossProfit());
                    ps.setDouble(16, mergedMetrics.grossLoss());
                    ps.setDouble(17, mergedMetrics.profitFactor());
                    ps.setDouble(18, mergedMetrics.maxDrawdownUsd());
                    ps.setDouble(19, mergedMetrics.maxDrawdownPct());
                    ps.setDouble(20, mergedMetrics.expectedValuePerCandle());
                    ps.setDouble(21, mergedMetrics.avgEdgeAtFill());
                    ps.setDouble(22, mergedMetrics.sharpeRatio());
                    ps.setDouble(23, mergedMetrics.sortinoRatio());
                    ps.setDouble(24, mergedMetrics.finalBalance());
                    ps.setLong(25, mergedExecutionMetrics.ordersSubmitted());
                    ps.setLong(26, mergedExecutionMetrics.ordersFilled());
                    ps.setLong(27, mergedExecutionMetrics.fillEvents());
                    ps.setLong(28, mergedExecutionMetrics.ordersCancelled());
                    ps.setLong(29, mergedExecutionMetrics.ordersRejected());
                    ps.setLong(30, mergedExecutionMetrics.ordersRejectedLocal());
                    ps.setLong(31, mergedExecutionMetrics.latePostCancelFills());
                    ps.setString(32, completedAt.toString());
                    ps.setLong(33, durationMs);
                    ps.setString(34, mergedConfig.configHash());
                    ps.setString(35, runId);
                    ps.executeUpdate();
                }

                insertMarketPoints(conn, runId, finalizedPoints);
                insertTrades(conn, runId, finalizedTrades);

                conn.commit();
                if (Log.isInfoEnabled()) {
                    Log.infof("Merged incremental backtest into run %s (%s): span=%s..%s, markets=%d, fills=%d, skippedDays=%d",
                            runId, resolvedLabel, mergedStartDate, mergedEndDate,
                            finalizedPoints.size(), finalizedTrades.size(), skippedDays);
                }
                return new BacktestResult(
                        runId,
                        resolvedLabel,
                        mergedConfig.strategyName(),
                        mergedConfig.symbol(),
                        completedAt,
                        durationMs,
                        finalizedPoints.size(),
                        mergedConfig,
                        mergedMetrics,
                        mergedExecutionMetrics,
                        Collections.unmodifiableList(finalizedPoints),
                        Collections.unmodifiableList(finalizedTrades),
                        true,
                        skippedDays
                );
            } catch (SQLException e) {
                try {
                    conn.rollback();
                } catch (SQLException ignored) {
                }
                throw e;
            } finally {
                try {
                    conn.setAutoCommit(prevAutoCommit);
                } catch (SQLException ignored) {
                }
            }
        } catch (SQLException e) {
            resetConnectionIfFatal(e);
            Log.errorf(e, "Failed merging incremental days into run %s: %s", runId, e.getMessage());
            throw new IllegalStateException("Failed merging incremental days: " + e.getMessage(), e);
        } finally {
            dbLock.unlock();
        }
    }

    /**
     * Updates the human-readable label of an existing persisted run.
     *
     * @param runId unique run identifier
     * @param newLabel new non-blank label
     * @return {@code true} if the run existed and was updated
     */
    public boolean updateLabel(String runId, String newLabel) {
        if (runId == null || runId.isBlank()) {
            return false;
        }
        if (newLabel == null || newLabel.isBlank()) {
            throw new IllegalArgumentException("label must not be blank");
        }
        String trimmed = newLabel.trim();

        dbLock.lock();
        try {
            Connection conn = ensureConnected();
            try (PreparedStatement ps = conn.prepareStatement("UPDATE backtest_runs SET label = ? WHERE run_id = ?")) {
                ps.setString(1, trimmed);
                ps.setString(2, runId.trim());
                return ps.executeUpdate() > 0;
            }
        } catch (SQLException e) {
            resetConnectionIfFatal(e);
            Log.errorf(e, "Failed updating label for run %s: %s", runId, e.getMessage());
            throw new IllegalStateException("Failed updating label: " + e.getMessage(), e);
        } finally {
            dbLock.unlock();
        }
    }

    /**
     * Deletes a persisted backtest run and all its associated market points and trade records.
     *
     * @param runId unique run identifier
     * @return {@code true} if the run existed and was deleted
     */
    public boolean deleteRun(String runId) {
        if (runId == null || runId.isBlank()) {
            return false;
        }
        String trimmed = runId.trim();

        dbLock.lock();
        try {
            Connection conn = ensureConnected();
            boolean prevAutoCommit = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                try (PreparedStatement ps = conn.prepareStatement("DELETE FROM backtest_trades WHERE run_id = ?")) {
                    ps.setString(1, trimmed);
                    ps.executeUpdate();
                }
                try (PreparedStatement ps = conn.prepareStatement("DELETE FROM backtest_market_points WHERE run_id = ?")) {
                    ps.setString(1, trimmed);
                    ps.executeUpdate();
                }
                int deletedRuns;
                try (PreparedStatement ps = conn.prepareStatement("DELETE FROM backtest_runs WHERE run_id = ?")) {
                    ps.setString(1, trimmed);
                    deletedRuns = ps.executeUpdate();
                }
                conn.commit();
                return deletedRuns > 0;
            } catch (SQLException e) {
                try {
                    conn.rollback();
                } catch (SQLException ignored) {
                }
                throw e;
            } finally {
                try {
                    conn.setAutoCommit(prevAutoCommit);
                } catch (SQLException ignored) {
                }
            }
        } catch (SQLException e) {
            resetConnectionIfFatal(e);
            Log.errorf(e, "Failed deleting backtest run %s: %s", runId, e.getMessage());
            throw new IllegalStateException("Failed deleting backtest run: " + e.getMessage(), e);
        } finally {
            dbLock.unlock();
        }
    }

    /**
     * Deletes all persisted backtest runs together with all associated market points and trade records
     * atomically inside a single DuckDB transaction.
     *
     * @return count of deleted runs
     */
    public int deleteAllRuns() {
        dbLock.lock();
        try {
            Connection conn = ensureConnected();
            boolean prevAutoCommit = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try (Statement stmt = conn.createStatement()) {
                stmt.executeUpdate("DELETE FROM backtest_trades");
                stmt.executeUpdate("DELETE FROM backtest_market_points");
                int deletedRuns = stmt.executeUpdate("DELETE FROM backtest_runs");
                conn.commit();
                if (Log.isInfoEnabled()) {
                    Log.infof("Deleted all backtest runs from DuckDB history: deletedRuns=%d", deletedRuns);
                }
                return deletedRuns;
            } catch (SQLException e) {
                try {
                    conn.rollback();
                } catch (SQLException ignored) {
                }
                throw e;
            } finally {
                try {
                    conn.setAutoCommit(prevAutoCommit);
                } catch (SQLException ignored) {
                }
            }
        } catch (SQLException e) {
            resetConnectionIfFatal(e);
            Log.errorf(e, "Failed deleting all backtest runs: %s", e.getMessage());
            throw new IllegalStateException("Failed deleting all backtest runs: " + e.getMessage(), e);
        } finally {
            dbLock.unlock();
        }
    }

    /**
     * Compares one or more persisted runs over an optional UTC date slice at {@code DAY} or {@code MARKET}
     * granularity. Every series in the selected slice is rebased strictly from {@code 0.0} cumulative PnL
     * and quantitative metrics are recomputed for the slice window via {@link PerformanceMetricsCalculator}.
     *
     * @param runIds ordered list of run IDs to compare
     * @param granularity curve aggregation granularity ({@code DAY} or {@code MARKET})
     * @param fromDate optional inclusive start date ({@code yyyy-MM-dd})
     * @param toDate optional inclusive end date ({@code yyyy-MM-dd})
     * @return {@link ComparisonResponse} containing rebased curves, slice metrics, and parameter diffs
     */
    public ComparisonResponse compareRuns(
            List<String> runIds,
            EquityGranularity granularity,
            String fromDate,
            String toDate) {
        if (runIds == null || runIds.isEmpty()) {
            throw new IllegalArgumentException("runIds must contain at least one run ID");
        }
        EquityGranularity resolvedGranularity = granularity != null ? granularity : EquityGranularity.DAY;
        String resolvedFrom = parseOptionalIsoDate(fromDate, "fromDate");
        String resolvedTo = parseOptionalIsoDate(toDate, "toDate");
        if (resolvedFrom != null && resolvedTo != null && LocalDate.parse(resolvedFrom).isAfter(LocalDate.parse(resolvedTo))) {
            throw new IllegalArgumentException("fromDate must not be after toDate");
        }

        List<String> uniqueIds = new ArrayList<>();
        Set<String> seen = new LinkedHashSet<>();
        for (String id : runIds) {
            if (id != null && !id.isBlank() && seen.add(id.trim())) {
                uniqueIds.add(id.trim());
            }
        }
        if (uniqueIds.isEmpty()) {
            throw new IllegalArgumentException("runIds must contain at least one valid run ID");
        }

        dbLock.lock();
        try {
            Connection conn = ensureConnected();
            List<RunDetailDto> details = new ArrayList<>(uniqueIds.size());
            List<ComparedRunSeries> seriesList = new ArrayList<>(uniqueIds.size());
            String globalMinDate = null;
            String globalMaxDate = null;

            for (String runId : uniqueIds) {
                RunDetailDto detail = loadRunDetailInternal(conn, runId)
                        .orElseThrow(() -> new IllegalArgumentException("Run not found: " + runId));
                details.add(detail);

                if (globalMinDate == null || detail.summary().startDate().compareTo(globalMinDate) < 0) {
                    globalMinDate = detail.summary().startDate();
                }
                if (globalMaxDate == null || detail.summary().endDate().compareTo(globalMaxDate) > 0) {
                    globalMaxDate = detail.summary().endDate();
                }

                ComparedRunSeries series = buildComparedSeries(
                        conn, detail, resolvedGranularity, resolvedFrom, resolvedTo);
                seriesList.add(series);
            }

            List<ParameterDiffRow> parameterDiffs = computeParameterDiffs(details);
            return new ComparisonResponse(
                    resolvedGranularity.name(),
                    resolvedFrom,
                    resolvedTo,
                    globalMinDate,
                    globalMaxDate,
                    Collections.unmodifiableList(seriesList),
                    Collections.unmodifiableList(parameterDiffs)
            );
        } catch (SQLException e) {
            resetConnectionIfFatal(e);
            Log.errorf(e, "Failed comparing backtest runs: %s", e.getMessage());
            throw new IllegalStateException("Failed comparing backtest runs: " + e.getMessage(), e);
        } finally {
            dbLock.unlock();
        }
    }

    /**
     * Queries executed trades for a persisted run with optional date-slice, side, outcome, and text filters.
     *
     * @param runId target run identifier
     * @param fromDate optional inclusive start date ({@code yyyy-MM-dd})
     * @param toDate optional inclusive end date ({@code yyyy-MM-dd})
     * @param side optional direction filter ({@code UP} or {@code DOWN})
     * @param outcome optional win/loss filter ({@code WIN} or {@code LOSS})
     * @param search optional case-insensitive search substring across exit reason, timestamp, or market epoch
     * @param limit max rows per page (clamped to {@code [1, 1000]})
     * @param offset zero-based pagination offset
     * @return optional {@link TradesPageResponse}, or empty if run ID does not exist
     */
    public Optional<TradesPageResponse> queryTrades(
            String runId,
            String fromDate,
            String toDate,
            String side,
            String outcome,
            String search,
            int limit,
            int offset) {
        if (runId == null || runId.isBlank()) {
            return Optional.empty();
        }
        String resolvedFrom = parseOptionalIsoDate(fromDate, "fromDate");
        String resolvedTo = parseOptionalIsoDate(toDate, "toDate");
        if (resolvedFrom != null && resolvedTo != null && LocalDate.parse(resolvedFrom).isAfter(LocalDate.parse(resolvedTo))) {
            throw new IllegalArgumentException("fromDate must not be after toDate");
        }
        int clampedLimit = Math.min(1000, Math.max(1, limit));
        int clampedOffset = Math.max(0, offset);

        dbLock.lock();
        try {
            Connection conn = ensureConnected();
            if (!runExistsInternal(conn, runId.trim())) {
                return Optional.empty();
            }

            StringBuilder where = new StringBuilder(" WHERE run_id = ?");
            List<Object> params = new ArrayList<>();
            params.add(runId.trim());

            if (resolvedFrom != null) {
                where.append(" AND date_utc >= ?");
                params.add(resolvedFrom);
            }
            if (resolvedTo != null) {
                where.append(" AND date_utc <= ?");
                params.add(resolvedTo);
            }
            if (side != null && !side.isBlank() && !"ALL".equalsIgnoreCase(side.trim())) {
                where.append(" AND UPPER(side) = ?");
                params.add(side.trim().toUpperCase(Locale.ROOT));
            }
            if (outcome != null && !outcome.isBlank() && !"ALL".equalsIgnoreCase(outcome.trim())) {
                String normOutcome = outcome.trim().toUpperCase(Locale.ROOT);
                if ("WIN".equals(normOutcome)) {
                    where.append(" AND is_win = TRUE");
                } else if ("LOSS".equals(normOutcome)) {
                    where.append(" AND is_win = FALSE");
                }
            }
            if (search != null && !search.isBlank()) {
                where.append(" AND (LOWER(exit_reason) LIKE ? OR LOWER(entry_time_utc) LIKE ? OR CAST(interval_start_sec AS VARCHAR) LIKE ?)");
                String pattern = "%" + search.trim().toLowerCase(Locale.ROOT) + "%";
                params.add(pattern);
                params.add(pattern);
                params.add(pattern);
            }

            int totalCount = 0;
            String countSql = "SELECT COUNT(*) FROM backtest_trades" + where;
            try (PreparedStatement ps = conn.prepareStatement(countSql)) {
                for (int i = 0; i < params.size(); i++) {
                    ps.setObject(i + 1, params.get(i));
                }
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        totalCount = rs.getInt(1);
                    }
                }
            }

            String dataSql = """
                    SELECT entry_time_utc, interval_start_sec, side, entry_price, exit_price,
                           size_usd, shares, fee_usd, net_pnl, exit_reason, model_probability,
                           market_price, edge, is_win, balance_after_trade
                    FROM backtest_trades
                    """ + where + " ORDER BY trade_idx ASC LIMIT ? OFFSET ?";
            List<TradeRecord> trades = new ArrayList<>();
            try (PreparedStatement ps = conn.prepareStatement(dataSql)) {
                int idx = 1;
                for (Object param : params) {
                    ps.setObject(idx++, param);
                }
                ps.setInt(idx++, clampedLimit);
                ps.setInt(idx, clampedOffset);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        trades.add(mapTradeRow(rs));
                    }
                }
            }

            return Optional.of(new TradesPageResponse(
                    runId.trim(),
                    totalCount,
                    clampedLimit,
                    clampedOffset,
                    Collections.unmodifiableList(trades)
            ));
        } catch (SQLException e) {
            resetConnectionIfFatal(e);
            Log.errorf(e, "Failed querying trades for run %s: %s", runId, e.getMessage());
            throw new IllegalStateException("Failed querying trades: " + e.getMessage(), e);
        } finally {
            dbLock.unlock();
        }
    }

    /**
     * Closes the underlying persistent DuckDB connection cleanly on shutdown.
     */
    @PreDestroy
    @Override
    public void close() {
        dbLock.lock();
        try {
            if (connection != null) {
                try {
                    connection.close();
                } catch (SQLException e) {
                    Log.warnf("Failed closing DuckDB history connection cleanly: %s", e.getMessage());
                } finally {
                    connection = null;
                    schemaInitialized = false;
                }
            }
        } finally {
            dbLock.unlock();
        }
    }

    private Connection ensureConnected() throws SQLException {
        if (connection == null || connection.isClosed()) {
            Path parent = historyDbPath.getParent();
            if (parent != null) {
                try {
                    Files.createDirectories(parent);
                } catch (IOException e) {
                    throw new SQLException("Failed creating directory for DuckDB history file " + parent, e);
                }
            }
            connection = DriverManager.getConnection("jdbc:duckdb:" + historyDbPath);
            schemaInitialized = false;
        }
        if (!schemaInitialized) {
            try {
                initializeSchema(connection);
                schemaInitialized = true;
            } catch (SQLException e) {
                try {
                    connection.close();
                } catch (SQLException ignored) {
                } finally {
                    connection = null;
                    schemaInitialized = false;
                }
                throw e;
            }
        }
        return connection;
    }

    private void resetConnectionIfFatal(SQLException e) {
        if (connection == null) {
            schemaInitialized = false;
            return;
        }
        boolean shouldReset = false;
        try {
            shouldReset = connection.isClosed();
        } catch (SQLException ignored) {
            shouldReset = true;
        }
        if (!shouldReset && e != null && e.getMessage() != null) {
            String msg = e.getMessage().toLowerCase(Locale.ROOT);
            if (msg.contains("fatal") || msg.contains("invalidated")) {
                shouldReset = true;
            }
        }
        if (shouldReset) {
            Log.warnf("Resetting invalidated DuckDB history connection after fatal error: %s",
                    e != null ? e.getMessage() : "unknown");
            try {
                connection.close();
            } catch (SQLException ignored) {
            } finally {
                connection = null;
                schemaInitialized = false;
            }
        }
    }

    private void initializeSchema(Connection conn) throws SQLException {
        try (Statement stmt = conn.createStatement()) {
            stmt.execute("""
                    CREATE TABLE IF NOT EXISTS backtest_runs (
                        run_id VARCHAR PRIMARY KEY,
                        label VARCHAR NOT NULL,
                        strategy_name VARCHAR NOT NULL,
                        symbol VARCHAR NOT NULL,
                        timeframe VARCHAR NOT NULL DEFAULT '15m',
                        start_date VARCHAR NOT NULL,
                        end_date VARCHAR NOT NULL,
                        initial_capital DOUBLE NOT NULL,
                        taker_clob_latency_ms BIGINT NOT NULL DEFAULT 100,
                        max_taker_clob_latency_ms BIGINT NOT NULL DEFAULT 0,
                        maker_clob_latency_ms BIGINT NOT NULL DEFAULT 25,
                        user_ws_latency_ms BIGINT NOT NULL DEFAULT 0,
                        clob_latency_mode VARCHAR NOT NULL DEFAULT 'STATIC',
                        clob_latency_preset VARCHAR NOT NULL DEFAULT 'EMPIRICAL',
                        clob_latency_params_json VARCHAR NOT NULL DEFAULT '{}',
                        maker_fee_rate DOUBLE NOT NULL DEFAULT 0.0,
                        binance_delay_ms BIGINT NOT NULL,
                        kraken_delay_ms BIGINT NOT NULL,
                        coinbase_delay_ms BIGINT NOT NULL,
                        historical_maker_fill_mode VARCHAR NOT NULL DEFAULT 'TRADE_CORRELATED_FIFO',
                        price_to_beat_fallback_delay_sec BIGINT NOT NULL DEFAULT 25,
                        indicator_overrides_json VARCHAR NOT NULL DEFAULT '{}',
                        strategy_params_json VARCHAR NOT NULL,
                        strategy_overrides_json VARCHAR NOT NULL,
                        total_markets INTEGER NOT NULL,
                        traded_candles INTEGER NOT NULL,
                        winning_candles INTEGER NOT NULL,
                        losing_candles INTEGER NOT NULL,
                        breakeven_candles INTEGER NOT NULL,
                        total_fills INTEGER NOT NULL,
                        win_rate_pct DOUBLE NOT NULL,
                        total_net_pnl DOUBLE NOT NULL,
                        total_fees DOUBLE NOT NULL,
                        gross_pnl DOUBLE NOT NULL,
                        gross_profit DOUBLE NOT NULL,
                        gross_loss DOUBLE NOT NULL,
                        profit_factor DOUBLE NOT NULL,
                        max_drawdown_usd DOUBLE NOT NULL,
                        max_drawdown_pct DOUBLE NOT NULL,
                        expected_value_per_candle DOUBLE NOT NULL,
                        avg_edge_at_fill DOUBLE NOT NULL,
                        sharpe_ratio DOUBLE NOT NULL,
                        sortino_ratio DOUBLE NOT NULL,
                        final_balance DOUBLE NOT NULL,
                        orders_submitted BIGINT NOT NULL DEFAULT 0,
                        orders_filled BIGINT NOT NULL DEFAULT 0,
                        fill_events BIGINT NOT NULL DEFAULT 0,
                        orders_cancelled BIGINT NOT NULL DEFAULT 0,
                        orders_rejected BIGINT NOT NULL DEFAULT 0,
                        orders_rejected_local BIGINT NOT NULL DEFAULT 0,
                        late_post_cancel_fills BIGINT NOT NULL DEFAULT 0,
                        execution_time_utc VARCHAR NOT NULL,
                        duration_ms BIGINT NOT NULL,
                        config_hash VARCHAR NOT NULL
                    )
                    """);
            stmt.execute("""
                    CREATE TABLE IF NOT EXISTS backtest_market_points (
                        run_id VARCHAR NOT NULL,
                        market_idx INTEGER NOT NULL,
                        t_start BIGINT NOT NULL,
                        date_utc VARCHAR NOT NULL,
                        trades_count INTEGER NOT NULL,
                        winning_trades INTEGER NOT NULL,
                        net_pnl DOUBLE NOT NULL,
                        fees_usd DOUBLE NOT NULL,
                        orders_submitted INTEGER NOT NULL DEFAULT 0,
                        orders_filled INTEGER NOT NULL DEFAULT 0,
                        fill_events INTEGER NOT NULL DEFAULT 0,
                        orders_cancelled INTEGER NOT NULL DEFAULT 0,
                        orders_rejected INTEGER NOT NULL DEFAULT 0,
                        orders_rejected_local INTEGER NOT NULL DEFAULT 0,
                        late_post_cancel_fills INTEGER NOT NULL DEFAULT 0,
                        evaluated BOOLEAN NOT NULL,
                        balance_after DOUBLE NOT NULL
                    )
                    """);
            stmt.execute("""
                    CREATE TABLE IF NOT EXISTS backtest_trades (
                        run_id VARCHAR NOT NULL,
                        trade_idx INTEGER NOT NULL,
                        entry_time_utc VARCHAR NOT NULL,
                        interval_start_sec BIGINT NOT NULL,
                        date_utc VARCHAR NOT NULL,
                        side VARCHAR NOT NULL,
                        entry_price DOUBLE NOT NULL,
                        exit_price DOUBLE NOT NULL,
                        size_usd DOUBLE NOT NULL,
                        shares DOUBLE NOT NULL,
                        fee_usd DOUBLE NOT NULL,
                        net_pnl DOUBLE NOT NULL,
                        exit_reason VARCHAR NOT NULL,
                        model_probability DOUBLE NOT NULL,
                        market_price DOUBLE NOT NULL,
                        edge DOUBLE NOT NULL,
                        is_win BOOLEAN NOT NULL,
                        balance_after_trade DOUBLE NOT NULL
                    )
                    """);
        }
    }

    private static void insertMarketPoints(Connection conn, String runId, List<MarketEquityPoint> marketPoints)
            throws SQLException {
        if (marketPoints == null || marketPoints.isEmpty()) {
            return;
        }
        String insertPointSql = """
                INSERT INTO backtest_market_points (
                    run_id, market_idx, t_start, date_utc, trades_count, winning_trades,
                    net_pnl, fees_usd,
                    orders_submitted, orders_filled, fill_events, orders_cancelled, orders_rejected, orders_rejected_local, late_post_cancel_fills,
                    evaluated, balance_after
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """;
        try (PreparedStatement ps = conn.prepareStatement(insertPointSql)) {
            for (int i = 0; i < marketPoints.size(); i++) {
                MarketEquityPoint mp = marketPoints.get(i);
                ps.setString(1, runId);
                ps.setInt(2, i);
                ps.setLong(3, mp.tStart());
                ps.setString(4, mp.dateUtc());
                ps.setInt(5, mp.tradesCount());
                ps.setInt(6, mp.winningTrades());
                ps.setDouble(7, mp.netPnl());
                ps.setDouble(8, mp.feesUsd());
                ps.setInt(9, mp.ordersSubmitted());
                ps.setInt(10, mp.ordersFilled());
                ps.setInt(11, mp.fillEvents());
                ps.setInt(12, mp.ordersCancelled());
                ps.setInt(13, mp.ordersRejected());
                ps.setInt(14, mp.ordersRejectedLocal());
                ps.setInt(15, mp.latePostCancelFills());
                ps.setBoolean(16, mp.evaluated());
                ps.setDouble(17, mp.balanceAfter());
                ps.addBatch();
                if ((i + 1) % 2000 == 0) {
                    ps.executeBatch();
                }
            }
            ps.executeBatch();
        }
    }

    private static void insertTrades(Connection conn, String runId, List<TradeRecord> trades)
            throws SQLException {
        if (trades == null || trades.isEmpty()) {
            return;
        }
        String insertTradeSql = """
                INSERT INTO backtest_trades (
                    run_id, trade_idx, entry_time_utc, interval_start_sec, date_utc,
                    side, entry_price, exit_price, size_usd, shares, fee_usd, net_pnl,
                    exit_reason, model_probability, market_price, edge, is_win, balance_after_trade
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """;
        try (PreparedStatement ps = conn.prepareStatement(insertTradeSql)) {
            for (int i = 0; i < trades.size(); i++) {
                TradeRecord tr = trades.get(i);
                String dateUtc = DATE_FMT.format(Instant.ofEpochSecond(tr.intervalStartSec()));
                ps.setString(1, runId);
                ps.setInt(2, i);
                ps.setString(3, tr.entryTimeUtc());
                ps.setLong(4, tr.intervalStartSec());
                ps.setString(5, dateUtc);
                ps.setString(6, tr.side() != null ? tr.side().name() : TradeDirection.UP.name());
                ps.setDouble(7, tr.entryPrice());
                ps.setDouble(8, tr.exitPrice());
                ps.setDouble(9, tr.sizeUsd());
                ps.setDouble(10, tr.shares());
                ps.setDouble(11, tr.feeUsd());
                ps.setDouble(12, tr.netPnl());
                ps.setString(13, tr.exitReason() != null ? tr.exitReason() : "");
                ps.setDouble(14, tr.modelProbability());
                ps.setDouble(15, tr.marketPrice());
                ps.setDouble(16, tr.edge());
                ps.setBoolean(17, tr.isWin());
                ps.setDouble(18, tr.balanceAfterTrade());
                ps.addBatch();
                if ((i + 1) % 2000 == 0) {
                    ps.executeBatch();
                }
            }
            ps.executeBatch();
        }
    }

    private static List<MarketEquityPoint> loadMarketPointsInternal(
            Connection conn,
            String runId,
            Set<String> excludedDates) throws SQLException {
        String sql = """
                SELECT t_start, date_utc, trades_count, winning_trades,
                       net_pnl, fees_usd,
                       orders_submitted, orders_filled, fill_events, orders_cancelled, orders_rejected, orders_rejected_local, late_post_cancel_fills,
                       evaluated, balance_after
                FROM backtest_market_points
                WHERE run_id = ?
                ORDER BY market_idx ASC
                """;
        List<MarketEquityPoint> points = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, runId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String dateUtc = rs.getString(2);
                    if (excludedDates != null && excludedDates.contains(dateUtc)) {
                        continue;
                    }
                    points.add(new MarketEquityPoint(
                            rs.getLong(1),
                            dateUtc,
                            rs.getInt(3),
                            rs.getInt(4),
                            rs.getDouble(5),
                            rs.getDouble(6),
                            rs.getInt(7),
                            rs.getInt(8),
                            rs.getInt(9),
                            rs.getInt(10),
                            rs.getInt(11),
                            rs.getInt(12),
                            rs.getInt(13),
                            rs.getBoolean(14),
                            rs.getDouble(15)
                    ));
                }
            }
        }
        return points;
    }

    private static List<TradeRecord> loadTradesInternal(
            Connection conn,
            String runId,
            Set<String> excludedDates) throws SQLException {
        String sql = """
                SELECT entry_time_utc, interval_start_sec, side, entry_price, exit_price,
                       size_usd, shares, fee_usd, net_pnl, exit_reason, model_probability,
                       market_price, edge, is_win, balance_after_trade, date_utc
                FROM backtest_trades
                WHERE run_id = ?
                ORDER BY trade_idx ASC
                """;
        List<TradeRecord> trades = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, runId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String dateUtc = rs.getString(16);
                    if (excludedDates != null && excludedDates.contains(dateUtc)) {
                        continue;
                    }
                    trades.add(mapTradeRow(rs));
                }
            }
        }
        return trades;
    }

    private ComparedRunSeries buildComparedSeries(
            Connection conn,
            RunDetailDto detail,
            EquityGranularity granularity,
            String fromDate,
            String toDate) throws SQLException {
        String runId = detail.summary().runId();
        double initialCapital = detail.summary().initialCapital();

        StringBuilder pointWhere = new StringBuilder(" WHERE run_id = ?");
        List<Object> params = new ArrayList<>(3);
        params.add(runId);
        if (fromDate != null) {
            pointWhere.append(" AND date_utc >= ?");
            params.add(fromDate);
        }
        if (toDate != null) {
            pointWhere.append(" AND date_utc <= ?");
            params.add(toDate);
        }

        String pointsSql = (granularity == EquityGranularity.DAY)
                ? """
                  SELECT MIN(t_start), MAX(t_start), date_utc, COUNT(*), SUM(trades_count), SUM(winning_trades),
                         SUM(net_pnl), SUM(fees_usd),
                         SUM(orders_submitted), SUM(orders_filled), SUM(fill_events),
                         SUM(orders_cancelled), SUM(orders_rejected), SUM(orders_rejected_local), SUM(late_post_cancel_fills)
                  FROM backtest_market_points
                  """ + pointWhere + " GROUP BY date_utc ORDER BY date_utc ASC"
                : """
                  SELECT t_start, t_start, date_utc, 1, trades_count, winning_trades,
                         net_pnl, fees_usd,
                         orders_submitted, orders_filled, fill_events,
                         orders_cancelled, orders_rejected, orders_rejected_local, late_post_cancel_fills
                  FROM backtest_market_points
                  """ + pointWhere + " ORDER BY market_idx ASC";

        List<EquityCurvePointDto> points = new ArrayList<>();
        double cumPnl = 0.0;
        double peakEquity = initialCapital;
        String firstDate = null;
        String lastDate = null;
        long minSliceTStart = Long.MAX_VALUE;
        long maxSliceTStart = Long.MIN_VALUE;
        int sliceMarketsCount = 0;
        long sliceSubmitted = 0L;
        long sliceFilled = 0L;
        long sliceFillEvents = 0L;
        long sliceCancelled = 0L;
        long sliceRejected = 0L;
        long sliceRejectedLocal = 0L;
        long sliceLateFills = 0L;

        try (PreparedStatement ps = conn.prepareStatement(pointsSql)) {
            for (int i = 0; i < params.size(); i++) {
                ps.setObject(i + 1, params.get(i));
            }
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    long tStartMin = rs.getLong(1);
                    long tStartMax = rs.getLong(2);
                    String dateUtc = rs.getString(3);
                    int marketsCount = rs.getInt(4);
                    int tradesCount = rs.getInt(5);
                    int winningTrades = rs.getInt(6);
                    double periodPnl = rs.getDouble(7);
                    sliceSubmitted += rs.getLong(9);
                    sliceFilled += rs.getLong(10);
                    sliceFillEvents += rs.getLong(11);
                    sliceCancelled += rs.getLong(12);
                    sliceRejected += rs.getLong(13);
                    sliceRejectedLocal += rs.getLong(14);
                    sliceLateFills += rs.getLong(15);

                    if (firstDate == null) {
                        firstDate = dateUtc;
                    }
                    lastDate = dateUtc;
                    if (tStartMin > 0L && tStartMin < minSliceTStart) {
                        minSliceTStart = tStartMin;
                    }
                    if (tStartMax > 0L && tStartMax > maxSliceTStart) {
                        maxSliceTStart = tStartMax;
                    }
                    sliceMarketsCount += marketsCount;

                    cumPnl += periodPnl;
                    double equity = initialCapital + cumPnl;
                    if (equity > peakEquity) {
                        peakEquity = equity;
                    }
                    double ddUsd = peakEquity - equity;
                    double ddPct = peakEquity > 0.0 ? (ddUsd / peakEquity * 100.0) : 0.0;
                    double returnPct = initialCapital > 0.0 ? (cumPnl / initialCapital * 100.0) : 0.0;

                    long timestampMs = (granularity == EquityGranularity.DAY)
                            ? LocalDate.parse(dateUtc).atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli()
                            : tStartMin * 1000L;
                    String label = (granularity == EquityGranularity.DAY)
                            ? dateUtc
                            : Instant.ofEpochSecond(tStartMin).toString();

                    points.add(new EquityCurvePointDto(
                            timestampMs,
                            label,
                            dateUtc,
                            cumPnl,
                            returnPct,
                            periodPnl,
                            ddUsd,
                            ddPct,
                            tradesCount,
                            winningTrades,
                            marketsCount
                    ));
                }
            }
        }

        // Query trades in the exact same slice window and recompute metrics from zero
        String tradesSql = """
                SELECT entry_time_utc, interval_start_sec, side, entry_price, exit_price,
                       size_usd, shares, fee_usd, net_pnl, exit_reason, model_probability,
                       market_price, edge, is_win, balance_after_trade
                FROM backtest_trades
                """ + pointWhere + " ORDER BY trade_idx ASC";
        List<TradeRecord> sliceTrades = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(tradesSql)) {
            for (int i = 0; i < params.size(); i++) {
                ps.setObject(i + 1, params.get(i));
            }
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    sliceTrades.add(mapTradeRow(rs));
                }
            }
        }

        long tfSec = resolveTimeframeDurationSeconds(detail.summary().timeframe());
        double sliceDays;
        if (minSliceTStart != Long.MAX_VALUE && maxSliceTStart >= minSliceTStart) {
            sliceDays = Math.max(tfSec / 86_400.0, ((maxSliceTStart - minSliceTStart) + tfSec) / 86_400.0);
        } else if (firstDate != null && lastDate != null) {
            sliceDays = Math.max(1.0, ChronoUnit.DAYS.between(LocalDate.parse(firstDate), LocalDate.parse(lastDate)) + 1.0);
        } else if (fromDate != null && toDate != null) {
            sliceDays = Math.max(1.0, ChronoUnit.DAYS.between(LocalDate.parse(fromDate), LocalDate.parse(toDate)) + 1.0);
        } else {
            sliceDays = 1.0;
        }

        PerformanceMetrics sliceMetrics = metricsCalculator.calculate(sliceTrades, initialCapital, sliceDays);
        ExecutionMetrics sliceExecutionMetrics = new ExecutionMetrics(
                sliceSubmitted,
                sliceFilled,
                sliceFillEvents,
                sliceCancelled,
                sliceRejected,
                sliceRejectedLocal,
                sliceLateFills
        );

        return new ComparedRunSeries(
                detail.summary(),
                sliceMarketsCount,
                sliceMetrics,
                sliceExecutionMetrics,
                Collections.unmodifiableList(points)
        );
    }

    private List<ParameterDiffRow> computeParameterDiffs(List<RunDetailDto> details) {
        if (details.isEmpty()) {
            return List.of();
        }
        List<ParameterDiffRow> rows = new ArrayList<>();

        // Engine parameters
        addDiffRow(rows, "ENGINE", "strategyName", details, d -> d.config().strategyName());
        addDiffRow(rows, "ENGINE", "symbol", details, d -> d.config().symbol());
        addDiffRow(rows, "ENGINE", "timeframe", details, d -> d.config().timeframe());
        addDiffRow(rows, "ENGINE", "startDate", details, d -> d.config().startDate());
        addDiffRow(rows, "ENGINE", "endDate", details, d -> d.config().endDate());
        addDiffRow(rows, "ENGINE", "initialCapital", details, d -> d.config().initialCapital());
        addDiffRow(rows, "ENGINE", "takerClobLatencyMs", details, d -> d.config().takerClobLatencyMs());
        addDiffRow(rows, "ENGINE", "maxTakerClobLatencyMs", details, d -> d.config().maxTakerClobLatencyMs());
        addDiffRow(rows, "ENGINE", "makerClobLatencyMs", details, d -> d.config().makerClobLatencyMs());
        addDiffRow(rows, "ENGINE", "userWsLatencyMs", details, d -> d.config().userWsLatencyMs());
        addDiffRow(rows, "ENGINE", "clobLatencyMode", details, d -> d.config().clobLatencyMode());
        addDiffRow(rows, "ENGINE", "clobLatencyPreset", details, d -> d.config().clobLatencyPreset());
        Set<String> latencyParamKeys = new LinkedHashSet<>();
        for (RunDetailDto detail : details) {
            if (detail.config().clobLatencyParams() != null) {
                latencyParamKeys.addAll(detail.config().clobLatencyParams().keySet());
            }
        }
        for (String key : latencyParamKeys) {
            addDiffRow(rows, "ENGINE", "clobLatency." + key, details, d ->
                    d.config().clobLatencyParams() != null ? d.config().clobLatencyParams().get(key) : null);
        }
        addDiffRow(rows, "ENGINE", "makerFeeRate", details, d -> d.config().makerFeeRate());
        addDiffRow(rows, "ENGINE", "binanceDelayMs", details, d -> d.config().binanceDelayMs());
        addDiffRow(rows, "ENGINE", "krakenDelayMs", details, d -> d.config().krakenDelayMs());
        addDiffRow(rows, "ENGINE", "coinbaseDelayMs", details, d -> d.config().coinbaseDelayMs());
        addDiffRow(rows, "ENGINE", "historicalMakerFillMode", details, d -> d.config().historicalMakerFillMode());
        addDiffRow(rows, "ENGINE", "priceToBeatFallbackDelaySec", details, d -> d.config().priceToBeatFallbackDelaySec());

        // Active indicator overrides union across all compared runs
        Set<String> indicatorKeys = new LinkedHashSet<>();
        for (RunDetailDto detail : details) {
            if (detail.config().indicatorOverrides() != null) {
                indicatorKeys.addAll(detail.config().indicatorOverrides().keySet());
            }
        }
        for (String key : indicatorKeys) {
            addDiffRow(rows, "INDICATOR", key, details, d ->
                    d.config().indicatorOverrides() != null ? d.config().indicatorOverrides().get(key) : null);
        }

        // Pure strategy parameters union across all compared runs
        Set<String> strategyKeys = new LinkedHashSet<>();
        for (RunDetailDto detail : details) {
            if (detail.config().strategyParams() != null) {
                strategyKeys.addAll(detail.config().strategyParams().keySet());
            }
        }
        for (String key : strategyKeys) {
            addDiffRow(rows, "STRATEGY", key, details, d ->
                    d.config().strategyParams() != null ? d.config().strategyParams().get(key) : null);
        }

        return Collections.unmodifiableList(rows);
    }

    private static void addDiffRow(
            List<ParameterDiffRow> rows,
            String scope,
            String key,
            List<RunDetailDto> details,
            java.util.function.Function<RunDetailDto, Object> extractor) {
        Map<String, Object> valuesByRunId = new LinkedHashMap<>(details.size());
        Set<String> canonicalValues = new LinkedHashSet<>();
        for (RunDetailDto detail : details) {
            Object val = extractor.apply(detail);
            valuesByRunId.put(detail.summary().runId(), val);
            canonicalValues.add(canonicalValueKey(val));
        }
        boolean differs = canonicalValues.size() > 1;
        rows.add(new ParameterDiffRow(scope, key, differs, Collections.unmodifiableMap(valuesByRunId)));
    }

    private static String canonicalValueKey(Object val) {
        if (val == null) {
            return "<absent>";
        }
        if (val instanceof Number num) {
            double d = num.doubleValue();
            if (Double.isFinite(d) && d == Math.rint(d)) {
                return Long.toString((long) d);
            }
            return Double.toString(d);
        }
        return String.valueOf(val);
    }

    private Optional<RunDetailDto> loadRunDetailInternal(Connection conn, String runId) throws SQLException {
        String sql = "SELECT " + DETAIL_SELECT_COLUMNS + " FROM backtest_runs WHERE run_id = ?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, runId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                return Optional.of(mapDetailRow(rs));
            }
        }
    }

    private boolean runExistsInternal(Connection conn, String runId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT 1 FROM backtest_runs WHERE run_id = ? LIMIT 1")) {
            ps.setString(1, runId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    private RunSummaryDto mapSummaryRow(ResultSet rs) throws SQLException {
        Map<String, Object> overrides = deserializeMap(rs.getString("strategy_overrides_json"));
        PerformanceMetrics metrics = new PerformanceMetrics(
                rs.getInt("traded_candles"),
                rs.getInt("winning_candles"),
                rs.getInt("losing_candles"),
                rs.getInt("breakeven_candles"),
                rs.getInt("total_fills"),
                rs.getDouble("win_rate_pct"),
                rs.getDouble("total_net_pnl"),
                rs.getDouble("total_fees"),
                rs.getDouble("gross_pnl"),
                rs.getDouble("gross_profit"),
                rs.getDouble("gross_loss"),
                rs.getDouble("profit_factor"),
                rs.getDouble("max_drawdown_usd"),
                rs.getDouble("max_drawdown_pct"),
                rs.getDouble("expected_value_per_candle"),
                rs.getDouble("avg_edge_at_fill"),
                rs.getDouble("sharpe_ratio"),
                rs.getDouble("sortino_ratio"),
                rs.getDouble("initial_capital"),
                rs.getDouble("final_balance")
        );
        ExecutionMetrics executionMetrics = new ExecutionMetrics(
                rs.getLong("orders_submitted"),
                rs.getLong("orders_filled"),
                rs.getLong("fill_events"),
                rs.getLong("orders_cancelled"),
                rs.getLong("orders_rejected"),
                rs.getLong("orders_rejected_local"),
                rs.getLong("late_post_cancel_fills")
        );
        return new RunSummaryDto(
                rs.getString("run_id"),
                rs.getString("label"),
                rs.getString("strategy_name"),
                rs.getString("symbol"),
                resolveTimeframeCode(rs.getString("timeframe"), null),
                rs.getString("start_date"),
                rs.getString("end_date"),
                rs.getDouble("initial_capital"),
                rs.getLong("taker_clob_latency_ms"),
                rs.getLong("max_taker_clob_latency_ms"),
                rs.getLong("maker_clob_latency_ms"),
                rs.getLong("user_ws_latency_ms"),
                rs.getString("clob_latency_mode"),
                rs.getString("clob_latency_preset"),
                deserializeMap(rs.getString("clob_latency_params_json")),
                rs.getDouble("maker_fee_rate"),
                rs.getLong("binance_delay_ms"),
                rs.getLong("kraken_delay_ms"),
                rs.getLong("coinbase_delay_ms"),
                rs.getString("historical_maker_fill_mode"),
                rs.getLong("price_to_beat_fallback_delay_sec"),
                deserializeMap(rs.getString("indicator_overrides_json")),
                rs.getInt("total_markets"),
                overrides,
                metrics,
                executionMetrics,
                rs.getString("execution_time_utc"),
                rs.getLong("duration_ms")
        );
    }

    private RunDetailDto mapDetailRow(ResultSet rs) throws SQLException {
        RunSummaryDto summary = mapSummaryRow(rs);
        Map<String, Object> params = deserializeMap(rs.getString("strategy_params_json"));
        String resolvedTf = resolveTimeframeCode(summary.timeframe(), params);
        BacktestRunConfig config = new BacktestRunConfig(
                summary.strategyName(),
                summary.symbol(),
                resolvedTf,
                summary.startDate(),
                summary.endDate(),
                summary.initialCapital(),
                summary.takerClobLatencyMs(),
                summary.maxTakerClobLatencyMs(),
                summary.makerClobLatencyMs(),
                summary.userWsLatencyMs(),
                summary.clobLatencyMode(),
                summary.clobLatencyPreset(),
                summary.clobLatencyParams(),
                summary.makerFeeRate(),
                summary.binanceDelayMs(),
                summary.krakenDelayMs(),
                summary.coinbaseDelayMs(),
                summary.historicalMakerFillMode(),
                summary.priceToBeatFallbackDelaySec(),
                summary.indicatorOverrides(),
                params,
                summary.strategyOverrides()
        );
        return new RunDetailDto(summary, config);
    }

    private static TradeRecord mapTradeRow(ResultSet rs) throws SQLException {
        TradeDirection side = parseTradeDirection(rs.getString(3));
        return new TradeRecord(
                rs.getString(1),
                rs.getLong(2),
                side,
                rs.getDouble(4),
                rs.getDouble(5),
                rs.getDouble(6),
                rs.getDouble(7),
                rs.getDouble(8),
                rs.getDouble(9),
                rs.getString(10),
                rs.getDouble(11),
                rs.getDouble(12),
                rs.getDouble(13),
                rs.getBoolean(14),
                rs.getDouble(15)
        );
    }

    private String serializeMap(Map<String, Object> map) {
        try {
            return objectMapper.writeValueAsString(map != null ? map : Map.of());
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed serializing strategy parameter map: " + e.getMessage(), e);
        }
    }

    private Map<String, Object> deserializeMap(String json) {
        if (json == null || json.isBlank()) {
            return Map.of();
        }
        try {
            Map<String, Object> map = objectMapper.readValue(json, MAP_TYPE);
            return map != null ? Collections.unmodifiableMap(new LinkedHashMap<>(map)) : Map.of();
        } catch (JsonProcessingException e) {
            Log.warnf("Failed deserializing strategy parameter JSON: %s", e.getMessage());
            return Map.of();
        }
    }

    private static String parseOptionalIsoDate(String value, String fieldName) {
        if (value == null || value.isBlank()) {
            return null;
        }
        String trimmed = value.trim();
        try {
            LocalDate.parse(trimmed);
            return trimmed;
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("Invalid " + fieldName + " format: " + trimmed, e);
        }
    }

    private static String resolveTimeframeCode(String explicitTimeframe, Map<String, Object> strategyParams) {
        if (explicitTimeframe != null && !explicitTimeframe.isBlank()) {
            return explicitTimeframe.trim();
        }
        if (strategyParams != null) {
            for (String key : List.of("timeframe", "timeframeCode", "timeframeLabel", "_timeframe")) {
                Object val = strategyParams.get(key);
                if (val != null) {
                    String s = String.valueOf(val).trim();
                    if (!s.isBlank()) {
                        return s;
                    }
                }
            }
        }
        return "15m";
    }

    private static TradeDirection parseTradeDirection(String raw) {
        if (raw == null || raw.isBlank()) {
            return TradeDirection.UP;
        }
        String normalized = raw.trim().toUpperCase(Locale.ROOT);
        if (TradeDirection.DOWN.name().equals(normalized)) {
            return TradeDirection.DOWN;
        }
        if (TradeDirection.PAIRED.name().equals(normalized)) {
            return TradeDirection.PAIRED;
        }
        return TradeDirection.UP;
    }

    private static long resolveTimeframeDurationSeconds(String timeframeCode) {
        try {
            return Timeframe.fromCode(timeframeCode).getDurationSeconds();
        } catch (IllegalArgumentException ignored) {
            return Timeframe.FIFTEEN_MINUTES.getDurationSeconds();
        }
    }

    private static double computePointsDurationDays(
            List<MarketEquityPoint> points,
            long timeframeSeconds,
            String fallbackStartDate,
            String fallbackEndDate) {
        if (points != null && !points.isEmpty()) {
            long minStart = Long.MAX_VALUE;
            long maxStart = Long.MIN_VALUE;
            for (int i = 0, n = points.size(); i < n; i++) {
                long ts = points.get(i).tStart();
                if (ts > 0L) {
                    if (ts < minStart) minStart = ts;
                    if (ts > maxStart) maxStart = ts;
                }
            }
            if (minStart != Long.MAX_VALUE) {
                long step = Math.max(60L, timeframeSeconds);
                return Math.max(step / 86_400.0, ((maxStart - minStart) + step) / 86_400.0);
            }
        }
        return Math.max(
                1.0,
                ChronoUnit.DAYS.between(LocalDate.parse(fallbackStartDate), LocalDate.parse(fallbackEndDate)) + 1.0
        );
    }

    private static String validateNonBlank(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " cannot be null or blank");
        }
        return value.trim();
    }

    /**
     * Granularity options for aggregating equity curves in comparison queries.
     */
    public enum EquityGranularity {
        DAY,
        MARKET
    }

    /**
     * Persisted backtest run summary displayed in run lists and comparison headers.
     */
    public record RunSummaryDto(
            String runId,
            String label,
            String strategyName,
            String symbol,
            String timeframe,
            String startDate,
            String endDate,
            double initialCapital,
            long takerClobLatencyMs,
            long maxTakerClobLatencyMs,
            long makerClobLatencyMs,
            long userWsLatencyMs,
            String clobLatencyMode,
            String clobLatencyPreset,
            Map<String, Object> clobLatencyParams,
            double makerFeeRate,
            long binanceDelayMs,
            long krakenDelayMs,
            long coinbaseDelayMs,
            String historicalMakerFillMode,
            long priceToBeatFallbackDelaySec,
            Map<String, Object> indicatorOverrides,
            int totalMarkets,
            Map<String, Object> strategyOverrides,
            PerformanceMetrics metrics,
            ExecutionMetrics executionMetrics,
            String executionTimeUtc,
            long durationMs
    ) {
    }

    /**
     * Full persisted run detail including complete effective engine and strategy configuration.
     */
    public record RunDetailDto(
            RunSummaryDto summary,
            BacktestRunConfig config
    ) {
    }

    /**
     * Single point on a time-sliced equity curve rebased from zero at the start of the slice.
     */
    public record EquityCurvePointDto(
            long timestampMs,
            String label,
            String dateUtc,
            double cumulativePnlUsd,
            double returnPct,
            double periodPnlUsd,
            double drawdownUsd,
            double drawdownPct,
            int tradesCount,
            int winningTrades,
            int marketsCount
    ) {
    }

    /**
     * Complete time-sliced equity curve and recalculated performance metrics for one compared run.
     */
    public record ComparedRunSeries(
            RunSummaryDto run,
            int sliceMarketsCount,
            PerformanceMetrics sliceMetrics,
            ExecutionMetrics sliceExecutionMetrics,
            List<EquityCurvePointDto> points
    ) {
    }

    /**
     * Row in the engine and strategy parameter diff matrix across compared runs.
     */
    public record ParameterDiffRow(
            String scope,
            String parameter,
            boolean differs,
            Map<String, Object> valuesByRunId
    ) {
    }

    /**
     * Multi-run comparison payload returned to the UI.
     */
    public record ComparisonResponse(
            String granularity,
            String fromDate,
            String toDate,
            String availableMinDate,
            String availableMaxDate,
            List<ComparedRunSeries> series,
            List<ParameterDiffRow> parameterDiffs
    ) {
    }

    /**
     * Paginated filtered trade list within an optional time slice.
     */
    public record TradesPageResponse(
            String runId,
            int totalCount,
            int limit,
            int offset,
            List<TradeRecord> trades
    ) {
    }
}
