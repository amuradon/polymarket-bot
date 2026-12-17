package cz.polymarket.bot.backtest;

import cz.polymarket.bot.backtest.data.BacktestProgressListener;
import cz.polymarket.bot.backtest.data.BacktestRunRequest;
import cz.polymarket.bot.backtest.engine.BacktestEngine;
import cz.polymarket.bot.backtest.engine.BacktestResult;
import io.quarkus.logging.Log;
import io.quarkus.runtime.Quarkus;
import io.quarkus.runtime.QuarkusApplication;
import io.quarkus.runtime.StartupEvent;
import io.quarkus.runtime.annotations.QuarkusMain;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.Optional;

/**
 * Main application entry point for the backtest module.
 * <p>
 * Supports two execution modes controlled by {@code polymarket.backtest.batchMode}:
 * <ul>
 *     <li><b>Batch mode ({@code true})</b>: Immediately executes the configured backtest on startup,
 *     persists the run to DuckDB history, and terminates the application.</li>
 *     <li><b>Server mode ({@code false})</b>: Runs continuously as a REST &amp; Web UI server on port 8083.</li>
 * </ul>
 */
@QuarkusMain
@ApplicationScoped
public class BacktestApplication implements QuarkusApplication {

    private final BacktestEngine backtestEngine;
    private final boolean batchMode;
    private final String strategyName;
    private final String symbol;
    private final Optional<String> timeframe;
    private final String startDate;
    private final Optional<String> endDate;
    private final double initialCapital;
    private final long networkLatencyMs;
    private final long takerClobLatencyMs;
    private final long maxTakerClobLatencyMs;
    private final long makerClobLatencyMs;
    private final long userWsLatencyMs;
    private final Optional<String> clobLatencyMode;
    private final Optional<String> clobLatencyPreset;
    private final double makerFeeRate;
    private final boolean forceNewRun;
    private final Optional<String> label;

    /**
     * Constructs a new {@link BacktestApplication} with injected engine and native Quarkus configuration properties.
     *
     * @param backtestEngine         simulation engine executing the backtest
     * @param batchMode              {@code true} to execute backtest on startup and exit; {@code false} for REST/UI server mode
     * @param strategyName           trading strategy name (default {@code AlmachMakerStrategy})
     * @param symbol                 trading symbol (default {@code BTCUSDT})
     * @param timeframe              optional candle timeframe override ({@code 5m} or {@code 15m})
     * @param startDate              inclusive start date in {@code yyyy-MM-dd} format (default {@code 2026-10-12})
     * @param endDate                optional inclusive end date in {@code yyyy-MM-dd} format (defaults to current UTC date if omitted)
     * @param initialCapital        initial account balance in USD (default {@code 10000.0})
     * @param networkLatencyMs      symmetric one-way network latency applied outbound and inbound in ms (default {@code 15})
     * @param takerClobLatencyMs    outbound Polymarket CLOB taker matching latency in ms (default {@code 190})
     * @param maxTakerClobLatencyMs optional upper ceiling in ms for dynamic congestion-correlated taker CLOB latency (default {@code 0})
     * @param makerClobLatencyMs    outbound Polymarket CLOB maker placement &amp; cancel latency in ms (default {@code 10})
     * @param userWsLatencyMs       additional inbound {@code /ws/user} fill push latency in ms (default {@code 0})
     * @param clobLatencyMode       optional CLOB latency simulation mode override
     * @param clobLatencyPreset     optional heuristic CLOB latency preset override
     * @param makerFeeRate          simulated maker fee rate (default {@code 0.0})
     * @param forceNewRun            {@code true} to execute a fresh isolated run bypassing {@code configHash} run merging (default {@code true})
     * @param label                  optional human-readable label stored with the persisted run
     */
    @Inject
    public BacktestApplication(
            BacktestEngine backtestEngine,
            @ConfigProperty(name = "polymarket.backtest.batchMode", defaultValue = "false")
            boolean batchMode,
            @ConfigProperty(name = "polymarket.backtest.strategy", defaultValue = "AlmachMakerStrategy")
            String strategyName,
            @ConfigProperty(name = "polymarket.backtest.symbol", defaultValue = "BTCUSDT")
            String symbol,
            @ConfigProperty(name = "polymarket.backtest.timeframe")
            Optional<String> timeframe,
            @ConfigProperty(name = "polymarket.backtest.from", defaultValue = "2026-10-12")
            String startDate,
            @ConfigProperty(name = "polymarket.backtest.to")
            Optional<String> endDate,
            @ConfigProperty(name = "polymarket.backtest.initial-capital", defaultValue = "10000.0")
            double initialCapital,
            @ConfigProperty(name = "polymarket.backtest.network-latency-ms", defaultValue = "15")
            long networkLatencyMs,
            @ConfigProperty(name = "polymarket.backtest.taker-clob-latency-ms", defaultValue = "190")
            long takerClobLatencyMs,
            @ConfigProperty(name = "polymarket.backtest.max-taker-clob-latency-ms", defaultValue = "0")
            long maxTakerClobLatencyMs,
            @ConfigProperty(name = "polymarket.backtest.maker-clob-latency-ms", defaultValue = "10")
            long makerClobLatencyMs,
            @ConfigProperty(name = "polymarket.backtest.user-ws-latency-ms", defaultValue = "0")
            long userWsLatencyMs,
            @ConfigProperty(name = "polymarket.backtest.clob-latency-mode")
            Optional<String> clobLatencyMode,
            @ConfigProperty(name = "polymarket.backtest.clob-latency-preset")
            Optional<String> clobLatencyPreset,
            @ConfigProperty(name = "polymarket.backtest.maker-fee-rate", defaultValue = "0.0")
            double makerFeeRate,
            @ConfigProperty(name = "polymarket.backtest.force-new-run", defaultValue = "true")
            boolean forceNewRun,
            @ConfigProperty(name = "polymarket.backtest.label")
            Optional<String> label) {
        if (backtestEngine == null) {
            Log.fatal("Fatal initialization error in BacktestApplication: backtestEngine must not be null");
            throw new IllegalArgumentException("backtestEngine must not be null");
        }
        this.backtestEngine = backtestEngine;
        this.batchMode = batchMode;
        this.strategyName = strategyName;
        this.symbol = symbol;
        this.timeframe = timeframe != null ? timeframe : Optional.empty();
        this.startDate = startDate;
        this.endDate = endDate != null ? endDate : Optional.empty();
        this.initialCapital = initialCapital;
        this.networkLatencyMs = networkLatencyMs;
        this.takerClobLatencyMs = takerClobLatencyMs;
        this.maxTakerClobLatencyMs = maxTakerClobLatencyMs;
        this.makerClobLatencyMs = makerClobLatencyMs;
        this.userWsLatencyMs = userWsLatencyMs;
        this.clobLatencyMode = clobLatencyMode != null ? clobLatencyMode : Optional.empty();
        this.clobLatencyPreset = clobLatencyPreset != null ? clobLatencyPreset : Optional.empty();
        this.makerFeeRate = makerFeeRate;
        this.forceNewRun = forceNewRun;
        this.label = label != null ? label : Optional.empty();
    }

    void onStart(@Observes StartupEvent event) {
        if (Log.isInfoEnabled()) {
            Log.infof("Starting Polymarket Bot in BACKTEST mode (batchMode=%s)...", batchMode);
        }
    }

    /**
     * Executes the application lifecycle according to {@code polymarket.backtest.batchMode}.
     *
     * @param args command line arguments
     * @return process exit code ({@code 0} on success, {@code 1} on batch execution failure)
     */
    @Override
    public int run(String... args) {
        if (!batchMode) {
            if (Log.isInfoEnabled()) {
                Log.info("Backtest application running in SERVER mode on port 8083. Waiting for requests...");
            }
            Quarkus.waitForExit();
            return 0;
        }

        String resolvedEndDate = endDate
                .filter(s -> !s.isBlank())
                .map(String::trim)
                .orElseGet(() -> LocalDate.now(ZoneOffset.UTC).toString());
        String resolvedLabel = label
                .filter(s -> !s.isBlank())
                .map(String::trim)
                .orElse(null);

        String resolvedTimeframe = timeframe
                .filter(s -> !s.isBlank())
                .map(String::trim)
                .orElse(null);

        if (Log.isInfoEnabled()) {
            Log.infof("Executing startup batch backtest: strategy=%s, symbol=%s, timeframe=%s, from=%s, to=%s, capital=%.2f, forceNewRun=%s, label=%s",
                    strategyName, symbol, resolvedTimeframe != null ? resolvedTimeframe : "<default>",
                    startDate, resolvedEndDate, initialCapital, forceNewRun,
                    resolvedLabel != null ? resolvedLabel : "<auto>");
        }

        try {
            BacktestRunRequest request = new BacktestRunRequest(
                    resolvedLabel,
                    strategyName,
                    symbol,
                    resolvedTimeframe,
                    startDate,
                    resolvedEndDate,
                    false,
                    initialCapital,
                    networkLatencyMs,
                    takerClobLatencyMs,
                    maxTakerClobLatencyMs,
                    makerClobLatencyMs,
                    userWsLatencyMs,
                    clobLatencyMode.filter(s -> !s.isBlank()).map(String::trim).orElse(null),
                    clobLatencyPreset.filter(s -> !s.isBlank()).map(String::trim).orElse(null),
                    null,
                    makerFeeRate,
                    null,
                    null,
                    null,
                    null,
                    forceNewRun,
                    false
            );
            BacktestResult result = backtestEngine.runBacktest(null, request, BacktestProgressListener.NOOP);
            if (Log.isInfoEnabled()) {
                Log.infof(
                        "Startup batch backtest finished: runId=%s, strategy=%s, markets=%d, tradedCandles=%d, fills=%d, netPnl=%.2f, finalBal=%.2f, winRate=%.2f%%, sharpe=%.2f, sortino=%.2f, profitFactor=%.2f, maxDd=%.2f%%, avgEdge=%.4f. Shutting down...",
                        result.runId(),
                        result.strategyName(),
                        result.totalMarkets(),
                        result.metrics().tradedCandles(),
                        result.metrics().totalFills(),
                        result.metrics().totalNetPnl(),
                        result.metrics().finalBalance(),
                        result.metrics().winRatePct(),
                        result.metrics().sharpeRatio(),
                        result.metrics().sortinoRatio(),
                        result.metrics().profitFactor(),
                        result.metrics().maxDrawdownPct(),
                        result.metrics().avgEdgeAtFill());
            }
            return 0;
        } catch (Throwable t) {
            Log.errorf(t, "Startup batch backtest failed: %s", t.getMessage());
            return 1;
        }
    }

    /**
     * Standard Java main entry point launching the Quarkus runtime.
     *
     * @param args command line arguments
     */
    public static void main(String... args) {
        Quarkus.run(BacktestApplication.class, args);
    }
}
