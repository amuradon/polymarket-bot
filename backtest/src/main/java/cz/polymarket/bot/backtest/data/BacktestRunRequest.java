package cz.polymarket.bot.backtest.data;

import org.eclipse.microprofile.openapi.annotations.media.Schema;

import java.util.Map;

/**
 * Request payload containing parameters for launching a backtest simulation run.
 *
 * @param label                  optional human-readable label identifying the run in history and comparison views
 * @param strategyName           optional name of the registered trading strategy to evaluate (defaults to configured strategy)
 * @param symbol                 optional cryptocurrency symbol (defaults to BTCUSDT if omitted)
 * @param timeframe              optional candle timeframe code ({@code "5m"} or {@code "15m"}; defaults to strategy default)
 * @param startDate              optional start date filter in ISO format (yyyy-MM-dd)
 * @param endDate                optional end date filter in ISO format (yyyy-MM-dd)
 * @param fullRange              when true, evaluates the full available dataset date range for the requested symbol
 * @param initialCapital        optional initial starting capital in USD (defaults to configured initial capital)
 * @param networkLatencyMs      optional symmetric one-way network latency in ms applied outbound and inbound (default {@code 15})
 * @param takerClobLatencyMs    optional outbound CLOB taker matching latency in ms (default {@code 190})
 * @param maxTakerClobLatencyMs optional upper ceiling in ms for dynamic congestion-correlated taker CLOB latency ({@code 0} or {@code <= takerClobLatencyMs} keeps fixed base delay)
 * @param makerClobLatencyMs    optional outbound CLOB maker placement &amp; cancellation latency in ms (default {@code 10})
 * @param userWsLatencyMs       optional additional inbound {@code /ws/user} fill push latency in ms (default {@code 0})
 * @param clobLatencyMode       optional CLOB latency simulation mode ({@code "REPLAY_WITH_HEURISTIC_FALLBACK"}, {@code "HEURISTIC_ONLY"}, or {@code "STATIC"})
 * @param clobLatencyPreset     optional heuristic latency preset ({@code "EMPIRICAL"}, {@code "PESSIMISTIC"}, {@code "SEVERE"}, or {@code "CUSTOM"})
 * @param clobLatencyParams     optional custom heuristic latency parameter overrides
 * @param makerFeeRate          optional maker fee rate (default {@code 0.0}; negative values model maker rebates)
 * @param binanceDelayMs         optional simulated Binance one-way feed delay in ms
 * @param krakenDelayMs          optional simulated Kraken one-way feed delay in ms
 * @param coinbaseDelayMs        optional simulated Coinbase one-way feed delay in ms
 * @param strategyParams         optional strategy parameter overrides keyed by parameter name
 * @param forceNewRun            when true, creates a new separate run even if an identical configuration already exists
 * @param overwriteExistingDays  when true, re-simulates and overwrites UTC days already stored in a matching run
 */
@Schema(name = "BacktestRunRequest", description = "Parameters for executing a backtest simulation run")
public record BacktestRunRequest(
        @Schema(description = "Optional custom label for the backtest run", examples = "OraclePulse v2 tight spread")
        String label,

        @Schema(description = "Optional trading strategy name to execute (default OraclePulseLockStrategy)", examples = "OraclePulseLockStrategy")
        String strategyName,

        @Schema(description = "Optional symbol to evaluate (default BTCUSDT)", examples = "BTCUSDT")
        String symbol,

        @Schema(description = "Optional candle timeframe code (15m or 5m; defaults to strategy default)", examples = "5m")
        String timeframe,

        @Schema(description = "Optional start date filter (yyyy-MM-dd)", examples = "2026-10-12")
        String startDate,

        @Schema(description = "Optional end date filter (yyyy-MM-dd)", examples = "2026-11-11")
        String endDate,

        @Schema(description = "When true, runs across the entire available dataset date range for the symbol", examples = "false")
        Boolean fullRange,

        @Schema(description = "Optional initial capital in USD", examples = "10000.0")
        Double initialCapital,

        @Schema(description = "Optional symmetric one-way network latency in milliseconds applied outbound and inbound (default 15)", examples = "15")
        Long networkLatencyMs,

        @Schema(description = "Optional outbound Polymarket CLOB taker matching latency in milliseconds (default 190)", examples = "190")
        Long takerClobLatencyMs,

        @Schema(description = "Optional upper ceiling in milliseconds for dynamic congestion-correlated taker CLOB latency (0 or <= takerClobLatencyMs disables dynamic scaling)", examples = "3000")
        Long maxTakerClobLatencyMs,

        @Schema(description = "Optional outbound Polymarket CLOB maker placement and cancellation latency in milliseconds (default 10)", examples = "10")
        Long makerClobLatencyMs,

        @Schema(description = "Optional additional inbound /ws/user server-side push latency for passive maker fills in milliseconds (default 0)", examples = "120")
        Long userWsLatencyMs,

        @Schema(description = "Optional CLOB latency simulation mode (REPLAY_WITH_HEURISTIC_FALLBACK, HEURISTIC_ONLY, STATIC)", examples = "REPLAY_WITH_HEURISTIC_FALLBACK")
        String clobLatencyMode,

        @Schema(description = "Optional heuristic CLOB latency preset (EMPIRICAL, PESSIMISTIC, SEVERE, CUSTOM)", examples = "EMPIRICAL")
        String clobLatencyPreset,

        @Schema(description = "Optional custom heuristic CLOB latency parameters (seed, congestionProbability, stayCongestedProb, etc.)")
        Map<String, Object> clobLatencyParams,

        @Schema(description = "Optional maker fee rate (default 0.0; negative values model maker rebates)", examples = "0.0")
        Double makerFeeRate,

        @Schema(description = "Optional Binance one-way feed delay in milliseconds", examples = "100")
        Long binanceDelayMs,

        @Schema(description = "Optional Kraken one-way feed delay in milliseconds", examples = "50")
        Long krakenDelayMs,

        @Schema(description = "Optional Coinbase one-way feed delay in milliseconds", examples = "50")
        Long coinbaseDelayMs,

        @Schema(description = "Optional map of strategy parameter overrides")
        Map<String, Object> strategyParams,

        @Schema(description = "When true, creates a separate new run instead of merging into a matching existing run", examples = "false")
        Boolean forceNewRun,

        @Schema(description = "When true, overwrites UTC days already present in the matching run instead of skipping them", examples = "false")
        Boolean overwriteExistingDays
) {
}
