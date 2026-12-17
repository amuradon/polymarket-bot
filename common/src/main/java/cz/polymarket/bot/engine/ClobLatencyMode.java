package cz.polymarket.bot.engine;

import java.util.Locale;

/**
 * Execution latency simulation mode for {@link SimulatedClobExecutionEngine} across
 * Polymarket CLOB REST ({@code POST /order}, {@code DELETE /order}) and {@code /ws/user} streams.
 */
public enum ClobLatencyMode {

    /**
     * Legacy constant scalar server delays ({@code takerClobLatencyMs}, {@code makerClobLatencyMs},
     * {@code userWsLatencyMs}) combined with the built-in {@code 7 ms} one-way network transit default.
     */
    STATIC,

    /**
     * Pure deterministic stateful heuristic CLOB + {@code /ws/user} congestion model
     * (ignores recorded {@code order_latency_*.parquet} archives).
     */
    HEURISTIC_ONLY,

    /**
     * Causal replay of recorded {@code order_latency_YYYY-MM-DD.parquet} telemetry where available,
     * seamlessly falling back to the configured deterministic heuristic model when unavailable.
     */
    REPLAY_WITH_HEURISTIC_FALLBACK;

    /**
     * Parses a case-insensitive mode name, returning {@code defaultMode} when {@code raw} is null or blank.
     *
     * @param raw         raw mode name string
     * @param defaultMode fallback mode when {@code raw} is null or blank
     * @return resolved {@link ClobLatencyMode}
     */
    public static ClobLatencyMode parseOrDefault(String raw, ClobLatencyMode defaultMode) {
        if (raw == null || raw.isBlank()) {
            return defaultMode != null ? defaultMode : STATIC;
        }
        String norm = raw.trim().toUpperCase(Locale.ROOT);
        for (ClobLatencyMode mode : values()) {
            if (mode.name().equals(norm)) {
                return mode;
            }
        }
        throw new IllegalArgumentException("Unsupported ClobLatencyMode: '" + raw + "'");
    }
}
