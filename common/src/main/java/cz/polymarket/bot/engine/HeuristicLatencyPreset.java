package cz.polymarket.bot.engine;

import java.util.Locale;

/**
 * Empirically calibrated presets for {@link HeuristicClobLatencyModel}, grounded in
 * live AWS {@code eu-west-2} (London) post-NEX Polymarket CLOB {@code order_latency} telemetry
 * ({@code 2026-12-14 08:55 UTC .. 2026-12-16 23:59 UTC}).
 */
public enum HeuristicLatencyPreset {

    /**
     * Realistic post-NEX profile calibrated to {@code 2026-12-14..16} London {@code LIVE_ORDER} and
     * {@code PROBE} distributions ({@code srv p50 ~ 27 ms}, {@code p95 ~ 79 ms}, {@code p99 ~ 160 ms},
     * {@code /ws/user p95 ~ 215 ms}, {@code 0%} HTTP 500 order timeouts).
     */
    EMPIRICAL(0.15, 0.55, 25L, 60L, 250L, 160L, 1_200L, 1.0),

    /**
     * Pessimistic elevated-volatility stress-test profile above NEX baseline (spikes up to {@code 1 500 ms}
     * and heavy {@code /ws/user} push backlog up to {@code 2 500 ms}).
     */
    PESSIMISTIC(0.30, 0.65, 45L, 180L, 1_500L, 350L, 2_500L, 1.4),

    /**
     * Severe worst-case degraded-exchange storm profile modeling sustained multi-second matching-engine
     * congestion and {@code >= 4 000 ms} HTTP 500 {@code order timed out} rejections.
     */
    SEVERE(0.50, 0.75, 90L, 700L, 6_000L, 650L, 4_500L, 2.0),

    /**
     * User-specified custom heuristic parameters (defaults to {@link #EMPIRICAL} values for omitted fields).
     */
    CUSTOM(0.15, 0.55, 25L, 60L, 250L, 160L, 1_200L, 1.0);

    private final double congestionProbability;
    private final double stayCongestedProb;
    private final long calmMakerMedianMs;
    private final long congestedMakerMedianMs;
    private final long maxCongestedMakerMs;
    private final long congestedUserWsMedianMs;
    private final long maxCongestedUserWsMs;
    private final double takerCongestionScale;

    HeuristicLatencyPreset(
            double congestionProbability,
            double stayCongestedProb,
            long calmMakerMedianMs,
            long congestedMakerMedianMs,
            long maxCongestedMakerMs,
            long congestedUserWsMedianMs,
            long maxCongestedUserWsMs,
            double takerCongestionScale) {
        this.congestionProbability = congestionProbability;
        this.stayCongestedProb = stayCongestedProb;
        this.calmMakerMedianMs = calmMakerMedianMs;
        this.congestedMakerMedianMs = congestedMakerMedianMs;
        this.maxCongestedMakerMs = maxCongestedMakerMs;
        this.congestedUserWsMedianMs = congestedUserWsMedianMs;
        this.maxCongestedUserWsMs = maxCongestedUserWsMs;
        this.takerCongestionScale = takerCongestionScale;
    }

    /** Returns the target steady-state fraction of 10s intervals in the {@code CONGESTED} regime. */
    public double congestionProbability() {
        return congestionProbability;
    }

    /** Returns the probability of remaining {@code CONGESTED} in the next 10s Markov step. */
    public double stayCongestedProb() {
        return stayCongestedProb;
    }

    /** Returns the median CLOB maker place/cancel processing latency in ms during {@code CALM} regime. */
    public long calmMakerMedianMs() {
        return calmMakerMedianMs;
    }

    /** Returns the median CLOB maker place/cancel processing latency in ms during {@code CONGESTED} regime. */
    public long congestedMakerMedianMs() {
        return congestedMakerMedianMs;
    }

    /** Returns the upper cap in ms on congested maker place/cancel spikes. */
    public long maxCongestedMakerMs() {
        return maxCongestedMakerMs;
    }

    /** Returns the median additional {@code /ws/user} push lag in ms during {@code CONGESTED} regime. */
    public long congestedUserWsMedianMs() {
        return congestedUserWsMedianMs;
    }

    /** Returns the upper cap in ms on congested {@code /ws/user} extra push lag spikes. */
    public long maxCongestedUserWsMs() {
        return maxCongestedUserWsMs;
    }

    /** Returns the multiplier applied to taker CLOB congestion spikes relative to baseline taker latency. */
    public double takerCongestionScale() {
        return takerCongestionScale;
    }

    /**
     * Parses a case-insensitive preset name, returning {@code defaultPreset} when {@code raw} is null or blank.
     *
     * @param raw           raw preset name
     * @param defaultPreset fallback preset when {@code raw} is null or blank
     * @return resolved {@link HeuristicLatencyPreset}
     */
    public static HeuristicLatencyPreset parseOrDefault(String raw, HeuristicLatencyPreset defaultPreset) {
        if (raw == null || raw.isBlank()) {
            return defaultPreset != null ? defaultPreset : EMPIRICAL;
        }
        String norm = raw.trim().toUpperCase(Locale.ROOT);
        for (HeuristicLatencyPreset preset : values()) {
            if (preset.name().equals(norm)) {
                return preset;
            }
        }
        throw new IllegalArgumentException("Unsupported HeuristicLatencyPreset: '" + raw + "'");
    }
}
