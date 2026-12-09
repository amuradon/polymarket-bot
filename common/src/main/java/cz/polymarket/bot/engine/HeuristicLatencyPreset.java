package cz.polymarket.bot.engine;

import java.util.Locale;

/**
 * Empirically calibrated presets for {@link HeuristicClobLatencyModel}, grounded in
 * live Dublin-to-London Polymarket CLOB {@code order_latency} telemetry ({@code 2026-12-05..08}).
 */
public enum HeuristicLatencyPreset {

    /**
     * Realistic profile calibrated to combined {@code 2026-12-05..08} live order and probe
     * congestion distributions, including {@code >= 4 000 ms} tail bursts that trigger HTTP 500
     * {@code order timed out} rejections ({@code p50 ~ 220 ms}, {@code p95 ~ 2 250 ms}, {@code p99 ~ 4 500 ms}).
     */
    EMPIRICAL(0.38, 0.62, 120L, 850L, 6_000L, 250L, 2_500L, 1.0),

    /**
     * Pessimistic stress-test profile matching heavy-congestion live sessions ({@code 2026-12-08} peak,
     * {@code ~1.8%} HTTP 500 order timeout rate).
     */
    PESSIMISTIC(0.50, 0.70, 170L, 1_250L, 7_500L, 450L, 3_500L, 1.4),

    /**
     * Severe worst-case storm profile matching sustained peak-hour matching-engine congestion
     * ({@code ~4.5%} HTTP 500 order timeout rate).
     */
    SEVERE(0.65, 0.78, 240L, 1_800L, 9_000L, 800L, 5_000L, 2.0),

    /**
     * User-specified custom heuristic parameters (defaults to {@link #EMPIRICAL} values for omitted fields).
     */
    CUSTOM(0.38, 0.62, 120L, 850L, 6_000L, 250L, 2_500L, 1.0);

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
