package cz.polymarket.bot.engine;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Immutable configuration describing CLOB REST and {@code /ws/user} latency simulation across
 * {@link ClobLatencyMode#STATIC}, {@link ClobLatencyMode#HEURISTIC_ONLY}, and
 * {@link ClobLatencyMode#REPLAY_WITH_HEURISTIC_FALLBACK} modes.
 *
 * @param mode                    active latency simulation mode
 * @param preset                  heuristic preset ({@link HeuristicLatencyPreset#CUSTOM} when fields are overridden)
 * @param seed                    deterministic PRNG seed for heuristic congestion sampling
 * @param congestionProbability   steady-state probability of {@code CONGESTED} regime in {@code [0.0, 1.0]}
 * @param stayCongestedProb       10s Markov persistence probability while {@code CONGESTED} in {@code [0.0, 0.99]}
 * @param calmMakerMedianMs       median CLOB maker processing latency in ms in {@code CALM} regime ({@code >= 0})
 * @param congestedMakerMedianMs  median CLOB maker processing latency in ms in {@code CONGESTED} regime ({@code >= calmMakerMedianMs})
 * @param maxCongestedMakerMs     maximum CLOB maker processing spike ceiling in ms ({@code >= congestedMakerMedianMs})
 * @param congestedUserWsMedianMs median extra {@code /ws/user} push lag in ms in {@code CONGESTED} regime ({@code >= 0})
 * @param maxCongestedUserWsMs    maximum extra {@code /ws/user} push lag ceiling in ms ({@code >= congestedUserWsMedianMs})
 * @param takerCongestionScale    multiplier scaling taker CLOB latency during congestion ({@code >= 0.0})
 */
public record ClobLatencyModelConfig(
        ClobLatencyMode mode,
        HeuristicLatencyPreset preset,
        long seed,
        double congestionProbability,
        double stayCongestedProb,
        long calmMakerMedianMs,
        long congestedMakerMedianMs,
        long maxCongestedMakerMs,
        long congestedUserWsMedianMs,
        long maxCongestedUserWsMs,
        double takerCongestionScale
) {

    /** Default deterministic seed for reproducible heuristic simulations. */
    public static final long DEFAULT_SEED = 42L;

    public ClobLatencyModelConfig {
        if (mode == null) {
            throw new IllegalArgumentException("mode cannot be null");
        }
        if (preset == null) {
            throw new IllegalArgumentException("preset cannot be null");
        }
        if (!Double.isFinite(congestionProbability) || congestionProbability < 0.0 || congestionProbability > 1.0) {
            throw new IllegalArgumentException("congestionProbability must be in [0.0, 1.0]");
        }
        if (!Double.isFinite(stayCongestedProb) || stayCongestedProb < 0.0 || stayCongestedProb > 0.99) {
            throw new IllegalArgumentException("stayCongestedProb must be in [0.0, 0.99]");
        }
        if (calmMakerMedianMs < 0L) {
            throw new IllegalArgumentException("calmMakerMedianMs must be non-negative");
        }
        if (congestedMakerMedianMs < calmMakerMedianMs) {
            throw new IllegalArgumentException("congestedMakerMedianMs must be >= calmMakerMedianMs");
        }
        if (maxCongestedMakerMs < congestedMakerMedianMs) {
            throw new IllegalArgumentException("maxCongestedMakerMs must be >= congestedMakerMedianMs");
        }
        if (congestedUserWsMedianMs < 0L) {
            throw new IllegalArgumentException("congestedUserWsMedianMs must be non-negative");
        }
        if (maxCongestedUserWsMs < congestedUserWsMedianMs) {
            throw new IllegalArgumentException("maxCongestedUserWsMs must be >= congestedUserWsMedianMs");
        }
        if (!Double.isFinite(takerCongestionScale) || takerCongestionScale < 0.0 || takerCongestionScale > 10.0) {
            throw new IllegalArgumentException("takerCongestionScale must be in [0.0, 10.0]");
        }
    }

    /**
     * Returns the default {@link ClobLatencyMode#STATIC} configuration.
     *
     * @return static latency configuration
     */
    public static ClobLatencyModelConfig staticDefaults() {
        return ofPreset(ClobLatencyMode.STATIC, HeuristicLatencyPreset.EMPIRICAL, DEFAULT_SEED);
    }

    /**
     * Constructs a configuration populated from {@code preset} defaults for {@code mode} and {@code seed}.
     *
     * @param mode   target latency mode
     * @param preset heuristic preset
     * @param seed   deterministic PRNG seed
     * @return validated {@link ClobLatencyModelConfig}
     */
    public static ClobLatencyModelConfig ofPreset(ClobLatencyMode mode, HeuristicLatencyPreset preset, long seed) {
        HeuristicLatencyPreset effPreset = preset != null ? preset : HeuristicLatencyPreset.EMPIRICAL;
        return new ClobLatencyModelConfig(
                mode != null ? mode : ClobLatencyMode.STATIC,
                effPreset,
                seed,
                effPreset.congestionProbability(),
                effPreset.stayCongestedProb(),
                effPreset.calmMakerMedianMs(),
                effPreset.congestedMakerMedianMs(),
                effPreset.maxCongestedMakerMs(),
                effPreset.congestedUserWsMedianMs(),
                effPreset.maxCongestedUserWsMs(),
                effPreset.takerCongestionScale()
        );
    }

    /**
     * Resolves a {@link ClobLatencyModelConfig} from optional mode, preset, and custom parameter override map.
     *
     * @param mode            latency mode
     * @param preset          heuristic preset
     * @param customOverrides optional map of custom parameter overrides
     * @return validated {@link ClobLatencyModelConfig}
     */
    public static ClobLatencyModelConfig resolve(
            ClobLatencyMode mode,
            HeuristicLatencyPreset preset,
            Map<String, Object> customOverrides) {
        ClobLatencyMode effMode = mode != null ? mode : ClobLatencyMode.STATIC;
        HeuristicLatencyPreset effPreset = preset != null ? preset : HeuristicLatencyPreset.EMPIRICAL;
        if (customOverrides == null || customOverrides.isEmpty()) {
            return ofPreset(effMode, effPreset, DEFAULT_SEED);
        }
        long seed = readLong(customOverrides, "seed", DEFAULT_SEED);
        double congProb = readDouble(customOverrides, "congestionProbability", effPreset.congestionProbability());
        double stayProb = readDouble(customOverrides, "stayCongestedProb", effPreset.stayCongestedProb());
        long calmMed = readLong(customOverrides, "calmMakerMedianMs", effPreset.calmMakerMedianMs());
        long congMed = readLong(customOverrides, "congestedMakerMedianMs", effPreset.congestedMakerMedianMs());
        long maxMaker = readLong(customOverrides, "maxCongestedMakerMs", effPreset.maxCongestedMakerMs());
        long congWsMed = readLong(customOverrides, "congestedUserWsMedianMs", effPreset.congestedUserWsMedianMs());
        long maxWs = readLong(customOverrides, "maxCongestedUserWsMs", effPreset.maxCongestedUserWsMs());
        double takerScale = readDouble(customOverrides, "takerCongestionScale", effPreset.takerCongestionScale());

        boolean differsFromPreset = Math.abs(congProb - effPreset.congestionProbability()) > 1e-9
                || Math.abs(stayProb - effPreset.stayCongestedProb()) > 1e-9
                || calmMed != effPreset.calmMakerMedianMs()
                || congMed != effPreset.congestedMakerMedianMs()
                || maxMaker != effPreset.maxCongestedMakerMs()
                || congWsMed != effPreset.congestedUserWsMedianMs()
                || maxWs != effPreset.maxCongestedUserWsMs()
                || Math.abs(takerScale - effPreset.takerCongestionScale()) > 1e-9;

        HeuristicLatencyPreset finalPreset = (effPreset != HeuristicLatencyPreset.CUSTOM && differsFromPreset)
                ? HeuristicLatencyPreset.CUSTOM
                : effPreset;

        return new ClobLatencyModelConfig(
                effMode,
                finalPreset,
                seed,
                congProb,
                stayProb,
                calmMed,
                congMed,
                maxMaker,
                congWsMed,
                maxWs,
                takerScale
        );
    }

    /**
     * Converts the heuristic parameters of this configuration into an ordered map for JSON serialization and UI display.
     *
     * @return ordered parameter map
     */
    public Map<String, Object> toHeuristicParamsMap() {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("seed", seed);
        map.put("congestionProbability", congestionProbability);
        map.put("stayCongestedProb", stayCongestedProb);
        map.put("calmMakerMedianMs", calmMakerMedianMs);
        map.put("congestedMakerMedianMs", congestedMakerMedianMs);
        map.put("maxCongestedMakerMs", maxCongestedMakerMs);
        map.put("congestedUserWsMedianMs", congestedUserWsMedianMs);
        map.put("maxCongestedUserWsMs", maxCongestedUserWsMs);
        map.put("takerCongestionScale", takerCongestionScale);
        return map;
    }

    private static long readLong(Map<String, Object> map, String key, long fallback) {
        Object val = map.get(key);
        if (val == null) {
            return fallback;
        }
        if (val instanceof Number n) {
            return n.longValue();
        }
        String s = val.toString().trim();
        return s.isEmpty() ? fallback : Long.parseLong(s);
    }

    private static double readDouble(Map<String, Object> map, String key, double fallback) {
        Object val = map.get(key);
        if (val == null) {
            return fallback;
        }
        if (val instanceof Number n) {
            return n.doubleValue();
        }
        String s = val.toString().trim();
        return s.isEmpty() ? fallback : Double.parseDouble(s);
    }
}
