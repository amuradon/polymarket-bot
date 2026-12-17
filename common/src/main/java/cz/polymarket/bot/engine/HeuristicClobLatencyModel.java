package cz.polymarket.bot.engine;

/**
 * Zero-allocation deterministic stateful heuristic model of Polymarket CLOB REST and {@code /ws/user}
 * execution latency, calibrated against empirical {@code 2026-12-14..16} live AWS {@code eu-west-2}
 * (London) post-NEX telemetry.
 * <p>
 * Architecture:
 * <ul>
 *   <li><b>2-State Persistent Markov Regime ({@code CALM} / {@code CONGESTED})</b> stepped every
 *       {@code 10 seconds} using a deterministic SplitMix64 PRNG keyed by {@code (seed, bucket10s)}
 *       so incremental multi-day backtests remain strictly reproducible,</li>
 *   <li><b>Endogenous CLOB Stall &amp; Lock-In Contention Modulation</b>: tracks rolling 1-second CLOB
 *       WebSocket frame rate in a 10-slot primitive ring buffer ({@code 100 ms} buckets) so matching-engine
 *       output stalls ({@code < 150 fps}) amplify congestion severity, and applies Lock-In contention scaling
 *       inside {@code tau <= 60s},</li>
 *   <li><b>Heavy-Tail Lognormal + Tail-Spike Sampling</b>: generates realistic {@code p50/p90/p95/p99}
 *       distributions for {@code MAKER_PLACE}, {@code MAKER_CANCEL}, {@code TAKER_ORDER}, and correlated
 *       {@code /ws/user} push backlog without heap allocations.</li>
 * </ul>
 */
public final class HeuristicClobLatencyModel implements ClobLatencyModel {

    private static final long REGIME_STEP_MS = 10_000L;
    private static final long LOCK_IN_TAU_MS = 60_000L;
    private static final int FPS_SLOTS = 10;
    private static final long FPS_SLOT_MS = 100L;
    private static final int STALL_FPS_THRESHOLD = 150;
    private static final int MIN_OBSERVED_FRAMES_FOR_STALL = 20;
    private static final long MIN_CALM_MAKER_MS = 5L;
    private static final double CALM_SIGMA = 0.40;
    private static final double CONGESTED_SIGMA = 0.55;
    private static final double USER_WS_SIGMA = 0.80;
    private static final double CANCEL_TO_PLACE_SCALE = 0.66;

    private final ClobLatencyModelConfig config;
    private final double pCalmToCongested;
    private final double pStayCongested;

    // 2-state Markov regime state
    private long lastRegimeBucket = Long.MIN_VALUE;
    private boolean congested = false;
    private long sampleSequence = 0L;

    // Zero-GC rolling 1s CLOB WebSocket frame-rate ring (10 x 100ms slots)
    private final long[] fpsSlotIds = new long[FPS_SLOTS];
    private final int[] fpsSlotCounts = new int[FPS_SLOTS];
    private long totalObservedFrames = 0L;

    /**
     * Constructs a deterministic heuristic CLOB latency model from {@code config}.
     *
     * @param config validated latency model configuration
     */
    public HeuristicClobLatencyModel(ClobLatencyModelConfig config) {
        if (config == null) {
            throw new IllegalArgumentException("config cannot be null");
        }
        this.config = config;
        this.pStayCongested = config.stayCongestedProb();
        double targetPi = config.congestionProbability();
        if (targetPi <= 0.0) {
            this.pCalmToCongested = 0.0;
        } else if (targetPi >= 1.0) {
            this.pCalmToCongested = 1.0;
        } else {
            // Balance equation: pi * (1 - p11) = (1 - pi) * p01 => p01 = pi * (1 - p11) / (1 - pi)
            this.pCalmToCongested = Math.min(1.0, Math.max(0.0, targetPi * (1.0 - pStayCongested) / (1.0 - targetPi)));
        }
        for (int i = 0; i < FPS_SLOTS; i++) {
            fpsSlotIds[i] = Long.MIN_VALUE;
        }
    }

    /**
     * Returns the configuration governing this heuristic model.
     *
     * @return immutable {@link ClobLatencyModelConfig}
     */
    public ClobLatencyModelConfig getConfig() {
        return config;
    }

    /**
     * Returns whether the model is currently in the {@code CONGESTED} Markov regime at {@code nowMs}.
     *
     * @param nowMs current simulated epoch timestamp in ms UTC
     * @return {@code true} if currently in {@code CONGESTED} regime
     */
    public boolean isCurrentlyCongested(long nowMs) {
        advanceRegimeTo(nowMs);
        return congested;
    }

    @Override
    public void onClobMarketFrame(long nowMs) {
        if (nowMs <= 0L) {
            return;
        }
        long slotId = nowMs / FPS_SLOT_MS;
        int idx = (int) Math.floorMod(slotId, FPS_SLOTS);
        if (fpsSlotIds[idx] != slotId) {
            fpsSlotIds[idx] = slotId;
            fpsSlotCounts[idx] = 1;
        } else {
            fpsSlotCounts[idx]++;
        }
        totalObservedFrames++;
    }

    @Override
    public long sampleNetworkOneWayMs(long nowMs) {
        return SimulatedClobExecutionEngine.DEFAULT_NETWORK_LATENCY_MS;
    }

    @Override
    public long sampleMakerPlaceTotalRttMs(long nowMs, long tauMs) {
        return 2L * SimulatedClobExecutionEngine.DEFAULT_NETWORK_LATENCY_MS
                + sampleMakerOperationMs(nowMs, tauMs, 0x1111_2222_3333_4444L, 1.0);
    }

    @Override
    public long sampleMakerCancelTotalRttMs(long nowMs, long tauMs) {
        // Empirical post-NEX London data: LIVE_ORDER cancel server p50 is ~66% of place server p50 (20.6 / 31.3 ms)
        return 2L * SimulatedClobExecutionEngine.DEFAULT_NETWORK_LATENCY_MS
                + sampleMakerOperationMs(nowMs, tauMs, 0x5555_6666_7777_8888L, CANCEL_TO_PLACE_SCALE);
    }

    @Override
    public long sampleTakerTotalRttMs(long nowMs, long tauMs, long baseTakerClobMs) {
        advanceRegimeTo(nowMs);
        long base = Math.max(0L, baseTakerClobMs);
        long rngState = mixKey(nowMs, 0x9999_AAAA_BBBB_CCCCL, ++sampleSequence);
        double u1 = toUnitOpen(splitMix64(rngState));
        double u2 = toUnitOpen(splitMix64(rngState + 0x9E3779B97F4A7C15L));
        double z = Math.sqrt(-2.0 * Math.log(u1)) * Math.cos(2.0 * Math.PI * u2);

        boolean effectiveCongested = isEffectivelyCongested(nowMs, tauMs, rngState ^ 0x1357_9BDF_2468_ACE0L);
        long serverMs;
        if (!effectiveCongested) {
            double sample = Math.max(base, base * Math.exp(0.25 * z));
            long cap = Math.max(base + 300L, config.maxCongestedMakerMs());
            serverMs = Math.min(cap, Math.round(sample));
        } else {
            double scale = Math.max(0.5, config.takerCongestionScale());
            double median = Math.max(base * 1.5, config.congestedMakerMedianMs() * 1.35 * scale);
            double raw = median * Math.exp(CONGESTED_SIGMA * z);
            long cap = Math.max(base, Math.round(config.maxCongestedMakerMs() * Math.max(1.0, scale)));
            serverMs = Math.clamp(Math.round(raw), base, cap);
        }
        return 2L * SimulatedClobExecutionEngine.DEFAULT_NETWORK_LATENCY_MS + serverMs;
    }

    @Override
    public long sampleUserWsExtraLagMs(long nowMs, long tauMs, long baseUserWsMs) {
        advanceRegimeTo(nowMs);
        long base = Math.max(0L, baseUserWsMs);
        long rngState = mixKey(nowMs, 0xDDDD_EEEE_FFFF_1234L, ++sampleSequence);
        boolean effectiveCongested = isEffectivelyCongested(nowMs, tauMs, rngState ^ 0x2468_ACE0_1357_9BDFL);
        if (!effectiveCongested) {
            // In calm regime empirically wsAckMs - totalRttMs p50 is ~0 ms with a small tail
            double u = toUnitOpen(splitMix64(rngState));
            if (u < 0.70) {
                return base;
            }
            double calmTail = -25.0 * Math.log(Math.max(1e-6, (1.0 - u) / 0.30));
            return Math.min(Math.max(base, config.maxCongestedUserWsMs()), base + Math.round(calmTail));
        }
        long median = Math.max(base, config.congestedUserWsMedianMs());
        long cap = Math.max(median, config.maxCongestedUserWsMs());
        if (median == 0L) {
            return 0L;
        }
        double u1 = toUnitOpen(splitMix64(rngState));
        double u2 = toUnitOpen(splitMix64(rngState + 0x9E3779B97F4A7C15L));
        double z = Math.sqrt(-2.0 * Math.log(u1)) * Math.cos(2.0 * Math.PI * u2);
        double sample = median * Math.exp(USER_WS_SIGMA * z);
        return Math.clamp(Math.round(sample), base, cap);
    }

    @Override
    public long evaluateOrderTimeoutServerMs(long nowMs, long sampledServerMs, boolean isTaker) {
        if (sampledServerMs < SERVER_ORDER_TIMEOUT_MS) {
            return -1L;
        }
        long salt = isTaker ? 0x7A1E_5000_1111_2222L : 0x5A1E_5000_3333_4444L;
        long rngState = mixKey(nowMs, salt, ++sampleSequence);
        double u = toUnitOpen(splitMix64(rngState));
        if (u >= EMPIRICAL_TIMEOUT_PROB_AT_THRESHOLD) {
            return -1L;
        }
        return SERVER_ORDER_TIMEOUT_MS + sampleTimeoutOverheadMs(rngState);
    }

    private long sampleMakerOperationMs(long nowMs, long tauMs, long salt, double opScale) {
        advanceRegimeTo(nowMs);
        long rngState = mixKey(nowMs, salt, ++sampleSequence);
        double u1 = toUnitOpen(splitMix64(rngState));
        double u2 = toUnitOpen(splitMix64(rngState + 0x9E3779B97F4A7C15L));
        double z = Math.sqrt(-2.0 * Math.log(u1)) * Math.cos(2.0 * Math.PI * u2);

        boolean effectiveCongested = isEffectivelyCongested(nowMs, tauMs, rngState ^ 0xCAFE_BABE_DEAD_BEEFL);
        double lockInBoost = (tauMs >= 0L && tauMs <= LOCK_IN_TAU_MS) ? 1.20 : 1.0;

        if (!effectiveCongested) {
            long calmMed = config.calmMakerMedianMs();
            if (calmMed <= 0L) {
                return 0L;
            }
            double sample = calmMed * opScale * lockInBoost * Math.exp(CALM_SIGMA * z);
            long calmCap = Math.max(calmMed, Math.min(config.congestedMakerMedianMs(), Math.round(calmMed * 4.5)));
            return Math.clamp(Math.round(sample), Math.min(MIN_CALM_MAKER_MS, calmMed), calmCap);
        }

        long congMed = config.congestedMakerMedianMs();
        long maxCap = config.maxCongestedMakerMs();
        if (congMed <= 0L) {
            return 0L;
        }
        double sample = congMed * opScale * Math.exp(CONGESTED_SIGMA * z);
        // Heavy-tail 5% severe burst spike (models 2-5s Polymarket matching-engine pauses)
        double uTail = toUnitOpen(splitMix64(rngState + 0xBF58476D1CE4E5B9L));
        if (uTail > 0.94) {
            double spikeFrac = (uTail - 0.94) / 0.06;
            double spikeTarget = congMed + spikeFrac * (maxCap - congMed);
            sample = Math.max(sample, spikeTarget);
        }
        long floor = Math.max(config.calmMakerMedianMs(), Math.round(congMed * 0.45));
        return Math.clamp(Math.round(sample), Math.min(floor, maxCap), maxCap);
    }

    private boolean isEffectivelyCongested(long nowMs, long tauMs, long rngKey) {
        if (congested) {
            return true;
        }
        if (config.congestionProbability() <= 0.0) {
            return false;
        }
        // Endogenous stall boost when CLOB WS frame output drops sharply below 150 fps
        int fps1s = computeRollingClobFps1s(nowMs);
        boolean clobStalled = totalObservedFrames >= MIN_OBSERVED_FRAMES_FOR_STALL
                && fps1s > 0
                && fps1s < STALL_FPS_THRESHOLD;
        double transientSpikeProb = clobStalled ? Math.min(0.45, config.congestionProbability() * 0.90) : 0.0;
        if (tauMs >= 0L && tauMs <= LOCK_IN_TAU_MS) {
            transientSpikeProb = Math.min(0.60, transientSpikeProb + config.congestionProbability() * 0.18);
        }
        if (transientSpikeProb <= 0.0) {
            return false;
        }
        return toUnitOpen(splitMix64(rngKey)) < transientSpikeProb;
    }

    private int computeRollingClobFps1s(long nowMs) {
        long currentSlot = nowMs / FPS_SLOT_MS;
        long oldestValidSlot = currentSlot - FPS_SLOTS + 1L;
        int sum = 0;
        for (int i = 0; i < FPS_SLOTS; i++) {
            if (fpsSlotIds[i] >= oldestValidSlot && fpsSlotIds[i] <= currentSlot) {
                sum += fpsSlotCounts[i];
            }
        }
        return sum;
    }

    private void advanceRegimeTo(long nowMs) {
        long bucket = Math.floorDiv(nowMs, REGIME_STEP_MS);
        if (bucket == lastRegimeBucket) {
            return;
        }
        if (lastRegimeBucket == Long.MIN_VALUE || bucket < lastRegimeBucket || (bucket - lastRegimeBucket) > 64L) {
            // Re-anchor deterministically from (seed, bucket) after large idle gaps or day jumps
            double u = toUnitOpen(splitMix64(config.seed() ^ (bucket * 0x9E3779B97F4A7C15L)));
            congested = u < config.congestionProbability();
            lastRegimeBucket = bucket;
            return;
        }
        for (long b = lastRegimeBucket + 1L; b <= bucket; b++) {
            double u = toUnitOpen(splitMix64(config.seed() ^ (b * 0x9E3779B97F4A7C15L) ^ 0x517CC1B727220A95L));
            congested = congested ? (u < pStayCongested) : (u < pCalmToCongested);
        }
        lastRegimeBucket = bucket;
    }

    private long mixKey(long nowMs, long salt, long seq) {
        return config.seed()
                ^ (nowMs * 0x9E3779B97F4A7C15L)
                ^ salt
                ^ (seq * 0xBF58476D1CE4E5B9L);
    }

    static long sampleTimeoutOverheadMs(long rngState) {
        double u = toUnitOpen(splitMix64(rngState ^ 0x6C62_272E_07BB_0142L));
        long span = MAX_TIMEOUT_SERVER_OVERHEAD_MS - MIN_TIMEOUT_SERVER_OVERHEAD_MS;
        return MIN_TIMEOUT_SERVER_OVERHEAD_MS + Math.round(u * u * span);
    }

    static long splitMix64(long z) {
        z += 0x9E3779B97F4A7C15L;
        z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
        return z ^ (z >>> 31);
    }

    static double toUnitOpen(long bits) {
        // Map top 53 bits strictly into (0.0, 1.0) so log(u) never hits -Infinity
        long mantissa = (bits >>> 11) & ((1L << 53) - 1L);
        return (mantissa + 0.5) * (1.0 / (1L << 53));
    }
}
