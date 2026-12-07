package cz.polymarket.bot.engine;

/**
 * Zero-allocation, lock-free CLOB congestion detector and hysteresis circuit breaker shared identically
 * across {@code LIVE}, {@code PAPER}, and {@code BACKTEST} execution inside {@link CoreTradingEngine}.
 * <p>
 * Consumes own order HTTP round-trip timings ({@code MAKER_PLACE}, {@code MAKER_CANCEL}, taker orders),
 * {@code /ws/user} extra confirmation lags, and 10-second canary probe timings ({@code ClobLatencyProbeService}
 * in {@code LIVE}, recorded/synthetic probes in {@code BACKTEST}), tracking HTTP RTT and {@code /ws/user}
 * freshness timestamps independently so one channel cannot poison or stall recovery of the other.
 * <p>
 * State persists intentionally across candle rollovers (matching-engine congestion does not reset at candle
 * boundaries).
 */
public final class ClobCongestionTracker {

    private static final double EMA_ALPHA = 0.45;
    private static final double EMA_DECAY_HALFLIFE_MS = 20_000.0;
    private static final double SUSTAINED_TRIP_RATIO = 0.75;

    private long lastRttSampleTsMs = Long.MIN_VALUE;
    private long lastWsSampleTsMs = Long.MIN_VALUE;
    private long lastObservedRttMs = 0L;
    private long lastObservedWsLagMs = 0L;
    private double emaRttMs = 0.0;
    private boolean emaInitialized = false;

    private boolean tripped = false;
    private long congestedUntilMs = Long.MIN_VALUE;
    private long lastCongestedSampleTsMs = Long.MIN_VALUE;
    private long lastHealthySampleTsMs = Long.MIN_VALUE;
    private long tripCount = 0L;

    /**
     * Records a CLOB HTTP RTT and/or {@code /ws/user} extra push lag observation.
     *
     * @param timestampMs  observation timestamp in epoch ms UTC
     * @param rttMs        observed CLOB HTTP RTT in ms, or {@code < 0} when this event carries only WS lag
     * @param wsExtraLagMs observed additional {@code /ws/user} push lag beyond HTTP RTT in ms, or {@code < 0} if N/A
     * @param isProbe      {@code true} if originated from a periodic 10s canary probe, {@code false} for own orders
     */
    public void recordSample(long timestampMs, long rttMs, long wsExtraLagMs, boolean isProbe) {
        if (timestampMs <= 0L) {
            return;
        }
        if (rttMs >= 0L) {
            double decayedEma = computeDecayedEma(timestampMs);
            if (!emaInitialized) {
                emaRttMs = rttMs;
                emaInitialized = true;
            } else {
                emaRttMs = EMA_ALPHA * rttMs + (1.0 - EMA_ALPHA) * decayedEma;
            }
            lastObservedRttMs = rttMs;
            lastRttSampleTsMs = Math.max(lastRttSampleTsMs, timestampMs);
        }
        if (wsExtraLagMs >= 0L) {
            lastObservedWsLagMs = wsExtraLagMs;
            lastWsSampleTsMs = Math.max(lastWsSampleTsMs, timestampMs);
        }
    }

    /**
     * Evaluates and updates the hysteresis circuit breaker state at {@code nowMs}.
     * <p>
     * Trips immediately when any fresh sample triggers {@code lastObservedRttMs >= tripRttMs}, sustained
     * {@code emaRttMs >= 0.75 * tripRttMs}, or {@code lastObservedWsLagMs >= tripWsLagMs}. Cooldown deadlines
     * are strictly anchored to the triggering sample's timestamp ({@code spikeTs + cooldownMs}) so idle ticks
     * never double-extend cooldown. Once tripped, remains tripped until {@code nowMs >= congestedUntilMs} AND
     * either a healthy RTT sample ({@code rtt <= recoverRttMs} and {@code ema <= recoverRttMs}) has been
     * observed after the last spike (with no active WS lag spike) or {@code 2 * cooldownMs} have elapsed
     * silently (safety auto-release if probes are paused).
     *
     * @param nowMs        current engine timestamp in epoch ms UTC
     * @param tripRttMs    single-spike HTTP RTT trip threshold in ms ({@code <= 0} disables RTT tripping)
     * @param tripWsLagMs  single-spike {@code /ws/user} extra lag trip threshold in ms ({@code <= 0} disables WS tripping)
     * @param recoverRttMs hysteresis recovery RTT threshold in ms ({@code >= 0})
     * @param cooldownMs   minimum tripped cooldown duration in ms ({@code >= 0})
     * @return {@code true} if the CLOB congestion circuit breaker is currently tripped
     */
    public boolean evaluateAndUpdate(
            long nowMs,
            long tripRttMs,
            long tripWsLagMs,
            long recoverRttMs,
            long cooldownMs) {
        if (tripRttMs <= 0L && tripWsLagMs <= 0L) {
            tripped = false;
            return false;
        }
        if (!emaInitialized && lastWsSampleTsMs == Long.MIN_VALUE) {
            return false;
        }

        double currentEma = computeDecayedEma(nowMs);
        long effCooldown = Math.max(0L, cooldownMs);
        long effRecover = Math.max(0L, recoverRttMs);

        // Per-channel freshness: a spike triggers cooldown anchored strictly to spikeTs + effCooldown
        boolean rttActiveWindow = lastRttSampleTsMs != Long.MIN_VALUE
                && nowMs >= lastRttSampleTsMs
                && (nowMs - lastRttSampleTsMs) < effCooldown;
        boolean wsActiveWindow = lastWsSampleTsMs != Long.MIN_VALUE
                && nowMs >= lastWsSampleTsMs
                && (nowMs - lastWsSampleTsMs) < effCooldown;

        boolean rttSpike = tripRttMs > 0L
                && lastObservedRttMs >= tripRttMs
                && (rttActiveWindow || (lastRttSampleTsMs != Long.MIN_VALUE && lastRttSampleTsMs > lastCongestedSampleTsMs));
        boolean wsSpike = tripWsLagMs > 0L
                && lastObservedWsLagMs >= tripWsLagMs
                && (wsActiveWindow || (lastWsSampleTsMs != Long.MIN_VALUE && lastWsSampleTsMs > lastCongestedSampleTsMs));
        boolean sustainedRtt = tripRttMs > 0L
                && emaInitialized
                && currentEma >= (tripRttMs * SUSTAINED_TRIP_RATIO);

        if (rttSpike || wsSpike || sustainedRtt) {
            if (!tripped) {
                tripped = true;
                tripCount++;
            }
            if (rttSpike) {
                if (lastRttSampleTsMs > lastCongestedSampleTsMs) {
                    lastCongestedSampleTsMs = lastRttSampleTsMs;
                }
                long rttUntil = lastRttSampleTsMs + effCooldown;
                if (rttUntil > congestedUntilMs) {
                    congestedUntilMs = rttUntil;
                }
            }
            if (wsSpike) {
                if (lastWsSampleTsMs > lastCongestedSampleTsMs) {
                    lastCongestedSampleTsMs = lastWsSampleTsMs;
                }
                long wsUntil = lastWsSampleTsMs + effCooldown;
                if (wsUntil > congestedUntilMs) {
                    congestedUntilMs = wsUntil;
                }
            }
            if (sustainedRtt && lastRttSampleTsMs != Long.MIN_VALUE) {
                if (lastRttSampleTsMs > lastCongestedSampleTsMs) {
                    lastCongestedSampleTsMs = lastRttSampleTsMs;
                }
                long emaUntil = lastRttSampleTsMs + effCooldown;
                if (emaUntil > congestedUntilMs) {
                    congestedUntilMs = emaUntil;
                }
            }
            return true;
        }

        // Track healthy HTTP RTT sample arrival for clean hysteresis recovery
        boolean rttFresh = lastRttSampleTsMs != Long.MIN_VALUE
                && nowMs >= lastRttSampleTsMs
                && (nowMs - lastRttSampleTsMs) <= Math.max(effCooldown, 15_000L);
        if (rttFresh
                && lastObservedRttMs <= effRecover
                && lastRttSampleTsMs > lastHealthySampleTsMs) {
            lastHealthySampleTsMs = lastRttSampleTsMs;
        }

        if (!tripped) {
            return false;
        }

        // Still inside mandatory cooldown window
        if (nowMs < congestedUntilMs) {
            return true;
        }

        // Hysteresis recovery: require healthy RTT sample after last spike & EMA <= recover (with no active WS spike),
        // OR safety auto-release after 2 * cooldownMs without any congested sample (e.g. probes paused)
        boolean healthyRecovery = lastHealthySampleTsMs > lastCongestedSampleTsMs
                && currentEma <= effRecover;
        long safetyReleaseMs = Math.max(effCooldown * 2L, 30_000L);
        boolean silentSafetyRelease = lastCongestedSampleTsMs != Long.MIN_VALUE
                && (nowMs - lastCongestedSampleTsMs) >= safetyReleaseMs
                && currentEma <= Math.max(effRecover, tripRttMs > 0L ? (tripRttMs * 0.5) : effRecover);

        if (healthyRecovery || silentSafetyRelease) {
            tripped = false;
            return false;
        }
        return true;
    }

    /** Returns the most recently observed CLOB HTTP RTT in ms ({@code 0} before first sample). */
    public long getLastObservedRttMs() {
        return lastObservedRttMs;
    }

    /** Returns the most recently observed {@code /ws/user} extra lag in ms ({@code 0} before first sample). */
    public long getLastObservedWsLagMs() {
        return lastObservedWsLagMs;
    }

    /** Returns the current exponentially weighted moving average CLOB RTT in ms. */
    public double getEmaRttMs() {
        return emaInitialized ? emaRttMs : 0.0;
    }

    /** Returns whether the circuit breaker is currently tripped. */
    public boolean isTripped() {
        return tripped;
    }

    /** Returns the cumulative number of distinct congestion trip episodes since engine startup. */
    public long getTripCount() {
        return tripCount;
    }

    /** Resets all congestion tracking state (used only on full engine reset, never between candles). */
    public void reset() {
        lastRttSampleTsMs = Long.MIN_VALUE;
        lastWsSampleTsMs = Long.MIN_VALUE;
        lastObservedRttMs = 0L;
        lastObservedWsLagMs = 0L;
        emaRttMs = 0.0;
        emaInitialized = false;
        tripped = false;
        congestedUntilMs = Long.MIN_VALUE;
        lastCongestedSampleTsMs = Long.MIN_VALUE;
        lastHealthySampleTsMs = Long.MIN_VALUE;
        tripCount = 0L;
    }

    private double computeDecayedEma(long nowMs) {
        if (!emaInitialized || lastRttSampleTsMs == Long.MIN_VALUE || nowMs <= lastRttSampleTsMs) {
            return emaRttMs;
        }
        long dtMs = nowMs - lastRttSampleTsMs;
        double decay = Math.exp(-Math.log(2.0) * (dtMs / EMA_DECAY_HALFLIFE_MS));
        return emaRttMs * decay;
    }
}
