package cz.polymarket.bot.monitoring;

/**
 * Origin of a recorded {@link OrderLatencySample}.
 */
public enum OrderLatencySource {
    /** Periodic synthetic canary/baseline probe that does not execute real trades. */
    PROBE,
    /** Real order submission or cancellation executed by a {@code LIVE} strategy instance. */
    LIVE_ORDER
}
