package cz.polymarket.bot.monitoring;

/**
 * Immutable finalized latency sample for a Polymarket CLOB order or baseline probe,
 * separating JVM-side signing/preparation overhead from external HTTP/2 transit and {@code /ws/user} confirmation.
 *
 * @param timestampMs   epoch UTC timestamp in milliseconds when the request was initiated
 * @param category      operation category ({@link OrderLatencyCategory})
 * @param source        origin of the measurement ({@link OrderLatencySource#PROBE} or {@link OrderLatencySource#LIVE_ORDER})
 * @param instanceId    owning strategy instance ID (empty string for probes)
 * @param timeframe     active candle timeframe code (e.g. {@code "5m"}, {@code "15m"}, or empty string)
 * @param tauMs         remaining candle time in ms at submission ({@code -1} if unavailable)
 * @param appSignMs     local application preparation and EIP-712/HMAC signing duration in ms
 * @param httpTransitMs pure external HTTP/2 round-trip transit duration in ms
 * @param totalRttMs    combined end-to-end REST round-trip ({@code appSignMs + httpTransitMs}) in ms
 * @param wsAckMs       external transit from HTTP send to {@code /ws/user} confirmation in ms ({@code null} if N/A or timed out)
 * @param wsMarketLagMs observed Polymarket market WebSocket one-way lag at send time in ms ({@code -1} if unknown)
 * @param success       {@code true} if the operation completed with an accepted or expected outcome (including {@code FOK_MISS})
 * @param outcome       concise outcome tag (e.g. {@code "OK"}, {@code "FOK_MISS"}, {@code "POST_ONLY_REJECT"}, {@code "ERROR"})
 */
public record OrderLatencySample(
        long timestampMs,
        OrderLatencyCategory category,
        OrderLatencySource source,
        String instanceId,
        String timeframe,
        long tauMs,
        double appSignMs,
        double httpTransitMs,
        double totalRttMs,
        Double wsAckMs,
        long wsMarketLagMs,
        boolean success,
        String outcome
) {
    /** Normalizes nullable string fields on construction. */
    public OrderLatencySample {
        if (category == null) {
            throw new IllegalArgumentException("category cannot be null");
        }
        if (source == null) {
            throw new IllegalArgumentException("source cannot be null");
        }
        instanceId = instanceId != null ? instanceId : "";
        timeframe = timeframe != null ? timeframe : "";
        outcome = outcome != null ? outcome : "";
    }
}
