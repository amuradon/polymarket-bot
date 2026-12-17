package cz.polymarket.bot.engine;

/**
 * Zero-allocation strategy interface supplying simulated Polymarket CLOB HTTP round-trip latencies,
 * causal one-way network transit derived from {@code BASELINE_TIME} probes, and additional {@code /ws/user}
 * server-side push lag to {@link SimulatedClobExecutionEngine}.
 */
public interface ClobLatencyModel {

    /**
     * Polymarket CLOB server-side matching-engine timeout deadline in milliseconds ({@code 4 000 ms})
     * above which {@code POST /order} may fail with HTTP 500 {@code {"error":"order timed out"}}.
     */
    long SERVER_ORDER_TIMEOUT_MS = 4_000L;

    /**
     * Empirical probability ({@code 40%}) that a {@code POST /order} reaching or exceeding
     * {@link #SERVER_ORDER_TIMEOUT_MS} fails with HTTP 500 {@code {"error":"order timed out"}}
     * rather than completing successfully through the two-stage CLOB pipeline.
     */
    double EMPIRICAL_TIMEOUT_PROB_AT_THRESHOLD = 0.40;

    /** Minimum CLOB API gateway/serialization overhead in ms added on top of {@link #SERVER_ORDER_TIMEOUT_MS}. */
    long MIN_TIMEOUT_SERVER_OVERHEAD_MS = 8L;

    /** Maximum CLOB API gateway/serialization overhead in ms added on top of {@link #SERVER_ORDER_TIMEOUT_MS}. */
    long MAX_TIMEOUT_SERVER_OVERHEAD_MS = 45L;

    /**
     * Returns the causal one-way network transit delay in ms at {@code nowMs} (derived from recorded
     * {@code BASELINE_TIME} probes when available, or falling back to
     * {@link SimulatedClobExecutionEngine#DEFAULT_NETWORK_LATENCY_MS}).
     *
     * @param nowMs current simulated epoch timestamp in ms UTC
     * @return one-way network transit delay in ms ({@code >= 0})
     */
    default long sampleNetworkOneWayMs(long nowMs) {
        return SimulatedClobExecutionEngine.DEFAULT_NETWORK_LATENCY_MS;
    }

    /**
     * Samples the total HTTP round-trip latency in ms for a maker {@code POST /order}.
     *
     * @param nowMs current simulated epoch timestamp in ms UTC
     * @param tauMs remaining candle time in ms (or {@code -1} if unavailable)
     * @return total HTTP RTT in ms ({@code >= 0})
     */
    long sampleMakerPlaceTotalRttMs(long nowMs, long tauMs);

    /**
     * Samples the total HTTP round-trip latency in ms for a maker {@code DELETE /order}.
     *
     * @param nowMs current simulated epoch timestamp in ms UTC
     * @param tauMs remaining candle time in ms (or {@code -1} if unavailable)
     * @return total HTTP RTT in ms ({@code >= 0})
     */
    long sampleMakerCancelTotalRttMs(long nowMs, long tauMs);

    /**
     * Samples the total HTTP round-trip latency in ms for a marketable taker order.
     *
     * @param nowMs           current simulated epoch timestamp in ms UTC
     * @param tauMs           remaining candle time in ms (or {@code -1} if unavailable)
     * @param baseTakerClobMs configured baseline server-side taker CLOB latency in ms
     * @return total HTTP RTT in ms ({@code >= 0})
     */
    long sampleTakerTotalRttMs(long nowMs, long tauMs, long baseTakerClobMs);

    /**
     * Samples the additional {@code /ws/user} server-side push lag in ms beyond network transit
     * for passive maker fills or order notifications.
     *
     * @param nowMs         current simulated epoch timestamp in ms UTC
     * @param tauMs         remaining candle time in ms (or {@code -1} if unavailable)
     * @param baseUserWsMs  configured baseline static user WS lag in ms
     * @return additional {@code /ws/user} push lag in ms ({@code >= 0})
     */
    long sampleUserWsExtraLagMs(long nowMs, long tauMs, long baseUserWsMs);

    /**
     * Records a CLOB market WebSocket frame receipt for endogenous frame-rate stall detection
     * without allocating heap objects.
     *
     * @param nowMs frame receipt timestamp in epoch ms UTC
     */
    default void onClobMarketFrame(long nowMs) {
    }

    /**
     * Returns whether causal recorded {@code order_latency} replay data is currently active at {@code nowMs}.
     * When {@code false}, synthetic 10-second canary probes should be emitted from this model to feed
     * {@link ClobCongestionTracker} identically to live {@code ClobLatencyProbeService}.
     *
     * @param nowMs current simulated epoch timestamp in ms UTC
     * @return {@code true} if live replay samples cover {@code nowMs}
     */
    default boolean hasLiveReplayAt(long nowMs) {
        return false;
    }

    /**
     * Evaluates whether a {@code POST /order} ({@code MAKER_PLACE} or {@code TAKER_ORDER}) submitted at
     * {@code nowMs} with sampled CLOB server processing delay {@code sampledServerMs} fails with Polymarket's
     * HTTP 500 {@code {"error":"order timed out"}}.
     * <p>
     * Never applies to {@code DELETE /order} cancellations (empirically {@code 0 / 53 318} timeouts).
     *
     * @param nowMs           current simulated epoch timestamp in ms UTC
     * @param sampledServerMs CLOB server-side processing delay previously sampled for this order in ms
     * @param isTaker         {@code true} for taker orders, {@code false} for maker placements
     * @return CLOB server-side elapsed delay in ms until the HTTP 500 timeout is emitted
     *         ({@code >= SERVER_ORDER_TIMEOUT_MS}), or {@code -1L} if the order does not time out
     */
    default long evaluateOrderTimeoutServerMs(long nowMs, long sampledServerMs, boolean isTaker) {
        return -1L;
    }
}
