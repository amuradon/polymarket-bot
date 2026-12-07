package cz.polymarket.bot.engine;

/**
 * Zero-allocation strategy interface supplying simulated Polymarket CLOB server-side processing delays
 * (excluding symmetric one-way network transit) and additional {@code /ws/user} server-side push lag
 * to {@link SimulatedClobExecutionEngine}.
 */
public interface ClobLatencyModel {

    /**
     * Samples the CLOB server-side matching/queue processing delay in ms for a maker {@code POST /order}.
     *
     * @param nowMs current simulated epoch timestamp in ms UTC
     * @param tauMs remaining candle time in ms (or {@code -1} if unavailable)
     * @return CLOB server-side processing delay in ms ({@code >= 0})
     */
    long sampleMakerPlaceClobMs(long nowMs, long tauMs);

    /**
     * Samples the CLOB server-side processing delay in ms for a maker {@code DELETE /order}.
     *
     * @param nowMs current simulated epoch timestamp in ms UTC
     * @param tauMs remaining candle time in ms (or {@code -1} if unavailable)
     * @return CLOB server-side processing delay in ms ({@code >= 0})
     */
    long sampleMakerCancelClobMs(long nowMs, long tauMs);

    /**
     * Samples the CLOB server-side matching latency in ms for a marketable taker order.
     *
     * @param nowMs          current simulated epoch timestamp in ms UTC
     * @param tauMs          remaining candle time in ms (or {@code -1} if unavailable)
     * @param baseTakerClobMs configured baseline taker CLOB latency in ms
     * @return CLOB server-side taker matching delay in ms ({@code >= 0})
     */
    long sampleTakerClobMs(long nowMs, long tauMs, long baseTakerClobMs);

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
}
