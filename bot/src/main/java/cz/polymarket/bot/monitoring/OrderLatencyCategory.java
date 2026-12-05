package cz.polymarket.bot.monitoring;

/**
 * Operational category of a measured Polymarket CLOB order or baseline latency sample.
 */
public enum OrderLatencyCategory {
    /** Unauthenticated {@code GET /time} edge/TLS baseline probe. */
    BASELINE_TIME,
    /** Authenticated {@code POST /v1/heartbeats} L2 HMAC baseline probe. */
    BASELINE_HEARTBEAT,
    /** Passive maker order placement ({@code POST /order} with {@code GTC_POST_ONLY} / passive {@code GTC}). */
    MAKER_PLACE,
    /** Maker order cancellation ({@code DELETE /order}, {@code DELETE /orders}, or {@code DELETE /cancel-all}). */
    MAKER_CANCEL,
    /** Taker order submission ({@code POST /order} with {@code FAK} / {@code FOK}). */
    TAKER_ORDER
}
