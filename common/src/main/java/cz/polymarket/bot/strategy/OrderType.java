package cz.polymarket.bot.strategy;

/**
 * Polymarket CLOB order execution time-in-force and post-only semantics.
 */
public enum OrderType {
    /** Fill-And-Kill (marketable taker: fills available resting liquidity up to limit and cancels remainder). */
    FAK("FAK", false, false),
    /** Fill-Or-Kill (marketable taker: fills entire order immediately or rejects completely). */
    FOK("FOK", false, false),
    /** Good-Til-Cancelled limit order (crosses as taker if marketable, otherwise rests as maker). */
    GTC("GTC", false, true),
    /** Good-Til-Cancelled Post-Only maker order (rejected if marketable on arrival, rests with zero taker fee). */
    GTC_POST_ONLY("GTC", true, true);

    private final String wireOrderType;
    private final boolean postOnly;
    private final boolean restingCapable;

    OrderType(String wireOrderType, boolean postOnly, boolean restingCapable) {
        this.wireOrderType = wireOrderType;
        this.postOnly = postOnly;
        this.restingCapable = restingCapable;
    }

    /**
     * Returns the Polymarket CLOB REST {@code orderType} wire string ({@code "FAK"}, {@code "FOK"}, or {@code "GTC"}).
     *
     * @return CLOB wire order type string
     */
    public String clobWireOrderType() {
        return wireOrderType;
    }

    /**
     * Returns {@code true} when this order must only add liquidity ({@code postOnly = true} on CLOB).
     *
     * @return {@code true} for post-only maker orders
     */
    public boolean isPostOnly() {
        return postOnly;
    }

    /**
     * Returns {@code true} when unfilled shares may rest on the order book.
     *
     * @return {@code true} for {@code GTC} and {@code GTC_POST_ONLY}
     */
    public boolean isRestingCapable() {
        return restingCapable;
    }
}
