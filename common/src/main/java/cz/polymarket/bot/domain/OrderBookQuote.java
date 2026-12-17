package cz.polymarket.bot.domain;

/**
 * Immutable top-of-book quote for Polymarket UP/DOWN binary contracts.
 *
 * @param bestAskUp   lowest executable ask price for the UP token in {@code (0.0, 1.0]}
 * @param bestBidUp   highest executable bid price for the UP token in {@code (0.0, 1.0]}
 * @param bestAskDown lowest executable ask price for the DOWN token in {@code (0.0, 1.0]}
 * @param bestBidDown highest executable bid price for the DOWN token in {@code (0.0, 1.0]}
 * @param timestampMs quote receipt timestamp in epoch milliseconds UTC
 */
public record OrderBookQuote(
        double bestAskUp,
        double bestBidUp,
        double bestAskDown,
        double bestBidDown,
        long timestampMs
) {

    /**
     * Validates that all BBO prices are finite positive numbers.
     */
    public OrderBookQuote {
        if (!Double.isFinite(bestAskUp) || bestAskUp <= 0.0
                || !Double.isFinite(bestBidUp) || bestBidUp <= 0.0
                || !Double.isFinite(bestAskDown) || bestAskDown <= 0.0
                || !Double.isFinite(bestBidDown) || bestBidDown <= 0.0) {
            throw new IllegalArgumentException("Order book BBO prices must be finite and positive");
        }
    }

    /**
     * Checks whether this quote carries the same executable BBO prices as {@code other}
     * within floating-point tick tolerances, allowing identical quote deduplication across LIVE, PAPER, and BACKTEST.
     *
     * @param other previous quote snapshot (may be {@code null})
     * @return {@code true} if all four BBO prices are unchanged
     */
    public boolean hasSameExecutableState(OrderBookQuote other) {
        if (other == null) {
            return false;
        }
        return Math.abs(this.bestAskUp - other.bestAskUp) <= 1e-6
                && Math.abs(this.bestBidUp - other.bestBidUp) <= 1e-6
                && Math.abs(this.bestAskDown - other.bestAskDown) <= 1e-6
                && Math.abs(this.bestBidDown - other.bestBidDown) <= 1e-6;
    }
}
