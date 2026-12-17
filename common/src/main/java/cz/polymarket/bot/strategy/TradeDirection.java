package cz.polymarket.bot.strategy;

/**
 * Trade direction for Polymarket binary markets.
 */
public enum TradeDirection {
    UP,
    DOWN,
    /** Directionally neutral paired {@code UP + DOWN} merge position. */
    PAIRED,
    NO_TRADE;

    /**
     * Returns {@code true} for any tradable direction ({@link #UP}, {@link #DOWN}, or {@link #PAIRED}).
     *
     * @return {@code true} when not {@link #NO_TRADE}
     */
    public boolean isTrade() {
        return this != NO_TRADE;
    }

    /**
     * Returns {@code true} only for single-outcome binary directions ({@link #UP} or {@link #DOWN}).
     *
     * @return {@code true} for {@link #UP} or {@link #DOWN}
     */
    public boolean isDirectional() {
        return this == UP || this == DOWN;
    }
}
