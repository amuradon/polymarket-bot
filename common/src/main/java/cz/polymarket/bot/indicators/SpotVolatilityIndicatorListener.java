package cz.polymarket.bot.indicators;

/**
 * Zero-allocation listener notified when {@link SpotVolatilityIndicator} updates continuous
 * cross-candle realized 1-second spot volatility and rolling multi-minute price excursion metrics.
 */
@FunctionalInterface
public interface SpotVolatilityIndicatorListener {

    /**
     * Invoked synchronously when an upstream {@link FastSpotMicroIndicator} tick updates spot volatility state.
     *
     * @param timestampMs       effective timestamp in milliseconds UTC
     * @param symbol            lowercase USD crypto symbol (e.g. {@code "btcusd"})
     * @param sigma1sUsd        1-second realized volatility in USD blending two-horizon return EWMA and rolling Parkinson range
     * @param rollingRangeUsd   continuous rolling window {@code high - low} range in USD preserved across candle rollovers
     * @param rollingWhipsawUsd two-way rolling window whipsaw excursion {@code max(0, rollingRangeUsd - |spot - windowOpen|)} in USD
     */
    void onSpotVolatility(
            long timestampMs,
            String symbol,
            double sigma1sUsd,
            double rollingRangeUsd,
            double rollingWhipsawUsd);
}
