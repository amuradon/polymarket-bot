package cz.polymarket.bot.indicators;

/**
 * Contract for primary (Layer-0) exchange spot-stream indicators that directly ingest normalized
 * real-time and historical trades from Binance Spot ({@code <ASSET>USDT}), Coinbase Spot ({@code <ASSET>USD}),
 * Kraken Spot ({@code <ASSET>USD}), and Kraken Spot ({@code USDT/USD}).
 * <p>
 * Enables {@code CoreTradingEngine} and {@code SpotTwapProcessor} to iterate an extensible flat array
 * of feed indicators without hardcoded per-indicator fields or hot-path boxing.
 *
 * @param <L> listener type notified when this indicator emits updates
 */
public interface SpotFeedIndicator<L> extends Indicator<L> {

    /**
     * Ingests a Kraken Spot {@code USDT/USD} peg trade.
     *
     * @param timestampMs  effective arrival timestamp in milliseconds UTC
     * @param usdtUsdPrice trade price
     */
    void ingestUsdtUsdTrade(long timestampMs, double usdtUsdPrice);

    /**
     * Ingests a Binance Spot {@code <ASSET>USDT} trade.
     *
     * @param timestampMs effective arrival timestamp in milliseconds UTC
     * @param usdtPrice   raw trade price in USDT
     * @param quantity    executed base-asset quantity
     * @param isTakerBuy  {@code true} when buyer is aggressor ({@code !isBuyerMaker})
     */
    void ingestBinanceUsdtTrade(long timestampMs, double usdtPrice, double quantity, boolean isTakerBuy);

    /**
     * Ingests a Coinbase Spot {@code <ASSET>USD} trade.
     *
     * @param timestampMs effective arrival timestamp in milliseconds UTC
     * @param usdPrice    trade price in USD
     * @param quantity    executed base-asset quantity
     * @param isTakerBuy  {@code true} when buyer is aggressor
     */
    void ingestCoinbaseUsdTrade(long timestampMs, double usdPrice, double quantity, boolean isTakerBuy);

    /**
     * Ingests a Kraken Spot {@code <ASSET>USD} trade.
     *
     * @param timestampMs effective arrival timestamp in milliseconds UTC
     * @param usdPrice    trade price in USD
     * @param quantity    executed base-asset quantity
     * @param isTakerBuy  {@code true} when buyer is aggressor
     */
    void ingestKrakenUsdTrade(long timestampMs, double usdPrice, double quantity, boolean isTakerBuy);

    /**
     * Returns the timestamp in milliseconds UTC of the latest processed constituent asset trade,
     * or {@code -1L} if no asset trade has been ingested since construction or {@link #reset()}.
     *
     * @return latest asset trade timestamp in ms, or {@code -1L}
     */
    long getLastAssetTimestampMs();
}
