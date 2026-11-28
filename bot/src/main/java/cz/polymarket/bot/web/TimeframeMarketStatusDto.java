package cz.polymarket.bot.web;

/**
 * Snapshot of live orderbook and oracle market state for a single Polymarket candle timeframe
 * ({@code "5m"} or {@code "15m"}).
 *
 * @param timeframe            candle timeframe code ({@code "5m"} or {@code "15m"})
 * @param activeMarketSlug     active Polymarket market slug (or empty)
 * @param yesTokenId           UP conditional token ID
 * @param noTokenId            DOWN conditional token ID
 * @param activeCandleStartSec active candle start epoch seconds UTC
 * @param activeCandleEndSec   active candle end epoch seconds UTC
 * @param twapOpenPrice        captured 60s Chainlink TWAP strike price
 * @param currentSpotPrice     latest observed Chainlink spot price
 * @param bestBidUp            best UP bid price
 * @param bestAskUp            best UP ask price
 * @param depth1cUp            1-cent UP ask depth in shares
 * @param bestBidDown          best DOWN bid price
 * @param bestAskDown          best DOWN ask price
 * @param depth1cDown          1-cent DOWN ask depth in shares
 */
public record TimeframeMarketStatusDto(
        String timeframe,
        String activeMarketSlug,
        String yesTokenId,
        String noTokenId,
        long activeCandleStartSec,
        long activeCandleEndSec,
        double twapOpenPrice,
        double currentSpotPrice,
        double bestBidUp,
        double bestAskUp,
        double depth1cUp,
        double bestBidDown,
        double bestAskDown,
        double depth1cDown
) {
}
