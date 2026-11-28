package cz.polymarket.bot.state;

/**
 * Persisted active-candle checkpoint for a single trading {@link cz.polymarket.bot.domain.Timeframe}
 * inside {@link RuntimeStateSnapshot} schema v2.
 *
 * @param timeframe candle timeframe code ({@code "5m"} or {@code "15m"})
 * @param candleStartSec candle start timestamp in epoch seconds UTC
 * @param candleEndSec candle end timestamp in epoch seconds UTC
 * @param twapOpenPrice locked opening 60s Chainlink TWAP strike price
 * @param spotPrice last known spot price
 * @param upTokenId Polymarket UP conditional token ID
 * @param downTokenId Polymarket DOWN conditional token ID
 */
public record TimeframeStateSnapshot(
        String timeframe,
        long candleStartSec,
        long candleEndSec,
        double twapOpenPrice,
        double spotPrice,
        String upTokenId,
        String downTokenId
) {
}
