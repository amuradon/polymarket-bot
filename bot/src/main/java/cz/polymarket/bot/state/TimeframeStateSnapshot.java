package cz.polymarket.bot.state;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/**
 * Persisted active-candle checkpoint for a single trading {@link cz.polymarket.bot.domain.Timeframe}
 * inside {@link RuntimeStateSnapshot} schema v2.
 *
 * @param timeframe      candle timeframe code ({@code "5m"} or {@code "15m"})
 * @param candleStartSec candle start timestamp in epoch seconds UTC
 * @param candleEndSec   candle end timestamp in epoch seconds UTC
 * @param twapOpenPrice  locked opening 60s Chainlink TWAP strike price
 * @param spotPrice      last known spot price
 * @param upTokenId      Polymarket UP conditional token ID
 * @param downTokenId    Polymarket DOWN conditional token ID
 * @param conditionId    Polymarket market CTF condition ID (empty string if unavailable)
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record TimeframeStateSnapshot(
        String timeframe,
        long candleStartSec,
        long candleEndSec,
        double twapOpenPrice,
        double spotPrice,
        String upTokenId,
        String downTokenId,
        String conditionId
) {

    /**
     * Normalizes nullable string fields on deserialization (including older v2 snapshots without {@code conditionId}).
     */
    public TimeframeStateSnapshot {
        timeframe = timeframe != null ? timeframe : "";
        upTokenId = upTokenId != null ? upTokenId : "";
        downTokenId = downTokenId != null ? downTokenId : "";
        conditionId = conditionId != null ? conditionId : "";
    }
}
