package cz.polymarket.bot.web;

import java.util.Map;

/**
 * Request payload for creating or updating a strategy instance via
 * {@code POST /api/strategies} and {@code PUT /api/strategies/{id}}.
 *
 * @param instanceId               unique identifier (generated or validated on create)
 * @param label                    human-readable label shown in the dashboard
 * @param strategyName             registered strategy name
 * @param timeframe                candle timeframe ({@code "5m"} or {@code "15m"})
 * @param mode                     target {@code LIVE}, {@code PAPER}, or {@code OFF} mode
 * @param allocatedCapitalUsd      capital budget in USD
 * @param makerFeeRate             optional maker fee rate override
 * @param maxQuoteAgeMs            optional max quote staleness override in ms
 * @param paperNetworkLatencyMs   optional symmetric one-way network latency override in ms for {@code PAPER} mode
 * @param paperTakerClobLatencyMs optional outbound CLOB taker matching latency override in ms for {@code PAPER} mode
 * @param paperMakerClobLatencyMs optional outbound CLOB maker place/cancel latency override in ms for {@code PAPER} mode
 * @param paperUserWsLatencyMs    optional inbound {@code /ws/user} fill push latency override in ms for {@code PAPER} mode
 * @param strategyParams          optional strategy parameter overrides
 */
public record StrategyInstanceRequestDto(
        String instanceId,
        String label,
        String strategyName,
        String timeframe,
        String mode,
        Double allocatedCapitalUsd,
        Double makerFeeRate,
        Long maxQuoteAgeMs,
        Long paperNetworkLatencyMs,
        Long paperTakerClobLatencyMs,
        Long paperMakerClobLatencyMs,
        Long paperUserWsLatencyMs,
        Map<String, Object> strategyParams
) {
}
