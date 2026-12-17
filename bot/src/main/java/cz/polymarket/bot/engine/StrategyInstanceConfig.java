package cz.polymarket.bot.engine;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import cz.polymarket.bot.domain.PolymarketFeeSchedule;
import cz.polymarket.bot.domain.Timeframe;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Immutable configuration definition for an independent strategy instance managed by {@link StrategyTradingEngine}.
 *
 * @param instanceId              unique identifier (e.g. {@code "oracle-15m-a"})
 * @param label                   optional display label shown in Web UI (defaults to {@code instanceId})
 * @param strategyName            registered {@link cz.polymarket.bot.strategy.TradingStrategy} name
 * @param timeframe               candle interval ({@code 5m} or {@code 15m})
 * @param executionMode           immutable execution lane assigned at creation ({@code LIVE} or {@code PAPER}; never {@code OFF})
 * @param mode                    current operating state ({@code executionMode} when running, or {@code OFF} when stopped)
 * @param allocatedCapitalUsd     capital allocation ceiling in USD (enforced locally for {@code LIVE} and as starting capital for {@code PAPER})
 * @param makerFeeRate            maker fee rate fraction (e.g. {@code 0.0}; negative values model maker rebates in {@code [-0.10, 0.10]})
 * @param maxQuoteAgeMs           maximum CLOB quote age in milliseconds before skipping stale ticks
 * @param paperNetworkLatencyMs   symmetric one-way network latency in ms applied outbound and inbound for {@code PAPER} mode
 * @param paperTakerClobLatencyMs outbound CLOB taker matching latency in ms for {@code PAPER} mode
 * @param paperMakerClobLatencyMs outbound CLOB maker place/cancel latency in ms for {@code PAPER} mode
 * @param paperUserWsLatencyMs    additional inbound {@code /ws/user} fill push latency in ms for {@code PAPER} mode
 * @param strategyParams          optional map of strategy parameter overrides
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record StrategyInstanceConfig(
        String instanceId,
        String label,
        String strategyName,
        Timeframe timeframe,
        StrategyMode executionMode,
        StrategyMode mode,
        double allocatedCapitalUsd,
        double makerFeeRate,
        long maxQuoteAgeMs,
        long paperNetworkLatencyMs,
        long paperTakerClobLatencyMs,
        long paperMakerClobLatencyMs,
        long paperUserWsLatencyMs,
        Map<String, Object> strategyParams
) {

    /**
     * Validates and normalizes all strategy instance configuration fields.
     */
    public StrategyInstanceConfig {
        if (instanceId == null || instanceId.isBlank()) {
            throw new IllegalArgumentException("instanceId cannot be null or blank");
        }
        String trimmedId = instanceId.trim();
        if (!trimmedId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}")) {
            throw new IllegalArgumentException(
                    "instanceId must match [A-Za-z0-9][A-Za-z0-9._-]{0,63}, got: " + instanceId);
        }
        instanceId = trimmedId;
        label = (label != null && !label.isBlank()) ? label.trim() : trimmedId;
        if (strategyName == null || strategyName.isBlank()) {
            throw new IllegalArgumentException("strategyName cannot be null or blank");
        }
        strategyName = strategyName.trim();
        if (timeframe == null) {
            throw new IllegalArgumentException("timeframe cannot be null");
        }
        if (mode == null) {
            throw new IllegalArgumentException("mode cannot be null");
        }
        if (executionMode == null) {
            executionMode = (mode == StrategyMode.LIVE) ? StrategyMode.LIVE : StrategyMode.PAPER;
        }
        if (executionMode != StrategyMode.LIVE && executionMode != StrategyMode.PAPER) {
            throw new IllegalArgumentException("executionMode must be LIVE or PAPER, got: " + executionMode);
        }
        if (mode != StrategyMode.OFF && mode != executionMode) {
            throw new IllegalArgumentException(
                    "Active mode " + mode + " must match immutable executionMode " + executionMode);
        }
        if (!Double.isFinite(allocatedCapitalUsd) || allocatedCapitalUsd < 0.0) {
            throw new IllegalArgumentException("allocatedCapitalUsd must be finite and >= 0");
        }
        makerFeeRate = PolymarketFeeSchedule.validateMakerFeeRate(makerFeeRate);
        if (maxQuoteAgeMs < 1L) {
            throw new IllegalArgumentException("maxQuoteAgeMs must be >= 1");
        }
        if (paperNetworkLatencyMs < 0L || paperTakerClobLatencyMs < 0L
                || paperMakerClobLatencyMs < 0L || paperUserWsLatencyMs < 0L) {
            throw new IllegalArgumentException("paper latency values must be >= 0");
        }
        strategyParams = strategyParams != null
                ? Collections.unmodifiableMap(new LinkedHashMap<>(strategyParams))
                : Map.of();
    }

    /**
     * Returns a copy of this configuration with an updated {@link StrategyMode} ({@code OFF} or
     * this instance's immutable {@link #executionMode()}).
     *
     * @param updatedMode new {@link StrategyMode} ({@code OFF} or matching {@link #executionMode()})
     * @return updated immutable {@link StrategyInstanceConfig}
     */
    public StrategyInstanceConfig withMode(StrategyMode updatedMode) {
        return new StrategyInstanceConfig(
                instanceId,
                label,
                strategyName,
                timeframe,
                executionMode,
                updatedMode,
                allocatedCapitalUsd,
                makerFeeRate,
                maxQuoteAgeMs,
                paperNetworkLatencyMs,
                paperTakerClobLatencyMs,
                paperMakerClobLatencyMs,
                paperUserWsLatencyMs,
                strategyParams
        );
    }
}
