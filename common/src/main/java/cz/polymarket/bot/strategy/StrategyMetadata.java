package cz.polymarket.bot.strategy;

import java.util.List;

/**
 * Metadata descriptor for a registered trading strategy and its configurable parameters.
 *
 * @param name unique registered strategy name
 * @param timeframe candle timeframe code (e.g. {@code "15m"})
 * @param parameters ordered list of configurable parameter descriptors
 */
public record StrategyMetadata(
        String name,
        String timeframe,
        List<StrategyParameterDescriptor> parameters
) {

    /**
     * Metadata descriptor for a single strategy configuration parameter.
     *
     * @param name Java parameter name used in {@code strategyParams} overrides
     * @param propertyName MicroProfile config property key
     * @param type normalized primitive/value type ({@code int}, {@code long}, {@code double}, {@code boolean}, {@code string})
     * @param defaultValue active default value
     * @param keyParam whether this parameter is surfaced as a primary form input in the UI
     * @param group logical UI grouping label
     */
    public record StrategyParameterDescriptor(
            String name,
            String propertyName,
            String type,
            Object defaultValue,
            boolean keyParam,
            String group
    ) {
    }
}
