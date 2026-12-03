package cz.polymarket.bot.state;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Multi-strategy, multi-timeframe runtime state snapshot (schema v2) persisted atomically to disk
 * so configured instances, active candle target prices ({@code twapOpenPrice}), balances, and open
 * positions survive restarts and upgrades cleanly.
 *
 * @param schemaVersion    schema version identifier ({@link #CURRENT_SCHEMA_VERSION} = {@code 2})
 * @param symbol           configured trading symbol (e.g. {@code "BTCUSDT"})
 * @param savedAtEpochMs   epoch milliseconds UTC when the snapshot was written
 * @param timeframes       per-timeframe ({@code "5m"}, {@code "15m"}) active candle checkpoints
 * @param instances        ordered list of configured strategy instances and their state
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record RuntimeStateSnapshot(
        int schemaVersion,
        String symbol,
        long savedAtEpochMs,
        Map<String, TimeframeStateSnapshot> timeframes,
        List<StrategyInstanceStateSnapshot> instances
) {

    /** Current multi-strategy persistence schema version. */
    public static final int CURRENT_SCHEMA_VERSION = 2;

    /**
     * Normalizes nullable string and collection fields on deserialization.
     */
    public RuntimeStateSnapshot {
        symbol = symbol != null ? symbol : "";
        timeframes = timeframes != null
                ? Collections.unmodifiableMap(new LinkedHashMap<>(timeframes))
                : Map.of();
        instances = instances != null ? List.copyOf(instances) : List.of();
    }
}
