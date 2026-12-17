package cz.polymarket.bot.backtest.data;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

/**
 * Fully resolved immutable configuration snapshot of an executed backtest run,
 * capturing both engine parameters, active indicator overrides, and pure effective strategy parameters/overrides.
 *
 * @param strategyName                 evaluated trading strategy name
 * @param symbol                       evaluated cryptocurrency symbol
 * @param timeframe                    evaluated candle timeframe code ({@code "5m"} or {@code "15m"})
 * @param startDate                    inclusive UTC start date ({@code yyyy-MM-dd})
 * @param endDate                      inclusive UTC end date ({@code yyyy-MM-dd})
 * @param initialCapital               initial account capital in USD
 * @param takerClobLatencyMs           outbound Polymarket CLOB taker matching latency in milliseconds
 * @param maxTakerClobLatencyMs        upper ceiling in ms for dynamic taker scaling in {@code STATIC} mode ({@code 0} when inactive)
 * @param makerClobLatencyMs           outbound Polymarket CLOB maker placement &amp; cancellation latency in milliseconds
 * @param userWsLatencyMs              additional inbound {@code /ws/user} push latency for passive fills in milliseconds
 * @param clobLatencyMode              active CLOB latency model mode ({@code "STATIC"}, {@code "HEURISTIC_ONLY"}, or {@code "REPLAY_WITH_HEURISTIC_FALLBACK"})
 * @param clobLatencyPreset            active heuristic latency preset ({@code "EMPIRICAL"}, {@code "PESSIMISTIC"}, {@code "SEVERE"}, or {@code "CUSTOM"})
 * @param clobLatencyParams            resolved heuristic latency parameter map (empty in {@code STATIC} mode)
 * @param makerFeeRate                 simulated maker fee rate (negative values model maker rebates)
 * @param binanceDelayMs               simulated Binance one-way feed delay in milliseconds
 * @param krakenDelayMs                simulated Kraken one-way feed delay in milliseconds
 * @param coinbaseDelayMs              simulated Coinbase one-way feed delay in milliseconds
 * @param historicalMakerFillMode      historical untyped {@code event_code = 3} maker fill reconstruction mode
 * @param priceToBeatFallbackDelaySec  outage fallback delay in seconds for Gamma metadata {@code priceToBeat}
 * @param indicatorOverrides           active non-default indicator parameter overrides keyed by {@code "<Indicator>.<param>"}
 * @param strategyParams               complete effective strategy parameters map (free of synthetic {@code _} keys)
 * @param strategyOverrides            subset of strategy parameters overridden relative to defaults
 */
public record BacktestRunConfig(
        String strategyName,
        String symbol,
        String timeframe,
        String startDate,
        String endDate,
        double initialCapital,
        long takerClobLatencyMs,
        long maxTakerClobLatencyMs,
        long makerClobLatencyMs,
        long userWsLatencyMs,
        String clobLatencyMode,
        String clobLatencyPreset,
        Map<String, Object> clobLatencyParams,
        double makerFeeRate,
        long binanceDelayMs,
        long krakenDelayMs,
        long coinbaseDelayMs,
        String historicalMakerFillMode,
        long priceToBeatFallbackDelaySec,
        Map<String, Object> indicatorOverrides,
        Map<String, Object> strategyParams,
        Map<String, Object> strategyOverrides
) {

    private static final ObjectMapper CANONICAL_HASH_MAPPER = JsonMapper.builder()
            .configure(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY, true)
            .configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true)
            .build();

    /**
     * Computes the deterministic 64-character lowercase SHA-256 hash over this run's
     * strategy, symbol, timeframe, engine settings, indicator overrides, and effective strategy parameters
     * (excluding date bounds and human-readable labels).
     *
     * @return SHA-256 hex digest
     */
    public String configHash() {
        return computeConfigHash(
                strategyName,
                symbol,
                timeframe,
                initialCapital,
                takerClobLatencyMs,
                maxTakerClobLatencyMs,
                makerClobLatencyMs,
                userWsLatencyMs,
                clobLatencyMode,
                clobLatencyPreset,
                clobLatencyParams,
                makerFeeRate,
                binanceDelayMs,
                krakenDelayMs,
                coinbaseDelayMs,
                historicalMakerFillMode,
                priceToBeatFallbackDelaySec,
                indicatorOverrides,
                strategyParams
        );
    }

    /**
     * Computes a deterministic 64-character lowercase SHA-256 hash over strategy name, symbol, timeframe,
     * initial capital, CLOB taker/maker delays, maker fee rate, exchange feed delays, historical fill mode,
     * price-to-beat outage fallback delay, active indicator overrides, and normalized strategy parameters.
     * Date bounds and human-readable labels are intentionally excluded so incremental runs over new dates
     * automatically resolve to the same configuration hash.
     *
     * @param strategyName                 evaluated trading strategy name
     * @param symbol                       evaluated cryptocurrency symbol
     * @param timeframe                    evaluated candle timeframe code ({@code "5m"} or {@code "15m"})
     * @param initialCapital               initial account capital in USD
     * @param takerClobLatencyMs           outbound CLOB taker matching latency in milliseconds
     * @param maxTakerClobLatencyMs        upper ceiling in ms for dynamic taker scaling in {@code STATIC} mode
     * @param makerClobLatencyMs           outbound CLOB maker placement &amp; cancellation latency in milliseconds
     * @param userWsLatencyMs              additional inbound {@code /ws/user} push latency for passive fills in milliseconds
     * @param clobLatencyMode              active CLOB latency model mode
     * @param clobLatencyPreset            active heuristic latency preset
     * @param clobLatencyParams            resolved heuristic latency parameters map
     * @param makerFeeRate                 simulated maker fee rate
     * @param binanceDelayMs               simulated Binance one-way feed delay in milliseconds
     * @param krakenDelayMs                simulated Kraken one-way feed delay in milliseconds
     * @param coinbaseDelayMs              simulated Coinbase one-way feed delay in milliseconds
     * @param historicalMakerFillMode      historical untyped {@code event_code = 3} maker fill reconstruction mode
     * @param priceToBeatFallbackDelaySec  outage fallback delay in seconds for Gamma metadata {@code priceToBeat}
     * @param indicatorOverrides           active non-default indicator parameter overrides
     * @param strategyParams               complete effective strategy parameters map
     * @return 64-character lowercase hex SHA-256 digest
     */
    public static String computeConfigHash(
            String strategyName,
            String symbol,
            String timeframe,
            double initialCapital,
            long takerClobLatencyMs,
            long maxTakerClobLatencyMs,
            long makerClobLatencyMs,
            long userWsLatencyMs,
            String clobLatencyMode,
            String clobLatencyPreset,
            Map<String, Object> clobLatencyParams,
            double makerFeeRate,
            long binanceDelayMs,
            long krakenDelayMs,
            long coinbaseDelayMs,
            String historicalMakerFillMode,
            long priceToBeatFallbackDelaySec,
            Map<String, Object> indicatorOverrides,
            Map<String, Object> strategyParams) {
        Map<String, Object> normalizedStrategyParams = new TreeMap<>();
        if (strategyParams != null) {
            for (Map.Entry<String, Object> entry : strategyParams.entrySet()) {
                if (entry.getKey() != null) {
                    normalizedStrategyParams.put(entry.getKey(), normalizeValue(entry.getValue()));
                }
            }
        }
        Map<String, Object> normalizedIndicatorOverrides = new TreeMap<>();
        if (indicatorOverrides != null) {
            for (Map.Entry<String, Object> entry : indicatorOverrides.entrySet()) {
                if (entry.getKey() != null) {
                    normalizedIndicatorOverrides.put(entry.getKey(), normalizeValue(entry.getValue()));
                }
            }
        }
        String normTimeframe = (timeframe != null && !timeframe.isBlank())
                ? timeframe.trim().toLowerCase(Locale.ROOT)
                : "15m";
        String normMode = (clobLatencyMode != null && !clobLatencyMode.isBlank())
                ? clobLatencyMode.trim().toUpperCase(Locale.ROOT)
                : "STATIC";
        boolean isStaticMode = "STATIC".equals(normMode);
        long effectiveMaxTaker = (isStaticMode && maxTakerClobLatencyMs > takerClobLatencyMs)
                ? maxTakerClobLatencyMs
                : 0L;
        String normPreset = isStaticMode
                ? "NONE"
                : ((clobLatencyPreset != null && !clobLatencyPreset.isBlank())
                        ? clobLatencyPreset.trim().toUpperCase(Locale.ROOT)
                        : "EMPIRICAL");
        Map<String, Object> normalizedLatencyParams = new TreeMap<>();
        if (!isStaticMode && clobLatencyParams != null) {
            for (Map.Entry<String, Object> entry : clobLatencyParams.entrySet()) {
                if (entry.getKey() != null) {
                    normalizedLatencyParams.put(entry.getKey(), normalizeValue(entry.getValue()));
                }
            }
        }
        String normFillMode = (historicalMakerFillMode != null && !historicalMakerFillMode.isBlank())
                ? historicalMakerFillMode.trim().toUpperCase(Locale.ROOT)
                : "TRADE_CORRELATED_FIFO";

        Map<String, Object> canonicalPayload = new LinkedHashMap<>();
        canonicalPayload.put("strategyName", strategyName != null ? strategyName.trim() : "");
        canonicalPayload.put("symbol", symbol != null ? symbol.trim().toUpperCase(Locale.ROOT) : "");
        canonicalPayload.put("timeframe", normTimeframe);
        canonicalPayload.put("initialCapital", canonicalDouble(initialCapital));
        canonicalPayload.put("takerClobLatencyMs", takerClobLatencyMs);
        canonicalPayload.put("maxTakerClobLatencyMs", effectiveMaxTaker);
        canonicalPayload.put("makerClobLatencyMs", makerClobLatencyMs);
        canonicalPayload.put("userWsLatencyMs", userWsLatencyMs);
        canonicalPayload.put("clobLatencyMode", normMode);
        canonicalPayload.put("clobLatencyPreset", normPreset);
        canonicalPayload.put("clobLatencyParams", normalizedLatencyParams);
        canonicalPayload.put("makerFeeRate", canonicalDouble(makerFeeRate));
        canonicalPayload.put("binanceDelayMs", binanceDelayMs);
        canonicalPayload.put("krakenDelayMs", krakenDelayMs);
        canonicalPayload.put("coinbaseDelayMs", coinbaseDelayMs);
        canonicalPayload.put("historicalMakerFillMode", normFillMode);
        canonicalPayload.put("priceToBeatFallbackDelaySec", Math.max(0L, priceToBeatFallbackDelaySec));
        canonicalPayload.put("indicatorOverrides", normalizedIndicatorOverrides);
        canonicalPayload.put("strategyParams", normalizedStrategyParams);

        try {
            String canonicalJson = CANONICAL_HASH_MAPPER.writeValueAsString(canonicalPayload);
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] bytes = digest.digest(canonicalJson.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(bytes);
        } catch (JsonProcessingException | NoSuchAlgorithmException e) {
            throw new IllegalStateException("Failed computing configHash for " + strategyName, e);
        }
    }

    private static Object normalizeValue(Object val) {
        if (val instanceof Number num) {
            double d = num.doubleValue();
            if (Double.isFinite(d) && d == Math.rint(d) && d >= Long.MIN_VALUE && d <= Long.MAX_VALUE) {
                return (long) d;
            }
            return canonicalDouble(d);
        }
        return val;
    }

    private static double canonicalDouble(double val) {
        return val == 0.0 ? 0.0 : val;
    }
}
