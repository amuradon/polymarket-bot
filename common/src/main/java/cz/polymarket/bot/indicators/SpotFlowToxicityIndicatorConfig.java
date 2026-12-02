package cz.polymarket.bot.indicators;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Immutable configuration bean for {@link SpotFlowToxicityIndicator}.
 * <p>
 * Encapsulates direct-USD venue weights, micro-VWAP and slow cross-venue structural basis decay constants,
 * 5-second multi-venue institutional OFI decay/regularization, and 1s-vs-60s volume-synchronized
 * flow-toxicity surge parameters.
 */
@ApplicationScoped
public class SpotFlowToxicityIndicatorConfig {

    private final double coinbaseDirectWeight;
    private final double krakenDirectWeight;
    private final double usdtEmaTauMs;
    private final double microVwapTauMs;
    private final double basisEmaTauMs;
    private final double ofi5sTauMs;
    private final double ofi5sRegularizationUsd;
    private final double fastIntensityTauMs;
    private final double baselineIntensityTauMs;
    private final double vpinRegularizationUsd;
    private final double minBaselineUsdPerSec;
    private final long maxVenueSilenceMs;
    private final Map<String, Object> parameterMap;

    /**
     * Constructs a {@link SpotFlowToxicityIndicatorConfig} with MicroProfile properties and fail-fast validation.
     *
     * @param coinbaseDirectWeight   direct-USD weight for Coinbase Spot (default {@code 0.70})
     * @param krakenDirectWeight     direct-USD weight for Kraken Spot (default {@code 0.30})
     * @param usdtEmaTauMs           Kraken {@code USDT/USD} peg EMA time constant in ms (default {@code 5000.0})
     * @param microVwapTauMs         per-venue fast micro-VWAP decay time constant in ms (default {@code 50.0})
     * @param basisEmaTauMs          structural Binance-vs-DirectUSD relative basis EMA time constant in ms (default {@code 60000.0})
     * @param ofi5sTauMs             5-second 3-venue signed OFI decay time constant in ms (default {@code 5000.0})
     * @param ofi5sRegularizationUsd USD notional denominator prior for 5-second signed OFI (default {@code 25000.0})
     * @param fastIntensityTauMs     fast aggressor volume &amp; VPIN window time constant in ms (default {@code 1000.0})
     * @param baselineIntensityTauMs baseline USD/sec intensity window time constant in ms (default {@code 60000.0})
     * @param vpinRegularizationUsd  USD notional denominator prior for 1-second signed VPIN (default {@code 8000.0})
     * @param minBaselineUsdPerSec   minimum baseline USD/sec floor preventing low-volume surge division spikes (default {@code 25000.0})
     * @param maxVenueSilenceMs      maximum silence in ms before a venue is excluded from cross-venue lead-lag (default {@code 5000})
     */
    @Inject
    public SpotFlowToxicityIndicatorConfig(
            @ConfigProperty(name = "polymarket.indicator.spot-flow-toxicity.coinbase-direct-weight", defaultValue = "0.70")
            double coinbaseDirectWeight,
            @ConfigProperty(name = "polymarket.indicator.spot-flow-toxicity.kraken-direct-weight", defaultValue = "0.30")
            double krakenDirectWeight,
            @ConfigProperty(name = "polymarket.indicator.spot-flow-toxicity.usdt-ema-tau-ms", defaultValue = "5000.0")
            double usdtEmaTauMs,
            @ConfigProperty(name = "polymarket.indicator.spot-flow-toxicity.micro-vwap-tau-ms", defaultValue = "50.0")
            double microVwapTauMs,
            @ConfigProperty(name = "polymarket.indicator.spot-flow-toxicity.basis-ema-tau-ms", defaultValue = "60000.0")
            double basisEmaTauMs,
            @ConfigProperty(name = "polymarket.indicator.spot-flow-toxicity.ofi-5s-tau-ms", defaultValue = "5000.0")
            double ofi5sTauMs,
            @ConfigProperty(name = "polymarket.indicator.spot-flow-toxicity.ofi-5s-regularization-usd", defaultValue = "25000.0")
            double ofi5sRegularizationUsd,
            @ConfigProperty(name = "polymarket.indicator.spot-flow-toxicity.fast-intensity-tau-ms", defaultValue = "1000.0")
            double fastIntensityTauMs,
            @ConfigProperty(name = "polymarket.indicator.spot-flow-toxicity.baseline-intensity-tau-ms", defaultValue = "60000.0")
            double baselineIntensityTauMs,
            @ConfigProperty(name = "polymarket.indicator.spot-flow-toxicity.vpin-regularization-usd", defaultValue = "8000.0")
            double vpinRegularizationUsd,
            @ConfigProperty(name = "polymarket.indicator.spot-flow-toxicity.min-baseline-usd-per-sec", defaultValue = "25000.0")
            double minBaselineUsdPerSec,
            @ConfigProperty(name = "polymarket.indicator.spot-flow-toxicity.max-venue-silence-ms", defaultValue = "5000")
            long maxVenueSilenceMs) {
        if (!Double.isFinite(coinbaseDirectWeight) || coinbaseDirectWeight <= 0.0
                || !Double.isFinite(krakenDirectWeight) || krakenDirectWeight <= 0.0) {
            throw new IllegalArgumentException("Direct-USD weights must be finite and positive");
        }
        if (!Double.isFinite(usdtEmaTauMs) || usdtEmaTauMs <= 0.0
                || !Double.isFinite(microVwapTauMs) || microVwapTauMs <= 0.0
                || !Double.isFinite(basisEmaTauMs) || basisEmaTauMs <= 0.0
                || !Double.isFinite(ofi5sTauMs) || ofi5sTauMs <= 0.0
                || !Double.isFinite(fastIntensityTauMs) || fastIntensityTauMs <= 0.0
                || !Double.isFinite(baselineIntensityTauMs) || baselineIntensityTauMs <= fastIntensityTauMs) {
            throw new IllegalArgumentException(
                    "Time constants must be finite and positive, with baselineIntensityTauMs > fastIntensityTauMs");
        }
        if (!Double.isFinite(ofi5sRegularizationUsd) || ofi5sRegularizationUsd < 0.0
                || !Double.isFinite(vpinRegularizationUsd) || vpinRegularizationUsd < 0.0
                || !Double.isFinite(minBaselineUsdPerSec) || minBaselineUsdPerSec <= 0.0) {
            throw new IllegalArgumentException(
                    "Regularization priors must be >= 0 and minBaselineUsdPerSec must be > 0");
        }
        if (maxVenueSilenceMs <= 0L) {
            throw new IllegalArgumentException("maxVenueSilenceMs must be positive");
        }

        this.coinbaseDirectWeight = coinbaseDirectWeight;
        this.krakenDirectWeight = krakenDirectWeight;
        this.usdtEmaTauMs = usdtEmaTauMs;
        this.microVwapTauMs = microVwapTauMs;
        this.basisEmaTauMs = basisEmaTauMs;
        this.ofi5sTauMs = ofi5sTauMs;
        this.ofi5sRegularizationUsd = ofi5sRegularizationUsd;
        this.fastIntensityTauMs = fastIntensityTauMs;
        this.baselineIntensityTauMs = baselineIntensityTauMs;
        this.vpinRegularizationUsd = vpinRegularizationUsd;
        this.minBaselineUsdPerSec = minBaselineUsdPerSec;
        this.maxVenueSilenceMs = maxVenueSilenceMs;

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("basisEmaTauMs", basisEmaTauMs);
        params.put("baselineIntensityTauMs", baselineIntensityTauMs);
        params.put("coinbaseDirectWeight", coinbaseDirectWeight);
        params.put("fastIntensityTauMs", fastIntensityTauMs);
        params.put("krakenDirectWeight", krakenDirectWeight);
        params.put("maxVenueSilenceMs", maxVenueSilenceMs);
        params.put("microVwapTauMs", microVwapTauMs);
        params.put("minBaselineUsdPerSec", minBaselineUsdPerSec);
        params.put("ofi5sRegularizationUsd", ofi5sRegularizationUsd);
        params.put("ofi5sTauMs", ofi5sTauMs);
        params.put("usdtEmaTauMs", usdtEmaTauMs);
        params.put("vpinRegularizationUsd", vpinRegularizationUsd);
        this.parameterMap = Collections.unmodifiableMap(params);
    }

    /** Returns the default calibrated configuration for {@link SpotFlowToxicityIndicator}. */
    public static SpotFlowToxicityIndicatorConfig defaults() {
        return new SpotFlowToxicityIndicatorConfig(
                0.70,
                0.30,
                5_000.0,
                50.0,
                60_000.0,
                5_000.0,
                25_000.0,
                1_000.0,
                60_000.0,
                8_000.0,
                25_000.0,
                5_000L
        );
    }

    /** Unwraps any CDI client proxy into a direct immutable value instance for zero-overhead hot-path access. */
    public static SpotFlowToxicityIndicatorConfig unwrap(SpotFlowToxicityIndicatorConfig config) {
        if (config == null) {
            throw new IllegalArgumentException("config cannot be null");
        }
        return config.getClass() == SpotFlowToxicityIndicatorConfig.class
                ? config
                : new SpotFlowToxicityIndicatorConfig(
                        config.coinbaseDirectWeight(),
                        config.krakenDirectWeight(),
                        config.usdtEmaTauMs(),
                        config.microVwapTauMs(),
                        config.basisEmaTauMs(),
                        config.ofi5sTauMs(),
                        config.ofi5sRegularizationUsd(),
                        config.fastIntensityTauMs(),
                        config.baselineIntensityTauMs(),
                        config.vpinRegularizationUsd(),
                        config.minBaselineUsdPerSec(),
                        config.maxVenueSilenceMs());
    }

    /** Direct-USD weight for Coinbase Spot. */
    public double coinbaseDirectWeight() { return coinbaseDirectWeight; }
    /** Direct-USD weight for Kraken Spot. */
    public double krakenDirectWeight() { return krakenDirectWeight; }
    /** Time constant in ms for Kraken {@code USDT/USD} peg EMA. */
    public double usdtEmaTauMs() { return usdtEmaTauMs; }
    /** Time constant in ms for per-venue micro-VWAP. */
    public double microVwapTauMs() { return microVwapTauMs; }
    /** Time constant in ms for structural Binance-vs-DirectUSD relative basis EMA. */
    public double basisEmaTauMs() { return basisEmaTauMs; }
    /** Time constant in ms for 5-second 3-venue signed OFI. */
    public double ofi5sTauMs() { return ofi5sTauMs; }
    /** USD notional denominator prior for 5-second signed OFI. */
    public double ofi5sRegularizationUsd() { return ofi5sRegularizationUsd; }
    /** Time constant in ms for fast 1-second volume &amp; VPIN window. */
    public double fastIntensityTauMs() { return fastIntensityTauMs; }
    /** Time constant in ms for baseline 60-second USD/sec intensity window. */
    public double baselineIntensityTauMs() { return baselineIntensityTauMs; }
    /** USD notional denominator prior for 1-second signed VPIN. */
    public double vpinRegularizationUsd() { return vpinRegularizationUsd; }
    /** Minimum baseline USD/sec floor preventing low-volume surge division spikes. */
    public double minBaselineUsdPerSec() { return minBaselineUsdPerSec; }
    /** Maximum venue silence in ms before excluding a venue from cross-venue lead-lag. */
    public long maxVenueSilenceMs() { return maxVenueSilenceMs; }

    /** Returns an immutable, lexicographically ordered map of all indicator parameters. */
    public Map<String, Object> toParameterMap() {
        return parameterMap;
    }
}
