package cz.polymarket.bot.indicators;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Immutable configuration bean for {@link SpotVolatilityIndicator}.
 * <p>
 * Governs the two-horizon 1-second return EWMA, return outlier clamping, continuous cross-candle
 * rolling High/Low window buckets, and drift-adjusted Parkinson volatility blending.
 */
@ApplicationScoped
public class SpotVolatilityIndicatorConfig {

    private final long returnBucketMs;
    private final double fastTauSec;
    private final double slowTauSec;
    private final double returnClamp;
    private final double fastBlendWeight;
    private final long rollingBucketWidthMs;
    private final int rollingBucketCount;
    private final double parkinsonDriftDiscount;
    private final double parkinsonBlendWeight;
    private final double minSigma1sBps;
    private final Map<String, Object> parameterMap;

    /**
     * Constructs an immutable {@link SpotVolatilityIndicatorConfig} with MicroProfile properties and validation.
     *
     * @param returnBucketMs         sampling bucket width for squared-return EWMA in ms (default {@code 2000})
     * @param fastTauSec             fast EWMA decay time constant in seconds (default {@code 30.0})
     * @param slowTauSec             slow EWMA decay time constant in seconds (default {@code 240.0})
     * @param returnClamp            per-bucket relative return outlier clamp (default {@code 0.0045})
     * @param fastBlendWeight        weight on fast EWMA variance vs. slow EWMA variance in {@code [0, 1]} (default {@code 0.55})
     * @param rollingBucketWidthMs   width of each circular rolling High/Low sub-bucket in ms (default {@code 30000})
     * @param rollingBucketCount     number of circular sub-buckets forming the rolling window (default {@code 6}, i.e. {@code 180s})
     * @param parkinsonDriftDiscount fraction of net directional drift subtracted from High/Low log range in {@code [0, 1]} (default {@code 0.80})
     * @param parkinsonBlendWeight   weight on drift-adjusted Parkinson variance floor in {@code [0, 1]} (default {@code 0.45})
     * @param minSigma1sBps          minimum baseline 1-second volatility floor in basis points (default {@code 0.28})
     */
    @Inject
    public SpotVolatilityIndicatorConfig(
            @ConfigProperty(name = "polymarket.indicator.spot-volatility.return-bucket-ms", defaultValue = "2000")
            long returnBucketMs,
            @ConfigProperty(name = "polymarket.indicator.spot-volatility.fast-tau-sec", defaultValue = "30.0")
            double fastTauSec,
            @ConfigProperty(name = "polymarket.indicator.spot-volatility.slow-tau-sec", defaultValue = "240.0")
            double slowTauSec,
            @ConfigProperty(name = "polymarket.indicator.spot-volatility.return-clamp", defaultValue = "0.0045")
            double returnClamp,
            @ConfigProperty(name = "polymarket.indicator.spot-volatility.fast-blend-weight", defaultValue = "0.55")
            double fastBlendWeight,
            @ConfigProperty(name = "polymarket.indicator.spot-volatility.rolling-bucket-width-ms", defaultValue = "30000")
            long rollingBucketWidthMs,
            @ConfigProperty(name = "polymarket.indicator.spot-volatility.rolling-bucket-count", defaultValue = "6")
            int rollingBucketCount,
            @ConfigProperty(name = "polymarket.indicator.spot-volatility.parkinson-drift-discount", defaultValue = "0.80")
            double parkinsonDriftDiscount,
            @ConfigProperty(name = "polymarket.indicator.spot-volatility.parkinson-blend-weight", defaultValue = "0.45")
            double parkinsonBlendWeight,
            @ConfigProperty(name = "polymarket.indicator.spot-volatility.min-sigma-1s-bps", defaultValue = "0.28")
            double minSigma1sBps) {
        if (returnBucketMs < 250L) {
            throw new IllegalArgumentException("returnBucketMs must be >= 250, got " + returnBucketMs);
        }
        if (!Double.isFinite(fastTauSec) || fastTauSec <= 0.0
                || !Double.isFinite(slowTauSec) || slowTauSec < fastTauSec) {
            throw new IllegalArgumentException("Invalid EWMA tau constants: fast=" + fastTauSec + ", slow=" + slowTauSec);
        }
        if (!Double.isFinite(returnClamp) || returnClamp <= 0.0 || returnClamp > 0.25) {
            throw new IllegalArgumentException("returnClamp must be in (0.0, 0.25]");
        }
        if (!Double.isFinite(fastBlendWeight) || fastBlendWeight < 0.0 || fastBlendWeight > 1.0) {
            throw new IllegalArgumentException("fastBlendWeight must be in [0.0, 1.0]");
        }
        if (rollingBucketWidthMs < 1_000L) {
            throw new IllegalArgumentException("rollingBucketWidthMs must be >= 1000, got " + rollingBucketWidthMs);
        }
        if (rollingBucketCount < 2 || rollingBucketCount > 64) {
            throw new IllegalArgumentException("rollingBucketCount must be in [2, 64], got " + rollingBucketCount);
        }
        if (!Double.isFinite(parkinsonDriftDiscount) || parkinsonDriftDiscount < 0.0 || parkinsonDriftDiscount > 1.0) {
            throw new IllegalArgumentException("parkinsonDriftDiscount must be in [0.0, 1.0]");
        }
        if (!Double.isFinite(parkinsonBlendWeight) || parkinsonBlendWeight < 0.0 || parkinsonBlendWeight > 1.0) {
            throw new IllegalArgumentException("parkinsonBlendWeight must be in [0.0, 1.0]");
        }
        if (!Double.isFinite(minSigma1sBps) || minSigma1sBps <= 0.0) {
            throw new IllegalArgumentException("minSigma1sBps must be finite and positive");
        }

        this.returnBucketMs = returnBucketMs;
        this.fastTauSec = fastTauSec;
        this.slowTauSec = slowTauSec;
        this.returnClamp = returnClamp;
        this.fastBlendWeight = fastBlendWeight;
        this.rollingBucketWidthMs = rollingBucketWidthMs;
        this.rollingBucketCount = rollingBucketCount;
        this.parkinsonDriftDiscount = parkinsonDriftDiscount;
        this.parkinsonBlendWeight = parkinsonBlendWeight;
        this.minSigma1sBps = minSigma1sBps;

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("fastBlendWeight", fastBlendWeight);
        params.put("fastTauSec", fastTauSec);
        params.put("minSigma1sBps", minSigma1sBps);
        params.put("parkinsonBlendWeight", parkinsonBlendWeight);
        params.put("parkinsonDriftDiscount", parkinsonDriftDiscount);
        params.put("returnBucketMs", returnBucketMs);
        params.put("returnClamp", returnClamp);
        params.put("rollingBucketCount", rollingBucketCount);
        params.put("rollingBucketWidthMs", rollingBucketWidthMs);
        params.put("slowTauSec", slowTauSec);
        this.parameterMap = Collections.unmodifiableMap(params);
    }

    /**
     * Returns the default calibrated configuration ({@code 2s} return EWMA + {@code 6 x 30s = 180s} rolling window).
     *
     * @return default {@link SpotVolatilityIndicatorConfig}
     */
    public static SpotVolatilityIndicatorConfig defaults() {
        return new SpotVolatilityIndicatorConfig(
                2_000L,
                30.0,
                240.0,
                0.0045,
                0.55,
                30_000L,
                6,
                0.80,
                0.45,
                0.28
        );
    }

    /**
     * Unwraps any Quarkus CDI client proxy into a direct primitive-backed instance for zero-overhead hot-path reads.
     *
     * @param config configuration bean to unwrap
     * @return direct {@link SpotVolatilityIndicatorConfig} instance
     */
    public static SpotVolatilityIndicatorConfig unwrap(SpotVolatilityIndicatorConfig config) {
        if (config == null) {
            throw new IllegalArgumentException("SpotVolatilityIndicatorConfig cannot be null");
        }
        return config.getClass() == SpotVolatilityIndicatorConfig.class
                ? config
                : new SpotVolatilityIndicatorConfig(
                        config.returnBucketMs(),
                        config.fastTauSec(),
                        config.slowTauSec(),
                        config.returnClamp(),
                        config.fastBlendWeight(),
                        config.rollingBucketWidthMs(),
                        config.rollingBucketCount(),
                        config.parkinsonDriftDiscount(),
                        config.parkinsonBlendWeight(),
                        config.minSigma1sBps());
    }

    /** Returns sampling bucket width for squared-return EWMA in ms. */
    public long returnBucketMs() { return returnBucketMs; }
    /** Returns fast EWMA decay time constant in seconds. */
    public double fastTauSec() { return fastTauSec; }
    /** Returns slow EWMA decay time constant in seconds. */
    public double slowTauSec() { return slowTauSec; }
    /** Returns per-bucket relative return outlier clamp. */
    public double returnClamp() { return returnClamp; }
    /** Returns weight on fast EWMA variance vs. slow EWMA variance. */
    public double fastBlendWeight() { return fastBlendWeight; }
    /** Returns width of each circular rolling High/Low sub-bucket in ms. */
    public long rollingBucketWidthMs() { return rollingBucketWidthMs; }
    /** Returns number of circular sub-buckets forming the rolling window. */
    public int rollingBucketCount() { return rollingBucketCount; }
    /** Returns fraction of net directional drift subtracted from High/Low log range. */
    public double parkinsonDriftDiscount() { return parkinsonDriftDiscount; }
    /** Returns weight on drift-adjusted Parkinson variance floor. */
    public double parkinsonBlendWeight() { return parkinsonBlendWeight; }
    /** Returns minimum baseline 1-second volatility floor in basis points. */
    public double minSigma1sBps() { return minSigma1sBps; }
    /** Returns deterministic ordered map of configuration parameters. */
    public Map<String, Object> toParameterMap() { return parameterMap; }
}
