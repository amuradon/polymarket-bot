package cz.polymarket.bot.indicators;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/**
 * Derived second-layer indicator ({@code Indicator-over-Indicator}) computing continuous cross-candle
 * 1-second realized spot volatility, rolling multi-minute High/Low excursion, and two-way whipsaw range
 * directly on top of {@link FastSpotMicroIndicator}.
 * <p>
 * Key properties:
 * <ul>
 *   <li><b>Zero Duplicate Exchange Normalization</b>: Consumes {@code fastDirectUsd} emitted by
 *       {@link FastSpotMicroIndicator} via {@link FastSpotMicroListener}, avoiding redundant {@code USDT/USD}
 *       peg tracking and micro-VWAP blending.</li>
 *   <li><b>Demand-Driven Upstream Activation</b>: Subscribes itself to {@link FastSpotMicroIndicator}
 *       only while at least one {@link SpotVolatilityIndicatorListener} is registered, incurring zero hot-path
 *       cost when inactive.</li>
 *   <li><b>Cross-Candle Continuity</b>: Maintains a circular array of sub-buckets (default {@code 6 x 30s = 180s})
 *       warmed before the first candle and never wiped on candle rollover, eliminating start-of-candle
 *       volatility and whipsaw blindness.</li>
 * </ul>
 */
@ApplicationScoped
public class SpotVolatilityIndicator implements Indicator<SpotVolatilityIndicatorListener>, FastSpotMicroListener {

    /** Canonical indicator name used for cache directories and metadata descriptors. */
    public static final String INDICATOR_NAME = "SpotVolatilityIndicator";

    private static final double FOUR_LN_2 = 2.772588722239781;

    private final SpotVolatilityIndicatorConfig config;
    private final FastSpotMicroIndicator upstreamIndicator;
    private final long returnBucketMs;
    private final double returnBucketSec;
    private final double invFastTauSec;
    private final double invSlowTauSec;
    private final double singleStepAlphaFast;
    private final double singleStepAlphaSlow;
    private final double returnClamp;
    private final double fastBlendWeight;
    private final double slowBlendWeight;
    private final long rollingBucketWidthMs;
    private final int slotCount;
    private final double parkinsonDriftDiscount;
    private final double parkinsonBlendWeight;
    private final double ewmaParkinsonComplement;
    private final double minSigma1sRatio;
    private final double initVar1s;

    private final long[] slotBucketId;
    private final long[] slotFirstTsMs;
    private final double[] slotOpenUsd;
    private final double[] slotHighUsd;
    private final double[] slotLowUsd;

    private final List<SpotVolatilityIndicatorListener> listeners = new ArrayList<>(4);

    private long lastUpdateTsMs = -1L;
    private long lastReturnBucket = -1L;
    private double prevBucketSpotUsd = Double.NaN;
    private double var1sFast;
    private double var1sSlow;

    private double cachedWindowRangeUsd = 0.0;
    private double cachedWindowOpenUsd = Double.NaN;
    private double cachedVPark = 0.0;

    private double lastSigma1sUsd = Double.NaN;
    private double lastRollingRangeUsd = 0.0;
    private double lastRollingWhipsawUsd = 0.0;

    /**
     * Constructs a {@link SpotVolatilityIndicator} over the supplied upstream {@link FastSpotMicroIndicator}
     * using {@link SpotVolatilityIndicatorConfig#defaults()}.
     *
     * @param upstreamIndicator upstream direct-USD microstructure indicator
     */
    public SpotVolatilityIndicator(FastSpotMicroIndicator upstreamIndicator) {
        this(SpotVolatilityIndicatorConfig.defaults(), upstreamIndicator);
    }

    /**
     * Constructs a {@link SpotVolatilityIndicator} with the injected configuration and upstream
     * {@link FastSpotMicroIndicator} bean.
     *
     * @param config            volatility indicator configuration
     * @param upstreamIndicator upstream direct-USD microstructure indicator
     */
    @Inject
    public SpotVolatilityIndicator(
            SpotVolatilityIndicatorConfig config,
            FastSpotMicroIndicator upstreamIndicator) {
        if (upstreamIndicator == null) {
            throw new IllegalArgumentException("upstreamIndicator cannot be null");
        }
        SpotVolatilityIndicatorConfig unwrapped = SpotVolatilityIndicatorConfig.unwrap(config);
        this.config = unwrapped;
        this.upstreamIndicator = upstreamIndicator;
        this.returnBucketMs = unwrapped.returnBucketMs();
        this.returnBucketSec = unwrapped.returnBucketMs() * 0.001;
        this.invFastTauSec = 1.0 / unwrapped.fastTauSec();
        this.invSlowTauSec = 1.0 / unwrapped.slowTauSec();
        this.singleStepAlphaFast = 1.0 - Math.exp(-this.returnBucketSec * this.invFastTauSec);
        this.singleStepAlphaSlow = 1.0 - Math.exp(-this.returnBucketSec * this.invSlowTauSec);
        this.returnClamp = unwrapped.returnClamp();
        this.fastBlendWeight = unwrapped.fastBlendWeight();
        this.slowBlendWeight = 1.0 - unwrapped.fastBlendWeight();
        this.rollingBucketWidthMs = unwrapped.rollingBucketWidthMs();
        this.slotCount = unwrapped.rollingBucketCount();
        this.parkinsonDriftDiscount = unwrapped.parkinsonDriftDiscount();
        this.parkinsonBlendWeight = unwrapped.parkinsonBlendWeight();
        this.ewmaParkinsonComplement = 1.0 - unwrapped.parkinsonBlendWeight();
        this.minSigma1sRatio = unwrapped.minSigma1sBps() * 1e-4;
        this.initVar1s = this.minSigma1sRatio * this.minSigma1sRatio;

        this.slotBucketId = new long[this.slotCount];
        this.slotFirstTsMs = new long[this.slotCount];
        this.slotOpenUsd = new double[this.slotCount];
        this.slotHighUsd = new double[this.slotCount];
        this.slotLowUsd = new double[this.slotCount];
        reset();
    }

    @Override
    public String getName() {
        return INDICATOR_NAME;
    }

    @Override
    public Class<SpotVolatilityIndicatorListener> getListenerType() {
        return SpotVolatilityIndicatorListener.class;
    }

    @Override
    public Map<String, Object> getConfigurationParameters() {
        return config.toParameterMap();
    }

    /** Returns the immutable configuration governing this indicator. */
    public SpotVolatilityIndicatorConfig getConfig() {
        return config;
    }

    /** Returns the upstream {@link FastSpotMicroIndicator} feeding this derived indicator. */
    public FastSpotMicroIndicator getUpstreamIndicator() {
        return upstreamIndicator;
    }

    @Override
    public void addListener(SpotVolatilityIndicatorListener listener) {
        if (listener == null) {
            throw new IllegalArgumentException("listener cannot be null");
        }
        if (!listeners.contains(listener)) {
            listeners.add(listener);
        }
        upstreamIndicator.addListener(this);
    }

    @Override
    public void removeListener(SpotVolatilityIndicatorListener listener) {
        if (listener != null) {
            listeners.remove(listener);
            if (listeners.isEmpty()) {
                upstreamIndicator.removeListener(this);
            }
        }
    }

    @Override
    public void clearListeners() {
        listeners.clear();
        upstreamIndicator.removeListener(this);
    }

    @Override
    public boolean hasListeners() {
        return !listeners.isEmpty();
    }

    @Override
    public void notifyListeners(long timestampMs, String symbol) {
        if (listeners.isEmpty() || Double.isNaN(lastSigma1sUsd) || lastSigma1sUsd <= 0.0) {
            return;
        }
        for (int i = 0, n = listeners.size(); i < n; i++) {
            listeners.get(i).onSpotVolatility(
                    timestampMs,
                    symbol,
                    lastSigma1sUsd,
                    lastRollingRangeUsd,
                    lastRollingWhipsawUsd);
        }
    }

    @Override
    public void reset() {
        lastUpdateTsMs = -1L;
        lastReturnBucket = -1L;
        prevBucketSpotUsd = Double.NaN;
        var1sFast = initVar1s;
        var1sSlow = initVar1s;
        Arrays.fill(slotBucketId, -1L);
        Arrays.fill(slotFirstTsMs, 0L);
        Arrays.fill(slotOpenUsd, 0.0);
        Arrays.fill(slotHighUsd, 0.0);
        Arrays.fill(slotLowUsd, 0.0);
        cachedWindowRangeUsd = 0.0;
        cachedWindowOpenUsd = Double.NaN;
        cachedVPark = 0.0;
        lastSigma1sUsd = Double.NaN;
        lastRollingRangeUsd = 0.0;
        lastRollingWhipsawUsd = 0.0;
    }

    @Override
    public void onFastSpotMicro(
            long timestampMs,
            String symbol,
            double fastDirectUsd,
            double signedOfi1s,
            double syncMove500Usd) {
        if (!Double.isFinite(fastDirectUsd) || fastDirectUsd <= 0.0 || timestampMs <= 0L) {
            return;
        }
        long effTs = lastUpdateTsMs > 0L ? Math.max(timestampMs, lastUpdateTsMs) : timestampMs;
        lastUpdateTsMs = effTs;

        // 1. Two-horizon squared-return EWMA over returnBucketMs (default 2s)
        long retBucket = effTs / returnBucketMs;
        boolean retAdvanced = retBucket > lastReturnBucket;
        if (retAdvanced) {
            if (!Double.isNaN(prevBucketSpotUsd) && prevBucketSpotUsd > 0.0 && lastReturnBucket >= 0L) {
                long stepBuckets = retBucket - lastReturnBucket;
                double dtSec = stepBuckets * returnBucketSec;
                double r = Math.clamp((fastDirectUsd - prevBucketSpotUsd) / prevBucketSpotUsd, -returnClamp, returnClamp);
                double v1s = (r * r) / dtSec;
                double aFast = stepBuckets == 1L ? singleStepAlphaFast : (1.0 - Math.exp(-dtSec * invFastTauSec));
                double aSlow = stepBuckets == 1L ? singleStepAlphaSlow : (1.0 - Math.exp(-dtSec * invSlowTauSec));
                var1sFast += aFast * (v1s - var1sFast);
                var1sSlow += aSlow * (v1s - var1sSlow);
            }
            prevBucketSpotUsd = fastDirectUsd;
            lastReturnBucket = retBucket;
        }

        // 2. Continuous cross-candle rolling High/Low/Open sub-buckets (default 6 x 30s = 180s)
        long winBucket = effTs / rollingBucketWidthMs;
        int idx = (int) (winBucket % slotCount);
        boolean slotRotated = slotBucketId[idx] != winBucket;
        boolean extremaExpanded = false;
        if (slotRotated) {
            slotBucketId[idx] = winBucket;
            slotFirstTsMs[idx] = effTs;
            slotOpenUsd[idx] = fastDirectUsd;
            slotHighUsd[idx] = fastDirectUsd;
            slotLowUsd[idx] = fastDirectUsd;
        } else {
            if (fastDirectUsd > slotHighUsd[idx]) {
                slotHighUsd[idx] = fastDirectUsd;
                extremaExpanded = true;
            }
            if (fastDirectUsd < slotLowUsd[idx]) {
                slotLowUsd[idx] = fastDirectUsd;
                extremaExpanded = true;
            }
        }

        if (slotRotated || extremaExpanded || retAdvanced || Double.isNaN(cachedWindowOpenUsd)) {
            recomputeRollingWindowAndParkinson(effTs, winBucket, fastDirectUsd);
        }

        double vBlend = fastBlendWeight * var1sFast + slowBlendWeight * var1sSlow;
        double vEff = Math.max(vBlend, ewmaParkinsonComplement * vBlend + parkinsonBlendWeight * cachedVPark);
        double sigRatio = Math.max(minSigma1sRatio, Math.sqrt(Math.max(0.0, vEff)));

        this.lastSigma1sUsd = fastDirectUsd * sigRatio;
        this.lastRollingRangeUsd = cachedWindowRangeUsd;
        this.lastRollingWhipsawUsd = !Double.isNaN(cachedWindowOpenUsd)
                ? Math.max(0.0, cachedWindowRangeUsd - Math.abs(fastDirectUsd - cachedWindowOpenUsd))
                : 0.0;

        notifyListeners(effTs, symbol);
    }

    private void recomputeRollingWindowAndParkinson(long effTs, long currentWinBucket, double currentSpotUsd) {
        double winHigh = 0.0;
        double winLow = Double.MAX_VALUE;
        long oldestBucket = Long.MAX_VALUE;
        long oldestFirstTsMs = effTs;
        double winOpenUsd = currentSpotUsd;

        for (int s = 0; s < slotCount; s++) {
            long sb = slotBucketId[s];
            if (sb < 0L || (currentWinBucket - sb) >= slotCount) {
                continue;
            }
            if (slotHighUsd[s] > winHigh) {
                winHigh = slotHighUsd[s];
            }
            if (slotLowUsd[s] < winLow) {
                winLow = slotLowUsd[s];
            }
            if (sb < oldestBucket) {
                oldestBucket = sb;
                oldestFirstTsMs = slotFirstTsMs[s];
                winOpenUsd = slotOpenUsd[s];
            }
        }

        if (winHigh > winLow && winLow < Double.MAX_VALUE && winLow > 0.0) {
            cachedWindowRangeUsd = winHigh - winLow;
            cachedWindowOpenUsd = winOpenUsd;
            double spanSec = Math.max(30.0, (effTs - oldestFirstTsMs) * 0.001);
            double rawHl = Math.log(winHigh / winLow);
            double netDrift = winOpenUsd > 0.0 ? Math.abs(Math.log(currentSpotUsd / winOpenUsd)) : 0.0;
            double adjHl = Math.max(0.0, rawHl - parkinsonDriftDiscount * netDrift);
            cachedVPark = (adjHl * adjHl) / (FOUR_LN_2 * spanSec);
        } else {
            cachedWindowRangeUsd = 0.0;
            cachedWindowOpenUsd = currentSpotUsd;
            cachedVPark = 0.0;
        }
    }

    /** Returns the latest 1-second realized volatility in USD, or {@link Double#NaN} before the first sample. */
    public double getLastSigma1sUsd() {
        return lastSigma1sUsd;
    }

    /** Returns the latest continuous rolling window {@code high - low} range in USD. */
    public double getLastRollingRangeUsd() {
        return lastRollingRangeUsd;
    }

    /** Returns the latest two-way rolling window whipsaw excursion in USD. */
    public double getLastRollingWhipsawUsd() {
        return lastRollingWhipsawUsd;
    }

    /** Returns the effective timestamp of the last processed microstructure update in ms UTC, or {@code -1}. */
    public long getLastUpdateTsMs() {
        return lastUpdateTsMs;
    }
}
