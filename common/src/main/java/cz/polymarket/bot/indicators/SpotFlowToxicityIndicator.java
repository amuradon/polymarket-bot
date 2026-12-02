package cz.polymarket.bot.indicators;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/**
 * Zero-allocation Layer-0 multi-venue CEX microstructure indicator computing cross-exchange
 * lead-lag dislocation, multi-second institutional order-flow persistence, and volume-synchronized
 * flow-toxicity surges in {@code O(1)} time per trade.
 * <p>
 * Emits three orthogonal signals shared identically across {@code LIVE}, {@code PAPER}, and {@code BACKTEST}:
 * <ol>
 *   <li><b>De-Biased Cross-Venue Lead-Lag ({@code crossVenueLeadUsd})</b>: Instantaneous USD spread between
 *       peg-adjusted Binance {@code <ASSET>USDT} and the direct-USD basket ({@code Coinbase + Kraken}),
 *       de-biased by a slow {@code 60s} structural relative-basis EMA so static fee/peg offsets cancel out
 *       while sudden {@code 0.1..3.0s} Binance breakouts register immediately.</li>
 *   <li><b>5-Second Institutional Signed OFI ({@code signedOfi5s})</b>: Continuous-time exponentially decayed
 *       3-venue net aggressor imbalance in {@code [-1.0, +1.0]} capturing sustained multi-second sweeps.</li>
 *   <li><b>Signed Flow-Toxicity Surge ({@code signedToxicSurge})</b>: Product of 1-second directional VPIN
 *       imbalance and excess USD/sec trade-intensity surge above the trailing {@code 60s} baseline,
 *       isolating one-sided liquidation cascades from quiet markets and balanced two-way volume.</li>
 * </ol>
 */
@ApplicationScoped
public class SpotFlowToxicityIndicator implements SpotFeedIndicator<SpotFlowToxicityListener> {

    /** Canonical indicator name used for metadata descriptors and {@code configHash} isolation. */
    public static final String INDICATOR_NAME = "SpotFlowToxicityIndicator";

    private static final int IDX_CB = 0;
    private static final int IDX_KR = 1;
    private static final int IDX_BN = 2;
    private static final int VENUE_COUNT = 3;
    private static final double MAX_REL_BASIS_CLAMP = 0.015;
    private static final double MAX_SURGE_MULT = 10.0;

    private final SpotFlowToxicityIndicatorConfig config;
    private final double cbDirectWeight;
    private final double krDirectWeight;
    private final double invUsdtEmaTauMs;
    private final double invMicroVwapTauMs;
    private final double invBasisEmaTauMs;
    private final double invOfi5sTauMs;
    private final double ofi5sRegularizationUsd;
    private final double invFastIntensityTauMs;
    private final double invFastIntensityTauSec;
    private final double invBaselineIntensityTauMs;
    private final double invBaselineIntensityTauSec;
    private final double vpinRegularizationUsd;
    private final double minBaselineUsdPerSec;
    private final double baselineSeedUsd;
    private final long maxVenueSilenceMs;
    private final long usdtZeroCutoffMs;
    private final long microVwapZeroCutoffMs;
    private final long ofi5sZeroCutoffMs;
    private final long fastIntensityZeroCutoffMs;
    private final long baselineIntensityZeroCutoffMs;
    private final long basisZeroCutoffMs;

    private final double[] fastPx = new double[VENUE_COUNT];
    private final double[] fastVol = new double[VENUE_COUNT];
    private final long[] venueLastTsMs = new long[VENUE_COUNT];
    private final List<SpotFlowToxicityListener> listeners = new ArrayList<>(4);

    private double usdtUsdEma = 1.0;
    private long lastUsdtTsMs = -1L;

    private double relCrossBasisEma = 0.0;
    private boolean hasCrossBasisSample = false;
    private long lastCrossBasisTsMs = -1L;

    private double ofi5sSignedEma = 0.0;
    private double ofi5sTotalEma = 0.0;
    private double fastSignedUsdEma = 0.0;
    private double fastTotalUsdEma = 0.0;
    private double baselineTotalUsdEma = 0.0;
    private long lastFlowTsMs = -1L;

    private long lastAssetTimestampMs = -1L;
    private boolean hasAssetSample = false;
    private double lastCrossVenueLeadUsd = 0.0;
    private double lastSignedOfi5s = 0.0;
    private double lastSignedToxicSurge = 0.0;

    /**
     * Constructs a {@link SpotFlowToxicityIndicator} with the injected configuration bean,
     * unwrapping any CDI proxy into primitive hot-path constants.
     *
     * @param config indicator configuration
     */
    @Inject
    public SpotFlowToxicityIndicator(SpotFlowToxicityIndicatorConfig config) {
        SpotFlowToxicityIndicatorConfig unwrapped = SpotFlowToxicityIndicatorConfig.unwrap(config);
        this.config = unwrapped;
        this.cbDirectWeight = unwrapped.coinbaseDirectWeight();
        this.krDirectWeight = unwrapped.krakenDirectWeight();
        this.invUsdtEmaTauMs = 1.0 / unwrapped.usdtEmaTauMs();
        this.invMicroVwapTauMs = 1.0 / unwrapped.microVwapTauMs();
        this.invBasisEmaTauMs = 1.0 / unwrapped.basisEmaTauMs();
        this.invOfi5sTauMs = 1.0 / unwrapped.ofi5sTauMs();
        this.ofi5sRegularizationUsd = unwrapped.ofi5sRegularizationUsd();
        this.invFastIntensityTauMs = 1.0 / unwrapped.fastIntensityTauMs();
        this.invFastIntensityTauSec = 1_000.0 / unwrapped.fastIntensityTauMs();
        this.invBaselineIntensityTauMs = 1.0 / unwrapped.baselineIntensityTauMs();
        this.invBaselineIntensityTauSec = 1_000.0 / unwrapped.baselineIntensityTauMs();
        this.vpinRegularizationUsd = unwrapped.vpinRegularizationUsd();
        this.minBaselineUsdPerSec = unwrapped.minBaselineUsdPerSec();
        this.baselineSeedUsd = unwrapped.minBaselineUsdPerSec() * (unwrapped.baselineIntensityTauMs() * 0.001);
        this.maxVenueSilenceMs = unwrapped.maxVenueSilenceMs();
        this.usdtZeroCutoffMs = Math.max(100L, (long) Math.ceil(12.0 * unwrapped.usdtEmaTauMs()));
        this.microVwapZeroCutoffMs = Math.max(25L, (long) Math.ceil(12.0 * unwrapped.microVwapTauMs()));
        this.ofi5sZeroCutoffMs = Math.max(100L, (long) Math.ceil(12.0 * unwrapped.ofi5sTauMs()));
        this.fastIntensityZeroCutoffMs = Math.max(100L, (long) Math.ceil(12.0 * unwrapped.fastIntensityTauMs()));
        this.baselineIntensityZeroCutoffMs = Math.max(1_000L, (long) Math.ceil(12.0 * unwrapped.baselineIntensityTauMs()));
        this.basisZeroCutoffMs = Math.max(1_000L, (long) Math.ceil(12.0 * unwrapped.basisEmaTauMs()));
        reset();
    }

    @Override
    public String getName() {
        return INDICATOR_NAME;
    }

    @Override
    public Class<SpotFlowToxicityListener> getListenerType() {
        return SpotFlowToxicityListener.class;
    }

    @Override
    public Map<String, Object> getConfigurationParameters() {
        return config.toParameterMap();
    }

    /** Returns the immutable configuration governing this indicator. */
    public SpotFlowToxicityIndicatorConfig getConfig() {
        return config;
    }

    @Override
    public void addListener(SpotFlowToxicityListener listener) {
        if (listener == null) {
            throw new IllegalArgumentException("listener cannot be null");
        }
        if (!listeners.contains(listener)) {
            listeners.add(listener);
        }
    }

    @Override
    public void removeListener(SpotFlowToxicityListener listener) {
        if (listener != null) {
            listeners.remove(listener);
        }
    }

    @Override
    public void clearListeners() {
        listeners.clear();
    }

    @Override
    public boolean hasListeners() {
        return !listeners.isEmpty();
    }

    @Override
    public void notifyListeners(long timestampMs, String symbol) {
        if (listeners.isEmpty() || !hasAssetSample) {
            return;
        }
        for (int i = 0, n = listeners.size(); i < n; i++) {
            listeners.get(i).onSpotFlowToxicity(
                    timestampMs,
                    symbol,
                    lastCrossVenueLeadUsd,
                    lastSignedOfi5s,
                    lastSignedToxicSurge);
        }
    }

    @Override
    public void reset() {
        Arrays.fill(fastPx, Double.NaN);
        Arrays.fill(fastVol, 0.0);
        Arrays.fill(venueLastTsMs, -1L);
        usdtUsdEma = 1.0;
        lastUsdtTsMs = -1L;
        relCrossBasisEma = 0.0;
        hasCrossBasisSample = false;
        lastCrossBasisTsMs = -1L;
        ofi5sSignedEma = 0.0;
        ofi5sTotalEma = 0.0;
        fastSignedUsdEma = 0.0;
        fastTotalUsdEma = 0.0;
        baselineTotalUsdEma = 0.0;
        lastFlowTsMs = -1L;
        lastAssetTimestampMs = -1L;
        hasAssetSample = false;
        lastCrossVenueLeadUsd = 0.0;
        lastSignedOfi5s = 0.0;
        lastSignedToxicSurge = 0.0;
    }

    @Override
    public void ingestUsdtUsdTrade(long timestampMs, double usdtUsdPrice) {
        if (!Double.isFinite(usdtUsdPrice) || usdtUsdPrice <= 0.0 || timestampMs <= 0L) {
            return;
        }
        long effTs = lastUsdtTsMs > 0L ? Math.max(timestampMs, lastUsdtTsMs) : timestampMs;
        if (lastUsdtTsMs < 0L) {
            usdtUsdEma = usdtUsdPrice;
        } else {
            long dt = effTs - lastUsdtTsMs;
            double alpha = dt >= usdtZeroCutoffMs ? 1.0 : (1.0 - Math.exp(-dt * invUsdtEmaTauMs));
            usdtUsdEma += alpha * (usdtUsdPrice - usdtUsdEma);
        }
        lastUsdtTsMs = effTs;
    }

    @Override
    public void ingestCoinbaseUsdTrade(long timestampMs, double usdPrice, double quantity, boolean isTakerBuy) {
        updateVenue(IDX_CB, timestampMs, usdPrice, quantity, isTakerBuy);
    }

    @Override
    public void ingestKrakenUsdTrade(long timestampMs, double usdPrice, double quantity, boolean isTakerBuy) {
        updateVenue(IDX_KR, timestampMs, usdPrice, quantity, isTakerBuy);
    }

    @Override
    public void ingestBinanceUsdtTrade(long timestampMs, double usdtPrice, double quantity, boolean isTakerBuy) {
        if (!Double.isFinite(usdtPrice) || usdtPrice <= 0.0) {
            return;
        }
        updateVenue(IDX_BN, timestampMs, usdtPrice * usdtUsdEma, quantity, isTakerBuy);
    }

    private void updateVenue(int vIdx, long timestampMs, double priceUsd, double quantity, boolean isTakerBuy) {
        if (!Double.isFinite(priceUsd) || priceUsd <= 0.0
                || !Double.isFinite(quantity) || quantity <= 0.0
                || timestampMs <= 0L) {
            return;
        }

        long effTs = lastAssetTimestampMs > 0L ? Math.max(timestampMs, lastAssetTimestampMs) : timestampMs;
        lastAssetTimestampMs = effTs;
        hasAssetSample = true;

        long prevVenueTs = venueLastTsMs[vIdx];
        if (prevVenueTs < 0L) {
            fastPx[vIdx] = priceUsd;
            fastVol[vIdx] = quantity;
        } else {
            long dtVenue = effTs - prevVenueTs;
            double dFast = dtVenue >= microVwapZeroCutoffMs ? 0.0 : Math.exp(-dtVenue * invMicroVwapTauMs);
            double prevVol = fastVol[vIdx] * dFast;
            double newVol = prevVol + quantity;
            fastVol[vIdx] = newVol;
            fastPx[vIdx] = newVol > 1e-12
                    ? (fastPx[vIdx] * prevVol + priceUsd * quantity) / newVol
                    : priceUsd;
        }
        venueLastTsMs[vIdx] = effTs;

        // 1. Update 5s signed OFI and 1s-vs-60s volume-synchronized flow-toxicity surge
        double notionalUsd = quantity * priceUsd;
        double signedUsd = isTakerBuy ? notionalUsd : -notionalUsd;
        if (lastFlowTsMs < 0L) {
            ofi5sSignedEma = signedUsd;
            ofi5sTotalEma = notionalUsd;
            fastSignedUsdEma = signedUsd;
            fastTotalUsdEma = notionalUsd;
            baselineTotalUsdEma = baselineSeedUsd + notionalUsd;
        } else {
            long dtFlow = effTs - lastFlowTsMs;
            double dOfi5 = dtFlow >= ofi5sZeroCutoffMs ? 0.0 : Math.exp(-dtFlow * invOfi5sTauMs);
            ofi5sSignedEma = ofi5sSignedEma * dOfi5 + signedUsd;
            ofi5sTotalEma = ofi5sTotalEma * dOfi5 + notionalUsd;

            double dFast1 = dtFlow >= fastIntensityZeroCutoffMs ? 0.0 : Math.exp(-dtFlow * invFastIntensityTauMs);
            fastSignedUsdEma = fastSignedUsdEma * dFast1 + signedUsd;
            fastTotalUsdEma = fastTotalUsdEma * dFast1 + notionalUsd;

            if (dtFlow >= baselineIntensityZeroCutoffMs) {
                baselineTotalUsdEma = baselineSeedUsd + notionalUsd;
            } else {
                baselineTotalUsdEma = baselineTotalUsdEma * Math.exp(-dtFlow * invBaselineIntensityTauMs) + notionalUsd;
            }
        }
        lastFlowTsMs = effTs;

        this.lastSignedOfi5s = Math.clamp(
                ofi5sSignedEma / Math.max(1.0, ofi5sTotalEma + ofi5sRegularizationUsd),
                -1.0,
                1.0);

        double signedVpin1s = Math.clamp(
                fastSignedUsdEma / Math.max(1.0, fastTotalUsdEma + vpinRegularizationUsd),
                -1.0,
                1.0);
        double fastRateUsdPerSec = fastTotalUsdEma * invFastIntensityTauSec;
        double baseRateUsdPerSec = Math.max(minBaselineUsdPerSec, baselineTotalUsdEma * invBaselineIntensityTauSec);
        double excessSurge = Math.clamp((fastRateUsdPerSec / baseRateUsdPerSec) - 1.0, 0.0, MAX_SURGE_MULT);
        this.lastSignedToxicSurge = signedVpin1s * excessSurge;

        // 2. Update de-biased Cross-Venue Lead-Lag (Binance USD vs Direct-USD Coinbase/Kraken basket)
        double directWSum = 0.0;
        double directPxSum = 0.0;
        if (venueLastTsMs[IDX_CB] >= 0L && (effTs - venueLastTsMs[IDX_CB]) <= maxVenueSilenceMs) {
            directWSum += cbDirectWeight;
            directPxSum += cbDirectWeight * fastPx[IDX_CB];
        }
        if (venueLastTsMs[IDX_KR] >= 0L && (effTs - venueLastTsMs[IDX_KR]) <= maxVenueSilenceMs) {
            directWSum += krDirectWeight;
            directPxSum += krDirectWeight * fastPx[IDX_KR];
        }
        boolean bnFresh = venueLastTsMs[IDX_BN] >= 0L && (effTs - venueLastTsMs[IDX_BN]) <= maxVenueSilenceMs;
        if (directWSum > 1e-6 && bnFresh) {
            double directUsd = directPxSum / directWSum;
            double bnUsd = fastPx[IDX_BN];
            double rawRelBasis = Math.clamp((bnUsd - directUsd) / directUsd, -MAX_REL_BASIS_CLAMP, MAX_REL_BASIS_CLAMP);
            if (!hasCrossBasisSample) {
                relCrossBasisEma = rawRelBasis;
                hasCrossBasisSample = true;
            } else {
                long dtBasis = Math.max(0L, effTs - lastCrossBasisTsMs);
                double alphaBasis = dtBasis >= basisZeroCutoffMs ? 1.0 : (1.0 - Math.exp(-dtBasis * invBasisEmaTauMs));
                relCrossBasisEma += alphaBasis * (rawRelBasis - relCrossBasisEma);
            }
            lastCrossBasisTsMs = effTs;
            this.lastCrossVenueLeadUsd = bnUsd - directUsd * (1.0 + relCrossBasisEma);
        } else {
            this.lastCrossVenueLeadUsd = 0.0;
        }
    }

    /** Returns the latest de-biased cross-venue lead-lag dislocation in USD ({@code P_BinanceUsd - P_DirectUsd_Adj}). */
    public double getLastCrossVenueLeadUsd() {
        return lastCrossVenueLeadUsd;
    }

    /** Returns the latest 5-second 3-venue signed OFI in {@code [-1.0, +1.0]}. */
    public double getLastSignedOfi5s() {
        return lastSignedOfi5s;
    }

    /** Returns the latest signed flow-toxicity surge in {@code [-10.0, +10.0]}. */
    public double getLastSignedToxicSurge() {
        return lastSignedToxicSurge;
    }

    @Override
    public long getLastAssetTimestampMs() {
        return lastAssetTimestampMs;
    }
}
