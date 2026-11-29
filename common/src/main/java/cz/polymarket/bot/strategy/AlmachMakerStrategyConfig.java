package cz.polymarket.bot.strategy;

import cz.polymarket.bot.domain.Timeframe;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

/**
 * Immutable configuration bean for {@link AlmachMakerStrategy} ({@code almach++}).
 * <p>
 * Combines dynamic account-equity sizing ({@code clipEquityFraction}, {@code maxUnpairedEquityFraction})
 * bounded by {@code [baseClipShares, maxClipShares]}, strict protection against OTM knife-catching
 * ({@code minFreshUnpairedPrice}), and two-stage {@code MERGE} pairing ({@code maxPairCostSum} for normal
 * profit-lock and {@code maxScratchPairCostSum} for defensive scratch exits when a position goes underwater).
 */
@ApplicationScoped
public class AlmachMakerStrategyConfig {

    private final Timeframe timeframe;
    private final long minTauMs;
    private final long maxTauMs;
    private final long maxQuoteAgeMs;
    private final long requoteCooldownMs;
    private final int baseClipShares;
    private final int maxClipShares;
    private final int maxUnpairedSharesPerSide;
    private final int minMergeShares;
    private final double clipEquityFraction;
    private final double maxUnpairedEquityFraction;
    private final double minQuotePrice;
    private final double minFreshUnpairedPrice;
    private final double maxFreshEntryPrice;
    private final double entryEdgeMargin;
    private final double keepEdgeMargin;
    private final double inventorySkewGamma;
    private final double maxPairCostSum;
    private final double maxScratchPairCostSum;
    private final double minPairFairEdge;
    private final double minLockInZTwap;
    private final double minLockInEdge;
    private final double maxCalmSyncMoveUsd;
    private final double maxToxicSigma1sBps;
    private final double cancelShieldSpotMoveUsd;
    private final double spotLeadBeta;
    private final double sigmaFloorLockInUsd;
    private final double minSigma1sBps;
    private final double ofiLogitWeight;
    private final double syncLogitWeight;
    private final String defaultMarketId;
    private final String upToken;
    private final String downToken;

    /**
     * Constructs an {@link AlmachMakerStrategyConfig} with MicroProfile properties and fail-fast validation.
     *
     * @param timeframeCode             candle timeframe code (default {@code "15m"})
     * @param minTauMs                  minimum remaining candle time in ms for fresh unpaired entries (default {@code 10000})
     * @param maxTauMs                  maximum remaining candle time in ms to begin passive quoting (default {@code 885000})
     * @param maxQuoteAgeMs             maximum allowed orderbook quote age in ms (default {@code 5000})
     * @param requoteCooldownMs         minimum interval between pre-60s upward requotes in ms (default {@code 1000})
     * @param baseClipShares            minimum passive BUY clip floor in whole shares, {@code >= 5} (default {@code 5})
     * @param maxClipShares             maximum single passive BUY clip ceiling in whole shares (default {@code 160})
     * @param maxUnpairedSharesPerSide  hard ceiling on net unpaired inventory per side in shares (default {@code 320})
     * @param minMergeShares            minimum paired {@code min(Q_Up, Q_Down)} shares triggering {@code MERGE} (default {@code 5})
     * @param clipEquityFraction        target passive clip notional as a fraction of total account equity (default {@code 0.0065})
     * @param maxUnpairedEquityFraction maximum net unpaired directional cost as a fraction of account equity (default {@code 0.028})
     * @param minQuotePrice             strict whole-candle lower bound on any passive quote price; {@code > 0.05} (default {@code 0.06})
     * @param minFreshUnpairedPrice     minimum passive price for fresh unpaired entries to avoid OTM knife-catching (default {@code 0.45})
     * @param maxFreshEntryPrice        maximum passive price for fresh unpaired entries outside lock-in (default {@code 0.85})
     * @param entryEdgeMargin           required fair-value margin {@code P* - bid} for fresh pre-60s entry (default {@code 0.020})
     * @param keepEdgeMargin            minimum fair-value cushion {@code P* - restingBid} to retain queue priority (default {@code 0.010})
     * @param inventorySkewGamma        linear inventory skew penalty at full unpaired cap when adding to winner (default {@code 0.030})
     * @param maxPairCostSum            maximum combined cost {@code VWAP_held + p_opp} for normal profit-lock {@code MERGE} (default {@code 0.985})
     * @param maxScratchPairCostSum     maximum combined cost {@code VWAP_held + p_opp} for defensive scratch {@code MERGE} (default {@code 1.075})
     * @param minPairFairEdge           minimum fair-value margin {@code P*_opp - p_opp} on normal pairing leg (default {@code 0.005})
     * @param minLockInZTwap            minimum {@code |z_TWAP|} inside final 60s TWAP lock-in window (default {@code 0.45})
     * @param minLockInEdge             required fair-value margin inside final 60s TWAP lock-in window (default {@code 0.022})
     * @param maxCalmSyncMoveUsd        maximum 500ms CEX shock magnitude allowing fresh passive entry in USD (default {@code 16.0})
     * @param maxToxicSigma1sBps        maximum 1-second volatility in bps allowing fresh pre-60s passive entry (default {@code 3.50})
     * @param cancelShieldSpotMoveUsd   50ms adverse CEX spot move triggering immediate cancel on unpaired bids (default {@code 10.0})
     * @param spotLeadBeta              Chainlink nowcast beta on 50ms Direct-USD spot lead (default {@code 0.84})
     * @param sigmaFloorLockInUsd       oracle basis/roll-out floor inside 60s TWAP lock-in in USD (default {@code 0.55})
     * @param minSigma1sBps             calibrated 1-second volatility floor in basis points (default {@code 0.65})
     * @param ofiLogitWeight            log-odds weight on 1s 3-venue signed OFI (default {@code 0.22})
     * @param syncLogitWeight           log-odds weight on normalized 500ms CEX impulse (default {@code 0.10})
     * @param defaultMarketId           logical market identifier (default {@code "pm-btc-15m"})
     * @param upToken                   logical UP token identifier (default {@code "BTC-UP"})
     * @param downToken                 logical DOWN token identifier (default {@code "BTC-DOWN"})
     */
    @Inject
    public AlmachMakerStrategyConfig(
            @ConfigProperty(name = "polymarket.strategy.almach-maker.timeframe", defaultValue = "15m")
            String timeframeCode,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.min-tau-ms", defaultValue = "10000")
            long minTauMs,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.max-tau-ms", defaultValue = "885000")
            long maxTauMs,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.max-quote-age-ms", defaultValue = "5000")
            long maxQuoteAgeMs,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.requote-cooldown-ms", defaultValue = "1000")
            long requoteCooldownMs,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.base-clip-shares", defaultValue = "5")
            int baseClipShares,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.max-clip-shares", defaultValue = "160")
            int maxClipShares,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.max-unpaired-shares-per-side", defaultValue = "320")
            int maxUnpairedSharesPerSide,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.min-merge-shares", defaultValue = "5")
            int minMergeShares,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.clip-equity-fraction", defaultValue = "0.0065")
            double clipEquityFraction,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.max-unpaired-equity-fraction", defaultValue = "0.028")
            double maxUnpairedEquityFraction,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.min-quote-price", defaultValue = "0.06")
            double minQuotePrice,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.min-fresh-unpaired-price", defaultValue = "0.45")
            double minFreshUnpairedPrice,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.max-fresh-entry-price", defaultValue = "0.85")
            double maxFreshEntryPrice,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.entry-edge-margin", defaultValue = "0.020")
            double entryEdgeMargin,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.keep-edge-margin", defaultValue = "0.010")
            double keepEdgeMargin,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.inventory-skew-gamma", defaultValue = "0.030")
            double inventorySkewGamma,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.max-pair-cost-sum", defaultValue = "0.985")
            double maxPairCostSum,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.max-scratch-pair-cost-sum", defaultValue = "1.075")
            double maxScratchPairCostSum,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.min-pair-fair-edge", defaultValue = "0.005")
            double minPairFairEdge,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.min-lock-in-z-twap", defaultValue = "0.45")
            double minLockInZTwap,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.min-lock-in-edge", defaultValue = "0.022")
            double minLockInEdge,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.max-calm-sync-move-usd", defaultValue = "16.0")
            double maxCalmSyncMoveUsd,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.max-toxic-sigma-1s-bps", defaultValue = "3.50")
            double maxToxicSigma1sBps,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.cancel-shield-spot-move-usd", defaultValue = "10.0")
            double cancelShieldSpotMoveUsd,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.spot-lead-beta", defaultValue = "0.84")
            double spotLeadBeta,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.sigma-floor-lock-in-usd", defaultValue = "0.55")
            double sigmaFloorLockInUsd,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.min-sigma-1s-bps", defaultValue = "0.65")
            double minSigma1sBps,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.ofi-logit-weight", defaultValue = "0.22")
            double ofiLogitWeight,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.sync-logit-weight", defaultValue = "0.10")
            double syncLogitWeight,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.default-market-id", defaultValue = "pm-btc-15m")
            String defaultMarketId,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.up-token", defaultValue = "BTC-UP")
            String upToken,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.down-token", defaultValue = "BTC-DOWN")
            String downToken) {
        Timeframe tf = Timeframe.fromCode(timeframeCode);
        long candleMs = tf.getDurationSeconds() * 1_000L;
        if (minTauMs < 1_000L || maxTauMs <= minTauMs || maxTauMs >= candleMs) {
            throw new IllegalArgumentException(
                    "Invalid tau window [" + minTauMs + ", " + maxTauMs + "] for candle duration " + candleMs + " ms");
        }
        if (baseClipShares < 5 || baseClipShares > 1_000) {
            throw new IllegalArgumentException("baseClipShares must be in [5, 1000], got " + baseClipShares);
        }
        if (maxClipShares < baseClipShares || maxClipShares > 1_000) {
            throw new IllegalArgumentException(
                    "maxClipShares must be in [" + baseClipShares + ", 1000], got " + maxClipShares);
        }
        if (maxUnpairedSharesPerSide < baseClipShares) {
            throw new IllegalArgumentException("maxUnpairedSharesPerSide must be >= baseClipShares");
        }
        if (minMergeShares < 1) {
            throw new IllegalArgumentException("minMergeShares must be >= 1");
        }
        if (!Double.isFinite(clipEquityFraction) || clipEquityFraction < 0.0 || clipEquityFraction > 0.50) {
            throw new IllegalArgumentException("clipEquityFraction must be in [0.0, 0.50]");
        }
        if (!Double.isFinite(maxUnpairedEquityFraction)
                || maxUnpairedEquityFraction < 0.0
                || maxUnpairedEquityFraction > 1.00) {
            throw new IllegalArgumentException("maxUnpairedEquityFraction must be in [0.0, 1.00]");
        }
        if (!Double.isFinite(minQuotePrice) || minQuotePrice <= 0.05 || minQuotePrice >= maxFreshEntryPrice) {
            throw new IllegalArgumentException("minQuotePrice must be > 0.05 and < maxFreshEntryPrice");
        }
        if (!Double.isFinite(minFreshUnpairedPrice)
                || minFreshUnpairedPrice < minQuotePrice
                || minFreshUnpairedPrice >= maxFreshEntryPrice) {
            throw new IllegalArgumentException(
                    "minFreshUnpairedPrice must be in [minQuotePrice, maxFreshEntryPrice)");
        }
        if (!Double.isFinite(maxFreshEntryPrice) || maxFreshEntryPrice > 0.96) {
            throw new IllegalArgumentException("maxFreshEntryPrice must be <= 0.96");
        }
        if (!Double.isFinite(maxPairCostSum) || maxPairCostSum <= 0.50 || maxPairCostSum >= 1.00) {
            throw new IllegalArgumentException("maxPairCostSum must be in (0.50, 1.00)");
        }
        if (!Double.isFinite(maxScratchPairCostSum)
                || maxScratchPairCostSum < maxPairCostSum
                || maxScratchPairCostSum > 1.35) {
            throw new IllegalArgumentException("maxScratchPairCostSum must be in [maxPairCostSum, 1.35]");
        }
        if (!Double.isFinite(cancelShieldSpotMoveUsd) || cancelShieldSpotMoveUsd <= 0.0) {
            throw new IllegalArgumentException("cancelShieldSpotMoveUsd must be > 0");
        }
        if (maxQuoteAgeMs < 200L) {
            throw new IllegalArgumentException("maxQuoteAgeMs must be >= 200, got " + maxQuoteAgeMs);
        }
        if (requoteCooldownMs < 0L) {
            throw new IllegalArgumentException("requoteCooldownMs must be >= 0, got " + requoteCooldownMs);
        }
        if (!Double.isFinite(entryEdgeMargin)
                || !Double.isFinite(keepEdgeMargin)
                || !Double.isFinite(inventorySkewGamma)
                || !Double.isFinite(minPairFairEdge)
                || !Double.isFinite(minLockInZTwap)
                || !Double.isFinite(minLockInEdge)
                || !Double.isFinite(maxCalmSyncMoveUsd)
                || !Double.isFinite(maxToxicSigma1sBps)
                || !Double.isFinite(spotLeadBeta)
                || !Double.isFinite(sigmaFloorLockInUsd)
                || !Double.isFinite(minSigma1sBps)
                || !Double.isFinite(ofiLogitWeight)
                || !Double.isFinite(syncLogitWeight)) {
            throw new IllegalArgumentException("All numeric AlmachMakerStrategyConfig parameters must be finite");
        }
        if (keepEdgeMargin < 0.0 || keepEdgeMargin > entryEdgeMargin) {
            throw new IllegalArgumentException("keepEdgeMargin must be in [0.0, entryEdgeMargin]");
        }
        if (inventorySkewGamma < 0.0 || minLockInZTwap < 0.0) {
            throw new IllegalArgumentException("inventorySkewGamma and minLockInZTwap must be >= 0");
        }
        if (maxCalmSyncMoveUsd <= 0.0
                || maxToxicSigma1sBps <= 0.0
                || sigmaFloorLockInUsd <= 0.0
                || minSigma1sBps <= 0.0) {
            throw new IllegalArgumentException(
                    "maxCalmSyncMoveUsd, maxToxicSigma1sBps, sigmaFloorLockInUsd, and minSigma1sBps must be > 0");
        }

        this.timeframe = tf;
        this.minTauMs = minTauMs;
        this.maxTauMs = maxTauMs;
        this.maxQuoteAgeMs = maxQuoteAgeMs;
        this.requoteCooldownMs = requoteCooldownMs;
        this.baseClipShares = baseClipShares;
        this.maxClipShares = maxClipShares;
        this.maxUnpairedSharesPerSide = maxUnpairedSharesPerSide;
        this.minMergeShares = minMergeShares;
        this.clipEquityFraction = clipEquityFraction;
        this.maxUnpairedEquityFraction = maxUnpairedEquityFraction;
        this.minQuotePrice = minQuotePrice;
        this.minFreshUnpairedPrice = minFreshUnpairedPrice;
        this.maxFreshEntryPrice = maxFreshEntryPrice;
        this.entryEdgeMargin = entryEdgeMargin;
        this.keepEdgeMargin = keepEdgeMargin;
        this.inventorySkewGamma = inventorySkewGamma;
        this.maxPairCostSum = maxPairCostSum;
        this.maxScratchPairCostSum = maxScratchPairCostSum;
        this.minPairFairEdge = minPairFairEdge;
        this.minLockInZTwap = minLockInZTwap;
        this.minLockInEdge = minLockInEdge;
        this.maxCalmSyncMoveUsd = maxCalmSyncMoveUsd;
        this.maxToxicSigma1sBps = maxToxicSigma1sBps;
        this.cancelShieldSpotMoveUsd = cancelShieldSpotMoveUsd;
        this.spotLeadBeta = spotLeadBeta;
        this.sigmaFloorLockInUsd = sigmaFloorLockInUsd;
        this.minSigma1sBps = minSigma1sBps;
        this.ofiLogitWeight = ofiLogitWeight;
        this.syncLogitWeight = syncLogitWeight;
        this.defaultMarketId = (defaultMarketId != null && !defaultMarketId.isBlank()) ? defaultMarketId.trim() : "pm-btc-15m";
        this.upToken = (upToken != null && !upToken.isBlank()) ? upToken.trim() : "BTC-UP";
        this.downToken = (downToken != null && !downToken.isBlank()) ? downToken.trim() : "BTC-DOWN";
    }

    /** Returns the default calibrated {@code almach++} Iteration 2 configuration. */
    public static AlmachMakerStrategyConfig defaults() {
        return new AlmachMakerStrategyConfig(
                "15m",
                10_000L,
                885_000L,
                5_000L,
                1_000L,
                5,
                160,
                320,
                5,
                0.0065,
                0.028,
                0.06,
                0.45,
                0.85,
                0.020,
                0.010,
                0.030,
                0.985,
                1.075,
                0.005,
                0.45,
                0.022,
                16.0,
                3.50,
                10.0,
                0.84,
                0.55,
                0.65,
                0.22,
                0.10,
                "pm-btc-15m",
                "BTC-UP",
                "BTC-DOWN"
        );
    }

    /** Unwraps any Quarkus CDI client proxy into a direct primitive-backed instance for zero-overhead hot-path reads. */
    public static AlmachMakerStrategyConfig unwrap(AlmachMakerStrategyConfig config) {
        if (config == null) {
            throw new IllegalArgumentException("AlmachMakerStrategyConfig cannot be null");
        }
        return config.getClass() == AlmachMakerStrategyConfig.class
                ? config
                : new AlmachMakerStrategyConfig(
                config.timeframeCode(),
                config.minTauMs(),
                config.maxTauMs(),
                config.maxQuoteAgeMs(),
                config.requoteCooldownMs(),
                config.baseClipShares(),
                config.maxClipShares(),
                config.maxUnpairedSharesPerSide(),
                config.minMergeShares(),
                config.clipEquityFraction(),
                config.maxUnpairedEquityFraction(),
                config.minQuotePrice(),
                config.minFreshUnpairedPrice(),
                config.maxFreshEntryPrice(),
                config.entryEdgeMargin(),
                config.keepEdgeMargin(),
                config.inventorySkewGamma(),
                config.maxPairCostSum(),
                config.maxScratchPairCostSum(),
                config.minPairFairEdge(),
                config.minLockInZTwap(),
                config.minLockInEdge(),
                config.maxCalmSyncMoveUsd(),
                config.maxToxicSigma1sBps(),
                config.cancelShieldSpotMoveUsd(),
                config.spotLeadBeta(),
                config.sigmaFloorLockInUsd(),
                config.minSigma1sBps(),
                config.ofiLogitWeight(),
                config.syncLogitWeight(),
                config.defaultMarketId(),
                config.upToken(),
                config.downToken()
        );
    }

    /** Returns the target candle timeframe. */
    public Timeframe timeframe() { return timeframe; }
    /** Returns the target candle timeframe code (e.g. {@code "15m"}). */
    public String timeframeCode() { return timeframe.getCode(); }
    /** Returns the minimum remaining candle time in ms allowing fresh unpaired entries. */
    public long minTauMs() { return minTauMs; }
    /** Returns the maximum remaining candle time in ms to begin passive quoting. */
    public long maxTauMs() { return maxTauMs; }
    /** Returns the maximum allowed orderbook quote age in ms. */
    public long maxQuoteAgeMs() { return maxQuoteAgeMs; }
    /** Returns the minimum interval between pre-60s upward requotes in ms. */
    public long requoteCooldownMs() { return requoteCooldownMs; }
    /** Returns the minimum passive BUY clip floor in whole shares ({@code >= 5}). */
    public int baseClipShares() { return baseClipShares; }
    /** Returns the maximum single passive BUY clip ceiling in whole shares. */
    public int maxClipShares() { return maxClipShares; }
    /** Returns the hard ceiling on net unpaired inventory per side in whole shares. */
    public int maxUnpairedSharesPerSide() { return maxUnpairedSharesPerSide; }
    /** Returns the minimum paired share count triggering a mid-candle {@code MERGE}. */
    public int minMergeShares() { return minMergeShares; }
    /** Returns the target passive clip notional as a fraction of total account equity. */
    public double clipEquityFraction() { return clipEquityFraction; }
    /** Returns the maximum net unpaired directional cost as a fraction of account equity. */
    public double maxUnpairedEquityFraction() { return maxUnpairedEquityFraction; }
    /** Returns the absolute lower bound on any passive quote price ({@code > 0.05}). */
    public double minQuotePrice() { return minQuotePrice; }
    /** Returns the minimum passive price for fresh unpaired entries to prevent OTM knife-catching. */
    public double minFreshUnpairedPrice() { return minFreshUnpairedPrice; }
    /** Returns the maximum passive price for fresh unpaired entries outside lock-in. */
    public double maxFreshEntryPrice() { return maxFreshEntryPrice; }
    /** Returns the required fair-value margin {@code P* - bid} for fresh pre-60s entries. */
    public double entryEdgeMargin() { return entryEdgeMargin; }
    /** Returns the minimum fair-value cushion {@code P* - restingBid} to retain queue priority. */
    public double keepEdgeMargin() { return keepEdgeMargin; }
    /** Returns the linear inventory skew penalty applied when adding to a winning position. */
    public double inventorySkewGamma() { return inventorySkewGamma; }
    /** Returns the maximum combined cost {@code VWAP_held + p_opp} for normal profit-lock {@code MERGE}. */
    public double maxPairCostSum() { return maxPairCostSum; }
    /** Returns the maximum combined cost {@code VWAP_held + p_opp} for defensive scratch {@code MERGE}. */
    public double maxScratchPairCostSum() { return maxScratchPairCostSum; }
    /** Returns the minimum fair-value edge {@code P*_opp - p_opp} required on normal pairing legs. */
    public double minPairFairEdge() { return minPairFairEdge; }
    /** Returns the minimum {@code |z_TWAP|} required inside the final 60s TWAP lock-in window. */
    public double minLockInZTwap() { return minLockInZTwap; }
    /** Returns the required fair-value margin inside the final 60s TWAP lock-in window. */
    public double minLockInEdge() { return minLockInEdge; }
    /** Returns the maximum 500ms CEX shock magnitude in USD allowing fresh passive entries. */
    public double maxCalmSyncMoveUsd() { return maxCalmSyncMoveUsd; }
    /** Returns the maximum 1s realized volatility in bps allowing fresh pre-60s passive entries. */
    public double maxToxicSigma1sBps() { return maxToxicSigma1sBps; }
    /** Returns the 50ms adverse CEX spot move in USD triggering immediate cancel on unpaired bids. */
    public double cancelShieldSpotMoveUsd() { return cancelShieldSpotMoveUsd; }
    /** Returns the Chainlink nowcast beta applied to 50ms Direct-USD spot lead. */
    public double spotLeadBeta() { return spotLeadBeta; }
    /** Returns the oracle basis/roll-out volatility floor in USD inside the 60s TWAP lock-in window. */
    public double sigmaFloorLockInUsd() { return sigmaFloorLockInUsd; }
    /** Returns the calibrated 1-second volatility floor in basis points. */
    public double minSigma1sBps() { return minSigma1sBps; }
    /** Returns the log-odds weight applied to 1s 3-venue signed order-flow imbalance. */
    public double ofiLogitWeight() { return ofiLogitWeight; }
    /** Returns the log-odds weight applied to normalized 500ms CEX impulse. */
    public double syncLogitWeight() { return syncLogitWeight; }
    /** Returns the default logical market identifier. */
    public String defaultMarketId() { return defaultMarketId; }
    /** Returns the logical UP outcome token identifier. */
    public String upToken() { return upToken; }
    /** Returns the logical DOWN outcome token identifier. */
    public String downToken() { return downToken; }
}
