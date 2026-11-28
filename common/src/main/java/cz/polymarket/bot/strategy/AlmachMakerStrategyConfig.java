package cz.polymarket.bot.strategy;

import cz.polymarket.bot.domain.Timeframe;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

/**
 * Immutable configuration bean for {@link AlmachMakerStrategy} ({@code almach++}).
 * <p>
 * Defaults use conservative sizing ({@code baseClipShares = 5}, {@code maxUnpairedSharesPerSide = 15},
 * {@code minMergeShares = 5}) suitable for initial {@code PAPER} and small-clip {@code LIVE} validation,
 * while exposing full parameterization for scaling up via UI/REST or backtest sweeps.
 */
@ApplicationScoped
public class AlmachMakerStrategyConfig {

    private final Timeframe timeframe;
    private final long minTauMs;
    private final long maxTauMs;
    private final long maxQuoteAgeMs;
    private final long requoteCooldownMs;
    private final int baseClipShares;
    private final int maxUnpairedSharesPerSide;
    private final int minMergeShares;
    private final double minQuotePrice;
    private final double maxFreshEntryPrice;
    private final double entryEdgeMargin;
    private final double inventorySkewGamma;
    private final double maxPairCostSum;
    private final double minPairFairEdge;
    private final double minEntryZScore;
    private final double minLockInZTwap;
    private final double minLockInEdge;
    private final double maxCalmSyncMoveUsd;
    private final double cancelShieldSpotMoveUsd;
    private final double cancelShieldMinEdge;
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
     * @param timeframeCode            candle timeframe code (default {@code "15m"})
     * @param minTauMs                 minimum remaining candle time in ms before cancelling resting quotes (default {@code 15000})
     * @param maxTauMs                 maximum remaining candle time in ms to begin passive quoting (default {@code 870000})
     * @param maxQuoteAgeMs            maximum allowed orderbook quote age in ms (default {@code 5000})
     * @param requoteCooldownMs        minimum interval between upward requotes in ms (default {@code 1500})
     * @param baseClipShares           passive BUY clip size in whole shares, {@code >= 5} (default {@code 5})
     * @param maxUnpairedSharesPerSide maximum net unpaired inventory per side in shares (default {@code 15})
     * @param minMergeShares           minimum paired {@code min(Q_Up, Q_Down)} shares triggering {@code MERGE} (default {@code 5})
     * @param minQuotePrice            strict lower bound on passive quote price; {@code > 0.05} bans lottery traps (default {@code 0.06})
     * @param maxFreshEntryPrice       maximum passive price for fresh unpaired entries outside deep lock-in (default {@code 0.85})
     * @param entryEdgeMargin          required fair-value margin {@code P* - bid} for fresh pre-60s entry (default {@code 0.075})
     * @param inventorySkewGamma       linear inventory skew penalty when adding to held side (default {@code 0.035})
     * @param maxPairCostSum           maximum combined cost {@code VWAP_held + p_opp} for {@code MERGE} lock (default {@code 0.985})
     * @param minPairFairEdge          minimum conservative fair-value edge {@code P*_opp - p_opp} on pairing leg (default {@code 0.015})
     * @param minEntryZScore           minimum directional z-score required for fresh unpaired entry outside lock-in (default {@code 0.95})
     * @param minLockInZTwap           minimum {@code |z_TWAP|} inside final 60s TWAP lock-in window (default {@code 0.90})
     * @param minLockInEdge            minimum fair-value edge inside final 60s TWAP lock-in window (default {@code 0.045})
     * @param maxCalmSyncMoveUsd       maximum 500ms CEX impulse magnitude for fresh passive entry in USD (default {@code 12.0})
     * @param cancelShieldSpotMoveUsd  50ms adverse CEX spot move triggering immediate cancel in USD (default {@code 10.0})
     * @param cancelShieldMinEdge      minimum remaining fair-value cushion above resting bid before cancel (default {@code 0.005})
     * @param spotLeadBeta             Chainlink nowcast beta on 50ms Direct-USD spot lead (default {@code 0.84})
     * @param sigmaFloorLockInUsd      oracle basis/roll-out floor inside 60s TWAP lock-in in USD (default {@code 0.55})
     * @param minSigma1sBps            minimum 1-second volatility floor in basis points (default {@code 0.32})
     * @param ofiLogitWeight           log-odds weight on 1s 3-venue signed OFI (default {@code 0.25})
     * @param syncLogitWeight          log-odds weight on normalized 500ms CEX impulse (default {@code 0.12})
     * @param defaultMarketId          logical market identifier (default {@code "pm-btc-15m"})
     * @param upToken                  logical UP token identifier (default {@code "BTC-UP"})
     * @param downToken                logical DOWN token identifier (default {@code "BTC-DOWN"})
     */
    @Inject
    public AlmachMakerStrategyConfig(
            @ConfigProperty(name = "polymarket.strategy.almach-maker.timeframe", defaultValue = "15m")
            String timeframeCode,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.min-tau-ms", defaultValue = "15000")
            long minTauMs,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.max-tau-ms", defaultValue = "870000")
            long maxTauMs,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.max-quote-age-ms", defaultValue = "5000")
            long maxQuoteAgeMs,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.requote-cooldown-ms", defaultValue = "1500")
            long requoteCooldownMs,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.base-clip-shares", defaultValue = "5")
            int baseClipShares,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.max-unpaired-shares-per-side", defaultValue = "15")
            int maxUnpairedSharesPerSide,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.min-merge-shares", defaultValue = "5")
            int minMergeShares,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.min-quote-price", defaultValue = "0.06")
            double minQuotePrice,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.max-fresh-entry-price", defaultValue = "0.85")
            double maxFreshEntryPrice,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.entry-edge-margin", defaultValue = "0.075")
            double entryEdgeMargin,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.inventory-skew-gamma", defaultValue = "0.035")
            double inventorySkewGamma,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.max-pair-cost-sum", defaultValue = "0.985")
            double maxPairCostSum,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.min-pair-fair-edge", defaultValue = "0.015")
            double minPairFairEdge,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.min-entry-z-score", defaultValue = "0.95")
            double minEntryZScore,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.min-lock-in-z-twap", defaultValue = "0.90")
            double minLockInZTwap,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.min-lock-in-edge", defaultValue = "0.045")
            double minLockInEdge,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.max-calm-sync-move-usd", defaultValue = "12.0")
            double maxCalmSyncMoveUsd,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.cancel-shield-spot-move-usd", defaultValue = "10.0")
            double cancelShieldSpotMoveUsd,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.cancel-shield-min-edge", defaultValue = "0.005")
            double cancelShieldMinEdge,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.spot-lead-beta", defaultValue = "0.84")
            double spotLeadBeta,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.sigma-floor-lock-in-usd", defaultValue = "0.55")
            double sigmaFloorLockInUsd,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.min-sigma-1s-bps", defaultValue = "0.32")
            double minSigma1sBps,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.ofi-logit-weight", defaultValue = "0.25")
            double ofiLogitWeight,
            @ConfigProperty(name = "polymarket.strategy.almach-maker.sync-logit-weight", defaultValue = "0.12")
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
        if (baseClipShares < 5 || baseClipShares > 500) {
            throw new IllegalArgumentException("baseClipShares must be in [5, 500], got " + baseClipShares);
        }
        if (maxUnpairedSharesPerSide < baseClipShares) {
            throw new IllegalArgumentException("maxUnpairedSharesPerSide must be >= baseClipShares");
        }
        if (minMergeShares < 1) {
            throw new IllegalArgumentException("minMergeShares must be >= 1");
        }
        if (!Double.isFinite(minQuotePrice) || minQuotePrice <= 0.05 || minQuotePrice >= maxFreshEntryPrice) {
            throw new IllegalArgumentException("minQuotePrice must be > 0.05 and < maxFreshEntryPrice");
        }
        if (!Double.isFinite(maxFreshEntryPrice) || maxFreshEntryPrice > 0.96) {
            throw new IllegalArgumentException("maxFreshEntryPrice must be <= 0.96");
        }
        if (!Double.isFinite(maxPairCostSum) || maxPairCostSum <= 0.50 || maxPairCostSum >= 1.00) {
            throw new IllegalArgumentException("maxPairCostSum must be in (0.50, 1.00)");
        }
        if (!Double.isFinite(cancelShieldSpotMoveUsd) || cancelShieldSpotMoveUsd <= 0.0) {
            throw new IllegalArgumentException("cancelShieldSpotMoveUsd must be > 0");
        }

        this.timeframe = tf;
        this.minTauMs = minTauMs;
        this.maxTauMs = maxTauMs;
        this.maxQuoteAgeMs = Math.max(200L, maxQuoteAgeMs);
        this.requoteCooldownMs = Math.max(0L, requoteCooldownMs);
        this.baseClipShares = baseClipShares;
        this.maxUnpairedSharesPerSide = maxUnpairedSharesPerSide;
        this.minMergeShares = minMergeShares;
        this.minQuotePrice = minQuotePrice;
        this.maxFreshEntryPrice = maxFreshEntryPrice;
        this.entryEdgeMargin = entryEdgeMargin;
        this.inventorySkewGamma = Math.max(0.0, inventorySkewGamma);
        this.maxPairCostSum = maxPairCostSum;
        this.minPairFairEdge = minPairFairEdge;
        this.minEntryZScore = Math.max(0.0, minEntryZScore);
        this.minLockInZTwap = Math.max(0.0, minLockInZTwap);
        this.minLockInEdge = minLockInEdge;
        this.maxCalmSyncMoveUsd = Math.max(0.5, maxCalmSyncMoveUsd);
        this.cancelShieldSpotMoveUsd = cancelShieldSpotMoveUsd;
        this.cancelShieldMinEdge = cancelShieldMinEdge;
        this.spotLeadBeta = spotLeadBeta;
        this.sigmaFloorLockInUsd = Math.max(0.1, sigmaFloorLockInUsd);
        this.minSigma1sBps = Math.max(0.05, minSigma1sBps);
        this.ofiLogitWeight = ofiLogitWeight;
        this.syncLogitWeight = syncLogitWeight;
        this.defaultMarketId = (defaultMarketId != null && !defaultMarketId.isBlank()) ? defaultMarketId.trim() : "pm-btc-15m";
        this.upToken = (upToken != null && !upToken.isBlank()) ? upToken.trim() : "BTC-UP";
        this.downToken = (downToken != null && !downToken.isBlank()) ? downToken.trim() : "BTC-DOWN";
    }

    /** Returns the default conservative {@code almach++} configuration ({@code 5 sh} clip). */
    public static AlmachMakerStrategyConfig defaults() {
        return new AlmachMakerStrategyConfig(
                "15m",
                15_000L,
                870_000L,
                5_000L,
                1_500L,
                5,
                15,
                5,
                0.06,
                0.85,
                0.075,
                0.035,
                0.985,
                0.015,
                0.95,
                0.90,
                0.045,
                12.0,
                10.0,
                0.005,
                0.84,
                0.55,
                0.32,
                0.25,
                0.12,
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
                config.maxUnpairedSharesPerSide(),
                config.minMergeShares(),
                config.minQuotePrice(),
                config.maxFreshEntryPrice(),
                config.entryEdgeMargin(),
                config.inventorySkewGamma(),
                config.maxPairCostSum(),
                config.minPairFairEdge(),
                config.minEntryZScore(),
                config.minLockInZTwap(),
                config.minLockInEdge(),
                config.maxCalmSyncMoveUsd(),
                config.cancelShieldSpotMoveUsd(),
                config.cancelShieldMinEdge(),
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

    public Timeframe timeframe() { return timeframe; }
    public String timeframeCode() { return timeframe.getCode(); }
    public long minTauMs() { return minTauMs; }
    public long maxTauMs() { return maxTauMs; }
    public long maxQuoteAgeMs() { return maxQuoteAgeMs; }
    public long requoteCooldownMs() { return requoteCooldownMs; }
    public int baseClipShares() { return baseClipShares; }
    public int maxUnpairedSharesPerSide() { return maxUnpairedSharesPerSide; }
    public int minMergeShares() { return minMergeShares; }
    public double minQuotePrice() { return minQuotePrice; }
    public double maxFreshEntryPrice() { return maxFreshEntryPrice; }
    public double entryEdgeMargin() { return entryEdgeMargin; }
    public double inventorySkewGamma() { return inventorySkewGamma; }
    public double maxPairCostSum() { return maxPairCostSum; }
    public double minPairFairEdge() { return minPairFairEdge; }
    public double minEntryZScore() { return minEntryZScore; }
    public double minLockInZTwap() { return minLockInZTwap; }
    public double minLockInEdge() { return minLockInEdge; }
    public double maxCalmSyncMoveUsd() { return maxCalmSyncMoveUsd; }
    public double cancelShieldSpotMoveUsd() { return cancelShieldSpotMoveUsd; }
    public double cancelShieldMinEdge() { return cancelShieldMinEdge; }
    public double spotLeadBeta() { return spotLeadBeta; }
    public double sigmaFloorLockInUsd() { return sigmaFloorLockInUsd; }
    public double minSigma1sBps() { return minSigma1sBps; }
    public double ofiLogitWeight() { return ofiLogitWeight; }
    public double syncLogitWeight() { return syncLogitWeight; }
    public String defaultMarketId() { return defaultMarketId; }
    public String upToken() { return upToken; }
    public String downToken() { return downToken; }
}
