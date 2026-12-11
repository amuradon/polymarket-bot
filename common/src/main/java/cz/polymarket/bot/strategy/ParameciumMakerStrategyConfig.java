package cz.polymarket.bot.strategy;

import cz.polymarket.bot.domain.Timeframe;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

/**
 * Immutable configuration bean for {@link ParameciumMakerStrategy}.
 * <p>
 * Models a two-sided {@code BUY}-only {@code GTC_POST_ONLY} binary market maker with a 1-cent order ladder,
 * peer-only Polymarket L2 mid &amp; orderbook-imbalance ({@code OBI_300}) fair-value anchoring, 60-second Chainlink
 * TWAP Gaussian pricing with Dual-Trigger defensive cancellation (market-anchored + instant CEX shock delta),
 * real-time de-biased {@code Binance Spot aggTrades} lead, Gamma-adaptive {@code best_bid} anchoring and fair-value
 * edge cushion, optional fast-spot impulse BBO improvement, stranded-quote protection, asymmetric inventory price skew,
 * queue-preserving hysteresis, and a hard net directional inventory imbalance ceiling
 * ({@code |Q_Up - Q_Down| <= maxNetImbalanceShares}).
 */
@ApplicationScoped
public class ParameciumMakerStrategyConfig {

    private static final int MIN_CLOB_SHARES = 5;
    private static final int MAX_LADDER_LEVELS = 4;

    private final Timeframe timeframe;
    private final long minTauMs;
    private final long maxTauMs;
    private final long maxQuoteAgeMs;
    private final long requoteCooldownMs;
    private final double minQuotePrice;
    private final double maxQuotePrice;
    private final double baseEdgeMargin;
    private final double keepEdgeMargin;
    private final double gammaEdgeMargin;
    private final double bboGammaOffsetCents;
    private final double impulseStepSigmaMult;
    private final double overweightEdgeSkew;
    private final double underweightEdgeSkew;
    private final double inventoryBboSkewCents;
    private final int maxBidOffsetCents;
    private final int lotShares;
    private final int ladderLevels;
    private final int ladderStepCents;
    private final int maxNetImbalanceShares;
    private final double minSigma1sBps;
    private final double twapEffectiveLagSec;
    private final double sigmaFloorTwapUsd;
    private final double binanceQuoteLeadWeight;
    private final double binanceCancelLeadWeight;
    private final double toxicFlowEdgeSkew;
    private final double marketMidWeight;
    private final double maxOverMidMargin;
    private final double obiMicropriceScale;
    private final boolean cancelStrandedAbovePeerBid;
    private final String defaultMarketId;
    private final String upToken;
    private final String downToken;

    /**
     * Constructs a {@link ParameciumMakerStrategyConfig} with MicroProfile properties and fail-fast validation.
     *
     * @param timeframeCode           candle timeframe code (default {@code "5m"})
     * @param minTauMs                minimum remaining candle time in ms before cancelling resting quotes (default {@code 5000})
     * @param maxTauMs                maximum remaining candle time in ms to begin quoting after target lock (default {@code 298000})
     * @param maxQuoteAgeMs           maximum acceptable CLOB quote age in ms (default {@code 5000})
     * @param requoteCooldownMs       minimum interval between upward ladder repricings per side in ms (default {@code 200})
     * @param minQuotePrice           minimum passive quote price in {@code [0.01, 0.90]} (default {@code 0.01})
     * @param maxQuotePrice           maximum passive quote price in {@code (minQuotePrice, 0.99]} (default {@code 0.99})
     * @param baseEdgeMargin          wing/baseline fair-value cushion {@code P_fair - bid} when binary Gamma is zero (default {@code 0.012})
     * @param keepEdgeMargin          wing/baseline fair-value cushion {@code P_fair - restingBid} to retain queue priority (default {@code 0.004})
     * @param gammaEdgeMargin         additional fair-value cushion added at peak ATM binary Gamma {@code 4*p*(1-p) = 1} (default {@code 0.030})
     * @param bboGammaOffsetCents     passive depth offset below {@code bestBid} in cents at peak ATM binary Gamma (default {@code 1.0})
     * @param impulseStepSigmaMult    2-second favorable fast-spot move in multiples of {@code sigma_1s} allowing {@code +1c} BBO step-up, {@code 0.0} = disabled (default {@code 2.5})
     * @param overweightEdgeSkew      extra fair-value margin added at full overweight net imbalance {@code u = +1.0} in ATM, tapering with binary Gamma down to {@code 0.15x} in deep wings (default {@code 0.075})
     * @param underweightEdgeSkew     fair-value margin reduction applied at full underweight net imbalance {@code u = -1.0} in deep wings, weighted by {@code (1 - gamma)} so ATM edge is never slashed (default {@code 0.030})
     * @param inventoryBboSkewCents   linear {@code bestBid} offset shift in cents at full net imbalance {@code |u| = 1.0}, clamped so passive offset is never negative (default {@code 0.0})
     * @param maxBidOffsetCents       maximum allowed distance below current {@code bestBid} in cents (default {@code 6})
     * @param lotShares               order size per ladder level in whole shares, {@code >= 5} (default {@code 25})
     * @param ladderLevels            number of resting ladder rungs per side in {@code [1, 4]} (default {@code 4})
     * @param ladderStepCents         price spacing between consecutive ladder rungs in cents (default {@code 1})
     * @param maxNetImbalanceShares   hard cap on net directional exposure {@code |Q_Up - Q_Down|} in shares (default {@code 100})
     * @param minSigma1sBps           floor on 1-second spot volatility in basis points (default {@code 0.28})
     * @param twapEffectiveLagSec     effective variance lag subtracted from remaining candle seconds {@code tau} for {@code tau >= 60s}, analytically continuous at {@code 40.0} (default {@code 40.0})
     * @param sigmaFloorTwapUsd       residual basis/oracle uncertainty floor inside final 60s TWAP window in USD (default {@code 0.75})
     * @param binanceQuoteLeadWeight       weight in {@code [0.0, 1.0]} applied to de-biased Binance Spot {@code crossVenueLeadUsd} for symmetric fair-value quoting (default {@code 0.65})
     * @param binanceCancelLeadWeight      weight in {@code [0.0, 1.5]} applied to adverse de-biased Binance Spot {@code crossVenueLeadUsd} for worst-of defensive cancellation (default {@code 1.00})
     * @param toxicFlowEdgeSkew            extra fair-value margin demanded per unit of adverse 1s-vs-60s {@code signedToxicSurge} in {@code [0.0, 0.20]} (default {@code 0.0})
     * @param marketMidWeight              downward-only shrinkage weight in {@code [0.0, 1.0]} pulling {@code P_gauss} toward lower peer-only Polymarket L2 fair value (never pulls upward above {@code P_gauss}, default {@code 0.25})
     * @param maxOverMidMargin             hard upper cap in {@code [0.005, 1.0]} on how far effective fair value may exceed peer-only Polymarket L2 fair value (default {@code 0.060})
     * @param obiMicropriceScale           probability microprice tilt in {@code [0.0, 0.10]} applied per unit of 3-cent decayed peer L2 orderbook imbalance ({@code 0.0} = disabled, default {@code 0.050})
     * @param cancelStrandedAbovePeerBid   whether to immediately cancel resting quotes stranded above {@code peerBestBid} after peer evacuation (default {@code false})
     * @param defaultMarketId              logical fallback market identifier (default {@code "pm-updown"})
     * @param upToken                 logical UP outcome token identifier (default {@code "UP"})
     * @param downToken               logical DOWN outcome token identifier (default {@code "DOWN"})
     */
    @Inject
    public ParameciumMakerStrategyConfig(
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.timeframe", defaultValue = "5m")
            String timeframeCode,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.min-tau-ms", defaultValue = "5000")
            long minTauMs,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.max-tau-ms", defaultValue = "298000")
            long maxTauMs,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.max-quote-age-ms", defaultValue = "5000")
            long maxQuoteAgeMs,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.requote-cooldown-ms", defaultValue = "200")
            long requoteCooldownMs,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.min-quote-price", defaultValue = "0.01")
            double minQuotePrice,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.max-quote-price", defaultValue = "0.99")
            double maxQuotePrice,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.base-edge-margin", defaultValue = "0.012")
            double baseEdgeMargin,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.keep-edge-margin", defaultValue = "0.004")
            double keepEdgeMargin,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.gamma-edge-margin", defaultValue = "0.030")
            double gammaEdgeMargin,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.bbo-gamma-offset-cents", defaultValue = "1.0")
            double bboGammaOffsetCents,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.impulse-step-sigma-mult", defaultValue = "2.5")
            double impulseStepSigmaMult,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.overweight-edge-skew", defaultValue = "0.075")
            double overweightEdgeSkew,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.underweight-edge-skew", defaultValue = "0.030")
            double underweightEdgeSkew,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.inventory-bbo-skew-cents", defaultValue = "0.0")
            double inventoryBboSkewCents,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.max-bid-offset-cents", defaultValue = "6")
            int maxBidOffsetCents,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.lot-shares", defaultValue = "25")
            int lotShares,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.ladder-levels", defaultValue = "4")
            int ladderLevels,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.ladder-step-cents", defaultValue = "1")
            int ladderStepCents,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.max-net-imbalance-shares", defaultValue = "100")
            int maxNetImbalanceShares,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.min-sigma-1s-bps", defaultValue = "0.28")
            double minSigma1sBps,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.twap-effective-lag-sec", defaultValue = "40.0")
            double twapEffectiveLagSec,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.sigma-floor-twap-usd", defaultValue = "0.75")
            double sigmaFloorTwapUsd,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.binance-quote-lead-weight", defaultValue = "0.65")
            double binanceQuoteLeadWeight,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.binance-cancel-lead-weight", defaultValue = "1.00")
            double binanceCancelLeadWeight,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.toxic-flow-edge-skew", defaultValue = "0.0")
            double toxicFlowEdgeSkew,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.market-mid-weight", defaultValue = "0.25")
            double marketMidWeight,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.max-over-mid-margin", defaultValue = "0.060")
            double maxOverMidMargin,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.obi-microprice-scale", defaultValue = "0.050")
            double obiMicropriceScale,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.cancel-stranded-above-peer-bid", defaultValue = "false")
            boolean cancelStrandedAbovePeerBid,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.default-market-id", defaultValue = "pm-updown")
            String defaultMarketId,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.up-token", defaultValue = "UP")
            String upToken,
            @ConfigProperty(name = "polymarket.strategy.paramecium-maker.down-token", defaultValue = "DOWN")
            String downToken) {
        Timeframe tf = Timeframe.fromCode(timeframeCode);
        long candleDurationMs = tf.getDurationSeconds() * 1_000L;

        if (minTauMs < 1_000L || minTauMs >= candleDurationMs) {
            throw new IllegalArgumentException("minTauMs must be in [1000, " + (candleDurationMs - 1L) + "], got " + minTauMs);
        }
        if (maxTauMs <= minTauMs || maxTauMs > candleDurationMs) {
            throw new IllegalArgumentException("maxTauMs must be in (" + minTauMs + ", " + candleDurationMs + "], got " + maxTauMs);
        }
        if (maxQuoteAgeMs < 250L || maxQuoteAgeMs > 60_000L) {
            throw new IllegalArgumentException("maxQuoteAgeMs must be in [250, 60000], got " + maxQuoteAgeMs);
        }
        if (requoteCooldownMs < 0L || requoteCooldownMs > 30_000L) {
            throw new IllegalArgumentException("requoteCooldownMs must be in [0, 30000], got " + requoteCooldownMs);
        }
        if (!Double.isFinite(minQuotePrice) || minQuotePrice < 0.01 || minQuotePrice > 0.90) {
            throw new IllegalArgumentException("minQuotePrice must be in [0.01, 0.90], got " + minQuotePrice);
        }
        if (!Double.isFinite(maxQuotePrice) || maxQuotePrice <= minQuotePrice || maxQuotePrice > 0.99) {
            throw new IllegalArgumentException("maxQuotePrice must be in (" + minQuotePrice + ", 0.99], got " + maxQuotePrice);
        }
        if (!Double.isFinite(baseEdgeMargin) || baseEdgeMargin < 0.001 || baseEdgeMargin > 0.25) {
            throw new IllegalArgumentException("baseEdgeMargin must be in [0.001, 0.25], got " + baseEdgeMargin);
        }
        if (!Double.isFinite(keepEdgeMargin) || keepEdgeMargin < -0.05 || keepEdgeMargin >= baseEdgeMargin) {
            throw new IllegalArgumentException("keepEdgeMargin must be in [-0.05, baseEdgeMargin), got " + keepEdgeMargin);
        }
        if (!Double.isFinite(gammaEdgeMargin) || gammaEdgeMargin < 0.0 || gammaEdgeMargin > 0.25) {
            throw new IllegalArgumentException("gammaEdgeMargin must be in [0.0, 0.25], got " + gammaEdgeMargin);
        }
        if (!Double.isFinite(bboGammaOffsetCents) || bboGammaOffsetCents < 0.0 || bboGammaOffsetCents > 10.0) {
            throw new IllegalArgumentException("bboGammaOffsetCents must be in [0.0, 10.0], got " + bboGammaOffsetCents);
        }
        if (!Double.isFinite(impulseStepSigmaMult)
                || impulseStepSigmaMult < 0.0
                || (impulseStepSigmaMult > 0.0 && impulseStepSigmaMult < 0.1)
                || impulseStepSigmaMult > 100.0) {
            throw new IllegalArgumentException(
                    "impulseStepSigmaMult must be 0.0 (disabled) or in [0.1, 100.0], got " + impulseStepSigmaMult);
        }
        if (!Double.isFinite(overweightEdgeSkew) || overweightEdgeSkew < 0.0 || overweightEdgeSkew > 0.20) {
            throw new IllegalArgumentException("overweightEdgeSkew must be in [0.0, 0.20], got " + overweightEdgeSkew);
        }
        if (!Double.isFinite(underweightEdgeSkew) || underweightEdgeSkew < 0.0 || underweightEdgeSkew > 0.20) {
            throw new IllegalArgumentException("underweightEdgeSkew must be in [0.0, 0.20], got " + underweightEdgeSkew);
        }
        if (!Double.isFinite(inventoryBboSkewCents) || inventoryBboSkewCents < 0.0 || inventoryBboSkewCents > 6.0) {
            throw new IllegalArgumentException("inventoryBboSkewCents must be in [0.0, 6.0], got " + inventoryBboSkewCents);
        }
        if (maxBidOffsetCents < 1 || maxBidOffsetCents > 50) {
            throw new IllegalArgumentException("maxBidOffsetCents must be in [1, 50], got " + maxBidOffsetCents);
        }
        if (lotShares < MIN_CLOB_SHARES || lotShares > 1_000) {
            throw new IllegalArgumentException("lotShares must be in [5, 1000], got " + lotShares);
        }
        if (ladderLevels < 1 || ladderLevels > MAX_LADDER_LEVELS) {
            throw new IllegalArgumentException("ladderLevels must be in [1, " + MAX_LADDER_LEVELS + "], got " + ladderLevels);
        }
        if (ladderStepCents < 1 || ladderStepCents > 10) {
            throw new IllegalArgumentException("ladderStepCents must be in [1, 10], got " + ladderStepCents);
        }
        if (maxNetImbalanceShares < lotShares || maxNetImbalanceShares > 5_000) {
            throw new IllegalArgumentException(
                    "maxNetImbalanceShares must be in [" + lotShares + ", 5000], got " + maxNetImbalanceShares);
        }
        if (!Double.isFinite(minSigma1sBps) || minSigma1sBps <= 0.0 || minSigma1sBps > 20.0) {
            throw new IllegalArgumentException("minSigma1sBps must be in (0.0, 20.0], got " + minSigma1sBps);
        }
        if (!Double.isFinite(twapEffectiveLagSec) || twapEffectiveLagSec < 0.0 || twapEffectiveLagSec > 58.0) {
            throw new IllegalArgumentException("twapEffectiveLagSec must be in [0.0, 58.0], got " + twapEffectiveLagSec);
        }
        if (!Double.isFinite(sigmaFloorTwapUsd) || sigmaFloorTwapUsd < 0.05 || sigmaFloorTwapUsd > 50.0) {
            throw new IllegalArgumentException("sigmaFloorTwapUsd must be in [0.05, 50.0], got " + sigmaFloorTwapUsd);
        }
        if (!Double.isFinite(binanceQuoteLeadWeight) || binanceQuoteLeadWeight < 0.0 || binanceQuoteLeadWeight > 1.0) {
            throw new IllegalArgumentException(
                    "binanceQuoteLeadWeight must be in [0.0, 1.0], got " + binanceQuoteLeadWeight);
        }
        if (!Double.isFinite(binanceCancelLeadWeight) || binanceCancelLeadWeight < 0.0 || binanceCancelLeadWeight > 1.5) {
            throw new IllegalArgumentException(
                    "binanceCancelLeadWeight must be in [0.0, 1.5], got " + binanceCancelLeadWeight);
        }
        if (!Double.isFinite(toxicFlowEdgeSkew) || toxicFlowEdgeSkew < 0.0 || toxicFlowEdgeSkew > 0.20) {
            throw new IllegalArgumentException(
                    "toxicFlowEdgeSkew must be in [0.0, 0.20], got " + toxicFlowEdgeSkew);
        }
        if (!Double.isFinite(marketMidWeight) || marketMidWeight < 0.0 || marketMidWeight > 1.0) {
            throw new IllegalArgumentException(
                    "marketMidWeight must be in [0.0, 1.0], got " + marketMidWeight);
        }
        if (!Double.isFinite(maxOverMidMargin) || maxOverMidMargin < 0.005 || maxOverMidMargin > 1.0) {
            throw new IllegalArgumentException(
                    "maxOverMidMargin must be in [0.005, 1.0], got " + maxOverMidMargin);
        }
        if (!Double.isFinite(obiMicropriceScale) || obiMicropriceScale < 0.0 || obiMicropriceScale > 0.10) {
            throw new IllegalArgumentException(
                    "obiMicropriceScale must be in [0.0, 0.10], got " + obiMicropriceScale);
        }
        if (defaultMarketId == null || defaultMarketId.isBlank()) {
            throw new IllegalArgumentException("defaultMarketId cannot be null or blank");
        }
        if (upToken == null || upToken.isBlank()) {
            throw new IllegalArgumentException("upToken cannot be null or blank");
        }
        if (downToken == null || downToken.isBlank() || upToken.trim().equalsIgnoreCase(downToken.trim())) {
            throw new IllegalArgumentException("downToken must be non-blank and distinct from upToken");
        }

        this.timeframe = tf;
        this.minTauMs = minTauMs;
        this.maxTauMs = maxTauMs;
        this.maxQuoteAgeMs = maxQuoteAgeMs;
        this.requoteCooldownMs = requoteCooldownMs;
        this.minQuotePrice = minQuotePrice;
        this.maxQuotePrice = maxQuotePrice;
        this.baseEdgeMargin = baseEdgeMargin;
        this.keepEdgeMargin = keepEdgeMargin;
        this.gammaEdgeMargin = gammaEdgeMargin;
        this.bboGammaOffsetCents = bboGammaOffsetCents;
        this.impulseStepSigmaMult = impulseStepSigmaMult;
        this.overweightEdgeSkew = overweightEdgeSkew;
        this.underweightEdgeSkew = underweightEdgeSkew;
        this.inventoryBboSkewCents = inventoryBboSkewCents;
        this.maxBidOffsetCents = maxBidOffsetCents;
        this.lotShares = lotShares;
        this.ladderLevels = ladderLevels;
        this.ladderStepCents = ladderStepCents;
        this.maxNetImbalanceShares = maxNetImbalanceShares;
        this.minSigma1sBps = minSigma1sBps;
        this.twapEffectiveLagSec = twapEffectiveLagSec;
        this.sigmaFloorTwapUsd = sigmaFloorTwapUsd;
        this.binanceQuoteLeadWeight = binanceQuoteLeadWeight;
        this.binanceCancelLeadWeight = binanceCancelLeadWeight;
        this.toxicFlowEdgeSkew = toxicFlowEdgeSkew;
        this.marketMidWeight = marketMidWeight;
        this.maxOverMidMargin = maxOverMidMargin;
        this.obiMicropriceScale = obiMicropriceScale;
        this.cancelStrandedAbovePeerBid = cancelStrandedAbovePeerBid;
        this.defaultMarketId = defaultMarketId.trim();
        this.upToken = upToken.trim();
        this.downToken = downToken.trim();
    }

    /**
     * Returns a default {@link ParameciumMakerStrategyConfig} instance.
     *
     * @return default configuration
     */
    public static ParameciumMakerStrategyConfig defaults() {
        return new ParameciumMakerStrategyConfig(
                "5m",
                5_000L,
                298_000L,
                5_000L,
                200L,
                0.01,
                0.99,
                0.012,
                0.004,
                0.030,
                1.0,
                2.5,
                0.075,
                0.030,
                0.0,
                6,
                25,
                4,
                1,
                100,
                0.28,
                40.0,
                0.75,
                0.65,
                1.00,
                0.0,
                0.25,
                0.060,
                0.050,
                false,
                "pm-updown",
                "UP",
                "DOWN"
        );
    }

    /**
     * Unwraps any Quarkus CDI client proxy into a plain immutable {@link ParameciumMakerStrategyConfig}
     * instance so hot-path field reads incur zero proxy indirection.
     *
     * @param config potentially proxied configuration bean
     * @return plain immutable configuration
     */
    public static ParameciumMakerStrategyConfig unwrap(ParameciumMakerStrategyConfig config) {
        if (config == null) {
            throw new IllegalArgumentException("config cannot be null");
        }
        if (config.getClass() == ParameciumMakerStrategyConfig.class) {
            return config;
        }
        return new ParameciumMakerStrategyConfig(
                config.timeframe().getCode(),
                config.minTauMs(),
                config.maxTauMs(),
                config.maxQuoteAgeMs(),
                config.requoteCooldownMs(),
                config.minQuotePrice(),
                config.maxQuotePrice(),
                config.baseEdgeMargin(),
                config.keepEdgeMargin(),
                config.gammaEdgeMargin(),
                config.bboGammaOffsetCents(),
                config.impulseStepSigmaMult(),
                config.overweightEdgeSkew(),
                config.underweightEdgeSkew(),
                config.inventoryBboSkewCents(),
                config.maxBidOffsetCents(),
                config.lotShares(),
                config.ladderLevels(),
                config.ladderStepCents(),
                config.maxNetImbalanceShares(),
                config.minSigma1sBps(),
                config.twapEffectiveLagSec(),
                config.sigmaFloorTwapUsd(),
                config.binanceQuoteLeadWeight(),
                config.binanceCancelLeadWeight(),
                config.toxicFlowEdgeSkew(),
                config.marketMidWeight(),
                config.maxOverMidMargin(),
                config.obiMicropriceScale(),
                config.cancelStrandedAbovePeerBid(),
                config.defaultMarketId(),
                config.upToken(),
                config.downToken()
        );
    }

    /** Returns the configured market candle timeframe. */
    public Timeframe timeframe() {
        return timeframe;
    }

    /** Returns the configured timeframe code string (e.g. {@code "5m"}). */
    public String timeframeCode() {
        return timeframe.getCode();
    }

    /** Returns the minimum remaining candle time in ms before resting quotes are cancelled. */
    public long minTauMs() {
        return minTauMs;
    }

    /** Returns the maximum remaining candle time in ms to begin quoting. */
    public long maxTauMs() {
        return maxTauMs;
    }

    /** Returns the maximum acceptable orderbook quote age in ms. */
    public long maxQuoteAgeMs() {
        return maxQuoteAgeMs;
    }

    /** Returns the minimum cooldown in ms between upward ladder repricings on a side. */
    public long requoteCooldownMs() {
        return requoteCooldownMs;
    }

    /** Returns the minimum passive quote price. */
    public double minQuotePrice() {
        return minQuotePrice;
    }

    /** Returns the maximum passive quote price. */
    public double maxQuotePrice() {
        return maxQuotePrice;
    }

    /** Returns the baseline/wing fair-value edge cushion {@code P_fair - bid} when binary Gamma is zero. */
    public double baseEdgeMargin() {
        return baseEdgeMargin;
    }

    /** Returns the baseline/wing minimum fair-value cushion {@code P_fair - restingBid} to retain queue priority. */
    public double keepEdgeMargin() {
        return keepEdgeMargin;
    }

    /** Returns the additional fair-value edge cushion added at peak ATM binary Gamma {@code 4*p*(1-p) = 1}. */
    public double gammaEdgeMargin() {
        return gammaEdgeMargin;
    }

    /** Returns the passive depth offset below {@code bestBid} in cents at peak ATM binary Gamma. */
    public double bboGammaOffsetCents() {
        return bboGammaOffsetCents;
    }

    /** Returns the 2-second favorable fast-spot impulse threshold in multiples of {@code sigma_1s} for {@code +1c} BBO step-up. */
    public double impulseStepSigmaMult() {
        return impulseStepSigmaMult;
    }

    /** Returns the extra fair-value margin added at full overweight net imbalance {@code u = +1.0}. */
    public double overweightEdgeSkew() {
        return overweightEdgeSkew;
    }

    /** Returns the fair-value margin reduction applied at full underweight net imbalance {@code u = -1.0}. */
    public double underweightEdgeSkew() {
        return underweightEdgeSkew;
    }

    /** Returns the linear {@code bestBid} offset shift in cents at full net imbalance {@code |u| = 1.0}. */
    public double inventoryBboSkewCents() {
        return inventoryBboSkewCents;
    }

    /** Returns the maximum allowed distance below current {@code bestBid} in cents. */
    public int maxBidOffsetCents() {
        return maxBidOffsetCents;
    }

    /** Returns the target order size per ladder rung in whole shares. */
    public int lotShares() {
        return lotShares;
    }

    /** Returns the number of resting ladder levels per side. */
    public int ladderLevels() {
        return ladderLevels;
    }

    /** Returns the price spacing between consecutive ladder levels in cents. */
    public int ladderStepCents() {
        return ladderStepCents;
    }

    /** Returns the hard cap on net directional imbalance {@code |Q_Up - Q_Down|} in shares. */
    public int maxNetImbalanceShares() {
        return maxNetImbalanceShares;
    }

    /** Returns the 1-second realized volatility floor in basis points. */
    public double minSigma1sBps() {
        return minSigma1sBps;
    }

    /** Returns the effective variance lag in seconds subtracted from {@code tau} for {@code tau >= 60s}. */
    public double twapEffectiveLagSec() {
        return twapEffectiveLagSec;
    }

    /** Returns the residual basis uncertainty floor inside the final 60s TWAP window in USD. */
    public double sigmaFloorTwapUsd() {
        return sigmaFloorTwapUsd;
    }

    /** Returns the weight in {@code [0.0, 1.0]} applied to de-biased Binance Spot {@code crossVenueLeadUsd} for symmetric fair-value quoting. */
    public double binanceQuoteLeadWeight() {
        return binanceQuoteLeadWeight;
    }

    /** Returns the weight in {@code [0.0, 1.5]} applied to adverse de-biased Binance Spot {@code crossVenueLeadUsd} for worst-of defensive cancellation. */
    public double binanceCancelLeadWeight() {
        return binanceCancelLeadWeight;
    }

    /** Returns the extra fair-value margin demanded per unit of adverse 1s-vs-60s {@code signedToxicSurge} in {@code [0.0, 0.20]}. */
    public double toxicFlowEdgeSkew() {
        return toxicFlowEdgeSkew;
    }

    /** Returns the linear shrinkage weight in {@code [0.0, 1.0]} blending peer-only Polymarket L2 fair value with {@code P_gauss}. */
    public double marketMidWeight() {
        return marketMidWeight;
    }

    /** Returns the hard upper cap in {@code [0.005, 1.0]} on how far effective fair value may exceed peer-only Polymarket L2 fair value. */
    public double maxOverMidMargin() {
        return maxOverMidMargin;
    }

    /** Returns the probability microprice tilt in {@code [0.0, 0.10]} applied per unit of 3-cent decayed peer L2 orderbook imbalance. */
    public double obiMicropriceScale() {
        return obiMicropriceScale;
    }

    /** Returns whether resting quotes stranded above {@code peerBestBid} after peer evacuation are cancelled immediately. */
    public boolean cancelStrandedAbovePeerBid() {
        return cancelStrandedAbovePeerBid;
    }

    /** Returns the fallback logical market ID. */
    public String defaultMarketId() {
        return defaultMarketId;
    }

    /** Returns the logical UP token identifier. */
    public String upToken() {
        return upToken;
    }

    /** Returns the logical DOWN token identifier. */
    public String downToken() {
        return downToken;
    }
}
