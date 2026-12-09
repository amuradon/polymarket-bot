package cz.polymarket.bot.strategy;

import cz.polymarket.bot.domain.OrderBookQuote;
import cz.polymarket.bot.domain.Timeframe;
import cz.polymarket.bot.engine.OpenOrder;
import cz.polymarket.bot.indicators.FastSpotMicroListener;
import cz.polymarket.bot.indicators.SpotFlowToxicityListener;
import cz.polymarket.bot.indicators.SpotVolatilityIndicatorListener;
import io.quarkus.logging.Log;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import java.math.BigDecimal;
import java.util.List;

/**
 * Reconstruction of the {@code Utter-Paramecium} ({@code 0x44832d…54c6}) two-sided {@code BUY}-only
 * {@code GTC_POST_ONLY} binary market-making strategy for 5-minute crypto Up/Down markets.
 * <p>
 * Core mechanics:
 * <ol>
 *   <li><b>Existing Indicator Reuse</b>: Consumes low-latency direct-USD spot from {@link FastSpotMicroListener}
 *       (de-biased against PolyBolt Chainlink {@code price_crypto} via a slow relative-basis EMA), de-biased real-time
 *       {@code Binance Spot aggTrades} cross-venue lead and flow-toxicity from {@link SpotFlowToxicityListener} for
 *       symmetric fair-value quoting and worst-of ("fastest venue wins") defensive ladder cancellation, and continuous
 *       cross-candle 1-second realized volatility from {@link SpotVolatilityIndicatorListener}.</li>
 *   <li><b>60-Second Chainlink TWAP Binary Fair Value</b>: Evaluates {@code P_fair(UP)} against the candle's
 *       opening 60s TWAP strike {@code K} using calibrated effective TWAP variance {@code max(1, tau - twapEffectiveLagSec)s}
 *       and realized volatility floor {@code minSigma1sBps} for {@code tau >= 60s}, and progressively locks in observed
 *       Chainlink {@code price_crypto} ticks inside {@code [tEnd - 60s, t]} with analytic remaining variance
 *       {@code sigma_1s^2 * tau^3 / 10_800} for {@code tau < 60s}.</li>
 *   <li><b>Gamma-Adaptive Peer-Only {@code best_bid} Anchoring &amp; Fair-Value Cushion</b>: Scales both entry and keep
 *       fair-value margins by binary Gamma {@code 4 * P_fair * (1 - P_fair)} and anchors passive ladders
 *       {@code round(bboGammaOffsetCents * 4 * P_fair * (1 - P_fair))} cents below peer-only {@code best_bid}
 *       (excluding own {@code LIVE} resting quotes via {@link StrategyContext#getPeerBestBid(TradeDirection)} so
 *       {@code LIVE}, {@code PAPER}, and {@code BACKTEST} share identical BBO anchoring without self-stepping, while
 *       retaining raw {@code best_ask} for CTF complement {@code POST_ONLY} non-crossing safety), stepping {@code +1c}
 *       above peer {@code best_bid} only on a fresh favorable 2-second fast-spot impulse.</li>
 *   <li><b>Asymmetric Inventory Price Skew</b>: Shifts both fair-value margins and {@code best_bid} anchoring offsets
 *       linearly with normalized net directional imbalance {@code u_side = clamp((Q_same - Q_opp) / maxNetImbalanceShares, -1, +1)}
 *       — demanding deeper edge and passive BBO offset on the overweight side ({@code u_side > 0}) while relaxing
 *       required edge (floored at {@code 0.0}) and stepping closer to or inside the spread on the underweight pairing
 *       side ({@code u_side < 0}).</li>
 *   <li><b>Two-Sided {@code BUY}-Only 1-Cent Post-Only Ladder, Hysteresis &amp; Net Directional Imbalance Cap</b>:
 *       Simultaneously quotes {@code OrderType.GTC_POST_ONLY} {@code BUY} ladders on both {@code UP} and {@code DOWN}
 *       with zero {@code SELL} or Taker orders (100% held to {@code Expiry Settlement}), preserves FIFO queue priority
 *       under hysteresis, serializes in-flight cancellations per slot, and caps net directional imbalance at
 *       {@code maxNetImbalanceShares} while leaving paired volume uncapped.</li>
 * </ol>
 */
@ApplicationScoped
public class ParameciumMakerStrategy
        implements TradingStrategy,
                FastSpotMicroListener,
                SpotVolatilityIndicatorListener,
                SpotFlowToxicityListener {

    private static final int MIN_CLOB_SHARES = 5;
    private static final int MAX_LADDER_SLOTS = 4;
    private static final int MAX_CENT = 99;
    private static final int MAX_CACHED_SHARES = 1_024;
    private static final long TWAP_WINDOW_MS = 60_000L;
    private static final long MAX_TARGET_OFFSET_MS = 10_000L;
    private static final long BASIS_MATCH_MAX_LAG_MS = 5_000L;
    private static final long IMPULSE_LOOKBACK_MS = 2_000L;
    private static final long IMPULSE_MAX_LAG_MS = 3_000L;
    private static final long IMPULSE_MAX_STALE_MS = 2_500L;
    private static final long FLOW_TOXICITY_MAX_STALE_MS = 2_500L;
    private static final long PROACTIVE_CEX_EVAL_INTERVAL_MS = 100L;
    private static final long PEER_EXODUS_COOLDOWN_MS = 2_000L;
    private static final long CANCEL_WATCHDOG_MS = 15_000L;
    private static final double BASIS_EMA_ALPHA = 0.12;
    private static final double PROACTIVE_CEX_MOVE_SIGMA_MULT = 0.35;
    private static final double PROACTIVE_TOXIC_EDGE_STEP = 0.005;
    private static final double MAX_TOXIC_EDGE_ADD = 0.15;

    private static final int FM_RING_CAP = 4_096;
    private static final int FM_RING_MASK = FM_RING_CAP - 1;
    private static final int PB_RING_CAP = 256;
    private static final int PB_RING_MASK = PB_RING_CAP - 1;

    private static final BigDecimal[] CENT_PRICE_CACHE = new BigDecimal[MAX_CENT + 1];
    private static final BigDecimal[] SHARE_SIZE_CACHE = new BigDecimal[MAX_CACHED_SHARES + 1];

    static {
        for (int c = 0; c <= MAX_CENT; c++) {
            CENT_PRICE_CACHE[c] = BigDecimal.valueOf(c, 2);
        }
        for (int s = 0; s <= MAX_CACHED_SHARES; s++) {
            SHARE_SIZE_CACHE[s] = BigDecimal.valueOf(s);
        }
    }

    private final ParameciumMakerStrategyConfig config;
    private final long candleDurationMs;
    private final long minTauMs;
    private final long maxTauMs;
    private final long maxQuoteAgeMs;
    private final long requoteCooldownMs;
    private final int minQuotePriceCent;
    private final int maxQuotePriceCent;
    private final double baseEdgeMargin;
    private final double keepEdgeMargin;
    private final double gammaEdgeMargin;
    private final double bboGammaOffsetCents;
    private final double impulseStepSigmaMult;
    private final double overweightEdgeSkew;
    private final double underweightEdgeSkew;
    private final double inventoryBboSkewCents;
    private final double hysteresisBand;
    private final double invMaxNetImbalance;
    private final int maxBidOffsetCents;
    private final int lotShares;
    private final int ladderLevels;
    private final int ladderStepCents;
    private final int maxNetImbalanceShares;
    private final double minSigma1sRatio;
    private final double twapEffectiveLagSec;
    private final double sigmaFloorTwapUsd;
    private final double binanceQuoteLeadWeight;
    private final double binanceCancelLeadWeight;
    private final double toxicFlowEdgeSkew;
    private final boolean flowToxicityEnabled;
    private final boolean cancelStrandedAbovePeerBid;
    private final double peerExodusMinPeakShares;
    private final double peerExodusKeepFraction;
    private final double peerExodusMinRemainingShares;
    private final boolean peerExodusEnabled;
    private final String defaultMarketId;
    private final String upToken;
    private final String downToken;

    private final long[] fmRingTs = new long[FM_RING_CAP];
    private final double[] fmRingPx = new double[FM_RING_CAP];
    private int fmRingHead = 0;
    private int fmRingLen = 0;

    private final long[] pbRingSrcMs = new long[PB_RING_CAP];
    private final double[] pbRingPx = new double[PB_RING_CAP];
    private long pbTotalSeq = 0L;

    private final String[] restingUpIds = new String[MAX_LADDER_SLOTS];
    private final int[] restingUpCents = new int[MAX_LADDER_SLOTS];
    private final int[] restingUpShares = new int[MAX_LADDER_SLOTS];
    private final boolean[] cancelPendingUp = new boolean[MAX_LADDER_SLOTS];
    private final long[] cancelReqUpMs = new long[MAX_LADDER_SLOTS];
    private final double[] slotPeakPeerUpShares = new double[MAX_LADDER_SLOTS];
    private final int[] slotMaxPeerBidUpCents = new int[MAX_LADDER_SLOTS];
    private long lastSubmitUpMs = -60_000L;

    private final String[] restingDownIds = new String[MAX_LADDER_SLOTS];
    private final int[] restingDownCents = new int[MAX_LADDER_SLOTS];
    private final int[] restingDownShares = new int[MAX_LADDER_SLOTS];
    private final boolean[] cancelPendingDown = new boolean[MAX_LADDER_SLOTS];
    private final long[] cancelReqDownMs = new long[MAX_LADDER_SLOTS];
    private final double[] slotPeakPeerDownShares = new double[MAX_LADDER_SLOTS];
    private final int[] slotMaxPeerBidDownCents = new int[MAX_LADDER_SLOTS];
    private long lastSubmitDownMs = -60_000L;

    private final int[] desiredUpCents = new int[MAX_LADDER_SLOTS];
    private final boolean[] upRungMatched = new boolean[MAX_LADDER_SLOTS];
    private final int[] desiredDownCents = new int[MAX_LADDER_SLOTS];
    private final boolean[] downRungMatched = new boolean[MAX_LADDER_SLOTS];
    private final boolean[] slotPassHandledScratch = new boolean[MAX_LADDER_SLOTS];
    private final OrderCommand[] batchSubmitScratch = new OrderCommand[MAX_LADDER_SLOTS * 2];
    private final String[] batchCancelScratch = new String[MAX_LADDER_SLOTS * 2];
    private int pendingBatchCancelCount = 0;

    private StrategyContext context;

    private long activeCandleStartMs = 0L;
    private long activeCandleEndMs = 0L;
    private double targetTwapOpenUsd = 0.0;
    private long bestTargetOffsetMs = Long.MAX_VALUE;
    private boolean authoritativeTargetLocked = false;
    private long nextCandleStartMs = 0L;
    private double nextCandleTargetUsd = 0.0;

    private long lastFastSpotMs = 0L;
    private double lastFastSpotUsd = Double.NaN;
    private double lastEffectiveFastSpotUsd = Double.NaN;
    private long lastFlowToxicityMs = 0L;
    private double lastCrossVenueLeadUsd = 0.0;
    private double lastSignedToxicSurge = 0.0;
    private long lastProactiveEvalMs = 0L;
    private double lastProactiveEvalSpotUsd = Double.NaN;
    private double lastProactiveEvalCancelUpUsd = Double.NaN;
    private double lastProactiveEvalCancelDownUsd = Double.NaN;
    private double lastProactiveEvalToxicSigned = 0.0;

    private int exodusCeilingCentUp = MAX_CENT + 1;
    private long exodusCeilingTsUpMs = 0L;
    private int exodusCeilingCentDown = MAX_CENT + 1;
    private long exodusCeilingTsDownMs = 0L;

    private double relBasisEma = 0.0;
    private boolean hasBasisSample = false;
    private long lastPbReceiptMs = 0L;
    private long lastPbSourceMs = 0L;
    private double lastPbPriceUsd = Double.NaN;
    private double latestSigma1sUsd = Double.NaN;

    private long lastQuoteTsMs = 0L;
    private double lastBestBidUp = Double.NaN;
    private double lastBestAskUp = Double.NaN;
    private double lastBestBidDown = Double.NaN;
    private double lastBestAskDown = Double.NaN;
    private double lastModelProbUp = Double.NaN;
    private double lastCancelProbUp = Double.NaN;
    private double lastCancelProbDown = Double.NaN;

    private boolean evaluatingQuotes = false;
    private boolean shutdownRequested = false;
    private long orderSequence = 0L;

    /**
     * Constructs a {@link ParameciumMakerStrategy} with the supplied configuration bean.
     *
     * @param config strategy configuration
     */
    @Inject
    public ParameciumMakerStrategy(ParameciumMakerStrategyConfig config) {
        ParameciumMakerStrategyConfig unwrapped = ParameciumMakerStrategyConfig.unwrap(config);
        this.config = unwrapped;
        this.candleDurationMs = unwrapped.timeframe().getDurationSeconds() * 1_000L;
        this.minTauMs = unwrapped.minTauMs();
        this.maxTauMs = unwrapped.maxTauMs();
        this.maxQuoteAgeMs = unwrapped.maxQuoteAgeMs();
        this.requoteCooldownMs = unwrapped.requoteCooldownMs();
        this.minQuotePriceCent = Math.clamp((int) Math.round(unwrapped.minQuotePrice() * 100.0), 1, MAX_CENT);
        this.maxQuotePriceCent = Math.clamp((int) Math.round(unwrapped.maxQuotePrice() * 100.0), this.minQuotePriceCent, MAX_CENT);
        this.baseEdgeMargin = unwrapped.baseEdgeMargin();
        this.keepEdgeMargin = unwrapped.keepEdgeMargin();
        this.gammaEdgeMargin = unwrapped.gammaEdgeMargin();
        this.bboGammaOffsetCents = unwrapped.bboGammaOffsetCents();
        this.impulseStepSigmaMult = unwrapped.impulseStepSigmaMult();
        this.overweightEdgeSkew = unwrapped.overweightEdgeSkew();
        this.underweightEdgeSkew = unwrapped.underweightEdgeSkew();
        this.inventoryBboSkewCents = unwrapped.inventoryBboSkewCents();
        this.hysteresisBand = unwrapped.baseEdgeMargin() - unwrapped.keepEdgeMargin();
        this.invMaxNetImbalance = 1.0 / unwrapped.maxNetImbalanceShares();
        this.maxBidOffsetCents = unwrapped.maxBidOffsetCents();
        this.lotShares = unwrapped.lotShares();
        this.ladderLevels = unwrapped.ladderLevels();
        this.ladderStepCents = unwrapped.ladderStepCents();
        this.maxNetImbalanceShares = unwrapped.maxNetImbalanceShares();
        this.minSigma1sRatio = unwrapped.minSigma1sBps() * 1e-4;
        this.twapEffectiveLagSec = unwrapped.twapEffectiveLagSec();
        this.sigmaFloorTwapUsd = unwrapped.sigmaFloorTwapUsd();
        this.binanceQuoteLeadWeight = unwrapped.binanceQuoteLeadWeight();
        this.binanceCancelLeadWeight = unwrapped.binanceCancelLeadWeight();
        this.toxicFlowEdgeSkew = unwrapped.toxicFlowEdgeSkew();
        this.flowToxicityEnabled = this.binanceQuoteLeadWeight > 0.0
                || this.binanceCancelLeadWeight > 0.0
                || this.toxicFlowEdgeSkew > 0.0;
        this.cancelStrandedAbovePeerBid = unwrapped.cancelStrandedAbovePeerBid();
        this.peerExodusMinPeakShares = unwrapped.peerExodusMinPeakShares();
        this.peerExodusKeepFraction = Math.clamp(1.0 - unwrapped.peerExodusDropRatio(), 0.0, 1.0);
        this.peerExodusMinRemainingShares = unwrapped.peerExodusMinRemainingShares();
        this.peerExodusEnabled = this.peerExodusMinPeakShares > 0.0;
        this.defaultMarketId = unwrapped.defaultMarketId();
        this.upToken = unwrapped.upToken();
        this.downToken = unwrapped.downToken();
        reset();
    }

    @Override
    public String getName() {
        return "ParameciumMakerStrategy";
    }

    @Override
    public Timeframe getTimeframe() {
        return config.timeframe();
    }

    /**
     * Returns the immutable configuration governing this strategy instance.
     *
     * @return {@link ParameciumMakerStrategyConfig}
     */
    public ParameciumMakerStrategyConfig getConfig() {
        return config;
    }

    @Override
    public TradingStrategy createInstance() {
        return new ParameciumMakerStrategy(config);
    }

    @Override
    public boolean requiresAllBookMutations() {
        return peerExodusEnabled;
    }

    @Override
    public boolean usesIndicatorListener(Class<?> listenerType) {
        return listenerType == FastSpotMicroListener.class
                || listenerType == SpotVolatilityIndicatorListener.class
                || (flowToxicityEnabled && listenerType == SpotFlowToxicityListener.class);
    }

    @Override
    public void init(StrategyContext context) {
        if (context == null) {
            throw new IllegalArgumentException("context cannot be null");
        }
        this.context = context;
        if (Log.isInfoEnabled()) {
            Log.infof("Initialized %s (tf=%s, tau=[%d..%d ms], price=[%.2f..%.2f], edge=%.3f/%.3f+gamma=%.3f, bboGammaOff=%.2fc, impSig=%.2f, invSkew=+%.3f/-%.3f/%.2fc, bnLead=%.2f/%.2f, toxSkew=%.4f, peerGuard=%s/%.0f/%.2f/%.0f, minSig=%.2fbps, twapLag=%.1fs, twapFlr=%.2f, ladder=%dx%dc @ %d sh, maxNetImb=%d sh)",
                    getName(),
                    config.timeframe().getCode(),
                    minTauMs,
                    maxTauMs,
                    config.minQuotePrice(),
                    config.maxQuotePrice(),
                    baseEdgeMargin,
                    keepEdgeMargin,
                    gammaEdgeMargin,
                    bboGammaOffsetCents,
                    impulseStepSigmaMult,
                    overweightEdgeSkew,
                    underweightEdgeSkew,
                    inventoryBboSkewCents,
                    binanceQuoteLeadWeight,
                    binanceCancelLeadWeight,
                    toxicFlowEdgeSkew,
                    cancelStrandedAbovePeerBid,
                    peerExodusMinPeakShares,
                    config.peerExodusDropRatio(),
                    peerExodusMinRemainingShares,
                    config.minSigma1sBps(),
                    twapEffectiveLagSec,
                    sigmaFloorTwapUsd,
                    ladderLevels,
                    ladderStepCents,
                    lotShares,
                    maxNetImbalanceShares);
        }
    }

    @Override
    public void reset() {
        shutdownRequested = false;
        evaluatingQuotes = false;
        fmRingHead = 0;
        fmRingLen = 0;
        pbTotalSeq = 0L;
        activeCandleStartMs = 0L;
        activeCandleEndMs = 0L;
        targetTwapOpenUsd = 0.0;
        bestTargetOffsetMs = Long.MAX_VALUE;
        authoritativeTargetLocked = false;
        nextCandleStartMs = 0L;
        nextCandleTargetUsd = 0.0;
        lastFastSpotMs = 0L;
        lastFastSpotUsd = Double.NaN;
        lastEffectiveFastSpotUsd = Double.NaN;
        lastFlowToxicityMs = 0L;
        lastCrossVenueLeadUsd = 0.0;
        lastSignedToxicSurge = 0.0;
        lastProactiveEvalMs = 0L;
        lastProactiveEvalSpotUsd = Double.NaN;
        lastProactiveEvalCancelUpUsd = Double.NaN;
        lastProactiveEvalCancelDownUsd = Double.NaN;
        lastProactiveEvalToxicSigned = 0.0;
        exodusCeilingCentUp = MAX_CENT + 1;
        exodusCeilingTsUpMs = 0L;
        exodusCeilingCentDown = MAX_CENT + 1;
        exodusCeilingTsDownMs = 0L;
        relBasisEma = 0.0;
        hasBasisSample = false;
        lastPbReceiptMs = 0L;
        lastPbSourceMs = 0L;
        lastPbPriceUsd = Double.NaN;
        latestSigma1sUsd = Double.NaN;
        lastQuoteTsMs = 0L;
        lastBestBidUp = Double.NaN;
        lastBestAskUp = Double.NaN;
        lastBestBidDown = Double.NaN;
        lastBestAskDown = Double.NaN;
        lastModelProbUp = Double.NaN;
        lastCancelProbUp = Double.NaN;
        lastCancelProbDown = Double.NaN;
        lastSubmitUpMs = -60_000L;
        lastSubmitDownMs = -60_000L;
        clearAllLocalSlots();
    }

    @Override
    public double getLastModelProbabilityUp() {
        return lastModelProbUp;
    }

    @Override
    public void onSpotVolatility(
            long timestampMs,
            String symbol,
            double sigma1sUsd,
            double rollingRangeUsd,
            double rollingWhipsawUsd) {
        if (Double.isFinite(sigma1sUsd) && sigma1sUsd > 0.0) {
            this.latestSigma1sUsd = sigma1sUsd;
        }
    }

    @Override
    public void onSpotFlowToxicity(
            long timestampMs,
            String symbol,
            double crossVenueLeadUsd,
            double signedOfi5s,
            double signedToxicSurge) {
        if (!flowToxicityEnabled || timestampMs <= 0L) {
            return;
        }
        if ((lastFlowToxicityMs > 0L && timestampMs < lastFlowToxicityMs)
                || (activeCandleStartMs > 0L && timestampMs < activeCandleStartMs)) {
            return;
        }
        lastFlowToxicityMs = timestampMs;
        lastCrossVenueLeadUsd = Double.isFinite(crossVenueLeadUsd) ? crossVenueLeadUsd : 0.0;
        lastSignedToxicSurge = Double.isFinite(signedToxicSurge) ? signedToxicSurge : 0.0;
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
        if ((lastFastSpotMs > 0L && timestampMs < lastFastSpotMs)
                || (activeCandleStartMs > 0L && timestampMs < activeCandleStartMs)) {
            return;
        }
        ensureActiveCandle(timestampMs);
        lastFastSpotMs = timestampMs;
        lastFastSpotUsd = fastDirectUsd;

        double freshLeadUsd = resolveFreshCrossVenueLeadUsd(timestampMs);
        double quoteFastUsd = Math.max(1e-6, fastDirectUsd + binanceQuoteLeadWeight * freshLeadUsd);
        double cancelUpFastUsd = Math.max(1e-6,
                Math.min(quoteFastUsd, fastDirectUsd + Math.min(0.0, binanceCancelLeadWeight * freshLeadUsd)));
        double cancelDownFastUsd = Math.max(1e-6,
                Math.max(quoteFastUsd, fastDirectUsd + Math.max(0.0, binanceCancelLeadWeight * freshLeadUsd)));
        lastEffectiveFastSpotUsd = quoteFastUsd;
        recordFastSpotSample(timestampMs, quoteFastUsd);

        updateFairValueModel(timestampMs);

        long bookTsMs = latestBookTimestampMs();
        if (bookTsMs > 0L && (timestampMs - bookTsMs) <= maxQuoteAgeMs) {
            double sig1s = effectiveSig1sUsd(quoteFastUsd);
            double moveThreshUsd = PROACTIVE_CEX_MOVE_SIGMA_MULT * sig1s;
            double toxicSigned = resolveFreshSignedToxicSurge(timestampMs) * toxicFlowEdgeSkew;
            boolean moved = Double.isNaN(lastProactiveEvalSpotUsd)
                    || Math.abs(quoteFastUsd - lastProactiveEvalSpotUsd) >= moveThreshUsd
                    || Math.abs(cancelUpFastUsd - lastProactiveEvalCancelUpUsd) >= moveThreshUsd
                    || Math.abs(cancelDownFastUsd - lastProactiveEvalCancelDownUsd) >= moveThreshUsd
                    || Math.abs(toxicSigned - lastProactiveEvalToxicSigned) >= PROACTIVE_TOXIC_EDGE_STEP
                    || (timestampMs - lastProactiveEvalMs) >= PROACTIVE_CEX_EVAL_INTERVAL_MS;
            if (moved) {
                lastProactiveEvalMs = timestampMs;
                lastProactiveEvalSpotUsd = quoteFastUsd;
                lastProactiveEvalCancelUpUsd = cancelUpFastUsd;
                lastProactiveEvalCancelDownUsd = cancelDownFastUsd;
                lastProactiveEvalToxicSigned = toxicSigned;
                evaluateQuotes(timestampMs);
                return;
            }
        }
        cancelRiskViolatingRestingSlots(timestampMs);
    }

    @Override
    public void onPolymarketCryptoPrice(
            long timestampMs,
            String symbol,
            String source,
            double price,
            long priceTimestampMs) {
        if (!Double.isFinite(price) || price <= 0.0 || timestampMs <= 0L) {
            return;
        }
        if ((lastPbReceiptMs > 0L && timestampMs < lastPbReceiptMs)
                || (activeCandleStartMs > 0L && timestampMs < activeCandleStartMs)) {
            return;
        }
        ensureActiveCandle(timestampMs);
        lastPbReceiptMs = timestampMs;

        long srcMs = priceTimestampMs > 0L ? priceTimestampMs : (timestampMs - 1_200L);
        if (srcMs >= lastPbSourceMs) {
            lastPbPriceUsd = price;
            double matchedFast = lookupFastSpotWithinWindow(srcMs + 50L, BASIS_MATCH_MAX_LAG_MS);
            if (!Double.isNaN(matchedFast) && matchedFast > 0.0) {
                double rawRelBasis = (price - matchedFast) / matchedFast;
                if (Math.abs(rawRelBasis) < 0.02) {
                    if (!hasBasisSample) {
                        relBasisEma = rawRelBasis;
                        hasBasisSample = true;
                    } else {
                        relBasisEma += BASIS_EMA_ALPHA * (rawRelBasis - relBasisEma);
                    }
                }
            }
        }
        if (srcMs > lastPbSourceMs) {
            lastPbSourceMs = srcMs;
            pbTotalSeq++;
            int slot = (int) (pbTotalSeq & PB_RING_MASK);
            pbRingSrcMs[slot] = srcMs;
            pbRingPx[slot] = price;
        }
        updateFairValueModel(timestampMs);
        cancelRiskViolatingRestingSlots(timestampMs);
    }

    @Override
    public void onPolymarketCryptoTwap60s(
            long timestampMs,
            String symbol,
            String source,
            double twapPrice,
            int windowSeconds,
            long twapTimestampMs) {
        if (!Double.isFinite(twapPrice) || twapPrice <= 0.0 || timestampMs <= 0L) {
            return;
        }
        long srcMs = twapTimestampMs > 0L ? twapTimestampMs : timestampMs;
        if (activeCandleStartMs > 0L && srcMs < activeCandleStartMs) {
            return;
        }
        boolean isAuthoritative = "gamma-api".equals(source);
        boolean isSyntheticTarget = isAuthoritative || "restored-state".equals(source);
        if (!isSyntheticTarget && activeCandleStartMs > 0L && srcMs == activeCandleEndMs) {
            nextCandleStartMs = activeCandleEndMs;
            nextCandleTargetUsd = twapPrice;
        }
        long effectiveCandleTs = (isSyntheticTarget && activeCandleEndMs > 0L && srcMs >= activeCandleEndMs)
                ? Math.max(timestampMs, srcMs + 1L)
                : timestampMs;
        ensureActiveCandle(effectiveCandleTs);

        long offsetMs = srcMs - activeCandleStartMs;
        if (offsetMs >= 0L && offsetMs <= MAX_TARGET_OFFSET_MS
                && (isAuthoritative || (!authoritativeTargetLocked && offsetMs <= bestTargetOffsetMs))) {
            targetTwapOpenUsd = twapPrice;
            bestTargetOffsetMs = offsetMs;
            if (isAuthoritative) {
                authoritativeTargetLocked = true;
            }
        }
        updateFairValueModel(timestampMs);
    }

    @Override
    public void onOrderBookQuote(OrderBookQuote quote) {
        if (quote == null) {
            return;
        }
        long nowMs = quote.timestampMs();
        if (nowMs <= 0L || (activeCandleStartMs > 0L && nowMs < activeCandleStartMs)) {
            return;
        }
        ensureActiveCandle(nowMs);
        lastQuoteTsMs = nowMs;
        lastBestBidUp = quote.bestBidUp();
        lastBestAskUp = quote.bestAskUp();
        lastBestBidDown = quote.bestBidDown();
        lastBestAskDown = quote.bestAskDown();

        updateFairValueModel(nowMs);
        evaluateQuotes(nowMs);
    }

    @Override
    public void onExecutionReport(ExecutionReport report) {
        if (report == null) {
            return;
        }
        String cid = report.clientOrderId();
        String status = report.status();
        long reportTs = report.timestampMs();

        boolean isPartialFill = "PARTIALLY_FILLED".equalsIgnoreCase(status);
        boolean isFilled = "FILLED".equalsIgnoreCase(status);
        boolean isFill = isPartialFill || isFilled;
        boolean isCancelled = "CANCELLED".equalsIgnoreCase(status) || "CANCELED".equalsIgnoreCase(status);
        boolean isTerminal = isFilled
                || isCancelled
                || "REJECTED".equalsIgnoreCase(status)
                || "EXPIRED".equalsIgnoreCase(status);
        int execShares = (isFill && report.executedSize() != null)
                ? (int) Math.round(report.executedSize().doubleValue())
                : 0;

        boolean matched = updateSlotOnReport(
                cid, status, reportTs, isPartialFill, isTerminal, execShares,
                restingUpIds, restingUpCents, restingUpShares, cancelPendingUp, cancelReqUpMs,
                slotPeakPeerUpShares, slotMaxPeerBidUpCents);
        if (!matched) {
            updateSlotOnReport(
                    cid, status, reportTs, isPartialFill, isTerminal, execShares,
                    restingDownIds, restingDownCents, restingDownShares, cancelPendingDown, cancelReqDownMs,
                    slotPeakPeerDownShares, slotMaxPeerBidDownCents);
        }

        if ((isFill || isCancelled)
                && !evaluatingQuotes
                && !shutdownRequested
                && reportTs > 0L
                && lastQuoteTsMs > 0L) {
            evaluateQuotes(reportTs);
        }
    }

    @Override
    public void onCandleResolution(TradeDirection actualOutcome) {
        exodusCeilingCentUp = MAX_CENT + 1;
        exodusCeilingTsUpMs = 0L;
        exodusCeilingCentDown = MAX_CENT + 1;
        exodusCeilingTsDownMs = 0L;
        clearAllLocalSlots();
    }

    @Override
    public void onShutdownRequested() {
        shutdownRequested = true;
        if (context != null) {
            long nowMs = Math.max(lastQuoteTsMs, lastFastSpotMs);
            cancelAllSideSlots(true, nowMs);
            cancelAllSideSlots(false, nowMs);
            flushPreparedCancels();
        }
    }

    @Override
    public void onShutdownCancelled() {
        shutdownRequested = false;
    }

    @Override
    public boolean isSafeToRestart() {
        if (context == null) {
            return true;
        }
        return context.getOpenOrderCount() == 0
                && context.getOpenShares(TradeDirection.UP) <= 1e-6
                && context.getOpenShares(TradeDirection.DOWN) <= 1e-6;
    }

    private static boolean updateSlotOnReport(
            String cid,
            String status,
            long reportTs,
            boolean isPartialFill,
            boolean isTerminal,
            int execShares,
            String[] ids,
            int[] cents,
            int[] shares,
            boolean[] cancelPending,
            long[] cancelReqMs,
            double[] peakPeerShares,
            int[] maxPeerBidCents) {
        for (int s = 0; s < MAX_LADDER_SLOTS; s++) {
            if (cid.equals(ids[s])) {
                if (isTerminal) {
                    ids[s] = "";
                    cents[s] = 0;
                    shares[s] = 0;
                    cancelPending[s] = false;
                    cancelReqMs[s] = 0L;
                    peakPeerShares[s] = 0.0;
                    maxPeerBidCents[s] = 0;
                } else if (isPartialFill && execShares > 0) {
                    shares[s] = Math.max(0, shares[s] - execShares);
                } else if ("CANCEL_REJECTED".equalsIgnoreCase(status)) {
                    cancelPending[s] = false;
                    cancelReqMs[s] = reportTs;
                }
                return true;
            }
        }
        return false;
    }

    /**
     * Ensures the active candle window advances monotonically with {@code timestampMs}, preventing backward
     * rollover on pre-candle seed snapshots and keeping exact closing-boundary ticks ({@code timestampMs == activeCandleEndMs})
     * inside the finishing candle so end-of-candle model probability evaluation remains intact.
     *
     * @param timestampMs event timestamp in epoch milliseconds
     */
    private void ensureActiveCandle(long timestampMs) {
        if (timestampMs <= 0L) {
            return;
        }
        if (activeCandleStartMs > 0L && timestampMs >= activeCandleStartMs && timestampMs <= activeCandleEndMs) {
            return;
        }
        long candleStartMs = (timestampMs / candleDurationMs) * candleDurationMs;
        if (activeCandleStartMs > 0L && candleStartMs < activeCandleStartMs) {
            return;
        }
        if (candleStartMs != activeCandleStartMs) {
            activeCandleStartMs = candleStartMs;
            activeCandleEndMs = candleStartMs + candleDurationMs;
            if (nextCandleStartMs == candleStartMs && nextCandleTargetUsd > 0.0) {
                targetTwapOpenUsd = nextCandleTargetUsd;
                bestTargetOffsetMs = 0L;
            } else {
                targetTwapOpenUsd = 0.0;
                bestTargetOffsetMs = Long.MAX_VALUE;
            }
            authoritativeTargetLocked = false;
            nextCandleStartMs = 0L;
            nextCandleTargetUsd = 0.0;
            lastModelProbUp = Double.NaN;
            lastCancelProbUp = Double.NaN;
            lastCancelProbDown = Double.NaN;
            lastQuoteTsMs = 0L;
            lastBestBidUp = Double.NaN;
            lastBestAskUp = Double.NaN;
            lastBestBidDown = Double.NaN;
            lastBestAskDown = Double.NaN;
            exodusCeilingCentUp = MAX_CENT + 1;
            exodusCeilingTsUpMs = 0L;
            exodusCeilingCentDown = MAX_CENT + 1;
            exodusCeilingTsDownMs = 0L;
            clearAllLocalSlots();
        }
    }

    /**
     * Updates {@code lastModelProbUp} (symmetric quoting fair value incorporating {@code binanceQuoteLeadWeight})
     * together with {@code lastCancelProbUp} and {@code lastCancelProbDown} (asymmetric worst-of defensive fair
     * values incorporating {@code binanceCancelLeadWeight}) using the 60-second Chainlink TWAP Gaussian binary
     * fair-value model against the candle's opening 60s TWAP strike {@code targetTwapOpenUsd}.
     *
     * @param nowMs current timestamp in epoch milliseconds
     */
    private void updateFairValueModel(long nowMs) {
        if (activeCandleEndMs <= 0L || targetTwapOpenUsd <= 0.0 || nowMs <= 0L) {
            lastModelProbUp = Double.NaN;
            lastCancelProbUp = Double.NaN;
            lastCancelProbDown = Double.NaN;
            return;
        }
        double sQuoteHat;
        double sCancelUpHat;
        double sCancelDownHat;
        if (!Double.isNaN(lastFastSpotUsd) && lastFastSpotUsd > 0.0) {
            double freshLeadUsd = resolveFreshCrossVenueLeadUsd(nowMs);
            double basisMult = 1.0 + relBasisEma;
            double quoteFastUsd = Math.max(1e-6, lastFastSpotUsd + binanceQuoteLeadWeight * freshLeadUsd);
            double cancelUpFastUsd = Math.max(1e-6,
                    Math.min(quoteFastUsd, lastFastSpotUsd + Math.min(0.0, binanceCancelLeadWeight * freshLeadUsd)));
            double cancelDownFastUsd = Math.max(1e-6,
                    Math.max(quoteFastUsd, lastFastSpotUsd + Math.max(0.0, binanceCancelLeadWeight * freshLeadUsd)));
            sQuoteHat = quoteFastUsd * basisMult;
            sCancelUpHat = cancelUpFastUsd * basisMult;
            sCancelDownHat = cancelDownFastUsd * basisMult;
        } else if (!Double.isNaN(lastPbPriceUsd) && lastPbPriceUsd > 0.0) {
            sQuoteHat = lastPbPriceUsd;
            sCancelUpHat = lastPbPriceUsd;
            sCancelDownHat = lastPbPriceUsd;
        } else {
            lastModelProbUp = Double.NaN;
            lastCancelProbUp = Double.NaN;
            lastCancelProbDown = Double.NaN;
            return;
        }

        double sig1s = effectiveSig1sUsd(sQuoteHat);
        double tauSec = Math.max(0.1, (activeCandleEndMs - nowMs) * 0.001);

        if (tauSec >= 60.0) {
            double tauEff = Math.max(1.0, tauSec - twapEffectiveLagSec);
            double invDenom = 1.0 / Math.max(1e-6, sig1s * Math.sqrt(tauEff));
            double pQuoteUp = Math.clamp(normCdf((sQuoteHat - targetTwapOpenUsd) * invDenom), 0.001, 0.999);
            lastModelProbUp = pQuoteUp;
            lastCancelProbUp = (sCancelUpHat == sQuoteHat)
                    ? pQuoteUp
                    : Math.clamp(normCdf((sCancelUpHat - targetTwapOpenUsd) * invDenom), 0.001, 0.999);
            lastCancelProbDown = (sCancelDownHat == sQuoteHat)
                    ? (1.0 - pQuoteUp)
                    : (1.0 - Math.clamp(normCdf((sCancelDownHat - targetTwapOpenUsd) * invDenom), 0.001, 0.999));
        } else {
            long twapStartMs = activeCandleEndMs - TWAP_WINDOW_MS;
            double obsSum = 0.0;
            int obsCount = 0;
            long minSeq = Math.max(1L, pbTotalSeq - PB_RING_CAP + 1L);
            for (long seq = pbTotalSeq; seq >= minSeq; seq--) {
                int slot = (int) (seq & PB_RING_MASK);
                long srcMs = pbRingSrcMs[slot];
                if (srcMs < twapStartMs) {
                    break;
                }
                if (srcMs <= activeCandleEndMs) {
                    obsSum += pbRingPx[slot];
                    obsCount++;
                }
            }

            double elapsedSec = Math.clamp(60.0 - tauSec, 0.0, 60.0);
            double bankedPart = obsCount > 0 ? (elapsedSec * (obsSum / obsCount)) : 0.0;
            double remVar = (sig1s * sig1s * tauSec * tauSec * tauSec) / 10_800.0;
            double floorStd = Math.max(0.05, sigmaFloorTwapUsd * (tauSec / 60.0));
            double invRemStd = 1.0 / Math.sqrt(remVar + floorStd * floorStd);

            double projQuote = obsCount > 0 ? (bankedPart + (tauSec * sQuoteHat)) / 60.0 : sQuoteHat;
            double pQuoteUp = Math.clamp(normCdf((projQuote - targetTwapOpenUsd) * invRemStd), 0.001, 0.999);
            lastModelProbUp = pQuoteUp;

            if (sCancelUpHat == sQuoteHat) {
                lastCancelProbUp = pQuoteUp;
            } else {
                double projCancelUp = obsCount > 0 ? (bankedPart + (tauSec * sCancelUpHat)) / 60.0 : sCancelUpHat;
                lastCancelProbUp = Math.clamp(normCdf((projCancelUp - targetTwapOpenUsd) * invRemStd), 0.001, 0.999);
            }
            if (sCancelDownHat == sQuoteHat) {
                lastCancelProbDown = 1.0 - pQuoteUp;
            } else {
                double projCancelDown = obsCount > 0 ? (bankedPart + (tauSec * sCancelDownHat)) / 60.0 : sCancelDownHat;
                lastCancelProbDown = 1.0 - Math.clamp(normCdf((projCancelDown - targetTwapOpenUsd) * invRemStd), 0.001, 0.999);
            }
        }
    }

    /**
     * Defensively cancels any resting orders that violate the end-of-candle cutoff, net directional imbalance cap,
     * worst-of minimum fair-value edge cushion ({@code keepEdgeMargin} + adverse flow-toxicity margin), or known
     * opposite-side ask — even when the CLOB orderbook quote age exceeds {@code maxQuoteAgeMs}.
     *
     * @param nowMs current timestamp in epoch milliseconds
     */
    private void cancelRiskViolatingRestingSlots(long nowMs) {
        if (context == null || activeCandleEndMs <= 0L || !hasAnyLocalRestingOrder()) {
            return;
        }
        if (!evaluatingQuotes) {
            reconcileLocalSlotsWithEngine(nowMs);
            if (!hasAnyLocalRestingOrder()) {
                return;
            }
        }
        if (shutdownRequested || (activeCandleEndMs - nowMs) < minTauMs) {
            cancelAllSideSlots(true, nowMs);
            cancelAllSideSlots(false, nowMs);
            flushPreparedCancels();
            return;
        }
        double openUp = context.getOpenShares(TradeDirection.UP);
        double openDown = context.getOpenShares(TradeDirection.DOWN);
        int upMaxAddShares = computeMaxAdditionalSideShares(openUp, openDown);
        int downMaxAddShares = computeMaxAdditionalSideShares(openDown, openUp);
        double uUp = computeSideImbalanceRatio(openUp, openDown);
        double uDown = -uUp;

        double pQuoteUp = lastModelProbUp;
        double pCancelUp = Double.isFinite(lastCancelProbUp) ? lastCancelProbUp : pQuoteUp;
        double pCancelDown = Double.isFinite(lastCancelProbDown)
                ? lastCancelProbDown
                : (Double.isFinite(pQuoteUp) ? (1.0 - pQuoteUp) : Double.NaN);
        double freshToxic = resolveFreshSignedToxicSurge(nowMs);
        double advToxicUp = Math.max(0.0, -freshToxic);
        double advToxicDown = Math.max(0.0, freshToxic);

        long bookTsMs = latestBookTimestampMs();
        boolean bookFresh = bookTsMs > 0L
                && (nowMs - bookTsMs) <= maxQuoteAgeMs
                && Double.isFinite(lastBestBidUp) && Double.isFinite(lastBestAskUp)
                && Double.isFinite(lastBestBidDown) && Double.isFinite(lastBestAskDown);
        boolean upFavorableImpulse = false;
        boolean downFavorableImpulse = false;
        boolean hasFreshPeerBidUp = false;
        boolean hasFreshPeerBidDown = false;
        int peerBidCentUp = 0;
        int peerBidCentDown = 0;
        int upBboCapCent = MAX_CENT;
        int downBboCapCent = MAX_CENT;
        int upExodusCeilingCent = MAX_CENT + 1;
        int downExodusCeilingCent = MAX_CENT + 1;
        if (bookFresh) {
            double refSpotUsd = (!Double.isNaN(lastEffectiveFastSpotUsd) && lastEffectiveFastSpotUsd > 0.0)
                    ? lastEffectiveFastSpotUsd
                    : (targetTwapOpenUsd > 0.0 ? targetTwapOpenUsd : 50_000.0);
            double impulseThreshUsd = impulseStepSigmaMult * effectiveSig1sUsd(refSpotUsd);
            double impulse2sUsd = computeFastSpotImpulse2sUsd(nowMs);
            upFavorableImpulse = impulse2sUsd >= impulseThreshUsd;
            downFavorableImpulse = (-impulse2sUsd) >= impulseThreshUsd;

            double peerBidUp = resolvePeerBestBid(TradeDirection.UP, lastBestBidUp);
            double peerBidDown = resolvePeerBestBid(TradeDirection.DOWN, lastBestBidDown);
            hasFreshPeerBidUp = Double.isFinite(peerBidUp);
            hasFreshPeerBidDown = Double.isFinite(peerBidDown);
            peerBidCentUp = hasFreshPeerBidUp ? (int) Math.floor(peerBidUp * 100.0 + 1e-6) : 0;
            peerBidCentDown = hasFreshPeerBidDown ? (int) Math.floor(peerBidDown * 100.0 + 1e-6) : 0;
            double pUpForBbo = Double.isFinite(pQuoteUp) ? pQuoteUp : 0.50;
            upBboCapCent = computeBboCapCent(pUpForBbo, uUp, peerBidCentUp, upFavorableImpulse);
            downBboCapCent = computeBboCapCent(1.0 - pUpForBbo, uDown, peerBidCentDown, downFavorableImpulse);
            upExodusCeilingCent = updateSidePeerExodusState(true, nowMs, peerBidCentUp);
            downExodusCeilingCent = updateSidePeerExodusState(false, nowMs, peerBidCentDown);
        }

        cancelSideRiskViolations(
                true, nowMs, pCancelUp, uUp, advToxicUp, lastBestAskUp, upMaxAddShares,
                hasFreshPeerBidUp, peerBidCentUp, upBboCapCent, upExodusCeilingCent);
        cancelSideRiskViolations(
                false, nowMs, pCancelDown, uDown, advToxicDown, lastBestAskDown, downMaxAddShares,
                hasFreshPeerBidDown, peerBidCentDown, downBboCapCent, downExodusCeilingCent);
        flushPreparedCancels();
    }

    private void cancelSideRiskViolations(
            boolean isUp,
            long nowMs,
            double pCancelSide,
            double uSide,
            double adverseToxicSide,
            double bestAskSide,
            int maxAddShares,
            boolean hasFreshPeerBid,
            int currentPeerBestBidCent,
            int currentBboCapCent,
            int exodusCeilingCent) {
        String[] ids = isUp ? restingUpIds : restingDownIds;
        int[] cents = isUp ? restingUpCents : restingDownCents;
        int[] shares = isUp ? restingUpShares : restingDownShares;
        boolean[] cancelPending = isUp ? cancelPendingUp : cancelPendingDown;
        int[] maxPeerBidCents = isUp ? slotMaxPeerBidUpCents : slotMaxPeerBidDownCents;

        boolean hasFair = Double.isFinite(pCancelSide);
        double effectiveKeepEdge = hasFair ? effectiveKeepEdgeMargin(pCancelSide, uSide, adverseToxicSide) : keepEdgeMargin;
        boolean hasAsk = Double.isFinite(bestAskSide) && bestAskSide > 0.01;
        int strictBelowAskCent = hasAsk ? strictBelowAskCent(bestAskSide) : MAX_CENT;

        int keptShares = 0;
        for (int s = 0; s < ladderLevels; s++) {
            if (ids[s].isEmpty()) {
                continue;
            }
            if (cancelPending[s]) {
                keptShares += shares[s];
                continue;
            }
            int slotCent = cents[s];
            boolean capExceeded = maxAddShares < MIN_CLOB_SHARES || (keptShares + shares[s]) > maxAddShares;
            boolean edgeLost = hasFair && (pCancelSide - (slotCent * 0.01)) < effectiveKeepEdge;
            boolean crossedKnownAsk = hasAsk && slotCent > strictBelowAskCent;
            boolean strandedAbovePeerBid = isSlotStrandedAbovePeerBid(
                    slotCent, maxPeerBidCents[s], hasFreshPeerBid, currentPeerBestBidCent, currentBboCapCent);
            boolean aboveExodusCeiling = slotCent > exodusCeilingCent;
            if (capExceeded || edgeLost || crossedKnownAsk || strandedAbovePeerBid || aboveExodusCeiling) {
                cancelSlot(isUp, s, nowMs);
            }
            keptShares += shares[s];
        }
    }

    private boolean hasAnyLocalRestingOrder() {
        for (int s = 0; s < ladderLevels; s++) {
            if (!restingUpIds[s].isEmpty() || !restingDownIds[s].isEmpty()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Evaluates two-sided {@code BUY}-only {@code GTC_POST_ONLY} ladders on {@code UP} and {@code DOWN},
     * cancelling risk-violating slots unconditionally while gating new order submissions on fresh CLOB quotes.
     *
     * @param nowMs current timestamp in epoch milliseconds
     */
    private void evaluateQuotes(long nowMs) {
        if (context == null || evaluatingQuotes) {
            return;
        }
        evaluatingQuotes = true;
        try {
            reconcileLocalSlotsWithEngine(nowMs);

            if (shutdownRequested) {
                cancelAllSideSlots(true, nowMs);
                cancelAllSideSlots(false, nowMs);
                return;
            }
            if (activeCandleEndMs <= 0L) {
                return;
            }
            long tauMs = activeCandleEndMs - nowMs;
            if (tauMs < minTauMs) {
                cancelAllSideSlots(true, nowMs);
                cancelAllSideSlots(false, nowMs);
                return;
            }
            if (targetTwapOpenUsd <= 0.0 || !Double.isFinite(lastModelProbUp)) {
                cancelRiskViolatingRestingSlots(nowMs);
                return;
            }

            long bookTsMs = latestBookTimestampMs();
            boolean bookFresh = bookTsMs > 0L
                    && (nowMs - bookTsMs) <= maxQuoteAgeMs
                    && Double.isFinite(lastBestBidUp) && Double.isFinite(lastBestAskUp)
                    && Double.isFinite(lastBestBidDown) && Double.isFinite(lastBestAskDown);
            if (tauMs > maxTauMs || !bookFresh) {
                cancelRiskViolatingRestingSlots(nowMs);
                return;
            }

            double pUp = lastModelProbUp;
            double pDown = 1.0 - pUp;
            double pCancelUp = Double.isFinite(lastCancelProbUp) ? lastCancelProbUp : pUp;
            double pCancelDown = Double.isFinite(lastCancelProbDown) ? lastCancelProbDown : pDown;
            double freshToxic = resolveFreshSignedToxicSurge(nowMs);
            double advToxicUp = Math.max(0.0, -freshToxic);
            double advToxicDown = Math.max(0.0, freshToxic);
            double openUp = context.getOpenShares(TradeDirection.UP);
            double openDown = context.getOpenShares(TradeDirection.DOWN);

            int upMaxAddShares = computeMaxAdditionalSideShares(openUp, openDown);
            int downMaxAddShares = computeMaxAdditionalSideShares(openDown, openUp);
            double uUp = computeSideImbalanceRatio(openUp, openDown);
            double uDown = -uUp;

            double refSpotUsd = (!Double.isNaN(lastEffectiveFastSpotUsd) && lastEffectiveFastSpotUsd > 0.0)
                    ? lastEffectiveFastSpotUsd
                    : targetTwapOpenUsd;
            double impulseThreshUsd = impulseStepSigmaMult * effectiveSig1sUsd(refSpotUsd);
            double impulse2sUsd = computeFastSpotImpulse2sUsd(nowMs);
            boolean upFavorableImpulse = impulse2sUsd >= impulseThreshUsd;
            boolean downFavorableImpulse = (-impulse2sUsd) >= impulseThreshUsd;

            double peerBestBidUp = resolvePeerBestBid(TradeDirection.UP, lastBestBidUp);
            double peerBestBidDown = resolvePeerBestBid(TradeDirection.DOWN, lastBestBidDown);
            int peerBestBidCentUp = Double.isFinite(peerBestBidUp) ? (int) Math.floor(peerBestBidUp * 100.0 + 1e-6) : 0;
            int peerBestBidCentDown = Double.isFinite(peerBestBidDown) ? (int) Math.floor(peerBestBidDown * 100.0 + 1e-6) : 0;
            int upExodusCeilingCent = updateSidePeerExodusState(true, nowMs, peerBestBidCentUp);
            int downExodusCeilingCent = updateSidePeerExodusState(false, nowMs, peerBestBidCentDown);

            int upBboCapCent = computeBboCapCent(pUp, uUp, peerBestBidCentUp, upFavorableImpulse);
            int downBboCapCent = computeBboCapCent(pDown, uDown, peerBestBidCentDown, downFavorableImpulse);

            int upRungs = buildDesiredLadderCents(
                    pUp, pCancelUp, uUp, advToxicUp, peerBestBidUp, lastBestAskUp,
                    upMaxAddShares, upBboCapCent, upExodusCeilingCent, desiredUpCents);
            int downRungs = buildDesiredLadderCents(
                    pDown, pCancelDown, uDown, advToxicDown, peerBestBidDown, lastBestAskDown,
                    downMaxAddShares, downBboCapCent, downExodusCeilingCent, desiredDownCents);

            reconcileExistingSideSlots(
                    true, nowMs, pCancelUp, uUp, advToxicUp, peerBestBidUp, lastBestAskUp,
                    upMaxAddShares, upBboCapCent, upExodusCeilingCent, upRungs, desiredUpCents, upRungMatched);
            reconcileExistingSideSlots(
                    false, nowMs, pCancelDown, uDown, advToxicDown, peerBestBidDown, lastBestAskDown,
                    downMaxAddShares, downBboCapCent, downExodusCeilingCent, downRungs, desiredDownCents, downRungMatched);
            flushPreparedCancels();

            double remainingFreeUsd = context.getAccountBalanceUsd();
            int cmdCount = 0;
            cmdCount = appendNewSideOrders(
                    true, nowMs, upMaxAddShares, peerBestBidCentUp, upRungs, desiredUpCents, upRungMatched, remainingFreeUsd, cmdCount);
            double upBatchUsd = sumBatchUsd(cmdCount, 0);
            remainingFreeUsd = Math.max(0.0, remainingFreeUsd - upBatchUsd);

            cmdCount = appendNewSideOrders(
                    false, nowMs, downMaxAddShares, peerBestBidCentDown, downRungs, desiredDownCents, downRungMatched, remainingFreeUsd, cmdCount);

            dispatchPreparedBatch(cmdCount);
        } finally {
            flushPreparedCancels();
            evaluatingQuotes = false;
        }
    }

    /**
     * Computes the maximum additional shares allowed on a side before reaching {@code maxNetImbalanceShares}.
     *
     * @param openSame currently held shares on this side
     * @param openOpp  currently held shares on the opposite side
     * @return remaining net directional share headroom ({@code 0} if below minimum CLOB lot size)
     */
    private int computeMaxAdditionalSideShares(double openSame, double openOpp) {
        double netOpenImb = openSame - openOpp;
        if (netOpenImb >= maxNetImbalanceShares - 0.5) {
            return 0;
        }
        int headroom = (int) Math.floor(maxNetImbalanceShares - netOpenImb + 1e-6);
        return headroom >= MIN_CLOB_SHARES ? headroom : 0;
    }

    /**
     * Computes normalized net directional imbalance ratio {@code u_side = clamp((openSame - openOpp) / maxNetImbalanceShares, -1, +1)}.
     *
     * @param openSame currently held shares on this side
     * @param openOpp  currently held shares on the opposite side
     * @return clamped imbalance ratio in {@code [-1.0, +1.0]}
     */
    private double computeSideImbalanceRatio(double openSame, double openOpp) {
        return Math.clamp((openSame - openOpp) * invMaxNetImbalance, -1.0, 1.0);
    }

    /**
     * Computes the maximum passive BBO anchoring price in integer cents for one side, applying Gamma-adaptive and
     * inventory-skewed BBO offsets and allowing a {@code +1c} step-up on a fresh favorable 2-second fast-spot impulse.
     *
     * @param pFairSide        model quoting fair probability for this side
     * @param uSide            normalized net directional imbalance ratio in {@code [-1.0, +1.0]} for this side
     * @param bestBidCent      current peer-only CLOB best bid truncated to integer cents
     * @param favorableImpulse {@code true} when effective fast spot exhibits a fresh favorable 2s impulse for this side
     * @return maximum BBO-anchored quote price in integer cents
     */
    private int computeBboCapCent(double pFairSide, double uSide, int bestBidCent, boolean favorableImpulse) {
        int passiveOffsetCent = (int) Math.round(
                bboGammaOffsetCents * binaryGammaFactor(pFairSide) + inventoryBboSkewCents * uSide);
        int passiveCapCent = bestBidCent >= minQuotePriceCent
                ? Math.max(minQuotePriceCent, bestBidCent - passiveOffsetCent)
                : bestBidCent;
        if (!favorableImpulse) {
            return passiveCapCent;
        }
        int overweightPenaltyCent = uSide > 0.0 ? (int) Math.round(inventoryBboSkewCents * uSide) : 0;
        int impulseCapCent = bestBidCent >= minQuotePriceCent
                ? Math.max(minQuotePriceCent, bestBidCent + 1 - overweightPenaltyCent)
                : (bestBidCent + 1);
        return Math.max(passiveCapCent, impulseCapCent);
    }

    /**
     * Computes desired passive {@code BUY} ladder prices in integer cents for one side using Gamma-adaptive,
     * inventory-skewed, and flow-toxicity-cushioned fair-value margin, {@code bboCapCent}, and any active L2
     * {@code exodusCeilingCent}, bounded by the full {@code effectiveBaseEdgeMargin} under both {@code pFairSide}
     * and {@code pCancelSide} so every newly submitted rung retains the full {@code hysteresisBand} cushion above
     * the worst-of defensive {@code keepEdgeMargin}.
     *
     * @param pFairSide         model quoting fair probability for this side
     * @param pCancelSide       worst-of defensive fair probability for this side
     * @param uSide             normalized net directional imbalance ratio in {@code [-1.0, +1.0]} for this side
     * @param adverseToxicSide  non-negative adverse aggressive order-flow surge magnitude facing this side
     * @param bestBidSide       current peer-only CLOB best bid for this side
     * @param bestAskSide       current CLOB best ask for this side
     * @param maxAddShares      remaining net directional share headroom on this side
     * @param bboCapCent        maximum BBO-anchored quote price in integer cents from {@link #computeBboCapCent}
     * @param exodusCeilingCent active L2 peer-exodus price ceiling in integer cents ({@code MAX_CENT + 1} when inactive)
     * @param outCents          destination buffer receiving desired rung prices in descending order
     * @return number of valid ladder rungs populated into {@code outCents}
     */
    private int buildDesiredLadderCents(
            double pFairSide,
            double pCancelSide,
            double uSide,
            double adverseToxicSide,
            double bestBidSide,
            double bestAskSide,
            int maxAddShares,
            int bboCapCent,
            int exodusCeilingCent,
            int[] outCents) {
        for (int i = 0; i < MAX_LADDER_SLOTS; i++) {
            outCents[i] = 0;
        }
        if (maxAddShares < MIN_CLOB_SHARES || bestAskSide <= 0.01 || bestBidSide <= 0.0) {
            return 0;
        }
        int strictBelowAskCent = strictBelowAskCent(bestAskSide);
        double quoteMaxPx = pFairSide - effectiveBaseEdgeMargin(pFairSide, uSide, adverseToxicSide);
        double cancelEntryMaxPx = pCancelSide - effectiveBaseEdgeMargin(pCancelSide, uSide, adverseToxicSide);
        double effectiveCancelKeepEdge = effectiveKeepEdgeMargin(pCancelSide, uSide, adverseToxicSide);
        int fairBidCent = (int) Math.floor(Math.min(quoteMaxPx, cancelEntryMaxPx) * 100.0 + 1e-9);
        if (fairBidCent >= minQuotePriceCent && (pCancelSide - (fairBidCent * 0.01)) < effectiveCancelKeepEdge) {
            fairBidCent--;
        }
        int bestBidCent = (int) Math.floor(bestBidSide * 100.0 + 1e-6);
        int topCent = Math.min(
                exodusCeilingCent,
                Math.min(strictBelowAskCent, Math.min(maxQuotePriceCent, Math.min(fairBidCent, bboCapCent))));
        int minAllowedCent = Math.max(minQuotePriceCent, bestBidCent - maxBidOffsetCents);
        if (topCent < minAllowedCent) {
            return 0;
        }

        int count = 0;
        for (int r = 0; r < ladderLevels; r++) {
            int c = topCent - r * ladderStepCents;
            if (c < minAllowedCent) {
                break;
            }
            outCents[count++] = c;
        }
        return count;
    }

    /**
     * Updates per-slot observed peer depth peaks and observed peer BBO highs for {@code side}, and returns the active
     * peer-exodus price ceiling in cents ({@code MAX_CENT + 1} when no level is currently suppressed).
     */
    private int updateSidePeerExodusState(boolean isUp, long nowMs, int currentPeerBestBidCent) {
        TradeDirection side = isUp ? TradeDirection.UP : TradeDirection.DOWN;
        String[] ids = isUp ? restingUpIds : restingDownIds;
        int[] cents = isUp ? restingUpCents : restingDownCents;
        boolean[] cancelPending = isUp ? cancelPendingUp : cancelPendingDown;
        double[] peakPeer = isUp ? slotPeakPeerUpShares : slotPeakPeerDownShares;
        int[] maxPeerBidCents = isUp ? slotMaxPeerBidUpCents : slotMaxPeerBidDownCents;

        int ceilingCent = isUp ? exodusCeilingCentUp : exodusCeilingCentDown;
        long ceilingTs = isUp ? exodusCeilingTsUpMs : exodusCeilingTsDownMs;
        if (ceilingCent <= MAX_CENT) {
            boolean expired = nowMs < ceilingTs || (nowMs - ceilingTs) > PEER_EXODUS_COOLDOWN_MS;
            boolean replenished = false;
            if (!expired && peerExodusEnabled && (ceilingCent + 1) <= MAX_CENT) {
                double evacuatedLevelDepth = context.getPeerRestingDepthAtTick(side, true, (ceilingCent + 1) * 100);
                replenished = Double.isFinite(evacuatedLevelDepth) && evacuatedLevelDepth >= peerExodusMinPeakShares;
            }
            if (expired || replenished) {
                ceilingCent = MAX_CENT + 1;
                ceilingTs = 0L;
            }
        }

        for (int s = 0; s < ladderLevels; s++) {
            if (ids[s].isEmpty() || cancelPending[s]) {
                continue;
            }
            if (currentPeerBestBidCent > maxPeerBidCents[s]) {
                maxPeerBidCents[s] = currentPeerBestBidCent;
            }
            if (!peerExodusEnabled) {
                continue;
            }
            int slotCent = cents[s];
            if (slotCent <= 0) {
                continue;
            }
            double peerDepth = context.getPeerRestingDepthAtTick(side, true, slotCent * 100);
            if (!Double.isFinite(peerDepth) || peerDepth < 0.0) {
                continue;
            }
            double peak = peakPeer[s];
            if (peerDepth > peak) {
                peak = peerDepth;
                peakPeer[s] = peak;
            }
            if (peak >= peerExodusMinPeakShares
                    && peerDepth <= (peak * peerExodusKeepFraction + 1e-6)
                    && peerDepth <= (peerExodusMinRemainingShares + 1e-6)) {
                int newCeiling = Math.max(0, slotCent - 1);
                if (newCeiling < ceilingCent) {
                    ceilingCent = newCeiling;
                }
                ceilingTs = nowMs;
            }
        }

        if (isUp) {
            exodusCeilingCentUp = ceilingCent;
            exodusCeilingTsUpMs = ceilingTs;
        } else {
            exodusCeilingCentDown = ceilingCent;
            exodusCeilingTsDownMs = ceilingTs;
        }
        return ceilingCent;
    }

    private boolean isSlotStrandedAbovePeerBid(
            int slotCent,
            int maxObservedPeerBidCent,
            boolean hasPeerBid,
            int currentPeerBestBidCent,
            int currentBboCapCent) {
        if (!cancelStrandedAbovePeerBid || !hasPeerBid) {
            return false;
        }
        if (currentPeerBestBidCent <= 0) {
            return true;
        }
        int allowedPeerCeilingCent = Math.max(currentPeerBestBidCent, currentBboCapCent);
        return currentPeerBestBidCent < maxObservedPeerBidCent && slotCent > allowedPeerCeilingCent;
    }

    /**
     * Reconciles existing resting slots on one side against desired ladder rungs in two deterministic passes
     * (pass 1: risk/range/peer-exodus cancellations and exact rung matches; pass 2: roll-up or hysteresis FIFO retention).
     */
    private void reconcileExistingSideSlots(
            boolean isUp,
            long nowMs,
            double pCancelSide,
            double uSide,
            double adverseToxicSide,
            double bestBidSide,
            double bestAskSide,
            int maxAddShares,
            int currentBboCapCent,
            int exodusCeilingCent,
            int rungCount,
            int[] targetCents,
            boolean[] rungMatched) {
        for (int i = 0; i < MAX_LADDER_SLOTS; i++) {
            rungMatched[i] = false;
            slotPassHandledScratch[i] = false;
        }
        String[] ids = isUp ? restingUpIds : restingDownIds;
        int[] cents = isUp ? restingUpCents : restingDownCents;
        int[] shares = isUp ? restingUpShares : restingDownShares;
        boolean[] cancelPending = isUp ? cancelPendingUp : cancelPendingDown;
        int[] maxPeerBidCents = isUp ? slotMaxPeerBidUpCents : slotMaxPeerBidDownCents;
        long lastSubmitMs = isUp ? lastSubmitUpMs : lastSubmitDownMs;

        int strictBelowAskCent = strictBelowAskCent(bestAskSide);
        boolean hasPeerBid = Double.isFinite(bestBidSide);
        int bestBidCent = hasPeerBid ? (int) Math.floor(bestBidSide * 100.0 + 1e-6) : 0;
        int minAllowedCent = Math.max(minQuotePriceCent, bestBidCent - maxBidOffsetCents);
        double effectiveKeepEdge = effectiveKeepEdgeMargin(pCancelSide, uSide, adverseToxicSide);
        boolean cooldownReady = (nowMs - lastSubmitMs) >= requoteCooldownMs;

        int keptShares = 0;
        for (int s = 0; s < ladderLevels; s++) {
            if (ids[s].isEmpty()) {
                slotPassHandledScratch[s] = true;
                continue;
            }
            if (cancelPending[s]) {
                keptShares += shares[s];
                slotPassHandledScratch[s] = true;
                continue;
            }

            int slotCent = cents[s];
            double slotPx = slotCent * 0.01;
            boolean capExceeded = maxAddShares < MIN_CLOB_SHARES || (keptShares + shares[s]) > maxAddShares;
            boolean crossedOrAboveMax = slotCent > strictBelowAskCent || slotCent > maxQuotePriceCent;
            boolean edgeLost = (pCancelSide - slotPx) < effectiveKeepEdge;
            boolean tooDeep = slotCent < (minAllowedCent - 1);
            boolean strandedAbovePeerBid = isSlotStrandedAbovePeerBid(
                    slotCent, maxPeerBidCents[s], hasPeerBid, bestBidCent, currentBboCapCent);
            boolean aboveExodusCeiling = slotCent > exodusCeilingCent;

            if (capExceeded || crossedOrAboveMax || edgeLost || tooDeep || strandedAbovePeerBid || aboveExodusCeiling) {
                cancelSlot(isUp, s, nowMs);
                keptShares += shares[s];
                slotPassHandledScratch[s] = true;
                continue;
            }

            int exactRung = -1;
            for (int r = 0; r < rungCount; r++) {
                if (!rungMatched[r] && targetCents[r] == slotCent) {
                    exactRung = r;
                    break;
                }
            }
            if (exactRung >= 0) {
                rungMatched[exactRung] = true;
                keptShares += shares[s];
                slotPassHandledScratch[s] = true;
            } else {
                keptShares += shares[s];
            }
        }

        for (int s = 0; s < ladderLevels; s++) {
            if (slotPassHandledScratch[s]) {
                continue;
            }
            int slotCent = cents[s];
            if (rungCount > 0 && (targetCents[0] - slotCent) >= 2 && cooldownReady) {
                cancelSlot(isUp, s, nowMs);
            } else {
                for (int r = 0; r < rungCount; r++) {
                    if (!rungMatched[r] && (Math.abs(targetCents[r] - slotCent) <= 1 || slotCent > targetCents[r])) {
                        rungMatched[r] = true;
                        break;
                    }
                }
            }
        }
    }

    /**
     * Populates {@code batchSubmitScratch} with {@code GTC_POST_ONLY} {@code BUY} orders for unmatched ladder rungs.
     */
    private int appendNewSideOrders(
            boolean isUp,
            long nowMs,
            int maxAddShares,
            int currentPeerBestBidCent,
            int rungCount,
            int[] targetCents,
            boolean[] rungMatched,
            double availableUsd,
            int cmdCount) {
        if (rungCount <= 0 || maxAddShares < MIN_CLOB_SHARES || availableUsd <= 0.0) {
            return cmdCount;
        }
        TradeDirection side = isUp ? TradeDirection.UP : TradeDirection.DOWN;
        String[] ids = isUp ? restingUpIds : restingDownIds;
        int[] cents = isUp ? restingUpCents : restingDownCents;
        int[] shares = isUp ? restingUpShares : restingDownShares;
        boolean[] cancelPending = isUp ? cancelPendingUp : cancelPendingDown;
        long[] cancelReqMs = isUp ? cancelReqUpMs : cancelReqDownMs;
        double[] peakPeerShares = isUp ? slotPeakPeerUpShares : slotPeakPeerDownShares;
        int[] maxPeerBidCents = isUp ? slotMaxPeerBidUpCents : slotMaxPeerBidDownCents;
        long lastSubmitMs = isUp ? lastSubmitUpMs : lastSubmitDownMs;

        int occupiedShares = 0;
        int highestKeptCent = 0;
        for (int s = 0; s < ladderLevels; s++) {
            if (!ids[s].isEmpty()) {
                occupiedShares += shares[s];
                if (!cancelPending[s] && cents[s] > highestKeptCent) {
                    highestKeptCent = cents[s];
                }
            }
        }

        int remShareHeadroom = maxAddShares - occupiedShares;
        if (remShareHeadroom < MIN_CLOB_SHARES) {
            return cmdCount;
        }

        boolean cooldownReady = (nowMs - lastSubmitMs) >= requoteCooldownMs;
        double remUsd = availableUsd;

        for (int r = 0; r < rungCount; r++) {
            if (rungMatched[r]) {
                continue;
            }
            if (remShareHeadroom < MIN_CLOB_SHARES) {
                break;
            }
            int priceCent = targetCents[r];
            if (highestKeptCent > 0 && priceCent > highestKeptCent && !cooldownReady) {
                continue;
            }
            int freeSlot = findFreeSlot(ids);
            if (freeSlot < 0) {
                break;
            }
            double unitPx = priceCent * 0.01;
            int affordable = (int) Math.floor((remUsd + 1e-6) / unitPx);
            int orderSh = Math.min(lotShares, Math.min(remShareHeadroom, affordable));
            if (orderSh < MIN_CLOB_SHARES) {
                continue;
            }

            String cid = "pm5-" + (isUp ? "u-" : "d-") + (++orderSequence);
            ids[freeSlot] = cid;
            cents[freeSlot] = priceCent;
            shares[freeSlot] = orderSh;
            cancelPending[freeSlot] = false;
            cancelReqMs[freeSlot] = 0L;
            double initPeerDepth = peerExodusEnabled
                    ? context.getPeerRestingDepthAtTick(side, true, priceCent * 100)
                    : 0.0;
            peakPeerShares[freeSlot] = (Double.isFinite(initPeerDepth) && initPeerDepth > 0.0) ? initPeerDepth : 0.0;
            maxPeerBidCents[freeSlot] = Math.max(0, currentPeerBestBidCent);
            if (isUp) {
                lastSubmitUpMs = nowMs;
            } else {
                lastSubmitDownMs = nowMs;
            }

            BigDecimal priceBd = CENT_PRICE_CACHE[priceCent];
            BigDecimal sizeBd = orderSh <= MAX_CACHED_SHARES ? SHARE_SIZE_CACHE[orderSh] : BigDecimal.valueOf(orderSh);
            batchSubmitScratch[cmdCount++] = new OrderCommand(
                    cid,
                    defaultMarketId,
                    isUp ? upToken : downToken,
                    config.timeframe(),
                    "BUY",
                    priceBd,
                    sizeBd,
                    OrderType.GTC_POST_ONLY
            );

            remShareHeadroom -= orderSh;
            remUsd = Math.max(0.0, remUsd - (orderSh * unitPx));
        }
        return cmdCount;
    }

    private int findFreeSlot(String[] ids) {
        for (int s = 0; s < ladderLevels; s++) {
            if (ids[s].isEmpty()) {
                return s;
            }
        }
        return -1;
    }

    private void cancelSlot(boolean isUp, int slotIdx, long nowMs) {
        String[] ids = isUp ? restingUpIds : restingDownIds;
        boolean[] cancelPending = isUp ? cancelPendingUp : cancelPendingDown;
        long[] cancelReqMs = isUp ? cancelReqUpMs : cancelReqDownMs;
        if (!ids[slotIdx].isEmpty() && !cancelPending[slotIdx]) {
            cancelPending[slotIdx] = true;
            cancelReqMs[slotIdx] = nowMs;
            if (pendingBatchCancelCount >= batchCancelScratch.length) {
                flushPreparedCancels();
            }
            batchCancelScratch[pendingBatchCancelCount++] = ids[slotIdx];
        }
    }

    private void cancelAllSideSlots(boolean isUp, long nowMs) {
        for (int s = 0; s < MAX_LADDER_SLOTS; s++) {
            cancelSlot(isUp, s, nowMs);
        }
    }

    /**
     * Flushes all staged slot cancellations accumulated during the current evaluation pass as a single
     * {@code cancelOrder} (for 1 slot) or atomic {@code cancelOrders} batch (for 2..8 slots) without heap List builders,
     * clearing scratch references prior to router dispatch so synchronous callback re-entrancy remains safe.
     */
    private void flushPreparedCancels() {
        int count = pendingBatchCancelCount;
        if (count <= 0) {
            return;
        }
        pendingBatchCancelCount = 0;
        String c0 = batchCancelScratch[0];
        batchCancelScratch[0] = null;
        if (count == 1) {
            context.getExecutionRouter().cancelOrder(c0);
            return;
        }
        String c1 = batchCancelScratch[1];
        batchCancelScratch[1] = null;
        if (count == 2) {
            context.getExecutionRouter().cancelOrders(List.of(c0, c1));
            return;
        }
        String c2 = batchCancelScratch[2];
        batchCancelScratch[2] = null;
        if (count == 3) {
            context.getExecutionRouter().cancelOrders(List.of(c0, c1, c2));
            return;
        }
        String c3 = batchCancelScratch[3];
        batchCancelScratch[3] = null;
        if (count == 4) {
            context.getExecutionRouter().cancelOrders(List.of(c0, c1, c2, c3));
            return;
        }
        String c4 = batchCancelScratch[4];
        batchCancelScratch[4] = null;
        if (count == 5) {
            context.getExecutionRouter().cancelOrders(List.of(c0, c1, c2, c3, c4));
            return;
        }
        String c5 = batchCancelScratch[5];
        batchCancelScratch[5] = null;
        if (count == 6) {
            context.getExecutionRouter().cancelOrders(List.of(c0, c1, c2, c3, c4, c5));
            return;
        }
        String c6 = batchCancelScratch[6];
        batchCancelScratch[6] = null;
        if (count == 7) {
            context.getExecutionRouter().cancelOrders(List.of(c0, c1, c2, c3, c4, c5, c6));
            return;
        }
        String c7 = batchCancelScratch[7];
        batchCancelScratch[7] = null;
        context.getExecutionRouter().cancelOrders(List.of(c0, c1, c2, c3, c4, c5, c6, c7));
    }

    /**
     * Synchronizes local slot tracking arrays against {@link StrategyContext#getOpenOrders()} whenever counts diverge
     * or an in-flight cancel exceeds {@code CANCEL_WATCHDOG_MS}.
     */
    private void reconcileLocalSlotsWithEngine(long nowMs) {
        int engineOpenCount = context.getOpenOrderCount();
        if (engineOpenCount == 0) {
            clearAllLocalSlots();
            return;
        }
        int localCount = 0;
        boolean watchdogExpired = false;
        for (int s = 0; s < ladderLevels; s++) {
            if (!restingUpIds[s].isEmpty()) {
                localCount++;
                if (cancelPendingUp[s] && cancelReqUpMs[s] > 0L && (nowMs - cancelReqUpMs[s]) > CANCEL_WATCHDOG_MS) {
                    watchdogExpired = true;
                }
            }
            if (!restingDownIds[s].isEmpty()) {
                localCount++;
                if (cancelPendingDown[s] && cancelReqDownMs[s] > 0L && (nowMs - cancelReqDownMs[s]) > CANCEL_WATCHDOG_MS) {
                    watchdogExpired = true;
                }
            }
        }
        if (localCount == engineOpenCount && !watchdogExpired) {
            return;
        }
        List<OpenOrder> openOrders = context.getOpenOrders();
        syncSideWithEngineOrders(
                openOrders, restingUpIds, restingUpCents, restingUpShares, cancelPendingUp, cancelReqUpMs,
                slotPeakPeerUpShares, slotMaxPeerBidUpCents);
        syncSideWithEngineOrders(
                openOrders, restingDownIds, restingDownCents, restingDownShares, cancelPendingDown, cancelReqDownMs,
                slotPeakPeerDownShares, slotMaxPeerBidDownCents);
    }

    private void syncSideWithEngineOrders(
            List<OpenOrder> openOrders,
            String[] ids,
            int[] cents,
            int[] shares,
            boolean[] cancelPending,
            long[] cancelReqMs,
            double[] peakPeerShares,
            int[] maxPeerBidCents) {
        for (int s = 0; s < ladderLevels; s++) {
            String cid = ids[s];
            if (cid.isEmpty()) {
                continue;
            }
            boolean found = false;
            for (int i = 0, n = openOrders.size(); i < n; i++) {
                OpenOrder o = openOrders.get(i);
                if (cid.equals(o.clientOrderId())) {
                    found = true;
                    shares[s] = Math.max(0, (int) Math.round(o.remainingShares()));
                    break;
                }
            }
            if (!found) {
                ids[s] = "";
                cents[s] = 0;
                shares[s] = 0;
                cancelPending[s] = false;
                cancelReqMs[s] = 0L;
                peakPeerShares[s] = 0.0;
                maxPeerBidCents[s] = 0;
            }
        }
    }

    private void clearAllLocalSlots() {
        for (int i = 0; i < pendingBatchCancelCount; i++) {
            batchCancelScratch[i] = null;
        }
        pendingBatchCancelCount = 0;
        for (int s = 0; s < MAX_LADDER_SLOTS; s++) {
            restingUpIds[s] = "";
            restingUpCents[s] = 0;
            restingUpShares[s] = 0;
            cancelPendingUp[s] = false;
            cancelReqUpMs[s] = 0L;
            slotPeakPeerUpShares[s] = 0.0;
            slotMaxPeerBidUpCents[s] = 0;

            restingDownIds[s] = "";
            restingDownCents[s] = 0;
            restingDownShares[s] = 0;
            cancelPendingDown[s] = false;
            cancelReqDownMs[s] = 0L;
            slotPeakPeerDownShares[s] = 0.0;
            slotMaxPeerBidDownCents[s] = 0;
        }
    }

    private double sumBatchUsd(int endExclusive, int startInclusive) {
        double sum = 0.0;
        for (int i = startInclusive; i < endExclusive; i++) {
            OrderCommand cmd = batchSubmitScratch[i];
            if (cmd != null) {
                sum += cmd.size().doubleValue() * cmd.price().doubleValue();
            }
        }
        return sum;
    }

    private void dispatchPreparedBatch(int cmdCount) {
        if (cmdCount <= 0) {
            return;
        }
        OrderCommand c0 = batchSubmitScratch[0];
        batchSubmitScratch[0] = null;
        if (cmdCount == 1) {
            context.getExecutionRouter().submitOrder(c0);
            return;
        }
        OrderCommand c1 = batchSubmitScratch[1];
        batchSubmitScratch[1] = null;
        if (cmdCount == 2) {
            context.getExecutionRouter().submitOrders(List.of(c0, c1));
            return;
        }
        OrderCommand c2 = batchSubmitScratch[2];
        batchSubmitScratch[2] = null;
        if (cmdCount == 3) {
            context.getExecutionRouter().submitOrders(List.of(c0, c1, c2));
            return;
        }
        OrderCommand c3 = batchSubmitScratch[3];
        batchSubmitScratch[3] = null;
        if (cmdCount == 4) {
            context.getExecutionRouter().submitOrders(List.of(c0, c1, c2, c3));
            return;
        }
        OrderCommand c4 = batchSubmitScratch[4];
        batchSubmitScratch[4] = null;
        if (cmdCount == 5) {
            context.getExecutionRouter().submitOrders(List.of(c0, c1, c2, c3, c4));
            return;
        }
        OrderCommand c5 = batchSubmitScratch[5];
        batchSubmitScratch[5] = null;
        if (cmdCount == 6) {
            context.getExecutionRouter().submitOrders(List.of(c0, c1, c2, c3, c4, c5));
            return;
        }
        OrderCommand c6 = batchSubmitScratch[6];
        batchSubmitScratch[6] = null;
        if (cmdCount == 7) {
            context.getExecutionRouter().submitOrders(List.of(c0, c1, c2, c3, c4, c5, c6));
            return;
        }
        OrderCommand c7 = batchSubmitScratch[7];
        batchSubmitScratch[7] = null;
        context.getExecutionRouter().submitOrders(List.of(c0, c1, c2, c3, c4, c5, c6, c7));
    }

    private long latestBookTimestampMs() {
        long best = lastQuoteTsMs;
        if (context != null) {
            long upSrv = context.getLastBookServerTimestampMs(TradeDirection.UP);
            long dnSrv = context.getLastBookServerTimestampMs(TradeDirection.DOWN);
            if (upSrv > best) {
                best = upSrv;
            }
            if (dnSrv > best) {
                best = dnSrv;
            }
        }
        return best;
    }

    private double effectiveSig1sUsd(double refSpotUsd) {
        double floorUsd = Math.max(1e-4, refSpotUsd * minSigma1sRatio);
        return (!Double.isNaN(latestSigma1sUsd) && latestSigma1sUsd > floorUsd) ? latestSigma1sUsd : floorUsd;
    }

    private void recordFastSpotSample(long tsMs, double priceUsd) {
        if (fmRingLen > 0) {
            int lastIdx = (fmRingHead + fmRingLen - 1) & FM_RING_MASK;
            if (fmRingTs[lastIdx] == tsMs) {
                fmRingPx[lastIdx] = priceUsd;
                return;
            }
        }
        if (fmRingLen == FM_RING_CAP) {
            fmRingHead = (fmRingHead + 1) & FM_RING_MASK;
            fmRingLen--;
        }
        int tail = (fmRingHead + fmRingLen) & FM_RING_MASK;
        fmRingTs[tail] = tsMs;
        fmRingPx[tail] = priceUsd;
        fmRingLen++;
    }

    private double effectiveBaseEdgeMargin(double pFairSide, double uSide, double adverseToxicSide) {
        double invShift = uSide >= 0.0 ? (overweightEdgeSkew * uSide) : (underweightEdgeSkew * uSide);
        double toxicAdd = adverseToxicSide > 0.0 ? Math.min(MAX_TOXIC_EDGE_ADD, toxicFlowEdgeSkew * adverseToxicSide) : 0.0;
        return Math.max(0.0, baseEdgeMargin + gammaEdgeMargin * binaryGammaFactor(pFairSide) + invShift + toxicAdd);
    }

    private double effectiveKeepEdgeMargin(double pFairSide, double uSide, double adverseToxicSide) {
        return effectiveBaseEdgeMargin(pFairSide, uSide, adverseToxicSide) - hysteresisBand;
    }

    private double resolveFreshCrossVenueLeadUsd(long nowMs) {
        if (!flowToxicityEnabled
                || lastFlowToxicityMs <= 0L
                || nowMs < lastFlowToxicityMs
                || (nowMs - lastFlowToxicityMs) > FLOW_TOXICITY_MAX_STALE_MS) {
            return 0.0;
        }
        return lastCrossVenueLeadUsd;
    }

    private double resolveFreshSignedToxicSurge(long nowMs) {
        if (!flowToxicityEnabled
                || toxicFlowEdgeSkew <= 0.0
                || lastFlowToxicityMs <= 0L
                || nowMs < lastFlowToxicityMs
                || (nowMs - lastFlowToxicityMs) > FLOW_TOXICITY_MAX_STALE_MS) {
            return 0.0;
        }
        return lastSignedToxicSurge;
    }

    private static double binaryGammaFactor(double pFairSide) {
        return Math.clamp(4.0 * pFairSide * (1.0 - pFairSide), 0.0, 1.0);
    }

    /**
     * Computes the signed 2-second effective fast-spot move {@code S_eff(now) - S_eff(now - 2s)} without allocations.
     */
    private double computeFastSpotImpulse2sUsd(long nowMs) {
        if (fmRingLen == 0 || Double.isNaN(lastEffectiveFastSpotUsd) || (nowMs - lastFastSpotMs) > IMPULSE_MAX_STALE_MS) {
            return 0.0;
        }
        long targetTs = nowMs - IMPULSE_LOOKBACK_MS;
        double fallbackRecentPx = Double.NaN;
        for (int k = fmRingLen - 1; k >= 0; k--) {
            int idx = (fmRingHead + k) & FM_RING_MASK;
            long ts = fmRingTs[idx];
            if (ts <= targetTs) {
                if ((targetTs - ts) <= IMPULSE_MAX_LAG_MS) {
                    return lastEffectiveFastSpotUsd - fmRingPx[idx];
                }
                break;
            }
            if ((nowMs - ts) >= 200L) {
                fallbackRecentPx = fmRingPx[idx];
            }
        }
        return !Double.isNaN(fallbackRecentPx) ? (lastEffectiveFastSpotUsd - fallbackRecentPx) : 0.0;
    }

    /**
     * Looks up the latest recorded fast direct-USD spot price at or before {@code targetTsMs} within {@code maxLagMs}.
     */
    private double lookupFastSpotWithinWindow(long targetTsMs, long maxLagMs) {
        if (fmRingLen == 0) {
            return Double.NaN;
        }
        for (int k = fmRingLen - 1; k >= 0; k--) {
            int idx = (fmRingHead + k) & FM_RING_MASK;
            long ts = fmRingTs[idx];
            if (ts <= targetTsMs) {
                return (targetTsMs - ts) <= maxLagMs ? fmRingPx[idx] : Double.NaN;
            }
        }
        return Double.NaN;
    }

    /**
     * Resolves peer-only best bid for {@code side}, excluding our own resting {@code LIVE} quotes on {@code /ws/market}
     * while falling back to {@code rawBestBid} in unbacked synthetic contexts.
     */
    private double resolvePeerBestBid(TradeDirection side, double rawBestBid) {
        if (context == null || !Double.isFinite(rawBestBid) || rawBestBid <= 0.0) {
            return rawBestBid;
        }
        double peerBid = context.getPeerBestBid(side);
        return Double.isNaN(peerBid) ? rawBestBid : peerBid;
    }

    private static int strictBelowAskCent(double bestAsk) {
        return Math.min(MAX_CENT, (int) Math.ceil(bestAsk * 100.0 - 1e-6) - 1);
    }

    /**
     * Fast allocation-free standard normal CDF {@code Phi(z)} (Abramowitz &amp; Stegun 7.1.26, error {@code < 1.5e-7}).
     */
    private static double normCdf(double z) {
        if (z <= -8.0) {
            return 0.0;
        }
        if (z >= 8.0) {
            return 1.0;
        }
        double x = Math.abs(z) * 0.7071067811865475; // |z| / sqrt(2)
        double t = 1.0 / (1.0 + 0.3275911 * x);
        double poly = (((((1.061405429 * t - 1.453152027) * t) + 1.421413741) * t - 0.284496736) * t + 0.254829592) * t;
        double erf = 1.0 - poly * Math.exp(-x * x);
        return z >= 0.0 ? 0.5 * (1.0 + erf) : 0.5 * (1.0 - erf);
    }
}
