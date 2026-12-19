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
 *       opening 60s TWAP strike {@code K} using analytically continuous effective TWAP variance
 *       {@code sigma_1s^2 * max(1, tau - twapEffectiveLagSec) + sigmaFloorTwapUsd^2} (joining smoothly at
 *       {@code tau = 60s} when {@code twapEffectiveLagSec = 40s}) and realized volatility floor {@code minSigma1sBps}
 *       for {@code tau >= 60s}, and progressively locks in observed Chainlink {@code price_crypto} ticks inside
 *       {@code [tEnd - 60s, t]} with analytic remaining variance {@code sigma_1s^2 * tau^3 / 10_800} for {@code tau < 60s}.</li>
 *   <li><b>Peer-Only Polymarket L2 Mid &amp; {@code OBI_300} Downward-Only Anchoring + Dual-Trigger Cancel</b>:
 *       Synthesizes manipulation-resistant peer-only Polymarket fair value from both complementary peer best bids
 *       ({@code b_peer,Up = peerBidUp}, {@code a_peer,Up = 1 - peerBidDown}) tilted by 3-cent decayed peer orderbook
 *       imbalance ({@code OBI_300}) and applies strictly one-sided worst-of downward anchoring
 *       ({@code min(P_model, (1 - w_mkt) * P_model + w_mkt * P_mkt, P_mkt + maxOverMidMargin)} &mdash; never pulling
 *       valuation upward above {@code P_gauss} into stale books). Defensive cancellation uses a continuous Dual-Trigger
 *       minimum of market-anchored fair value, 2-second unpriced CEX-drop EMA, and per-slot entry CEX shock.</li>
 *   <li><b>Gamma-Adaptive Peer-Only {@code best_bid} Anchoring &amp; Fair-Value Cushion</b>: Scales both entry and keep
 *       fair-value margins by binary Gamma {@code 4 * P_fair * (1 - P_fair)} and anchors passive ladders
 *       {@code max(0, round(bboGammaOffsetCents * 4 * P_fair * (1 - P_fair) + inventoryBboSkewCents * u_side))} cents
 *       below peer-only {@code best_bid} (excluding own {@code LIVE} resting quotes via
 *       {@link StrategyContext#getPeerBestBid(TradeDirection)} so {@code LIVE}, {@code PAPER}, and {@code BACKTEST}
 *       share identical BBO anchoring without self-stepping, while retaining raw {@code best_ask} for CTF complement
 *       {@code POST_ONLY} non-crossing safety), optionally stepping {@code +1c} above peer {@code best_bid} when
 *       {@code impulseStepSigmaMult > 0} and a fresh favorable 2-second fast-spot impulse occurs.</li>
 *   <li><b>Gamma-Scaled Asymmetric Inventory Price Skew</b>: Shifts fair-value margins with normalized net directional
 *       imbalance {@code u_side = clamp((Q_same - Q_opp) / maxNetImbalanceShares, -1, +1)} &mdash; demanding full
 *       {@code overweightEdgeSkew} in high-Gamma ATM zones while tapering down toward {@code 0.15 * overweightEdgeSkew}
 *       in deep wings ({@code 0.01..0.14} / {@code 0.86..0.99}) to unlock wing liquidity, weighting
 *       {@code underweightEdgeSkew} by {@code (1 - gamma)} so ATM falling knives never slash required edge, clamping
 *       {@code effectiveKeepEdgeMargin >= 0.0}, and preventing negative passive BBO offsets when underweight.</li>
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
    private static final long CANCEL_WATCHDOG_MS = 15_000L;
    private static final double BASIS_EMA_ALPHA = 0.12;
    private static final double PROACTIVE_CEX_MOVE_SIGMA_MULT = 0.35;
    private static final double PROACTIVE_TOXIC_EDGE_STEP = 0.005;
    private static final double MAX_TOXIC_EDGE_ADD = 0.15;
    private static final double MAX_MARKET_MID_SPREAD = 0.12;
    private static final int OBI_WINDOW_TICKS = 300;
    private static final double OBI_DECAY_TICKS = 100.0;
    private static final double OBI_PRIOR_SHARES = 25.0;
    private static final double CEX_DELTA_EMA_TAU_MS = 2_000.0;
    private static final double WING_OVERWEIGHT_INV_FLOOR = 0.15;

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
    private final double marketMidWeight;
    private final double maxOverMidMargin;
    private final double obiMicropriceScale;
    private final boolean marketAnchoringEnabled;
    private final boolean cancelStrandedAbovePeerBid;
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
    private final int[] slotMaxPeerBidUpCents = new int[MAX_LADDER_SLOTS];
    private final double[] slotEntryModelProbUp = new double[MAX_LADDER_SLOTS];
    private final double[] slotEntryEffProbUp = new double[MAX_LADDER_SLOTS];
    private long lastSubmitUpMs = -60_000L;

    private final String[] restingDownIds = new String[MAX_LADDER_SLOTS];
    private final int[] restingDownCents = new int[MAX_LADDER_SLOTS];
    private final int[] restingDownShares = new int[MAX_LADDER_SLOTS];
    private final boolean[] cancelPendingDown = new boolean[MAX_LADDER_SLOTS];
    private final long[] cancelReqDownMs = new long[MAX_LADDER_SLOTS];
    private final int[] slotMaxPeerBidDownCents = new int[MAX_LADDER_SLOTS];
    private final double[] slotEntryModelProbDown = new double[MAX_LADDER_SLOTS];
    private final double[] slotEntryEffProbDown = new double[MAX_LADDER_SLOTS];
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
    private double cancelProbEmaUp = Double.NaN;
    private double cancelProbEmaDown = Double.NaN;
    private long lastCancelEmaTsMs = 0L;
    private double mktProbEmaUp = Double.NaN;
    private long lastMktEmaTsMs = 0L;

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
        this.marketMidWeight = unwrapped.marketMidWeight();
        this.maxOverMidMargin = unwrapped.maxOverMidMargin();
        this.obiMicropriceScale = unwrapped.obiMicropriceScale();
        this.marketAnchoringEnabled = this.marketMidWeight > 0.0 || this.maxOverMidMargin < 0.999;
        this.cancelStrandedAbovePeerBid = unwrapped.cancelStrandedAbovePeerBid();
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
            Log.infof("Initialized %s (tf=%s, tau=[%d..%d ms], price=[%.2f..%.2f], edge=%.3f/%.3f+gamma=%.3f, bboGammaOff=%.2fc, impSig=%.2f, invSkew=+%.3f/-%.3f/%.2fc, bnLead=%.2f/%.2f, toxSkew=%.4f, mktAnchor=w%.2f/cap%.3f/obi%.3f, strandedGuard=%s, minSig=%.2fbps, twapLag=%.1fs, twapFlr=%.2f, ladder=%dx%dc @ %d sh, maxNetImb=%d sh)",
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
                    marketMidWeight,
                    maxOverMidMargin,
                    obiMicropriceScale,
                    cancelStrandedAbovePeerBid,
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
        cancelProbEmaUp = Double.NaN;
        cancelProbEmaDown = Double.NaN;
        lastCancelEmaTsMs = 0L;
        mktProbEmaUp = Double.NaN;
        lastMktEmaTsMs = 0L;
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
    public void onOrderBookDegraded(long timestampMs) {
        if (context == null || !hasAnyLocalRestingOrder()) {
            return;
        }
        long nowMs = timestampMs > 0L ? timestampMs : lastQuoteTsMs;
        cancelAllSideSlots(true, nowMs);
        cancelAllSideSlots(false, nowMs);
        flushPreparedCancels();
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
                slotMaxPeerBidUpCents, slotEntryModelProbUp, slotEntryEffProbUp);
        if (!matched) {
            updateSlotOnReport(
                    cid, status, reportTs, isPartialFill, isTerminal, execShares,
                    restingDownIds, restingDownCents, restingDownShares, cancelPendingDown, cancelReqDownMs,
                    slotMaxPeerBidDownCents, slotEntryModelProbDown, slotEntryEffProbDown);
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
                && context.getOpenShares(TradeDirection.DOWN) <= 1e-6
                && context.getPendingSettlementUsd() <= 1e-6;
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
            int[] maxPeerBidCents,
            double[] entryModelProbs,
            double[] entryEffProbs) {
        for (int s = 0; s < MAX_LADDER_SLOTS; s++) {
            if (cid.equals(ids[s])) {
                if (isTerminal) {
                    ids[s] = "";
                    cents[s] = 0;
                    shares[s] = 0;
                    cancelPending[s] = false;
                    cancelReqMs[s] = 0L;
                    maxPeerBidCents[s] = 0;
                    entryModelProbs[s] = Double.NaN;
                    entryEffProbs[s] = Double.NaN;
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
            cancelProbEmaUp = Double.NaN;
            cancelProbEmaDown = Double.NaN;
            lastCancelEmaTsMs = 0L;
            mktProbEmaUp = Double.NaN;
            lastMktEmaTsMs = 0L;
            lastQuoteTsMs = 0L;
            lastBestBidUp = Double.NaN;
            lastBestAskUp = Double.NaN;
            lastBestBidDown = Double.NaN;
            lastBestAskDown = Double.NaN;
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
            double remVar = sig1s * sig1s * tauEff + sigmaFloorTwapUsd * sigmaFloorTwapUsd;
            double invDenom = 1.0 / Math.max(1e-6, Math.sqrt(remVar));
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
        updateCancelProbEmas(nowMs, lastCancelProbUp, lastCancelProbDown);
    }

    private void updateCancelProbEmas(long nowMs, double pCancelUp, double pCancelDown) {
        if (!Double.isFinite(pCancelUp) || !Double.isFinite(pCancelDown) || nowMs <= 0L) {
            return;
        }
        if (!Double.isFinite(mktProbEmaUp)
                || !Double.isFinite(cancelProbEmaUp)
                || !Double.isFinite(cancelProbEmaDown)
                || lastCancelEmaTsMs <= 0L
                || nowMs < lastCancelEmaTsMs) {
            cancelProbEmaUp = pCancelUp;
            cancelProbEmaDown = pCancelDown;
            lastCancelEmaTsMs = nowMs;
            return;
        }
        long dtMs = nowMs - lastCancelEmaTsMs;
        if (dtMs > 0L) {
            double alpha = 1.0 - Math.exp(-dtMs / CEX_DELTA_EMA_TAU_MS);
            cancelProbEmaUp += alpha * (pCancelUp - cancelProbEmaUp);
            cancelProbEmaDown += alpha * (pCancelDown - cancelProbEmaDown);
            lastCancelEmaTsMs = nowMs;
        }
    }

    private void updateMarketProbEma(long nowMs, double mktProbUp) {
        if (!Double.isFinite(mktProbUp) || nowMs <= 0L) {
            return;
        }
        if (!Double.isFinite(mktProbEmaUp) || lastMktEmaTsMs <= 0L || nowMs < lastMktEmaTsMs) {
            mktProbEmaUp = mktProbUp;
            lastMktEmaTsMs = nowMs;
            return;
        }
        long dtMs = nowMs - lastMktEmaTsMs;
        if (dtMs > 0L) {
            double alpha = 1.0 - Math.exp(-dtMs / CEX_DELTA_EMA_TAU_MS);
            mktProbEmaUp += alpha * (mktProbUp - mktProbEmaUp);
            lastMktEmaTsMs = nowMs;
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
        if (shutdownRequested || (activeCandleEndMs - nowMs) < minTauMs || !context.isOrderBookHealthy()) {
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
        double pCancelModelUp = Double.isFinite(lastCancelProbUp) ? lastCancelProbUp : pQuoteUp;
        double pCancelModelDown = Double.isFinite(lastCancelProbDown)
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
        double pCancelEffUp = pCancelModelUp;
        double pCancelEffDown = pCancelModelDown;
        if (bookFresh) {
            if (impulseStepSigmaMult > 0.0
                    && !Double.isNaN(lastEffectiveFastSpotUsd)
                    && lastEffectiveFastSpotUsd > 0.0) {
                double impulseThreshUsd = impulseStepSigmaMult * effectiveSig1sUsd(lastEffectiveFastSpotUsd);
                double impulse2sUsd = computeFastSpotImpulse2sUsd(nowMs);
                upFavorableImpulse = impulse2sUsd >= impulseThreshUsd;
                downFavorableImpulse = (-impulse2sUsd) >= impulseThreshUsd;
            }

            double peerBidUp = resolvePeerBestBid(TradeDirection.UP, lastBestBidUp);
            double peerBidDown = resolvePeerBestBid(TradeDirection.DOWN, lastBestBidDown);
            hasFreshPeerBidUp = Double.isFinite(peerBidUp);
            hasFreshPeerBidDown = Double.isFinite(peerBidDown);
            peerBidCentUp = hasFreshPeerBidUp ? (int) Math.floor(peerBidUp * 100.0 + 1e-6) : 0;
            peerBidCentDown = hasFreshPeerBidDown ? (int) Math.floor(peerBidDown * 100.0 + 1e-6) : 0;

            double pMktUp = resolvePeerMarketProbUp(peerBidUp, peerBidDown);
            double pMktDown = Double.isFinite(pMktUp) ? (1.0 - pMktUp) : Double.NaN;
            if (Double.isFinite(pMktUp)) {
                updateMarketProbEma(nowMs, pMktUp);
            }
            if (Double.isFinite(pCancelModelUp)) {
                pCancelEffUp = computeMarketAnchoredCancelProb(
                        pCancelModelUp, cancelProbEmaUp, pMktUp, mktProbEmaUp);
            }
            if (Double.isFinite(pCancelModelDown)) {
                double mktEmaDown = Double.isFinite(mktProbEmaUp) ? (1.0 - mktProbEmaUp) : Double.NaN;
                pCancelEffDown = computeMarketAnchoredCancelProb(
                        pCancelModelDown, cancelProbEmaDown, pMktDown, mktEmaDown);
            }

            double pUpForBbo = Double.isFinite(pQuoteUp)
                    ? anchorProbToMarket(pQuoteUp, pMktUp)
                    : (Double.isFinite(pMktUp) ? pMktUp : 0.50);
            upBboCapCent = computeBboCapCent(pUpForBbo, uUp, peerBidCentUp, upFavorableImpulse);
            downBboCapCent = computeBboCapCent(1.0 - pUpForBbo, uDown, peerBidCentDown, downFavorableImpulse);
            updateSlotMaxPeerBids(true, peerBidCentUp);
            updateSlotMaxPeerBids(false, peerBidCentDown);
        }

        cancelSideRiskViolations(
                true, nowMs, pCancelEffUp, pCancelModelUp, uUp, advToxicUp, lastBestAskUp, upMaxAddShares,
                hasFreshPeerBidUp, peerBidCentUp, upBboCapCent);
        cancelSideRiskViolations(
                false, nowMs, pCancelEffDown, pCancelModelDown, uDown, advToxicDown, lastBestAskDown, downMaxAddShares,
                hasFreshPeerBidDown, peerBidCentDown, downBboCapCent);
        flushPreparedCancels();
    }

    private void cancelSideRiskViolations(
            boolean isUp,
            long nowMs,
            double pCancelAnchoredSide,
            double pCancelModelSide,
            double uSide,
            double adverseToxicSide,
            double bestAskSide,
            int maxAddShares,
            boolean hasFreshPeerBid,
            int currentPeerBestBidCent,
            int currentBboCapCent) {
        String[] ids = isUp ? restingUpIds : restingDownIds;
        int[] cents = isUp ? restingUpCents : restingDownCents;
        int[] shares = isUp ? restingUpShares : restingDownShares;
        boolean[] cancelPending = isUp ? cancelPendingUp : cancelPendingDown;
        int[] maxPeerBidCents = isUp ? slotMaxPeerBidUpCents : slotMaxPeerBidDownCents;
        double[] entryModelProbs = isUp ? slotEntryModelProbUp : slotEntryModelProbDown;
        double[] entryEffProbs = isUp ? slotEntryEffProbUp : slotEntryEffProbDown;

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
            double pCancelSlot = computeSlotCancelProb(
                    pCancelAnchoredSide, pCancelModelSide, entryModelProbs[s], entryEffProbs[s]);
            boolean hasFair = Double.isFinite(pCancelSlot);
            double effectiveKeepEdge = hasFair
                    ? effectiveKeepEdgeMargin(pCancelSlot, uSide, adverseToxicSide)
                    : keepEdgeMargin;
            boolean capExceeded = maxAddShares < MIN_CLOB_SHARES || (keptShares + shares[s]) > maxAddShares;
            boolean edgeLost = hasFair && (pCancelSlot - (slotCent * 0.01)) < effectiveKeepEdge;
            boolean crossedKnownAsk = hasAsk && slotCent > strictBelowAskCent;
            boolean strandedAbovePeerBid = isSlotStrandedAbovePeerBid(
                    slotCent, maxPeerBidCents[s], hasFreshPeerBid, currentPeerBestBidCent, currentBboCapCent);
            if (capExceeded || edgeLost || crossedKnownAsk || strandedAbovePeerBid) {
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
            if (!context.isOrderBookHealthy()) {
                cancelAllSideSlots(true, nowMs);
                cancelAllSideSlots(false, nowMs);
                flushPreparedCancels();
                return;
            }
            boolean bookFresh = bookTsMs > 0L
                    && (nowMs - bookTsMs) <= maxQuoteAgeMs
                    && Double.isFinite(lastBestBidUp) && Double.isFinite(lastBestAskUp)
                    && Double.isFinite(lastBestBidDown) && Double.isFinite(lastBestAskDown);
            if (tauMs > maxTauMs || !bookFresh) {
                cancelRiskViolatingRestingSlots(nowMs);
                return;
            }

            double pModelUp = lastModelProbUp;
            double pModelDown = 1.0 - pModelUp;
            double pCancelModelUp = Double.isFinite(lastCancelProbUp) ? lastCancelProbUp : pModelUp;
            double pCancelModelDown = Double.isFinite(lastCancelProbDown) ? lastCancelProbDown : pModelDown;
            double freshToxic = resolveFreshSignedToxicSurge(nowMs);
            double advToxicUp = Math.max(0.0, -freshToxic);
            double advToxicDown = Math.max(0.0, freshToxic);
            double openUp = context.getOpenShares(TradeDirection.UP);
            double openDown = context.getOpenShares(TradeDirection.DOWN);

            int upMaxAddShares = computeMaxAdditionalSideShares(openUp, openDown);
            int downMaxAddShares = computeMaxAdditionalSideShares(openDown, openUp);
            double uUp = computeSideImbalanceRatio(openUp, openDown);
            double uDown = -uUp;

            boolean upFavorableImpulse = false;
            boolean downFavorableImpulse = false;
            if (impulseStepSigmaMult > 0.0) {
                double refSpotUsd = (!Double.isNaN(lastEffectiveFastSpotUsd) && lastEffectiveFastSpotUsd > 0.0)
                        ? lastEffectiveFastSpotUsd
                        : targetTwapOpenUsd;
                double impulseThreshUsd = impulseStepSigmaMult * effectiveSig1sUsd(refSpotUsd);
                double impulse2sUsd = computeFastSpotImpulse2sUsd(nowMs);
                upFavorableImpulse = impulse2sUsd >= impulseThreshUsd;
                downFavorableImpulse = (-impulse2sUsd) >= impulseThreshUsd;
            }

            double peerBestBidUp = resolvePeerBestBid(TradeDirection.UP, lastBestBidUp);
            double peerBestBidDown = resolvePeerBestBid(TradeDirection.DOWN, lastBestBidDown);
            int peerBestBidCentUp = Double.isFinite(peerBestBidUp) ? (int) Math.floor(peerBestBidUp * 100.0 + 1e-6) : 0;
            int peerBestBidCentDown = Double.isFinite(peerBestBidDown) ? (int) Math.floor(peerBestBidDown * 100.0 + 1e-6) : 0;
            updateSlotMaxPeerBids(true, peerBestBidCentUp);
            updateSlotMaxPeerBids(false, peerBestBidCentDown);

            double pMktUp = resolvePeerMarketProbUp(peerBestBidUp, peerBestBidDown);
            double pMktDown = Double.isFinite(pMktUp) ? (1.0 - pMktUp) : Double.NaN;
            if (Double.isFinite(pMktUp)) {
                updateMarketProbEma(nowMs, pMktUp);
            }
            double pFairEffUp = anchorProbToMarket(pModelUp, pMktUp);
            double pFairEffDown = anchorProbToMarket(pModelDown, pMktDown);
            double mktEmaDown = Double.isFinite(mktProbEmaUp) ? (1.0 - mktProbEmaUp) : Double.NaN;
            double pCancelEffUp = computeMarketAnchoredCancelProb(
                    pCancelModelUp, cancelProbEmaUp, pMktUp, mktProbEmaUp);
            double pCancelEffDown = computeMarketAnchoredCancelProb(
                    pCancelModelDown, cancelProbEmaDown, pMktDown, mktEmaDown);

            int upBboCapCent = computeBboCapCent(pFairEffUp, uUp, peerBestBidCentUp, upFavorableImpulse);
            int downBboCapCent = computeBboCapCent(pFairEffDown, uDown, peerBestBidCentDown, downFavorableImpulse);

            int upRungs = buildDesiredLadderCents(
                    pFairEffUp, pCancelEffUp, uUp, advToxicUp, peerBestBidUp, lastBestAskUp,
                    upMaxAddShares, upBboCapCent, desiredUpCents);
            int downRungs = buildDesiredLadderCents(
                    pFairEffDown, pCancelEffDown, uDown, advToxicDown, peerBestBidDown, lastBestAskDown,
                    downMaxAddShares, downBboCapCent, desiredDownCents);

            reconcileExistingSideSlots(
                    true, nowMs, pCancelEffUp, pCancelModelUp, uUp, advToxicUp, peerBestBidUp, lastBestAskUp,
                    upMaxAddShares, upBboCapCent, upRungs, desiredUpCents, upRungMatched);
            reconcileExistingSideSlots(
                    false, nowMs, pCancelEffDown, pCancelModelDown, uDown, advToxicDown, peerBestBidDown, lastBestAskDown,
                    downMaxAddShares, downBboCapCent, downRungs, desiredDownCents, downRungMatched);
            flushPreparedCancels();

            double entryModelUp = Math.min(pModelUp, pCancelModelUp);
            double entryEffUp = Math.min(pFairEffUp, pCancelEffUp);
            double entryModelDown = Math.min(pModelDown, pCancelModelDown);
            double entryEffDown = Math.min(pFairEffDown, pCancelEffDown);

            double remainingFreeUsd = context.getAccountBalanceUsd();
            int cmdCount = 0;
            cmdCount = appendNewSideOrders(
                    true, nowMs, upMaxAddShares, peerBestBidCentUp, entryModelUp, entryEffUp,
                    upRungs, desiredUpCents, upRungMatched, remainingFreeUsd, cmdCount);
            double upBatchUsd = sumBatchUsd(cmdCount, 0);
            remainingFreeUsd = Math.max(0.0, remainingFreeUsd - upBatchUsd);

            cmdCount = appendNewSideOrders(
                    false, nowMs, downMaxAddShares, peerBestBidCentDown, entryModelDown, entryEffDown,
                    downRungs, desiredDownCents, downRungMatched, remainingFreeUsd, cmdCount);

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
        int passiveOffsetCent = Math.max(0, (int) Math.round(
                bboGammaOffsetCents * binaryGammaFactor(pFairSide) + inventoryBboSkewCents * uSide));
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
     * inventory-skewed, and flow-toxicity-cushioned fair-value margin and {@code bboCapCent}, bounded by the full
     * {@code effectiveBaseEdgeMargin} under both {@code pFairSide} and {@code pCancelSide} so every newly submitted
     * rung retains the full {@code hysteresisBand} cushion above the worst-of defensive {@code keepEdgeMargin}.
     *
     * @param pFairSide         model quoting fair probability for this side
     * @param pCancelSide       worst-of defensive fair probability for this side
     * @param uSide             normalized net directional imbalance ratio in {@code [-1.0, +1.0]} for this side
     * @param adverseToxicSide  non-negative adverse aggressive order-flow surge magnitude facing this side
     * @param bestBidSide       current peer-only CLOB best bid for this side
     * @param bestAskSide       current CLOB best ask for this side
     * @param maxAddShares      remaining net directional share headroom on this side
     * @param bboCapCent        maximum BBO-anchored quote price in integer cents from {@link #computeBboCapCent}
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
                strictBelowAskCent,
                Math.min(maxQuotePriceCent, Math.min(fairBidCent, bboCapCent)));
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
     * Updates per-slot observed peer BBO highs for {@code side} when {@code cancelStrandedAbovePeerBid} is enabled.
     */
    private void updateSlotMaxPeerBids(boolean isUp, int currentPeerBestBidCent) {
        if (!cancelStrandedAbovePeerBid || currentPeerBestBidCent <= 0) {
            return;
        }
        String[] ids = isUp ? restingUpIds : restingDownIds;
        boolean[] cancelPending = isUp ? cancelPendingUp : cancelPendingDown;
        int[] maxPeerBidCents = isUp ? slotMaxPeerBidUpCents : slotMaxPeerBidDownCents;
        for (int s = 0; s < ladderLevels; s++) {
            if (!ids[s].isEmpty() && !cancelPending[s] && currentPeerBestBidCent > maxPeerBidCents[s]) {
                maxPeerBidCents[s] = currentPeerBestBidCent;
            }
        }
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
     * (pass 1: risk/range cancellations and exact rung matches; pass 2: roll-up or hysteresis FIFO retention).
     */
    private void reconcileExistingSideSlots(
            boolean isUp,
            long nowMs,
            double pCancelAnchoredSide,
            double pCancelModelSide,
            double uSide,
            double adverseToxicSide,
            double bestBidSide,
            double bestAskSide,
            int maxAddShares,
            int currentBboCapCent,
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
        double[] entryModelProbs = isUp ? slotEntryModelProbUp : slotEntryModelProbDown;
        double[] entryEffProbs = isUp ? slotEntryEffProbUp : slotEntryEffProbDown;
        long lastSubmitMs = isUp ? lastSubmitUpMs : lastSubmitDownMs;

        int strictBelowAskCent = strictBelowAskCent(bestAskSide);
        boolean hasPeerBid = Double.isFinite(bestBidSide);
        int bestBidCent = hasPeerBid ? (int) Math.floor(bestBidSide * 100.0 + 1e-6) : 0;
        int minAllowedCent = Math.max(minQuotePriceCent, bestBidCent - maxBidOffsetCents);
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
            double pCancelSlot = computeSlotCancelProb(
                    pCancelAnchoredSide, pCancelModelSide, entryModelProbs[s], entryEffProbs[s]);
            double effectiveKeepEdge = effectiveKeepEdgeMargin(pCancelSlot, uSide, adverseToxicSide);
            boolean capExceeded = maxAddShares < MIN_CLOB_SHARES || (keptShares + shares[s]) > maxAddShares;
            boolean crossedOrAboveMax = slotCent > strictBelowAskCent || slotCent > maxQuotePriceCent;
            boolean edgeLost = (pCancelSlot - slotPx) < effectiveKeepEdge;
            boolean tooDeep = slotCent < (minAllowedCent - 1);
            boolean strandedAbovePeerBid = isSlotStrandedAbovePeerBid(
                    slotCent, maxPeerBidCents[s], hasPeerBid, bestBidCent, currentBboCapCent);

            if (capExceeded || crossedOrAboveMax || edgeLost || tooDeep || strandedAbovePeerBid) {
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
            double entryModelProb,
            double entryEffProb,
            int rungCount,
            int[] targetCents,
            boolean[] rungMatched,
            double availableUsd,
            int cmdCount) {
        if (rungCount <= 0 || maxAddShares < MIN_CLOB_SHARES || availableUsd <= 0.0) {
            return cmdCount;
        }
        String[] ids = isUp ? restingUpIds : restingDownIds;
        int[] cents = isUp ? restingUpCents : restingDownCents;
        int[] shares = isUp ? restingUpShares : restingDownShares;
        boolean[] cancelPending = isUp ? cancelPendingUp : cancelPendingDown;
        long[] cancelReqMs = isUp ? cancelReqUpMs : cancelReqDownMs;
        int[] maxPeerBidCents = isUp ? slotMaxPeerBidUpCents : slotMaxPeerBidDownCents;
        double[] entryModelProbs = isUp ? slotEntryModelProbUp : slotEntryModelProbDown;
        double[] entryEffProbs = isUp ? slotEntryEffProbUp : slotEntryEffProbDown;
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
            maxPeerBidCents[freeSlot] = Math.max(0, currentPeerBestBidCent);
            entryModelProbs[freeSlot] = entryModelProb;
            entryEffProbs[freeSlot] = entryEffProb;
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
                slotMaxPeerBidUpCents, slotEntryModelProbUp, slotEntryEffProbUp);
        syncSideWithEngineOrders(
                openOrders, restingDownIds, restingDownCents, restingDownShares, cancelPendingDown, cancelReqDownMs,
                slotMaxPeerBidDownCents, slotEntryModelProbDown, slotEntryEffProbDown);
    }

    private void syncSideWithEngineOrders(
            List<OpenOrder> openOrders,
            String[] ids,
            int[] cents,
            int[] shares,
            boolean[] cancelPending,
            long[] cancelReqMs,
            int[] maxPeerBidCents,
            double[] entryModelProbs,
            double[] entryEffProbs) {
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
                maxPeerBidCents[s] = 0;
                entryModelProbs[s] = Double.NaN;
                entryEffProbs[s] = Double.NaN;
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
            slotMaxPeerBidUpCents[s] = 0;
            slotEntryModelProbUp[s] = Double.NaN;
            slotEntryEffProbUp[s] = Double.NaN;

            restingDownIds[s] = "";
            restingDownCents[s] = 0;
            restingDownShares[s] = 0;
            cancelPendingDown[s] = false;
            cancelReqDownMs[s] = 0L;
            slotMaxPeerBidDownCents[s] = 0;
            slotEntryModelProbDown[s] = Double.NaN;
            slotEntryEffProbDown[s] = Double.NaN;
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
        double gamma = binaryGammaFactor(pFairSide);
        double invShift;
        if (uSide >= 0.0) {
            double gammaScale = WING_OVERWEIGHT_INV_FLOOR + (1.0 - WING_OVERWEIGHT_INV_FLOOR) * gamma;
            invShift = overweightEdgeSkew * uSide * gammaScale;
        } else {
            invShift = underweightEdgeSkew * uSide * (1.0 - gamma);
        }
        double toxicAdd = adverseToxicSide > 0.0 ? Math.min(MAX_TOXIC_EDGE_ADD, toxicFlowEdgeSkew * adverseToxicSide) : 0.0;
        return Math.max(0.0, baseEdgeMargin + gammaEdgeMargin * gamma + invShift + toxicAdd);
    }

    private double effectiveKeepEdgeMargin(double pFairSide, double uSide, double adverseToxicSide) {
        return Math.max(0.0, effectiveBaseEdgeMargin(pFairSide, uSide, adverseToxicSide) - hysteresisBand);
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
     * Synthesizes a manipulation-resistant peer-only Polymarket {@code UP} fair probability from peer-only
     * best bids across both complementary tokens ({@code b_peer,Up = peerBidUp}, {@code a_peer,Up = 1 - peerBidDown}),
     * optionally tilted by zero-allocation 3-cent decayed peer L2 orderbook imbalance ({@code OBI_300}).
     * Returns {@link Double#NaN} when the peer spread is crossed or exceeds {@code MAX_MARKET_MID_SPREAD}.
     */
    private double resolvePeerMarketProbUp(double peerBidUp, double peerBidDown) {
        if (!marketAnchoringEnabled
                || !Double.isFinite(peerBidUp) || !Double.isFinite(peerBidDown)
                || peerBidUp <= 0.0 || peerBidDown <= 0.0) {
            return Double.NaN;
        }
        double bUp = Math.clamp(peerBidUp, 0.0, 1.0);
        double aUp = Math.clamp(1.0 - peerBidDown, 0.0, 1.0);
        if (aUp <= bUp || (aUp - bUp) > MAX_MARKET_MID_SPREAD) {
            return Double.NaN;
        }
        double midUp = 0.5 * (bUp + aUp);
        if (obiMicropriceScale > 0.0 && context != null) {
            double obiUp = context.computePeerBookImbalance(
                    TradeDirection.UP, OBI_WINDOW_TICKS, OBI_DECAY_TICKS, OBI_PRIOR_SHARES);
            if (Double.isFinite(obiUp)) {
                midUp += obiMicropriceScale * obiUp;
            }
        }
        return Math.clamp(midUp, 0.001, 0.999);
    }

    /**
     * Conservatively anchors a Gaussian model probability downward toward peer-only Polymarket fair value via
     * {@code min(pModel, (1 - w_mkt) * pModel + w_mkt * pMkt, pMkt + maxOverMidMargin)}.
     * <p>
     * Strictly one-sided ({@code pEff <= pModel}): when CEX ({@code pModel}) prices a side below a stale
     * Polymarket L2 Mid, valuation is never pulled upward into adverse selection; when Polymarket L2 Mid is
     * below {@code pModel}, effective fair value is conservatively pulled downward toward the market consensus.
     */
    private double anchorProbToMarket(double pModelSide, double pMktSide) {
        if (!marketAnchoringEnabled || !Double.isFinite(pMktSide) || pModelSide <= pMktSide) {
            return pModelSide;
        }
        double blended = (1.0 - marketMidWeight) * pModelSide + marketMidWeight * pMktSide;
        double capped = Math.min(blended, pMktSide + maxOverMidMargin);
        return Math.clamp(capped, 0.001, 0.999);
    }

    /**
     * Computes the continuous worst-of defensive cancel probability combining downward market anchoring with
     * any fresh sub-2s adverse CEX drop ({@code min(anchor(pCancel, pMkt), anchor(emaCancel, emaMkt) + min(0, dModel))}).
     * Guarantees exact {@code 1.0x} instant reaction to unpriced CEX drops without {@code >1.0x} amplification
     * or double-counting once the Polymarket L2 Mid catches up.
     */
    private double computeMarketAnchoredCancelProb(
            double pCancelModelSide,
            double cancelModelEmaSide,
            double pMktSide,
            double mktEmaSide) {
        double anchored = anchorProbToMarket(pCancelModelSide, pMktSide);
        if (!marketAnchoringEnabled
                || !Double.isFinite(pCancelModelSide)
                || !Double.isFinite(cancelModelEmaSide)
                || !Double.isFinite(pMktSide)
                || !Double.isFinite(mktEmaSide)) {
            return anchored;
        }
        double dModel = pCancelModelSide - cancelModelEmaSide;
        if (dModel >= 0.0) {
            return anchored;
        }
        double baselineAnchored = anchorProbToMarket(cancelModelEmaSide, mktEmaSide);
        double shockAdjusted = Math.clamp(baselineAnchored + dModel, 0.001, 0.999);
        return Math.min(anchored, shockAdjusted);
    }

    /**
     * Evaluates the Dual-Trigger worst-of defensive cancel probability for a resting slot: the minimum of the
     * market-anchored cancel probability and the slot's entry effective probability minus any adverse CEX model
     * drop since slot submission.
     */
    private double computeSlotCancelProb(
            double pCancelAnchoredSide,
            double pCancelModelSide,
            double entryModelProb,
            double entryEffProb) {
        if (!Double.isFinite(pCancelAnchoredSide)) {
            return pCancelModelSide;
        }
        if (!marketAnchoringEnabled
                || !Double.isFinite(pCancelModelSide)
                || !Double.isFinite(entryModelProb)
                || !Double.isFinite(entryEffProb)) {
            return pCancelAnchoredSide;
        }
        double modelDrop = Math.min(0.0, pCancelModelSide - entryModelProb);
        double pCancelSlotShock = Math.clamp(entryEffProb + modelDrop, 0.001, 0.999);
        return Math.min(pCancelAnchoredSide, pCancelSlotShock);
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
