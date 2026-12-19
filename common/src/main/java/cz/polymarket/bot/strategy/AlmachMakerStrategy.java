package cz.polymarket.bot.strategy;

import cz.polymarket.bot.domain.OrderBookQuote;
import cz.polymarket.bot.domain.PolymarketFeeSchedule;
import cz.polymarket.bot.domain.Timeframe;
import cz.polymarket.bot.indicators.FastSpotMicroListener;
import cz.polymarket.bot.indicators.SpotFlowToxicityListener;
import cz.polymarket.bot.indicators.SpotTwapListener;
import cz.polymarket.bot.indicators.SpotVolatilityIndicatorListener;
import io.quarkus.logging.Log;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import java.math.BigDecimal;
import java.util.List;

/**
 * Four-layer passive {@code GTC_POST_ONLY} Maker &amp; optional speed-bump-resilient {@code OrderType.FAK}
 * Taker hybrid strategy ({@code AlmachMakerStrategy} / {@code almach++} Iteration 21) for Polymarket binary Up/Down markets.
 * <p>
 * Architecture:
 * <ol>
 *   <li><b>Layer 1 — Configurable Dynamic/Static Volatility ({@code useDynamicVolatility}, {@code minSigma1sBps}),
 *       Basis-Debiased {@code 50 ms} CEX-Nowcast, Optional Cross-Venue Lead-Lag &amp; {@code 5s} OFI ({@link SpotFlowToxicityListener}),
 *       Lead-Aligned {@code SpotTwapIndicator}, Optional CLOB L2 Peer Imbalance &amp; Hybrid 60s TWAP Integral</b>:
 *       Tracks cross-candle realized volatility ({@code useDynamicVolatility = true}) or static relative volatility
 *       ({@code useDynamicVolatility = false}) and {@code 180s} whipsaw excursion via {@link SpotVolatilityIndicatorListener},
 *       caps sizing equity at initial capital when {@code compoundProfits = false}, forbids fresh unpaired entries
 *       below {@code P* = 0.500}, supports optional cross-venue Binance-vs-DirectUSD lead-lag ({@code crossVenueLeadBeta}),
 *       {@code 5s} institutional OFI ({@code ofi5sLogitWeight}), and CLOB L2 peer orderbook imbalance
 *       ({@code clobImbalanceLogitWeight}), and inside {@code tau <= 60s} combines PolyBolt {@code price.crypto.twap}
 *       with a de-biased, {@code 4.0s}-lead-aligned {@link SpotTwapListener} 60s TWAP integral
 *       ({@code calcTwapWeight = 0.25}, {@code requireCalcTwapConfirm = true}).</li>
 *   <li><b>Layer 2a — Optional Pre-60s Pair-Harvesting ({@code pre60MaxUnpairedShares = 0} by default),
 *       Two-Tier Passive {@code Profit / Escape MERGE} &amp; Optional {@code FAK} Taker Pairing ({@code enableTakerPairing})</b>:
 *       Defaults to {@code pre60MaxUnpairedShares = 0} (preserving 100% equity for {@code tau <= 68s}); locks passive
 *       {@code Profit-Merge <= $0.990}, scratches reversed clips via {@code Adverse-Breakout Escape <= $1.030}, and
 *       optionally sweeps opposite-leg L2 asks via {@code OrderType.FAK} after exact parabolic {@link PolymarketFeeSchedule}
 *       fees for risk-free {@code Profit-Merge} or adverse-reversal {@code Escape-Merge}.</li>
 *   <li><b>Layer 2b — High-Conviction 60s TWAP Lock-In, 8s FIFO Pre-Quoting &amp; Optional Banked-TWAP {@code FAK} Lock-In
 *       ({@code preQuoteLeadMs}, {@code preQuoteMinZ}, {@code ladderLevels}, {@code enableTakerLockIn})</b>:
 *       Pre-stages high-conviction Lock-In bids {@code 8s} ahead of {@code tau = 60s} ({@code preQuoteLeadMs = 8000}),
 *       supports zero-allocation rolling FIFO bid ladders ({@code ladderLevels = 1..3}), holds confirmed winners to
 *       {@code $1.00 REDEEM}, and optionally captures unfilled one-way breakouts via structural banked-TWAP
 *       {@code OrderType.FAK} sweeps designed to survive {@code 350..3000 ms} taker speed bumps.</li>
 *   <li><b>Layer 3 — Adaptive Toxic-Flow {@code 50 ms} CEX Cancel Shield &amp; Causal CLOB Queue-Collapse Disambiguation</b>:
 *       Batch-cancels exposed unpaired ladder slots and Tier-2 escape bids immediately on adverse Direct-USD moves
 *       (optionally tightened during one-sided VPIN volume surges via {@code toxicSurgeShieldFactor}) and optionally
 *       disambiguates competing maker cancellations ({@code MAKER_CANCEL_ONLY}) from FIFO-advancing CLOB trades
 *       ({@code TRADE_ONLY}) via {@code 30 ms} causal correlation with {@code last_trade_price}.</li>
 * </ol>
 */
@ApplicationScoped
public class AlmachMakerStrategy
        implements TradingStrategy,
                FastSpotMicroListener,
                SpotVolatilityIndicatorListener,
                SpotTwapListener,
                SpotFlowToxicityListener {

    /** Disables the CLOB own-tick queue-collapse shield. */
    public static final int QUEUE_COLLAPSE_MODE_OFF = 0;
    /** Cancels on any sudden {@code >= ratio} peer-depth drop under adverse CEX OFI. */
    public static final int QUEUE_COLLAPSE_MODE_ANY = 1;
    /** Cancels strictly on pure competing-maker cancellations (no correlated {@code last_trade_price}), preserving FIFO queue on trades. */
    public static final int QUEUE_COLLAPSE_MODE_MAKER_CANCEL_ONLY = 2;
    /** Cancels strictly on trade-correlated aggressive sweeps ({@code last_trade_price} + adverse CEX OFI), ignoring cancel flicker. */
    public static final int QUEUE_COLLAPSE_MODE_TRADE_ONLY = 3;

    /** Disables loss-making {@code > $1.00} Lock-In reversal flips inside {@code tau <= 60s} (holds winners/losers unless {@code Profit-Merge <= maxPairCostSum} applies). */
    public static final int FLIP_MODE_HOLD = 0;
    /** Allows closing stranded losing shares up to {@code |deltaQ|} ({@code netFlipSh = 0}) when {@code heldBankedSigma < 0.35} and dual TWAP models confirm. */
    public static final int FLIP_MODE_RESCUE_CLOSE_ONLY = 1;
    /** Closes stranded losing shares via {@code MERGE} and adds net directional shares into a confirmed Lock-In reversal. */
    public static final int FLIP_MODE_RESCUE_AND_FLIP = 2;

    private static final int MAX_MC = 1_000;
    private static final int MAX_CACHED_SHARES = 3_072;
    private static final int MAX_LADDER_SLOTS = 3;
    private static final long TWAP_WINDOW_MS = 60_000L;
    private static final long CHAINLINK_TWAP_SOURCE_LAG_MS = 4_000L;
    private static final long PRE_LOCK_WINDOW_MS = 180_000L;
    private static final long NORMAL_LOCK_IN_MIN_TAU_MS = 7_000L;
    private static final long PAIRING_MIN_TAU_MS = 3_000L;
    private static final long MIN_TAKER_PAIRING_TAU_MS = 5_000L;
    static final long MIN_TAKER_LOCK_IN_TAU_MS = 7_000L;
    private static final long TAKER_IN_FLIGHT_TIMEOUT_MS = 8_000L;
    private static final long TAKER_SUBMIT_COOLDOWN_MS = 400L;
    private static final int MIN_TAKER_MC_SHARES = 1_000;
    private static final int TAKER_ESCAPE_MAX_OPP_MC = 720;
    private static final long FLOW_TOXICITY_MAX_AGE_MS = 5_000L;
    private static final long TOXIC_SHIELD_MAX_AGE_MS = 3_000L;
    private static final double MIN_TOXIC_SHIELD_FLOOR_USD = 2.50;
    private static final double MIN_PEAK_PEER_DEPTH_SHARES = 150.0;
    private static final double QUEUE_COLLAPSE_ADVERSE_OFI_THRESHOLD = -0.35;
    private static final long QUEUE_COLLAPSE_MAX_WINDOW_MS = 250L;
    private static final long QUEUE_COLLAPSE_CONFIRM_WINDOW_MS = 30L;
    private static final long QUEUE_COLLAPSE_TRADE_GRACE_MS = 45L;
    private static final long CLOB_TRADE_RECEIPT_PRE_WINDOW_MS = 60L;
    private static final long CLOB_TRADE_RECEIPT_POST_WINDOW_MS = 45L;
    private static final long CLOB_TRADE_SERVER_WINDOW_MS = 35L;
    private static final long PRE60_SAME_SIDE_ADD_COOLDOWN_MS = 4_000L;
    private static final long LOCK_IN_SAME_SIDE_ADD_COOLDOWN_MS = 100L;
    private static final long LOCK_IN_REQUOTE_COOLDOWN_MS = 100L;
    private static final long PRE60_CANCEL_SHIELD_COOLDOWN_MS = 1_500L;
    private static final long LOCK_IN_CANCEL_SHIELD_COOLDOWN_MS = 350L;
    private static final long PROACTIVE_CEX_EVAL_INTERVAL_MS = 100L;
    private static final long BASIS_MATCH_MAX_LAG_MS = 5_000L;
    private static final long MAX_TARGET_OFFSET_MS = 10_000L;
    private static final int MAX_FLIPS_PER_CANDLE = 1;
    private static final int MAX_FRESH_BID_OFFSET_MC = 40;
    private static final int MAX_LOCK_IN_BID_OFFSET_MC = 60;
    private static final int MAX_PAIR_BID_OFFSET_MC = 180;
    private static final int MAX_LOCK_IN_SPREAD_STEP_MC = 30;
    private static final int LOCK_IN_MIN_UNPAIRED_MC = 720;
    private static final int PRE_QUOTE_CAP_MC = 940;
    private static final int LOCK_IN_NORMAL_CAP_MC = 950;
    private static final int LOCK_IN_FLIP_MIN_MC = 640;
    private static final int ESCAPE_MAX_OPP_PRICE_MC = 620;

    private static final double BASIS_EMA_ALPHA = 0.12;
    private static final double FV_REFRESH_SIGMA_MULT = 0.07;
    private static final double PROACTIVE_CEX_MOVE_SIGMA_MULT = 0.35;
    private static final double STEP_INSIDE_CEX_LEAD_SIGMA_MULT = 1.00;
    private static final double STEP_INSIDE_MIN_OFI = 0.12;
    private static final double MIN_UNPAIRED_FAIR_PROB = 0.500;
    private static final double PRE_LOCK_MIN_FAIR_PROB = 0.515;
    private static final double PRE_LOCK_EXTRA_EDGE = 0.006;
    private static final double PRE_QUOTE_EXTRA_EDGE = 0.006;
    private static final double MAX_PRE60_CLOB_DISAGREEMENT = 0.065;
    private static final double ADD_WINNER_MIN_PROB = 0.530;
    private static final double ADD_WINNER_MIN_GAIN_OVER_VWAP = 0.015;
    private static final double DEEP_LOCK_IN_Z_FOR_96C = 2.20;
    private static final double ULTRA_LOCK_IN_Z_FOR_97C = 2.60;
    private static final double ULTRA_LOCK_IN_BANKED_SIGMA = 1.50;
    private static final double FLIP_RESCUE_MAX_HELD_BANKED_SIGMA = 0.35;
    private static final double LOCK_IN_FLIP_MIN_PROB = 0.680;
    private static final double FLIP_EXTRA_EDGE = 0.003;
    private static final double LOCK_IN_HOLD_WINNER_Z = 0.95;
    private static final double ESCAPE_MIN_OPP_PROB = 0.545;
    private static final double PAIR_KEEP_EDGE = 0.002;
    private static final double MAX_WHIPSAW_RANGE_BPS = 48.0;
    private static final double MAX_PRE60_BOOK_SPREAD = 0.10;
    private static final double MAX_LOCK_IN_BOOK_SPREAD = 0.18;
    private static final double CALC_TWAP_BASIS_SIGMA_USD = 0.74;
    private static final int CLOB_OBI_WINDOW_TICKS = 300;
    private static final double CLOB_OBI_DECAY_TICKS = 100.0;
    private static final double CLOB_OBI_PRIOR_SHARES = 25.0;
    private static final double CLOB_OBI_RESTING_WAKE_DELTA = 0.25;

    private static final int FM_RING_CAP = 8_192;
    private static final int FM_RING_MASK = FM_RING_CAP - 1;
    private static final int PB_RING_CAP = 512;
    private static final int PB_RING_MASK = PB_RING_CAP - 1;
    private static final int CALC_RING_CAP = 4_096;
    private static final int CALC_RING_MASK = CALC_RING_CAP - 1;

    private static final BigDecimal[] PRICE_MC_CACHE = new BigDecimal[MAX_MC + 1];
    private static final BigDecimal[] SHARE_SIZE_CACHE = new BigDecimal[MAX_CACHED_SHARES + 1];

    static {
        for (int mc = 0; mc <= MAX_MC; mc++) {
            PRICE_MC_CACHE[mc] = BigDecimal.valueOf(mc, 3);
        }
        for (int s = 0; s <= MAX_CACHED_SHARES; s++) {
            SHARE_SIZE_CACHE[s] = BigDecimal.valueOf(s);
        }
    }

    private final AlmachMakerStrategyConfig config;
    private final long candleDurationMs;
    private final double minSigma1sRatio;
    private final double maxToxicSigma1sRatio;
    private final int minQuotePriceMc;
    private final int minFreshUnpairedMc;
    private final int maxPre60EntryPriceMc;
    private final int maxFreshEntryPriceMc;
    private final boolean useCalcTwap;
    private final boolean useClobImbalance;
    private final boolean compoundProfits;
    private final boolean useDynamicVolatility;
    private final long preQuoteLeadMs;
    private final double preQuoteMinZ;
    private final int ladderLevels;
    private final int ladderStepMc;
    private final boolean enableTakerPairing;
    private final boolean enableTakerLockIn;
    private final double crossVenueLeadBeta;
    private final double ofi5sLogitWeight;
    private final double toxicSurgeShieldFactor;
    private final boolean useSpotFlowToxicity;
    private final int queueCollapseMode;
    private final boolean useQueueCollapseShield;
    private final double queueCollapseKeepFrac;
    private final double convictionSizingPower;
    private final int lockInFlipMode;
    private final double lockInFlipMinZ;
    private final double preQuoteClipScale;
    private final long clobCongestionTripRttMs;
    private final long clobCongestionTripWsLagMs;
    private final long clobCongestionRecoverRttMs;
    private final long clobCongestionCooldownMs;
    private final boolean useClobCongestionBreaker;

    private final long[] fmRingTs = new long[FM_RING_CAP];
    private final double[] fmRingPx = new double[FM_RING_CAP];
    private int fmRingHead = 0;
    private int fmRingLen = 0;

    private final long[] pbRingSrcMs = new long[PB_RING_CAP];
    private final double[] pbRingCsum = new double[PB_RING_CAP];
    private long pbTotalSeq = 0L;
    private double pbRunningSum = 0.0;

    private final long[] calcRingTs = new long[CALC_RING_CAP];
    private final double[] calcRingTwap = new double[CALC_RING_CAP];
    private final double[] calcRingArea = new double[CALC_RING_CAP];
    private int calcRingHead = 0;
    private int calcRingLen = 0;
    private long lastCalcTsMs = 0L;
    private double lastCalcSpotUsd = Double.NaN;
    private double lastCalcTwap60Usd = Double.NaN;
    private double calcRunningAreaUsdSec = 0.0;

    private StrategyContext context;

    // Candle window & opening 60s TWAP target
    private long activeCandleStartMs = 0L;
    private long activeCandleEndMs = 0L;
    private double targetTwapOpenUsd = 0.0;
    private long bestTargetOffsetMs = Long.MAX_VALUE;
    private boolean authoritativeTargetLocked = false;
    private long nextCandleStartMs = 0L;
    private double nextCandleTargetUsd = 0.0;

    // Underlying Direct-USD spot, slow Chainlink relative basis & PolyBolt state
    private long lastFastSpotMs = 0L;
    private double lastFastSpotUsd = Double.NaN;
    private double lastSignedOfi1s = 0.0;
    private double lastSyncMove500Usd = 0.0;
    private long lastProactiveEvalMs = 0L;
    private double lastProactiveEvalSpotUsd = Double.NaN;

    private double relBasisEma = 0.0;
    private boolean hasBasisSample = false;

    private long lastPbReceiptMs = 0L;
    private long lastPbSourceMs = 0L;
    private double lastPbPriceUsd = Double.NaN;

    private long lastTwap60ReceiptMs = 0L;
    private long lastTwap60SourceMs = 0L;
    private double lastTwap60PriceUsd = Double.NaN;

    private long roLoSeq = 1L;
    private long roHiSeq = 1L;
    private long riLoSeq = 1L;

    // Scale-invariant cross-candle volatility & whipsaw state delivered by SpotVolatilityIndicator
    private double latestSig1sUsd = 0.0;
    private double latestRollingWhipsawUsd = 0.0;

    // Optional Layer-0 multi-venue flow-toxicity & cross-venue lead-lag state
    private long lastFlowToxicityMs = 0L;
    private double lastCrossVenueLeadUsd = 0.0;
    private double lastSignedOfi5s = 0.0;
    private double lastSignedToxicSurge = 0.0;

    // Fair-value caching & latest CLOB quote state
    private long lastFvComputeMs = -1_000L;
    private double lastFvFastSpotUsd = Double.NaN;
    private double lastFvPbPriceUsd = Double.NaN;
    private double lastFvTwap60Usd = Double.NaN;
    private double lastFvCalcSpotUsd = Double.NaN;
    private double lastFvCalcTwap60Usd = Double.NaN;
    private double lastFvClobImbalanceUp = 0.0;

    private long lastObiMutationVersion = -1L;
    private double lastClobImbalanceUp = 0.0;
    private double lastBookEvalObiUp = 0.0;

    private long lastQuoteTsMs = 0L;
    private long lastBookEvalMs = -1_000L;
    private double lastBestBidUp = Double.NaN;
    private double lastBestAskUp = Double.NaN;
    private double lastBestBidDown = Double.NaN;
    private double lastBestAskDown = Double.NaN;
    private double lastSHatUsd = Double.NaN;
    private double lastModelProbUp = Double.NaN;
    private double lastCexLeadUsd = 0.0;
    private double lastZTwap = 0.0;
    private double lastZCalcTwap = 0.0;
    private boolean hasValidCalcTwap = false;
    private double lastBankedSigma = 0.0;

    // Cancel-shield re-entry guard & per-candle directional reversal state
    private long cancelShieldUntilUpMs = -1L;
    private long cancelShieldUntilDownMs = -1L;
    private int lastNetInventorySign = 0;
    private int flipsInCandle = 0;

    private final String[] restingUpIds = new String[MAX_LADDER_SLOTS];
    private final int[] restingUpPriceMcs = new int[MAX_LADDER_SLOTS];
    private final int[] restingUpShares = new int[MAX_LADDER_SLOTS];
    private final double[] spotAtQuoteUpUsds = new double[MAX_LADDER_SLOTS];
    private final boolean[] restingUpPairing = new boolean[MAX_LADDER_SLOTS];
    private final boolean[] cancelPendingUp = new boolean[MAX_LADDER_SLOTS];
    private final double[] peakPeerDepthUp = new double[MAX_LADDER_SLOTS];
    private final long[] collapsePendingSinceUpMs = new long[MAX_LADDER_SLOTS];
    private final long[] collapsePendingBookSrvUpMs = new long[MAX_LADDER_SLOTS];
    private long lastQuoteSubmitUpMs = -10_000L;
    private long lastUpFillMs = -10_000L;

    private final String[] restingDownIds = new String[MAX_LADDER_SLOTS];
    private final int[] restingDownPriceMcs = new int[MAX_LADDER_SLOTS];
    private final int[] restingDownShares = new int[MAX_LADDER_SLOTS];
    private final double[] spotAtQuoteDownUsds = new double[MAX_LADDER_SLOTS];
    private final boolean[] restingDownPairing = new boolean[MAX_LADDER_SLOTS];
    private final boolean[] cancelPendingDown = new boolean[MAX_LADDER_SLOTS];
    private final double[] peakPeerDepthDown = new double[MAX_LADDER_SLOTS];
    private final long[] collapsePendingSinceDownMs = new long[MAX_LADDER_SLOTS];
    private final long[] collapsePendingBookSrvDownMs = new long[MAX_LADDER_SLOTS];
    private long lastQuoteSubmitDownMs = -10_000L;
    private long lastDownFillMs = -10_000L;

    private final int[] desiredUpLadderMcs = new int[MAX_LADDER_SLOTS];
    private final int[] desiredUpLadderShares = new int[MAX_LADDER_SLOTS];
    private final boolean[] upRungMatched = new boolean[MAX_LADDER_SLOTS];
    private final int[] desiredDownLadderMcs = new int[MAX_LADDER_SLOTS];
    private final int[] desiredDownLadderShares = new int[MAX_LADDER_SLOTS];
    private final boolean[] downRungMatched = new boolean[MAX_LADDER_SLOTS];
    private final OrderCommand[] batchSubmitScratch = new OrderCommand[MAX_LADDER_SLOTS * 2];

    private String inFlightTakerId = "";
    private boolean inFlightTakerIsUp = false;
    private int inFlightTakerShares = 0;
    private double inFlightTakerPrice = 0.0;
    private long inFlightTakerSinceMs = -10_000L;
    private long lastTakerSubmitMs = -10_000L;

    private boolean evaluatingQuotes = false;
    private boolean shutdownRequested = false;
    private long orderSequence = 0L;

    /**
     * Constructs an {@link AlmachMakerStrategy} with the supplied configuration bean.
     *
     * @param config strategy configuration
     */
    @Inject
    public AlmachMakerStrategy(AlmachMakerStrategyConfig config) {
        AlmachMakerStrategyConfig unwrapped = AlmachMakerStrategyConfig.unwrap(config);
        this.config = unwrapped;
        this.candleDurationMs = unwrapped.timeframe().getDurationSeconds() * 1_000L;
        this.minSigma1sRatio = unwrapped.minSigma1sBps() * 1e-4;
        this.maxToxicSigma1sRatio = unwrapped.maxToxicSigma1sBps() * 1e-4;
        this.minQuotePriceMc = Math.max(60, (int) Math.round(unwrapped.minQuotePrice() * 1_000.0));
        this.minFreshUnpairedMc = Math.max(this.minQuotePriceMc, (int) Math.round(unwrapped.minFreshUnpairedPrice() * 1_000.0));
        this.maxPre60EntryPriceMc = Math.min(970, (int) Math.round(unwrapped.maxPre60EntryPrice() * 1_000.0));
        this.maxFreshEntryPriceMc = Math.min(970, (int) Math.round(unwrapped.maxFreshEntryPrice() * 1_000.0));
        this.useCalcTwap = unwrapped.calcTwapWeight() > 0.0 || unwrapped.requireCalcTwapConfirm();
        this.useClobImbalance = unwrapped.clobImbalanceLogitWeight() > 0.0;
        this.compoundProfits = unwrapped.compoundProfits();
        this.useDynamicVolatility = unwrapped.useDynamicVolatility();
        this.preQuoteLeadMs = unwrapped.preQuoteLeadMs();
        this.preQuoteMinZ = unwrapped.preQuoteMinZ();
        this.ladderLevels = unwrapped.ladderLevels();
        this.ladderStepMc = unwrapped.ladderStepCents() * 10;
        this.enableTakerPairing = unwrapped.enableTakerPairing();
        this.enableTakerLockIn = unwrapped.enableTakerLockIn();
        this.crossVenueLeadBeta = unwrapped.crossVenueLeadBeta();
        this.ofi5sLogitWeight = unwrapped.ofi5sLogitWeight();
        this.toxicSurgeShieldFactor = unwrapped.toxicSurgeShieldFactor();
        this.useSpotFlowToxicity = this.crossVenueLeadBeta > 0.0
                || this.ofi5sLogitWeight > 0.0
                || this.toxicSurgeShieldFactor > 0.0;
        this.queueCollapseMode = unwrapped.queueCollapseMode();
        this.useQueueCollapseShield = unwrapped.queueCollapseCancelRatio() > 0.0
                && this.queueCollapseMode >= QUEUE_COLLAPSE_MODE_ANY
                && this.queueCollapseMode <= QUEUE_COLLAPSE_MODE_TRADE_ONLY;
        this.queueCollapseKeepFrac = 1.0 - unwrapped.queueCollapseCancelRatio();
        this.convictionSizingPower = unwrapped.convictionSizingPower();
        this.lockInFlipMode = unwrapped.lockInFlipMode();
        this.lockInFlipMinZ = unwrapped.lockInFlipMinZ();
        this.preQuoteClipScale = unwrapped.preQuoteClipScale();
        this.clobCongestionTripRttMs = unwrapped.clobCongestionTripRttMs();
        this.clobCongestionTripWsLagMs = unwrapped.clobCongestionTripWsLagMs();
        this.clobCongestionRecoverRttMs = unwrapped.clobCongestionRecoverRttMs();
        this.clobCongestionCooldownMs = unwrapped.clobCongestionCooldownMs();
        this.useClobCongestionBreaker = this.clobCongestionTripRttMs > 0L || this.clobCongestionTripWsLagMs > 0L;
        reset();
    }

    @Override
    public String getName() {
        return "AlmachMakerStrategy";
    }

    @Override
    public Timeframe getTimeframe() {
        return config.timeframe();
    }

    @Override
    public boolean requiresAllBookMutations() {
        return true;
    }

    @Override
    public boolean usesIndicatorListener(Class<?> listenerType) {
        if (listenerType == SpotFlowToxicityListener.class) {
            return useSpotFlowToxicity;
        }
        if (listenerType == SpotTwapListener.class) {
            return useCalcTwap;
        }
        return listenerType != null && listenerType.isInstance(this);
    }

    @Override
    public TradingStrategy createInstance() {
        return new AlmachMakerStrategy(config);
    }

    /** Returns the immutable configuration governing this strategy. */
    public AlmachMakerStrategyConfig getConfig() {
        return config;
    }

    @Override
    public void init(StrategyContext context) {
        if (context == null) {
            throw new IllegalArgumentException("context cannot be null");
        }
        this.context = context;
        if (Log.isInfoEnabled()) {
            Log.infof("Initialized %s (clip=[%d..%d sh, fresh=%.2f%% / lock=%.2f%% eq], preCap=[%d sh, %.2f%% eq, %.2f..%.2f], lockCap=[%d sh, %.2f%% eq, <=%.2f], pair=[%.3f/%.3f, edge=%.3f/%.3f], entryEdge=%.3f/%.3f, ladder=%dx%dc, preLead=%dms)",
                    getName(),
                    config.baseClipShares(),
                    config.maxClipShares(),
                    config.freshClipEquityFraction() * 100.0,
                    config.clipEquityFraction() * 100.0,
                    config.pre60MaxUnpairedShares(),
                    config.pre60MaxUnpairedEquityFraction() * 100.0,
                    config.minFreshUnpairedPrice(),
                    config.maxPre60EntryPrice(),
                    config.maxUnpairedSharesPerSide(),
                    config.maxUnpairedEquityFraction() * 100.0,
                    config.maxFreshEntryPrice(),
                    config.maxPairCostSum(),
                    config.maxEscapePairCostSum(),
                    config.minPairFairEdge(),
                    config.escapePairFairEdge(),
                    config.entryEdgeMargin(),
                    config.keepEdgeMargin(),
                    ladderLevels,
                    config.ladderStepCents(),
                    preQuoteLeadMs);
        }
    }

    @Override
    public void reset() {
        shutdownRequested = false;
        evaluatingQuotes = false;
        fmRingHead = 0;
        fmRingLen = 0;
        pbTotalSeq = 0L;
        pbRunningSum = 0.0;
        pbRingSrcMs[0] = 0L;
        pbRingCsum[0] = 0.0;
        calcRingHead = 0;
        calcRingLen = 0;
        lastCalcTsMs = 0L;
        lastCalcSpotUsd = Double.NaN;
        lastCalcTwap60Usd = Double.NaN;
        calcRunningAreaUsdSec = 0.0;
        activeCandleStartMs = 0L;
        activeCandleEndMs = 0L;
        targetTwapOpenUsd = 0.0;
        bestTargetOffsetMs = Long.MAX_VALUE;
        authoritativeTargetLocked = false;
        nextCandleStartMs = 0L;
        nextCandleTargetUsd = 0.0;
        lastFastSpotMs = 0L;
        lastFastSpotUsd = Double.NaN;
        lastSignedOfi1s = 0.0;
        lastSyncMove500Usd = 0.0;
        lastProactiveEvalMs = 0L;
        lastProactiveEvalSpotUsd = Double.NaN;
        relBasisEma = 0.0;
        hasBasisSample = false;
        lastPbReceiptMs = 0L;
        lastPbSourceMs = 0L;
        lastPbPriceUsd = Double.NaN;
        lastTwap60ReceiptMs = 0L;
        lastTwap60SourceMs = 0L;
        lastTwap60PriceUsd = Double.NaN;
        latestSig1sUsd = 0.0;
        latestRollingWhipsawUsd = 0.0;
        lastFlowToxicityMs = 0L;
        lastCrossVenueLeadUsd = 0.0;
        lastSignedOfi5s = 0.0;
        lastSignedToxicSurge = 0.0;
        resetMarketState();
    }

    @Override
    public void onShutdownRequested() {
        shutdownRequested = true;
        if (context != null) {
            context.getExecutionRouter().cancelAllOrders();
            for (int s = 0; s < MAX_LADDER_SLOTS; s++) {
                cancelPendingUp[s] = !restingUpIds[s].isEmpty();
                cancelPendingDown[s] = !restingDownIds[s].isEmpty();
            }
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
                && inFlightTakerId.isEmpty()
                && context.getOpenShares(TradeDirection.UP) <= 1e-6
                && context.getOpenShares(TradeDirection.DOWN) <= 1e-6
                && context.getPendingSettlementUsd() <= 1e-6;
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
            this.latestSig1sUsd = sigma1sUsd;
        }
        if (Double.isFinite(rollingWhipsawUsd) && rollingWhipsawUsd >= 0.0) {
            this.latestRollingWhipsawUsd = rollingWhipsawUsd;
        }
    }

    @Override
    public void onSpotFlowToxicity(
            long timestampMs,
            String symbol,
            double crossVenueLeadUsd,
            double signedOfi5s,
            double signedToxicSurge) {
        if (!useSpotFlowToxicity || timestampMs <= 0L) {
            return;
        }
        if (lastFlowToxicityMs > 0L && timestampMs < lastFlowToxicityMs) {
            return;
        }
        ensureActiveCandle(timestampMs);
        lastFlowToxicityMs = timestampMs;
        lastCrossVenueLeadUsd = Double.isFinite(crossVenueLeadUsd) ? crossVenueLeadUsd : 0.0;
        lastSignedOfi5s = Double.isFinite(signedOfi5s) ? signedOfi5s : 0.0;
        lastSignedToxicSurge = Double.isFinite(signedToxicSurge) ? signedToxicSurge : 0.0;

        // In normal multi-indicator dispatch SpotFlowToxicityIndicator fires immediately before FastSpotMicroIndicator
        // at the same timestampMs; only evaluate Cancel Shield standalone when invoked after FastSpotMicroIndicator.
        if (lastFastSpotMs >= timestampMs && !Double.isNaN(lastFastSpotUsd)) {
            enforceCancelShield(timestampMs, lastFastSpotUsd, lastSyncMove500Usd);
        }
    }

    @Override
    public void onSpotTwap(
            long timestampMs,
            String symbol,
            double spotPrice,
            double twap60sPrice) {
        if (!useCalcTwap
                || !Double.isFinite(spotPrice)
                || spotPrice <= 0.0
                || !Double.isFinite(twap60sPrice)
                || twap60sPrice <= 0.0
                || timestampMs <= 0L) {
            return;
        }
        if (lastCalcTsMs > 0L && timestampMs < lastCalcTsMs) {
            return;
        }
        ensureActiveCandle(timestampMs);
        recordCalcTwapSample(timestampMs, spotPrice, twap60sPrice);

        if (activeCandleEndMs > 0L) {
            long tauMs = activeCandleEndMs - timestampMs;
            if (tauMs >= config.minTauMs() && tauMs <= TWAP_WINDOW_MS + preQuoteLeadMs) {
                double sigFloorUsd = effectiveSig1sUsd(spotPrice, 1e-6);
                boolean calcMoved = Double.isNaN(lastFvCalcTwap60Usd)
                        || Double.isNaN(lastFvCalcSpotUsd)
                        || Math.abs(spotPrice - lastFvCalcSpotUsd) >= FV_REFRESH_SIGMA_MULT * sigFloorUsd
                        || Math.abs(twap60sPrice - lastFvCalcTwap60Usd) >= 0.04
                        || (timestampMs - lastFvComputeMs) >= 25L;
                if (calcMoved) {
                    updateFairValueModel(timestampMs, true);
                }
                if (lastQuoteTsMs > 0L
                        && (timestampMs - lastQuoteTsMs) <= config.maxQuoteAgeMs()
                        && (timestampMs - lastProactiveEvalMs) >= PROACTIVE_CEX_EVAL_INTERVAL_MS) {
                    lastProactiveEvalMs = timestampMs;
                    evaluateQuotingAndMerge(timestampMs);
                }
            }
        }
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
        if (lastFastSpotMs > 0L && timestampMs < lastFastSpotMs) {
            return;
        }
        ensureActiveCandle(timestampMs);
        lastFastSpotMs = timestampMs;
        lastFastSpotUsd = fastDirectUsd;
        lastSignedOfi1s = signedOfi1s;
        lastSyncMove500Usd = syncMove500Usd;

        recordFastSpotSample(timestampMs, fastDirectUsd);

        double sigFloorUsd = effectiveSig1sUsd(fastDirectUsd, 1e-6);
        boolean spotMovedMeaningfully = Double.isNaN(lastFvFastSpotUsd)
                || Math.abs(fastDirectUsd - lastFvFastSpotUsd) >= FV_REFRESH_SIGMA_MULT * sigFloorUsd
                || (timestampMs - lastFvComputeMs) >= 25L;
        if (spotMovedMeaningfully) {
            updateFairValueModel(timestampMs, true);
        }

        // Layer 3a: Immediate 50ms CEX Cancel Shield, CLOB Queue-Collapse check & end-of-candle cutoff
        enforceEndWindowCutoff(timestampMs);
        enforceCancelShield(timestampMs, fastDirectUsd, syncMove500Usd);
        if (useQueueCollapseShield) {
            enforceQueueCollapseShield(timestampMs);
        }

        // Layer 3b: Proactive 50ms CEX quoting when Direct-USD leads stale CLOB quotes
        if (lastQuoteTsMs > 0L && (timestampMs - lastQuoteTsMs) <= config.maxQuoteAgeMs()) {
            boolean shouldReeval = Double.isNaN(lastProactiveEvalSpotUsd)
                    || Math.abs(fastDirectUsd - lastProactiveEvalSpotUsd) >= PROACTIVE_CEX_MOVE_SIGMA_MULT * sigFloorUsd
                    || (timestampMs - lastProactiveEvalMs) >= PROACTIVE_CEX_EVAL_INTERVAL_MS;
            if (shouldReeval) {
                lastProactiveEvalMs = timestampMs;
                lastProactiveEvalSpotUsd = fastDirectUsd;
                evaluateQuotingAndMerge(timestampMs);
            }
        }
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
        if (lastPbReceiptMs > 0L && timestampMs < lastPbReceiptMs) {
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
            pbRunningSum += price;
            int slot = (int) (pbTotalSeq & PB_RING_MASK);
            pbRingSrcMs[slot] = srcMs;
            pbRingCsum[slot] = pbRunningSum;
        }
        updateFairValueModel(timestampMs, true);
        enforceEndWindowCutoff(timestampMs);
        enforceCancelShield(timestampMs, Double.isNaN(lastFastSpotUsd) ? price : lastFastSpotUsd, lastSyncMove500Usd);
        if (useQueueCollapseShield) {
            enforceQueueCollapseShield(timestampMs);
        }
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
        boolean isAuthoritative = "gamma-api".equals(source);
        boolean isSyntheticTarget = isAuthoritative || "restored-state".equals(source);
        if (!isSyntheticTarget && activeCandleStartMs > 0L && srcMs == activeCandleEndMs) {
            nextCandleStartMs = activeCandleEndMs;
            nextCandleTargetUsd = twapPrice;
        }
        ensureActiveCandle(timestampMs);
        if (!isSyntheticTarget) {
            if (timestampMs >= lastTwap60ReceiptMs) {
                lastTwap60ReceiptMs = timestampMs;
            }
            if (srcMs >= lastTwap60SourceMs) {
                lastTwap60SourceMs = srcMs;
                lastTwap60PriceUsd = twapPrice;
            }
        }
        long offsetMs = srcMs - activeCandleStartMs;
        if (offsetMs >= 0L && offsetMs <= MAX_TARGET_OFFSET_MS
                && (isAuthoritative || (!authoritativeTargetLocked && offsetMs <= bestTargetOffsetMs))) {
            targetTwapOpenUsd = twapPrice;
            bestTargetOffsetMs = offsetMs;
            if (isAuthoritative) {
                authoritativeTargetLocked = true;
            }
        }
        updateFairValueModel(timestampMs, true);
        if (activeCandleEndMs > 0L && (activeCandleEndMs - timestampMs) <= (TWAP_WINDOW_MS + preQuoteLeadMs)
                && lastQuoteTsMs > 0L && (timestampMs - lastQuoteTsMs) <= config.maxQuoteAgeMs()) {
            evaluateQuotingAndMerge(timestampMs);
        }
    }

    @Override
    public void onOrderBookQuote(OrderBookQuote quote) {
        if (quote == null || context == null) {
            return;
        }
        long nowMs = quote.timestampMs() > 0L
                ? quote.timestampMs()
                : Math.max(lastFastSpotMs, Math.max(lastPbReceiptMs, lastTwap60ReceiptMs));
        if (nowMs <= 0L) {
            return;
        }
        ensureActiveCandle(nowMs);

        double bidUp = quote.bestBidUp();
        double askUp = quote.bestAskUp();
        double bidDown = quote.bestBidDown();
        double askDown = quote.bestAskDown();

        boolean bboUnchanged = Double.compare(bidUp, lastBestBidUp) == 0
                && Double.compare(askUp, lastBestAskUp) == 0
                && Double.compare(bidDown, lastBestBidDown) == 0
                && Double.compare(askDown, lastBestAskDown) == 0;

        lastQuoteTsMs = nowMs;
        lastBestBidUp = bidUp;
        lastBestAskUp = askUp;
        lastBestBidDown = bidDown;
        lastBestAskDown = askDown;

        if (useQueueCollapseShield) {
            enforceQueueCollapseShield(nowMs);
        }

        boolean obiShiftedWithRestingQuote = false;
        if (bboUnchanged && useClobImbalance && (hasAnyRestingSlot(true) || hasAnyRestingSlot(false))) {
            refreshClobImbalanceIfNeeded();
            obiShiftedWithRestingQuote = Math.abs(lastClobImbalanceUp - lastBookEvalObiUp) >= CLOB_OBI_RESTING_WAKE_DELTA;
        }

        if (bboUnchanged
                && !obiShiftedWithRestingQuote
                && (nowMs - lastBookEvalMs) < 200L
                && activeCandleEndMs > 0L
                && (activeCandleEndMs - nowMs) >= NORMAL_LOCK_IN_MIN_TAU_MS) {
            return;
        }
        lastBookEvalMs = nowMs;
        refreshClobImbalanceIfNeeded();
        lastBookEvalObiUp = lastClobImbalanceUp;
        updateFairValueModel(nowMs, false);
        evaluateQuotingAndMerge(nowMs);
    }

    @Override
    public void onOrderBookDegraded(long timestampMs) {
        if (context == null) {
            return;
        }
        cancelAllRestingOnSide(true);
        cancelAllRestingOnSide(false);
    }

    @Override
    public void onExecutionReport(ExecutionReport report) {
        if (report == null || report.clientOrderId() == null) {
            return;
        }
        String cid = report.clientOrderId();
        String status = report.status() != null ? report.status() : "";
        boolean isCanceled = "CANCELLED".equalsIgnoreCase(status) || "CANCELED".equalsIgnoreCase(status);
        boolean terminal = "FILLED".equalsIgnoreCase(status)
                || isCanceled
                || "REJECTED".equalsIgnoreCase(status)
                || "EXPIRED".equalsIgnoreCase(status);
        boolean isPartialFill = "PARTIALLY_FILLED".equalsIgnoreCase(status);
        boolean isFill = "FILLED".equalsIgnoreCase(status) || isPartialFill;
        int execShares = report.executedSize() != null
                ? Math.max(0, (int) Math.round(report.executedSize().doubleValue()))
                : 0;
        long reportTs = report.timestampMs();

        boolean matchedSlot = false;
        if (!inFlightTakerId.isEmpty() && cid.equals(inFlightTakerId)) {
            matchedSlot = true;
            if (isFill && reportTs > 0L) {
                if (inFlightTakerIsUp) {
                    lastUpFillMs = reportTs;
                } else {
                    lastDownFillMs = reportTs;
                }
            }
            if (terminal) {
                clearInFlightTaker();
            } else if (isPartialFill && execShares > 0) {
                inFlightTakerShares = Math.max(0, inFlightTakerShares - execShares);
                if (inFlightTakerShares == 0) {
                    clearInFlightTaker();
                }
            }
        }
        boolean matchedUp = false;
        if (!matchedSlot) {
            for (int s = 0; s < MAX_LADDER_SLOTS; s++) {
                if (cid.equals(restingUpIds[s])) {
                    matchedUp = true;
                    if (isFill && reportTs > 0L) {
                        lastUpFillMs = reportTs;
                    }
                    if (terminal) {
                        clearRestingUpSlot(s);
                    } else if (isPartialFill && execShares > 0) {
                        restingUpShares[s] = Math.max(0, restingUpShares[s] - execShares);
                        if (useQueueCollapseShield && context != null) {
                            peakPeerDepthUp[s] = context.getPeerRestingDepthAtTick(
                                    TradeDirection.UP, true, restingUpPriceMcs[s] * 10);
                            collapsePendingSinceUpMs[s] = -1L;
                            collapsePendingBookSrvUpMs[s] = -1L;
                        }
                    } else if ("CANCEL_REJECTED".equalsIgnoreCase(status)) {
                        cancelPendingUp[s] = false;
                    }
                    break;
                }
            }
        }
        if (!matchedSlot && !matchedUp) {
            for (int s = 0; s < MAX_LADDER_SLOTS; s++) {
                if (cid.equals(restingDownIds[s])) {
                    if (isFill && reportTs > 0L) {
                        lastDownFillMs = reportTs;
                    }
                    if (terminal) {
                        clearRestingDownSlot(s);
                    } else if (isPartialFill && execShares > 0) {
                        restingDownShares[s] = Math.max(0, restingDownShares[s] - execShares);
                        if (useQueueCollapseShield && context != null) {
                            peakPeerDepthDown[s] = context.getPeerRestingDepthAtTick(
                                    TradeDirection.DOWN, true, restingDownPriceMcs[s] * 10);
                            collapsePendingSinceDownMs[s] = -1L;
                            collapsePendingBookSrvDownMs[s] = -1L;
                        }
                    } else if ("CANCEL_REJECTED".equalsIgnoreCase(status)) {
                        cancelPendingDown[s] = false;
                    }
                    break;
                }
            }
        }

        if (isFill && context != null) {
            tryTriggerMergeIfEligible();
            double netAfter = context.getOpenShares(TradeDirection.UP) - context.getOpenShares(TradeDirection.DOWN);
            int minSignSh = config.baseClipShares();
            int newSign = netAfter >= minSignSh - 0.5 ? 1 : (netAfter <= -(minSignSh - 0.5) ? -1 : 0);
            if (newSign == 0) {
                // Merging paired inventory to flat cash is NOT a directional flip — reset sign cleanly!
                lastNetInventorySign = 0;
            } else {
                if (lastNetInventorySign != 0 && newSign != lastNetInventorySign) {
                    flipsInCandle++;
                }
                lastNetInventorySign = newSign;
            }
        }

        boolean wasTakerTerminal = matchedSlot && terminal;
        boolean wakeOnCongestedNew = "NEW".equalsIgnoreCase(status)
                && useClobCongestionBreaker
                && context != null
                && reportTs > 0L
                && context.isClobCongested(
                        reportTs,
                        clobCongestionTripRttMs,
                        clobCongestionTripWsLagMs,
                        clobCongestionRecoverRttMs,
                        clobCongestionCooldownMs);
        if ((isFill || isCanceled || wasTakerTerminal || wakeOnCongestedNew)
                && !evaluatingQuotes
                && !shutdownRequested
                && reportTs > 0L
                && lastQuoteTsMs > 0L) {
            evaluateQuotingAndMerge(reportTs);
        }
    }

    @Override
    public void onCandleResolution(TradeDirection actualOutcome) {
        clearAllRestingUpSlots();
        clearAllRestingDownSlots();
        clearInFlightTaker();
    }

    private void evaluateQuotingAndMerge(long nowMs) {
        if (context == null || evaluatingQuotes) {
            return;
        }
        evaluatingQuotes = true;
        try {
            if (!inFlightTakerId.isEmpty() && (nowMs - inFlightTakerSinceMs) > TAKER_IN_FLIGHT_TIMEOUT_MS) {
                clearInFlightTaker();
            }
            reconcileLocalSlotsWithEngine();
            tryTriggerMergeIfEligible();

            if (shutdownRequested || activeCandleEndMs <= 0L || targetTwapOpenUsd <= 0.0) {
                return;
            }
            long tauMs = activeCandleEndMs - nowMs;
            double openUp = context.getOpenShares(TradeDirection.UP);
            double openDown = context.getOpenShares(TradeDirection.DOWN);
            double deltaQ = openUp - openDown;
            double absDeltaQ = Math.abs(deltaQ);
            int roundedAbsDeltaQ = (int) Math.round(absDeltaQ);
            if (roundedAbsDeltaQ >= config.baseClipShares() && lastNetInventorySign == 0) {
                lastNetInventorySign = deltaQ > 0.0 ? 1 : -1;
            }

            long effFreshCutoffMs = Math.abs(lastZTwap) >= 1.8
                    ? config.minTauMs()
                    : Math.max(config.minTauMs(), NORMAL_LOCK_IN_MIN_TAU_MS);

            if (tauMs < PAIRING_MIN_TAU_MS || (tauMs < effFreshCutoffMs && roundedAbsDeltaQ < config.baseClipShares())) {
                cancelAllRestingOnSide(true);
                cancelAllRestingOnSide(false);
                return;
            }
            if (!context.isOrderBookHealthy()) {
                cancelAllRestingOnSide(true);
                cancelAllRestingOnSide(false);
                return;
            }
            if (tauMs > config.maxTauMs() || (nowMs - lastQuoteTsMs) > config.maxQuoteAgeMs()) {
                return;
            }
            if (!Double.isFinite(lastModelProbUp)
                    || !Double.isFinite(lastBestBidUp) || !Double.isFinite(lastBestAskUp)
                    || !Double.isFinite(lastBestBidDown) || !Double.isFinite(lastBestAskDown)) {
                return;
            }

            double rawPUp = lastModelProbUp;
            double rawPDown = 1.0 - rawPUp;
            double pUp = Math.max(0.004, rawPUp - computeAdverseFlowHaircut(true, nowMs));
            double pDown = Math.max(0.004, rawPDown - computeAdverseFlowHaircut(false, nowMs));
            boolean isFinalLockIn = tauMs <= TWAP_WINDOW_MS;
            boolean isPreQuoteLockIn = !isFinalLockIn && preQuoteLeadMs > 0L && tauMs <= (TWAP_WINDOW_MS + preQuoteLeadMs);
            boolean isLockInOrPreQuote = isFinalLockIn || isPreQuoteLockIn;
            boolean isPreLock = !isLockInOrPreQuote && tauMs <= PRE_LOCK_WINDOW_MS;
            boolean allowFreshUnpaired = tauMs >= effFreshCutoffMs;
            boolean clobCongested = useClobCongestionBreaker
                    && context.isClobCongested(
                            nowMs,
                            clobCongestionTripRttMs,
                            clobCongestionTripWsLagMs,
                            clobCongestionRecoverRttMs,
                            clobCongestionCooldownMs);

            double sHatRef = !Double.isNaN(lastSHatUsd)
                    ? lastSHatUsd
                    : (!Double.isNaN(lastFastSpotUsd) ? lastFastSpotUsd : lastPbPriceUsd);
            double rawSpot = !Double.isNaN(lastFastSpotUsd) ? lastFastSpotUsd : lastPbPriceUsd;

            double sig1s = effectiveSig1sUsd(sHatRef, 1e-4);
            double spot1500 = lookupFastSpotAtOrBefore(nowMs - 1_500L, rawSpot);
            double imp1500Sigma = (rawSpot - spot1500) / sig1s;
            boolean toxicVolRegime = sHatRef > 0.0 && (sig1s / sHatRef) > maxToxicSigma1sRatio;
            boolean whipsawRegime = sHatRef > 0.0
                    && (latestRollingWhipsawUsd / sHatRef) * 10_000.0 > MAX_WHIPSAW_RANGE_BPS;
            boolean calmSync = Math.abs(lastSyncMove500Usd) < config.maxCalmSyncMoveUsd();

            boolean upShieldClear = nowMs >= cancelShieldUntilUpMs;
            boolean downShieldClear = nowMs >= cancelShieldUntilDownMs;
            boolean flowToxFresh = useSpotFlowToxicity
                    && lastFlowToxicityMs > 0L
                    && (nowMs - lastFlowToxicityMs) <= TOXIC_SHIELD_MAX_AGE_MS;
            boolean upToxicCascade = toxicSurgeShieldFactor > 0.0
                    && flowToxFresh
                    && (toxicSurgeShieldFactor * Math.max(0.0, -lastSignedToxicSurge)) >= 1.20
                    && lastBankedSigma < 1.25;
            boolean downToxicCascade = toxicSurgeShieldFactor > 0.0
                    && flowToxFresh
                    && (toxicSurgeShieldFactor * Math.max(0.0, lastSignedToxicSurge)) >= 1.20
                    && (-lastBankedSigma) < 1.25;
            boolean upOfi5sOk = ofi5sLogitWeight <= 0.0
                    || !flowToxFresh
                    || lastSignedOfi5s >= -0.35;
            boolean downOfi5sOk = ofi5sLogitWeight <= 0.0
                    || !flowToxFresh
                    || lastSignedOfi5s <= 0.35;

            double reqStepLeadUsd = STEP_INSIDE_CEX_LEAD_SIGMA_MULT * sig1s;
            boolean canStepInsideUp = (isFinalLockIn && (lastZTwap >= 1.15 || lastBankedSigma >= 0.80))
                    || (isPreQuoteLockIn && lastZTwap >= preQuoteMinZ)
                    || (lastCexLeadUsd >= reqStepLeadUsd && lastSignedOfi1s >= STEP_INSIDE_MIN_OFI);
            boolean canStepInsideDown = (isFinalLockIn && (lastZTwap <= -1.15 || lastBankedSigma <= -0.80))
                    || (isPreQuoteLockIn && (-lastZTwap) >= preQuoteMinZ)
                    || (lastCexLeadUsd <= -reqStepLeadUsd && lastSignedOfi1s <= -STEP_INSIDE_MIN_OFI);

            double vwapUp = openUp > 1e-6 ? context.getOpenPositionVwap(TradeDirection.UP) : 0.0;
            double vwapDown = openDown > 1e-6 ? context.getOpenPositionVwap(TradeDirection.DOWN) : 0.0;
            double equityUsd = resolveSizingEquityUsd(openUp, vwapUp, openDown, vwapDown);
            double pre60MaxRiskUsd = computeMaxUnpairedRiskUsd(equityUsd, false);
            double lockMaxRiskUsd = computeMaxUnpairedRiskUsd(equityUsd, true);
            double rawUpLockMaxRiskUsd = resolveSideLockMaxRiskUsd(lockMaxRiskUsd, lastZTwap, lastBankedSigma);
            double rawDownLockMaxRiskUsd = resolveSideLockMaxRiskUsd(lockMaxRiskUsd, -lastZTwap, -lastBankedSigma);
            double upLockMaxRiskUsd = isPreQuoteLockIn
                    ? resolvePreQuoteMaxRiskUsd(rawUpLockMaxRiskUsd, lockMaxRiskUsd)
                    : rawUpLockMaxRiskUsd;
            double downLockMaxRiskUsd = isPreQuoteLockIn
                    ? resolvePreQuoteMaxRiskUsd(rawDownLockMaxRiskUsd, lockMaxRiskUsd)
                    : rawDownLockMaxRiskUsd;

            int desiredUpMc = 0;
            int desiredUpShares = 0;
            boolean desiredUpPairing = false;
            int upLadderFloorMc = minQuotePriceMc;
            double upExtraMargin = 0.0;

            int desiredDownMc = 0;
            int desiredDownShares = 0;
            boolean desiredDownPairing = false;
            int downLadderFloorMc = minQuotePriceMc;
            double downExtraMargin = 0.0;

            int baseMinFloorMc = isLockInOrPreQuote
                    ? Math.max(minQuotePriceMc, LOCK_IN_MIN_UNPAIRED_MC)
                    : minFreshUnpairedMc;

            if (roundedAbsDeltaQ < config.baseClipShares()) {
                // 1_FRESH_ENTRY (flat or < 5 sh partial-fill dust stub — never ping-pong dust into losing side!)
                if (!clobCongested && allowFreshUnpaired && (isLockInOrPreQuote || config.pre60MaxUnpairedShares() > 0)) {
                    boolean upStrongLock = isFinalLockIn && (lastZTwap >= 1.10 || lastBankedSigma >= 0.80);
                    boolean upRegimeOk = isFinalLockIn
                            ? (calmSync || upStrongLock)
                            : (calmSync && !toxicVolRegime && !whipsawRegime);
                    boolean upCooldownOk = hasAnyRestingSlot(true)
                            || (nowMs - lastUpFillMs) >= (isLockInOrPreQuote ? LOCK_IN_SAME_SIDE_ADD_COOLDOWN_MS : 350L);
                    boolean upFlowOk = upRegimeOk
                            && upShieldClear
                            && !upToxicCascade
                            && upCooldownOk
                            && (upStrongLock || (lastSignedOfi1s >= -0.22 && upOfi5sOk && imp1500Sigma >= -0.65));
                    upLadderFloorMc = baseMinFloorMc;
                    desiredUpMc = computeFreshOrAddBidMc(
                            true, pUp, lastBestBidUp, lastBestAskUp, 0.0, baseMinFloorMc,
                            isFinalLockIn, isPreQuoteLockIn, false, isPreLock, upFlowOk, canStepInsideUp);
                    if (desiredUpMc > 0) {
                        int sideCapUp = (isLockInOrPreQuote ? config.maxUnpairedSharesPerSide() : config.pre60MaxUnpairedShares())
                                - Math.max(0, (int) Math.round(deltaQ));
                        double sideRiskUp = isLockInOrPreQuote ? upLockMaxRiskUsd : pre60MaxRiskUsd;
                        int clipUp = computeClipShares(
                                equityUsd, desiredUpMc, pUp - (desiredUpMc * 1e-3), lastZTwap, lastBankedSigma,
                                true, isLockInOrPreQuote, isPreQuoteLockIn, sideCapUp, sideRiskUp);
                        if (clipUp >= config.baseClipShares() && sideCapUp >= config.baseClipShares()) {
                            desiredUpShares = Math.min(clipUp, sideCapUp);
                        } else {
                            desiredUpMc = 0;
                        }
                    }

                    boolean downStrongLock = isFinalLockIn && (lastZTwap <= -1.10 || lastBankedSigma <= -0.80);
                    boolean downRegimeOk = isFinalLockIn
                            ? (calmSync || downStrongLock)
                            : (calmSync && !toxicVolRegime && !whipsawRegime);
                    boolean downCooldownOk = hasAnyRestingSlot(false)
                            || (nowMs - lastDownFillMs) >= (isLockInOrPreQuote ? LOCK_IN_SAME_SIDE_ADD_COOLDOWN_MS : 350L);
                    boolean downFlowOk = downRegimeOk
                            && downShieldClear
                            && !downToxicCascade
                            && downCooldownOk
                            && (downStrongLock || (lastSignedOfi1s <= 0.22 && downOfi5sOk && imp1500Sigma <= 0.65));
                    downLadderFloorMc = baseMinFloorMc;
                    desiredDownMc = computeFreshOrAddBidMc(
                            false, pDown, lastBestBidDown, lastBestAskDown, 0.0, baseMinFloorMc,
                            isFinalLockIn, isPreQuoteLockIn, false, isPreLock, downFlowOk, canStepInsideDown);
                    if (desiredDownMc > 0) {
                        int sideCapDown = (isLockInOrPreQuote ? config.maxUnpairedSharesPerSide() : config.pre60MaxUnpairedShares())
                                - Math.max(0, (int) Math.round(-deltaQ));
                        double sideRiskDown = isLockInOrPreQuote ? downLockMaxRiskUsd : pre60MaxRiskUsd;
                        int clipDown = computeClipShares(
                                equityUsd, desiredDownMc, pDown - (desiredDownMc * 1e-3), -lastZTwap, -lastBankedSigma,
                                true, isLockInOrPreQuote, isPreQuoteLockIn, sideCapDown, sideRiskDown);
                        if (clipDown >= config.baseClipShares() && sideCapDown >= config.baseClipShares()) {
                            desiredDownShares = Math.min(clipDown, sideCapDown);
                        } else {
                            desiredDownMc = 0;
                        }
                    }
                }
            } else if (deltaQ > 0.0) {
                // Held UP (roundedAbsDeltaQ >= baseClipShares):
                int arbDownMc = computeArbPairingBidMc(
                        pDown, lastZTwap, vwapUp, lastBestBidDown, lastBestAskDown, tauMs, isPreQuoteLockIn, canStepInsideDown);
                boolean arbNearTouchDown = arbDownMc > 0
                        && (floorToCentMc(lastBestBidDown) - arbDownMc) <= 10;

                // Sunk-cost-free High-Conviction Reversal onto DOWN strictly inside final 60s TWAP Lock-In
                int effectiveFlipMode = (clobCongested && lockInFlipMode == FLIP_MODE_RESCUE_AND_FLIP)
                        ? FLIP_MODE_RESCUE_CLOSE_ONLY
                        : lockInFlipMode;
                boolean upHeldBankedWeak = effectiveFlipMode != FLIP_MODE_RESCUE_CLOSE_ONLY
                        || lastBankedSigma < FLIP_RESCUE_MAX_HELD_BANKED_SIGMA;
                boolean canFlipToDown = effectiveFlipMode != FLIP_MODE_HOLD
                        && isFinalLockIn
                        && !arbNearTouchDown
                        && allowFreshUnpaired
                        && flipsInCandle < MAX_FLIPS_PER_CANDLE
                        && downShieldClear
                        && upHeldBankedWeak
                        && (-lastZTwap) >= lockInFlipMinZ
                        && pDown >= LOCK_IN_FLIP_MIN_PROB;
                if (canFlipToDown) {
                    int flipDownMc = computeFreshOrAddBidMc(
                            false, pDown, lastBestBidDown, lastBestAskDown, FLIP_EXTRA_EDGE,
                            LOCK_IN_FLIP_MIN_MC, true, false, true, false, true, canStepInsideDown);
                    if (flipDownMc > 0) {
                        int flipCapSh = Math.min(config.maxClipShares(), config.maxUnpairedSharesPerSide());
                        int totalFlipSh;
                        if (effectiveFlipMode == FLIP_MODE_RESCUE_CLOSE_ONLY) {
                            totalFlipSh = Math.min(flipCapSh, roundedAbsDeltaQ);
                        } else {
                            int addClip = computeClipShares(
                                    equityUsd, flipDownMc, pDown - (flipDownMc * 1e-3), -lastZTwap, -lastBankedSigma,
                                    false, true, false, config.maxUnpairedSharesPerSide(), downLockMaxRiskUsd);
                            int maxNewNetSh = (int) Math.floor(downLockMaxRiskUsd / (flipDownMc * 1e-3));
                            int netFlipSh = Math.min(addClip, Math.min(maxNewNetSh, flipCapSh));
                            totalFlipSh = Math.min(flipCapSh, roundedAbsDeltaQ + Math.max(0, netFlipSh));
                        }
                        if (totalFlipSh >= config.baseClipShares()) {
                            desiredDownMc = flipDownMc;
                            desiredDownShares = totalFlipSh;
                            desiredDownPairing = false;
                            downLadderFloorMc = LOCK_IN_FLIP_MIN_MC;
                            downExtraMargin = FLIP_EXTRA_EDGE;
                        }
                    }
                }
                if (desiredDownMc == 0 && arbDownMc > 0) {
                    desiredDownMc = arbDownMc;
                    desiredDownShares = Math.min(config.maxUnpairedSharesPerSide(), roundedAbsDeltaQ);
                    desiredDownPairing = true;
                }

                // 2_ADD_SAME_SIDE on UP: bounded in pre-lock, unlocked up to maxUnpairedSharesPerSide in Lock-In / Pre-Quote Lock-In
                int effUpCapSh = isLockInOrPreQuote ? config.maxUnpairedSharesPerSide() : config.pre60MaxUnpairedShares();
                double effUpMaxUsd = isLockInOrPreQuote ? upLockMaxRiskUsd : pre60MaxRiskUsd;
                long sameSideCooldownMs = isLockInOrPreQuote ? LOCK_IN_SAME_SIDE_ADD_COOLDOWN_MS : PRE60_SAME_SIDE_ADD_COOLDOWN_MS;
                double unpairedCostUsd = absDeltaQ * vwapUp;
                int addFloorMc = Math.max(baseMinFloorMc, Math.max(minQuotePriceMc, floorToCentMc(vwapUp) - 10));
                boolean upDirAligned = isFinalLockIn
                        ? (lastZTwap >= config.minLockInZTwap())
                        : (isPreQuoteLockIn ? (lastZTwap >= preQuoteMinZ) : (sHatRef >= targetTwapOpenUsd));
                boolean upStrongLock = isFinalLockIn && (lastZTwap >= 1.10 || lastBankedSigma >= 0.80);
                boolean upRegimeOk = isFinalLockIn
                        ? (calmSync || upStrongLock)
                        : (calmSync && !toxicVolRegime && !whipsawRegime);
                boolean upMomentumOk = !upToxicCascade
                        && (upStrongLock || (lastSignedOfi1s >= 0.05 && upOfi5sOk && imp1500Sigma >= -0.15));
                boolean upCooldownOk = hasAnyRestingSlot(true) || (nowMs - lastUpFillMs) >= sameSideCooldownMs;
                if (!clobCongested
                        && allowFreshUnpaired
                        && upShieldClear
                        && upRegimeOk
                        && upCooldownOk
                        && pUp >= Math.max(ADD_WINNER_MIN_PROB, vwapUp + ADD_WINNER_MIN_GAIN_OVER_VWAP)
                        && upDirAligned
                        && absDeltaQ + config.baseClipShares() <= effUpCapSh + 1e-6
                        && unpairedCostUsd + 1e-6 < effUpMaxUsd
                        && upMomentumOk) {
                    double invFrac = Math.min(1.0, Math.max(
                            effUpCapSh > 0 ? (absDeltaQ / effUpCapSh) : 1.0,
                            effUpMaxUsd > 0.0 ? (unpairedCostUsd / effUpMaxUsd) : 0.0));
                    double skewMult = (isFinalLockIn && (lastZTwap >= 1.55 || lastBankedSigma >= 1.0)) ? 0.35 : 1.0;
                    double skew = skewMult * config.inventorySkewGamma() * invFrac;
                    upLadderFloorMc = addFloorMc;
                    upExtraMargin = skew;
                    desiredUpMc = computeFreshOrAddBidMc(
                            true, pUp, lastBestBidUp, lastBestAskUp, skew, addFloorMc,
                            isFinalLockIn, isPreQuoteLockIn, false, isPreLock, true, canStepInsideUp);
                    if (desiredUpMc > 0) {
                        int rawClip = computeClipShares(
                                equityUsd, desiredUpMc, pUp - (desiredUpMc * 1e-3), lastZTwap, lastBankedSigma,
                                false, isLockInOrPreQuote, isPreQuoteLockIn, effUpCapSh, effUpMaxUsd);
                        int remRiskSh = (int) Math.floor((effUpMaxUsd - unpairedCostUsd) / (desiredUpMc * 1e-3));
                        int remCapSh = effUpCapSh - roundedAbsDeltaQ;
                        int addSh = Math.min(rawClip, Math.min(remRiskSh, remCapSh));
                        if (addSh >= config.baseClipShares()) {
                            desiredUpShares = addSh;
                        } else {
                            desiredUpMc = 0;
                        }
                    }
                }
            } else {
                // Held DOWN (roundedAbsDeltaQ >= baseClipShares):
                int arbUpMc = computeArbPairingBidMc(
                        pUp, -lastZTwap, vwapDown, lastBestBidUp, lastBestAskUp, tauMs, isPreQuoteLockIn, canStepInsideUp);
                boolean arbNearTouchUp = arbUpMc > 0
                        && (floorToCentMc(lastBestBidUp) - arbUpMc) <= 10;

                int effectiveFlipMode = (clobCongested && lockInFlipMode == FLIP_MODE_RESCUE_AND_FLIP)
                        ? FLIP_MODE_RESCUE_CLOSE_ONLY
                        : lockInFlipMode;
                boolean downHeldBankedWeak = effectiveFlipMode != FLIP_MODE_RESCUE_CLOSE_ONLY
                        || (-lastBankedSigma) < FLIP_RESCUE_MAX_HELD_BANKED_SIGMA;
                boolean canFlipToUp = effectiveFlipMode != FLIP_MODE_HOLD
                        && isFinalLockIn
                        && !arbNearTouchUp
                        && allowFreshUnpaired
                        && flipsInCandle < MAX_FLIPS_PER_CANDLE
                        && upShieldClear
                        && downHeldBankedWeak
                        && lastZTwap >= lockInFlipMinZ
                        && pUp >= LOCK_IN_FLIP_MIN_PROB;
                if (canFlipToUp) {
                    int flipUpMc = computeFreshOrAddBidMc(
                            true, pUp, lastBestBidUp, lastBestAskUp, FLIP_EXTRA_EDGE,
                            LOCK_IN_FLIP_MIN_MC, true, false, true, false, true, canStepInsideUp);
                    if (flipUpMc > 0) {
                        int flipCapSh = Math.min(config.maxClipShares(), config.maxUnpairedSharesPerSide());
                        int totalFlipSh;
                        if (effectiveFlipMode == FLIP_MODE_RESCUE_CLOSE_ONLY) {
                            totalFlipSh = Math.min(flipCapSh, roundedAbsDeltaQ);
                        } else {
                            int addClip = computeClipShares(
                                    equityUsd, flipUpMc, pUp - (flipUpMc * 1e-3), lastZTwap, lastBankedSigma,
                                    false, true, false, config.maxUnpairedSharesPerSide(), upLockMaxRiskUsd);
                            int maxNewNetSh = (int) Math.floor(upLockMaxRiskUsd / (flipUpMc * 1e-3));
                            int netFlipSh = Math.min(addClip, Math.min(maxNewNetSh, flipCapSh));
                            totalFlipSh = Math.min(flipCapSh, roundedAbsDeltaQ + Math.max(0, netFlipSh));
                        }
                        if (totalFlipSh >= config.baseClipShares()) {
                            desiredUpMc = flipUpMc;
                            desiredUpShares = totalFlipSh;
                            desiredUpPairing = false;
                            upLadderFloorMc = LOCK_IN_FLIP_MIN_MC;
                            upExtraMargin = FLIP_EXTRA_EDGE;
                        }
                    }
                }
                if (desiredUpMc == 0 && arbUpMc > 0) {
                    desiredUpMc = arbUpMc;
                    desiredUpShares = Math.min(config.maxUnpairedSharesPerSide(), roundedAbsDeltaQ);
                    desiredUpPairing = true;
                }

                // 2_ADD_SAME_SIDE on DOWN
                int effDownCapSh = isLockInOrPreQuote ? config.maxUnpairedSharesPerSide() : config.pre60MaxUnpairedShares();
                double effDownMaxUsd = isLockInOrPreQuote ? downLockMaxRiskUsd : pre60MaxRiskUsd;
                long sameSideCooldownMs = isLockInOrPreQuote ? LOCK_IN_SAME_SIDE_ADD_COOLDOWN_MS : PRE60_SAME_SIDE_ADD_COOLDOWN_MS;
                double unpairedCostUsd = absDeltaQ * vwapDown;
                int addFloorMc = Math.max(baseMinFloorMc, Math.max(minQuotePriceMc, floorToCentMc(vwapDown) - 10));
                boolean downDirAligned = isFinalLockIn
                        ? ((-lastZTwap) >= config.minLockInZTwap())
                        : (isPreQuoteLockIn ? ((-lastZTwap) >= preQuoteMinZ) : (sHatRef <= targetTwapOpenUsd));
                boolean downStrongLock = isFinalLockIn && (lastZTwap <= -1.10 || lastBankedSigma <= -0.80);
                boolean downRegimeOk = isFinalLockIn
                        ? (calmSync || downStrongLock)
                        : (calmSync && !toxicVolRegime && !whipsawRegime);
                boolean downMomentumOk = !downToxicCascade
                        && (downStrongLock || (lastSignedOfi1s <= -0.05 && downOfi5sOk && imp1500Sigma <= 0.15));
                boolean downCooldownOk = hasAnyRestingSlot(false) || (nowMs - lastDownFillMs) >= sameSideCooldownMs;
                if (!clobCongested
                        && allowFreshUnpaired
                        && downShieldClear
                        && downRegimeOk
                        && downCooldownOk
                        && pDown >= Math.max(ADD_WINNER_MIN_PROB, vwapDown + ADD_WINNER_MIN_GAIN_OVER_VWAP)
                        && downDirAligned
                        && absDeltaQ + config.baseClipShares() <= effDownCapSh + 1e-6
                        && unpairedCostUsd + 1e-6 < effDownMaxUsd
                        && downMomentumOk) {
                    double invFrac = Math.min(1.0, Math.max(
                            effDownCapSh > 0 ? (absDeltaQ / effDownCapSh) : 1.0,
                            effDownMaxUsd > 0.0 ? (unpairedCostUsd / effDownMaxUsd) : 0.0));
                    double skewMult = (isFinalLockIn && (lastZTwap <= -1.55 || lastBankedSigma <= -1.0)) ? 0.35 : 1.0;
                    double skew = skewMult * config.inventorySkewGamma() * invFrac;
                    downLadderFloorMc = addFloorMc;
                    downExtraMargin = skew;
                    desiredDownMc = computeFreshOrAddBidMc(
                            false, pDown, lastBestBidDown, lastBestAskDown, skew, addFloorMc,
                            isFinalLockIn, isPreQuoteLockIn, false, isPreLock, true, canStepInsideDown);
                    if (desiredDownMc > 0) {
                        int rawClip = computeClipShares(
                                equityUsd, desiredDownMc, pDown - (desiredDownMc * 1e-3), -lastZTwap, -lastBankedSigma,
                                false, isLockInOrPreQuote, isPreQuoteLockIn, effDownCapSh, effDownMaxUsd);
                        int remRiskSh = (int) Math.floor((effDownMaxUsd - unpairedCostUsd) / (desiredDownMc * 1e-3));
                        int remCapSh = effDownCapSh - roundedAbsDeltaQ;
                        int addSh = Math.min(rawClip, Math.min(remRiskSh, remCapSh));
                        if (addSh >= config.baseClipShares()) {
                            desiredDownShares = addSh;
                        } else {
                            desiredDownMc = 0;
                        }
                    }
                }
            }

            // Coordinate passive desired quotes with any active or newly triggered Taker FAK order
            // NEVER cancel an already-resting passive pairing bid to chase a 350..3000ms FAK!
            if (enableTakerPairing && inFlightTakerId.isEmpty() && roundedAbsDeltaQ >= config.baseClipShares()) {
                boolean cancellingStrandedForEscape = tryEvaluateTakerPairing(
                        nowMs, tauMs, isPreQuoteLockIn, deltaQ > 0.0, roundedAbsDeltaQ,
                        pUp, pDown, vwapUp, vwapDown);
                if (cancellingStrandedForEscape) {
                    if (deltaQ > 0.0) {
                        desiredDownMc = 0;
                        desiredDownShares = 0;
                        desiredDownPairing = false;
                    } else {
                        desiredUpMc = 0;
                        desiredUpShares = 0;
                        desiredUpPairing = false;
                    }
                }
            }
            if (!inFlightTakerId.isEmpty()) {
                if (inFlightTakerIsUp && desiredUpMc > 0) {
                    if (desiredUpPairing) {
                        int remPair = desiredUpShares - inFlightTakerShares;
                        if (remPair >= config.baseClipShares()) {
                            desiredUpShares = remPair;
                        } else {
                            desiredUpMc = 0;
                            desiredUpShares = 0;
                            desiredUpPairing = false;
                        }
                    } else {
                        int capped = capPassiveUnpairedForInFlightTaker(
                                desiredUpMc, desiredUpShares, deltaQ, vwapUp, upLockMaxRiskUsd);
                        if (capped >= config.baseClipShares()) {
                            desiredUpShares = capped;
                        } else {
                            desiredUpMc = 0;
                            desiredUpShares = 0;
                        }
                    }
                } else if (!inFlightTakerIsUp && desiredDownMc > 0) {
                    if (desiredDownPairing) {
                        int remPair = desiredDownShares - inFlightTakerShares;
                        if (remPair >= config.baseClipShares()) {
                            desiredDownShares = remPair;
                        } else {
                            desiredDownMc = 0;
                            desiredDownShares = 0;
                            desiredDownPairing = false;
                        }
                    } else {
                        int capped = capPassiveUnpairedForInFlightTaker(
                                desiredDownMc, desiredDownShares, -deltaQ, vwapDown, downLockMaxRiskUsd);
                        if (capped >= config.baseClipShares()) {
                            desiredDownShares = capped;
                        } else {
                            desiredDownMc = 0;
                            desiredDownShares = 0;
                        }
                    }
                }
            }

            reconcileDesiredQuotes(
                    nowMs,
                    isFinalLockIn,
                    isPreQuoteLockIn,
                    isPreLock,
                    pUp,
                    pDown,
                    openUp,
                    openDown,
                    vwapUp,
                    vwapDown,
                    desiredUpMc,
                    desiredUpShares,
                    desiredUpPairing,
                    upLadderFloorMc,
                    upExtraMargin,
                    desiredDownMc,
                    desiredDownShares,
                    desiredDownPairing,
                    downLadderFloorMc,
                    downExtraMargin
            );

            if (!clobCongested
                    && enableTakerLockIn
                    && inFlightTakerId.isEmpty()
                    && isFinalLockIn
                    && allowFreshUnpaired
                    && roundedAbsDeltaQ < config.baseClipShares()) {
                tryEvaluateTakerLockIn(
                        nowMs, tauMs, pUp, pDown, openUp, vwapUp, openDown, vwapDown,
                        equityUsd, lockMaxRiskUsd, sig1s, imp1500Sigma,
                        calmSync, toxicVolRegime, whipsawRegime, upShieldClear, downShieldClear);
            }
        } finally {
            evaluatingQuotes = false;
        }
    }

    private double computeAdverseFlowHaircut(boolean isUp, long nowMs) {
        if ((crossVenueLeadBeta <= 0.0 && ofi5sLogitWeight <= 0.0)
                || lastFlowToxicityMs <= 0L
                || (nowMs - lastFlowToxicityMs) > FLOW_TOXICITY_MAX_AGE_MS) {
            return 0.0;
        }
        double refUsd = !Double.isNaN(lastSHatUsd)
                ? lastSHatUsd
                : (!Double.isNaN(lastFastSpotUsd) ? lastFastSpotUsd : lastPbPriceUsd);
        double sig1s = effectiveSig1sUsd(refUsd, 1e-4);
        double adverseLeadSigma = isUp
                ? Math.clamp(Math.max(0.0, -lastCrossVenueLeadUsd) / sig1s, 0.0, 3.0)
                : Math.clamp(Math.max(0.0, lastCrossVenueLeadUsd) / sig1s, 0.0, 3.0);
        double adverseOfi5s = isUp
                ? Math.max(0.0, -lastSignedOfi5s)
                : Math.max(0.0, lastSignedOfi5s);
        if (adverseLeadSigma <= 0.0 && adverseOfi5s <= 0.0) {
            return 0.0;
        }
        double pSide = isUp ? lastModelProbUp : (1.0 - lastModelProbUp);
        double dpDlogit = Double.isFinite(pSide) ? Math.max(0.06, pSide * (1.0 - pSide)) : 0.16;
        return dpDlogit * (crossVenueLeadBeta * adverseLeadSigma + ofi5sLogitWeight * adverseOfi5s);
    }

    private double effectiveSig1sUsd(double refPriceUsd, double minAbsFloor) {
        double staticSig = refPriceUsd * minSigma1sRatio;
        double combined = useDynamicVolatility ? Math.max(staticSig, latestSig1sUsd) : staticSig;
        return Math.max(minAbsFloor, combined);
    }

    private double resolveSizingEquityUsd(double openUp, double vwapUp, double openDown, double vwapDown) {
        double totalEquityUsd = estimateTotalEquityUsd(openUp, vwapUp, openDown, vwapDown);
        if (compoundProfits) {
            return totalEquityUsd;
        }
        double initialCap = context.getInitialCapitalUsd();
        return initialCap > 0.0 ? Math.min(totalEquityUsd, initialCap) : totalEquityUsd;
    }

    private double estimateTotalEquityUsd(double openUp, double vwapUp, double openDown, double vwapDown) {
        double available = context.getAccountBalanceUsd();
        double reserved = context.getReservedBuyCollateralUsd();
        double pendingSettle = context.getPendingSettlementUsd();
        double openCost = (openUp * vwapUp) + (openDown * vwapDown);
        return Math.max(0.0, available + reserved + pendingSettle + openCost);
    }

    private double computeMaxUnpairedRiskUsd(double equityUsd, boolean isLockMode) {
        double frac = isLockMode ? config.maxUnpairedEquityFraction() : config.pre60MaxUnpairedEquityFraction();
        int capSh = isLockMode ? config.maxUnpairedSharesPerSide() : config.pre60MaxUnpairedShares();
        if (capSh <= 0) {
            return 0.0;
        }
        double minFloorUsd = config.baseClipShares() * (isLockMode ? 3.0 * 0.96 : 2.0 * 0.55);
        if (frac <= 0.0) {
            return capSh * 1.0;
        }
        return Math.max(minFloorUsd, equityUsd * frac);
    }

    private double resolveSideLockMaxRiskUsd(double baseLockMaxRiskUsd, double zSide, double bankedSide) {
        if (convictionSizingPower <= 1.0 || zSide >= 1.45 || bankedSide >= 0.90) {
            return baseLockMaxRiskUsd;
        }
        double minFloorUsd = config.baseClipShares() * 3.0 * 0.96;
        return Math.min(baseLockMaxRiskUsd, Math.max(minFloorUsd, baseLockMaxRiskUsd / convictionSizingPower));
    }

    private double resolvePreQuoteMaxRiskUsd(double sideLockMaxRiskUsd, double baseLockMaxRiskUsd) {
        if (preQuoteClipScale == 1.0) {
            return sideLockMaxRiskUsd;
        }
        double minFloorUsd = config.baseClipShares() * 3.0 * 0.96;
        return Math.min(baseLockMaxRiskUsd, Math.max(minFloorUsd, sideLockMaxRiskUsd * preQuoteClipScale));
    }

    private int computeClipShares(
            double equityUsd,
            int priceMc,
            double edge,
            double zSide,
            double bankedSide,
            boolean isFreshFlatEntry,
            boolean isLockMode,
            boolean isPreQuoteLockIn,
            int sideShareCap,
            double maxUnpairedUsd) {
        double baseFrac = isLockMode
                ? config.clipEquityFraction()
                : (isFreshFlatEntry ? config.freshClipEquityFraction() : config.clipEquityFraction());
        if (isPreQuoteLockIn && preQuoteClipScale != 1.0) {
            baseFrac *= preQuoteClipScale;
        }
        if (baseFrac <= 0.0 || priceMc <= 0) {
            return config.baseClipShares();
        }
        double price = priceMc * 1e-3;
        double convictionMult = 1.0;
        if (isLockMode) {
            if ((zSide >= 2.0 && bankedSide >= 1.2) || zSide >= 2.35) {
                convictionMult = 2.50;
            } else if (zSide >= 1.45 || bankedSide >= 0.90) {
                convictionMult = 1.75;
            }
            if (convictionMult > 1.0 && convictionSizingPower != 1.0) {
                convictionMult = Math.pow(convictionMult, convictionSizingPower);
            }
        } else if (edge >= 0.035) {
            convictionMult = 1.15;
        }
        double targetNotionalUsd = Math.min(maxUnpairedUsd, equityUsd * baseFrac * convictionMult);
        int rawShares = (int) Math.floor((targetNotionalUsd + 1e-6) / price);
        int effectiveMaxClip = (isPreQuoteLockIn && preQuoteClipScale < 1.0)
                ? Math.max(config.baseClipShares(), (int) Math.floor(config.maxClipShares() * preQuoteClipScale + 1e-6))
                : config.maxClipShares();
        int upperCap = Math.min(effectiveMaxClip, sideShareCap);
        return Math.clamp(rawShares, config.baseClipShares(), Math.max(config.baseClipShares(), upperCap));
    }

    private int computeFreshOrAddBidMc(
            boolean isUp,
            double fairProbSide,
            double bestBidSide,
            double bestAskSide,
            double extraSkewMargin,
            int minFloorMc,
            boolean isFinalLockIn,
            boolean isPreQuoteLockIn,
            boolean isReversalRescue,
            boolean isPreLock,
            boolean flowPermits,
            boolean canStepInsideSpread) {
        boolean isLockInOrPreQuote = isFinalLockIn || isPreQuoteLockIn;
        double maxAllowedSpread = isLockInOrPreQuote ? MAX_LOCK_IN_BOOK_SPREAD : MAX_PRE60_BOOK_SPREAD;
        double reqMinProb = (!isLockInOrPreQuote && isPreLock) ? PRE_LOCK_MIN_FAIR_PROB : MIN_UNPAIRED_FAIR_PROB;
        if (!flowPermits
                || fairProbSide < reqMinProb
                || bestAskSide <= 0.02
                || bestBidSide <= 0.0
                || (bestAskSide - bestBidSide) > maxAllowedSpread) {
            return 0;
        }

        // CLOB Disagreement Guard in Pair-Harvesting mode: avoid fading strong multi-minute CLOB momentum breakouts
        if (!isLockInOrPreQuote) {
            double midSide = 0.5 * (bestBidSide + bestAskSide);
            if ((fairProbSide - midSide) > MAX_PRE60_CLOB_DISAGREEMENT) {
                return 0;
            }
        }

        double zSide = isUp ? lastZTwap : -lastZTwap;
        int bidMc = floorToCentMc(bestBidSide);
        int maxPostOnlyMc = strictBelowAskCentMc(bestAskSide);
        int minAllowedMc = Math.max(minQuotePriceMc, minFloorMc);
        if (maxPostOnlyMc < minAllowedMc) {
            return 0;
        }

        double reqMargin = resolveEffectiveEntryMargin(isUp, isFinalLockIn, isPreQuoteLockIn, isPreLock, extraSkewMargin);
        int capMc;
        int maxBidOffsetMc;
        int maxSpreadStepMc;
        if (isFinalLockIn) {
            double reqMinZ = isReversalRescue ? lockInFlipMinZ : config.minLockInZTwap();
            if (zSide < reqMinZ) {
                return 0;
            }
            if (config.requireCalcTwapConfirm() && hasValidCalcTwap) {
                double zCalcSide = isUp ? lastZCalcTwap : -lastZCalcTwap;
                if (zCalcSide < reqMinZ) {
                    return 0;
                }
            }
            double bankedSide = isUp ? lastBankedSigma : -lastBankedSigma;
            capMc = resolveFinalLockInCapMc(zSide, bankedSide);
            maxBidOffsetMc = MAX_LOCK_IN_BID_OFFSET_MC;
            maxSpreadStepMc = canStepInsideSpread ? MAX_LOCK_IN_SPREAD_STEP_MC : 0;
        } else if (isPreQuoteLockIn) {
            if (zSide < preQuoteMinZ) {
                return 0;
            }
            capMc = Math.min(PRE_QUOTE_CAP_MC, maxFreshEntryPriceMc);
            maxBidOffsetMc = MAX_LOCK_IN_BID_OFFSET_MC;
            maxSpreadStepMc = canStepInsideSpread ? MAX_LOCK_IN_SPREAD_STEP_MC : 0;
        } else {
            capMc = maxPre60EntryPriceMc;
            maxBidOffsetMc = MAX_FRESH_BID_OFFSET_MC;
            maxSpreadStepMc = canStepInsideSpread ? 10 : 0;
        }

        int fairFloorCentMc = ((int) Math.floor((fairProbSide - reqMargin) * 100.0 + 1e-9)) * 10;
        int spreadStepCapMc = Math.min(maxPostOnlyMc, bidMc + maxSpreadStepMc);
        int targetMc = Math.min(spreadStepCapMc, Math.min(capMc, fairFloorCentMc));
        if (targetMc < minAllowedMc || (bidMc - targetMc) > maxBidOffsetMc) {
            return 0;
        }
        return targetMc;
    }

    private double resolveEffectiveEntryMargin(
            boolean isUp,
            boolean isFinalLockIn,
            boolean isPreQuoteLockIn,
            boolean isPreLock,
            double extraSkewMargin) {
        if (isFinalLockIn) {
            double bankedSide = isUp ? lastBankedSigma : -lastBankedSigma;
            double baseLockEdge = bankedSide >= 1.2 ? Math.max(0.011, config.minLockInEdge() - 0.003) : config.minLockInEdge();
            return baseLockEdge + extraSkewMargin;
        }
        if (isPreQuoteLockIn) {
            return config.minLockInEdge() + PRE_QUOTE_EXTRA_EDGE + extraSkewMargin;
        }
        double preLockAdd = isPreLock ? PRE_LOCK_EXTRA_EDGE : 0.0;
        return config.entryEdgeMargin() + preLockAdd + extraSkewMargin;
    }

    private int resolveFinalLockInCapMc(double zSide, double bankedSide) {
        if (maxFreshEntryPriceMc >= 970
                && zSide >= ULTRA_LOCK_IN_Z_FOR_97C
                && bankedSide >= ULTRA_LOCK_IN_BANKED_SIGMA) {
            return maxFreshEntryPriceMc;
        }
        if (zSide >= DEEP_LOCK_IN_Z_FOR_96C) {
            return Math.min(960, maxFreshEntryPriceMc);
        }
        return Math.min(LOCK_IN_NORMAL_CAP_MC, maxFreshEntryPriceMc);
    }

    private int computeArbPairingBidMc(
            double fairProbOpp,
            double zHeld,
            double vwapHeld,
            double bestBidOpp,
            double bestAskOpp,
            long tauMs,
            boolean isPreQuoteLockIn,
            boolean canStepInsideOpp) {
        if (vwapHeld <= 0.0 || bestAskOpp <= 0.02 || bestBidOpp <= 0.0) {
            return 0;
        }
        // Hold confirmed winners inside Final 60s TWAP Lock-In (z_TWAP >= 0.95) or active Pre-Quote Lock-In!
        if ((tauMs <= TWAP_WINDOW_MS && zHeld >= LOCK_IN_HOLD_WINNER_Z)
                || (isPreQuoteLockIn && zHeld >= preQuoteMinZ)) {
            return 0;
        }
        int bidMc = floorToCentMc(bestBidOpp);
        int strictAskCapMc = strictBelowAskCentMc(bestAskOpp);
        if (strictAskCapMc < minQuotePriceMc) {
            return 0;
        }

        int maxPostOnlyMc = canStepInsideOpp
                ? Math.min(bidMc + 10, strictAskCapMc)
                : Math.min(bidMc, strictAskCapMc);

        // Tier 1: Risk-free Profit-Merge (vwapHeld + p_opp <= maxPairCostSum = 0.990)
        int maxProfitPairMc = ((int) Math.floor((config.maxPairCostSum() - vwapHeld) * 100.0 + 1e-9)) * 10;
        int maxProfitFairMc = ((int) Math.floor((fairProbOpp - config.minPairFairEdge()) * 100.0 + 1e-9)) * 10;
        int tier1Mc = Math.min(maxPostOnlyMc, Math.min(maxProfitPairMc, maxProfitFairMc));

        // Tier 2: Sunk-cost-free Adverse-Breakout Escape MERGE in tau > 60s when BTC genuinely broke against held clip
        int tier2Mc = 0;
        if (tauMs > TWAP_WINDOW_MS && fairProbOpp >= ESCAPE_MIN_OPP_PROB) {
            int maxEscapeCostMc = Math.min(
                    ESCAPE_MAX_OPP_PRICE_MC,
                    ((int) Math.floor((config.maxEscapePairCostSum() - vwapHeld) * 100.0 + 1e-9)) * 10);
            int maxEscapeFairMc = ((int) Math.floor((fairProbOpp - config.escapePairFairEdge()) * 100.0 + 1e-9)) * 10;
            tier2Mc = Math.min(maxPostOnlyMc, Math.min(maxEscapeCostMc, maxEscapeFairMc));
        }

        int pairTargetMc = Math.max(tier1Mc, tier2Mc);
        if (pairTargetMc >= minQuotePriceMc && pairTargetMc <= 940 && (bidMc - pairTargetMc) <= MAX_PAIR_BID_OFFSET_MC) {
            return pairTargetMc;
        }
        return 0;
    }

    private void reconcileDesiredQuotes(
            long nowMs,
            boolean isFinalLockIn,
            boolean isPreQuoteLockIn,
            boolean isPreLock,
            double pUp,
            double pDown,
            double openUp,
            double openDown,
            double vwapUp,
            double vwapDown,
            int desiredUpMc,
            int desiredUpShares,
            boolean desiredUpPairing,
            int upLadderFloorMc,
            double upExtraMargin,
            int desiredDownMc,
            int desiredDownShares,
            boolean desiredDownPairing,
            int downLadderFloorMc,
            double downExtraMargin) {
        boolean isLockInOrPreQuote = isFinalLockIn || isPreQuoteLockIn;
        if (ladderLevels == 1) {
            reconcileSingleSlotQuotes(
                    nowMs, isLockInOrPreQuote, pUp, pDown, vwapUp, vwapDown,
                    desiredUpMc, desiredUpShares, desiredUpPairing,
                    desiredDownMc, desiredDownShares, desiredDownPairing);
            return;
        }

        long upCooldownMs = (isLockInOrPreQuote || desiredUpPairing) ? LOCK_IN_REQUOTE_COOLDOWN_MS : config.requoteCooldownMs();
        long downCooldownMs = (isLockInOrPreQuote || desiredDownPairing) ? LOCK_IN_REQUOTE_COOLDOWN_MS : config.requoteCooldownMs();
        long addCooldownMs = isLockInOrPreQuote ? LOCK_IN_SAME_SIDE_ADD_COOLDOWN_MS : PRE60_SAME_SIDE_ADD_COOLDOWN_MS;
        double escapeKeepEdge = Math.max(0.010, config.escapePairFairEdge() - 0.010);
        double maxAllowedPairSum = isFinalLockIn ? config.maxPairCostSum() : config.maxEscapePairCostSum();
        int maxBidOffsetMc = isLockInOrPreQuote ? MAX_LOCK_IN_BID_OFFSET_MC : MAX_FRESH_BID_OFFSET_MC;

        double upEntryMargin = resolveEffectiveEntryMargin(true, isFinalLockIn, isPreQuoteLockIn, isPreLock, upExtraMargin);
        double downEntryMargin = resolveEffectiveEntryMargin(false, isFinalLockIn, isPreQuoteLockIn, isPreLock, downExtraMargin);

        int upRungs = buildDesiredLadder(
                desiredUpMc, desiredUpShares, desiredUpPairing, upLadderFloorMc,
                lastBestBidUp, maxBidOffsetMc, desiredUpLadderMcs, desiredUpLadderShares);
        int downRungs = buildDesiredLadder(
                desiredDownMc, desiredDownShares, desiredDownPairing, downLadderFloorMc,
                lastBestBidDown, maxBidOffsetMc, desiredDownLadderMcs, desiredDownLadderShares);

        // Phase 1: Cancel invalidated or rolled-off slots while preserving matching FIFO ladder slots
        double freeAvailUsd = context.getAccountBalanceUsd();
        reconcileSideLadderCancellations(
                true, nowMs, isLockInOrPreQuote, pUp, vwapDown, desiredUpPairing,
                upRungs, desiredUpLadderMcs, desiredUpLadderShares, upRungMatched,
                upCooldownMs, escapeKeepEdge, maxAllowedPairSum, upEntryMargin, lastBestAskUp, freeAvailUsd);
        freeAvailUsd = context.getAccountBalanceUsd();
        reconcileSideLadderCancellations(
                false, nowMs, isLockInOrPreQuote, pDown, vwapUp, desiredDownPairing,
                downRungs, desiredDownLadderMcs, desiredDownLadderShares, downRungMatched,
                downCooldownMs, escapeKeepEdge, maxAllowedPairSum, downEntryMargin, lastBestAskDown, freeAvailUsd);

        // Phase 2: Prepare new passive BUY commands for unmatched ladder rungs within remaining budget
        double remainingBudgetUsd = context.getAccountBalanceUsd();
        int cmdCount = 0;
        if (desiredDownPairing && !desiredUpPairing) {
            cmdCount = appendNewLadderCommands(
                    false, nowMs, downRungs, desiredDownShares, desiredDownPairing,
                    desiredDownLadderMcs, desiredDownLadderShares, downRungMatched,
                    openDown, lastDownFillMs, lastQuoteSubmitDownMs, addCooldownMs, downCooldownMs,
                    remainingBudgetUsd, cmdCount);
            remainingBudgetUsd = Math.max(0.0, context.getAccountBalanceUsd() - newlyPreparedNotionalUsd(false, cmdCount));
            cmdCount = appendNewLadderCommands(
                    true, nowMs, upRungs, desiredUpShares, false,
                    desiredUpLadderMcs, desiredUpLadderShares, upRungMatched,
                    openUp, lastUpFillMs, lastQuoteSubmitUpMs, addCooldownMs, upCooldownMs,
                    remainingBudgetUsd, cmdCount);
        } else if (desiredUpPairing && !desiredDownPairing) {
            cmdCount = appendNewLadderCommands(
                    true, nowMs, upRungs, desiredUpShares, true,
                    desiredUpLadderMcs, desiredUpLadderShares, upRungMatched,
                    openUp, lastUpFillMs, lastQuoteSubmitUpMs, addCooldownMs, upCooldownMs,
                    remainingBudgetUsd, cmdCount);
            remainingBudgetUsd = Math.max(0.0, context.getAccountBalanceUsd() - newlyPreparedNotionalUsd(true, cmdCount));
            cmdCount = appendNewLadderCommands(
                    false, nowMs, downRungs, desiredDownShares, false,
                    desiredDownLadderMcs, desiredDownLadderShares, downRungMatched,
                    openDown, lastDownFillMs, lastQuoteSubmitDownMs, addCooldownMs, downCooldownMs,
                    remainingBudgetUsd, cmdCount);
        } else {
            double upReqUsd = desiredUpShares * (desiredUpMc * 1e-3);
            double downReqUsd = desiredDownShares * (desiredDownMc * 1e-3);
            boolean bothSidesActive = upRungs > 0 && downRungs > 0;
            double upBudget = (bothSidesActive && (upReqUsd + downReqUsd) > remainingBudgetUsd)
                    ? (remainingBudgetUsd * 0.5)
                    : remainingBudgetUsd;
            cmdCount = appendNewLadderCommands(
                    true, nowMs, upRungs, desiredUpShares, desiredUpPairing,
                    desiredUpLadderMcs, desiredUpLadderShares, upRungMatched,
                    openUp, lastUpFillMs, lastQuoteSubmitUpMs, addCooldownMs, upCooldownMs,
                    upBudget, cmdCount);
            double usedUpUsd = newlyPreparedNotionalUsd(true, cmdCount);
            cmdCount = appendNewLadderCommands(
                    false, nowMs, downRungs, desiredDownShares, desiredDownPairing,
                    desiredDownLadderMcs, desiredDownLadderShares, downRungMatched,
                    openDown, lastDownFillMs, lastQuoteSubmitDownMs, addCooldownMs, downCooldownMs,
                    Math.max(0.0, remainingBudgetUsd - usedUpUsd), cmdCount);
        }

        dispatchPreparedBatch(cmdCount);
    }

    private void reconcileSingleSlotQuotes(
            long nowMs,
            boolean isLockInOrPreQuote,
            double pUp,
            double pDown,
            double vwapUp,
            double vwapDown,
            int desiredUpMc,
            int desiredUpShares,
            boolean desiredUpPairing,
            int desiredDownMc,
            int desiredDownShares,
            boolean desiredDownPairing) {
        boolean needSubmitUp = false;
        boolean needSubmitDown = false;
        long upCooldownMs = (isLockInOrPreQuote || desiredUpPairing) ? LOCK_IN_REQUOTE_COOLDOWN_MS : config.requoteCooldownMs();
        long downCooldownMs = (isLockInOrPreQuote || desiredDownPairing) ? LOCK_IN_REQUOTE_COOLDOWN_MS : config.requoteCooldownMs();
        double freeAvailUsd = context.getAccountBalanceUsd();
        double escapeKeepEdge = Math.max(0.010, config.escapePairFairEdge() - 0.010);
        boolean strictFinalLock = activeCandleEndMs > 0L && (activeCandleEndMs - nowMs) <= TWAP_WINDOW_MS;
        double maxAllowedPairSum = strictFinalLock ? config.maxPairCostSum() : config.maxEscapePairCostSum();

        if (desiredUpMc <= 0) {
            cancelSlotIfResting(true, 0);
        } else if (restingUpIds[0].isEmpty()) {
            needSubmitUp = true;
        } else if (!cancelPendingUp[0]) {
            double restPx = restingUpPriceMcs[0] * 1e-3;
            int effDesiredUpSh = computeAffordableReplacementShares(
                    freeAvailUsd, restingUpShares[0], restPx, desiredUpMc, desiredUpShares);

            boolean modeChangedUp = restingUpPairing[0] != desiredUpPairing;
            boolean isEscapeRestUp = desiredUpPairing && vwapDown > 0.0 && (vwapDown + restPx) > config.maxPairCostSum() + 1e-6;
            boolean violatedPairCap = desiredUpPairing && vwapDown > 0.0
                    && (vwapDown + restPx) > maxAllowedPairSum + 1e-6;
            double reqKeepEdge = desiredUpPairing
                    ? (isEscapeRestUp ? escapeKeepEdge : PAIR_KEEP_EDGE)
                    : config.keepEdgeMargin();
            boolean mustLower = violatedPairCap
                    || (pUp - restPx) < reqKeepEdge
                    || (restingUpPriceMcs[0] - desiredUpMc) >= 20;
            boolean canStepUp = (desiredUpMc > restingUpPriceMcs[0])
                    && effDesiredUpSh >= config.baseClipShares()
                    && ((desiredUpMc - restingUpPriceMcs[0]) >= 20 || desiredUpPairing || modeChangedUp || isLockInOrPreQuote
                    || desiredUpMc > floorToCentMc(lastBestBidUp))
                    && (modeChangedUp || (nowMs - lastQuoteSubmitUpMs) >= upCooldownMs);
            boolean lockInReload = isLockInOrPreQuote
                    && effDesiredUpSh >= Math.max(config.baseClipShares() * 2, restingUpShares[0] * 4)
                    && (nowMs - lastQuoteSubmitUpMs) >= LOCK_IN_REQUOTE_COOLDOWN_MS;
            boolean sizeMismatch = ((desiredUpPairing || modeChangedUp)
                    && effDesiredUpSh >= config.baseClipShares()
                    && Math.abs(effDesiredUpSh - restingUpShares[0]) >= config.baseClipShares())
                    || lockInReload;
            if (mustLower || canStepUp || sizeMismatch) {
                cancelSlotIfResting(true, 0);
                if (restingUpIds[0].isEmpty()) {
                    needSubmitUp = true;
                }
            } else {
                restingUpPairing[0] = desiredUpPairing;
            }
        }

        if (desiredDownMc <= 0) {
            cancelSlotIfResting(false, 0);
        } else if (restingDownIds[0].isEmpty()) {
            needSubmitDown = true;
        } else if (!cancelPendingDown[0]) {
            double restPx = restingDownPriceMcs[0] * 1e-3;
            int effDesiredDownSh = computeAffordableReplacementShares(
                    freeAvailUsd, restingDownShares[0], restPx, desiredDownMc, desiredDownShares);

            boolean modeChangedDown = restingDownPairing[0] != desiredDownPairing;
            boolean isEscapeRestDown = desiredDownPairing && vwapUp > 0.0 && (vwapUp + restPx) > config.maxPairCostSum() + 1e-6;
            boolean violatedPairCap = desiredDownPairing && vwapUp > 0.0
                    && (vwapUp + restPx) > maxAllowedPairSum + 1e-6;
            double reqKeepEdge = desiredDownPairing
                    ? (isEscapeRestDown ? escapeKeepEdge : PAIR_KEEP_EDGE)
                    : config.keepEdgeMargin();
            boolean mustLower = violatedPairCap
                    || (pDown - restPx) < reqKeepEdge
                    || (restingDownPriceMcs[0] - desiredDownMc) >= 20;
            boolean canStepUp = (desiredDownMc > restingDownPriceMcs[0])
                    && effDesiredDownSh >= config.baseClipShares()
                    && ((desiredDownMc - restingDownPriceMcs[0]) >= 20 || desiredDownPairing || modeChangedDown || isLockInOrPreQuote
                    || desiredDownMc > floorToCentMc(lastBestBidDown))
                    && (modeChangedDown || (nowMs - lastQuoteSubmitDownMs) >= downCooldownMs);
            boolean lockInReload = isLockInOrPreQuote
                    && effDesiredDownSh >= Math.max(config.baseClipShares() * 2, restingDownShares[0] * 4)
                    && (nowMs - lastQuoteSubmitDownMs) >= LOCK_IN_REQUOTE_COOLDOWN_MS;
            boolean sizeMismatch = ((desiredDownPairing || modeChangedDown)
                    && effDesiredDownSh >= config.baseClipShares()
                    && Math.abs(effDesiredDownSh - restingDownShares[0]) >= config.baseClipShares())
                    || lockInReload;
            if (mustLower || canStepUp || sizeMismatch) {
                cancelSlotIfResting(false, 0);
                if (restingDownIds[0].isEmpty()) {
                    needSubmitDown = true;
                }
            } else {
                restingDownPairing[0] = desiredDownPairing;
            }
        }

        double remainingBudgetUsd = context.getAccountBalanceUsd();
        if (needSubmitUp && needSubmitDown) {
            OrderCommand firstCmd;
            OrderCommand secondCmd;
            if (desiredDownPairing && !desiredUpPairing) {
                firstCmd = preparePassiveBuyCommand(
                        false, 0, desiredDownMc, desiredDownShares, true, remainingBudgetUsd, nowMs);
                if (firstCmd != null) {
                    remainingBudgetUsd -= restingDownShares[0] * (restingDownPriceMcs[0] * 1e-3);
                }
                secondCmd = preparePassiveBuyCommand(
                        true, 0, desiredUpMc, desiredUpShares, false, remainingBudgetUsd, nowMs);
            } else if (desiredUpPairing && !desiredDownPairing) {
                firstCmd = preparePassiveBuyCommand(
                        true, 0, desiredUpMc, desiredUpShares, true, remainingBudgetUsd, nowMs);
                if (firstCmd != null) {
                    remainingBudgetUsd -= restingUpShares[0] * (restingUpPriceMcs[0] * 1e-3);
                }
                secondCmd = preparePassiveBuyCommand(
                        false, 0, desiredDownMc, desiredDownShares, false, remainingBudgetUsd, nowMs);
            } else {
                double reqBothUsd = desiredUpShares * (desiredUpMc * 1e-3) + desiredDownShares * (desiredDownMc * 1e-3);
                double upBudget = reqBothUsd > remainingBudgetUsd ? (remainingBudgetUsd * 0.5) : remainingBudgetUsd;
                firstCmd = preparePassiveBuyCommand(
                        true, 0, desiredUpMc, desiredUpShares, desiredUpPairing, upBudget, nowMs);
                if (firstCmd != null) {
                    remainingBudgetUsd -= restingUpShares[0] * (restingUpPriceMcs[0] * 1e-3);
                }
                secondCmd = preparePassiveBuyCommand(
                        false, 0, desiredDownMc, desiredDownShares, desiredDownPairing, remainingBudgetUsd, nowMs);
            }
            if (firstCmd != null && secondCmd != null) {
                context.getExecutionRouter().submitOrders(List.of(firstCmd, secondCmd));
            } else if (firstCmd != null) {
                context.getExecutionRouter().submitOrder(firstCmd);
            } else if (secondCmd != null) {
                context.getExecutionRouter().submitOrder(secondCmd);
            }
        } else if (needSubmitUp) {
            OrderCommand upCmd = preparePassiveBuyCommand(
                    true, 0, desiredUpMc, desiredUpShares, desiredUpPairing, remainingBudgetUsd, nowMs);
            if (upCmd != null) {
                context.getExecutionRouter().submitOrder(upCmd);
            }
        } else if (needSubmitDown) {
            OrderCommand downCmd = preparePassiveBuyCommand(
                    false, 0, desiredDownMc, desiredDownShares, desiredDownPairing, remainingBudgetUsd, nowMs);
            if (downCmd != null) {
                context.getExecutionRouter().submitOrder(downCmd);
            }
        }
    }

    private int buildDesiredLadder(
            int desiredMc,
            int desiredShares,
            boolean desiredPairing,
            int ladderFloorMc,
            double bestBidSide,
            int maxBidOffsetMc,
            int[] outMcs,
            int[] outShares) {
        if (desiredMc <= 0 || desiredShares < config.baseClipShares()) {
            return 0;
        }
        if (ladderLevels <= 1 || desiredPairing) {
            outMcs[0] = desiredMc;
            outShares[0] = desiredShares;
            return 1;
        }
        int bidMc = floorToCentMc(bestBidSide);
        int minRungMc = Math.max(minQuotePriceMc, ladderFloorMc);
        int mc1 = desiredMc - ladderStepMc;
        boolean valid1 = mc1 >= minRungMc && (bidMc - mc1) <= maxBidOffsetMc;
        if (!valid1) {
            outMcs[0] = desiredMc;
            outShares[0] = desiredShares;
            return 1;
        }

        if (ladderLevels == 3) {
            int mc2 = desiredMc - 2 * ladderStepMc;
            boolean valid2 = mc2 >= minRungMc && (bidMc - mc2) <= maxBidOffsetMc;
            if (valid2) {
                int sh2 = (int) Math.floor(desiredShares * 0.20 + 1e-6);
                int sh1 = (int) Math.floor(desiredShares * 0.30 + 1e-6);
                int sh0 = desiredShares - sh1 - sh2;
                if (sh2 >= config.baseClipShares() && sh1 >= config.baseClipShares() && sh0 >= config.baseClipShares()) {
                    outMcs[0] = desiredMc;
                    outShares[0] = sh0;
                    outMcs[1] = mc1;
                    outShares[1] = sh1;
                    outMcs[2] = mc2;
                    outShares[2] = sh2;
                    return 3;
                }
            }
        }

        double primaryWeight = ladderStepMc >= 20 ? 0.70 : 0.65;
        int sh1 = (int) Math.floor(desiredShares * (1.0 - primaryWeight) + 1e-6);
        int sh0 = desiredShares - sh1;
        if (sh1 >= config.baseClipShares() && sh0 >= config.baseClipShares()) {
            outMcs[0] = desiredMc;
            outShares[0] = sh0;
            outMcs[1] = mc1;
            outShares[1] = sh1;
            return 2;
        }

        outMcs[0] = desiredMc;
        outShares[0] = desiredShares;
        return 1;
    }

    private void reconcileSideLadderCancellations(
            boolean isUp,
            long nowMs,
            boolean isLockInOrPreQuote,
            double pSide,
            double vwapOpp,
            boolean desiredPairing,
            int rungCount,
            int[] outMcs,
            int[] outShares,
            boolean[] rungMatched,
            long sideCooldownMs,
            double escapeKeepEdge,
            double maxAllowedPairSum,
            double sideEntryMargin,
            double bestAskSide,
            double freeAvailUsd) {
        for (int i = 0; i < MAX_LADDER_SLOTS; i++) {
            rungMatched[i] = false;
        }
        if (rungCount == 0) {
            cancelAllRestingOnSide(isUp);
            return;
        }

        String[] ids = isUp ? restingUpIds : restingDownIds;
        int[] priceMcs = isUp ? restingUpPriceMcs : restingDownPriceMcs;
        int[] sharesArr = isUp ? restingUpShares : restingDownShares;
        boolean[] pairingArr = isUp ? restingUpPairing : restingDownPairing;
        boolean[] pendingArr = isUp ? cancelPendingUp : cancelPendingDown;
        long lastSubmitMs = isUp ? lastQuoteSubmitUpMs : lastQuoteSubmitDownMs;
        boolean cooldownReady = (nowMs - lastSubmitMs) >= sideCooldownMs;
        int maxPostOnlyMc = strictBelowAskCentMc(bestAskSide);

        double totalSideRestingUsd = 0.0;
        for (int s = 0; s < MAX_LADDER_SLOTS; s++) {
            if (!ids[s].isEmpty()) {
                totalSideRestingUsd += sharesArr[s] * (priceMcs[s] * 1e-3);
            }
        }

        if (desiredPairing) {
            boolean pairedSlotKept = false;
            for (int s = 0; s < MAX_LADDER_SLOTS; s++) {
                if (ids[s].isEmpty() || pendingArr[s]) {
                    continue;
                }
                if (!pairingArr[s] || pairedSlotKept) {
                    cancelSlotIfResting(isUp, s);
                    continue;
                }
                double restPx = priceMcs[s] * 1e-3;
                int effDesiredSh = computeAffordableReplacementShares(
                        freeAvailUsd, sharesArr[s], restPx, outMcs[0], outShares[0]);
                boolean isEscapeRest = vwapOpp > 0.0 && (vwapOpp + restPx) > config.maxPairCostSum() + 1e-6;
                boolean violatedPairCap = vwapOpp > 0.0 && (vwapOpp + restPx) > maxAllowedPairSum + 1e-6;
                double reqKeepEdge = isEscapeRest ? escapeKeepEdge : PAIR_KEEP_EDGE;
                boolean mustLower = violatedPairCap
                        || (pSide - restPx) < reqKeepEdge
                        || (priceMcs[s] - outMcs[0]) >= 20
                        || priceMcs[s] > maxPostOnlyMc;
                boolean canStepUp = outMcs[0] > priceMcs[s]
                        && effDesiredSh >= config.baseClipShares()
                        && cooldownReady;
                boolean lockInReload = isLockInOrPreQuote
                        && effDesiredSh >= Math.max(config.baseClipShares() * 2, sharesArr[s] * 4)
                        && (nowMs - lastSubmitMs) >= LOCK_IN_REQUOTE_COOLDOWN_MS;
                boolean sizeMismatch = (effDesiredSh >= config.baseClipShares()
                        && Math.abs(effDesiredSh - sharesArr[s]) >= config.baseClipShares())
                        || lockInReload;
                if (mustLower || canStepUp || sizeMismatch) {
                    cancelSlotIfResting(isUp, s);
                } else {
                    rungMatched[0] = true;
                    pairedSlotKept = true;
                }
            }
            return;
        }

        double topKeepEdge = Math.max(config.keepEdgeMargin(), sideEntryMargin - 0.003);
        double minRollReplacementUsd = config.baseClipShares() * (outMcs[rungCount - 1] * 1e-3);
        boolean canAffordRollUp = (freeAvailUsd + totalSideRestingUsd + 1e-6) >= minRollReplacementUsd;
        for (int s = 0; s < MAX_LADDER_SLOTS; s++) {
            if (ids[s].isEmpty() || pendingArr[s]) {
                continue;
            }
            double restPx = priceMcs[s] * 1e-3;
            boolean modeChanged = pairingArr[s];
            boolean edgeLost = (pSide - restPx) < config.keepEdgeMargin();
            boolean aboveAskCap = priceMcs[s] > maxPostOnlyMc;
            boolean aboveTopTooFar = (priceMcs[s] - outMcs[0]) >= 20;
            boolean aboveTopSoftened = priceMcs[s] > outMcs[0] && (pSide - restPx) < topKeepEdge;
            if (modeChanged || edgeLost || aboveAskCap || aboveTopTooFar || aboveTopSoftened) {
                cancelSlotIfResting(isUp, s);
                continue;
            }

            int matchedRung = -1;
            for (int r = 0; r < rungCount; r++) {
                if (!rungMatched[r] && priceMcs[s] == outMcs[r]) {
                    matchedRung = r;
                    break;
                }
            }
            if (matchedRung >= 0) {
                int effRungSh = computeAffordableReplacementShares(
                        freeAvailUsd, sharesArr[s], restPx, outMcs[matchedRung], outShares[matchedRung]);
                boolean lockInReload = isLockInOrPreQuote
                        && effRungSh >= Math.max(config.baseClipShares() * 2, sharesArr[s] * 4)
                        && (nowMs - lastSubmitMs) >= LOCK_IN_REQUOTE_COOLDOWN_MS;
                if (lockInReload) {
                    cancelSlotIfResting(isUp, s);
                } else {
                    // Queue-Preserving Roll: keep existing resting order untouched to retain its FIFO queueAhead!
                    rungMatched[matchedRung] = true;
                }
            } else if (priceMcs[s] < outMcs[0] && cooldownReady && canAffordRollUp) {
                cancelSlotIfResting(isUp, s);
            }
        }
    }

    private static int computeAffordableReplacementShares(
            double freeAvailUsd,
            int restingShares,
            double restingPrice,
            int targetPriceMc,
            int targetShares) {
        double desiredPx = targetPriceMc * 1e-3;
        if (desiredPx <= 0.0) {
            return 0;
        }
        double availIfReplace = freeAvailUsd + (restingShares * restingPrice);
        int maxAffordSh = (int) Math.floor((availIfReplace + 1e-6) / desiredPx);
        return Math.min(targetShares, maxAffordSh);
    }

    private int appendNewLadderCommands(
            boolean isUp,
            long nowMs,
            int rungCount,
            int desiredTotalShares,
            boolean desiredPairing,
            int[] outMcs,
            int[] outShares,
            boolean[] rungMatched,
            double openSideShares,
            long lastSideFillMs,
            long lastSubmitSideMs,
            long addCooldownMs,
            long sideCooldownMs,
            double sideBudgetUsd,
            int cmdCount) {
        if (rungCount <= 0 || sideBudgetUsd <= 0.0) {
            return cmdCount;
        }
        if (!desiredPairing && openSideShares >= config.baseClipShares() - 0.5
                && (nowMs - lastSideFillMs) < addCooldownMs) {
            return cmdCount;
        }

        String[] ids = isUp ? restingUpIds : restingDownIds;
        int[] priceMcs = isUp ? restingUpPriceMcs : restingDownPriceMcs;
        int[] sharesArr = isUp ? restingUpShares : restingDownShares;

        int occupiedSlots = 0;
        int occupiedShares = 0;
        int highestKeptMc = 0;
        for (int s = 0; s < MAX_LADDER_SLOTS; s++) {
            if (!ids[s].isEmpty()) {
                occupiedSlots++;
                occupiedShares += sharesArr[s];
                if (priceMcs[s] > highestKeptMc) {
                    highestKeptMc = priceMcs[s];
                }
            }
        }

        int maxSlotsForMode = desiredPairing ? 1 : ladderLevels;
        int remShareBudget = Math.max(0, desiredTotalShares - occupiedShares);
        double remUsd = sideBudgetUsd;
        boolean cooldownReady = (nowMs - lastSubmitSideMs) >= sideCooldownMs;

        for (int r = 0; r < rungCount; r++) {
            if (rungMatched[r]) {
                continue;
            }
            if (occupiedSlots >= maxSlotsForMode || remShareBudget < config.baseClipShares()) {
                break;
            }
            if (highestKeptMc > 0 && outMcs[r] > highestKeptMc && !cooldownReady) {
                continue;
            }
            int freeSlot = findFreeSlot(ids);
            if (freeSlot < 0) {
                break;
            }
            int targetSh = Math.min(outShares[r], remShareBudget);
            OrderCommand cmd = preparePassiveBuyCommand(
                    isUp, freeSlot, outMcs[r], targetSh, desiredPairing, remUsd, nowMs);
            if (cmd != null) {
                int placedSh = sharesArr[freeSlot];
                occupiedSlots++;
                remShareBudget -= placedSh;
                remUsd = Math.max(0.0, remUsd - placedSh * (outMcs[r] * 1e-3));
                batchSubmitScratch[cmdCount++] = cmd;
            }
        }
        return cmdCount;
    }

    private double newlyPreparedNotionalUsd(boolean isUp, int cmdCount) {
        String expectedToken = isUp ? config.upToken() : config.downToken();
        double sum = 0.0;
        for (int i = 0; i < cmdCount; i++) {
            OrderCommand c = batchSubmitScratch[i];
            if (c != null && expectedToken.equals(c.token())) {
                sum += c.size().doubleValue() * c.price().doubleValue();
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
        context.getExecutionRouter().submitOrders(List.of(c0, c1, c2, c3, c4, c5));
    }

    private OrderCommand preparePassiveBuyCommand(
            boolean isUp,
            int slotIdx,
            int priceMc,
            int shares,
            boolean isPairing,
            double availableBudgetUsd,
            long nowMs) {
        double unitPrice = priceMc * 1e-3;
        int affordableShares = unitPrice > 0.0 ? (int) Math.floor((availableBudgetUsd + 1e-6) / unitPrice) : 0;
        int finalShares = Math.min(shares, affordableShares);
        if (finalShares < config.baseClipShares()) {
            return null;
        }

        String cid = "almach-" + (isUp ? "u-" : "d-") + (++orderSequence);
        double refSpot = !Double.isNaN(lastFastSpotUsd) ? lastFastSpotUsd : lastPbPriceUsd;
        double initPeerDepth = (useQueueCollapseShield && context != null)
                ? context.getPeerRestingDepthAtTick(isUp ? TradeDirection.UP : TradeDirection.DOWN, true, priceMc * 10)
                : 0.0;
        if (isUp) {
            restingUpIds[slotIdx] = cid;
            restingUpPriceMcs[slotIdx] = priceMc;
            restingUpShares[slotIdx] = finalShares;
            spotAtQuoteUpUsds[slotIdx] = refSpot;
            restingUpPairing[slotIdx] = isPairing;
            cancelPendingUp[slotIdx] = false;
            peakPeerDepthUp[slotIdx] = initPeerDepth;
            collapsePendingSinceUpMs[slotIdx] = -1L;
            collapsePendingBookSrvUpMs[slotIdx] = -1L;
            lastQuoteSubmitUpMs = nowMs;
        } else {
            restingDownIds[slotIdx] = cid;
            restingDownPriceMcs[slotIdx] = priceMc;
            restingDownShares[slotIdx] = finalShares;
            spotAtQuoteDownUsds[slotIdx] = refSpot;
            restingDownPairing[slotIdx] = isPairing;
            cancelPendingDown[slotIdx] = false;
            peakPeerDepthDown[slotIdx] = initPeerDepth;
            collapsePendingSinceDownMs[slotIdx] = -1L;
            collapsePendingBookSrvDownMs[slotIdx] = -1L;
            lastQuoteSubmitDownMs = nowMs;
        }
        BigDecimal priceBd = priceMc <= MAX_MC ? PRICE_MC_CACHE[priceMc] : BigDecimal.valueOf(priceMc, 3);
        BigDecimal sizeBd = finalShares <= MAX_CACHED_SHARES ? SHARE_SIZE_CACHE[finalShares] : BigDecimal.valueOf(finalShares);
        return new OrderCommand(
                cid,
                config.defaultMarketId(),
                isUp ? config.upToken() : config.downToken(),
                config.timeframe(),
                "BUY",
                priceBd,
                sizeBd,
                OrderType.GTC_POST_ONLY
        );
    }

    private void enforceEndWindowCutoff(long nowMs) {
        if (context == null || activeCandleEndMs <= 0L) {
            return;
        }
        long tauMs = activeCandleEndMs - nowMs;
        long effFreshCutoffMs = Math.abs(lastZTwap) >= 1.8
                ? config.minTauMs()
                : Math.max(config.minTauMs(), NORMAL_LOCK_IN_MIN_TAU_MS);
        if (tauMs >= effFreshCutoffMs) {
            return;
        }
        double absDeltaQ = Math.abs(context.getOpenShares(TradeDirection.UP) - context.getOpenShares(TradeDirection.DOWN));
        if (tauMs < PAIRING_MIN_TAU_MS || Math.round(absDeltaQ) < config.baseClipShares()) {
            cancelAllRestingOnSide(true);
            cancelAllRestingOnSide(false);
        }
    }

    private void enforceCancelShield(long nowMs, double currentDirectSpotUsd, double syncMove500Usd) {
        if (context == null) {
            return;
        }
        double rawPUp = lastModelProbUp;
        double rawPDown = Double.isFinite(rawPUp) ? (1.0 - rawPUp) : Double.NaN;
        double pUp = Double.isFinite(rawPUp) ? Math.max(0.004, rawPUp - computeAdverseFlowHaircut(true, nowMs)) : Double.NaN;
        double pDown = Double.isFinite(rawPDown) ? Math.max(0.004, rawPDown - computeAdverseFlowHaircut(false, nowMs)) : Double.NaN;
        double tauSec = activeCandleEndMs > 0L ? Math.max(1.0, (activeCandleEndMs - nowMs) * 0.001) : 900.0;
        boolean isFinalLockIn = tauSec <= 60.0;
        double baseSpotShieldUsd = isFinalLockIn
                ? config.cancelShieldSpotMoveUsd() * Math.max(1.0, 60.0 / Math.max(10.0, tauSec))
                : config.cancelShieldSpotMoveUsd();
        boolean toxicFresh = toxicSurgeShieldFactor > 0.0
                && lastFlowToxicityMs > 0L
                && (nowMs - lastFlowToxicityMs) <= TOXIC_SHIELD_MAX_AGE_MS;
        double adverseSurgeUp = toxicFresh ? Math.max(0.0, -lastSignedToxicSurge) : 0.0;
        double adverseSurgeDown = toxicFresh ? Math.max(0.0, lastSignedToxicSurge) : 0.0;
        double upSpotShieldUsd = adverseSurgeUp > 0.0
                ? Math.max(MIN_TOXIC_SHIELD_FLOOR_USD, baseSpotShieldUsd / (1.0 + toxicSurgeShieldFactor * adverseSurgeUp))
                : baseSpotShieldUsd;
        double downSpotShieldUsd = adverseSurgeDown > 0.0
                ? Math.max(MIN_TOXIC_SHIELD_FLOOR_USD, baseSpotShieldUsd / (1.0 + toxicSurgeShieldFactor * adverseSurgeDown))
                : baseSpotShieldUsd;
        double escapeKeepEdge = Math.max(0.010, config.escapePairFairEdge() - 0.010);
        double maxAllowedPairSum = isFinalLockIn ? config.maxPairCostSum() : config.maxEscapePairCostSum();
        long shieldCooldownMs = isFinalLockIn ? LOCK_IN_CANCEL_SHIELD_COOLDOWN_MS : PRE60_CANCEL_SHIELD_COOLDOWN_MS;

        boolean cancelAllUnpairedUp = false;
        for (int s = 0; s < MAX_LADDER_SLOTS; s++) {
            if (restingUpIds[s].isEmpty() || cancelPendingUp[s]) {
                continue;
            }
            double restPx = restingUpPriceMcs[s] * 1e-3;
            if (restingUpPairing[s]) {
                double vwapDown = context.getOpenPositionVwap(TradeDirection.DOWN);
                boolean isEscapeRestUp = vwapDown > 0.0 && (vwapDown + restPx) > config.maxPairCostSum() + 1e-6;
                boolean capViolated = vwapDown > 0.0 && (vwapDown + restPx) > maxAllowedPairSum + 1e-6;
                double reqPairKeep = isEscapeRestUp ? escapeKeepEdge : PAIR_KEEP_EDGE;
                boolean spotDrop = isEscapeRestUp && !Double.isNaN(spotAtQuoteUpUsds[s])
                        && (spotAtQuoteUpUsds[s] - currentDirectSpotUsd) >= upSpotShieldUsd;
                if (capViolated || spotDrop || (Double.isFinite(pUp) && (pUp - restPx) < reqPairKeep)) {
                    cancelSlotIfResting(true, s);
                }
            } else {
                boolean spotDrop = !Double.isNaN(spotAtQuoteUpUsds[s])
                        && (spotAtQuoteUpUsds[s] - currentDirectSpotUsd) >= upSpotShieldUsd;
                boolean syncDrop = syncMove500Usd <= -upSpotShieldUsd;
                boolean edgeGone = Double.isFinite(pUp) && (pUp - restPx) < config.keepEdgeMargin();
                boolean haircutTriggered = edgeGone && Double.isFinite(rawPUp) && (rawPUp - restPx) >= config.keepEdgeMargin();
                if (spotDrop || syncDrop || haircutTriggered) {
                    cancelShieldUntilUpMs = Math.max(cancelShieldUntilUpMs, nowMs + shieldCooldownMs);
                    cancelAllUnpairedUp = true;
                } else if (edgeGone) {
                    cancelSlotIfResting(true, s);
                }
            }
        }
        if (cancelAllUnpairedUp) {
            for (int s = 0; s < MAX_LADDER_SLOTS; s++) {
                if (!restingUpIds[s].isEmpty() && !restingUpPairing[s]) {
                    cancelSlotIfResting(true, s);
                }
            }
        }

        boolean cancelAllUnpairedDown = false;
        for (int s = 0; s < MAX_LADDER_SLOTS; s++) {
            if (restingDownIds[s].isEmpty() || cancelPendingDown[s]) {
                continue;
            }
            double restPx = restingDownPriceMcs[s] * 1e-3;
            if (restingDownPairing[s]) {
                double vwapUp = context.getOpenPositionVwap(TradeDirection.UP);
                boolean isEscapeRestDown = vwapUp > 0.0 && (vwapUp + restPx) > config.maxPairCostSum() + 1e-6;
                boolean capViolated = vwapUp > 0.0 && (vwapUp + restPx) > maxAllowedPairSum + 1e-6;
                double reqPairKeep = isEscapeRestDown ? escapeKeepEdge : PAIR_KEEP_EDGE;
                boolean spotJump = isEscapeRestDown && !Double.isNaN(spotAtQuoteDownUsds[s])
                        && (currentDirectSpotUsd - spotAtQuoteDownUsds[s]) >= downSpotShieldUsd;
                if (capViolated || spotJump || (Double.isFinite(pDown) && (pDown - restPx) < reqPairKeep)) {
                    cancelSlotIfResting(false, s);
                }
            } else {
                boolean spotJump = !Double.isNaN(spotAtQuoteDownUsds[s])
                        && (currentDirectSpotUsd - spotAtQuoteDownUsds[s]) >= downSpotShieldUsd;
                boolean syncJump = syncMove500Usd >= downSpotShieldUsd;
                boolean edgeGone = Double.isFinite(pDown) && (pDown - restPx) < config.keepEdgeMargin();
                boolean haircutTriggered = edgeGone && Double.isFinite(rawPDown) && (rawPDown - restPx) >= config.keepEdgeMargin();
                if (spotJump || syncJump || haircutTriggered) {
                    cancelShieldUntilDownMs = Math.max(cancelShieldUntilDownMs, nowMs + shieldCooldownMs);
                    cancelAllUnpairedDown = true;
                } else if (edgeGone) {
                    cancelSlotIfResting(false, s);
                }
            }
        }
        if (cancelAllUnpairedDown) {
            for (int s = 0; s < MAX_LADDER_SLOTS; s++) {
                if (!restingDownIds[s].isEmpty() && !restingDownPairing[s]) {
                    cancelSlotIfResting(false, s);
                }
            }
        }
    }

    private void enforceQueueCollapseShield(long nowMs) {
        if (!useQueueCollapseShield || context == null) {
            return;
        }
        boolean isFinalLockIn = activeCandleEndMs > 0L && (activeCandleEndMs - nowMs) <= TWAP_WINDOW_MS;
        long shieldCooldownMs = isFinalLockIn ? LOCK_IN_CANCEL_SHIELD_COOLDOWN_MS : PRE60_CANCEL_SHIELD_COOLDOWN_MS;
        long latestBookSrvMs = Math.max(
                context.getLastBookServerTimestampMs(TradeDirection.UP),
                context.getLastBookServerTimestampMs(TradeDirection.DOWN));
        if (enforceSideQueueCollapseShield(true, nowMs, latestBookSrvMs)) {
            cancelShieldUntilUpMs = Math.max(cancelShieldUntilUpMs, nowMs + shieldCooldownMs);
            for (int s = 0; s < MAX_LADDER_SLOTS; s++) {
                if (!restingUpIds[s].isEmpty() && !restingUpPairing[s]) {
                    cancelSlotIfResting(true, s);
                }
            }
        }
        if (enforceSideQueueCollapseShield(false, nowMs, latestBookSrvMs)) {
            cancelShieldUntilDownMs = Math.max(cancelShieldUntilDownMs, nowMs + shieldCooldownMs);
            for (int s = 0; s < MAX_LADDER_SLOTS; s++) {
                if (!restingDownIds[s].isEmpty() && !restingDownPairing[s]) {
                    cancelSlotIfResting(false, s);
                }
            }
        }
    }

    private boolean enforceSideQueueCollapseShield(boolean isUp, long nowMs, long latestBookSrvMs) {
        String[] ids = isUp ? restingUpIds : restingDownIds;
        int[] priceMcs = isUp ? restingUpPriceMcs : restingDownPriceMcs;
        boolean[] pairingArr = isUp ? restingUpPairing : restingDownPairing;
        boolean[] pendingArr = isUp ? cancelPendingUp : cancelPendingDown;
        double[] peakDepthArr = isUp ? peakPeerDepthUp : peakPeerDepthDown;
        long[] collapseSinceArr = isUp ? collapsePendingSinceUpMs : collapsePendingSinceDownMs;
        long[] collapseSrvArr = isUp ? collapsePendingBookSrvUpMs : collapsePendingBookSrvDownMs;
        TradeDirection dir = isUp ? TradeDirection.UP : TradeDirection.DOWN;
        double ofiSide = isUp ? lastSignedOfi1s : -lastSignedOfi1s;

        for (int s = 0; s < MAX_LADDER_SLOTS; s++) {
            if (ids[s].isEmpty() || pendingArr[s] || pairingArr[s]) {
                continue;
            }
            double peerDepth = context.getPeerRestingDepthAtTick(dir, true, priceMcs[s] * 10);
            double peakDepth = peakDepthArr[s];
            if (peerDepth > peakDepth) {
                peakDepth = peerDepth;
                peakDepthArr[s] = peerDepth;
            }
            if (peakDepth < MIN_PEAK_PEER_DEPTH_SHARES || peerDepth > (queueCollapseKeepFrac * peakDepth)) {
                collapseSinceArr[s] = -1L;
                collapseSrvArr[s] = -1L;
                continue;
            }

            long startMs = collapseSinceArr[s];
            long refBookSrvMs = collapseSrvArr[s];
            if (startMs < 0L) {
                startMs = nowMs;
                refBookSrvMs = latestBookSrvMs;
                collapseSinceArr[s] = startMs;
                collapseSrvArr[s] = refBookSrvMs;
            }
            long elapsedMs = nowMs - startMs;

            switch (queueCollapseMode) {
                case QUEUE_COLLAPSE_MODE_ANY -> {
                    if (elapsedMs <= QUEUE_COLLAPSE_MAX_WINDOW_MS && ofiSide <= QUEUE_COLLAPSE_ADVERSE_OFI_THRESHOLD) {
                        return true;
                    }
                    if (elapsedMs > QUEUE_COLLAPSE_MAX_WINDOW_MS) {
                        peakDepthArr[s] = peerDepth;
                        collapseSinceArr[s] = -1L;
                        collapseSrvArr[s] = -1L;
                    }
                }
                case QUEUE_COLLAPSE_MODE_MAKER_CANCEL_ONLY -> {
                    if (isClobTradeCorrelated(startMs, refBookSrvMs)) {
                        // Trade-driven queue advancement: adapt baseline and preserve FIFO queue priority!
                        peakDepthArr[s] = peerDepth;
                        collapseSinceArr[s] = -1L;
                        collapseSrvArr[s] = -1L;
                    } else if (elapsedMs >= QUEUE_COLLAPSE_CONFIRM_WINDOW_MS) {
                        if (ofiSide <= QUEUE_COLLAPSE_ADVERSE_OFI_THRESHOLD) {
                            return true;
                        }
                        peakDepthArr[s] = peerDepth;
                        collapseSinceArr[s] = -1L;
                        collapseSrvArr[s] = -1L;
                    }
                }
                case QUEUE_COLLAPSE_MODE_TRADE_ONLY -> {
                    if (isClobTradeCorrelated(startMs, refBookSrvMs)) {
                        if (ofiSide <= QUEUE_COLLAPSE_ADVERSE_OFI_THRESHOLD) {
                            return true;
                        }
                        peakDepthArr[s] = peerDepth;
                        collapseSinceArr[s] = -1L;
                        collapseSrvArr[s] = -1L;
                    } else if (elapsedMs > QUEUE_COLLAPSE_TRADE_GRACE_MS) {
                        peakDepthArr[s] = peerDepth;
                        collapseSinceArr[s] = -1L;
                        collapseSrvArr[s] = -1L;
                    }
                }
                default -> {
                }
            }
        }
        return false;
    }

    private boolean isClobTradeCorrelated(long collapseDetectedReceiptMs, long bookServerTsMs) {
        long lastTradeReceiptMs = context.getLastClobTradeReceiptTimestampMs();
        if (lastTradeReceiptMs != Long.MIN_VALUE
                && lastTradeReceiptMs >= (collapseDetectedReceiptMs - CLOB_TRADE_RECEIPT_PRE_WINDOW_MS)
                && lastTradeReceiptMs <= (collapseDetectedReceiptMs + CLOB_TRADE_RECEIPT_POST_WINDOW_MS)) {
            return true;
        }
        long lastTradeServerMs = context.getLastClobTradeServerTimestampMs();
        return bookServerTsMs > 0L
                && lastTradeServerMs != Long.MIN_VALUE
                && Math.abs(lastTradeServerMs - bookServerTsMs) <= CLOB_TRADE_SERVER_WINDOW_MS;
    }

    private boolean hasAnyRestingSlot(boolean isUp) {
        String[] ids = isUp ? restingUpIds : restingDownIds;
        for (int s = 0; s < MAX_LADDER_SLOTS; s++) {
            if (!ids[s].isEmpty()) {
                return true;
            }
        }
        return false;
    }

    private static int findFreeSlot(String[] ids) {
        for (int s = 0; s < MAX_LADDER_SLOTS; s++) {
            if (ids[s].isEmpty()) {
                return s;
            }
        }
        return -1;
    }

    private void cancelSlotIfResting(boolean isUp, int slotIdx) {
        if (context == null) {
            return;
        }
        if (isUp) {
            String cid = restingUpIds[slotIdx];
            if (!cid.isEmpty() && !cancelPendingUp[slotIdx]) {
                cancelPendingUp[slotIdx] = true;
                context.getExecutionRouter().cancelOrder(cid);
            }
        } else {
            String cid = restingDownIds[slotIdx];
            if (!cid.isEmpty() && !cancelPendingDown[slotIdx]) {
                cancelPendingDown[slotIdx] = true;
                context.getExecutionRouter().cancelOrder(cid);
            }
        }
    }

    private void cancelAllRestingOnSide(boolean isUp) {
        for (int s = 0; s < MAX_LADDER_SLOTS; s++) {
            cancelSlotIfResting(isUp, s);
        }
    }

    private void tryTriggerMergeIfEligible() {
        if (context == null) {
            return;
        }
        double upSh = context.getAvailableSharesToSell(TradeDirection.UP);
        double downSh = context.getAvailableSharesToSell(TradeDirection.DOWN);
        if (Math.min(upSh, downSh) + 1e-6 >= config.minMergeShares()) {
            context.getExecutionRouter().requestMergePairedPositions();
        }
    }

    private void reconcileLocalSlotsWithEngine() {
        if (context == null || context.getOpenOrderCount() > 0) {
            return;
        }
        clearAllRestingUpSlots();
        clearAllRestingDownSlots();
        clearInFlightTaker();
    }

    private void clearInFlightTaker() {
        inFlightTakerId = "";
        inFlightTakerIsUp = false;
        inFlightTakerShares = 0;
        inFlightTakerPrice = 0.0;
        inFlightTakerSinceMs = -10_000L;
    }

    private int capPassiveUnpairedForInFlightTaker(
            int desiredSideMc,
            int desiredSideShares,
            double sameSideDeltaQ,
            double vwapSide,
            double lockMaxRiskUsd) {
        int netOpenSide = Math.max(0, (int) Math.round(sameSideDeltaQ));
        int rawHeldOpp = Math.max(0, (int) Math.round(-sameSideDeltaQ));
        int effHeldOpp = rawHeldOpp >= config.baseClipShares() ? rawHeldOpp : 0;
        int pairedByTaker = Math.min(effHeldOpp, inFlightTakerShares);
        int netNewTaker = inFlightTakerShares - pairedByTaker;
        int remPairLeg = effHeldOpp - pairedByTaker;
        int remSideCap = Math.max(0, config.maxUnpairedSharesPerSide() - netOpenSide - netNewTaker);
        double remNetUsd = Math.max(
                0.0,
                lockMaxRiskUsd - (netOpenSide * vwapSide) - (netNewTaker * inFlightTakerPrice));
        int maxNetByUsd = (int) Math.floor((remNetUsd + 1e-6) / (desiredSideMc * 1e-3));
        int maxAllowedTotal = remPairLeg + Math.min(remSideCap, maxNetByUsd);
        int desiredAfterPairCover = Math.max(0, desiredSideShares - pairedByTaker);
        return Math.min(desiredAfterPairCover, maxAllowedTotal);
    }

    private boolean tryEvaluateTakerPairing(
            long nowMs,
            long tauMs,
            boolean isPreQuoteLockIn,
            boolean heldUp,
            int roundedAbsDeltaQ,
            double pUp,
            double pDown,
            double vwapUp,
            double vwapDown) {
        if (tauMs < MIN_TAKER_PAIRING_TAU_MS || (nowMs - lastTakerSubmitMs) < TAKER_SUBMIT_COOLDOWN_MS) {
            return false;
        }
        boolean oppIsUp = !heldUp;
        double vwapHeld = heldUp ? vwapUp : vwapDown;
        double zHeld = heldUp ? lastZTwap : -lastZTwap;
        double pOpp = oppIsUp ? pUp : pDown;
        double bestBidOpp = oppIsUp ? lastBestBidUp : lastBestBidDown;
        double bestAskOpp = oppIsUp ? lastBestAskUp : lastBestAskDown;
        if (vwapHeld <= 0.0 || bestAskOpp <= 0.02 || bestAskOpp >= 0.98) {
            return false;
        }
        if ((tauMs <= TWAP_WINDOW_MS && zHeld >= LOCK_IN_HOLD_WINNER_Z)
                || (isPreQuoteLockIn && zHeld >= preQuoteMinZ)) {
            return false;
        }

        double feeRate = context.getTakerFeeRate();
        int tier1Mc = computeMaxTakerPairLimitMc(
                vwapHeld, pOpp, config.maxTakerPairCostSum(), config.minPairFairEdge(), feeRate, 940);
        int tier2Mc = 0;
        if (config.maxTakerEscapeCostSum() > config.maxTakerPairCostSum() + 1e-6
                && zHeld <= config.takerEscapeMaxZ()) {
            tier2Mc = computeMaxTakerPairLimitMc(
                    vwapHeld, pOpp, config.maxTakerEscapeCostSum(), config.minTakerEscapeEdge(),
                    feeRate, TAKER_ESCAPE_MAX_OPP_MC);
        }
        boolean isEscape = tier2Mc > tier1Mc;
        int candLimitMc = Math.max(tier1Mc, tier2Mc);
        if (candLimitMc < minQuotePriceMc) {
            return false;
        }
        int limitMc = Math.min(candLimitMc, ceilToCentMc(bestAskOpp) + 10);
        double limitPrice = limitMc * 1e-3;
        if (limitMc < minQuotePriceMc || bestAskOpp > limitPrice + 1e-6) {
            return false;
        }

        int restingOppSh = sumRestingSharesOnSide(oppIsUp);
        int highestRestingOppMc = maxRestingPriceMcOnSide(oppIsUp);
        boolean passiveStrandedForEscape = isEscape
                && restingOppSh > 0
                && Double.isFinite(bestBidOpp)
                && (floorToCentMc(bestBidOpp) - highestRestingOppMc) >= 20;
        if (passiveStrandedForEscape) {
            cancelAllRestingOnSide(oppIsUp);
            if (hasAnyRestingSlot(oppIsUp)) {
                return true;
            }
            restingOppSh = 0;
        }

        int uncoveredSh = roundedAbsDeltaQ - restingOppSh;
        if (uncoveredSh < config.baseClipShares()) {
            return false;
        }

        TradeDirection oppDir = oppIsUp ? TradeDirection.UP : TradeDirection.DOWN;
        double fillableSh = context.estimateBuyFillableShares(oppDir, limitPrice);
        int reqShares = Math.min(config.maxClipShares(), uncoveredSh);
        if (Double.isFinite(fillableSh)) {
            reqShares = Math.min(reqShares, (int) Math.floor(fillableSh + 1e-6));
        }
        if (reqShares < config.baseClipShares() || (reqShares * limitMc) < MIN_TAKER_MC_SHARES) {
            return false;
        }

        double limitFeePerSh = PolymarketFeeSchedule.computeFeePerShareUsd(limitPrice, feeRate);
        double unitReserveUsd = limitPrice + limitFeePerSh;
        int affordableSh = unitReserveUsd > 0.0
                ? (int) Math.floor((context.getAccountBalanceUsd() + 1e-6) / unitReserveUsd)
                : 0;
        reqShares = Math.min(reqShares, affordableSh);
        if (reqShares < config.baseClipShares() || (reqShares * limitMc) < MIN_TAKER_MC_SHARES) {
            return false;
        }

        double estVwap = context.estimateBuyFillVwap(oppDir, reqShares, limitPrice);
        if (Double.isNaN(estVwap)) {
            return false;
        }
        double effFillPx = estVwap > 0.0 ? estVwap : bestAskOpp;
        double effFeePerSh = PolymarketFeeSchedule.computeFeePerShareUsd(effFillPx, feeRate);
        double activeMaxCost = isEscape ? config.maxTakerEscapeCostSum() : config.maxTakerPairCostSum();
        double activeMinEdge = isEscape ? config.minTakerEscapeEdge() : config.minPairFairEdge();
        if ((vwapHeld + effFillPx + effFeePerSh) > activeMaxCost + 1e-6
                || (pOpp - effFillPx - effFeePerSh) < activeMinEdge - 1e-6) {
            return false;
        }

        submitTakerBuyOrder(nowMs, oppIsUp, limitMc, reqShares);
        return false;
    }

    private void tryEvaluateTakerLockIn(
            long nowMs,
            long tauMs,
            double pUp,
            double pDown,
            double openUp,
            double vwapUp,
            double openDown,
            double vwapDown,
            double equityUsd,
            double lockMaxRiskUsd,
            double sig1s,
            double imp1500Sigma,
            boolean calmSync,
            boolean toxicVolRegime,
            boolean whipsawRegime,
            boolean upShieldClear,
            boolean downShieldClear) {
        if (tauMs < MIN_TAKER_LOCK_IN_TAU_MS
                || tauMs > config.maxTakerLockInTauMs()
                || (nowMs - lastTakerSubmitMs) < TAKER_SUBMIT_COOLDOWN_MS) {
            return;
        }
        boolean buyUp = pUp >= 0.50;
        boolean shieldClear = buyUp ? upShieldClear : downShieldClear;
        if (!shieldClear) {
            return;
        }
        double pSide = buyUp ? pUp : pDown;
        double zSide = buyUp ? lastZTwap : -lastZTwap;
        double bankedSide = buyUp ? lastBankedSigma : -lastBankedSigma;
        boolean strongBankedLock = zSide >= 1.35 && bankedSide >= 1.00;
        if (!calmSync && !strongBankedLock) {
            return;
        }
        if ((toxicVolRegime || whipsawRegime) && !strongBankedLock) {
            return;
        }
        double imp1500Side = buyUp ? imp1500Sigma : -imp1500Sigma;
        double cexLeadSide = buyUp ? lastCexLeadUsd : -lastCexLeadUsd;
        double bestAskSide = buyUp ? lastBestAskUp : lastBestAskDown;

        if (zSide < config.minTakerLockInZ()
                || bankedSide < config.minTakerBankedSigma()
                || imp1500Side < -0.50
                || cexLeadSide < -0.35 * sig1s
                || bestAskSide <= 0.02
                || bestAskSide >= 0.97) {
            return;
        }
        if (config.requireCalcTwapConfirm() && hasValidCalcTwap) {
            double zCalcSide = buyUp ? lastZCalcTwap : -lastZCalcTwap;
            if (zCalcSide < config.minTakerLockInZ()) {
                return;
            }
        }

        int restingSideSh = 0;
        double restingSideUsd = 0.0;
        String[] ids = buyUp ? restingUpIds : restingDownIds;
        int[] priceMcs = buyUp ? restingUpPriceMcs : restingDownPriceMcs;
        int[] sharesArr = buyUp ? restingUpShares : restingDownShares;
        for (int s = 0; s < MAX_LADDER_SLOTS; s++) {
            if (!ids[s].isEmpty()) {
                restingSideSh += sharesArr[s];
                restingSideUsd += sharesArr[s] * (priceMcs[s] * 1e-3);
            }
        }

        double openSideCost = buyUp ? (openUp * vwapUp) : (openDown * vwapDown);
        double effLockMaxUsd = resolveSideLockMaxRiskUsd(lockMaxRiskUsd, zSide, bankedSide);
        double remRiskUsd = effLockMaxUsd - openSideCost - restingSideUsd;
        int remCapSh = config.maxUnpairedSharesPerSide() - restingSideSh - (int) Math.round(buyUp ? openUp : openDown);
        if (remRiskUsd <= 1.0 || remCapSh < config.baseClipShares()) {
            return;
        }

        int minAllowedMc = Math.max(minQuotePriceMc, LOCK_IN_MIN_UNPAIRED_MC);
        int capMc = resolveFinalLockInCapMc(zSide, bankedSide);
        double feeRate = context.getTakerFeeRate();
        int edgeLimitMc = computeMaxTakerLockInLimitMc(pSide, config.minTakerLockInEdge(), feeRate, capMc);
        int limitMc = Math.min(edgeLimitMc, ceilToCentMc(bestAskSide) + 10);
        double limitPrice = limitMc * 1e-3;
        if (limitMc < minAllowedMc || bestAskSide > limitPrice + 1e-6) {
            return;
        }

        double limitFeePerSh = PolymarketFeeSchedule.computeFeePerShareUsd(limitPrice, feeRate);
        int rawClip = computeClipShares(
                equityUsd, limitMc, pSide - limitPrice - limitFeePerSh, zSide, bankedSide,
                true, true, false, remCapSh, remRiskUsd);
        int maxByRiskSh = (int) Math.floor((remRiskUsd + 1e-6) / limitPrice);
        int reqShares = Math.min(rawClip, Math.min(remCapSh, maxByRiskSh));

        TradeDirection dir = buyUp ? TradeDirection.UP : TradeDirection.DOWN;
        double fillableSh = context.estimateBuyFillableShares(dir, limitPrice);
        if (Double.isFinite(fillableSh)) {
            int depthCapSh = fillableSh >= 20.0
                    ? Math.max(config.baseClipShares(), (int) Math.floor(fillableSh * 0.85 + 1e-6))
                    : (int) Math.floor(fillableSh + 1e-6);
            reqShares = Math.min(reqShares, depthCapSh);
        }

        double unitReserveUsd = limitPrice + limitFeePerSh;
        int affordableSh = unitReserveUsd > 0.0
                ? (int) Math.floor((context.getAccountBalanceUsd() + 1e-6) / unitReserveUsd)
                : 0;
        reqShares = Math.min(reqShares, affordableSh);
        if (reqShares < config.baseClipShares() || (reqShares * limitMc) < MIN_TAKER_MC_SHARES) {
            return;
        }

        double estVwap = context.estimateBuyFillVwap(dir, reqShares, limitPrice);
        if (Double.isNaN(estVwap)) {
            return;
        }
        double effFillPx = estVwap > 0.0 ? estVwap : bestAskSide;
        double effFeePerSh = PolymarketFeeSchedule.computeFeePerShareUsd(effFillPx, feeRate);
        if (effFillPx < minAllowedMc * 1e-3 - 1e-6
                || (pSide - effFillPx - effFeePerSh) < config.minTakerLockInEdge() - 1e-6) {
            return;
        }

        submitTakerBuyOrder(nowMs, buyUp, limitMc, reqShares);
    }

    private static int computeMaxTakerPairLimitMc(
            double vwapHeld,
            double pOpp,
            double maxCostSum,
            double minFairEdge,
            double feeRate,
            int maxCapMc) {
        double upperTotal = Math.min(maxCostSum - vwapHeld, pOpp - minFairEdge);
        if (upperTotal < 0.01) {
            return 0;
        }
        int mc = Math.min(maxCapMc, ((int) Math.floor(upperTotal * 100.0 + 1e-9)) * 10);
        while (mc >= 10) {
            double p = mc * 1e-3;
            double fee = PolymarketFeeSchedule.computeFeePerShareUsd(p, feeRate);
            if (p + fee <= upperTotal + 1e-9) {
                return mc;
            }
            mc -= 10;
        }
        return 0;
    }

    private static int computeMaxTakerLockInLimitMc(
            double pSide,
            double reqNetEdge,
            double feeRate,
            int maxCapMc) {
        double upperTotal = pSide - reqNetEdge;
        if (upperTotal < 0.01) {
            return 0;
        }
        int mc = Math.min(maxCapMc, ((int) Math.floor(upperTotal * 100.0 + 1e-9)) * 10);
        while (mc >= 10) {
            double p = mc * 1e-3;
            double fee = PolymarketFeeSchedule.computeFeePerShareUsd(p, feeRate);
            if (p + fee <= upperTotal + 1e-9) {
                return mc;
            }
            mc -= 10;
        }
        return 0;
    }

    private int sumRestingSharesOnSide(boolean isUp) {
        String[] ids = isUp ? restingUpIds : restingDownIds;
        int[] sharesArr = isUp ? restingUpShares : restingDownShares;
        int sum = 0;
        for (int s = 0; s < MAX_LADDER_SLOTS; s++) {
            if (!ids[s].isEmpty()) {
                sum += sharesArr[s];
            }
        }
        return sum;
    }

    private int maxRestingPriceMcOnSide(boolean isUp) {
        String[] ids = isUp ? restingUpIds : restingDownIds;
        int[] priceMcs = isUp ? restingUpPriceMcs : restingDownPriceMcs;
        int maxMc = 0;
        for (int s = 0; s < MAX_LADDER_SLOTS; s++) {
            if (!ids[s].isEmpty() && priceMcs[s] > maxMc) {
                maxMc = priceMcs[s];
            }
        }
        return maxMc;
    }

    private void submitTakerBuyOrder(
            long nowMs,
            boolean isUp,
            int limitPriceMc,
            int shares) {
        String cid = "almach-tk-" + (isUp ? "u-" : "d-") + (++orderSequence);
        inFlightTakerId = cid;
        inFlightTakerIsUp = isUp;
        inFlightTakerShares = shares;
        inFlightTakerPrice = limitPriceMc * 1e-3;
        inFlightTakerSinceMs = nowMs;
        lastTakerSubmitMs = nowMs;

        BigDecimal priceBd = limitPriceMc <= MAX_MC ? PRICE_MC_CACHE[limitPriceMc] : BigDecimal.valueOf(limitPriceMc, 3);
        BigDecimal sizeBd = shares <= MAX_CACHED_SHARES ? SHARE_SIZE_CACHE[shares] : BigDecimal.valueOf(shares);
        OrderCommand cmd = new OrderCommand(
                cid,
                config.defaultMarketId(),
                isUp ? config.upToken() : config.downToken(),
                config.timeframe(),
                "BUY",
                priceBd,
                sizeBd,
                OrderType.FAK
        );
        context.getExecutionRouter().submitOrder(cmd);
    }

    private void clearRestingUpSlot(int slotIdx) {
        restingUpIds[slotIdx] = "";
        restingUpPriceMcs[slotIdx] = 0;
        restingUpShares[slotIdx] = 0;
        spotAtQuoteUpUsds[slotIdx] = Double.NaN;
        restingUpPairing[slotIdx] = false;
        cancelPendingUp[slotIdx] = false;
        peakPeerDepthUp[slotIdx] = 0.0;
        collapsePendingSinceUpMs[slotIdx] = -1L;
        collapsePendingBookSrvUpMs[slotIdx] = -1L;
    }

    private void clearRestingDownSlot(int slotIdx) {
        restingDownIds[slotIdx] = "";
        restingDownPriceMcs[slotIdx] = 0;
        restingDownShares[slotIdx] = 0;
        spotAtQuoteDownUsds[slotIdx] = Double.NaN;
        restingDownPairing[slotIdx] = false;
        cancelPendingDown[slotIdx] = false;
        peakPeerDepthDown[slotIdx] = 0.0;
        collapsePendingSinceDownMs[slotIdx] = -1L;
        collapsePendingBookSrvDownMs[slotIdx] = -1L;
    }

    private void clearAllRestingUpSlots() {
        for (int s = 0; s < MAX_LADDER_SLOTS; s++) {
            clearRestingUpSlot(s);
        }
    }

    private void clearAllRestingDownSlots() {
        for (int s = 0; s < MAX_LADDER_SLOTS; s++) {
            clearRestingDownSlot(s);
        }
    }

    private void ensureActiveCandle(long timestampMs) {
        if (timestampMs <= 0L) {
            return;
        }
        if (activeCandleStartMs > 0L && timestampMs >= activeCandleStartMs && timestampMs <= activeCandleEndMs) {
            return;
        }
        long alignedStartMs = (timestampMs / candleDurationMs) * candleDurationMs;
        if (activeCandleStartMs > 0L && alignedStartMs < activeCandleStartMs) {
            return;
        }
        if (alignedStartMs != activeCandleStartMs) {
            long lastRefMs = Math.max(
                    Math.max(lastFastSpotMs, Math.max(lastCalcTsMs, lastFlowToxicityMs)),
                    Math.max(lastPbReceiptMs, lastTwap60ReceiptMs));
            if (lastRefMs > 0L && (alignedStartMs < lastRefMs || (alignedStartMs - lastRefMs) > 120_000L)) {
                fmRingHead = 0;
                fmRingLen = 0;
                pbTotalSeq = 0L;
                pbRunningSum = 0.0;
                pbRingSrcMs[0] = 0L;
                pbRingCsum[0] = 0.0;
                calcRingHead = 0;
                calcRingLen = 0;
                lastCalcTsMs = 0L;
                lastCalcSpotUsd = Double.NaN;
                lastCalcTwap60Usd = Double.NaN;
                calcRunningAreaUsdSec = 0.0;
                lastFastSpotMs = 0L;
                lastFastSpotUsd = Double.NaN;
                lastFlowToxicityMs = 0L;
                lastCrossVenueLeadUsd = 0.0;
                lastSignedOfi5s = 0.0;
                lastSignedToxicSurge = 0.0;
                relBasisEma = 0.0;
                hasBasisSample = false;
                lastPbReceiptMs = 0L;
                lastPbSourceMs = 0L;
                lastPbPriceUsd = Double.NaN;
                lastTwap60ReceiptMs = 0L;
                lastTwap60SourceMs = 0L;
                lastTwap60PriceUsd = Double.NaN;
            }
            activeCandleStartMs = alignedStartMs;
            activeCandleEndMs = alignedStartMs + candleDurationMs;
            if (alignedStartMs == nextCandleStartMs && nextCandleTargetUsd > 0.0) {
                targetTwapOpenUsd = nextCandleTargetUsd;
                bestTargetOffsetMs = 0L;
            } else {
                targetTwapOpenUsd = 0.0;
                bestTargetOffsetMs = Long.MAX_VALUE;
            }
            authoritativeTargetLocked = false;
            nextCandleStartMs = 0L;
            nextCandleTargetUsd = 0.0;
            resetMarketState();
        }
    }

    private void resetMarketState() {
        long minValidSeq = Math.max(1L, pbTotalSeq - (PB_RING_CAP - 4));
        roLoSeq = minValidSeq;
        roHiSeq = minValidSeq;
        riLoSeq = minValidSeq;
        lastFvComputeMs = -1_000L;
        lastFvFastSpotUsd = Double.NaN;
        lastFvPbPriceUsd = Double.NaN;
        lastFvTwap60Usd = Double.NaN;
        lastFvCalcSpotUsd = Double.NaN;
        lastFvCalcTwap60Usd = Double.NaN;
        lastFvClobImbalanceUp = 0.0;
        lastObiMutationVersion = -1L;
        lastClobImbalanceUp = 0.0;
        lastBookEvalObiUp = 0.0;
        lastProactiveEvalMs = 0L;
        lastProactiveEvalSpotUsd = Double.NaN;
        lastQuoteTsMs = 0L;
        lastBookEvalMs = -1_000L;
        lastBestBidUp = Double.NaN;
        lastBestAskUp = Double.NaN;
        lastBestBidDown = Double.NaN;
        lastBestAskDown = Double.NaN;
        lastSHatUsd = Double.NaN;
        lastModelProbUp = Double.NaN;
        lastCexLeadUsd = 0.0;
        lastZTwap = 0.0;
        lastZCalcTwap = 0.0;
        hasValidCalcTwap = false;
        lastBankedSigma = 0.0;
        cancelShieldUntilUpMs = -1L;
        cancelShieldUntilDownMs = -1L;
        lastNetInventorySign = 0;
        flipsInCandle = 0;
        lastQuoteSubmitUpMs = -10_000L;
        lastQuoteSubmitDownMs = -10_000L;
        lastUpFillMs = -10_000L;
        lastDownFillMs = -10_000L;
        lastTakerSubmitMs = -10_000L;
        clearAllRestingUpSlots();
        clearAllRestingDownSlots();
        clearInFlightTaker();
    }

    private void refreshClobImbalanceIfNeeded() {
        if (!useClobImbalance || context == null) {
            return;
        }
        long mutVer = context.getOrderBookMutationVersion();
        if (mutVer != lastObiMutationVersion) {
            lastObiMutationVersion = mutVer;
            lastClobImbalanceUp = context.computePeerBookImbalance(
                    TradeDirection.UP, CLOB_OBI_WINDOW_TICKS, CLOB_OBI_DECAY_TICKS, CLOB_OBI_PRIOR_SHARES);
        }
    }

    private void updateFairValueModel(long nowMs, boolean forceRefresh) {
        if (activeCandleEndMs <= 0L || targetTwapOpenUsd <= 0.0) {
            return;
        }
        long tauMs = activeCandleEndMs - nowMs;
        if (tauMs < 0L) {
            return;
        }
        boolean hasFast = !Double.isNaN(lastFastSpotUsd) && (nowMs - lastFastSpotMs) <= 10_000L;
        boolean hasPb = !Double.isNaN(lastPbPriceUsd);
        if (!hasFast && !hasPb) {
            return;
        }
        refreshClobImbalanceIfNeeded();
        if (!forceRefresh
                && Double.isFinite(lastModelProbUp)
                && (nowMs - lastFvComputeMs) < 15L
                && Double.compare(lastFastSpotUsd, lastFvFastSpotUsd) == 0
                && Double.compare(lastPbPriceUsd, lastFvPbPriceUsd) == 0
                && Double.compare(lastTwap60PriceUsd, lastFvTwap60Usd) == 0
                && (!useCalcTwap
                        || (Double.compare(lastCalcSpotUsd, lastFvCalcSpotUsd) == 0
                                && Double.compare(lastCalcTwap60Usd, lastFvCalcTwap60Usd) == 0))
                && (!useClobImbalance
                        || Double.compare(lastClobImbalanceUp, lastFvClobImbalanceUp) == 0)) {
            return;
        }

        lastFvComputeMs = nowMs;
        lastFvFastSpotUsd = lastFastSpotUsd;
        lastFvPbPriceUsd = lastPbPriceUsd;
        lastFvTwap60Usd = lastTwap60PriceUsd;
        lastFvCalcSpotUsd = lastCalcSpotUsd;
        lastFvCalcTwap60Usd = lastCalcTwap60Usd;
        lastFvClobImbalanceUp = lastClobImbalanceUp;

        double sHat;
        double cexLeadUsd = 0.0;
        if (hasFast && hasPb) {
            double sDirectAdj = hasBasisSample ? lastFastSpotUsd * (1.0 + relBasisEma) : lastFastSpotUsd;
            cexLeadUsd = config.spotLeadBeta() * (sDirectAdj - lastPbPriceUsd);
            sHat = lastPbPriceUsd + cexLeadUsd;
        } else {
            sHat = hasFast
                    ? (hasBasisSample ? lastFastSpotUsd * (1.0 + relBasisEma) : lastFastSpotUsd)
                    : lastPbPriceUsd;
        }
        this.lastSHatUsd = sHat;
        this.lastCexLeadUsd = cexLeadUsd;

        double tauSec = tauMs * 0.001;
        double sig1sUsd = effectiveSig1sUsd(sHat, 1e-6);
        double syncNorm = Math.clamp(lastSyncMove500Usd / sig1sUsd, -2.0, 2.0);
        double clobObiTermUp = useClobImbalance ? (config.clobImbalanceLogitWeight() * lastClobImbalanceUp) : 0.0;
        double lockInMicroShiftUp = config.ofiLogitWeight() * lastSignedOfi1s
                + config.syncLogitWeight() * syncNorm
                + clobObiTermUp;
        double pre60TimeScale = Math.sqrt(60.0 / Math.max(60.0, tauSec));
        double pre60SyncWeight = (hasFast && hasPb) ? (0.35 * config.syncLogitWeight()) : config.syncLogitWeight();
        double pre60MicroShiftUp = pre60TimeScale * (
                config.ofiLogitWeight() * lastSignedOfi1s
                + pre60SyncWeight * syncNorm
                + clobObiTermUp);

        // Layer 1a: Adaptive-Sigma Basis-Debiased CEX + Heavy-Tail Jump-Shrinkage Probability (tau > 60s)
        double diffSigPre60 = Math.max(0.50, Math.sqrt(sig1sUsd * sig1sUsd * Math.max(1.0, tauSec - 39.5) + 0.75));
        double zFullPre60 = (sHat - targetTwapOpenUsd) / diffSigPre60;
        double pStructPre60 = computeHeavyTailJumpProb(zFullPre60, tauSec);
        double logitPre60 = Math.log(pStructPre60 / (1.0 - pStructPre60)) + pre60MicroShiftUp;
        double pPre60Up = Math.clamp(1.0 / (1.0 + Math.exp(-logitPre60)), 0.004, 0.996);

        if (tauSec > 60.0 || Double.isNaN(lastTwap60PriceUsd)) {
            this.lastZTwap = zFullPre60;
            this.lastZCalcTwap = zFullPre60;
            this.hasValidCalcTwap = false;
            this.lastBankedSigma = 0.0;
            this.lastModelProbUp = pPre60Up;
            return;
        }

        // Layer 1b: Inside final 60s — Exact Hybrid Roll-Out / Roll-In 60s TWAP Integral
        double projTwap;
        double bankedCushionUsd;
        long win60StartMs = activeCandleEndMs - TWAP_WINDOW_MS;
        long roLoMs = lastTwap60SourceMs - TWAP_WINDOW_MS;
        if (win60StartMs > roLoMs && pbTotalSeq > 0L) {
            long minValidSeq = Math.max(1L, pbTotalSeq - (PB_RING_CAP - 4));
            if (roLoSeq < minValidSeq) roLoSeq = minValidSeq;
            if (roHiSeq < minValidSeq) roHiSeq = minValidSeq;
            if (riLoSeq < minValidSeq) riLoSeq = minValidSeq;

            while (roLoSeq <= pbTotalSeq && pbRingSrcMs[(int) (roLoSeq & PB_RING_MASK)] <= roLoMs) {
                roLoSeq++;
            }
            while (roHiSeq <= pbTotalSeq && pbRingSrcMs[(int) (roHiSeq & PB_RING_MASK)] <= win60StartMs) {
                roHiSeq++;
            }
            long iro1 = roHiSeq - 1L;
            if (roLoSeq <= iro1 && iro1 <= pbTotalSeq && (pbTotalSeq - roLoSeq) < (PB_RING_CAP - 4)) {
                int cntOut = (int) (iro1 - roLoSeq + 1L);
                double sumOut = csumAt(iro1) - csumAt(roLoSeq - 1L);
                while (riLoSeq <= pbTotalSeq && pbRingSrcMs[(int) (riLoSeq & PB_RING_MASK)] <= lastTwap60SourceMs) {
                    riLoSeq++;
                }
                int cntIn = riLoSeq <= pbTotalSeq ? (int) (pbTotalSeq - riLoSeq + 1L) : 0;
                if (cntIn <= cntOut) {
                    double sumIn = riLoSeq <= pbTotalSeq ? (csumAt(pbTotalSeq) - csumAt(riLoSeq - 1L)) : 0.0;
                    int remS = cntOut - cntIn;
                    projTwap = lastTwap60PriceUsd + (sumIn + remS * sHat - sumOut) / 60.0;
                    bankedCushionUsd = (lastTwap60PriceUsd - targetTwapOpenUsd)
                            + (sumIn - sumOut + remS * targetTwapOpenUsd) / 60.0;
                } else {
                    double wLocked = 1.0 - (tauSec / 60.0);
                    projTwap = wLocked * lastTwap60PriceUsd + (tauSec / 60.0) * sHat;
                    bankedCushionUsd = wLocked * (lastTwap60PriceUsd - targetTwapOpenUsd);
                }
            } else {
                double wLocked = 1.0 - (tauSec / 60.0);
                projTwap = wLocked * lastTwap60PriceUsd + (tauSec / 60.0) * sHat;
                bankedCushionUsd = wLocked * (lastTwap60PriceUsd - targetTwapOpenUsd);
            }
        } else {
            projTwap = lastTwap60PriceUsd;
            bankedCushionUsd = lastTwap60PriceUsd - targetTwapOpenUsd;
        }

        double pathSig = sig1sUsd * Math.sqrt(tauSec * (tauSec + 1.0) * (2.0 * tauSec + 1.0) / 6.0) / 60.0;
        double oracleFloor = config.sigmaFloorLockInUsd() * (0.35 + 0.65 * (tauSec / 60.0));
        double sigRem = Math.max(0.25, Math.sqrt(pathSig * pathSig + oracleFloor * oracleFloor));

        double zPbTwap = (projTwap - targetTwapOpenUsd) / sigRem;
        double bankedPbSigma = bankedCushionUsd / sigRem;

        double pTwapStruct = computeHeavyTailJumpProb(zPbTwap, tauSec);
        double logitLockIn = Math.log(pTwapStruct / (1.0 - pTwapStruct)) + lockInMicroShiftUp;
        double pPbLockInUp = Math.clamp(1.0 / (1.0 + Math.exp(-logitLockIn)), 0.004, 0.996);
        double wTwapPb = tauSec <= 45.0 ? 1.0 : (0.35 + 0.65 * ((60.0 - tauSec) / 15.0));

        if (!useCalcTwap) {
            this.hasValidCalcTwap = false;
            this.lastZCalcTwap = zPbTwap;
            this.lastZTwap = zPbTwap;
            this.lastBankedSigma = bankedPbSigma;
            this.lastModelProbUp = Math.clamp(wTwapPb * pPbLockInUp + (1.0 - wTwapPb) * pPre60Up, 0.004, 0.996);
            return;
        }

        boolean calcFresh = !Double.isNaN(lastCalcTwap60Usd)
                && !Double.isNaN(lastCalcSpotUsd)
                && lastCalcTsMs > 0L
                && (nowMs - lastCalcTsMs) <= 10_000L
                && calcRingLen >= 2
                && lastTwap60SourceMs > 0L;
        double anchorCalcTwap = calcFresh
                ? lookupCalcTwapWithinWindow(lastTwap60SourceMs - CHAINLINK_TWAP_SOURCE_LAG_MS, 10_000L)
                : Double.NaN;
        if (Double.isNaN(anchorCalcTwap)) {
            this.hasValidCalcTwap = false;
            this.lastZCalcTwap = zPbTwap;
            this.lastZTwap = zPbTwap;
            this.lastBankedSigma = bankedPbSigma;
            this.lastModelProbUp = Math.clamp(wTwapPb * pPbLockInUp + (1.0 - wTwapPb) * pPre60Up, 0.004, 0.996);
            return;
        }

        long settleCalcMs = activeCandleEndMs - CHAINLINK_TWAP_SOURCE_LAG_MS;
        long remCalcMs = Math.max(0L, settleCalcMs - nowMs);
        double remCalcSec = remCalcMs * 0.001;

        double twapAtEval;
        if (remCalcMs > 0L) {
            twapAtEval = lastCalcTwap60Usd;
        } else {
            double settledCalc = lookupCalcTwapWithinWindow(settleCalcMs, 5_000L);
            twapAtEval = Double.isNaN(settledCalc) ? lastCalcTwap60Usd : settledCalc;
        }
        double debiasedTwapAtEval = lastTwap60PriceUsd + (twapAtEval - anchorCalcTwap);

        double projCalcTwap;
        double bankedCalcCushionUsd;
        if (remCalcMs == 0L) {
            projCalcTwap = debiasedTwapAtEval;
            bankedCalcCushionUsd = projCalcTwap - targetTwapOpenUsd;
        } else {
            double areaLo = lookupCalcAreaAt(nowMs - TWAP_WINDOW_MS);
            double areaHi = lookupCalcAreaAt(settleCalcMs - TWAP_WINDOW_MS);
            if (!Double.isNaN(areaLo) && !Double.isNaN(areaHi) && areaHi >= areaLo) {
                double areaOut = areaHi - areaLo;
                projCalcTwap = debiasedTwapAtEval + (remCalcSec * lastCalcSpotUsd - areaOut) / 60.0;
                double sCalcStrike = lastCalcSpotUsd - (sHat - targetTwapOpenUsd);
                bankedCalcCushionUsd = (debiasedTwapAtEval - targetTwapOpenUsd)
                        + (remCalcSec * sCalcStrike - areaOut) / 60.0;
            } else {
                double wLockedCalc = Math.clamp(1.0 - (remCalcSec / 60.0), 0.0, 1.0);
                double debiasedSpotCalc = lastCalcSpotUsd + (lastTwap60PriceUsd - anchorCalcTwap);
                projCalcTwap = wLockedCalc * debiasedTwapAtEval + (1.0 - wLockedCalc) * debiasedSpotCalc;
                bankedCalcCushionUsd = wLockedCalc * (debiasedTwapAtEval - targetTwapOpenUsd);
            }
        }

        double pathSigCalc = sig1sUsd * Math.sqrt(remCalcSec * (remCalcSec + 1.0) * (2.0 * remCalcSec + 1.0) / 6.0) / 60.0;
        double sigRemCalc = Math.max(
                0.25,
                Math.sqrt(pathSigCalc * pathSigCalc + CALC_TWAP_BASIS_SIGMA_USD * CALC_TWAP_BASIS_SIGMA_USD));
        double zCalcTwap = (projCalcTwap - targetTwapOpenUsd) / sigRemCalc;
        double bankedCalcSigma = bankedCalcCushionUsd / sigRemCalc;

        double pCalcStruct = computeHeavyTailJumpProb(zCalcTwap, remCalcSec);
        double logitCalc = Math.log(pCalcStruct / (1.0 - pCalcStruct)) + lockInMicroShiftUp;
        double pCalcLockInUp = Math.clamp(1.0 / (1.0 + Math.exp(-logitCalc)), 0.004, 0.996);
        double wTwapCalc = remCalcSec <= 45.0
                ? 1.0
                : (0.35 + 0.65 * Math.clamp((56.0 - remCalcSec) / 11.0, 0.0, 1.0));

        this.hasValidCalcTwap = true;
        this.lastZCalcTwap = zCalcTwap;
        double w = config.calcTwapWeight();
        this.lastZTwap = (1.0 - w) * zPbTwap + w * zCalcTwap;
        this.lastBankedSigma = (1.0 - w) * bankedPbSigma + w * bankedCalcSigma;
        double pLockInBlendUp = (1.0 - w) * pPbLockInUp + w * pCalcLockInUp;
        double wTwapBlend = (1.0 - w) * wTwapPb + w * wTwapCalc;
        this.lastModelProbUp = Math.clamp(wTwapBlend * pLockInBlendUp + (1.0 - wTwapBlend) * pPre60Up, 0.004, 0.996);
    }

    private static double computeHeavyTailJumpProb(double z, double tauSec) {
        if (Math.abs(z) < 1e-12) {
            return 0.5;
        }
        double u4 = z / Math.sqrt(4.0 + z * z);
        double rawStudentUp = 0.5 + 0.25 * u4 * (3.0 - u4 * u4);
        double pGaussUp = normalCdf(z);
        double rawBlendUp = 0.50 * pGaussUp + 0.50 * rawStudentUp;
        double jumpHazard = 0.0030 + 0.0190 * Math.min(1.0, Math.max(0.0, tauSec - 45.0) / 300.0);
        return Math.clamp(jumpHazard + (1.0 - 2.0 * jumpHazard) * rawBlendUp, 0.004, 0.996);
    }

    private static double normalCdf(double z) {
        if (Math.abs(z) < 1e-12) {
            return 0.5;
        }
        if (z < -8.0) {
            return 0.0;
        }
        if (z > 8.0) {
            return 1.0;
        }
        double x = Math.abs(z) * 0.7071067811865475;
        double t = 1.0 / (1.0 + 0.3275911 * x);
        double poly = (((((1.061405429 * t - 1.453152027) * t) + 1.421413741) * t - 0.284496736) * t + 0.254829592) * t;
        double erfcHalf = 0.5 * poly * Math.exp(-x * x);
        return z >= 0.0 ? (1.0 - erfcHalf) : erfcHalf;
    }

    private double csumAt(long seq) {
        return seq <= 0L ? 0.0 : pbRingCsum[(int) (seq & PB_RING_MASK)];
    }

    private void recordFastSpotSample(long timestampMs, double priceUsd) {
        if (fmRingLen > 0) {
            int lastSlot = (fmRingHead + fmRingLen - 1) & FM_RING_MASK;
            if ((timestampMs / 25L) == (fmRingTs[lastSlot] / 25L)) {
                fmRingTs[lastSlot] = timestampMs;
                fmRingPx[lastSlot] = priceUsd;
                return;
            }
        }
        if (fmRingLen == FM_RING_CAP) {
            fmRingHead = (fmRingHead + 1) & FM_RING_MASK;
            fmRingLen--;
        }
        int tail = (fmRingHead + fmRingLen) & FM_RING_MASK;
        fmRingTs[tail] = timestampMs;
        fmRingPx[tail] = priceUsd;
        fmRingLen++;
    }

    private double lookupFastSpotAtOrBefore(long targetMs, double fallbackUsd) {
        if (fmRingLen == 0 || fmRingTs[fmRingHead] > targetMs) {
            return fallbackUsd;
        }
        int ans = binarySearchFastSpotSlotOffset(targetMs);
        return fmRingPx[(fmRingHead + ans) & FM_RING_MASK];
    }

    private double lookupFastSpotWithinWindow(long targetMs, long maxLagMs) {
        if (fmRingLen == 0) {
            return Double.NaN;
        }
        if (fmRingTs[fmRingHead] > targetMs) {
            return (fmRingTs[fmRingHead] - targetMs) <= maxLagMs ? fmRingPx[fmRingHead] : Double.NaN;
        }
        int ans = binarySearchFastSpotSlotOffset(targetMs);
        int slot = (fmRingHead + ans) & FM_RING_MASK;
        return (targetMs - fmRingTs[slot]) <= maxLagMs ? fmRingPx[slot] : Double.NaN;
    }

    private int binarySearchFastSpotSlotOffset(long targetMs) {
        int lo = 0;
        int hi = fmRingLen - 1;
        int ans = 0;
        while (lo <= hi) {
            int mid = (lo + hi) >>> 1;
            int slot = (fmRingHead + mid) & FM_RING_MASK;
            if (fmRingTs[slot] <= targetMs) {
                ans = mid;
                lo = mid + 1;
            } else {
                hi = mid - 1;
            }
        }
        return ans;
    }

    private void recordCalcTwapSample(long timestampMs, double spotUsd, double twap60Usd) {
        if (lastCalcTsMs > 0L && timestampMs > lastCalcTsMs && !Double.isNaN(lastCalcSpotUsd)) {
            long dtMs = timestampMs - lastCalcTsMs;
            if (dtMs <= 300_000L) {
                calcRunningAreaUsdSec += lastCalcSpotUsd * (dtMs * 0.001);
            }
        }
        lastCalcTsMs = timestampMs;
        lastCalcSpotUsd = spotUsd;
        lastCalcTwap60Usd = twap60Usd;

        if (calcRingLen > 0) {
            int lastSlot = (calcRingHead + calcRingLen - 1) & CALC_RING_MASK;
            if ((timestampMs / 50L) == (calcRingTs[lastSlot] / 50L)) {
                calcRingTs[lastSlot] = timestampMs;
                calcRingTwap[lastSlot] = twap60Usd;
                calcRingArea[lastSlot] = calcRunningAreaUsdSec;
                return;
            }
        }
        if (calcRingLen == CALC_RING_CAP) {
            calcRingHead = (calcRingHead + 1) & CALC_RING_MASK;
            calcRingLen--;
        }
        int tail = (calcRingHead + calcRingLen) & CALC_RING_MASK;
        calcRingTs[tail] = timestampMs;
        calcRingTwap[tail] = twap60Usd;
        calcRingArea[tail] = calcRunningAreaUsdSec;
        calcRingLen++;
    }

    private double lookupCalcTwapWithinWindow(long targetMs, long maxLagMs) {
        if (calcRingLen == 0) {
            return Double.NaN;
        }
        long firstTs = calcRingTs[calcRingHead];
        if (firstTs > targetMs) {
            return (firstTs - targetMs) <= 1_000L ? calcRingTwap[calcRingHead] : Double.NaN;
        }
        int ans = binarySearchCalcSlotOffset(targetMs);
        int slot = (calcRingHead + ans) & CALC_RING_MASK;
        long t0 = calcRingTs[slot];
        if ((targetMs - t0) > maxLagMs) {
            return Double.NaN;
        }
        if (ans + 1 < calcRingLen) {
            int nextSlot = (calcRingHead + ans + 1) & CALC_RING_MASK;
            long t1 = calcRingTs[nextSlot];
            if (t1 > t0) {
                double frac = (double) (targetMs - t0) / (double) (t1 - t0);
                return calcRingTwap[slot] + frac * (calcRingTwap[nextSlot] - calcRingTwap[slot]);
            }
        }
        return calcRingTwap[slot];
    }

    private double lookupCalcAreaAt(long targetMs) {
        if (calcRingLen < 2) {
            return Double.NaN;
        }
        long firstTs = calcRingTs[calcRingHead];
        if (targetMs < firstTs - 1_000L) {
            return Double.NaN;
        }
        if (targetMs <= firstTs) {
            int secondSlot = (calcRingHead + 1) & CALC_RING_MASK;
            long dt0 = calcRingTs[secondSlot] - firstTs;
            double slope0 = dt0 > 0L
                    ? (calcRingArea[secondSlot] - calcRingArea[calcRingHead]) / (dt0 * 0.001)
                    : lastCalcSpotUsd;
            return calcRingArea[calcRingHead] - slope0 * ((firstTs - targetMs) * 0.001);
        }
        if (targetMs >= lastCalcTsMs) {
            return calcRunningAreaUsdSec + lastCalcSpotUsd * ((targetMs - lastCalcTsMs) * 0.001);
        }
        int ans = binarySearchCalcSlotOffset(targetMs);
        int slot = (calcRingHead + ans) & CALC_RING_MASK;
        long t0 = calcRingTs[slot];
        if (ans + 1 < calcRingLen) {
            int nextSlot = (calcRingHead + ans + 1) & CALC_RING_MASK;
            long t1 = calcRingTs[nextSlot];
            if (t1 > t0) {
                double frac = (double) (targetMs - t0) / (double) (t1 - t0);
                return calcRingArea[slot] + frac * (calcRingArea[nextSlot] - calcRingArea[slot]);
            }
        }
        return calcRingArea[slot];
    }

    private int binarySearchCalcSlotOffset(long targetMs) {
        int lo = 0;
        int hi = calcRingLen - 1;
        int ans = 0;
        while (lo <= hi) {
            int mid = (lo + hi) >>> 1;
            int slot = (calcRingHead + mid) & CALC_RING_MASK;
            if (calcRingTs[slot] <= targetMs) {
                ans = mid;
                lo = mid + 1;
            } else {
                hi = mid - 1;
            }
        }
        return ans;
    }

    private static int floorToCentMc(double price) {
        return Math.clamp(((int) Math.floor(price * 100.0 + 1e-9)) * 10, 0, 990);
    }

    private static int ceilToCentMc(double price) {
        return Math.clamp(((int) Math.ceil(price * 100.0 - 1e-9)) * 10, 10, 990);
    }

    private static int strictBelowAskCentMc(double bestAsk) {
        return Math.max(0, ceilToCentMc(bestAsk) - 10);
    }
}
