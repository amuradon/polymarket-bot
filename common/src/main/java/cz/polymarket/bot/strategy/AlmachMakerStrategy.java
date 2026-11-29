package cz.polymarket.bot.strategy;

import cz.polymarket.bot.domain.OrderBookQuote;
import cz.polymarket.bot.domain.Timeframe;
import cz.polymarket.bot.indicators.FastSpotMicroListener;
import io.quarkus.logging.Log;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import java.math.BigDecimal;
import java.util.List;

/**
 * Four-layer passive {@code GTC_POST_ONLY} {@code BUY}-only Maker &amp; Pair-Arbitrage strategy
 * ({@code AlmachMakerStrategy} / {@code almach++}) for Polymarket binary Up/Down markets.
 * <p>
 * Architecture:
 * <ol>
 *   <li><b>Layer 1 — Bayesian Market-Anchored Nowcast &amp; Hybrid 60s TWAP Integral</b>: In {@code tau > 60s},
 *       anchors baseline log-odds to a Bayesian blend of normalized CLOB mid-probability ({@code 75%}) and
 *       bounded Chainlink structural diffusion ({@code 25%}, capped at {@code +-4.5c} to eliminate OTM Vega
 *       distortion), adding {@code 100%} of fresh causal {@code 50 ms} Direct-USD CEX lead and 3-venue OFI;
 *       inside {@code tau <= 60s}, transitions smoothly onto the exact Roll-Out / Roll-In 60s TWAP integral.</li>
 *   <li><b>Layer 2 — Balanced Quoting, Zero Averaging-Down &amp; Two-Stage {@code MERGE} Pairing</b>:
 *       Restricts fresh unpaired entries to {@code >= minFreshUnpairedPrice} ({@code $0.45}) so OTM falling
 *       knives are never caught unhedged, forbids averaging down on underwater positions ({@code Add to Winner Only}),
 *       steps {@code +1c} inside spreads strictly when confirmed by CEX lead or banked TWAP, and pairs opposite
 *       legs via normal Profit-Lock ({@code <= maxPairCostSum}) or EV-positive Scratch-Merge ({@code <= maxScratchPairCostSum}).</li>
 *   <li><b>Layer 3 — Proactive {@code 50 ms} CEX Quoting &amp; Cancel Shield</b>: Cancels exposed unpaired bids
 *       immediately on adverse Direct-USD impulses while enforcing active pair caps on pairing orders.</li>
 *   <li><b>Layer 4 — Dynamic Account-Equity Sizing &amp; Cooperative Restart</b>: Scales clip size and per-market
 *       unpaired directional risk smoothly with total account equity while honoring {@code baseClipShares >= 5}.</li>
 * </ol>
 */
@ApplicationScoped
public class AlmachMakerStrategy implements TradingStrategy, FastSpotMicroListener {

    private static final int MAX_MC = 1_000;
    private static final int MAX_CACHED_SHARES = 1_024;
    private static final long TWAP_WINDOW_MS = 60_000L;
    private static final long SCRATCH_TAU_THRESHOLD_MS = 75_000L;
    private static final long PAIRING_MIN_TAU_MS = 3_000L;
    private static final long SAME_SIDE_ADD_COOLDOWN_MS = 2_000L;
    private static final long LOCK_IN_REQUOTE_COOLDOWN_MS = 350L;
    private static final long PROACTIVE_CEX_EVAL_INTERVAL_MS = 100L;
    private static final double FV_REFRESH_SIGMA_MULT = 0.07;
    private static final double PROACTIVE_CEX_MOVE_SIGMA_MULT = 0.35;
    private static final double STEP_INSIDE_CEX_LEAD_SIGMA_MULT = 0.68;
    private static final double STEP_INSIDE_MIN_OFI = 0.10;
    private static final double SCRATCH_UNDERWATER_DROP = 0.055;
    private static final double SCRATCH_LATE_DROP = 0.020;
    private static final double SCRATCH_MIN_FAIR_EDGE = 0.015;
    private static final double MAX_BOOK_SPREAD = 0.12;
    private static final int MAX_FRESH_BID_OFFSET_MC = 50;
    private static final int MAX_PAIR_BID_OFFSET_MC = 180;
    private static final long MAX_TARGET_OFFSET_MS = 10_000L;
    private static final double FOUR_LN_2 = 2.772588722239781;
    private static final double ALPHA_VOL_FAST_2S = 1.0 - Math.exp(-2.0 / 30.0);
    private static final double ALPHA_VOL_SLOW_2S = 1.0 - Math.exp(-2.0 / 240.0);

    private static final int FM_RING_CAP = 8_192;
    private static final int FM_RING_MASK = FM_RING_CAP - 1;
    private static final int PB_RING_CAP = 512;
    private static final int PB_RING_MASK = PB_RING_CAP - 1;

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
    private final int maxFreshEntryPriceMc;

    private final long[] fmRingTs = new long[FM_RING_CAP];
    private final double[] fmRingPx = new double[FM_RING_CAP];
    private int fmRingHead = 0;
    private int fmRingLen = 0;

    private final long[] pbRingSrcMs = new long[PB_RING_CAP];
    private final double[] pbRingCsum = new double[PB_RING_CAP];
    private long pbTotalSeq = 0L;
    private double pbRunningSum = 0.0;

    private StrategyContext context;

    // Candle window & opening 60s TWAP target
    private long activeCandleStartMs = 0L;
    private long activeCandleEndMs = 0L;
    private double targetTwapOpenUsd = 0.0;
    private long bestTargetOffsetAbsMs = Long.MAX_VALUE;
    private long nextCandleStartMs = 0L;
    private double nextCandleTargetUsd = 0.0;

    // Underlying spot & PolyBolt state
    private long lastFastSpotMs = 0L;
    private double lastFastSpotUsd = Double.NaN;
    private double lastSignedOfi1s = 0.0;
    private double lastSyncMove500Usd = 0.0;
    private long lastProactiveEvalMs = 0L;
    private double lastProactiveEvalSpotUsd = Double.NaN;

    private long lastPbReceiptMs = 0L;
    private long lastPbSourceMs = 0L;
    private double lastPbPriceUsd = Double.NaN;

    private long lastTwap60ReceiptMs = 0L;
    private long lastTwap60SourceMs = 0L;
    private double lastTwap60PriceUsd = Double.NaN;

    private long roLoSeq = 1L;
    private long roHiSeq = 1L;
    private long riLoSeq = 1L;

    // Realized volatility state
    private long lastVolBucket2s = -1L;
    private double prevVolSpotUsd = Double.NaN;
    private double var1sFast;
    private double var1sSlow;
    private double candleOpenSpotUsd = Double.NaN;
    private double candleHighSpotUsd = 0.0;
    private double candleLowSpotUsd = Double.MAX_VALUE;
    private double latestSig1sUsd = 5.5;

    // Fair-value caching & latest CLOB quote state
    private long lastFvComputeMs = -1_000L;
    private double lastFvFastSpotUsd = Double.NaN;
    private double lastFvPbPriceUsd = Double.NaN;
    private double lastFvTwap60Usd = Double.NaN;
    private double lastFvMktMidUp = Double.NaN;

    private long lastQuoteTsMs = 0L;
    private long lastBookEvalMs = -1_000L;
    private double lastBestBidUp = Double.NaN;
    private double lastBestAskUp = Double.NaN;
    private double lastBestBidDown = Double.NaN;
    private double lastBestAskDown = Double.NaN;
    private double lastMktProbUp = Double.NaN;
    private double lastModelProbUp = Double.NaN;
    private double lastCexLeadUsd = 0.0;
    private double lastZTwap = 0.0;
    private double lastBankedSigma = 0.0;

    // Resting order & fill cooldown tracking (1 passive order slot per side, zero hot-path allocations)
    private String restingUpOrderId = "";
    private int restingUpPriceMc = 0;
    private int restingUpShares = 0;
    private double spotAtQuoteUpUsd = Double.NaN;
    private long lastQuoteSubmitUpMs = -10_000L;
    private long lastUpFillMs = -10_000L;
    private boolean restingUpIsPairing = false;
    private boolean cancelPendingUp = false;

    private String restingDownOrderId = "";
    private int restingDownPriceMc = 0;
    private int restingDownShares = 0;
    private double spotAtQuoteDownUsd = Double.NaN;
    private long lastQuoteSubmitDownMs = -10_000L;
    private long lastDownFillMs = -10_000L;
    private boolean restingDownIsPairing = false;
    private boolean cancelPendingDown = false;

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
        this.maxFreshEntryPriceMc = Math.min(960, (int) Math.round(unwrapped.maxFreshEntryPrice() * 1_000.0));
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
            Log.infof("Initialized %s (clip=[%d..%d sh, %.2f%% eq], maxUnpaired=[%d sh, %.2f%% eq], fresh=[%.2f..%.2f], pair=[%.3f/%.3f], edge=%.3f/%.3f)",
                    getName(),
                    config.baseClipShares(),
                    config.maxClipShares(),
                    config.clipEquityFraction() * 100.0,
                    config.maxUnpairedSharesPerSide(),
                    config.maxUnpairedEquityFraction() * 100.0,
                    config.minFreshUnpairedPrice(),
                    config.maxFreshEntryPrice(),
                    config.maxPairCostSum(),
                    config.maxScratchPairCostSum(),
                    config.entryEdgeMargin(),
                    config.keepEdgeMargin());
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
        activeCandleStartMs = 0L;
        activeCandleEndMs = 0L;
        targetTwapOpenUsd = 0.0;
        bestTargetOffsetAbsMs = Long.MAX_VALUE;
        nextCandleStartMs = 0L;
        nextCandleTargetUsd = 0.0;
        lastFastSpotMs = 0L;
        lastFastSpotUsd = Double.NaN;
        lastSignedOfi1s = 0.0;
        lastSyncMove500Usd = 0.0;
        lastProactiveEvalMs = 0L;
        lastProactiveEvalSpotUsd = Double.NaN;
        lastPbReceiptMs = 0L;
        lastPbSourceMs = 0L;
        lastPbPriceUsd = Double.NaN;
        lastTwap60ReceiptMs = 0L;
        lastTwap60SourceMs = 0L;
        lastTwap60PriceUsd = Double.NaN;
        resetVolatilityState();
        resetMarketState();
    }

    @Override
    public void onShutdownRequested() {
        shutdownRequested = true;
        if (context != null) {
            context.getExecutionRouter().cancelAllOrders();
            cancelPendingUp = !restingUpOrderId.isEmpty();
            cancelPendingDown = !restingDownOrderId.isEmpty();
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

    @Override
    public double getLastModelProbabilityUp() {
        return lastModelProbUp;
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
        updateVolatility2s(timestampMs, fastDirectUsd);

        double sigFloorUsd = Math.max(1e-6, Math.max(fastDirectUsd * minSigma1sRatio, latestSig1sUsd));
        boolean spotMovedMeaningfully = Double.isNaN(lastFvFastSpotUsd)
                || Math.abs(fastDirectUsd - lastFvFastSpotUsd) >= FV_REFRESH_SIGMA_MULT * sigFloorUsd
                || (timestampMs - lastFvComputeMs) >= 25L;
        if (spotMovedMeaningfully) {
            updateFairValueModel(timestampMs, true);
        }

        // Layer 3a: Immediate 50ms CEX Cancel Shield & end-of-candle cutoff BEFORE waiting for CLOB update
        enforceEndWindowCutoff(timestampMs);
        enforceCancelShield(timestampMs, fastDirectUsd, syncMove500Usd);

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

        long srcMs = priceTimestampMs > 0L ? priceTimestampMs : (timestampMs - 1_000L);
        if (srcMs >= lastPbSourceMs) {
            lastPbPriceUsd = price;
        }
        if (srcMs > lastPbSourceMs) {
            lastPbSourceMs = srcMs;
            pbTotalSeq++;
            pbRunningSum += price;
            int slot = (int) (pbTotalSeq & PB_RING_MASK);
            pbRingSrcMs[slot] = srcMs;
            pbRingCsum[slot] = pbRunningSum;
        }
        if (lastFastSpotMs <= 0L || (timestampMs - lastFastSpotMs) > 2_500L) {
            updateVolatility2s(timestampMs, lastPbPriceUsd);
        }
        updateFairValueModel(timestampMs, true);
        enforceEndWindowCutoff(timestampMs);
        enforceCancelShield(timestampMs, Double.isNaN(lastFastSpotUsd) ? price : lastFastSpotUsd, lastSyncMove500Usd);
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
        if (activeCandleStartMs > 0L && srcMs == activeCandleEndMs) {
            nextCandleStartMs = activeCandleEndMs;
            nextCandleTargetUsd = twapPrice;
        }
        ensureActiveCandle(timestampMs);
        if (timestampMs >= lastTwap60ReceiptMs) {
            lastTwap60ReceiptMs = timestampMs;
        }
        if (srcMs >= lastTwap60SourceMs) {
            lastTwap60SourceMs = srcMs;
            lastTwap60PriceUsd = twapPrice;
        }
        long absOffset = Math.abs(srcMs - activeCandleStartMs);
        if (absOffset <= MAX_TARGET_OFFSET_MS && absOffset <= bestTargetOffsetAbsMs) {
            targetTwapOpenUsd = twapPrice;
            bestTargetOffsetAbsMs = absOffset;
        }
        updateFairValueModel(timestampMs, true);
        if (activeCandleEndMs > 0L && (activeCandleEndMs - timestampMs) <= TWAP_WINDOW_MS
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
        updateMarketMidProb(bidUp, askUp, bidDown, askDown);

        if (bboUnchanged
                && (nowMs - lastBookEvalMs) < 200L
                && activeCandleEndMs > 0L
                && (activeCandleEndMs - nowMs) >= config.minTauMs()) {
            return;
        }
        lastBookEvalMs = nowMs;
        updateFairValueModel(nowMs, !bboUnchanged);
        evaluateQuotingAndMerge(nowMs);
    }

    private void updateMarketMidProb(double bidUp, double askUp, double bidDown, double askDown) {
        if (Double.isFinite(bidUp) && Double.isFinite(askUp) && bidUp > 0.0 && askUp > bidUp
                && Double.isFinite(bidDown) && Double.isFinite(askDown) && bidDown > 0.0 && askDown > bidDown
                && (askUp - bidUp) <= MAX_BOOK_SPREAD && (askDown - bidDown) <= MAX_BOOK_SPREAD) {
            double midUp = 0.5 * (bidUp + askUp);
            double midDown = 0.5 * (bidDown + askDown);
            double sum = midUp + midDown;
            if (sum > 0.20) {
                this.lastMktProbUp = Math.clamp(midUp / sum, 0.01, 0.99);
                return;
            }
        }
        this.lastMktProbUp = Double.NaN;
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

        if (cid.equals(restingUpOrderId)) {
            if (isFill && reportTs > 0L) {
                lastUpFillMs = reportTs;
            }
            if (terminal) {
                clearRestingUpSlot();
            } else if (isPartialFill && execShares > 0) {
                restingUpShares = Math.max(0, restingUpShares - execShares);
            } else if ("CANCEL_REJECTED".equalsIgnoreCase(status)) {
                cancelPendingUp = false;
            }
        } else if (cid.equals(restingDownOrderId)) {
            if (isFill && reportTs > 0L) {
                lastDownFillMs = reportTs;
            }
            if (terminal) {
                clearRestingDownSlot();
            } else if (isPartialFill && execShares > 0) {
                restingDownShares = Math.max(0, restingDownShares - execShares);
            } else if ("CANCEL_REJECTED".equalsIgnoreCase(status)) {
                cancelPendingDown = false;
            }
        }

        if (isFill) {
            tryTriggerMergeIfEligible();
        }

        if ((isFill || isCanceled)
                && !evaluatingQuotes
                && !shutdownRequested
                && reportTs > 0L
                && lastQuoteTsMs > 0L) {
            evaluateQuotingAndMerge(reportTs);
        }
    }

    @Override
    public void onCandleResolution(TradeDirection actualOutcome) {
        clearRestingUpSlot();
        clearRestingDownSlot();
    }

    private void evaluateQuotingAndMerge(long nowMs) {
        if (context == null || evaluatingQuotes) {
            return;
        }
        evaluatingQuotes = true;
        try {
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

            if (tauMs < PAIRING_MIN_TAU_MS || (tauMs < config.minTauMs() && absDeltaQ < 0.5)) {
                cancelSideIfResting(true);
                cancelSideIfResting(false);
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

            double pUp = lastModelProbUp;
            double pDown = 1.0 - pUp;
            boolean isLockIn = tauMs <= TWAP_WINDOW_MS;
            boolean allowFreshUnpaired = tauMs >= config.minTauMs();

            double refSpot = !Double.isNaN(lastFastSpotUsd) ? lastFastSpotUsd : lastPbPriceUsd;
            double sig1s = Math.max(Math.max(1e-4, refSpot * 1e-6), latestSig1sUsd);
            double spot1500 = lookupFastSpotAtOrBefore(nowMs - 1_500L, refSpot);
            double imp1500Sigma = (refSpot - spot1500) / sig1s;
            boolean toxicVolRegime = !isLockIn && refSpot > 0.0 && (sig1s / refSpot) > maxToxicSigma1sRatio;
            boolean calmSync = Math.abs(lastSyncMove500Usd) < config.maxCalmSyncMoveUsd();

            double reqStepLeadUsd = STEP_INSIDE_CEX_LEAD_SIGMA_MULT * sig1s;
            boolean canStepInsideUp = (isLockIn && lastBankedSigma >= 1.0)
                    || (lastCexLeadUsd >= reqStepLeadUsd && lastSignedOfi1s >= STEP_INSIDE_MIN_OFI);
            boolean canStepInsideDown = (isLockIn && lastBankedSigma <= -1.0)
                    || (lastCexLeadUsd <= -reqStepLeadUsd && lastSignedOfi1s <= -STEP_INSIDE_MIN_OFI);

            double vwapUp = openUp > 1e-6 ? context.getOpenPositionVwap(TradeDirection.UP) : 0.0;
            double vwapDown = openDown > 1e-6 ? context.getOpenPositionVwap(TradeDirection.DOWN) : 0.0;
            double equityUsd = estimateTotalEquityUsd(openUp, vwapUp, openDown, vwapDown);

            int desiredUpMc = 0;
            int desiredUpShares = 0;
            boolean desiredUpPairing = false;

            int desiredDownMc = 0;
            int desiredDownShares = 0;
            boolean desiredDownPairing = false;

            if (absDeltaQ < 0.5) {
                // Regime A: Flat net inventory (Delta Q == 0) — quote >= minFreshUnpairedPrice ($0.45), never OTM knives
                if (allowFreshUnpaired && calmSync && !toxicVolRegime) {
                    boolean upFlowOk = (nowMs - lastUpFillMs) >= 400L
                            && lastSignedOfi1s >= -0.25
                            && imp1500Sigma >= -0.70;
                    desiredUpMc = computeFreshOrAddBidMc(
                            true, pUp, lastBestBidUp, lastBestAskUp, 0.0, minFreshUnpairedMc, isLockIn, upFlowOk, canStepInsideUp);
                    if (desiredUpMc > 0) {
                        desiredUpShares = computeClipShares(equityUsd, desiredUpMc, pUp - (desiredUpMc * 1e-3), isLockIn);
                    }

                    boolean downFlowOk = (nowMs - lastDownFillMs) >= 400L
                            && lastSignedOfi1s <= 0.25
                            && imp1500Sigma <= 0.70;
                    desiredDownMc = computeFreshOrAddBidMc(
                            false, pDown, lastBestBidDown, lastBestAskDown, 0.0, minFreshUnpairedMc, isLockIn, downFlowOk, canStepInsideDown);
                    if (desiredDownMc > 0) {
                        desiredDownShares = computeClipShares(equityUsd, desiredDownMc, pDown - (desiredDownMc * 1e-3), isLockIn);
                    }
                }
            } else if (deltaQ > 0.0) {
                // Held UP (Delta Q > 0): Priority #1 is two-stage DOWN MERGE pairing (Profit-Lock or Scratch-Merge)
                boolean scratchDown = isScratchMergeActive(pUp, vwapUp, tauMs);
                desiredDownMc = computeOppositePairingBidMc(
                        pDown, vwapUp, lastBestBidDown, lastBestAskDown, scratchDown);
                if (desiredDownMc > 0) {
                    int pairQty = Math.min(config.maxUnpairedSharesPerSide(), (int) Math.round(absDeltaQ));
                    desiredDownShares = Math.max(config.baseClipShares(), pairQty);
                    desiredDownPairing = true;
                }

                // Add to Winner ONLY (strictly above VWAP_held + 2c with 2s post-fill cooldown; ZERO averaging down!)
                double unpairedCostUsd = absDeltaQ * vwapUp;
                double maxUnpairedUsd = computeMaxUnpairedRiskUsd(equityUsd);
                int winnerFloorMc = Math.max(minFreshUnpairedMc, ceilToCentMc(vwapUp) + 20);
                if (allowFreshUnpaired
                        && !scratchDown
                        && calmSync
                        && !toxicVolRegime
                        && (nowMs - lastUpFillMs) >= SAME_SIDE_ADD_COOLDOWN_MS
                        && pUp >= Math.max(0.55, vwapUp + 0.045)
                        && absDeltaQ + config.baseClipShares() <= config.maxUnpairedSharesPerSide() + 1e-6
                        && unpairedCostUsd + 1e-6 < maxUnpairedUsd
                        && lastSignedOfi1s >= 0.08
                        && imp1500Sigma >= 0.0) {
                    double invFrac = Math.min(1.0, Math.max(
                            absDeltaQ / config.maxUnpairedSharesPerSide(),
                            maxUnpairedUsd > 0.0 ? (unpairedCostUsd / maxUnpairedUsd) : 0.0));
                    double skew = config.inventorySkewGamma() * invFrac;
                    desiredUpMc = computeFreshOrAddBidMc(
                            true, pUp, lastBestBidUp, lastBestAskUp, skew, winnerFloorMc, isLockIn, true, canStepInsideUp);
                    if (desiredUpMc > 0) {
                        int rawClip = computeClipShares(equityUsd, desiredUpMc, pUp - (desiredUpMc * 1e-3), isLockIn);
                        int remRiskSh = (int) Math.floor((maxUnpairedUsd - unpairedCostUsd) / (desiredUpMc * 1e-3));
                        int remCapSh = config.maxUnpairedSharesPerSide() - (int) Math.round(absDeltaQ);
                        int addSh = Math.min(rawClip, Math.min(remRiskSh, remCapSh));
                        if (addSh >= config.baseClipShares()) {
                            desiredUpShares = addSh;
                        } else {
                            desiredUpMc = 0;
                        }
                    }
                }
            } else {
                // Held DOWN (Delta Q < 0): Priority #1 is two-stage UP MERGE pairing (Profit-Lock or Scratch-Merge)
                boolean scratchUp = isScratchMergeActive(pDown, vwapDown, tauMs);
                desiredUpMc = computeOppositePairingBidMc(
                        pUp, vwapDown, lastBestBidUp, lastBestAskUp, scratchUp);
                if (desiredUpMc > 0) {
                    int pairQty = Math.min(config.maxUnpairedSharesPerSide(), (int) Math.round(absDeltaQ));
                    desiredUpShares = Math.max(config.baseClipShares(), pairQty);
                    desiredUpPairing = true;
                }

                // Add to Winner ONLY (strictly above VWAP_held + 2c with 2s post-fill cooldown; ZERO averaging down!)
                double unpairedCostUsd = absDeltaQ * vwapDown;
                double maxUnpairedUsd = computeMaxUnpairedRiskUsd(equityUsd);
                int winnerFloorMc = Math.max(minFreshUnpairedMc, ceilToCentMc(vwapDown) + 20);
                if (allowFreshUnpaired
                        && !scratchUp
                        && calmSync
                        && !toxicVolRegime
                        && (nowMs - lastDownFillMs) >= SAME_SIDE_ADD_COOLDOWN_MS
                        && pDown >= Math.max(0.55, vwapDown + 0.045)
                        && absDeltaQ + config.baseClipShares() <= config.maxUnpairedSharesPerSide() + 1e-6
                        && unpairedCostUsd + 1e-6 < maxUnpairedUsd
                        && lastSignedOfi1s <= -0.08
                        && imp1500Sigma <= 0.0) {
                    double invFrac = Math.min(1.0, Math.max(
                            absDeltaQ / config.maxUnpairedSharesPerSide(),
                            maxUnpairedUsd > 0.0 ? (unpairedCostUsd / maxUnpairedUsd) : 0.0));
                    double skew = config.inventorySkewGamma() * invFrac;
                    desiredDownMc = computeFreshOrAddBidMc(
                            false, pDown, lastBestBidDown, lastBestAskDown, skew, winnerFloorMc, isLockIn, true, canStepInsideDown);
                    if (desiredDownMc > 0) {
                        int rawClip = computeClipShares(equityUsd, desiredDownMc, pDown - (desiredDownMc * 1e-3), isLockIn);
                        int remRiskSh = (int) Math.floor((maxUnpairedUsd - unpairedCostUsd) / (desiredDownMc * 1e-3));
                        int remCapSh = config.maxUnpairedSharesPerSide() - (int) Math.round(absDeltaQ);
                        int addSh = Math.min(rawClip, Math.min(remRiskSh, remCapSh));
                        if (addSh >= config.baseClipShares()) {
                            desiredDownShares = addSh;
                        } else {
                            desiredDownMc = 0;
                        }
                    }
                }
            }

            reconcileDesiredQuotes(
                    nowMs,
                    tauMs,
                    isLockIn,
                    pUp,
                    pDown,
                    vwapUp,
                    vwapDown,
                    desiredUpMc,
                    desiredUpShares,
                    desiredUpPairing,
                    desiredDownMc,
                    desiredDownShares,
                    desiredDownPairing
            );
        } finally {
            evaluatingQuotes = false;
        }
    }

    private boolean isScratchMergeActive(double pHeld, double vwapHeld, long tauMs) {
        if (vwapHeld <= 0.0 || !Double.isFinite(pHeld)) {
            return false;
        }
        return pHeld < (vwapHeld - SCRATCH_UNDERWATER_DROP)
                || (tauMs <= SCRATCH_TAU_THRESHOLD_MS && pHeld < (vwapHeld - SCRATCH_LATE_DROP));
    }

    private double resolveActivePairCap(double pHeld, double vwapHeld, long tauMs) {
        return isScratchMergeActive(pHeld, vwapHeld, tauMs)
                ? config.maxScratchPairCostSum()
                : config.maxPairCostSum();
    }

    private double estimateTotalEquityUsd(double openUp, double vwapUp, double openDown, double vwapDown) {
        double available = context.getAccountBalanceUsd();
        double reserved = context.getReservedBuyCollateralUsd();
        double pendingSettle = context.getPendingSettlementUsd();
        double openCost = (openUp * vwapUp) + (openDown * vwapDown);
        return Math.max(0.0, available + reserved + pendingSettle + openCost);
    }

    private double computeMaxUnpairedRiskUsd(double equityUsd) {
        double minFloorUsd = config.baseClipShares() * 3.0 * 0.85;
        if (config.maxUnpairedEquityFraction() <= 0.0) {
            return config.maxUnpairedSharesPerSide() * 1.0;
        }
        return Math.max(minFloorUsd, equityUsd * config.maxUnpairedEquityFraction());
    }

    private int computeClipShares(double equityUsd, int priceMc, double edge, boolean isLockIn) {
        if (config.clipEquityFraction() <= 0.0 || priceMc <= 0) {
            return config.baseClipShares();
        }
        double price = priceMc * 1e-3;
        double convictionMult = 1.0;
        if (isLockIn && Math.abs(lastBankedSigma) >= 1.25) {
            convictionMult = 1.45;
        } else if (edge >= 0.045) {
            convictionMult = 1.25;
        }
        double targetNotionalUsd = equityUsd * config.clipEquityFraction() * convictionMult;
        int rawShares = (int) Math.floor(targetNotionalUsd / price);
        return Math.clamp(rawShares, config.baseClipShares(), config.maxClipShares());
    }

    private int computeFreshOrAddBidMc(
            boolean isUp,
            double fairProbSide,
            double bestBidSide,
            double bestAskSide,
            double extraSkewMargin,
            int minFloorMc,
            boolean isLockIn,
            boolean flowPermits,
            boolean canStepInsideSpread) {
        if (!flowPermits || bestAskSide <= 0.02 || bestBidSide <= 0.0 || (bestAskSide - bestBidSide) > MAX_BOOK_SPREAD) {
            return 0;
        }
        double zSide = isUp ? lastZTwap : -lastZTwap;
        int bidMc = floorToCentMc(bestBidSide);
        int maxPostOnlyMc = strictBelowAskCentMc(bestAskSide);
        int minAllowedMc = Math.max(minQuotePriceMc, minFloorMc);
        if (maxPostOnlyMc < minAllowedMc) {
            return 0;
        }

        double reqMargin;
        int capMc = maxFreshEntryPriceMc;
        if (isLockIn) {
            if (zSide < config.minLockInZTwap()) {
                return 0;
            }
            double bankedSide = isUp ? lastBankedSigma : -lastBankedSigma;
            double baseLockEdge = bankedSide >= 1.4 ? Math.max(0.016, config.minLockInEdge() - 0.006) : config.minLockInEdge();
            reqMargin = baseLockEdge + extraSkewMargin;
            if (zSide >= 1.8 || bankedSide >= 1.4) {
                capMc = Math.max(maxFreshEntryPriceMc, 930);
            }
        } else {
            reqMargin = config.entryEdgeMargin() + extraSkewMargin;
        }

        int fairFloorCentMc = ((int) Math.floor((fairProbSide - reqMargin) * 100.0 + 1e-9)) * 10;
        int spreadStepCapMc = canStepInsideSpread ? Math.min(maxPostOnlyMc, bidMc + 10) : Math.min(maxPostOnlyMc, bidMc);
        int targetMc = Math.min(spreadStepCapMc, Math.min(capMc, fairFloorCentMc));
        if (targetMc < minAllowedMc || (bidMc - targetMc) > MAX_FRESH_BID_OFFSET_MC) {
            return 0;
        }
        return targetMc;
    }

    private int computeOppositePairingBidMc(
            double fairProbOpp,
            double vwapHeld,
            double bestBidOpp,
            double bestAskOpp,
            boolean scratchMode) {
        if (vwapHeld <= 0.0 || bestAskOpp <= 0.02 || bestBidOpp <= 0.0) {
            return 0;
        }
        int bidMc = floorToCentMc(bestBidOpp);
        int strictAskCapMc = strictBelowAskCentMc(bestAskOpp);
        if (strictAskCapMc < minQuotePriceMc) {
            return 0;
        }

        double pairCapSum = scratchMode ? config.maxScratchPairCostSum() : config.maxPairCostSum();
        double reqFairEdge = scratchMode
                ? Math.max(SCRATCH_MIN_FAIR_EDGE, config.minPairFairEdge())
                : config.minPairFairEdge();
        int maxPostOnlyMc = scratchMode
                ? Math.min(bidMc, strictAskCapMc)
                : Math.min(bidMc + 10, strictAskCapMc);

        int maxPairMc = ((int) Math.floor((pairCapSum - vwapHeld) * 100.0 + 1e-9)) * 10;
        int maxFairPairMc = ((int) Math.floor((fairProbOpp - reqFairEdge) * 100.0 + 1e-9)) * 10;
        int pairTargetMc = Math.min(maxPostOnlyMc, Math.min(maxPairMc, maxFairPairMc));
        if (pairTargetMc >= minQuotePriceMc && pairTargetMc <= 940 && (bidMc - pairTargetMc) <= MAX_PAIR_BID_OFFSET_MC) {
            return pairTargetMc;
        }
        return 0;
    }

    private void reconcileDesiredQuotes(
            long nowMs,
            long tauMs,
            boolean isLockIn,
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
        long upCooldownMs = (isLockIn || desiredUpPairing) ? LOCK_IN_REQUOTE_COOLDOWN_MS : config.requoteCooldownMs();
        long downCooldownMs = (isLockIn || desiredDownPairing) ? LOCK_IN_REQUOTE_COOLDOWN_MS : config.requoteCooldownMs();
        double freeAvailUsd = context.getAccountBalanceUsd();

        if (desiredUpMc <= 0) {
            cancelSideIfResting(true);
        } else if (restingUpOrderId.isEmpty()) {
            needSubmitUp = true;
        } else if (!cancelPendingUp) {
            double restPx = restingUpPriceMc * 1e-3;
            double desiredPx = desiredUpMc * 1e-3;
            double availIfReplaceUp = freeAvailUsd + (restingUpShares * restPx);
            int maxAffordUpSh = desiredPx > 0.0 ? (int) Math.floor((availIfReplaceUp + 1e-6) / desiredPx) : 0;
            int effDesiredUpSh = Math.min(desiredUpShares, maxAffordUpSh);

            double upPairCap = resolveActivePairCap(pDown, vwapDown, tauMs);
            boolean violatedPairCap = desiredUpPairing && vwapDown > 0.0 && (vwapDown + restPx) > upPairCap + 1e-6;
            boolean isScratchRestUp = desiredUpPairing && vwapDown > 0.0 && (vwapDown + restPx) > config.maxPairCostSum() + 1e-6;
            double reqKeepEdge = desiredUpPairing ? (isScratchRestUp ? 0.005 : -0.012) : config.keepEdgeMargin();
            boolean mustLower = violatedPairCap
                    || (pUp - restPx) < reqKeepEdge
                    || (restingUpPriceMc - desiredUpMc) >= 20;
            boolean canStepUp = (desiredUpMc > restingUpPriceMc)
                    && effDesiredUpSh >= config.baseClipShares()
                    && ((desiredUpMc - restingUpPriceMc) >= 20 || desiredUpPairing || isLockIn
                    || desiredUpMc > floorToCentMc(lastBestBidUp))
                    && (nowMs - lastQuoteSubmitUpMs) >= upCooldownMs;
            boolean sizeMismatch = desiredUpPairing
                    && effDesiredUpSh >= config.baseClipShares()
                    && Math.abs(effDesiredUpSh - restingUpShares) >= config.baseClipShares();
            if (mustLower || canStepUp || sizeMismatch) {
                cancelSideIfResting(true);
                if (restingUpOrderId.isEmpty()) {
                    needSubmitUp = true;
                }
            } else {
                restingUpIsPairing = desiredUpPairing;
            }
        }

        if (desiredDownMc <= 0) {
            cancelSideIfResting(false);
        } else if (restingDownOrderId.isEmpty()) {
            needSubmitDown = true;
        } else if (!cancelPendingDown) {
            double restPx = restingDownPriceMc * 1e-3;
            double desiredPx = desiredDownMc * 1e-3;
            double availIfReplaceDown = freeAvailUsd + (restingDownShares * restPx);
            int maxAffordDownSh = desiredPx > 0.0 ? (int) Math.floor((availIfReplaceDown + 1e-6) / desiredPx) : 0;
            int effDesiredDownSh = Math.min(desiredDownShares, maxAffordDownSh);

            double downPairCap = resolveActivePairCap(pUp, vwapUp, tauMs);
            boolean violatedPairCap = desiredDownPairing && vwapUp > 0.0 && (vwapUp + restPx) > downPairCap + 1e-6;
            boolean isScratchRestDown = desiredDownPairing && vwapUp > 0.0 && (vwapUp + restPx) > config.maxPairCostSum() + 1e-6;
            double reqKeepEdge = desiredDownPairing ? (isScratchRestDown ? 0.005 : -0.012) : config.keepEdgeMargin();
            boolean mustLower = violatedPairCap
                    || (pDown - restPx) < reqKeepEdge
                    || (restingDownPriceMc - desiredDownMc) >= 20;
            boolean canStepUp = (desiredDownMc > restingDownPriceMc)
                    && effDesiredDownSh >= config.baseClipShares()
                    && ((desiredDownMc - restingDownPriceMc) >= 20 || desiredDownPairing || isLockIn
                    || desiredDownMc > floorToCentMc(lastBestBidDown))
                    && (nowMs - lastQuoteSubmitDownMs) >= downCooldownMs;
            boolean sizeMismatch = desiredDownPairing
                    && effDesiredDownSh >= config.baseClipShares()
                    && Math.abs(effDesiredDownSh - restingDownShares) >= config.baseClipShares();
            if (mustLower || canStepUp || sizeMismatch) {
                cancelSideIfResting(false);
                if (restingDownOrderId.isEmpty()) {
                    needSubmitDown = true;
                }
            } else {
                restingDownIsPairing = desiredDownPairing;
            }
        }

        double remainingBudgetUsd = context.getAccountBalanceUsd();
        if (needSubmitUp && needSubmitDown) {
            OrderCommand firstCmd;
            OrderCommand secondCmd;
            if (desiredDownPairing && !desiredUpPairing) {
                firstCmd = preparePassiveBuyCommand(
                        false, desiredDownMc, desiredDownShares, true, remainingBudgetUsd, nowMs);
                if (firstCmd != null) {
                    remainingBudgetUsd -= restingDownShares * (restingDownPriceMc * 1e-3);
                }
                secondCmd = preparePassiveBuyCommand(
                        true, desiredUpMc, desiredUpShares, false, remainingBudgetUsd, nowMs);
            } else if (desiredUpPairing && !desiredDownPairing) {
                firstCmd = preparePassiveBuyCommand(
                        true, desiredUpMc, desiredUpShares, true, remainingBudgetUsd, nowMs);
                if (firstCmd != null) {
                    remainingBudgetUsd -= restingUpShares * (restingUpPriceMc * 1e-3);
                }
                secondCmd = preparePassiveBuyCommand(
                        false, desiredDownMc, desiredDownShares, false, remainingBudgetUsd, nowMs);
            } else {
                double reqBothUsd = desiredUpShares * (desiredUpMc * 1e-3) + desiredDownShares * (desiredDownMc * 1e-3);
                double upBudget = reqBothUsd > remainingBudgetUsd ? (remainingBudgetUsd * 0.5) : remainingBudgetUsd;
                firstCmd = preparePassiveBuyCommand(
                        true, desiredUpMc, desiredUpShares, desiredUpPairing, upBudget, nowMs);
                if (firstCmd != null) {
                    remainingBudgetUsd -= restingUpShares * (restingUpPriceMc * 1e-3);
                }
                secondCmd = preparePassiveBuyCommand(
                        false, desiredDownMc, desiredDownShares, desiredDownPairing, remainingBudgetUsd, nowMs);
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
                    true, desiredUpMc, desiredUpShares, desiredUpPairing, remainingBudgetUsd, nowMs);
            if (upCmd != null) {
                context.getExecutionRouter().submitOrder(upCmd);
            }
        } else if (needSubmitDown) {
            OrderCommand downCmd = preparePassiveBuyCommand(
                    false, desiredDownMc, desiredDownShares, desiredDownPairing, remainingBudgetUsd, nowMs);
            if (downCmd != null) {
                context.getExecutionRouter().submitOrder(downCmd);
            }
        }
    }

    private OrderCommand preparePassiveBuyCommand(
            boolean isUp,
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
        if (isUp) {
            restingUpOrderId = cid;
            restingUpPriceMc = priceMc;
            restingUpShares = finalShares;
            spotAtQuoteUpUsd = refSpot;
            lastQuoteSubmitUpMs = nowMs;
            restingUpIsPairing = isPairing;
            cancelPendingUp = false;
        } else {
            restingDownOrderId = cid;
            restingDownPriceMc = priceMc;
            restingDownShares = finalShares;
            spotAtQuoteDownUsd = refSpot;
            lastQuoteSubmitDownMs = nowMs;
            restingDownIsPairing = isPairing;
            cancelPendingDown = false;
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
        if (tauMs >= config.minTauMs()) {
            return;
        }
        double absDeltaQ = Math.abs(context.getOpenShares(TradeDirection.UP) - context.getOpenShares(TradeDirection.DOWN));
        if (tauMs < PAIRING_MIN_TAU_MS || absDeltaQ < 0.5) {
            cancelSideIfResting(true);
            cancelSideIfResting(false);
        }
    }

    private void enforceCancelShield(long nowMs, double currentDirectSpotUsd, double syncMove500Usd) {
        if (context == null) {
            return;
        }
        double pUp = lastModelProbUp;
        double pDown = Double.isFinite(pUp) ? (1.0 - pUp) : Double.NaN;
        long tauMs = activeCandleEndMs > 0L ? Math.max(0L, activeCandleEndMs - nowMs) : TWAP_WINDOW_MS;

        if (!restingUpOrderId.isEmpty() && !cancelPendingUp) {
            double restPx = restingUpPriceMc * 1e-3;
            if (restingUpIsPairing) {
                double vwapDown = context.getOpenPositionVwap(TradeDirection.DOWN);
                double cap = resolveActivePairCap(pDown, vwapDown, tauMs);
                boolean capViolated = vwapDown > 0.0 && (vwapDown + restPx) > cap + 1e-6;
                double keepPairEdge = (vwapDown > 0.0 && (vwapDown + restPx) > config.maxPairCostSum() + 1e-6) ? 0.005 : -0.012;
                if (capViolated || (Double.isFinite(pUp) && (pUp - restPx) < keepPairEdge)) {
                    cancelSideIfResting(true);
                }
            } else {
                boolean spotDrop = !Double.isNaN(spotAtQuoteUpUsd)
                        && (spotAtQuoteUpUsd - currentDirectSpotUsd) >= config.cancelShieldSpotMoveUsd();
                boolean syncDrop = syncMove500Usd <= -config.cancelShieldSpotMoveUsd();
                boolean edgeGone = Double.isFinite(pUp) && pUp < restPx + config.keepEdgeMargin();
                if (spotDrop || syncDrop || edgeGone) {
                    cancelSideIfResting(true);
                }
            }
        }
        if (!restingDownOrderId.isEmpty() && !cancelPendingDown) {
            double restPx = restingDownPriceMc * 1e-3;
            if (restingDownIsPairing) {
                double vwapUp = context.getOpenPositionVwap(TradeDirection.UP);
                double cap = resolveActivePairCap(pUp, vwapUp, tauMs);
                boolean capViolated = vwapUp > 0.0 && (vwapUp + restPx) > cap + 1e-6;
                double keepPairEdge = (vwapUp > 0.0 && (vwapUp + restPx) > config.maxPairCostSum() + 1e-6) ? 0.005 : -0.012;
                if (capViolated || (Double.isFinite(pDown) && (pDown - restPx) < keepPairEdge)) {
                    cancelSideIfResting(false);
                }
            } else {
                boolean spotJump = !Double.isNaN(spotAtQuoteDownUsd)
                        && (currentDirectSpotUsd - spotAtQuoteDownUsd) >= config.cancelShieldSpotMoveUsd();
                boolean syncJump = syncMove500Usd >= config.cancelShieldSpotMoveUsd();
                boolean edgeGone = Double.isFinite(pDown) && pDown < restPx + config.keepEdgeMargin();
                if (spotJump || syncJump || edgeGone) {
                    cancelSideIfResting(false);
                }
            }
        }
    }

    private void cancelSideIfResting(boolean isUp) {
        if (context == null) {
            return;
        }
        if (isUp) {
            if (!restingUpOrderId.isEmpty() && !cancelPendingUp) {
                cancelPendingUp = true;
                context.getExecutionRouter().cancelOrder(restingUpOrderId);
            }
        } else {
            if (!restingDownOrderId.isEmpty() && !cancelPendingDown) {
                cancelPendingDown = true;
                context.getExecutionRouter().cancelOrder(restingDownOrderId);
            }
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
        if (!restingUpOrderId.isEmpty()) {
            clearRestingUpSlot();
        }
        if (!restingDownOrderId.isEmpty()) {
            clearRestingDownSlot();
        }
    }

    private void clearRestingUpSlot() {
        restingUpOrderId = "";
        restingUpPriceMc = 0;
        restingUpShares = 0;
        spotAtQuoteUpUsd = Double.NaN;
        restingUpIsPairing = false;
        cancelPendingUp = false;
    }

    private void clearRestingDownSlot() {
        restingDownOrderId = "";
        restingDownPriceMc = 0;
        restingDownShares = 0;
        spotAtQuoteDownUsd = Double.NaN;
        restingDownIsPairing = false;
        cancelPendingDown = false;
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
            long lastRefMs = Math.max(lastFastSpotMs, Math.max(lastPbReceiptMs, lastTwap60ReceiptMs));
            if (lastRefMs > 0L && (alignedStartMs < lastRefMs || (alignedStartMs - lastRefMs) > 120_000L)) {
                fmRingHead = 0;
                fmRingLen = 0;
                pbTotalSeq = 0L;
                pbRunningSum = 0.0;
                pbRingSrcMs[0] = 0L;
                pbRingCsum[0] = 0.0;
                lastFastSpotMs = 0L;
                lastFastSpotUsd = Double.NaN;
                lastPbReceiptMs = 0L;
                lastPbSourceMs = 0L;
                lastPbPriceUsd = Double.NaN;
                lastTwap60ReceiptMs = 0L;
                lastTwap60SourceMs = 0L;
                lastTwap60PriceUsd = Double.NaN;
                resetVolatilityState();
            }
            activeCandleStartMs = alignedStartMs;
            activeCandleEndMs = alignedStartMs + candleDurationMs;
            if (alignedStartMs == nextCandleStartMs && nextCandleTargetUsd > 0.0) {
                targetTwapOpenUsd = nextCandleTargetUsd;
                bestTargetOffsetAbsMs = 0L;
            } else {
                targetTwapOpenUsd = 0.0;
                bestTargetOffsetAbsMs = Long.MAX_VALUE;
            }
            nextCandleStartMs = 0L;
            nextCandleTargetUsd = 0.0;
            resetMarketState();
            if (!Double.isNaN(lastFastSpotUsd) && lastFastSpotUsd > 0.0) {
                candleOpenSpotUsd = lastFastSpotUsd;
                candleHighSpotUsd = lastFastSpotUsd;
                candleLowSpotUsd = lastFastSpotUsd;
            }
        }
    }

    private void resetVolatilityState() {
        lastVolBucket2s = -1L;
        prevVolSpotUsd = Double.NaN;
        double initSig = Math.max(minSigma1sRatio, 0.70e-4);
        var1sFast = initSig * initSig;
        var1sSlow = initSig * initSig;
        latestSig1sUsd = 5.5;
    }

    private void resetMarketState() {
        candleOpenSpotUsd = Double.NaN;
        candleHighSpotUsd = 0.0;
        candleLowSpotUsd = Double.MAX_VALUE;
        long minValidSeq = Math.max(1L, pbTotalSeq - (PB_RING_CAP - 4));
        roLoSeq = minValidSeq;
        roHiSeq = minValidSeq;
        riLoSeq = minValidSeq;
        lastFvComputeMs = -1_000L;
        lastFvFastSpotUsd = Double.NaN;
        lastFvPbPriceUsd = Double.NaN;
        lastFvTwap60Usd = Double.NaN;
        lastFvMktMidUp = Double.NaN;
        lastProactiveEvalMs = 0L;
        lastProactiveEvalSpotUsd = Double.NaN;
        lastQuoteTsMs = 0L;
        lastBookEvalMs = -1_000L;
        lastBestBidUp = Double.NaN;
        lastBestAskUp = Double.NaN;
        lastBestBidDown = Double.NaN;
        lastBestAskDown = Double.NaN;
        lastMktProbUp = Double.NaN;
        lastModelProbUp = Double.NaN;
        lastCexLeadUsd = 0.0;
        lastZTwap = 0.0;
        lastBankedSigma = 0.0;
        lastUpFillMs = -10_000L;
        lastDownFillMs = -10_000L;
        clearRestingUpSlot();
        clearRestingDownSlot();
    }

    private void updateFairValueModel(long nowMs, boolean forceRefresh) {
        if (activeCandleEndMs <= 0L || targetTwapOpenUsd <= 0.0) {
            return;
        }
        long tauMs = activeCandleEndMs - nowMs;
        if (tauMs < 0L) {
            return;
        }
        boolean hasFast = !Double.isNaN(lastFastSpotUsd);
        boolean hasPb = !Double.isNaN(lastPbPriceUsd);
        if (!hasFast && !hasPb) {
            return;
        }
        if (!forceRefresh
                && Double.isFinite(lastModelProbUp)
                && (nowMs - lastFvComputeMs) < 15L
                && Double.compare(lastFastSpotUsd, lastFvFastSpotUsd) == 0
                && Double.compare(lastPbPriceUsd, lastFvPbPriceUsd) == 0
                && Double.compare(lastTwap60PriceUsd, lastFvTwap60Usd) == 0
                && Double.compare(lastMktProbUp, lastFvMktMidUp) == 0) {
            return;
        }

        lastFvComputeMs = nowMs;
        lastFvFastSpotUsd = lastFastSpotUsd;
        lastFvPbPriceUsd = lastPbPriceUsd;
        lastFvTwap60Usd = lastTwap60PriceUsd;
        lastFvMktMidUp = lastMktProbUp;

        double sHat;
        double cexLeadUsd = 0.0;
        double oracleBaseSpotUsd;
        if (hasFast && hasPb) {
            long pbOriginEffMs = lastPbSourceMs + 50L;
            double spotAtPb = lookupFastSpotAtOrBefore(pbOriginEffMs, lastFastSpotUsd);
            cexLeadUsd = config.spotLeadBeta() * (lastFastSpotUsd - spotAtPb);
            sHat = lastPbPriceUsd + cexLeadUsd;
            oracleBaseSpotUsd = lastPbPriceUsd;
        } else {
            sHat = hasFast ? lastFastSpotUsd : lastPbPriceUsd;
            oracleBaseSpotUsd = sHat;
        }
        this.lastCexLeadUsd = cexLeadUsd;

        double tauSec = tauMs * 0.001;
        double sig1sUsd = Math.max(sHat * minSigma1sRatio, latestSig1sUsd);
        double syncNorm = Math.clamp(lastSyncMove500Usd / sig1sUsd, -2.0, 2.0);
        double lockInMicroShiftUp = config.ofiLogitWeight() * lastSignedOfi1s + config.syncLogitWeight() * syncNorm;
        double pre60TimeScale = Math.sqrt(60.0 / Math.max(60.0, tauSec));
        double pre60SyncWeight = (hasFast && hasPb) ? (0.30 * config.syncLogitWeight()) : config.syncLogitWeight();
        double pre60MicroShiftUp = pre60TimeScale * (config.ofiLogitWeight() * lastSignedOfi1s + pre60SyncWeight * syncNorm);

        // Pre-60s Bayesian Market-Anchored + Causal CEX-Lead probability
        double diffSigPre60 = Math.max(0.50, Math.sqrt(sig1sUsd * sig1sUsd * Math.max(1.0, tauSec - 39.5) + 0.75));
        double zOracle = (oracleBaseSpotUsd - targetTwapOpenUsd) / diffSigPre60;
        double pOracleStructUp = computeHeavyTailJumpProb(zOracle, tauSec);
        double zFullPre60 = (sHat - targetTwapOpenUsd) / diffSigPre60;

        double pPre60Up;
        if (Double.isFinite(lastMktProbUp)) {
            double clampedStructUp = Math.clamp(pOracleStructUp, lastMktProbUp - 0.045, lastMktProbUp + 0.045);
            double pAnchorUp = Math.clamp(0.75 * lastMktProbUp + 0.25 * clampedStructUp, 0.006, 0.994);
            double leadLogitShift = 1.65 * Math.clamp(cexLeadUsd / diffSigPre60, -1.5, 1.5);
            double logitPre60 = Math.log(pAnchorUp / (1.0 - pAnchorUp)) + leadLogitShift + pre60MicroShiftUp;
            pPre60Up = Math.clamp(1.0 / (1.0 + Math.exp(-logitPre60)), 0.004, 0.996);
        } else {
            double pStructFull = computeHeavyTailJumpProb(zFullPre60, tauSec);
            double logitPre60 = Math.log(pStructFull / (1.0 - pStructFull)) + pre60MicroShiftUp;
            pPre60Up = Math.clamp(1.0 / (1.0 + Math.exp(-logitPre60)), 0.004, 0.996);
        }

        if (tauSec > 60.0 || Double.isNaN(lastTwap60PriceUsd)) {
            this.lastZTwap = zFullPre60;
            this.lastBankedSigma = 0.0;
            this.lastModelProbUp = pPre60Up;
            return;
        }

        // Inside final 60s: Hybrid Roll-Out / Roll-In 60s TWAP Integral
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

        double zTwap = (projTwap - targetTwapOpenUsd) / sigRem;
        this.lastZTwap = zTwap;
        this.lastBankedSigma = bankedCushionUsd / sigRem;

        double pTwapStruct = computeHeavyTailJumpProb(zTwap, tauSec);
        double logitLockIn = Math.log(pTwapStruct / (1.0 - pTwapStruct)) + lockInMicroShiftUp;
        double pLockInUp = Math.clamp(1.0 / (1.0 + Math.exp(-logitLockIn)), 0.004, 0.996);

        // Smooth transition from market-anchored pre-60s model onto exact TWAP integral by tau = 40s
        double wTwap = tauSec <= 40.0 ? 1.0 : (0.35 + 0.65 * ((60.0 - tauSec) / 20.0));
        this.lastModelProbUp = Math.clamp(wTwap * pLockInUp + (1.0 - wTwap) * pPre60Up, 0.004, 0.996);
    }

    private static double computeHeavyTailJumpProb(double z, double tauSec) {
        double u4 = z / Math.sqrt(4.0 + z * z);
        double rawStudentUp = 0.5 + 0.25 * u4 * (3.0 - u4 * u4);
        double pGaussUp = normalCdf(z);
        double rawBlendUp = 0.50 * pGaussUp + 0.50 * rawStudentUp;
        double jumpHazard = 0.0030 + 0.0120 * Math.min(1.0, tauSec / 180.0);
        return Math.clamp(jumpHazard + (1.0 - 2.0 * jumpHazard) * rawBlendUp, 0.004, 0.996);
    }

    private static double normalCdf(double z) {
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
        return fmRingPx[(fmRingHead + ans) & FM_RING_MASK];
    }

    private void updateVolatility2s(long timestampMs, double spotUsd) {
        boolean extremaUpdated = false;
        if (timestampMs >= activeCandleStartMs) {
            if (Double.isNaN(candleOpenSpotUsd)) {
                candleOpenSpotUsd = spotUsd;
                extremaUpdated = true;
            }
            if (spotUsd > candleHighSpotUsd) {
                candleHighSpotUsd = spotUsd;
                extremaUpdated = true;
            }
            if (spotUsd < candleLowSpotUsd) {
                candleLowSpotUsd = spotUsd;
                extremaUpdated = true;
            }
        }
        long b2s = timestampMs / 2_000L;
        boolean bucketAdvanced = b2s > lastVolBucket2s;
        if (bucketAdvanced) {
            if (!Double.isNaN(prevVolSpotUsd) && prevVolSpotUsd > 0.0 && lastVolBucket2s >= 0L) {
                double dtSec = Math.max(2.0, (b2s - lastVolBucket2s) * 2.0);
                double r = Math.clamp((spotUsd - prevVolSpotUsd) / prevVolSpotUsd, -0.0045, 0.0045);
                double v1s = (r * r) / dtSec;
                var1sFast += ALPHA_VOL_FAST_2S * (v1s - var1sFast);
                var1sSlow += ALPHA_VOL_SLOW_2S * (v1s - var1sSlow);
            }
            prevVolSpotUsd = spotUsd;
            lastVolBucket2s = b2s;
        }
        if (!bucketAdvanced && !extremaUpdated) {
            return;
        }
        double vBlend = 0.55 * var1sFast + 0.45 * var1sSlow;
        double vPark = 0.0;
        if (timestampMs >= activeCandleStartMs && candleHighSpotUsd > candleLowSpotUsd && candleLowSpotUsd > 0.0) {
            double elapSec = Math.max(30.0, (timestampMs - activeCandleStartMs) * 0.001);
            double rawHl = Math.log(candleHighSpotUsd / candleLowSpotUsd);
            double netDrift = (!Double.isNaN(candleOpenSpotUsd) && candleOpenSpotUsd > 0.0)
                    ? Math.abs(Math.log(spotUsd / candleOpenSpotUsd))
                    : 0.0;
            double adjHl = Math.max(0.0, rawHl - 0.80 * netDrift);
            vPark = (adjHl * adjHl) / (FOUR_LN_2 * elapSec);
        }
        double sigRatio = Math.max(minSigma1sRatio, Math.sqrt(Math.max(vBlend, 0.70 * vPark)));
        latestSig1sUsd = spotUsd * sigRatio;
    }

    private static int ceilToCentMc(double price) {
        return ((int) Math.ceil(price * 100.0 - 1e-9)) * 10;
    }

    private static int floorToCentMc(double price) {
        return ((int) Math.floor(price * 100.0 + 1e-9)) * 10;
    }

    private static int strictBelowAskCentMc(double bestAsk) {
        int ceilAskMc = (int) Math.ceil(bestAsk * 1_000.0 - 1e-9);
        return ceilAskMc <= 10 ? 0 : (((ceilAskMc - 1) / 10) * 10);
    }
}
