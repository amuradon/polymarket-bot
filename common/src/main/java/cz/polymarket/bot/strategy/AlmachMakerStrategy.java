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
 * Three-layer passive {@code GTC_POST_ONLY} {@code BUY}-only Maker & Pair-Arbitrage strategy
 * ({@code AlmachMakerStrategy} / {@code almach++}) for Polymarket binary Up/Down markets.
 * <p>
 * Architecture:
 * <ol>
 *   <li><b>Layer 1 — Fair-Value Nowcast &amp; Hybrid 60s TWAP Integral</b>: Anchors {@code 50 ms}
 *       Direct-USD spot updates ({@link FastSpotMicroListener}) onto PolyBolt Chainlink
 *       {@code price.crypto} with heavy-tailed {@code Student-t (df=4)} probability and exact
 *       Roll-Out / Roll-In 60s TWAP projection inside {@code tau <= 60s}.</li>
 *   <li><b>Layer 2 — Inventory-Aware {@code GTC_POST_ONLY} Quoting &amp; {@code MERGE} Pairing</b>:
 *       Bans toxic {@code <= $0.05} lottery ticks, caps fresh entries at {@code <= $0.88}, skews
 *       same-side additions by inventory, locks risk-free {@code >= +1.5c} pairs when
 *       {@code VWAP_held + p_opp <= 0.985}, and triggers mid-candle {@code MERGE} recycling.</li>
 *   <li><b>Layer 3 — {@code 50 ms} CEX Cancel Shield &amp; Cooperative Restart</b>: Immediately cancels
 *       exposed resting bids inside {@link #onFastSpotMicro} when Direct-USD spot moves adversely by
 *       {@code >= $10} or fair-value cushion drops below {@code +0.5c}.</li>
 * </ol>
 */
@ApplicationScoped
public class AlmachMakerStrategy implements TradingStrategy, FastSpotMicroListener {

    private static final int MAX_MC = 1_000;
    private static final int MAX_CACHED_SHARES = 1_024;
    private static final long TWAP_WINDOW_MS = 60_000L;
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
    private final int minQuotePriceMc;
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
    private double var1sFast = (0.48e-4) * (0.48e-4);
    private double var1sSlow = (0.48e-4) * (0.48e-4);
    private double candleOpenSpotUsd = Double.NaN;
    private double candleHighSpotUsd = 0.0;
    private double candleLowSpotUsd = Double.MAX_VALUE;
    private double latestSig1sUsd = 3.5;

    // Latest CLOB quote & fair-value state
    private long lastQuoteTsMs = 0L;
    private double lastBestBidUp = Double.NaN;
    private double lastBestAskUp = Double.NaN;
    private double lastBestBidDown = Double.NaN;
    private double lastBestAskDown = Double.NaN;
    private double lastModelProbUp = Double.NaN;
    private double lastConsProbUp = Double.NaN;
    private double lastConsProbDown = Double.NaN;
    private double lastSHatUsd = Double.NaN;
    private double lastZTwap = 0.0;

    // Resting order tracking (1 passive order slot per side, zero hot-path allocations)
    private String restingUpOrderId = "";
    private int restingUpPriceMc = 0;
    private int restingUpShares = 0;
    private double spotAtQuoteUpUsd = Double.NaN;
    private long lastQuoteSubmitUpMs = -10_000L;
    private boolean cancelPendingUp = false;

    private String restingDownOrderId = "";
    private int restingDownPriceMc = 0;
    private int restingDownShares = 0;
    private double spotAtQuoteDownUsd = Double.NaN;
    private long lastQuoteSubmitDownMs = -10_000L;
    private boolean cancelPendingDown = false;

    private boolean shutdownRequested = false;
    private boolean endWindowCleared = false;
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
        this.minQuotePriceMc = Math.max(60, (int) Math.round(unwrapped.minQuotePrice() * 1_000.0));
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
            Log.infof("Initialized %s (clip=%d sh, maxUnpaired=%d sh, minMerge=%d sh, price=[%.2f..%.2f], shield=$%.1f)",
                    getName(),
                    config.baseClipShares(),
                    config.maxUnpairedSharesPerSide(),
                    config.minMergeShares(),
                    config.minQuotePrice(),
                    config.maxFreshEntryPrice(),
                    config.cancelShieldSpotMoveUsd());
        }
    }

    @Override
    public void reset() {
        shutdownRequested = false;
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
        updateFairValueModel(timestampMs);

        // Layer 3: Immediate 50ms CEX Cancel Shield BEFORE waiting for CLOB orderbook update
        enforceCancelShield(fastDirectUsd, syncMove500Usd);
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
        updateFairValueModel(timestampMs);
        enforceCancelShield(Double.isNaN(lastFastSpotUsd) ? price : lastFastSpotUsd, lastSyncMove500Usd);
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
        updateFairValueModel(timestampMs);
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

        lastQuoteTsMs = nowMs;
        lastBestBidUp = quote.bestBidUp();
        lastBestAskUp = quote.bestAskUp();
        lastBestBidDown = quote.bestBidDown();
        lastBestAskDown = quote.bestAskDown();

        updateFairValueModel(nowMs);
        evaluateQuotingAndMerge(nowMs);
    }

    @Override
    public void onExecutionReport(ExecutionReport report) {
        if (report == null || report.clientOrderId() == null) {
            return;
        }
        String cid = report.clientOrderId();
        String status = report.status() != null ? report.status() : "";
        boolean terminal = "FILLED".equalsIgnoreCase(status)
                || "CANCELLED".equalsIgnoreCase(status)
                || "CANCELED".equalsIgnoreCase(status)
                || "REJECTED".equalsIgnoreCase(status)
                || "EXPIRED".equalsIgnoreCase(status);
        if (cid.equals(restingUpOrderId)) {
            if (terminal) {
                clearRestingUpSlot();
            } else if ("CANCEL_REJECTED".equalsIgnoreCase(status)) {
                cancelPendingUp = false;
            }
        } else if (cid.equals(restingDownOrderId)) {
            if (terminal) {
                clearRestingDownSlot();
            } else if ("CANCEL_REJECTED".equalsIgnoreCase(status)) {
                cancelPendingDown = false;
            }
        }

        if ("FILLED".equalsIgnoreCase(status) || "PARTIALLY_FILLED".equalsIgnoreCase(status)) {
            tryTriggerMergeIfEligible();
        }
    }

    @Override
    public void onCandleResolution(TradeDirection actualOutcome) {
        clearRestingUpSlot();
        clearRestingDownSlot();
    }

    private void evaluateQuotingAndMerge(long nowMs) {
        if (context == null) {
            return;
        }
        reconcileLocalSlotsWithEngine();
        tryTriggerMergeIfEligible();

        if (shutdownRequested || activeCandleEndMs <= 0L || targetTwapOpenUsd <= 0.0) {
            return;
        }
        long tauMs = activeCandleEndMs - nowMs;
        if (tauMs < config.minTauMs()) {
            if (!endWindowCleared) {
                endWindowCleared = true;
                cancelSideIfResting(true);
                cancelSideIfResting(false);
            }
            return;
        }
        if (tauMs > config.maxTauMs() || (nowMs - lastQuoteTsMs) > config.maxQuoteAgeMs()) {
            return;
        }
        if (!Double.isFinite(lastConsProbUp) || !Double.isFinite(lastConsProbDown)
                || !Double.isFinite(lastBestBidUp) || !Double.isFinite(lastBestAskUp)
                || !Double.isFinite(lastBestBidDown) || !Double.isFinite(lastBestAskDown)) {
            return;
        }

        double pUp = lastConsProbUp;
        double pDown = lastConsProbDown;
        double openUp = context.getOpenShares(TradeDirection.UP);
        double openDown = context.getOpenShares(TradeDirection.DOWN);
        double deltaQ = openUp - openDown;
        double absDeltaQ = Math.abs(deltaQ);
        boolean isLockIn = tauMs <= TWAP_WINDOW_MS;

        double refSpot = !Double.isNaN(lastFastSpotUsd) ? lastFastSpotUsd : lastPbPriceUsd;
        double spot1500 = lookupFastSpotAtOrBefore(nowMs - 1_500L, refSpot);
        double sig1s = Math.max(Math.max(1e-4, refSpot * 1e-6), latestSig1sUsd);
        double imp1500Sigma = (refSpot - spot1500) / sig1s;
        double pbLeadSigma = (!Double.isNaN(lastSHatUsd) && !Double.isNaN(lastPbPriceUsd))
                ? (lastSHatUsd - lastPbPriceUsd) / sig1s
                : 0.0;

        int desiredUpMc = 0;
        int desiredUpShares = 0;
        int desiredDownMc = 0;
        int desiredDownShares = 0;

        if (absDeltaQ < 0.5) {
            // Regime A: Flat net inventory (Delta Q == 0) — pause fresh entries during 120s..60s pre-lock transition
            boolean inPreLockPause = !isLockIn && tauMs < 120_000L;
            if (!inPreLockPause && Math.abs(lastSyncMove500Usd) < config.maxCalmSyncMoveUsd()) {
                desiredUpMc = computeFreshOrAddBidMc(
                        true, pUp, lastBestBidUp, lastBestAskUp, 0.0, 0, isLockIn,
                        lastSignedOfi1s >= -0.05 && imp1500Sigma >= -0.25 && (isLockIn || pbLeadSigma >= 0.0));
                if (desiredUpMc > 0) {
                    desiredUpShares = config.baseClipShares();
                }
                desiredDownMc = computeFreshOrAddBidMc(
                        false, pDown, lastBestBidDown, lastBestAskDown, 0.0, 0, isLockIn,
                        lastSignedOfi1s <= 0.05 && imp1500Sigma <= 0.25 && (isLockIn || pbLeadSigma <= 0.0));
                if (desiredDownMc > 0) {
                    desiredDownShares = config.baseClipShares();
                }
            }
        } else if (deltaQ > 0.0) {
            // Held UP (Delta Q > 0): evaluate strict risk-free DOWN MERGE pairing first, plus skewed winning UP add
            double vwapUp = context.getOpenPositionVwap(TradeDirection.UP);
            desiredDownMc = computeOppositePairingBidMc(
                    pDown, vwapUp, lastBestBidDown, lastBestAskDown,
                    lastSyncMove500Usd <= config.maxCalmSyncMoveUsd() && imp1500Sigma <= 0.35);
            if (desiredDownMc > 0) {
                desiredDownShares = Math.max(5, Math.min(config.baseClipShares(), (int) Math.round(absDeltaQ)));
            }
            if (absDeltaQ + config.baseClipShares() <= config.maxUnpairedSharesPerSide() + 1e-6
                    && Math.abs(lastSyncMove500Usd) < config.maxCalmSyncMoveUsd()
                    && lastSignedOfi1s > 0.05
                    && imp1500Sigma >= 0.0
                    && (isLockIn || pbLeadSigma >= 0.0)) {
                double skew = config.inventorySkewGamma() * (absDeltaQ / config.maxUnpairedSharesPerSide());
                int heldVwapMc = toCentMc(vwapUp);
                desiredUpMc = computeFreshOrAddBidMc(true, pUp, lastBestBidUp, lastBestAskUp, skew, heldVwapMc, isLockIn, true);
                if (desiredUpMc > 0) {
                    desiredUpShares = config.baseClipShares();
                }
            }
        } else {
            // Held DOWN (Delta Q < 0): evaluate strict risk-free UP MERGE pairing first, plus skewed winning DOWN add
            double vwapDown = context.getOpenPositionVwap(TradeDirection.DOWN);
            desiredUpMc = computeOppositePairingBidMc(
                    pUp, vwapDown, lastBestBidUp, lastBestAskUp,
                    lastSyncMove500Usd >= -config.maxCalmSyncMoveUsd() && imp1500Sigma >= -0.35);
            if (desiredUpMc > 0) {
                desiredUpShares = Math.max(5, Math.min(config.baseClipShares(), (int) Math.round(absDeltaQ)));
            }
            if (absDeltaQ + config.baseClipShares() <= config.maxUnpairedSharesPerSide() + 1e-6
                    && Math.abs(lastSyncMove500Usd) < config.maxCalmSyncMoveUsd()
                    && lastSignedOfi1s < -0.05
                    && imp1500Sigma <= 0.0
                    && (isLockIn || pbLeadSigma <= 0.0)) {
                double skew = config.inventorySkewGamma() * (absDeltaQ / config.maxUnpairedSharesPerSide());
                int heldVwapMc = toCentMc(vwapDown);
                desiredDownMc = computeFreshOrAddBidMc(false, pDown, lastBestBidDown, lastBestAskDown, skew, heldVwapMc, isLockIn, true);
                if (desiredDownMc > 0) {
                    desiredDownShares = config.baseClipShares();
                }
            }
        }

        reconcileDesiredQuotes(nowMs, desiredUpMc, desiredUpShares, desiredDownMc, desiredDownShares);
    }

    private int computeFreshOrAddBidMc(
            boolean isUp,
            double fairProbSide,
            double bestBidSide,
            double bestAskSide,
            double extraSkewMargin,
            int minHeldVwapMc,
            boolean isLockIn,
            boolean flowPermits) {
        if (!flowPermits || bestAskSide <= 0.02 || bestBidSide <= 0.0) {
            return 0;
        }
        double zSide = isUp ? lastZTwap : -lastZTwap;
        int bidMc = floorToCentMc(bestBidSide);
        int maxPostOnlyMc = strictBelowAskCentMc(bestAskSide);
        int minAllowedMc = Math.max(minQuotePriceMc, Math.max(500, minHeldVwapMc));
        if (maxPostOnlyMc < minAllowedMc || bidMc < minAllowedMc) {
            return 0;
        }

        double reqMargin;
        int capMc = maxFreshEntryPriceMc;
        if (isLockIn) {
            if (zSide < config.minLockInZTwap()) {
                return 0;
            }
            reqMargin = config.minLockInEdge() + extraSkewMargin;
            if (zSide >= 2.2) {
                capMc = 920;
            }
        } else {
            if (zSide < config.minEntryZScore()) {
                return 0;
            }
            capMc = Math.min(720, maxFreshEntryPriceMc);
            reqMargin = config.entryEdgeMargin() + extraSkewMargin;
        }
        if (bidMc > capMc) {
            return 0;
        }

        int fairFloorCentMc = ((int) Math.floor((fairProbSide - reqMargin) * 100.0 + 1e-9)) * 10;
        int targetMc = Math.min(bidMc, Math.min(maxPostOnlyMc, fairFloorCentMc));
        if (targetMc < minAllowedMc || targetMc > capMc || (bidMc - targetMc) > 20) {
            return 0;
        }
        return targetMc;
    }

    private int computeOppositePairingBidMc(
            double fairProbOpp,
            double vwapHeld,
            double bestBidOpp,
            double bestAskOpp,
            boolean nonAdverseImpulse) {
        if (!nonAdverseImpulse || vwapHeld <= 0.0 || bestAskOpp <= 0.02 || bestBidOpp <= 0.0) {
            return 0;
        }
        int bidMc = floorToCentMc(bestBidOpp);
        int maxPostOnlyMc = Math.min(bidMc, strictBelowAskCentMc(bestAskOpp));
        if (maxPostOnlyMc < minQuotePriceMc) {
            return 0;
        }

        // Strict risk-free MERGE pair lock: VWAP_held + p_opp <= maxPairCostSum AND conservative P*_opp >= p_opp + minPairFairEdge
        int maxPairMc = ((int) Math.floor((config.maxPairCostSum() - vwapHeld) * 100.0 + 1e-9)) * 10;
        int maxFairPairMc = ((int) Math.floor((fairProbOpp - config.minPairFairEdge()) * 100.0 + 1e-9)) * 10;
        int pairTargetMc = Math.min(maxPostOnlyMc, Math.min(maxPairMc, maxFairPairMc));
        if (pairTargetMc >= minQuotePriceMc && pairTargetMc <= 940 && (bidMc - pairTargetMc) <= 20) {
            return pairTargetMc;
        }
        return 0;
    }

    private void reconcileDesiredQuotes(
            long nowMs,
            int desiredUpMc,
            int desiredUpShares,
            int desiredDownMc,
            int desiredDownShares) {
        // Cancel stale/undesired orders first
        boolean needSubmitUp = false;
        boolean needSubmitDown = false;

        if (desiredUpMc <= 0) {
            cancelSideIfResting(true);
        } else if (restingUpOrderId.isEmpty()) {
            needSubmitUp = true;
        } else if (!cancelPendingUp) {
            boolean mustLower = desiredUpMc < restingUpPriceMc;
            boolean canStepUp = (desiredUpMc - restingUpPriceMc) >= 20
                    && (nowMs - lastQuoteSubmitUpMs) >= config.requoteCooldownMs();
            if (mustLower || canStepUp) {
                cancelSideIfResting(true);
                if (restingUpOrderId.isEmpty()) {
                    needSubmitUp = true;
                }
            }
        }

        if (desiredDownMc <= 0) {
            cancelSideIfResting(false);
        } else if (restingDownOrderId.isEmpty()) {
            needSubmitDown = true;
        } else if (!cancelPendingDown) {
            boolean mustLower = desiredDownMc < restingDownPriceMc;
            boolean canStepUp = (desiredDownMc - restingDownPriceMc) >= 20
                    && (nowMs - lastQuoteSubmitDownMs) >= config.requoteCooldownMs();
            if (mustLower || canStepUp) {
                cancelSideIfResting(false);
                if (restingDownOrderId.isEmpty()) {
                    needSubmitDown = true;
                }
            }
        }

        if (needSubmitUp && needSubmitDown) {
            OrderCommand upCmd = preparePassiveBuyCommand(true, desiredUpMc, desiredUpShares, nowMs);
            OrderCommand downCmd = preparePassiveBuyCommand(false, desiredDownMc, desiredDownShares, nowMs);
            if (upCmd != null && downCmd != null) {
                context.getExecutionRouter().submitOrders(List.of(upCmd, downCmd));
            } else if (upCmd != null) {
                context.getExecutionRouter().submitOrder(upCmd);
            } else if (downCmd != null) {
                context.getExecutionRouter().submitOrder(downCmd);
            }
        } else if (needSubmitUp) {
            OrderCommand upCmd = preparePassiveBuyCommand(true, desiredUpMc, desiredUpShares, nowMs);
            if (upCmd != null) {
                context.getExecutionRouter().submitOrder(upCmd);
            }
        } else if (needSubmitDown) {
            OrderCommand downCmd = preparePassiveBuyCommand(false, desiredDownMc, desiredDownShares, nowMs);
            if (downCmd != null) {
                context.getExecutionRouter().submitOrder(downCmd);
            }
        }
    }

    private OrderCommand preparePassiveBuyCommand(boolean isUp, int priceMc, int shares, long nowMs) {
        double neededUsd = shares * (priceMc * 1e-3);
        if (context.getAccountBalanceUsd() + 1e-6 < neededUsd) {
            return null;
        }
        String cid = "almach-" + (isUp ? "u-" : "d-") + (++orderSequence);
        double refSpot = !Double.isNaN(lastFastSpotUsd) ? lastFastSpotUsd : lastPbPriceUsd;
        if (isUp) {
            restingUpOrderId = cid;
            restingUpPriceMc = priceMc;
            restingUpShares = shares;
            spotAtQuoteUpUsd = refSpot;
            lastQuoteSubmitUpMs = nowMs;
            cancelPendingUp = false;
        } else {
            restingDownOrderId = cid;
            restingDownPriceMc = priceMc;
            restingDownShares = shares;
            spotAtQuoteDownUsd = refSpot;
            lastQuoteSubmitDownMs = nowMs;
            cancelPendingDown = false;
        }
        BigDecimal priceBd = priceMc <= MAX_MC ? PRICE_MC_CACHE[priceMc] : BigDecimal.valueOf(priceMc, 3);
        BigDecimal sizeBd = shares <= MAX_CACHED_SHARES ? SHARE_SIZE_CACHE[shares] : BigDecimal.valueOf(shares);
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

    private void enforceCancelShield(double currentDirectSpotUsd, double syncMove500Usd) {
        if (context == null) {
            return;
        }
        if (!restingUpOrderId.isEmpty() && !cancelPendingUp) {
            boolean spotDrop = !Double.isNaN(spotAtQuoteUpUsd)
                    && (spotAtQuoteUpUsd - currentDirectSpotUsd) >= config.cancelShieldSpotMoveUsd();
            boolean syncDrop = syncMove500Usd <= -config.cancelShieldSpotMoveUsd();
            boolean edgeGone = Double.isFinite(lastConsProbUp)
                    && lastConsProbUp < (restingUpPriceMc * 1e-3) + config.cancelShieldMinEdge();
            if (spotDrop || syncDrop || edgeGone) {
                cancelSideIfResting(true);
            }
        }
        if (!restingDownOrderId.isEmpty() && !cancelPendingDown) {
            boolean spotJump = !Double.isNaN(spotAtQuoteDownUsd)
                    && (currentDirectSpotUsd - spotAtQuoteDownUsd) >= config.cancelShieldSpotMoveUsd();
            boolean syncJump = syncMove500Usd >= config.cancelShieldSpotMoveUsd();
            boolean edgeGone = Double.isFinite(lastConsProbDown)
                    && lastConsProbDown < (restingDownPriceMc * 1e-3) + config.cancelShieldMinEdge();
            if (spotJump || syncJump || edgeGone) {
                cancelSideIfResting(false);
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
        cancelPendingUp = false;
    }

    private void clearRestingDownSlot() {
        restingDownOrderId = "";
        restingDownPriceMc = 0;
        restingDownShares = 0;
        spotAtQuoteDownUsd = Double.NaN;
        cancelPendingDown = false;
    }

    private void ensureActiveCandle(long timestampMs) {
        if (timestampMs <= 0L) {
            return;
        }
        if (activeCandleStartMs > 0L && timestampMs >= activeCandleStartMs && timestampMs < activeCandleEndMs) {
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
        double initSig = Math.max(minSigma1sRatio, 0.48e-4);
        var1sFast = initSig * initSig;
        var1sSlow = initSig * initSig;
        latestSig1sUsd = 3.5;
    }

    private void resetMarketState() {
        candleOpenSpotUsd = Double.NaN;
        candleHighSpotUsd = 0.0;
        candleLowSpotUsd = Double.MAX_VALUE;
        long minValidSeq = Math.max(1L, pbTotalSeq - (PB_RING_CAP - 4));
        roLoSeq = minValidSeq;
        roHiSeq = minValidSeq;
        riLoSeq = minValidSeq;
        lastQuoteTsMs = 0L;
        lastBestBidUp = Double.NaN;
        lastBestAskUp = Double.NaN;
        lastBestBidDown = Double.NaN;
        lastBestAskDown = Double.NaN;
        lastModelProbUp = Double.NaN;
        lastConsProbUp = Double.NaN;
        lastConsProbDown = Double.NaN;
        lastSHatUsd = Double.NaN;
        lastZTwap = 0.0;
        endWindowCleared = false;
        clearRestingUpSlot();
        clearRestingDownSlot();
    }

    private void updateFairValueModel(long nowMs) {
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

        double sHat;
        if (hasFast && hasPb) {
            long pbOriginEffMs = lastPbSourceMs + 50L;
            double spotAtPb = lookupFastSpotAtOrBefore(pbOriginEffMs, lastFastSpotUsd);
            sHat = lastPbPriceUsd + config.spotLeadBeta() * (lastFastSpotUsd - spotAtPb);
        } else {
            sHat = hasFast ? lastFastSpotUsd : lastPbPriceUsd;
        }
        this.lastSHatUsd = sHat;

        double tauSec = tauMs * 0.001;
        double sig1sUsd = Math.max(Math.max(1e-4, sHat * 1e-6), latestSig1sUsd);
        double projTwap;
        double sigRem;

        if (tauSec > 60.0 || Double.isNaN(lastTwap60PriceUsd)) {
            projTwap = sHat;
            double priorSig1s = sHat * 0.55e-4;
            double wPrior = Math.min(0.75, Math.max(0.0, (tauSec - 60.0) / 480.0));
            double effSig1s = Math.sqrt((1.0 - wPrior) * sig1sUsd * sig1sUsd + wPrior * priorSig1s * priorSig1s);
            sigRem = effSig1s * Math.sqrt(Math.max(1.0, tauSec - 39.5));
        } else {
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
                    double sumIn = riLoSeq <= pbTotalSeq ? (csumAt(pbTotalSeq) - csumAt(riLoSeq - 1L)) : 0.0;
                    int remS = Math.max(0, cntOut - cntIn);
                    projTwap = lastTwap60PriceUsd + (sumIn + remS * sHat - sumOut) / 60.0;
                } else {
                    double wLocked = 1.0 - (tauSec / 60.0);
                    projTwap = wLocked * lastTwap60PriceUsd + (tauSec / 60.0) * sHat;
                }
            } else {
                projTwap = lastTwap60PriceUsd;
            }
            double pathSig = sig1sUsd * Math.sqrt(tauSec * (tauSec + 1.0) * (2.0 * tauSec + 1.0) / 6.0) / 60.0;
            double oracleFloor = config.sigmaFloorLockInUsd() * (0.35 + 0.65 * (tauSec / 60.0));
            sigRem = Math.sqrt(pathSig * pathSig + oracleFloor * oracleFloor);
        }

        double zRaw = (projTwap - targetTwapOpenUsd) / Math.max(0.20, sigRem);
        this.lastZTwap = zRaw;
        double u4 = zRaw / Math.sqrt(4.0 + zRaw * zRaw);
        double rawHeavyUp = 0.5 + 0.25 * u4 * (3.0 - u4 * u4);
        double jumpHazard = 0.0035 + 0.0105 * Math.min(1.0, tauSec / 120.0);
        double pHeavyUp = Math.clamp(jumpHazard + (1.0 - 2.0 * jumpHazard) * rawHeavyUp, 0.004, 0.996);
        double pGaussUp = normalCdf(zRaw);

        double syncNorm = Math.clamp(lastSyncMove500Usd / sig1sUsd, -2.0, 2.0);
        double microShiftUp = config.ofiLogitWeight() * lastSignedOfi1s + config.syncLogitWeight() * syncNorm;

        // Calibrated Brier probability (Gaussian-Student blend)
        double pMidUp = Math.clamp(0.60 * pGaussUp + 0.40 * pHeavyUp, 0.004, 0.996);
        double logitMidUp = Math.log(pMidUp / (1.0 - pMidUp)) + microShiftUp;
        this.lastModelProbUp = Math.clamp(1.0 / (1.0 + Math.exp(-logitMidUp)), 0.004, 0.996);

        // Risk-averse Choquet lower-envelope probabilities for passive BUY quoting:
        // min(Gaussian, HeavyTail) prevents both ITM jump overconfidence AND OTM fat-tail hallucination!
        double pBaseUp = Math.clamp(Math.min(pGaussUp, pHeavyUp), 0.002, 0.996);
        double logitConsUp = Math.log(pBaseUp / (1.0 - pBaseUp)) + microShiftUp;
        this.lastConsProbUp = Math.clamp(1.0 / (1.0 + Math.exp(-logitConsUp)), 0.002, 0.996);

        double pBaseDown = Math.clamp(Math.min(1.0 - pGaussUp, 1.0 - pHeavyUp), 0.002, 0.996);
        double logitConsDown = Math.log(pBaseDown / (1.0 - pBaseDown)) - microShiftUp;
        this.lastConsProbDown = Math.clamp(1.0 / (1.0 + Math.exp(-logitConsDown)), 0.002, 0.996);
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
        if (timestampMs >= activeCandleStartMs) {
            if (Double.isNaN(candleOpenSpotUsd)) {
                candleOpenSpotUsd = spotUsd;
            }
            if (spotUsd > candleHighSpotUsd) {
                candleHighSpotUsd = spotUsd;
            }
            if (spotUsd < candleLowSpotUsd) {
                candleLowSpotUsd = spotUsd;
            }
        }
        long b2s = timestampMs / 2_000L;
        if (b2s > lastVolBucket2s) {
            if (!Double.isNaN(prevVolSpotUsd) && prevVolSpotUsd > 0.0 && lastVolBucket2s >= 0L) {
                double dtSec = Math.max(2.0, (b2s - lastVolBucket2s) * 2.0);
                double r = Math.clamp((spotUsd - prevVolSpotUsd) / prevVolSpotUsd, -0.0040, 0.0040);
                double v1s = (r * r) / dtSec;
                var1sFast += ALPHA_VOL_FAST_2S * (v1s - var1sFast);
                var1sSlow += ALPHA_VOL_SLOW_2S * (v1s - var1sSlow);
            }
            prevVolSpotUsd = spotUsd;
            lastVolBucket2s = b2s;
        }
        double vBlend = 0.55 * var1sFast + 0.45 * var1sSlow;
        double vPark = 0.0;
        if (timestampMs >= activeCandleStartMs && candleHighSpotUsd > candleLowSpotUsd && candleLowSpotUsd > 0.0) {
            double elapSec = Math.max(30.0, (timestampMs - activeCandleStartMs) * 0.001);
            double rawHl = Math.log(candleHighSpotUsd / candleLowSpotUsd);
            double netDrift = (!Double.isNaN(candleOpenSpotUsd) && candleOpenSpotUsd > 0.0)
                    ? Math.abs(Math.log(spotUsd / candleOpenSpotUsd))
                    : 0.0;
            double adjHl = Math.max(0.0, rawHl - 0.85 * netDrift);
            vPark = (adjHl * adjHl) / (FOUR_LN_2 * elapSec);
        }
        double sigRatio = Math.max(minSigma1sRatio, Math.sqrt(Math.max(vBlend, 0.55 * vPark)));
        latestSig1sUsd = spotUsd * sigRatio;
    }

    private static int toCentMc(double price) {
        return ((int) Math.round(price * 100.0)) * 10;
    }

    private static int floorToCentMc(double price) {
        return ((int) Math.floor(price * 100.0 + 1e-9)) * 10;
    }

    private static int strictBelowAskCentMc(double bestAsk) {
        int ceilAskMc = (int) Math.ceil(bestAsk * 1_000.0 - 1e-9);
        return ceilAskMc <= 10 ? 0 : (((ceilAskMc - 1) / 10) * 10);
    }
}
