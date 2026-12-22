package cz.polymarket.bot.orderbook;

import cz.polymarket.bot.domain.OrderBookQuote;
import io.quarkus.logging.Log;

import java.util.Locale;

/**
 * Canonical L1d-cache-friendly Level 2 Order Book for Polymarket binary options, shared identically
 * across {@code LIVE}, {@code PAPER}, and {@code BACKTEST} runtimes.
 * <p>
 * Represents prices on a 1-bps integer tick grid ({@code 0..10_000} corresponding to {@code 0.0000..1.0000})
 * backed by compact 64-bit active-tick and consumed-tick bitsets ({@code long[157]}), symmetric binary
 * complementarity ({@code P_up + P_down = 1.0}), per-side monotonic server timestamp guards, non-fabricating
 * BBO crossed-level pruning, zero-scan 1-cent band mutation tracking, and zero-allocation on-demand VWAP sweep queries.
 */
public class PolymarketOrderBook {

    /** Maximum 1-bps price tick ({@code 10_000 = $1.0000}). */
    public static final int MAX_TICK = 10_000;

    private static final int MASK_WORDS = (MAX_TICK >>> 6) + 1;
    private static final double TICK_SCALE = 10_000.0;
    private static final double TICK_INV = 0.0001;
    private static final int ONE_CENT_TICKS = 100;
    private static final double MIN_COMPLEMENT_PRICE = 0.0001;
    private static final double EPS = 1e-9;
    private static final long DEFAULT_INITIAL_ONE_WAY_LATENCY_MS = 5L;
    private static final long MAX_TRACKED_SERVER_LAG_MS = 86_400_000L;
    /** Default freshness horizon (ms) for comparing exchange {@code best_bid_ask} hints against the L2 book. */
    public static final long DEFAULT_HINT_FRESHNESS_WINDOW_MS = 10_000L;

    private final double[] upBids = new double[MAX_TICK + 1];
    private final double[] upAsks = new double[MAX_TICK + 1];
    private final double[] upBidsConsumed = new double[MAX_TICK + 1];
    private final double[] upAsksConsumed = new double[MAX_TICK + 1];
    private final long[] upBidMask = new long[MASK_WORDS];
    private final long[] upAskMask = new long[MASK_WORDS];
    private final long[] upBidConsumedMask = new long[MASK_WORDS];
    private final long[] upAskConsumedMask = new long[MASK_WORDS];
    private int bestUpBidTick = -1;
    private int bestUpAskTick = MAX_TICK + 1;

    private final double[] downBids = new double[MAX_TICK + 1];
    private final double[] downAsks = new double[MAX_TICK + 1];
    private final double[] downBidsConsumed = new double[MAX_TICK + 1];
    private final double[] downAsksConsumed = new double[MAX_TICK + 1];
    private final long[] downBidMask = new long[MASK_WORDS];
    private final long[] downAskMask = new long[MASK_WORDS];
    private final long[] downBidConsumedMask = new long[MASK_WORDS];
    private final long[] downAskConsumedMask = new long[MASK_WORDS];
    private int bestDownBidTick = -1;
    private int bestDownAskTick = MAX_TICK + 1;

    private String upTokenId = "UP";
    private String downTokenId = "DOWN";
    private long lastUpdateTimeMs = 0L;
    private long lastDepthUpdateTimeMs = 0L;
    private long lastUpServerTimestampMs = -1L;
    private long lastDownServerTimestampMs = -1L;
    private long lastTradeServerTsMs = Long.MIN_VALUE;
    private long lastTradeReceiptTsMs = Long.MIN_VALUE;
    private long lastObservedOneWayLatencyMs = DEFAULT_INITIAL_ONE_WAY_LATENCY_MS;
    private long lastFrameServerLagMs = 0L;
    private long lastDepthServerLagMs = 0L;
    private int lastHintUpBidTick = -1;
    private int lastHintUpAskTick = MAX_TICK + 1;
    private int lastHintDownBidTick = -1;
    private int lastHintDownAskTick = MAX_TICK + 1;
    private long lastHintUpBidTimeMs = 0L;
    private long lastHintUpAskTimeMs = 0L;
    private long lastHintDownBidTimeMs = 0L;
    private long lastHintDownAskTimeMs = 0L;
    private long emptyBookAnomalyUpSinceMs = 0L;
    private long emptyBookAnomalyDownSinceMs = 0L;
    private long mutationVersion = 0L;
    private long nearBboBandVersion = 0L;

    /**
     * Clears all bids, asks, consumed liquidity memory, integrity trackers, and per-side server timestamp watermarks.
     */
    public void clear() {
        clearSideInternal(true, true);
        clearSideInternal(false, true);
        lastUpdateTimeMs = 0L;
        lastDepthUpdateTimeMs = 0L;
        lastUpServerTimestampMs = -1L;
        lastDownServerTimestampMs = -1L;
        lastTradeServerTsMs = Long.MIN_VALUE;
        lastTradeReceiptTsMs = Long.MIN_VALUE;
        lastObservedOneWayLatencyMs = DEFAULT_INITIAL_ONE_WAY_LATENCY_MS;
        lastFrameServerLagMs = 0L;
        lastDepthServerLagMs = 0L;
        lastHintUpBidTick = -1;
        lastHintUpAskTick = MAX_TICK + 1;
        lastHintDownBidTick = -1;
        lastHintDownAskTick = MAX_TICK + 1;
        lastHintUpBidTimeMs = 0L;
        lastHintUpAskTimeMs = 0L;
        lastHintDownBidTimeMs = 0L;
        lastHintDownAskTimeMs = 0L;
        emptyBookAnomalyUpSinceMs = 0L;
        emptyBookAnomalyDownSinceMs = 0L;
        invalidateBookVersions();
    }

    /**
     * Resets only strategy-consumed liquidity memory while keeping raw exchange book levels intact.
     */
    public void clearConsumedLiquidity() {
        clearMaskedArray(upBidsConsumed, upBidConsumedMask);
        clearMaskedArray(upAsksConsumed, upAskConsumedMask);
        clearMaskedArray(downBidsConsumed, downBidConsumedMask);
        clearMaskedArray(downAsksConsumed, downAskConsumedMask);
        bestUpBidTick = findNextBidFrom(MAX_TICK, upBids, upBidMask, upBidsConsumed);
        bestUpAskTick = findNextAskFrom(0, upAsks, upAskMask, upAsksConsumed);
        bestDownBidTick = findNextBidFrom(MAX_TICK, downBids, downBidMask, downBidsConsumed);
        bestDownAskTick = findNextAskFrom(0, downAsks, downAskMask, downAsksConsumed);
        invalidateBookVersions();
    }

    /**
     * Copies raw L2 exchange book levels, token identifiers, and watermark timestamps from {@code source}
     * while clearing any local consumed liquidity memory. Used when starting an isolated {@code PAPER}
     * instance mid-candle so its private book immediately mirrors the active {@code LIVE} exchange book.
     *
     * @param source pristine exchange order book for the same timeframe
     */
    public void copyRawExchangeBookFrom(PolymarketOrderBook source) {
        if (source == null || source == this) {
            return;
        }
        clearConsumedLiquidity();
        System.arraycopy(source.upBids, 0, this.upBids, 0, upBids.length);
        System.arraycopy(source.upAsks, 0, this.upAsks, 0, upAsks.length);
        System.arraycopy(source.upBidMask, 0, this.upBidMask, 0, upBidMask.length);
        System.arraycopy(source.upAskMask, 0, this.upAskMask, 0, upAskMask.length);
        System.arraycopy(source.downBids, 0, this.downBids, 0, downBids.length);
        System.arraycopy(source.downAsks, 0, this.downAsks, 0, downAsks.length);
        System.arraycopy(source.downBidMask, 0, this.downBidMask, 0, downBidMask.length);
        System.arraycopy(source.downAskMask, 0, this.downAskMask, 0, downAskMask.length);
        this.bestUpBidTick = source.bestUpBidTick;
        this.bestUpAskTick = source.bestUpAskTick;
        this.bestDownBidTick = source.bestDownBidTick;
        this.bestDownAskTick = source.bestDownAskTick;
        this.upTokenId = source.upTokenId;
        this.downTokenId = source.downTokenId;
        this.lastUpdateTimeMs = source.lastUpdateTimeMs;
        this.lastDepthUpdateTimeMs = source.lastDepthUpdateTimeMs;
        this.lastUpServerTimestampMs = source.lastUpServerTimestampMs;
        this.lastDownServerTimestampMs = source.lastDownServerTimestampMs;
        this.lastTradeServerTsMs = source.lastTradeServerTsMs;
        this.lastTradeReceiptTsMs = source.lastTradeReceiptTsMs;
        this.lastObservedOneWayLatencyMs = source.lastObservedOneWayLatencyMs;
        this.lastFrameServerLagMs = source.lastFrameServerLagMs;
        this.lastDepthServerLagMs = source.lastDepthServerLagMs;
        this.lastHintUpBidTick = source.lastHintUpBidTick;
        this.lastHintUpAskTick = source.lastHintUpAskTick;
        this.lastHintDownBidTick = source.lastHintDownBidTick;
        this.lastHintDownAskTick = source.lastHintDownAskTick;
        this.lastHintUpBidTimeMs = source.lastHintUpBidTimeMs;
        this.lastHintUpAskTimeMs = source.lastHintUpAskTimeMs;
        this.lastHintDownBidTimeMs = source.lastHintDownBidTimeMs;
        this.lastHintDownAskTimeMs = source.lastHintDownAskTimeMs;
        this.emptyBookAnomalyUpSinceMs = source.emptyBookAnomalyUpSinceMs;
        this.emptyBookAnomalyDownSinceMs = source.emptyBookAnomalyDownSinceMs;
        invalidateBookVersions();
    }

    /**
     * Configures the Polymarket CLOB token IDs for UP and DOWN outcomes for the active market.
     *
     * @param upTokenId   token ID for the UP ("Up" / YES) outcome
     * @param downTokenId token ID for the DOWN ("Down" / NO) outcome
     */
    public void setMarketTokenIds(String upTokenId, String downTokenId) {
        this.upTokenId = (upTokenId != null && !upTokenId.isBlank()) ? upTokenId : "UP";
        this.downTokenId = (downTokenId != null && !downTokenId.isBlank()) ? downTokenId : "DOWN";
    }

    /**
     * Returns the configured UP token identifier.
     *
     * @return UP token ID
     */
    public String getUpTokenId() {
        return upTokenId;
    }

    /**
     * Returns the configured DOWN token identifier.
     *
     * @return DOWN token ID
     */
    public String getDownTokenId() {
        return downTokenId;
    }

    /**
     * Determines whether a token identifier corresponds to the UP outcome.
     *
     * @param token token identifier or symbolic name
     * @return {@code true} if UP token, {@code false} if DOWN token
     */
    public boolean isUpToken(String token) {
        if (token == null || token.isBlank()) {
            return true;
        }
        if (token.equals(upTokenId)) {
            return true;
        }
        if (token.equals(downTokenId)) {
            return false;
        }
        return !token.toLowerCase(Locale.ROOT).contains("down");
    }

    /**
     * Enforces per-side monotonic server timestamps so delayed redundant WebSocket frames on one leg
     * cannot overwrite newer state on the same token side, while never dropping frames belonging to
     * the opposite binary token.
     *
     * @param isUp              {@code true} for UP token frame, {@code false} for DOWN token frame
     * @param serverTimestampMs exchange payload timestamp in epoch milliseconds ({@code <= 0} bypasses check)
     * @return {@code true} if the frame should be applied, {@code false} if stale for this token side
     */
    public boolean tryAcceptServerTimestamp(boolean isUp, long serverTimestampMs) {
        if (serverTimestampMs <= 0L) {
            return true;
        }
        if (isUp) {
            if (serverTimestampMs < lastUpServerTimestampMs) {
                return false;
            }
            lastUpServerTimestampMs = serverTimestampMs;
            return true;
        } else {
            if (serverTimestampMs < lastDownServerTimestampMs) {
                return false;
            }
            lastDownServerTimestampMs = serverTimestampMs;
            return true;
        }
    }

    /**
     * Returns the last accepted exchange server timestamp in epoch milliseconds for the specified token side,
     * or {@code -1} when no server-timestamped frame has been accepted yet.
     *
     * @param isUp {@code true} for UP token side, {@code false} for DOWN token side
     * @return last accepted exchange server timestamp in ms, or {@code -1}
     */
    public long getLastServerTimestampMs(boolean isUp) {
        return isUp ? lastUpServerTimestampMs : lastDownServerTimestampMs;
    }

    /**
     * Records exchange server and local receipt timestamps of a Polymarket CLOB {@code last_trade_price}
     * event (typed or historical untyped {@code event_code = 3}) so strategies can causally disambiguate
     * trade-driven queue advancement from pure maker-cancellation evacuation without heap allocations.
     *
     * @param serverTimestampMs  exchange matching timestamp in epoch milliseconds ({@code <= 0} if unavailable)
     * @param receiptTimestampMs local receipt timestamp in epoch milliseconds ({@code <= 0} if unavailable)
     */
    public void recordTradeTimestamp(long serverTimestampMs, long receiptTimestampMs) {
        if (serverTimestampMs > 0L && serverTimestampMs > this.lastTradeServerTsMs) {
            this.lastTradeServerTsMs = serverTimestampMs;
        }
        if (receiptTimestampMs > 0L && receiptTimestampMs > this.lastTradeReceiptTsMs) {
            this.lastTradeReceiptTsMs = receiptTimestampMs;
        }
    }

    /** Returns the latest recorded CLOB trade exchange server timestamp in ms, or {@link Long#MIN_VALUE} if none. */
    public long getLastTradeServerTimestampMs() {
        return lastTradeServerTsMs;
    }

    /** Returns the latest recorded CLOB trade local receipt timestamp in ms, or {@link Long#MIN_VALUE} if none. */
    public long getLastTradeReceiptTimestampMs() {
        return lastTradeReceiptTsMs;
    }

    /**
     * Returns the monotonic mutation counter incremented on every L2 level, snapshot, BBO hint, or fill mutation.
     *
     * @return monotonic book mutation version
     */
    public long getMutationVersion() {
        return mutationVersion;
    }

    /**
     * Returns the monotonic counter incremented in {@code O(1)} (zero bitset scan) whenever BBO shifts or
     * effective resting depth changes within the 1-cent ({@code 100}-tick) band around effective BBO on either side.
     *
     * @return monotonic near-BBO 1-cent band version
     */
    public long getNearBboBandVersion() {
        return nearBboBandVersion;
    }

    /**
     * Returns the timestamp of the most recent book mutation (including BBO hints) in epoch milliseconds UTC.
     *
     * @return last book update timestamp in ms
     */
    public long getLastUpdateTimeMs() {
        return lastUpdateTimeMs;
    }

    /**
     * Returns the timestamp of the most recent genuine L2 depth update ({@code price_change} delta or
     * non-empty {@code book} snapshot) in epoch milliseconds UTC, or {@code 0} if no L2 depth has been applied.
     * Pure {@code best_bid_ask} hints and empty {@code book} snapshots never advance this watermark.
     *
     * @return last real L2 depth update timestamp in ms
     */
    public long getLastDepthUpdateTimeMs() {
        return lastDepthUpdateTimeMs;
    }

    /**
     * Returns the most recent exchange-to-local lag ({@code receiptTs - serverTs}) recorded on any CLOB frame
     * (unbounded up to 24h so multi-minute zombie snapshots are never masked), in milliseconds.
     *
     * @return latest frame server lag in milliseconds ({@code >= 0})
     */
    public long getLastFrameServerLagMs() {
        return lastFrameServerLagMs;
    }

    /**
     * Returns the exchange-to-local lag ({@code receiptTs - serverTs}) observed on the most recent genuine L2
     * depth update ({@code price_change} delta or non-empty {@code book} snapshot), in milliseconds.
     *
     * @return latest L2 depth server lag in milliseconds ({@code >= 0})
     */
    public long getLastDepthServerLagMs() {
        return lastDepthServerLagMs;
    }

    /**
     * Returns the most recently observed one-way latency in milliseconds between the
     * Polymarket server timestamp and the local receipt timestamp ({@code >= 1 ms}).
     *
     * @return observed one-way latency in milliseconds
     */
    public long getLastObservedOneWayLatencyMs() {
        return lastObservedOneWayLatencyMs;
    }

    /**
     * Explicitly updates the observed one-way latency in milliseconds.
     *
     * @param oneWayLatencyMs observed one-way latency in milliseconds
     */
    public void setLastObservedOneWayLatencyMs(long oneWayLatencyMs) {
        this.lastObservedOneWayLatencyMs = Math.max(1L, oneWayLatencyMs);
    }

    /**
     * Updates observed one-way latency and unbounded frame server lag from local receipt timestamp
     * and exchange server payload timestamp.
     *
     * @param receiptTimestampMs local capture timestamp in milliseconds UTC
     * @param serverTimestampMs  exchange server timestamp in milliseconds UTC
     */
    public void updateObservedLatency(long receiptTimestampMs, long serverTimestampMs) {
        if (receiptTimestampMs > 0L && serverTimestampMs > 0L && receiptTimestampMs >= serverTimestampMs) {
            long diff = receiptTimestampMs - serverTimestampMs;
            if (diff <= MAX_TRACKED_SERVER_LAG_MS) {
                this.lastFrameServerLagMs = diff;
            }
            if (diff <= 60_000L) {
                this.lastObservedOneWayLatencyMs = Math.max(1L, diff);
            }
        } else if (receiptTimestampMs > 0L && serverTimestampMs > receiptTimestampMs) {
            this.lastFrameServerLagMs = 0L;
        }
    }

    /**
     * Returns whether both UP and DOWN token sides currently hold at least one direct (non-complementary)
     * resting bid or ask level.
     *
     * @return {@code true} if both UP and DOWN raw books are non-empty
     */
    public boolean hasDirectDepthOnBothSides() {
        return (bestUpBidTick >= 0 || bestUpAskTick <= MAX_TICK)
                && (bestDownBidTick >= 0 || bestDownAskTick <= MAX_TICK);
    }

    /**
     * Returns the latest exchange-reported {@code best_bid_ask} hint best bid for UP when fresh relative
     * to {@code nowMs} and at least as recent as the latest L2 depth update, or {@link Double#NaN} if absent/stale.
     *
     * @param nowMs        current evaluation timestamp in ms UTC ({@code <= 0} skips age check)
     * @param maxHintAgeMs maximum acceptable hint age in ms
     * @return hint best UP bid price or {@link Double#NaN}
     */
    public double getHintBestBidUp(long nowMs, long maxHintAgeMs) {
        int tick = getFreshHintTick(true, true, nowMs, maxHintAgeMs);
        return tick >= 0 ? (tick == 0 ? MIN_COMPLEMENT_PRICE : tick * TICK_INV) : Double.NaN;
    }

    /**
     * Returns the latest exchange-reported {@code best_bid_ask} hint best ask for UP when fresh relative
     * to {@code nowMs} and at least as recent as the latest L2 depth update, or {@link Double#NaN} if absent/stale.
     *
     * @param nowMs        current evaluation timestamp in ms UTC ({@code <= 0} skips age check)
     * @param maxHintAgeMs maximum acceptable hint age in ms
     * @return hint best UP ask price or {@link Double#NaN}
     */
    public double getHintBestAskUp(long nowMs, long maxHintAgeMs) {
        int tick = getFreshHintTick(true, false, nowMs, maxHintAgeMs);
        return tick <= MAX_TICK ? (tick == 0 ? MIN_COMPLEMENT_PRICE : tick * TICK_INV) : Double.NaN;
    }

    /**
     * Returns the latest exchange-reported {@code best_bid_ask} hint best bid for DOWN when fresh relative
     * to {@code nowMs} and at least as recent as the latest L2 depth update, or {@link Double#NaN} if absent/stale.
     *
     * @param nowMs        current evaluation timestamp in ms UTC ({@code <= 0} skips age check)
     * @param maxHintAgeMs maximum acceptable hint age in ms
     * @return hint best DOWN bid price or {@link Double#NaN}
     */
    public double getHintBestBidDown(long nowMs, long maxHintAgeMs) {
        int tick = getFreshHintTick(false, true, nowMs, maxHintAgeMs);
        return tick >= 0 ? (tick == 0 ? MIN_COMPLEMENT_PRICE : tick * TICK_INV) : Double.NaN;
    }

    /**
     * Returns the latest exchange-reported {@code best_bid_ask} hint best ask for DOWN when fresh relative
     * to {@code nowMs} and at least as recent as the latest L2 depth update, or {@link Double#NaN} if absent/stale.
     *
     * @param nowMs        current evaluation timestamp in ms UTC ({@code <= 0} skips age check)
     * @param maxHintAgeMs maximum acceptable hint age in ms
     * @return hint best DOWN ask price or {@link Double#NaN}
     */
    public double getHintBestAskDown(long nowMs, long maxHintAgeMs) {
        int tick = getFreshHintTick(false, false, nowMs, maxHintAgeMs);
        return tick <= MAX_TICK ? (tick == 0 ? MIN_COMPLEMENT_PRICE : tick * TICK_INV) : Double.NaN;
    }

    /**
     * Computes the maximum absolute tick divergence (in 1-bps ticks, where {@code 100 = $0.01}) between the
     * effective L2 orderbook BBO and fresh exchange {@code best_bid_ask} hints that are at least as recent
     * as {@link #getLastDepthUpdateTimeMs()}. Returns {@code 0} when no applicable hints exist.
     * <p>
     * Recognizes Polymarket's boundary empty-side wire sentinels ({@code best_bid = 0} for an empty bid side
     * and {@code best_ask = 1.0} / {@link #MAX_TICK} for an empty ask side) so a legitimately one-sided
     * near-resolved binary book matching the exchange sentinel reports {@code 0} divergence, while an empty
     * local side disagreeing with an interior tradeable hint still reports {@link #MAX_TICK}.
     *
     * @param nowMs        current evaluation timestamp in ms UTC ({@code <= 0} skips age check)
     * @param maxHintAgeMs maximum acceptable hint age in ms
     * @return maximum absolute tick divergence ({@code >= 0})
     */
    public int getMaxBookHintDivergenceTicks(long nowMs, long maxHintAgeMs) {
        int maxDiv = 0;
        if (lastHintUpBidTick >= 0 && isHintFieldAuthoritative(lastHintUpBidTimeMs, nowMs, maxHintAgeMs)) {
            maxDiv = Math.max(maxDiv, computeBidHintDivergence(getEffectiveBestBidTick(true), lastHintUpBidTick));
        }
        if (lastHintUpAskTick <= MAX_TICK && isHintFieldAuthoritative(lastHintUpAskTimeMs, nowMs, maxHintAgeMs)) {
            maxDiv = Math.max(maxDiv, computeAskHintDivergence(getEffectiveBestAskTick(true), lastHintUpAskTick));
        }
        if (lastHintDownBidTick >= 0 && isHintFieldAuthoritative(lastHintDownBidTimeMs, nowMs, maxHintAgeMs)) {
            maxDiv = Math.max(maxDiv, computeBidHintDivergence(getEffectiveBestBidTick(false), lastHintDownBidTick));
        }
        if (lastHintDownAskTick <= MAX_TICK && isHintFieldAuthoritative(lastHintDownAskTimeMs, nowMs, maxHintAgeMs)) {
            maxDiv = Math.max(maxDiv, computeAskHintDivergence(getEffectiveBestAskTick(false), lastHintDownAskTick));
        }
        return maxDiv;
    }

    private static int computeBidHintDivergence(int bookBidTick, int hintBidTick) {
        if (bookBidTick < 0) {
            return hintBidTick == 0 ? 0 : MAX_TICK;
        }
        return Math.abs(bookBidTick - hintBidTick);
    }

    private static int computeAskHintDivergence(int bookAskTick, int hintAskTick) {
        if (bookAskTick > MAX_TICK) {
            return hintAskTick == MAX_TICK ? 0 : MAX_TICK;
        }
        return Math.abs(bookAskTick - hintAskTick);
    }

    /**
     * Returns the earliest active unrecovered one-sided empty {@code book} snapshot anomaly timestamp in ms UTC
     * across both sides, or {@code 0} when no empty-book anomaly is currently active.
     *
     * @return earliest active empty-book anomaly start timestamp in ms UTC, or {@code 0}
     */
    public long getEarliestEmptyBookAnomalySinceMs() {
        if (emptyBookAnomalyUpSinceMs > 0L && emptyBookAnomalyDownSinceMs > 0L) {
            return Math.min(emptyBookAnomalyUpSinceMs, emptyBookAnomalyDownSinceMs);
        }
        return Math.max(emptyBookAnomalyUpSinceMs, emptyBookAnomalyDownSinceMs);
    }

    /**
     * Returns whether either token side has experienced an unrecovered one-sided empty {@code book} snapshot
     * anomaly persisting for at least {@code minPersistMs} without a subsequent non-empty snapshot or delta.
     *
     * @param nowMs        current evaluation timestamp in ms UTC
     * @param minPersistMs minimum persistence duration in ms ({@code 0} trips immediately on any active anomaly)
     * @return {@code true} if an unrecovered empty-book anomaly is active for at least {@code minPersistMs}
     */
    public boolean hasSustainedEmptyBookAnomaly(long nowMs, long minPersistMs) {
        long threshold = Math.max(0L, minPersistMs);
        if (emptyBookAnomalyUpSinceMs > 0L) {
            if (threshold == 0L || (nowMs > 0L && nowMs - emptyBookAnomalyUpSinceMs >= threshold)) {
                return true;
            }
        }
        if (emptyBookAnomalyDownSinceMs > 0L) {
            if (threshold == 0L || (nowMs > 0L && nowMs - emptyBookAnomalyDownSinceMs >= threshold)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns the latest timestamp of any fresh {@code best_bid_ask} hint received on either side.
     *
     * @return latest hint update timestamp in ms UTC, or {@code 0} if none
     */
    public long getLastHintUpdateTimeMs() {
        return Math.max(
                Math.max(lastHintUpBidTimeMs, lastHintUpAskTimeMs),
                Math.max(lastHintDownBidTimeMs, lastHintDownAskTimeMs));
    }

    /**
     * Zero-allocation canonical book-health check shared across {@code LIVE}, {@code PAPER}, {@code BACKTEST},
     * and latency probes. Detects frozen L2 depth masked by {@code best_bid_ask} hints, multi-minute zombie
     * {@code book} snapshots, severe WS delivery backlogs, book-vs-hint price divergence, and persistent
     * one-sided empty {@code book} snapshots.
     *
     * @param nowMs                  current evaluation timestamp in ms UTC
     * @param maxDepthAgeMs          maximum allowed age since {@link #getLastDepthUpdateTimeMs()} ({@code <= 0} disables)
     * @param maxServerLagMs         maximum allowed {@link #getLastDepthServerLagMs()} ({@code <= 0} disables)
     * @param maxHintDivergenceTicks maximum allowed 1-bps tick divergence vs fresh exchange hints ({@code <= 0} disables)
     * @param emptyBookPersistMs     persistence threshold in ms before a one-sided empty {@code book} anomaly trips health
     * @return {@code true} when the orderbook is complete, fresh, and consistent with exchange hints
     */
    public boolean isHealthyForTrading(
            long nowMs,
            long maxDepthAgeMs,
            long maxServerLagMs,
            int maxHintDivergenceTicks,
            long emptyBookPersistMs) {
        return hasValidTwoSidedQuote() && hasHealthyBookIntegrity(
                nowMs, maxDepthAgeMs, maxServerLagMs, maxHintDivergenceTicks, emptyBookPersistMs);
    }

    /**
     * Zero-allocation stream-integrity check for WebSocket self-healing watchdogs.
     * <p>
     * Unlike {@link #isHealthyForTrading}, permits legitimately one-sided near-resolved binary markets
     * (e.g. {@code UP bid = 0.99 / ask = empty}, {@code DOWN bid = empty / ask = 0.01}) as long as both
     * token books still hold mirrored direct depth ({@link #hasDirectDepthOnBothSides()}), fresh L2 updates
     * continue arriving within {@code maxDepthAgeMs} and {@code maxServerLagMs}, exchange hints agree with
     * the local book, and no sustained empty-book snapshot anomaly is active. Still flags any broken shard
     * that empties an entire token side, freezes depth, diverges from interior exchange hints, or sends
     * zombie server timestamps.
     *
     * @param nowMs                  current evaluation timestamp in ms UTC
     * @param maxDepthAgeMs          maximum allowed age since {@link #getLastDepthUpdateTimeMs()} ({@code <= 0} disables)
     * @param maxServerLagMs         maximum allowed {@link #getLastDepthServerLagMs()} ({@code <= 0} disables)
     * @param maxHintDivergenceTicks maximum allowed 1-bps tick divergence vs fresh exchange hints ({@code <= 0} disables)
     * @param emptyBookPersistMs     persistence threshold in ms before a one-sided empty {@code book} anomaly trips health
     * @return {@code true} when the underlying CLOB WebSocket feed is delivering consistent, fresh book state
     */
    public boolean isStreamIntegrityHealthy(
            long nowMs,
            long maxDepthAgeMs,
            long maxServerLagMs,
            int maxHintDivergenceTicks,
            long emptyBookPersistMs) {
        return hasDirectDepthOnBothSides() && hasHealthyBookIntegrity(
                nowMs, maxDepthAgeMs, maxServerLagMs, maxHintDivergenceTicks, emptyBookPersistMs);
    }

    private boolean hasHealthyBookIntegrity(
            long nowMs,
            long maxDepthAgeMs,
            long maxServerLagMs,
            int maxHintDivergenceTicks,
            long emptyBookPersistMs) {
        if (lastDepthUpdateTimeMs <= 0L) {
            if (lastUpdateTimeMs > 0L) {
                return false;
            }
        } else if (maxDepthAgeMs > 0L && nowMs > lastDepthUpdateTimeMs
                && (nowMs - lastDepthUpdateTimeMs) > maxDepthAgeMs) {
            return false;
        }
        if (maxServerLagMs > 0L && lastDepthServerLagMs > maxServerLagMs) {
            return false;
        }
        if (maxHintDivergenceTicks > 0
                && getMaxBookHintDivergenceTicks(nowMs, DEFAULT_HINT_FRESHNESS_WINDOW_MS) > maxHintDivergenceTicks) {
            return false;
        }
        return !hasSustainedEmptyBookAnomaly(nowMs, emptyBookPersistMs);
    }

    private boolean isHintFieldAuthoritative(long fieldHintTsMs, long nowMs, long maxHintAgeMs) {
        if (fieldHintTsMs <= 0L) {
            return false;
        }
        if (lastDepthUpdateTimeMs > 0L && fieldHintTsMs < lastDepthUpdateTimeMs) {
            return false;
        }
        return nowMs <= 0L || maxHintAgeMs <= 0L || (nowMs - fieldHintTsMs) <= maxHintAgeMs;
    }

    private int getFreshHintTick(boolean isUp, boolean isBid, long nowMs, long maxHintAgeMs) {
        if (isBid) {
            boolean explicitFresh = isHintFieldAuthoritative(
                    isUp ? lastHintUpBidTimeMs : lastHintDownBidTimeMs, nowMs, maxHintAgeMs);
            boolean oppAskFresh = isHintFieldAuthoritative(
                    isUp ? lastHintDownAskTimeMs : lastHintUpAskTimeMs, nowMs, maxHintAgeMs);
            int explicit = explicitFresh ? (isUp ? lastHintUpBidTick : lastHintDownBidTick) : -1;
            int oppAsk = oppAskFresh ? (isUp ? lastHintDownAskTick : lastHintUpAskTick) : (MAX_TICK + 1);
            int comp = oppAsk <= MAX_TICK ? (MAX_TICK - oppAsk) : -1;
            return Math.max(explicit, comp);
        } else {
            boolean explicitFresh = isHintFieldAuthoritative(
                    isUp ? lastHintUpAskTimeMs : lastHintDownAskTimeMs, nowMs, maxHintAgeMs);
            boolean oppBidFresh = isHintFieldAuthoritative(
                    isUp ? lastHintDownBidTimeMs : lastHintUpBidTimeMs, nowMs, maxHintAgeMs);
            int explicit = explicitFresh ? (isUp ? lastHintUpAskTick : lastHintDownAskTick) : (MAX_TICK + 1);
            int oppBid = oppBidFresh ? (isUp ? lastHintDownBidTick : lastHintUpBidTick) : -1;
            int comp = oppBid >= 0 ? (MAX_TICK - oppBid) : (MAX_TICK + 1);
            return Math.min(explicit, comp);
        }
    }

    /**
     * Converts a decimal contract price in {@code [0.0, 1.0]} to an integer 1-bps tick in {@code [0, 10_000]}.
     *
     * @param price decimal price
     * @return clamped 1-bps integer tick
     */
    public static int priceToTick(double price) {
        if (!Double.isFinite(price) || price <= 0.0) {
            return 0;
        }
        if (price >= 1.0) {
            return MAX_TICK;
        }
        return (int) Math.round(price * TICK_SCALE);
    }

    /**
     * Clears only the active raw levels on the specified token side prior to populating a new
     * {@code book} snapshot, preserving consumed liquidity memory for reconciliation in
     * {@link #finishBookSnapshot(boolean)}.
     *
     * @param isUp {@code true} for UP book, {@code false} for DOWN book
     */
    public void clearSideForSnapshot(boolean isUp) {
        mutationVersion++;
        nearBboBandVersion++;
        clearSideInternal(isUp, false);
    }

    /**
     * Populates a single raw bid or ask level during a {@code book} snapshot before calling
     * {@link #finishBookSnapshot(boolean)}.
     *
     * @param isUp  {@code true} for UP book, {@code false} for DOWN book
     * @param isBid {@code true} for bid level, {@code false} for ask level
     * @param tick  integer price tick in {@code [0, 10_000]}
     * @param size  share depth at this tick
     */
    public void setSnapshotLevel(boolean isUp, boolean isBid, int tick, double size) {
        if (tick < 0 || tick > MAX_TICK || !Double.isFinite(size)) {
            Log.errorf("Invalid order book level: tick=%d, size=%s", tick, size);
            return;
        }
        mutationVersion++;
        int w = tick >>> 6;
        long bitMask = 1L << (tick & 63);
        if (isUp) {
            if (isBid) {
                if (size > 0.0) {
                    upBids[tick] = size;
                    upBidMask[w] |= bitMask;
                } else {
                    upBids[tick] = 0.0;
                    upBidMask[w] &= ~bitMask;
                }
            } else {
                if (size > 0.0) {
                    upAsks[tick] = size;
                    upAskMask[w] |= bitMask;
                } else {
                    upAsks[tick] = 0.0;
                    upAskMask[w] &= ~bitMask;
                }
            }
        } else {
            if (isBid) {
                if (size > 0.0) {
                    downBids[tick] = size;
                    downBidMask[w] |= bitMask;
                } else {
                    downBids[tick] = 0.0;
                    downBidMask[w] &= ~bitMask;
                }
            } else {
                if (size > 0.0) {
                    downAsks[tick] = size;
                    downAskMask[w] |= bitMask;
                } else {
                    downAsks[tick] = 0.0;
                    downAskMask[w] &= ~bitMask;
                }
            }
        }
    }

    /**
     * Reconciles strategy-consumed liquidity memory against newly populated snapshot levels
     * and recomputes BBO pointers via {@code O(1)} bitset scans.
     *
     * @param isUp {@code true} for UP book, {@code false} for DOWN book
     */
    public void finishBookSnapshot(boolean isUp) {
        finishBookSnapshot(isUp, 0L);
    }

    /**
     * Handles an incoming empty {@code book} snapshot ({@code bids: [], asks: []}) received from the wire.
     * <p>
     * Because Polymarket binary markets mirror orders across UP and DOWN tokens, a one-sided empty snapshot
     * while the opposite side still holds resting depth indicates a buggy backend/edge node (observed thousands
     * of times 5 ms before the real snapshot on active markets) or a degraded shard. In that case, existing
     * resting depth on {@code isUp} is preserved (avoiding spurious book wipes) while latching an empty-book
     * anomaly timestamp without advancing {@link #getLastDepthUpdateTimeMs()}. When the opposite side is already
     * empty (e.g. post-expiry market close), {@code isUp} is cleared normally.
     *
     * @param isUp        {@code true} for UP book, {@code false} for DOWN book
     * @param timestampMs snapshot receipt timestamp in epoch milliseconds UTC
     */
    public void onEmptyBookSnapshot(boolean isUp, long timestampMs) {
        boolean oppositeHasDepth = isUp
                ? (bestDownBidTick >= 0 || bestDownAskTick <= MAX_TICK)
                : (bestUpBidTick >= 0 || bestUpAskTick <= MAX_TICK);
        if (!oppositeHasDepth) {
            clearSideForSnapshot(isUp);
            finishBookSnapshot(isUp, timestampMs);
            return;
        }
        long anomalyTs = timestampMs > 0L ? timestampMs : (lastUpdateTimeMs > 0L ? lastUpdateTimeMs : 1L);
        if (isUp) {
            if (emptyBookAnomalyUpSinceMs == 0L) {
                emptyBookAnomalyUpSinceMs = anomalyTs;
            }
        } else {
            if (emptyBookAnomalyDownSinceMs == 0L) {
                emptyBookAnomalyDownSinceMs = anomalyTs;
            }
        }
        if (timestampMs > 0L) {
            this.lastUpdateTimeMs = timestampMs;
        }
    }

    /**
     * Reconciles strategy-consumed liquidity memory against newly populated snapshot levels,
     * updates {@code lastUpdateTimeMs} (and {@code lastDepthUpdateTimeMs} when non-empty),
     * and recomputes BBO pointers via {@code O(1)} bitset scans.
     *
     * @param isUp        {@code true} for UP book, {@code false} for DOWN book
     * @param timestampMs snapshot receipt timestamp in epoch milliseconds UTC ({@code > 0} updates timestamps)
     */
    public void finishBookSnapshot(boolean isUp, long timestampMs) {
        mutationVersion++;
        nearBboBandVersion++;
        if (timestampMs > 0L) {
            this.lastUpdateTimeMs = timestampMs;
        }
        boolean sideHasDepth;
        if (isUp) {
            reconcileConsumed(upBids, upBidsConsumed, upBidConsumedMask);
            reconcileConsumed(upAsks, upAsksConsumed, upAskConsumedMask);
            bestUpBidTick = findNextBidFrom(MAX_TICK, upBids, upBidMask, upBidsConsumed);
            bestUpAskTick = findNextAskFrom(0, upAsks, upAskMask, upAsksConsumed);
            sideHasDepth = (bestUpBidTick >= 0 || bestUpAskTick <= MAX_TICK);
            if (sideHasDepth) {
                emptyBookAnomalyUpSinceMs = 0L;
            }
        } else {
            reconcileConsumed(downBids, downBidsConsumed, downBidConsumedMask);
            reconcileConsumed(downAsks, downAsksConsumed, downAskConsumedMask);
            bestDownBidTick = findNextBidFrom(MAX_TICK, downBids, downBidMask, downBidsConsumed);
            bestDownAskTick = findNextAskFrom(0, downAsks, downAskMask, downAsksConsumed);
            sideHasDepth = (bestDownBidTick >= 0 || bestDownAskTick <= MAX_TICK);
            if (sideHasDepth) {
                emptyBookAnomalyDownSinceMs = 0L;
            }
        }
        if (sideHasDepth) {
            if (timestampMs > 0L) {
                this.lastDepthUpdateTimeMs = timestampMs;
            }
            this.lastDepthServerLagMs = this.lastFrameServerLagMs;
        }
    }

    /**
     * Applies an incremental Level 2 tick delta update directly to the UP or DOWN token book.
     * <p>
     * If {@code size <= 0}, the level is removed and its consumed shares memory is reset to {@code 0}.
     * If {@code size < consumed}, consumed shares are clamped to {@code size} so subsequent maker
     * liquidity additions become available. Also prunes any opposite-side crossed raw levels when
     * a new positive level crosses old stale depth.
     *
     * @param isUp        {@code true} for UP token book, {@code false} for DOWN token book
     * @param isBid       {@code true} for BUY (bids), {@code false} for SELL (asks)
     * @param tick        integer price tick in {@code [0, 10_000]}
     * @param size        updated depth size ({@code 0.0} removes level)
     * @param timestampMs delta receipt timestamp in milliseconds UTC
     */
    public void applyTickDelta(boolean isUp, boolean isBid, int tick, double size, long timestampMs) {
        if (tick < 0 || tick > MAX_TICK || !Double.isFinite(size)) {
            Log.errorf("Invalid order book level: tick=%d, size=%s", tick, size);
            return;
        }
        mutationVersion++;
        if (timestampMs > 0L) {
            this.lastUpdateTimeMs = timestampMs;
            this.lastDepthUpdateTimeMs = timestampMs;
        }
        this.lastDepthServerLagMs = this.lastFrameServerLagMs;
        if (isUp) {
            this.emptyBookAnomalyUpSinceMs = 0L;
        } else {
            this.emptyBookAnomalyDownSinceMs = 0L;
        }
        double cleanSize = size > 0.0 ? size : 0.0;
        double prevEffDepth = getRestingDepthAtTick(isUp, isBid, tick);
        int prevEffBest = isBid ? getEffectiveBestBidTick(isUp) : getEffectiveBestAskTick(isUp);
        if (isUp) {
            if (isBid) {
                setBidLevel(upBids, upBidMask, upBidsConsumed, upBidConsumedMask, tick, cleanSize, true);
                if (cleanSize > 0.0 && bestUpAskTick <= tick) {
                    pruneRawAsksBelowTick(upAsks, upAskMask, upAsksConsumed, upAskConsumedMask, tick + 1, true);
                }
            } else {
                setAskLevel(upAsks, upAskMask, upAsksConsumed, upAskConsumedMask, tick, cleanSize, true);
                if (cleanSize > 0.0 && bestUpBidTick >= tick) {
                    pruneRawBidsAboveTick(upBids, upBidMask, upBidsConsumed, upBidConsumedMask, tick - 1, true);
                }
            }
        } else {
            if (isBid) {
                setBidLevel(downBids, downBidMask, downBidsConsumed, downBidConsumedMask, tick, cleanSize, false);
                if (cleanSize > 0.0 && bestDownAskTick <= tick) {
                    pruneRawAsksBelowTick(downAsks, downAskMask, downAsksConsumed, downAskConsumedMask, tick + 1, false);
                }
            } else {
                setAskLevel(downAsks, downAskMask, downAsksConsumed, downAskConsumedMask, tick, cleanSize, false);
                if (cleanSize > 0.0 && bestDownBidTick >= tick) {
                    pruneRawBidsAboveTick(downBids, downBidMask, downBidsConsumed, downBidConsumedMask, tick - 1, false);
                }
            }
        }
        int newEffBest = isBid ? getEffectiveBestBidTick(isUp) : getEffectiveBestAskTick(isUp);
        boolean bestMoved = (newEffBest != prevEffBest);
        boolean inBand = isBid
                ? ((newEffBest >= 0 && tick >= newEffBest - ONE_CENT_TICKS)
                        || (prevEffBest >= 0 && tick >= prevEffBest - ONE_CENT_TICKS))
                : ((newEffBest <= MAX_TICK && tick <= newEffBest + ONE_CENT_TICKS)
                        || (prevEffBest <= MAX_TICK && tick <= prevEffBest + ONE_CENT_TICKS));
        if (bestMoved || (inBand && Math.abs(getRestingDepthAtTick(isUp, isBid, tick) - prevEffDepth) > EPS)) {
            nearBboBandVersion++;
        }
    }

    /**
     * Applies top-of-book hint ticks ({@code best_bid} / {@code best_ask} carried on Polymarket
     * {@code price_change} or {@code best_bid_ask} events) strictly by pruning stale raw levels
     * that violate the exchange-reported BBO, <b>never fabricating synthetic share depth</b>.
     *
     * @param isUp        {@code true} for UP token book, {@code false} for DOWN token book
     * @param bestBidTick exchange-reported best bid tick in {@code [0, 10_000]}, or {@code -1} if absent
     * @param bestAskTick exchange-reported best ask tick in {@code [0, 10_000]}, or {@code -1} if absent
     * @param timestampMs event receipt timestamp in epoch milliseconds UTC
     */
    public void applyBboHint(boolean isUp, int bestBidTick, int bestAskTick, long timestampMs) {
        mutationVersion++;
        if (timestampMs > 0L) {
            this.lastUpdateTimeMs = timestampMs;
        }
        long hintTs = timestampMs > 0L ? timestampMs : (lastUpdateTimeMs > 0L ? lastUpdateTimeMs : 1L);
        if (isUp) {
            if (bestBidTick >= 0 && bestBidTick <= MAX_TICK) {
                lastHintUpBidTick = bestBidTick;
                lastHintUpBidTimeMs = hintTs;
                pruneRawBidsAboveTick(upBids, upBidMask, upBidsConsumed, upBidConsumedMask, bestBidTick, true);
                pruneRawAsksBelowTick(upAsks, upAskMask, upAsksConsumed, upAskConsumedMask, bestBidTick + 1, true);
            }
            if (bestAskTick >= 0 && bestAskTick <= MAX_TICK) {
                lastHintUpAskTick = bestAskTick;
                lastHintUpAskTimeMs = hintTs;
                pruneRawAsksBelowTick(upAsks, upAskMask, upAsksConsumed, upAskConsumedMask, bestAskTick, true);
                pruneRawBidsAboveTick(upBids, upBidMask, upBidsConsumed, upBidConsumedMask, bestAskTick - 1, true);
            }
        } else {
            if (bestBidTick >= 0 && bestBidTick <= MAX_TICK) {
                lastHintDownBidTick = bestBidTick;
                lastHintDownBidTimeMs = hintTs;
                pruneRawBidsAboveTick(downBids, downBidMask, downBidsConsumed, downBidConsumedMask, bestBidTick, false);
                pruneRawAsksBelowTick(downAsks, downAskMask, downAsksConsumed, downAskConsumedMask, bestBidTick + 1, false);
            }
            if (bestAskTick >= 0 && bestAskTick <= MAX_TICK) {
                lastHintDownAskTick = bestAskTick;
                lastHintDownAskTimeMs = hintTs;
                pruneRawAsksBelowTick(downAsks, downAskMask, downAsksConsumed, downAskConsumedMask, bestAskTick, false);
                pruneRawBidsAboveTick(downBids, downBidMask, downBidsConsumed, downBidConsumedMask, bestAskTick - 1, false);
            }
        }
    }

    /**
     * Returns effective best bid price for UP (YES) token incorporating symmetric binary complementarity
     * ({@code P_bid_up = 1 - P_ask_down}).
     *
     * @return best UP bid price, or {@link Double#NaN} when neither UP bids nor DOWN asks exist
     */
    public double getBestBidUp() {
        int bestTick = getEffectiveBestBidTick(true);
        if (bestTick < 0) {
            return Double.NaN;
        }
        return (bestTick == 0 && bestUpBidTick < 0) ? MIN_COMPLEMENT_PRICE : (bestTick * TICK_INV);
    }

    /**
     * Returns effective best ask price for UP (YES) token incorporating symmetric binary complementarity
     * ({@code P_ask_up = 1 - P_bid_down}).
     *
     * @return best UP ask price, or {@link Double#NaN} when neither UP asks nor DOWN bids exist
     */
    public double getBestAskUp() {
        int bestTick = getEffectiveBestAskTick(true);
        if (bestTick > MAX_TICK) {
            return Double.NaN;
        }
        return (bestTick == 0 && bestUpAskTick > MAX_TICK) ? MIN_COMPLEMENT_PRICE : (bestTick * TICK_INV);
    }

    /**
     * Returns effective best bid price for DOWN (NO) token incorporating symmetric binary complementarity
     * ({@code P_bid_down = 1 - P_ask_up}).
     *
     * @return best DOWN bid price, or {@link Double#NaN} when neither DOWN bids nor UP asks exist
     */
    public double getBestBidDown() {
        int bestTick = getEffectiveBestBidTick(false);
        if (bestTick < 0) {
            return Double.NaN;
        }
        return (bestTick == 0 && bestDownBidTick < 0) ? MIN_COMPLEMENT_PRICE : (bestTick * TICK_INV);
    }

    /**
     * Returns effective best ask price for DOWN (NO) token incorporating symmetric binary complementarity
     * ({@code P_ask_down = 1 - P_bid_up}).
     *
     * @return best DOWN ask price, or {@link Double#NaN} when neither DOWN asks nor UP bids exist
     */
    public double getBestAskDown() {
        int bestTick = getEffectiveBestAskTick(false);
        if (bestTick > MAX_TICK) {
            return Double.NaN;
        }
        return (bestTick == 0 && bestDownAskTick > MAX_TICK) ? MIN_COMPLEMENT_PRICE : (bestTick * TICK_INV);
    }

    /**
     * Returns the effective best bid tick in {@code [0, 10_000]} for the specified outcome token,
     * incorporating symmetric binary complementarity ({@code P_bid_up = 1 - P_ask_down}), or {@code -1} if empty.
     *
     * @param isUp {@code true} for UP token, {@code false} for DOWN token
     * @return effective best bid 1-bps tick, or {@code -1} if no bid liquidity exists
     */
    public int getEffectiveBestBidTick(boolean isUp) {
        int explicit = isUp ? bestUpBidTick : bestDownBidTick;
        int oppAsk = isUp ? bestDownAskTick : bestUpAskTick;
        int comp = oppAsk <= MAX_TICK ? (MAX_TICK - oppAsk) : -1;
        return Math.max(explicit, comp);
    }

    /**
     * Returns the effective best ask tick in {@code [0, 10_000]} for the specified outcome token,
     * incorporating symmetric binary complementarity ({@code P_ask_up = 1 - P_bid_down}), or {@code MAX_TICK + 1} if empty.
     *
     * @param isUp {@code true} for UP token, {@code false} for DOWN token
     * @return effective best ask 1-bps tick, or {@code MAX_TICK + 1} if no ask liquidity exists
     */
    public int getEffectiveBestAskTick(boolean isUp) {
        int explicit = isUp ? bestUpAskTick : bestDownAskTick;
        int oppBid = isUp ? bestDownBidTick : bestUpBidTick;
        int comp = oppBid >= 0 ? (MAX_TICK - oppBid) : (MAX_TICK + 1);
        return Math.min(explicit, comp);
    }

    /**
     * Returns the highest active canonical {@code UP} bid tick strictly below {@code exclusiveUpperTick}
     * across both explicit {@code UP} bids and complementary {@code DOWN} asks, or {@code -1} if none exists.
     *
     * @param exclusiveUpperTick exclusive upper tick bound on the canonical {@code UP} grid
     * @return next canonical {@code UP} bid tick below {@code exclusiveUpperTick}, or {@code -1}
     */
    public int getNextCanonicalUpBidTickBelow(int exclusiveUpperTick) {
        if (exclusiveUpperTick <= 0) {
            return -1;
        }
        int cur = Math.min(MAX_TICK, exclusiveUpperTick - 1);
        int tExp = findNextBidFrom(cur, upBids, upBidMask, upBidsConsumed);
        int ctComp = findNextAskFrom(MAX_TICK - cur, downAsks, downAskMask, downAsksConsumed);
        int tComp = ctComp <= MAX_TICK ? (MAX_TICK - ctComp) : -1;
        return Math.max(tExp, tComp);
    }

    /**
     * Returns the lowest active canonical {@code UP} ask tick strictly above {@code exclusiveLowerTick}
     * across both explicit {@code UP} asks and complementary {@code DOWN} bids, or {@code MAX_TICK + 1} if none exists.
     *
     * @param exclusiveLowerTick exclusive lower tick bound on the canonical {@code UP} grid
     * @return next canonical {@code UP} ask tick above {@code exclusiveLowerTick}, or {@code MAX_TICK + 1}
     */
    public int getNextCanonicalUpAskTickAbove(int exclusiveLowerTick) {
        if (exclusiveLowerTick >= MAX_TICK) {
            return MAX_TICK + 1;
        }
        int cur = Math.max(0, exclusiveLowerTick + 1);
        int tExp = findNextAskFrom(cur, upAsks, upAskMask, upAsksConsumed);
        int ctComp = findNextBidFrom(MAX_TICK - cur, downBids, downBidMask, downBidsConsumed);
        int tComp = ctComp >= 0 ? (MAX_TICK - ctComp) : (MAX_TICK + 1);
        return Math.min(tExp, tComp);
    }

    /**
     * Returns the effective resting share depth at {@code tick} on the specified side without double-counting
     * mirrored complementary levels ({@code P_up + P_down = 1.0}).
     *
     * @param isUp  {@code true} for UP token, {@code false} for DOWN token
     * @param isBid {@code true} for bid side, {@code false} for ask side
     * @param tick  1-bps price tick in {@code [0, 10_000]}
     * @return resting depth in shares ({@code >= 0.0})
     */
    public double getRestingDepthAtTick(boolean isUp, boolean isBid, int tick) {
        if (tick < 0 || tick > MAX_TICK) {
            return 0.0;
        }
        int compTick = MAX_TICK - tick;
        if (isUp) {
            if (isBid) {
                double explicit = Math.max(0.0, upBids[tick] - upBidsConsumed[tick]);
                double comp = Math.max(0.0, downAsks[compTick] - downAsksConsumed[compTick]);
                return Math.max(explicit, comp);
            } else {
                double explicit = Math.max(0.0, upAsks[tick] - upAsksConsumed[tick]);
                double comp = Math.max(0.0, downBids[compTick] - downBidsConsumed[compTick]);
                return Math.max(explicit, comp);
            }
        } else {
            if (isBid) {
                double explicit = Math.max(0.0, downBids[tick] - downBidsConsumed[tick]);
                double comp = Math.max(0.0, upAsks[compTick] - upAsksConsumed[compTick]);
                return Math.max(explicit, comp);
            } else {
                double explicit = Math.max(0.0, downAsks[tick] - downAsksConsumed[tick]);
                double comp = Math.max(0.0, upBids[compTick] - upBidsConsumed[compTick]);
                return Math.max(explicit, comp);
            }
        }
    }

    /**
     * Zero-allocation callback supplying acknowledged {@code LIVE} resting share quantity mapped
     * onto the canonical {@code UP} token orderbook frame. Used both in {@code LIVE} trading (to prevent
     * self-spoofing) and in concurrent {@code PAPER} instances running in the same JVM (to isolate
     * {@code PAPER} peer BBO, OBI, and simulated FIFO queues from our own {@code LIVE} resting orders).
     */
    @FunctionalInterface
    public interface OwnDepthLookup {
        /**
         * Returns the strategy's own resting shares at {@code upTick} on the {@code UP} bid or ask side.
         *
         * @param isUpBid {@code true} for {@code UP} bid (or mirrored {@code DOWN} ask), {@code false} for {@code UP} ask (or mirrored {@code DOWN} bid)
         * @param upTick  canonical {@code UP} 1-bps price tick in {@code [0, 10_000]}
         * @return own resting shares at {@code upTick} ({@code >= 0.0})
         */
        double getOwnRestingSharesOnUpBook(boolean isUpBid, int upTick);
    }

    /**
     * Computes the regularized, distance-decayed Level 2 peer orderbook imbalance in {@code (-1.0, +1.0)}
     * for the requested outcome token with zero heap allocations.
     * <p>
     * Scans active 64-bit tick bitmasks across both explicit and binary-complementary sides
     * ({@code P_up + P_down = 1.0}) within {@code windowTicks} of the peer best bid and peer best ask,
     * capturing {@code 1-bps}, {@code 10-bps}, and {@code 100-bps} sub-cent levels without double-counting
     * mirrored frames. Weights each level at tick distance {@code d >= 0} from peer BBO by the hyperbolic
     * kernel {@code 1 / (1 + d / decayTicks)} and regularizes the denominator by {@code priorShares}:
     * {@code (W_bid - W_ask) / (W_bid + W_ask + priorShares)}.
     *
     * @param isUp             {@code true} for {@code UP} perspective, {@code false} for {@code DOWN} perspective ({@code -OBI_UP})
     * @param windowTicks      lookback depth window in 1-bps ticks around peer BBO (e.g. {@code 300} = {@code $0.03})
     * @param decayTicks       hyperbolic half-weight distance scale in 1-bps ticks (e.g. {@code 100.0} = {@code $0.01})
     * @param priorShares      positive share prior regularizing thin/empty books (e.g. {@code 25.0})
     * @param ownUpDepthLookup optional live own-order depth subtractor (pass {@code null} in {@code PAPER}/{@code BACKTEST})
     * @return distance-decayed peer L2 orderbook imbalance in {@code (-1.0, +1.0)}, or {@code 0.0} when empty
     */
    public double computeDecayedBookImbalance(
            boolean isUp,
            int windowTicks,
            double decayTicks,
            double priorShares,
            OwnDepthLookup ownUpDepthLookup) {
        if (windowTicks < 0 || !Double.isFinite(decayTicks) || decayTicks <= 0.0
                || !Double.isFinite(priorShares) || priorShares <= 0.0) {
            return 0.0;
        }
        double invDecayTicks = 1.0 / decayTicks;

        int peerBestUpBid = findPeerBestUpBidTick(ownUpDepthLookup);

        double weightedUpBid = 0.0;
        if (peerBestUpBid >= 0) {
            int minBidTick = Math.max(0, peerBestUpBid - windowTicks);
            int curBid = peerBestUpBid;
            while (curBid >= minBidTick) {
                int tExp = findNextBidFrom(curBid, upBids, upBidMask, upBidsConsumed);
                int ctComp = findNextAskFrom(MAX_TICK - curBid, downAsks, downAskMask, downAsksConsumed);
                int tComp = ctComp <= MAX_TICK ? (MAX_TICK - ctComp) : -1;
                int t = Math.max(tExp, tComp);
                if (t < minBidTick) {
                    break;
                }
                double peerSh = getPeerUpDepthAtTick(true, t, ownUpDepthLookup);
                if (peerSh > EPS) {
                    double dist = peerBestUpBid - t;
                    weightedUpBid += peerSh / (1.0 + dist * invDecayTicks);
                }
                curBid = t - 1;
            }
        }

        int peerBestUpAsk = findPeerBestUpAskTick(ownUpDepthLookup);

        double weightedUpAsk = 0.0;
        if (peerBestUpAsk <= MAX_TICK) {
            int maxAskTick = Math.min(MAX_TICK, peerBestUpAsk + windowTicks);
            int curAsk = peerBestUpAsk;
            while (curAsk <= maxAskTick) {
                int tExp = findNextAskFrom(curAsk, upAsks, upAskMask, upAsksConsumed);
                int ctComp = findNextBidFrom(MAX_TICK - curAsk, downBids, downBidMask, downBidsConsumed);
                int tComp = ctComp >= 0 ? (MAX_TICK - ctComp) : (MAX_TICK + 1);
                int t = Math.min(tExp, tComp);
                if (t > maxAskTick) {
                    break;
                }
                double peerSh = getPeerUpDepthAtTick(false, t, ownUpDepthLookup);
                if (peerSh > EPS) {
                    double dist = t - peerBestUpAsk;
                    weightedUpAsk += peerSh / (1.0 + dist * invDecayTicks);
                }
                curAsk = t + 1;
            }
        }

        if (weightedUpBid <= EPS && weightedUpAsk <= EPS) {
            return 0.0;
        }
        double obiUp = (weightedUpBid - weightedUpAsk) / (weightedUpBid + weightedUpAsk + priorShares);
        return isUp ? obiUp : -obiUp;
    }

    /**
     * Resolves the highest peer-only resting bid price in {@code [0.0, 1.0)} for {@code UP} or {@code DOWN}
     * with zero heap allocations, scanning active 64-bit tick bitmasks across explicit and binary-complement
     * levels while subtracting the strategy's own {@code LIVE} resting shares via {@code ownUpDepthLookup}.
     *
     * @param isUp             {@code true} for {@code UP} bid, {@code false} for {@code DOWN} bid
     * @param ownUpDepthLookup optional live own-order depth subtractor ({@code null} in {@code PAPER}/{@code BACKTEST})
     * @return highest peer resting bid price in {@code (0.0, 1.0)}, or {@code 0.0} when no peer bid exists
     */
    public double getPeerBestBid(boolean isUp, OwnDepthLookup ownUpDepthLookup) {
        if (ownUpDepthLookup == null) {
            double bid = isUp ? getBestBidUp() : getBestBidDown();
            return Double.isFinite(bid) && bid > 0.0 ? bid : 0.0;
        }
        if (isUp) {
            int t = findPeerBestUpBidTick(ownUpDepthLookup);
            if (t < 0) {
                return 0.0;
            }
            return (t == 0 && upBids[0] <= upBidsConsumed[0] + EPS) ? MIN_COMPLEMENT_PRICE : (t * TICK_INV);
        }
        int u = findPeerBestUpAskTick(ownUpDepthLookup);
        if (u > MAX_TICK) {
            return 0.0;
        }
        int d = MAX_TICK - u;
        return (d == 0 && downBids[0] <= downBidsConsumed[0] + EPS) ? MIN_COMPLEMENT_PRICE : (d * TICK_INV);
    }

    /**
     * Returns the highest peer-only resting bid 1-bps tick in {@code [0, 10_000]} (or {@code -1} when absent)
     * after subtracting resting shares supplied by {@code ownUpDepthLookup}.
     *
     * @param isUp             {@code true} for {@code UP} bid, {@code false} for {@code DOWN} bid
     * @param ownUpDepthLookup optional own/external {@code LIVE} resting depth subtractor
     * @return peer-only best bid tick in {@code [0, 10_000]}, or {@code -1}
     */
    public int getPeerBestBidTick(boolean isUp, OwnDepthLookup ownUpDepthLookup) {
        if (ownUpDepthLookup == null) {
            return getEffectiveBestBidTick(isUp);
        }
        if (isUp) {
            return findPeerBestUpBidTick(ownUpDepthLookup);
        }
        int upAsk = findPeerBestUpAskTick(ownUpDepthLookup);
        return upAsk <= MAX_TICK ? (MAX_TICK - upAsk) : -1;
    }

    /**
     * Returns the lowest peer-only resting ask 1-bps tick in {@code [0, 10_000]} (or {@code MAX_TICK + 1} when absent)
     * after subtracting resting shares supplied by {@code ownUpDepthLookup}.
     *
     * @param isUp             {@code true} for {@code UP} ask, {@code false} for {@code DOWN} ask
     * @param ownUpDepthLookup optional own/external {@code LIVE} resting depth subtractor
     * @return peer-only best ask tick in {@code [0, 10_000]}, or {@code MAX_TICK + 1}
     */
    public int getPeerBestAskTick(boolean isUp, OwnDepthLookup ownUpDepthLookup) {
        if (ownUpDepthLookup == null) {
            return getEffectiveBestAskTick(isUp);
        }
        if (isUp) {
            return findPeerBestUpAskTick(ownUpDepthLookup);
        }
        int upBid = findPeerBestUpBidTick(ownUpDepthLookup);
        return upBid >= 0 ? (MAX_TICK - upBid) : (MAX_TICK + 1);
    }

    private int findPeerBestUpBidTick(OwnDepthLookup ownUpDepthLookup) {
        int curBid = MAX_TICK;
        while (curBid >= 0) {
            int tExp = findNextBidFrom(curBid, upBids, upBidMask, upBidsConsumed);
            int ctComp = findNextAskFrom(MAX_TICK - curBid, downAsks, downAskMask, downAsksConsumed);
            int tComp = ctComp <= MAX_TICK ? (MAX_TICK - ctComp) : -1;
            int t = Math.max(tExp, tComp);
            if (t < 0) {
                return -1;
            }
            if (getPeerUpDepthAtTick(true, t, ownUpDepthLookup) > EPS) {
                return t;
            }
            curBid = t - 1;
        }
        return -1;
    }

    private int findPeerBestUpAskTick(OwnDepthLookup ownUpDepthLookup) {
        int curAsk = 0;
        while (curAsk <= MAX_TICK) {
            int tExp = findNextAskFrom(curAsk, upAsks, upAskMask, upAsksConsumed);
            int ctComp = findNextBidFrom(MAX_TICK - curAsk, downBids, downBidMask, downBidsConsumed);
            int tComp = ctComp >= 0 ? (MAX_TICK - ctComp) : (MAX_TICK + 1);
            int t = Math.min(tExp, tComp);
            if (t > MAX_TICK) {
                return MAX_TICK + 1;
            }
            if (getPeerUpDepthAtTick(false, t, ownUpDepthLookup) > EPS) {
                return t;
            }
            curAsk = t + 1;
        }
        return MAX_TICK + 1;
    }

    private double getPeerUpDepthAtTick(boolean isUpBid, int upTick, OwnDepthLookup ownUpDepthLookup) {
        double raw = getRestingDepthAtTick(true, isUpBid, upTick);
        if (raw <= EPS || ownUpDepthLookup == null) {
            return raw;
        }
        double own = ownUpDepthLookup.getOwnRestingSharesOnUpBook(isUpBid, upTick);
        return own > 0.0 ? Math.max(0.0, raw - own) : raw;
    }

    /**
     * Calculates cumulative effective liquidity depth within 1 cent of best ask for UP on demand
     * (falling back symmetrically to DOWN bids when explicit UP asks are empty).
     * Intended for cold-path telemetry/UI snapshots rather than per-frame hot-path polling.
     *
     * @return 1-cent effective ask depth for UP in shares
     */
    public double getDepth1cUp() {
        int effUpAsk = getEffectiveBestAskTick(true);
        if (effUpAsk > MAX_TICK) {
            return 0.0;
        }
        int depthLimitTick = Math.min(MAX_TICK, effUpAsk + ONE_CENT_TICKS);
        return sumCanonicalUpAskDepth(effUpAsk, depthLimitTick, null);
    }

    /**
     * Calculates cumulative effective liquidity depth within 1 cent of best ask for DOWN on demand
     * (falling back symmetrically to UP bids when explicit DOWN asks are empty).
     * Intended for cold-path telemetry/UI snapshots rather than per-frame hot-path polling.
     *
     * @return 1-cent effective ask depth for DOWN in shares
     */
    public double getDepth1cDown() {
        int effDownAsk = getEffectiveBestAskTick(false);
        if (effDownAsk > MAX_TICK) {
            return 0.0;
        }
        int depthLimitTick = Math.min(MAX_TICK, effDownAsk + ONE_CENT_TICKS);
        int startUpBid = MAX_TICK - effDownAsk;
        int minUpBid = MAX_TICK - depthLimitTick;
        return sumCanonicalUpBidDepth(startUpBid, minUpBid, null);
    }

    /**
     * Checks whether both UP and DOWN sides currently have finite, strictly positive bid and ask prices,
     * allowing safe construction of an {@link OrderBookQuote}.
     *
     * @return {@code true} if a complete two-sided quote can be emitted
     */
    public boolean hasValidTwoSidedQuote() {
        double askUp = getBestAskUp();
        double bidUp = getBestBidUp();
        double askDown = getBestAskDown();
        double bidDown = getBestBidDown();
        return Double.isFinite(askUp) && askUp > 0.0
                && Double.isFinite(bidUp) && bidUp > 0.0
                && Double.isFinite(askDown) && askDown > 0.0
                && Double.isFinite(bidDown) && bidDown > 0.0;
    }

    /**
     * Converts current top-of-book state into a unified {@link OrderBookQuote} snapshot with zero bitset scans,
     * or returns {@code null} if {@link #hasValidTwoSidedQuote()} is {@code false}.
     *
     * @param timestampMs current clock timestamp in milliseconds UTC
     * @return constructed {@link OrderBookQuote}, or {@code null} when incomplete
     */
    public OrderBookQuote toOrderBookQuoteOrNull(long timestampMs) {
        double bAskUp = getBestAskUp();
        double bBidUp = getBestBidUp();
        double bAskDown = getBestAskDown();
        double bBidDown = getBestBidDown();
        if (!Double.isFinite(bAskUp) || bAskUp <= 0.0
                || !Double.isFinite(bBidUp) || bBidUp <= 0.0
                || !Double.isFinite(bAskDown) || bAskDown <= 0.0
                || !Double.isFinite(bBidDown) || bBidDown <= 0.0) {
            return null;
        }
        return new OrderBookQuote(
                bAskUp,
                bBidUp,
                bAskDown,
                bBidDown,
                timestampMs > 0L ? timestampMs : lastUpdateTimeMs
        );
    }

    /**
     * Zero-allocation query returning the total effective share quantity fillable for a marketable
     * {@code BUY} order at or below {@code limitPrice}, unifying explicit and complementary book legs
     * and optionally subtracting acknowledged {@code LIVE} resting depth via {@code ownUpDepthLookup}.
     *
     * @param isUpToken        {@code true} for UP contract, {@code false} for DOWN contract
     * @param limitPrice       maximum acceptable execution price in {@code (0.0, 1.0]}
     * @param ownUpDepthLookup optional own/LIVE resting depth subtractor, or {@code null}
     * @return fillable share quantity ({@code >= 0.0})
     */
    public double estimateBuyFillableShares(boolean isUpToken, double limitPrice, OwnDepthLookup ownUpDepthLookup) {
        if (!Double.isFinite(limitPrice) || limitPrice <= 0.0) {
            return 0.0;
        }
        int limitTick = priceToTick(limitPrice);
        if (isUpToken) {
            int startTick = getEffectiveBestAskTick(true);
            return sumCanonicalUpAskDepth(startTick, Math.min(MAX_TICK, limitTick), ownUpDepthLookup);
        } else {
            int startTick = getEffectiveBestBidTick(true);
            return sumCanonicalUpBidDepth(startTick, Math.max(0, MAX_TICK - limitTick), ownUpDepthLookup);
        }
    }

    /**
     * Zero-allocation query returning the total effective share quantity fillable for a marketable
     * {@code SELL} order at or above {@code limitPrice}, unifying explicit and complementary book legs
     * and optionally subtracting acknowledged {@code LIVE} resting depth via {@code ownUpDepthLookup}.
     *
     * @param isUpToken        {@code true} for UP contract, {@code false} for DOWN contract
     * @param limitPrice       minimum acceptable execution price in {@code (0.0, 1.0]}
     * @param ownUpDepthLookup optional own/LIVE resting depth subtractor, or {@code null}
     * @return fillable share quantity ({@code >= 0.0})
     */
    public double estimateSellFillableShares(boolean isUpToken, double limitPrice, OwnDepthLookup ownUpDepthLookup) {
        if (!Double.isFinite(limitPrice) || limitPrice <= 0.0) {
            return 0.0;
        }
        int limitTick = priceToTick(limitPrice);
        if (isUpToken) {
            int startTick = getEffectiveBestBidTick(true);
            return sumCanonicalUpBidDepth(startTick, Math.max(0, limitTick), ownUpDepthLookup);
        } else {
            int startTick = getEffectiveBestAskTick(true);
            return sumCanonicalUpAskDepth(startTick, Math.min(MAX_TICK, MAX_TICK - limitTick), ownUpDepthLookup);
        }
    }

    /**
     * Zero-allocation query returning the volume-weighted average fill price (VWAP) for a marketable
     * {@code BUY} order of {@code requestedShares} capped at {@code limitPrice}, unifying explicit and
     * complementary book legs and optionally subtracting acknowledged {@code LIVE} resting depth via
     * {@code ownUpDepthLookup}, or {@link Double#NaN} if zero shares are available.
     *
     * @param isUpToken        {@code true} for UP contract, {@code false} for DOWN contract
     * @param requestedShares  desired share quantity
     * @param limitPrice       maximum acceptable execution price in {@code (0.0, 1.0]}
     * @param ownUpDepthLookup optional own/LIVE resting depth subtractor, or {@code null}
     * @return estimated VWAP fill price, or {@link Double#NaN} if unfillable
     */
    public double estimateBuyFillVwap(
            boolean isUpToken,
            double requestedShares,
            double limitPrice,
            OwnDepthLookup ownUpDepthLookup) {
        if (!Double.isFinite(requestedShares) || requestedShares <= 0.0
                || !Double.isFinite(limitPrice) || limitPrice <= 0.0) {
            return Double.NaN;
        }
        int limitTick = priceToTick(limitPrice);
        if (isUpToken) {
            return computeCanonicalUpAskVwap(Math.min(MAX_TICK, limitTick), requestedShares, false, ownUpDepthLookup);
        } else {
            return computeCanonicalUpBidVwap(Math.max(0, MAX_TICK - limitTick), requestedShares, true, ownUpDepthLookup);
        }
    }

    /**
     * Zero-allocation strict cross-through counterparty liquidity consumption for a resting passive maker order
     * expressed on the canonical {@code UP} tick grid ({@code UP_BID} sweeps opposite {@code UP_ASK} strictly
     * below {@code makerCanonicalUpTick}; {@code UP_ASK} sweeps opposite {@code UP_BID} strictly above
     * {@code makerCanonicalUpTick}), skipping any concurrent {@code LIVE} resting shares supplied by
     * {@code ownUpDepthLookup} and marking every consumed peer share on both explicit and complementary legs.
     *
     * @param makerIsUpBid         {@code true} if the resting maker order sits on canonical {@code UP_BID}
     * @param makerCanonicalUpTick maker limit tick on the canonical {@code UP} grid in {@code [0, 10_000]}
     * @param maxShares            maximum remaining shares the resting maker order can absorb
     * @param ownUpDepthLookup     optional own/LIVE resting depth subtractor, or {@code null}
     * @return actual peer share quantity consumed from strictly crossed opposite-side book levels ({@code >= 0.0})
     */
    public double consumeMakerCrossedLiquidity(
            boolean makerIsUpBid,
            int makerCanonicalUpTick,
            double maxShares,
            OwnDepthLookup ownUpDepthLookup) {
        if (!Double.isFinite(maxShares) || maxShares <= EPS) {
            return 0.0;
        }
        double remaining = maxShares;
        double consumedTotal = 0.0;
        if (makerIsUpBid) {
            int maxAskTick = makerCanonicalUpTick - 1;
            if (maxAskTick < 0) {
                return 0.0;
            }
            int cur = Math.max(0, getEffectiveBestAskTick(true));
            while (cur <= maxAskTick && remaining > EPS) {
                int tExp = findNextAskFrom(cur, upAsks, upAskMask, upAsksConsumed);
                int ctComp = findNextBidFrom(MAX_TICK - cur, downBids, downBidMask, downBidsConsumed);
                int tComp = ctComp >= 0 ? (MAX_TICK - ctComp) : (MAX_TICK + 1);
                int t = Math.min(tExp, tComp);
                if (t > maxAskTick) {
                    break;
                }
                double available = getEffectiveCanonicalDepth(false, t, ownUpDepthLookup);
                if (available > EPS) {
                    double take = Math.min(remaining, available);
                    consumeCanonicalUpTick(false, t, take);
                    consumedTotal += take;
                    remaining -= take;
                }
                cur = t + 1;
            }
            if (consumedTotal > 0.0) {
                advanceBestUpAsk();
                advanceBestDownBid();
                invalidateBookVersions();
            }
        } else {
            int minBidTick = makerCanonicalUpTick + 1;
            if (minBidTick > MAX_TICK) {
                return 0.0;
            }
            int cur = Math.min(MAX_TICK, getEffectiveBestBidTick(true));
            while (cur >= minBidTick && remaining > EPS) {
                int tExp = findNextBidFrom(cur, upBids, upBidMask, upBidsConsumed);
                int ctComp = findNextAskFrom(MAX_TICK - cur, downAsks, downAskMask, downAsksConsumed);
                int tComp = ctComp <= MAX_TICK ? (MAX_TICK - ctComp) : -1;
                int t = Math.max(tExp, tComp);
                if (t < minBidTick) {
                    break;
                }
                double available = getEffectiveCanonicalDepth(true, t, ownUpDepthLookup);
                if (available > EPS) {
                    double take = Math.min(remaining, available);
                    consumeCanonicalUpTick(true, t, take);
                    consumedTotal += take;
                    remaining -= take;
                }
                cur = t - 1;
            }
            if (consumedTotal > 0.0) {
                advanceBestUpBid();
                advanceBestDownAsk();
                invalidateBookVersions();
            }
        }
        return consumedTotal;
    }

    /**
     * Executes an order against current effective peer book depth and depletes available liquidity at
     * every swept price level (including complementary UP/DOWN mirror levels), skipping any concurrent
     * {@code LIVE} resting shares supplied by {@code ownUpDepthLookup}.
     *
     * @param isUpToken        {@code true} for UP contract, {@code false} for DOWN contract
     * @param isBuy            {@code true} for BUY (taker buying), {@code false} for SELL (taker selling)
     * @param requestedShares  desired volume
     * @param limitPrice       maximum price for BUY or minimum price for SELL
     * @param ownUpDepthLookup optional own/LIVE resting depth subtractor, or {@code null}
     * @return execution details including average price and executed shares
     */
    public FillResult executeFill(
            boolean isUpToken,
            boolean isBuy,
            double requestedShares,
            double limitPrice,
            OwnDepthLookup ownUpDepthLookup) {
        if (!Double.isFinite(requestedShares) || requestedShares <= 0.0
                || !Double.isFinite(limitPrice) || limitPrice <= 0.0) {
            return new FillResult(0.0, 0.0);
        }

        double remainingShares = requestedShares;
        double cost = 0.0;
        double executedShares = 0.0;
        int limitTick = priceToTick(limitPrice);
        boolean sweepUpAsk = (isUpToken == isBuy);
        boolean priceAsDown = !isUpToken;

        if (sweepUpAsk) {
            int maxUpTick = isUpToken ? Math.min(MAX_TICK, limitTick) : Math.min(MAX_TICK, MAX_TICK - limitTick);
            int cur = Math.max(0, getEffectiveBestAskTick(true));
            while (cur <= maxUpTick && remainingShares > EPS) {
                int tExp = findNextAskFrom(cur, upAsks, upAskMask, upAsksConsumed);
                int ctComp = findNextBidFrom(MAX_TICK - cur, downBids, downBidMask, downBidsConsumed);
                int tComp = ctComp >= 0 ? (MAX_TICK - ctComp) : (MAX_TICK + 1);
                int t = Math.min(tExp, tComp);
                if (t > maxUpTick) {
                    break;
                }
                double available = getEffectiveCanonicalDepth(false, t, ownUpDepthLookup);
                if (available > EPS) {
                    double price = priceAsDown
                            ? Math.max(MIN_COMPLEMENT_PRICE, (MAX_TICK - t) * TICK_INV)
                            : (t * TICK_INV);
                    double take = Math.min(remainingShares, available);
                    cost += take * price;
                    executedShares += take;
                    remainingShares -= take;
                    consumeCanonicalUpTick(false, t, take);
                }
                cur = t + 1;
            }
            if (executedShares > 0.0) {
                advanceBestUpAsk();
                advanceBestDownBid();
                invalidateBookVersions();
            }
        } else {
            int minUpTick = isUpToken ? Math.max(0, limitTick) : Math.max(0, MAX_TICK - limitTick);
            int cur = Math.min(MAX_TICK, getEffectiveBestBidTick(true));
            while (cur >= minUpTick && remainingShares > EPS) {
                int tExp = findNextBidFrom(cur, upBids, upBidMask, upBidsConsumed);
                int ctComp = findNextAskFrom(MAX_TICK - cur, downAsks, downAskMask, downAsksConsumed);
                int tComp = ctComp <= MAX_TICK ? (MAX_TICK - ctComp) : -1;
                int t = Math.max(tExp, tComp);
                if (t < minUpTick) {
                    break;
                }
                double available = getEffectiveCanonicalDepth(true, t, ownUpDepthLookup);
                if (available > EPS) {
                    double price = priceAsDown
                            ? Math.max(MIN_COMPLEMENT_PRICE, (MAX_TICK - t) * TICK_INV)
                            : (t * TICK_INV);
                    double take = Math.min(remainingShares, available);
                    cost += take * price;
                    executedShares += take;
                    remainingShares -= take;
                    consumeCanonicalUpTick(true, t, take);
                }
                cur = t - 1;
            }
            if (executedShares > 0.0) {
                advanceBestUpBid();
                advanceBestDownAsk();
                invalidateBookVersions();
            }
        }

        double avgPrice = executedShares > 0.0 ? (cost / executedShares) : 0.0;
        return new FillResult(avgPrice, executedShares);
    }

    private double getEffectiveCanonicalDepth(boolean isUpBid, int upTick, OwnDepthLookup ownUpDepthLookup) {
        double raw = getRestingDepthAtTick(true, isUpBid, upTick);
        if (ownUpDepthLookup != null && raw > EPS) {
            return Math.max(0.0, raw - ownUpDepthLookup.getOwnRestingSharesOnUpBook(isUpBid, upTick));
        }
        return raw;
    }

    private void consumeCanonicalUpTick(boolean isUpBid, int upTick, double take) {
        int compTick = MAX_TICK - upTick;
        if (isUpBid) {
            if (upBids[upTick] > upBidsConsumed[upTick] + EPS) {
                upBidsConsumed[upTick] = Math.min(upBids[upTick], upBidsConsumed[upTick] + take);
                upBidConsumedMask[upTick >>> 6] |= (1L << (upTick & 63));
            }
            if (downAsks[compTick] > downAsksConsumed[compTick] + EPS) {
                downAsksConsumed[compTick] = Math.min(downAsks[compTick], downAsksConsumed[compTick] + take);
                downAskConsumedMask[compTick >>> 6] |= (1L << (compTick & 63));
            }
        } else {
            if (upAsks[upTick] > upAsksConsumed[upTick] + EPS) {
                upAsksConsumed[upTick] = Math.min(upAsks[upTick], upAsksConsumed[upTick] + take);
                upAskConsumedMask[upTick >>> 6] |= (1L << (upTick & 63));
            }
            if (downBids[compTick] > downBidsConsumed[compTick] + EPS) {
                downBidsConsumed[compTick] = Math.min(downBids[compTick], downBidsConsumed[compTick] + take);
                downBidConsumedMask[compTick >>> 6] |= (1L << (compTick & 63));
            }
        }
    }

    private double sumCanonicalUpAskDepth(int startTick, int maxTick, OwnDepthLookup ownUpDepthLookup) {
        if (startTick > maxTick || startTick > MAX_TICK) {
            return 0.0;
        }
        double sum = 0.0;
        int cur = Math.max(0, startTick);
        while (cur <= maxTick) {
            int tExp = findNextAskFrom(cur, upAsks, upAskMask, upAsksConsumed);
            int ctComp = findNextBidFrom(MAX_TICK - cur, downBids, downBidMask, downBidsConsumed);
            int tComp = ctComp >= 0 ? (MAX_TICK - ctComp) : (MAX_TICK + 1);
            int t = Math.min(tExp, tComp);
            if (t > maxTick) {
                break;
            }
            sum += getEffectiveCanonicalDepth(false, t, ownUpDepthLookup);
            cur = t + 1;
        }
        return sum;
    }

    private double sumCanonicalUpBidDepth(int startTick, int minTick, OwnDepthLookup ownUpDepthLookup) {
        if (startTick < minTick || startTick < 0) {
            return 0.0;
        }
        double sum = 0.0;
        int cur = Math.min(MAX_TICK, startTick);
        while (cur >= minTick) {
            int tExp = findNextBidFrom(cur, upBids, upBidMask, upBidsConsumed);
            int ctComp = findNextAskFrom(MAX_TICK - cur, downAsks, downAskMask, downAsksConsumed);
            int tComp = ctComp <= MAX_TICK ? (MAX_TICK - ctComp) : -1;
            int t = Math.max(tExp, tComp);
            if (t < minTick) {
                break;
            }
            sum += getEffectiveCanonicalDepth(true, t, ownUpDepthLookup);
            cur = t - 1;
        }
        return sum;
    }

    private double computeCanonicalUpAskVwap(
            int maxUpTick,
            double requestedShares,
            boolean priceAsDown,
            OwnDepthLookup ownUpDepthLookup) {
        double remaining = requestedShares;
        double cost = 0.0;
        double executed = 0.0;
        int cur = Math.max(0, getEffectiveBestAskTick(true));
        while (cur <= maxUpTick && remaining > EPS) {
            int tExp = findNextAskFrom(cur, upAsks, upAskMask, upAsksConsumed);
            int ctComp = findNextBidFrom(MAX_TICK - cur, downBids, downBidMask, downBidsConsumed);
            int tComp = ctComp >= 0 ? (MAX_TICK - ctComp) : (MAX_TICK + 1);
            int t = Math.min(tExp, tComp);
            if (t > maxUpTick) {
                break;
            }
            double eff = getEffectiveCanonicalDepth(false, t, ownUpDepthLookup);
            if (eff > EPS) {
                double price = priceAsDown
                        ? Math.max(MIN_COMPLEMENT_PRICE, (MAX_TICK - t) * TICK_INV)
                        : (t * TICK_INV);
                double take = Math.min(remaining, eff);
                cost += take * price;
                executed += take;
                remaining -= take;
            }
            cur = t + 1;
        }
        return executed > EPS ? (cost / executed) : Double.NaN;
    }

    private double computeCanonicalUpBidVwap(
            int minUpTick,
            double requestedShares,
            boolean priceAsDown,
            OwnDepthLookup ownUpDepthLookup) {
        double remaining = requestedShares;
        double cost = 0.0;
        double executed = 0.0;
        int cur = Math.min(MAX_TICK, getEffectiveBestBidTick(true));
        while (cur >= minUpTick && remaining > EPS) {
            int tExp = findNextBidFrom(cur, upBids, upBidMask, upBidsConsumed);
            int ctComp = findNextAskFrom(MAX_TICK - cur, downAsks, downAskMask, downAsksConsumed);
            int tComp = ctComp <= MAX_TICK ? (MAX_TICK - ctComp) : -1;
            int t = Math.max(tExp, tComp);
            if (t < minUpTick) {
                break;
            }
            double eff = getEffectiveCanonicalDepth(true, t, ownUpDepthLookup);
            if (eff > EPS) {
                double price = priceAsDown
                        ? Math.max(MIN_COMPLEMENT_PRICE, (MAX_TICK - t) * TICK_INV)
                        : (t * TICK_INV);
                double take = Math.min(remaining, eff);
                cost += take * price;
                executed += take;
                remaining -= take;
            }
            cur = t - 1;
        }
        return executed > EPS ? (cost / executed) : Double.NaN;
    }

    private void invalidateBookVersions() {
        mutationVersion++;
        nearBboBandVersion++;
    }

    private void pruneRawBidsAboveTick(
            double[] bids,
            long[] bidMask,
            double[] consumed,
            long[] consumedMask,
            int maxAllowedTick,
            boolean isUp) {
        int currentBest = isUp ? bestUpBidTick : bestDownBidTick;
        if (currentBest <= maxAllowedTick) {
            return;
        }
        int minKill = Math.max(0, maxAllowedTick + 1);
        int w = currentBest >>> 6;
        int minW = minKill >>> 6;
        boolean modified = false;
        while (w >= minW) {
            long wordMask = (w == minW) ? (-1L << (minKill & 63)) : -1L;
            long toClear = bidMask[w] & wordMask;
            if (toClear != 0L) {
                modified = true;
                int base = w << 6;
                long rem = toClear;
                while (rem != 0L) {
                    int bit = Long.numberOfTrailingZeros(rem);
                    int t = base + bit;
                    bids[t] = 0.0;
                    consumed[t] = 0.0;
                    rem &= (rem - 1L);
                }
                bidMask[w] &= ~toClear;
                consumedMask[w] &= ~toClear;
            }
            w--;
        }
        if (modified) {
            if (isUp) {
                bestUpBidTick = findNextBidFrom(maxAllowedTick, bids, bidMask, consumed);
            } else {
                bestDownBidTick = findNextBidFrom(maxAllowedTick, bids, bidMask, consumed);
            }
            invalidateBookVersions();
        }
    }

    private void pruneRawAsksBelowTick(
            double[] asks,
            long[] askMask,
            double[] consumed,
            long[] consumedMask,
            int minAllowedTick,
            boolean isUp) {
        int currentBest = isUp ? bestUpAskTick : bestDownAskTick;
        if (currentBest >= minAllowedTick || currentBest > MAX_TICK) {
            return;
        }
        int maxKill = Math.min(MAX_TICK, minAllowedTick - 1);
        if (maxKill < 0) {
            return;
        }
        int w = currentBest >>> 6;
        int maxW = maxKill >>> 6;
        boolean modified = false;
        while (w <= maxW) {
            long wordMask = (w == maxW) ? (-1L >>> (63 - (maxKill & 63))) : -1L;
            long toClear = askMask[w] & wordMask;
            if (toClear != 0L) {
                modified = true;
                int base = w << 6;
                long rem = toClear;
                while (rem != 0L) {
                    int bit = Long.numberOfTrailingZeros(rem);
                    int t = base + bit;
                    asks[t] = 0.0;
                    consumed[t] = 0.0;
                    rem &= (rem - 1L);
                }
                askMask[w] &= ~toClear;
                consumedMask[w] &= ~toClear;
            }
            w++;
        }
        if (modified) {
            if (isUp) {
                bestUpAskTick = findNextAskFrom(minAllowedTick, asks, askMask, consumed);
            } else {
                bestDownAskTick = findNextAskFrom(minAllowedTick, asks, askMask, consumed);
            }
            invalidateBookVersions();
        }
    }

    private void clearSideInternal(boolean isUp, boolean resetConsumed) {
        if (isUp) {
            clearMaskedArray(upBids, upBidMask);
            clearMaskedArray(upAsks, upAskMask);
            if (resetConsumed) {
                clearMaskedArray(upBidsConsumed, upBidConsumedMask);
                clearMaskedArray(upAsksConsumed, upAskConsumedMask);
            }
            bestUpBidTick = -1;
            bestUpAskTick = MAX_TICK + 1;
        } else {
            clearMaskedArray(downBids, downBidMask);
            clearMaskedArray(downAsks, downAskMask);
            if (resetConsumed) {
                clearMaskedArray(downBidsConsumed, downBidConsumedMask);
                clearMaskedArray(downAsksConsumed, downAskConsumedMask);
            }
            bestDownBidTick = -1;
            bestDownAskTick = MAX_TICK + 1;
        }
    }

    private static void clearMaskedArray(double[] values, long[] mask) {
        for (int w = 0; w < MASK_WORDS; w++) {
            long bits = mask[w];
            if (bits != 0L) {
                int base = w << 6;
                while (bits != 0L) {
                    int bit = Long.numberOfTrailingZeros(bits);
                    values[base + bit] = 0.0;
                    bits &= (bits - 1L);
                }
                mask[w] = 0L;
            }
        }
    }

    private static void reconcileConsumed(double[] raw, double[] consumed, long[] consumedMask) {
        for (int w = 0; w < MASK_WORDS; w++) {
            long cBits = consumedMask[w];
            if (cBits != 0L) {
                int base = w << 6;
                while (cBits != 0L) {
                    int bit = Long.numberOfTrailingZeros(cBits);
                    int t = base + bit;
                    double r = raw[t];
                    if (r <= 0.0) {
                        consumed[t] = 0.0;
                        consumedMask[w] &= ~(1L << bit);
                    } else if (r < consumed[t]) {
                        consumed[t] = r;
                    }
                    cBits &= (cBits - 1L);
                }
            }
        }
    }

    private static int findNextBidFrom(int startTick, double[] bids, long[] bidMask, double[] consumed) {
        if (startTick < 0) {
            return -1;
        }
        int start = Math.min(MAX_TICK, startTick);
        int w = start >>> 6;
        int maxBit = start & 63;
        long bits = bidMask[w] & (-1L >>> (63 - maxBit));
        while (true) {
            while (bits != 0L) {
                int bit = 63 - Long.numberOfLeadingZeros(bits);
                int t = (w << 6) + bit;
                if (bids[t] - consumed[t] > EPS) {
                    return t;
                }
                bits &= ~(1L << bit);
            }
            if (--w < 0) {
                return -1;
            }
            bits = bidMask[w];
        }
    }

    private static int findNextAskFrom(int startTick, double[] asks, long[] askMask, double[] consumed) {
        if (startTick > MAX_TICK) {
            return MAX_TICK + 1;
        }
        int start = Math.max(0, startTick);
        int w = start >>> 6;
        int minBit = start & 63;
        long bits = askMask[w] & (-1L << minBit);
        while (true) {
            while (bits != 0L) {
                int bit = Long.numberOfTrailingZeros(bits);
                int t = (w << 6) + bit;
                if (asks[t] - consumed[t] > EPS) {
                    return t;
                }
                bits &= (bits - 1L);
            }
            if (++w >= MASK_WORDS) {
                return MAX_TICK + 1;
            }
            bits = askMask[w];
        }
    }

    private void advanceBestUpBid() {
        bestUpBidTick = findNextBidFrom(bestUpBidTick, upBids, upBidMask, upBidsConsumed);
    }

    private void advanceBestUpAsk() {
        bestUpAskTick = findNextAskFrom(bestUpAskTick, upAsks, upAskMask, upAsksConsumed);
    }

    private void advanceBestDownBid() {
        bestDownBidTick = findNextBidFrom(bestDownBidTick, downBids, downBidMask, downBidsConsumed);
    }

    private void advanceBestDownAsk() {
        bestDownAskTick = findNextAskFrom(bestDownAskTick, downAsks, downAskMask, downAsksConsumed);
    }

    private void setBidLevel(
            double[] bids,
            long[] bidMask,
            double[] consumed,
            long[] consumedMask,
            int tick,
            double size,
            boolean isUp) {

        int w = tick >>> 6;
        long bitMask = 1L << (tick & 63);
        bids[tick] = size;
        if (size <= 0.0) {
            bidMask[w] &= ~bitMask;
            if (consumed[tick] != 0.0) {
                consumed[tick] = 0.0;
                consumedMask[w] &= ~bitMask;
            }
        } else {
            bidMask[w] |= bitMask;
            if (size < consumed[tick]) {
                consumed[tick] = size;
            }
        }

        double effective = size - consumed[tick];
        if (isUp) {
            if (effective > EPS) {
                if (tick > bestUpBidTick) {
                    bestUpBidTick = tick;
                }
            } else if (tick == bestUpBidTick) {
                advanceBestUpBid();
            }
        } else {
            if (effective > EPS) {
                if (tick > bestDownBidTick) {
                    bestDownBidTick = tick;
                }
            } else if (tick == bestDownBidTick) {
                advanceBestDownBid();
            }
        }
    }

    private void setAskLevel(
            double[] asks,
            long[] askMask,
            double[] consumed,
            long[] consumedMask,
            int tick,
            double size,
            boolean isUp) {

        int w = tick >>> 6;
        long bitMask = 1L << (tick & 63);
        asks[tick] = size;
        if (size <= 0.0) {
            askMask[w] &= ~bitMask;
            if (consumed[tick] != 0.0) {
                consumed[tick] = 0.0;
                consumedMask[w] &= ~bitMask;
            }
        } else {
            askMask[w] |= bitMask;
            if (size < consumed[tick]) {
                consumed[tick] = size;
            }
        }

        double effective = size - consumed[tick];
        if (isUp) {
            if (effective > EPS) {
                if (tick < bestUpAskTick) {
                    bestUpAskTick = tick;
                }
            } else if (tick == bestUpAskTick) {
                advanceBestUpAsk();
            }
        } else {
            if (effective > EPS) {
                if (tick < bestDownAskTick) {
                    bestDownAskTick = tick;
                }
            } else if (tick == bestDownAskTick) {
                advanceBestDownAsk();
            }
        }
    }

    /**
     * Execution outcome of a simulated L2 book sweep order.
     *
     * @param avgPrice       volume-weighted average fill price
     * @param executedShares total executed contract shares
     */
    public record FillResult(double avgPrice, double executedShares) {}
}
