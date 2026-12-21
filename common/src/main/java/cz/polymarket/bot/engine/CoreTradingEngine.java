package cz.polymarket.bot.engine;

import cz.polymarket.bot.calculator.ExecutionMetrics;
import cz.polymarket.bot.domain.OrderBookQuote;
import cz.polymarket.bot.domain.PolymarketFeeSchedule;
import cz.polymarket.bot.domain.TradeRecord;
import cz.polymarket.bot.indicators.FastSpotMicroListener;
import cz.polymarket.bot.indicators.Indicator;
import cz.polymarket.bot.indicators.SpotFeedDispatcher;
import cz.polymarket.bot.indicators.SpotFeedIndicator;
import cz.polymarket.bot.indicators.SpotFlowToxicityListener;
import cz.polymarket.bot.indicators.SpotTwapListener;
import cz.polymarket.bot.indicators.SpotVolatilityIndicatorListener;
import cz.polymarket.bot.orderbook.PolymarketOrderBook;
import cz.polymarket.bot.strategy.ExecutionReport;
import cz.polymarket.bot.strategy.ExecutionRouter;
import cz.polymarket.bot.strategy.OrderCommand;
import cz.polymarket.bot.strategy.OrderType;
import cz.polymarket.bot.strategy.StrategyContext;
import cz.polymarket.bot.strategy.TradeDirection;
import cz.polymarket.bot.strategy.TradingStrategy;
import io.quarkus.logging.Log;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/**
 * Canonical single-writer event-driven trading engine shared identically across {@code LIVE},
 * {@code PAPER}, and {@code BACKTEST} execution modes.
 * <p>
 * Centralizes all domain mechanics so backtesting and paper trading execute the exact same bytecode
 * as live production trading:
 * <ul>
 *   <li>Level 2 {@link PolymarketOrderBook} quote freshness gating ({@code maxQuoteAgeMs}),
 *       executable-state deduplication ({@link OrderBookQuote#hasSameExecutableState(OrderBookQuote)}),
 *       and zero-allocation on-demand L2 VWAP sweep queries ({@link StrategyContext}),</li>
 *   <li>Direct multi-exchange spot ingestion into a dynamic {@link List} of {@link Indicator} instances
 *       (both primary {@link SpotFeedIndicator}s and derived {@code Indicator-over-Indicator} layers)
 *       without bucket coalescing or timestamp distortion,</li>
 *   <li>Monotonic PolyBolt {@code price.crypto} and {@code price.crypto.twap} filtering and continuous
 *       15-minute candle rollover/settlement <b>without</b> resetting cross-candle strategy state,</li>
 *   <li>Polymarket CLOB order normalization ({@code wholeShares}, {@code priceMc}, minimum shares/notional),
 *       in-flight collateral reservation, multi-clip {@link Position} tracking, FIFO {@code SELL} closing,
 *       true strategy {@code modelProbability} capture, and {@link TradeRecord} generation.</li>
 * </ul>
 */
public class CoreTradingEngine implements
        StrategyContext,
        ExecutionRouter,
        SpotTwapListener,
        FastSpotMicroListener,
        SpotVolatilityIndicatorListener,
        SpotFlowToxicityListener {

    /** Polymarket CLOB minimum marketable {@code BUY} order share count. */
    public static final long MIN_CLOB_BUY_SHARES = 5L;

    /** Polymarket CLOB minimum marketable {@code BUY} order notional in millicent-shares ({@code $1.00 = 1,000}). */
    public static final long MIN_CLOB_BUY_MC_SHARES = 1_000L;

    /** Default maximum allowed quote age in milliseconds ({@code 0} disables engine-level staleness rejection so strategy-level guards govern). */
    public static final long DEFAULT_MAX_QUOTE_AGE_MS = 0L;

    /** Default maximum L2 depth age (ms) used by canonical orderbook health checks when {@code maxQuoteAgeMs == 0}. */
    public static final long DEFAULT_BOOK_HEALTH_MAX_DEPTH_AGE_MS = 10_000L;

    /** Default maximum allowed CLOB exchange-to-local server lag (ms) before treating the orderbook as degraded. */
    public static final long DEFAULT_BOOK_HEALTH_MAX_SERVER_LAG_MS = 5_000L;

    /** Default maximum allowed book-vs-hint BBO divergence in 1-bps ticks ({@code 500 = $0.05}) before treating the orderbook as degraded. */
    public static final int DEFAULT_BOOK_HEALTH_MAX_HINT_DIVERGENCE_TICKS = 500;

    /** Default persistence threshold (ms) before an unrecovered one-sided empty {@code book} snapshot degrades health. */
    public static final long DEFAULT_BOOK_HEALTH_EMPTY_BOOK_PERSIST_MS = 1_000L;

    /** Maximum oracle lag (ms) accepted on live {@code price.crypto} reconnect replay ticks before dropping stale historical bursts. */
    public static final long MAX_POLYBOLT_REPLAY_LAG_MS = 15_000L;

    /** Default simulated mid-candle {@code MERGE} settlement delay in milliseconds ({@code 5,000 ms}). */
    public static final long DEFAULT_MERGE_SETTLEMENT_DELAY_MS = 5_000L;
    /** Default simulated post-resolution {@code REDEEM} settlement delay in milliseconds ({@code 31,000 ms}). */
    public static final long DEFAULT_REDEEM_SETTLEMENT_DELAY_MS = 31_000L;

    private static final long MAX_BOUNDARY_TWAP_OFFSET_MS = 10_000L;
    private static final double EPS = 1e-9;

    /**
     * Listener notified outside the hot tick loop when positions open, close, or settle at candle resolution.
     */
    public interface TradeLifecycleListener {
        /**
         * Invoked when a {@code BUY} fill opens a new position clip.
         *
         * @param position opened position
         * @param rttMs    order round-trip latency in milliseconds
         */
        default void onPositionOpened(Position position, long rttMs) {
        }

        /**
         * Invoked when a position (or partial clip) is closed via {@code SELL}, {@code MERGE}, or binary candle settlement.
         *
         * @param tradeRecord finalized trade record
         */
        default void onTradeClosed(TradeRecord tradeRecord) {
        }

        /**
         * Invoked when a completed market candle settles.
         *
         * @param candleStartSec settled candle start in epoch seconds UTC
         * @param actualOutcome  winning binary outcome direction
         * @param settledTrades  trades finalized during settlement (excluding earlier {@code SELL} exits)
         */
        default void onCandleSettled(
                long candleStartSec,
                TradeDirection actualOutcome,
                List<TradeRecord> settledTrades) {
        }

        /**
         * Invoked when simulated {@code MERGE} or {@code REDEEM} proceeds are scheduled for release at {@code releaseTimestampMs}.
         *
         * @param releaseTimestampMs epoch timestamp in ms UTC when funds unlock
         */
        default void onDelayedSettlementScheduled(long releaseTimestampMs) {
        }

        /**
         * Invoked when the strategy requests an asynchronous live collateral balance refresh.
         */
        default void onBalanceRefreshRequested() {
        }

        /**
         * Invoked when a candle boundary rollover was missed (e.g. PolyBolt outage {@code > 10s})
         * with open positions deferred for authoritative Gamma API resolution instead of being abandoned.
         *
         * @param missedCandleStartSec start timestamp in epoch seconds UTC of the missed candle
         */
        default void onCandleRolloverMissed(long missedCandleStartSec) {
        }

        /**
         * Invoked when a late fill settles against an already resolved candle so live runtimes
         * can ensure authoritative Gamma reconciliation is scheduled even if the initial rollover was empty.
         *
         * @param candleStartSec settled candle start timestamp in epoch seconds UTC
         */
        default void onLateSettledTradeBooked(long candleStartSec) {
        }
    }

    /**
     * Immutable result emitted when a previously settled candle's local PolyBolt outcome is corrected
     * against Polymarket's authoritative Gamma resolution so {@code LIVE} and {@code PAPER} ledgers
     * match the Polymarket account to the exact cent.
     *
     * @param candleStartSec       reconciled candle start timestamp in epoch seconds UTC
     * @param previousOutcome      locally applied PolyBolt outcome that was flipped
     * @param authoritativeOutcome authoritative Gamma resolution outcome
     * @param correctedTrades      recomputed resolution {@link TradeRecord}s replacing prior candle records
     * @param payoutDeltaUsd       signed USD payout adjustment ({@code newPayout - oldPayout})
     * @param newTotalPayoutUsd    total authoritative winning payout in USD for this candle
     */
    public record CandleReconciliationResult(
            long candleStartSec,
            TradeDirection previousOutcome,
            TradeDirection authoritativeOutcome,
            List<TradeRecord> correctedTrades,
            double payoutDeltaUsd,
            double newTotalPayoutUsd
    ) {
    }

    private static final class SettledCandleRecord {
        final long candleStartSec;
        TradeDirection outcome;
        final List<Position> settledPositions;
        final List<TradeRecord> lateSoldTrades = new ArrayList<>();

        SettledCandleRecord(
                long candleStartSec,
                TradeDirection outcome,
                List<Position> settledPositions) {
            this.candleStartSec = candleStartSec;
            this.outcome = outcome;
            this.settledPositions = new ArrayList<>(settledPositions);
        }
    }

    private static final class PendingMissedRolloverCandle {
        final long candleStartSec;
        final double deferredUnmergedPayoutUsd;
        final List<Position> positions;

        PendingMissedRolloverCandle(
                long candleStartSec,
                double deferredUnmergedPayoutUsd,
                List<Position> positions) {
            this.candleStartSec = candleStartSec;
            this.deferredUnmergedPayoutUsd = deferredUnmergedPayoutUsd;
            this.positions = new ArrayList<>(positions);
        }
    }

    private static final class TrackedOrder {
        final OrderCommand command;
        final TradeDirection side;
        final boolean isBuy;
        final int limitPriceMc;
        final double originalShares;
        final double modelProbSide;
        final double marketRefPriceAtSubmit;
        final long candleStartSec;
        final long submitTimestampMs;
        String clobOrderId = "";
        OpenOrder.OrderStatus status = OpenOrder.OrderStatus.PENDING_NEW;
        double filledShares = 0.0;
        boolean hadAnyFill = false;
        double remainingShares;
        double reservedCollateralUsd;
        double reservedShares;

        TrackedOrder(
                OrderCommand command,
                TradeDirection side,
                boolean isBuy,
                int limitPriceMc,
                double originalShares,
                double reservedCollateralUsd,
                double reservedShares,
                double modelProbSide,
                double marketRefPriceAtSubmit,
                long candleStartSec,
                long submitTimestampMs) {
            this.command = command;
            this.side = side;
            this.isBuy = isBuy;
            this.limitPriceMc = limitPriceMc;
            this.originalShares = originalShares;
            this.remainingShares = originalShares;
            this.reservedCollateralUsd = reservedCollateralUsd;
            this.reservedShares = reservedShares;
            this.modelProbSide = modelProbSide;
            this.marketRefPriceAtSubmit = marketRefPriceAtSubmit;
            this.candleStartSec = candleStartSec;
            this.submitTimestampMs = submitTimestampMs;
        }

        OpenOrder toOpenOrder() {
            return new OpenOrder(
                    command.clientOrderId(),
                    clobOrderId,
                    side,
                    isBuy,
                    command.orderType(),
                    limitPriceMc * 1e-3,
                    originalShares,
                    filledShares,
                    remainingShares,
                    status,
                    submitTimestampMs
            );
        }
    }

    private static final class ClosedOrderRecord {
        final OrderCommand command;
        final TradeDirection side;
        final boolean isBuy;
        final long candleStartSec;
        final String clobTokenId;
        final double modelProbSide;
        final double marketRefPriceAtSubmit;
        String clobOrderId;
        double filledShares;
        boolean hadAnyFill;
        double remainingUnfilledShares;

        ClosedOrderRecord(TrackedOrder tracked, String resolvedClobTokenId) {
            this.command = tracked.command;
            this.side = tracked.side;
            this.isBuy = tracked.isBuy;
            this.candleStartSec = tracked.candleStartSec;
            this.clobTokenId = resolvedClobTokenId != null ? resolvedClobTokenId : "";
            this.modelProbSide = tracked.modelProbSide;
            this.marketRefPriceAtSubmit = tracked.marketRefPriceAtSubmit;
            this.clobOrderId = tracked.clobOrderId != null ? tracked.clobOrderId : "";
            this.filledShares = tracked.filledShares;
            this.hadAnyFill = tracked.hadAnyFill;
            this.remainingUnfilledShares = tracked.remainingShares;
        }
    }

    private static final int MAX_RECENTLY_CLOSED_ORDERS = 4_096;
    private static final int MAX_RECENT_SETTLED_OUTCOMES = 64;

    private final PolymarketOrderBook orderBook;
    private final List<Indicator<?>> indicators;
    private final SpotFeedDispatcher spotFeedDispatcher;
    private TradingStrategy activeStrategy;
    private OrderExecutionGateway executionGateway;
    private TradeLifecycleListener tradeLifecycleListener;
    private CollateralReservationGuard collateralReservationGuard;
    private String collateralInstanceId;

    private String symbol;
    private String polyBoltSymbol;
    private long maxQuoteAgeMs = DEFAULT_MAX_QUOTE_AGE_MS;
    private double takerFeeRate = PolymarketFeeSchedule.CURRENT_TAKER_FEE_RATE;
    private boolean explicitTakerFeeRate = false;
    private double makerFeeRate = PolymarketFeeSchedule.DEFAULT_MAKER_FEE_RATE;
    private boolean enforceClobMinimums = true;
    private boolean tradingEnabled = true;
    private boolean warmupMode = false;
    private long mergeSettlementDelayMs = 0L;
    private long redeemSettlementDelayMs = 0L;

    private long[] pendingSettlementReleaseTsMs = new long[16];
    private double[] pendingSettlementAmountsUsd = new double[16];
    private int pendingSettlementCount = 0;
    private double queuedSettlementUsd = 0.0;
    private double livePendingMergeUsd = 0.0;
    private double livePendingRedeemUsd = 0.0;
    private final Map<Long, Double> livePendingRedeemByCandle = new LinkedHashMap<>(16, 0.75f, false) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<Long, Double> eldest) {
            return size() > MAX_RECENT_SETTLED_OUTCOMES;
        }
    };
    private double unmergedPairedPayoutUsd = 0.0;
    private boolean mergeInFlight = false;

    private long currentClockMs = 0L;
    private long activeCandleStartSec = 0L;
    private long activeCandleEndSec = 0L;
    private double twapOpenPrice = 0.0;
    private double currentSpotPrice = 0.0;
    private double currentTwap60sPrice = 0.0;
    private double lastChainlinkSpotPrice = 0.0;
    private double lastChainlinkTwapPrice = 0.0;
    private long lastPolyBoltPriceOracleTsMs = -1L;
    private long lastPolyBoltTwapOracleTsMs = -1L;

    private OrderBookQuote latestDispatchedQuote = null;
    private long lastDispatchedMutationVersion = -1L;
    private long lastDispatchedNearBboBandVersion = -1L;
    private double lastDispatchedPeerBidUp = Double.NaN;
    private double lastDispatchedPeerBidDown = Double.NaN;
    private double initialCapitalUsd;
    private double cashBalanceUsd;
    private double realizedEquityUsd;
    private double reservedBuyUsd = 0.0;
    private double reservedSellSharesUp = 0.0;
    private double reservedSellSharesDown = 0.0;

    private final List<Position> openPositions = new ArrayList<>(8);
    private double openUpShares = 0.0;
    private double openUpCostUsd = 0.0;
    private double openDownShares = 0.0;
    private double openDownCostUsd = 0.0;
    private final Map<String, TrackedOrder> activeOrders = new LinkedHashMap<>(8);
    private final Map<String, ClosedOrderRecord> recentlyClosedOrders = new LinkedHashMap<>(64, 0.75f, false) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, ClosedOrderRecord> eldest) {
            return size() > MAX_RECENTLY_CLOSED_ORDERS;
        }
    };
    private final Map<Long, TradeDirection> recentSettledOutcomes = new LinkedHashMap<>(16, 0.75f, false) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<Long, TradeDirection> eldest) {
            return size() > MAX_RECENT_SETTLED_OUTCOMES;
        }
    };
    private final Map<Long, SettledCandleRecord> recentSettledCandles = new LinkedHashMap<>(16, 0.75f, false) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<Long, SettledCandleRecord> eldest) {
            return size() > MAX_RECENT_SETTLED_OUTCOMES;
        }
    };
    private final Map<Long, PendingMissedRolloverCandle> pendingMissedRolloverCandles = new LinkedHashMap<>(8, 0.75f, false) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<Long, PendingMissedRolloverCandle> eldest) {
            return size() > MAX_RECENT_SETTLED_OUTCOMES;
        }
    };
    private List<OpenOrder> cachedOpenOrdersSnapshot = List.of();
    private boolean openOrdersSnapshotDirty = false;
    private final PolymarketOrderBook.OwnDepthLookup liveOwnUpDepthLookup = this::sumOwnRestingSharesOnUpBook;
    private PolymarketOrderBook.OwnDepthLookup externalLiveOwnUpDepthLookup;
    private final List<TradeRecord> completedTradesHistory = new ArrayList<>();
    private final ClobCongestionTracker clobCongestionTracker = new ClobCongestionTracker();

    // Diagnostics counters updated lazily or on rare order/stale events
    private long staleQuotesSkipped = 0L;
    private long degradedOrderBookSkips = 0L;
    private boolean orderBookDegradedNotified = false;
    private long lastQuoteAgeMs = 0L;
    private long maxQuoteAgeMsObserved = 0L;
    private long ordersSubmitted = 0L;
    private long ordersFilled = 0L;
    private long fillEvents = 0L;
    private long ordersCancelled = 0L;
    private long ordersRejected = 0L;
    private long ordersRejectedLocal = 0L;
    private long latePostCancelFills = 0L;
    private long lastOrderRttMs = 0L;
    private long maxOrderRttMs = 0L;

    /**
     * Constructs a {@link CoreTradingEngine} around the supplied orderbook, dynamic indicator list, and active strategy.
     *
     * @param orderBook         canonical L2 orderbook
     * @param indicators        ordered list of primary and derived market indicators
     * @param activeStrategy    active trading strategy
     * @param symbol            asset symbol (e.g. {@code "BTC"})
     * @param initialBalanceUsd starting account collateral balance in USD
     */
    public CoreTradingEngine(
            PolymarketOrderBook orderBook,
            List<? extends Indicator<?>> indicators,
            TradingStrategy activeStrategy,
            String symbol,
            double initialBalanceUsd) {
        if (orderBook == null) {
            throw new IllegalArgumentException("orderBook cannot be null");
        }
        if (indicators == null) {
            throw new IllegalArgumentException("indicators cannot be null");
        }
        if (activeStrategy == null) {
            throw new IllegalArgumentException("activeStrategy cannot be null");
        }
        if (!Double.isFinite(initialBalanceUsd) || initialBalanceUsd < 0.0) {
            throw new IllegalArgumentException("initialBalanceUsd must be finite and non-negative");
        }
        List<Indicator<?>> copy = new ArrayList<>(indicators.size());
        for (int i = 0, n = indicators.size(); i < n; i++) {
            Indicator<?> ind = indicators.get(i);
            if (ind == null) {
                throw new IllegalArgumentException("indicators cannot contain null elements");
            }
            copy.add(ind);
        }
        this.orderBook = orderBook;
        this.indicators = Collections.unmodifiableList(copy);
        this.spotFeedDispatcher = SpotFeedDispatcher.fromIndicators(copy);
        this.activeStrategy = activeStrategy;
        setSymbol(symbol);
        this.initialCapitalUsd = initialBalanceUsd;
        this.cashBalanceUsd = initialBalanceUsd;
        this.realizedEquityUsd = initialBalanceUsd;

        bindStrategyIndicatorListeners();
        this.activeStrategy.init(this);
    }

    private void bindStrategyIndicatorListeners() {
        detachIndicatorListeners();
        // Pass 1: Bind derived (non-feed) indicators first so upstream subscriptions precede direct strategy listeners
        for (int i = 0, n = indicators.size(); i < n; i++) {
            Indicator<?> ind = indicators.get(i);
            if (!(ind instanceof SpotFeedIndicator<?>)
                    && this.activeStrategy.usesIndicatorListener(ind.getListenerType())) {
                if (!ind.tryAddListener(this)) {
                    ind.tryAddListener(this.activeStrategy);
                }
            }
        }
        // Pass 2: Bind primary spot-feed indicators
        for (int i = 0, n = indicators.size(); i < n; i++) {
            Indicator<?> ind = indicators.get(i);
            if (ind instanceof SpotFeedIndicator<?>
                    && this.activeStrategy.usesIndicatorListener(ind.getListenerType())) {
                if (!ind.tryAddListener(this)) {
                    ind.tryAddListener(this.activeStrategy);
                }
            }
        }
    }

    /**
     * Unregisters this engine (and its active strategy, if directly bound) from all configured indicators
     * without affecting sibling engines.
     */
    public void detachIndicatorListeners() {
        for (int i = 0, n = indicators.size(); i < n; i++) {
            Indicator<?> ind = indicators.get(i);
            ind.tryRemoveListener(this);
            ind.tryRemoveListener(this.activeStrategy);
        }
    }

    /**
     * Attaches an optional cross-instance collateral guard for shared {@code LIVE} wallet enforcement.
     *
     * @param instanceId unique strategy instance identifier passed to the guard
     * @param guard shared collateral reservation guard (or {@code null} to disable)
     */
    public void setCollateralReservationGuard(String instanceId, CollateralReservationGuard guard) {
        this.collateralInstanceId = instanceId;
        this.collateralReservationGuard = guard;
    }

    /**
     * Updates the traded asset symbol (e.g. {@code "BTC"} -> PolyBolt {@code "btcusd"}).
     *
     * @param symbol base crypto symbol
     */
    public void setSymbol(String symbol) {
        String clean = (symbol != null && !symbol.isBlank()) ? symbol.trim().toUpperCase(Locale.ROOT) : "BTC";
        if (clean.endsWith("USDT")) {
            clean = clean.substring(0, clean.length() - 4);
        } else if (clean.endsWith("USD") && clean.length() > 3) {
            clean = clean.substring(0, clean.length() - 3);
        }
        this.symbol = clean;
        this.polyBoltSymbol = (clean + "usd").toLowerCase(Locale.ROOT);
    }

    /** Returns the normalized base asset symbol (e.g. {@code "BTC"}). */
    public String getSymbol() {
        return symbol;
    }

    /** Returns the canonical L2 order book owned by this engine. */
    public PolymarketOrderBook getOrderBook() {
        return orderBook;
    }

    /** Returns the immutable list of indicators bound to this engine. */
    public List<Indicator<?>> getIndicators() {
        return indicators;
    }

    /**
     * Resolves a configured indicator by type, or {@code null} if not present.
     *
     * @param indicatorType target indicator class
     * @param <I>           indicator type
     * @return matching indicator instance, or {@code null}
     */
    public <I extends Indicator<?>> I getIndicator(Class<I> indicatorType) {
        if (indicatorType == null) {
            return null;
        }
        for (int i = 0, n = indicators.size(); i < n; i++) {
            Indicator<?> ind = indicators.get(i);
            if (indicatorType.isInstance(ind)) {
                return indicatorType.cast(ind);
            }
        }
        return null;
    }

    /** Returns the currently active {@link TradingStrategy}. */
    public TradingStrategy getActiveStrategy() {
        return activeStrategy;
    }

    /**
     * Replaces the active {@link TradingStrategy} and initializes it with this engine context.
     *
     * @param strategy new active strategy
     */
    public void setActiveStrategy(TradingStrategy strategy) {
        if (strategy == null) {
            throw new IllegalArgumentException("strategy cannot be null");
        }
        this.activeStrategy = strategy;
        bindStrategyIndicatorListeners();
        this.activeStrategy.init(this);
    }

    /**
     * Attaches an optional zero-allocation lookup supplying acknowledged {@code LIVE} resting shares
     * from concurrent {@code LIVE} instances in the same JVM so {@code PAPER} peer BBO, depth, OBI,
     * and quote deduplication ignore our own {@code LIVE} quotes visible on public {@code /ws/market}.
     *
     * @param externalLiveOwnUpDepthLookup concurrent {@code LIVE} depth subtractor, or {@code null}
     */
    public void setExternalLiveOwnUpDepthLookup(PolymarketOrderBook.OwnDepthLookup externalLiveOwnUpDepthLookup) {
        this.externalLiveOwnUpDepthLookup = externalLiveOwnUpDepthLookup;
    }

    /** Configures the order execution gateway ({@code LIVE} REST adapter or {@link SimulatedClobExecutionEngine}). */
    public void setExecutionGateway(OrderExecutionGateway executionGateway) {
        this.executionGateway = executionGateway;
    }

    /** Registers an optional listener for position, trade, and settlement lifecycle notifications. */
    public void setTradeLifecycleListener(TradeLifecycleListener listener) {
        this.tradeLifecycleListener = listener;
    }

    /** Configures the maximum acceptable quote age in milliseconds ({@code <= 0} disables quote-age rejection). */
    public void setMaxQuoteAgeMs(long maxQuoteAgeMs) {
        this.maxQuoteAgeMs = Math.max(0L, maxQuoteAgeMs);
    }

    /** Returns the configured maximum acceptable quote age in milliseconds. */
    public long getMaxQuoteAgeMs() {
        return maxQuoteAgeMs;
    }

    /** Configures an explicit parabolic taker fee rate override (disabling automatic epoch resolution). */
    public void setTakerFeeRate(double takerFeeRate) {
        if (!Double.isFinite(takerFeeRate) || takerFeeRate < 0.0) {
            throw new IllegalArgumentException("takerFeeRate must be finite and non-negative");
        }
        this.takerFeeRate = takerFeeRate;
        this.explicitTakerFeeRate = true;
    }

    /** Returns the configured parabolic taker fee rate. */
    @Override
    public double getTakerFeeRate() {
        return takerFeeRate;
    }

    /** Configures the maker fee rate (default {@code 0.0}; negative values model maker rebates). */
    public void setMakerFeeRate(double makerFeeRate) {
        if (!Double.isFinite(makerFeeRate)) {
            throw new IllegalArgumentException("makerFeeRate must be finite");
        }
        this.makerFeeRate = makerFeeRate;
    }

    /** Returns the configured maker fee rate. */
    public double getMakerFeeRate() {
        return makerFeeRate;
    }

    /** Configures whether Polymarket CLOB minimum order constraints ({@code 5} shares and {@code $1.00}) are enforced. */
    public void setEnforceClobMinimums(boolean enforceClobMinimums) {
        this.enforceClobMinimums = enforceClobMinimums;
    }

    /** Configures simulated mid-candle {@code MERGE} settlement delay in milliseconds ({@code 0} for instant). */
    public void setMergeSettlementDelayMs(long mergeSettlementDelayMs) {
        this.mergeSettlementDelayMs = Math.max(0L, mergeSettlementDelayMs);
    }

    /** Configures simulated post-candle {@code REDEEM} settlement delay in milliseconds ({@code 0} for instant). */
    public void setRedeemSettlementDelayMs(long redeemSettlementDelayMs) {
        this.redeemSettlementDelayMs = Math.max(0L, redeemSettlementDelayMs);
    }

    /** Enables or disables order submission (set {@code false} in {@code OFF} mode while keeping indicators warm). */
    public void setTradingEnabled(boolean tradingEnabled) {
        this.tradingEnabled = tradingEnabled;
    }

    /** Returns {@code true} when order submission is enabled. */
    public boolean isTradingEnabled() {
        return tradingEnabled;
    }

    /**
     * Enables or disables pre-run warm-up mode. During warm-up, indicators, orderbook, and strategy ring buffers/EWMAs
     * process events normally, while order submissions and trade/settlement recordings are suppressed.
     *
     * @param warmupMode {@code true} to enter warm-up mode, {@code false} to enable live/backtest evaluation
     */
    public void setWarmupMode(boolean warmupMode) {
        this.warmupMode = warmupMode;
        if (!warmupMode) {
            // Reset active candle boundary tracking if exiting warm-up into the first evaluated candle
            this.latestDispatchedQuote = null;
            this.lastDispatchedMutationVersion = -1L;
            this.lastDispatchedNearBboBandVersion = -1L;
            this.lastDispatchedPeerBidUp = Double.NaN;
            this.lastDispatchedPeerBidDown = Double.NaN;
        }
    }

    /** Returns {@code true} if pre-run warm-up mode is active. */
    public boolean isWarmupMode() {
        return warmupMode;
    }

    /**
     * Advances the engine clock (used by deterministic backtesting and synthetic tests).
     *
     * @param clockMs epoch timestamp in milliseconds UTC
     */
    public void setCurrentClockMs(long clockMs) {
        advanceClock(clockMs);
    }

    /**
     * Advances the engine clock and flushes any matured simulated {@code MERGE}/{@code REDEEM} proceeds into {@code cashBalanceUsd}.
     *
     * @param timestampMs epoch timestamp in milliseconds UTC
     */
    public void advanceAndFlushSettlements(long timestampMs) {
        advanceClock(timestampMs);
    }

    /** Returns the current engine clock timestamp in epoch milliseconds UTC. */
    public long getCurrentClockMs() {
        return currentClockMs;
    }

    /**
     * Resets balance and open/pending positions (used when switching between {@code LIVE} and {@code PAPER} modes
     * or restoring persisted paper balance), without wiping warm spot indicators unless requested.
     *
     * @param balanceUsd        new collateral balance in USD
     * @param resetStrategy     {@code true} to reset internal strategy buffers as well
     * @param resetIndicators   {@code true} to reset spot indicators and orderbook
     */
    public void resetAccountState(double balanceUsd, boolean resetStrategy, boolean resetIndicators) {
        this.cashBalanceUsd = balanceUsd;
        this.realizedEquityUsd = balanceUsd;
        this.reservedBuyUsd = 0.0;
        if (collateralReservationGuard != null && collateralInstanceId != null) {
            collateralReservationGuard.releaseAllForInstance(collateralInstanceId);
        }
        this.reservedSellSharesUp = 0.0;
        this.reservedSellSharesDown = 0.0;
        this.pendingSettlementCount = 0;
        this.queuedSettlementUsd = 0.0;
        this.livePendingMergeUsd = 0.0;
        this.livePendingRedeemUsd = 0.0;
        this.livePendingRedeemByCandle.clear();
        this.unmergedPairedPayoutUsd = 0.0;
        this.mergeInFlight = false;
        clearOpenPositions();
        clearActiveOrdersMap();
        this.recentlyClosedOrders.clear();
        this.recentSettledOutcomes.clear();
        this.recentSettledCandles.clear();
        this.pendingMissedRolloverCandles.clear();
        this.completedTradesHistory.clear();
        this.staleQuotesSkipped = 0L;
        this.degradedOrderBookSkips = 0L;
        this.orderBookDegradedNotified = false;
        this.lastQuoteAgeMs = 0L;
        this.maxQuoteAgeMsObserved = 0L;
        this.ordersSubmitted = 0L;
        this.ordersFilled = 0L;
        this.fillEvents = 0L;
        this.ordersCancelled = 0L;
        this.ordersRejected = 0L;
        this.ordersRejectedLocal = 0L;
        this.latePostCancelFills = 0L;
        this.lastOrderRttMs = 0L;
        this.maxOrderRttMs = 0L;
        invalidateLatestDispatchedQuote();
        if (resetIndicators) {
            this.orderBook.clear();
            this.clobCongestionTracker.reset();
            for (int i = 0, n = indicators.size(); i < n; i++) {
                indicators.get(i).reset();
            }
            this.lastPolyBoltPriceOracleTsMs = -1L;
            this.lastPolyBoltTwapOracleTsMs = -1L;
            this.activeCandleStartSec = 0L;
            this.activeCandleEndSec = 0L;
            this.twapOpenPrice = 0.0;
        }
        if (resetStrategy) {
            this.activeStrategy.reset();
        }
    }

    /**
     * Restores persisted cash balance and cumulative realized equity (e.g., when resuming a {@code LIVE} instance
     * across restarts between candles or mid-candle).
     *
     * @param restoredCashUsd   free cash balance in USD
     * @param restoredEquityUsd cumulative realized equity in USD
     */
    public void restoreAccountBalances(double restoredCashUsd, double restoredEquityUsd) {
        if (Double.isFinite(restoredCashUsd) && restoredCashUsd >= 0.0) {
            this.cashBalanceUsd = restoredCashUsd;
        }
        if (Double.isFinite(restoredEquityUsd) && restoredEquityUsd >= 0.0) {
            this.realizedEquityUsd = restoredEquityUsd;
        }
    }

    /**
     * Restores pending on-chain and simulated settlement balances persisted across restarts.
     *
     * @param livePendingMergeUsd        pending {@code LIVE} {@code MERGE} proceeds in USD
     * @param livePendingRedeemByCandle  per-candle pending {@code LIVE} {@code REDEEM} payouts in USD
     * @param unmergedPairedPayoutUsd    deferred unmerged paired payout in USD awaiting post-candle {@code REDEEM}
     * @param queuedSettlementUsd        simulated delayed settlement balance in USD ({@code PAPER})
     * @param settlementBaseTsMs         snapshot timestamp in epoch ms UTC anchoring remaining simulated settlement delay
     */
    public void restorePendingSettlements(
            double livePendingMergeUsd,
            Map<Long, Double> livePendingRedeemByCandle,
            double unmergedPairedPayoutUsd,
            double queuedSettlementUsd,
            long settlementBaseTsMs) {
        this.livePendingMergeUsd = (Double.isFinite(livePendingMergeUsd) && livePendingMergeUsd > EPS)
                ? livePendingMergeUsd : 0.0;
        this.unmergedPairedPayoutUsd = (Double.isFinite(unmergedPairedPayoutUsd) && unmergedPairedPayoutUsd > EPS)
                ? unmergedPairedPayoutUsd : 0.0;
        this.livePendingRedeemByCandle.clear();
        double redeemTotal = 0.0;
        if (livePendingRedeemByCandle != null) {
            for (Map.Entry<Long, Double> entry : livePendingRedeemByCandle.entrySet()) {
                Long candleSec = entry.getKey();
                Double amt = entry.getValue();
                if (candleSec != null && candleSec > 0L && amt != null && Double.isFinite(amt) && amt > EPS) {
                    this.livePendingRedeemByCandle.put(candleSec, amt);
                    redeemTotal += amt;
                }
            }
        }
        this.livePendingRedeemUsd = redeemTotal;
        this.pendingSettlementCount = 0;
        this.queuedSettlementUsd = 0.0;
        if (Double.isFinite(queuedSettlementUsd) && queuedSettlementUsd > EPS) {
            long baseTs = settlementBaseTsMs > 0L
                    ? settlementBaseTsMs
                    : (currentClockMs > 0L ? currentClockMs : System.currentTimeMillis());
            enqueueOrReleaseProceeds(baseTs, redeemSettlementDelayMs, queuedSettlementUsd);
        }
    }

    /** Returns pending {@code LIVE} {@code MERGE} proceeds awaiting on-chain confirmation in USD. */
    public double getLivePendingMergeUsd() {
        return livePendingMergeUsd;
    }

    /** Returns an immutable snapshot of per-candle pending {@code LIVE} {@code REDEEM} payouts in USD. */
    public Map<Long, Double> getLivePendingRedeemByCandleSnapshot() {
        if (livePendingRedeemByCandle.isEmpty()) {
            return Map.of();
        }
        Map<Long, Double> copy = new LinkedHashMap<>();
        for (Map.Entry<Long, Double> entry : livePendingRedeemByCandle.entrySet()) {
            if (entry.getKey() != null && entry.getKey() > 0L
                    && entry.getValue() != null && Double.isFinite(entry.getValue()) && entry.getValue() > EPS) {
                copy.put(entry.getKey(), entry.getValue());
            }
        }
        return Collections.unmodifiableMap(copy);
    }

    /** Returns deferred unmerged paired payout in USD awaiting post-candle {@code REDEEM}. */
    public double getUnmergedPairedPayoutUsd() {
        return unmergedPairedPayoutUsd;
    }

    /** Returns simulated queued settlement proceeds awaiting delayed release in USD. */
    public double getQueuedSettlementUsd() {
        return queuedSettlementUsd;
    }

    /**
     * Restores active candle state, PolyBolt oracle watermarks, balance, and open positions from a persisted
     * runtime snapshot without clearing warm spot indicators.
     *
     * @param candleStartSec          active candle start in epoch seconds UTC
     * @param candleEndSec            active candle end in epoch seconds UTC
     * @param restoredTwapOpen        locked 60s TWAP target price ({@code > 0} if locked)
     * @param restoredSpotPrice       latest observed spot price
     * @param lastTwapOracleTsMs      PolyBolt TWAP oracle timestamp watermark in ms
     * @param lastPriceOracleTsMs     PolyBolt spot oracle timestamp watermark in ms
     * @param upTokenId               UP conditional token ID
     * @param downTokenId             DOWN conditional token ID
     * @param balanceUsd              restored balance in USD (free collateral in {@code LIVE}, realized equity in {@code PAPER})
     * @param balanceIsFreeCollateral {@code true} when {@code balanceUsd} is already net of open positions ({@code LIVE}),
     *                                {@code false} when {@code balanceUsd} is realized equity before open cost ({@code PAPER})
     * @param restoredOpen            open positions belonging to the active candle
     */
    public void restoreActiveCandleSnapshot(
            long candleStartSec,
            long candleEndSec,
            double restoredTwapOpen,
            double restoredSpotPrice,
            long lastTwapOracleTsMs,
            long lastPriceOracleTsMs,
            String upTokenId,
            String downTokenId,
            double balanceUsd,
            boolean balanceIsFreeCollateral,
            List<Position> restoredOpen) {
        updateActiveCandleWindow(candleStartSec, candleEndSec);
        this.twapOpenPrice = (Double.isFinite(restoredTwapOpen) && restoredTwapOpen > 0.0) ? restoredTwapOpen : 0.0;
        if (Double.isFinite(restoredSpotPrice) && restoredSpotPrice > 0.0) {
            this.currentSpotPrice = restoredSpotPrice;
            this.lastChainlinkSpotPrice = restoredSpotPrice;
        }
        setActiveMarketTokens(upTokenId, downTokenId, true);

        clearOpenPositions();
        clearActiveOrdersMap();
        this.reservedBuyUsd = 0.0;
        if (collateralReservationGuard != null && collateralInstanceId != null) {
            collateralReservationGuard.releaseAllForInstance(collateralInstanceId);
        }
        this.reservedSellSharesUp = 0.0;
        this.reservedSellSharesDown = 0.0;
        double openCost = 0.0;
        if (restoredOpen != null) {
            for (Position pos : restoredOpen) {
                if (pos != null) {
                    addOpenPosition(pos);
                    openCost += pos.sizeUsd() + pos.entryFee();
                }
            }
        }
        double cleanBalance = (Double.isFinite(balanceUsd) && balanceUsd >= 0.0) ? balanceUsd : 0.0;
        if (balanceIsFreeCollateral) {
            this.cashBalanceUsd = cleanBalance;
            this.realizedEquityUsd = cleanBalance + openCost;
        } else {
            this.realizedEquityUsd = cleanBalance;
            this.cashBalanceUsd = Math.max(0.0, cleanBalance - openCost);
        }

        if (candleStartSec > 0L && this.twapOpenPrice > 0.0) {
            long boundaryTsMs = candleStartSec * 1_000L;
            advanceClock(boundaryTsMs);
            activeStrategy.onPolymarketCryptoTwap60s(
                    boundaryTsMs, polyBoltSymbol, "restored-state", this.twapOpenPrice, 60, boundaryTsMs);
        }
        if (Double.isFinite(restoredSpotPrice) && restoredSpotPrice > 0.0 && candleStartSec > 0L) {
            long spotTsMs = Math.max(candleStartSec * 1_000L + 1_000L, lastPriceOracleTsMs);
            if (candleEndSec <= 0L || spotTsMs < candleEndSec * 1_000L) {
                advanceClock(spotTsMs);
                activeStrategy.onPolymarketCryptoPrice(
                        spotTsMs, polyBoltSymbol, "restored-state", restoredSpotPrice, spotTsMs);
            }
        }

        if (lastTwapOracleTsMs > this.lastPolyBoltTwapOracleTsMs) {
            this.lastPolyBoltTwapOracleTsMs = lastTwapOracleTsMs;
        }
        if (lastPriceOracleTsMs > this.lastPolyBoltPriceOracleTsMs) {
            this.lastPolyBoltPriceOracleTsMs = lastPriceOracleTsMs;
        }
    }

    /**
     * Replays the currently locked {@code twapOpenPrice} into the active strategy (e.g. after switching modes mid-candle).
     */
    public void replayActiveCandleTargetPriceIfPresent() {
        if (activeCandleStartSec > 0L && twapOpenPrice > 0.0) {
            long durationSec = activeStrategy.getTimeframe().getDurationSeconds();
            long candleEndSec = (activeCandleEndSec > activeCandleStartSec)
                    ? activeCandleEndSec
                    : (activeCandleStartSec + durationSec);
            long boundaryTsMs = activeCandleStartSec * 1_000L;
            long candleEndMs = candleEndSec * 1_000L;
            long deliveryTsMs = Math.max(currentClockMs, boundaryTsMs + 1L);
            if (deliveryTsMs < candleEndMs) {
                advanceClock(deliveryTsMs);
                activeStrategy.onPolymarketCryptoTwap60s(
                        deliveryTsMs, polyBoltSymbol, "restored-state", twapOpenPrice, 60, boundaryTsMs);
            }
        }
    }

    /**
     * Clears expired candle bounds and open positions without resetting warm spot indicators.
     */
    public void clearCandleBounds() {
        this.activeCandleStartSec = 0L;
        this.activeCandleEndSec = 0L;
        this.twapOpenPrice = 0.0;
    }

    /**
     * Updates the active Polymarket conditional token IDs and optionally clears stale previous-market book depth.
     *
     * @param upTokenId   UP ("Yes") conditional token ID
     * @param downTokenId DOWN ("No") conditional token ID
     * @param clearBook   {@code true} to clear existing L2 levels when rotating to a new 15m market
     */
    public void setActiveMarketTokens(String upTokenId, String downTokenId, boolean clearBook) {
        boolean changed = (upTokenId != null && !upTokenId.equals(orderBook.getUpTokenId()))
                || (downTokenId != null && !downTokenId.equals(orderBook.getDownTokenId()));
        if (clearBook) {
            this.orderBookDegradedNotified = false;
            if (changed) {
                orderBook.clear();
                invalidateLatestDispatchedQuote();
            }
        }
        orderBook.setMarketTokenIds(upTokenId, downTokenId);
    }

    /**
     * Invalidates the cached top-of-book quote deduplication state (used when a shared external order book rotates).
     */
    public void invalidateLatestDispatchedQuote() {
        this.latestDispatchedQuote = null;
        this.lastDispatchedMutationVersion = -1L;
        this.lastDispatchedNearBboBandVersion = -1L;
        this.lastDispatchedPeerBidUp = Double.NaN;
        this.lastDispatchedPeerBidDown = Double.NaN;
    }

    @Override
    public ExecutionRouter getExecutionRouter() {
        return this;
    }

    @Override
    public cz.polymarket.bot.domain.Timeframe getTimeframe() {
        return activeStrategy.getTimeframe();
    }

    /**
     * Configures the allocated initial base capital in USD (used for non-compounding sizing across runtime restarts).
     *
     * @param initialCapitalUsd allocated base capital in USD ({@code >= 0.0})
     */
    public void setInitialCapitalUsd(double initialCapitalUsd) {
        if (!Double.isFinite(initialCapitalUsd) || initialCapitalUsd < 0.0) {
            throw new IllegalArgumentException("initialCapitalUsd must be finite and non-negative");
        }
        this.initialCapitalUsd = initialCapitalUsd;
    }

    @Override
    public double getInitialCapitalUsd() {
        return initialCapitalUsd;
    }

    @Override
    public double getAccountBalanceUsd() {
        double localAvailable = Math.max(0.0, cashBalanceUsd - reservedBuyUsd);
        if (collateralReservationGuard != null) {
            return Math.min(localAvailable, Math.max(0.0, collateralReservationGuard.getAvailableGlobalUsd()));
        }
        return localAvailable;
    }

    @Override
    public double getReservedBuyCollateralUsd() {
        return reservedBuyUsd;
    }

    @Override
    public int getOpenOrderCount() {
        return activeOrders.size();
    }

    @Override
    public List<OpenOrder> getOpenOrders() {
        if (activeOrders.isEmpty()) {
            cachedOpenOrdersSnapshot = List.of();
            openOrdersSnapshotDirty = false;
            return cachedOpenOrdersSnapshot;
        }
        if (openOrdersSnapshotDirty) {
            List<OpenOrder> snapshot = new ArrayList<>(activeOrders.size());
            for (TrackedOrder order : activeOrders.values()) {
                snapshot.add(order.toOpenOrder());
            }
            cachedOpenOrdersSnapshot = Collections.unmodifiableList(snapshot);
            openOrdersSnapshotDirty = false;
        }
        return cachedOpenOrdersSnapshot;
    }

    @Override
    public double getOpenShares(TradeDirection side) {
        if (side == TradeDirection.UP) {
            return openUpShares;
        }
        if (side == TradeDirection.DOWN) {
            return openDownShares;
        }
        return 0.0;
    }

    @Override
    public double getOpenPositionVwap(TradeDirection side) {
        if (side == TradeDirection.UP) {
            return openUpShares > EPS ? (openUpCostUsd / openUpShares) : 0.0;
        }
        if (side == TradeDirection.DOWN) {
            return openDownShares > EPS ? (openDownCostUsd / openDownShares) : 0.0;
        }
        return 0.0;
    }

    @Override
    public double getRestingDepthAtTick(TradeDirection side, boolean isBid, int tick) {
        if (side == null || side == TradeDirection.NO_TRADE) {
            return 0.0;
        }
        return orderBook.getRestingDepthAtTick(side == TradeDirection.UP, isBid, tick);
    }

    @Override
    public double getPeerRestingDepthAtTick(TradeDirection side, boolean isBid, int tick) {
        if (side == null || side == TradeDirection.NO_TRADE || tick < 0 || tick > PolymarketOrderBook.MAX_TICK) {
            return 0.0;
        }
        boolean isUp = side == TradeDirection.UP;
        double raw = orderBook.getRestingDepthAtTick(isUp, isBid, tick);
        PolymarketOrderBook.OwnDepthLookup ownLookup = resolvePeerOwnDepthLookup();
        if (ownLookup != null && raw > EPS) {
            boolean mappedUpBid = isUp ? isBid : !isBid;
            int mappedUpTick = isUp ? tick : (PolymarketOrderBook.MAX_TICK - tick);
            return Math.max(0.0, raw - ownLookup.getOwnRestingSharesOnUpBook(mappedUpBid, mappedUpTick));
        }
        return raw;
    }

    @Override
    public double getPeerBestBid(TradeDirection side) {
        if (side == null || side == TradeDirection.NO_TRADE) {
            return 0.0;
        }
        if (orderBook.getLastUpdateTimeMs() <= 0L && orderBook.getMutationVersion() == 0L) {
            return Double.NaN;
        }
        return orderBook.getPeerBestBid(side == TradeDirection.UP, resolvePeerOwnDepthLookup());
    }

    @Override
    public long getLastBookServerTimestampMs(TradeDirection side) {
        if (side == null || side == TradeDirection.NO_TRADE) {
            return -1L;
        }
        return orderBook.getLastServerTimestampMs(side == TradeDirection.UP);
    }

    @Override
    public long getLastClobTradeServerTimestampMs() {
        return orderBook.getLastTradeServerTimestampMs();
    }

    @Override
    public long getLastClobTradeReceiptTimestampMs() {
        return orderBook.getLastTradeReceiptTimestampMs();
    }

    @Override
    public long getOrderBookMutationVersion() {
        return orderBook.getMutationVersion();
    }

    @Override
    public boolean isOrderBookHealthy() {
        long nowMs = currentClockMs;
        long effectiveDepthAgeMs = maxQuoteAgeMs > 0L ? maxQuoteAgeMs : DEFAULT_BOOK_HEALTH_MAX_DEPTH_AGE_MS;
        return orderBook.isHealthyForTrading(
                nowMs,
                effectiveDepthAgeMs,
                DEFAULT_BOOK_HEALTH_MAX_SERVER_LAG_MS,
                DEFAULT_BOOK_HEALTH_MAX_HINT_DIVERGENCE_TICKS,
                DEFAULT_BOOK_HEALTH_EMPTY_BOOK_PERSIST_MS);
    }

    @Override
    public double computePeerBookImbalance(
            TradeDirection side,
            int windowTicks,
            double decayTicks,
            double priorShares) {
        if (side == null || side == TradeDirection.NO_TRADE) {
            return 0.0;
        }
        return orderBook.computeDecayedBookImbalance(
                side == TradeDirection.UP, windowTicks, decayTicks, priorShares, resolvePeerOwnDepthLookup());
    }

    private PolymarketOrderBook.OwnDepthLookup resolvePeerOwnDepthLookup() {
        if (externalLiveOwnUpDepthLookup != null) {
            return externalLiveOwnUpDepthLookup;
        }
        return (executionGateway != null
                && !executionGateway.isSimulated()
                && !activeOrders.isEmpty())
                ? liveOwnUpDepthLookup
                : null;
    }

    /**
     * Sums this engine's own acknowledged resting shares mapped onto the canonical {@code UP} book
     * at {@code (isUpBid, upTick)} with zero heap allocations on the hot path.
     *
     * @param isUpBid {@code true} for canonical UP bid, {@code false} for canonical UP ask
     * @param upTick  canonical 1-bps UP tick in {@code [0, 10_000]}
     * @return total acknowledged resting shares at {@code upTick}
     */
    public double sumOwnRestingSharesOnUpBook(boolean isUpBid, int upTick) {
        if (activeOrders.isEmpty()) {
            return 0.0;
        }
        List<OpenOrder> orders = getOpenOrders();
        double own = 0.0;
        for (int i = 0, n = orders.size(); i < n; i++) {
            OpenOrder order = orders.get(i);
            if (order.status() == OpenOrder.OrderStatus.PENDING_NEW || order.remainingShares() <= EPS) {
                continue;
            }
            boolean orderIsUp = order.side() == TradeDirection.UP;
            boolean mapsToUpBid = orderIsUp ? order.isBuy() : !order.isBuy();
            if (mapsToUpBid != isUpBid) {
                continue;
            }
            int orderTick = PolymarketOrderBook.priceToTick(order.limitPrice());
            int mappedUpTick = orderIsUp ? orderTick : (PolymarketOrderBook.MAX_TICK - orderTick);
            if (mappedUpTick == upTick) {
                own += order.remainingShares();
            }
        }
        return own;
    }

    @Override
    public double getPendingSettlementUsd() {
        return queuedSettlementUsd + livePendingMergeUsd + livePendingRedeemUsd + unmergedPairedPayoutUsd;
    }

    @Override
    public double getAvailableSharesToSell(TradeDirection side) {
        if (side == null || side == TradeDirection.NO_TRADE) {
            return 0.0;
        }
        return Math.max(0.0, getOpenShares(side) - getReservedSellShares(side));
    }

    /** Returns cumulative realized account equity ({@code initialBalance + sum(realizedNetPnl)}). */
    public double getRealizedEquityUsd() {
        return realizedEquityUsd;
    }

    /** Returns free cash balance in USD (after subtracting open position costs, before in-flight reservations). */
    public double getCashBalanceUsd() {
        return cashBalanceUsd;
    }

    @Override
    public double estimateBuyFillableShares(TradeDirection side, double limitPrice) {
        if (side == null || side == TradeDirection.NO_TRADE) {
            return 0.0;
        }
        return orderBook.estimateBuyFillableShares(side == TradeDirection.UP, limitPrice, resolvePeerOwnDepthLookup());
    }

    @Override
    public double estimateBuyFillVwap(TradeDirection side, double requestedShares, double limitPrice) {
        if (side == null || side == TradeDirection.NO_TRADE) {
            return Double.NaN;
        }
        return orderBook.estimateBuyFillVwap(
                side == TradeDirection.UP, requestedShares, limitPrice, resolvePeerOwnDepthLookup());
    }

    @Override
    public void refreshAccountBalance() {
        if (!warmupMode && tradeLifecycleListener != null) {
            tradeLifecycleListener.onBalanceRefreshRequested();
        }
    }

    /**
     * Ingests a Kraken Spot {@code USDT/USD} peg trade into all active {@link SpotFeedIndicator}s.
     *
     * @param arrivalTimestampMs effective arrival timestamp in milliseconds UTC
     * @param usdtUsdPrice       trade price
     */
    public void onKrakenUsdtUsdTrade(long arrivalTimestampMs, double usdtUsdPrice) {
        advanceClock(arrivalTimestampMs);
        spotFeedDispatcher.dispatchUsdtUsdTrade(arrivalTimestampMs, usdtUsdPrice);
    }

    /**
     * Ingests a Binance Spot {@code <ASSET>USDT} trade directly into active {@link SpotFeedIndicator}s and dispatches updates.
     *
     * @param arrivalTimestampMs effective arrival timestamp in milliseconds UTC
     * @param usdtPrice          trade price in USDT
     * @param quantity           base-asset trade quantity
     * @param isTakerBuy         {@code true} when buyer is aggressor ({@code !isBuyerMaker})
     */
    public void onBinanceUsdtTrade(long arrivalTimestampMs, double usdtPrice, double quantity, boolean isTakerBuy) {
        advanceClock(arrivalTimestampMs);
        spotFeedDispatcher.dispatchBinanceUsdtTrade(arrivalTimestampMs, usdtPrice, quantity, isTakerBuy, polyBoltSymbol);
    }

    /**
     * Ingests a Coinbase Spot {@code <ASSET>USD} trade directly into active {@link SpotFeedIndicator}s and dispatches updates.
     *
     * @param arrivalTimestampMs effective arrival timestamp in milliseconds UTC
     * @param usdPrice           trade price in USD
     * @param quantity           base-asset trade quantity
     * @param isTakerBuy         {@code true} when buyer is aggressor
     */
    public void onCoinbaseUsdTrade(long arrivalTimestampMs, double usdPrice, double quantity, boolean isTakerBuy) {
        advanceClock(arrivalTimestampMs);
        spotFeedDispatcher.dispatchCoinbaseUsdTrade(arrivalTimestampMs, usdPrice, quantity, isTakerBuy, polyBoltSymbol);
    }

    /**
     * Ingests a Kraken Spot {@code <ASSET>USD} trade directly into active {@link SpotFeedIndicator}s and dispatches updates.
     *
     * @param arrivalTimestampMs effective arrival timestamp in milliseconds UTC
     * @param usdPrice           trade price in USD
     * @param quantity           base-asset trade quantity
     * @param isTakerBuy         {@code true} when buyer is aggressor
     */
    public void onKrakenUsdTrade(long arrivalTimestampMs, double usdPrice, double quantity, boolean isTakerBuy) {
        advanceClock(arrivalTimestampMs);
        spotFeedDispatcher.dispatchKrakenUsdTrade(arrivalTimestampMs, usdPrice, quantity, isTakerBuy, polyBoltSymbol);
    }

    @Override
    public void onSpotTwap(long timestampMs, String symbolArg, double spotPrice, double twap60sPrice) {
        advanceClock(timestampMs);
        this.currentSpotPrice = spotPrice;
        this.currentTwap60sPrice = twap60sPrice;
        if (activeStrategy instanceof SpotTwapListener listener) {
            listener.onSpotTwap(timestampMs, symbolArg != null ? symbolArg : polyBoltSymbol, spotPrice, twap60sPrice);
        }
    }

    @Override
    public void onFastSpotMicro(
            long timestampMs,
            String symbolArg,
            double fastDirectUsd,
            double signedOfi1s,
            double syncMove500Usd) {
        advanceClock(timestampMs);
        if (currentSpotPrice <= 0.0) {
            this.currentSpotPrice = fastDirectUsd;
        }
        if (activeStrategy instanceof FastSpotMicroListener listener) {
            listener.onFastSpotMicro(
                    timestampMs, symbolArg != null ? symbolArg : polyBoltSymbol, fastDirectUsd, signedOfi1s, syncMove500Usd);
        }
    }

    @Override
    public void onSpotVolatility(
            long timestampMs,
            String symbolArg,
            double sigma1sUsd,
            double rollingRangeUsd,
            double rollingWhipsawUsd) {
        advanceClock(timestampMs);
        if (activeStrategy instanceof SpotVolatilityIndicatorListener listener) {
            listener.onSpotVolatility(
                    timestampMs, symbolArg != null ? symbolArg : polyBoltSymbol, sigma1sUsd, rollingRangeUsd, rollingWhipsawUsd);
        }
    }

    @Override
    public void onSpotFlowToxicity(
            long timestampMs,
            String symbolArg,
            double crossVenueLeadUsd,
            double signedOfi5s,
            double signedToxicSurge) {
        advanceClock(timestampMs);
        if (activeStrategy instanceof SpotFlowToxicityListener listener) {
            listener.onSpotFlowToxicity(
                    timestampMs,
                    symbolArg != null ? symbolArg : polyBoltSymbol,
                    crossVenueLeadUsd,
                    signedOfi5s,
                    signedToxicSurge);
        }
    }

    /**
     * Processes a PolyBolt {@code price.crypto} 1s Chainlink oracle price update with strict monotonic
     * {@code oracleTimestampMs} deduplication identical across {@code LIVE}, {@code PAPER}, and {@code BACKTEST}.
     *
     * @param receiptTimestampMs local receipt timestamp in epoch milliseconds UTC
     * @param tickSymbol         PolyBolt symbol (e.g. {@code "btcusd"})
     * @param source             oracle source (e.g. {@code "chainlink"})
     * @param price              full-accuracy oracle spot price in USD
     * @param oracleTimestampMs  Chainlink oracle source timestamp in epoch milliseconds UTC
     * @return {@code true} if accepted, {@code false} if filtered as duplicate/stale
     */
    public boolean onPolyBoltCryptoPrice(
            long receiptTimestampMs,
            String tickSymbol,
            String source,
            double price,
            long oracleTimestampMs) {
        if (!Double.isFinite(price) || price <= 0.0) {
            return false;
        }
        if (oracleTimestampMs > 0L) {
            if (oracleTimestampMs <= lastPolyBoltPriceOracleTsMs) {
                return false;
            }
            lastPolyBoltPriceOracleTsMs = oracleTimestampMs;
            if (!warmupMode
                    && receiptTimestampMs > 0L
                    && (receiptTimestampMs - oracleTimestampMs) > MAX_POLYBOLT_REPLAY_LAG_MS) {
                return false;
            }
        }
        advanceClock(receiptTimestampMs);
        this.lastChainlinkSpotPrice = price;
        this.currentSpotPrice = price;
        if (!warmupMode && activeCandleStartSec == 0L && receiptTimestampMs > 0L) {
            long durationSeconds = activeStrategy.getTimeframe().getDurationSeconds();
            long candleSec = ((receiptTimestampMs / 1_000L) / durationSeconds) * durationSeconds;
            updateActiveCandleWindow(candleSec, candleSec + durationSeconds);
        }
        activeStrategy.onPolymarketCryptoPrice(
                receiptTimestampMs,
                tickSymbol != null ? tickSymbol : polyBoltSymbol,
                source != null ? source : "chainlink",
                price,
                oracleTimestampMs
        );
        return true;
    }

    /**
     * Processes a PolyBolt {@code price.crypto.twap} 60s Chainlink TWAP update with strict monotonic
     * {@code oracleTimestampMs} deduplication and automatic 15m candle cycle rollover/settlement.
     *
     * @param receiptTimestampMs local receipt timestamp in epoch milliseconds UTC
     * @param tickSymbol         PolyBolt symbol (e.g. {@code "btcusd"})
     * @param source             oracle source (e.g. {@code "chainlink"})
     * @param twapPrice          full-accuracy 60s TWAP price in USD
     * @param windowSeconds      TWAP window length in seconds (typically {@code 60})
     * @param oracleTimestampMs  Chainlink oracle source timestamp in epoch milliseconds UTC
     * @return {@code true} if accepted, {@code false} if filtered as duplicate/stale
     */
    public boolean onPolyBoltCryptoTwap60s(
            long receiptTimestampMs,
            String tickSymbol,
            String source,
            double twapPrice,
            int windowSeconds,
            long oracleTimestampMs) {
        if (!Double.isFinite(twapPrice) || twapPrice <= 0.0) {
            return false;
        }
        if (oracleTimestampMs > 0L) {
            if (oracleTimestampMs <= lastPolyBoltTwapOracleTsMs) {
                return false;
            }
            lastPolyBoltTwapOracleTsMs = oracleTimestampMs;
        }
        advanceClock(receiptTimestampMs);
        this.lastChainlinkTwapPrice = twapPrice;
        this.currentTwap60sPrice = twapPrice;

        long durationSeconds = activeStrategy.getTimeframe().getDurationSeconds();
        long effectiveTimeMs = oracleTimestampMs > 0L ? oracleTimestampMs : receiptTimestampMs;
        long effectiveSec = effectiveTimeMs / 1_000L;
        long candleStartSec = (effectiveSec / durationSeconds) * durationSeconds;
        long offsetFromBoundaryMs = Math.max(0L, effectiveTimeMs - (candleStartSec * 1_000L));

        if (!warmupMode) {
            if (activeCandleStartSec > 0L && candleStartSec < activeCandleStartSec) {
                activeStrategy.onPolymarketCryptoTwap60s(
                        receiptTimestampMs,
                        tickSymbol != null ? tickSymbol : polyBoltSymbol,
                        source != null ? source : "chainlink",
                        twapPrice,
                        windowSeconds,
                        oracleTimestampMs
                );
                return true;
            }
            if (activeCandleStartSec > 0L && candleStartSec > activeCandleStartSec) {
                long expectedPrevCandleStart = candleStartSec - durationSeconds;
                if (activeCandleStartSec == expectedPrevCandleStart
                        && offsetFromBoundaryMs <= MAX_BOUNDARY_TWAP_OFFSET_MS
                        && twapOpenPrice > 0.0) {
                    TradeDirection outcome = twapPrice >= twapOpenPrice ? TradeDirection.UP : TradeDirection.DOWN;
                    resolveCandle(outcome, twapPrice, receiptTimestampMs);
                } else {
                    Log.warnf("Deferring candle resolution for intervalStart=%d (newCandleStart=%d, offsetMs=%d, twapOpen=%.2f): awaiting authoritative Gamma outcome",
                            activeCandleStartSec, candleStartSec, offsetFromBoundaryMs, twapOpenPrice);
                    deferMissedRolloverCandle();
                }
                updateActiveCandleWindow(candleStartSec, candleStartSec + durationSeconds);
                twapOpenPrice = offsetFromBoundaryMs <= MAX_BOUNDARY_TWAP_OFFSET_MS ? twapPrice : 0.0;
            } else if (activeCandleStartSec == 0L) {
                updateActiveCandleWindow(candleStartSec, candleStartSec + durationSeconds);
                twapOpenPrice = offsetFromBoundaryMs <= MAX_BOUNDARY_TWAP_OFFSET_MS ? twapPrice : 0.0;
            } else if (twapOpenPrice <= 0.0 && offsetFromBoundaryMs <= MAX_BOUNDARY_TWAP_OFFSET_MS) {
                twapOpenPrice = twapPrice;
            }
        }

        activeStrategy.onPolymarketCryptoTwap60s(
                receiptTimestampMs,
                tickSymbol != null ? tickSymbol : polyBoltSymbol,
                source != null ? source : "chainlink",
                twapPrice,
                windowSeconds,
                oracleTimestampMs
        );
        return true;
    }

    /**
     * Explicitly starts or transitions into a known 15m candle cycle (used by {@code BACKTEST} metadata or
     * {@code PolymarketLifecycleCoordinator} in {@code bot}).
     *
     * @param candleStartSec candle start in epoch seconds UTC
     * @param candleEndSec   candle end in epoch seconds UTC
     * @param targetTwapOpen known opening 60s TWAP target price ({@code > 0} if known, {@code 0.0} otherwise)
     * @param upTokenId      active UP conditional token ID
     * @param downTokenId    active DOWN conditional token ID
     * @param clearBook      {@code true} to clear orderbook levels when rotating markets
     */
    public void beginCandleCycle(
            long candleStartSec,
            long candleEndSec,
            double targetTwapOpen,
            String upTokenId,
            String downTokenId,
            boolean clearBook) {
        updateActiveCandleWindow(candleStartSec, candleEndSec);
        if (targetTwapOpen > 0.0 && Double.isFinite(targetTwapOpen)) {
            this.twapOpenPrice = targetTwapOpen;
        } else if (clearBook) {
            this.twapOpenPrice = 0.0;
        }
        setActiveMarketTokens(upTokenId, downTokenId, clearBook);
    }

    /**
     * Rolls the active candle window forward on market rotation when live PolyBolt {@code price.crypto.twap}
     * boundary ticks are unavailable. Defers any open positions from the ended candle into the authoritative
     * Gamma reconciliation queue, clears {@code twapOpenPrice} so the new candle accepts its Gamma
     * {@code priceToBeat}, and switches the active orderbook tokens.
     *
     * @param nextCandleStartSec next candle start in epoch seconds UTC
     * @param nextCandleEndSec   next candle end in epoch seconds UTC
     * @param upTokenId          next UP conditional token ID
     * @param downTokenId        next DOWN conditional token ID
     * @param nowMs              current timestamp in epoch milliseconds UTC
     */
    public void rolloverCandleCycleForMarketRotation(
            long nextCandleStartSec,
            long nextCandleEndSec,
            String upTokenId,
            String downTokenId,
            long nowMs) {
        if (activeCandleStartSec == 0L) {
            beginCandleCycle(nextCandleStartSec, nextCandleEndSec, 0.0, upTokenId, downTokenId, true);
            return;
        }
        if (nextCandleStartSec > activeCandleStartSec) {
            advanceClock(nowMs);
            deferMissedRolloverCandle();
            this.twapOpenPrice = 0.0;
            updateActiveCandleWindow(nextCandleStartSec, nextCandleEndSec);
        }
        setActiveMarketTokens(upTokenId, downTokenId, true);
    }

    /**
     * Applies an authoritative target price (such as Gamma {@code eventMetadata.priceToBeat})
     * to the active candle cycle and replays it into the active strategy with zero boundary offset.
     * Ignored if the engine is already on a different candle cycle.
     *
     * @param candleStartSec     expected candle start timestamp in epoch seconds UTC
     * @param authoritativePrice authoritative USD strike price
     * @param nowMs              current timestamp in epoch milliseconds UTC
     * @return {@code true} if applied to the matching candle, {@code false} if rejected as invalid or stale
     */
    public boolean applyAuthoritativeTargetPrice(long candleStartSec, double authoritativePrice, long nowMs) {
        if (candleStartSec <= 0L || !Double.isFinite(authoritativePrice) || authoritativePrice <= 0.0) {
            return false;
        }
        if (activeCandleStartSec > 0L && activeCandleStartSec != candleStartSec) {
            return false;
        }
        long durationSec = activeStrategy.getTimeframe().getDurationSeconds();
        long candleEndSec = (activeCandleStartSec == candleStartSec && activeCandleEndSec > candleStartSec)
                ? activeCandleEndSec
                : (candleStartSec + durationSec);
        long boundaryTsMs = candleStartSec * 1_000L;
        long candleEndMs = candleEndSec * 1_000L;
        long deliveryTsMs = Math.max(Math.max(nowMs, currentClockMs), boundaryTsMs + 1L);
        if (deliveryTsMs >= candleEndMs) {
            return false;
        }
        if (activeCandleStartSec == 0L) {
            updateActiveCandleWindow(candleStartSec, candleEndSec);
        }
        this.twapOpenPrice = authoritativePrice;
        advanceClock(deliveryTsMs);
        activeStrategy.onPolymarketCryptoTwap60s(
                deliveryTsMs, polyBoltSymbol, "gamma-api", authoritativePrice, 60, boundaryTsMs);
        return true;
    }

    private void updateActiveCandleWindow(long candleStartSec, long candleEndSec) {
        this.activeCandleStartSec = candleStartSec;
        this.activeCandleEndSec = candleEndSec;
        if (!this.explicitTakerFeeRate) {
            this.takerFeeRate = PolymarketFeeSchedule.resolveDefaultTakerFeeRate(candleStartSec);
        }
    }

    /**
     * Evaluates the current {@link PolymarketOrderBook} state after a batch of mutations, enforcing
     * {@code maxQuoteAgeMs} freshness and {@link OrderBookQuote#hasSameExecutableState(OrderBookQuote)}
     * deduplication before notifying {@link TradingStrategy#onOrderBookQuote(OrderBookQuote)}.
     *
     * @param evalTimestampMs evaluation timestamp in epoch milliseconds UTC
     */
    public void onOrderBookUpdated(long evalTimestampMs) {
        advanceClock(evalTimestampMs);
        long depthTs = orderBook.getLastDepthUpdateTimeMs();
        long bookTs = depthTs > 0L ? depthTs : orderBook.getLastUpdateTimeMs();
        long nowMs = currentClockMs > 0L ? currentClockMs : evalTimestampMs;
        if (bookTs > 0L && nowMs >= bookTs) {
            long ageMs = nowMs - bookTs;
            this.lastQuoteAgeMs = ageMs;
            if (ageMs > maxQuoteAgeMsObserved) {
                maxQuoteAgeMsObserved = ageMs;
            }
            if (maxQuoteAgeMs > 0L && ageMs > maxQuoteAgeMs) {
                staleQuotesSkipped++;
                notifyOrderBookDegradedIfNeeded(nowMs);
                return;
            }
        }

        long effectiveDepthAgeMs = maxQuoteAgeMs > 0L ? maxQuoteAgeMs : DEFAULT_BOOK_HEALTH_MAX_DEPTH_AGE_MS;
        if (!orderBook.isHealthyForTrading(
                nowMs,
                effectiveDepthAgeMs,
                DEFAULT_BOOK_HEALTH_MAX_SERVER_LAG_MS,
                DEFAULT_BOOK_HEALTH_MAX_HINT_DIVERGENCE_TICKS,
                DEFAULT_BOOK_HEALTH_EMPTY_BOOK_PERSIST_MS)) {
            if (orderBook.getLastDepthUpdateTimeMs() > 0L || orderBook.getLastUpdateTimeMs() > 0L) {
                degradedOrderBookSkips++;
                notifyOrderBookDegradedIfNeeded(nowMs);
            }
            return;
        }

        this.orderBookDegradedNotified = false;
        OrderBookQuote nextQuote = orderBook.toOrderBookQuoteOrNull(evalTimestampMs > 0L ? evalTimestampMs : bookTs);
        if (nextQuote == null) {
            return;
        }
        dispatchOrderBookQuoteIfChanged(nextQuote);
    }

    private void notifyOrderBookDegradedIfNeeded(long timestampMs) {
        if (!orderBookDegradedNotified) {
            orderBookDegradedNotified = true;
            invalidateLatestDispatchedQuote();
            activeStrategy.onOrderBookDegraded(timestampMs);
        }
    }

    private void dispatchOrderBookQuoteIfChanged(OrderBookQuote nextQuote) {
        long currentMutationVersion = orderBook.getMutationVersion();
        if (activeStrategy.requiresAllBookMutations()) {
            if (latestDispatchedQuote != null && currentMutationVersion == lastDispatchedMutationVersion) {
                return;
            }
            this.latestDispatchedQuote = nextQuote;
            this.lastDispatchedMutationVersion = currentMutationVersion;
            this.lastDispatchedNearBboBandVersion = orderBook.getNearBboBandVersion();
            this.lastDispatchedPeerBidUp = Double.NaN;
            this.lastDispatchedPeerBidDown = Double.NaN;
            activeStrategy.onOrderBookQuote(nextQuote);
            return;
        }
        long currentBandVersion = orderBook.getNearBboBandVersion();
        PolymarketOrderBook.OwnDepthLookup peerOwnLookup = resolvePeerOwnDepthLookup();
        double peerBidUp = peerOwnLookup != null ? orderBook.getPeerBestBid(true, peerOwnLookup) : nextQuote.bestBidUp();
        double peerBidDown = peerOwnLookup != null ? orderBook.getPeerBestBid(false, peerOwnLookup) : nextQuote.bestBidDown();
        if (nextQuote.hasSameExecutableState(latestDispatchedQuote)
                && currentBandVersion == lastDispatchedNearBboBandVersion
                && Math.abs(peerBidUp - lastDispatchedPeerBidUp) <= 1e-6
                && Math.abs(peerBidDown - lastDispatchedPeerBidDown) <= 1e-6) {
            return;
        }
        this.latestDispatchedQuote = nextQuote;
        this.lastDispatchedMutationVersion = currentMutationVersion;
        this.lastDispatchedNearBboBandVersion = currentBandVersion;
        this.lastDispatchedPeerBidUp = peerBidUp;
        this.lastDispatchedPeerBidDown = peerBidDown;
        activeStrategy.onOrderBookQuote(nextQuote);
    }

    /**
     * Directly forwards an explicit {@link OrderBookQuote} (for synthetic tests or external callers),
     * enforcing {@code maxQuoteAgeMs} freshness, seeding top-of-book L2 levels in {@link PolymarketOrderBook},
     * and applying executable-state deduplication.
     *
     * @param quote order book quote
     */
    public void onDirectOrderBookQuote(OrderBookQuote quote) {
        if (quote == null) {
            return;
        }
        if (quote.timestampMs() > 0L) {
            advanceClock(quote.timestampMs());
            long ageMs = Math.max(0L, currentClockMs - quote.timestampMs());
            this.lastQuoteAgeMs = ageMs;
            if (ageMs > maxQuoteAgeMsObserved) {
                maxQuoteAgeMsObserved = ageMs;
            }
            if (maxQuoteAgeMs > 0L && ageMs > maxQuoteAgeMs) {
                staleQuotesSkipped++;
                return;
            }
        }
        seedOrderBookFromDirectQuote(quote);
        if (quote.hasSameExecutableState(latestDispatchedQuote)) {
            return;
        }
        this.latestDispatchedQuote = quote;
        this.lastDispatchedMutationVersion = orderBook.getMutationVersion();
        this.lastDispatchedNearBboBandVersion = orderBook.getNearBboBandVersion();
        this.lastDispatchedPeerBidUp = quote.bestBidUp();
        this.lastDispatchedPeerBidDown = quote.bestBidDown();
        activeStrategy.onOrderBookQuote(quote);
    }

    private void seedOrderBookFromDirectQuote(OrderBookQuote quote) {
        orderBook.clearConsumedLiquidity();
        orderBook.clearSideForSnapshot(true);
        int bidUpTick = PolymarketOrderBook.priceToTick(quote.bestBidUp());
        int askUpTick = PolymarketOrderBook.priceToTick(quote.bestAskUp());
        if (bidUpTick > 0) {
            orderBook.setSnapshotLevel(true, true, bidUpTick, 100.0);
        }
        if (askUpTick > 0) {
            orderBook.setSnapshotLevel(true, false, askUpTick, 100.0);
        }
        orderBook.finishBookSnapshot(true, quote.timestampMs());

        orderBook.clearSideForSnapshot(false);
        int bidDownTick = PolymarketOrderBook.priceToTick(quote.bestBidDown());
        int askDownTick = PolymarketOrderBook.priceToTick(quote.bestAskDown());
        if (bidDownTick > 0) {
            orderBook.setSnapshotLevel(false, true, bidDownTick, 100.0);
        }
        if (askDownTick > 0) {
            orderBook.setSnapshotLevel(false, false, askDownTick, 100.0);
        }
        orderBook.finishBookSnapshot(false, quote.timestampMs());
    }

    @Override
    public void submitOrder(OrderCommand command) {
        OrderExecutionGateway.BatchOrderItem prepared = prepareOrderSubmission(command);
        if (prepared == null) {
            return;
        }
        long submitTs = currentClockMs > 0L ? currentClockMs : System.currentTimeMillis();
        if (executionGateway != null) {
            executionGateway.executeOrder(
                    prepared.command(),
                    prepared.side(),
                    prepared.isBuy(),
                    prepared.limitPriceMc(),
                    prepared.normalizedShares(),
                    submitTs);
        }
    }

    @Override
    public void submitOrders(List<OrderCommand> commands) {
        if (commands == null || commands.isEmpty()) {
            return;
        }
        if (commands.size() == 1) {
            submitOrder(commands.getFirst());
            return;
        }
        List<OrderExecutionGateway.BatchOrderItem> preparedBatch = new ArrayList<>(commands.size());
        for (int i = 0, n = commands.size(); i < n; i++) {
            OrderExecutionGateway.BatchOrderItem item = prepareOrderSubmission(commands.get(i));
            if (item != null) {
                preparedBatch.add(item);
            }
        }
        if (preparedBatch.isEmpty() || executionGateway == null) {
            return;
        }
        long submitTs = currentClockMs > 0L ? currentClockMs : System.currentTimeMillis();
        if (preparedBatch.size() == 1) {
            OrderExecutionGateway.BatchOrderItem single = preparedBatch.getFirst();
            executionGateway.executeOrder(
                    single.command(),
                    single.side(),
                    single.isBuy(),
                    single.limitPriceMc(),
                    single.normalizedShares(),
                    submitTs);
        } else {
            executionGateway.executeOrdersBatch(Collections.unmodifiableList(preparedBatch), submitTs);
        }
    }

    private OrderExecutionGateway.BatchOrderItem prepareOrderSubmission(OrderCommand command) {
        if (command == null || !tradingEnabled || warmupMode) {
            return null;
        }
        long submitTs = currentClockMs > 0L ? currentClockMs : System.currentTimeMillis();
        flushMaturedSettlements();
        if (activeOrders.containsKey(command.clientOrderId())) {
            ordersRejectedLocal++;
            activeStrategy.onExecutionReport(new ExecutionReport(
                    command.clientOrderId(),
                    "",
                    "REJECTED",
                    BigDecimal.ZERO,
                    BigDecimal.ZERO,
                    submitTs,
                    "Duplicate clientOrderId",
                    false
            ));
            return null;
        }

        boolean isBuy = "BUY".equalsIgnoreCase(command.side());
        boolean isUp = orderBook.isUpToken(command.token());
        TradeDirection side = isUp ? TradeDirection.UP : TradeDirection.DOWN;
        int limitPriceMc = Math.clamp((int) Math.round(command.price().doubleValue() * 1_000.0), 1, 999);

        if (isBuy) {
            long wholeShares = Math.max(0L, Math.round(command.size().doubleValue()));
            boolean requiresDollarNotional = command.orderType() != OrderType.GTC_POST_ONLY;
            if (wholeShares <= 0L
                    || (enforceClobMinimums && (wholeShares < MIN_CLOB_BUY_SHARES
                    || (requiresDollarNotional && (wholeShares * limitPriceMc) < MIN_CLOB_BUY_MC_SHARES)))) {
                ordersRejectedLocal++;
                String reason = requiresDollarNotional
                        ? "Order below Polymarket minimum (5 shares and $1.00 notional)"
                        : "Order below Polymarket minimum (5 shares)";
                activeStrategy.onExecutionReport(new ExecutionReport(
                        command.clientOrderId(), "", "REJECTED", BigDecimal.ZERO, BigDecimal.ZERO,
                        submitTs, reason, false));
                return null;
            }

            double limitPrice = limitPriceMc * 1e-3;
            double worstFeeRate = command.orderType() == OrderType.GTC_POST_ONLY
                    ? Math.max(0.0, makerFeeRate)
                    : Math.max(takerFeeRate, Math.max(0.0, makerFeeRate));
            double worstFee = PolymarketFeeSchedule.computeFeeUsd(wholeShares, limitPrice, worstFeeRate);
            double requiredCollateralUsd = wholeShares * limitPrice + worstFee;
            double availableUsd = cashBalanceUsd - reservedBuyUsd;
            if (availableUsd + 1e-6 < requiredCollateralUsd) {
                ordersRejectedLocal++;
                if (Log.isDebugEnabled()) {
                    Log.debugf("Rejected BUY %s: available=$%.2f < required=$%.2f",
                            command.clientOrderId(), availableUsd, requiredCollateralUsd);
                }
                activeStrategy.onExecutionReport(new ExecutionReport(
                        command.clientOrderId(), "", "REJECTED", BigDecimal.ZERO, BigDecimal.ZERO,
                        submitTs, "Insufficient balance", false));
                return null;
            }
            if (collateralReservationGuard != null && collateralInstanceId != null
                    && !collateralReservationGuard.tryReserveBuyCollateral(collateralInstanceId, requiredCollateralUsd)) {
                ordersRejectedLocal++;
                if (Log.isDebugEnabled()) {
                    Log.debugf("Rejected BUY %s: shared wallet available=$%.2f < required=$%.2f",
                            command.clientOrderId(), collateralReservationGuard.getAvailableGlobalUsd(), requiredCollateralUsd);
                }
                activeStrategy.onExecutionReport(new ExecutionReport(
                        command.clientOrderId(), "", "REJECTED", BigDecimal.ZERO, BigDecimal.ZERO,
                        submitTs, "Insufficient shared wallet balance", false));
                return null;
            }

            double pUp = activeStrategy.getLastModelProbabilityUp();
            double marketRef = command.orderType() == OrderType.GTC_POST_ONLY
                    ? resolveCurrentMarketMid(side, limitPrice)
                    : resolveCurrentMarketAsk(side, limitPrice);
            double modelProbSide = (Double.isFinite(pUp) && pUp > 0.0 && pUp < 1.0)
                    ? (side == TradeDirection.UP ? pUp : (1.0 - pUp))
                    : Double.NaN;

            long candleSec = activeCandleStartSec > 0L
                    ? activeCandleStartSec
                    : ((submitTs / 1_000L) / activeStrategy.getTimeframe().getDurationSeconds())
                    * activeStrategy.getTimeframe().getDurationSeconds();

            TrackedOrder tracked = new TrackedOrder(
                    command, side, true, limitPriceMc, wholeShares, requiredCollateralUsd, 0.0,
                    modelProbSide, marketRef, candleSec, submitTs);
            reservedBuyUsd += requiredCollateralUsd;
            activeOrders.put(command.clientOrderId(), tracked);
            openOrdersSnapshotDirty = true;
            ordersSubmitted++;

            return new OrderExecutionGateway.BatchOrderItem(command, side, true, limitPriceMc, wholeShares);
        } else {
            double availableSellShares = getAvailableSharesToSell(side);
            if (availableSellShares <= EPS) {
                ordersRejectedLocal++;
                activeStrategy.onExecutionReport(new ExecutionReport(
                        command.clientOrderId(), "", "REJECTED", BigDecimal.ZERO, BigDecimal.ZERO,
                        submitTs, "Insufficient available shares", false));
                return null;
            }
            double sellShares = Math.min(availableSellShares, command.size().doubleValue());
            long candleSec = activeCandleStartSec;
            TrackedOrder tracked = new TrackedOrder(
                    command, side, false, limitPriceMc, sellShares, 0.0, sellShares,
                    Double.NaN, limitPriceMc * 1e-3, candleSec, submitTs);
            addReservedSellShares(side, sellShares);
            activeOrders.put(command.clientOrderId(), tracked);
            openOrdersSnapshotDirty = true;
            ordersSubmitted++;

            return new OrderExecutionGateway.BatchOrderItem(command, side, false, limitPriceMc, sellShares);
        }
    }

    @Override
    public long requestMergePairedPositions() {
        if (!tradingEnabled || warmupMode || mergeInFlight) {
            return 0L;
        }
        double availUp = getAvailableSharesToSell(TradeDirection.UP);
        double availDown = getAvailableSharesToSell(TradeDirection.DOWN);
        long mergeShares = (long) Math.floor(Math.min(availUp, availDown) + EPS);
        if (mergeShares <= 0L) {
            return 0L;
        }

        long ts = currentClockMs > 0L ? currentClockMs : System.currentTimeMillis();
        MergedLegSummary upLeg = deductPositionsForMergeFifo(TradeDirection.UP, mergeShares);
        MergedLegSummary downLeg = deductPositionsForMergeFifo(TradeDirection.DOWN, mergeShares);
        double combinedCostUsd = upLeg.costUsd + downLeg.costUsd;
        double combinedFeeUsd = upLeg.feeUsd + downLeg.feeUsd;
        double payoutUsd = mergeShares * 1.00;
        double netPnl = payoutUsd - combinedCostUsd - combinedFeeUsd;
        realizedEquityUsd += netPnl;

        long candleSec = activeCandleStartSec > 0L
                ? activeCandleStartSec
                : (upLeg.intervalStartSec > 0L ? upLeg.intervalStartSec : downLeg.intervalStartSec);
        long earliestTs;
        if (upLeg.earliestEntryTsMs > 0L && downLeg.earliestEntryTsMs > 0L) {
            earliestTs = Math.min(upLeg.earliestEntryTsMs, downLeg.earliestEntryTsMs);
        } else if (upLeg.earliestEntryTsMs > 0L) {
            earliestTs = upLeg.earliestEntryTsMs;
        } else if (downLeg.earliestEntryTsMs > 0L) {
            earliestTs = downLeg.earliestEntryTsMs;
        } else {
            earliestTs = ts;
        }
        double combinedEntryPrice = combinedCostUsd / mergeShares;
        TradeRecord mergeRecord = new TradeRecord(
                Instant.ofEpochMilli(earliestTs).toString(),
                candleSec,
                TradeDirection.PAIRED,
                combinedEntryPrice,
                1.00,
                combinedCostUsd,
                mergeShares,
                combinedFeeUsd,
                netPnl,
                "Paired Merge ($1.00)",
                1.00,
                combinedEntryPrice,
                1.00 - combinedEntryPrice,
                netPnl > 0.0,
                realizedEquityUsd
        );
        completedTradesHistory.add(mergeRecord);
        if (tradeLifecycleListener != null) {
            tradeLifecycleListener.onTradeClosed(mergeRecord);
        }

        if (executionGateway != null && executionGateway.supportsLivePositionSettlement()) {
            mergeInFlight = true;
            livePendingMergeUsd += payoutUsd;
            executionGateway.executeMergePositions(mergeShares, ts);
        } else {
            enqueueOrReleaseProceeds(ts, mergeSettlementDelayMs, payoutUsd);
        }
        return mergeShares;
    }

    /**
     * Completes an asynchronous {@code LIVE} {@code mergePositions} Relayer transaction, crediting proceeds
     * to free {@code cashBalanceUsd} and {@link CollateralReservationGuard}, or deferring unmerged paired tokens
     * into post-resolution {@code REDEEM} settlement if mid-candle merge failed.
     *
     * @param proceedsUsd merged collateral proceeds in USD
     * @param confirmed   {@code true} if confirmed on-chain
     */
    public void onLiveMergeCompleted(double proceedsUsd, boolean confirmed) {
        this.mergeInFlight = false;
        double cleanProceeds = Math.max(0.0, proceedsUsd);
        this.livePendingMergeUsd = Math.max(0.0, this.livePendingMergeUsd - cleanProceeds);
        if (confirmed && cleanProceeds > 0.0) {
            this.cashBalanceUsd += cleanProceeds;
            if (collateralReservationGuard != null && collateralInstanceId != null) {
                collateralReservationGuard.onSellFillProceeds(cleanProceeds);
            }
        } else if (!confirmed && cleanProceeds > 0.0) {
            // Unmerged UP + DOWN conditional tokens remain in DepositWallet and pay $1.00/pair upon post-candle REDEEM
            this.unmergedPairedPayoutUsd += cleanProceeds;
        }
        refreshAccountBalance();
    }

    /**
     * Reclassifies an unconfirmed {@code LIVE} {@code MERGE} that exhausted retries after its candle already
     * resolved into pending {@code REDEEM} payout so {@code redeemPositions} settles the unmerged pair.
     *
     * @param mergeCandleStartSec candle start timestamp in epoch seconds UTC
     * @param proceedsUsd         paired payout in USD ({@code wholeShares * 1.00})
     */
    public void reclassifyFailedMergeToPendingRedeem(long mergeCandleStartSec, double proceedsUsd) {
        this.mergeInFlight = false;
        double cleanProceeds = Math.max(0.0, proceedsUsd);
        this.livePendingMergeUsd = Math.max(0.0, this.livePendingMergeUsd - cleanProceeds);
        addLivePendingRedeem(mergeCandleStartSec, cleanProceeds);
    }

    /**
     * Completes an asynchronous {@code LIVE} post-resolution {@code redeemPositions} Relayer transaction,
     * crediting the reconciled winning payout proceeds to free {@code cashBalanceUsd} and
     * {@link CollateralReservationGuard} (ignoring stale payouts zeroed by Gamma outcome reconciliation).
     *
     * @param settledCandleStartSec resolved candle start timestamp in epoch seconds UTC
     * @param proceedsUsd           redeemed winning payout in USD
     */
    public void onLiveRedeemCompleted(long settledCandleStartSec, double proceedsUsd) {
        double cleanProceeds = Math.max(0.0, proceedsUsd);
        double effectiveProceeds = cleanProceeds;
        if (settledCandleStartSec > 0L && livePendingRedeemByCandle.containsKey(settledCandleStartSec)) {
            double tracked = livePendingRedeemByCandle.get(settledCandleStartSec);
            effectiveProceeds = Math.min(cleanProceeds, Math.max(0.0, tracked));
            double remaining = tracked - effectiveProceeds;
            if (remaining <= EPS) {
                livePendingRedeemByCandle.remove(settledCandleStartSec);
            } else {
                livePendingRedeemByCandle.put(settledCandleStartSec, remaining);
            }
        }
        this.livePendingRedeemUsd = Math.max(0.0, this.livePendingRedeemUsd - effectiveProceeds);
        if (effectiveProceeds > EPS) {
            this.cashBalanceUsd += effectiveProceeds;
            if (collateralReservationGuard != null && collateralInstanceId != null) {
                collateralReservationGuard.onSellFillProceeds(effectiveProceeds);
            }
        }
        refreshAccountBalance();
    }

    /**
     * Clears pending {@code LIVE} {@code REDEEM} accounting if all Relayer redeem retries are exhausted.
     *
     * @param settledCandleStartSec resolved candle start timestamp in epoch seconds UTC
     * @param expectedPayoutUsd     expected payout that failed to confirm via Relayer
     */
    public void onLiveRedeemFailed(long settledCandleStartSec, double expectedPayoutUsd) {
        double cleanProceeds = Math.max(0.0, expectedPayoutUsd);
        double effectiveRelease = cleanProceeds;
        if (settledCandleStartSec > 0L && livePendingRedeemByCandle.containsKey(settledCandleStartSec)) {
            double tracked = livePendingRedeemByCandle.get(settledCandleStartSec);
            effectiveRelease = Math.min(cleanProceeds, Math.max(0.0, tracked));
            double remaining = tracked - effectiveRelease;
            if (remaining <= EPS) {
                livePendingRedeemByCandle.remove(settledCandleStartSec);
            } else {
                livePendingRedeemByCandle.put(settledCandleStartSec, remaining);
            }
        }
        this.livePendingRedeemUsd = Math.max(0.0, this.livePendingRedeemUsd - effectiveRelease);
        refreshAccountBalance();
    }

    private void addLivePendingRedeem(long candleStartSec, double amountUsd) {
        if (amountUsd <= EPS) {
            return;
        }
        this.livePendingRedeemUsd += amountUsd;
        if (candleStartSec > 0L) {
            this.livePendingRedeemByCandle.merge(candleStartSec, amountUsd, Double::sum);
        }
    }

    @Override
    public void cancelOrder(String clientOrderId) {
        if (clientOrderId == null || clientOrderId.isBlank()) {
            return;
        }
        TrackedOrder tracked = activeOrders.get(clientOrderId);
        if (tracked == null || tracked.status == OpenOrder.OrderStatus.PENDING_CANCEL) {
            return;
        }
        tracked.status = OpenOrder.OrderStatus.PENDING_CANCEL;
        openOrdersSnapshotDirty = true;
        long ts = currentClockMs > 0L ? currentClockMs : System.currentTimeMillis();
        if (executionGateway != null) {
            executionGateway.cancelOrder(clientOrderId, tracked.clobOrderId, ts);
        }
    }

    @Override
    public void cancelOrders(List<String> clientOrderIds) {
        if (clientOrderIds == null || clientOrderIds.isEmpty() || activeOrders.isEmpty()) {
            return;
        }
        if (clientOrderIds.size() == 1) {
            cancelOrder(clientOrderIds.getFirst());
            return;
        }
        List<String> validClientIds = new ArrayList<>(clientOrderIds.size());
        List<String> validClobIds = new ArrayList<>(clientOrderIds.size());
        for (int i = 0, n = clientOrderIds.size(); i < n; i++) {
            String cid = clientOrderIds.get(i);
            if (cid == null || cid.isBlank()) {
                continue;
            }
            TrackedOrder tracked = activeOrders.get(cid);
            if (tracked == null || tracked.status == OpenOrder.OrderStatus.PENDING_CANCEL) {
                continue;
            }
            tracked.status = OpenOrder.OrderStatus.PENDING_CANCEL;
            validClientIds.add(cid);
            validClobIds.add(tracked.clobOrderId != null ? tracked.clobOrderId : "");
        }
        if (validClientIds.isEmpty()) {
            return;
        }
        openOrdersSnapshotDirty = true;
        long ts = currentClockMs > 0L ? currentClockMs : System.currentTimeMillis();
        if (executionGateway != null) {
            if (validClientIds.size() == 1) {
                executionGateway.cancelOrder(validClientIds.getFirst(), validClobIds.getFirst(), ts);
            } else {
                executionGateway.cancelOrdersBatch(
                        Collections.unmodifiableList(validClientIds),
                        Collections.unmodifiableList(validClobIds),
                        ts);
            }
        }
    }

    @Override
    public void cancelAllOrders() {
        if (activeOrders.isEmpty()) {
            return;
        }
        List<String> clientOrderIds = new ArrayList<>(activeOrders.size());
        List<String> clobOrderIds = new ArrayList<>(activeOrders.size());
        for (TrackedOrder tracked : activeOrders.values()) {
            tracked.status = OpenOrder.OrderStatus.PENDING_CANCEL;
            clientOrderIds.add(tracked.command.clientOrderId());
            if (!tracked.clobOrderId.isEmpty()) {
                clobOrderIds.add(tracked.clobOrderId);
            }
        }
        openOrdersSnapshotDirty = true;
        long ts = currentClockMs > 0L ? currentClockMs : System.currentTimeMillis();
        if (executionGateway != null) {
            executionGateway.cancelAllOrders(
                    Collections.unmodifiableList(clientOrderIds),
                    Collections.unmodifiableList(clobOrderIds),
                    ts);
        }
    }

    /**
     * Processes an execution report arriving from {@link OrderExecutionGateway} (either simulated or live CLOB),
     * updating collateral/share reservations, positions, realized equity, and notifying the active strategy.
     *
     * @param report            execution report
     * @param reportTimestampMs arrival timestamp of the report in epoch milliseconds UTC
     * @param rttMs             measured or simulated round-trip order latency in milliseconds
     */
    public void onExecutionReport(ExecutionReport report, long reportTimestampMs, long rttMs) {
        if (report == null) {
            return;
        }
        advanceClock(reportTimestampMs);
        if (rttMs >= 0L) {
            if (!report.makerFill()) {
                this.lastOrderRttMs = rttMs;
                if (rttMs > this.maxOrderRttMs) {
                    this.maxOrderRttMs = rttMs;
                }
            }
            if (executionGateway == null || executionGateway.isSimulated()) {
                long sampleTs = reportTimestampMs > 0L ? reportTimestampMs : currentClockMs;
                if (report.makerFill()) {
                    clobCongestionTracker.recordSample(sampleTs, -1L, rttMs, false);
                } else {
                    clobCongestionTracker.recordSample(sampleTs, rttMs, -1L, false);
                }
            }
        }

        String status = report.status();
        TrackedOrder tracked = report.clientOrderId() != null ? activeOrders.get(report.clientOrderId()) : null;
        if (tracked != null && report.exchangeOrderId() != null && !report.exchangeOrderId().isBlank()
                && !report.exchangeOrderId().equals(tracked.clobOrderId)) {
            tracked.clobOrderId = report.exchangeOrderId();
            openOrdersSnapshotDirty = true;
        }

        if ("NEW".equalsIgnoreCase(status)) {
            if (tracked == null || tracked.filledShares > EPS) {
                return;
            }
            if (tracked.status == OpenOrder.OrderStatus.PENDING_NEW) {
                tracked.status = OpenOrder.OrderStatus.OPEN;
                openOrdersSnapshotDirty = true;
            }
            activeStrategy.onExecutionReport(report);
            return;
        }

        if ("CANCEL_REJECTED".equalsIgnoreCase(status)) {
            if (tracked != null && tracked.status == OpenOrder.OrderStatus.PENDING_CANCEL) {
                tracked.status = tracked.filledShares > EPS
                        ? OpenOrder.OrderStatus.PARTIALLY_FILLED
                        : OpenOrder.OrderStatus.OPEN;
                openOrdersSnapshotDirty = true;
            }
            activeStrategy.onExecutionReport(report);
            return;
        }

        if ("MAKER_FILL_REVERTED".equalsIgnoreCase(status)) {
            double revShares = report.executedSize() != null ? report.executedSize().doubleValue() : 0.0;
            if (revShares > EPS) {
                double revertedTotal = revertMakerBuyPositions(report.clientOrderId(), report.exchangeOrderId(), revShares);
                if (revertedTotal > EPS) {
                    if (tracked != null) {
                        tracked.filledShares = Math.max(0.0, tracked.filledShares - revertedTotal);
                        tracked.remainingShares = Math.min(tracked.originalShares, tracked.remainingShares + revertedTotal);
                        if (tracked.isBuy && tracked.status != OpenOrder.OrderStatus.PENDING_CANCEL) {
                            double limitPrice = tracked.limitPriceMc * 1e-3;
                            double worstFeeRate = tracked.command.orderType() == OrderType.GTC_POST_ONLY
                                    ? Math.max(0.0, makerFeeRate)
                                    : Math.max(takerFeeRate, Math.max(0.0, makerFeeRate));
                            double neededUsd = revertedTotal * limitPrice
                                    + PolymarketFeeSchedule.computeFeeUsd(revertedTotal, limitPrice, worstFeeRate);
                            double reserveUsd = Math.min(neededUsd, Math.max(0.0, cashBalanceUsd - reservedBuyUsd));
                            if (reserveUsd > EPS) {
                                boolean globalOk = collateralReservationGuard == null
                                        || collateralInstanceId == null
                                        || collateralReservationGuard.tryReserveBuyCollateral(collateralInstanceId, reserveUsd);
                                if (globalOk) {
                                    reservedBuyUsd += reserveUsd;
                                    tracked.reservedCollateralUsd += reserveUsd;
                                }
                            }
                            tracked.status = tracked.filledShares > EPS
                                    ? OpenOrder.OrderStatus.PARTIALLY_FILLED
                                    : OpenOrder.OrderStatus.OPEN;
                        }
                        if (tracked.hadAnyFill && tracked.filledShares <= EPS) {
                            tracked.hadAnyFill = false;
                            if (ordersFilled > 0L) {
                                ordersFilled--;
                            }
                        }
                        openOrdersSnapshotDirty = true;
                    } else {
                        ClosedOrderRecord closed = report.clientOrderId() != null
                                ? recentlyClosedOrders.get(report.clientOrderId())
                                : null;
                        if (closed != null) {
                            closed.filledShares = Math.max(0.0, closed.filledShares - revertedTotal);
                            closed.remainingUnfilledShares += revertedTotal;
                            if (closed.hadAnyFill && closed.filledShares <= EPS) {
                                closed.hadAnyFill = false;
                                if (ordersFilled > 0L) {
                                    ordersFilled--;
                                }
                            }
                        } else if (!hasOpenPositionForOrder(report.clientOrderId(), report.exchangeOrderId())
                                && ordersFilled > 0L) {
                            ordersFilled--;
                        }
                    }
                }
            }
            activeStrategy.onExecutionReport(report);
            return;
        }

        boolean isFill = "FILLED".equalsIgnoreCase(status) || "PARTIALLY_FILLED".equalsIgnoreCase(status);
        double executedShares = report.executedSize() != null ? report.executedSize().doubleValue() : 0.0;
        double executedPrice = report.executedPrice() != null ? report.executedPrice().doubleValue() : 0.0;
        ExecutionReport effectiveReport = report;

        if (isFill && executedShares > EPS && executedPrice > 0.0 && tracked != null) {
            double prevRemaining = tracked.remainingShares;
            double fillShares = Math.min(executedShares, prevRemaining);
            if (fillShares > EPS) {
                fillEvents++;
                if (!tracked.hadAnyFill) {
                    tracked.hadAnyFill = true;
                    ordersFilled++;
                }
                tracked.filledShares += fillShares;
                tracked.remainingShares = Math.max(0.0, prevRemaining - fillShares);
                boolean terminal = "FILLED".equalsIgnoreCase(status) || tracked.remainingShares <= EPS;
                if (terminal && !"FILLED".equalsIgnoreCase(status)) {
                    effectiveReport = new ExecutionReport(
                            report.clientOrderId(),
                            !tracked.clobOrderId.isEmpty() ? tracked.clobOrderId : report.exchangeOrderId(),
                            "FILLED",
                            report.executedPrice(),
                            BigDecimal.valueOf(fillShares),
                            report.timestampMs(),
                            report.message(),
                            report.makerFill()
                    );
                }
                double appliedFeeRate = report.makerFill() ? makerFeeRate : takerFeeRate;

                if (tracked.isBuy) {
                    double releaseUsd = terminal
                            ? tracked.reservedCollateralUsd
                            : (prevRemaining > EPS ? tracked.reservedCollateralUsd * (fillShares / prevRemaining) : tracked.reservedCollateralUsd);
                    releaseUsd = Math.min(tracked.reservedCollateralUsd, Math.max(0.0, releaseUsd));
                    reservedBuyUsd = Math.max(0.0, reservedBuyUsd - releaseUsd);
                    if (collateralReservationGuard != null && collateralInstanceId != null && releaseUsd > 0.0) {
                        collateralReservationGuard.releaseBuyCollateral(collateralInstanceId, releaseUsd);
                    }
                    tracked.reservedCollateralUsd = Math.max(0.0, tracked.reservedCollateralUsd - releaseUsd);

                    double sizeUsd = fillShares * executedPrice;
                    double entryFee = PolymarketFeeSchedule.computeFeeUsd(fillShares, executedPrice, appliedFeeRate);
                    double totalCostUsd = sizeUsd + entryFee;
                    cashBalanceUsd = Math.max(0.0, cashBalanceUsd - totalCostUsd);
                    if (collateralReservationGuard != null && collateralInstanceId != null) {
                        collateralReservationGuard.onBuyFillSettled(totalCostUsd);
                    }
                    boolean onActiveCandle = tracked.candleStartSec <= 0L
                            || activeCandleStartSec <= 0L
                            || tracked.candleStartSec == activeCandleStartSec;
                    double fillMarketPrice = resolveFillMarketPrice(
                            tracked.side, report.makerFill(), onActiveCandle,
                            tracked.marketRefPriceAtSubmit, executedPrice);
                    double fillModelProb = resolveFillModelProb(
                            tracked.side, onActiveCandle, tracked.modelProbSide, fillMarketPrice);
                    double edge = fillModelProb - executedPrice;
                    String clobTokenId = tracked.side == TradeDirection.UP
                            ? orderBook.getUpTokenId()
                            : orderBook.getDownTokenId();

                    Position pos = new Position(
                            tracked.command.clientOrderId(),
                            !tracked.clobOrderId.isEmpty() ? tracked.clobOrderId : "",
                            tracked.side,
                            executedPrice,
                            fillShares,
                            sizeUsd,
                            entryFee,
                            reportTimestampMs > 0L ? reportTimestampMs : currentClockMs,
                            tracked.candleStartSec,
                            tracked.command.token(),
                            clobTokenId,
                            fillModelProb,
                            fillMarketPrice,
                            edge
                    );
                    addOpenPosition(pos);
                    if (tradeLifecycleListener != null && !warmupMode) {
                        tradeLifecycleListener.onPositionOpened(pos, rttMs);
                    }
                } else {
                    double releaseShares = terminal
                            ? tracked.reservedShares
                            : Math.min(tracked.reservedShares, fillShares);
                    releaseReservedSellShares(tracked.side, releaseShares);
                    tracked.reservedShares = Math.max(0.0, tracked.reservedShares - releaseShares);
                    closeOpenPositionsFifo(tracked.side, fillShares, executedPrice, appliedFeeRate);
                }

                if (terminal) {
                    activeOrders.remove(report.clientOrderId());
                } else if (tracked.status != OpenOrder.OrderStatus.PENDING_CANCEL) {
                    tracked.status = OpenOrder.OrderStatus.PARTIALLY_FILLED;
                }
                openOrdersSnapshotDirty = true;
            } else if ("FILLED".equalsIgnoreCase(status)) {
                releaseTrackedOrderReservations(tracked);
                activeOrders.remove(report.clientOrderId());
                openOrdersSnapshotDirty = true;
            }
        } else if (isFill && executedShares > EPS && executedPrice > 0.0) {
            ClosedOrderRecord closed = report.clientOrderId() != null
                    ? recentlyClosedOrders.get(report.clientOrderId())
                    : null;
            if (closed != null && closed.remainingUnfilledShares > EPS) {
                double fillShares = Math.min(executedShares, closed.remainingUnfilledShares);
                if (fillShares > EPS) {
                    closed.remainingUnfilledShares = Math.max(0.0, closed.remainingUnfilledShares - fillShares);
                    if (report.exchangeOrderId() != null && !report.exchangeOrderId().isBlank()
                            && closed.clobOrderId.isEmpty()) {
                        closed.clobOrderId = report.exchangeOrderId();
                    }
                    fillEvents++;
                    if (!closed.hadAnyFill) {
                        closed.hadAnyFill = true;
                        ordersFilled++;
                    }
                    closed.filledShares += fillShares;
                    latePostCancelFills++;
                    double appliedFeeRate = report.makerFill() ? makerFeeRate : takerFeeRate;
                    long entryTsMs = reportTimestampMs > 0L ? reportTimestampMs : currentClockMs;
                    if (closed.isBuy) {
                        double sizeUsd = fillShares * executedPrice;
                        double entryFee = PolymarketFeeSchedule.computeFeeUsd(fillShares, executedPrice, appliedFeeRate);
                        double totalCostUsd = sizeUsd + entryFee;
                        cashBalanceUsd = Math.max(0.0, cashBalanceUsd - totalCostUsd);
                        if (collateralReservationGuard != null && collateralInstanceId != null) {
                            collateralReservationGuard.onBuyFillSettled(totalCostUsd);
                        }
                        boolean onActiveCandle = closed.candleStartSec <= 0L
                                || activeCandleStartSec <= 0L
                                || closed.candleStartSec == activeCandleStartSec;
                        double fillMarketPrice = resolveFillMarketPrice(
                                closed.side, report.makerFill(), onActiveCandle,
                                closed.marketRefPriceAtSubmit, executedPrice);
                        double fillModelProb = resolveFillModelProb(
                                closed.side, onActiveCandle, closed.modelProbSide, fillMarketPrice);
                        double edge = fillModelProb - executedPrice;
                        String clobTokenId = !closed.clobTokenId.isEmpty()
                                ? closed.clobTokenId
                                : (closed.side == TradeDirection.UP
                                ? orderBook.getUpTokenId()
                                : orderBook.getDownTokenId());
                        Position pos = new Position(
                                closed.command.clientOrderId(),
                                !closed.clobOrderId.isEmpty() ? closed.clobOrderId : "",
                                closed.side,
                                executedPrice,
                                fillShares,
                                sizeUsd,
                                entryFee,
                                entryTsMs,
                                closed.candleStartSec,
                                closed.command.token(),
                                clobTokenId,
                                fillModelProb,
                                fillMarketPrice,
                                edge
                        );
                        TradeDirection settledOutcome = recentSettledOutcomes.get(closed.candleStartSec);
                        if (settledOutcome != null) {
                            if (tradeLifecycleListener != null && !warmupMode) {
                                tradeLifecycleListener.onPositionOpened(pos, rttMs);
                            }
                            double exitPrice = (pos.side() == settledOutcome) ? 1.00 : 0.00;
                            double payout = pos.shares() * exitPrice;
                            double netPnl = payout - pos.sizeUsd() - pos.entryFee();
                            realizedEquityUsd += netPnl;
                            boolean isWin = netPnl > 0.0;
                            TradeRecord record = new TradeRecord(
                                    Instant.ofEpochMilli(pos.entryTimestampMs()).toString(),
                                    pos.intervalStartSec(),
                                    pos.side(),
                                    pos.entryPrice(),
                                    exitPrice,
                                    pos.sizeUsd(),
                                    pos.shares(),
                                    pos.entryFee(),
                                    netPnl,
                                    "Resolution (Late /ws/user Fill)",
                                    pos.modelProbability(),
                                    pos.marketPrice(),
                                    pos.edge(),
                                    isWin,
                                    realizedEquityUsd
                            );
                            completedTradesHistory.add(record);
                            SettledCandleRecord existingCandleRec = recentSettledCandles.get(closed.candleStartSec);
                            if (existingCandleRec != null) {
                                existingCandleRec.settledPositions.add(pos);
                            } else if (closed.candleStartSec > 0L) {
                                recentSettledCandles.put(closed.candleStartSec,
                                        new SettledCandleRecord(closed.candleStartSec, settledOutcome, List.of(pos)));
                            }
                            if (tradeLifecycleListener != null && !warmupMode) {
                                tradeLifecycleListener.onTradeClosed(record);
                            }
                            if (payout > EPS) {
                                if (executionGateway != null && executionGateway.supportsLivePositionSettlement() && !warmupMode) {
                                    addLivePendingRedeem(closed.candleStartSec, payout);
                                    executionGateway.scheduleRedeemPositions(closed.candleStartSec, payout, entryTsMs);
                                } else {
                                    enqueueOrReleaseProceeds(entryTsMs, redeemSettlementDelayMs, payout);
                                }
                            }
                            if (tradeLifecycleListener != null && !warmupMode && closed.candleStartSec > 0L) {
                                tradeLifecycleListener.onLateSettledTradeBooked(closed.candleStartSec);
                            }
                        } else if (closed.candleStartSec > 0L
                                && activeCandleStartSec > 0L
                                && closed.candleStartSec != activeCandleStartSec) {
                            PendingMissedRolloverCandle pending = pendingMissedRolloverCandles.get(closed.candleStartSec);
                            boolean newlyDeferred = false;
                            if (pending == null) {
                                pending = new PendingMissedRolloverCandle(
                                        closed.candleStartSec,
                                        0.0,
                                        List.of()
                                );
                                pendingMissedRolloverCandles.put(closed.candleStartSec, pending);
                                newlyDeferred = true;
                            }
                            pending.positions.add(pos);
                            if (tradeLifecycleListener != null && !warmupMode) {
                                tradeLifecycleListener.onPositionOpened(pos, rttMs);
                                if (newlyDeferred) {
                                    tradeLifecycleListener.onCandleRolloverMissed(closed.candleStartSec);
                                }
                            }
                        } else {
                            addOpenPosition(pos);
                            if (tradeLifecycleListener != null && !warmupMode) {
                                tradeLifecycleListener.onPositionOpened(pos, rttMs);
                            }
                        }
                    } else {
                        TradeDirection settledOutcome = recentSettledOutcomes.get(closed.candleStartSec);
                        if (settledOutcome == null
                                && (closed.candleStartSec <= 0L || closed.candleStartSec == activeCandleStartSec)) {
                            closeOpenPositionsFifo(closed.side, fillShares, executedPrice, appliedFeeRate);
                        } else if (settledOutcome == null) {
                            PendingMissedRolloverCandle pending = pendingMissedRolloverCandles.get(closed.candleStartSec);
                            if (pending != null && !pending.positions.isEmpty()) {
                                closePositionsListFifo(pending.positions, false, closed.side, fillShares, executedPrice, appliedFeeRate);
                            }
                        } else {
                            double sellFee = PolymarketFeeSchedule.computeFeeUsd(fillShares, executedPrice, appliedFeeRate);
                            double netProceeds = Math.max(0.0, fillShares * executedPrice - sellFee);
                            double settledExit = (closed.side == settledOutcome) ? 1.00 : 0.00;
                            double settledPayout = fillShares * settledExit;
                            double netAdjustment = netProceeds - settledPayout;

                            cashBalanceUsd += netProceeds;
                            if (collateralReservationGuard != null && collateralInstanceId != null && netProceeds > EPS) {
                                collateralReservationGuard.onSellFillProceeds(netProceeds);
                            }
                            if (settledPayout > EPS) {
                                applySettlementPayoutDelta(closed.candleStartSec, -settledPayout, entryTsMs);
                            }
                            realizedEquityUsd += netAdjustment;
                            recordLateSellOnSettledCandleFifo(
                                    closed.candleStartSec, closed.side, fillShares, executedPrice, sellFee, entryTsMs);
                            TradeRecord adjustmentRecord = new TradeRecord(
                                    Instant.ofEpochMilli(entryTsMs).toString(),
                                    closed.candleStartSec,
                                    closed.side,
                                    settledExit,
                                    executedPrice,
                                    fillShares * executedPrice,
                                    fillShares,
                                    sellFee,
                                    netAdjustment,
                                    "Resolution (Late /ws/user SELL Adjustment)",
                                    Double.isFinite(closed.modelProbSide) ? closed.modelProbSide : Math.clamp(executedPrice, 0.001, 0.999),
                                    executedPrice,
                                    0.0,
                                    netAdjustment > 0.0,
                                    realizedEquityUsd
                            );
                            completedTradesHistory.add(adjustmentRecord);
                            if (tradeLifecycleListener != null && !warmupMode) {
                                tradeLifecycleListener.onTradeClosed(adjustmentRecord);
                            }
                        }
                    }
                    if (closed.remainingUnfilledShares <= EPS && !"FILLED".equalsIgnoreCase(status)) {
                        effectiveReport = new ExecutionReport(
                                report.clientOrderId(),
                                !closed.clobOrderId.isEmpty() ? closed.clobOrderId : report.exchangeOrderId(),
                                "FILLED",
                                report.executedPrice(),
                                BigDecimal.valueOf(fillShares),
                                report.timestampMs(),
                                report.message(),
                                report.makerFill()
                        );
                    }
                }
            }
        } else if ("CANCELLED".equalsIgnoreCase(status)
                || "REJECTED".equalsIgnoreCase(status)
                || "EXPIRED".equalsIgnoreCase(status)) {
            if (tracked != null) {
                if (!"REJECTED".equalsIgnoreCase(status)) {
                    archiveClosedOrderForLateFills(tracked);
                }
                releaseTrackedOrderReservations(tracked);
                activeOrders.remove(report.clientOrderId());
                openOrdersSnapshotDirty = true;
                if ("CANCELLED".equalsIgnoreCase(status)) {
                    ordersCancelled++;
                } else {
                    ordersRejected++;
                }
            }
        }

        activeStrategy.onExecutionReport(effectiveReport);

        // When simulated taker execution consumed L2 book depth, refresh strategy's view of the book if valid
        if (isFill && !effectiveReport.makerFill() && orderBook.hasValidTwoSidedQuote()) {
            onOrderBookUpdated(reportTimestampMs > 0L ? reportTimestampMs : currentClockMs);
        }
    }

    /**
     * Settles all open positions against the binary candle resolution outcome, updates cash and realized equity,
     * notifies {@link TradingStrategy#onCandleResolution(TradeDirection)}, and emits finalized {@link TradeRecord}s.
     *
     * @param actualOutcome       winning binary outcome ({@link TradeDirection#UP} or {@link TradeDirection#DOWN})
     * @param finalReferencePrice closing reference price (for logging/diagnostics)
     * @param settlementTimeMs    settlement timestamp in epoch milliseconds UTC
     * @return unmodifiable list of {@link TradeRecord}s settled at resolution
     */
    public List<TradeRecord> resolveCandle(
            TradeDirection actualOutcome,
            double finalReferencePrice,
            long settlementTimeMs) {
        advanceClock(settlementTimeMs);
        TradeDirection resolvedOutcome = (actualOutcome == null || !actualOutcome.isDirectional())
                ? TradeDirection.UP
                : actualOutcome;

        if (activeCandleStartSec > 0L) {
            recentSettledOutcomes.put(activeCandleStartSec, resolvedOutcome);
        }
        // Cancel/clear any stranded active orders & reservations at expiry
        clearAndCancelActiveOrdersAtBoundary(settlementTimeMs);

        activeStrategy.onCandleResolution(resolvedOutcome);

        double deferredUnmergedPayoutUsd = this.unmergedPairedPayoutUsd;
        this.unmergedPairedPayoutUsd = 0.0;

        if (openPositions.isEmpty()) {
            if (activeCandleStartSec > 0L) {
                recentSettledCandles.put(activeCandleStartSec,
                        new SettledCandleRecord(activeCandleStartSec, resolvedOutcome, List.of()));
            }
            if (deferredUnmergedPayoutUsd > EPS && activeCandleStartSec > 0L) {
                if (executionGateway != null && executionGateway.supportsLivePositionSettlement() && !warmupMode) {
                    addLivePendingRedeem(activeCandleStartSec, deferredUnmergedPayoutUsd);
                    executionGateway.scheduleRedeemPositions(activeCandleStartSec, deferredUnmergedPayoutUsd, settlementTimeMs);
                } else {
                    enqueueOrReleaseProceeds(settlementTimeMs, redeemSettlementDelayMs, deferredUnmergedPayoutUsd);
                }
            }
            if (tradeLifecycleListener != null && !warmupMode && activeCandleStartSec > 0L) {
                tradeLifecycleListener.onCandleSettled(
                        activeCandleStartSec, resolvedOutcome, List.of());
            }
            return List.of();
        }

        List<TradeRecord> settledRecords = new ArrayList<>(openPositions.size());
        double totalPayoutUsd = deferredUnmergedPayoutUsd;
        for (Position pos : openPositions) {
            double exitPrice = (pos.side() == resolvedOutcome) ? 1.00 : 0.00;
            double payout = pos.shares() * exitPrice;
            double netPnl = payout - pos.sizeUsd() - pos.entryFee();
            totalPayoutUsd += payout;
            realizedEquityUsd += netPnl;
            boolean isWin = netPnl > 0.0;

            TradeRecord record = new TradeRecord(
                    Instant.ofEpochMilli(pos.entryTimestampMs()).toString(),
                    pos.intervalStartSec(),
                    pos.side(),
                    pos.entryPrice(),
                    exitPrice,
                    pos.sizeUsd(),
                    pos.shares(),
                    pos.entryFee(),
                    netPnl,
                    "Resolution (TWAP Oracle)",
                    pos.modelProbability(),
                    pos.marketPrice(),
                    pos.edge(),
                    isWin,
                    realizedEquityUsd
            );
            settledRecords.add(record);
            completedTradesHistory.add(record);
            if (tradeLifecycleListener != null && !warmupMode) {
                tradeLifecycleListener.onTradeClosed(record);
            }
        }
        List<Position> settledPositionsCopy = List.copyOf(openPositions);
        clearOpenPositions();

        long settledCandleSec = activeCandleStartSec > 0L
                ? activeCandleStartSec
                : settledRecords.getFirst().intervalStartSec();
        if (settledCandleSec > 0L) {
            recentSettledCandles.put(settledCandleSec,
                    new SettledCandleRecord(settledCandleSec, resolvedOutcome, settledPositionsCopy));
        }
        if (totalPayoutUsd > EPS) {
            if (executionGateway != null && executionGateway.supportsLivePositionSettlement() && !warmupMode) {
                addLivePendingRedeem(settledCandleSec, totalPayoutUsd);
                executionGateway.scheduleRedeemPositions(settledCandleSec, totalPayoutUsd, settlementTimeMs);
            } else {
                enqueueOrReleaseProceeds(settlementTimeMs, redeemSettlementDelayMs, totalPayoutUsd);
            }
        }

        List<TradeRecord> immutableSettled = Collections.unmodifiableList(settledRecords);
        if (tradeLifecycleListener != null && !warmupMode) {
            tradeLifecycleListener.onCandleSettled(
                    settledCandleSec, resolvedOutcome, immutableSettled);
        }
        return immutableSettled;
    }

    /** Returns an unmodifiable view of currently open positions. */
    public List<Position> getOpenPositions() {
        return Collections.unmodifiableList(openPositions);
    }

    /** Returns the most recently opened position if any exists, or {@code null}. */
    public Position getLatestOpenPosition() {
        return openPositions.isEmpty() ? null : openPositions.getLast();
    }

    /** Returns an unmodifiable view of completed trades recorded in this engine session. */
    public List<TradeRecord> getCompletedTradesHistory() {
        return Collections.unmodifiableList(completedTradesHistory);
    }

    /** Returns the latest dispatched {@link OrderBookQuote}, or {@code null}. */
    public OrderBookQuote getLatestDispatchedQuote() {
        return latestDispatchedQuote;
    }

    /** Returns active candle start in epoch seconds UTC. */
    public long getActiveCandleStartSec() {
        return activeCandleStartSec;
    }

    /** Returns active candle end in epoch seconds UTC. */
    public long getActiveCandleEndSec() {
        return activeCandleEndSec;
    }

    /** Returns the locked 60s TWAP opening target price for the active candle. */
    public double getTwapOpenPrice() {
        return twapOpenPrice;
    }

    /** Returns the latest observed underlying spot price in USD. */
    public double getCurrentSpotPrice() {
        return currentSpotPrice;
    }

    /** Returns the latest observed 60s TWAP price in USD. */
    public double getCurrentTwap60sPrice() {
        return currentTwap60sPrice;
    }

    /** Returns latest Chainlink 1s spot price in USD. */
    public double getLastChainlinkSpotPrice() {
        return lastChainlinkSpotPrice;
    }

    /** Returns latest Chainlink 60s TWAP price in USD. */
    public double getLastChainlinkTwapPrice() {
        return lastChainlinkTwapPrice;
    }

    /** Returns count of stale orderbook updates skipped due to {@code maxQuoteAgeMs}. */
    public long getStaleQuotesSkipped() {
        return staleQuotesSkipped;
    }

    /** Returns count of degraded/desynchronized orderbook updates blocked by canonical integrity guards. */
    public long getDegradedOrderBookSkips() {
        return degradedOrderBookSkips;
    }

    /** Returns the age in milliseconds of the most recently evaluated orderbook quote. */
    public long getLastQuoteAgeMs() {
        return lastQuoteAgeMs;
    }

    /** Returns maximum observed quote age in milliseconds. */
    public long getMaxQuoteAgeMsObserved() {
        return maxQuoteAgeMsObserved;
    }

    /** Returns the high-water mark PolyBolt 60s TWAP oracle timestamp in milliseconds ({@code 0} if none). */
    public long getLastPolyBoltTwapOracleTsMs() {
        return Math.max(0L, lastPolyBoltTwapOracleTsMs);
    }

    /** Returns the high-water mark PolyBolt 1s spot oracle timestamp in milliseconds ({@code 0} if none). */
    public long getLastPolyBoltPriceOracleTsMs() {
        return Math.max(0L, lastPolyBoltPriceOracleTsMs);
    }

    /** Returns total count of submitted orders. */
    public long getOrdersSubmitted() {
        return ordersSubmitted;
    }

    /** Returns total count of distinct orders that received at least one fill ({@code <= ordersSubmitted}). */
    public long getOrdersFilled() {
        return ordersFilled;
    }

    /** Returns total count of individual fill/partial-fill execution events received in this engine session. */
    public long getFillEvents() {
        return fillEvents;
    }

    /** Returns total count of cancelled active orders. */
    public long getOrdersCancelled() {
        return ordersCancelled;
    }

    /** Returns total count of submitted orders rejected or expired by the exchange / execution gateway. */
    public long getOrdersRejected() {
        return ordersRejected;
    }

    /** Returns total count of orders blocked locally before submission (balance, minimum size, duplicate ID). */
    public long getOrdersRejectedLocal() {
        return ordersRejectedLocal;
    }

    /** Returns total count of late maker fills booked after prior cancellation or candle rollover. */
    public long getLatePostCancelFills() {
        return latePostCancelFills;
    }

    /**
     * Returns an immutable {@link ExecutionMetrics} snapshot of order lifecycle counters for this engine session.
     *
     * @return current {@link ExecutionMetrics}
     */
    public ExecutionMetrics getExecutionMetrics() {
        return new ExecutionMetrics(
                ordersSubmitted,
                ordersFilled,
                fillEvents,
                ordersCancelled,
                ordersRejected,
                ordersRejectedLocal,
                latePostCancelFills
        );
    }

    /** Returns most recent order round-trip latency in milliseconds. */
    public long getLastOrderRttMs() {
        return lastOrderRttMs;
    }

    /** Returns maximum observed order round-trip latency in milliseconds. */
    public long getMaxOrderRttMs() {
        return maxOrderRttMs;
    }

    /**
     * Records a CLOB latency observation from a live order, {@code /ws/user} ack, or periodic {@code 10 s}
     * health probe (either real or backtest-replayed/synthetic) into the shared {@link ClobCongestionTracker}.
     *
     * @param timestampMs  observation timestamp in epoch milliseconds UTC
     * @param rttMs        HTTP round-trip latency in milliseconds ({@code < 0} if unavailable)
     * @param wsExtraLagMs {@code /ws/user} extra lag in milliseconds ({@code < 0} if unavailable)
     * @param isProbe      {@code true} for periodic health probes, {@code false} for real strategy orders
     */
    public void recordClobLatencySample(long timestampMs, long rttMs, long wsExtraLagMs, boolean isProbe) {
        clobCongestionTracker.recordSample(timestampMs, rttMs, wsExtraLagMs, isProbe);
    }

    @Override
    public boolean isClobCongested(
            long nowMs,
            long tripRttMs,
            long tripWsLagMs,
            long recoverRttMs,
            long cooldownMs) {
        return clobCongestionTracker.evaluateAndUpdate(nowMs, tripRttMs, tripWsLagMs, recoverRttMs, cooldownMs);
    }

    @Override
    public long getLastClobOrderRttMs() {
        return clobCongestionTracker.getLastObservedRttMs();
    }

    @Override
    public double getClobEmaRttMs() {
        return clobCongestionTracker.getEmaRttMs();
    }

    /** Returns {@code true} if the CLOB Congestion Circuit Breaker is currently latched in the tripped state. */
    public boolean isClobCongestionTripped() {
        return clobCongestionTracker.isTripped();
    }

    /** Returns the cumulative number of CLOB Congestion Circuit Breaker trip transitions in this engine session. */
    public long getClobCongestionTripCount() {
        return clobCongestionTracker.getTripCount();
    }

    /** Returns the most recently observed {@code /ws/user} extra lag in milliseconds ({@code 0} if none). */
    public long getLastClobObservedWsLagMs() {
        return clobCongestionTracker.getLastObservedWsLagMs();
    }

    /** Returns {@code true} if there is currently any active in-flight or resting order. */
    public boolean hasPendingOrders() {
        return !activeOrders.isEmpty();
    }

    /** Returns {@code true} if there is currently any active in-flight or resting order. */
    public boolean hasOpenOrders() {
        return !activeOrders.isEmpty();
    }

    /** Returns {@code true} if {@code clientOrderId} is currently tracked in {@code activeOrders}. */
    public boolean hasActiveOrder(String clientOrderId) {
        return clientOrderId != null && activeOrders.containsKey(clientOrderId);
    }

    private double revertMakerBuyPositions(String clientOrderId, String clobOrderId, double sharesToRevert) {
        double remainingToRevert = sharesToRevert;
        remainingToRevert = revertMakerBuyPositionsFromList(openPositions, true, clientOrderId, clobOrderId, remainingToRevert);
        if (remainingToRevert > EPS && !pendingMissedRolloverCandles.isEmpty()) {
            for (PendingMissedRolloverCandle pending : pendingMissedRolloverCandles.values()) {
                if (remainingToRevert <= EPS) {
                    break;
                }
                remainingToRevert = revertMakerBuyPositionsFromList(
                        pending.positions, false, clientOrderId, clobOrderId, remainingToRevert);
            }
        }
        return Math.max(0.0, sharesToRevert - remainingToRevert);
    }

    private double revertMakerBuyPositionsFromList(
            List<Position> targetPositions,
            boolean updateActiveOpenTotals,
            String clientOrderId,
            String clobOrderId,
            double remainingToRevert) {
        for (int i = targetPositions.size() - 1; i >= 0 && remainingToRevert > EPS; i--) {
            Position pos = targetPositions.get(i);
            boolean idMatch = (clientOrderId != null && !clientOrderId.isBlank() && clientOrderId.equals(pos.clientOrderId()))
                    || (clobOrderId != null && !clobOrderId.isBlank() && clobOrderId.equalsIgnoreCase(pos.clobOrderId()));
            if (!idMatch) {
                continue;
            }
            double reverted = Math.min(remainingToRevert, pos.shares());
            double frac = reverted / pos.shares();
            double refundedSizeUsd = reverted * pos.entryPrice();
            double refundedFeeUsd = pos.entryFee() * frac;
            double refundTotalUsd = refundedSizeUsd + refundedFeeUsd;

            cashBalanceUsd += refundTotalUsd;
            if (collateralReservationGuard != null && collateralInstanceId != null && refundTotalUsd > 0.0) {
                collateralReservationGuard.onSellFillProceeds(refundTotalUsd);
            }
            if (updateActiveOpenTotals) {
                deductOpenPositionTotals(pos.side(), reverted, refundedSizeUsd);
            }
            remainingToRevert -= reverted;
            double leftShares = pos.shares() - reverted;
            if (leftShares <= EPS) {
                targetPositions.remove(i);
            } else {
                targetPositions.set(i, pos.withRemainingShares(leftShares, pos.entryFee() - refundedFeeUsd));
            }
        }
        return remainingToRevert;
    }

    private boolean hasOpenPositionForOrder(String clientOrderId, String clobOrderId) {
        if (containsMatchingOrder(openPositions, clientOrderId, clobOrderId)) {
            return true;
        }
        for (PendingMissedRolloverCandle pending : pendingMissedRolloverCandles.values()) {
            if (containsMatchingOrder(pending.positions, clientOrderId, clobOrderId)) {
                return true;
            }
        }
        return false;
    }

    private static boolean containsMatchingOrder(List<Position> positions, String clientOrderId, String clobOrderId) {
        for (int i = 0, n = positions.size(); i < n; i++) {
            Position pos = positions.get(i);
            boolean idMatch = (clientOrderId != null && !clientOrderId.isBlank() && clientOrderId.equals(pos.clientOrderId()))
                    || (clobOrderId != null && !clobOrderId.isBlank() && clobOrderId.equalsIgnoreCase(pos.clobOrderId()));
            if (idMatch) {
                return true;
            }
        }
        return false;
    }

    private void recordLateSellOnSettledCandleFifo(
            long candleStartSec,
            TradeDirection side,
            double totalSoldShares,
            double exitPrice,
            double totalExitFee,
            long exitTsMs) {
        SettledCandleRecord rec = recentSettledCandles.get(candleStartSec);
        if (rec == null || rec.settledPositions.isEmpty()) {
            return;
        }
        double sharesToClose = totalSoldShares;
        String exitReason = String.format(Locale.ROOT, "Early Exit (%.2f, Late /ws/user SELL)", exitPrice);
        for (int i = 0; i < rec.settledPositions.size() && sharesToClose > EPS; ) {
            Position pos = rec.settledPositions.get(i);
            if (pos.side() != side) {
                i++;
                continue;
            }
            double closedShares = Math.min(sharesToClose, pos.shares());
            double posFraction = closedShares / pos.shares();
            double allocatedEntryFee = pos.entryFee() * posFraction;
            double allocatedExitFee = totalExitFee * (closedShares / totalSoldShares);
            double closedSizeUsd = closedShares * pos.entryPrice();
            double netPnl = (closedShares * exitPrice) - closedSizeUsd - allocatedEntryFee - allocatedExitFee;
            rec.lateSoldTrades.add(new TradeRecord(
                    Instant.ofEpochMilli(pos.entryTimestampMs() > 0L ? pos.entryTimestampMs() : exitTsMs).toString(),
                    pos.intervalStartSec(),
                    pos.side(),
                    pos.entryPrice(),
                    exitPrice,
                    closedSizeUsd,
                    closedShares,
                    allocatedEntryFee + allocatedExitFee,
                    netPnl,
                    exitReason,
                    pos.modelProbability(),
                    pos.marketPrice(),
                    pos.edge(),
                    netPnl > 0.0,
                    realizedEquityUsd
            ));
            double remainingShares = pos.shares() - closedShares;
            sharesToClose -= closedShares;
            if (remainingShares <= EPS) {
                rec.settledPositions.remove(i);
            } else {
                rec.settledPositions.set(i, pos.withRemainingShares(remainingShares, pos.entryFee() - allocatedEntryFee));
                i++;
            }
        }
    }

    private void advanceClock(long timestampMs) {
        if (timestampMs > this.currentClockMs) {
            this.currentClockMs = timestampMs;
        }
        if (pendingSettlementCount > 0) {
            flushMaturedSettlements();
        }
    }

    private void enqueueOrReleaseProceeds(long baseTimestampMs, long delayMs, double amountUsd) {
        if (amountUsd <= EPS) {
            return;
        }
        if (delayMs <= 0L || warmupMode) {
            cashBalanceUsd += amountUsd;
            return;
        }
        long releaseTsMs = Math.max(currentClockMs, baseTimestampMs) + delayMs;
        if (pendingSettlementCount == pendingSettlementReleaseTsMs.length) {
            int newCap = pendingSettlementReleaseTsMs.length << 1;
            pendingSettlementReleaseTsMs = java.util.Arrays.copyOf(pendingSettlementReleaseTsMs, newCap);
            pendingSettlementAmountsUsd = java.util.Arrays.copyOf(pendingSettlementAmountsUsd, newCap);
        }
        pendingSettlementReleaseTsMs[pendingSettlementCount] = releaseTsMs;
        pendingSettlementAmountsUsd[pendingSettlementCount] = amountUsd;
        pendingSettlementCount++;
        queuedSettlementUsd += amountUsd;
        if (tradeLifecycleListener != null && !warmupMode) {
            tradeLifecycleListener.onDelayedSettlementScheduled(releaseTsMs);
        }
    }

    private void flushMaturedSettlements() {
        int writeIdx = 0;
        double remainingQueuedUsd = 0.0;
        for (int i = 0; i < pendingSettlementCount; i++) {
            long relTs = pendingSettlementReleaseTsMs[i];
            double amt = pendingSettlementAmountsUsd[i];
            if (currentClockMs >= relTs) {
                cashBalanceUsd += amt;
            } else {
                pendingSettlementReleaseTsMs[writeIdx] = relTs;
                pendingSettlementAmountsUsd[writeIdx] = amt;
                remainingQueuedUsd += amt;
                writeIdx++;
            }
        }
        pendingSettlementCount = writeIdx;
        queuedSettlementUsd = writeIdx > 0 ? remainingQueuedUsd : 0.0;
    }

    private record MergedLegSummary(double costUsd, double feeUsd, long earliestEntryTsMs, long intervalStartSec) {
    }

    private MergedLegSummary deductPositionsForMergeFifo(TradeDirection side, double sharesToMerge) {
        double remaining = sharesToMerge;
        double totalCost = 0.0;
        double totalFee = 0.0;
        long earliestTs = 0L;
        long intervalSec = 0L;
        for (int i = 0; i < openPositions.size() && remaining > EPS; ) {
            Position pos = openPositions.get(i);
            if (pos.side() != side) {
                i++;
                continue;
            }
            if (earliestTs == 0L) {
                earliestTs = pos.entryTimestampMs();
                intervalSec = pos.intervalStartSec();
            }
            double closed = Math.min(remaining, pos.shares());
            double frac = closed / pos.shares();
            double closedCost = closed * pos.entryPrice();
            double closedFee = pos.entryFee() * frac;
            totalCost += closedCost;
            totalFee += closedFee;
            remaining -= closed;
            deductOpenPositionTotals(side, closed, closedCost);
            double leftShares = pos.shares() - closed;
            if (leftShares <= EPS) {
                openPositions.remove(i);
            } else {
                openPositions.set(i, pos.withRemainingShares(leftShares, pos.entryFee() - closedFee));
                i++;
            }
        }
        return new MergedLegSummary(totalCost, totalFee, earliestTs, intervalSec);
    }

    private void clearAndCancelActiveOrdersAtBoundary(long boundaryTimestampMs) {
        if (!activeOrders.isEmpty()) {
            if (executionGateway != null) {
                List<String> clientOrderIds = new ArrayList<>(activeOrders.size());
                List<String> clobOrderIds = new ArrayList<>(activeOrders.size());
                for (TrackedOrder tracked : activeOrders.values()) {
                    archiveClosedOrderForLateFills(tracked);
                    clientOrderIds.add(tracked.command.clientOrderId());
                    if (!tracked.clobOrderId.isEmpty()) {
                        clobOrderIds.add(tracked.clobOrderId);
                    }
                }
                executionGateway.cancelAllOrders(
                        Collections.unmodifiableList(clientOrderIds),
                        Collections.unmodifiableList(clobOrderIds),
                        boundaryTimestampMs);
            } else {
                for (TrackedOrder tracked : activeOrders.values()) {
                    archiveClosedOrderForLateFills(tracked);
                }
            }
            clearActiveOrdersMap();
        }
        reservedBuyUsd = 0.0;
        if (collateralReservationGuard != null && collateralInstanceId != null) {
            collateralReservationGuard.releaseAllForInstance(collateralInstanceId);
        }
        reservedSellSharesUp = 0.0;
        reservedSellSharesDown = 0.0;
    }

    /**
     * Reconciles a previously settled candle against Polymarket's authoritative Gamma resolution outcome
     * when local PolyBolt TWAP settlement disagreed (e.g. tight candles near strike), adjusting
     * {@code realizedEquityUsd}, {@code cashBalanceUsd} / pending settlements, and {@code completedTradesHistory}
     * to the exact cent.
     *
     * @param candleStartSec       settled candle start timestamp in epoch seconds UTC
     * @param authoritativeOutcome authoritative Gamma resolution ({@link TradeDirection#UP} or {@link TradeDirection#DOWN})
     * @param nowMs                reconciliation timestamp in epoch milliseconds UTC
     * @return {@link Optional} containing {@link CandleReconciliationResult} if outcome flipped, or empty if already matching
     */
    public Optional<CandleReconciliationResult> reconcileSettledCandleOutcome(
            long candleStartSec,
            TradeDirection authoritativeOutcome,
            long nowMs) {
        if (candleStartSec <= 0L || authoritativeOutcome == null || !authoritativeOutcome.isDirectional()) {
            return Optional.empty();
        }
        advanceClock(nowMs);
        SettledCandleRecord rec = recentSettledCandles.get(candleStartSec);
        if (rec == null || rec.outcome == authoritativeOutcome) {
            return Optional.empty();
        }
        TradeDirection previousOutcome = rec.outcome;
        rec.outcome = authoritativeOutcome;
        recentSettledOutcomes.put(candleStartSec, authoritativeOutcome);

        double payoutDeltaUsd = 0.0;
        double newTotalPayoutUsd = 0.0;
        List<TradeRecord> corrected = new ArrayList<>(rec.settledPositions.size() + rec.lateSoldTrades.size());
        corrected.addAll(rec.lateSoldTrades);
        double runningEquity = realizedEquityUsd;
        for (Position pos : rec.settledPositions) {
            double oldExit = (pos.side() == previousOutcome) ? 1.00 : 0.00;
            double newExit = (pos.side() == authoritativeOutcome) ? 1.00 : 0.00;
            double oldPayout = pos.shares() * oldExit;
            double newPayout = pos.shares() * newExit;
            double delta = newPayout - oldPayout;
            payoutDeltaUsd += delta;
            newTotalPayoutUsd += newPayout;
            runningEquity += delta;
            double newNetPnl = newPayout - pos.sizeUsd() - pos.entryFee();
            corrected.add(new TradeRecord(
                    Instant.ofEpochMilli(pos.entryTimestampMs()).toString(),
                    pos.intervalStartSec(),
                    pos.side(),
                    pos.entryPrice(),
                    newExit,
                    pos.sizeUsd(),
                    pos.shares(),
                    pos.entryFee(),
                    newNetPnl,
                    "Resolution (Gamma Reconciled)",
                    pos.modelProbability(),
                    pos.marketPrice(),
                    pos.edge(),
                    newNetPnl > 0.0,
                    runningEquity
            ));
        }
        realizedEquityUsd = runningEquity;
        applySettlementPayoutDelta(candleStartSec, payoutDeltaUsd, nowMs);

        if (!corrected.isEmpty()) {
            List<TradeRecord> rebuilt = new ArrayList<>(completedTradesHistory.size() + corrected.size());
            boolean insertedCorrected = false;
            for (TradeRecord existing : completedTradesHistory) {
                boolean isTargetResolution = existing.intervalStartSec() == candleStartSec
                        && existing.exitReason() != null
                        && (existing.exitReason().startsWith("Resolution")
                        || existing.exitReason().contains("Late /ws/user SELL"));
                if (isTargetResolution) {
                    if (!insertedCorrected) {
                        rebuilt.addAll(corrected);
                        insertedCorrected = true;
                    }
                    continue;
                }
                rebuilt.add(existing);
            }
            if (!insertedCorrected) {
                rebuilt.addAll(corrected);
            }
            double sumRebuiltNetPnl = 0.0;
            for (TradeRecord tr : rebuilt) {
                sumRebuiltNetPnl += tr.netPnl();
            }
            double chainBal = realizedEquityUsd - sumRebuiltNetPnl;
            List<TradeRecord> normalized = new ArrayList<>(rebuilt.size());
            List<TradeRecord> normalizedTarget = new ArrayList<>(corrected.size());
            for (TradeRecord tr : rebuilt) {
                chainBal += tr.netPnl();
                TradeRecord updated = new TradeRecord(
                        tr.entryTimeUtc(),
                        tr.intervalStartSec(),
                        tr.side(),
                        tr.entryPrice(),
                        tr.exitPrice(),
                        tr.sizeUsd(),
                        tr.shares(),
                        tr.feeUsd(),
                        tr.netPnl(),
                        tr.exitReason(),
                        tr.modelProbability(),
                        tr.marketPrice(),
                        tr.edge(),
                        tr.isWin(),
                        chainBal
                );
                normalized.add(updated);
                if (updated.intervalStartSec() == candleStartSec
                        && updated.exitReason() != null
                        && (updated.exitReason().startsWith("Resolution")
                        || updated.exitReason().contains("Late /ws/user SELL"))) {
                    normalizedTarget.add(updated);
                }
            }
            completedTradesHistory.clear();
            completedTradesHistory.addAll(normalized);
            corrected = normalizedTarget;
        }
        if (tradeLifecycleListener != null && !warmupMode
                && executionGateway != null && !executionGateway.isSimulated()) {
            tradeLifecycleListener.onBalanceRefreshRequested();
        }
        return Optional.of(new CandleReconciliationResult(
                candleStartSec,
                previousOutcome,
                authoritativeOutcome,
                Collections.unmodifiableList(corrected),
                payoutDeltaUsd,
                newTotalPayoutUsd
        ));
    }

    /**
     * Authoritatively settles open positions that were deferred when PolyBolt missed a candle rollover window
     * ({@code > 10s}), preventing destructive position abandonment and ensuring exact Polymarket parity.
     *
     * @param candleStartSec       deferred candle start timestamp in epoch seconds UTC
     * @param authoritativeOutcome authoritative Gamma resolution ({@link TradeDirection#UP} or {@link TradeDirection#DOWN})
     * @param settlementTimeMs     settlement timestamp in epoch milliseconds UTC
     * @return unmodifiable list of newly settled {@link TradeRecord}s (empty if candle was not pending)
     */
    public List<TradeRecord> settleMissedRolloverCandle(
            long candleStartSec,
            TradeDirection authoritativeOutcome,
            long settlementTimeMs) {
        if (candleStartSec <= 0L || authoritativeOutcome == null || !authoritativeOutcome.isDirectional()) {
            return List.of();
        }
        advanceClock(settlementTimeMs);
        PendingMissedRolloverCandle pending = pendingMissedRolloverCandles.remove(candleStartSec);
        if (pending == null) {
            return List.of();
        }
        recentSettledOutcomes.put(candleStartSec, authoritativeOutcome);

        List<TradeRecord> settledRecords = new ArrayList<>(pending.positions.size());
        double totalPayoutUsd = pending.deferredUnmergedPayoutUsd;
        for (Position pos : pending.positions) {
            double exitPrice = (pos.side() == authoritativeOutcome) ? 1.00 : 0.00;
            double payout = pos.shares() * exitPrice;
            double netPnl = payout - pos.sizeUsd() - pos.entryFee();
            totalPayoutUsd += payout;
            realizedEquityUsd += netPnl;
            boolean isWin = netPnl > 0.0;
            TradeRecord record = new TradeRecord(
                    Instant.ofEpochMilli(pos.entryTimestampMs()).toString(),
                    pos.intervalStartSec(),
                    pos.side(),
                    pos.entryPrice(),
                    exitPrice,
                    pos.sizeUsd(),
                    pos.shares(),
                    pos.entryFee(),
                    netPnl,
                    "Resolution (Gamma Fallback)",
                    pos.modelProbability(),
                    pos.marketPrice(),
                    pos.edge(),
                    isWin,
                    realizedEquityUsd
            );
            settledRecords.add(record);
            completedTradesHistory.add(record);
            if (tradeLifecycleListener != null && !warmupMode) {
                tradeLifecycleListener.onTradeClosed(record);
            }
        }
        recentSettledCandles.put(candleStartSec,
                new SettledCandleRecord(candleStartSec, authoritativeOutcome, pending.positions));

        if (totalPayoutUsd > EPS) {
            if (executionGateway != null && executionGateway.supportsLivePositionSettlement() && !warmupMode) {
                addLivePendingRedeem(candleStartSec, totalPayoutUsd);
                executionGateway.scheduleRedeemPositions(candleStartSec, totalPayoutUsd, settlementTimeMs);
            } else {
                cashBalanceUsd += totalPayoutUsd;
            }
        }
        List<TradeRecord> immutable = Collections.unmodifiableList(settledRecords);
        if (tradeLifecycleListener != null && !warmupMode) {
            tradeLifecycleListener.onCandleSettled(
                    candleStartSec, authoritativeOutcome, immutable);
        }
        return immutable;
    }

    private void applySettlementPayoutDelta(long candleStartSec, double payoutDeltaUsd, long nowMs) {
        if (Math.abs(payoutDeltaUsd) <= EPS) {
            return;
        }
        boolean liveRelayerSettlement = executionGateway != null
                && executionGateway.supportsLivePositionSettlement()
                && !warmupMode;
        if (payoutDeltaUsd > 0.0) {
            if (liveRelayerSettlement) {
                addLivePendingRedeem(candleStartSec, payoutDeltaUsd);
                executionGateway.scheduleRedeemPositions(candleStartSec, payoutDeltaUsd, nowMs);
            } else {
                cashBalanceUsd += payoutDeltaUsd;
            }
            return;
        }
        double toDeduct = -payoutDeltaUsd;
        if (candleStartSec > 0L && livePendingRedeemByCandle.containsKey(candleStartSec)) {
            double tracked = Math.max(0.0, livePendingRedeemByCandle.get(candleStartSec));
            double cut = Math.min(tracked, toDeduct);
            livePendingRedeemByCandle.put(candleStartSec, Math.max(0.0, tracked - cut));
            livePendingRedeemUsd = Math.max(0.0, livePendingRedeemUsd - cut);
            toDeduct -= cut;
        }
        if (pendingSettlementCount > 0 && toDeduct > EPS) {
            int writeIdx = 0;
            double remainingQueued = 0.0;
            for (int i = 0; i < pendingSettlementCount; i++) {
                long relTs = pendingSettlementReleaseTsMs[i];
                double amt = pendingSettlementAmountsUsd[i];
                if (toDeduct > EPS) {
                    double cut = Math.min(amt, toDeduct);
                    amt -= cut;
                    toDeduct -= cut;
                }
                if (amt > EPS) {
                    pendingSettlementReleaseTsMs[writeIdx] = relTs;
                    pendingSettlementAmountsUsd[writeIdx] = amt;
                    remainingQueued += amt;
                    writeIdx++;
                }
            }
            pendingSettlementCount = writeIdx;
            queuedSettlementUsd = writeIdx > 0 ? remainingQueued : 0.0;
        }
        if (toDeduct > EPS) {
            double cashCut = Math.min(cashBalanceUsd, toDeduct);
            cashBalanceUsd = Math.max(0.0, cashBalanceUsd - cashCut);
            if (collateralReservationGuard != null && cashCut > EPS) {
                collateralReservationGuard.adjustWalletBalanceUsd(-cashCut);
            }
        }
    }

    private void deferMissedRolloverCandle() {
        long missedStartSec = activeCandleStartSec;
        clearAndCancelActiveOrdersAtBoundary(currentClockMs);
        double deferredUnmergedPayoutUsd = this.unmergedPairedPayoutUsd;
        this.unmergedPairedPayoutUsd = 0.0;
        if (!openPositions.isEmpty() && missedStartSec > 0L && !warmupMode) {
            pendingMissedRolloverCandles.put(missedStartSec, new PendingMissedRolloverCandle(
                    missedStartSec,
                    deferredUnmergedPayoutUsd,
                    openPositions
            ));
            clearOpenPositions();
            activeStrategy.onCandleResolution(TradeDirection.NO_TRADE);
            if (tradeLifecycleListener != null) {
                tradeLifecycleListener.onCandleRolloverMissed(missedStartSec);
            }
            return;
        }
        if (deferredUnmergedPayoutUsd > EPS && missedStartSec > 0L) {
            if (executionGateway != null && executionGateway.supportsLivePositionSettlement() && !warmupMode) {
                addLivePendingRedeem(missedStartSec, deferredUnmergedPayoutUsd);
                executionGateway.scheduleRedeemPositions(missedStartSec, deferredUnmergedPayoutUsd, currentClockMs);
            } else {
                enqueueOrReleaseProceeds(currentClockMs, redeemSettlementDelayMs, deferredUnmergedPayoutUsd);
            }
        }
        clearOpenPositions();
        activeStrategy.onCandleResolution(TradeDirection.NO_TRADE);
    }

    private void archiveClosedOrderForLateFills(TrackedOrder tracked) {
        if (tracked == null || tracked.remainingShares <= EPS || tracked.command == null) {
            return;
        }
        String cid = tracked.command.clientOrderId();
        if (cid == null || cid.isBlank()) {
            return;
        }
        String clobTokenId = tracked.side == TradeDirection.UP
                ? orderBook.getUpTokenId()
                : orderBook.getDownTokenId();
        recentlyClosedOrders.put(cid, new ClosedOrderRecord(tracked, clobTokenId));
    }

    private void clearActiveOrdersMap() {
        activeOrders.clear();
        cachedOpenOrdersSnapshot = List.of();
        openOrdersSnapshotDirty = false;
    }

    private void addOpenPosition(Position pos) {
        openPositions.add(pos);
        if (pos.side() == TradeDirection.UP) {
            openUpShares += pos.shares();
            openUpCostUsd += pos.sizeUsd();
        } else if (pos.side() == TradeDirection.DOWN) {
            openDownShares += pos.shares();
            openDownCostUsd += pos.sizeUsd();
        }
    }

    private void clearOpenPositions() {
        openPositions.clear();
        openUpShares = 0.0;
        openUpCostUsd = 0.0;
        openDownShares = 0.0;
        openDownCostUsd = 0.0;
    }

    private void deductOpenPositionTotals(TradeDirection side, double closedShares, double closedSizeUsd) {
        if (side == TradeDirection.UP) {
            openUpShares = Math.max(0.0, openUpShares - closedShares);
            openUpCostUsd = Math.max(0.0, openUpCostUsd - closedSizeUsd);
            if (openUpShares <= EPS) {
                openUpShares = 0.0;
                openUpCostUsd = 0.0;
            }
        } else if (side == TradeDirection.DOWN) {
            openDownShares = Math.max(0.0, openDownShares - closedShares);
            openDownCostUsd = Math.max(0.0, openDownCostUsd - closedSizeUsd);
            if (openDownShares <= EPS) {
                openDownShares = 0.0;
                openDownCostUsd = 0.0;
            }
        }
    }

    private double getReservedSellShares(TradeDirection side) {
        return side == TradeDirection.UP ? reservedSellSharesUp : reservedSellSharesDown;
    }

    private void addReservedSellShares(TradeDirection side, double shares) {
        if (side == TradeDirection.UP) {
            reservedSellSharesUp += shares;
        } else if (side == TradeDirection.DOWN) {
            reservedSellSharesDown += shares;
        }
    }

    private void releaseReservedSellShares(TradeDirection side, double shares) {
        if (side == TradeDirection.UP) {
            reservedSellSharesUp = Math.max(0.0, reservedSellSharesUp - shares);
        } else if (side == TradeDirection.DOWN) {
            reservedSellSharesDown = Math.max(0.0, reservedSellSharesDown - shares);
        }
    }

    private void releaseTrackedOrderReservations(TrackedOrder tracked) {
        if (tracked.reservedCollateralUsd > 0.0) {
            double released = tracked.reservedCollateralUsd;
            reservedBuyUsd = Math.max(0.0, reservedBuyUsd - released);
            if (collateralReservationGuard != null && collateralInstanceId != null) {
                collateralReservationGuard.releaseBuyCollateral(collateralInstanceId, released);
            }
            tracked.reservedCollateralUsd = 0.0;
        }
        if (tracked.reservedShares > 0.0) {
            releaseReservedSellShares(tracked.side, tracked.reservedShares);
            tracked.reservedShares = 0.0;
        }
    }

    private double resolveFillMarketPrice(
            TradeDirection side,
            boolean makerFill,
            boolean onActiveCandle,
            double submitMarketRefPrice,
            double executedPrice) {
        if (onActiveCandle) {
            return makerFill
                    ? resolveCurrentMarketMid(side, executedPrice)
                    : resolveCurrentMarketAsk(side, executedPrice);
        }
        return (Double.isFinite(submitMarketRefPrice) && submitMarketRefPrice > 0.0 && submitMarketRefPrice <= 1.0)
                ? submitMarketRefPrice
                : executedPrice;
    }

    private double resolveFillModelProb(
            TradeDirection side,
            boolean onActiveCandle,
            double submitModelProb,
            double fallbackMarketRefPrice) {
        if (onActiveCandle) {
            double pUp = activeStrategy.getLastModelProbabilityUp();
            if (Double.isFinite(pUp) && pUp > 0.0 && pUp < 1.0) {
                return side == TradeDirection.UP ? pUp : (1.0 - pUp);
            }
        }
        if (Double.isFinite(submitModelProb) && submitModelProb > 0.0 && submitModelProb < 1.0) {
            return submitModelProb;
        }
        return Math.clamp(fallbackMarketRefPrice, 0.001, 0.999);
    }

    private double resolveCurrentMarketMid(TradeDirection side, double fallbackPrice) {
        double bid = side == TradeDirection.UP ? orderBook.getBestBidUp() : orderBook.getBestBidDown();
        double ask = side == TradeDirection.UP ? orderBook.getBestAskUp() : orderBook.getBestAskDown();
        boolean validBid = Double.isFinite(bid) && bid > 0.0 && bid <= 1.0;
        boolean validAsk = Double.isFinite(ask) && ask > 0.0 && ask <= 1.0;
        if (validBid && validAsk) {
            return 0.5 * (bid + ask);
        }
        if (validBid) {
            return bid;
        }
        if (validAsk) {
            return ask;
        }
        if (latestDispatchedQuote != null) {
            double qBid = side == TradeDirection.UP ? latestDispatchedQuote.bestBidUp() : latestDispatchedQuote.bestBidDown();
            double qAsk = side == TradeDirection.UP ? latestDispatchedQuote.bestAskUp() : latestDispatchedQuote.bestAskDown();
            boolean validQBid = Double.isFinite(qBid) && qBid > 0.0 && qBid <= 1.0;
            boolean validQAsk = Double.isFinite(qAsk) && qAsk > 0.0 && qAsk <= 1.0;
            if (validQBid && validQAsk) {
                return 0.5 * (qBid + qAsk);
            }
            if (validQBid) {
                return qBid;
            }
            if (validQAsk) {
                return qAsk;
            }
        }
        return fallbackPrice;
    }

    private double resolveCurrentMarketAsk(TradeDirection side, double fallbackLimitPrice) {
        double ask = side == TradeDirection.UP ? orderBook.getBestAskUp() : orderBook.getBestAskDown();
        if (Double.isFinite(ask) && ask > 0.0 && ask <= 1.0) {
            return ask;
        }
        if (latestDispatchedQuote != null) {
            double qAsk = side == TradeDirection.UP ? latestDispatchedQuote.bestAskUp() : latestDispatchedQuote.bestAskDown();
            if (Double.isFinite(qAsk) && qAsk > 0.0 && qAsk <= 1.0) {
                return qAsk;
            }
        }
        return fallbackLimitPrice;
    }

    private void closeOpenPositionsFifo(
            TradeDirection side,
            double totalSoldShares,
            double exitPrice,
            double appliedFeeRate) {
        closePositionsListFifo(openPositions, true, side, totalSoldShares, exitPrice, appliedFeeRate);
    }

    private void closePositionsListFifo(
            List<Position> targetPositions,
            boolean updateActiveOpenTotals,
            TradeDirection side,
            double totalSoldShares,
            double exitPrice,
            double appliedFeeRate) {
        double sharesToClose = totalSoldShares;
        double totalExitFee = PolymarketFeeSchedule.computeFeeUsd(totalSoldShares, exitPrice, appliedFeeRate);
        String exitReason = String.format(Locale.ROOT, "Early Exit (%.2f)", exitPrice);

        for (int i = 0; i < targetPositions.size() && sharesToClose > EPS; ) {
            Position pos = targetPositions.get(i);
            if (pos.side() != side) {
                i++;
                continue;
            }
            double closedShares = Math.min(sharesToClose, pos.shares());
            double posFraction = closedShares / pos.shares();
            double allocatedEntryFee = pos.entryFee() * posFraction;
            double allocatedExitFee = totalExitFee * (closedShares / totalSoldShares);
            double closedSizeUsd = closedShares * pos.entryPrice();
            double payout = closedShares * exitPrice;
            double netPnl = payout - closedSizeUsd - allocatedEntryFee - allocatedExitFee;

            double netProceeds = Math.max(0.0, payout - allocatedExitFee);
            cashBalanceUsd += netProceeds;
            if (collateralReservationGuard != null && collateralInstanceId != null && netProceeds > 0.0) {
                collateralReservationGuard.onSellFillProceeds(netProceeds);
            }
            realizedEquityUsd += netPnl;
            boolean isWin = netPnl > 0.0;

            TradeRecord record = new TradeRecord(
                    Instant.ofEpochMilli(pos.entryTimestampMs()).toString(),
                    pos.intervalStartSec(),
                    pos.side(),
                    pos.entryPrice(),
                    exitPrice,
                    closedSizeUsd,
                    closedShares,
                    allocatedEntryFee + allocatedExitFee,
                    netPnl,
                    exitReason,
                    pos.modelProbability(),
                    pos.marketPrice(),
                    pos.edge(),
                    isWin,
                    realizedEquityUsd
            );
            completedTradesHistory.add(record);
            if (tradeLifecycleListener != null && !warmupMode) {
                tradeLifecycleListener.onTradeClosed(record);
            }

            double remainingShares = pos.shares() - closedShares;
            sharesToClose -= closedShares;
            if (updateActiveOpenTotals) {
                deductOpenPositionTotals(side, closedShares, closedSizeUsd);
            }
            if (remainingShares <= EPS) {
                targetPositions.remove(i);
            } else {
                targetPositions.set(i, pos.withRemainingShares(remainingShares, pos.entryFee() - allocatedEntryFee));
                i++;
            }
        }
    }
}
