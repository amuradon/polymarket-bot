package cz.polymarket.bot.strategy;

import cz.polymarket.bot.domain.PolymarketFeeSchedule;
import cz.polymarket.bot.engine.OpenOrder;
import java.util.List;

/**
 * Execution context provided to a {@link TradingStrategy} instance across {@code LIVE}, {@code PAPER},
 * and {@code BACKTEST} runtimes.
 * <p>
 * Provides access to order routing, account collateral balance, active resting maker orders,
 * inventory queries, and zero-allocation on-demand L2 orderbook sweep queries.
 */
public interface StrategyContext {

    /**
     * Returns the execution router for order submission and cancellation.
     *
     * @return execution router
     */
    ExecutionRouter getExecutionRouter();

    /**
     * Returns the candle timeframe bound to this strategy execution context.
     *
     * @return active timeframe
     */
    default cz.polymarket.bot.domain.Timeframe getTimeframe() {
        return cz.polymarket.bot.domain.Timeframe.FIFTEEN_MINUTES;
    }

    /**
     * Returns the initial or allocated base account capital in USD (invariant across realized profits/losses
     * and runtime restarts when non-compounding sizing is enabled), or {@code 0.0} when unspecified.
     *
     * @return initial allocated capital in USD ({@code >= 0.0})
     */
    default double getInitialCapitalUsd() {
        return 0.0;
    }

    /**
     * Returns the currently available (unreserved) account collateral balance in USD.
     *
     * @return available balance in USD
     */
    default double getAccountBalanceUsd() {
        return 0.0;
    }

    /**
     * Returns the USDC collateral currently reserved by active/in-flight {@code BUY} orders.
     *
     * @return reserved buy collateral in USD
     */
    default double getReservedBuyCollateralUsd() {
        return 0.0;
    }

    /**
     * Returns the count of currently active in-flight and resting orders without allocating a snapshot list.
     *
     * @return active open order count ({@code >= 0})
     */
    default int getOpenOrderCount() {
        return getOpenOrders().size();
    }

    /**
     * Returns an immutable snapshot of currently active in-flight and resting orders.
     *
     * @return active {@link OpenOrder} list
     */
    default List<OpenOrder> getOpenOrders() {
        return List.of();
    }

    /**
     * Returns total held conditional token shares for the given outcome side across all open positions.
     *
     * @param side outcome direction ({@link TradeDirection#UP} or {@link TradeDirection#DOWN})
     * @return total open shares ({@code >= 0.0})
     */
    default double getOpenShares(TradeDirection side) {
        return 0.0;
    }

    /**
     * Returns the share-weighted average entry price (VWAP, excluding fees) across all open positions on {@code side}.
     *
     * @param side outcome direction ({@link TradeDirection#UP} or {@link TradeDirection#DOWN})
     * @return open position VWAP in {@code (0.0, 1.0)}, or {@code 0.0} when no shares are held on {@code side}
     */
    default double getOpenPositionVwap(TradeDirection side) {
        return 0.0;
    }

    /**
     * Returns the effective resting share depth at {@code tick} ({@code 0..10_000}) on the specified side
     * with zero heap allocations.
     *
     * @param side  outcome direction ({@link TradeDirection#UP} or {@link TradeDirection#DOWN})
     * @param isBid {@code true} for bid levels, {@code false} for ask levels
     * @param tick  1-bps price tick in {@code [0, 10_000]}
     * @return resting depth in shares ({@code >= 0.0})
     */
    default double getRestingDepthAtTick(TradeDirection side, boolean isBid, int tick) {
        return 0.0;
    }

    /**
     * Returns the monotonic mutation version of the underlying canonical L2 order book.
     *
     * @return order book mutation counter
     */
    default long getOrderBookMutationVersion() {
        return 0L;
    }

    /**
     * Returns whether the underlying Polymarket CLOB order book is currently healthy, synchronized
     * with live exchange {@code best_bid_ask} hints, and free of sustained degradation anomalies.
     *
     * @return {@code true} if the order book is safe to quote and sweep against
     */
    default boolean isOrderBookHealthy() {
        return true;
    }

    /**
     * Returns the effective peer resting share depth at {@code tick} on {@code side}, automatically
     * subtracting the strategy's own resting shares on {@code LIVE} gateways so {@code LIVE}, {@code PAPER},
     * and {@code BACKTEST} observe identical peer-only depth.
     *
     * @param side  outcome direction ({@link TradeDirection#UP} or {@link TradeDirection#DOWN})
     * @param isBid {@code true} for bid levels, {@code false} for ask levels
     * @param tick  1-bps price tick in {@code [0, 10_000]}
     * @return peer resting share depth ({@code >= 0.0})
     */
    default double getPeerRestingDepthAtTick(TradeDirection side, boolean isBid, int tick) {
        return getRestingDepthAtTick(side, isBid, tick);
    }

    /**
     * Returns the highest peer-only resting bid price in {@code (0.0, 1.0)} for {@code side}, automatically
     * subtracting the strategy's own resting shares on {@code LIVE} execution gateways so {@code LIVE},
     * {@code PAPER}, and {@code BACKTEST} observe identical peer-only top-of-book bid prices.
     * Returns {@code 0.0} when no peer bid liquidity exists on {@code side}, or {@link Double#NaN} when
     * the context is not backed by an initialized L2 order book.
     *
     * @param side outcome direction ({@link TradeDirection#UP} or {@link TradeDirection#DOWN})
     * @return peer best bid price in {@code [0.0, 1.0)}, or {@link Double#NaN} if unbacked
     */
    default double getPeerBestBid(TradeDirection side) {
        return Double.NaN;
    }

    /**
     * Returns the last accepted Polymarket CLOB exchange server timestamp in ms for {@code side},
     * or {@code -1} when unavailable.
     *
     * @param side outcome direction ({@link TradeDirection#UP} or {@link TradeDirection#DOWN})
     * @return last accepted book server timestamp in ms, or {@code -1}
     */
    default long getLastBookServerTimestampMs(TradeDirection side) {
        return -1L;
    }

    /**
     * Returns the latest recorded Polymarket CLOB {@code last_trade_price} exchange server timestamp in ms,
     * or {@link Long#MIN_VALUE} when no trade has been observed yet.
     *
     * @return latest CLOB trade server timestamp in ms, or {@link Long#MIN_VALUE}
     */
    default long getLastClobTradeServerTimestampMs() {
        return Long.MIN_VALUE;
    }

    /**
     * Returns the latest recorded Polymarket CLOB {@code last_trade_price} local receipt timestamp in ms,
     * or {@link Long#MIN_VALUE} when no trade has been observed yet.
     *
     * @return latest CLOB trade receipt timestamp in ms, or {@link Long#MIN_VALUE}
     */
    default long getLastClobTradeReceiptTimestampMs() {
        return Long.MIN_VALUE;
    }

    /**
     * Computes the regularized, distance-decayed Level 2 peer orderbook imbalance in {@code (-1.0, +1.0)}
     * for {@code side} with zero heap allocations, automatically subtracting the strategy's own resting
     * quotes on {@code LIVE} execution gateways to maintain strict {@code LIVE} / {@code PAPER} / {@code BACKTEST} parity.
     *
     * @param side        outcome direction ({@link TradeDirection#UP} or {@link TradeDirection#DOWN})
     * @param windowTicks lookback depth window in 1-bps ticks around peer BBO (e.g. {@code 300} = {@code $0.03})
     * @param decayTicks  hyperbolic half-weight distance scale in 1-bps ticks (e.g. {@code 100.0} = {@code $0.01})
     * @param priorShares positive share prior regularizing thin/empty books (e.g. {@code 25.0})
     * @return distance-decayed peer L2 orderbook imbalance in {@code (-1.0, +1.0)}
     */
    default double computePeerBookImbalance(
            TradeDirection side,
            int windowTicks,
            double decayTicks,
            double priorShares) {
        return 0.0;
    }

    /**
     * Returns collateral proceeds in USD currently awaiting {@code MERGE} or post-candle {@code REDEEM} settlement.
     *
     * @return pending settlement USD
     */
    default double getPendingSettlementUsd() {
        return 0.0;
    }

    /**
     * Returns held conditional token shares for {@code side} available for new {@code SELL} orders
     * (total open shares minus shares already reserved by open/in-flight {@code SELL} orders).
     *
     * @param side outcome direction ({@link TradeDirection#UP} or {@link TradeDirection#DOWN})
     * @return unreserved sellable shares ({@code >= 0.0})
     */
    default double getAvailableSharesToSell(TradeDirection side) {
        return 0.0;
    }

    /**
     * Estimates the total share quantity fillable at or below {@code limitPrice} for a marketable {@code BUY}
     * order on the given outcome side against current effective L2 orderbook depth.
     *
     * @param side       directional outcome ({@link TradeDirection#UP} or {@link TradeDirection#DOWN})
     * @param limitPrice maximum acceptable execution price in {@code (0.0, 1.0]}
     * @return fillable share quantity ({@code >= 0.0}), or {@link Double#POSITIVE_INFINITY} when unbacked by an L2 book
     */
    default double estimateBuyFillableShares(TradeDirection side, double limitPrice) {
        return Double.POSITIVE_INFINITY;
    }

    /**
     * Estimates the volume-weighted average fill price (VWAP) for a marketable {@code BUY} order of
     * {@code requestedShares} capped at {@code limitPrice} against current effective L2 orderbook depth.
     * <p>
     * Returns {@link Double#NaN} when an attached L2 orderbook has zero fillable shares at or below {@code limitPrice},
     * or {@code 0.0} in lightweight synthetic unit-test contexts without an attached L2 book (indicating top-of-book fallback).
     *
     * @param side            directional outcome ({@link TradeDirection#UP} or {@link TradeDirection#DOWN})
     * @param requestedShares desired share quantity
     * @param limitPrice      maximum acceptable execution price in {@code (0.0, 1.0]}
     * @return estimated VWAP fill price in {@code (0.0, 1.0]}, {@link Double#NaN} when unfillable, or {@code 0.0} if unbacked
     */
    default double estimateBuyFillVwap(TradeDirection side, double requestedShares, double limitPrice) {
        return 0.0;
    }

    /**
     * Returns the active parabolic taker fee rate fraction (e.g. {@code 0.07} before {@code 2026-11-20 16:15Z},
     * {@code 0.05} thereafter) governing marketable executions in this context.
     *
     * @return active taker fee rate fraction ({@code >= 0.0})
     */
    default double getTakerFeeRate() {
        return PolymarketFeeSchedule.CURRENT_TAKER_FEE_RATE;
    }

    /**
     * Evaluates whether the shared CLOB Congestion Circuit Breaker is currently tripped at {@code nowMs}
     * according to the supplied thresholds (shared identically across {@code LIVE}, {@code PAPER},
     * and {@code BACKTEST}).
     *
     * @param nowMs        current evaluation timestamp in epoch milliseconds UTC
     * @param tripRttMs    single-sample HTTP RTT threshold in ms ({@code <= 0} disables RTT trip)
     * @param tripWsLagMs  single-sample {@code /ws/user} extra lag threshold in ms ({@code <= 0} disables WS lag trip)
     * @param recoverRttMs maximum healthy RTT in ms required to recover after cooldown
     * @param cooldownMs   minimum circuit-breaker hold duration in ms
     * @return {@code true} when CLOB congestion protection is active
     */
    default boolean isClobCongested(
            long nowMs,
            long tripRttMs,
            long tripWsLagMs,
            long recoverRttMs,
            long cooldownMs) {
        return false;
    }

    /**
     * Returns the most recently observed CLOB order/probe round-trip latency in milliseconds ({@code 0} if none).
     *
     * @return latest CLOB RTT in milliseconds
     */
    default long getLastClobOrderRttMs() {
        return 0L;
    }

    /**
     * Returns the current exponential moving average of observed CLOB RTT in milliseconds ({@code 0.0} if none).
     *
     * @return EMA of CLOB RTT in milliseconds
     */
    default double getClobEmaRttMs() {
        return 0.0;
    }

    /**
     * Requests an asynchronous refresh of the account collateral balance from Polymarket in live trading
     * (no-op in paper trading and backtesting).
     */
    default void refreshAccountBalance() {
    }
}
