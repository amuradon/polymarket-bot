package cz.polymarket.bot.strategy;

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
     * Requests an asynchronous refresh of the account collateral balance from Polymarket in live trading
     * (no-op in paper trading and backtesting).
     */
    default void refreshAccountBalance() {
    }
}
