package cz.polymarket.bot.engine;

import cz.polymarket.bot.strategy.OrderCommand;
import cz.polymarket.bot.strategy.TradeDirection;

import java.util.List;

/**
 * Pluggable order and position-settlement execution transport backing {@link CoreTradingEngine}.
 * <p>
 * Implemented by {@link SimulatedClobExecutionEngine} in both {@code PAPER} and {@code BACKTEST}
 * modes, and by the Polymarket EIP-712 + REST CLOB + Relayer v2 client adapter in {@code LIVE} mode.
 */
public interface OrderExecutionGateway {

    /**
     * Validated order entry inside a multi-order batch submission.
     *
     * @param command          original strategy order command
     * @param side             resolved binary token direction
     * @param isBuy            {@code true} for {@code BUY}, {@code false} for {@code SELL}
     * @param limitPriceMc     clamped limit price in millicents ({@code 1..999})
     * @param normalizedShares validated share quantity
     */
    record BatchOrderItem(
            OrderCommand command,
            TradeDirection side,
            boolean isBuy,
            int limitPriceMc,
            double normalizedShares
    ) {
    }

    /**
     * Submits a normalized, balance-validated order command to the execution venue.
     *
     * @param command           original strategy order command
     * @param side              resolved binary token direction ({@link TradeDirection#UP} or {@link TradeDirection#DOWN})
     * @param isBuy             {@code true} for {@code BUY}, {@code false} for {@code SELL}
     * @param limitPriceMc      clamped limit price in millicents ({@code 1..999})
     * @param normalizedShares  validated share quantity ({@code wholeShares} for {@code BUY}, open-capped shares for {@code SELL})
     * @param submitTimestampMs order submission timestamp in epoch milliseconds UTC
     */
    void executeOrder(
            OrderCommand command,
            TradeDirection side,
            boolean isBuy,
            int limitPriceMc,
            double normalizedShares,
            long submitTimestampMs);

    /**
     * Submits a batch of validated order items (dispatched as a single {@code POST /orders} call in {@code LIVE}).
     *
     * @param items             validated batch items
     * @param submitTimestampMs submission timestamp in epoch ms UTC
     */
    default void executeOrdersBatch(List<BatchOrderItem> items, long submitTimestampMs) {
        if (items == null) {
            return;
        }
        for (int i = 0, n = items.size(); i < n; i++) {
            BatchOrderItem item = items.get(i);
            executeOrder(item.command(), item.side(), item.isBuy(), item.limitPriceMc(), item.normalizedShares(), submitTimestampMs);
        }
    }

    /**
     * Requests cancellation of an in-flight or resting order if supported by the execution venue.
     *
     * @param clientOrderId client order identifier
     * @param clobOrderId   exchange-assigned CLOB order identifier (may be empty if not yet acknowledged)
     * @param timestampMs   cancellation request timestamp in epoch milliseconds UTC
     */
    default void cancelOrder(String clientOrderId, String clobOrderId, long timestampMs) {
    }

    /**
     * Requests atomic batch cancellation of a specific subset of active orders on the execution venue
     * (dispatched as a single {@code DELETE /orders} call in {@code LIVE}).
     *
     * @param clientOrderIds aligned list of client order identifiers to cancel
     * @param clobOrderIds   aligned list of known exchange CLOB order identifiers ({@code ""} when not yet acknowledged)
     * @param timestampMs    cancellation request timestamp in epoch milliseconds UTC
     */
    default void cancelOrdersBatch(
            List<String> clientOrderIds,
            List<String> clobOrderIds,
            long timestampMs) {
        if (clientOrderIds == null) {
            return;
        }
        for (int i = 0, n = clientOrderIds.size(); i < n; i++) {
            String clobId = (clobOrderIds != null && i < clobOrderIds.size()) ? clobOrderIds.get(i) : "";
            cancelOrder(clientOrderIds.get(i), clobId, timestampMs);
        }
    }

    /**
     * Requests bulk cancellation of all active in-flight and resting orders on the execution venue.
     *
     * @param clientOrderIds client order IDs
     * @param clobOrderIds   known exchange CLOB order IDs
     * @param timestampMs    cancellation request timestamp in epoch milliseconds UTC
     */
    default void cancelAllOrders(
            List<String> clientOrderIds,
            List<String> clobOrderIds,
            long timestampMs) {
    }

    /**
     * Indicates whether this gateway simulates execution locally against a private orderbook without
     * publishing the strategy's own resting orders into the public {@code /ws/market} L2 feed
     * ({@code true} in {@code PAPER} and {@code BACKTEST}; {@code false} in {@code LIVE}).
     *
     * @return {@code true} if simulated, {@code false} if live exchange execution
     */
    default boolean isSimulated() {
        return false;
    }

    /**
     * Indicates whether this gateway handles asynchronous on-chain {@code MERGE} and {@code REDEEM} settlement
     * ({@code true} in {@code LIVE} Relayer mode; {@code false} in simulated {@code PAPER}/{@code BACKTEST} mode).
     */
    default boolean supportsLivePositionSettlement() {
        return false;
    }

    /**
     * Dispatches an asynchronous on-chain {@code mergePositions} request via Polymarket Relayer in {@code LIVE} mode.
     *
     * @param wholeShares number of paired whole shares to merge
     * @param timestampMs request timestamp in epoch ms UTC
     */
    default void executeMergePositions(long wholeShares, long timestampMs) {
    }

    /**
     * Schedules asynchronous post-resolution {@code redeemPositions} via Polymarket Relayer in {@code LIVE} mode.
     *
     * @param settledCandleStartSec start epoch second of the resolved candle
     * @param expectedPayoutUsd     expected winning payout in USD
     * @param resolutionTimestampMs resolution timestamp in epoch ms UTC
     */
    default void scheduleRedeemPositions(long settledCandleStartSec, double expectedPayoutUsd, long resolutionTimestampMs) {
    }
}
