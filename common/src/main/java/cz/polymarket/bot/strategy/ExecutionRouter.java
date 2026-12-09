package cz.polymarket.bot.strategy;

import java.util.List;

/**
 * Interface for routing orders and position merge requests to an execution engine.
 * Implemented by:
 * - Backtest simulated matching engine
 * - Paper trading virtual execution router
 * - Live Polymarket CLOB + Relayer order gateway
 */
public interface ExecutionRouter {

    /**
     * Submits an order command to the underlying execution engine.
     *
     * @param command the order command
     */
    void submitOrder(OrderCommand command);

    /**
     * Submits a batch of order commands atomically (up to 15 orders via {@code POST /orders} in {@code LIVE}).
     *
     * @param commands list of order commands
     */
    default void submitOrders(List<OrderCommand> commands) {
        if (commands == null) {
            return;
        }
        for (int i = 0, n = commands.size(); i < n; i++) {
            submitOrder(commands.get(i));
        }
    }

    /**
     * Requests cancellation of an open order by {@code clientOrderId}.
     *
     * @param clientOrderId the client-assigned order ID
     */
    void cancelOrder(String clientOrderId);

    /**
     * Requests atomic batch cancellation of the specified open orders by {@code clientOrderId}
     * (dispatched as a single {@code DELETE /orders} call in {@code LIVE} when two or more orders are active).
     *
     * @param clientOrderIds list of client-assigned order IDs to cancel
     */
    default void cancelOrders(List<String> clientOrderIds) {
        if (clientOrderIds == null) {
            return;
        }
        for (int i = 0, n = clientOrderIds.size(); i < n; i++) {
            cancelOrder(clientOrderIds.get(i));
        }
    }

    /**
     * Requests bulk cancellation of all active in-flight and resting orders.
     */
    default void cancelAllOrders() {
    }

    /**
     * Requests merging paired whole {@code UP + DOWN} conditional token positions
     * ({@code floor(min(availableUp, availableDown))}) back into {@code $1.00} collateral per paired share.
     *
     * @return number of whole paired shares initiated for merge ({@code 0} if none eligible or merge in flight)
     */
    default long requestMergePairedPositions() {
        return 0L;
    }
}
