package cz.polymarket.bot.calculator;

/**
 * Immutable snapshot of order lifecycle and execution quality counters shared across
 * {@code LIVE}, {@code PAPER}, and {@code BACKTEST} runtimes.
 *
 * @param ordersSubmitted     cumulative orders accepted locally and dispatched to the execution gateway
 * @param ordersFilled        distinct submitted orders that received at least one fill ({@code <= ordersSubmitted})
 * @param fillEvents          total individual fill / partial-fill execution events received
 * @param ordersCancelled     submitted orders cancelled cleanly
 * @param ordersRejected      submitted orders rejected or expired by the exchange / execution gateway
 * @param ordersRejectedLocal orders blocked locally before submission (balance, minimum size, duplicate ID)
 * @param latePostCancelFills maker fills booked after prior cancel or candle rollover
 */
public record ExecutionMetrics(
        long ordersSubmitted,
        long ordersFilled,
        long fillEvents,
        long ordersCancelled,
        long ordersRejected,
        long ordersRejectedLocal,
        long latePostCancelFills
) {
    /** Zeroed execution metrics baseline. */
    public static final ExecutionMetrics EMPTY = new ExecutionMetrics(0L, 0L, 0L, 0L, 0L, 0L, 0L);

    /**
     * Returns the cancel-to-fill ratio ({@code ordersCancelled / ordersFilled}), or {@code 0.0} when no orders filled.
     *
     * @return cancel-to-fill ratio
     */
    public double cancelToFillRatio() {
        return ordersFilled > 0L ? ((double) ordersCancelled / (double) ordersFilled) : 0.0;
    }
}
