package cz.polymarket.bot.backtest.data;

/**
 * Per-market equity, execution quality, and outcome point recorded for every evaluated Polymarket market
 * (including markets with zero trades so multi-run comparison shares an aligned timeline).
 *
 * @param tStart              candle interval start timestamp in epoch seconds UTC
 * @param dateUtc             UTC date string ({@code yyyy-MM-dd})
 * @param tradesCount         count of closed trade fill records in this market
 * @param winningTrades       count of winning trade fill records in this market
 * @param netPnl              aggregated net PnL in USD for this market
 * @param feesUsd             aggregated fees/rebates in USD for this market
 * @param ordersSubmitted     count of submitted orders during this market
 * @param ordersFilled        count of distinct filled orders during this market
 * @param fillEvents          count of individual fill events during this market
 * @param ordersCancelled     count of cancelled orders during this market
 * @param ordersRejected      count of exchange/gateway rejected orders during this market
 * @param ordersRejectedLocal count of pre-submit locally rejected orders during this market
 * @param latePostCancelFills count of late maker fills booked after cancel/rollover during this market
 * @param evaluated           whether the market had valid metadata and was evaluated
 * @param balanceAfter        cumulative account balance in USD immediately after this market
 */
public record MarketEquityPoint(
        long tStart,
        String dateUtc,
        int tradesCount,
        int winningTrades,
        double netPnl,
        double feesUsd,
        int ordersSubmitted,
        int ordersFilled,
        int fillEvents,
        int ordersCancelled,
        int ordersRejected,
        int ordersRejectedLocal,
        int latePostCancelFills,
        boolean evaluated,
        double balanceAfter
) {
}
