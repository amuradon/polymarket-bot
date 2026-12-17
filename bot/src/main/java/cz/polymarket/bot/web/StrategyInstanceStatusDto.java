package cz.polymarket.bot.web;

import cz.polymarket.bot.calculator.PerformanceMetrics;
import cz.polymarket.bot.engine.OpenOrder;
import cz.polymarket.bot.engine.Position;
import cz.polymarket.bot.engine.StrategyInstanceConfig;
import cz.polymarket.bot.engine.StrategyRuntimeState;

import java.util.List;
import java.util.Map;

/**
 * Full runtime status snapshot for a single managed strategy instance.
 *
 * @param config                  instance configuration
 * @param runtimeState            operational {@link StrategyRuntimeState}
 * @param effectiveParams         complete map of effective strategy parameter values
 * @param appliedOverrides        subset of strategy parameters overriding defaults
 * @param cashBalanceUsd          current uninvested balance in USD
 * @param realizedEquityUsd       realized equity in USD
 * @param reservedBuyUsd          collateral reserved by active/in-flight {@code BUY} orders
 * @param pendingSettlementUsd    pending simulated or on-chain {@code MERGE}/{@code REDEEM} settlement in USD
 * @param openPositions           open positions held by this instance
 * @param openOrders              active resting/pending orders held by this instance
 * @param metrics                 aggregated per-candle trading performance metrics for this instance's execution lane
 * @param ordersSubmitted         cumulative submitted order count
 * @param ordersFilled            cumulative distinct filled order count ({@code <= ordersSubmitted})
 * @param fillEvents              cumulative individual fill / partial-fill event count
 * @param ordersCancelled         cumulative cleanly cancelled order count
 * @param ordersRejected          cumulative exchange/gateway rejected order count
 * @param ordersRejectedLocal     cumulative pre-submit locally rejected order count
 * @param latePostCancelFills     cumulative maker fills booked after prior cancel or rollover
 * @param lastOrderRttMs          most recent order round-trip latency in ms
 * @param clobCongested           {@code true} if the shared CLOB Congestion Circuit Breaker is currently tripped
 * @param clobEmaRttMs            exponential moving average CLOB RTT in ms
 * @param clobCongestionTripCount cumulative number of CLOB Congestion Circuit Breaker trips
 * @param reconciliationWarning   startup CLOB reconciliation alert message (empty when clean)
 * @param lastError               most recent isolated strategy execution error (empty when clean)
 */
public record StrategyInstanceStatusDto(
        StrategyInstanceConfig config,
        StrategyRuntimeState runtimeState,
        Map<String, Object> effectiveParams,
        Map<String, Object> appliedOverrides,
        double cashBalanceUsd,
        double realizedEquityUsd,
        double reservedBuyUsd,
        double pendingSettlementUsd,
        List<Position> openPositions,
        List<OpenOrder> openOrders,
        PerformanceMetrics metrics,
        long ordersSubmitted,
        long ordersFilled,
        long fillEvents,
        long ordersCancelled,
        long ordersRejected,
        long ordersRejectedLocal,
        long latePostCancelFills,
        long lastOrderRttMs,
        boolean clobCongested,
        double clobEmaRttMs,
        long clobCongestionTripCount,
        String reconciliationWarning,
        String lastError
) {
}
