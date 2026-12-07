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
 * @param config                 instance configuration
 * @param runtimeState           operational {@link StrategyRuntimeState}
 * @param effectiveParams        complete map of effective strategy parameter values
 * @param appliedOverrides       subset of strategy parameters overriding defaults
 * @param cashBalanceUsd         current uninvested balance in USD
 * @param realizedEquityUsd      realized equity in USD
 * @param reservedBuyUsd         collateral reserved by active/in-flight {@code BUY} orders
 * @param openPositions          open positions held by this instance
 * @param openOrders             active resting/pending orders held by this instance
 * @param paperMetrics           aggregated paper trading performance metrics (or null in {@code LIVE}/{@code OFF})
 * @param ordersSubmitted        cumulative submitted order count
 * @param ordersFilled           cumulative filled order count
 * @param ordersRejected           cumulative rejected order count
 * @param lastOrderRttMs           most recent order round-trip latency in ms
 * @param clobCongested            {@code true} if the shared CLOB Congestion Circuit Breaker is currently tripped
 * @param clobEmaRttMs             exponential moving average CLOB RTT in ms
 * @param clobCongestionTripCount  cumulative number of CLOB Congestion Circuit Breaker trips
 * @param reconciliationWarning    startup CLOB reconciliation alert message (empty when clean)
 * @param lastError                most recent isolated strategy execution error (empty when clean)
 */
public record StrategyInstanceStatusDto(
        StrategyInstanceConfig config,
        StrategyRuntimeState runtimeState,
        Map<String, Object> effectiveParams,
        Map<String, Object> appliedOverrides,
        double cashBalanceUsd,
        double realizedEquityUsd,
        double reservedBuyUsd,
        List<Position> openPositions,
        List<OpenOrder> openOrders,
        PerformanceMetrics paperMetrics,
        long ordersSubmitted,
        long ordersFilled,
        long ordersRejected,
        long lastOrderRttMs,
        boolean clobCongested,
        double clobEmaRttMs,
        long clobCongestionTripCount,
        String reconciliationWarning,
        String lastError
) {
}
