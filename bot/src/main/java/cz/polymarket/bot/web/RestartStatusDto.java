package cz.polymarket.bot.web;

import cz.polymarket.bot.engine.StrategyMode;
import cz.polymarket.bot.engine.StrategyRuntimeState;

import java.util.List;

/**
 * Cooperative deployment restart readiness snapshot returned by {@code POST /api/deploy/prepare-restart},
 * {@code GET /api/deploy/restart-status}, and {@code POST /api/deploy/cancel-restart}.
 *
 * @param restartRequested     whether a graceful cooperative restart handshake is currently active
 * @param readyForRestart      {@code true} when all non-{@code OFF} strategies are {@code WAITING_FOR_RESTART}
 *                             with zero open orders and zero in-flight HTTP requests
 * @param restartRequestedAtMs epoch milliseconds UTC when {@code prepare-restart} was initiated (or {@code 0})
 * @param inFlightHttpCount    number of pending HTTP order/cancel requests currently executing on CLOB
 * @param totalOpenOrders      aggregate count of open orders across all active strategy instances
 * @param instances            per-instance readiness breakdown
 */
public record RestartStatusDto(
        boolean restartRequested,
        boolean readyForRestart,
        long restartRequestedAtMs,
        int inFlightHttpCount,
        int totalOpenOrders,
        List<InstanceRestartStatusDto> instances
) {

    /**
     * Per-instance cooperative restart readiness detail.
     *
     * @param instanceId        unique strategy instance ID
     * @param label             display label
     * @param strategyName      registered strategy implementation name
     * @param timeframe         candle timeframe code
     * @param configuredMode    persisted {@link StrategyMode} ({@code LIVE}, {@code PAPER}, or {@code OFF})
     * @param runtimeState      current operational {@link StrategyRuntimeState}
     * @param openOrderCount    currently resting or pending orders on this instance
     * @param openPositionCount currently open positions on this instance
     * @param safeToRestart     result of {@code strategy.isSafeToRestart()}
     */
    public record InstanceRestartStatusDto(
            String instanceId,
            String label,
            String strategyName,
            String timeframe,
            StrategyMode configuredMode,
            StrategyRuntimeState runtimeState,
            int openOrderCount,
            int openPositionCount,
            boolean safeToRestart
    ) {
    }
}
