package cz.polymarket.bot.web;

import java.util.List;
import java.util.Map;

/**
 * Operational health check DTO evaluated by {@code GET /api/health} and deployment scripts.
 *
 * @param healthy          {@code true} when Data Collector and all active strategy pipelines are healthy
 * @param activeInstances  count of instances not in {@code OFF} mode
 * @param liveInstances    count of instances in {@code LIVE} mode
 * @param paperInstances   count of instances in {@code PAPER} mode
 * @param restartPending   whether a cooperative restart handshake is currently in progress
 * @param readyForRestart  whether all running instances have safely paused into {@code WAITING_FOR_RESTART}
 * @param collectorHealthy whether Data Collector streams and writers are healthy
 * @param strategyHealthy  whether Strategy Engine streams/workers/queues satisfy the active instance mix
 * @param twapOpenPrices   active 60s TWAP strike prices keyed by timeframe code ({@code "5m"}, {@code "15m"})
 * @param issues           human-readable list of any failing health checks
 */
public record HealthDto(
        boolean healthy,
        int activeInstances,
        int liveInstances,
        int paperInstances,
        boolean restartPending,
        boolean readyForRestart,
        boolean collectorHealthy,
        boolean strategyHealthy,
        Map<String, Double> twapOpenPrices,
        List<String> issues
) {
}
