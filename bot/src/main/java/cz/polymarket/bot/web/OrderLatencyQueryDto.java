package cz.polymarket.bot.web;

import java.util.List;
import java.util.Map;

/**
 * Response DTO for {@code GET /api/telemetry/order-latency} powering the CloudWatch-style live latency monitor.
 *
 * @param fromMs            inclusive UTC epoch start of the queried window in milliseconds
 * @param toMs              inclusive UTC epoch end of the queried window in milliseconds
 * @param serverNowMs       current server UTC epoch timestamp in milliseconds
 * @param probeEnabled      whether the 10-second canary probe loop is currently active
 * @param probeIntervalSec  configured probe interval in seconds
 * @param probeOrderTripped whether order-submitting probes are currently halted by the unexpected-fill circuit breaker
 * @param probeTripReason   diagnostic reason for the active circuit-breaker trip (empty string when healthy)
 * @param totalSamplesToday total number of samples retained in memory for the current UTC day
 * @param bucketSec         effective aggregation bucket size in seconds ({@code 0} for unbucketed raw points)
 * @param stat              effective aggregation statistic ({@code "RAW"}, {@code "AVG"}, {@code "P50"}, {@code "P95"}, {@code "P99"}, or {@code "MAX"})
 * @param summary           per-category summary KPIs computed over the queried window
 * @param timeframeSummary  per-timeframe ({@code "5m"}, {@code "15m"}) category KPIs over the queried time window and source filter
 * @param points            time-ordered chart points for ECharts rendering
 */
public record OrderLatencyQueryDto(
        long fromMs,
        long toMs,
        long serverNowMs,
        boolean probeEnabled,
        int probeIntervalSec,
        boolean probeOrderTripped,
        String probeTripReason,
        int totalSamplesToday,
        int bucketSec,
        String stat,
        Map<String, CategoryStatsDto> summary,
        Map<String, Map<String, CategoryStatsDto>> timeframeSummary,
        List<LatencyPointDto> points
) {
    /**
     * Aggregated KPI statistics for one category over the queried window.
     *
     * @param count        total sample count in the window
     * @param probeCount   number of {@code PROBE} samples
     * @param liveCount    number of {@code LIVE_ORDER} samples
     * @param lastMs       most recent {@code totalRttMs} (or {@code null} if empty)
     * @param avgMs        arithmetic mean of {@code totalRttMs}
     * @param p50Ms        50th percentile of {@code totalRttMs}
     * @param p95Ms        95th percentile of {@code totalRttMs}
     * @param p99Ms        99th percentile of {@code totalRttMs}
     * @param maxMs        maximum of {@code totalRttMs}
     * @param avgAppSignMs mean of {@code appSignMs}
     * @param p95AppSignMs 95th percentile of {@code appSignMs}
     * @param avgWsAckMs   mean of non-null {@code wsAckMs}
     * @param p95WsAckMs   95th percentile of non-null {@code wsAckMs}
     */
    public record CategoryStatsDto(
            int count,
            int probeCount,
            int liveCount,
            Double lastMs,
            Double avgMs,
            Double p50Ms,
            Double p95Ms,
            Double p99Ms,
            Double maxMs,
            Double avgAppSignMs,
            Double p95AppSignMs,
            Double avgWsAckMs,
            Double p95WsAckMs
    ) {
    }

    /**
     * Single raw or time-bucketed latency point rendered by ECharts.
     *
     * @param ts     epoch UTC timestamp in milliseconds
     * @param cat    {@link cz.polymarket.bot.monitoring.OrderLatencyCategory} name
     * @param src    {@link cz.polymarket.bot.monitoring.OrderLatencySource} name (or {@code "COMBINED"} when mixed in a bucket)
     * @param appMs  application/signing latency in milliseconds
     * @param httpMs external HTTP/2 transit latency in milliseconds
     * @param totMs  total REST round-trip latency in milliseconds
     * @param wsMs   external {@code /ws/user} confirmation latency in milliseconds (nullable)
     * @param ok     {@code true} if successful (or all samples in bucket succeeded)
     * @param tauMs  remaining candle time in milliseconds ({@code -1} if N/A)
     * @param inst   strategy instance ID (empty for probes/buckets)
     * @param tf     timeframe code (e.g. {@code "5m"}, {@code "15m"})
     * @param out    outcome label
     * @param cnt    number of samples aggregated into this point ({@code 1} for raw points)
     */
    public record LatencyPointDto(
            long ts,
            String cat,
            String src,
            double appMs,
            double httpMs,
            double totMs,
            Double wsMs,
            boolean ok,
            long tauMs,
            String inst,
            String tf,
            String out,
            int cnt
    ) {
    }
}
