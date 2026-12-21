package cz.polymarket.bot.monitoring;

import cz.polymarket.bot.connector.ws.WebSocketStreamTelemetry;
import cz.polymarket.bot.monitoring.CloudWatchEmfMetricsPublisher.AppMetricsInterval;
import cz.polymarket.bot.monitoring.SystemNetworkTelemetryMonitor.SystemTelemetrySnapshot;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Stateful, single-threaded 60-second interval accumulator for {@link CloudWatchEmfMetricsPublisher}
 * executed strictly off the hot path on {@code CPU #0} ({@code telemetry-maintenance}).
 * <p>
 * Tracks per-stream and per-instance activity cursors so event-latched gauges ({@code lastQueueLagMs},
 * {@code lastOrderRttMs}, {@code lastQuoteAgeMs}) are only sampled when fresh activity occurred,
 * cumulative counters emit exact per-interval deltas without boot-time spikes, and watermarks reset
 * cleanly when streams close or strategy instances are stopped, removed, or restarted.
 */
public final class EmfIntervalAccumulator {

    /**
     * Lightweight point-in-time snapshot of a single strategy instance's counters sampled on {@code CPU #0}.
     *
     * @param instanceId            unique strategy instance identifier
     * @param liveMode              {@code true} if the instance is currently in {@code LIVE} mode
     * @param staleQuotesSkipped    cumulative stale quotes skipped by this instance
     * @param lastQuoteAgeMs        most recently evaluated orderbook quote age (ms)
     * @param maxQuoteAgeMsObserved high-water orderbook quote age observed by this instance (ms)
     * @param liveOrderActivity     monotonic LIVE order lifecycle counter (submitted + fills + cancels + rejects)
     * @param lastOrderRttMs        most recent LIVE order round-trip latency (ms)
     * @param maxOrderRttMs         high-water LIVE order round-trip latency observed by this instance (ms)
     */
    public record InstanceMetricsSample(
            String instanceId,
            boolean liveMode,
            long staleQuotesSkipped,
            long lastQuoteAgeMs,
            long maxQuoteAgeMsObserved,
            long liveOrderActivity,
            long lastOrderRttMs,
            long maxOrderRttMs
    ) {
    }

    private static final class StreamCursor {
        long prevTotalFrames;
        long prevMaxQueueLagMs;

        StreamCursor(long prevTotalFrames, long prevMaxQueueLagMs) {
            this.prevTotalFrames = prevTotalFrames;
            this.prevMaxQueueLagMs = prevMaxQueueLagMs;
        }
    }

    private static final class InstanceCursor {
        boolean prevLiveMode;
        long prevStaleQuotesSkipped;
        long prevMaxQuoteAgeMsObserved;
        long prevLiveOrderActivity;
        long prevMaxOrderRttMs;

        InstanceCursor(InstanceMetricsSample s) {
            this.prevLiveMode = s.liveMode();
            this.prevStaleQuotesSkipped = s.staleQuotesSkipped();
            this.prevMaxQuoteAgeMsObserved = s.maxQuoteAgeMsObserved();
            this.prevLiveOrderActivity = s.liveOrderActivity();
            this.prevMaxOrderRttMs = s.maxOrderRttMs();
        }
    }

    private boolean baselineInitialized;
    private long prevConflatedQuotes;
    private long prevWs1013Disconnects;
    private long prevBothStreamsDown;
    private long prevTcpRcvCollapsed;
    private long prevTcpBacklogDrop;
    private long prevTotalGcPauseMs;
    private long prevMaxTcpRxQueueBytes;

    private final Map<String, StreamCursor> streamCursors = new LinkedHashMap<>(8);
    private final Map<String, InstanceCursor> instanceCursors = new LinkedHashMap<>(8);

    private long winClobMaxLagMs;
    private long winMaxQuoteAgeMs;
    private long winStaleQuotesSkippedDelta;
    private long winMaxTcpRxQueueBytes;
    private long winMaxOrderRttMs;
    private double winMaxCpu1Pct;
    private double winMaxCpu2CpuPct;
    private double winMaxCpu2TrueBusyPct;
    private double winMaxCpu3Pct;
    private long winMaxUsedHeapMb;

    /**
     * Records a 1-second telemetry sample into the current 60-second aggregation window.
     * The very first call initializes all cumulative baselines without emitting boot-time spikes.
     *
     * @param sysSnap             system/OS/thread telemetry snapshot
     * @param clobStreams         active Polymarket CLOB stream telemetry snapshots
     * @param instanceSamples     active strategy instance counter snapshots
     * @param conflatedQuotes     cumulative engine conflated-quote counter
     * @param ws1013Disconnects   cumulative slow-consumer ({@code 1013}) disconnect counter
     * @param bothStreamsDown     cumulative dual-stream outage counter
     * @return {@code true} if the sample was accumulated into an active window; {@code false} if it only initialized baselines
     */
    public boolean recordSample(
            SystemTelemetrySnapshot sysSnap,
            List<WebSocketStreamTelemetry> clobStreams,
            List<InstanceMetricsSample> instanceSamples,
            long conflatedQuotes,
            long ws1013Disconnects,
            long bothStreamsDown) {
        if (sysSnap == null) {
            return false;
        }
        if (!baselineInitialized) {
            baselineInitialized = true;
            prevConflatedQuotes = conflatedQuotes;
            prevWs1013Disconnects = ws1013Disconnects;
            prevBothStreamsDown = bothStreamsDown;
            prevTcpRcvCollapsed = sysSnap.tcpRcvCollapsed();
            prevTcpBacklogDrop = sysSnap.tcpBacklogDrop();
            prevTotalGcPauseMs = sysSnap.totalGcPauseMs();
            prevMaxTcpRxQueueBytes = sysSnap.maxTcpRxQueueBytes();
            initStreamCursors(clobStreams);
            initInstanceCursors(instanceSamples);
            return false;
        }

        boolean anyNewClobFrames = accumulateClobStreams(clobStreams);
        accumulateInstances(instanceSamples, anyNewClobFrames);

        long sampleTcpRxBytes = sysSnap.currentTcpRxQueueBytes();
        long curMaxTcpRx = sysSnap.maxTcpRxQueueBytes();
        if (curMaxTcpRx > prevMaxTcpRxQueueBytes) {
            sampleTcpRxBytes = Math.max(sampleTcpRxBytes, curMaxTcpRx);
        }
        prevMaxTcpRxQueueBytes = curMaxTcpRx;
        winMaxTcpRxQueueBytes = Math.max(winMaxTcpRxQueueBytes, sampleTcpRxBytes);

        List<ThreadUtilizationTelemetry> threads = sysSnap.threads();
        winMaxCpu1Pct = Math.max(winMaxCpu1Pct, extractThreadCpuPct(threads, 1));
        winMaxCpu2CpuPct = Math.max(winMaxCpu2CpuPct, extractThreadCpuPct(threads, 2));
        winMaxCpu2TrueBusyPct = Math.max(winMaxCpu2TrueBusyPct, extractThreadBusyPct(threads, 2));
        winMaxCpu3Pct = Math.max(winMaxCpu3Pct, extractThreadCpuPct(threads, 3));
        winMaxUsedHeapMb = Math.max(winMaxUsedHeapMb, sysSnap.usedHeapMb());
        return true;
    }

    /**
     * Finalizes the current 60-second window into an immutable {@link AppMetricsInterval}
     * and resets all rolling window peaks for the next interval.
     *
     * @param timestampMs       UTC epoch timestamp in milliseconds
     * @param sysSnap           latest system telemetry snapshot
     * @param conflatedQuotes   latest cumulative conflated-quote counter
     * @param ws1013Disconnects latest cumulative 1013 disconnect counter
     * @param bothStreamsDown   latest cumulative dual-stream outage counter
     * @return immutable {@link AppMetricsInterval} ready for EMF publication
     */
    public AppMetricsInterval flushInterval(
            long timestampMs,
            SystemTelemetrySnapshot sysSnap,
            long conflatedQuotes,
            long ws1013Disconnects,
            long bothStreamsDown) {
        long curTcpCollapsed = sysSnap != null ? sysSnap.tcpRcvCollapsed() : prevTcpRcvCollapsed;
        long curTcpBacklogDrop = sysSnap != null ? sysSnap.tcpBacklogDrop() : prevTcpBacklogDrop;
        long curGcPauseMs = sysSnap != null ? sysSnap.totalGcPauseMs() : prevTotalGcPauseMs;

        AppMetricsInterval interval = new AppMetricsInterval(
                timestampMs,
                winClobMaxLagMs,
                winMaxQuoteAgeMs,
                winStaleQuotesSkippedDelta,
                positiveDelta(conflatedQuotes, prevConflatedQuotes),
                positiveDelta(ws1013Disconnects, prevWs1013Disconnects),
                positiveDelta(bothStreamsDown, prevBothStreamsDown),
                positiveDelta(curTcpCollapsed, prevTcpRcvCollapsed),
                positiveDelta(curTcpBacklogDrop, prevTcpBacklogDrop),
                winMaxTcpRxQueueBytes,
                positiveDelta(curGcPauseMs, prevTotalGcPauseMs),
                winMaxOrderRttMs,
                winMaxCpu1Pct,
                winMaxCpu2CpuPct,
                winMaxCpu2TrueBusyPct,
                winMaxCpu3Pct,
                winMaxUsedHeapMb
        );

        prevConflatedQuotes = conflatedQuotes;
        prevWs1013Disconnects = ws1013Disconnects;
        prevBothStreamsDown = bothStreamsDown;
        prevTcpRcvCollapsed = curTcpCollapsed;
        prevTcpBacklogDrop = curTcpBacklogDrop;
        prevTotalGcPauseMs = curGcPauseMs;

        winClobMaxLagMs = 0L;
        winMaxQuoteAgeMs = 0L;
        winStaleQuotesSkippedDelta = 0L;
        winMaxTcpRxQueueBytes = 0L;
        winMaxOrderRttMs = 0L;
        winMaxCpu1Pct = 0.0;
        winMaxCpu2CpuPct = 0.0;
        winMaxCpu2TrueBusyPct = 0.0;
        winMaxCpu3Pct = 0.0;
        winMaxUsedHeapMb = 0L;
        return interval;
    }

    private void initStreamCursors(List<WebSocketStreamTelemetry> clobStreams) {
        streamCursors.clear();
        if (clobStreams == null) {
            return;
        }
        for (WebSocketStreamTelemetry s : clobStreams) {
            if (isClobMarketStream(s)) {
                streamCursors.put(s.streamName(), new StreamCursor(s.totalFramesReceived(), s.maxQueueLagMs()));
            }
        }
    }

    private boolean accumulateClobStreams(List<WebSocketStreamTelemetry> clobStreams) {
        if (clobStreams == null || clobStreams.isEmpty()) {
            streamCursors.clear();
            return false;
        }
        boolean anyNewFrames = false;
        Set<String> activeNames = new LinkedHashSet<>(clobStreams.size());
        for (WebSocketStreamTelemetry s : clobStreams) {
            if (!isClobMarketStream(s)) {
                continue;
            }
            String name = s.streamName();
            activeNames.add(name);
            long curFrames = s.totalFramesReceived();
            long curMaxLag = s.maxQueueLagMs();
            StreamCursor prev = streamCursors.get(name);
            if (prev == null) {
                if (curFrames > 0L) {
                    anyNewFrames = true;
                    winClobMaxLagMs = Math.max(winClobMaxLagMs, Math.max(s.lastQueueLagMs(), curMaxLag));
                }
                streamCursors.put(name, new StreamCursor(curFrames, curMaxLag));
            } else {
                if (curFrames != prev.prevTotalFrames) {
                    anyNewFrames = true;
                    winClobMaxLagMs = Math.max(winClobMaxLagMs, s.lastQueueLagMs());
                    if (curMaxLag > prev.prevMaxQueueLagMs || curFrames < prev.prevTotalFrames) {
                        winClobMaxLagMs = Math.max(winClobMaxLagMs, curMaxLag);
                    }
                } else if (curMaxLag > prev.prevMaxQueueLagMs) {
                    winClobMaxLagMs = Math.max(winClobMaxLagMs, curMaxLag);
                }
                prev.prevTotalFrames = curFrames;
                prev.prevMaxQueueLagMs = curMaxLag;
            }
        }
        streamCursors.keySet().retainAll(activeNames);
        return anyNewFrames;
    }

    private void initInstanceCursors(List<InstanceMetricsSample> samples) {
        instanceCursors.clear();
        if (samples == null) {
            return;
        }
        for (InstanceMetricsSample s : samples) {
            if (s != null && s.instanceId() != null) {
                instanceCursors.put(s.instanceId(), new InstanceCursor(s));
            }
        }
    }

    private void accumulateInstances(List<InstanceMetricsSample> samples, boolean anyNewClobFrames) {
        if (samples == null || samples.isEmpty()) {
            instanceCursors.clear();
            return;
        }
        Set<String> activeIds = new LinkedHashSet<>(samples.size());
        for (InstanceMetricsSample s : samples) {
            if (s == null || s.instanceId() == null) {
                continue;
            }
            activeIds.add(s.instanceId());
            InstanceCursor prev = instanceCursors.get(s.instanceId());
            if (prev == null) {
                if (anyNewClobFrames) {
                    winMaxQuoteAgeMs = Math.max(winMaxQuoteAgeMs, Math.max(s.lastQuoteAgeMs(), s.maxQuoteAgeMsObserved()));
                }
                if (s.liveMode()) {
                    winStaleQuotesSkippedDelta += Math.max(0L, s.staleQuotesSkipped());
                    if (s.liveOrderActivity() > 0L) {
                        winMaxOrderRttMs = Math.max(winMaxOrderRttMs, Math.max(s.lastOrderRttMs(), s.maxOrderRttMs()));
                    }
                }
                instanceCursors.put(s.instanceId(), new InstanceCursor(s));
                continue;
            }

            if (anyNewClobFrames) {
                winMaxQuoteAgeMs = Math.max(winMaxQuoteAgeMs, s.lastQuoteAgeMs());
            }
            if (s.maxQuoteAgeMsObserved() > prev.prevMaxQuoteAgeMsObserved) {
                winMaxQuoteAgeMs = Math.max(winMaxQuoteAgeMs, s.maxQuoteAgeMsObserved());
            }

            if (s.liveMode()) {
                if (prev.prevLiveMode) {
                    winStaleQuotesSkippedDelta += positiveDelta(s.staleQuotesSkipped(), prev.prevStaleQuotesSkipped);
                    if (s.liveOrderActivity() != prev.prevLiveOrderActivity) {
                        winMaxOrderRttMs = Math.max(winMaxOrderRttMs, s.lastOrderRttMs());
                        if (s.maxOrderRttMs() > prev.prevMaxOrderRttMs || s.liveOrderActivity() < prev.prevLiveOrderActivity) {
                            winMaxOrderRttMs = Math.max(winMaxOrderRttMs, s.maxOrderRttMs());
                        }
                    } else if (s.maxOrderRttMs() > prev.prevMaxOrderRttMs) {
                        winMaxOrderRttMs = Math.max(winMaxOrderRttMs, s.maxOrderRttMs());
                    }
                } else {
                    // Transitioned into LIVE mode: record any newly accrued LIVE counters cleanly
                    winStaleQuotesSkippedDelta += Math.max(0L, s.staleQuotesSkipped());
                    if (s.liveOrderActivity() > 0L) {
                        winMaxOrderRttMs = Math.max(winMaxOrderRttMs, Math.max(s.lastOrderRttMs(), s.maxOrderRttMs()));
                    }
                }
            }

            prev.prevLiveMode = s.liveMode();
            prev.prevStaleQuotesSkipped = s.staleQuotesSkipped();
            prev.prevMaxQuoteAgeMsObserved = s.maxQuoteAgeMsObserved();
            prev.prevLiveOrderActivity = s.liveOrderActivity();
            prev.prevMaxOrderRttMs = s.maxOrderRttMs();
        }
        instanceCursors.keySet().retainAll(activeIds);
    }

    private static long positiveDelta(long current, long previous) {
        if (current < previous) {
            return Math.max(0L, current);
        }
        return current - previous;
    }

    private static double extractThreadCpuPct(List<ThreadUtilizationTelemetry> threads, int index) {
        if (threads == null || index < 0 || index >= threads.size()) {
            return 0.0;
        }
        return threads.get(index).cpuUtilizationPct();
    }

    private static double extractThreadBusyPct(List<ThreadUtilizationTelemetry> threads, int index) {
        if (threads == null || index < 0 || index >= threads.size()) {
            return 0.0;
        }
        return threads.get(index).busyDutyCyclePct();
    }

    private static boolean isClobMarketStream(WebSocketStreamTelemetry stream) {
        return stream != null
                && stream.streamName() != null
                && stream.streamName().startsWith("POLYMARKET-CLOB-")
                && !stream.streamName().endsWith("-USER");
    }
}
