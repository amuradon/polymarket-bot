package cz.polymarket.bot.monitoring;

import cz.polymarket.bot.connector.ws.ConnectionState;
import cz.polymarket.bot.connector.ws.WebSocketStreamTelemetry;
import cz.polymarket.bot.monitoring.CloudWatchEmfMetricsPublisher.AppMetricsInterval;
import cz.polymarket.bot.monitoring.EmfIntervalAccumulator.InstanceMetricsSample;
import cz.polymarket.bot.monitoring.SystemNetworkTelemetryMonitor.SystemTelemetrySnapshot;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link EmfIntervalAccumulator} verifying startup baseline suppression,
 * stale latched gauge filtering during idle windows, per-instance watermark resets, and
 * exact 60-second delta computation.
 */
class EmfIntervalAccumulatorTest {

    @Test
    void shouldSuppressBootTimeSpikesAndIgnoreStaleLatchedGaugesWhenIdle() {
        EmfIntervalAccumulator acc = new EmfIntervalAccumulator();

        SystemTelemetrySnapshot bootSnap = snapshot(100L, 500L, 5L, 2L, 1_200L, 20.0, 45.0, 8.0, 1.0, 500L);
        WebSocketStreamTelemetry clob5mBoot = clobStream("POLYMARKET-CLOB-btc-updown-5m-100", 1_000L, 40L, 40L);
        InstanceMetricsSample liveBoot = new InstanceMetricsSample("inst-1", true, 3L, 12L, 30L, 10L, 250L, 400L);

        // First call only records baselines (no boot-time spikes leaked into interval)
        assertThat(acc.recordSample(bootSnap, List.of(clob5mBoot), List.of(liveBoot), 500L, 20L, 1L)).isFalse();

        // Second call: completely idle stream (totalFramesReceived unchanged) and idle LIVE instance (liveOrderActivity unchanged)
        SystemTelemetrySnapshot idleSnap = snapshot(0L, 500L, 5L, 2L, 1_200L, 18.0, 42.0, 6.5, 0.0, 510L);
        assertThat(acc.recordSample(idleSnap, List.of(clob5mBoot), List.of(liveBoot), 500L, 20L, 1L)).isTrue();

        AppMetricsInterval interval = acc.flushInterval(1_797_850_060_000L, idleSnap, 500L, 20L, 1L);
        assertThat(interval.clobMaxQueueLagMs()).isZero();
        assertThat(interval.maxQuoteAgeMs()).isZero();
        assertThat(interval.maxOrderRttMs()).isZero();
        assertThat(interval.staleQuotesSkippedDelta()).isZero();
        assertThat(interval.conflatedQuotesDelta()).isZero();
        assertThat(interval.ws1013DisconnectsDelta()).isZero();
        assertThat(interval.bothStreamsDownDelta()).isZero();
        assertThat(interval.tcpRcvCollapsedDelta()).isZero();
        assertThat(interval.tcpBacklogDropDelta()).isZero();
        assertThat(interval.gcPauseMsDelta()).isZero();
        assertThat(interval.maxTcpRxQueueBytes()).isZero();
        assertThat(interval.cpu1IoReaderPct()).isEqualTo(18.0);
        assertThat(interval.cpu2StrategyCpuPct()).isEqualTo(42.0);
        assertThat(interval.cpu2StrategyTrueBusyPct()).isEqualTo(6.5);
        assertThat(interval.usedHeapMb()).isEqualTo(510L);
    }

    @Test
    void shouldReportFreshActivityAndResetWatermarksAfterInstanceRemovalOrRestart() {
        EmfIntervalAccumulator acc = new EmfIntervalAccumulator();

        SystemTelemetrySnapshot s0 = snapshot(0L, 100L, 1L, 0L, 100L, 10.0, 20.0, 4.0, 0.0, 400L);
        WebSocketStreamTelemetry stream0 = clobStream("POLYMARKET-CLOB-btc-updown-5m-100", 100L, 5L, 30L);
        InstanceMetricsSample inst0 = new InstanceMetricsSample("inst-1", true, 1L, 2L, 50L, 5L, 180L, 600L);
        acc.recordSample(s0, List.of(stream0), List.of(inst0), 10L, 1L, 0L);

        // Fresh CLOB frames arrive (lag 14 ms, max unchanged at 30 ms) + fresh LIVE order (RTT 210 ms, max unchanged at 600 ms)
        SystemTelemetrySnapshot s1 = snapshot(2_048L, 2_048L, 2L, 1L, 125L, 25.0, 55.0, 12.5, 4.0, 450L);
        WebSocketStreamTelemetry stream1 = clobStream("POLYMARKET-CLOB-btc-updown-5m-100", 150L, 14L, 30L);
        InstanceMetricsSample inst1 = new InstanceMetricsSample("inst-1", true, 3L, 7L, 50L, 6L, 210L, 600L);
        acc.recordSample(s1, List.of(stream1), List.of(inst1), 22L, 3L, 1L);

        AppMetricsInterval first = acc.flushInterval(1_797_850_060_000L, s1, 22L, 3L, 1L);
        assertThat(first.clobMaxQueueLagMs()).isEqualTo(14L);
        assertThat(first.maxQuoteAgeMs()).isEqualTo(7L);
        assertThat(first.staleQuotesSkippedDelta()).isEqualTo(2L);
        assertThat(first.maxOrderRttMs()).isEqualTo(210L);
        assertThat(first.conflatedQuotesDelta()).isEqualTo(12L);
        assertThat(first.ws1013DisconnectsDelta()).isEqualTo(2L);
        assertThat(first.bothStreamsDownDelta()).isEqualTo(1L);
        assertThat(first.tcpRcvCollapsedDelta()).isEqualTo(1L);
        assertThat(first.tcpBacklogDropDelta()).isEqualTo(1L);
        assertThat(first.gcPauseMsDelta()).isEqualTo(25L);
        assertThat(first.maxTcpRxQueueBytes()).isEqualTo(2_048L);
        assertThat(first.cpu2StrategyTrueBusyPct()).isEqualTo(12.5);
        assertThat(first.cpu3OrderExecPct()).isEqualTo(4.0);

        // Remove high-watermark inst-1 and replace with fresh inst-2 (lower watermarks)
        InstanceMetricsSample inst2 = new InstanceMetricsSample("inst-2", true, 1L, 3L, 9L, 1L, 120L, 120L);
        WebSocketStreamTelemetry stream2 = clobStream("POLYMARKET-CLOB-btc-updown-5m-101", 5L, 8L, 11L);
        acc.recordSample(s1, List.of(stream2), List.of(inst2), 22L, 3L, 1L);

        AppMetricsInterval second = acc.flushInterval(1_797_850_120_000L, s1, 22L, 3L, 1L);
        assertThat(second.clobMaxQueueLagMs()).isEqualTo(11L);
        assertThat(second.maxQuoteAgeMs()).isEqualTo(9L);
        assertThat(second.staleQuotesSkippedDelta()).isEqualTo(1L);
        assertThat(second.maxOrderRttMs()).isEqualTo(120L);
    }

    private static WebSocketStreamTelemetry clobStream(
            String name, long totalFrames, long lastLagMs, long maxLagMs) {
        return new WebSocketStreamTelemetry(
                name, ConnectionState.CONNECTED, "1.2.3.4:443",
                0, 4, lastLagMs, maxLagMs, 5L, 50L, totalFrames, 0L, 0, 1_797_850_000_000L, 0, ""
        );
    }

    private static SystemTelemetrySnapshot snapshot(
            long curTcpRx, long maxTcpRx, long collapsed, long backlogDrop, long gcPauseMs,
            double cpu1, double cpu2Cpu, double cpu2Busy, double cpu3, long usedHeapMb) {
        List<ThreadUtilizationTelemetry> threads = List.of(
                new ThreadUtilizationTelemetry("vCPU #0", "clob-user-worker", "TIMED_WAITING", 0.1, 0.2, 0.1, 0.2, 100L),
                new ThreadUtilizationTelemetry("vCPU #1", "market-ws-io-reader", "RUNNABLE", cpu1, cpu1, cpu1, cpu1, 1_000L),
                new ThreadUtilizationTelemetry("vCPU #2", "market-strategy-worker", "RUNNABLE", cpu2Cpu, cpu2Cpu, cpu2Busy, cpu2Busy, 2_000L),
                new ThreadUtilizationTelemetry("vCPU #3", "order-execution-io-worker", "RUNNABLE", cpu3, cpu3, cpu3, cpu3, 50L)
        );
        return new SystemTelemetrySnapshot(
                33_554_432L, curTcpRx, maxTcpRx, 0L, 0L, 10, collapsed, 0L, backlogDrop,
                "ZGC", 15.0, 20.0, 16.0, 10L, gcPauseMs, usedHeapMb, 4_096L, threads
        );
    }
}
