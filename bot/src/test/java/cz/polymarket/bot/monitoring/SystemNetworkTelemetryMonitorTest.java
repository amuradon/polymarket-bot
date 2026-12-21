package cz.polymarket.bot.monitoring;

import cz.polymarket.bot.monitoring.SystemNetworkTelemetryMonitor.MonitoredThreadSpec;
import cz.polymarket.bot.monitoring.SystemNetworkTelemetryMonitor.SystemTelemetrySnapshot;
import cz.polymarket.bot.monitoring.SystemNetworkTelemetryMonitor.TcpNetstatStats;
import cz.polymarket.bot.monitoring.SystemNetworkTelemetryMonitor.TcpQueueStats;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link SystemNetworkTelemetryMonitor} verifying `/proc/net/tcp` and `/proc/net/netstat` parsing,
 * 4-core thread CPU/duty-cycle tracking, baseline transitions, and bounded ring buffers.
 */
class SystemNetworkTelemetryMonitorTest {

    @Test
    void shouldParseProcNetTcpHexQueuesExcludeLoopbackAndOtherUidsAndSkipListeningAndTimeWaitSockets() {
        List<String> procNetTcpLines = List.of(
                "  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode",
                "   0: 00000000:01BB 00000000:0000 0A 00000000:00000100 00:00000000 00000000   992        0 12345 1 0000000000000000 100 0 0 10 0",
                "   1: 991D1FAC:A3B4 7F72E636:01BB 01 00000200:00001000 01:00000014 00000000   992        0 22345 2 0000000000000000 20 4 30 10 -1",
                "   2: 991D1FAC:A3B6 3EC24112:01BB 01 00000080:00000800 01:00000014 00000000   992        0 22346 2 0000000000000000 20 4 30 10 -1",
                "   3: 991D1FAC:A3B8 3EC24112:01BB 06 00000400:00000400 00:00000000 00000000     0        0 0 3 0000000000000000",
                "   4: 0100007F:0016 0100007F:E2C2 01 001A711D:00000000 04:00000015 00000000     0        0 103371 3 0000000096006dc3",
                "   5: 0100007F:D800 0100007F:01BB 01 00001000:00001000 00:00000000 00000000   992        0 103372 1 0000000096006dc4",
                "   6: 991D1FAC:98D6 7DE2FD03:01BB 01 0000092C:00000000 02:000005CD 00000000     0        0 104700 2 00000000c20a4e15"
        );

        TcpQueueStats stats = SystemNetworkTelemetryMonitor.parseProcNetTcpLines(procNetTcpLines, 992L);

        assertThat(stats.activeSockets()).isEqualTo(2);
        assertThat(stats.rxQueueBytes()).isEqualTo(4096L + 2048L);
        assertThat(stats.txQueueBytes()).isEqualTo(512L + 128L);

        List<String> procNetTcp6Lines = List.of(
                "  sl  local_address                         remote_address                        st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode",
                "   0: 00000000000000000000000001000000:0016 00000000000000000000000001000000:C350 01 00010000:00020000 00:00000000 00000000   992        0 55555 1 0000000000000000",
                "   1: 0000000000000000FFFF00000100007F:01BB 0000000000000000FFFF00000100007F:D100 01 00010000:00020000 00:00000000 00000000   992        0 55556 1 0000000000000000"
        );
        TcpQueueStats v6Stats = SystemNetworkTelemetryMonitor.parseProcNetTcpLines(procNetTcp6Lines, 992L);
        assertThat(v6Stats.activeSockets()).isZero();
        assertThat(v6Stats.rxQueueBytes()).isZero();
        assertThat(v6Stats.txQueueBytes()).isZero();
    }

    @Test
    void shouldParseProcNetNetstatExtendedTcpCounters() {
        List<String> procNetNetstatLines = List.of(
                "TcpExt: SyncookiesSent SyncookiesRecv TCPRcvCollapsed TCPOFOQueue TCPBacklogDrop",
                "TcpExt: 0 0 14 29 3",
                "IpExt: InNoRoutes InTruncatedPkts",
                "IpExt: 0 0"
        );

        TcpNetstatStats stats = SystemNetworkTelemetryMonitor.parseProcNetNetstatLines(procNetNetstatLines);

        assertThat(stats.tcpRcvCollapsed()).isEqualTo(14L);
        assertThat(stats.tcpOfoQueue()).isEqualTo(29L);
        assertThat(stats.tcpBacklogDrop()).isEqualTo(3L);
    }

    @Test
    void shouldSampleFourDedicatedThreadsResetBaselineOnNullToLiveTransitionAndMaintainBoundedBuffers() throws Exception {
        SystemNetworkTelemetryMonitor monitor = new SystemNetworkTelemetryMonitor();
        Thread current = Thread.currentThread();

        List<MonitoredThreadSpec> beforeConnect = List.of(
                new MonitoredThreadSpec("vCPU #0: User WS & Control", "clob-user-worker", null, 0L),
                new MonitoredThreadSpec("vCPU #1: Market WS I/O", "market-ws-io-reader", null, -1L),
                new MonitoredThreadSpec("vCPU #2: Book & Strategy", "market-strategy-worker", null, 0L),
                new MonitoredThreadSpec("vCPU #3: Order Execution", "order-execution-io-worker", null, 0L)
        );
        SystemTelemetrySnapshot first = monitor.sample(beforeConnect);
        assertThat(first.threads()).hasSize(4);
        assertThat(first.threads().getFirst().threadState()).isEqualTo("INACTIVE");

        Thread.sleep(60L);

        List<MonitoredThreadSpec> onConnect = List.of(
                new MonitoredThreadSpec("vCPU #0: User WS & Control", "clob-user-worker", current, 5_000_000_000L),
                new MonitoredThreadSpec("vCPU #1: Market WS I/O", "market-ws-io-reader", current, -1L),
                new MonitoredThreadSpec("vCPU #2: Book & Strategy", "market-strategy-worker", current, 2_000_000_000L),
                new MonitoredThreadSpec("vCPU #3: Order Execution", "order-execution-io-worker", current, 1_000_000_000L)
        );
        SystemTelemetrySnapshot afterTransition = monitor.sample(onConnect);
        assertThat(afterTransition.threads().getFirst().busyDutyCyclePct()).isZero();

        for (int i = 0; i < SystemNetworkTelemetryMonitor.MAX_HISTORY_POINTS + 5; i++) {
            monitor.recordHistoryPoint(new TelemetryHistoryPoint(
                    1_700_000_000_000L + i * 10_000L, 10.0, 12.0, 1.0, 2.0, 3.0, 0.5, 0L, 0, 1L, 1L, 128L
            ));
        }
        assertThat(monitor.getHistory()).hasSize(SystemNetworkTelemetryMonitor.MAX_HISTORY_POINTS);
    }

    @Test
    void shouldReportPureBusyDutyCycleSeparatelyFromOsThreadCpuTimeIncludingSpinWait() throws Exception {
        SystemNetworkTelemetryMonitor monitor = new SystemNetworkTelemetryMonitor();
        Thread current = Thread.currentThread();

        // Establish baseline for current thread with explicit cumulativeBusyNs = 0
        monitor.sample(List.of(
                new MonitoredThreadSpec("vCPU #2: Book & Strategy", "market-strategy-worker", current, 0L),
                new MonitoredThreadSpec("vCPU #1: Market WS I/O", "market-ws-io-reader", current, -1L)
        ));

        // Burn real CPU (~80 ms) simulating spin-wait while cumulativeBusyNs advances by only 5 ms
        long deadline = System.nanoTime() + 80_000_000L;
        long acc = 0L;
        while (System.nanoTime() < deadline) {
            acc += System.nanoTime() & 1L;
        }
        assertThat(acc).isGreaterThanOrEqualTo(0L);

        SystemTelemetrySnapshot snap = monitor.sample(List.of(
                new MonitoredThreadSpec("vCPU #2: Book & Strategy", "market-strategy-worker", current, 5_000_000L),
                new MonitoredThreadSpec("vCPU #1: Market WS I/O", "market-ws-io-reader", current, -1L)
        ));

        ThreadUtilizationTelemetry strategy = snap.threads().get(0);
        ThreadUtilizationTelemetry ioReader = snap.threads().get(1);

        // Strategy thread reports high OS CPU (spin-wait + work) but low true busy duty cycle (~6%)
        assertThat(strategy.cpuUtilizationPct()).isGreaterThan(30.0);
        assertThat(strategy.busyDutyCyclePct()).isGreaterThan(0.0).isLessThan(20.0);
        assertThat(strategy.busyDutyCyclePct()).isLessThan(strategy.cpuUtilizationPct());

        // IO reader passes -1L -> busyDutyCyclePct falls back to cpuUtilizationPct
        assertThat(ioReader.busyDutyCyclePct()).isEqualTo(ioReader.cpuUtilizationPct());
    }

    @Test
    void shouldCountUnexpected1013AndBothStreamsDownDisconnectEventsAccurately() {
        SystemNetworkTelemetryMonitor monitor = new SystemNetworkTelemetryMonitor();

        // 1. Dual stream 1013 with healthy backup failover -> counts unexpected + 1013, NOT both-streams-down
        monitor.recordDisconnectEvent(new WebSocketDisconnectEvent(
                1_700_000_000_000L, "POLYMARKET-CLOB-5m", "1.2.3.4:443", 1013, "slow consumer",
                1, "POLYMARKET-CLOB-5m-BACKUP", "CONNECTED", true,
                0, 5, 0, 4, 10, 50, 0, 0, 12.0, 10.0, 20.0
        ));
        // 2. Dual stream disconnect while peer is also down -> counts unexpected + both-streams-down
        monitor.recordDisconnectEvent(new WebSocketDisconnectEvent(
                1_700_000_001_000L, "POLYMARKET-CLOB-5m-BACKUP", "5.6.7.8:443", -1, "reset",
                2, "POLYMARKET-CLOB-5m", "RECONNECTING", false,
                0, 5, 0, 4, 10, 50, 0, 0, 12.0, 10.0, 20.0
        ));
        // 3. Single-stream disconnect -> counts unexpected only (never both-streams-down)
        monitor.recordDisconnectEvent(new WebSocketDisconnectEvent(
                1_700_000_002_000L, "POLYMARKET-POLYBOLT-TWAP", "9.9.9.9:443", -1, "closed",
                3, "", "SINGLE_STREAM", false,
                0, 2, 0, 2, 5, 20, 0, 0, 12.0, 10.0, 20.0
        ));

        assertThat(monitor.getUnexpectedDisconnectsTotal()).isEqualTo(3L);
        assertThat(monitor.getSlowConsumer1013DisconnectsTotal()).isEqualTo(1L);
        assertThat(monitor.getBothStreamsDownEventsTotal()).isEqualTo(1L);
    }
}
