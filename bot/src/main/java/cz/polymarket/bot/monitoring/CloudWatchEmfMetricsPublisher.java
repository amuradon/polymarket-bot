package cz.polymarket.bot.monitoring;

import io.quarkus.logging.Log;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.util.Locale;

/**
 * Lightweight, off-hot-path Amazon CloudWatch Embedded Metric Format (EMF) publisher.
 * <p>
 * Emits one single-line EMF JSON payload every 60 seconds over loopback UDP to the local
 * Amazon CloudWatch Agent EMF listener ({@code 127.0.0.1:25888}) strictly from the
 * {@code telemetry-maintenance} thread pinned to {@code CPU #0}. Zero external SDK dependencies
 * and zero impact on the trading hot path ({@code CPU #1..#3}).
 */
@ApplicationScoped
public class CloudWatchEmfMetricsPublisher {

    private static final long WARN_THROTTLE_NS = 300_000_000_000L;

    /**
     * Immutable 60-second interval summary of application loss, latency, and per-core capacity KPIs.
     *
     * @param timestampMs             UTC epoch timestamp in milliseconds for the interval end
     * @param clobMaxQueueLagMs       maximum observed CLOB market stream queue lag during the interval (ms)
     * @param maxQuoteAgeMs           maximum observed orderbook quote age during the interval (ms)
     * @param staleQuotesSkippedDelta number of stale quotes skipped during the interval
     * @param conflatedQuotesDelta    number of intermediate quotes conflated during the interval
     * @param ws1013DisconnectsDelta  number of WebSocket {@code 1013} slow-consumer closes during the interval
     * @param bothStreamsDownDelta    number of dual-stream simultaneous outage events during the interval
     * @param tcpRcvCollapsedDelta    Linux kernel {@code TCPRcvCollapsed} delta during the interval
     * @param tcpBacklogDropDelta     Linux kernel {@code TCPBacklogDrop} delta during the interval
     * @param maxTcpRxQueueBytes      maximum observed Linux TCP receive queue depth during the interval (bytes)
     * @param gcPauseMsDelta          JVM garbage collection time delta during the interval (ms)
     * @param maxOrderRttMs           maximum observed LIVE order round-trip latency during the interval (ms)
     * @param cpu1IoReaderPct         peak 1s CPU utilization of {@code market-ws-io-reader} on {@code CPU #1} (%)
     * @param cpu2StrategyCpuPct      peak 1s OS CPU utilization of {@code market-strategy-worker} on {@code CPU #2} (%)
     * @param cpu2StrategyTrueBusyPct peak 1s active compute duty cycle of {@code market-strategy-worker} without spin-wait (%)
     * @param cpu3OrderExecPct        peak 1s CPU utilization of {@code order-execution-io-worker} on {@code CPU #3} (%)
     * @param usedHeapMb              peak observed JVM heap usage during the interval (MiB)
     */
    public record AppMetricsInterval(
            long timestampMs,
            long clobMaxQueueLagMs,
            long maxQuoteAgeMs,
            long staleQuotesSkippedDelta,
            long conflatedQuotesDelta,
            long ws1013DisconnectsDelta,
            long bothStreamsDownDelta,
            long tcpRcvCollapsedDelta,
            long tcpBacklogDropDelta,
            long maxTcpRxQueueBytes,
            long gcPauseMsDelta,
            long maxOrderRttMs,
            double cpu1IoReaderPct,
            double cpu2StrategyCpuPct,
            double cpu2StrategyTrueBusyPct,
            double cpu3OrderExecPct,
            long usedHeapMb
    ) {
    }

    private final boolean enabled;
    private final String host;
    private final int port;
    private final String logGroupName;
    private final String logStreamName;
    private final String namespace;
    private final String serviceName;
    private final Object socketLock = new Object();

    private DatagramSocket socket;
    private InetAddress targetAddress;
    private long lastWarnNs;
    private boolean closed;

    /**
     * Constructs a CloudWatch EMF UDP publisher configured via Quarkus properties.
     *
     * @param enabled       whether EMF UDP emission is active ({@code true} in {@code %prod}, {@code false} in dev/test)
     * @param host          target CloudWatch Agent host (typically {@code 127.0.0.1})
     * @param port          target CloudWatch Agent EMF UDP port (default {@code 25888})
     * @param logGroupName  destination CloudWatch Logs log group name
     * @param logStreamName destination CloudWatch Logs log stream name
     * @param namespace     CloudWatch custom metric namespace (e.g. {@code PolymarketBot/App})
     * @param serviceName   {@code Service} dimension value (e.g. {@code polymarket-bot})
     */
    @Inject
    public CloudWatchEmfMetricsPublisher(
            @ConfigProperty(name = "polymarket.monitoring.emf.enabled", defaultValue = "false") boolean enabled,
            @ConfigProperty(name = "polymarket.monitoring.emf.host", defaultValue = "127.0.0.1") String host,
            @ConfigProperty(name = "polymarket.monitoring.emf.port", defaultValue = "25888") int port,
            @ConfigProperty(name = "polymarket.monitoring.emf.log-group", defaultValue = "/polymarket-bot/polymarket-bot-base/bot") String logGroupName,
            @ConfigProperty(name = "polymarket.monitoring.emf.log-stream", defaultValue = "polymarket-bot-emf") String logStreamName,
            @ConfigProperty(name = "polymarket.monitoring.emf.namespace", defaultValue = "PolymarketBot/App") String namespace,
            @ConfigProperty(name = "polymarket.monitoring.emf.service-name", defaultValue = "polymarket-bot") String serviceName) {
        if (host == null || host.isBlank()) {
            throw new IllegalArgumentException("polymarket.monitoring.emf.host must not be blank");
        }
        if (port < 1 || port > 65_535) {
            throw new IllegalArgumentException("polymarket.monitoring.emf.port must be in 1..65535, got: " + port);
        }
        if (logGroupName == null || logGroupName.isBlank()) {
            throw new IllegalArgumentException("polymarket.monitoring.emf.log-group must not be blank");
        }
        if (logStreamName == null || logStreamName.isBlank()) {
            throw new IllegalArgumentException("polymarket.monitoring.emf.log-stream must not be blank");
        }
        if (namespace == null || namespace.isBlank()) {
            throw new IllegalArgumentException("polymarket.monitoring.emf.namespace must not be blank");
        }
        if (serviceName == null || serviceName.isBlank()) {
            throw new IllegalArgumentException("polymarket.monitoring.emf.service-name must not be blank");
        }
        this.enabled = enabled;
        this.host = host.trim();
        this.port = port;
        this.logGroupName = logGroupName.trim();
        this.logStreamName = logStreamName.trim();
        this.namespace = namespace.trim();
        this.serviceName = serviceName.trim();
    }

    /**
     * Returns whether CloudWatch EMF publishing is enabled.
     *
     * @return {@code true} when EMF packets are emitted
     */
    public boolean isEnabled() {
        return enabled;
    }

    /**
     * Publishes one 60-second {@link AppMetricsInterval} as a single-line CloudWatch EMF JSON UDP datagram.
     * Any I/O error is logged at most once every 5 minutes and never throws into the caller.
     *
     * @param interval 60-second interval metrics snapshot
     */
    public void publish(AppMetricsInterval interval) {
        if (!enabled || interval == null) {
            return;
        }
        String payload = formatEmfJson(interval);
        byte[] bytes = payload.getBytes(StandardCharsets.UTF_8);
        synchronized (socketLock) {
            if (closed) {
                return;
            }
            try {
                if (socket == null || socket.isClosed()) {
                    socket = new DatagramSocket();
                }
                if (targetAddress == null) {
                    targetAddress = InetAddress.getByName(host);
                }
                DatagramPacket packet = new DatagramPacket(bytes, bytes.length, targetAddress, port);
                socket.send(packet);
            } catch (IOException e) {
                long nowNs = System.nanoTime();
                if (lastWarnNs == 0L || nowNs - lastWarnNs >= WARN_THROTTLE_NS) {
                    lastWarnNs = nowNs;
                    Log.warnf("Failed sending CloudWatch EMF metrics UDP packet to %s:%d: %s", host, port, e.getMessage());
                }
            }
        }
    }

    /**
     * Serializes an {@link AppMetricsInterval} into a single-line AWS CloudWatch EMF JSON payload.
     *
     * @param m interval metrics snapshot
     * @return single-line JSON document conforming to CloudWatch EMF specification
     */
    public String formatEmfJson(AppMetricsInterval m) {
        if (m == null) {
            throw new IllegalArgumentException("AppMetricsInterval cannot be null");
        }
        StringBuilder sb = new StringBuilder(1_400);
        sb.append("{\"_aws\":{\"Timestamp\":").append(m.timestampMs())
                .append(",\"LogGroupName\":\"").append(escapeJson(logGroupName)).append('"')
                .append(",\"LogStreamName\":\"").append(escapeJson(logStreamName)).append('"')
                .append(",\"CloudWatchMetrics\":[{\"Namespace\":\"").append(escapeJson(namespace)).append('"')
                .append(",\"Dimensions\":[[\"Service\"]]")
                .append(",\"Metrics\":[")
                .append("{\"Name\":\"ClobMaxQueueLagMs\",\"Unit\":\"Milliseconds\",\"StorageResolution\":60},")
                .append("{\"Name\":\"MaxQuoteAgeMs\",\"Unit\":\"Milliseconds\",\"StorageResolution\":60},")
                .append("{\"Name\":\"StaleQuotesSkipped\",\"Unit\":\"Count\",\"StorageResolution\":60},")
                .append("{\"Name\":\"ConflatedQuotes\",\"Unit\":\"Count\",\"StorageResolution\":60},")
                .append("{\"Name\":\"Ws1013Disconnects\",\"Unit\":\"Count\",\"StorageResolution\":60},")
                .append("{\"Name\":\"BothStreamsDown\",\"Unit\":\"Count\",\"StorageResolution\":60},")
                .append("{\"Name\":\"TcpRcvCollapsed\",\"Unit\":\"Count\",\"StorageResolution\":60},")
                .append("{\"Name\":\"TcpBacklogDrop\",\"Unit\":\"Count\",\"StorageResolution\":60},")
                .append("{\"Name\":\"MaxTcpRxQueueBytes\",\"Unit\":\"Bytes\",\"StorageResolution\":60},")
                .append("{\"Name\":\"GcPauseMs\",\"Unit\":\"Milliseconds\",\"StorageResolution\":60},")
                .append("{\"Name\":\"MaxOrderRttMs\",\"Unit\":\"Milliseconds\",\"StorageResolution\":60},")
                .append("{\"Name\":\"Cpu1IoReaderPct\",\"Unit\":\"Percent\",\"StorageResolution\":60},")
                .append("{\"Name\":\"Cpu2StrategyCpuPct\",\"Unit\":\"Percent\",\"StorageResolution\":60},")
                .append("{\"Name\":\"Cpu2StrategyTrueBusyPct\",\"Unit\":\"Percent\",\"StorageResolution\":60},")
                .append("{\"Name\":\"Cpu3OrderExecPct\",\"Unit\":\"Percent\",\"StorageResolution\":60},")
                .append("{\"Name\":\"UsedHeapMb\",\"Unit\":\"Megabytes\",\"StorageResolution\":60}")
                .append("]}]}")
                .append(",\"Service\":\"").append(escapeJson(serviceName)).append('"')
                .append(",\"ClobMaxQueueLagMs\":").append(Math.max(0L, m.clobMaxQueueLagMs()))
                .append(",\"MaxQuoteAgeMs\":").append(Math.max(0L, m.maxQuoteAgeMs()))
                .append(",\"StaleQuotesSkipped\":").append(Math.max(0L, m.staleQuotesSkippedDelta()))
                .append(",\"ConflatedQuotes\":").append(Math.max(0L, m.conflatedQuotesDelta()))
                .append(",\"Ws1013Disconnects\":").append(Math.max(0L, m.ws1013DisconnectsDelta()))
                .append(",\"BothStreamsDown\":").append(Math.max(0L, m.bothStreamsDownDelta()))
                .append(",\"TcpRcvCollapsed\":").append(Math.max(0L, m.tcpRcvCollapsedDelta()))
                .append(",\"TcpBacklogDrop\":").append(Math.max(0L, m.tcpBacklogDropDelta()))
                .append(",\"MaxTcpRxQueueBytes\":").append(Math.max(0L, m.maxTcpRxQueueBytes()))
                .append(",\"GcPauseMs\":").append(Math.max(0L, m.gcPauseMsDelta()))
                .append(",\"MaxOrderRttMs\":").append(Math.max(0L, m.maxOrderRttMs()))
                .append(",\"Cpu1IoReaderPct\":").append(formatPct(m.cpu1IoReaderPct()))
                .append(",\"Cpu2StrategyCpuPct\":").append(formatPct(m.cpu2StrategyCpuPct()))
                .append(",\"Cpu2StrategyTrueBusyPct\":").append(formatPct(m.cpu2StrategyTrueBusyPct()))
                .append(",\"Cpu3OrderExecPct\":").append(formatPct(m.cpu3OrderExecPct()))
                .append(",\"UsedHeapMb\":").append(Math.max(0L, m.usedHeapMb()))
                .append('}');
        return sb.toString();
    }

    /**
     * Closes the underlying UDP socket during graceful application shutdown.
     */
    @PreDestroy
    public void close() {
        synchronized (socketLock) {
            closed = true;
            if (socket != null && !socket.isClosed()) {
                socket.close();
            }
            socket = null;
        }
    }

    private static String formatPct(double value) {
        if (!Double.isFinite(value) || value <= 0.0) {
            return "0.0";
        }
        return String.format(Locale.ROOT, "%.1f", Math.min(100.0, value));
    }

    private static String escapeJson(String s) {
        StringBuilder out = new StringBuilder(s.length());
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\r', '\n', '\t' -> out.append(' ');
                default -> {
                    if (c >= 0x20) {
                        out.append(c);
                    }
                }
            }
        }
        return out.toString();
    }
}
