package cz.polymarket.bot.monitoring;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import cz.polymarket.bot.monitoring.CloudWatchEmfMetricsPublisher.AppMetricsInterval;
import org.junit.jupiter.api.Test;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for {@link CloudWatchEmfMetricsPublisher} verifying single-line AWS EMF JSON schema,
 * loopback UDP delivery, disabled no-op behavior, and fail-fast constructor validation.
 */
class CloudWatchEmfMetricsPublisherTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    void shouldEmitValidSingleLineEmfJsonOverLoopbackUdp() throws Exception {
        try (DatagramSocket receiver = new DatagramSocket(0, InetAddress.getLoopbackAddress())) {
            receiver.setSoTimeout(2_000);
            int port = receiver.getLocalPort();

            CloudWatchEmfMetricsPublisher publisher = new CloudWatchEmfMetricsPublisher(
                    true,
                    "127.0.0.1",
                    port,
                    "/polymarket-bot/polymarket-bot-base/bot",
                    "polymarket-bot-emf",
                    "PolymarketBot/App",
                    "polymarket-bot"
            );

            try {
                AppMetricsInterval interval = new AppMetricsInterval(
                        1_797_850_000_000L,
                        12L,
                        3L,
                        4L,
                        145L,
                        2L,
                        1L,
                        5L,
                        6L,
                        4_096L,
                        18L,
                        215L,
                        24.6,
                        48.2,
                        7.4,
                        1.5,
                        580L
                );
                publisher.publish(interval);

                byte[] buf = new byte[4_096];
                DatagramPacket packet = new DatagramPacket(buf, buf.length);
                receiver.receive(packet);
                String raw = new String(packet.getData(), 0, packet.getLength(), StandardCharsets.UTF_8);

                assertThat(raw).doesNotContain("\n").doesNotContain("\r");

                JsonNode root = MAPPER.readTree(raw);
                JsonNode aws = root.path("_aws");
                assertThat(aws.path("Timestamp").asLong()).isEqualTo(1_797_850_000_000L);
                assertThat(aws.path("LogGroupName").asText()).isEqualTo("/polymarket-bot/polymarket-bot-base/bot");
                assertThat(aws.path("LogStreamName").asText()).isEqualTo("polymarket-bot-emf");

                JsonNode cwMetrics = aws.path("CloudWatchMetrics").get(0);
                assertThat(cwMetrics.path("Namespace").asText()).isEqualTo("PolymarketBot/App");
                assertThat(cwMetrics.path("Dimensions").get(0).get(0).asText()).isEqualTo("Service");
                assertThat(cwMetrics.path("Metrics")).hasSize(16);
                for (JsonNode metricDef : cwMetrics.path("Metrics")) {
                    assertThat(metricDef.path("StorageResolution").asInt()).isEqualTo(60);
                    assertThat(metricDef.path("Unit").asText()).isNotBlank();
                }

                assertThat(root.path("Service").asText()).isEqualTo("polymarket-bot");
                assertThat(root.path("ClobMaxQueueLagMs").asLong()).isEqualTo(12L);
                assertThat(root.path("MaxQuoteAgeMs").asLong()).isEqualTo(3L);
                assertThat(root.path("StaleQuotesSkipped").asLong()).isEqualTo(4L);
                assertThat(root.path("ConflatedQuotes").asLong()).isEqualTo(145L);
                assertThat(root.path("Ws1013Disconnects").asLong()).isEqualTo(2L);
                assertThat(root.path("BothStreamsDown").asLong()).isEqualTo(1L);
                assertThat(root.path("TcpRcvCollapsed").asLong()).isEqualTo(5L);
                assertThat(root.path("TcpBacklogDrop").asLong()).isEqualTo(6L);
                assertThat(root.path("MaxTcpRxQueueBytes").asLong()).isEqualTo(4_096L);
                assertThat(root.path("GcPauseMs").asLong()).isEqualTo(18L);
                assertThat(root.path("MaxOrderRttMs").asLong()).isEqualTo(215L);
                assertThat(root.path("Cpu1IoReaderPct").asDouble()).isEqualTo(24.6);
                assertThat(root.path("Cpu2StrategyCpuPct").asDouble()).isEqualTo(48.2);
                assertThat(root.path("Cpu2StrategyTrueBusyPct").asDouble()).isEqualTo(7.4);
                assertThat(root.path("Cpu3OrderExecPct").asDouble()).isEqualTo(1.5);
                assertThat(root.path("UsedHeapMb").asLong()).isEqualTo(580L);

                // Calling publish() after close() must remain a strict no-op (must not reopen socket)
                publisher.close();
                receiver.setSoTimeout(150);
                publisher.publish(interval);
                assertThatThrownBy(() -> receiver.receive(new DatagramPacket(buf, buf.length)))
                        .isInstanceOf(SocketTimeoutException.class);
            } finally {
                publisher.close();
            }
        }
    }

    @Test
    void shouldSanitizeNonFiniteNegativeZeroAndEscapeSpecialJsonCharacters() throws Exception {
        CloudWatchEmfMetricsPublisher publisher = new CloudWatchEmfMetricsPublisher(
                false,
                "127.0.0.1",
                25888,
                "/lg/\"quoted\"\\path",
                "stream\nline",
                "PolymarketBot/App",
                "svc\"1"
        );
        String json = publisher.formatEmfJson(new AppMetricsInterval(
                1_797_850_000_000L, -5L, -1L, -2L, -3L, -4L, -5L, -6L, -7L, -8L, -9L, -10L,
                -0.0, Double.NaN, Double.POSITIVE_INFINITY, 145.7, -50L
        ));
        assertThat(json).doesNotContain("\n").doesNotContain("\r").doesNotContain("-0.0");

        JsonNode root = MAPPER.readTree(json);
        assertThat(root.path("_aws").path("LogGroupName").asText()).isEqualTo("/lg/\"quoted\"\\path");
        assertThat(root.path("_aws").path("LogStreamName").asText()).isEqualTo("stream line");
        assertThat(root.path("Service").asText()).isEqualTo("svc\"1");
        assertThat(root.path("ClobMaxQueueLagMs").asLong()).isZero();
        assertThat(root.path("Cpu1IoReaderPct").asText()).isEqualTo("0.0");
        assertThat(root.path("Cpu2StrategyCpuPct").asDouble()).isZero();
        assertThat(root.path("Cpu2StrategyTrueBusyPct").asDouble()).isZero();
        assertThat(root.path("Cpu3OrderExecPct").asDouble()).isEqualTo(100.0);
        assertThat(root.path("UsedHeapMb").asLong()).isZero();
    }

    @Test
    void shouldNotSendAnyPacketWhenDisabled() throws Exception {
        try (DatagramSocket receiver = new DatagramSocket(0, InetAddress.getLoopbackAddress())) {
            receiver.setSoTimeout(150);
            CloudWatchEmfMetricsPublisher publisher = new CloudWatchEmfMetricsPublisher(
                    false,
                    "127.0.0.1",
                    receiver.getLocalPort(),
                    "/polymarket-bot/test",
                    "stream",
                    "PolymarketBot/App",
                    "polymarket-bot"
            );
            try {
                publisher.publish(new AppMetricsInterval(
                        1_797_850_000_000L, 1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1.0, 2.0, 0.5, 0.0, 100
                ));
                byte[] buf = new byte[512];
                assertThatThrownBy(() -> receiver.receive(new DatagramPacket(buf, buf.length)))
                        .isInstanceOf(SocketTimeoutException.class);
            } finally {
                publisher.close();
            }
        }
    }

    @Test
    void shouldFailFastOnInvalidConfiguration() {
        assertThatThrownBy(() -> new CloudWatchEmfMetricsPublisher(
                true, "", 25888, "/lg", "ls", "NS", "svc"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new CloudWatchEmfMetricsPublisher(
                true, "127.0.0.1", 0, "/lg", "ls", "NS", "svc"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new CloudWatchEmfMetricsPublisher(
                true, "127.0.0.1", 25888, "/lg", "ls", "", "svc"))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
