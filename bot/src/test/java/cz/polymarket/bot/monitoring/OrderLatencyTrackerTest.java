package cz.polymarket.bot.monitoring;

import com.fasterxml.jackson.databind.ObjectMapper;
import cz.polymarket.bot.collector.storage.DailyOrderLatencyStorageManager;
import cz.polymarket.bot.web.OrderLatencyQueryDto;
import cz.polymarket.bot.web.OrderLatencyQueryDto.CategoryStatsDto;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * Deterministic unit tests for {@link OrderLatencyTracker} covering WS-before-HTTP correlation,
 * WS-after-HTTP correlation, 2-second grace timeout, same-order-ID place/cancel isolation,
 * percentile summaries, time bucketing, and UTC midnight rollover.
 */
class OrderLatencyTrackerTest {

    @TempDir
    Path tempDir;

    private static final class MutableClock extends Clock {
        private final AtomicLong millis;

        MutableClock(long initialMs) {
            this.millis = new AtomicLong(initialMs);
        }

        void advanceMs(long deltaMs) {
            millis.addAndGet(deltaMs);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return Instant.ofEpochMilli(millis.get());
        }

        @Override
        public long millis() {
            return millis.get();
        }
    }

    @Test
    void shouldCorrelatePlaceAndCancelWithSameOrderIdAcrossWsBeforeAndAfterHttp() {
        long baseMs = LocalDate.of(2026, 12, 5).atTime(12, 0, 0).toInstant(ZoneOffset.UTC).toEpochMilli();
        MutableClock clock = new MutableClock(baseMs);
        DailyOrderLatencyStorageManager storage = new DailyOrderLatencyStorageManager(tempDir.toString(), new ObjectMapper());
        OrderLatencyTracker tracker = new OrderLatencyTracker(storage, clock);

        String orderId = "0xAbCdEf123456";
        long t0 = 1_000_000_000L;
        long t1 = t0 + 2_000_000L;     // 2.00 ms app signing
        long wsPlace = t1 + 145_000_000L; // 145.00 ms WS PLACEMENT (arrives before HTTP)
        long t2Place = t1 + 250_000_000L; // 250.00 ms HTTP POST /order

        tracker.registerInFlight(orderId, OrderLatencyCategory.MAKER_PLACE, OrderLatencySource.PROBE,
                "", "5m", 55_000L, 18L, t0, t1, true);
        assertThat(tracker.isProbeOrderId(orderId.toLowerCase())).isTrue();

        // WS arrives BEFORE HTTP completes
        tracker.onUserWsEvent(orderId, "PLACEMENT", wsPlace);
        tracker.onHttpCompleted(orderId, OrderLatencyCategory.MAKER_PLACE, t2Place, true, "OK");

        // Immediate cancel on the EXACT SAME clobOrderId, where WS arrives AFTER HTTP
        long ct0 = 2_000_000_000L;
        long ct2 = ct0 + 180_000_000L; // 180.00 ms HTTP DELETE /order
        long wsCancel = ct0 + 210_000_000L; // 210.00 ms WS CANCELLATION
        tracker.registerInFlight(orderId, OrderLatencyCategory.MAKER_CANCEL, OrderLatencySource.PROBE,
                "", "5m", 54_800L, 18L, ct0, ct0, true);
        tracker.onHttpCompleted(orderId, OrderLatencyCategory.MAKER_CANCEL, ct2, true, "OK");
        tracker.onUserWsEvent(orderId, "CANCELLATION", wsCancel);

        OrderLatencyQueryDto dto = tracker.query(baseMs - 1_000L, baseMs + 10_000L, "ALL", "ALL", "RAW", 0, true, 10, false, "");
        assertThat(dto.points()).hasSize(2);

        CategoryStatsDto placeStats = dto.summary().get("MAKER_PLACE");
        assertThat(placeStats.count()).isEqualTo(1);
        assertThat(placeStats.avgAppSignMs()).isCloseTo(2.0, within(0.05));
        assertThat(placeStats.lastMs()).isCloseTo(252.0, within(0.05));
        assertThat(placeStats.avgWsAckMs()).isCloseTo(145.0, within(0.05));

        CategoryStatsDto cancelStats = dto.summary().get("MAKER_CANCEL");
        assertThat(cancelStats.count()).isEqualTo(1);
        assertThat(cancelStats.lastMs()).isCloseTo(180.0, within(0.05));
        assertThat(cancelStats.avgWsAckMs()).isCloseTo(210.0, within(0.05));
        storage.close();
    }

    @Test
    void shouldFinalizePendingEntryWithNullWsAckAfterGraceTimeoutAndFilterBySource() {
        long baseMs = LocalDate.of(2026, 12, 5).atTime(15, 0, 0).toInstant(ZoneOffset.UTC).toEpochMilli();
        MutableClock clock = new MutableClock(baseMs);
        DailyOrderLatencyStorageManager storage = new DailyOrderLatencyStorageManager(tempDir.toString(), new ObjectMapper());
        OrderLatencyTracker tracker = new OrderLatencyTracker(storage, clock);

        long t0 = 5_000_000_000L;
        long t1 = t0 + 1_500_000L;
        long t2 = t1 + 300_000_000L;
        tracker.registerInFlight("0x1111", OrderLatencyCategory.MAKER_PLACE, OrderLatencySource.LIVE_ORDER,
                "latency-5m", "5m", 32_000L, 15L, t0, t1, true);
        tracker.onHttpCompleted("0x1111", OrderLatencyCategory.MAKER_PLACE, t2, true, "OK");

        // Before 2s grace expires, sample is not yet finalized
        assertThat(tracker.query(null, null, "ALL", "ALL", "RAW", 0, true, 10, false, "").points()).isEmpty();

        clock.advanceMs(2_050L);
        tracker.sweepExpiredInFlight();

        // Add probe samples for percentile & bucket verification
        tracker.recordImmediate(new OrderLatencySample(
                baseMs + 5_000L, OrderLatencyCategory.MAKER_PLACE, OrderLatencySource.PROBE,
                "", "5m", 30_000L, 1.0, 100.0, 101.0, 110.0, 15L, true, "OK"));
        tracker.recordImmediate(new OrderLatencySample(
                baseMs + 6_000L, OrderLatencyCategory.MAKER_PLACE, OrderLatencySource.PROBE,
                "", "5m", 29_000L, 1.0, 200.0, 201.0, 220.0, 15L, true, "OK"));
        clock.advanceMs(5_000L);

        OrderLatencyQueryDto all = tracker.query(baseMs, clock.millis(), "ALL", "ALL", "P95", 10, true, 10, false, "");
        CategoryStatsDto allPlace = all.summary().get("MAKER_PLACE");
        assertThat(allPlace.count()).isEqualTo(3);
        assertThat(allPlace.probeCount()).isEqualTo(2);
        assertThat(allPlace.liveCount()).isEqualTo(1);
        assertThat(allPlace.maxMs()).isCloseTo(301.5, within(0.1));
        assertThat(all.points()).hasSize(1);
        assertThat(all.points().getFirst().src()).isEqualTo("COMBINED");
        assertThat(all.points().getFirst().tf()).isEqualTo("5m");
        assertThat(all.points().getFirst().cnt()).isEqualTo(3);

        OrderLatencyQueryDto liveOnly = tracker.query(baseMs, clock.millis(), "LIVE_ORDER", "ALL", "RAW", 0, true, 10, false, "");
        assertThat(liveOnly.points()).hasSize(1);
        assertThat(liveOnly.points().getFirst().inst()).isEqualTo("latency-5m");
        assertThat(liveOnly.points().getFirst().wsMs()).isNull();

        // Advance past UTC midnight and verify pruning of previous UTC day
        long nextDayMs = LocalDate.of(2026, 12, 6).atTime(0, 0, 10).toInstant(ZoneOffset.UTC).toEpochMilli();
        clock.advanceMs(nextDayMs - clock.millis());
        OrderLatencyQueryDto afterMidnight = tracker.query(null, null, "ALL", "ALL", "RAW", 0, true, 10, false, "");
        assertThat(afterMidnight.totalSamplesToday()).isZero();
        storage.close();
    }

    @Test
    void shouldNotCorrelateTradeWithCancelAndShouldSortOutOfOrderSamples() {
        long baseMs = LocalDate.of(2026, 12, 5).atTime(16, 0, 0).toInstant(ZoneOffset.UTC).toEpochMilli();
        MutableClock clock = new MutableClock(baseMs);
        DailyOrderLatencyStorageManager storage = new DailyOrderLatencyStorageManager(tempDir.toString(), new ObjectMapper());
        OrderLatencyTracker tracker = new OrderLatencyTracker(storage, clock);

        // Register MAKER_CANCEL in flight, then send a TRADE event on same orderId -> must NOT match MAKER_CANCEL
        long ct0 = 10_000_000_000L;
        tracker.registerInFlight("0xcancel-only", OrderLatencyCategory.MAKER_CANCEL, OrderLatencySource.LIVE_ORDER,
                "latency-5m", "5m", 40_000L, 10L, ct0, ct0, true);
        tracker.onHttpCompleted("0xcancel-only", OrderLatencyCategory.MAKER_CANCEL, ct0 + 120_000_000L, true, "OK");
        tracker.onUserWsEvent("0xcancel-only", "TRADE", ct0 + 130_000_000L);
        // Should still be waiting for CANCELLATION (not finalized by TRADE)
        assertThat(tracker.query(baseMs - 1000, baseMs + 10_000, "ALL", "ALL", "RAW", 0, true, 10, false, "").points()).isEmpty();

        tracker.onUserWsEvent("0xcancel-only", "CANCELLATION", ct0 + 155_000_000L);
        assertThat(tracker.query(baseMs - 1000, baseMs + 10_000, "ALL", "ALL", "RAW", 0, true, 10, false, "").points())
                .singleElement()
                .satisfies(p -> assertThat(p.wsMs()).isCloseTo(155.0, within(0.05)));

        // Record out-of-order timestamps (newer first, older second) and verify sorted output & lastMs
        tracker.recordImmediate(new OrderLatencySample(
                baseMs + 5_000L, OrderLatencyCategory.BASELINE_TIME, OrderLatencySource.PROBE,
                "", "", -1L, 0.0, 30.0, 30.0, null, -1L, true, "OK"));
        tracker.recordImmediate(new OrderLatencySample(
                baseMs + 1_000L, OrderLatencyCategory.BASELINE_TIME, OrderLatencySource.PROBE,
                "", "", -1L, 0.0, 10.0, 10.0, null, -1L, true, "OK"));
        clock.advanceMs(6_000L);

        OrderLatencyQueryDto sortedDto = tracker.query(baseMs, clock.millis(), "ALL", "ALL", "RAW", 0, true, 10, false, "");
        assertThat(sortedDto.summary().get("BASELINE_TIME").lastMs()).isCloseTo(30.0, within(0.05));
        assertThat(sortedDto.points())
                .filteredOn(p -> "BASELINE_TIME".equals(p.cat()))
                .extracting(OrderLatencyQueryDto.LatencyPointDto::ts)
                .isSorted();
        storage.close();
    }

    @Test
    void shouldFilterByTimeframePreserveGlobalBaselinesAndSeparateBucketsByTimeframe() {
        long baseMs = LocalDate.of(2026, 12, 6).atTime(9, 0, 0).toInstant(ZoneOffset.UTC).toEpochMilli();
        MutableClock clock = new MutableClock(baseMs + 9_000L);
        DailyOrderLatencyStorageManager storage = new DailyOrderLatencyStorageManager(tempDir.toString(), new ObjectMapper());
        OrderLatencyTracker tracker = new OrderLatencyTracker(storage, clock);

        tracker.recordImmediate(new OrderLatencySample(
                baseMs + 100L, OrderLatencyCategory.BASELINE_TIME, OrderLatencySource.PROBE,
                "", "", -1L, 0.0, 28.0, 28.0, null, -1L, true, "OK"));
        tracker.recordImmediate(new OrderLatencySample(
                baseMs + 300L, OrderLatencyCategory.MAKER_PLACE, OrderLatencySource.PROBE,
                "", "5m", 40_000L, 1.0, 950.0, 951.0, 960.0, 10L, true, "OK"));
        tracker.recordImmediate(new OrderLatencySample(
                baseMs + 2_800L, OrderLatencyCategory.MAKER_PLACE, OrderLatencySource.PROBE,
                "", "15m", 140_000L, 1.0, 180.0, 181.0, 190.0, 10L, true, "OK"));

        OrderLatencyQueryDto bucketedAll = tracker.query(baseMs, clock.millis(), "ALL", "ALL", "P50", 10, true, 10, false, "");
        assertThat(bucketedAll.points())
                .filteredOn(p -> "MAKER_PLACE".equals(p.cat()))
                .extracting(OrderLatencyQueryDto.LatencyPointDto::tf, OrderLatencyQueryDto.LatencyPointDto::totMs)
                .containsExactlyInAnyOrder(
                        org.assertj.core.groups.Tuple.tuple("5m", 951.0),
                        org.assertj.core.groups.Tuple.tuple("15m", 181.0)
                );
        assertThat(bucketedAll.timeframeSummary().get("5m").get("MAKER_PLACE").p50Ms()).isCloseTo(951.0, within(0.05));
        assertThat(bucketedAll.timeframeSummary().get("15m").get("MAKER_PLACE").p50Ms()).isCloseTo(181.0, within(0.05));

        OrderLatencyQueryDto only15m = tracker.query(baseMs, clock.millis(), "ALL", "15m", "RAW", 0, true, 10, false, "");
        assertThat(only15m.points())
                .extracting(OrderLatencyQueryDto.LatencyPointDto::cat, OrderLatencyQueryDto.LatencyPointDto::tf)
                .containsExactlyInAnyOrder(
                        org.assertj.core.groups.Tuple.tuple("BASELINE_TIME", ""),
                        org.assertj.core.groups.Tuple.tuple("MAKER_PLACE", "15m")
                );
        assertThat(only15m.summary().get("MAKER_PLACE").count()).isEqualTo(1);
        assertThat(only15m.timeframeSummary().get("5m").get("MAKER_PLACE").count()).isEqualTo(1);
        storage.close();
    }

    @Test
    void shouldNotifyFastLatencyListenerImmediatelyWithCategorySourceAndTimeoutClassification() {
        long baseMs = LocalDate.of(2026, 12, 6).atTime(10, 0, 0).toInstant(ZoneOffset.UTC).toEpochMilli();
        MutableClock clock = new MutableClock(baseMs);
        DailyOrderLatencyStorageManager storage = new DailyOrderLatencyStorageManager(tempDir.toString(), new ObjectMapper());
        OrderLatencyTracker tracker = new OrderLatencyTracker(storage, clock);

        record FastEvent(
                OrderLatencyCategory cat,
                OrderLatencySource src,
                String tf,
                long tsMs,
                long rttMs,
                long wsExtraMs,
                boolean timedOut) {
        }
        java.util.List<FastEvent> events = new java.util.ArrayList<>();
        tracker.setFastLatencyListener((cat, src, tf, ts, rtt, wsExtra, timedOut) ->
                events.add(new FastEvent(cat, src, tf, ts, rtt, wsExtra, timedOut)));

        // 1. Maker probe HTTP completes -> MUST notify immediately before 2s WS grace expires!
        long t0 = 5_000_000_000L;
        tracker.registerInFlight("0xprobe1", OrderLatencyCategory.MAKER_PLACE, OrderLatencySource.PROBE,
                "", "5m", 35_000L, 12L, t0, t0 + 1_000_000L, true);
        tracker.onHttpCompleted("0xprobe1", OrderLatencyCategory.MAKER_PLACE, t0 + 1_200_000_000L, true, "OK");
        assertThat(events).hasSize(1);
        assertThat(events.get(0).cat()).isEqualTo(OrderLatencyCategory.MAKER_PLACE);
        assertThat(events.get(0).src()).isEqualTo(OrderLatencySource.PROBE);
        assertThat(events.get(0).tf()).isEqualTo("5m");
        assertThat(events.get(0).rttMs()).isEqualTo(1_200L);
        assertThat(events.get(0).wsExtraMs()).isEqualTo(-1L);
        assertThat(events.get(0).timedOut()).isFalse();

        // 2. Subsequent /ws/user confirmation arrives 750ms later -> notifies WS-only delta (-1L rttMs, 750L wsExtraMs)
        tracker.onUserWsEvent("0xprobe1", "PLACEMENT", t0 + 1_950_000_000L);
        assertThat(events).hasSize(2);
        assertThat(events.get(1).cat()).isEqualTo(OrderLatencyCategory.MAKER_PLACE);
        assertThat(events.get(1).rttMs()).isEqualTo(-1L);
        assertThat(events.get(1).wsExtraMs()).isEqualTo(750L);
        assertThat(events.get(1).timedOut()).isFalse();

        // 3. TAKER_ORDER PROBE notifies listener (feeding PAPER ReplayClobLatencyModel taker slot; engine filters out of congestion tracker)
        tracker.registerInFlight("0xfokprobe", OrderLatencyCategory.TAKER_ORDER, OrderLatencySource.PROBE,
                "", "5m", 35_000L, 12L, t0, t0 + 1_000_000L, false);
        tracker.onHttpCompleted("0xfokprobe", OrderLatencyCategory.TAKER_ORDER, t0 + 500_000_000L, true, "FOK_MISS");
        assertThat(events).hasSize(3);
        assertThat(events.get(2).cat()).isEqualTo(OrderLatencyCategory.TAKER_ORDER);
        assertThat(events.get(2).src()).isEqualTo(OrderLatencySource.PROBE);
        assertThat(events.get(2).rttMs()).isEqualTo(500L);

        // 4. TAKER_ORDER LIVE_ORDER notifies fast listener
        tracker.registerInFlight("0xlivetaker", OrderLatencyCategory.TAKER_ORDER, OrderLatencySource.LIVE_ORDER,
                "inst-1", "5m", 35_000L, 12L, t0, t0 + 1_000_000L, false);
        tracker.onHttpCompleted("0xlivetaker", OrderLatencyCategory.TAKER_ORDER, t0 + 950_000_000L, true, "OK");
        assertThat(events).hasSize(4);
        assertThat(events.get(3).cat()).isEqualTo(OrderLatencyCategory.TAKER_ORDER);
        assertThat(events.get(3).src()).isEqualTo(OrderLatencySource.LIVE_ORDER);
        assertThat(events.get(3).rttMs()).isEqualTo(950L);

        // 5. Overlapped pre-book tombstone cancel (EARLY_MISS) is persisted in telemetry but MUST NOT dilute fast listener EMA
        tracker.registerInFlight("0xtombstone", OrderLatencyCategory.MAKER_CANCEL, OrderLatencySource.LIVE_ORDER,
                "inst-1", "5m", 35_000L, 12L, t0, t0 + 500_000L, true);
        tracker.onHttpCompleted("0xtombstone", OrderLatencyCategory.MAKER_CANCEL, t0 + 31_500_000L, false, "EARLY_MISS");
        assertThat(events).hasSize(4);

        // 6. Delayed POST /order hitting ALREADY_CANCELED tombstone DOES reflect genuine ingestion queue RTT -> notifies fast listener
        cz.polymarket.bot.connector.polymarket.clob.ClobOrderResponse tombstoneResp =
                new cz.polymarket.bot.connector.polymarket.clob.ClobOrderResponse(
                        "HTTP 400: {\"error\":\"order 0xtombstone is invalid. Already canceled.\"}",
                        "", "", "", "rejected", java.util.List.of(), false);
        String outcomeTag = OrderLatencyTracker.classifyOrderOutcome(tombstoneResp, null, false, false);
        assertThat(outcomeTag).isEqualTo("ALREADY_CANCELED");
        tracker.registerInFlight("0xtombstone", OrderLatencyCategory.MAKER_PLACE, OrderLatencySource.LIVE_ORDER,
                "inst-1", "5m", 35_000L, 12L, t0, t0 + 1_000_000L, true);
        tracker.onHttpCompleted("0xtombstone", OrderLatencyCategory.MAKER_PLACE, t0 + 1_450_000_000L, false, outcomeTag);
        assertThat(events).hasSize(5);
        assertThat(events.get(4).rttMs()).isEqualTo(1_450L);
        assertThat(events.get(4).timedOut()).isFalse();

        // 7. HTTP 500 order timed out (REJECTED >= 4000ms) sets timedOut = true
        tracker.registerInFlight("0xtimeout500", OrderLatencyCategory.MAKER_PLACE, OrderLatencySource.PROBE,
                "", "5m", 35_000L, 12L, t0, t0 + 1_000_000L, true);
        tracker.onHttpCompleted("0xtimeout500", OrderLatencyCategory.MAKER_PLACE, t0 + 4_050_000_000L, false, "REJECTED");
        assertThat(events).hasSize(6);
        assertThat(events.get(5).rttMs()).isEqualTo(4_050L);
        assertThat(events.get(5).timedOut()).isTrue();

        // 8. Successful BASELINE_TIME notifies fast listener immediately for live PAPER network latency tracking;
        //    failed BASELINE_TIME and BASELINE_HEARTBEAT must NOT notify fast listener.
        tracker.recordImmediate(new OrderLatencySample(
                baseMs + 2_000L, OrderLatencyCategory.BASELINE_TIME, OrderLatencySource.PROBE,
                "", "", -1L, 0.0, 16.4, 16.4, null, -1L, true, "OK"));
        tracker.recordImmediate(new OrderLatencySample(
                baseMs + 3_000L, OrderLatencyCategory.BASELINE_TIME, OrderLatencySource.PROBE,
                "", "", -1L, 0.0, 4_500.0, 4_500.0, null, -1L, false, "ERROR"));
        tracker.recordImmediate(new OrderLatencySample(
                baseMs + 4_000L, OrderLatencyCategory.BASELINE_HEARTBEAT, OrderLatencySource.PROBE,
                "", "", -1L, 0.0, 22.0, 22.0, null, -1L, true, "OK"));
        tracker.recordImmediate(new OrderLatencySample(
                baseMs + 5_000L, OrderLatencyCategory.BASELINE_TIME, OrderLatencySource.PROBE,
                "", "", -1L, 0.0, 14.6, 14.6, null, -1L, true, "OK"));
        assertThat(events).hasSize(8);
        assertThat(events.get(6).cat()).isEqualTo(OrderLatencyCategory.BASELINE_TIME);
        assertThat(events.get(6).rttMs()).isEqualTo(16L);
        assertThat(events.get(6).timedOut()).isFalse();
        assertThat(events.get(7).cat()).isEqualTo(OrderLatencyCategory.BASELINE_TIME);
        assertThat(events.get(7).rttMs()).isEqualTo(15L);

        // Recent successful BASELINE_TIME samples are returned in chronological order and bounded by maxCount
        java.util.List<OrderLatencySample> recentAll = tracker.getRecentBaselineTimeSamples(10);
        assertThat(recentAll).extracting(OrderLatencySample::timestampMs)
                .containsExactly(baseMs + 2_000L, baseMs + 5_000L);
        java.util.List<OrderLatencySample> recentOne = tracker.getRecentBaselineTimeSamples(1);
        assertThat(recentOne).extracting(OrderLatencySample::timestampMs)
                .containsExactly(baseMs + 5_000L);

        OrderLatencyQueryDto raw = tracker.query(baseMs - 1_000L, baseMs + 10_000L, "LIVE_ORDER", "5m", "RAW", 0, true, 10, false, "");
        assertThat(raw.points())
                .extracting(OrderLatencyQueryDto.LatencyPointDto::cat, OrderLatencyQueryDto.LatencyPointDto::out)
                .contains(
                        org.assertj.core.groups.Tuple.tuple("MAKER_CANCEL", "EARLY_MISS"),
                        org.assertj.core.groups.Tuple.tuple("MAKER_PLACE", "ALREADY_CANCELED"));

        storage.close();
    }

    @Test
    void shouldDetectAllUnexpectedProbeFillSignalsClassifyMaintenanceAndNotifyProbeFillListener() {
        long baseMs = LocalDate.of(2026, 12, 16).atTime(15, 25, 0).toInstant(ZoneOffset.UTC).toEpochMilli();
        MutableClock clock = new MutableClock(baseMs);
        DailyOrderLatencyStorageManager storage = new DailyOrderLatencyStorageManager(tempDir.toString(), new ObjectMapper());
        OrderLatencyTracker tracker = new OrderLatencyTracker(storage, clock);

        // Matched status or txHashes or non-zero makingAmount must NEVER be treated as expected FOK miss
        var matchedNoAmt = new cz.polymarket.bot.connector.polymarket.clob.ClobOrderResponse(
                "", "0x1", "0", "0", "matched", java.util.List.of(), true);
        var txHashOnly = new cz.polymarket.bot.connector.polymarket.clob.ClobOrderResponse(
                "", "0x2", "0", "0", "live", java.util.List.of("0xtxhash"), true);
        var usdcFilledOnly = new cz.polymarket.bot.connector.polymarket.clob.ClobOrderResponse(
                "", "0x3", "0", "1.00", "live", java.util.List.of(), true);
        assertThat(OrderLatencyTracker.isUnexpectedProbeFill(matchedNoAmt)).isTrue();
        assertThat(OrderLatencyTracker.isExpectedFokMiss(matchedNoAmt, null)).isFalse();
        assertThat(OrderLatencyTracker.classifyOrderOutcome(matchedNoAmt, null, true, true)).isEqualTo("UNEXPECTED_FILL");
        assertThat(OrderLatencyTracker.isUnexpectedProbeFill(txHashOnly)).isTrue();
        assertThat(OrderLatencyTracker.isUnexpectedProbeFill(usdcFilledOnly)).isTrue();

        // Polymarket daily maintenance classifications (must take precedence over FOK text and never false-match generic errors)
        var restartResp = new cz.polymarket.bot.connector.polymarket.clob.ClobOrderResponse(
                "HTTP 425: matching engine restarting", "", "", "", "rejected", java.util.List.of(), false);
        var postOnlyModeResp = new cz.polymarket.bot.connector.polymarket.clob.ClobOrderResponse(
                "HTTP 400: FOK rejected — market is in post-only mode", "", "", "", "rejected", java.util.List.of(), false);
        var genericBusyResp = new cz.polymarket.bot.connector.polymarket.clob.ClobOrderResponse(
                "matching engine busy on order 0x425abc", "", "", "", "rejected", java.util.List.of(), false);
        assertThat(OrderLatencyTracker.classifyOrderOutcome(restartResp, null, true, true)).isEqualTo("ENGINE_RESTARTING");
        assertThat(OrderLatencyTracker.classifyOrderOutcome(postOnlyModeResp, null, true, true)).isEqualTo("MARKET_POST_ONLY");
        assertThat(OrderLatencyTracker.classifyOrderOutcome(genericBusyResp, null, false, false)).isEqualTo("REJECTED");

        // /ws/user TRADE event on a probe order ID fires ProbeFillListener immediately; live order ID does NOT
        java.util.List<String> trips = new java.util.ArrayList<>();
        tracker.setProbeFillListener((orderId, reason) -> trips.add(orderId + ":" + reason));

        tracker.registerInFlight("0xProbeFill", OrderLatencyCategory.MAKER_PLACE, OrderLatencySource.PROBE,
                "", "15m", 120_000L, 4L, 1_000L, 2_000L, true);
        tracker.registerInFlight("0xLiveFill", OrderLatencyCategory.MAKER_PLACE, OrderLatencySource.LIVE_ORDER,
                "pm-15m", "15m", 120_000L, 4L, 1_000L, 2_000L, true);

        tracker.onUserWsEvent("0xLiveFill", "TRADE", 3_000L);
        assertThat(trips).isEmpty();

        tracker.onUserWsEvent("0xProbeFill", "TRADE", 4_000L);
        assertThat(trips).containsExactly("0xprobefill:WS_USER_TRADE");

        OrderLatencyQueryDto dto = tracker.query(null, null, "ALL", "ALL", "RAW", 0, true, 10, true, "WS_USER_TRADE");
        assertThat(dto.probeOrderTripped()).isTrue();
        assertThat(dto.probeTripReason()).isEqualTo("WS_USER_TRADE");
        storage.close();
    }
}
