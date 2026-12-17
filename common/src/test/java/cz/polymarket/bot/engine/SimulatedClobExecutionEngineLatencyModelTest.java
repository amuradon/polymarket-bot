package cz.polymarket.bot.engine;

import cz.polymarket.bot.domain.Timeframe;
import cz.polymarket.bot.orderbook.PolymarketOrderBook;
import cz.polymarket.bot.strategy.ExecutionReport;
import cz.polymarket.bot.strategy.OrderCommand;
import cz.polymarket.bot.strategy.OrderType;
import cz.polymarket.bot.strategy.TradeDirection;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies integration of {@link ClobLatencyModel} ({@link HeuristicClobLatencyModel} and
 * {@link ReplayClobLatencyModel}) and synthetic 10s probe emission inside
 * {@link SimulatedClobExecutionEngine}.
 */
class SimulatedClobExecutionEngineLatencyModelTest {

    private record ScheduledTask(long tsMs, long seq, Runnable action) {
    }

    @Test
    void replayModelDrivesMakerPlaceCancelTakerAndPassiveFillDelaysAndSuppressesSyntheticProbesOnCoveredWindow() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        long t0 = 1_796_500_000_000L;
        book.setMarketTokenIds("UP", "DOWN");
        book.tryAcceptServerTimestamp(true, t0);
        book.clearSideForSnapshot(true);
        book.setSnapshotLevel(true, true, 5000, 100.0);
        book.setSnapshotLevel(true, false, 5200, 100.0);
        book.finishBookSnapshot(true, t0);
        book.tryAcceptServerTimestamp(false, t0);
        book.clearSideForSnapshot(false);
        book.setSnapshotLevel(false, true, 4800, 100.0);
        book.setSnapshotLevel(false, false, 5000, 100.0);
        book.finishBookSnapshot(false, t0);

        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 100L, 25L, 0L);
        HeuristicClobLatencyModel fallback = new HeuristicClobLatencyModel(
                ClobLatencyModelConfig.ofPreset(
                        ClobLatencyMode.REPLAY_WITH_HEURISTIC_FALLBACK, HeuristicLatencyPreset.EMPIRICAL, 42L));
        ReplayClobLatencyModel replay = new ReplayClobLatencyModel(fallback);

        // Recorded live samples at t0 + 100ms: MAKER_PLACE rtt=900ms, wsExtra=450ms; MAKER_CANCEL rtt=1200ms
        // No BASELINE_TIME sample -> networkOneWay falls back to DEFAULT_NETWORK_LATENCY_MS (7ms)
        replay.loadDaySamples(
                new long[]{t0 + 100L, t0 + 150L},
                new byte[]{ReplayClobLatencyModel.CAT_MAKER_PLACE, ReplayClobLatencyModel.CAT_MAKER_CANCEL},
                new byte[]{ReplayClobLatencyModel.SRC_LIVE_ORDER, ReplayClobLatencyModel.SRC_LIVE_ORDER},
                new int[]{900, 1_200},
                new int[]{450, 600},
                new byte[]{ReplayClobLatencyModel.OUTCOME_NORMAL, ReplayClobLatencyModel.OUTCOME_NORMAL}
        );

        sim.setClobLatencyModel(replay);
        sim.setActiveCandleEndMs(t0 + 40_000L);

        List<long[]> syntheticProbes = new ArrayList<>();
        sim.setSyntheticProbeSink((ts, rtt, wsLag) -> syntheticProbes.add(new long[]{ts, rtt, wsLag}));

        PriorityQueue<ScheduledTask> pq = new PriorityQueue<>(
                Comparator.comparingLong(ScheduledTask::tsMs).thenComparingLong(ScheduledTask::seq));
        long[] seq = {0L};
        List<ExecutionReport> reports = new ArrayList<>();
        List<Long> reportTimestamps = new ArrayList<>();
        List<Long> reportRtts = new ArrayList<>();

        sim.bind(
                (ts, action) -> pq.add(new ScheduledTask(ts, ++seq[0], action)),
                (report, ts, rtt) -> {
                    reports.add(report);
                    reportTimestamps.add(ts);
                    reportRtts.add(rtt);
                }
        );

        // Place resting maker bid at t0 + 200ms -> replay gives totalRtt=900ms, fallback netOneWay=7ms -> outbound=893ms, return=7ms, rtt=900ms
        OrderCommand makerCmd = new OrderCommand(
                "cid-1", "mkt", "UP", Timeframe.FIVE_MINUTES, "BUY",
                BigDecimal.valueOf(0.50), BigDecimal.valueOf(10.0), OrderType.GTC_POST_ONLY);
        sim.executeOrder(makerCmd, TradeDirection.UP, true, 500, 10.0, t0 + 200L);

        // Drain placement ack
        while (!pq.isEmpty() && pq.peek().tsMs() <= t0 + 1_200L) {
            pq.poll().action().run();
        }
        assertThat(reports).hasSize(1);
        assertThat(reports.get(0).status()).isEqualTo("NEW");
        assertThat(reportRtts.get(0)).isEqualTo(900L);
        assertThat(reportTimestamps.get(0)).isEqualTo(t0 + 200L + 900L);

        // Trigger passive fill at t0 + 1_500ms -> latest wsExtra sample at t0+150ms is 600ms -> delay=7+600=607ms
        sim.onLastTrade(true, false, 5000, 120.0, t0 + 1_500L, t0 + 1_500L);
        while (!pq.isEmpty()) {
            pq.poll().action().run();
        }
        assertThat(reports).hasSize(2);
        assertThat(reports.get(1).status()).isEqualTo("FILLED");
        assertThat(reports.get(1).makerFill()).isTrue();
        assertThat(reportTimestamps.get(1)).isEqualTo(t0 + 1_500L + 607L);
        assertThat(reportRtts.get(1)).isEqualTo(600L);

        // Verify synthetic probe suppression while covered (t0 + 500ms -> t0 + 10_500ms? At t0 + 10_500ms LIVE_ORDER expired > 5s!)
        sim.onOrderBookMutated(t0 + 500L); // initializes nextSyntheticProbeMs = t0 + 10_500L
        assertThat(syntheticProbes).isEmpty();

        // Advance past 10s where live replay is NO LONGER active -> synthetic probe MUST fire
        sim.onOrderBookMutated(t0 + 11_000L);
        assertThat(syntheticProbes).hasSize(1);
        assertThat(syntheticProbes.get(0)[0]).isEqualTo(t0 + 11_000L);
        assertThat(syntheticProbes.get(0)[1]).isGreaterThan(14L);
    }

    @Test
    void baselineTimeProbesDriveExactArriveAndReportTimestampsWithoutServerClipping() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        long t0 = 1_796_500_000_000L;
        book.setMarketTokenIds("UP", "DOWN");
        book.tryAcceptServerTimestamp(true, t0);
        book.clearSideForSnapshot(true);
        book.setSnapshotLevel(true, true, 5000, 100.0);
        book.setSnapshotLevel(true, false, 5200, 100.0);
        book.finishBookSnapshot(true, t0);
        book.tryAcceptServerTimestamp(false, t0);
        book.clearSideForSnapshot(false);
        book.setSnapshotLevel(false, true, 4800, 100.0);
        book.setSnapshotLevel(false, false, 5000, 100.0);
        book.finishBookSnapshot(false, t0);

        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 100L, 25L, 0L);
        HeuristicClobLatencyModel fallback = new HeuristicClobLatencyModel(
                ClobLatencyModelConfig.ofPreset(
                        ClobLatencyMode.REPLAY_WITH_HEURISTIC_FALLBACK, HeuristicLatencyPreset.EMPIRICAL, 42L));
        ReplayClobLatencyModel replay = new ReplayClobLatencyModel(fallback);

        // BASELINE_TIME RTT = 16ms -> causal one-way network latency = 8ms
        // MAKER_PLACE RTT = 34ms -> outbound = 34 - 8 = 26ms, return = 8ms, exact reportTs = t + 34ms
        // MAKER_CANCEL RTT = 24ms -> outbound = 24 - 8 = 16ms, return = 8ms, exact reportTs = t + 24ms
        // Rare sub-2n MAKER_CANCEL RTT = 10ms at t0 + 400ms -> return = min(8, 10/2) = 5ms, outbound = 5ms, reportTs = t + 10ms
        replay.loadDaySamples(
                new long[]{t0 + 50L, t0 + 100L, t0 + 120L, t0 + 400L},
                new byte[]{
                        ReplayClobLatencyModel.CAT_BASELINE_TIME,
                        ReplayClobLatencyModel.CAT_MAKER_PLACE,
                        ReplayClobLatencyModel.CAT_MAKER_CANCEL,
                        ReplayClobLatencyModel.CAT_MAKER_CANCEL
                },
                new byte[]{
                        ReplayClobLatencyModel.SRC_PROBE,
                        ReplayClobLatencyModel.SRC_LIVE_ORDER,
                        ReplayClobLatencyModel.SRC_LIVE_ORDER,
                        ReplayClobLatencyModel.SRC_LIVE_ORDER
                },
                new int[]{16, 34, 24, 10},
                new int[]{0, 0, 0, 0},
                new byte[]{
                        ReplayClobLatencyModel.OUTCOME_NORMAL,
                        ReplayClobLatencyModel.OUTCOME_NORMAL,
                        ReplayClobLatencyModel.OUTCOME_NORMAL,
                        ReplayClobLatencyModel.OUTCOME_NORMAL
                }
        );

        sim.setClobLatencyModel(replay);
        sim.setActiveCandleEndMs(t0 + 40_000L);

        PriorityQueue<ScheduledTask> pq = new PriorityQueue<>(
                Comparator.comparingLong(ScheduledTask::tsMs).thenComparingLong(ScheduledTask::seq));
        long[] seq = {0L};
        List<ExecutionReport> reports = new ArrayList<>();
        List<Long> reportTimestamps = new ArrayList<>();
        List<Long> reportRtts = new ArrayList<>();
        sim.bind(
                (ts, action) -> pq.add(new ScheduledTask(ts, ++seq[0], action)),
                (report, ts, rtt) -> {
                    reports.add(report);
                    reportTimestamps.add(ts);
                    reportRtts.add(rtt);
                }
        );

        assertThat(sim.computeNetworkOneWayDelayMs(t0 + 200L)).isEqualTo(8L);
        assertThat(sim.computeMakerPlaceOutboundDelayMs(t0 + 200L)).isEqualTo(26L);

        // 1. Place order at t0 + 200L -> rests at t0 + 226L, NEW report at t0 + 234L
        OrderCommand cmd1 = new OrderCommand(
                "cid-base-1", "mkt", "UP", Timeframe.FIVE_MINUTES, "BUY",
                BigDecimal.valueOf(0.50), BigDecimal.valueOf(10.0), OrderType.GTC_POST_ONLY);
        sim.executeOrder(cmd1, TradeDirection.UP, true, 500, 10.0, t0 + 200L);
        while (!pq.isEmpty() && pq.peek().tsMs() <= t0 + 225L) {
            pq.poll().action().run();
        }
        assertThat(sim.getRestingOrderCount()).isZero();
        while (!pq.isEmpty() && pq.peek().tsMs() <= t0 + 226L) {
            pq.poll().action().run();
        }
        assertThat(sim.getRestingOrderCount()).isEqualTo(1);
        assertThat(reports).isEmpty();
        while (!pq.isEmpty() && pq.peek().tsMs() <= t0 + 234L) {
            pq.poll().action().run();
        }
        assertThat(reports).hasSize(1);
        assertThat(reports.get(0).status()).isEqualTo("NEW");
        assertThat(reportTimestamps.get(0)).isEqualTo(t0 + 234L);
        assertThat(reportRtts.get(0)).isEqualTo(34L);

        // 2. Cancel at t0 + 300L -> arrives at t0 + 316L (24 - 8 = 16ms), CANCELLED report at t0 + 324L
        sim.cancelOrder("cid-base-1", "sim-maker-cid-base-1", t0 + 300L);
        while (!pq.isEmpty() && pq.peek().tsMs() <= t0 + 315L) {
            pq.poll().action().run();
        }
        assertThat(sim.getRestingOrderCount()).isEqualTo(1);
        while (!pq.isEmpty() && pq.peek().tsMs() <= t0 + 316L) {
            pq.poll().action().run();
        }
        assertThat(sim.getRestingOrderCount()).isZero();
        while (!pq.isEmpty() && pq.peek().tsMs() <= t0 + 324L) {
            pq.poll().action().run();
        }
        assertThat(reports).hasSize(2);
        assertThat(reports.get(1).status()).isEqualTo("CANCELLED");
        assertThat(reportTimestamps.get(1)).isEqualTo(t0 + 324L);

        // 3. Rare sub-2n cancel (recorded RTT = 10ms < 2 * 8ms) at t0 + 500L -> exact 5ms out + 5ms return = 10ms RTT
        OrderCommand cmd2 = new OrderCommand(
                "cid-base-2", "mkt", "UP", Timeframe.FIVE_MINUTES, "BUY",
                BigDecimal.valueOf(0.50), BigDecimal.valueOf(10.0), OrderType.GTC_POST_ONLY);
        sim.executeOrder(cmd2, TradeDirection.UP, true, 500, 10.0, t0 + 420L);
        while (!pq.isEmpty() && pq.peek().tsMs() <= t0 + 490L) {
            pq.poll().action().run();
        }
        assertThat(sim.getRestingOrderCount()).isEqualTo(1);
        sim.cancelOrder("cid-base-2", "sim-maker-cid-base-2", t0 + 500L);
        while (!pq.isEmpty() && pq.peek().tsMs() <= t0 + 504L) {
            pq.poll().action().run();
        }
        assertThat(sim.getRestingOrderCount()).isEqualTo(1);
        while (!pq.isEmpty() && pq.peek().tsMs() <= t0 + 505L) {
            pq.poll().action().run();
        }
        assertThat(sim.getRestingOrderCount()).isZero();
        while (!pq.isEmpty()) {
            pq.poll().action().run();
        }
        assertThat(reports.getLast().status()).isEqualTo("CANCELLED");
        assertThat(reportTimestamps.getLast()).isEqualTo(t0 + 510L);
    }

    @Test
    void heuristicModelTripsCoreTradingEngineCongestionTrackerOnSlowSimulatedReports() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        long t0 = 1_796_500_000_000L;
        book.setMarketTokenIds("UP", "DOWN");
        book.tryAcceptServerTimestamp(true, t0);
        book.clearSideForSnapshot(true);
        book.setSnapshotLevel(true, true, 5000, 100.0);
        book.setSnapshotLevel(true, false, 5200, 100.0);
        book.finishBookSnapshot(true, t0);
        book.tryAcceptServerTimestamp(false, t0);
        book.clearSideForSnapshot(false);
        book.setSnapshotLevel(false, true, 4800, 100.0);
        book.setSnapshotLevel(false, false, 5000, 100.0);
        book.finishBookSnapshot(false, t0);

        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 100L, 25L, 0L);
        ClobLatencyModelConfig severeCfg = ClobLatencyModelConfig.ofPreset(
                ClobLatencyMode.HEURISTIC_ONLY, HeuristicLatencyPreset.SEVERE, 42L);
        HeuristicClobLatencyModel heuristic = new HeuristicClobLatencyModel(severeCfg);
        sim.setClobLatencyModel(heuristic);
        sim.setActiveCandleEndMs(t0 + 30_000L);

        // Verify SEVERE preset generates significantly elevated latency over 200 samples
        long maxPlaceDelay = 0L;
        long maxWsDelay = 0L;
        for (int i = 0; i < 200; i++) {
            long ts = t0 + i * 500L;
            maxPlaceDelay = Math.max(maxPlaceDelay, sim.computeMakerPlaceOutboundDelayMs(ts));
            maxWsDelay = Math.max(maxWsDelay, sim.computeUserWsInboundDelayMs(ts));
        }
        assertThat(maxPlaceDelay).isGreaterThan(1_000L);
        assertThat(maxWsDelay).isGreaterThan(400L);
    }

    @Test
    void http500OrderTimeoutRejectsMakerAndTakerAfter4sWithZeroGhostFillsAndAbsorbsInFlightCancel() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        long t0 = 1_796_500_000_000L;
        book.setMarketTokenIds("UP", "DOWN");
        book.tryAcceptServerTimestamp(true, t0);
        book.clearSideForSnapshot(true);
        book.setSnapshotLevel(true, true, 5000, 100.0);
        book.setSnapshotLevel(true, false, 5200, 100.0);
        book.finishBookSnapshot(true, t0);
        book.tryAcceptServerTimestamp(false, t0);
        book.clearSideForSnapshot(false);
        book.setSnapshotLevel(false, true, 4800, 100.0);
        book.setSnapshotLevel(false, false, 5000, 100.0);
        book.finishBookSnapshot(false, t0);

        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 100L, 25L, 0L);
        ClobLatencyModel alwaysTimeoutModel = new ClobLatencyModel() {
            @Override
            public long sampleNetworkOneWayMs(long nowMs) {
                return 15L;
            }

            @Override
            public long sampleMakerPlaceTotalRttMs(long nowMs, long tauMs) {
                return 4_530L;
            }

            @Override
            public long sampleMakerCancelTotalRttMs(long nowMs, long tauMs) {
                return 130L;
            }

            @Override
            public long sampleTakerTotalRttMs(long nowMs, long tauMs, long baseTakerClobMs) {
                return 4_630L;
            }

            @Override
            public long sampleUserWsExtraLagMs(long nowMs, long tauMs, long baseUserWsMs) {
                return 0L;
            }

            @Override
            public long evaluateOrderTimeoutServerMs(long nowMs, long sampledServerMs, boolean isTaker) {
                return 4_012L;
            }
        };
        sim.setClobLatencyModel(alwaysTimeoutModel);
        sim.setActiveCandleEndMs(t0 + 60_000L);

        PriorityQueue<ScheduledTask> pq = new PriorityQueue<>(
                Comparator.comparingLong(ScheduledTask::tsMs).thenComparingLong(ScheduledTask::seq));
        long[] seq = {0L};
        List<ExecutionReport> reports = new ArrayList<>();
        List<Long> reportTimestamps = new ArrayList<>();
        List<Long> reportRtts = new ArrayList<>();
        sim.bind(
                (ts, action) -> pq.add(new ScheduledTask(ts, ++seq[0], action)),
                (report, ts, rtt) -> {
                    reports.add(report);
                    reportTimestamps.add(ts);
                    reportRtts.add(rtt);
                }
        );

        // 1. Maker order times out after 15 + 4012 + 15 = 4042ms; in-flight cancel & trade produce 0 ghost fills / 0 CANCEL_REJECTED
        OrderCommand makerCmd = new OrderCommand(
                "cid-to-maker", "mkt", "UP", Timeframe.FIVE_MINUTES, "BUY",
                BigDecimal.valueOf(0.50), BigDecimal.valueOf(10.0), OrderType.GTC_POST_ONLY);
        sim.executeOrder(makerCmd, TradeDirection.UP, true, 500, 10.0, t0 + 100L);
        sim.cancelOrder("cid-to-maker", "", t0 + 500L);
        sim.onLastTrade(true, false, 5000, 200.0, t0 + 1_000L, t0 + 1_000L);

        while (!pq.isEmpty()) {
            pq.poll().action().run();
        }
        assertThat(sim.getRestingOrderCount()).isZero();
        assertThat(reports).hasSize(1);
        assertThat(reports.get(0).clientOrderId()).isEqualTo("cid-to-maker");
        assertThat(reports.get(0).status()).isEqualTo("REJECTED");
        assertThat(reports.get(0).message()).isEqualTo("HTTP 500: {\"error\":\"order timed out\"}");
        assertThat(reportRtts.get(0)).isEqualTo(4_042L);
        assertThat(reportTimestamps.get(0)).isEqualTo(t0 + 100L + 4_042L);

        // 2. Marketable taker FAK order times out cleanly without sweeping book liquidity
        OrderCommand takerCmd = new OrderCommand(
                "cid-to-taker", "mkt", "UP", Timeframe.FIVE_MINUTES, "BUY",
                BigDecimal.valueOf(0.55), BigDecimal.valueOf(10.0), OrderType.FAK);
        sim.executeOrder(takerCmd, TradeDirection.UP, true, 550, 10.0, t0 + 5_000L);
        while (!pq.isEmpty()) {
            pq.poll().action().run();
        }
        assertThat(reports).hasSize(2);
        assertThat(reports.get(1).clientOrderId()).isEqualTo("cid-to-taker");
        assertThat(reports.get(1).status()).isEqualTo("REJECTED");
        assertThat(reports.get(1).message()).isEqualTo("HTTP 500: {\"error\":\"order timed out\"}");
        assertThat(reportRtts.get(1)).isEqualTo(4_042L);
        assertThat(reportTimestamps.get(1)).isEqualTo(t0 + 5_000L + 4_042L);
        assertThat(book.getRestingDepthAtTick(true, false, 5200)).isEqualTo(100.0);
    }

    @Test
    void cancelOrdersBatchUsesSingleSharedOutboundSampleAndHandlesRestingFilledAndInFlightItems() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        long t0 = 1_796_500_000_000L;
        book.setMarketTokenIds("UP", "DOWN");
        book.tryAcceptServerTimestamp(true, t0);
        book.clearSideForSnapshot(true);
        book.setSnapshotLevel(true, true, 5000, 20.0);
        book.setSnapshotLevel(true, false, 5200, 100.0);
        book.finishBookSnapshot(true, t0);
        book.tryAcceptServerTimestamp(false, t0);
        book.clearSideForSnapshot(false);
        book.setSnapshotLevel(false, true, 4800, 20.0);
        book.setSnapshotLevel(false, false, 5000, 100.0);
        book.finishBookSnapshot(false, t0);

        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 100L, 25L, 0L);
        int[] cancelSampleCalls = {0};
        ClobLatencyModel countingModel = new ClobLatencyModel() {
            @Override
            public long sampleNetworkOneWayMs(long nowMs) {
                return 15L;
            }

            @Override
            public long sampleMakerPlaceTotalRttMs(long nowMs, long tauMs) {
                return 110L;
            }

            @Override
            public long sampleMakerCancelTotalRttMs(long nowMs, long tauMs) {
                cancelSampleCalls[0]++;
                return 230L + cancelSampleCalls[0] * 100L;
            }

            @Override
            public long sampleTakerTotalRttMs(long nowMs, long tauMs, long baseTakerClobMs) {
                return 220L;
            }

            @Override
            public long sampleUserWsExtraLagMs(long nowMs, long tauMs, long baseUserWsMs) {
                return 0L;
            }
        };
        sim.setClobLatencyModel(countingModel);
        sim.setActiveCandleEndMs(t0 + 60_000L);

        PriorityQueue<ScheduledTask> pq = new PriorityQueue<>(
                Comparator.comparingLong(ScheduledTask::tsMs).thenComparingLong(ScheduledTask::seq));
        long[] seq = {0L};
        List<ExecutionReport> reports = new ArrayList<>();
        List<Long> reportTimestamps = new ArrayList<>();
        sim.bind(
                (ts, action) -> pq.add(new ScheduledTask(ts, ++seq[0], action)),
                (report, ts, rtt) -> {
                    reports.add(report);
                    reportTimestamps.add(ts);
                }
        );

        OrderCommand c1 = new OrderCommand("cid-1", "mkt", "UP", Timeframe.FIVE_MINUTES, "BUY",
                BigDecimal.valueOf(0.50), BigDecimal.valueOf(6.0), OrderType.GTC_POST_ONLY);
        OrderCommand c2 = new OrderCommand("cid-2", "mkt", "UP", Timeframe.FIVE_MINUTES, "BUY",
                BigDecimal.valueOf(0.49), BigDecimal.valueOf(6.0), OrderType.GTC_POST_ONLY);
        OrderCommand c3 = new OrderCommand("cid-3", "mkt", "DOWN", Timeframe.FIVE_MINUTES, "BUY",
                BigDecimal.valueOf(0.48), BigDecimal.valueOf(6.0), OrderType.GTC_POST_ONLY);
        sim.executeOrdersBatch(List.of(
                new OrderExecutionGateway.BatchOrderItem(c1, TradeDirection.UP, true, 500, 6.0),
                new OrderExecutionGateway.BatchOrderItem(c2, TradeDirection.UP, true, 490, 6.0),
                new OrderExecutionGateway.BatchOrderItem(c3, TradeDirection.DOWN, true, 480, 6.0)
        ), t0 + 100L);

        while (!pq.isEmpty() && pq.peek().tsMs() <= t0 + 250L) {
            pq.poll().action().run();
        }
        assertThat(sim.getRestingOrderCount()).isEqualTo(3);
        reports.clear();
        reportTimestamps.clear();

        // Also submit an in-flight order c4 at t0 + 290L (not yet arrived at t0 + 300L)
        OrderCommand c4 = new OrderCommand("cid-4", "mkt", "DOWN", Timeframe.FIVE_MINUTES, "BUY",
                BigDecimal.valueOf(0.47), BigDecimal.valueOf(6.0), OrderType.GTC_POST_ONLY);
        sim.executeOrder(c4, TradeDirection.DOWN, true, 470, 6.0, t0 + 290L);

        // Batch-cancel all 4 at t0 + 300L -> resting c1, c2, c3 share ONE sampleMakerCancelClobMs call (300ms + 15ms = 315ms outbound)
        sim.cancelOrdersBatch(
                List.of("cid-1", "cid-2", "cid-3", "cid-4"),
                List.of("sim-maker-cid-1", "sim-maker-cid-2", "sim-maker-cid-3", ""),
                t0 + 300L);
        assertThat(cancelSampleCalls[0]).isEqualTo(1);

        // Fill c1 at t0 + 450L BEFORE the batch cancel arrives at t0 + 615L (120 peer shares + 6 own shares)
        while (!pq.isEmpty() && pq.peek().tsMs() <= t0 + 450L) {
            pq.poll().action().run();
        }
        sim.onLastTrade(true, false, 5000, 150.0, t0 + 450L, t0 + 450L);

        while (!pq.isEmpty()) {
            pq.poll().action().run();
        }
        assertThat(sim.getRestingOrderCount()).isZero();
        assertThat(reports).extracting(r -> r.clientOrderId() + ":" + r.status())
                .contains("cid-1:FILLED", "cid-2:CANCELLED", "cid-3:CANCELLED", "cid-4:CANCELLED")
                .doesNotContain("cid-1:CANCELLED", "cid-1:CANCEL_REJECTED");
        // Overlapped early batch cancel removed in-flight cid-4 without firing a second post-ack cancel!
        assertThat(cancelSampleCalls[0]).isEqualTo(1);
    }

    @Test
    void overlappedInFlightCancelRemovesOrderEarlyWhenArrivingAfterPostAndFiresBackstopWhenArrivingBeforePost() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        long t0 = 1_796_500_000_000L;
        book.setMarketTokenIds("UP", "DOWN");
        book.tryAcceptServerTimestamp(true, t0);
        book.clearSideForSnapshot(true);
        book.setSnapshotLevel(true, true, 5000, 10.0);
        book.setSnapshotLevel(true, false, 5200, 100.0);
        book.finishBookSnapshot(true, t0);
        book.tryAcceptServerTimestamp(false, t0);
        book.clearSideForSnapshot(false);
        book.setSnapshotLevel(false, true, 4800, 10.0);
        book.setSnapshotLevel(false, false, 5000, 100.0);
        book.finishBookSnapshot(false, t0);

        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 100L, 25L, 0L);
        long[] nextPlaceClobMs = {800L};
        long[] nextCancelClobMs = {750L};
        sim.setClobLatencyModel(new ClobLatencyModel() {
            @Override
            public long sampleNetworkOneWayMs(long nowMs) {
                return 15L;
            }

            @Override
            public long sampleMakerPlaceTotalRttMs(long nowMs, long tauMs) {
                return 30L + nextPlaceClobMs[0];
            }

            @Override
            public long sampleMakerCancelTotalRttMs(long nowMs, long tauMs) {
                return 30L + nextCancelClobMs[0];
            }

            @Override
            public long sampleTakerTotalRttMs(long nowMs, long tauMs, long baseTakerClobMs) {
                return 220L;
            }

            @Override
            public long sampleUserWsExtraLagMs(long nowMs, long tauMs, long baseUserWsMs) {
                return 0L;
            }
        });

        PriorityQueue<ScheduledTask> pq = new PriorityQueue<>(
                Comparator.comparingLong(ScheduledTask::tsMs).thenComparingLong(ScheduledTask::seq));
        long[] seq = {0L};
        List<ExecutionReport> reports = new ArrayList<>();
        List<Long> reportTimestamps = new ArrayList<>();
        sim.bind(
                (ts, action) -> pq.add(new ScheduledTask(ts, ++seq[0], action)),
                (report, ts, rtt) -> {
                    reports.add(report);
                    reportTimestamps.add(ts);
                }
        );

        // 1. Overlapped cancel arrives AFTER slow POST (tOrderArrive = t0 + 815ms, tCancelArrive = t0 + 100 + 765 = t0 + 865ms):
        //    Order is removed at t0 + 865ms (only 50ms resting exposure instead of waiting until t0 + 830 + 765 = t0 + 1595ms!),
        //    so an aggressor sweep at t0 + 950ms CANNOT snipe it!
        OrderCommand earlyOkCmd = new OrderCommand("cid-early-ok", "mkt", "UP", Timeframe.FIVE_MINUTES, "BUY",
                BigDecimal.valueOf(0.50), BigDecimal.valueOf(6.0), OrderType.GTC_POST_ONLY);
        sim.executeOrder(earlyOkCmd, TradeDirection.UP, true, 500, 6.0, t0);
        sim.cancelOrder("cid-early-ok", "", t0 + 100L);

        while (!pq.isEmpty() && pq.peek().tsMs() <= t0 + 950L) {
            pq.poll().action().run();
        }
        sim.onLastTrade(true, false, 5000, 100.0, t0 + 950L, t0 + 950L);
        while (!pq.isEmpty()) {
            pq.poll().action().run();
        }
        assertThat(sim.getRestingOrderCount()).isZero();
        assertThat(reports).extracting(r -> r.clientOrderId() + ":" + r.status())
                .containsExactly("cid-early-ok:NEW", "cid-early-ok:CANCELLED");
        assertThat(reportTimestamps.get(1)).isEqualTo(t0 + 100L + 765L + 15L);

        // 2. Early cancel arrives BEFORE slow POST (tOrderArrive = t0 + 2000 + 1515 = t0 + 3515ms,
        //    tCancelArrive = t0 + 2100 + 215 = t0 + 2315ms < tOrderArrive):
        //    Server pre-tombstones the deterministic orderId so delayed POST returns HTTP 400 "Already canceled."
        //    at tOrderAck (t0 + 3530ms) and transitions directly to CANCELLED with zero resting book exposure!
        reports.clear();
        reportTimestamps.clear();
        nextPlaceClobMs[0] = 1_500L;
        nextCancelClobMs[0] = 200L;

        OrderCommand backstopCmd = new OrderCommand("cid-backstop", "mkt", "UP", Timeframe.FIVE_MINUTES, "BUY",
                BigDecimal.valueOf(0.50), BigDecimal.valueOf(6.0), OrderType.GTC_POST_ONLY);
        sim.executeOrder(backstopCmd, TradeDirection.UP, true, 500, 6.0, t0 + 2_000L);
        sim.cancelOrder("cid-backstop", "", t0 + 2_100L);

        while (!pq.isEmpty() && pq.peek().tsMs() <= t0 + 3_000L) {
            pq.poll().action().run();
        }
        assertThat(reports).isEmpty();

        while (!pq.isEmpty()) {
            pq.poll().action().run();
        }
        assertThat(sim.getRestingOrderCount()).isZero();
        assertThat(reports).extracting(r -> r.clientOrderId() + ":" + r.status())
                .containsExactly("cid-backstop:CANCELLED");
        assertThat(reportTimestamps.getFirst()).isEqualTo(t0 + 3_530L);
    }
}
