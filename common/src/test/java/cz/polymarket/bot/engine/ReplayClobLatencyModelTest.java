package cz.polymarket.bot.engine;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Deterministic tests for {@link ReplayClobLatencyModel} verifying strict causality (zero lookahead),
 * {@code LIVE_ORDER} precedence over {@code PROBE} within 5s, causal {@code BASELINE_TIME} rolling
 * {@code p20 / 2} one-way network latency estimation (with outlier immunity), exact recorded RTT replay,
 * and seamless fallback to {@link HeuristicClobLatencyModel} when data is absent or stale.
 */
class ReplayClobLatencyModelTest {

    @Test
    void shouldReplayCausallyPreferFreshLiveOrderAndFallbackWhenStaleOrEmpty() {
        ClobLatencyModelConfig cfg = ClobLatencyModelConfig.ofPreset(
                ClobLatencyMode.REPLAY_WITH_HEURISTIC_FALLBACK, HeuristicLatencyPreset.EMPIRICAL, 7L);
        HeuristicClobLatencyModel fallback = new HeuristicClobLatencyModel(cfg);
        ReplayClobLatencyModel replay = new ReplayClobLatencyModel(fallback);

        long t0 = 1_796_601_540_000L;
        replay.loadDaySamples(
                new long[]{t0, t0 + 1_000L, t0 + 2_000L, t0 + 3_000L},
                new byte[]{
                        ReplayClobLatencyModel.CAT_MAKER_PLACE,
                        ReplayClobLatencyModel.CAT_MAKER_PLACE,
                        ReplayClobLatencyModel.CAT_MAKER_CANCEL,
                        ReplayClobLatencyModel.CAT_TAKER_ORDER
                },
                new byte[]{
                        ReplayClobLatencyModel.SRC_PROBE,
                        ReplayClobLatencyModel.SRC_LIVE_ORDER,
                        ReplayClobLatencyModel.SRC_LIVE_ORDER,
                        ReplayClobLatencyModel.SRC_PROBE
                },
                new int[]{430, 1_530, 5_030, 2_230},
                new int[]{100, 420, 150, -1},
                new byte[]{
                        ReplayClobLatencyModel.OUTCOME_NORMAL,
                        ReplayClobLatencyModel.OUTCOME_NORMAL,
                        ReplayClobLatencyModel.OUTCOME_NORMAL,
                        ReplayClobLatencyModel.OUTCOME_NORMAL
                }
        );

        // Before t0 -> zero lookahead, hasLiveReplayAt is false, fallback network = 7ms
        assertThat(replay.hasLiveReplayAt(t0 - 1L)).isFalse();
        assertThat(replay.sampleNetworkOneWayMs(t0 - 1L)).isEqualTo(SimulatedClobExecutionEngine.DEFAULT_NETWORK_LATENCY_MS);

        // At t0 -> only PROBE MAKER_PLACE (430ms total RTT returned directly without double-subtraction) is visible
        assertThat(replay.hasLiveReplayAt(t0)).isTrue();
        assertThat(replay.sampleMakerPlaceTotalRttMs(t0, 50_000L)).isEqualTo(430L);
        assertThat(replay.sampleUserWsExtraLagMs(t0, 50_000L, 0L)).isEqualTo(100L);

        // At t0 + 1500ms -> LIVE_ORDER MAKER_PLACE (1530ms) overrides PROBE
        assertThat(replay.sampleMakerPlaceTotalRttMs(t0 + 1_500L, 50_000L)).isEqualTo(1_530L);
        assertThat(replay.sampleUserWsExtraLagMs(t0 + 1_500L, 50_000L, 0L)).isEqualTo(420L);

        // At t0 + 2500ms -> LIVE_ORDER MAKER_CANCEL (5030ms) is visible, TAKER at t0 + 3000 is NOT yet visible
        assertThat(replay.sampleMakerCancelTotalRttMs(t0 + 2_500L, 50_000L)).isEqualTo(5_030L);

        // At t0 + 3500ms -> PROBE TAKER_ORDER (2230ms) is visible
        assertThat(replay.sampleTakerTotalRttMs(t0 + 3_500L, 50_000L, 100L)).isEqualTo(2_230L);

        // After LIVE_ORDER expires (> 5s) but PROBE is still fresh (<= 20s) -> falls back to PROBE (430ms)
        assertThat(replay.sampleMakerPlaceTotalRttMs(t0 + 7_000L, 50_000L)).isEqualTo(430L);

        // After PROBE expires (> 20s) -> hasLiveReplayAt is false, falls back to HeuristicClobLatencyModel
        assertThat(replay.hasLiveReplayAt(t0 + 30_000L)).isFalse();
        long fallbackVal = replay.sampleMakerPlaceTotalRttMs(t0 + 30_000L, 50_000L);
        long netRt = 2L * SimulatedClobExecutionEngine.DEFAULT_NETWORK_LATENCY_MS;
        assertThat(fallbackVal).isBetween(netRt, netRt + cfg.maxCongestedMakerMs());
    }

    @Test
    void shouldDeriveCausalOneWayNetworkLatencyFromBaselineTimeWithOutlierImmunityAndRegionAdaptation() {
        ClobLatencyModelConfig cfg = ClobLatencyModelConfig.ofPreset(
                ClobLatencyMode.REPLAY_WITH_HEURISTIC_FALLBACK, HeuristicLatencyPreset.EMPIRICAL, 11L);
        ReplayClobLatencyModel replay = new ReplayClobLatencyModel(new HeuristicClobLatencyModel(cfg));

        long t0 = 1_796_601_540_000L;
        // London post-NEX BASELINE_TIME samples (~14-18ms RTT) + one 3100ms Cloudflare hiccup that must be ignored
        replay.loadDaySamples(
                new long[]{t0, t0 + 10_000L, t0 + 20_000L, t0 + 30_000L, t0 + 40_000L, t0 + 50_000L},
                new byte[]{
                        ReplayClobLatencyModel.CAT_BASELINE_TIME,
                        ReplayClobLatencyModel.CAT_BASELINE_TIME,
                        ReplayClobLatencyModel.CAT_BASELINE_TIME,
                        ReplayClobLatencyModel.CAT_BASELINE_TIME,
                        ReplayClobLatencyModel.CAT_BASELINE_TIME,
                        ReplayClobLatencyModel.CAT_BASELINE_TIME
                },
                new byte[]{
                        ReplayClobLatencyModel.SRC_PROBE,
                        ReplayClobLatencyModel.SRC_PROBE,
                        ReplayClobLatencyModel.SRC_PROBE,
                        ReplayClobLatencyModel.SRC_PROBE,
                        ReplayClobLatencyModel.SRC_PROBE,
                        ReplayClobLatencyModel.SRC_PROBE
                },
                new int[]{18, 16, 15, 3_100, 17, 14},
                new int[]{-1, -1, -1, -1, -1, -1},
                new byte[]{
                        ReplayClobLatencyModel.OUTCOME_NORMAL,
                        ReplayClobLatencyModel.OUTCOME_NORMAL,
                        ReplayClobLatencyModel.OUTCOME_NORMAL,
                        ReplayClobLatencyModel.OUTCOME_NORMAL,
                        ReplayClobLatencyModel.OUTCOME_NORMAL,
                        ReplayClobLatencyModel.OUTCOME_NORMAL
                }
        );

        // Before first probe -> fallback 7ms; BASELINE_TIME alone does NOT mark maker replay active
        assertThat(replay.sampleNetworkOneWayMs(t0 - 1L)).isEqualTo(7L);
        assertThat(replay.hasLiveReplayAt(t0 + 55_000L)).isFalse();

        // After 5 valid probes [14, 15, 16, 17, 18] (3100ms rejected > 200ms): p20 = index 0 (14) -> 14 / 2 = 7ms
        assertThat(replay.sampleNetworkOneWayMs(t0 + 55_000L)).isEqualTo(7L);

        // After BASELINE_MAX_AGE_MS (300s) without probes -> falls back cleanly to DEFAULT_NETWORK_LATENCY_MS (7ms)
        assertThat(replay.sampleNetworkOneWayMs(t0 + 50_000L + ReplayClobLatencyModel.BASELINE_MAX_AGE_MS + 1L))
                .isEqualTo(SimulatedClobExecutionEngine.DEFAULT_NETWORK_LATENCY_MS);

        // Dublin-like probes (~22-24ms RTT) automatically adapt one-way network latency to 11ms
        long tDub = t0 + 1_000_000L;
        for (int i = 0; i < 32; i++) {
            replay.recordObservedSample(
                    tDub + i * 10_000L,
                    ReplayClobLatencyModel.CAT_BASELINE_TIME,
                    ReplayClobLatencyModel.SRC_PROBE,
                    22 + (i % 3),
                    -1,
                    ReplayClobLatencyModel.OUTCOME_NORMAL);
        }
        assertThat(replay.sampleNetworkOneWayMs(tDub + 320_000L)).isEqualTo(11L);
    }

    @Test
    void shouldEvaluateCausalHttp500TimeoutsFromRecordedTimeoutAndSlowSamples() {
        ClobLatencyModelConfig cfg = ClobLatencyModelConfig.ofPreset(
                ClobLatencyMode.REPLAY_WITH_HEURISTIC_FALLBACK, HeuristicLatencyPreset.EMPIRICAL, 19L);
        ReplayClobLatencyModel replay = new ReplayClobLatencyModel(new HeuristicClobLatencyModel(cfg));

        long t0 = 1_796_601_540_000L;
        replay.loadDaySamples(
                new long[]{t0, t0 + 1_000L, t0 + 10_000L, t0 + 30_000L},
                new byte[]{
                        ReplayClobLatencyModel.CAT_BASELINE_TIME,
                        ReplayClobLatencyModel.CAT_MAKER_PLACE,
                        ReplayClobLatencyModel.CAT_MAKER_PLACE,
                        ReplayClobLatencyModel.CAT_MAKER_PLACE
                },
                new byte[]{
                        ReplayClobLatencyModel.SRC_PROBE,
                        ReplayClobLatencyModel.SRC_LIVE_ORDER,
                        ReplayClobLatencyModel.SRC_LIVE_ORDER,
                        ReplayClobLatencyModel.SRC_PROBE
                },
                new int[]{16, 350, 4_040, 4_036},
                new int[]{-1, 10, -1, -1},
                new byte[]{
                        ReplayClobLatencyModel.OUTCOME_NORMAL,
                        ReplayClobLatencyModel.OUTCOME_NORMAL,
                        ReplayClobLatencyModel.OUTCOME_TIMEOUT_500,
                        ReplayClobLatencyModel.OUTCOME_TIMEOUT_500
                }
        );

        // Baseline 16ms RTT -> 8ms one-way (16ms round-trip)
        long netOneWay = replay.sampleNetworkOneWayMs(t0 + 1_100L);
        assertThat(netOneWay).isEqualTo(8L);

        // Normal <4000ms live sample -> strictly 0 timeouts
        for (int i = 0; i < 100; i++) {
            long ts = t0 + 1_100L + i * 10L;
            long srv = Math.max(0L, replay.sampleMakerPlaceTotalRttMs(ts, 50_000L) - 2L * netOneWay);
            assertThat(replay.evaluateOrderTimeoutServerMs(ts, srv, false)).isEqualTo(-1L);
        }

        // Fresh LIVE_ORDER TIMEOUT_500 -> ~43% deterministic timeout rate, server time = 4040 - 16 = 4024ms
        int liveTimeouts = 0;
        for (int i = 0; i < 400; i++) {
            long ts = t0 + 10_100L + (i % 4_000);
            long srv = Math.max(0L, replay.sampleMakerPlaceTotalRttMs(ts, 50_000L) - 2L * netOneWay);
            long toMs = replay.evaluateOrderTimeoutServerMs(ts, srv, false);
            if (toMs >= 0L) {
                assertThat(toMs).isEqualTo(4_024L);
                liveTimeouts++;
            }
        }
        assertThat(liveTimeouts).isBetween(120, 220);

        // Fresh PROBE TIMEOUT_500 -> ~15% deterministic timeout rate, server time = 4036 - 16 = 4020ms
        int probeTimeouts = 0;
        for (int i = 0; i < 400; i++) {
            long ts = t0 + 30_100L + (i % 15_000);
            long srv = Math.max(0L, replay.sampleMakerPlaceTotalRttMs(ts, 50_000L) - 2L * netOneWay);
            long toMs = replay.evaluateOrderTimeoutServerMs(ts, srv, false);
            if (toMs >= 0L) {
                assertThat(toMs).isEqualTo(4_020L);
                probeTimeouts++;
            }
        }
        assertThat(probeTimeouts).isBetween(30, 100);
    }

    @Test
    void shouldSupportRealTimeObservedSamplesWithoutPreloadedArraysAndIgnoreRegressiveTimestamps() {
        ClobLatencyModelConfig cfg = ClobLatencyModelConfig.ofPreset(
                ClobLatencyMode.REPLAY_WITH_HEURISTIC_FALLBACK, HeuristicLatencyPreset.EMPIRICAL, 13L);
        ReplayClobLatencyModel liveModel = new ReplayClobLatencyModel(new HeuristicClobLatencyModel(cfg));

        long t0 = 1_796_700_000_000L;
        assertThat(liveModel.hasLiveReplayAt(t0)).isFalse();

        // Live PROBE BASELINE_TIME (16ms -> 8ms one-way) and MAKER_PLACE (530ms total RTT)
        liveModel.recordObservedSample(
                t0,
                ReplayClobLatencyModel.CAT_BASELINE_TIME,
                ReplayClobLatencyModel.SRC_PROBE,
                16,
                -1,
                ReplayClobLatencyModel.OUTCOME_NORMAL);
        liveModel.recordObservedSample(
                t0,
                ReplayClobLatencyModel.CAT_MAKER_PLACE,
                ReplayClobLatencyModel.SRC_PROBE,
                530,
                -1,
                ReplayClobLatencyModel.OUTCOME_NORMAL);
        assertThat(liveModel.hasLiveReplayAt(t0 + 100L)).isTrue();
        assertThat(liveModel.sampleNetworkOneWayMs(t0 + 100L)).isEqualTo(8L);
        assertThat(liveModel.sampleMakerPlaceTotalRttMs(t0 + 100L, 60_000L)).isEqualTo(530L);

        // Separate trailing /ws/user extra lag update (rtt = -1, wsLag = 340ms)
        liveModel.recordObservedSample(
                t0 + 50L,
                ReplayClobLatencyModel.CAT_MAKER_PLACE,
                ReplayClobLatencyModel.SRC_PROBE,
                -1,
                340,
                ReplayClobLatencyModel.OUTCOME_NORMAL);
        assertThat(liveModel.sampleUserWsExtraLagMs(t0 + 100L, 60_000L, 0L)).isEqualTo(340L);
        assertThat(liveModel.sampleMakerPlaceTotalRttMs(t0 + 100L, 60_000L)).isEqualTo(530L);

        // Out-of-order older timestamp must NOT overwrite newer slot value
        liveModel.recordObservedSample(
                t0 - 500L,
                ReplayClobLatencyModel.CAT_MAKER_PLACE,
                ReplayClobLatencyModel.SRC_PROBE,
                9_999,
                9_999,
                ReplayClobLatencyModel.OUTCOME_TIMEOUT_500);
        assertThat(liveModel.sampleMakerPlaceTotalRttMs(t0 + 100L, 60_000L)).isEqualTo(530L);
        assertThat(liveModel.sampleUserWsExtraLagMs(t0 + 100L, 60_000L, 0L)).isEqualTo(340L);

        // Fresh LIVE_ORDER overrides PROBE within 5s, and TAKER_ORDER PROBE updates taker slot
        liveModel.recordObservedSample(
                t0 + 1_000L,
                ReplayClobLatencyModel.CAT_MAKER_PLACE,
                ReplayClobLatencyModel.SRC_LIVE_ORDER,
                1_830,
                -1,
                ReplayClobLatencyModel.OUTCOME_NORMAL);
        liveModel.recordObservedSample(
                t0 + 1_200L,
                ReplayClobLatencyModel.CAT_TAKER_ORDER,
                ReplayClobLatencyModel.SRC_PROBE,
                930,
                -1,
                ReplayClobLatencyModel.OUTCOME_NORMAL);
        assertThat(liveModel.sampleMakerPlaceTotalRttMs(t0 + 2_000L, 60_000L)).isEqualTo(1_830L);
        assertThat(liveModel.sampleTakerTotalRttMs(t0 + 2_000L, 60_000L, 100L)).isEqualTo(930L);

        // After 25s without fresh samples -> expires back to HeuristicClobLatencyModel
        assertThat(liveModel.hasLiveReplayAt(t0 + 25_000L)).isFalse();
    }
}
