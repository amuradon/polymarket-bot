package cz.polymarket.bot.engine;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Deterministic tests for {@link ReplayClobLatencyModel} verifying strict causality (zero lookahead),
 * {@code LIVE_ORDER} precedence over {@code PROBE} within 5s, network RTT subtraction, and seamless
 * fallback to {@link HeuristicClobLatencyModel} when data is absent or stale.
 */
class ReplayClobLatencyModelTest {

    @Test
    void shouldReplayCausallyPreferFreshLiveOrderAndFallbackWhenStaleOrEmpty() {
        ClobLatencyModelConfig cfg = ClobLatencyModelConfig.ofPreset(
                ClobLatencyMode.REPLAY_WITH_HEURISTIC_FALLBACK, HeuristicLatencyPreset.EMPIRICAL, 7L);
        HeuristicClobLatencyModel fallback = new HeuristicClobLatencyModel(cfg);
        ReplayClobLatencyModel replay = new ReplayClobLatencyModel(fallback, 15L);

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

        // Before t0 -> zero lookahead, hasLiveReplayAt is false
        assertThat(replay.hasLiveReplayAt(t0 - 1L)).isFalse();

        // At t0 -> only PROBE MAKER_PLACE (430ms total - 30ms network = 400ms CLOB processing) is visible
        assertThat(replay.hasLiveReplayAt(t0)).isTrue();
        assertThat(replay.sampleMakerPlaceClobMs(t0, 50_000L)).isEqualTo(400L);
        assertThat(replay.sampleUserWsExtraLagMs(t0, 50_000L, 0L)).isEqualTo(100L);

        // At t0 + 1500ms -> LIVE_ORDER MAKER_PLACE (1530 - 30 = 1500ms) overrides PROBE
        assertThat(replay.sampleMakerPlaceClobMs(t0 + 1_500L, 50_000L)).isEqualTo(1_500L);
        assertThat(replay.sampleUserWsExtraLagMs(t0 + 1_500L, 50_000L, 0L)).isEqualTo(420L);

        // At t0 + 2500ms -> LIVE_ORDER MAKER_CANCEL (5030 - 30 = 5000ms) is visible, TAKER at t0 + 3000 is NOT yet visible
        assertThat(replay.sampleMakerCancelClobMs(t0 + 2_500L, 50_000L)).isEqualTo(5_000L);

        // At t0 + 3500ms -> PROBE TAKER_ORDER (2230 - 30 = 2200ms) is visible
        assertThat(replay.sampleTakerClobMs(t0 + 3_500L, 50_000L, 190L)).isEqualTo(2_200L);

        // After LIVE_ORDER expires (> 5s) but PROBE is still fresh (<= 20s) -> falls back to PROBE (400ms)
        assertThat(replay.sampleMakerPlaceClobMs(t0 + 7_000L, 50_000L)).isEqualTo(400L);

        // After PROBE expires (> 20s) -> hasLiveReplayAt is false, falls back to HeuristicClobLatencyModel
        assertThat(replay.hasLiveReplayAt(t0 + 30_000L)).isFalse();
        long fallbackVal = replay.sampleMakerPlaceClobMs(t0 + 30_000L, 50_000L);
        assertThat(fallbackVal).isBetween(0L, cfg.maxCongestedMakerMs());
    }

    @Test
    void shouldEvaluateCausalHttp500TimeoutsFromRecordedTimeoutAndSlowSamples() {
        ClobLatencyModelConfig cfg = ClobLatencyModelConfig.ofPreset(
                ClobLatencyMode.REPLAY_WITH_HEURISTIC_FALLBACK, HeuristicLatencyPreset.EMPIRICAL, 19L);
        ReplayClobLatencyModel replay = new ReplayClobLatencyModel(new HeuristicClobLatencyModel(cfg), 15L);

        long t0 = 1_796_601_540_000L;
        replay.loadDaySamples(
                new long[]{t0, t0 + 10_000L, t0 + 30_000L},
                new byte[]{
                        ReplayClobLatencyModel.CAT_MAKER_PLACE,
                        ReplayClobLatencyModel.CAT_MAKER_PLACE,
                        ReplayClobLatencyModel.CAT_MAKER_PLACE
                },
                new byte[]{
                        ReplayClobLatencyModel.SRC_LIVE_ORDER,
                        ReplayClobLatencyModel.SRC_LIVE_ORDER,
                        ReplayClobLatencyModel.SRC_PROBE
                },
                new int[]{350, 4_040, 4_036},
                new int[]{10, -1, -1},
                new byte[]{
                        ReplayClobLatencyModel.OUTCOME_NORMAL,
                        ReplayClobLatencyModel.OUTCOME_TIMEOUT_500,
                        ReplayClobLatencyModel.OUTCOME_TIMEOUT_500
                }
        );

        // Normal <4000ms live sample -> strictly 0 timeouts
        for (int i = 0; i < 100; i++) {
            long ts = t0 + 100L + i * 10L;
            long srv = replay.sampleMakerPlaceClobMs(ts, 50_000L);
            assertThat(replay.evaluateOrderTimeoutServerMs(ts, srv, false)).isEqualTo(-1L);
        }

        // Fresh LIVE_ORDER TIMEOUT_500 -> ~43% deterministic timeout rate, clamped near 4_010 ms server time
        int liveTimeouts = 0;
        for (int i = 0; i < 400; i++) {
            long ts = t0 + 10_100L + (i % 4_000);
            long srv = replay.sampleMakerPlaceClobMs(ts, 50_000L);
            long toMs = replay.evaluateOrderTimeoutServerMs(ts, srv, false);
            if (toMs >= 0L) {
                assertThat(toMs).isEqualTo(4_010L);
                liveTimeouts++;
            }
        }
        assertThat(liveTimeouts).isBetween(120, 220);

        // Fresh PROBE TIMEOUT_500 -> ~15% deterministic timeout rate
        int probeTimeouts = 0;
        for (int i = 0; i < 400; i++) {
            long ts = t0 + 30_100L + (i % 15_000);
            long srv = replay.sampleMakerPlaceClobMs(ts, 50_000L);
            long toMs = replay.evaluateOrderTimeoutServerMs(ts, srv, false);
            if (toMs >= 0L) {
                assertThat(toMs).isEqualTo(4_006L);
                probeTimeouts++;
            }
        }
        assertThat(probeTimeouts).isBetween(30, 100);
    }

    @Test
    void shouldSupportRealTimeObservedSamplesWithoutPreloadedArraysAndIgnoreRegressiveTimestamps() {
        ClobLatencyModelConfig cfg = ClobLatencyModelConfig.ofPreset(
                ClobLatencyMode.REPLAY_WITH_HEURISTIC_FALLBACK, HeuristicLatencyPreset.EMPIRICAL, 13L);
        ReplayClobLatencyModel liveModel = new ReplayClobLatencyModel(new HeuristicClobLatencyModel(cfg), 15L);

        long t0 = 1_796_700_000_000L;
        assertThat(liveModel.hasLiveReplayAt(t0)).isFalse();

        // Live PROBE MAKER_PLACE (530ms total - 30ms network = 500ms server)
        liveModel.recordObservedSample(
                t0,
                ReplayClobLatencyModel.CAT_MAKER_PLACE,
                ReplayClobLatencyModel.SRC_PROBE,
                530,
                -1,
                ReplayClobLatencyModel.OUTCOME_NORMAL);
        assertThat(liveModel.hasLiveReplayAt(t0 + 100L)).isTrue();
        assertThat(liveModel.sampleMakerPlaceClobMs(t0 + 100L, 60_000L)).isEqualTo(500L);

        // Separate trailing /ws/user extra lag update (rtt = -1, wsLag = 340ms)
        liveModel.recordObservedSample(
                t0 + 50L,
                ReplayClobLatencyModel.CAT_MAKER_PLACE,
                ReplayClobLatencyModel.SRC_PROBE,
                -1,
                340,
                ReplayClobLatencyModel.OUTCOME_NORMAL);
        assertThat(liveModel.sampleUserWsExtraLagMs(t0 + 100L, 60_000L, 0L)).isEqualTo(340L);
        assertThat(liveModel.sampleMakerPlaceClobMs(t0 + 100L, 60_000L)).isEqualTo(500L);

        // Out-of-order older timestamp must NOT overwrite newer slot value
        liveModel.recordObservedSample(
                t0 - 500L,
                ReplayClobLatencyModel.CAT_MAKER_PLACE,
                ReplayClobLatencyModel.SRC_PROBE,
                9_999,
                9_999,
                ReplayClobLatencyModel.OUTCOME_TIMEOUT_500);
        assertThat(liveModel.sampleMakerPlaceClobMs(t0 + 100L, 60_000L)).isEqualTo(500L);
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
        assertThat(liveModel.sampleMakerPlaceClobMs(t0 + 2_000L, 60_000L)).isEqualTo(1_800L);
        assertThat(liveModel.sampleTakerClobMs(t0 + 2_000L, 60_000L, 190L)).isEqualTo(900L);

        // After 25s without fresh samples -> expires back to HeuristicClobLatencyModel
        assertThat(liveModel.hasLiveReplayAt(t0 + 25_000L)).isFalse();
    }
}
