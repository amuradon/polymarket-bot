package cz.polymarket.bot.engine;

import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Deterministic tests for {@link HeuristicClobLatencyModel} verifying reproducibility by seed,
 * monotonic pessimism ordering across {@link HeuristicLatencyPreset} profiles, and bounded outputs.
 */
class HeuristicClobLatencyModelTest {

    @Test
    void shouldBeStrictlyDeterministicForIdenticalSeedAndScaleMonotonicallyAcrossPresets() {
        ClobLatencyModelConfig empCfg = ClobLatencyModelConfig.ofPreset(
                ClobLatencyMode.HEURISTIC_ONLY, HeuristicLatencyPreset.EMPIRICAL, 12345L);
        ClobLatencyModelConfig pesCfg = ClobLatencyModelConfig.ofPreset(
                ClobLatencyMode.HEURISTIC_ONLY, HeuristicLatencyPreset.PESSIMISTIC, 12345L);
        ClobLatencyModelConfig sevCfg = ClobLatencyModelConfig.ofPreset(
                ClobLatencyMode.HEURISTIC_ONLY, HeuristicLatencyPreset.SEVERE, 12345L);

        HeuristicClobLatencyModel empA = new HeuristicClobLatencyModel(empCfg);
        HeuristicClobLatencyModel empB = new HeuristicClobLatencyModel(empCfg);
        HeuristicClobLatencyModel pes = new HeuristicClobLatencyModel(pesCfg);
        HeuristicClobLatencyModel sev = new HeuristicClobLatencyModel(sevCfg);

        int n = 2_000;
        long[] empSamples = new long[n];
        long[] pesSamples = new long[n];
        long[] sevSamples = new long[n];
        long[] empWs = new long[n];
        long[] sevWs = new long[n];

        long baseTs = 1_796_515_200_000L;
        for (int i = 0; i < n; i++) {
            long ts = baseTs + i * 2_500L;
            long tau = 45_000L;
            long a = empA.sampleMakerPlaceClobMs(ts, tau);
            long b = empB.sampleMakerPlaceClobMs(ts, tau);
            assertThat(a).isEqualTo(b);
            assertThat(a).isBetween(0L, empCfg.maxCongestedMakerMs());

            empSamples[i] = a;
            pesSamples[i] = pes.sampleMakerPlaceClobMs(ts, tau);
            sevSamples[i] = sev.sampleMakerPlaceClobMs(ts, tau);
            empWs[i] = empA.sampleUserWsExtraLagMs(ts, tau, 0L);
            assertThat(empWs[i]).isEqualTo(empB.sampleUserWsExtraLagMs(ts, tau, 0L));
            sevWs[i] = sev.sampleUserWsExtraLagMs(ts, tau, 0L);
        }

        Arrays.sort(empSamples);
        Arrays.sort(pesSamples);
        Arrays.sort(sevSamples);
        Arrays.sort(empWs);
        Arrays.sort(sevWs);

        long empP50 = empSamples[n / 2];
        long pesP50 = pesSamples[n / 2];
        long sevP50 = sevSamples[n / 2];
        long empP95 = empSamples[(int) (n * 0.95)];
        long pesP95 = pesSamples[(int) (n * 0.95)];
        long sevP95 = sevSamples[(int) (n * 0.95)];

        assertThat(empP50).isLessThan(pesP50);
        assertThat(pesP50).isLessThan(sevP50);
        assertThat(empP95).isLessThan(pesP95);
        assertThat(pesP95).isLessThan(sevP95);
        assertThat(empWs[(int) (n * 0.90)]).isLessThan(sevWs[(int) (n * 0.90)]);
    }

    @Test
    void shouldProduceDeterministicHttp500OrderTimeoutsAbove4000msAndZeroBelowThreshold() {
        ClobLatencyModelConfig empCfg = ClobLatencyModelConfig.ofPreset(
                ClobLatencyMode.HEURISTIC_ONLY, HeuristicLatencyPreset.EMPIRICAL, 12345L);
        ClobLatencyModelConfig pesCfg = ClobLatencyModelConfig.ofPreset(
                ClobLatencyMode.HEURISTIC_ONLY, HeuristicLatencyPreset.PESSIMISTIC, 12345L);
        ClobLatencyModelConfig sevCfg = ClobLatencyModelConfig.ofPreset(
                ClobLatencyMode.HEURISTIC_ONLY, HeuristicLatencyPreset.SEVERE, 12345L);

        HeuristicClobLatencyModel empA = new HeuristicClobLatencyModel(empCfg);
        HeuristicClobLatencyModel empB = new HeuristicClobLatencyModel(empCfg);
        HeuristicClobLatencyModel pes = new HeuristicClobLatencyModel(pesCfg);
        HeuristicClobLatencyModel sev = new HeuristicClobLatencyModel(sevCfg);

        long baseTs = 1_796_515_200_000L;
        // Strictly 0% timeout below 4_000 ms
        for (int i = 0; i < 200; i++) {
            long ts = baseTs + i * 100L;
            assertThat(empA.evaluateOrderTimeoutServerMs(ts, 3_999L, false)).isEqualTo(-1L);
            assertThat(empA.evaluateOrderTimeoutServerMs(ts, 3_999L, true)).isEqualTo(-1L);
            assertThat(empB.evaluateOrderTimeoutServerMs(ts, 3_999L, false)).isEqualTo(-1L);
            assertThat(empB.evaluateOrderTimeoutServerMs(ts, 3_999L, true)).isEqualTo(-1L);
        }

        int n = 5_000;
        int empTimeouts = 0;
        int pesTimeouts = 0;
        int sevTimeouts = 0;
        for (int i = 0; i < n; i++) {
            long ts = baseTs + i * 2_500L;
            long tau = 90_000L;
            long empMsA = empA.sampleMakerPlaceClobMs(ts, tau);
            long empMsB = empB.sampleMakerPlaceClobMs(ts, tau);
            long empToA = empA.evaluateOrderTimeoutServerMs(ts, empMsA, false);
            long empToB = empB.evaluateOrderTimeoutServerMs(ts, empMsB, false);
            assertThat(empToA).isEqualTo(empToB);
            if (empToA >= 0L) {
                assertThat(empToA).isBetween(
                        ClobLatencyModel.SERVER_ORDER_TIMEOUT_MS + ClobLatencyModel.MIN_TIMEOUT_SERVER_OVERHEAD_MS,
                        ClobLatencyModel.SERVER_ORDER_TIMEOUT_MS + ClobLatencyModel.MAX_TIMEOUT_SERVER_OVERHEAD_MS);
                empTimeouts++;
            }
            long pesMs = pes.sampleMakerPlaceClobMs(ts, tau);
            if (pes.evaluateOrderTimeoutServerMs(ts, pesMs, false) >= 0L) {
                pesTimeouts++;
            }
            long sevMs = sev.sampleMakerPlaceClobMs(ts, tau);
            if (sev.evaluateOrderTimeoutServerMs(ts, sevMs, false) >= 0L) {
                sevTimeouts++;
            }
        }

        assertThat(empTimeouts).isGreaterThan(0);
        assertThat(empTimeouts).isLessThan(pesTimeouts);
        assertThat(pesTimeouts).isLessThan(sevTimeouts);
    }
}
