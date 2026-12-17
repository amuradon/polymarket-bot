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
        long[] empCancelSamples = new long[n];
        long[] pesSamples = new long[n];
        long[] sevSamples = new long[n];
        long[] empWs = new long[n];
        long[] sevWs = new long[n];

        long baseTs = 1_796_515_200_000L;
        long netRoundTrip = 2L * SimulatedClobExecutionEngine.DEFAULT_NETWORK_LATENCY_MS;
        assertThat(empA.sampleNetworkOneWayMs(baseTs)).isEqualTo(SimulatedClobExecutionEngine.DEFAULT_NETWORK_LATENCY_MS);

        for (int i = 0; i < n; i++) {
            long ts = baseTs + i * 2_500L;
            long tau = 45_000L;
            long a = empA.sampleMakerPlaceTotalRttMs(ts, tau);
            long b = empB.sampleMakerPlaceTotalRttMs(ts, tau);
            assertThat(a).isEqualTo(b);
            assertThat(a).isBetween(netRoundTrip, netRoundTrip + empCfg.maxCongestedMakerMs());

            empSamples[i] = a;
            empCancelSamples[i] = empA.sampleMakerCancelTotalRttMs(ts, tau);
            assertThat(empCancelSamples[i]).isEqualTo(empB.sampleMakerCancelTotalRttMs(ts, tau));
            pesSamples[i] = pes.sampleMakerPlaceTotalRttMs(ts, tau);
            sevSamples[i] = sev.sampleMakerPlaceTotalRttMs(ts, tau);
            empWs[i] = empA.sampleUserWsExtraLagMs(ts, tau, 0L);
            assertThat(empWs[i]).isEqualTo(empB.sampleUserWsExtraLagMs(ts, tau, 0L));
            sevWs[i] = sev.sampleUserWsExtraLagMs(ts, tau, 0L);
        }

        Arrays.sort(empSamples);
        Arrays.sort(empCancelSamples);
        Arrays.sort(pesSamples);
        Arrays.sort(sevSamples);
        Arrays.sort(empWs);
        Arrays.sort(sevWs);

        long empP50 = empSamples[n / 2];
        long empCancelP50 = empCancelSamples[n / 2];
        long empCancelP05 = empCancelSamples[(int) (n * 0.05)];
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
        // Post-NEX London cancel is faster than place (~0.66x server processing) and can drop below legacy 15ms floor
        assertThat(empCancelP50).isLessThan(empP50);
        assertThat(empCancelP05 - netRoundTrip).isLessThan(15L);
    }

    @Test
    void shouldProduceZeroHttp500TimeoutsOnPostNexEmpiricalAndPessimisticAndMonotonicTimeoutsOnSevereStorms() {
        ClobLatencyModelConfig empCfg = ClobLatencyModelConfig.ofPreset(
                ClobLatencyMode.HEURISTIC_ONLY, HeuristicLatencyPreset.EMPIRICAL, 12345L);
        ClobLatencyModelConfig pesCfg = ClobLatencyModelConfig.ofPreset(
                ClobLatencyMode.HEURISTIC_ONLY, HeuristicLatencyPreset.PESSIMISTIC, 12345L);
        ClobLatencyModelConfig sevCfg = ClobLatencyModelConfig.ofPreset(
                ClobLatencyMode.HEURISTIC_ONLY, HeuristicLatencyPreset.SEVERE, 12345L);
        ClobLatencyModelConfig extremeCfg = new ClobLatencyModelConfig(
                ClobLatencyMode.HEURISTIC_ONLY, HeuristicLatencyPreset.CUSTOM, 12345L,
                0.70, 0.80, 120L, 1_500L, 8_000L, 800L, 5_000L, 2.0);

        HeuristicClobLatencyModel emp = new HeuristicClobLatencyModel(empCfg);
        HeuristicClobLatencyModel pes = new HeuristicClobLatencyModel(pesCfg);
        HeuristicClobLatencyModel sevA = new HeuristicClobLatencyModel(sevCfg);
        HeuristicClobLatencyModel sevB = new HeuristicClobLatencyModel(sevCfg);
        HeuristicClobLatencyModel extreme = new HeuristicClobLatencyModel(extremeCfg);

        long baseTs = 1_796_515_200_000L;
        long netRoundTrip = 2L * SimulatedClobExecutionEngine.DEFAULT_NETWORK_LATENCY_MS;
        // Strictly 0% timeout below 4_000 ms
        for (int i = 0; i < 200; i++) {
            long ts = baseTs + i * 100L;
            assertThat(sevA.evaluateOrderTimeoutServerMs(ts, 3_999L, false)).isEqualTo(-1L);
            assertThat(sevA.evaluateOrderTimeoutServerMs(ts, 3_999L, true)).isEqualTo(-1L);
            assertThat(sevB.evaluateOrderTimeoutServerMs(ts, 3_999L, false)).isEqualTo(-1L);
            assertThat(sevB.evaluateOrderTimeoutServerMs(ts, 3_999L, true)).isEqualTo(-1L);
        }

        int n = 5_000;
        int empTimeouts = 0;
        int pesTimeouts = 0;
        int sevTimeouts = 0;
        int extremeTimeouts = 0;
        for (int i = 0; i < n; i++) {
            long ts = baseTs + i * 2_500L;
            long tau = 90_000L;
            long empSrv = Math.max(0L, emp.sampleMakerPlaceTotalRttMs(ts, tau) - netRoundTrip);
            if (emp.evaluateOrderTimeoutServerMs(ts, empSrv, false) >= 0L) {
                empTimeouts++;
            }
            long pesSrv = Math.max(0L, pes.sampleMakerPlaceTotalRttMs(ts, tau) - netRoundTrip);
            if (pes.evaluateOrderTimeoutServerMs(ts, pesSrv, false) >= 0L) {
                pesTimeouts++;
            }
            long sevSrvA = Math.max(0L, sevA.sampleMakerPlaceTotalRttMs(ts, tau) - netRoundTrip);
            long sevSrvB = Math.max(0L, sevB.sampleMakerPlaceTotalRttMs(ts, tau) - netRoundTrip);
            long sevToA = sevA.evaluateOrderTimeoutServerMs(ts, sevSrvA, false);
            long sevToB = sevB.evaluateOrderTimeoutServerMs(ts, sevSrvB, false);
            assertThat(sevToA).isEqualTo(sevToB);
            if (sevToA >= 0L) {
                assertThat(sevToA).isBetween(
                        ClobLatencyModel.SERVER_ORDER_TIMEOUT_MS + ClobLatencyModel.MIN_TIMEOUT_SERVER_OVERHEAD_MS,
                        ClobLatencyModel.SERVER_ORDER_TIMEOUT_MS + ClobLatencyModel.MAX_TIMEOUT_SERVER_OVERHEAD_MS);
                sevTimeouts++;
            }
            long extSrv = Math.max(0L, extreme.sampleMakerPlaceTotalRttMs(ts, tau) - netRoundTrip);
            if (extreme.evaluateOrderTimeoutServerMs(ts, extSrv, false) >= 0L) {
                extremeTimeouts++;
            }
        }

        assertThat(empTimeouts).isZero();
        assertThat(pesTimeouts).isZero();
        assertThat(sevTimeouts).isGreaterThan(0);
        assertThat(sevTimeouts).isLessThan(extremeTimeouts);
    }
}
