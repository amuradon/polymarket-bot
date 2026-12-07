package cz.polymarket.bot.engine;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Deterministic unit tests for {@link ClobCongestionTracker} covering single-spike RTT/WS tripping,
 * sustained EMA tripping, cooldown enforcement, hysteresis recovery, silent safety auto-release,
 * and disabled mode.
 */
class ClobCongestionTrackerTest {

    @Test
    void shouldTripOnSingleRttSpikeRespectCooldownAndRecoverWithHysteresis() {
        ClobCongestionTracker tracker = new ClobCongestionTracker();
        long t0 = 1_796_600_000_000L;

        // Calm baseline -> not tripped
        tracker.recordSample(t0, 95L, 5L, true);
        assertThat(tracker.evaluateAndUpdate(t0, 650L, 600L, 300L, 15_000L)).isFalse();
        assertThat(tracker.getTripCount()).isZero();

        // Single severe spike -> immediate trip
        long t1 = t0 + 5_000L;
        tracker.recordSample(t1, 1_450L, 40L, false);
        assertThat(tracker.evaluateAndUpdate(t1, 650L, 600L, 300L, 15_000L)).isTrue();
        assertThat(tracker.isTripped()).isTrue();
        assertThat(tracker.getTripCount()).isEqualTo(1L);

        // Healthy sample arrives during cooldown -> must stay tripped until cooldown expires
        long t2 = t1 + 5_000L;
        tracker.recordSample(t2, 90L, 5L, true);
        assertThat(tracker.evaluateAndUpdate(t2, 650L, 600L, 300L, 15_000L)).isTrue();

        // Cooldown expires + healthy sample keeps EMA <= 300 -> recovers cleanly
        long t3 = t1 + 15_500L;
        tracker.recordSample(t3, 85L, 2L, true);
        assertThat(tracker.evaluateAndUpdate(t3, 650L, 600L, 300L, 15_000L)).isFalse();
        assertThat(tracker.isTripped()).isFalse();
        assertThat(tracker.getTripCount()).isEqualTo(1L);
    }

    @Test
    void shouldTripOnUserWsExtraLagSpikeEvenWhenHttpRttIsCalm() {
        ClobCongestionTracker tracker = new ClobCongestionTracker();
        long t0 = 1_796_600_000_000L;

        tracker.recordSample(t0, 120L, 850L, false);
        assertThat(tracker.evaluateAndUpdate(t0, 650L, 600L, 300L, 15_000L)).isTrue();
        assertThat(tracker.getLastObservedWsLagMs()).isEqualTo(850L);
        assertThat(tracker.getTripCount()).isEqualTo(1L);
    }

    @Test
    void shouldTripOnSustainedElevatedEmaBelowSingleSpikeThreshold() {
        ClobCongestionTracker tracker = new ClobCongestionTracker();
        long t0 = 1_796_600_000_000L;

        // Three consecutive 550ms samples (< 650ms single spike, but EMA >= 0.75 * 650 = 487.5ms)
        tracker.recordSample(t0, 550L, 10L, false);
        tracker.recordSample(t0 + 1_000L, 550L, 10L, false);
        tracker.recordSample(t0 + 2_000L, 550L, 10L, false);

        assertThat(tracker.getEmaRttMs()).isGreaterThanOrEqualTo(487.5);
        assertThat(tracker.evaluateAndUpdate(t0 + 2_000L, 650L, 600L, 300L, 15_000L)).isTrue();
    }

    @Test
    void shouldAutoReleaseSafelyAfterExtendedSilenceAndHonorDisabledThresholds() {
        ClobCongestionTracker tracker = new ClobCongestionTracker();
        long t0 = 1_796_600_000_000L;

        tracker.recordSample(t0, 2_000L, 0L, true);
        assertThat(tracker.evaluateAndUpdate(t0, 650L, 600L, 300L, 15_000L)).isTrue();

        // Still tripped at +20s with no new healthy sample
        assertThat(tracker.evaluateAndUpdate(t0 + 20_000L, 650L, 600L, 300L, 15_000L)).isTrue();

        // At +60s silent (EMA decayed below recover + > 2 * cooldownMs), safety auto-releases
        assertThat(tracker.evaluateAndUpdate(t0 + 60_000L, 650L, 600L, 300L, 15_000L)).isFalse();

        // Disabled thresholds (0, 0) never trip
        tracker.recordSample(t0 + 61_000L, 5_000L, 3_000L, true);
        assertThat(tracker.evaluateAndUpdate(t0 + 61_000L, 0L, 0L, 300L, 15_000L)).isFalse();
    }

    @Test
    void shouldNotDoubleCooldownOnIdleTicksOrCrossPoisonBetweenHttpAndWsChannels() {
        ClobCongestionTracker tracker = new ClobCongestionTracker();
        long t0 = 1_796_600_000_000L;

        // 1. Single /ws/user lag spike at t0 with calm HTTP RTT
        tracker.recordSample(t0, 100L, 900L, false);
        assertThat(tracker.evaluateAndUpdate(t0, 650L, 600L, 300L, 15_000L)).isTrue();

        // Simulate idle ticks & healthy HTTP-only probes (wsExtraLagMs = -1) during [t0..t0+14s]
        // These MUST NOT extend the WS spike cooldown past t0 + 15_000ms!
        for (long dt = 1_000L; dt <= 14_000L; dt += 1_000L) {
            if (dt % 5_000L == 0L) {
                tracker.recordSample(t0 + dt, 100L, -1L, true);
            }
            assertThat(tracker.evaluateAndUpdate(t0 + dt, 650L, 600L, 300L, 15_000L)).isTrue();
        }

        // At t0 + 15_100ms, a healthy HTTP probe arrives (still no new /ws/user frame) -> MUST recover cleanly!
        long tRecover = t0 + 15_100L;
        tracker.recordSample(tRecover, 100L, -1L, true);
        assertThat(tracker.evaluateAndUpdate(tRecover, 650L, 600L, 300L, 15_000L)).isFalse();
        assertThat(tracker.isTripped()).isFalse();

        // 2. Single HTTP RTT spike at t2, evaluated on idle ticks up to +14s, then healthy HTTP sample at +15.1s -> MUST recover at 1x cooldown!
        long t2 = tRecover + 5_000L;
        tracker.recordSample(t2, 900L, -1L, false);
        assertThat(tracker.evaluateAndUpdate(t2, 650L, 600L, 300L, 15_000L)).isTrue();
        for (long dt = 2_000L; dt <= 14_000L; dt += 2_000L) {
            assertThat(tracker.evaluateAndUpdate(t2 + dt, 650L, 600L, 300L, 15_000L)).isTrue();
        }
        // Calm WS-only sample at t2 + 14.5s must NOT re-trigger the older HTTP spike or stop EMA decay
        tracker.recordSample(t2 + 14_500L, -1L, 10L, false);
        tracker.recordSample(t2 + 15_100L, 100L, -1L, true);
        assertThat(tracker.evaluateAndUpdate(t2 + 15_100L, 650L, 600L, 300L, 15_000L)).isFalse();
    }
}
