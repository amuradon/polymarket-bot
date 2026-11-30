package cz.polymarket.bot.indicators;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

/**
 * Deterministic unit tests for {@link SpotVolatilityIndicator} ({@code Indicator-over-Indicator}
 * wired over {@link FastSpotMicroIndicator}).
 */
class SpotVolatilityIndicatorTest {

    @Test
    void shouldAttachAndDetachFromUpstreamFastSpotMicroIndicatorOnDemand() {
        FastSpotMicroIndicator micro = new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults());
        SpotVolatilityIndicator vol = new SpotVolatilityIndicator(micro);

        assertThat(micro.hasListeners()).isFalse();
        assertThat(vol.hasListeners()).isFalse();

        AtomicInteger calls = new AtomicInteger();
        SpotVolatilityIndicatorListener listener = (ts, sym, sig1s, range, whipsaw) -> calls.incrementAndGet();

        vol.addListener(listener);
        assertThat(vol.hasListeners()).isTrue();
        assertThat(micro.hasListeners()).isTrue();

        micro.onCoinbaseUsdTrade(1_000_000L, 90_000.0, 0.5, true);
        micro.notifyListeners(1_000_000L, "btcusd");
        assertThat(calls.get()).isEqualTo(1);

        vol.removeListener(listener);
        assertThat(vol.hasListeners()).isFalse();
        assertThat(micro.hasListeners()).isFalse();

        micro.onCoinbaseUsdTrade(1_002_500L, 90_050.0, 0.5, true);
        micro.notifyListeners(1_002_500L, "btcusd");
        assertThat(calls.get()).isEqualTo(1);
    }

    @Test
    void shouldPreserveRollingVolatilityAndWhipsawAcrossCandleBoundaryAndExpireOldBuckets() {
        FastSpotMicroIndicator micro = new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults());
        SpotVolatilityIndicator vol = new SpotVolatilityIndicator(micro);

        record Sample(long ts, double sig1s, double range, double whipsaw) {}
        AtomicReference<Sample> last = new AtomicReference<>();
        vol.addListener((ts, sym, sig1s, range, whipsaw) -> last.set(new Sample(ts, sig1s, range, whipsaw)));

        long candleEndMs = 1_792_267_200_000L; // exact 15m boundary
        // V-shaped whipsaw in final 40s of previous candle: 90,000 -> 90,450 -> 90,020
        feedDirect(micro, candleEndMs - 40_000L, 90_000.0);
        feedDirect(micro, candleEndMs - 20_000L, 90_450.0);
        feedDirect(micro, candleEndMs - 2_000L, 90_020.0);

        Sample beforeRollover = last.get();
        assertThat(beforeRollover).isNotNull();
        assertThat(beforeRollover.range()).isGreaterThan(400.0);
        assertThat(beforeRollover.whipsaw()).isGreaterThan(380.0);
        assertThat(beforeRollover.sig1s()).isGreaterThan(15.0);

        // Immediately after 15m rollover (+5s into new candle), range and whipsaw MUST still be active!
        feedDirect(micro, candleEndMs + 5_000L, 90_025.0);
        Sample afterRollover = last.get();
        assertThat(afterRollover.range()).isCloseTo(beforeRollover.range(), within(5.0));
        assertThat(afterRollover.whipsaw()).isGreaterThan(370.0);
        assertThat(afterRollover.sig1s()).isGreaterThan(14.0);

        // After > 210s of completely flat 90,025 spot, the old 180s rolling buckets expire cleanly
        for (long t = candleEndMs + 30_000L; t <= candleEndMs + 240_000L; t += 15_000L) {
            feedDirect(micro, t, 90_025.0);
        }
        Sample afterExpiry = last.get();
        assertThat(afterExpiry.range()).isLessThan(1.0);
        assertThat(afterExpiry.whipsaw()).isLessThan(1.0);

        // After prolonged calm spot, sigma1s decays down toward the 0.28 bps floor (~$2.52 on $90k, well below old 0.80 bps = $7.20!)
        for (long t = candleEndMs + 250_000L; t <= candleEndMs + 1_200_000L; t += 10_000L) {
            feedDirect(micro, t, 90_025.0);
        }
        Sample calmSteadyState = last.get();
        assertThat(calmSteadyState.sig1s()).isBetween(2.40, 3.20);
    }

    @Test
    void shouldValidateConfigurationParametersFailFast() {
        assertThatThrownBy(() -> new SpotVolatilityIndicator(null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SpotVolatilityIndicatorConfig(
                100L, 30.0, 240.0, 0.0045, 0.55, 30_000L, 6, 0.80, 0.45, 0.28))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SpotVolatilityIndicatorConfig(
                2_000L, 30.0, 10.0, 0.0045, 0.55, 30_000L, 6, 0.80, 0.45, 0.28))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SpotVolatilityIndicatorConfig(
                2_000L, 30.0, 240.0, 0.0045, 0.55, 30_000L, 1, 0.80, 0.45, 0.28))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static void feedDirect(FastSpotMicroIndicator micro, long tsMs, double usdPx) {
        micro.onCoinbaseUsdTrade(tsMs, usdPx, 1.0, true);
        micro.onKrakenUsdTrade(tsMs, usdPx, 1.0, true);
        micro.notifyListeners(tsMs, "btcusd");
    }
}
