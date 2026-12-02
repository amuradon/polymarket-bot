package cz.polymarket.bot.indicators;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

/**
 * Deterministic synthetic unit tests for {@link SpotFlowToxicityIndicator} and {@link SpotFlowToxicityIndicatorConfig}.
 */
class SpotFlowToxicityIndicatorTest {

    @Test
    @DisplayName("Should subtract slow structural Binance-vs-DirectUSD basis while capturing sudden Binance lead-lag breakouts")
    void shouldDebiasStructuralBasisAndCaptureSuddenBinanceBreakout() {
        SpotFlowToxicityIndicator indicator = new SpotFlowToxicityIndicator(SpotFlowToxicityIndicatorConfig.defaults());
        AtomicInteger callbackCount = new AtomicInteger(0);
        AtomicReference<Double> capturedLead = new AtomicReference<>(0.0);

        indicator.addListener((ts, sym, leadUsd, ofi5s, toxicSurge) -> {
            callbackCount.incrementAndGet();
            capturedLead.set(leadUsd);
        });

        long t0 = 1_700_000_000_000L;
        // Feed a steady +$12.00 structural Binance premium over Direct-USD ($60,012 vs $60,000) for 180 seconds
        for (int sec = 0; sec <= 180; sec++) {
            long ts = t0 + sec * 1_000L;
            indicator.ingestCoinbaseUsdTrade(ts, 60_000.0, 0.25, true);
            indicator.ingestKrakenUsdTrade(ts + 10L, 60_000.0, 0.15, false);
            indicator.ingestBinanceUsdtTrade(ts + 20L, 60_012.0, 0.40, true);
            indicator.notifyListeners(ts + 20L, "btcusd");
        }

        // After 3x the 60s basis EMA time constant, the static +$12 offset is absorbed near zero:
        assertThat(callbackCount.get()).isEqualTo(181);
        assertThat(indicator.getLastCrossVenueLeadUsd()).isCloseTo(0.0, within(0.80));
        assertThat(capturedLead.get()).isCloseTo(indicator.getLastCrossVenueLeadUsd(), within(1e-9));

        // Sudden -$28.00 Binance dump ($60,012 -> $59,984) while Coinbase/Kraken have not ticked yet:
        long dumpTs = t0 + 180_100L;
        indicator.ingestBinanceUsdtTrade(dumpTs, 59_984.0, 2.50, false);
        indicator.notifyListeners(dumpTs, "btcusd");

        assertThat(indicator.getLastCrossVenueLeadUsd()).isBetween(-29.0, -25.0);

        // If Direct-USD venues go silent beyond maxVenueSilenceMs (5,000 ms), crossVenueLeadUsd zeroes safely:
        long staleTs = dumpTs + 6_000L;
        indicator.ingestBinanceUsdtTrade(staleTs, 59_980.0, 0.50, false);
        assertThat(indicator.getLastCrossVenueLeadUsd()).isEqualTo(0.0);
    }

    @Test
    @DisplayName("Should distinguish quiet flow, balanced two-way volume spikes, and one-sided liquidation cascades")
    void shouldDistinguishQuietBalancedAndOneSidedToxicSurges() {
        SpotFlowToxicityIndicator indicator = new SpotFlowToxicityIndicator(SpotFlowToxicityIndicatorConfig.defaults());
        long t0 = 1_700_000_500_000L;

        // 1. Quiet market ($12k/s < $25k/s baseline floor): excessSurge == 0 -> signedToxicSurge == 0
        for (int i = 0; i < 10; i++) {
            long ts = t0 + i * 500L;
            indicator.ingestCoinbaseUsdTrade(ts, 60_000.0, 0.10, false);
        }
        assertThat(indicator.getLastSignedToxicSurge()).isEqualTo(0.0);
        assertThat(indicator.getLastSignedOfi5s()).isLessThan(-0.50);

        // 2. Balanced two-way high-volume chop ($240k/s split 50/50 buy & sell): signedVpin1s ~ 0 -> signedToxicSurge ~ 0
        long tChop = t0 + 10_000L;
        for (int i = 0; i < 20; i++) {
            long ts = tChop + i * 50L;
            indicator.ingestCoinbaseUsdTrade(ts, 60_000.0, 0.10, true);
            indicator.ingestBinanceUsdtTrade(ts + 5L, 60_000.0, 0.10, false);
        }
        assertThat(Math.abs(indicator.getLastSignedToxicSurge())).isLessThan(0.15);

        // 3. Violent one-sided sell cascade ($360k in 500ms all aggressive sells): strongly negative signedToxicSurge & OFI5s
        long tCrash = tChop + 5_000L;
        for (int i = 0; i < 6; i++) {
            long ts = tCrash + i * 80L;
            indicator.ingestBinanceUsdtTrade(ts, 59_960.0, 1.00, false);
        }
        assertThat(indicator.getLastSignedToxicSurge()).isLessThan(-2.50);
        assertThat(indicator.getLastSignedOfi5s()).isLessThan(-0.55);

        // 4. Reset clears all state cleanly
        indicator.reset();
        assertThat(indicator.getLastCrossVenueLeadUsd()).isEqualTo(0.0);
        assertThat(indicator.getLastSignedOfi5s()).isEqualTo(0.0);
        assertThat(indicator.getLastSignedToxicSurge()).isEqualTo(0.0);
        assertThat(indicator.getLastAssetTimestampMs()).isEqualTo(-1L);
    }

    @Test
    @DisplayName("Should fail fast on invalid SpotFlowToxicityIndicatorConfig arguments")
    void shouldValidateConfigArguments() {
        assertThatThrownBy(() -> SpotFlowToxicityIndicatorConfig.unwrap(null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SpotFlowToxicityIndicatorConfig(
                0.0, 0.30, 5_000.0, 50.0, 60_000.0, 5_000.0, 25_000.0, 1_000.0, 60_000.0, 8_000.0, 25_000.0, 5_000L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SpotFlowToxicityIndicatorConfig(
                0.70, 0.30, 5_000.0, 50.0, 60_000.0, 5_000.0, 25_000.0, 5_000.0, 5_000.0, 8_000.0, 25_000.0, 5_000L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SpotFlowToxicityIndicatorConfig(
                0.70, 0.30, 5_000.0, 50.0, 60_000.0, 5_000.0, 25_000.0, 1_000.0, 60_000.0, 8_000.0, 25_000.0, 0L))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
