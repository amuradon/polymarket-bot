package cz.polymarket.bot.domain;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

class PolymarketFeeScheduleTest {

    @Test
    void switchesDefaultTakerFeeRateAt1795191300EpochBoundary() {
        assertThat(PolymarketFeeSchedule.resolveDefaultTakerFeeRate(1_795_190_400L))
                .isEqualTo(PolymarketFeeSchedule.LEGACY_TAKER_FEE_RATE);
        assertThat(PolymarketFeeSchedule.resolveDefaultTakerFeeRate(1_795_191_299L))
                .isEqualTo(0.07);
        assertThat(PolymarketFeeSchedule.resolveDefaultTakerFeeRate(1_795_191_300L))
                .isEqualTo(PolymarketFeeSchedule.CURRENT_TAKER_FEE_RATE);
        assertThat(PolymarketFeeSchedule.resolveDefaultTakerFeeRate(1_795_780_800L))
                .isEqualTo(0.05);
        assertThat(PolymarketFeeSchedule.resolveDefaultTakerFeeRate(0L))
                .isEqualTo(0.05);
    }

    @Test
    void computesParabolicUsdFeeMatchingOnChainSwitchAndZeroMakerFee() {
        // Post-switch on-chain reference TX 0xc0babddf...: 163 sh @ ~$0.7663 -> ~$1.459450 (implied_rate = 0.05)
        double postSwitchFee = PolymarketFeeSchedule.computeFeeUsd(163.0, 0.7663, PolymarketFeeSchedule.CURRENT_TAKER_FEE_RATE);
        assertThat(postSwitchFee).isCloseTo(1.459450, within(1e-4));

        // Legacy 0.07 rate at the same fill would have charged ~$2.043352
        double legacyFee = PolymarketFeeSchedule.computeFeeUsd(163.0, 0.7663, PolymarketFeeSchedule.LEGACY_TAKER_FEE_RATE);
        assertThat(legacyFee).isCloseTo(2.043352, within(1e-5));

        // Default maker fee rate is strictly $0.00
        assertThat(PolymarketFeeSchedule.computeFeeUsd(163.0, 0.7663, PolymarketFeeSchedule.DEFAULT_MAKER_FEE_RATE))
                .isZero();

        // Negative maker fee rate models rebates accurately
        assertThat(PolymarketFeeSchedule.computeFeeUsd(20.0, 0.48, -0.02))
                .isCloseTo(-0.09984, within(1e-9));
    }

    @Test
    void guardsBoundaryAndInvalidFeeInputs() {
        assertThat(PolymarketFeeSchedule.computeFeeUsd(0.0, 0.50, 0.05)).isZero();
        assertThat(PolymarketFeeSchedule.computeFeeUsd(-5.0, 0.50, 0.05)).isZero();
        assertThat(PolymarketFeeSchedule.computeFeeUsd(10.0, 0.0, 0.05)).isZero();
        assertThat(PolymarketFeeSchedule.computeFeeUsd(10.0, 1.0, 0.05)).isZero();
        assertThat(PolymarketFeeSchedule.computeFeeUsd(10.0, Double.NaN, 0.05)).isZero();
        assertThat(PolymarketFeeSchedule.computeFeePerShareUsd(0.50, 0.05)).isCloseTo(0.0125, within(1e-12));
    }

    @Test
    void computesMilliCentRoundedAndCeilingFeesZeroAllocation() {
        // At 0.05 (500 bps): 500 mc -> 0.05 * 0.5 * 0.5 * 1000 = 12.5 mc -> round=13, ceil=13
        assertThat(PolymarketFeeSchedule.computeFeeMcRound(500, 500)).isEqualTo(13);
        assertThat(PolymarketFeeSchedule.computeFeeMcCeil(500, 0.05)).isEqualTo(13);

        // At 0.05 (500 bps): 900 mc -> 0.05 * 0.9 * 0.1 * 1000 = 4.5 mc -> round=5, ceil=5
        assertThat(PolymarketFeeSchedule.computeFeeMcRound(900, 500)).isEqualTo(5);
        assertThat(PolymarketFeeSchedule.computeFeeMcCeil(900, 0.05)).isEqualTo(5);

        // At legacy 0.07 (700 bps): 500 mc -> 17.5 -> 18; 900 mc -> 6.3 -> round=6, ceil=7
        assertThat(PolymarketFeeSchedule.computeFeeMcRound(500, 700)).isEqualTo(18);
        assertThat(PolymarketFeeSchedule.computeFeeMcRound(900, 700)).isEqualTo(6);
        assertThat(PolymarketFeeSchedule.computeFeeMcCeil(500, 0.07)).isEqualTo(18);
        assertThat(PolymarketFeeSchedule.computeFeeMcCeil(900, 0.07)).isEqualTo(7);

        // Boundaries
        assertThat(PolymarketFeeSchedule.computeFeeMcRound(0, 500)).isZero();
        assertThat(PolymarketFeeSchedule.computeFeeMcRound(1_000, 500)).isZero();
        assertThat(PolymarketFeeSchedule.computeFeeMcRound(500, 0)).isZero();
        assertThat(PolymarketFeeSchedule.computeFeeMcCeil(0, 0.05)).isZero();
        assertThat(PolymarketFeeSchedule.computeFeeMcCeil(1_000, 0.05)).isZero();
        assertThat(PolymarketFeeSchedule.computeFeeMcCeil(500, 0.0)).isZero();
    }

    @Test
    void validatesMakerFeeRateBoundsAndResolvesExplicitTakerFeeOverrides() {
        assertThat(PolymarketFeeSchedule.validateMakerFeeRate(-0.10)).isEqualTo(-0.10);
        assertThat(PolymarketFeeSchedule.validateMakerFeeRate(-0.005)).isEqualTo(-0.005);
        assertThat(PolymarketFeeSchedule.validateMakerFeeRate(0.0)).isZero();
        assertThat(PolymarketFeeSchedule.validateMakerFeeRate(0.10)).isEqualTo(0.10);

        assertThatThrownBy(() -> PolymarketFeeSchedule.validateMakerFeeRate(-0.11))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> PolymarketFeeSchedule.validateMakerFeeRate(0.11))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> PolymarketFeeSchedule.validateMakerFeeRate(Double.NaN))
                .isInstanceOf(IllegalArgumentException.class);

        assertThat(PolymarketFeeSchedule.resolveExplicitTakerFeeRate(null)).isNull();
        assertThat(PolymarketFeeSchedule.resolveExplicitTakerFeeRate(Map.of())).isNull();
        assertThat(PolymarketFeeSchedule.resolveExplicitTakerFeeRate(Map.of("takerFeeRate", 0.04)))
                .isCloseTo(0.04, within(1e-12));
        assertThat(PolymarketFeeSchedule.resolveExplicitTakerFeeRate(Map.of("takerFeeRateBps", "600")))
                .isCloseTo(0.06, within(1e-12));
        assertThat(PolymarketFeeSchedule.resolveExplicitTakerFeeRate(Map.of("takerFeeRate", -0.01)))
                .isNull();
    }
}
