package cz.polymarket.bot.domain;

import org.junit.jupiter.api.Test;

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
    void validatesMakerFeeRateBounds() {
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
    }
}
