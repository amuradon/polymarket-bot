package cz.polymarket.bot.domain;

import java.util.Map;

/**
 * Canonical zero-allocation fee schedule and calculation utility for Polymarket {@code 5m} and {@code 15m}
 * crypto binary option markets, shared across {@code LIVE}, {@code PAPER}, and {@code BACKTEST}.
 * <p>
 * Models the parabolic fee curve {@code fee = shares * feeRate * price * (1 - price)} and the
 * on-chain fee regime switch from {@code 0.07} ({@code 700 bps}) to {@code 0.05} ({@code 500 bps})
 * effective at {@code 2026-11-20 16:15:00 UTC} ({@code 1795191300}).
 */
public final class PolymarketFeeSchedule {

    /** Epoch second when Polymarket switched 5m/15m BTC fees from {@code 0.07} to {@code 0.05} (2026-11-20 16:15:00 UTC). */
    public static final long CRYPTO_5M_15M_FEE_SWITCH_EPOCH_SEC = 1_795_191_300L;

    /** Legacy Polymarket parabolic crypto taker fee rate ({@code 7.00%} coefficient before {@code 1795191300}). */
    public static final double LEGACY_TAKER_FEE_RATE = 0.07;

    /** Legacy Polymarket parabolic crypto taker fee rate in basis points ({@code 700 bps}). */
    public static final int LEGACY_TAKER_FEE_RATE_BPS = 700;

    /** Current Polymarket parabolic crypto taker fee rate ({@code 5.00%} coefficient since {@code 1795191300}). */
    public static final double CURRENT_TAKER_FEE_RATE = 0.05;

    /** Current Polymarket parabolic crypto taker fee rate in basis points ({@code 500 bps}). */
    public static final int CURRENT_TAKER_FEE_RATE_BPS = 500;

    /** Default Polymarket maker fee rate ({@code 0.0}; rebates are settled asynchronously off-chain). */
    public static final double DEFAULT_MAKER_FEE_RATE = 0.0;

    /** Minimum allowed maker fee rate fraction ({@code -0.10} models up to 10% parabolic maker rebates). */
    public static final double MIN_MAKER_FEE_RATE = -0.10;

    /** Maximum allowed maker fee rate fraction ({@code 0.10}). */
    public static final double MAX_MAKER_FEE_RATE = 0.10;

    private static final int MAX_MC = 1_000;

    private PolymarketFeeSchedule() {
    }

    /**
     * Validates that {@code makerFeeRate} is finite and within {@code [MIN_MAKER_FEE_RATE, MAX_MAKER_FEE_RATE]}.
     * Negative values model maker rebates consistently across {@code LIVE}, {@code PAPER}, and {@code BACKTEST}.
     *
     * @param makerFeeRate maker fee rate fraction
     * @return validated {@code makerFeeRate}
     * @throws IllegalArgumentException if non-finite or outside {@code [-0.10, 0.10]}
     */
    public static double validateMakerFeeRate(double makerFeeRate) {
        if (!Double.isFinite(makerFeeRate)
                || makerFeeRate < MIN_MAKER_FEE_RATE
                || makerFeeRate > MAX_MAKER_FEE_RATE) {
            throw new IllegalArgumentException(
                    "makerFeeRate must be finite and in [" + MIN_MAKER_FEE_RATE + ", " + MAX_MAKER_FEE_RATE
                            + "], got: " + makerFeeRate);
        }
        return makerFeeRate;
    }

    /**
     * Extracts an optional explicit taker fee rate override ({@code takerFeeRate} or {@code takerFeeRateBps / 10_000})
     * from strategy parameters so {@code LIVE}, {@code PAPER}, and {@code BACKTEST} apply identical fee overrides.
     *
     * @param strategyParams optional strategy parameter override map
     * @return resolved non-negative taker fee rate fraction, or {@code null} when not specified
     */
    public static Double resolveExplicitTakerFeeRate(Map<String, Object> strategyParams) {
        if (strategyParams == null || strategyParams.isEmpty()) {
            return null;
        }
        Object rawRate = strategyParams.get("takerFeeRate");
        if (rawRate != null) {
            double parsed = parseFiniteDoubleParam(rawRate);
            return (!Double.isNaN(parsed) && parsed >= 0.0) ? parsed : null;
        }
        Object rawBps = strategyParams.get("takerFeeRateBps");
        if (rawBps != null) {
            double parsedBps = parseFiniteDoubleParam(rawBps);
            return (!Double.isNaN(parsedBps) && parsedBps >= 0.0) ? (parsedBps / 10_000.0) : null;
        }
        return null;
    }

    private static double parseFiniteDoubleParam(Object value) {
        if (value instanceof Number n) {
            double d = n.doubleValue();
            return Double.isFinite(d) ? d : Double.NaN;
        }
        String text = value.toString().trim();
        if (text.isEmpty()) {
            return Double.NaN;
        }
        try {
            double d = Double.parseDouble(text);
            return Double.isFinite(d) ? d : Double.NaN;
        } catch (NumberFormatException e) {
            return Double.NaN;
        }
    }

    /**
     * Resolves the historically accurate default taker fee rate for a candle starting at {@code candleStartEpochSec}.
     *
     * @param candleStartEpochSec candle start timestamp in epoch seconds UTC ({@code <= 0} defaults to current regime)
     * @return {@link #LEGACY_TAKER_FEE_RATE} before {@link #CRYPTO_5M_15M_FEE_SWITCH_EPOCH_SEC}, otherwise {@link #CURRENT_TAKER_FEE_RATE}
     */
    public static double resolveDefaultTakerFeeRate(long candleStartEpochSec) {
        return (candleStartEpochSec > 0L && candleStartEpochSec < CRYPTO_5M_15M_FEE_SWITCH_EPOCH_SEC)
                ? LEGACY_TAKER_FEE_RATE
                : CURRENT_TAKER_FEE_RATE;
    }

    /**
     * Computes the total parabolic fee (or negative rebate) in USD for an execution of {@code shares} at {@code price}.
     *
     * @param shares  executed share count
     * @param price   execution price in {@code (0.0, 1.0)}
     * @param feeRate parabolic fee rate fraction (negative values model maker rebates)
     * @return total fee in USD, or {@code 0.0} when inputs are outside valid interior trade bounds
     */
    public static double computeFeeUsd(double shares, double price, double feeRate) {
        if (!(shares > 0.0) || Double.isInfinite(shares)
                || !(price > 0.0 && price < 1.0)
                || feeRate == 0.0 || !Double.isFinite(feeRate)) {
            return 0.0;
        }
        return shares * feeRate * price * (1.0 - price);
    }

    /**
     * Computes the parabolic fee per share in USD at {@code price}.
     *
     * @param price   execution price in {@code (0.0, 1.0)}
     * @param feeRate parabolic fee rate fraction
     * @return fee per share in USD
     */
    public static double computeFeePerShareUsd(double price, double feeRate) {
        if (!(price > 0.0 && price < 1.0) || feeRate == 0.0 || !Double.isFinite(feeRate)) {
            return 0.0;
        }
        return feeRate * price * (1.0 - price);
    }

    /**
     * Computes the nearest-integer rounded per-share fee in milli-cents ({@code 1_000 mc = $1.00})
     * using exact integer arithmetic with zero floating-point operations.
     *
     * @param priceMc    execution price in milli-cents ({@code 1..999})
     * @param feeRateBps parabolic fee rate in basis points (e.g. {@code 500} for {@code 5.00%})
     * @return rounded per-share fee in milli-cents
     */
    public static int computeFeeMcRound(int priceMc, int feeRateBps) {
        if (priceMc <= 0 || priceMc >= MAX_MC || feeRateBps <= 0) {
            return 0;
        }
        return (int) (((long) feeRateBps * priceMc * (MAX_MC - priceMc) + 5_000_000L) / 10_000_000L);
    }

    /**
     * Computes the conservative ceiling per-share fee in milli-cents ({@code 1_000 mc = $1.00}).
     *
     * @param priceMc execution price in milli-cents ({@code 1..999})
     * @param feeRate parabolic fee rate fraction (e.g. {@code 0.05})
     * @return ceiling per-share fee in milli-cents
     */
    public static int computeFeeMcCeil(int priceMc, double feeRate) {
        if (priceMc <= 0 || priceMc >= MAX_MC || !(feeRate > 0.0) || !Double.isFinite(feeRate)) {
            return 0;
        }
        double p = priceMc * 1e-3;
        return (int) Math.ceil(feeRate * p * (1.0 - p) * 1_000.0);
    }
}
