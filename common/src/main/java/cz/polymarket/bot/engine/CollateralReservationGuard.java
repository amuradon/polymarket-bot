package cz.polymarket.bot.engine;

/**
 * Optional cross-instance wallet collateral guard shared by concurrent {@code LIVE}
 * {@link CoreTradingEngine} instances operating against the same Polymarket funding wallet.
 * <p>
 * In {@code PAPER} and {@code BACKTEST} runtimes this guard is {@code null} (no-op).
 */
public interface CollateralReservationGuard {

    /**
     * Atomically checks and reserves {@code amountUsd} of shared wallet collateral on behalf of
     * {@code instanceId}.
     *
     * @param instanceId unique strategy instance identifier
     * @param amountUsd collateral amount to reserve in USD
     * @return {@code true} if the shared wallet has sufficient unreserved USDC and the reservation succeeded
     */
    boolean tryReserveBuyCollateral(String instanceId, double amountUsd);

    /**
     * Releases previously reserved collateral for {@code instanceId} (e.g. fill, partial fill,
     * cancellation, rejection, or candle boundary cleanup).
     *
     * @param instanceId unique strategy instance identifier
     * @param amountUsd collateral amount to release in USD
     */
    void releaseBuyCollateral(String instanceId, double amountUsd);

    /**
     * Releases all collateral currently reserved by {@code instanceId} (for example during engine reset).
     *
     * @param instanceId unique strategy instance identifier
     */
    void releaseAllForInstance(String instanceId);

    /**
     * Debits settled {@code BUY} spend ({@code sizeUsd + entryFee}) from the cached shared wallet
     * balance immediately upon fill confirmation so sibling instances do not overspend before the
     * next REST balance refresh.
     *
     * @param instanceId unique strategy instance identifier
     * @param spentUsd   total USD debited by the fill
     */
    default void onBuyFillSettled(String instanceId, double spentUsd) {
    }

    /**
     * Credits net {@code SELL} proceeds ({@code fillShares * price - exitFee}) to the cached shared
     * wallet balance immediately upon fill confirmation.
     *
     * @param instanceId  unique strategy instance identifier
     * @param proceedsUsd net USD credited by the fill
     */
    default void onSellFillProceeds(String instanceId, double proceedsUsd) {
    }

    /**
     * Atomically adjusts the cached shared wallet USDC balance by signed {@code deltaUsd},
     * floored at {@code 0.0}.
     *
     * @param deltaUsd signed USD adjustment (positive to credit, negative to debit)
     */
    default void adjustWalletBalanceUsd(double deltaUsd) {
    }

    /**
     * Returns the globally available unreserved USDC balance in the shared wallet.
     *
     * @return unreserved shared wallet USDC balance
     */
    double getAvailableGlobalUsd();
}
