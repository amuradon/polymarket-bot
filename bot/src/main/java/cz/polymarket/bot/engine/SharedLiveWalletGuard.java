package cz.polymarket.bot.engine;

import cz.polymarket.bot.engine.CollateralReservationGuard;

import java.util.HashMap;
import java.util.Map;

/**
 * Thread-safe shared wallet collateral guard coordinating concurrent {@code LIVE} strategy instances
 * operating on the same Polymarket funding wallet.
 * <p>
 * Tracks the synced free wallet USDC balance (adjusted immediately upon local fills before the next REST sync)
 * alongside per-instance reserved collateral for pending/open {@code BUY} orders.
 */
public class SharedLiveWalletGuard implements CollateralReservationGuard {

    private double syncedWalletBalanceUsd = 0.0;
    private double globalReservedBuyUsd = 0.0;
    private final Map<String, Double> reservedByInstance = new HashMap<>();

    /**
     * Updates the cached free wallet USDC balance from Polymarket CLOB {@code GET /balance-allowance}.
     *
     * @param walletUsdcBalance free wallet USDC balance reported by CLOB
     */
    public synchronized void syncWalletBalanceUsd(double walletUsdcBalance) {
        if (!Double.isFinite(walletUsdcBalance) || walletUsdcBalance < 0.0) {
            return;
        }
        this.syncedWalletBalanceUsd = walletUsdcBalance;
    }

    @Override
    public synchronized void adjustWalletBalanceUsd(double deltaUsd) {
        if (!Double.isFinite(deltaUsd) || deltaUsd == 0.0) {
            return;
        }
        this.syncedWalletBalanceUsd = Math.max(0.0, this.syncedWalletBalanceUsd + deltaUsd);
    }

    @Override
    public synchronized boolean tryReserveBuyCollateral(String instanceId, double amountUsd) {
        if (instanceId == null || instanceId.isBlank() || !Double.isFinite(amountUsd) || amountUsd < 0.0) {
            return false;
        }
        double available = Math.max(0.0, syncedWalletBalanceUsd - globalReservedBuyUsd);
        if (available + 1e-6 < amountUsd) {
            return false;
        }
        globalReservedBuyUsd += amountUsd;
        reservedByInstance.merge(instanceId, amountUsd, Double::sum);
        return true;
    }

    @Override
    public synchronized void releaseBuyCollateral(String instanceId, double amountUsd) {
        if (instanceId == null || !Double.isFinite(amountUsd) || amountUsd <= 0.0) {
            return;
        }
        double current = reservedByInstance.getOrDefault(instanceId, 0.0);
        double actualRelease = Math.min(current, amountUsd);
        if (actualRelease <= 0.0) {
            return;
        }
        double remaining = Math.max(0.0, current - actualRelease);
        if (remaining <= 1e-9) {
            reservedByInstance.remove(instanceId);
        } else {
            reservedByInstance.put(instanceId, remaining);
        }
        globalReservedBuyUsd = Math.max(0.0, globalReservedBuyUsd - actualRelease);
    }

    @Override
    public synchronized void releaseAllForInstance(String instanceId) {
        if (instanceId == null) {
            return;
        }
        Double removed = reservedByInstance.remove(instanceId);
        if (removed != null && removed > 0.0) {
            globalReservedBuyUsd = Math.max(0.0, globalReservedBuyUsd - removed);
        }
    }

    @Override
    public synchronized void onBuyFillSettled(String instanceId, double spentUsd) {
        if (Double.isFinite(spentUsd) && spentUsd > 0.0) {
            syncedWalletBalanceUsd = Math.max(0.0, syncedWalletBalanceUsd - spentUsd);
        }
    }

    @Override
    public synchronized void onSellFillProceeds(String instanceId, double proceedsUsd) {
        if (Double.isFinite(proceedsUsd) && proceedsUsd > 0.0) {
            syncedWalletBalanceUsd += proceedsUsd;
        }
    }

    @Override
    public synchronized double getAvailableGlobalUsd() {
        return Math.max(0.0, syncedWalletBalanceUsd - globalReservedBuyUsd);
    }

    /**
     * Returns the current cached wallet USDC balance prior to subtracting local in-flight BUY reservations.
     *
     * @return wallet USDC balance in USD
     */
    public synchronized double getWalletBalanceUsd() {
        return syncedWalletBalanceUsd;
    }

    /**
     * Returns total BUY collateral currently reserved across all {@code LIVE} instances.
     *
     * @return global reserved BUY collateral in USD
     */
    public synchronized double getGlobalReservedBuyUsd() {
        return globalReservedBuyUsd;
    }

    /**
     * Returns BUY collateral currently reserved for a single {@code LIVE} instance.
     *
     * @param instanceId unique strategy instance identifier
     * @return reserved collateral in USD
     */
    public synchronized double getReservedForInstance(String instanceId) {
        return instanceId == null ? 0.0 : reservedByInstance.getOrDefault(instanceId, 0.0);
    }

    /**
     * Resets cached wallet balance and all reservations.
     */
    public synchronized void reset() {
        syncedWalletBalanceUsd = 0.0;
        globalReservedBuyUsd = 0.0;
        reservedByInstance.clear();
    }
}
