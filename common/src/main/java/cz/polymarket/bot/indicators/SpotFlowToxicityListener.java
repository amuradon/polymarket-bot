package cz.polymarket.bot.indicators;

/**
 * Zero-allocation listener notified when {@link SpotFlowToxicityIndicator} computes updated
 * cross-venue Binance-vs-DirectUSD lead-lag dislocation, 5-second institutional signed OFI,
 * and volume-synchronized signed flow-toxicity surge metrics.
 */
@FunctionalInterface
public interface SpotFlowToxicityListener {

    /**
     * Invoked when an asset trade updates the cross-venue lead-lag and flow-toxicity state.
     *
     * @param timestampMs        effective receipt timestamp in milliseconds UTC
     * @param symbol             lowercase USD crypto symbol (e.g. {@code "btcusd"})
     * @param crossVenueLeadUsd  de-biased instantaneous USD dislocation {@code P_BinanceUsd - P_DirectUsd * (1 + basisEma60s)}
     *                           ({@code 0.0} when either venue group is silent)
     * @param signedOfi5s        5-second continuous-time 3-venue signed order flow imbalance in {@code [-1.0, +1.0]}
     * @param signedToxicSurge   signed flow-toxicity surge {@code signedVpin1s * max(0, rate1s / rate60s - 1)} in {@code [-10.0, +10.0]}
     */
    void onSpotFlowToxicity(
            long timestampMs,
            String symbol,
            double crossVenueLeadUsd,
            double signedOfi5s,
            double signedToxicSurge);
}
