package cz.polymarket.bot.indicators;

import java.util.ArrayList;
import java.util.List;

/**
 * Shared zero-allocation CEX spot trade dispatcher ensuring identical indicator ordering and
 * per-trade notification semantics across {@code LIVE}, {@code PAPER} ({@code SpotTwapProcessor}),
 * and {@code BACKTEST} ({@code CoreTradingEngine}).
 * <p>
 * Canonical dispatch order: {@link SpotFlowToxicityIndicator} first, then {@link FastSpotMicroIndicator}
 * (cascading to derived {@link SpotVolatilityIndicator}), then {@link SpotTwapIndicator} and any remaining
 * {@link SpotFeedIndicator}s.
 */
public final class SpotFeedDispatcher {

    private final SpotFeedIndicator<?>[] spotFeedIndicators;
    private final boolean[] activeFeedFlags;
    private final FastSpotMicroIndicator fastMicroIndicator;
    private final Indicator<?>[] derivedFastMicroIndicators;
    private final FastSpotMicroListener[] derivedFastMicroListeners;

    /**
     * Extracts and canonically orders all {@link SpotFeedIndicator} instances from {@code indicators}.
     *
     * @param indicators registered primary and derived indicators
     * @return canonically ordered {@link SpotFeedDispatcher}
     */
    public static SpotFeedDispatcher fromIndicators(List<? extends Indicator<?>> indicators) {
        if (indicators == null) {
            throw new IllegalArgumentException("indicators cannot be null");
        }
        List<SpotFeedIndicator<?>> feeds = new ArrayList<>(indicators.size());
        FastSpotMicroIndicator fastMicro = null;
        List<Indicator<?>> derivedInds = new ArrayList<>(2);
        List<FastSpotMicroListener> derivedListeners = new ArrayList<>(2);
        for (int i = 0, n = indicators.size(); i < n; i++) {
            Indicator<?> ind = indicators.get(i);
            if (ind == null) {
                throw new IllegalArgumentException("indicators cannot contain null elements");
            }
            if (ind instanceof SpotFeedIndicator<?> feed) {
                if (ind instanceof SpotFlowToxicityIndicator) {
                    feeds.addFirst(feed);
                } else if (ind instanceof FastSpotMicroIndicator fast) {
                    fastMicro = fast;
                    int insertIdx = (!feeds.isEmpty() && feeds.getFirst() instanceof SpotFlowToxicityIndicator) ? 1 : 0;
                    feeds.add(insertIdx, feed);
                } else {
                    feeds.add(feed);
                }
            } else if (ind instanceof FastSpotMicroListener derived) {
                derivedInds.add(ind);
                derivedListeners.add(derived);
            }
        }
        return new SpotFeedDispatcher(
                feeds.toArray(SpotFeedIndicator<?>[]::new),
                fastMicro,
                derivedInds.toArray(Indicator<?>[]::new),
                derivedListeners.toArray(FastSpotMicroListener[]::new));
    }

    private SpotFeedDispatcher(
            SpotFeedIndicator<?>[] spotFeedIndicators,
            FastSpotMicroIndicator fastMicroIndicator,
            Indicator<?>[] derivedFastMicroIndicators,
            FastSpotMicroListener[] derivedFastMicroListeners) {
        this.spotFeedIndicators = spotFeedIndicators;
        this.activeFeedFlags = new boolean[spotFeedIndicators.length];
        this.fastMicroIndicator = fastMicroIndicator;
        this.derivedFastMicroIndicators = derivedFastMicroIndicators;
        this.derivedFastMicroListeners = derivedFastMicroListeners;
    }

    /**
     * Snapshots which {@link SpotFeedIndicator}s currently have at least one listener.
     *
     * @return {@code true} if at least one feed indicator has listeners
     */
    public boolean hasActiveListeners() {
        boolean anyActive = false;
        for (int i = 0, n = spotFeedIndicators.length; i < n; i++) {
            boolean active = spotFeedIndicators[i].hasListeners();
            activeFeedFlags[i] = active;
            if (active) {
                anyActive = true;
            }
        }
        return anyActive;
    }

    /**
     * Ingests a Kraken Spot {@code USDT/USD} peg trade into all active {@link SpotFeedIndicator}s
     * without emitting asset-spot listener notifications.
     *
     * @param timestampMs  effective arrival timestamp in epoch ms UTC
     * @param usdtUsdPrice USDT/USD trade price
     */
    public void dispatchUsdtUsdTrade(long timestampMs, double usdtUsdPrice) {
        for (int i = 0, n = spotFeedIndicators.length; i < n; i++) {
            SpotFeedIndicator<?> feed = spotFeedIndicators[i];
            if (feed.hasListeners()) {
                feed.ingestUsdtUsdTrade(timestampMs, usdtUsdPrice);
            }
        }
    }

    /**
     * Ingests a single Binance Spot {@code <ASSET>USDT} trade into all active {@link SpotFeedIndicator}s
     * and notifies listeners immediately (per-trade, zero batch coalescence).
     *
     * @param timestampMs effective arrival timestamp in epoch ms UTC
     * @param usdtPrice   trade price in USDT
     * @param quantity    base-asset trade quantity
     * @param isTakerBuy  {@code true} when buyer is aggressor ({@code !isBuyerMaker})
     * @param symbol      normalized PolyBolt asset symbol (e.g. {@code "btcusd"})
     */
    public void dispatchBinanceUsdtTrade(
            long timestampMs,
            double usdtPrice,
            double quantity,
            boolean isTakerBuy,
            String symbol) {
        if (!hasActiveListeners()) {
            return;
        }
        for (int i = 0, n = spotFeedIndicators.length; i < n; i++) {
            if (activeFeedFlags[i]) {
                spotFeedIndicators[i].ingestBinanceUsdtTrade(timestampMs, usdtPrice, quantity, isTakerBuy);
            }
        }
        notifyActive(timestampMs, symbol);
    }

    /**
     * Ingests a single Coinbase Spot {@code <ASSET>USD} trade into all active {@link SpotFeedIndicator}s
     * and notifies listeners immediately.
     *
     * @param timestampMs effective arrival timestamp in epoch ms UTC
     * @param usdPrice    trade price in USD
     * @param quantity    base-asset trade quantity
     * @param isTakerBuy  {@code true} when buyer is aggressor
     * @param symbol      normalized PolyBolt asset symbol (e.g. {@code "btcusd"})
     */
    public void dispatchCoinbaseUsdTrade(
            long timestampMs,
            double usdPrice,
            double quantity,
            boolean isTakerBuy,
            String symbol) {
        if (!hasActiveListeners()) {
            return;
        }
        for (int i = 0, n = spotFeedIndicators.length; i < n; i++) {
            if (activeFeedFlags[i]) {
                spotFeedIndicators[i].ingestCoinbaseUsdTrade(timestampMs, usdPrice, quantity, isTakerBuy);
            }
        }
        notifyActive(timestampMs, symbol);
    }

    /**
     * Ingests a single Kraken Spot {@code <ASSET>USD} trade into all active {@link SpotFeedIndicator}s
     * and notifies listeners immediately.
     *
     * @param timestampMs effective arrival timestamp in epoch ms UTC
     * @param usdPrice    trade price in USD
     * @param quantity    base-asset trade quantity
     * @param isTakerBuy  {@code true} when buyer is aggressor
     * @param symbol      normalized PolyBolt asset symbol (e.g. {@code "btcusd"})
     */
    public void dispatchKrakenUsdTrade(
            long timestampMs,
            double usdPrice,
            double quantity,
            boolean isTakerBuy,
            String symbol) {
        if (!hasActiveListeners()) {
            return;
        }
        for (int i = 0, n = spotFeedIndicators.length; i < n; i++) {
            if (activeFeedFlags[i]) {
                spotFeedIndicators[i].ingestKrakenUsdTrade(timestampMs, usdPrice, quantity, isTakerBuy);
            }
        }
        notifyActive(timestampMs, symbol);
    }

    /**
     * Ingests a warm-up trade directly into ALL managed {@link SpotFeedIndicator}s regardless of
     * listener registration, advancing derived indicators (such as {@link SpotVolatilityIndicator})
     * without requiring live trading strategies to be attached yet.
     *
     * @param timestampMs effective historical timestamp in epoch ms UTC
     * @param venueCode   {@code 1} = Binance USDT, {@code 2} = Coinbase USD, {@code 3} = Kraken USD, {@code 4} = Kraken USDT/USD
     * @param price       trade price
     * @param quantity    base-asset quantity
     * @param isTakerBuy  {@code true} when buyer is aggressor
     * @param symbol      normalized PolyBolt asset symbol
     */
    public void replayWarmupTrade(
            long timestampMs,
            int venueCode,
            double price,
            double quantity,
            boolean isTakerBuy,
            String symbol) {
        int n = spotFeedIndicators.length;
        if (venueCode == 4) {
            for (int i = 0; i < n; i++) {
                spotFeedIndicators[i].ingestUsdtUsdTrade(timestampMs, price);
            }
            return;
        }
        for (int i = 0; i < n; i++) {
            SpotFeedIndicator<?> feed = spotFeedIndicators[i];
            if (venueCode == 1) {
                feed.ingestBinanceUsdtTrade(timestampMs, price, quantity, isTakerBuy);
            } else if (venueCode == 2) {
                feed.ingestCoinbaseUsdTrade(timestampMs, price, quantity, isTakerBuy);
            } else if (venueCode == 3) {
                feed.ingestKrakenUsdTrade(timestampMs, price, quantity, isTakerBuy);
            }
        }
        for (int i = 0; i < n; i++) {
            if (spotFeedIndicators[i].hasListeners()) {
                spotFeedIndicators[i].notifyListeners(timestampMs, symbol);
            }
        }
        if (fastMicroIndicator != null && derivedFastMicroListeners.length > 0) {
            double fastDirectUsd = fastMicroIndicator.getLastFastDirectUsd();
            if (Double.isFinite(fastDirectUsd) && fastDirectUsd > 0.0) {
                double signedOfi = fastMicroIndicator.getLastSignedOfi1s();
                double syncMove = fastMicroIndicator.getLastSyncMove500Usd();
                for (int i = 0, m = derivedFastMicroListeners.length; i < m; i++) {
                    if (!derivedFastMicroIndicators[i].hasListeners()) {
                        derivedFastMicroListeners[i].onFastSpotMicro(
                                timestampMs, symbol, fastDirectUsd, signedOfi, syncMove);
                    }
                }
            }
        }
    }

    private void notifyActive(long timestampMs, String symbol) {
        long effectiveTsMs = timestampMs;
        int n = spotFeedIndicators.length;
        for (int i = 0; i < n; i++) {
            if (activeFeedFlags[i]) {
                long ts = spotFeedIndicators[i].getLastAssetTimestampMs();
                if (ts > effectiveTsMs) {
                    effectiveTsMs = ts;
                }
            }
        }
        for (int i = 0; i < n; i++) {
            if (activeFeedFlags[i]) {
                spotFeedIndicators[i].notifyListeners(effectiveTsMs, symbol);
            }
        }
    }
}
