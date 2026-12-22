package cz.polymarket.bot.strategy;

import cz.polymarket.bot.domain.Timeframe;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

/**
 * Zero-trade no-op {@link TradingStrategy} designed to run in {@code PAPER} mode across both {@code 5m}
 * and {@code 15m} timeframes solely to keep market CLOB WebSocket streams active so automated
 * {@code ClobLatencyProbeService} canary probes can continuously collect order-latency datasets.
 * <p>
 * Submits zero orders, registers zero spot indicator listeners, and performs no hot-path work.
 */
@ApplicationScoped
public class LatencyDataCollectingNoopStrategy implements TradingStrategy {

    private final LatencyDataCollectingNoopStrategyConfig config;

    /**
     * Constructs a {@link LatencyDataCollectingNoopStrategy} bound to the supplied configuration.
     *
     * @param config immutable strategy configuration specifying the target timeframe ({@code 5m} or {@code 15m})
     */
    @Inject
    public LatencyDataCollectingNoopStrategy(LatencyDataCollectingNoopStrategyConfig config) {
        this.config = LatencyDataCollectingNoopStrategyConfig.unwrap(config);
    }

    @Override
    public String getName() {
        return "LatencyDataCollectingNoopStrategy";
    }

    @Override
    public Timeframe getTimeframe() {
        return config.timeframe();
    }

    /**
     * Returns the immutable configuration governing this strategy instance.
     *
     * @return {@link LatencyDataCollectingNoopStrategyConfig}
     */
    public LatencyDataCollectingNoopStrategyConfig getConfig() {
        return config;
    }

    @Override
    public TradingStrategy createInstance() {
        return new LatencyDataCollectingNoopStrategy(config);
    }

    @Override
    public void init(StrategyContext context) {
        if (context == null) {
            throw new IllegalArgumentException("context cannot be null");
        }
    }

    @Override
    public void onExecutionReport(ExecutionReport report) {
        // Intentional no-op: this strategy never submits or manages orders.
    }
}
