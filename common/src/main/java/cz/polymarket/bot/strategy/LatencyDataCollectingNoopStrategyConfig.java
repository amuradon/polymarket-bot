package cz.polymarket.bot.strategy;

import cz.polymarket.bot.domain.Timeframe;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

/**
 * Immutable configuration bean for {@link LatencyDataCollectingNoopStrategy}.
 * <p>
 * Binds the no-op latency-collection strategy to any supported Polymarket candle {@link Timeframe}
 * ({@code "5m"} or {@code "15m"}) so {@code PAPER} instances can keep market CLOB streams and latency
 * probes active across both timeframes without placing orders.
 */
@ApplicationScoped
public class LatencyDataCollectingNoopStrategyConfig {

    private final Timeframe timeframe;

    /**
     * Constructs a {@link LatencyDataCollectingNoopStrategyConfig} with MicroProfile configuration and
     * fail-fast timeframe validation.
     *
     * @param timeframeCode candle timeframe code ({@code "5m"} or {@code "15m"}; default {@code "15m"})
     */
    @Inject
    public LatencyDataCollectingNoopStrategyConfig(
            @ConfigProperty(name = "polymarket.strategy.latency-data-collecting-noop.timeframe", defaultValue = "15m")
            String timeframeCode) {
        this.timeframe = Timeframe.fromCode(timeframeCode);
    }

    /**
     * Returns a default {@link LatencyDataCollectingNoopStrategyConfig} bound to {@code 15m}.
     *
     * @return default configuration
     */
    public static LatencyDataCollectingNoopStrategyConfig defaults() {
        return new LatencyDataCollectingNoopStrategyConfig("15m");
    }

    /**
     * Unwraps any Quarkus CDI client proxy into a plain immutable {@link LatencyDataCollectingNoopStrategyConfig}
     * instance to avoid proxy indirection on runtime calls.
     *
     * @param config potentially proxied configuration bean
     * @return plain immutable configuration
     */
    public static LatencyDataCollectingNoopStrategyConfig unwrap(LatencyDataCollectingNoopStrategyConfig config) {
        if (config == null) {
            throw new IllegalArgumentException("config cannot be null");
        }
        if (config.getClass() == LatencyDataCollectingNoopStrategyConfig.class) {
            return config;
        }
        return new LatencyDataCollectingNoopStrategyConfig(config.timeframe().getCode());
    }

    /**
     * Returns the configured candle timeframe.
     *
     * @return active {@link Timeframe}
     */
    public Timeframe timeframe() {
        return timeframe;
    }

    /**
     * Returns the configured timeframe code string (e.g. {@code "5m"} or {@code "15m"}).
     *
     * @return timeframe code
     */
    public String timeframeCode() {
        return timeframe.getCode();
    }
}
