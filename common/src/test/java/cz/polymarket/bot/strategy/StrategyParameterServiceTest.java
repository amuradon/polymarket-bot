package cz.polymarket.bot.strategy;

import cz.polymarket.bot.domain.Timeframe;
import cz.polymarket.bot.strategy.StrategyParameterService.ConfiguredStrategy;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StrategyParameterServiceTest {

    public static final class SyntheticConfigurableConfig {
        private final Timeframe timeframe;
        private final long minTauMs;
        private final long maxTauMs;
        private final double edgeMargin;
        private final boolean compoundProfits;

        @Inject
        public SyntheticConfigurableConfig(
                @ConfigProperty(name = "test.synthetic.timeframe", defaultValue = "15m") String timeframeCode,
                @ConfigProperty(name = "test.synthetic.min-tau-ms", defaultValue = "3000") long minTauMs,
                @ConfigProperty(name = "test.synthetic.max-tau-ms", defaultValue = "865000") long maxTauMs,
                @ConfigProperty(name = "test.synthetic.edge-margin", defaultValue = "0.010") double edgeMargin,
                @ConfigProperty(name = "test.synthetic.compound-profits", defaultValue = "false") boolean compoundProfits) {
            Timeframe tf = Timeframe.fromCode(timeframeCode);
            long candleMs = tf.getDurationSeconds() * 1_000L;
            if (minTauMs < 1_000L || maxTauMs <= minTauMs || maxTauMs >= candleMs) {
                throw new IllegalArgumentException(
                        "Invalid tau window [" + minTauMs + ", " + maxTauMs + "] for candle duration " + candleMs + " ms");
            }
            this.timeframe = tf;
            this.minTauMs = minTauMs;
            this.maxTauMs = maxTauMs;
            this.edgeMargin = edgeMargin;
            this.compoundProfits = compoundProfits;
        }

        public static SyntheticConfigurableConfig defaults() {
            return new SyntheticConfigurableConfig("15m", 3_000L, 865_000L, 0.010, false);
        }

        public static SyntheticConfigurableConfig defaults5m() {
            return new SyntheticConfigurableConfig("5m", 5_000L, 298_000L, 0.012, false);
        }

        public Timeframe timeframe() {
            return timeframe;
        }

        public long minTauMs() {
            return minTauMs;
        }

        public long maxTauMs() {
            return maxTauMs;
        }

        public double edgeMargin() {
            return edgeMargin;
        }

        public boolean compoundProfits() {
            return compoundProfits;
        }
    }

    public static final class SyntheticConfigurableStrategy implements TradingStrategy {
        private final String name;
        private final SyntheticConfigurableConfig config;

        public SyntheticConfigurableStrategy(SyntheticConfigurableConfig config) {
            this("SyntheticConfigurableStrategy", config);
        }

        SyntheticConfigurableStrategy(String name, SyntheticConfigurableConfig config) {
            this.name = name;
            this.config = config;
        }

        @Override
        public String getName() {
            return name;
        }

        @Override
        public Timeframe getTimeframe() {
            return config.timeframe();
        }

        public SyntheticConfigurableConfig getConfig() {
            return config;
        }

        @Override
        public TradingStrategy createInstance() {
            return new SyntheticConfigurableStrategy(name, config);
        }

        @Override
        public void init(StrategyContext context) {}

        @Override
        public void onExecutionReport(ExecutionReport report) {}
    }

    private StrategyParameterService service;

    @BeforeEach
    void setUp() {
        List<TradingStrategy> allStrategies = List.of(
                new LatencyDataCollectingNoopStrategy(LatencyDataCollectingNoopStrategyConfig.defaults()),
                new SyntheticConfigurableStrategy("Synthetic15mStrategy", SyntheticConfigurableConfig.defaults()),
                new SyntheticConfigurableStrategy("Synthetic5mStrategy", SyntheticConfigurableConfig.defaults5m())
        );
        Map<String, TradingStrategy> map = new LinkedHashMap<>();
        for (TradingStrategy s : allStrategies) {
            map.put(s.getName(), s);
        }
        service = new StrategyParameterService(new StrategyRegistry(map));
    }

    @Test
    @DisplayName("Should introspect LatencyDataCollectingNoopStrategy and configurable strategies")
    void shouldIntrospectRegisteredStrategy() {
        List<StrategyMetadata> list = service.listStrategies();
        assertThat(list).hasSize(3);

        StrategyMetadata noopMeta = service.getStrategyMetadata("LatencyDataCollectingNoopStrategy");
        assertThat(noopMeta.timeframe()).isEqualTo("15m");
        assertThat(noopMeta.parameters())
                .hasSize(1)
                .anySatisfy(p -> {
                    assertThat(p.name()).isEqualTo("timeframeCode");
                    assertThat(p.defaultValue()).isEqualTo("15m");
                    assertThat(p.keyParam()).isTrue();
                });
    }

    @Test
    @DisplayName("Should instantiate LatencyDataCollectingNoopStrategy and custom-configured strategies across 5m and 15m")
    void shouldInstantiateConfiguredStrategyAcrossTimeframes() {
        ConfiguredStrategy noop5m = service.instantiateStrategy(
                "LatencyDataCollectingNoopStrategy", Timeframe.FIVE_MINUTES, Map.of());
        assertThat(noop5m.strategy()).isInstanceOf(LatencyDataCollectingNoopStrategy.class);
        assertThat(noop5m.strategy().getTimeframe()).isEqualTo(Timeframe.FIVE_MINUTES);
        assertThat(noop5m.appliedOverrides()).containsEntry("timeframeCode", "5m");

        ConfiguredStrategy noop15m = service.instantiateStrategy(
                "LatencyDataCollectingNoopStrategy", Timeframe.FIFTEEN_MINUTES, Map.of());
        assertThat(noop15m.strategy()).isInstanceOf(LatencyDataCollectingNoopStrategy.class);
        assertThat(noop15m.strategy().getTimeframe()).isEqualTo(Timeframe.FIFTEEN_MINUTES);
        assertThat(noop15m.appliedOverrides()).isEmpty();

        ConfiguredStrategy custom = service.instantiateStrategy("Synthetic15mStrategy", Map.of(
                "minTauMs", 4000,
                "edgeMargin", 0.025,
                "compoundProfits", true,
                "timeframeCode", "15m"
        ));
        assertThat(custom.strategy()).isInstanceOf(SyntheticConfigurableStrategy.class);
        assertThat(((SyntheticConfigurableStrategy) custom.strategy()).getConfig().minTauMs()).isEqualTo(4000L);
        assertThat(((SyntheticConfigurableStrategy) custom.strategy()).getConfig().edgeMargin()).isEqualTo(0.025);
        assertThat(((SyntheticConfigurableStrategy) custom.strategy()).getConfig().compoundProfits()).isTrue();
        assertThat(custom.appliedOverrides())
                .containsEntry("minTauMs", 4000L)
                .containsEntry("edgeMargin", 0.025)
                .containsEntry("compoundProfits", true)
                .doesNotContainKey("timeframeCode");

        // Verify 15m-default strategy scales DOWN cleanly for 5m (< 300s)
        ConfiguredStrategy scaledDown = service.instantiateStrategy("Synthetic15mStrategy", Timeframe.FIVE_MINUTES, Map.of());
        assertThat(scaledDown.strategy().getTimeframe()).isEqualTo(Timeframe.FIVE_MINUTES);
        assertThat(((SyntheticConfigurableStrategy) scaledDown.strategy()).getConfig().maxTauMs()).isEqualTo(285_000L);

        // Verify 5m-default strategy scales UP cleanly for 15m
        ConfiguredStrategy scaledUp = service.instantiateStrategy("Synthetic5mStrategy", Timeframe.FIFTEEN_MINUTES, Map.of());
        assertThat(scaledUp.strategy().getTimeframe()).isEqualTo(Timeframe.FIFTEEN_MINUTES);
        assertThat(((SyntheticConfigurableStrategy) scaledUp.strategy()).getConfig().maxTauMs()).isEqualTo(898_000L);
    }

    @Test
    @DisplayName("Should adapt maxTauMs bidirectionally for 5m <-> 15m timeframes")
    void shouldAdaptMaxTauMsForTargetTimeframe() {
        assertThat(StrategyParameterService.adaptMaxTauMs(865_000L, Timeframe.FIFTEEN_MINUTES, Timeframe.FIVE_MINUTES)).isEqualTo(285_000L);
        assertThat(StrategyParameterService.adaptMaxTauMs(420_000L, Timeframe.FIFTEEN_MINUTES, Timeframe.FIVE_MINUTES)).isEqualTo(285_000L);
        assertThat(StrategyParameterService.adaptMaxTauMs(300_000L, Timeframe.FIFTEEN_MINUTES, Timeframe.FIVE_MINUTES)).isEqualTo(285_000L);
        assertThat(StrategyParameterService.adaptMaxTauMs(898_000L, Timeframe.FIFTEEN_MINUTES, Timeframe.FIVE_MINUTES)).isEqualTo(298_000L);
        assertThat(StrategyParameterService.adaptMaxTauMs(175_000L, Timeframe.FIFTEEN_MINUTES, Timeframe.FIVE_MINUTES)).isEqualTo(175_000L);
        assertThat(StrategyParameterService.adaptMaxTauMs(64_000L, Timeframe.FIFTEEN_MINUTES, Timeframe.FIVE_MINUTES)).isEqualTo(64_000L);
        assertThat(StrategyParameterService.adaptMaxTauMs(865_000L, Timeframe.FIFTEEN_MINUTES, Timeframe.FIFTEEN_MINUTES)).isEqualTo(865_000L);
        assertThat(StrategyParameterService.adaptMaxTauMs(865_000L, Timeframe.FIFTEEN_MINUTES, null)).isEqualTo(865_000L);
        assertThat(StrategyParameterService.adaptMaxTauMs(298_000L, Timeframe.FIVE_MINUTES, Timeframe.FIFTEEN_MINUTES)).isEqualTo(898_000L);
        assertThat(StrategyParameterService.adaptMaxTauMs(285_000L, Timeframe.FIVE_MINUTES, Timeframe.FIFTEEN_MINUTES)).isEqualTo(885_000L);
        assertThat(StrategyParameterService.adaptMaxTauMs(60_000L, Timeframe.FIVE_MINUTES, Timeframe.FIFTEEN_MINUTES)).isEqualTo(60_000L);
    }

    @Test
    @DisplayName("Should fail fast on unknown strategy parameter or violated config invariant")
    void shouldFailFastOnInvalidParameterOrInvariant() {
        assertThatThrownBy(() -> service.instantiateStrategy("LatencyDataCollectingNoopStrategy", Map.of("nonExistentParam", 42)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unknown strategy parameter");

        assertThatThrownBy(() -> service.instantiateStrategy("Synthetic15mStrategy", Map.of("minTauMs", "not-a-number")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("expects a long integer");

        // Violates minTauMs >= 1000 invariant in SyntheticConfigurableConfig
        assertThatThrownBy(() -> service.instantiateStrategy("Synthetic15mStrategy", Map.of("minTauMs", 100)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Invalid tau window");

        // Explicit 5m maxTauMs >= 300s must still fail fast
        assertThatThrownBy(() -> service.instantiateStrategy(
                "Synthetic15mStrategy", Timeframe.FIVE_MINUTES, Map.of("maxTauMs", 450_000L)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Invalid tau window");
    }

    @Test
    @DisplayName("Should handle synthetic strategies without config bean cleanly")
    void shouldHandleParameterlessStrategy() {
        TradingStrategy plain = new TradingStrategy() {
            @Override
            public String getName() {
                return "PlainSynthetic";
            }

            @Override
            public void init(StrategyContext context) {}

            @Override
            public void onExecutionReport(ExecutionReport report) {}
        };
        StrategyParameterService local = new StrategyParameterService(new StrategyRegistry(Map.of("PlainSynthetic", plain)));
        assertThat(local.getStrategyMetadata("PlainSynthetic").parameters()).isEmpty();
        assertThat(local.instantiateStrategy("PlainSynthetic", null).strategy()).isSameAs(plain);
        assertThatThrownBy(() -> local.instantiateStrategy("PlainSynthetic", Map.of("foo", 1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not expose configurable parameters");
    }
}
