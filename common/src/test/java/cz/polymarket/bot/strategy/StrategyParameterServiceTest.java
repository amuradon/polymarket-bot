package cz.polymarket.bot.strategy;

import cz.polymarket.bot.domain.Timeframe;
import cz.polymarket.bot.strategy.StrategyParameterService.ConfiguredStrategy;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StrategyParameterServiceTest {

    private StrategyParameterService service;

    @BeforeEach
    void setUp() {
        List<TradingStrategy> allStrategies = List.of(
                new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults()),
                new ParameciumMakerStrategy(ParameciumMakerStrategyConfig.defaults())
        );
        Map<String, TradingStrategy> map = new java.util.LinkedHashMap<>();
        for (TradingStrategy s : allStrategies) {
            map.put(s.getName(), s);
        }
        service = new StrategyParameterService(new StrategyRegistry(map));
    }

    @Test
    @DisplayName("Should introspect registered strategy with parameters and curated key parameters")
    void shouldIntrospectRegisteredStrategy() {
        List<StrategyMetadata> list = service.listStrategies();
        assertThat(list).hasSize(2);

        for (StrategyMetadata meta : list) {
            assertThat(meta.parameters()).isNotEmpty();
            assertThat(meta.parameters().stream().filter(StrategyMetadata.StrategyParameterDescriptor::keyParam).count())
                    .isGreaterThanOrEqualTo(5);
        }

        StrategyMetadata almachMeta = service.getStrategyMetadata("AlmachMakerStrategy");
        assertThat(almachMeta.parameters())
                .anySatisfy(p -> {
                    assertThat(p.name()).isEqualTo("timeframeCode");
                    assertThat(p.defaultValue()).isEqualTo("15m");
                });
    }

    @Test
    @DisplayName("Should instantiate custom-configured strategy across both 15m and 5m timeframes")
    void shouldInstantiateConfiguredStrategyAcrossTimeframes() {
        ConfiguredStrategy almach = service.instantiateStrategy("AlmachMakerStrategy", Map.of(
                "minTauMs", 4000,
                "entryEdgeMargin", 0.025,
                "compoundProfits", true,
                "timeframeCode", "15m"
        ));
        assertThat(almach.strategy()).isInstanceOf(AlmachMakerStrategy.class);
        assertThat(((AlmachMakerStrategy) almach.strategy()).getConfig().minTauMs()).isEqualTo(4000L);
        assertThat(((AlmachMakerStrategy) almach.strategy()).getConfig().entryEdgeMargin()).isEqualTo(0.025);
        assertThat(((AlmachMakerStrategy) almach.strategy()).getConfig().compoundProfits()).isTrue();
        assertThat(almach.appliedOverrides())
                .containsEntry("minTauMs", 4000L)
                .containsEntry("entryEdgeMargin", 0.025)
                .containsEntry("compoundProfits", true)
                .doesNotContainKey("timeframeCode");

        // Verify strategy instantiates cleanly for 5m with maxTauMs auto-adaptation (< 300s)
        ConfiguredStrategy almach5m = service.instantiateStrategy("AlmachMakerStrategy", Timeframe.FIVE_MINUTES, Map.of());
        assertThat(almach5m.strategy().getTimeframe()).isEqualTo(Timeframe.FIVE_MINUTES);
        assertThat(((AlmachMakerStrategy) almach5m.strategy()).getConfig().maxTauMs()).isEqualTo(285_000L);

        // Verify 5m-default strategy scales UP cleanly for 15m without staying silent for the first 10 minutes
        ConfiguredStrategy paramecium15m = service.instantiateStrategy("ParameciumMakerStrategy", Timeframe.FIFTEEN_MINUTES, Map.of());
        assertThat(paramecium15m.strategy().getTimeframe()).isEqualTo(Timeframe.FIFTEEN_MINUTES);
        assertThat(((ParameciumMakerStrategy) paramecium15m.strategy()).getConfig().maxTauMs()).isEqualTo(898_000L);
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
        assertThatThrownBy(() -> service.instantiateStrategy("AlmachMakerStrategy", Map.of("nonExistentParam", 42)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unknown strategy parameter");

        assertThatThrownBy(() -> service.instantiateStrategy("AlmachMakerStrategy", Map.of("minTauMs", "not-a-number")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("expects a long integer");

        // Violates minTauMs >= 1000 invariant in AlmachMakerStrategyConfig
        assertThatThrownBy(() -> service.instantiateStrategy("AlmachMakerStrategy", Map.of("minTauMs", 100)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Invalid tau window");

        // Explicit 5m maxTauMs >= 300s must still fail fast
        assertThatThrownBy(() -> service.instantiateStrategy(
                "AlmachMakerStrategy", Timeframe.FIVE_MINUTES, Map.of("maxTauMs", 450_000L)))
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
