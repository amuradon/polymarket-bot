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
                new OraclePulseLockStrategy(OraclePulseLockStrategyConfig.defaults()),
                new PricingModelStrategy(PricingModelStrategyConfig.defaults()),
                new RoundMainstreamStrategy(RoundMainstreamStrategyConfig.defaultModelV1()),
                new UtterParameciumStrategy(UtterParameciumStrategyConfig.defaultModelV1()),
                new UtterParameciumStrategyV0(UtterParameciumStrategyV0.Config.defaultConfig()),
                new UtterParameciumStrategyV1(UtterParameciumStrategyV1.Config.defaultConfig()),
                new UtterParameciumStrategyV2(UtterParameciumStrategyV2.Config.defaultConfig()),
                new UtterParameciumStrategyV3(UtterParameciumStrategyV3.Config.defaultConfig()),
                new UtterParameciumStrategyV4(UtterParameciumStrategyV4.Config.defaultConfig())
        );
        Map<String, TradingStrategy> map = new java.util.LinkedHashMap<>();
        for (TradingStrategy s : allStrategies) {
            map.put(s.getName(), s);
        }
        service = new StrategyParameterService(new StrategyRegistry(map));
    }

    @Test
    @DisplayName("Should introspect all 9 registered strategies with parameters and curated key parameters")
    void shouldIntrospectAllNineStrategies() {
        List<StrategyMetadata> list = service.listStrategies();
        assertThat(list).hasSize(9);

        for (StrategyMetadata meta : list) {
            assertThat(meta.parameters()).isNotEmpty();
            assertThat(meta.parameters().stream().filter(StrategyMetadata.StrategyParameterDescriptor::keyParam).count())
                    .isGreaterThanOrEqualTo(5);
        }

        StrategyMetadata oracleMeta = service.getStrategyMetadata("OraclePulseLockStrategy");
        assertThat(oracleMeta.parameters())
                .anySatisfy(p -> {
                    assertThat(p.name()).isEqualTo("timeframeCode");
                    assertThat(p.defaultValue()).isEqualTo("15m");
                });

        StrategyMetadata pricingMeta = service.getStrategyMetadata("PricingModelStrategy");
        assertThat(pricingMeta.parameters())
                .anySatisfy(p -> {
                    assertThat(p.name()).isEqualTo("timeframeLabel");
                    assertThat(p.defaultValue()).isEqualTo("15m");
                });
    }

    @Test
    @DisplayName("Should instantiate custom-configured strategies across both 15m and 5m timeframes")
    void shouldInstantiateConfiguredStrategiesAcrossTimeframes() {
        ConfiguredStrategy oracle = service.instantiateStrategy("OraclePulseLockStrategy", Map.of(
                "minTauMs", 3000,
                "maxRiskPerMarketUsd", 500,
                "timeframeCode", "15m"
        ));
        assertThat(oracle.strategy()).isInstanceOf(OraclePulseLockStrategy.class);
        assertThat(((OraclePulseLockStrategy) oracle.strategy()).getConfig().minTauMs()).isEqualTo(3000L);
        assertThat(((OraclePulseLockStrategy) oracle.strategy()).getConfig().maxRiskPerMarketUsd()).isEqualTo(500.0);
        assertThat(oracle.appliedOverrides())
                .containsEntry("minTauMs", 3000L)
                .containsEntry("maxRiskPerMarketUsd", 500.0)
                .doesNotContainKey("timeframeCode");

        ConfiguredStrategy v4 = service.instantiateStrategy("UtterParameciumStrategyV4", Map.of(
                "allowDirectionFlip", true,
                "minEdgeMc", 35
        ));
        assertThat(v4.strategy()).isInstanceOf(UtterParameciumStrategyV4.class);
        assertThat(((UtterParameciumStrategyV4) v4.strategy()).getConfig().allowDirectionFlip()).isTrue();
        assertThat(((UtterParameciumStrategyV4) v4.strategy()).getConfig().minEdgeMc()).isEqualTo(35);

        ConfiguredStrategy pricing = service.instantiateStrategy("PricingModelStrategy", Map.of(
                "minNetEdgeMc", 55
        ));
        assertThat(((PricingModelStrategy) pricing.strategy()).getConfig().minNetEdgeMc()).isEqualTo(55);

        ConfiguredStrategy round = service.instantiateStrategy("RoundMainstreamStrategy", Map.of(
                "minEffectiveSweepShares", 2500
        ));
        assertThat(((RoundMainstreamStrategy) round.strategy()).getConfig().minEffectiveSweepShares()).isEqualTo(2500);

        // Verify all 9 strategies instantiate cleanly for 5m, including RoundMainstream maxTauMs auto-adaptation (< 300s)
        for (StrategyMetadata meta : service.listStrategies()) {
            ConfiguredStrategy fiveMin = service.instantiateStrategy(meta.name(), Timeframe.FIVE_MINUTES, Map.of());
            assertThat(fiveMin.strategy().getTimeframe()).isEqualTo(Timeframe.FIVE_MINUTES);
        }
        ConfiguredStrategy round5m = service.instantiateStrategy("RoundMainstreamStrategy", Timeframe.FIVE_MINUTES, Map.of());
        assertThat(((RoundMainstreamStrategy) round5m.strategy()).getConfig().maxTauMs()).isLessThan(300_000L);
    }

    @Test
    @DisplayName("Should adapt maxTauMs consistently for 5m and 15m timeframes")
    void shouldAdaptMaxTauMsForTargetTimeframe() {
        assertThat(StrategyParameterService.adaptMaxTauMs(865_000L, Timeframe.FIVE_MINUTES)).isEqualTo(285_000L);
        assertThat(StrategyParameterService.adaptMaxTauMs(420_000L, Timeframe.FIVE_MINUTES)).isEqualTo(285_000L);
        assertThat(StrategyParameterService.adaptMaxTauMs(300_000L, Timeframe.FIVE_MINUTES)).isEqualTo(285_000L);
        assertThat(StrategyParameterService.adaptMaxTauMs(175_000L, Timeframe.FIVE_MINUTES)).isEqualTo(175_000L);
        assertThat(StrategyParameterService.adaptMaxTauMs(64_000L, Timeframe.FIVE_MINUTES)).isEqualTo(64_000L);
        assertThat(StrategyParameterService.adaptMaxTauMs(865_000L, Timeframe.FIFTEEN_MINUTES)).isEqualTo(865_000L);
        assertThat(StrategyParameterService.adaptMaxTauMs(865_000L, null)).isEqualTo(865_000L);
    }

    @Test
    @DisplayName("Should fail fast on unknown strategy parameter or violated config invariant")
    void shouldFailFastOnInvalidParameterOrInvariant() {
        assertThatThrownBy(() -> service.instantiateStrategy("OraclePulseLockStrategy", Map.of("nonExistentParam", 42)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unknown strategy parameter");

        assertThatThrownBy(() -> service.instantiateStrategy("OraclePulseLockStrategy", Map.of("minTauMs", "not-a-number")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("expects a long integer");

        // Violates minTauMs >= 500 invariant in OraclePulseLockStrategyConfig
        assertThatThrownBy(() -> service.instantiateStrategy("OraclePulseLockStrategy", Map.of("minTauMs", 100)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Tau window");

        // Explicit 5m maxTauMs >= 300s must still fail fast
        assertThatThrownBy(() -> service.instantiateStrategy(
                "RoundMainstreamStrategy", Timeframe.FIVE_MINUTES, Map.of("maxTauMs", 450_000L)))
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
