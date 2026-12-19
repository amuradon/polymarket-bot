package cz.polymarket.bot.strategy;

import cz.polymarket.bot.domain.OrderBookQuote;
import cz.polymarket.bot.domain.Timeframe;
import cz.polymarket.bot.engine.CoreTradingEngine;
import cz.polymarket.bot.engine.OpenOrder;
import cz.polymarket.bot.engine.OrderExecutionGateway;
import cz.polymarket.bot.engine.SimulatedClobExecutionEngine;
import cz.polymarket.bot.indicators.FastSpotMicroIndicator;
import cz.polymarket.bot.indicators.FastSpotMicroIndicatorConfig;
import cz.polymarket.bot.indicators.FastSpotMicroListener;
import cz.polymarket.bot.indicators.SpotFlowToxicityIndicator;
import cz.polymarket.bot.indicators.SpotFlowToxicityIndicatorConfig;
import cz.polymarket.bot.indicators.SpotFlowToxicityListener;
import cz.polymarket.bot.indicators.SpotTwapIndicator;
import cz.polymarket.bot.indicators.SpotTwapListener;
import cz.polymarket.bot.indicators.SpotVolatilityIndicator;
import cz.polymarket.bot.indicators.SpotVolatilityIndicatorConfig;
import cz.polymarket.bot.indicators.SpotVolatilityIndicatorListener;
import cz.polymarket.bot.orderbook.PolymarketOrderBook;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

/**
 * Deterministic synthetic unit tests for {@link ParameciumMakerStrategy} and {@link ParameciumMakerStrategyConfig}.
 */
class ParameciumMakerStrategyTest {

    private static final String UP_TOKEN = "UP";
    private static final String DOWN_TOKEN = "DOWN";

    private record EngineFixture(CoreTradingEngine engine, SimulatedClobExecutionEngine sim) {}

    private record ScheduledAction(long ts, long seq, Runnable action) {}

    @Test
    void shouldIntrospectParametersBindOnlyRequiredIndicatorsAndValidateConfigFailFast() {
        ParameciumMakerStrategy defaultStrategy = new ParameciumMakerStrategy(ParameciumMakerStrategyConfig.defaults());
        assertThat(defaultStrategy.getName()).isEqualTo("ParameciumMakerStrategy");
        assertThat(defaultStrategy.getTimeframe()).isEqualTo(Timeframe.FIVE_MINUTES);
        assertThat(defaultStrategy.createInstance()).isNotSameAs(defaultStrategy);

        assertThat(defaultStrategy.usesIndicatorListener(FastSpotMicroListener.class)).isTrue();
        assertThat(defaultStrategy.usesIndicatorListener(SpotVolatilityIndicatorListener.class)).isTrue();
        assertThat(defaultStrategy.usesIndicatorListener(SpotTwapListener.class)).isFalse();
        assertThat(defaultStrategy.usesIndicatorListener(SpotFlowToxicityListener.class)).isTrue();

        StrategyParameterService paramService = new StrategyParameterService(
                new StrategyRegistry(Map.of(defaultStrategy.getName(), defaultStrategy)));
        StrategyMetadata meta = paramService.getStrategyMetadata("ParameciumMakerStrategy");

        assertThat(meta.name()).isEqualTo("ParameciumMakerStrategy");
        assertThat(meta.timeframe()).isEqualTo("5m");
        assertThat(meta.parameters()).anyMatch(p -> "lotShares".equals(p.name())
                && Integer.valueOf(15).equals(p.defaultValue()) && p.keyParam());
        assertThat(meta.parameters()).anyMatch(p -> "ladderLevels".equals(p.name())
                && Integer.valueOf(4).equals(p.defaultValue()) && p.keyParam());
        assertThat(meta.parameters()).anyMatch(p -> "maxNetImbalanceShares".equals(p.name())
                && Integer.valueOf(60).equals(p.defaultValue()) && p.keyParam());
        assertThat(meta.parameters()).anyMatch(p -> "baseEdgeMargin".equals(p.name())
                && Double.valueOf(0.012).equals(p.defaultValue()) && p.keyParam());
        assertThat(meta.parameters()).anyMatch(p -> "gammaEdgeMargin".equals(p.name())
                && Double.valueOf(0.030).equals(p.defaultValue()) && p.keyParam());
        assertThat(meta.parameters()).anyMatch(p -> "bboGammaOffsetCents".equals(p.name())
                && Double.valueOf(1.0).equals(p.defaultValue()) && p.keyParam());
        assertThat(meta.parameters()).anyMatch(p -> "impulseStepSigmaMult".equals(p.name())
                && Double.valueOf(2.5).equals(p.defaultValue()) && p.keyParam());
        assertThat(meta.parameters()).anyMatch(p -> "overweightEdgeSkew".equals(p.name())
                && Double.valueOf(0.075).equals(p.defaultValue()) && p.keyParam());
        assertThat(meta.parameters()).anyMatch(p -> "underweightEdgeSkew".equals(p.name())
                && Double.valueOf(0.030).equals(p.defaultValue()) && p.keyParam());
        assertThat(meta.parameters()).anyMatch(p -> "inventoryBboSkewCents".equals(p.name())
                && Double.valueOf(0.0).equals(p.defaultValue()) && p.keyParam());
        assertThat(meta.parameters()).anyMatch(p -> "minSigma1sBps".equals(p.name())
                && Double.valueOf(0.28).equals(p.defaultValue()) && p.keyParam());
        assertThat(meta.parameters()).anyMatch(p -> "twapEffectiveLagSec".equals(p.name())
                && Double.valueOf(40.0).equals(p.defaultValue()) && p.keyParam());
        assertThat(meta.parameters()).anyMatch(p -> "sigmaFloorTwapUsd".equals(p.name())
                && Double.valueOf(0.75).equals(p.defaultValue()) && p.keyParam());
        assertThat(meta.parameters()).anyMatch(p -> "binanceQuoteLeadWeight".equals(p.name())
                && Double.valueOf(0.65).equals(p.defaultValue()) && p.keyParam());
        assertThat(meta.parameters()).anyMatch(p -> "binanceCancelLeadWeight".equals(p.name())
                && Double.valueOf(1.00).equals(p.defaultValue()) && p.keyParam());
        assertThat(meta.parameters()).anyMatch(p -> "toxicFlowEdgeSkew".equals(p.name())
                && Double.valueOf(0.0).equals(p.defaultValue()) && p.keyParam());
        assertThat(meta.parameters()).anyMatch(p -> "minQuotePrice".equals(p.name())
                && Double.valueOf(0.01).equals(p.defaultValue()));
        assertThat(meta.parameters()).anyMatch(p -> "maxQuotePrice".equals(p.name())
                && Double.valueOf(0.99).equals(p.defaultValue()));
        assertThat(meta.parameters()).anyMatch(p -> "marketMidWeight".equals(p.name())
                && Double.valueOf(0.25).equals(p.defaultValue()) && p.keyParam());
        assertThat(meta.parameters()).anyMatch(p -> "maxOverMidMargin".equals(p.name())
                && Double.valueOf(0.060).equals(p.defaultValue()) && p.keyParam());
        assertThat(meta.parameters()).anyMatch(p -> "obiMicropriceScale".equals(p.name())
                && Double.valueOf(0.050).equals(p.defaultValue()) && p.keyParam());
        assertThat(meta.parameters()).anyMatch(p -> "cancelStrandedAbovePeerBid".equals(p.name())
                && Boolean.FALSE.equals(p.defaultValue()) && p.keyParam());
        assertThat(meta.parameters()).noneMatch(p -> p.name().startsWith("peerExodus"));
        assertThat(defaultStrategy.requiresAllBookMutations()).isFalse();

        ParameciumMakerStrategy zeroFlowStrategy = (ParameciumMakerStrategy) paramService.instantiateStrategy(
                "ParameciumMakerStrategy",
                Map.of(
                        "binanceQuoteLeadWeight", 0.0,
                        "binanceCancelLeadWeight", 0.0,
                        "toxicFlowEdgeSkew", 0.0)).strategy();
        assertThat(zeroFlowStrategy.usesIndicatorListener(SpotFlowToxicityListener.class)).isFalse();
        assertThat(zeroFlowStrategy.requiresAllBookMutations()).isFalse();

        StrategyParameterService.ConfiguredStrategy custom = paramService.instantiateStrategy(
                "ParameciumMakerStrategy",
                Map.of(
                        "lotShares", 20,
                        "ladderLevels", 3,
                        "maxNetImbalanceShares", 120,
                        "gammaEdgeMargin", 0.025,
                        "bboGammaOffsetCents", 2.0,
                        "impulseStepSigmaMult", 1.75,
                        "overweightEdgeSkew", 0.030,
                        "underweightEdgeSkew", 0.020,
                        "inventoryBboSkewCents", 1.5,
                        "twapEffectiveLagSec", 32.5));
        ParameciumMakerStrategy customInst = (ParameciumMakerStrategy) custom.strategy();
        assertThat(customInst.getConfig().lotShares()).isEqualTo(20);
        assertThat(customInst.getConfig().ladderLevels()).isEqualTo(3);
        assertThat(customInst.getConfig().maxNetImbalanceShares()).isEqualTo(120);
        assertThat(customInst.getConfig().gammaEdgeMargin()).isEqualTo(0.025);
        assertThat(customInst.getConfig().bboGammaOffsetCents()).isEqualTo(2.0);
        assertThat(customInst.getConfig().impulseStepSigmaMult()).isEqualTo(1.75);
        assertThat(customInst.getConfig().overweightEdgeSkew()).isEqualTo(0.030);
        assertThat(customInst.getConfig().underweightEdgeSkew()).isEqualTo(0.020);
        assertThat(customInst.getConfig().inventoryBboSkewCents()).isEqualTo(1.5);
        assertThat(customInst.getConfig().twapEffectiveLagSec()).isEqualTo(32.5);

        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("lotShares", 4)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("overweightEdgeSkew", -0.01)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("overweightEdgeSkew", 0.21)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("underweightEdgeSkew", -0.01)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("underweightEdgeSkew", 0.30)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("inventoryBboSkewCents", -0.1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("inventoryBboSkewCents", 6.1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("twapEffectiveLagSec", -0.5)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("twapEffectiveLagSec", 58.5)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("minSigma1sBps", 0.0)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("minSigma1sBps", 25.0)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("sigmaFloorTwapUsd", 0.01)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("sigmaFloorTwapUsd", 55.0)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("gammaEdgeMargin", -0.001)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("bboGammaOffsetCents", -0.5)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("impulseStepSigmaMult", -0.1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("impulseStepSigmaMult", 0.05)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("ladderLevels", 0)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("ladderLevels", 5)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("maxNetImbalanceShares", 10)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("keepEdgeMargin", 0.020)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("minQuotePrice", 0.55, "maxQuotePrice", 0.50)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("maxTauMs", 305_000L)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("binanceQuoteLeadWeight", -0.01)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("binanceQuoteLeadWeight", 1.01)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("binanceCancelLeadWeight", -0.01)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("binanceCancelLeadWeight", 1.51)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("toxicFlowEdgeSkew", -0.001)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("toxicFlowEdgeSkew", 0.25)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("marketMidWeight", -0.01)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("marketMidWeight", 1.01)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("maxOverMidMargin", 0.004)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("maxOverMidMargin", 1.01)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("obiMicropriceScale", -0.01)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("obiMicropriceScale", 0.11)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void shouldEnforceOpeningGateQuoteTwoSidedLadderCancelAtCutoffAndRolloverAcross5mCandles() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        ParameciumMakerStrategy strategy = new ParameciumMakerStrategy(ParameciumMakerStrategyConfig.defaults());
        EngineFixture fx = createImmediateFixture(book, strategy, 10_000.0);
        CoreTradingEngine engine = fx.engine();

        long c1StartSec = 1_796_515_200L;
        long c1StartMs = c1StartSec * 1_000L;
        long c1EndSec = c1StartSec + 300L;
        long c1EndMs = c1EndSec * 1_000L;

        engine.beginCandleCycle(c1StartSec, c1EndSec, 50_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(c1StartMs, "btcusd", "chainlink", 50_000.0, 60, c1StartMs);

        // 1. At T+1s (tau = 299s > maxTauMs = 298s): opening gate blocks quoting
        long t1s = c1StartMs + 1_000L;
        engine.onPolyBoltCryptoPrice(t1s, "btcusd", "chainlink", 50_000.0, t1s);
        engine.onCoinbaseUsdTrade(t1s, 50_000.0, 0.5, true);
        setBook(book, t1s, 4900, 5100, 4900, 5100);
        engine.onOrderBookUpdated(t1s);
        assertThat(engine.getOpenOrderCount()).isZero();

        // 2. At T+5s (tau = 295s <= 298s): spot == strike -> P_fair = 0.50 on both UP and DOWN (peak ATM Gamma = 1.0).
        long t5s = c1StartMs + 5_000L;
        engine.onPolyBoltCryptoPrice(t5s, "btcusd", "chainlink", 50_000.0, t5s);
        engine.onCoinbaseUsdTrade(t5s, 50_000.0, 0.5, true);
        setBook(book, t5s, 4900, 5100, 4900, 5100);
        engine.onOrderBookUpdated(t5s);

        ParameciumMakerStrategyConfig d = strategy.getConfig();
        long expectedTopCent = Math.min(
                (int) Math.floor((0.50 - (d.baseEdgeMargin() + d.gammaEdgeMargin())) * 100.0 + 1e-9),
                49 - (int) Math.round(d.bboGammaOffsetCents()));
        long expectedSecondCent = expectedTopCent - d.ladderStepCents();
        int expectedAtmRungsPerSide = Math.min(
                d.ladderLevels(),
                (int) (expectedTopCent - (49 - d.maxBidOffsetCents())) / d.ladderStepCents() + 1);

        List<OpenOrder> openOrders = engine.getOpenOrders();
        assertThat(openOrders).hasSize(expectedAtmRungsPerSide * 2);
        assertThat(openOrders).allMatch(o -> o.isBuy() && o.orderType() == OrderType.GTC_POST_ONLY && o.originalShares() == d.lotShares());
        assertThat(openOrders.stream().filter(o -> o.side() == TradeDirection.UP)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList())
                .contains(expectedTopCent, expectedSecondCent);
        assertThat(openOrders.stream().filter(o -> o.side() == TradeDirection.DOWN)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList())
                .contains(expectedTopCent, expectedSecondCent);

        // 3. At T+296s (tau = 4s < minTauMs = 5s): end-of-candle cutoff cancels all resting orders
        long t296s = c1StartMs + 296_000L;
        engine.onCoinbaseUsdTrade(t296s, 50_000.0, 0.5, true);
        setBook(book, t296s, 4900, 5100, 4900, 5100);
        engine.onOrderBookUpdated(t296s);
        assertThat(engine.getOpenOrderCount()).isZero();

        // 4. Seamless rollover into Candle 2 (distinct Polymarket token IDs) without calling strategy.reset()
        engine.onPolyBoltCryptoTwap60s(c1EndMs, "btcusd", "chainlink", 50_100.0, 60, c1EndMs);
        engine.beginCandleCycle(c1EndSec, c1EndSec + 300L, 50_100.0, "UP-C2", "DOWN-C2", true);

        long c2t10s = c1EndMs + 10_000L;
        engine.onPolyBoltCryptoPrice(c2t10s, "btcusd", "chainlink", 50_100.0, c2t10s);
        engine.onCoinbaseUsdTrade(c2t10s, 50_100.0, 0.5, true);
        setBook(book, c2t10s, 4900, 5100, 4900, 5100);
        engine.onOrderBookUpdated(c2t10s);
        assertThat(engine.getOpenOrderCount()).isEqualTo(expectedAtmRungsPerSide * 2);
    }

    @Test
    void shouldIntegrateElapsedChainlinkTicksInsideFinal60sTwapLockInWindow() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        ParameciumMakerStrategy strategy = new ParameciumMakerStrategy(ParameciumMakerStrategyConfig.defaults());
        EngineFixture fx = createImmediateFixture(book, strategy, 10_000.0);
        CoreTradingEngine engine = fx.engine();

        long cStartSec = 1_796_515_500L;
        long cStartMs = cStartSec * 1_000L;
        long cEndMs = (cStartSec + 300L) * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 300L, 50_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 50_000.0, 60, cStartMs);

        // Feed 45 seconds of Chainlink ticks inside [tEnd - 60s, tEnd - 15s] strongly above strike (+40 USD)
        long twapStartMs = cEndMs - 60_000L;
        for (long ts = twapStartMs; ts <= cEndMs - 15_000L; ts += 1_000L) {
            engine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 50_040.0, ts);
            engine.onCoinbaseUsdTrade(ts, 50_040.0, 0.5, true);
        }

        // At tau = 15s, even if instantaneous CEX spot dips slightly below strike to 49,990 (-10 USD),
        // 75% of the 60s TWAP is already banked at +40 USD -> projected TWAP = 0.75*(+40) + 0.25*(-10) = +27.5 USD >> 0!
        long tEval = cEndMs - 15_000L;
        engine.onCoinbaseUsdTrade(tEval + 100L, 49_990.0, 0.5, false);
        assertThat(strategy.getLastModelProbabilityUp()).isGreaterThan(0.95);
    }

    @Test
    void shouldPreserveQueueUnderHysteresisAndSerializeInFlightCancellationsWithoutDuplicateOrders() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        ParameciumMakerStrategy strategy = new ParameciumMakerStrategy(ParameciumMakerStrategyConfig.defaults());
        PriorityQueue<ScheduledAction> pq = new PriorityQueue<>(
                Comparator.comparingLong(ScheduledAction::ts).thenComparingLong(ScheduledAction::seq));
        final long[] seqGen = {0L};

        SpotTwapIndicator twap = new SpotTwapIndicator();
        FastSpotMicroIndicator fastMicro = new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults());
        SpotVolatilityIndicator spotVol = new SpotVolatilityIndicator(SpotVolatilityIndicatorConfig.defaults(), fastMicro);
        CoreTradingEngine engine = new CoreTradingEngine(book, List.of(twap, fastMicro, spotVol), strategy, "BTCUSDT", 10_000.0);
        // 7ms static network + 286ms maker CLOB queue => 300ms round-trip ack/cancel latency
        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 100L, 286L, 0L);
        sim.bind((targetTs, action) -> pq.add(new ScheduledAction(targetTs, ++seqGen[0], action)), engine::onExecutionReport);
        engine.setExecutionGateway(sim);

        long cStartSec = 1_796_515_800L;
        long cStartMs = cStartSec * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 300L, 50_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 50_000.0, 60, cStartMs);

        long t10s = cStartMs + 10_000L;
        engine.onPolyBoltCryptoPrice(t10s, "btcusd", "chainlink", 50_000.0, t10s);
        engine.onCoinbaseUsdTrade(t10s, 50_000.0, 0.5, true);
        setBook(book, t10s, 4900, 5100, 4900, 5100);
        engine.onOrderBookUpdated(t10s);
        drainScheduled(pq, engine, t10s + 400L);

        int maxSlotsTotal = strategy.getConfig().ladderLevels() * 2;
        List<String> initialIds = engine.getOpenOrders().stream().map(OpenOrder::clientOrderId).sorted().toList();
        assertThat(initialIds).hasSize(6);

        // 1. Tiny spot wiggle (+0.08 USD -> < 0.2c fair value change): queue-preserving hysteresis keeps exact same order IDs!
        long t11s = cStartMs + 11_000L;
        engine.onCoinbaseUsdTrade(t11s, 50_000.08, 0.5, true);
        setBook(book, t11s, 4900, 5100, 4900, 5100);
        engine.onOrderBookUpdated(t11s);
        drainScheduled(pq, engine, t11s + 50L);
        List<String> afterWiggleIds = engine.getOpenOrders().stream().map(OpenOrder::clientOrderId).sorted().toList();
        assertThat(afterWiggleIds).isEqualTo(initialIds);

        // 2. Large upward BTC jump (+80 USD) shifts UP fair value sharply higher and DOWN sharply lower:
        // While cancel is still in flight (before +300ms cancel ack), intermediate spot ticks MUST NOT duplicate slots!
        long t12s = cStartMs + 12_000L;
        engine.onPolyBoltCryptoPrice(t12s, "btcusd", "chainlink", 50_080.0, t12s);
        engine.onCoinbaseUsdTrade(t12s, 50_080.0, 1.0, true);
        setBook(book, t12s, 6800, 7000, 3000, 3200);
        engine.onOrderBookUpdated(t12s);

        // 100ms later (cancel still in flight!), another quote arrives -> must NOT exceed total configured slots
        long t12_1s = t12s + 100L;
        drainScheduled(pq, engine, t12_1s);
        engine.onCoinbaseUsdTrade(t12_1s, 50_081.0, 0.5, true);
        setBook(book, t12_1s, 6800, 7000, 3000, 3200);
        engine.onOrderBookUpdated(t12_1s);
        assertThat(engine.getOpenOrderCount()).isLessThanOrEqualTo(maxSlotsTotal);

        // Once in-flight cancel completes (+400ms), strategy cleanly places the repriced 4-rung UP ladder!
        drainScheduled(pq, engine, t12s + 800L);
        assertThat(engine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.UP).count())
                .isBetween(3L, (long) strategy.getConfig().ladderLevels());
        assertThat(engine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.UP).allMatch(o -> o.limitPrice() >= 0.60)).isTrue();

        // Verify CANCEL_REJECTED report gracefully clears cancelPending flag
        OpenOrder sampleUp = engine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.UP).findFirst().orElseThrow();
        strategy.onExecutionReport(new ExecutionReport(
                sampleUp.clientOrderId(), "ex-1", "CANCEL_REJECTED", BigDecimal.ZERO, BigDecimal.ZERO, t12s + 900L, "race", false));
        assertThat(engine.getOpenOrders()).anyMatch(o -> o.clientOrderId().equals(sampleUp.clientOrderId()));
    }

    @Test
    void shouldEnforce150ShareNetImbalanceCapAndResumeOnceOppositeSideFillsHoldingAllToExpiry() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        ParameciumMakerStrategyConfig cfg = new ParameciumMakerStrategyConfig(
                "5m", 5_000L, 298_000L, 5_000L, 500L,
                0.02, 0.98, 0.012, 0.004, 0.020, 2.0, 1.50,
                0.0, 0.0, 0.0,
                6, 25, 2, 1, 150, 0.65, 40.0, 0.50,
                0.0, 0.0, 0.0,
                0.0, 1.0, 0.0,
                true,
                "pm-updown", UP_TOKEN, DOWN_TOKEN);
        ParameciumMakerStrategy strategy = new ParameciumMakerStrategy(cfg);
        EngineFixture fx = createImmediateFixture(book, strategy, 10_000.0);
        CoreTradingEngine engine = fx.engine();
        SimulatedClobExecutionEngine sim = fx.sim();

        long cStartSec = 1_796_516_100L;
        long cStartMs = cStartSec * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 300L, 50_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 50_000.0, 60, cStartMs);

        // Sweep 3 waves of 2x25 = 50 UP shares (total 150 UP shares, 0 DOWN shares -> net imbalance = +150!)
        for (int wave = 0; wave < 3; wave++) {
            long ts = cStartMs + 10_000L + wave * 2_000L;
            engine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 50_000.0, ts);
            engine.onCoinbaseUsdTrade(ts, 50_000.0, 0.5, true);
            setBook(book, ts, 4900, 5100, 4900, 5100);
            engine.onOrderBookUpdated(ts);

            // Aggressor sells UP down to 0.45, filling our 0.46 and 0.45 UP maker orders (50 shares per wave)
            sim.onLastTrade(true, false, 4600, 100.0, ts + 100L, ts + 100L);
            sim.onLastTrade(true, false, 4500, 100.0, ts + 150L, ts + 150L);
        }

        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(150.0, within(1e-6));
        assertThat(engine.getOpenShares(TradeDirection.DOWN)).isCloseTo(0.0, within(1e-6));

        // At +150 net UP imbalance, UP side MUST have 0 resting orders while DOWN side keeps quoting 2 x 25 shares!
        long tCheck = cStartMs + 20_000L;
        setBook(book, tCheck, 4900, 5100, 4900, 5100);
        engine.onOrderBookUpdated(tCheck);
        assertThat(engine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.UP)).isEmpty();
        assertThat(engine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.DOWN))
                .hasSize(strategy.getConfig().ladderLevels());

        // Now fill 1 rung (25 shares) on DOWN -> net UP imbalance drops from +150 to +125 (25 shares headroom unlocked on UP!)
        sim.onLastTrade(false, false, 4600, 100.0, tCheck + 200L, tCheck + 200L);
        assertThat(engine.getOpenShares(TradeDirection.DOWN)).isCloseTo(25.0, within(1e-6));

        long tResume = cStartMs + 22_000L;
        setBook(book, tResume, 4900, 5100, 4900, 5100);
        engine.onOrderBookUpdated(tResume);
        List<OpenOrder> resumedUp = engine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.UP).toList();
        assertThat(resumedUp).hasSize(1);
        assertThat(resumedUp.getFirst().originalShares()).isCloseTo(25.0, within(1e-6));

        // Resolve candle at expiry: 100% of shares settle via Expiry Settlement (0 SELL orders ever submitted)
        engine.resolveCandle(TradeDirection.UP, 50_010.0, (cStartSec + 300L) * 1_000L);
        assertThat(engine.getCompletedTradesHistory()).isNotEmpty();
        assertThat(engine.getCompletedTradesHistory()).noneMatch(t -> t.exitReason().toLowerCase().contains("sell"));
    }

    @Test
    void shouldRejectPreCandleSeedRollbackPreserveClosingBoundaryProbAndCancelExposedBidsOnStaleBook() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        ParameciumMakerStrategy strategy = new ParameciumMakerStrategy(ParameciumMakerStrategyConfig.defaults());
        EngineFixture fx = createImmediateFixture(book, strategy, 10_000.0);
        CoreTradingEngine engine = fx.engine();

        long c1StartSec = 1_796_517_000L;
        long c1StartMs = c1StartSec * 1_000L;
        long c1EndSec = c1StartSec + 300L;
        long c1EndMs = c1EndSec * 1_000L;

        engine.beginCandleCycle(c1StartSec, c1EndSec, 50_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.applyAuthoritativeTargetPrice(c1StartSec, 50_000.0, c1StartMs);

        // 1. Pre-candle seeded oracle/book timestamps (< c1StartMs) must NOT roll activeCandleStartMs backwards
        //    or wipe the locked authoritative target price.
        strategy.onPolymarketCryptoPrice(c1StartMs - 1_500L, "btcusd", "chainlink", 49_950.0, c1StartMs - 1_500L);
        strategy.onOrderBookQuote(new OrderBookQuote(0.51, 0.49, 0.50, 0.49, c1StartMs - 500L));

        long t10s = c1StartMs + 10_000L;
        engine.onPolyBoltCryptoPrice(t10s, "btcusd", "chainlink", 50_000.0, t10s);
        engine.onCoinbaseUsdTrade(t10s, 50_000.0, 0.5, true);
        setBook(book, t10s, 4900, 5100, 4900, 5100);
        engine.onOrderBookUpdated(t10s);
        assertThat(engine.getOpenOrderCount()).isEqualTo(6);

        // 2. Stale-book defensive cancel: 8 seconds pass with ZERO CLOB orderbook ticks (> maxQuoteAgeMs = 5s),
        //    and BTC drops sharply by -120 USD on CEX -> UP fair value collapses, so resting UP bids MUST be
        //    cancelled immediately without submitting new orders onto the stale book!
        long t18s = c1StartMs + 18_000L;
        engine.onCoinbaseUsdTrade(t18s, 49_880.0, 1.0, false);
        assertThat(engine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.UP)).isEmpty();
        assertThat(engine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.DOWN)).hasSize(3);

        // 3. Exact closing-boundary tick (ts == c1EndMs) must stay inside finishing candle and keep finite P_model(UP).
        engine.onPolyBoltCryptoPrice(c1EndMs, "btcusd", "chainlink", 49_880.0, c1EndMs);
        assertThat(strategy.getLastModelProbabilityUp()).isFinite().isLessThan(0.10);
    }

    @Test
    void shouldApplyGammaBboCushionInAtmQuoteAtBestBidInWingsAndStepUpOnlyOnFavorableImpulse() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        ParameciumMakerStrategyConfig cfg = new ParameciumMakerStrategyConfig(
                "5m", 5_000L, 298_000L, 5_000L, 500L,
                0.02, 0.98,
                0.012, 0.004,
                0.020, 2.0, 1.50,
                0.0, 0.0, 0.0,
                6, 25, 2, 1, 150,
                0.65, 40.0, 0.50,
                0.0, 0.0, 0.0,
                0.0, 1.0, 0.0,
                true,
                "pm-updown", UP_TOKEN, DOWN_TOKEN);
        ParameciumMakerStrategy strategy = new ParameciumMakerStrategy(cfg);
        EngineFixture fx = createImmediateFixture(book, strategy, 10_000.0);
        CoreTradingEngine engine = fx.engine();

        long cStartSec = 1_796_517_300L;
        long cStartMs = cStartSec * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 300L, 50_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.applyAuthoritativeTargetPrice(cStartSec, 50_000.0, cStartMs);

        // 1. ATM regime (P_fair = 0.50, 4*p*(1-p) = 1.0) with wide spread (bestBid = 48c, bestAsk = 53c) and zero impulse:
        //    fairBidCent = floor((0.50 - (0.012 + 0.020)) * 100) = 46c, bboCapCent = 48 - 2 = 46c -> quotes 46c & 45c (NOT above 48c!).
        long t10s = cStartMs + 10_000L;
        engine.onPolyBoltCryptoPrice(t10s, "btcusd", "chainlink", 50_000.0, t10s);
        engine.onCoinbaseUsdTrade(t10s, 50_000.0, 0.5, true);
        setBook(book, t10s, 4800, 5300, 4800, 5300);
        engine.onOrderBookUpdated(t10s);

        assertThat(engine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.UP)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList())
                .containsExactlyInAnyOrder(46L, 45L);

        // 2. Favorable 2s BTC impulse (+36 USD across 3 CEX trades within 1.5s >> 1.5 * sig1s) with lagging UP bestBid = 52c, bestAsk = 62c:
        //    UP side unlocks +1c BBO improvement -> topCent = 53c (53c & 52c), while adverse DOWN side stays <= bestBid - offset!
        setBook(book, cStartMs + 10_600L, 5200, 6200, 3800, 4800);
        engine.onOrderBookUpdated(cStartMs + 10_600L);
        engine.onCoinbaseUsdTrade(cStartMs + 10_700L, 50_012.0, 0.8, true);
        engine.onCoinbaseUsdTrade(cStartMs + 11_100L, 50_024.0, 0.8, true);
        long t11_5s = cStartMs + 11_500L;
        engine.onPolyBoltCryptoPrice(t11_5s, "btcusd", "chainlink", 50_036.0, t11_5s);
        engine.onCoinbaseUsdTrade(t11_5s, 50_036.0, 1.0, true);
        engine.onOrderBookUpdated(t11_5s);

        List<Long> impulseUpCents = engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList();
        assertThat(impulseUpCents).contains(53L);
        List<Long> adverseDownCents = engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.DOWN)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList();
        assertThat(adverseDownCents).allMatch(c -> c <= 37L);

        // 3. After 3 seconds at flat 50,036.0 USD (2s impulse decays to 0 while P_fair(UP) holds steady),
        //    resting 53c UP order MUST preserve FIFO queue priority and NOT self-cancel!
        long t14_6s = cStartMs + 14_600L;
        engine.onCoinbaseUsdTrade(t14_6s, 50_036.0, 0.5, true);
        setBook(book, t14_6s, 5200, 6200, 3800, 4800);
        engine.onOrderBookUpdated(t14_6s);
        assertThat(engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList()).contains(53L);

        // 4. Deep ITM wing at tau = 50s (spot at 50,120 USD -> P_fair(UP) > 0.99, 4*p*(1-p) < 0.04 -> round(2.0 * g) == 0c)
        //    with zero recent impulse: UP quotes directly at bestBid = 93c (93c & 92c)!
        long t246s = cStartMs + 246_000L;
        engine.onPolyBoltCryptoPrice(t246s, "btcusd", "chainlink", 50_120.0, t246s);
        engine.onCoinbaseUsdTrade(t246s, 50_120.0, 0.5, true);
        long t250s = cStartMs + 250_000L;
        engine.onPolyBoltCryptoPrice(t250s, "btcusd", "chainlink", 50_120.0, t250s);
        engine.onCoinbaseUsdTrade(t250s, 50_120.0, 0.5, true);
        setBook(book, t250s, 9300, 9600, 400, 700);
        engine.onOrderBookUpdated(t250s);
        assertThat(engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList()).contains(93L, 92L);
    }

    @Test
    void shouldWidenOverweightSideAndTightenUnderweightPairingSideUnderAsymmetricInventorySkew() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        ParameciumMakerStrategyConfig cfg = new ParameciumMakerStrategyConfig(
                "5m", 5_000L, 298_000L, 5_000L, 200L,
                0.02, 0.98,
                0.012, 0.004,
                0.030, 1.0, 0.50,
                0.040, 0.030, 2.0,
                6, 25, 2, 1, 100,
                0.65, 40.0, 0.50,
                0.0, 0.0, 0.0,
                0.0, 1.0, 0.0,
                true,
                "pm-updown", UP_TOKEN, DOWN_TOKEN);
        ParameciumMakerStrategy strategy = new ParameciumMakerStrategy(cfg);
        EngineFixture fx = createImmediateFixture(book, strategy, 10_000.0);
        CoreTradingEngine engine = fx.engine();
        SimulatedClobExecutionEngine sim = fx.sim();

        long cStartSec = 1_796_517_600L; // exact 5m boundary
        long cStartMs = cStartSec * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 300L, 50_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.applyAuthoritativeTargetPrice(cStartSec, 50_000.0, cStartMs);

        // 1. Balanced inventory (0 / 0, u = 0.0): P_fair = 0.50, bestBid = 48c, bestAsk = 52c.
        //    effectiveBaseEdge = 0.012 + 0.030 = 0.042 -> fairBidCent = 45c, bboCapCent = 48 - 1 = 47c -> [45c, 44c] on both sides!
        long t10s = cStartMs + 10_000L;
        engine.onPolyBoltCryptoPrice(t10s, "btcusd", "chainlink", 50_000.0, t10s);
        engine.onCoinbaseUsdTrade(t10s, 50_000.0, 0.5, true);
        setBook(book, t10s, 4800, 5200, 4800, 5200);
        engine.onOrderBookUpdated(t10s);

        assertThat(engine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.UP)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList()).containsExactlyInAnyOrder(45L, 44L);
        assertThat(engine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.DOWN)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList()).containsExactlyInAnyOrder(45L, 44L);

        // 2. Fill 50 UP shares (2 rungs @ 45c & 44c) -> openUp = 50, openDown = 0 (u_Up = +0.50, u_Down = -0.50).
        sim.onLastTrade(true, false, 4500, 100.0, t10s + 100L, t10s + 100L);
        sim.onLastTrade(true, false, 4400, 100.0, t10s + 150L, t10s + 150L);

        long t11s = cStartMs + 11_000L;
        engine.onCoinbaseUsdTrade(t11s, 50_000.0, 0.5, true);
        setBook(book, t11s, 4800, 5200, 4800, 5200);
        engine.onOrderBookUpdated(t11s);
        // At u_Up = +0.50 (ATM gamma = 1.0): UP effectiveBaseEdge = 0.042 + 0.020 = 0.062 -> fairBidCent = 43c (pushed down 2c from 45c!).
        // At u_Down = -0.50 (ATM gamma = 1.0): Step 2C weights underweightEdgeSkew by (1 - gamma) = 0.0 so ATM edge is NEVER
        //                    slashed below 0.042 (preventing falling-knife fills), keeping DOWN safely at [45c, 44c]!
        List<Long> skewedUpCents = engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList();
        List<Long> skewedDownCents = engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.DOWN)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList();
        assertThat(skewedUpCents).allMatch(c -> c <= 43L);
        assertThat(skewedDownCents).containsExactlyInAnyOrder(45L, 44L);

        // 2b. On a favorable upward 2s spot impulse (+30 USD) while UP is overweight (u_Up = +0.50, inventoryBboSkewCents = 2.0),
        //     overweightPenaltyCent = round(2.0 * 0.50) = 1c suppresses the +1c BBO step-up so UP stays <= bestBid (52c)!
        long t11_8s = cStartMs + 11_800L;
        engine.onPolyBoltCryptoPrice(t11_8s, "btcusd", "chainlink", 50_030.0, t11_8s);
        engine.onCoinbaseUsdTrade(t11_8s, 50_030.0, 1.0, true);
        setBook(book, t11_8s, 5200, 6200, 3800, 4800);
        engine.onOrderBookUpdated(t11_8s);
        assertThat(engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList()).allMatch(c -> c <= 52L);

        // 3. Verify zero self-cancel when effectiveBaseEdge hits the 0.0 floor under extreme underweight skew (u = -1.0 in low-Gamma wing).
        sim.onLastTrade(true, false, 5200, 100.0, t11_8s + 100L, t11_8s + 100L);
        sim.onLastTrade(true, false, 4200, 100.0, t11_8s + 150L, t11_8s + 150L);
        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(100.0, within(1e-6));

        long t250s = cStartMs + 250_000L;
        engine.onPolyBoltCryptoPrice(t250s, "btcusd", "chainlink", 49_880.0, t250s);
        engine.onCoinbaseUsdTrade(t250s, 49_880.0, 0.5, false);
        setBook(book, t250s, 400, 700, 9300, 9600);
        engine.onOrderBookUpdated(t250s);
        List<String> pairingIds = engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.DOWN)
                .map(OpenOrder::clientOrderId).sorted().toList();
        assertThat(pairingIds).isNotEmpty();

        // Subsequent stationary tick must retain the exact same pairing order IDs (keepEdge < baseEdge even at 0.0 floor!).
        long t251s = cStartMs + 251_000L;
        engine.onCoinbaseUsdTrade(t251s, 49_880.0, 0.5, false);
        setBook(book, t251s, 400, 700, 9300, 9600);
        engine.onOrderBookUpdated(t251s);
        List<String> pairingIdsAfter = engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.DOWN)
                .map(OpenOrder::clientOrderId).sorted().toList();
        assertThat(pairingIdsAfter).isEqualTo(pairingIds);
    }

    @Test
    void shouldSharpenLowVolatilityFairValueAndScaleWithTwapEffectiveLagSec() {
        long cStartSec = 1_796_517_900L; // exact 5m boundary
        long cStartMs = cStartSec * 1_000L;
        long tEvalMs = cStartMs + 140_000L; // tau = 160s

        // Compare high floor (0.65 bps -> $3.25/s at $50k) vs calibrated low-vol floor (0.28 bps -> $1.40/s at $50k)
        // and wider TWAP lag (20s -> tauEff=140s) vs sharper TWAP lag (45s -> tauEff=115s) when spot is -20 USD below strike.
        ParameciumMakerStrategy highFloor = new ParameciumMakerStrategy(new ParameciumMakerStrategyConfig(
                "5m", 5_000L, 298_000L, 5_000L, 200L, 0.02, 0.98,
                0.012, 0.004, 0.030, 1.0, 0.0, 0.075, 0.030, 0.0,
                6, 25, 2, 1, 100, 0.65, 40.0, 0.50, 0.0, 0.0, 0.0, 0.0, 1.0, 0.0, true, "pm-updown", UP_TOKEN, DOWN_TOKEN));
        ParameciumMakerStrategy lowFloorLag40 = new ParameciumMakerStrategy(new ParameciumMakerStrategyConfig(
                "5m", 5_000L, 298_000L, 5_000L, 200L, 0.02, 0.98,
                0.012, 0.004, 0.030, 1.0, 0.0, 0.075, 0.030, 0.0,
                6, 25, 2, 1, 100, 0.28, 40.0, 0.50, 0.0, 0.0, 0.0, 0.0, 1.0, 0.0, true, "pm-updown", UP_TOKEN, DOWN_TOKEN));
        ParameciumMakerStrategy lowFloorLag20 = new ParameciumMakerStrategy(new ParameciumMakerStrategyConfig(
                "5m", 5_000L, 298_000L, 5_000L, 200L, 0.02, 0.98,
                0.012, 0.004, 0.030, 1.0, 0.0, 0.075, 0.030, 0.0,
                6, 25, 2, 1, 100, 0.28, 20.0, 0.50, 0.0, 0.0, 0.0, 0.0, 1.0, 0.0, true, "pm-updown", UP_TOKEN, DOWN_TOKEN));

        for (ParameciumMakerStrategy s : List.of(highFloor, lowFloorLag40, lowFloorLag20)) {
            PolymarketOrderBook b = new PolymarketOrderBook();
            CoreTradingEngine eng = createImmediateFixture(b, s, 10_000.0).engine();
            eng.beginCandleCycle(cStartSec, cStartSec + 300L, 50_000.0, UP_TOKEN, DOWN_TOKEN, true);
            eng.applyAuthoritativeTargetPrice(cStartSec, 50_000.0, cStartMs);
            s.onSpotVolatility(tEvalMs, "BTCUSDT", 1.50, 12.0, 4.0);
            s.onPolymarketCryptoPrice(tEvalMs, "btcusd", "chainlink", 49_980.0, tEvalMs);
            s.onFastSpotMicro(tEvalMs, "BTCUSDT", 49_980.0, 0.0, 0.0);
            setBook(b, tEvalMs, 1500, 1800, 8200, 8500);
            eng.onOrderBookUpdated(tEvalMs);

            if (s == lowFloorLag40) {
                // With calibrated 0.28 bps floor, strategy accurately prices losing UP (< 12c) and quotes winning DOWN near 81-82c!
                assertThat(eng.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.UP)
                        .map(o -> Math.round(o.limitPrice() * 100.0)).toList()).allMatch(c -> c <= 12L);
                assertThat(eng.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.DOWN)
                        .map(o -> Math.round(o.limitPrice() * 100.0)).toList()).isNotEmpty();
            }
        }

        double pHighFloor = highFloor.getLastModelProbabilityUp();
        double pLowFloorLag20 = lowFloorLag20.getLastModelProbabilityUp();
        double pLowFloorLag40 = lowFloorLag40.getLastModelProbabilityUp();

        // High 0.65 bps floor compresses P_fair(UP) falsely toward 0.50 (> 0.28), whereas true 1.50 USD/s vol yields < 0.12!
        assertThat(pHighFloor).isGreaterThan(0.28);
        assertThat(pLowFloorLag20).isLessThan(0.15).isGreaterThan(pLowFloorLag40);
        assertThat(pLowFloorLag40).isLessThan(0.12);
    }

    @Test
    void shouldPreventLiveSelfSteppingOnImpulseReactToPeerEvacuationBehindOwnBidAndRespectCtfAskCeiling() {
        PolymarketOrderBook liveBook = new PolymarketOrderBook();
        liveBook.setMarketTokenIds(UP_TOKEN, DOWN_TOKEN);
        ParameciumMakerStrategyConfig cfg = new ParameciumMakerStrategyConfig(
                "5m", 5_000L, 298_000L, 5_000L, 200L,
                0.02, 0.98,
                0.012, 0.004,
                0.020, 1.0, 0.50,
                0.075, 0.030, 0.0,
                6, 10, 2, 1, 40,
                0.28, 40.0, 0.75,
                0.0, 0.0, 0.0,
                0.0, 1.0, 0.0,
                false,
                "pm-updown", UP_TOKEN, DOWN_TOKEN);
        ParameciumMakerStrategy strategy = new ParameciumMakerStrategy(cfg);

        SpotTwapIndicator twap = new SpotTwapIndicator();
        FastSpotMicroIndicator fastMicro = new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults());
        SpotVolatilityIndicator spotVol = new SpotVolatilityIndicator(SpotVolatilityIndicatorConfig.defaults(), fastMicro);
        CoreTradingEngine liveEngine = new CoreTradingEngine(
                liveBook, List.of(twap, fastMicro, spotVol), strategy, "BTCUSDT", 2_500.0);

        // Non-simulated LIVE gateway (isSimulated() == false) echoing resting orders onto the public /ws/market book!
        Map<String, OpenOrder> liveExchangeOrders = new java.util.HashMap<>();
        boolean[] deferCancelAck = {false};
        liveEngine.setExecutionGateway(new OrderExecutionGateway() {
            @Override
            public void executeOrder(
                    OrderCommand command, TradeDirection side, boolean isBuy,
                    int limitPriceMc, double normalizedShares, long submitTs) {
                liveEngine.onExecutionReport(new ExecutionReport(
                        command.clientOrderId(), "0x-" + command.clientOrderId(), "NEW",
                        command.price(), BigDecimal.ZERO, submitTs, "Resting", true), submitTs, 25L);
                int tick = limitPriceMc * 10;
                boolean isUp = side == TradeDirection.UP;
                double cur = liveBook.getRestingDepthAtTick(isUp, isBuy, tick);
                liveBook.applyTickDelta(isUp, isBuy, tick, cur + normalizedShares, submitTs);
                liveExchangeOrders.put(command.clientOrderId(), new OpenOrder(
                        command.clientOrderId(), "0x-" + command.clientOrderId(), side, isBuy,
                        command.orderType(), limitPriceMc * 1e-3, normalizedShares, 0.0, normalizedShares,
                        OpenOrder.OrderStatus.OPEN, submitTs));
            }

            @Override
            public void cancelOrder(String clientOrderId, String clobOrderId, long timestampMs) {
                if (deferCancelAck[0] && clientOrderId.contains("-u-")) {
                    return;
                }
                OpenOrder removed = liveExchangeOrders.remove(clientOrderId);
                if (removed != null) {
                    int tick = PolymarketOrderBook.priceToTick(removed.limitPrice());
                    boolean isUp = removed.side() == TradeDirection.UP;
                    double cur = liveBook.getRestingDepthAtTick(isUp, removed.isBuy(), tick);
                    liveBook.applyTickDelta(isUp, removed.isBuy(), tick, Math.max(0.0, cur - removed.remainingShares()), timestampMs);
                }
                liveEngine.onExecutionReport(new ExecutionReport(
                        clientOrderId, clobOrderId, "CANCELLED",
                        BigDecimal.ZERO, BigDecimal.ZERO, timestampMs, "Cancelled", false), timestampMs, 25L);
            }
        });

        long cStartSec = 1_796_518_200L; // exact 5m boundary
        long cStartMs = cStartSec * 1_000L;
        liveEngine.beginCandleCycle(cStartSec, cStartSec + 300L, 50_000.0, UP_TOKEN, DOWN_TOKEN, true);
        liveEngine.applyAuthoritativeTargetPrice(cStartSec, 50_000.0, cStartMs);

        // Seed initial peer-only wide-spread book: UP peer bid 48c (100 sh), UP peer ask 54c (100 sh); DOWN peer bid 46c, DOWN peer ask 52c
        long t10s = cStartMs + 10_000L;
        liveBook.applyTickDelta(true, true, 4800, 100.0, t10s);
        liveBook.applyTickDelta(true, false, 5400, 100.0, t10s);
        liveBook.applyTickDelta(false, true, 4600, 100.0, t10s);
        liveBook.applyTickDelta(false, false, 5200, 100.0, t10s);
        liveEngine.onPolyBoltCryptoPrice(t10s, "btcusd", "chainlink", 50_000.0, t10s);
        liveEngine.onCoinbaseUsdTrade(t10s, 50_000.0, 0.5, true);
        liveEngine.onOrderBookUpdated(t10s);

        // 1. Trigger a favorable +36 USD 2s upward CEX impulse across 3 direct-USD trades -> UP steps +1c above peer 48c to 49c (49c & 48c).
        //    Public /ws/market now reports raw bestBidUp = 0.49 (our own 10 sh order!) and raw bestAskDown = 0.51 (1.00 - 0.49).
        liveEngine.onCoinbaseUsdTrade(cStartMs + 10_300L, 50_012.0, 0.8, true);
        liveEngine.onCoinbaseUsdTrade(cStartMs + 10_600L, 50_024.0, 0.8, true);
        long t10_9s = cStartMs + 10_900L;
        liveEngine.onPolyBoltCryptoPrice(t10_9s, "btcusd", "chainlink", 50_036.0, t10_9s);
        liveEngine.onCoinbaseUsdTrade(t10_9s, 50_036.0, 1.0, true);
        liveEngine.onOrderBookUpdated(t10_9s);

        assertThat(liveEngine.getPeerBestBid(TradeDirection.UP)).isCloseTo(0.48, within(1e-9));
        assertThat(liveEngine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.UP)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList()).contains(49L);

        // 2. 300ms and 600ms later (cooldownReady == true, still inside the 2s favorable impulse, P_fair(UP) > 0.70!),
        //    strategy MUST still resolve peerBestBidUp == 48c and MUST NOT self-step to 50c -> 51c -> 52c!
        long t11_2s = cStartMs + 11_200L;
        liveEngine.onCoinbaseUsdTrade(t11_2s, 50_038.0, 0.8, true);
        liveEngine.onOrderBookUpdated(t11_2s);
        long t11_5s = cStartMs + 11_500L;
        liveEngine.onCoinbaseUsdTrade(t11_5s, 50_040.0, 0.8, true);
        liveEngine.onOrderBookUpdated(t11_5s);

        List<Long> liveUpCents = liveEngine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList();
        assertThat(liveUpCents).containsExactlyInAnyOrder(49L, 48L);

        // 3. Peer evacuation behind our solitary 49c top-of-book order where raw BBO AND 1c ask depths are 100% unchanged:
        //    Move peer UP bid to 46c (outside 1c depth of 49c) and fill our 48c slot so our 2nd UP slot re-anchors below 48c (<= 46c, also outside 1c of 49c).
        long t11_8s = cStartMs + 11_800L;
        liveBook.applyTickDelta(false, false, 5200, 0.0, t11_8s); // clear peer's complementary 52c DOWN ask (= 48c UP bid)
        for (OpenOrder upOrd : liveEngine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.UP).toList()) {
            if (Math.round(upOrd.limitPrice() * 100.0) == 48L) {
                liveBook.applyTickDelta(true, true, 4800, 0.0, t11_8s);
                liveBook.applyTickDelta(true, true, 4600, 100.0, t11_8s);
                liveEngine.onExecutionReport(new ExecutionReport(
                        upOrd.clientOrderId(), upOrd.clobOrderId(), "FILLED",
                        BigDecimal.valueOf(0.48), BigDecimal.valueOf(10), t11_8s, "Filled", true), t11_8s, 5L);
                liveExchangeOrders.remove(upOrd.clientOrderId());
            }
        }
        liveEngine.onOrderBookUpdated(t11_8s);
        assertThat(liveEngine.getPeerBestBid(TradeDirection.UP)).isCloseTo(0.46, within(1e-9));

        // During a stale-quote gap (t17s > 5s after t11.8s), fill our lower UP slot (< 48c, outside 1c of 49c -> depth1cDown stays 10.0!),
        // leaving slot 1 empty because book age > maxQuoteAgeMs.
        long t17s = cStartMs + 17_000L;
        for (OpenOrder upOrd : liveEngine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.UP).toList()) {
            long cent = Math.round(upOrd.limitPrice() * 100.0);
            if (cent < 49L) {
                int tick = PolymarketOrderBook.priceToTick(upOrd.limitPrice());
                double rem = Math.max(0.0, liveBook.getRestingDepthAtTick(true, true, tick) - 10.0);
                liveBook.applyTickDelta(true, true, tick, rem, t11_8s);
                liveEngine.onExecutionReport(new ExecutionReport(
                        upOrd.clientOrderId(), upOrd.clobOrderId(), "FILLED",
                        BigDecimal.valueOf(upOrd.limitPrice()), BigDecimal.valueOf(10), t17s, "Filled", true), t17s, 5L);
                liveExchangeOrders.remove(upOrd.clientOrderId());
            }
        }
        assertThat(liveEngine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.UP).count()).isEqualTo(1L);

        // Now at t17.1s, peer evacuates 46c -> 40c. Every field of OrderBookQuote (BBO 0.49/0.54, 0.46/0.51 and 1c depths 100.0, 10.0)
        // matches latestDispatchedQuote from t11.8s (hasSameExecutableState == true!), so ONLY live peer-bid tracking dispatches and anchors <= 40c!
        liveBook.applyTickDelta(true, true, 4600, 0.0, t17s + 100L);
        liveBook.applyTickDelta(true, true, 4000, 100.0, t17s + 100L);
        liveEngine.onOrderBookUpdated(t17s + 100L);

        assertThat(liveEngine.getPeerBestBid(TradeDirection.UP)).isCloseTo(0.40, within(1e-9));
        List<Long> afterEvacUpCents = liveEngine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList();
        assertThat(afterEvacUpCents).hasSize(2).contains(49L).anyMatch(c -> c <= 40L);

        // 4. Verify CTF ask ceiling safety during an in-flight cancel whip-saw:
        //    Defer UP cancel ACKs (simulating CLOB cancel RTT while our UP 49c bid still rests on Polymarket -> bestAskDown == 0.51),
        //    move peer DOWN bid up to 50c, and send an acute downward CEX whip-saw to 49,960 USD (wanting DOWN 51c if unfiltered).
        //    Because raw bestAskDown (0.51) is preserved, strictBelowAskCent caps DOWN strictly at <= 50c (never CTF-crossing UP 49c!).
        deferCancelAck[0] = true;
        long t18s = cStartMs + 18_000L;
        liveBook.applyTickDelta(false, true, 5000, 100.0, t18s);
        liveEngine.onCoinbaseUsdTrade(t18s + 100L, 49_990.0, 1.0, false);
        liveEngine.onCoinbaseUsdTrade(t18s + 300L, 49_975.0, 1.0, false);
        long t18_5s = t18s + 500L;
        liveEngine.onPolyBoltCryptoPrice(t18_5s, "btcusd", "chainlink", 49_960.0, t18_5s);
        liveEngine.onCoinbaseUsdTrade(t18_5s, 49_960.0, 1.0, false);
        liveEngine.onOrderBookUpdated(t18_5s);

        List<Long> whipSawDownCents = liveEngine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.DOWN)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList();
        assertThat(whipSawDownCents).contains(50L).allMatch(c -> c <= 50L);

        // 5. Verify activeOrders non-empty -> empty transition in LIVE:
        //    Clear all remaining active orders during a stale-quote gap (t24s > 5s after t18.5s) while a peer steps into
        //    the exact same top-of-book prices & 1c depths as latestDispatchedQuote (hasSameExecutableState == true!).
        //    Even with activeOrders empty (trackLivePeerBids == false), livePeerBidUp changed from 0.40 -> 0.49, so quote dispatches!
        deferCancelAck[0] = false;
        long t24s = cStartMs + 24_000L;
        for (OpenOrder openOrd : List.copyOf(liveEngine.getOpenOrders())) {
            liveExchangeOrders.remove(openOrd.clientOrderId());
            liveEngine.onExecutionReport(new ExecutionReport(
                    openOrd.clientOrderId(), openOrd.clobOrderId(), "CANCELLED",
                    BigDecimal.ZERO, BigDecimal.ZERO, t24s, "Cancelled", false), t24s, 5L);
        }
        assertThat(liveEngine.getOpenOrderCount()).isZero();

        // Touch book timestamp at t24.1s without changing any BBO price or 1c depth (peer now owns the 10 sh @ UP 49c and DOWN 50c!)
        double up49Depth = liveBook.getRestingDepthAtTick(true, true, 4900);
        liveBook.applyTickDelta(true, true, 4900, up49Depth, t24s + 100L);
        liveEngine.onOrderBookUpdated(t24s + 100L);
        assertThat(liveEngine.getOpenOrderCount()).isGreaterThan(0);
    }

    @Test
    void batchesMultiSlotCancellationsIntoSingleGatewayCall() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        ParameciumMakerStrategy strategy = new ParameciumMakerStrategy(ParameciumMakerStrategyConfig.defaults());
        SpotTwapIndicator twap = new SpotTwapIndicator();
        FastSpotMicroIndicator fastMicro = new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults());
        SpotVolatilityIndicator spotVol = new SpotVolatilityIndicator(SpotVolatilityIndicatorConfig.defaults(), fastMicro);
        SpotFlowToxicityIndicator flowTox = new SpotFlowToxicityIndicator(SpotFlowToxicityIndicatorConfig.defaults());
        CoreTradingEngine engine = new CoreTradingEngine(
                book,
                List.of(twap, fastMicro, spotVol, flowTox),
                strategy,
                "BTCUSDT",
                5_000.0
        );

        int[] singleCancelCalls = {0};
        List<List<String>> batchCancelCalls = new ArrayList<>();
        OrderExecutionGateway recordingGateway = new OrderExecutionGateway() {
            private long seq = 0L;

            @Override
            public void executeOrder(
                    OrderCommand command, TradeDirection side, boolean isBuy,
                    int limitPriceMc, double normalizedShares, long submitTimestampMs) {
                String clobId = "0xclob-" + (++seq);
                engine.onExecutionReport(new ExecutionReport(
                        command.clientOrderId(), clobId, "NEW",
                        BigDecimal.ZERO, BigDecimal.ZERO, submitTimestampMs, "Resting", false), submitTimestampMs, 10L);
            }

            @Override
            public void cancelOrder(String clientOrderId, String clobOrderId, long timestampMs) {
                singleCancelCalls[0]++;
                engine.onExecutionReport(new ExecutionReport(
                        clientOrderId, clobOrderId, "CANCELLED",
                        BigDecimal.ZERO, BigDecimal.ZERO, timestampMs, "Single cancelled", false), timestampMs, 10L);
            }

            @Override
            public void cancelOrdersBatch(List<String> clientOrderIds, List<String> clobOrderIds, long timestampMs) {
                batchCancelCalls.add(List.copyOf(clientOrderIds));
                for (int i = 0; i < clientOrderIds.size(); i++) {
                    engine.onExecutionReport(new ExecutionReport(
                            clientOrderIds.get(i), clobOrderIds.get(i), "CANCELLED",
                            BigDecimal.ZERO, BigDecimal.ZERO, timestampMs, "Batch cancelled", false), timestampMs, 10L);
                }
            }
        };
        engine.setExecutionGateway(recordingGateway);

        long cStartSec = 1_796_400_000L;
        long cStartMs = cStartSec * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 300L, 50_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.applyAuthoritativeTargetPrice(cStartSec, 50_000.0, cStartMs);
        engine.onPolyBoltCryptoPrice(cStartMs + 3_000L, "btcusd", "chainlink", 50_000.0, cStartMs + 3_000L);
        engine.onCoinbaseUsdTrade(cStartMs + 3_000L, 50_000.0, 1.0, true);
        setBook(book, cStartMs + 3_500L, 4800, 5200, 4800, 5200);
        engine.onOrderBookUpdated(cStartMs + 3_500L);

        // Both UP and DOWN 4-rung ladders should be resting (8 open orders total)
        assertThat(engine.getOpenOrderCount()).isEqualTo(8);
        assertThat(singleCancelCalls[0]).isZero();
        assertThat(batchCancelCalls).isEmpty();

        // 1. Sharp downward spot shock (-150 USD >> 2.5*sig1s) invalidates all 4 UP rungs AND rolls all 4 DOWN rungs up in ONE atomic 8-order batch cancel
        long tShockMs = cStartMs + 5_000L;
        engine.onCoinbaseUsdTrade(tShockMs, 49_850.0, 2.0, false);
        assertThat(singleCancelCalls[0]).isZero();
        assertThat(batchCancelCalls).hasSize(1);
        assertThat(batchCancelCalls.getFirst())
                .containsExactly("pm5-u-1", "pm5-u-2", "pm5-u-3", "pm5-u-4", "pm5-d-5", "pm5-d-6", "pm5-d-7", "pm5-d-8");

        // 2. End-of-candle minTauMs cutoff cancels all remaining resting orders across UP/DOWN in ONE single batch call
        batchCancelCalls.clear();
        assertThat(engine.getOpenOrderCount()).isGreaterThanOrEqualTo(2);
        int openBeforeCutoff = engine.getOpenOrderCount();
        long tCutoffMs = cStartMs + 296_000L; // tau = 4s < minTauMs (5s)
        engine.onCoinbaseUsdTrade(tCutoffMs, 49_850.0, 0.5, false);
        assertThat(singleCancelCalls[0]).isZero();
        assertThat(batchCancelCalls).hasSize(1);
        assertThat(batchCancelCalls.getFirst()).hasSize(openBeforeCutoff);
        assertThat(engine.getOpenOrderCount()).isZero();
    }

    @Test
    void shouldCancelThreatenedLadderOnPureBinanceSpotBreakoutPreserveCoinbaseWorstOfAndWidenOnToxicFlow() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        ParameciumMakerStrategyConfig cfg = new ParameciumMakerStrategyConfig(
                "5m", 5_000L, 298_000L, 5_000L, 200L,
                0.02, 0.98,
                0.012, 0.004,
                0.030, 1.0, 0.50,
                0.075, 0.030, 0.0,
                6, 10, 4, 1, 100,
                0.28, 40.0, 0.75,
                0.50, 1.00, 0.010,
                0.0, 1.0, 0.0,
                true,
                "pm-updown", UP_TOKEN, DOWN_TOKEN);
        ParameciumMakerStrategy strategy = new ParameciumMakerStrategy(cfg);

        SpotTwapIndicator twap = new SpotTwapIndicator();
        FastSpotMicroIndicator fastMicro = new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults());
        SpotVolatilityIndicator spotVol = new SpotVolatilityIndicator(SpotVolatilityIndicatorConfig.defaults(), fastMicro);
        SpotFlowToxicityIndicator flowTox = new SpotFlowToxicityIndicator(SpotFlowToxicityIndicatorConfig.defaults());
        CoreTradingEngine engine = new CoreTradingEngine(
                book, List.of(twap, fastMicro, spotVol, flowTox), strategy, "BTCUSDT", 5_000.0);

        List<List<String>> batchCancels = new ArrayList<>();
        List<String> singleCancels = new ArrayList<>();
        engine.setExecutionGateway(new OrderExecutionGateway() {
            private long seq = 0L;

            @Override
            public void executeOrder(
                    OrderCommand command, TradeDirection side, boolean isBuy,
                    int limitPriceMc, double normalizedShares, long submitTimestampMs) {
                engine.onExecutionReport(new ExecutionReport(
                        command.clientOrderId(), "0x-" + (++seq), "NEW",
                        BigDecimal.ZERO, BigDecimal.ZERO, submitTimestampMs, "Resting", false), submitTimestampMs, 5L);
            }

            @Override
            public void cancelOrder(String clientOrderId, String clobOrderId, long timestampMs) {
                singleCancels.add(clientOrderId);
                engine.onExecutionReport(new ExecutionReport(
                        clientOrderId, clobOrderId, "CANCELLED",
                        BigDecimal.ZERO, BigDecimal.ZERO, timestampMs, "Cancelled", false), timestampMs, 5L);
            }

            @Override
            public void cancelOrdersBatch(List<String> clientOrderIds, List<String> clobOrderIds, long timestampMs) {
                batchCancels.add(List.copyOf(clientOrderIds));
                for (int i = 0; i < clientOrderIds.size(); i++) {
                    engine.onExecutionReport(new ExecutionReport(
                            clientOrderIds.get(i), clobOrderIds.get(i), "CANCELLED",
                            BigDecimal.ZERO, BigDecimal.ZERO, timestampMs, "Batch cancelled", false), timestampMs, 5L);
                }
            }
        });

        long cStartSec = 1_796_520_000L;
        long cStartMs = cStartSec * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 300L, 50_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.applyAuthoritativeTargetPrice(cStartSec, 50_000.0, cStartMs);

        // Seed balanced two-way Coinbase + Binance Spot trades at 50,000.0 USD so cross-venue basis is 0 and baseline volume is warm
        for (int i = 0; i < 6; i++) {
            long ts = cStartMs + 3_000L + i * 250L;
            boolean buy = (i % 2 == 0);
            engine.onCoinbaseUsdTrade(ts, 50_000.0, 0.25, buy);
            engine.onBinanceUsdtTrade(ts, 50_000.0, 0.25, !buy);
        }
        long t5s = cStartMs + 5_000L;
        engine.onPolyBoltCryptoPrice(t5s, "btcusd", "chainlink", 50_000.0, t5s);
        setBook(book, t5s, 4800, 5200, 4800, 5200);
        engine.onOrderBookUpdated(t5s);

        List<String> initialUpIds = engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .map(OpenOrder::clientOrderId).toList();
        assertThat(initialUpIds).hasSize(4);
        assertThat(engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList())
                .containsExactlyInAnyOrder(45L, 44L, 43L, 42L);
        batchCancels.clear();
        singleCancels.clear();

        // 1. Pure Binance Spot aggTrade crash (-25 USD to 49,975.0) with ZERO Coinbase/Kraken/CLOB ticks:
        //    Threatened UP rungs MUST batch-cancel immediately on the first Binance Spot tick without waiting for Coinbase!
        long t5_05s = t5s + 50L;
        engine.onBinanceUsdtTrade(t5_05s, 49_975.0, 0.30, false);
        assertThat(batchCancels).hasSize(1);
        assertThat(batchCancels.getFirst()).containsAll(initialUpIds);
        assertThat(engine.getOrdersCancelled()).isGreaterThanOrEqualTo(4L);
        batchCancels.clear();
        singleCancels.clear();

        // 2. Asymmetric worst-of ("fastest venue wins") guard:
        //    Restore equilibrium at 50,000.0 USD, then drop Coinbase FIRST to 49,975.0 while Binance stays at 50,000.0
        //    (crossVenueLeadUsd > +20 USD!). Positive Tokyo lag MUST NOT delay cancelling threatened UP rungs!
        long t8s = cStartMs + 8_000L;
        engine.onCoinbaseUsdTrade(t8s, 50_000.0, 0.25, true);
        engine.onBinanceUsdtTrade(t8s + 10L, 50_000.0, 0.25, false);
        setBook(book, t8s + 20L, 4800, 5200, 4800, 5200);
        engine.onOrderBookUpdated(t8s + 20L);
        List<String> restoredUpIds = engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .map(OpenOrder::clientOrderId).toList();
        assertThat(restoredUpIds).hasSize(4);
        batchCancels.clear();
        singleCancels.clear();

        engine.onCoinbaseUsdTrade(t8s + 60L, 49_975.0, 0.30, false);
        assertThat(batchCancels).hasSize(1);
        assertThat(batchCancels.getFirst()).containsAll(restoredUpIds);

        // 3. Flow-toxicity edge widening (toxicFlowEdgeSkew):
        //    Restore equilibrium at 50,000.0 USD, then inject an aggressive one-sided taker-sell volume surge AT CONSTANT PRICE (50,000.0 USD).
        //    Even with zero price change, negative signedToxicSurge widens UP keepEdge and cancels top UP rung(s) while sparing DOWN!
        long t12s = cStartMs + 12_000L;
        engine.onCoinbaseUsdTrade(t12s, 50_000.0, 0.20, true);
        engine.onBinanceUsdtTrade(t12s + 10L, 50_000.0, 0.20, false);
        setBook(book, t12s + 20L, 4800, 5200, 4800, 5200);
        engine.onOrderBookUpdated(t12s + 20L);
        List<String> preToxicDownIds = engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.DOWN)
                .map(OpenOrder::clientOrderId).sorted().toList();
        assertThat(engine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.UP)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList()).contains(45L, 44L);
        batchCancels.clear();
        singleCancels.clear();

        // Burst of heavy taker sells on Binance Spot at flat 50,000.0 USD -> signedToxicSurge << -2.0
        engine.onBinanceUsdtTrade(t12s + 50L, 50_000.0, 12.0, false);
        assertThat(engine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.UP)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList())
                .doesNotContain(45L);
        assertThat(engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.DOWN)
                .map(OpenOrder::clientOrderId).sorted().toList())
                .isEqualTo(preToxicDownIds);
    }

    @Test
    void shouldPreserveFullHysteresisBandAgainstMicroNoiseUnderCrossVenueLead() {
        // Sweep 11 fine Binance Spot anchors ($0.20 apart) while Coinbase rests at 50,000.0 USD (-7..-9 USD
        // cross-venue divergence, where cancelEntryMaxPx governs the UP ladder cap). Verify that a 20-tick
        // 0.00/-0.35 USD micro-noise oscillation every 120ms triggers ZERO adverse/edge-loss cancellations under
        // both pure-model pricing (full 3.4c sweep across integer-cent boundaries) and default Step 2B market anchoring.
        ParameciumMakerStrategyConfig d = ParameciumMakerStrategyConfig.defaults();
        ParameciumMakerStrategyConfig pureModelCfg = new ParameciumMakerStrategyConfig(
                d.timeframe().getCode(), d.minTauMs(), d.maxTauMs(), d.maxQuoteAgeMs(), d.requoteCooldownMs(),
                d.minQuotePrice(), d.maxQuotePrice(), d.baseEdgeMargin(), d.keepEdgeMargin(), d.gammaEdgeMargin(),
                d.bboGammaOffsetCents(), d.impulseStepSigmaMult(),
                d.overweightEdgeSkew(), d.underweightEdgeSkew(), d.inventoryBboSkewCents(), d.maxBidOffsetCents(),
                d.lotShares(), d.ladderLevels(), d.ladderStepCents(), d.maxNetImbalanceShares(),
                d.minSigma1sBps(), d.twapEffectiveLagSec(), d.sigmaFloorTwapUsd(),
                d.binanceQuoteLeadWeight(), d.binanceCancelLeadWeight(), d.toxicFlowEdgeSkew(),
                0.0, 1.0, 0.0,
                d.cancelStrandedAbovePeerBid(), d.defaultMarketId(), d.upToken(), d.downToken());

        for (int step = 0; step <= 10; step++) {
            double anchorBinance = 49_993.0 - step * 0.20;
            for (boolean anchored : new boolean[]{false, true}) {
                PolymarketOrderBook book = new PolymarketOrderBook();
                ParameciumMakerStrategy strategy = new ParameciumMakerStrategy(anchored ? d : pureModelCfg);
                EngineFixture fx = createImmediateFixture(book, strategy, 2_500.0);
                CoreTradingEngine engine = fx.engine();

                long cStartSec = 1_796_520_000L;
                long cStartMs = cStartSec * 1_000L;
                engine.beginCandleCycle(cStartSec, cStartSec + 300L, 50_000.0, UP_TOKEN, DOWN_TOKEN, true);
                engine.applyAuthoritativeTargetPrice(cStartSec, 50_000.0, cStartMs);

                for (int i = 0; i < 6; i++) {
                    long ts = cStartMs + 2_000L + i * 200L;
                    engine.onCoinbaseUsdTrade(ts, 50_000.0, 0.20, i % 2 == 0);
                    engine.onBinanceUsdtTrade(ts, 50_000.0, 0.20, i % 2 != 0);
                }
                // Establish steady cross-venue Binance divergence for >2.2s while Coinbase keeps trading at 50,000.0 USD
                engine.onBinanceUsdtTrade(cStartMs + 4_000L, anchorBinance, 0.20, false);
                engine.onCoinbaseUsdTrade(cStartMs + 5_200L, 50_000.0, 0.10, true);
                engine.onBinanceUsdtTrade(cStartMs + 6_300L, anchorBinance, 0.05, true);
                engine.onCoinbaseUsdTrade(cStartMs + 6_350L, 50_000.0, 0.10, false);
                long tPlace = cStartMs + 6_400L;
                engine.onPolyBoltCryptoPrice(tPlace, "btcusd", "chainlink", 50_000.0, tPlace);
                setBook(book, tPlace, 3800, 4200, 5800, 6200);
                engine.onOrderBookUpdated(tPlace);

                List<OpenOrder> initialUpOrders = engine.getOpenOrders().stream()
                        .filter(o -> o.side() == TradeDirection.UP)
                        .sorted(java.util.Comparator.comparingDouble(OpenOrder::limitPrice).reversed())
                        .toList();
                assertThat(initialUpOrders).as("step=%d anchored=%s should rest 4 UP rungs", step, anchored).hasSize(4);
                List<String> restingUpIds = initialUpOrders.stream().map(OpenOrder::clientOrderId).sorted().toList();
                String topUpId = initialUpOrders.getFirst().clientOrderId();
                long submittedBefore = engine.getOrdersSubmitted();
                long cancelledBefore = engine.getOrdersCancelled();

                for (int k = 0; k < 20; k++) {
                    long noiseTs = tPlace + 250L + k * 120L;
                    if (k % 5 == 0) {
                        engine.onCoinbaseUsdTrade(noiseTs - 10L, 50_000.0, 0.05, (k / 5) % 2 == 0);
                    }
                    double microDelta = (k % 2 == 0) ? -0.35 : 0.0;
                    engine.onBinanceUsdtTrade(noiseTs, anchorBinance + microDelta, 0.03, k % 2 != 0);
                    setBook(book, noiseTs, 3800, 4200, 5800, 6200);
                    engine.onOrderBookUpdated(noiseTs);
                }

                List<String> afterUpIds = engine.getOpenOrders().stream()
                        .filter(o -> o.side() == TradeDirection.UP)
                        .map(OpenOrder::clientOrderId).sorted().toList();
                // Top UP rung MUST NEVER suffer adverse/edge-loss cancellation from -0.35 USD micro-noise
                assertThat(afterUpIds)
                        .as("step=%d anchored=%s top UP rung must survive micro-noise intact", step, anchored)
                        .contains(topUpId);
                if (!anchored) {
                    assertThat(engine.getOrdersCancelled())
                            .as("step=%d pure-model must trigger ZERO micro-noise cancellations", step)
                            .isEqualTo(cancelledBefore);
                    assertThat(engine.getOrdersSubmitted())
                            .as("step=%d pure-model must trigger ZERO micro-noise re-submissions", step)
                            .isEqualTo(submittedBefore);
                    assertThat(afterUpIds).isEqualTo(restingUpIds);
                } else {
                    // Under 60s basis relaxation over 2.5s, at most 1 benign bottom-rung roll-up (+1c) may occur
                    assertThat(engine.getOrdersCancelled() - cancelledBefore)
                            .as("step=%d anchored must have zero micro-noise churn", step)
                            .isLessThanOrEqualTo(1L);
                }
            }
        }
    }

    @Test
    void shouldMaintainAnalyticalVarianceContinuityAt60sBoundaryAndSuppressImpulseJumpWhenDisabled() {
        long cStartSec = 1_796_521_200L;
        long cStartMs = cStartSec * 1_000L;
        long cEndSec = cStartSec + 300L;
        long cEndMs = cEndSec * 1_000L;

        // (A) Exact analytical continuity across tau = 60.01s vs 59.99s with default twapEffectiveLagSec = 40.0s
        PolymarketOrderBook contBook = new PolymarketOrderBook();
        ParameciumMakerStrategy contStrategy = new ParameciumMakerStrategy(ParameciumMakerStrategyConfig.defaults());
        CoreTradingEngine contEngine = createImmediateFixture(contBook, contStrategy, 2_500.0).engine();
        contEngine.beginCandleCycle(cStartSec, cEndSec, 50_000.0, UP_TOKEN, DOWN_TOKEN, true);
        contEngine.applyAuthoritativeTargetPrice(cStartSec, 50_000.0, cStartMs);

        long tPre60 = cEndMs - 60_001L;  // tau = 60.001s
        long tPost60 = cEndMs - 59_999L; // tau = 59.999s
        contStrategy.onSpotVolatility(tPre60, "BTCUSDT", 4.0, 20.0, 8.0);
        contStrategy.onPolymarketCryptoPrice(tPre60, "btcusd", "chainlink", 49_985.0, tPre60);
        contStrategy.onFastSpotMicro(tPre60, "BTCUSDT", 49_985.0, 0.0, 0.0);
        double pBefore60 = contStrategy.getLastModelProbabilityUp();

        contStrategy.onFastSpotMicro(tPost60, "BTCUSDT", 49_985.0, 0.0, 0.0);
        double pAfter60 = contStrategy.getLastModelProbabilityUp();

        assertThat(pBefore60).isBetween(0.15, 0.45);
        assertThat(Math.abs(pAfter60 - pBefore60)).isLessThan(1e-4);

        // (B) With impulseStepSigmaMult = 0.0 (disabled), a sharp +40 USD 2s bounce MUST NOT step +1c above peerBestBid
        PolymarketOrderBook impBook = new PolymarketOrderBook();
        ParameciumMakerStrategyConfig passiveCfg = new ParameciumMakerStrategyConfig(
                "5m", 5_000L, 298_000L, 5_000L, 200L,
                0.02, 0.98, 0.012, 0.004, 0.030, 1.0, 0.0,
                0.075, 0.030, 0.0, 6, 25, 4, 1, 100,
                0.28, 40.0, 0.75, 0.65, 1.00, 0.0, 0.25, 0.060, 0.050, false,
                "pm-updown", UP_TOKEN, DOWN_TOKEN);
        ParameciumMakerStrategy passiveStrategy = new ParameciumMakerStrategy(passiveCfg);
        CoreTradingEngine impEngine = createImmediateFixture(impBook, passiveStrategy, 10_000.0).engine();
        impEngine.beginCandleCycle(cStartSec, cEndSec, 50_000.0, UP_TOKEN, DOWN_TOKEN, true);
        impEngine.applyAuthoritativeTargetPrice(cStartSec, 50_000.0, cStartMs);

        long t10s = cStartMs + 10_000L;
        impEngine.onPolyBoltCryptoPrice(t10s, "btcusd", "chainlink", 50_000.0, t10s);
        impEngine.onCoinbaseUsdTrade(t10s, 50_000.0, 0.5, true);
        setBook(impBook, t10s, 5200, 6200, 3800, 4800);
        impEngine.onOrderBookUpdated(t10s);

        long t11s = cStartMs + 11_000L;
        impEngine.onPolyBoltCryptoPrice(t11s, "btcusd", "chainlink", 50_040.0, t11s);
        impEngine.onCoinbaseUsdTrade(t11s, 50_040.0, 1.0, true);
        setBook(impBook, t11s, 5200, 6200, 3800, 4800);
        impEngine.onOrderBookUpdated(t11s);

        List<Long> upCents = impEngine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList();
        assertThat(upCents).isNotEmpty().allMatch(c -> c <= 52L);
    }

    @Test
    void shouldCancelStrandedQuotesAbovePeerBidInLiveWithoutPeerExodusBookChurn() {
        ParameciumMakerStrategyConfig cfg = new ParameciumMakerStrategyConfig(
                "5m", 5_000L, 298_000L, 5_000L, 200L,
                0.02, 0.98,
                0.012, 0.004,
                0.010, 0.0, 0.0,
                0.075, 0.030, 0.0,
                6, 6, 2, 1, 25,
                0.28, 40.0, 0.75,
                0.65, 1.00, 0.0,
                0.25, 0.060, 0.050,
                true,
                "pm-updown", UP_TOKEN, DOWN_TOKEN);

        PolymarketOrderBook liveBook = new PolymarketOrderBook();
        liveBook.setMarketTokenIds(UP_TOKEN, DOWN_TOKEN);
        ParameciumMakerStrategy liveStrategy = new ParameciumMakerStrategy(cfg);
        assertThat(liveStrategy.requiresAllBookMutations()).isFalse();

        SpotTwapIndicator twap = new SpotTwapIndicator();
        FastSpotMicroIndicator fastMicro = new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults());
        SpotVolatilityIndicator spotVol = new SpotVolatilityIndicator(SpotVolatilityIndicatorConfig.defaults(), fastMicro);
        CoreTradingEngine liveEngine = new CoreTradingEngine(
                liveBook, List.of(twap, fastMicro, spotVol), liveStrategy, "BTCUSDT", 2_500.0);

        Map<String, OpenOrder> liveExchangeOrders = new java.util.HashMap<>();
        liveEngine.setExecutionGateway(new OrderExecutionGateway() {
            @Override
            public void executeOrder(
                    OrderCommand command, TradeDirection side, boolean isBuy,
                    int limitPriceMc, double normalizedShares, long submitTs) {
                recordLiveOrder(command, side, isBuy, limitPriceMc, normalizedShares, submitTs);
            }

            @Override
            public void executeOrdersBatch(List<BatchOrderItem> items, long submitTs) {
                for (BatchOrderItem item : items) {
                    recordLiveOrder(
                            item.command(), item.side(), item.isBuy(),
                            item.limitPriceMc(), item.normalizedShares(), submitTs);
                }
            }

            private void recordLiveOrder(
                    OrderCommand command, TradeDirection side, boolean isBuy,
                    int limitPriceMc, double normalizedShares, long submitTs) {
                liveEngine.onExecutionReport(new ExecutionReport(
                        command.clientOrderId(), "0x-" + command.clientOrderId(), "NEW",
                        command.price(), BigDecimal.ZERO, submitTs, "Resting", true), submitTs, 15L);
                int tick = limitPriceMc * 10;
                boolean isUp = side == TradeDirection.UP;
                double cur = liveBook.getRestingDepthAtTick(isUp, isBuy, tick);
                liveBook.applyTickDelta(isUp, isBuy, tick, cur + normalizedShares, submitTs);
                liveExchangeOrders.put(command.clientOrderId(), new OpenOrder(
                        command.clientOrderId(), "0x-" + command.clientOrderId(), side, isBuy,
                        command.orderType(), limitPriceMc * 1e-3, normalizedShares, 0.0, normalizedShares,
                        OpenOrder.OrderStatus.OPEN, submitTs));
            }

            @Override
            public void cancelOrder(String clientOrderId, String clobOrderId, long timestampMs) {
                removeLiveOrder(clientOrderId, clobOrderId, timestampMs);
            }

            @Override
            public void cancelOrdersBatch(List<String> clientOrderIds, List<String> clobOrderIds, long timestampMs) {
                for (int i = 0; i < clientOrderIds.size(); i++) {
                    String clobId = (clobOrderIds != null && i < clobOrderIds.size()) ? clobOrderIds.get(i) : "";
                    removeLiveOrder(clientOrderIds.get(i), clobId, timestampMs);
                }
            }

            private void removeLiveOrder(String clientOrderId, String clobOrderId, long timestampMs) {
                OpenOrder removed = liveExchangeOrders.remove(clientOrderId);
                if (removed != null) {
                    int tick = PolymarketOrderBook.priceToTick(removed.limitPrice());
                    boolean isUp = removed.side() == TradeDirection.UP;
                    double cur = liveBook.getRestingDepthAtTick(isUp, removed.isBuy(), tick);
                    liveBook.applyTickDelta(
                            isUp, removed.isBuy(), tick, Math.max(0.0, cur - removed.remainingShares()), timestampMs);
                }
                liveEngine.onExecutionReport(new ExecutionReport(
                        clientOrderId, clobOrderId, "CANCELLED",
                        BigDecimal.ZERO, BigDecimal.ZERO, timestampMs, "Cancelled", false), timestampMs, 15L);
            }
        });

        long cStartSec = 1_796_521_200L;
        long cStartMs = cStartSec * 1_000L;
        liveEngine.beginCandleCycle(cStartSec, cStartSec + 300L, 50_000.0, UP_TOKEN, DOWN_TOKEN, true);
        liveEngine.applyAuthoritativeTargetPrice(cStartSec, 50_000.0, cStartMs);

        long t10s = cStartMs + 10_000L;
        liveBook.applyTickDelta(true, true, 4700, 300.0, t10s);
        liveBook.applyTickDelta(false, false, 5300, 300.0, t10s);
        liveBook.applyTickDelta(true, true, 4600, 250.0, t10s);
        liveBook.applyTickDelta(false, false, 5400, 250.0, t10s);
        liveBook.applyTickDelta(true, false, 5300, 300.0, t10s);
        liveBook.applyTickDelta(false, true, 4700, 300.0, t10s);
        liveEngine.onPolyBoltCryptoPrice(t10s, "btcusd", "chainlink", 50_000.0, t10s);
        liveEngine.onCoinbaseUsdTrade(t10s, 50_000.0, 0.5, true);
        liveEngine.onOrderBookUpdated(t10s);

        assertThat(liveEngine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.UP)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList())
                .containsExactlyInAnyOrder(47L, 46L);

        // Partial depth depletion at UP 47c (FIFO peer fills ahead of us, 10 peer sh remain) MUST NOT self-cancel!
        long t10_3s = t10s + 300L;
        liveBook.applyTickDelta(true, true, 4700, 16.0, t10_3s);
        liveBook.applyTickDelta(false, false, 5300, 16.0, t10_3s);
        liveEngine.onOrderBookUpdated(t10_3s);
        assertThat(liveEngine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.UP)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList())
                .containsExactlyInAnyOrder(47L, 46L);

        // Stranded-above-peer-bid evacuation: DOWN 47c drops to 0 peer shares (only our own 6 sh remain, peerBestBid=45c)
        long t12_6s = t10s + 2_600L;
        liveBook.applyTickDelta(false, true, 4500, 100.0, t12_6s);
        liveBook.applyTickDelta(true, false, 5500, 100.0, t12_6s);
        liveBook.applyTickDelta(false, true, 4600, 0.0, t12_6s);
        liveBook.applyTickDelta(true, false, 5400, 0.0, t12_6s);
        liveBook.applyTickDelta(false, true, 4700, 6.0, t12_6s);
        liveBook.applyTickDelta(true, false, 5300, 6.0, t12_6s);
        liveEngine.onOrderBookUpdated(t12_6s);

        assertThat(liveEngine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.DOWN)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList())
                .doesNotContain(47L)
                .allMatch(c -> c <= 45L);
    }

    @Test
    void shouldAnchorQuotesToPeerL2MidAndFireDualTriggerCancelInBothDirections() {
        long cStartSec = 1_796_522_400L;
        long cStartMs = cStartSec * 1_000L;

        // Config with strong L2 Mid anchoring (w=0.80, cap=0.025, obi=0.025) and passive quoting (imp=0.0)
        ParameciumMakerStrategyConfig anchoredCfg = new ParameciumMakerStrategyConfig(
                "5m", 5_000L, 298_000L, 5_000L, 200L,
                0.02, 0.98, 0.012, 0.004, 0.030, 1.0, 0.0,
                0.075, 0.030, 0.0, 6, 10, 2, 1, 40,
                0.28, 40.0, 0.75, 0.65, 1.00, 0.0,
                0.80, 0.025, 0.025,
                false, "pm-updown", UP_TOKEN, DOWN_TOKEN);

        // (A) P_gauss overshoots L2 Mid by +15c..+25c (spot +35 USD -> P_gauss(UP) ~ 0.85, while L2 Mid = 0.60):
        //     Effective fair value MUST be capped <= 0.60 + 0.025 = 0.625, so UP bids MUST stay <= 58c (NOT hugging 59c BBO!).
        PolymarketOrderBook bookA = new PolymarketOrderBook();
        ParameciumMakerStrategy stratA = new ParameciumMakerStrategy(anchoredCfg);
        CoreTradingEngine engA = createImmediateFixture(bookA, stratA, 5_000.0).engine();
        engA.beginCandleCycle(cStartSec, cStartSec + 300L, 50_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engA.applyAuthoritativeTargetPrice(cStartSec, 50_000.0, cStartMs);

        long t10s = cStartMs + 10_000L;
        engA.onPolyBoltCryptoPrice(t10s, "btcusd", "chainlink", 50_035.0, t10s);
        engA.onCoinbaseUsdTrade(t10s, 50_035.0, 0.5, true);
        // Balanced peer book at UP 59/61 (mid = 0.60, OBI ~ 0)
        bookA.updateObservedLatency(t10s, t10s);
        bookA.tryAcceptServerTimestamp(true, t10s);
        bookA.clearSideForSnapshot(true);
        bookA.setSnapshotLevel(true, true, 5900, 100.0);
        bookA.setSnapshotLevel(true, false, 6100, 100.0);
        bookA.finishBookSnapshot(true, t10s);
        bookA.tryAcceptServerTimestamp(false, t10s);
        bookA.clearSideForSnapshot(false);
        bookA.setSnapshotLevel(false, true, 3900, 100.0);
        bookA.setSnapshotLevel(false, false, 4100, 100.0);
        bookA.finishBookSnapshot(false, t10s);
        engA.onOrderBookUpdated(t10s);

        assertThat(stratA.getLastModelProbabilityUp()).isGreaterThan(0.80);
        List<Long> upCentsA = engA.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList();
        assertThat(upCentsA).containsExactlyInAnyOrder(58L, 57L);

        // (B) Dual-Trigger Direction 1: Polymarket L2 Mid drops 60c -> 55c (and OBI turns negative) while CEX stands still at 50,035 (P_gauss STILL > 0.80!):
        //     Resting UP 58c & 57c MUST cancel immediately!
        long t11s = cStartMs + 11_000L;
        bookA.updateObservedLatency(t11s, t11s);
        bookA.tryAcceptServerTimestamp(true, t11s);
        bookA.clearSideForSnapshot(true);
        bookA.setSnapshotLevel(true, true, 5400, 20.0);
        bookA.setSnapshotLevel(true, false, 5600, 300.0);
        bookA.finishBookSnapshot(true, t11s);
        bookA.tryAcceptServerTimestamp(false, t11s);
        bookA.clearSideForSnapshot(false);
        bookA.setSnapshotLevel(false, true, 4400, 300.0);
        bookA.setSnapshotLevel(false, false, 4600, 20.0);
        bookA.finishBookSnapshot(false, t11s);
        engA.onOrderBookUpdated(t11s);

        assertThat(engA.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList())
                .doesNotContain(58L, 57L)
                .allMatch(c -> c <= 52L);

        // (C) Dual-Trigger Direction 2: Fresh CEX shock while Polymarket L2 Mid stands still (even from an initially +20c over-priced P_gauss!):
        //     Start fresh at spot = 50,025 (P_gauss ~ 0.78, L2 Mid = 0.60 -> UP rests at [58c, 57c]), then CEX drops -15 USD (P_gauss drops ~14c)
        //     while L2 Mid stays frozen at 0.60 -> Trigger 2 MUST cancel 58c & 57c AND suppress immediate re-submission at 58c!
        PolymarketOrderBook bookC = new PolymarketOrderBook();
        ParameciumMakerStrategy stratC = new ParameciumMakerStrategy(anchoredCfg);
        CoreTradingEngine engC = createImmediateFixture(bookC, stratC, 5_000.0).engine();
        engC.beginCandleCycle(cStartSec, cStartSec + 300L, 50_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engC.applyAuthoritativeTargetPrice(cStartSec, 50_000.0, cStartMs);

        engC.onPolyBoltCryptoPrice(t10s, "btcusd", "chainlink", 50_025.0, t10s);
        engC.onCoinbaseUsdTrade(t10s, 50_025.0, 0.5, true);
        bookC.updateObservedLatency(t10s, t10s);
        bookC.tryAcceptServerTimestamp(true, t10s);
        bookC.clearSideForSnapshot(true);
        bookC.setSnapshotLevel(true, true, 5900, 100.0);
        bookC.setSnapshotLevel(true, false, 6100, 100.0);
        bookC.finishBookSnapshot(true, t10s);
        bookC.tryAcceptServerTimestamp(false, t10s);
        bookC.clearSideForSnapshot(false);
        bookC.setSnapshotLevel(false, true, 3900, 100.0);
        bookC.setSnapshotLevel(false, false, 4100, 100.0);
        bookC.finishBookSnapshot(false, t10s);
        engC.onOrderBookUpdated(t10s);

        assertThat(engC.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList())
                .containsExactlyInAnyOrder(58L, 57L);

        // Sudden CEX drop -15 USD 150ms later while L2 Mid stays frozen at 0.60!
        long tShock = t10s + 150L;
        engC.onCoinbaseUsdTrade(tShock, 50_010.0, 2.0, false);

        assertThat(engC.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList())
                .doesNotContain(58L, 57L);

        // (D) One-sided Worst-Of Adverse-Selection Invariant: when P_gauss(UP) << stale high L2 Mid
        //     (spot -20 USD -> P_gauss(UP) ~ 0.19, while stale L2 Mid = 0.55), market anchoring MUST NEVER pull
        //     effective fair value UP toward stale L2 Mid -> ZERO UP bids placed near 48c..53c!
        PolymarketOrderBook bookD = new PolymarketOrderBook();
        ParameciumMakerStrategy stratD = new ParameciumMakerStrategy(anchoredCfg);
        CoreTradingEngine engD = createImmediateFixture(bookD, stratD, 5_000.0).engine();
        engD.beginCandleCycle(cStartSec, cStartSec + 300L, 50_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engD.applyAuthoritativeTargetPrice(cStartSec, 50_000.0, cStartMs);

        engD.onPolyBoltCryptoPrice(t10s, "btcusd", "chainlink", 49_980.0, t10s);
        engD.onCoinbaseUsdTrade(t10s, 49_980.0, 0.5, false);
        bookD.updateObservedLatency(t10s, t10s);
        bookD.tryAcceptServerTimestamp(true, t10s);
        bookD.clearSideForSnapshot(true);
        bookD.setSnapshotLevel(true, true, 5400, 100.0);
        bookD.setSnapshotLevel(true, false, 5600, 100.0);
        bookD.finishBookSnapshot(true, t10s);
        bookD.tryAcceptServerTimestamp(false, t10s);
        bookD.clearSideForSnapshot(false);
        bookD.setSnapshotLevel(false, true, 4400, 100.0);
        bookD.setSnapshotLevel(false, false, 4600, 100.0);
        bookD.finishBookSnapshot(false, t10s);
        engD.onOrderBookUpdated(t10s);

        assertThat(stratD.getLastModelProbabilityUp()).isLessThan(0.30);
        assertThat(engD.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.UP).toList())
                .as("Worst-of anchoring must NEVER pull valuation UP toward stale high L2 Mid")
                .isEmpty();
    }

    @Test
    void shouldMaintainLiveVsBacktestParityWhenOwnQuotesEchoOntoMarketBookUnderL2MidAnchoring() {
        ParameciumMakerStrategyConfig cfg = new ParameciumMakerStrategyConfig(
                "5m", 5_000L, 298_000L, 5_000L, 200L,
                0.02, 0.98, 0.012, 0.004, 0.030, 1.0, 0.0,
                0.075, 0.030, 0.0, 6, 10, 2, 1, 40,
                0.28, 40.0, 0.75, 0.0, 0.0, 0.0,
                1.00, 0.015, 0.025,
                false, "pm-updown", UP_TOKEN, DOWN_TOKEN);

        long cStartSec = 1_796_522_700L;
        long cStartMs = cStartSec * 1_000L;
        long t10s = cStartMs + 10_000L;

        // (1) BACKTEST (Simulated gateway: own quotes NOT echoed onto book)
        PolymarketOrderBook btBook = new PolymarketOrderBook();
        CoreTradingEngine btEngine = createImmediateFixture(btBook, new ParameciumMakerStrategy(cfg), 5_000.0).engine();
        btEngine.beginCandleCycle(cStartSec, cStartSec + 300L, 50_000.0, UP_TOKEN, DOWN_TOKEN, true);
        btEngine.applyAuthoritativeTargetPrice(cStartSec, 50_000.0, cStartMs);
        btBook.applyTickDelta(true, true, 4900, 100.0, t10s);
        btBook.applyTickDelta(false, false, 5100, 100.0, t10s);
        btBook.applyTickDelta(true, false, 5100, 100.0, t10s);
        btBook.applyTickDelta(false, true, 4900, 100.0, t10s);
        btEngine.onPolyBoltCryptoPrice(t10s, "btcusd", "chainlink", 50_000.0, t10s);
        btEngine.onCoinbaseUsdTrade(t10s, 50_000.0, 0.5, true);
        btEngine.onOrderBookUpdated(t10s);

        // (2) LIVE (Non-simulated gateway: own resting quotes ECHOED onto /ws/market book including complementary asks!)
        PolymarketOrderBook liveBook = new PolymarketOrderBook();
        liveBook.setMarketTokenIds(UP_TOKEN, DOWN_TOKEN);
        SpotTwapIndicator twap = new SpotTwapIndicator();
        FastSpotMicroIndicator fastMicro = new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults());
        SpotVolatilityIndicator spotVol = new SpotVolatilityIndicator(SpotVolatilityIndicatorConfig.defaults(), fastMicro);
        CoreTradingEngine liveEngine = new CoreTradingEngine(
                liveBook, List.of(twap, fastMicro, spotVol), new ParameciumMakerStrategy(cfg), "BTCUSDT", 5_000.0);
        Map<String, OpenOrder> liveOrders = new java.util.HashMap<>();
        liveEngine.setExecutionGateway(new OrderExecutionGateway() {
            @Override
            public void executeOrder(OrderCommand cmd, TradeDirection side, boolean isBuy, int mc, double sh, long ts) {
                echoNew(cmd, side, isBuy, mc, sh, ts);
            }
            @Override
            public void executeOrdersBatch(List<BatchOrderItem> items, long ts) {
                for (BatchOrderItem it : items) {
                    echoNew(it.command(), it.side(), it.isBuy(), it.limitPriceMc(), it.normalizedShares(), ts);
                }
            }
            private void echoNew(OrderCommand cmd, TradeDirection side, boolean isBuy, int mc, double sh, long ts) {
                liveEngine.onExecutionReport(new ExecutionReport(
                        cmd.clientOrderId(), "0x-" + cmd.clientOrderId(), "NEW",
                        cmd.price(), BigDecimal.ZERO, ts, "Resting", true), ts, 10L);
                int tick = mc * 10;
                boolean isUp = side == TradeDirection.UP;
                liveBook.applyTickDelta(isUp, isBuy, tick, liveBook.getRestingDepthAtTick(isUp, isBuy, tick) + sh, ts);
                liveBook.applyTickDelta(!isUp, !isBuy, 10_000 - tick,
                        liveBook.getRestingDepthAtTick(!isUp, !isBuy, 10_000 - tick) + sh, ts);
                liveOrders.put(cmd.clientOrderId(), new OpenOrder(
                        cmd.clientOrderId(), "0x-" + cmd.clientOrderId(), side, isBuy,
                        cmd.orderType(), mc * 1e-3, sh, 0.0, sh, OpenOrder.OrderStatus.OPEN, ts));
            }
            @Override
            public void cancelOrder(String cid, String clobId, long ts) {
                echoCancel(cid, clobId, ts);
            }
            @Override
            public void cancelOrdersBatch(List<String> cids, List<String> clobIds, long ts) {
                for (int i = 0; i < cids.size(); i++) {
                    echoCancel(cids.get(i), clobIds != null && i < clobIds.size() ? clobIds.get(i) : "", ts);
                }
            }
            private void echoCancel(String cid, String clobId, long ts) {
                OpenOrder o = liveOrders.remove(cid);
                if (o != null) {
                    int tick = PolymarketOrderBook.priceToTick(o.limitPrice());
                    boolean isUp = o.side() == TradeDirection.UP;
                    liveBook.applyTickDelta(isUp, o.isBuy(), tick,
                            Math.max(0.0, liveBook.getRestingDepthAtTick(isUp, o.isBuy(), tick) - o.remainingShares()), ts);
                    liveBook.applyTickDelta(!isUp, !o.isBuy(), 10_000 - tick,
                            Math.max(0.0, liveBook.getRestingDepthAtTick(!isUp, !o.isBuy(), 10_000 - tick) - o.remainingShares()), ts);
                }
                liveEngine.onExecutionReport(new ExecutionReport(
                        cid, clobId, "CANCELLED", BigDecimal.ZERO, BigDecimal.ZERO, ts, "Cancelled", false), ts, 10L);
            }
        });

        liveEngine.beginCandleCycle(cStartSec, cStartSec + 300L, 50_000.0, UP_TOKEN, DOWN_TOKEN, true);
        liveEngine.applyAuthoritativeTargetPrice(cStartSec, 50_000.0, cStartMs);
        liveBook.applyTickDelta(true, true, 4900, 100.0, t10s);
        liveBook.applyTickDelta(false, false, 5100, 100.0, t10s);
        liveBook.applyTickDelta(true, false, 5100, 100.0, t10s);
        liveBook.applyTickDelta(false, true, 4900, 100.0, t10s);
        liveEngine.onPolyBoltCryptoPrice(t10s, "btcusd", "chainlink", 50_000.0, t10s);
        liveEngine.onCoinbaseUsdTrade(t10s, 50_000.0, 0.5, true);
        liveEngine.onOrderBookUpdated(t10s);

        // Re-evaluate after own orders are echoed onto LIVE /ws/market -> prices MUST match BACKTEST bit-for-bit!
        long t10_5s = t10s + 500L;
        btEngine.onOrderBookUpdated(t10_5s);
        liveEngine.onOrderBookUpdated(t10_5s);

        List<Long> btUp = btEngine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.UP)
                .map(o -> Math.round(o.limitPrice() * 100.0)).sorted().toList();
        List<Long> liveUp = liveEngine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.UP)
                .map(o -> Math.round(o.limitPrice() * 100.0)).sorted().toList();
        List<Long> btDown = btEngine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.DOWN)
                .map(o -> Math.round(o.limitPrice() * 100.0)).sorted().toList();
        List<Long> liveDown = liveEngine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.DOWN)
                .map(o -> Math.round(o.limitPrice() * 100.0)).sorted().toList();

        assertThat(liveUp).isNotEmpty().isEqualTo(btUp);
        assertThat(liveDown).isNotEmpty().isEqualTo(btDown);
    }

    @Test
    void shouldEnforceNonNegativeUnderweightKeepEdgePreventAtmFallingKnivesAndUnlockWingQuotesAt01And99Cents() {
        long cStartSec = 1_796_523_000L;
        long cStartMs = cStartSec * 1_000L;

        // Config with [0.01, 0.99] wings, strong overweight skew (0.075), underweight skew (0.015), inventoryBboSkewCents=3.0
        ParameciumMakerStrategyConfig cfg = new ParameciumMakerStrategyConfig(
                "5m", 5_000L, 298_000L, 5_000L, 200L,
                0.01, 0.99, 0.008, 0.004, 0.030, 1.0, 0.0,
                0.075, 0.015, 3.0, 6, 20, 2, 1, 40,
                0.28, 40.0, 0.75, 0.0, 0.0, 0.0,
                0.0, 1.0, 0.0,
                false, "pm-updown", UP_TOKEN, DOWN_TOKEN);
        PolymarketOrderBook book = new PolymarketOrderBook();
        ParameciumMakerStrategy strategy = new ParameciumMakerStrategy(cfg);
        EngineFixture fx = createImmediateFixture(book, strategy, 5_000.0);
        CoreTradingEngine engine = fx.engine();
        SimulatedClobExecutionEngine sim = fx.sim();

        engine.beginCandleCycle(cStartSec, cStartSec + 300L, 50_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.applyAuthoritativeTargetPrice(cStartSec, 50_000.0, cStartMs);

        // 1. Seed 20 UP shares so u_Up = +0.50 (OVERWEIGHT) and u_Down = -0.50 (UNDERWEIGHT).
        long t10s = cStartMs + 10_000L;
        engine.onPolyBoltCryptoPrice(t10s, "btcusd", "chainlink", 50_000.0, t10s);
        engine.onCoinbaseUsdTrade(t10s, 50_000.0, 0.5, true);
        setBook(book, t10s, 4800, 5200, 4800, 5200);
        engine.onOrderBookUpdated(t10s);
        sim.onLastTrade(true, false, 4600, 30.0, t10s + 50L, t10s + 50L);
        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(20.0, within(1e-6));

        // 2. Verify passiveOffsetCent is floored at 0 when u_Down = -0.50 (even with inventoryBboSkewCents = 3.0,
        //    which previously produced round(1.0*0.04 + 3.0*(-0.50)) = -1c and jumped ABOVE peerBestBid!).
        //    Also verify UNDERWEIGHT in a deep wing relaxes edge via (1 - gamma) while keeping keepEdge >= 0.0!
        long t250s = cStartMs + 250_000L;
        engine.onPolyBoltCryptoPrice(t250s, "btcusd", "chainlink", 49_950.0, t250s);
        engine.onCoinbaseUsdTrade(t250s, 49_950.0, 0.5, false);
        setBook(book, t250s, 200, 500, 9500, 9800);
        engine.onOrderBookUpdated(t250s);
        List<Long> uwDownCents = engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.DOWN)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList();
        assertThat(uwDownCents).isNotEmpty().contains(95L).allMatch(c -> c <= 95L);

        // 3. Verify non-negative effectiveKeepEdgeMargin: push P_gauss(DOWN) below resting 95c bid ->
        //    resting UNDERWEIGHT 95c bid MUST cancel immediately (previously negative keepEdge kept negative-EV bids!).
        long t251s = cStartMs + 251_000L;
        engine.onPolyBoltCryptoPrice(t251s, "btcusd", "chainlink", 49_985.0, t251s);
        engine.onCoinbaseUsdTrade(t251s, 49_985.0, 0.5, true);
        setBook(book, t251s, 500, 700, 9300, 9500);
        engine.onOrderBookUpdated(t251s);
        assertThat(strategy.getLastModelProbabilityUp()).isGreaterThan(0.06); // P_DOWN < 0.94 < 0.95
        assertThat(engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.DOWN)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList())
                .doesNotContain(95L);

        // 4. Verify Gamma-scaled overweightEdgeSkew + [0.01, 0.99] unlocks 96-99c wing quotes even while OVERWEIGHT!
        //    With u_Up = +0.50 and inventoryBboSkewCents = 3.0: bboCapCent = 98 - round(1.5) = 96c;
        //    old unscaled overweightEdgeSkew (+3.75c) capped fairBidCent at 95c (blocking 96-99c completely),
        //    whereas Gamma-scaled overweightEdgeSkew (+0.57c) allows fairBidCent = 98c -> quotes 96c (bboCap)!
        long t260s = cStartMs + 260_000L;
        engine.onPolyBoltCryptoPrice(t260s, "btcusd", "chainlink", 50_150.0, t260s);
        engine.onCoinbaseUsdTrade(t260s, 50_150.0, 0.5, true);
        setBook(book, t260s, 9800, 9950, 100, 200);
        engine.onOrderBookUpdated(t260s);
        List<Long> owUpWingCents = engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList();
        assertThat(owUpWingCents).as("Gamma-scaled overweightEdgeSkew must unlock 96c+ wing quote while OVERWEIGHT")
                .contains(96L);

        // Also verify 0.01 (1c) and 0.99 (99c) boundaries are unlocked when flat (u = 0)
        // (For 99c post-only BUY UP to be non-crossing under CTF complementarity, DOWN bid must be empty so bestAskUp = 0.999.)
        long t30s = cStartMs + 30_000L;
        PolymarketOrderBook flatBook = new PolymarketOrderBook();
        CoreTradingEngine flatEng = createImmediateFixture(flatBook, new ParameciumMakerStrategy(cfg), 5_000.0).engine();
        flatEng.beginCandleCycle(cStartSec, cStartSec + 300L, 50_000.0, UP_TOKEN, DOWN_TOKEN, true);
        flatEng.applyAuthoritativeTargetPrice(cStartSec, 50_000.0, cStartMs);
        flatEng.onPolyBoltCryptoPrice(t30s, "btcusd", "chainlink", 50_140.0, t30s);
        flatEng.onCoinbaseUsdTrade(t30s, 50_140.0, 0.5, true);
        flatBook.updateObservedLatency(t30s, t30s);
        flatBook.tryAcceptServerTimestamp(true, t30s);
        flatBook.clearSideForSnapshot(true);
        flatBook.setSnapshotLevel(true, true, 9900, 100.0);
        flatBook.setSnapshotLevel(true, false, 9990, 100.0);
        flatBook.finishBookSnapshot(true, t30s);
        flatBook.tryAcceptServerTimestamp(false, t30s);
        flatBook.clearSideForSnapshot(false);
        flatBook.setSnapshotLevel(false, false, 100, 100.0);
        flatBook.finishBookSnapshot(false, t30s);
        flatEng.onOrderBookUpdated(t30s);
        assertThat(flatEng.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList())
                .as("maxQuotePrice = 0.99 must allow 99c wing bid when P_fair = 0.999 and baseEdge = 0.008")
                .contains(99L);

        // Verify 1c bid unlocked when P_fair(DOWN) ~ 0.025 (spot +45 USD), peerBestBid(DOWN) = 1c, and lot >= 100 sh ($1.00 CLOB min notional)
        ParameciumMakerStrategyConfig lowCfg = new ParameciumMakerStrategyConfig(
                "5m", 5_000L, 298_000L, 5_000L, 200L,
                0.01, 0.99, 0.008, 0.004, 0.030, 1.0, 0.0,
                0.075, 0.015, 0.0, 6, 100, 2, 1, 200,
                0.28, 40.0, 0.75, 0.0, 0.0, 0.0,
                0.0, 1.0, 0.0,
                false, "pm-updown", UP_TOKEN, DOWN_TOKEN);
        PolymarketOrderBook lowBook = new PolymarketOrderBook();
        CoreTradingEngine lowEng = createImmediateFixture(lowBook, new ParameciumMakerStrategy(lowCfg), 5_000.0).engine();
        lowEng.beginCandleCycle(cStartSec, cStartSec + 300L, 50_000.0, UP_TOKEN, DOWN_TOKEN, true);
        lowEng.applyAuthoritativeTargetPrice(cStartSec, 50_000.0, cStartMs);
        lowEng.onPolyBoltCryptoPrice(t30s, "btcusd", "chainlink", 50_040.0, t30s);
        lowEng.onCoinbaseUsdTrade(t30s, 50_040.0, 0.5, true);
        setBook(lowBook, t30s, 9700, 9900, 100, 300);
        lowEng.onOrderBookUpdated(t30s);
        assertThat(lowEng.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.DOWN)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList())
                .as("minQuotePrice = 0.01 must allow 1c wing bid")
                .contains(1L);

        // 5. Verify resolvePeerMarketProbUp half-empty peer book guard (peerBidDown <= 0.0 || peerBidUp <= 0.0) in LIVE:
        //    When our own resting LIVE quote (50 sh @ 2c) is the sole bid on weakSide (so raw bestBid/bestAsk are finite
        //    and bookFresh=true, but context.getPeerBestBid(weakSide) == 0.0), resolvePeerMarketProbUp MUST return NaN
        //    instead of synthesizing a bogus 0.5*(0.89 + 1.00) = 0.945 mid (which with baseEdge = 0.060 & w = 1.00 would
        //    cap strongSide fairBid at 88c < 89c). With the guard, it falls back cleanly to P_gauss = 0.960 -> quotes 89c!
        ParameciumMakerStrategyConfig halfBookCfg = new ParameciumMakerStrategyConfig(
                "5m", 5_000L, 298_000L, 5_000L, 200L,
                0.01, 0.99, 0.066, 0.004, 0.0, 0.0, 0.0,
                0.0, 0.0, 0.0, 6, 50, 1, 1, 100,
                0.28, 40.0, 0.75, 0.0, 0.0, 0.0,
                1.00, 0.005, 0.0,
                false, "pm-updown", UP_TOKEN, DOWN_TOKEN);
        for (boolean testEmptyDownPeer : new boolean[]{true, false}) {
            PolymarketOrderBook liveHalfBook = new PolymarketOrderBook();
            liveHalfBook.setMarketTokenIds(UP_TOKEN, DOWN_TOKEN);
            SpotTwapIndicator twap = new SpotTwapIndicator();
            FastSpotMicroIndicator fm = new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults());
            CoreTradingEngine liveHalfEng = new CoreTradingEngine(
                    liveHalfBook, List.of(twap, fm), new ParameciumMakerStrategy(halfBookCfg), "BTCUSDT", 5_000.0);
            // Non-simulated LIVE gateway so getPeerBestBid subtracts our own resting LIVE quote from the book
            liveHalfEng.setExecutionGateway(new OrderExecutionGateway() {
                @Override
                public void executeOrder(OrderCommand cmd, TradeDirection side, boolean isBuy, int mc, double sh, long ts) {
                    liveHalfEng.onExecutionReport(new ExecutionReport(
                            cmd.clientOrderId(), "0x-" + cmd.clientOrderId(), "NEW",
                            cmd.price(), BigDecimal.ZERO, ts, "Resting", true), ts, 10L);
                }

                @Override
                public void cancelOrder(String cid, String clobId, long ts) {
                    liveHalfEng.onExecutionReport(new ExecutionReport(
                            cid, clobId, "CANCELLED", BigDecimal.ZERO, BigDecimal.ZERO, ts, "Cancelled", false), ts, 10L);
                }
            });
            liveHalfEng.beginCandleCycle(cStartSec, cStartSec + 300L, 50_000.0, UP_TOKEN, DOWN_TOKEN, true);
            liveHalfEng.applyAuthoritativeTargetPrice(cStartSec, 50_000.0, cStartMs);

            // Step A: Seed a sole resting 50sh LIVE order on weakSide at 2-3c ($1.00-$1.50 >= $1.00 CLOB min notional)
            long tSeed = cStartMs + 10_000L;
            double seedSpot = testEmptyDownPeer ? 50_029.0 : 49_971.0; // P(weak) ~ 0.097 -> 0.097 - 0.066 = 3c
            liveHalfEng.onPolyBoltCryptoPrice(tSeed, "btcusd", "chainlink", seedSpot, tSeed);
            liveHalfEng.onCoinbaseUsdTrade(tSeed, seedSpot, 0.5, testEmptyDownPeer);
            if (testEmptyDownPeer) {
                setBook(liveHalfBook, tSeed, 8400, 9700, 300, 1600);
            } else {
                setBook(liveHalfBook, tSeed, 300, 1600, 8400, 9700);
            }
            liveHalfEng.onOrderBookUpdated(tSeed);
            TradeDirection weakSide = testEmptyDownPeer ? TradeDirection.DOWN : TradeDirection.UP;
            TradeDirection strongSide = testEmptyDownPeer ? TradeDirection.UP : TradeDirection.DOWN;
            OpenOrder soleWeakBid = liveHalfEng.getOpenOrders().stream()
                    .filter(o -> o.side() == weakSide).findFirst().orElseThrow();
            int weakTick = PolymarketOrderBook.priceToTick(soleWeakBid.limitPrice());
            double weakSh = soleWeakBid.remainingShares();

            // Step B: Drift gently over 10s so cancelProbEma relaxes and soleWeakBid stays open (keepEdge = 0.004),
            //         then peers evacuate weakSide completely while bidding 89c on strongSide (P_gauss(strongSide) ~ 0.958)!
            long tMid = tSeed + 5_000L;
            double midSpot = testEmptyDownPeer ? 50_034.0 : 49_966.0;
            liveHalfEng.onPolyBoltCryptoPrice(tMid, "btcusd", "chainlink", midSpot, tMid);
            liveHalfEng.onCoinbaseUsdTrade(tMid, midSpot, 0.5, testEmptyDownPeer);

            long tHalf = tSeed + 10_000L;
            double strongSpot = testEmptyDownPeer ? 50_040.0 : 49_960.0;
            liveHalfEng.onPolyBoltCryptoPrice(tHalf, "btcusd", "chainlink", strongSpot, tHalf);
            liveHalfEng.onCoinbaseUsdTrade(tHalf, strongSpot, 0.5, testEmptyDownPeer);
            assertThat(liveHalfEng.getOpenOrders()).anyMatch(o -> o.clientOrderId().equals(soleWeakBid.clientOrderId()));
            liveHalfBook.updateObservedLatency(tHalf, tHalf);
            liveHalfBook.tryAcceptServerTimestamp(true, tHalf);
            liveHalfBook.clearSideForSnapshot(true);
            liveHalfBook.tryAcceptServerTimestamp(false, tHalf);
            liveHalfBook.clearSideForSnapshot(false);
            if (testEmptyDownPeer) {
                liveHalfBook.setSnapshotLevel(true, true, 8900, 100.0);
                liveHalfBook.setSnapshotLevel(true, false, 10_000 - weakTick, weakSh);
                liveHalfBook.setSnapshotLevel(false, true, weakTick, weakSh);
                liveHalfBook.setSnapshotLevel(false, false, 1100, 100.0);
            } else {
                liveHalfBook.setSnapshotLevel(true, true, weakTick, weakSh);
                liveHalfBook.setSnapshotLevel(true, false, 1100, 100.0);
                liveHalfBook.setSnapshotLevel(false, true, 8900, 100.0);
                liveHalfBook.setSnapshotLevel(false, false, 10_000 - weakTick, weakSh);
            }
            liveHalfBook.finishBookSnapshot(true, tHalf);
            liveHalfBook.finishBookSnapshot(false, tHalf);
            liveHalfEng.onOrderBookUpdated(tHalf);

            assertThat(liveHalfEng.getOpenOrders().stream()
                    .filter(o -> o.side() == strongSide)
                    .map(o -> Math.round(o.limitPrice() * 100.0)).toList())
                    .as("Half-empty %s peer bid book must bypass bogus L2 Mid (94.5c->87c) and fall back to P_gauss (quoting 89c)",
                            weakSide)
                    .contains(89L);
        }
    }

    @Test
    void isSafeToRestartReturnsFalseWhilePendingSettlementExists() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        book.setMarketTokenIds(UP_TOKEN, DOWN_TOKEN);
        ParameciumMakerStrategy strategy = new ParameciumMakerStrategy(ParameciumMakerStrategyConfig.defaults());
        EngineFixture fx = createImmediateFixture(book, strategy, 1_000.0);
        CoreTradingEngine eng = fx.engine();

        assertThat(strategy.isSafeToRestart()).isTrue();
        eng.restorePendingSettlements(25.0, Map.of(), 0.0, 0.0, 1_000_000L);
        assertThat(strategy.isSafeToRestart()).isFalse();

        eng.restorePendingSettlements(0.0, Map.of(), 0.0, 0.0, 1_000_000L);
        assertThat(strategy.isSafeToRestart()).isTrue();
    }

    private static EngineFixture createImmediateFixture(
            PolymarketOrderBook book,
            TradingStrategy strategy,
            double capitalUsd) {
        SpotTwapIndicator twap = new SpotTwapIndicator();
        FastSpotMicroIndicator fastMicro = new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults());
        SpotVolatilityIndicator spotVol = new SpotVolatilityIndicator(SpotVolatilityIndicatorConfig.defaults(), fastMicro);
        SpotFlowToxicityIndicator flowTox = new SpotFlowToxicityIndicator(SpotFlowToxicityIndicatorConfig.defaults());
        CoreTradingEngine engine = new CoreTradingEngine(
                book,
                List.of(twap, fastMicro, spotVol, flowTox),
                strategy,
                "BTCUSDT",
                capitalUsd
        );
        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 0L, 0L, 0L);
        sim.bind((ts, act) -> act.run(), engine::onExecutionReport);
        engine.setExecutionGateway(sim);
        return new EngineFixture(engine, sim);
    }

    private static void drainScheduled(
            PriorityQueue<ScheduledAction> pq,
            CoreTradingEngine engine,
            long upToMs) {
        while (!pq.isEmpty() && pq.peek().ts() <= upToMs) {
            ScheduledAction item = pq.poll();
            engine.setCurrentClockMs(item.ts());
            item.action().run();
        }
    }

    private static void setBook(
            PolymarketOrderBook book,
            long tsMs,
            int upBidTick,
            int upAskTick,
            int downBidTick,
            int downAskTick) {
        book.updateObservedLatency(tsMs, tsMs);
        book.tryAcceptServerTimestamp(true, tsMs);
        book.clearSideForSnapshot(true);
        book.setSnapshotLevel(true, true, upBidTick, 10.0);
        book.setSnapshotLevel(true, false, upAskTick, 100.0);
        book.finishBookSnapshot(true, tsMs);

        book.tryAcceptServerTimestamp(false, tsMs);
        book.clearSideForSnapshot(false);
        book.setSnapshotLevel(false, true, downBidTick, 10.0);
        book.setSnapshotLevel(false, false, downAskTick, 100.0);
        book.finishBookSnapshot(false, tsMs);
    }

    @Test
    void shouldImmediatelyCancelAllRestingOrdersAndPauseQuotingWhenOrderBookDegrades() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        ParameciumMakerStrategy strategy = new ParameciumMakerStrategy(ParameciumMakerStrategyConfig.defaults());
        CoreTradingEngine engine = createImmediateFixture(book, strategy, 5_000.0).engine();

        long cStartSec = 1_797_434_100L;
        long cStartMs = cStartSec * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 300L, 50_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.applyAuthoritativeTargetPrice(cStartSec, 50_000.0, cStartMs);

        long t10s = cStartMs + 10_000L;
        engine.onPolyBoltCryptoPrice(t10s, "btcusd", "chainlink", 50_000.0, t10s);
        engine.onCoinbaseUsdTrade(t10s, 50_000.0, 0.5, true);
        setBook(book, t10s, 4_900, 5_100, 4_900, 5_100);
        engine.onOrderBookUpdated(t10s);

        assertThat(engine.getOpenOrders()).isNotEmpty();

        // Trigger book-vs-hint divergence > 5c (Dec 16 split-brain scenario)
        long tDegraded = t10s + 500L;
        book.applyBboHint(true, 1_000, 1_100, tDegraded);
        book.applyBboHint(false, 8_900, 9_000, tDegraded);
        engine.onOrderBookUpdated(tDegraded);

        assertThat(engine.isOrderBookHealthy()).isFalse();
        assertThat(engine.getOpenOrders()).isEmpty();

        // Subsequent CEX ticks while book remains degraded MUST NOT place new quotes
        engine.onCoinbaseUsdTrade(tDegraded + 100L, 50_001.0, 0.5, true);
        assertThat(engine.getOpenOrders()).isEmpty();

        // Recovery via fresh full snapshot resumes quoting
        long tRecover = tDegraded + 500L;
        setBook(book, tRecover, 4_900, 5_100, 4_900, 5_100);
        engine.onOrderBookUpdated(tRecover);
        assertThat(engine.isOrderBookHealthy()).isTrue();
        assertThat(engine.getOpenOrders()).isNotEmpty();
    }
}
