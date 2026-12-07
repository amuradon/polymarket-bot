package cz.polymarket.bot.strategy;

import cz.polymarket.bot.domain.OrderBookQuote;
import cz.polymarket.bot.domain.Timeframe;
import cz.polymarket.bot.engine.CoreTradingEngine;
import cz.polymarket.bot.engine.OpenOrder;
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
        assertThat(defaultStrategy.usesIndicatorListener(SpotFlowToxicityListener.class)).isFalse();

        StrategyParameterService paramService = new StrategyParameterService(
                new StrategyRegistry(Map.of(defaultStrategy.getName(), defaultStrategy)));
        StrategyMetadata meta = paramService.getStrategyMetadata("ParameciumMakerStrategy");

        assertThat(meta.name()).isEqualTo("ParameciumMakerStrategy");
        assertThat(meta.timeframe()).isEqualTo("5m");
        assertThat(meta.parameters()).anyMatch(p -> "lotShares".equals(p.name())
                && Integer.valueOf(25).equals(p.defaultValue()) && p.keyParam());
        assertThat(meta.parameters()).anyMatch(p -> "ladderLevels".equals(p.name())
                && Integer.valueOf(2).equals(p.defaultValue()) && p.keyParam());
        assertThat(meta.parameters()).anyMatch(p -> "maxNetImbalanceShares".equals(p.name())
                && Integer.valueOf(150).equals(p.defaultValue()) && p.keyParam());
        assertThat(meta.parameters()).anyMatch(p -> "baseEdgeMargin".equals(p.name())
                && Double.valueOf(0.015).equals(p.defaultValue()) && p.keyParam());

        StrategyParameterService.ConfiguredStrategy custom = paramService.instantiateStrategy(
                "ParameciumMakerStrategy",
                Map.of("lotShares", 15, "ladderLevels", 3, "maxNetImbalanceShares", 120));
        ParameciumMakerStrategy customInst = (ParameciumMakerStrategy) custom.strategy();
        assertThat(customInst.getConfig().lotShares()).isEqualTo(15);
        assertThat(customInst.getConfig().ladderLevels()).isEqualTo(3);
        assertThat(customInst.getConfig().maxNetImbalanceShares()).isEqualTo(120);

        assertThatThrownBy(() -> paramService.instantiateStrategy("ParameciumMakerStrategy", Map.of("lotShares", 4)))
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

        // 2. At T+5s (tau = 295s <= 298s): spot == strike -> P_fair = 0.50 on both UP and DOWN.
        // With baseEdgeMargin = 0.015 -> floor(0.485 * 100) = 48c, 2-level 1c ladder places 48c & 47c (25 sh each) on BOTH sides!
        long t5s = c1StartMs + 5_000L;
        engine.onPolyBoltCryptoPrice(t5s, "btcusd", "chainlink", 50_000.0, t5s);
        engine.onCoinbaseUsdTrade(t5s, 50_000.0, 0.5, true);
        setBook(book, t5s, 4900, 5100, 4900, 5100);
        engine.onOrderBookUpdated(t5s);

        List<OpenOrder> openOrders = engine.getOpenOrders();
        assertThat(openOrders).hasSize(4);
        assertThat(openOrders).allMatch(o -> o.isBuy() && o.orderType() == OrderType.GTC_POST_ONLY && o.originalShares() == 25.0);
        assertThat(openOrders.stream().filter(o -> o.side() == TradeDirection.UP)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList())
                .containsExactlyInAnyOrder(48L, 47L);
        assertThat(openOrders.stream().filter(o -> o.side() == TradeDirection.DOWN)
                .map(o -> Math.round(o.limitPrice() * 100.0)).toList())
                .containsExactlyInAnyOrder(48L, 47L);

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
        assertThat(engine.getOpenOrderCount()).isEqualTo(4);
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
        // 50ms network + 200ms maker CLOB queue => 300ms round-trip ack/cancel latency
        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 50L, 190L, 200L, 0L);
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

        List<String> initialIds = engine.getOpenOrders().stream().map(OpenOrder::clientOrderId).sorted().toList();
        assertThat(initialIds).hasSize(4);

        // 1. Tiny spot wiggle (+0.20 USD -> < 0.2c fair value change): queue-preserving hysteresis keeps exact same order IDs!
        long t11s = cStartMs + 11_000L;
        engine.onCoinbaseUsdTrade(t11s, 50_000.20, 0.5, true);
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

        // 100ms later (cancel still in flight!), another quote arrives -> must NOT exceed 4 open/pending orders total
        long t12_1s = t12s + 100L;
        drainScheduled(pq, engine, t12_1s);
        engine.onCoinbaseUsdTrade(t12_1s, 50_081.0, 0.5, true);
        setBook(book, t12_1s, 6800, 7000, 3000, 3200);
        engine.onOrderBookUpdated(t12_1s);
        assertThat(engine.getOpenOrderCount()).isLessThanOrEqualTo(4);

        // Once in-flight cancel completes (+400ms), strategy cleanly places the repriced ladder!
        drainScheduled(pq, engine, t12s + 800L);
        assertThat(engine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.UP).count()).isEqualTo(2);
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
        ParameciumMakerStrategy strategy = new ParameciumMakerStrategy(ParameciumMakerStrategyConfig.defaults());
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

            // Aggressor sells UP down to 0.47, filling our 0.48 and 0.47 UP maker orders (50 shares per wave)
            sim.onLastTrade(true, false, 4800, 100.0, ts + 100L);
            sim.onLastTrade(true, false, 4700, 100.0, ts + 150L);
        }

        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(150.0, within(1e-6));
        assertThat(engine.getOpenShares(TradeDirection.DOWN)).isCloseTo(0.0, within(1e-6));

        // At +150 net UP imbalance, UP side MUST have 0 resting orders while DOWN side keeps quoting 2 x 25 shares!
        long tCheck = cStartMs + 20_000L;
        setBook(book, tCheck, 4900, 5100, 4900, 5100);
        engine.onOrderBookUpdated(tCheck);
        assertThat(engine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.UP)).isEmpty();
        assertThat(engine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.DOWN)).hasSize(2);

        // Now fill 1 rung (25 shares) on DOWN -> net UP imbalance drops from +150 to +125 (25 shares headroom unlocked on UP!)
        sim.onLastTrade(false, false, 4800, 100.0, tCheck + 200L);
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
        strategy.onOrderBookQuote(new OrderBookQuote(0.49, 0.51, 0.50, 0.49, 0.51, 0.50, c1StartMs - 500L));

        long t10s = c1StartMs + 10_000L;
        engine.onPolyBoltCryptoPrice(t10s, "btcusd", "chainlink", 50_000.0, t10s);
        engine.onCoinbaseUsdTrade(t10s, 50_000.0, 0.5, true);
        setBook(book, t10s, 4900, 5100, 4900, 5100);
        engine.onOrderBookUpdated(t10s);
        assertThat(engine.getOpenOrderCount()).isEqualTo(4);

        // 2. Stale-book defensive cancel: 8 seconds pass with ZERO CLOB orderbook ticks (> maxQuoteAgeMs = 5s),
        //    and BTC drops sharply by -120 USD on CEX -> UP fair value collapses, so resting UP bids MUST be
        //    cancelled immediately without submitting new orders onto the stale book!
        long t18s = c1StartMs + 18_000L;
        engine.onCoinbaseUsdTrade(t18s, 49_880.0, 1.0, false);
        assertThat(engine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.UP)).isEmpty();
        assertThat(engine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.DOWN)).hasSize(2);

        // 3. Exact closing-boundary tick (ts == c1EndMs) must stay inside finishing candle and keep finite P_model(UP).
        engine.onPolyBoltCryptoPrice(c1EndMs, "btcusd", "chainlink", 49_880.0, c1EndMs);
        assertThat(strategy.getLastModelProbabilityUp()).isFinite().isLessThan(0.10);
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
        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 0L, 0L, 0L, 0L);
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
}
