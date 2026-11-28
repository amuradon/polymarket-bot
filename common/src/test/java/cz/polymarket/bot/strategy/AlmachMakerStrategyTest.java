package cz.polymarket.bot.strategy;

import cz.polymarket.bot.domain.TradeRecord;
import cz.polymarket.bot.engine.CoreTradingEngine;
import cz.polymarket.bot.engine.SimulatedClobExecutionEngine;
import cz.polymarket.bot.indicators.FastSpotMicroIndicator;
import cz.polymarket.bot.indicators.FastSpotMicroIndicatorConfig;
import cz.polymarket.bot.indicators.SpotTwapIndicator;
import cz.polymarket.bot.orderbook.PolymarketOrderBook;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * Deterministic unit tests for {@link AlmachMakerStrategy} ({@code almach++}):
 * <ul>
 *   <li>Conservative {@code 5 sh} {@code GTC_POST_ONLY} quoting &amp; {@code StrategyParameterService} introspection</li>
 *   <li>Strict ban on {@code <= $0.05} lottery quotes and {@code > $0.88} fresh unpaired quotes</li>
 *   <li>{@code 50 ms} CEX Cancel Shield firing immediately inside {@code onFastSpotMicro}</li>
 *   <li>Opposite-side pair lock ({@code VWAP_held + p_opp <= 0.985}) + automatic mid-candle {@code MERGE} &amp; {@code 5s}/{@code 31s} settlement delays</li>
 *   <li>{@code tau < 15s} resting order cleanup and cooperative restart ({@code onShutdownRequested} / {@code isSafeToRestart})</li>
 * </ul>
 */
class AlmachMakerStrategyTest {

    private static final String UP_TOKEN = "BTC-UP";
    private static final String DOWN_TOKEN = "BTC-DOWN";

    @Test
    void shouldIntrospectParametersAndQuote5SharePostOnlyOrdersWhileBanningSubFiveCentQuotes() {
        AlmachMakerStrategy defaultStrategy = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        StrategyParameterService paramService = new StrategyParameterService(
                new StrategyRegistry(Map.of(defaultStrategy.getName(), defaultStrategy)));

        StrategyMetadata meta = paramService.getStrategyMetadata("AlmachMakerStrategy");
        assertThat(meta.name()).isEqualTo("AlmachMakerStrategy");
        assertThat(meta.parameters()).anyMatch(p -> "baseClipShares".equals(p.name()) && Integer.valueOf(5).equals(p.defaultValue()));

        PolymarketOrderBook book = new PolymarketOrderBook();
        CoreTradingEngine engine = createEngine(book, defaultStrategy, 100.0);
        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        // 1. Sub-$0.05 Down bid ($0.04 / $0.05) and >$0.88 Up bid ($0.95 / $0.96) when spot jumped +$200:
        //    BOTH sides must be strictly skipped (Down <= $0.05 lottery ban; Up > $0.88 fresh cap)!
        long t1 = cStartMs + 60_000L;
        engine.onPolyBoltCryptoPrice(t1, "btcusd", "chainlink", 90_200.0, t1);
        engine.onFastSpotMicro(t1, "btcusd", 90_200.0, 0.0, 0.0);
        setBook(book, t1, 9500, 9600, 400, 500);
        engine.onOrderBookUpdated(t1);
        assertThat(engine.getOpenOrderCount()).isZero();

        // 2. Stabilized favored UP regime (spot settles around 90,140 vs target 90,000, UP 0.68/0.71, DOWN 0.29/0.32):
        //    Places 5-share GTC_POST_ONLY order ONLY on favored UP side (never catching OTM DOWN)!
        long t2Warm = cStartMs + 118_000L;
        engine.onPolyBoltCryptoPrice(t2Warm, "btcusd", "chainlink", 90_138.0, t2Warm);
        engine.onFastSpotMicro(t2Warm, "btcusd", 90_138.0, 0.10, 0.0);
        long t2 = cStartMs + 120_000L;
        engine.onPolyBoltCryptoPrice(t2, "btcusd", "chainlink", 90_140.0, t2);
        engine.onFastSpotMicro(t2, "btcusd", 90_140.0, 0.15, 2.0);
        setBook(book, t2, 6800, 7100, 2900, 3200);
        engine.onOrderBookUpdated(t2);

        assertThat(engine.getOpenOrderCount()).isEqualTo(1);
        assertThat(engine.getOpenOrders()).allSatisfy(o -> {
            assertThat(o.side()).isEqualTo(TradeDirection.UP);
            assertThat(o.orderType()).isEqualTo(OrderType.GTC_POST_ONLY);
            assertThat(o.originalShares()).isEqualTo(5.0);
            assertThat(o.limitPrice()).isBetween(0.50, 0.72);
        });
    }

    @Test
    void shouldImmediatelyCancelExposedRestingBidOn50msAdverseCexImpulse() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        AlmachMakerStrategy strategy = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        CoreTradingEngine engine = createEngine(book, strategy, 100.0);

        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        long tQuote = cStartMs + 120_000L;
        engine.onPolyBoltCryptoPrice(tQuote, "btcusd", "chainlink", 90_140.0, tQuote);
        engine.onFastSpotMicro(tQuote, "btcusd", 90_140.0, 0.20, 1.0);
        setBook(book, tQuote, 6800, 7100, 2900, 3200);
        engine.onOrderBookUpdated(tQuote);

        assertThat(engine.getOpenOrders()).anyMatch(o -> o.side() == TradeDirection.UP);

        // 50ms later: CEX Direct-USD drops -$14 ($90,140 -> $90,126 >= $10 threshold) WITHOUT any CLOB update yet!
        long tDrop = tQuote + 50L;
        engine.onFastSpotMicro(tDrop, "btcusd", 90_126.0, -0.45, -14.0);

        // Resting UP bid MUST be cancelled immediately by Layer 3 Cancel Shield!
        assertThat(engine.getOpenOrders()).noneMatch(o -> o.side() == TradeDirection.UP);
    }

    @Test
    void shouldPairOppositeSideAndExecuteMidCandleMergeWith5sSettlementDelay() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        AlmachMakerStrategy strategy = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        CoreTradingEngine engine = createEngine(book, strategy, 100.0);
        engine.setMergeSettlementDelayMs(CoreTradingEngine.DEFAULT_MERGE_SETTLEMENT_DELAY_MS);
        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 0L, 0L);
        sim.bind((ts, act) -> act.run(), engine::onExecutionReport);
        engine.setExecutionGateway(sim);

        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        // Step 1: Quote UP 5 sh @ $0.68 and fill passively via last_trade_price cross
        long t1 = cStartMs + 100_000L;
        engine.onPolyBoltCryptoPrice(t1, "btcusd", "chainlink", 90_140.0, t1);
        engine.onFastSpotMicro(t1, "btcusd", 90_140.0, 0.20, 1.0);
        setBook(book, t1, 6800, 7100, 2900, 3200);
        engine.onOrderBookUpdated(t1);
        assertThat(engine.getOpenOrders()).anyMatch(o -> o.side() == TradeDirection.UP);

        // Fill the resting UP order (150 sh trade sweeps queueAhead=100 + our 5 sh)
        long tFillUp = t1 + 500L;
        engine.setCurrentClockMs(tFillUp);
        sim.onLastTrade(true, false, 6800, 150.0, tFillUp);
        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(5.0, within(1e-6));
        double upVwap = engine.getOpenPositionVwap(TradeDirection.UP);
        assertThat(upVwap).isLessThanOrEqualTo(0.68);

        // Step 2a: If DOWN is $0.45 (0.68 + 0.45 = $1.13 > 0.985), Almach MUST NOT post a guaranteed-loss merge!
        long tTooExpensive = tFillUp + 2_000L;
        engine.onPolyBoltCryptoPrice(tTooExpensive, "btcusd", "chainlink", 89_985.0, tTooExpensive);
        engine.onFastSpotMicro(tTooExpensive, "btcusd", 89_985.0, -0.15, -2.0);
        setBook(book, tTooExpensive, 5100, 5500, 4500, 4900);
        engine.onOrderBookUpdated(tTooExpensive);
        assertThat(engine.getOpenOrders()).noneMatch(o -> o.side() == TradeDirection.DOWN);

        // Step 2b: DOWN bid is $0.28 while BTC mean-reverts ($89,985) so conservative DOWN fair value >= 0.295:
        //          upVwap ($0.68) + downBid ($0.28) = $0.96 <= 0.985 -> Almach quotes DOWN 5 sh pairing leg!
        long t2 = tFillUp + 4_000L;
        engine.onPolyBoltCryptoPrice(t2, "btcusd", "chainlink", 89_985.0, t2);
        engine.onFastSpotMicro(t2, "btcusd", 89_985.0, -0.15, -2.0);
        setBook(book, t2, 6800, 7100, 2800, 3200);
        engine.onOrderBookUpdated(t2);
        assertThat(engine.getOpenOrders()).anyMatch(o -> o.side() == TradeDirection.DOWN);

        // Fill the resting DOWN pairing order -> automatically triggers requestMergePairedPositions()!
        long tFillDown = t2 + 500L;
        engine.setCurrentClockMs(tFillDown);
        sim.onLastTrade(false, false, 2800, 150.0, tFillDown);

        // Paired 5 UP + 5 DOWN shares are immediately merged!
        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(0.0, within(1e-6));
        assertThat(engine.getOpenShares(TradeDirection.DOWN)).isCloseTo(0.0, within(1e-6));
        List<TradeRecord> history = engine.getCompletedTradesHistory();
        assertThat(history).hasSize(1);
        assertThat(history.getFirst().exitReason()).isEqualTo("Paired Merge ($1.00)");
        assertThat(history.getFirst().netPnl()).isGreaterThan(0.15); // >= 5 * $0.04 = $0.20 risk-free profit!

        // Proceeds ($5.00) are held in pendingSettlementUsd for 5,000ms before unlocking into cashBalanceUsd
        assertThat(engine.getPendingSettlementUsd()).isCloseTo(5.0, within(1e-6));
        double cashBeforeUnlock = engine.getCashBalanceUsd();
        engine.advanceAndFlushSettlements(tFillDown + 4_999L);
        assertThat(engine.getCashBalanceUsd()).isCloseTo(cashBeforeUnlock, within(1e-6));

        engine.advanceAndFlushSettlements(tFillDown + 5_000L);
        assertThat(engine.getPendingSettlementUsd()).isCloseTo(0.0, within(1e-6));
        assertThat(engine.getCashBalanceUsd()).isCloseTo(engine.getRealizedEquityUsd(), within(1e-6));
    }

    @Test
    void shouldCancelRestingOrdersInsideFinal15SecondsAndSupportCooperativeRestart() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        AlmachMakerStrategy strategy = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        CoreTradingEngine engine = createEngine(book, strategy, 100.0);

        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        long cEndMs = (cStartSec + 900L) * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        long tMid = cStartMs + 200_000L;
        engine.onPolyBoltCryptoPrice(tMid, "btcusd", "chainlink", 90_140.0, tMid);
        engine.onFastSpotMicro(tMid, "btcusd", 90_140.0, 0.20, 1.0);
        setBook(book, tMid, 6800, 7100, 2900, 3200);
        engine.onOrderBookUpdated(tMid);
        assertThat(engine.getOpenOrderCount()).isGreaterThan(0);
        assertThat(strategy.isSafeToRestart()).isFalse();

        // Enter tau < 15s (cEndMs - 10_000ms) -> resting quotes cancelled automatically!
        long tEndZone = cEndMs - 10_000L;
        setBook(book, tEndZone, 6800, 7100, 2900, 3200);
        engine.onOrderBookUpdated(tEndZone);
        assertThat(engine.getOpenOrderCount()).isZero();
        assertThat(strategy.isSafeToRestart()).isTrue();

        // Cooperative shutdown prevents new quotes until cancelled
        strategy.onShutdownRequested();
        long tNext = cEndMs + 100_000L;
        engine.beginCandleCycle(cStartSec + 900L, cStartSec + 1800L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cEndMs, "btcusd", "chainlink", 90_000.0, 60, cEndMs);
        engine.onPolyBoltCryptoPrice(tNext, "btcusd", "chainlink", 90_140.0, tNext);
        engine.onFastSpotMicro(tNext, "btcusd", 90_140.0, 0.20, 1.0);
        setBook(book, tNext, 6800, 7100, 2900, 3200);
        engine.onOrderBookUpdated(tNext);
        assertThat(engine.getOpenOrderCount()).isZero();
    }

    private static CoreTradingEngine createEngine(
            PolymarketOrderBook book,
            AlmachMakerStrategy strategy,
            double capitalUsd) {
        CoreTradingEngine engine = new CoreTradingEngine(
                book,
                new SpotTwapIndicator(),
                new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults()),
                strategy,
                "BTCUSDT",
                capitalUsd
        );
        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 0L, 0L);
        sim.bind((ts, act) -> act.run(), engine::onExecutionReport);
        engine.setExecutionGateway(sim);
        return engine;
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
        book.setSnapshotLevel(true, true, upBidTick, 100.0);
        book.setSnapshotLevel(true, false, upAskTick, 100.0);
        book.finishBookSnapshot(true, tsMs);

        book.tryAcceptServerTimestamp(false, tsMs);
        book.clearSideForSnapshot(false);
        book.setSnapshotLevel(false, true, downBidTick, 100.0);
        book.setSnapshotLevel(false, false, downAskTick, 100.0);
        book.finishBookSnapshot(false, tsMs);
    }
}
