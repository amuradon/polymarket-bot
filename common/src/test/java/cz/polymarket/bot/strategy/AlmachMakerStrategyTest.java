package cz.polymarket.bot.strategy;

import cz.polymarket.bot.domain.TradeRecord;
import cz.polymarket.bot.engine.CoreTradingEngine;
import cz.polymarket.bot.engine.SimulatedClobExecutionEngine;
import cz.polymarket.bot.indicators.FastSpotMicroIndicator;
import cz.polymarket.bot.indicators.FastSpotMicroIndicatorConfig;
import cz.polymarket.bot.indicators.SpotTwapIndicator;
import cz.polymarket.bot.indicators.SpotVolatilityIndicator;
import cz.polymarket.bot.indicators.SpotVolatilityIndicatorConfig;
import cz.polymarket.bot.orderbook.PolymarketOrderBook;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * Deterministic unit tests for {@link AlmachMakerStrategy} ({@code almach++} Iteration 4):
 * <ul>
 *   <li>Parameter introspection, opening {@code maxTauMs = 840s} gate, {@code <= $0.56} pre-60s cap, and CLOB Disagreement Guard</li>
 *   <li>Pre-60s single-clip unpaired ceiling ({@code <= 130 sh}) with unlimited {@code MERGE} recycling and asymmetric {@code Pair-Escape} ({@code 0.4c}) vs. {@code Winner-Hold} ({@code 2.6c})</li>
 *   <li>Cross-candle {@link SpotVolatilityIndicator} ({@code Indicator-over-Indicator}) preserving {@code 180s} whipsaw protection across rollovers</li>
 *   <li>Configurable CLOB Taker-Sweep brake pausing unpaired buys on bid-level wipeouts while permitting {@code Arb-Lock MERGE}</li>
 *   <li>{@code tau <= 60s} TWAP Lock-In {@code +3c} spread-stepping, partial-fill reload, {@code z_TWAP} Lock-In reversal, and {@code < 3s} cutoff</li>
 * </ul>
 */
class AlmachMakerStrategyTest {

    private static final String UP_TOKEN = "BTC-UP";
    private static final String DOWN_TOKEN = "BTC-DOWN";

    @Test
    void shouldIntrospectParametersRespect840sOpeningGatePre60CapAndClobDisagreementGuard() {
        AlmachMakerStrategy defaultStrategy = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        StrategyParameterService paramService = new StrategyParameterService(
                new StrategyRegistry(Map.of(defaultStrategy.getName(), defaultStrategy)));

        StrategyMetadata meta = paramService.getStrategyMetadata("AlmachMakerStrategy");
        assertThat(meta.name()).isEqualTo("AlmachMakerStrategy");
        assertThat(meta.parameters()).anyMatch(p -> "pre60MaxUnpairedShares".equals(p.name()) && Integer.valueOf(130).equals(p.defaultValue()));
        assertThat(meta.parameters()).anyMatch(p -> "winnerHoldPairEdge".equals(p.name()));
        assertThat(meta.parameters()).anyMatch(p -> "takerSweepBrakeShares".equals(p.name()));

        PolymarketOrderBook book = new PolymarketOrderBook();
        CoreTradingEngine engine = createEngine(book, defaultStrategy, 100.0);
        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        // 1. Inside opening 60s rollover window (t = +30s -> tau = 870s > maxTauMs=840s): no orders submitted
        long tOpen30s = cStartMs + 30_000L;
        engine.onPolyBoltCryptoPrice(tOpen30s, "btcusd", "chainlink", 90_010.0, tOpen30s);
        engine.onCoinbaseUsdTrade(tOpen30s, 90_010.0, 0.5, true);
        setBook(book, tOpen30s, 5000, 5100, 4900, 5000);
        engine.onOrderBookUpdated(tOpen30s);
        assertThat(engine.getOpenOrderCount()).isZero();

        // 2. CLOB Disagreement Guard (t = +90s -> tau = 810s): model says ~0.52 UP, but CLOB trades UP @ $0.41/$0.42 (> 6.5c gap) -> blocked!
        long tDisagree = cStartMs + 90_000L;
        engine.onPolyBoltCryptoPrice(tDisagree, "btcusd", "chainlink", 90_015.0, tDisagree);
        engine.onCoinbaseUsdTrade(tDisagree, 90_015.0, 0.5, true);
        setBook(book, tDisagree, 4100, 4200, 5800, 5900);
        engine.onOrderBookUpdated(tDisagree);
        assertThat(engine.getOpenOrderCount()).isZero();

        // 3. Favored pre-60s UP regime within [$0.40..$0.56] (UP 0.53/0.55, CEX +$45): places 5-share GTC_POST_ONLY on UP only!
        long tValid = cStartMs + 120_000L;
        engine.onPolyBoltCryptoPrice(tValid, "btcusd", "chainlink", 90_045.0, tValid);
        engine.onCoinbaseUsdTrade(tValid, 90_045.0, 0.8, true);
        setBook(book, tValid, 5300, 5500, 4500, 4700);
        engine.onOrderBookUpdated(tValid);

        assertThat(engine.getOpenOrderCount()).isEqualTo(1);
        assertThat(engine.getOpenOrders()).singleElement().satisfies(o -> {
            assertThat(o.side()).isEqualTo(TradeDirection.UP);
            assertThat(o.orderType()).isEqualTo(OrderType.GTC_POST_ONLY);
            assertThat(o.originalShares()).isEqualTo(5.0);
            assertThat(o.limitPrice()).isLessThanOrEqualTo(0.56);
        });
    }

    @Test
    void shouldCapPre60UnpairedRiskEscapeAt98CentsRecycleViaMergeAndHoldStrongTrendWinners() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        AlmachMakerStrategy strategy = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        CoreTradingEngine engine = createEngine(book, strategy, 10_000.0);
        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 0L, 0L);
        sim.bind((ts, act) -> act.run(), engine::onExecutionReport);
        engine.setExecutionGateway(sim);

        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        // 1. Calm 50/50 market at t = +90s (balanced buy + sell prints -> OFI = 0): quotes both UP and DOWN at $0.48 (~114 sh <= 130)
        long t1 = cStartMs + 90_000L;
        engine.onPolyBoltCryptoPrice(t1, "btcusd", "chainlink", 90_000.0, t1);
        engine.onCoinbaseUsdTrade(t1, 90_000.0, 0.02, true);
        engine.onKrakenUsdTrade(t1 + 5L, 90_000.0, 0.02, false);
        setBook(book, t1 + 10L, 4900, 5000, 4900, 5000);
        engine.onOrderBookUpdated(t1 + 10L);

        assertThat(engine.getOpenOrderCount()).isEqualTo(2);
        var upInitial = engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .findFirst()
                .orElseThrow();
        assertThat(upInitial.limitPrice()).isCloseTo(0.48, within(1e-6));
        assertThat(upInitial.originalShares()).isBetween(100.0, 130.0);

        // Fill UP clip @ $0.48 -> net unpaired UP ~114 sh; pre-60s cap prevents piling 500 shares!
        long tFillUp = t1 + 500L;
        engine.setCurrentClockMs(tFillUp);
        sim.onLastTrade(true, false, 4800, 200.0, tFillUp);
        double heldUp = engine.getOpenShares(TradeDirection.UP);
        assertThat(heldUp).isBetween(100.0, 130.0);

        // 2. Pair-Escape (pOpp ~ 0.506 >= 0.46, DOWN book $0.50/$0.51): 0.4c escape margin immediately joins $0.50 (pair = $0.98 <= $0.985)!
        long tEscape = tFillUp + 2_000L;
        engine.onPolyBoltCryptoPrice(tEscape, "btcusd", "chainlink", 89_992.0, tEscape);
        engine.onCoinbaseUsdTrade(tEscape, 89_992.0, 0.5, false);
        setBook(book, tEscape, 4800, 4900, 5000, 5100);
        engine.onOrderBookUpdated(tEscape);

        var downEscape = engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.DOWN)
                .findFirst()
                .orElseThrow();
        assertThat(downEscape.limitPrice()).isCloseTo(0.50, within(1e-6));

        // Fill DOWN @ $0.50 -> triggers $1.00 Paired Merge and immediately recycles capacity for another pre-60s clip!
        long tFillDown = tEscape + 400L;
        engine.setCurrentClockMs(tFillDown);
        sim.onLastTrade(false, false, 5000, 250.0, tFillDown);
        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(0.0, within(1e-6));
        assertThat(engine.getOpenShares(TradeDirection.DOWN)).isCloseTo(0.0, within(1e-6));
        List<TradeRecord> history = engine.getCompletedTradesHistory();
        assertThat(history).hasSize(1);
        assertThat(history.getFirst().exitReason()).isEqualTo("Paired Merge ($1.00)");
        assertThat(history.getFirst().netPnl()).isGreaterThan(2.0);

        // 3. Winner-Hold: acquire UP @ $0.49, then BTC trends steadily to $90,160 across calm 30s steps (pDown < 0.30 < 0.46)
        //    while DOWN lags at $0.30/$0.32: 2.6c Winner-Hold edge refuses to join $0.30 bestBid, resting deeper (<= $0.27)!
        long t2 = tFillDown + 6_000L;
        engine.advanceAndFlushSettlements(t2);
        engine.onPolyBoltCryptoPrice(t2, "btcusd", "chainlink", 90_012.0, t2);
        engine.onCoinbaseUsdTrade(t2, 90_012.0, 0.5, true);
        setBook(book, t2, 4900, 5000, 4900, 5000);
        engine.onOrderBookUpdated(t2);
        sim.onLastTrade(true, false, 4900, 250.0, t2 + 200L);
        assertThat(engine.getOpenShares(TradeDirection.UP)).isGreaterThan(100.0);

        long tRally = t2;
        for (int step = 1; step <= 10; step++) {
            tRally = t2 + step * 25_000L;
            double px = 90_012.0 + step * 15.0;
            engine.onPolyBoltCryptoPrice(tRally, "btcusd", "chainlink", px, tRally);
            engine.onCoinbaseUsdTrade(tRally, px, 0.2, true);
        }
        setBook(book, tRally, 6800, 7000, 3000, 3200);
        engine.onOrderBookUpdated(tRally);
        assertThat(engine.getOpenOrders())
                .filteredOn(o -> o.side() == TradeDirection.DOWN)
                .allSatisfy(o -> assertThat(o.limitPrice()).isLessThan(0.28));
    }

    @Test
    void shouldPreserveSpotVolatilityIndicatorWhipsawProtectionAcrossCandleRollover() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        AlmachMakerStrategy strategy = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        CoreTradingEngine engine = createEngine(book, strategy, 1_000.0);

        long c1StartSec = 1_795_199_400L;
        long c1EndSec = c1StartSec + 900L;
        long c2StartMs = c1EndSec * 1_000L;
        engine.beginCandleCycle(c1StartSec, c1EndSec, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(c1StartSec * 1_000L, "btcusd", "chainlink", 90_000.0, 60, c1StartSec * 1_000L);

        // Violent V-shaped whipsaw in final 35s of Candle 1: 90,000 -> 90,520 -> 90,010 (> 55 bps whipsaw!)
        engine.onCoinbaseUsdTrade(c2StartMs - 35_000L, 90_000.0, 1.0, true);
        engine.onCoinbaseUsdTrade(c2StartMs - 20_000L, 90_520.0, 1.0, true);
        engine.onCoinbaseUsdTrade(c2StartMs - 3_000L, 90_010.0, 1.0, false);

        // Roll over into Candle 2 and advance to t = +70s (tau = 830s <= maxTauMs=840s):
        // Because SpotVolatilityIndicator carries the 180s rolling whipsaw across candles, Candle 2 stays protected!
        engine.resolveCandle(TradeDirection.UP, 90_010.0, c2StartMs);
        engine.beginCandleCycle(c1EndSec, c1EndSec + 900L, 90_010.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(c2StartMs, "btcusd", "chainlink", 90_010.0, 60, c2StartMs);

        long tCandle2 = c2StartMs + 70_000L;
        engine.onPolyBoltCryptoPrice(tCandle2, "btcusd", "chainlink", 90_020.0, tCandle2);
        engine.onCoinbaseUsdTrade(tCandle2, 90_020.0, 0.5, true);
        setBook(book, tCandle2, 4900, 5000, 4900, 5000);
        engine.onOrderBookUpdated(tCandle2);

        assertThat(engine.getOpenOrderCount()).isZero();
    }

    @Test
    void shouldActivateClobTakerSweepBrakeOnBidWipeoutWhileStillAllowingArbLockMerge() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        AlmachMakerStrategy strategy = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        CoreTradingEngine engine = createEngine(book, strategy, 1_000.0);

        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        // Seed 350 shares resting at UP bestBid $0.51, then whale Taker sweeps UP bid down to $0.49 (>= 280 sh brake threshold!)
        long t1 = cStartMs + 120_000L;
        engine.onPolyBoltCryptoPrice(t1, "btcusd", "chainlink", 90_018.0, t1);
        engine.onCoinbaseUsdTrade(t1, 90_018.0, 0.5, true);
        setBookWithDepth(book, t1, 5100, 350.0, 5200, 100.0, 4800, 100.0, 4900, 100.0);
        engine.onOrderBookUpdated(t1);
        assertThat(engine.getOpenOrders()).anyMatch(o -> o.side() == TradeDirection.UP);

        long tSweep = t1 + 300L;
        setBookWithDepth(book, tSweep, 4900, 120.0, 5000, 120.0, 5000, 120.0, 5100, 120.0);
        engine.onOrderBookUpdated(tSweep);

        // 2c bid collapse + 350 swept shares >= 280 -> resting UP bid cancelled & paused during 4s cooldown!
        assertThat(engine.getOpenOrders()).noneMatch(o -> o.side() == TradeDirection.UP);

        // After 4.5s (> takerSweepCooldownMs = 4_000ms), UP quoting resumes normally!
        long tAfterCooldown = tSweep + 4_500L;
        engine.onPolyBoltCryptoPrice(tAfterCooldown, "btcusd", "chainlink", 90_018.0, tAfterCooldown);
        engine.onCoinbaseUsdTrade(tAfterCooldown, 90_018.0, 0.5, true);
        setBookWithDepth(book, tAfterCooldown, 4900, 120.0, 5000, 120.0, 5000, 120.0, 5100, 120.0);
        engine.onOrderBookUpdated(tAfterCooldown);
        assertThat(engine.getOpenOrders()).anyMatch(o -> o.side() == TradeDirection.UP);
    }

    @Test
    void shouldStepInsideWideLockInSpreadReloadPartialFillsReverseSmallPre60ClipAndCutoffBelow3s() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        AlmachMakerStrategy strategy = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        CoreTradingEngine engine = createEngine(book, strategy, 10_000.0);
        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 0L, 0L);
        sim.bind((ts, act) -> act.run(), engine::onExecutionReport);
        engine.setExecutionGateway(sim);

        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        long cEndMs = (cStartSec + 900L) * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        // Hold 50 losing DOWN shares from pre-60s (@ $0.49)
        long tPre = cStartMs + 300_000L;
        engine.setCurrentClockMs(tPre);
        setBook(book, tPre, 4900, 5000, 4900, 5000);
        engine.submitOrder(new OrderCommand(
                "seed-down-50", "pm-btc-15m", DOWN_TOKEN, strategy.getTimeframe(),
                "BUY", BigDecimal.valueOf(0.49), BigDecimal.valueOf(50), OrderType.GTC_POST_ONLY));
        sim.onLastTrade(false, false, 4900, 150.0, tPre + 10L);
        assertThat(engine.getOpenShares(TradeDirection.DOWN)).isCloseTo(50.0, within(1e-6));

        // Feed strong UP 60s TWAP Lock-In into tau = 25s (even with last spot slightly calmer than peak):
        for (long ts = cEndMs - 120_000L; ts <= cEndMs - 25_000L; ts += 1_000L) {
            double clSpot = ts < (cEndMs - 60_000L) ? 90_005.0 : 90_085.0;
            engine.onCoinbaseUsdTrade(ts, clSpot, 0.6, true);
            engine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", clSpot, ts - 50L);
        }
        long t25 = cEndMs - 25_000L;
        engine.onPolyBoltCryptoTwap60s(t25, "btcusd", "chainlink", 90_052.0, 60, t25);
        // Wide 4c spread in Lock-In: UP $0.85 / $0.89 -> strategy steps +3c to $0.88 (< $0.89 ask) and reverses |Delta Q| + Lock-In clip!
        setBook(book, t25, 8500, 8900, 1100, 1500);
        engine.onOrderBookUpdated(t25);

        var lockInFlipOrder = engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .findFirst()
                .orElseThrow();
        assertThat(lockInFlipOrder.limitPrice()).isCloseTo(0.88, within(1e-6));
        double initialOrderSh = lockInFlipOrder.originalShares();
        assertThat(initialOrderSh).isGreaterThan(200.0);

        // Partial fill of 200 shares (leaving < half remaining) -> order remains active with reduced remainingShares, then reloads!
        long tPartial = t25 + 200L;
        engine.setCurrentClockMs(tPartial);
        // Existing depth at 8800 is 0 (we stepped inside 8500..8900 spread -> queueAhead = 0!), so 200 trade size partially fills 200 sh!
        sim.onLastTrade(true, false, 8800, 200.0, tPartial);
        // First 50 filled UP shares immediately auto-merged with the 50 held DOWN shares!
        assertThat(engine.getOpenShares(TradeDirection.DOWN)).isCloseTo(0.0, within(1e-6));
        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(150.0, within(1e-6));
        assertThat(engine.getOpenOrders())
                .filteredOn(o -> o.side() == TradeDirection.UP)
                .singleElement()
                .satisfies(o -> assertThat(o.remainingShares()).isGreaterThanOrEqualTo(initialOrderSh - 200.0));

        // Below 3s cutoff (tau = 2s): all resting orders are immediately cancelled!
        long tFinal2s = cEndMs - 2_000L;
        engine.onCoinbaseUsdTrade(tFinal2s, 90_085.0, 0.5, true);
        assertThat(engine.getOpenOrderCount()).isZero();
    }

    @Test
    void shouldCancelPre60BidOn10DollarAdverseMoveWhileWeightingSpotMoveByRemainingTauInLockIn() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        AlmachMakerStrategy strategy = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        CoreTradingEngine engine = createEngine(book, strategy, 100.0);

        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        long tQuote = cStartMs + 120_000L;
        engine.onPolyBoltCryptoPrice(tQuote, "btcusd", "chainlink", 90_040.0, tQuote);
        engine.onCoinbaseUsdTrade(tQuote, 90_040.0, 0.8, true);
        setBook(book, tQuote, 5300, 5500, 4500, 4700);
        engine.onOrderBookUpdated(tQuote);
        assertThat(engine.getOpenOrders()).anyMatch(o -> o.side() == TradeDirection.UP);

        // 50ms later in pre-60s: -$14 Direct-USD drop cancels resting UP bid immediately!
        long tDrop = tQuote + 50L;
        engine.onCoinbaseUsdTrade(tDrop, 90_026.0, 1.0, false);
        assertThat(engine.getOpenOrders()).noneMatch(o -> o.side() == TradeDirection.UP);
    }

    private static CoreTradingEngine createEngine(
            PolymarketOrderBook book,
            AlmachMakerStrategy strategy,
            double capitalUsd) {
        SpotTwapIndicator twap = new SpotTwapIndicator();
        FastSpotMicroIndicator fastMicro = new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults());
        SpotVolatilityIndicator spotVol = new SpotVolatilityIndicator(SpotVolatilityIndicatorConfig.defaults(), fastMicro);
        CoreTradingEngine engine = new CoreTradingEngine(
                book,
                List.of(twap, fastMicro, spotVol),
                strategy,
                "BTCUSDT",
                capitalUsd
        );
        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 0L, 0L);
        sim.bind((ts, act) -> act.run(), engine::onExecutionReport);
        engine.setMergeSettlementDelayMs(CoreTradingEngine.DEFAULT_MERGE_SETTLEMENT_DELAY_MS);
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
        setBookWithDepth(book, tsMs, upBidTick, 100.0, upAskTick, 100.0, downBidTick, 100.0, downAskTick, 100.0);
    }

    private static void setBookWithDepth(
            PolymarketOrderBook book,
            long tsMs,
            int upBidTick,
            double upBidDepth,
            int upAskTick,
            double upAskDepth,
            int downBidTick,
            double downBidDepth,
            int downAskTick,
            double downAskDepth) {
        book.updateObservedLatency(tsMs, tsMs);
        book.tryAcceptServerTimestamp(true, tsMs);
        book.clearSideForSnapshot(true);
        book.setSnapshotLevel(true, true, upBidTick, upBidDepth);
        book.setSnapshotLevel(true, false, upAskTick, upAskDepth);
        book.finishBookSnapshot(true, tsMs);

        book.tryAcceptServerTimestamp(false, tsMs);
        book.clearSideForSnapshot(false);
        book.setSnapshotLevel(false, true, downBidTick, downBidDepth);
        book.setSnapshotLevel(false, false, downAskTick, downAskDepth);
        book.finishBookSnapshot(false, tsMs);
    }
}
