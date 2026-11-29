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
 * Deterministic unit tests for {@link AlmachMakerStrategy} ({@code almach++} Iteration 5):
 * <ul>
 *   <li>Parameter introspection (confirming removal of {@code takerSweepBrake*} and {@code winnerHoldPairEdge}),
 *       opening {@code maxTauMs = 865s} gate, {@code [$0.38..$0.65]} pre-60s range with progressive surcharge above
 *       {@code $0.55}, and CLOB Disagreement Guard</li>
 *   <li>Pre-60s single-clip unpaired ceiling ({@code <= 140 sh}) with fast {@code 0.5c} {@code Arb-Lock MERGE}
 *       recycling throughout {@code tau > 75s} and {@code Winner-Hold} restricted to {@code tau <= 75s}</li>
 *   <li>Cross-candle {@link SpotVolatilityIndicator} ({@code Indicator-over-Indicator}) preserving {@code 180s}
 *       whipsaw protection across candle rollovers</li>
 *   <li>{@code tau <= 60s} unblocked {@code Lock-In Reversal} ({@code !arbNearTouch} fix when {@code arbMc} rests
 *       {@code > 1c} below opposite {@code bestBid}), {@code +3c} spread-stepping, {@code 500 sh} scaling,
 *       partial-fill retention, and {@code < 3s} cutoff</li>
 *   <li>{@code 50 ms} CEX Cancel Shield with {@code 1.5s} re-entry cooldown in {@code tau > 60s} and
 *       tau-weighted spot threshold ({@code 10 * 60 / tau}) inside {@code tau <= 60s}</li>
 * </ul>
 */
class AlmachMakerStrategyTest {

    private static final String UP_TOKEN = "BTC-UP";
    private static final String DOWN_TOKEN = "BTC-DOWN";

    @Test
    void shouldIntrospectParametersRespect865sOpeningGatePre60RangeAndClobDisagreementGuard() {
        AlmachMakerStrategy defaultStrategy = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        StrategyParameterService paramService = new StrategyParameterService(
                new StrategyRegistry(Map.of(defaultStrategy.getName(), defaultStrategy)));

        StrategyMetadata meta = paramService.getStrategyMetadata("AlmachMakerStrategy");
        assertThat(meta.name()).isEqualTo("AlmachMakerStrategy");
        assertThat(meta.parameters()).anyMatch(p -> "pre60MaxUnpairedShares".equals(p.name()) && Integer.valueOf(140).equals(p.defaultValue()));
        assertThat(meta.parameters()).anyMatch(p -> "maxPre60EntryPrice".equals(p.name()) && Double.valueOf(0.65).equals(p.defaultValue()));
        assertThat(meta.parameters()).anyMatch(p -> "minLockInEdge".equals(p.name()) && Double.valueOf(0.014).equals(p.defaultValue()));
        assertThat(meta.parameters()).noneMatch(p -> p.name().startsWith("takerSweep"));
        assertThat(meta.parameters()).noneMatch(p -> "winnerHoldPairEdge".equals(p.name()));

        PolymarketOrderBook book = new PolymarketOrderBook();
        CoreTradingEngine engine = createEngine(book, defaultStrategy, 100.0);
        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        // 1. Inside opening 35s rollover window (t = +20s -> tau = 880s > maxTauMs=865s): no orders submitted
        long tOpen20s = cStartMs + 20_000L;
        engine.onPolyBoltCryptoPrice(tOpen20s, "btcusd", "chainlink", 90_010.0, tOpen20s);
        engine.onCoinbaseUsdTrade(tOpen20s, 90_010.0, 0.5, true);
        setBook(book, tOpen20s, 5000, 5100, 4900, 5000);
        engine.onOrderBookUpdated(tOpen20s);
        assertThat(engine.getOpenOrderCount()).isZero();

        // 2. CLOB Disagreement Guard (t = +90s -> tau = 810s): model says ~0.52 UP, but CLOB trades UP @ $0.41/$0.42 (> 6.5c gap) -> blocked!
        long tDisagree = cStartMs + 90_000L;
        engine.onPolyBoltCryptoPrice(tDisagree, "btcusd", "chainlink", 90_015.0, tDisagree);
        engine.onCoinbaseUsdTrade(tDisagree, 90_015.0, 0.5, true);
        setBook(book, tDisagree, 4100, 4200, 5800, 5900);
        engine.onOrderBookUpdated(tDisagree);
        assertThat(engine.getOpenOrderCount()).isZero();

        // 3. Trending pre-60s UP regime above $0.56 (UP $0.58/$0.60, steady calm CEX lead +$65 -> pUp ~ 0.635):
        //    progressive surcharge above $0.55 permits quoting within [$0.38..$0.65] when CEX & CLOB align!
        long tTrend = tDisagree;
        for (int step = 1; step <= 5; step++) {
            tTrend = tDisagree + step * 5_000L;
            double px = 90_015.0 + step * 10.0;
            engine.onPolyBoltCryptoPrice(tTrend, "btcusd", "chainlink", px, tTrend);
            engine.onCoinbaseUsdTrade(tTrend, px, 0.5, true);
        }
        long tTrendCalm = tTrend + 600L;
        engine.onCoinbaseUsdTrade(tTrendCalm, 90_065.0, 0.5, true);
        setBook(book, tTrendCalm, 5800, 6000, 4000, 4200);
        engine.onOrderBookUpdated(tTrendCalm);

        assertThat(engine.getOpenOrderCount()).isEqualTo(1);
        assertThat(engine.getOpenOrders()).singleElement().satisfies(o -> {
            assertThat(o.side()).isEqualTo(TradeDirection.UP);
            assertThat(o.orderType()).isEqualTo(OrderType.GTC_POST_ONLY);
            assertThat(o.originalShares()).isEqualTo(5.0);
            assertThat(o.limitPrice()).isBetween(0.56, 0.65);
        });
    }

    @Test
    void shouldCapPre60UnpairedRiskHarvestFastMergeAbove75sAndHoldConfirmedWinnersInside75s() {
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

        // 1. Calm 50/50 market at t = +90s (balanced buy + sell prints -> OFI = 0): quotes both UP and DOWN at $0.48 (~135 sh <= 140)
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
        assertThat(upInitial.originalShares()).isBetween(120.0, 140.0);

        // Fill UP clip @ $0.48 -> net unpaired UP ~135 sh; single-clip pre-60s cap blocks piling 500 shares!
        long tFillUp = t1 + 500L;
        engine.setCurrentClockMs(tFillUp);
        sim.onLastTrade(true, false, 4800, 260.0, tFillUp);
        double heldUp = engine.getOpenShares(TradeDirection.UP);
        assertThat(heldUp).isBetween(120.0, 140.0);

        // 2. Fast Profit-Merge in tau > 75s (BTC rallies modestly to +$55 at tau = 750s -> pDown ~ 0.41, DOWN book $0.39/$0.41):
        //    Unlike Iter 4 (which blocked pairing at pOpp < 0.46), 0.5c minPairFairEdge joins $0.40 ($0.48 + $0.40 = $0.88 MERGE)!
        long tPair = tFillUp + 30_000L;
        engine.onPolyBoltCryptoPrice(tPair - 15_000L, "btcusd", "chainlink", 90_028.0, tPair - 15_000L);
        engine.onCoinbaseUsdTrade(tPair - 15_000L, 90_028.0, 0.2, true);
        engine.onPolyBoltCryptoPrice(tPair, "btcusd", "chainlink", 90_055.0, tPair);
        engine.onCoinbaseUsdTrade(tPair, 90_055.0, 0.2, true);
        setBook(book, tPair, 5900, 6100, 3900, 4100);
        engine.onOrderBookUpdated(tPair);

        var downPair = engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.DOWN)
                .findFirst()
                .orElseThrow();
        assertThat(downPair.limitPrice()).isBetween(0.38, 0.40);

        // Fill DOWN pairing leg -> triggers $1.00 Paired Merge and recycles capacity!
        int fillTick = (int) Math.round(downPair.limitPrice() * 10_000.0);
        long tFillDown = tPair + 400L;
        engine.setCurrentClockMs(tFillDown);
        sim.onLastTrade(false, false, fillTick, 260.0, tFillDown);
        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(0.0, within(1e-6));
        assertThat(engine.getOpenShares(TradeDirection.DOWN)).isCloseTo(0.0, within(1e-6));
        List<TradeRecord> history = engine.getCompletedTradesHistory();
        assertThat(history).hasSize(1);
        assertThat(history.getFirst().exitReason()).isEqualTo("Paired Merge ($1.00)");
        assertThat(history.getFirst().netPnl()).isGreaterThan(12.0);

        // 3. Winner-Hold restricted to tau <= 75s: re-acquire UP @ $0.58..$0.59, then advance smoothly into tau = 65s (<= 75s)
        //    with strong BTC lead ($90,115 -> zHeld >= 0.95) and DOWN book at $0.16/$0.18: refuses to pair away the locked winner!
        long tReenter = tFillDown + 6_000L;
        engine.advanceAndFlushSettlements(tReenter);
        engine.onPolyBoltCryptoPrice(tReenter - 700L, "btcusd", "chainlink", 90_055.0, tReenter - 700L);
        engine.onCoinbaseUsdTrade(tReenter - 700L, 90_055.0, 0.3, true);
        engine.onPolyBoltCryptoPrice(tReenter, "btcusd", "chainlink", 90_062.0, tReenter);
        engine.onCoinbaseUsdTrade(tReenter, 90_062.0, 0.5, true);
        setBook(book, tReenter, 5800, 6000, 4000, 4200);
        engine.onOrderBookUpdated(tReenter);
        int reenterTick = (int) Math.round(engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .findFirst()
                .orElseThrow()
                .limitPrice() * 10_000.0);
        sim.onLastTrade(true, false, reenterTick, 260.0, tReenter + 200L);
        assertThat(engine.getOpenShares(TradeDirection.UP)).isGreaterThan(100.0);

        long t65s = cEndMs - 65_000L;
        for (long ts = tReenter + 20_000L; ts <= t65s; ts += 20_000L) {
            double frac = (double) (ts - tReenter) / (t65s - tReenter);
            double px = 90_062.0 + frac * 53.0;
            engine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", px, ts);
            engine.onCoinbaseUsdTrade(ts, px, 0.25, true);
        }
        engine.onPolyBoltCryptoPrice(t65s + 600L, "btcusd", "chainlink", 90_115.0, t65s + 600L);
        engine.onCoinbaseUsdTrade(t65s + 600L, 90_115.0, 0.25, true);
        setBook(book, t65s + 600L, 8200, 8400, 1600, 1800);
        engine.onOrderBookUpdated(t65s + 600L);

        assertThat(engine.getOpenOrders())
                .filteredOn(o -> o.side() == TradeDirection.DOWN)
                .isEmpty();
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

        // Roll over into Candle 2 and advance to t = +50s (tau = 850s <= maxTauMs=865s):
        // SpotVolatilityIndicator preserves the 180s rolling whipsaw across candles, keeping Candle 2 protected!
        engine.resolveCandle(TradeDirection.UP, 90_010.0, c2StartMs);
        engine.beginCandleCycle(c1EndSec, c1EndSec + 900L, 90_010.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(c2StartMs, "btcusd", "chainlink", 90_010.0, 60, c2StartMs);

        long tCandle2 = c2StartMs + 50_000L;
        engine.onPolyBoltCryptoPrice(tCandle2, "btcusd", "chainlink", 90_020.0, tCandle2);
        engine.onCoinbaseUsdTrade(tCandle2, 90_020.0, 0.5, true);
        setBook(book, tCandle2, 4900, 5000, 4900, 5000);
        engine.onOrderBookUpdated(tCandle2);

        assertThat(engine.getOpenOrderCount()).isZero();
    }

    @Test
    void shouldUnblockLockInReversalWhenArbRestsBelowTouchStepInsideWideSpreadScaleAndCutoffBelow3s() {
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

        // Hold 50 losing DOWN shares from pre-60s (@ $0.49 -> arbUpMc caps at $0.49)
        long tPre = cStartMs + 300_000L;
        engine.setCurrentClockMs(tPre);
        setBook(book, tPre, 4900, 5000, 4900, 5000);
        engine.submitOrder(new OrderCommand(
                "seed-down-50", "pm-btc-15m", DOWN_TOKEN, strategy.getTimeframe(),
                "BUY", BigDecimal.valueOf(0.49), BigDecimal.valueOf(50), OrderType.GTC_POST_ONLY));
        sim.onLastTrade(false, false, 4900, 150.0, tPre + 10L);
        assertThat(engine.getOpenShares(TradeDirection.DOWN)).isCloseTo(50.0, within(1e-6));

        // Feed moderate UP 60s TWAP Lock-In into tau = 30s where UP book is $0.63/$0.67:
        // Note: $0.63 - $0.49 = $0.14 <= $0.18 MAX_PAIR_BID_OFFSET_MC (which returned arbUpMc = 490 != 0 and
        // blocked Lock-In Reversal in Iter 4!). With !arbNearTouchUp (630 - 490 > 10), Reversal fires cleanly!
        for (long ts = cEndMs - 120_000L; ts <= cEndMs - 30_000L; ts += 1_000L) {
            double clSpot = ts < (cEndMs - 60_000L) ? 90_000.0 : 90_022.0;
            engine.onCoinbaseUsdTrade(ts, clSpot, 0.5, true);
            engine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", clSpot, ts - 50L);
        }
        long t30 = cEndMs - 30_000L;
        engine.onPolyBoltCryptoTwap60s(t30, "btcusd", "chainlink", 90_011.0, 60, t30);
        // Wide 4c spread at $0.63/$0.67: steps +3c inside spread to $0.66 (< $0.67 ask) and reverses 50 + Lock-In clip!
        setBook(book, t30, 6300, 6700, 3300, 3700);
        engine.onOrderBookUpdated(t30);

        var lockInFlipOrder = engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .findFirst()
                .orElseThrow();
        assertThat(lockInFlipOrder.limitPrice()).isCloseTo(0.66, within(1e-6));
        double initialOrderSh = lockInFlipOrder.originalShares();
        assertThat(initialOrderSh).isBetween(350.0, 500.0);

        // Partial fill of 200 shares at $0.66 (queueAhead = 0 inside spread):
        // first 50 UP shares auto-merge with 50 losing DOWN shares, leaving 150 net UP + active resting stub!
        long tPartial = t30 + 200L;
        engine.setCurrentClockMs(tPartial);
        sim.onLastTrade(true, false, 6600, 200.0, tPartial);
        assertThat(engine.getOpenShares(TradeDirection.DOWN)).isCloseTo(0.0, within(1e-6));
        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(150.0, within(1e-6));
        assertThat(engine.getOpenOrders())
                .filteredOn(o -> o.side() == TradeDirection.UP)
                .singleElement()
                .satisfies(o -> assertThat(o.remainingShares()).isGreaterThanOrEqualTo(initialOrderSh - 200.0));

        // Below 3s cutoff (tau = 2s): all resting orders are immediately cancelled!
        long tFinal2s = cEndMs - 2_000L;
        engine.onCoinbaseUsdTrade(tFinal2s, 90_022.0, 0.5, true);
        assertThat(engine.getOpenOrderCount()).isZero();
    }

    @Test
    void shouldCancelPre60BidOn10DollarAdverseMoveAndApplyTauWeightedCancelShieldInside60sLockIn() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        AlmachMakerStrategy strategy = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        CoreTradingEngine engine = createEngine(book, strategy, 1_000.0);

        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        long cEndMs = (cStartSec + 900L) * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        // 1. Pre-60s (tau = 780s): -$14 Direct-USD drop (>= $10 threshold) cancels UP bid immediately & enforces 1.5s cooldown!
        long tQuote = cStartMs + 120_000L;
        engine.onPolyBoltCryptoPrice(tQuote, "btcusd", "chainlink", 90_040.0, tQuote);
        engine.onCoinbaseUsdTrade(tQuote, 90_040.0, 0.8, true);
        setBook(book, tQuote, 5200, 5400, 4600, 4800);
        engine.onOrderBookUpdated(tQuote);
        assertThat(engine.getOpenOrders()).anyMatch(o -> o.side() == TradeDirection.UP);

        long tDrop = tQuote + 50L;
        engine.onCoinbaseUsdTrade(tDrop, 90_026.0, 1.0, false);
        assertThat(engine.getOpenOrders()).noneMatch(o -> o.side() == TradeDirection.UP);

        // 200ms later (inside 1,500ms pre-60s Cancel Shield cooldown): still does not re-post into the dump!
        engine.onOrderBookUpdated(tDrop + 200L);
        assertThat(engine.getOpenOrders()).noneMatch(o -> o.side() == TradeDirection.UP);

        // 2. Inside 60s TWAP Lock-In at tau = 15s: effSpotShieldUsd = $10 * (60 / 15) = $40!
        for (long ts = cEndMs - 120_000L; ts <= cEndMs - 15_000L; ts += 1_000L) {
            double clSpot = ts < (cEndMs - 60_000L) ? 90_010.0 : 90_120.0;
            engine.onCoinbaseUsdTrade(ts, clSpot, 0.5, true);
            engine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", clSpot, ts - 50L);
        }
        long tLock15s = cEndMs - 15_000L;
        engine.onPolyBoltCryptoTwap60s(tLock15s, "btcusd", "chainlink", 90_092.5, 60, tLock15s);
        setBook(book, tLock15s, 8400, 8600, 1400, 1600);
        engine.onOrderBookUpdated(tLock15s);
        assertThat(engine.getOpenOrders()).anyMatch(o -> o.side() == TradeDirection.UP);

        // -$18 spot dip at tau ~ 15s (< $40 tau-weighted shield, 75% of TWAP already banked -> TWAP shifts by only -$4.50):
        // resting UP Lock-In order retains queue priority!
        engine.onCoinbaseUsdTrade(tLock15s + 50L, 90_102.0, 0.4, false);
        assertThat(engine.getOpenOrders()).anyMatch(o -> o.side() == TradeDirection.UP);

        // -$45 spot crash from quote ($90,120 -> $90,075, >= $40 tau-weighted shield): cancels immediately!
        engine.onCoinbaseUsdTrade(tLock15s + 700L, 90_075.0, 1.0, false);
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
