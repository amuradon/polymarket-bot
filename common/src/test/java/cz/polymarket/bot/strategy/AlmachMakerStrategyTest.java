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
 * Deterministic unit tests for {@link AlmachMakerStrategy} ({@code almach++} Iteration 3):
 * <ul>
 *   <li>Small-account {@code 5 sh} {@code GTC_POST_ONLY} floor &amp; {@code StrategyParameterService} introspection</li>
 *   <li>Unanchored Basis-Debiased {@code 50 ms} CEX-Nowcast (blocking OTM {@code P*_CEX < 0.495} knives &amp; pre-60s {@code > $0.68} skew)</li>
 *   <li>Two-sided balanced quoting + asymmetric {@code 1_FRESH_ENTRY} vs. {@code 2_ADD_SAME_SIDE} equity sizing</li>
 *   <li>Zero {@code Scratch-Merge > $1.00}, strict {@code Arb-Lock MERGE <= 0.985} with {@code >= 1.6c} CEX edge, and {@code Directional CEX Flip + Auto-MERGE}</li>
 *   <li>{@code 50 ms} CEX Cancel Shield, conditional {@code +1c} stepping, tight-collateral retention, partial fills, and {@code < 3s} cutoff</li>
 * </ul>
 */
class AlmachMakerStrategyTest {

    private static final String UP_TOKEN = "BTC-UP";
    private static final String DOWN_TOKEN = "BTC-DOWN";

    @Test
    void shouldIntrospectParametersAndQuoteFavoredPre60SideWhileBlockingOtmKnivesAndHighPre60Skew() {
        AlmachMakerStrategy defaultStrategy = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        StrategyParameterService paramService = new StrategyParameterService(
                new StrategyRegistry(Map.of(defaultStrategy.getName(), defaultStrategy)));

        StrategyMetadata meta = paramService.getStrategyMetadata("AlmachMakerStrategy");
        assertThat(meta.name()).isEqualTo("AlmachMakerStrategy");
        assertThat(meta.parameters()).anyMatch(p -> "baseClipShares".equals(p.name()) && Integer.valueOf(5).equals(p.defaultValue()));
        assertThat(meta.parameters()).anyMatch(p -> "freshClipEquityFraction".equals(p.name()));
        assertThat(meta.parameters()).anyMatch(p -> "maxPre60EntryPrice".equals(p.name()));
        assertThat(meta.parameters()).noneMatch(p -> "maxScratchPairCostSum".equals(p.name()));

        PolymarketOrderBook book = new PolymarketOrderBook();
        CoreTradingEngine engine = createEngine(book, defaultStrategy, 100.0);
        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        // 1. High pre-60s UP ($0.80 / $0.81 > maxPre60EntryPrice=$0.68) and OTM DOWN ($0.19 / $0.20, P*_Down < 0.495): BOTH skipped!
        long t1 = cStartMs + 60_000L;
        engine.onPolyBoltCryptoPrice(t1, "btcusd", "chainlink", 90_200.0, t1);
        engine.onFastSpotMicro(t1, "btcusd", 90_200.0, 0.0, 0.0);
        setBook(book, t1, 8000, 8100, 1900, 2000);
        engine.onOrderBookUpdated(t1);
        assertThat(engine.getOpenOrderCount()).isZero();

        // 2. Favored pre-60s UP regime (UP 0.65/0.68, DOWN 0.32/0.35) with strong +$20 CEX lead over Chainlink:
        //    Places 5-share GTC_POST_ONLY order ONLY on UP (stepping +1c to $0.66 <= $0.68 cap), NEVER on OTM DOWN!
        long t2Warm = cStartMs + 118_000L;
        engine.onPolyBoltCryptoPrice(t2Warm, "btcusd", "chainlink", 90_170.0, t2Warm);
        engine.onFastSpotMicro(t2Warm, "btcusd", 90_170.0, 0.15, 1.0);
        long t2 = cStartMs + 120_000L;
        engine.onFastSpotMicro(t2, "btcusd", 90_192.0, 0.35, 8.0);
        setBook(book, t2, 6500, 6800, 3200, 3500);
        engine.onOrderBookUpdated(t2);

        assertThat(engine.getOpenOrderCount()).isEqualTo(1);
        assertThat(engine.getOpenOrders()).allSatisfy(o -> {
            assertThat(o.side()).isEqualTo(TradeDirection.UP);
            assertThat(o.orderType()).isEqualTo(OrderType.GTC_POST_ONLY);
            assertThat(o.originalShares()).isEqualTo(5.0);
            assertThat(o.limitPrice()).isCloseTo(0.66, within(1e-6));
        });
    }

    @Test
    void shouldQuoteBothSidesInBalancedMarketForbidScratchOver1DollarAndExecuteDirectionalCexFlipWithAutoMerge() {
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

        long tOpen = cStartMs + 30_000L;
        engine.onPolyBoltCryptoPrice(tOpen, "btcusd", "chainlink", 90_000.0, tOpen);
        engine.onFastSpotMicro(tOpen, "btcusd", 90_000.0, 0.0, 0.0);
        setBook(book, tOpen, 4900, 5000, 4900, 5000);
        engine.onOrderBookUpdated(tOpen);

        // 1_FRESH_ENTRY: Both UP and DOWN resting sweep bids placed at $0.47 (2c below $0.49, ~95 shares on $10k equity)
        assertThat(engine.getOpenOrderCount()).isEqualTo(2);
        var upInitial = engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .findFirst()
                .orElseThrow();
        assertThat(upInitial.limitPrice()).isCloseTo(0.47, within(1e-6));
        assertThat(upInitial.originalShares()).isBetween(80.0, 110.0);

        // Fill UP clip @ $0.47
        long tFillUp = tOpen + 500L;
        engine.setCurrentClockMs(tFillUp);
        sim.onLastTrade(true, false, 4700, 200.0, tFillUp);
        double heldUpSh = engine.getOpenShares(TradeDirection.UP);
        assertThat(heldUpSh).isGreaterThan(80.0);

        // Mild adverse dip (BTC 89,985 -> P*_Down ~ 0.535 < 0.555 flip threshold, while DOWN book is $0.54/$0.55 so 0.47+0.54=1.01 > 0.985):
        // Strategy MUST NOT average down on UP AND MUST NOT place a Scratch-Merge > 0.985 (only deep <= $0.51 Arb-Lock allowed)!
        long tMildDip = tFillUp + 2_000L;
        engine.onPolyBoltCryptoPrice(tMildDip, "btcusd", "chainlink", 89_985.0, tMildDip);
        engine.onFastSpotMicro(tMildDip, "btcusd", 89_985.0, -0.05, -1.0);
        setBook(book, tMildDip, 4500, 4600, 5400, 5500);
        engine.onOrderBookUpdated(tMildDip);
        assertThat(engine.getOpenOrders()).noneMatch(o -> o.side() == TradeDirection.UP);
        assertThat(engine.getOpenOrders())
                .filteredOn(o -> o.side() == TradeDirection.DOWN)
                .allSatisfy(o -> assertThat(0.47 + o.limitPrice()).isLessThanOrEqualTo(0.985 + 1e-6));

        // Decisive CEX Reversal (BTC breaks DOWN to $89,920 -> P*_CEX(Down) > 0.65 >= 0.555, OFI = -0.30):
        // Strategy executes almach Directional CEX Flip on DOWN for |Delta Q| + addClipShares (<= 500 sh)!
        long tFlip = tFillUp + 5_000L;
        engine.onPolyBoltCryptoPrice(tFlip, "btcusd", "chainlink", 89_920.0, tFlip);
        engine.onFastSpotMicro(tFlip, "btcusd", 89_920.0, -0.30, -5.0);
        setBook(book, tFlip, 3900, 4100, 5900, 6100);
        engine.onOrderBookUpdated(tFlip);

        assertThat(engine.getOpenOrders()).noneMatch(o -> o.side() == TradeDirection.UP);
        var flipOrder = engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.DOWN)
                .findFirst()
                .orElseThrow();
        assertThat(flipOrder.originalShares()).isGreaterThan(heldUpSh);
        assertThat(flipOrder.originalShares()).isLessThanOrEqualTo(500.0);

        // Fill the DOWN flip order -> first |Delta Q| shares immediately burn via MERGE ($1.00), leaving net winning DOWN residual!
        long tFlipFill = tFlip + 400L;
        engine.setCurrentClockMs(tFlipFill);
        sim.onLastTrade(false, false, (int) Math.round(flipOrder.limitPrice() * 10_000.0), 400.0, tFlipFill);
        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(0.0, within(1e-6));
        assertThat(engine.getOpenShares(TradeDirection.DOWN)).isGreaterThan(100.0);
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
        engine.onPolyBoltCryptoPrice(tQuote, "btcusd", "chainlink", 90_100.0, tQuote);
        engine.onFastSpotMicro(tQuote, "btcusd", 90_100.0, 0.20, 1.0);
        setBook(book, tQuote, 6400, 6700, 3300, 3600);
        engine.onOrderBookUpdated(tQuote);

        assertThat(engine.getOpenOrders()).anyMatch(o -> o.side() == TradeDirection.UP);

        // 50ms later: CEX Direct-USD drops -$14 ($90,100 -> $90,086 >= $10 threshold) WITHOUT any CLOB update yet!
        long tDrop = tQuote + 50L;
        engine.onFastSpotMicro(tDrop, "btcusd", 90_086.0, -0.45, -14.0);

        // Resting UP bid MUST be cancelled immediately by Layer 3 Cancel Shield!
        assertThat(engine.getOpenOrders()).noneMatch(o -> o.side() == TradeDirection.UP);
    }

    @Test
    void shouldPairOppositeSideWith160BpsMinFairEdgeAndExecuteMidCandleMergeWith5sSettlementDelay() {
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

        // Step 1: Quote UP 5 sh @ $0.62..$0.64 and fill passively
        long t1 = cStartMs + 100_000L;
        engine.onPolyBoltCryptoPrice(t1, "btcusd", "chainlink", 90_090.0, t1);
        engine.onFastSpotMicro(t1, "btcusd", 90_090.0, 0.20, 1.0);
        setBook(book, t1, 6300, 6500, 3500, 3700);
        engine.onOrderBookUpdated(t1);
        var upOrder = engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .findFirst()
                .orElseThrow();

        long tFillUp = t1 + 500L;
        engine.setCurrentClockMs(tFillUp);
        sim.onLastTrade(true, false, (int) Math.round(upOrder.limitPrice() * 10_000.0), 150.0, tFillUp);
        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(5.0, within(1e-6));
        double upVwap = engine.getOpenPositionVwap(TradeDirection.UP);

        // Step 2a: If BTC keeps booming UP ($90,220 -> P*_CEX(Down) < 0.30), while DOWN book lags at $0.33/$0.35,
        //          strategy MUST NOT prematurely merge away its booming UP winner at $0.33 (any resting wick bid stays <= P*_Down - 1.6c < $0.30)!
        long tBoom = tFillUp + 1_500L;
        engine.onPolyBoltCryptoPrice(tBoom, "btcusd", "chainlink", 90_220.0, tBoom);
        engine.onFastSpotMicro(tBoom, "btcusd", 90_220.0, 0.25, 2.0);
        setBook(book, tBoom, 6600, 6800, 3300, 3500);
        engine.onOrderBookUpdated(tBoom);
        assertThat(engine.getOpenOrders())
                .filteredOn(o -> o.side() == TradeDirection.DOWN)
                .allSatisfy(o -> assertThat(o.limitPrice()).isLessThan(0.30));

        // Step 2b: BTC mean-reverts toward $90,040 (P*_CEX(Down) ~ 0.40) while DOWN offers $0.32/$0.35 (<= 0.985 - upVwap AND >= 1.6c edge):
        //          Arb-Lock MERGE bid is placed and fills cleanly!
        long tRevert = tFillUp + 4_000L;
        engine.onPolyBoltCryptoPrice(tRevert, "btcusd", "chainlink", 90_040.0, tRevert);
        engine.onFastSpotMicro(tRevert, "btcusd", 90_040.0, 0.0, 0.0);
        setBook(book, tRevert, 6500, 6800, 3200, 3500);
        engine.onOrderBookUpdated(tRevert);
        var downPair = engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.DOWN)
                .findFirst()
                .orElseThrow();
        assertThat(upVwap + downPair.limitPrice()).isLessThanOrEqualTo(0.985 + 1e-6);

        long tFillDown = tRevert + 500L;
        engine.setCurrentClockMs(tFillDown);
        sim.onLastTrade(false, false, (int) Math.round(downPair.limitPrice() * 10_000.0), 150.0, tFillDown);

        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(0.0, within(1e-6));
        assertThat(engine.getOpenShares(TradeDirection.DOWN)).isCloseTo(0.0, within(1e-6));
        List<TradeRecord> history = engine.getCompletedTradesHistory();
        assertThat(history).hasSize(1);
        assertThat(history.getFirst().exitReason()).isEqualTo("Paired Merge ($1.00)");
        assertThat(history.getFirst().netPnl()).isGreaterThan(0.05);

        assertThat(engine.getPendingSettlementUsd()).isCloseTo(5.0, within(1e-6));
        engine.advanceAndFlushSettlements(tFillDown + 5_000L);
        assertThat(engine.getPendingSettlementUsd()).isCloseTo(0.0, within(1e-6));
    }

    @Test
    void shouldScaleSameSideAtSamePriceWhenCexEdgeGrowsAndSupportTightCollateralPartialFillsAndCutoff() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        AlmachMakerStrategy strategy = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        CoreTradingEngine engine = createEngine(book, strategy, 15.0);
        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 0L, 0L);
        sim.bind((ts, act) -> act.run(), engine::onExecutionReport);
        engine.setExecutionGateway(sim);

        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        long cEndMs = (cStartSec + 900L) * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        // Seed 10 shares UP @ $0.48 while spot is $90,000
        long t1 = cStartMs + 60_000L;
        engine.onPolyBoltCryptoPrice(t1, "btcusd", "chainlink", 90_000.0, t1);
        engine.onFastSpotMicro(t1, "btcusd", 90_000.0, 0.0, 0.0);
        setBook(book, t1, 4800, 5000, 4800, 5000);
        engine.setCurrentClockMs(t1);
        engine.submitOrder(new OrderCommand(
                "seed-up-10", "pm-btc-15m", UP_TOKEN, strategy.getTimeframe(),
                "BUY", java.math.BigDecimal.valueOf(0.48), java.math.BigDecimal.valueOf(10), OrderType.GTC_POST_ONLY));
        sim.onLastTrade(true, false, 4800, 150.0, t1 + 10L);
        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(10.0, within(1e-6));

        // 2_ADD_SAME_SIDE: CEX jumps to $90,065 (P*_CEX(Up) > 0.56 >= vwap+0.015) while CLOB still sits at $0.48/$0.49!
        // Unlike Iter 2, strategy CAN scale UP right at the same $0.48 price (no artificial vwap+2c block)!
        long tScale = t1 + 1_000L;
        engine.onPolyBoltCryptoPrice(tScale, "btcusd", "chainlink", 90_065.0, tScale);
        engine.onFastSpotMicro(tScale, "btcusd", 90_065.0, 0.25, 3.0);
        setBook(book, tScale, 4800, 4900, 5100, 5200);
        engine.onOrderBookUpdated(tScale);

        assertThat(engine.getOpenOrders())
                .filteredOn(o -> o.side() == TradeDirection.UP)
                .singleElement()
                .satisfies(o -> assertThat(o.limitPrice()).isCloseTo(0.48, within(1e-6)));

        // Inside < 3s final cutoff, all resting orders MUST be cancelled and cooperative restart permitted once settled!
        long tFinal2s = cEndMs - 2_000L;
        engine.onFastSpotMicro(tFinal2s, "btcusd", 90_065.0, 0.0, 0.0);
        assertThat(engine.getOpenOrderCount()).isZero();

        strategy.onShutdownRequested();
        long tNext = cEndMs + 100_000L;
        engine.beginCandleCycle(cStartSec + 900L, cStartSec + 1800L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cEndMs, "btcusd", "chainlink", 90_065.0, 60, cEndMs);
        engine.onPolyBoltCryptoPrice(tNext, "btcusd", "chainlink", 90_080.0, tNext);
        engine.onFastSpotMicro(tNext, "btcusd", 90_080.0, 0.20, 1.0);
        setBook(book, tNext, 5500, 5800, 4200, 4500);
        engine.onOrderBookUpdated(tNext);
        assertThat(engine.getOpenOrderCount()).isZero();
    }

    @Test
    void shouldDebiasVenueBasisAndTransitionSmoothlyInto60sTwapRollOutRollInIntegral() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        AlmachMakerStrategy strategy = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        CoreTradingEngine engine = createEngine(book, strategy, 100.0);

        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        long cEndMs = (cStartSec + 900L) * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        // 1. Feed persistent +$20 CEX venue premium over Chainlink (CEX = 90,020 while Chainlink = 90,000 == twapOpen):
        //    relBasisEma learns the -$20/90020 offset so model probability converges back to neutral ~0.50!
        for (int i = 1; i <= 30; i++) {
            long ts = cStartMs + i * 2_000L;
            engine.onFastSpotMicro(ts, "btcusd", 90_020.0, 0.0, 0.0);
            engine.onPolyBoltCryptoPrice(ts + 1_200L, "btcusd", "chainlink", 90_000.0, ts);
        }
        assertThat(strategy.getLastModelProbabilityUp()).isCloseTo(0.50, within(0.015));

        // 2. Smooth 60s TWAP Roll-Out / Roll-In lock-in inside tau <= 60s stepping +1c on bankedSigma >= 1.0:
        for (long ts = cEndMs - 125_000L; ts <= cEndMs - 25_000L; ts += 1_000L) {
            double clSpot = ts < (cEndMs - 60_000L) ? 90_005.0 : 90_075.0;
            engine.onFastSpotMicro(ts, "btcusd", clSpot + 20.0, 0.20, 0.5);
            engine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", clSpot, ts - 50L);
        }
        long t25 = cEndMs - 25_000L;
        engine.onPolyBoltCryptoTwap60s(t25, "btcusd", "chainlink", 90_046.0, 60, t25);
        setBook(book, t25, 8700, 9000, 1000, 1300);
        engine.onOrderBookUpdated(t25);
        assertThat(strategy.getLastModelProbabilityUp()).isGreaterThan(0.95);
        assertThat(engine.getOpenOrders())
                .filteredOn(o -> o.side() == TradeDirection.UP)
                .singleElement()
                .satisfies(o -> assertThat(o.limitPrice()).isCloseTo(0.88, within(1e-6)));
    }

    @Test
    void shouldEnforceMaxOneFlipPerCandleStayAtBestBidWithoutCexLeadAndSkipExtremeWhipsawCandlesPre60() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        AlmachMakerStrategy strategy = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        CoreTradingEngine engine = createEngine(book, strategy, 100.0);
        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 0L, 0L);
        sim.bind((ts, act) -> act.run(), engine::onExecutionReport);
        engine.setExecutionGateway(sim);

        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        // 1. Without CEX lead (Pb == FastSpot == 90,080, OFI = 0) on a 3c spread (UP 0.54/0.57), quote stays <= bestBid ($0.54)!
        long tCalm = cStartMs + 60_000L;
        engine.onPolyBoltCryptoPrice(tCalm, "btcusd", "chainlink", 90_080.0, tCalm);
        engine.onFastSpotMicro(tCalm, "btcusd", 90_080.0, 0.0, 0.0);
        setBook(book, tCalm, 5400, 5700, 4300, 4600);
        engine.onOrderBookUpdated(tCalm);
        var upCalm = engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .findFirst()
                .orElseThrow();
        assertThat(upCalm.limitPrice()).isLessThanOrEqualTo(0.54 + 1e-6);

        // Fill UP (5 sh @ $0.54), then flip once to DOWN when BTC drops to $89,910:
        long tFillUp = tCalm + 200L;
        engine.setCurrentClockMs(tFillUp);
        sim.onLastTrade(true, false, (int) Math.round(upCalm.limitPrice() * 10_000.0), 150.0, tFillUp);

        long tFlip1 = tFillUp + 3_000L;
        engine.onPolyBoltCryptoPrice(tFlip1, "btcusd", "chainlink", 89_910.0, tFlip1);
        engine.onFastSpotMicro(tFlip1, "btcusd", 89_910.0, -0.30, -5.0);
        setBook(book, tFlip1, 3800, 4100, 5900, 6200);
        engine.onOrderBookUpdated(tFlip1);
        var downFlip = engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.DOWN)
                .findFirst()
                .orElseThrow();
        long tFillFlip1 = tFlip1 + 200L;
        engine.setCurrentClockMs(tFillFlip1);
        sim.onLastTrade(false, false, (int) Math.round(downFlip.limitPrice() * 10_000.0), 150.0, tFillFlip1);
        assertThat(engine.getOpenShares(TradeDirection.DOWN)).isGreaterThan(0.0);

        // Second whip back UP in the same candle (BTC -> 90,095, UP 0.59/0.62 -> 0.45+0.59 > 0.985):
        // flipsInCandle == 1 MUST block a second directional flip back onto UP (only deep <= 0.985 Arb-Lock allowed)!
        long tFlip2 = tFillFlip1 + 3_000L;
        engine.onPolyBoltCryptoPrice(tFlip2, "btcusd", "chainlink", 90_095.0, tFlip2);
        engine.onFastSpotMicro(tFlip2, "btcusd", 90_095.0, 0.30, 5.0);
        setBook(book, tFlip2, 5900, 6200, 3800, 4100);
        engine.onOrderBookUpdated(tFlip2);
        double downVwapAfterFlip = engine.getOpenPositionVwap(TradeDirection.DOWN);
        assertThat(engine.getOpenOrders())
                .filteredOn(o -> o.side() == TradeDirection.UP)
                .allSatisfy(o -> assertThat(downVwapAfterFlip + o.limitPrice()).isLessThanOrEqualTo(0.985 + 1e-6));

        // 2. Extreme two-way whipsaw candle (> 48 bps range returning near strike) skips pre-60s fresh entries:
        long nextStartSec = cStartSec + 900L;
        long nextStartMs = nextStartSec * 1_000L;
        engine.resolveCandle(TradeDirection.DOWN, 89_900.0, nextStartMs);
        sim.clearAllRestingOrders();
        engine.beginCandleCycle(nextStartSec, nextStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(nextStartMs, "btcusd", "chainlink", 90_000.0, 60, nextStartMs);
        engine.onFastSpotMicro(nextStartMs + 20_000L, "btcusd", 90_300.0, 0.0, 0.0);
        engine.onFastSpotMicro(nextStartMs + 40_000L, "btcusd", 89_750.0, 0.0, 0.0); // 550 USD = 61 bps range!
        long tWhip = nextStartMs + 60_000L;
        engine.onPolyBoltCryptoPrice(tWhip, "btcusd", "chainlink", 90_010.0, tWhip);
        engine.onFastSpotMicro(tWhip, "btcusd", 90_010.0, 0.10, 0.5);
        setBook(book, tWhip, 4900, 5000, 4900, 5000);
        engine.onOrderBookUpdated(tWhip);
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
