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
 *   <li>Small-account {@code 5 sh} {@code GTC_POST_ONLY} floor &amp; {@code StrategyParameterService} introspection</li>
 *   <li>Two-sided balanced quoting + dynamic account-equity scaling on {@code $10,000} capital</li>
 *   <li>Bayesian market-anchored valuation blocking OTM {@code < $0.45} knife-catching &amp; forbidding averaging down</li>
 *   <li>{@code 50 ms} CEX Cancel Shield + conditional {@code +1c} spread stepping on confirmed CEX lead</li>
 *   <li>Two-stage {@code MERGE} pairing (Profit-Lock {@code <= 0.985} &amp; defensive Scratch-Merge {@code <= 1.075})</li>
 *   <li>Tight-collateral pairing retention, partial fills, {@code < 3s} cutoff, and cooperative restart</li>
 * </ul>
 */
class AlmachMakerStrategyTest {

    private static final String UP_TOKEN = "BTC-UP";
    private static final String DOWN_TOKEN = "BTC-DOWN";

    @Test
    void shouldIntrospectParametersAndQuote5SharePostOnlyOrdersWhileBanningSub45CentFreshUnpairedQuotes() {
        AlmachMakerStrategy defaultStrategy = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        StrategyParameterService paramService = new StrategyParameterService(
                new StrategyRegistry(Map.of(defaultStrategy.getName(), defaultStrategy)));

        StrategyMetadata meta = paramService.getStrategyMetadata("AlmachMakerStrategy");
        assertThat(meta.name()).isEqualTo("AlmachMakerStrategy");
        assertThat(meta.parameters()).anyMatch(p -> "baseClipShares".equals(p.name()) && Integer.valueOf(5).equals(p.defaultValue()));
        assertThat(meta.parameters()).anyMatch(p -> "minFreshUnpairedPrice".equals(p.name()));
        assertThat(meta.parameters()).anyMatch(p -> "maxScratchPairCostSum".equals(p.name()));

        PolymarketOrderBook book = new PolymarketOrderBook();
        CoreTradingEngine engine = createEngine(book, defaultStrategy, 100.0);
        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        // 1. Sub-$0.05 Down bid ($0.04 / $0.05) and >$0.85 Up bid ($0.95 / $0.96): BOTH sides strictly skipped!
        long t1 = cStartMs + 60_000L;
        engine.onPolyBoltCryptoPrice(t1, "btcusd", "chainlink", 90_200.0, t1);
        engine.onFastSpotMicro(t1, "btcusd", 90_200.0, 0.0, 0.0);
        setBook(book, t1, 9500, 9600, 400, 500);
        engine.onOrderBookUpdated(t1);
        assertThat(engine.getOpenOrderCount()).isZero();

        // 2. Breakout regime (UP 0.68/0.71, DOWN 0.29/0.32) with fresh +$10 CEX lead over Chainlink:
        //    Places 5-share GTC_POST_ONLY order ONLY on favored UP side (stepping +1c to $0.69 on confirmed CEX lead),
        //    and NEVER opens a fresh unpaired knife-catch on OTM DOWN ($0.29 < $0.45)!
        long t2Warm = cStartMs + 118_000L;
        engine.onPolyBoltCryptoPrice(t2Warm, "btcusd", "chainlink", 90_130.0, t2Warm);
        engine.onFastSpotMicro(t2Warm, "btcusd", 90_130.0, 0.15, 1.0);
        long t2 = cStartMs + 120_000L;
        engine.onFastSpotMicro(t2, "btcusd", 90_142.0, 0.35, 6.0); // +$12 CEX lead ahead of Chainlink 90,130
        setBook(book, t2, 6800, 7100, 2900, 3200);
        engine.onOrderBookUpdated(t2);

        assertThat(engine.getOpenOrderCount()).isEqualTo(1);
        assertThat(engine.getOpenOrders()).allSatisfy(o -> {
            assertThat(o.side()).isEqualTo(TradeDirection.UP);
            assertThat(o.orderType()).isEqualTo(OrderType.GTC_POST_ONLY);
            assertThat(o.originalShares()).isEqualTo(5.0);
            assertThat(o.limitPrice()).isCloseTo(0.69, within(1e-6));
        });
    }

    @Test
    void shouldQuoteBothSidesInBalancedMarketAndForbidAveragingDownOnUnderwaterPosition() {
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
        setBook(book, tOpen, 4900, 5000, 5000, 5100);
        engine.onOrderBookUpdated(tOpen);

        // Both UP and DOWN passive bids are placed around $0.47..$0.48 (~135 shares on $10,000 equity)
        assertThat(engine.getOpenOrderCount()).isEqualTo(2);
        var upInitial = engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .findFirst()
                .orElseThrow();
        assertThat(upInitial.originalShares()).isBetween(100.0, 160.0);

        // Fill UP clip @ $0.47
        long tFillUp = tOpen + 500L;
        engine.setCurrentClockMs(tFillUp);
        sim.onLastTrade(true, false, 4700, 300.0, tFillUp);
        double initialUpShares = engine.getOpenShares(TradeDirection.UP);
        assertThat(initialUpShares).isGreaterThan(100.0);

        // Market breaks DOWN against our UP @ $0.47 position (UP drops to $0.36/$0.37, DOWN rises to $0.63/$0.64):
        // Strategy MUST NEVER place a new UP averaging-down order, and MUST instead post a defensive DOWN Scratch-Merge bid!
        long tDump = tFillUp + 3_000L;
        engine.onPolyBoltCryptoPrice(tDump, "btcusd", "chainlink", 89_940.0, tDump);
        engine.onFastSpotMicro(tDump, "btcusd", 89_940.0, -0.25, -4.0);
        setBook(book, tDump, 3600, 3700, 6300, 6400);
        engine.onOrderBookUpdated(tDump);

        assertThat(engine.getOpenOrders()).noneMatch(o -> o.side() == TradeDirection.UP);
        assertThat(engine.getOpenOrders())
                .filteredOn(o -> o.side() == TradeDirection.DOWN)
                .singleElement()
                .satisfies(o -> assertThat(0.47 + o.limitPrice())
                        .isLessThanOrEqualTo(strategy.getConfig().maxScratchPairCostSum() + 1e-6));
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

        // Step 1: Quote UP 5 sh @ $0.67..$0.68 and fill passively via last_trade_price cross
        long t1 = cStartMs + 100_000L;
        engine.onPolyBoltCryptoPrice(t1, "btcusd", "chainlink", 90_140.0, t1);
        engine.onFastSpotMicro(t1, "btcusd", 90_140.0, 0.20, 1.0);
        setBook(book, t1, 6800, 6900, 3100, 3200);
        engine.onOrderBookUpdated(t1);
        assertThat(engine.getOpenOrders()).anyMatch(o -> o.side() == TradeDirection.UP);

        // Fill the resting UP order
        long tFillUp = t1 + 500L;
        engine.setCurrentClockMs(tFillUp);
        sim.onLastTrade(true, false, 6700, 150.0, tFillUp);
        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(5.0, within(1e-6));
        double upVwap = engine.getOpenPositionVwap(TradeDirection.UP);
        assertThat(upVwap).isLessThanOrEqualTo(0.68);

        // Step 2a: Within normal Profit-Lock zone (UP still ~0.65 >= upVwap - 0.055), pairing cap is strictly <= 0.985!
        long tNormal = tFillUp + 2_000L;
        engine.onPolyBoltCryptoPrice(tNormal, "btcusd", "chainlink", 90_120.0, tNormal);
        engine.onFastSpotMicro(tNormal, "btcusd", 90_120.0, 0.0, 0.0);
        setBook(book, tNormal, 6400, 6600, 3400, 3600);
        engine.onOrderBookUpdated(tNormal);
        assertThat(engine.getOpenOrders())
                .filteredOn(o -> o.side() == TradeDirection.DOWN)
                .allSatisfy(o -> assertThat(upVwap + o.limitPrice()).isLessThanOrEqualTo(0.985 + 1e-6));

        // Step 2b: DOWN bid drops to $0.28 -> Profit-Lock pairing leg fills on sweep!
        long t2 = tFillUp + 4_000L;
        engine.onPolyBoltCryptoPrice(t2, "btcusd", "chainlink", 90_135.0, t2);
        engine.onFastSpotMicro(t2, "btcusd", 90_135.0, 0.0, 0.0);
        setBook(book, t2, 6800, 7100, 2800, 3200);
        engine.onOrderBookUpdated(t2);
        assertThat(engine.getOpenOrders()).anyMatch(o -> o.side() == TradeDirection.DOWN);

        long tFillDown = t2 + 500L;
        engine.setCurrentClockMs(tFillDown);
        sim.onLastTrade(false, false, 2800, 150.0, tFillDown);

        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(0.0, within(1e-6));
        assertThat(engine.getOpenShares(TradeDirection.DOWN)).isCloseTo(0.0, within(1e-6));
        List<TradeRecord> history = engine.getCompletedTradesHistory();
        assertThat(history).hasSize(1);
        assertThat(history.getFirst().exitReason()).isEqualTo("Paired Merge ($1.00)");
        assertThat(history.getFirst().netPnl()).isGreaterThan(0.07);

        assertThat(engine.getPendingSettlementUsd()).isCloseTo(5.0, within(1e-6));
        double cashBeforeUnlock = engine.getCashBalanceUsd();
        engine.advanceAndFlushSettlements(tFillDown + 4_999L);
        assertThat(engine.getCashBalanceUsd()).isCloseTo(cashBeforeUnlock, within(1e-6));

        engine.advanceAndFlushSettlements(tFillDown + 5_000L);
        assertThat(engine.getPendingSettlementUsd()).isCloseTo(0.0, within(1e-6));
        assertThat(engine.getCashBalanceUsd()).isCloseTo(engine.getRealizedEquityUsd(), within(1e-6));
    }

    @Test
    void shouldCancelRestingOrdersInsideFinalCutoffAndSupportCooperativeRestart() {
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

        long tEndZone = cEndMs - 5_000L;
        setBook(book, tEndZone, 6800, 7100, 2900, 3200);
        engine.onOrderBookUpdated(tEndZone);
        assertThat(engine.getOpenOrderCount()).isZero();
        assertThat(strategy.isSafeToRestart()).isTrue();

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

    @Test
    void shouldRetainPairingOrderWithoutChurnOnTightCollateralAndPartialFillsAndCancelBelow3sCutoff() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        AlmachMakerStrategy strategy = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        CoreTradingEngine engine = new CoreTradingEngine(
                book,
                new SpotTwapIndicator(),
                new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults()),
                strategy,
                "BTCUSDT",
                15.0
        );
        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 0L, 0L);
        sim.bind((ts, act) -> act.run(), engine::onExecutionReport);
        engine.setMergeSettlementDelayMs(CoreTradingEngine.DEFAULT_MERGE_SETTLEMENT_DELAY_MS);
        engine.setExecutionGateway(sim);

        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        long cEndMs = (cStartSec + 900L) * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        // Seed 20 shares UP @ $0.47 while spot is $89,975
        long t1 = cStartMs + 60_000L;
        engine.onPolyBoltCryptoPrice(t1, "btcusd", "chainlink", 89_975.0, t1);
        engine.onFastSpotMicro(t1, "btcusd", 89_975.0, 0.0, 0.0);
        setBook(book, t1, 4700, 5000, 4700, 5000);
        engine.setCurrentClockMs(t1);
        engine.submitOrder(new OrderCommand(
                "seed-up-20", "pm-btc-15m", UP_TOKEN, strategy.getTimeframe(),
                "BUY", java.math.BigDecimal.valueOf(0.47), java.math.BigDecimal.valueOf(20), OrderType.GTC_POST_ONLY));
        sim.onLastTrade(true, false, 4700, 150.0, t1 + 10L);
        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(20.0, within(1e-6));

        // Trigger pairing quote: desired shares = 20, free cash ($5.60) clamps order to 11 shares @ $0.48
        long tPair = t1 + 200L;
        engine.onOrderBookUpdated(tPair);
        String initialDownCid = engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.DOWN)
                .findFirst()
                .orElseThrow()
                .clientOrderId();
        long submittedAfterFirstQuote = engine.getOrdersSubmitted();

        // Subsequent CEX ticks (including +$12 UP move > $10 shield threshold) must NOT churn/cancel pairing order!
        engine.onFastSpotMicro(tPair + 150L, "btcusd", 89_976.0, 0.0, 0.5);
        engine.onFastSpotMicro(tPair + 300L, "btcusd", 89_987.0, 0.05, 11.0);
        assertThat(engine.getOrdersSubmitted()).isEqualTo(submittedAfterFirstQuote);
        assertThat(engine.getOpenOrders()).anyMatch(o -> initialDownCid.equals(o.clientOrderId()));

        // Partial fill of 5 shares at $0.48 (stepped +1c with queueAhead=0 -> merges 5 UP + 5 DOWN -> 15 UP left, 6 DOWN resting)!
        long tPartial = tPair + 500L;
        engine.setCurrentClockMs(tPartial);
        sim.onLastTrade(false, false, 4800, 5.0, tPartial);
        assertThat(engine.getOpenOrders())
                .filteredOn(o -> initialDownCid.equals(o.clientOrderId()))
                .singleElement()
                .satisfies(o -> assertThat(o.remainingShares()).isCloseTo(6.0, within(1e-6)));

        // Inside final 3s cutoff (cEndMs - 2_000ms < PAIRING_MIN_TAU_MS), pairing order MUST be cancelled cleanly!
        long tFinal2s = cEndMs - 2_000L;
        engine.onFastSpotMicro(tFinal2s, "btcusd", 90_005.0, 0.0, 0.0);
        assertThat(engine.getOpenOrderCount()).isZero();
    }

    @Test
    void shouldEnforceAddToWinnerOnlyWith2sCooldownCeilVwapPlus2cAndTightCollateralCancelReplace() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        AlmachMakerStrategy strategy = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        // Tight $15.00 capital so synchronous cancel-replace MUST reuse released collateral!
        CoreTradingEngine engine = createEngine(book, strategy, 15.0);
        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 0L, 0L);
        sim.bind((ts, act) -> act.run(), engine::onExecutionReport);
        engine.setExecutionGateway(sim);

        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        // Step 1: Balanced book ($0.49/$0.50 UP, $0.49/$0.50 DOWN), fill 5 UP @ $0.47 and 5 UP @ $0.48 -> fractional VWAP = $0.475
        long t1 = cStartMs + 60_000L;
        engine.onPolyBoltCryptoPrice(t1, "btcusd", "chainlink", 90_000.0, t1);
        engine.onFastSpotMicro(t1, "btcusd", 90_000.0, 0.0, 0.0);
        setBook(book, t1, 4900, 5000, 4900, 5000);
        engine.setCurrentClockMs(t1);
        engine.submitOrder(new OrderCommand(
                "seed-u-47", "pm-btc-15m", UP_TOKEN, strategy.getTimeframe(),
                "BUY", java.math.BigDecimal.valueOf(0.47), java.math.BigDecimal.valueOf(5), OrderType.GTC_POST_ONLY));
        sim.onLastTrade(true, false, 4700, 50.0, t1 + 10L);

        long t1b = t1 + 100L;
        engine.setCurrentClockMs(t1b);
        engine.submitOrder(new OrderCommand(
                "seed-u-48", "pm-btc-15m", UP_TOKEN, strategy.getTimeframe(),
                "BUY", java.math.BigDecimal.valueOf(0.48), java.math.BigDecimal.valueOf(5), OrderType.GTC_POST_ONLY));
        sim.onLastTrade(true, false, 4800, 50.0, t1b + 10L);
        assertThat(engine.getOpenPositionVwap(TradeDirection.UP)).isCloseTo(0.475, within(1e-6));

        // Trigger initial DOWN pairing quote on tight remaining cash ($15.00 - $4.75 = $10.25)
        long tPair = t1b + 50L;
        engine.onOrderBookUpdated(tPair);
        assertThat(engine.getOpenOrders()).anyMatch(o -> o.side() == TradeDirection.DOWN);

        // Now rally UP strongly (UP $0.60/$0.63, DOWN $0.37/$0.40, +$14 CEX lead, OFI=+0.35):
        // Simulate a strategy-tracked UP fill timestamp via a 5-share strategy UP fill first:
        long tRally = t1 + 3_000L;
        engine.onPolyBoltCryptoPrice(tRally - 500L, "btcusd", "chainlink", 90_090.0, tRally - 500L);
        engine.onFastSpotMicro(tRally - 500L, "btcusd", 90_090.0, 0.25, 2.0);
        engine.onFastSpotMicro(tRally, "btcusd", 90_105.0, 0.35, 8.0);
        setBook(book, tRally, 5800, 6100, 3900, 4200);
        engine.onOrderBookUpdated(tRally);

        // Both DOWN pairing (re-quoted synchronously using freed collateral!) and UP Add-to-Winner (>= ceil(0.475)+2c = $0.50) are placed!
        assertThat(engine.getOpenOrders())
                .filteredOn(o -> o.side() == TradeDirection.DOWN)
                .singleElement()
                .satisfies(o -> assertThat(o.originalShares()).isEqualTo(10.0));
        var winnerAddOrder = engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .findFirst()
                .orElseThrow();
        // Fractional VWAP $0.475 ceilings to $0.48 + 2c = $0.50 minimum!
        assertThat(winnerAddOrder.limitPrice()).isGreaterThanOrEqualTo(0.50 - 1e-6);

        // Fill the strategy's UP winner-add order -> immediately inside 2,000ms post-fill cooldown, NO new UP add may be placed!
        long tAddFill = tRally + 200L;
        engine.setCurrentClockMs(tAddFill);
        sim.onLastTrade(true, false, (int) Math.round(winnerAddOrder.limitPrice() * 10_000.0), 50.0, tAddFill);

        long tInsideCooldown = tAddFill + 900L; // < 2,000ms cooldown
        engine.onFastSpotMicro(tInsideCooldown, "btcusd", 90_112.0, 0.35, 5.0);
        setBook(book, tInsideCooldown, 6000, 6300, 3700, 4000);
        engine.onOrderBookUpdated(tInsideCooldown);
        assertThat(engine.getOpenOrders()).noneMatch(o -> o.side() == TradeDirection.UP);
    }

    @Test
    void shouldStayAtBestBidWithoutCexLeadInvalidateWideSpreadMidAndTransitionSmoothlyInto60sTwapLockIn() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        AlmachMakerStrategy strategy = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        CoreTradingEngine engine = createEngine(book, strategy, 100.0);

        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        long cEndMs = (cStartSec + 900L) * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        // 1. Without confirmed CEX lead (cexLead = 0, OFI = 0) on a 3c spread (UP 0.56/0.59, DOWN 0.41/0.44),
        //    strategy quotes UP strictly <= bestBid ($0.56), NEVER stepping +1c to $0.57!
        long tCalm = cStartMs + 180_000L;
        engine.onPolyBoltCryptoPrice(tCalm, "btcusd", "chainlink", 90_095.0, tCalm);
        engine.onFastSpotMicro(tCalm, "btcusd", 90_095.0, 0.0, 0.0);
        setBook(book, tCalm, 5600, 5900, 4100, 4400);
        engine.onOrderBookUpdated(tCalm);
        assertThat(engine.getOpenOrders())
                .filteredOn(o -> o.side() == TradeDirection.UP)
                .allSatisfy(o -> assertThat(o.limitPrice()).isLessThanOrEqualTo(0.56 + 1e-6));

        // 2. Wide-spread invalidation: balanced book sets lastMktProbUp = 0.50, then BTC breaks out +$220 while DOWN
        //    spread widens past $0.12 ($0.04/$0.20 = 16c spread). Stale 0.50 mid MUST be invalidated so model ProbUp > 0.85!
        long tBal = cStartMs + 240_000L;
        engine.onPolyBoltCryptoPrice(tBal, "btcusd", "chainlink", 90_000.0, tBal);
        engine.onFastSpotMicro(tBal, "btcusd", 90_000.0, 0.0, 0.0);
        setBook(book, tBal, 4900, 5100, 4900, 5100);
        engine.onOrderBookUpdated(tBal);
        assertThat(strategy.getLastModelProbabilityUp()).isCloseTo(0.50, within(0.03));

        long tBreak = cStartMs + 250_000L;
        engine.onPolyBoltCryptoPrice(tBreak, "btcusd", "chainlink", 90_240.0, tBreak);
        engine.onFastSpotMicro(tBreak, "btcusd", 90_240.0, 0.20, 4.0);
        setBook(book, tBreak, 8600, 8900, 400, 2000); // DOWN spread = $0.16 > $0.12 MAX_BOOK_SPREAD
        engine.onOrderBookUpdated(tBreak);
        // If lastMktProbUp=0.50 had stayed stale, 0.75*0.50 + 0.25*0.545 would cap pAnchor at ~0.511; invalidation reaches >0.70!
        assertThat(strategy.getLastModelProbabilityUp()).isGreaterThan(0.68);
        assertThat(engine.getOpenOrders()).noneMatch(o -> o.side() == TradeDirection.DOWN);

        // 3. Smooth transition into final 60s Roll-Out / Roll-In TWAP integral (tau = 50s ramp -> tau = 25s full TWAP lock-in
        //    with bankedSigma >= 1.0 stepping +1c inside spread up to <= $0.93):
        for (long ts = cEndMs - 125_000L; ts <= cEndMs - 50_000L; ts += 1_000L) {
            double spot = ts < (cEndMs - 60_000L) ? 90_010.0 : 90_080.0;
            engine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", spot, ts);
            engine.onFastSpotMicro(ts, "btcusd", spot, 0.15, 0.5);
        }
        long t50 = cEndMs - 50_000L;
        engine.onPolyBoltCryptoTwap60s(t50, "btcusd", "chainlink", 90_022.0, 60, t50);
        setBook(book, t50, 7200, 7500, 2500, 2800);
        engine.onOrderBookUpdated(t50);
        double probAt50s = strategy.getLastModelProbabilityUp();
        assertThat(probAt50s).isBetween(0.75, 0.996);

        for (long ts = cEndMs - 49_000L; ts <= cEndMs - 25_000L; ts += 1_000L) {
            engine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_080.0, ts);
            engine.onFastSpotMicro(ts, "btcusd", 90_080.0, 0.20, 0.5);
        }
        long t25 = cEndMs - 25_000L;
        engine.onPolyBoltCryptoTwap60s(t25, "btcusd", "chainlink", 90_051.0, 60, t25);
        setBook(book, t25, 8800, 9100, 900, 1200);
        engine.onOrderBookUpdated(t25);
        assertThat(strategy.getLastModelProbabilityUp()).isGreaterThan(0.95);
        assertThat(engine.getOpenOrders())
                .filteredOn(o -> o.side() == TradeDirection.UP)
                .singleElement()
                .satisfies(o -> assertThat(o.limitPrice()).isCloseTo(0.89, within(1e-6)));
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
