package cz.polymarket.bot.strategy;

import cz.polymarket.bot.domain.TradeRecord;
import cz.polymarket.bot.engine.CoreTradingEngine;
import cz.polymarket.bot.engine.SimulatedClobExecutionEngine;
import cz.polymarket.bot.indicators.FastSpotMicroIndicator;
import cz.polymarket.bot.indicators.FastSpotMicroIndicatorConfig;
import cz.polymarket.bot.indicators.SpotFlowToxicityIndicator;
import cz.polymarket.bot.indicators.SpotFlowToxicityIndicatorConfig;
import cz.polymarket.bot.indicators.SpotFlowToxicityListener;
import cz.polymarket.bot.indicators.SpotTwapIndicator;
import cz.polymarket.bot.indicators.SpotVolatilityIndicator;
import cz.polymarket.bot.indicators.SpotVolatilityIndicatorConfig;
import cz.polymarket.bot.orderbook.PolymarketOrderBook;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

/**
 * Deterministic unit tests for {@link AlmachMakerStrategy} ({@code almach++} Iteration 21):
 * <ul>
 *   <li>Parameter introspection, fail-fast config validation (including {@code minSigma1sBps = 0.65},
 *       {@code compoundProfits = false}, {@code useDynamicVolatility = true},
 *       {@code preQuoteLeadMs = 8000}, {@code preQuoteMinZ = 1.35}, {@code preQuoteClipScale = 1.0},
 *       {@code ladderLevels = 1}, {@code ladderStepCents = 1},
 *       default {@code pre60MaxUnpairedShares = 0} pure {@code tau <= 60s} mode, {@code minLockInZTwap = 0.72},
 *       {@code minLockInEdge = 0.018}, {@code maxClipShares = 1800}, {@code maxUnpairedSharesPerSide = 3000},
 *       {@code clipEquityFraction = 0.046}, {@code maxUnpairedEquityFraction = 0.320}, {@code convictionSizingPower = 1.75},
 *       {@code maxFreshEntryPrice = 0.97}, {@code lockInFlipMode = 2}, {@code lockInFlipMinZ = 0.90},
 *       {@code calcTwapWeight = 0.25}, and {@code requireCalcTwapConfirm = true}),
 *       {@code [$0.38..$0.55]} Pair-Harvesting cap when enabled, and CLOB Disagreement Guard</li>
 *   <li>{@code $0.49} {@code bestBid} joining at {@code 50/50}, {@code lastNetInventorySign} reset across
 *       {@code 2+} {@code MERGE} cycles, {@code < 5 sh} dust non-hedging, and two-tier {@code Profit <= $0.990}
 *       + {@code Adverse-Breakout Escape <= $1.030} pairing</li>
 *   <li>Cross-candle {@link SpotVolatilityIndicator} preserving {@code 180s} whipsaw protection across rollovers</li>
 *   <li>Blocking negative-EV {@code < $0.72} Lock-In quotes, forbidding premature high-price Lock-In before
 *       {@code tau <= 60s}, enforcing {@code Winner-Hold} &amp; {@code $0.96 / $0.97} deep Lock-In inside {@code tau <= 60s},
 *       and {@code < 3s} cutoff</li>
 *   <li>Sunk-cost-free {@code Lock-In Reversal} modes ({@code HOLD}, {@code RESCUE_CLOSE_ONLY}, {@code RESCUE_AND_FLIP})
 *       plus pre-60s and tau-weighted {@code 50 ms} Cancel Shield</li>
 * </ul>
 */
class AlmachMakerStrategyTest {

    private static final String UP_TOKEN = "BTC-UP";
    private static final String DOWN_TOKEN = "BTC-DOWN";

    private record EngineFixture(CoreTradingEngine engine, SimulatedClobExecutionEngine sim) {}

    private record ScheduledAction(long ts, long seq, Runnable action) {}

    @Test
    void shouldIntrospectParametersValidateConfigFailFastAndEnforceOpeningGatePre60CapAndDisagreementGuard() {
        AlmachMakerStrategy defaultStrategy = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        StrategyParameterService paramService = new StrategyParameterService(
                new StrategyRegistry(Map.of(defaultStrategy.getName(), defaultStrategy)));

        StrategyMetadata meta = paramService.getStrategyMetadata("AlmachMakerStrategy");
        assertThat(meta.name()).isEqualTo("AlmachMakerStrategy");
        assertThat(meta.parameters()).anyMatch(p -> "minSigma1sBps".equals(p.name()) && Double.valueOf(0.65).equals(p.defaultValue()));
        assertThat(meta.parameters()).anyMatch(p -> "pre60MaxUnpairedShares".equals(p.name()) && Integer.valueOf(0).equals(p.defaultValue()));
        assertThat(meta.parameters()).anyMatch(p -> "maxClipShares".equals(p.name()) && Integer.valueOf(1_800).equals(p.defaultValue()));
        assertThat(meta.parameters()).anyMatch(p -> "maxUnpairedSharesPerSide".equals(p.name()) && Integer.valueOf(3_000).equals(p.defaultValue()));
        assertThat(meta.parameters()).anyMatch(p -> "clipEquityFraction".equals(p.name()) && Double.valueOf(0.046).equals(p.defaultValue()));
        assertThat(meta.parameters()).anyMatch(p -> "maxUnpairedEquityFraction".equals(p.name()) && Double.valueOf(0.320).equals(p.defaultValue()));
        assertThat(meta.parameters()).anyMatch(p -> "maxPre60EntryPrice".equals(p.name()) && Double.valueOf(0.55).equals(p.defaultValue()));
        assertThat(meta.parameters()).anyMatch(p -> "maxFreshEntryPrice".equals(p.name()) && Double.valueOf(0.97).equals(p.defaultValue()));
        assertThat(meta.parameters()).anyMatch(p -> "maxPairCostSum".equals(p.name()) && Double.valueOf(0.990).equals(p.defaultValue()));
        assertThat(meta.parameters()).anyMatch(p -> "maxEscapePairCostSum".equals(p.name()) && Double.valueOf(1.030).equals(p.defaultValue()));
        assertThat(meta.parameters()).anyMatch(p -> "escapePairFairEdge".equals(p.name()) && Double.valueOf(0.022).equals(p.defaultValue()));
        assertThat(meta.parameters()).anyMatch(p -> "minLockInZTwap".equals(p.name()) && Double.valueOf(0.72).equals(p.defaultValue()));
        assertThat(meta.parameters()).anyMatch(p -> "minLockInEdge".equals(p.name()) && Double.valueOf(0.018).equals(p.defaultValue()));
        assertThat(meta.parameters()).anyMatch(p -> "calcTwapWeight".equals(p.name()) && Double.valueOf(0.25).equals(p.defaultValue()));
        assertThat(meta.parameters()).anyMatch(p -> "requireCalcTwapConfirm".equals(p.name()) && Boolean.TRUE.equals(p.defaultValue()));
        assertThat(meta.parameters()).anyMatch(p -> "clobImbalanceLogitWeight".equals(p.name())
                && Double.valueOf(0.0).equals(p.defaultValue())
                && "Signal & Edge".equals(p.group()));
        assertThat(meta.parameters()).anyMatch(p -> "compoundProfits".equals(p.name())
                && Boolean.FALSE.equals(p.defaultValue())
                && "Risk & Sizing".equals(p.group()));
        assertThat(meta.parameters()).anyMatch(p -> "useDynamicVolatility".equals(p.name())
                && Boolean.TRUE.equals(p.defaultValue())
                && "Volatility & Model".equals(p.group()));
        assertThat(meta.parameters()).anyMatch(p -> "preQuoteLeadMs".equals(p.name())
                && Long.valueOf(8_000L).equals(p.defaultValue())
                && "Timing".equals(p.group()));
        assertThat(meta.parameters()).anyMatch(p -> "preQuoteMinZ".equals(p.name())
                && Double.valueOf(1.35).equals(p.defaultValue())
                && "Signal & Edge".equals(p.group()));
        assertThat(meta.parameters()).anyMatch(p -> "ladderLevels".equals(p.name())
                && Integer.valueOf(1).equals(p.defaultValue())
                && "Risk & Sizing".equals(p.group()));
        assertThat(meta.parameters()).anyMatch(p -> "ladderStepCents".equals(p.name())
                && Integer.valueOf(1).equals(p.defaultValue())
                && "Risk & Sizing".equals(p.group()));
        assertThat(meta.parameters()).anyMatch(p -> "enableTakerPairing".equals(p.name())
                && Boolean.FALSE.equals(p.defaultValue())
                && "Signal & Edge".equals(p.group()));
        assertThat(meta.parameters()).anyMatch(p -> "maxTakerPairCostSum".equals(p.name())
                && Double.valueOf(0.992).equals(p.defaultValue())
                && "Market & Fees".equals(p.group()));
        assertThat(meta.parameters()).anyMatch(p -> "maxTakerEscapeCostSum".equals(p.name())
                && Double.valueOf(0.992).equals(p.defaultValue())
                && "Market & Fees".equals(p.group()));
        assertThat(meta.parameters()).anyMatch(p -> "takerEscapeMaxZ".equals(p.name())
                && Double.valueOf(-0.10).equals(p.defaultValue())
                && "Signal & Edge".equals(p.group()));
        assertThat(meta.parameters()).anyMatch(p -> "minTakerEscapeEdge".equals(p.name())
                && Double.valueOf(0.025).equals(p.defaultValue())
                && "Signal & Edge".equals(p.group()));
        assertThat(meta.parameters()).anyMatch(p -> "enableTakerLockIn".equals(p.name())
                && Boolean.FALSE.equals(p.defaultValue())
                && "Signal & Edge".equals(p.group()));
        assertThat(meta.parameters()).anyMatch(p -> "maxTakerLockInTauMs".equals(p.name())
                && Long.valueOf(38_000L).equals(p.defaultValue())
                && "Timing".equals(p.group()));
        assertThat(meta.parameters()).anyMatch(p -> "minTakerBankedSigma".equals(p.name())
                && Double.valueOf(1.15).equals(p.defaultValue())
                && "Signal & Edge".equals(p.group()));
        assertThat(meta.parameters()).anyMatch(p -> "minTakerLockInEdge".equals(p.name())
                && Double.valueOf(0.035).equals(p.defaultValue())
                && "Signal & Edge".equals(p.group()));
        assertThat(meta.parameters()).anyMatch(p -> "minTakerLockInZ".equals(p.name())
                && Double.valueOf(1.30).equals(p.defaultValue())
                && "Signal & Edge".equals(p.group()));
        assertThat(meta.parameters()).anyMatch(p -> "convictionSizingPower".equals(p.name())
                && Double.valueOf(1.75).equals(p.defaultValue())
                && "Risk & Sizing".equals(p.group()));
        assertThat(meta.parameters()).anyMatch(p -> "lockInFlipMode".equals(p.name())
                && Integer.valueOf(2).equals(p.defaultValue())
                && "Risk & Sizing".equals(p.group()));
        assertThat(meta.parameters()).anyMatch(p -> "lockInFlipMinZ".equals(p.name())
                && Double.valueOf(0.90).equals(p.defaultValue())
                && "Signal & Edge".equals(p.group()));
        assertThat(meta.parameters()).anyMatch(p -> "preQuoteClipScale".equals(p.name())
                && Double.valueOf(1.0).equals(p.defaultValue())
                && "Risk & Sizing".equals(p.group()));

        // Fail-fast validation on negative minLockInEdge, out-of-range calcTwapWeight / clobImbalanceLogitWeight, maxUnpairedSharesPerSide > 3000, and invalid maxEscapePairCostSum < maxPairCostSum
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("lockInFlipMode", -1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("lockInFlipMode", 3)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("lockInFlipMinZ", 0.0)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("lockInFlipMinZ", 5.1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("preQuoteClipScale", 0.0)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("preQuoteClipScale", 2.1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("minLockInEdge", -0.005)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("calcTwapWeight", 1.05)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("calcTwapWeight", -0.01)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("clobImbalanceLogitWeight", -0.01)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("clobImbalanceLogitWeight", 5.01)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("clobImbalanceLogitWeight", Double.NaN)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("maxUnpairedSharesPerSide", 3_001)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("maxClipShares", 3_001)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("convictionSizingPower", 0.20)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("convictionSizingPower", 3.10)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("maxEscapePairCostSum", 0.980)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("preQuoteLeadMs", -1L)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("preQuoteLeadMs", 60_001L)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("preQuoteMinZ", 0.0)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("ladderLevels", 0)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("ladderLevels", 4)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("ladderStepCents", 0)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("ladderStepCents", 4)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("maxTakerPairCostSum", 1.00)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("maxTakerEscapeCostSum", 0.980)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("takerEscapeMaxZ", 1.5)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("minTakerEscapeEdge", -0.01)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("maxTakerLockInTauMs", 6_999L)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("maxTakerLockInTauMs", 61_000L)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("minTakerBankedSigma", -0.1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("minTakerLockInEdge", 0.0)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("minTakerLockInZ", 0.0)))
                .isInstanceOf(IllegalArgumentException.class);

        AlmachMakerStrategy pre60Strategy = strategyWithPre60Cap(140);
        PolymarketOrderBook book = new PolymarketOrderBook();
        CoreTradingEngine engine = createFixture(book, pre60Strategy, 100.0).engine();
        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        // 1. Inside opening 35s rollover window (t = +20s -> tau = 880s > maxTauMs=865s): no orders submitted
        long tOpen20s = cStartMs + 20_000L;
        engine.onPolyBoltCryptoPrice(tOpen20s, "btcusd", "chainlink", 90_005.0, tOpen20s);
        engine.onCoinbaseUsdTrade(tOpen20s, 90_005.0, 0.5, true);
        setBook(book, tOpen20s, 5000, 5100, 4900, 5000);
        engine.onOrderBookUpdated(tOpen20s);
        assertThat(engine.getOpenOrderCount()).isZero();

        // 2. CLOB Disagreement Guard (t = +90s -> tau = 810s): model says ~0.55 UP, but CLOB trades UP @ $0.41/$0.42 (> 6.5c gap) -> blocked!
        long tDisagree = cStartMs + 90_000L;
        engine.onPolyBoltCryptoPrice(tDisagree, "btcusd", "chainlink", 90_010.0, tDisagree);
        engine.onCoinbaseUsdTrade(tDisagree, 90_010.0, 0.5, true);
        setBook(book, tDisagree, 4100, 4200, 5800, 5900);
        engine.onOrderBookUpdated(tDisagree);
        assertThat(engine.getOpenOrderCount()).isZero();

        // 2b. F1 losing-side guard (P* < 0.500): when BTC sits below strike (89,997 -> pUp ≈ 0.485 < 0.500) even with UP @ $0.47/$0.48,
        //     fresh unpaired UP entry is strictly forbidden while favored DOWN side (pDown ≈ 0.515 >= 0.500) is permitted!
        long tBelowStrike = cStartMs + 105_000L;
        engine.onPolyBoltCryptoPrice(tBelowStrike, "btcusd", "chainlink", 89_997.0, tBelowStrike);
        engine.onCoinbaseUsdTrade(tBelowStrike, 89_997.0, 0.3, false);
        engine.onCoinbaseUsdTrade(tBelowStrike + 600L, 89_997.0, 0.3, false);
        setBook(book, tBelowStrike + 600L, 4700, 4800, 5000, 5200);
        engine.onOrderBookUpdated(tBelowStrike + 600L);
        assertThat(engine.getOpenOrders()).noneMatch(o -> o.side() == TradeDirection.UP);
        assertThat(engine.getOpenOrders()).anyMatch(o -> o.side() == TradeDirection.DOWN);
        engine.getOpenOrders().forEach(o -> engine.cancelOrder(o.clientOrderId()));

        // 3. Pair-Harvesting cap at $0.55 (t = +120s, UP book $0.56/$0.58, CEX +$50 -> pUp ~ 0.60):
        //    quotes UP capped strictly at $0.55 (never paying retail $0.56..$0.65 premium in tau > 60s!)
        long tCap = cStartMs + 120_000L;
        engine.onPolyBoltCryptoPrice(tCap, "btcusd", "chainlink", 90_050.0, tCap);
        engine.onCoinbaseUsdTrade(tCap, 90_050.0, 0.4, true);
        engine.onCoinbaseUsdTrade(tCap + 600L, 90_050.0, 0.4, true);
        setBook(book, tCap + 600L, 5600, 5800, 4200, 4400);
        engine.onOrderBookUpdated(tCap + 600L);

        assertThat(engine.getOpenOrderCount()).isEqualTo(1);
        assertThat(engine.getOpenOrders()).singleElement().satisfies(o -> {
            assertThat(o.side()).isEqualTo(TradeDirection.UP);
            assertThat(o.orderType()).isEqualTo(OrderType.GTC_POST_ONLY);
            assertThat(o.originalShares()).isEqualTo(5.0);
            assertThat(o.limitPrice()).isCloseTo(0.55, within(1e-6));
        });
    }

    @Test
    void shouldJoin49CentBestBidResetSignAcrossMultipleMergesIgnoreDustStubsAndExecuteTwoTierEscapeMerge() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        AlmachMakerStrategy strategy = strategyWithPre60Cap(140);
        EngineFixture fx = createFixture(book, strategy, 10_000.0);
        CoreTradingEngine engine = fx.engine();
        SimulatedClobExecutionEngine sim = fx.sim();

        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        // 1. Calm 50/50 market at t = +90s (OFI = 0, $0.49/$0.50 book): entryEdgeMargin = 1.0c joins bestBid = $0.49 on BOTH sides!
        long t1 = cStartMs + 90_000L;
        engine.onPolyBoltCryptoPrice(t1, "btcusd", "chainlink", 90_000.0, t1);
        engine.onKrakenUsdTrade(t1, 90_000.0, 0.02, true);
        engine.onKrakenUsdTrade(t1, 90_000.0, 0.02, false);
        setBook(book, t1 + 30L, 4900, 5000, 4900, 5000);
        engine.onOrderBookUpdated(t1 + 30L);

        assertThat(engine.getOpenOrderCount()).isEqualTo(2);
        var upInitial = engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .findFirst()
                .orElseThrow();
        assertThat(upInitial.limitPrice()).isCloseTo(0.49, within(1e-6));
        assertThat(upInitial.originalShares()).isBetween(125.0, 140.0);

        // Merge #1 (UP first -> DOWN pair @ $0.49, pair sum = $0.98 <= $0.990)
        long tFillUp1 = t1 + 400L;
        engine.setCurrentClockMs(tFillUp1);
        sim.onLastTrade(true, false, 4900, 260.0, tFillUp1, tFillUp1);
        long tFillDn1 = tFillUp1 + 400L;
        engine.setCurrentClockMs(tFillDn1);
        sim.onLastTrade(false, false, 4900, 260.0, tFillDn1, tFillDn1);
        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(0.0, within(1e-6));
        assertThat(engine.getOpenShares(TradeDirection.DOWN)).isCloseTo(0.0, within(1e-6));

        // Merge #2 (DOWN first -> UP pair @ $0.49)
        long t2 = tFillDn1 + 5_000L;
        engine.advanceAndFlushSettlements(t2);
        engine.onPolyBoltCryptoPrice(t2, "btcusd", "chainlink", 90_000.0, t2);
        engine.onKrakenUsdTrade(t2, 90_000.0, 0.02, true);
        engine.onKrakenUsdTrade(t2, 90_000.0, 0.02, false);
        setBook(book, t2 + 30L, 4900, 5000, 4900, 5000);
        engine.onOrderBookUpdated(t2 + 30L);
        sim.onLastTrade(false, false, 4900, 260.0, t2 + 300L, t2 + 300L);
        sim.onLastTrade(true, false, 4900, 260.0, t2 + 600L, t2 + 600L);
        assertThat(engine.getCompletedTradesHistory()).hasSize(2);

        // 2. Verify F2 bug fix: after 2 merges (UP-first & DOWN-first), lastNetInventorySign was reset to 0 so BOTH sides still quote!
        long t3 = t2 + 5_000L;
        engine.advanceAndFlushSettlements(t3);
        engine.onPolyBoltCryptoPrice(t3, "btcusd", "chainlink", 90_000.0, t3);
        engine.onKrakenUsdTrade(t3, 90_000.0, 0.02, true);
        engine.onKrakenUsdTrade(t3, 90_000.0, 0.02, false);
        setBook(book, t3 + 30L, 4900, 5000, 4900, 5000);
        engine.onOrderBookUpdated(t3 + 30L);
        assertThat(engine.getOpenOrderCount()).isEqualTo(2);

        // 3. Verify < 5 sh dust non-hedging: partial fill of 3 UP shares (100 queueAhead + 3 = 103 trade size), then BTC moves +$8 UP
        //    (so pDown < 0.50): strategy must NOT place a 5-share losing-side DOWN order to over-hedge a 3-share dust stub!
        long tDust = t3 + 200L;
        engine.setCurrentClockMs(tDust);
        sim.onLastTrade(true, false, 4900, 103.0, tDust, tDust);
        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(3.0, within(1e-6));

        long tAfterDust = tDust + 2_000L;
        engine.onPolyBoltCryptoPrice(tAfterDust, "btcusd", "chainlink", 90_008.0, tAfterDust);
        engine.onCoinbaseUsdTrade(tAfterDust, 90_008.0, 0.2, true);
        setBook(book, tAfterDust, 5200, 5300, 4700, 4800);
        engine.onOrderBookUpdated(tAfterDust);
        assertThat(engine.getOpenOrders()).noneMatch(o -> o.side() == TradeDirection.DOWN);

        // 4. Fill remaining UP clip @ $0.51..$0.52 -> hold ~130 UP shares, then BTC breaks DOWN to 89,975 (pDown >= 0.57, DOWN book $0.53/$0.54):
        //    Tier-2 Adverse-Breakout Escape MERGE quotes DOWN @ $0.53 (vwapUp + $0.53 <= $1.030, > $0.990 Tier-1 cap!) and scratches via MERGE!
        int upOpenTick = (int) Math.round(engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .findFirst()
                .orElseThrow()
                .limitPrice() * 10_000.0);
        sim.onLastTrade(true, false, upOpenTick, 260.0, tAfterDust + 200L, tAfterDust + 200L);
        assertThat(engine.getOpenShares(TradeDirection.UP)).isGreaterThan(100.0);

        long tBreak = tAfterDust + 15_000L;
        engine.onPolyBoltCryptoPrice(tBreak - 7_000L, "btcusd", "chainlink", 89_990.0, tBreak - 7_000L);
        engine.onCoinbaseUsdTrade(tBreak - 7_000L, 89_990.0, 0.4, false);
        engine.onPolyBoltCryptoPrice(tBreak, "btcusd", "chainlink", 89_975.0, tBreak);
        engine.onCoinbaseUsdTrade(tBreak, 89_975.0, 0.4, false);
        engine.onCoinbaseUsdTrade(tBreak + 600L, 89_975.0, 0.4, false);
        setBook(book, tBreak + 600L, 4600, 4700, 5300, 5400);
        engine.onOrderBookUpdated(tBreak + 600L);

        var escapeOrder = engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.DOWN)
                .findFirst()
                .orElseThrow();
        assertThat(escapeOrder.limitPrice()).isBetween(0.51, 0.53);

        // Verify Tier-2 Escape order survives normal 50ms CEX tick without self-cancelling on maxPairCostSum (0.990)
        engine.onCoinbaseUsdTrade(tBreak + 650L, 89_974.0, 0.2, false);
        assertThat(engine.getOpenOrders()).anyMatch(o -> o.side() == TradeDirection.DOWN);

        // Fill Escape leg -> scratches the broken UP clip for ~ -$3..-$5 instead of -$65 wipeout!
        int escapeTick = (int) Math.round(escapeOrder.limitPrice() * 10_000.0);
        sim.onLastTrade(false, false, escapeTick, 260.0, tBreak + 900L, tBreak + 900L);
        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(0.0, within(1e-6));
        assertThat(engine.getOpenShares(TradeDirection.DOWN)).isCloseTo(0.0, within(1e-6));
        List<TradeRecord> history = engine.getCompletedTradesHistory();
        assertThat(history).hasSize(3);
        assertThat(history.getLast().exitReason()).isEqualTo("Paired Merge ($1.00)");
        assertThat(history.getLast().modelProbability()).isCloseTo(1.00, within(1e-9));
        assertThat(history.getLast().edge()).isLessThan(0.0);
        assertThat(history.getLast().netPnl()).isBetween(-6.0, 0.0);
    }

    @Test
    void shouldPreserveSpotVolatilityIndicatorWhipsawProtectionAcrossCandleRollover() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        AlmachMakerStrategy strategy = strategyWithPre60Cap(140);
        CoreTradingEngine engine = createFixture(book, strategy, 1_000.0).engine();

        long c1StartSec = 1_795_199_400L;
        long c1EndSec = c1StartSec + 900L;
        long c2StartMs = c1EndSec * 1_000L;
        engine.beginCandleCycle(c1StartSec, c1EndSec, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(c1StartSec * 1_000L, "btcusd", "chainlink", 90_000.0, 60, c1StartSec * 1_000L);

        // Violent V-shaped whipsaw in final 35s of Candle 1: 90,000 -> 90,520 -> 90,010 (> 55 bps whipsaw!)
        engine.onCoinbaseUsdTrade(c2StartMs - 35_000L, 90_000.0, 1.0, true);
        engine.onCoinbaseUsdTrade(c2StartMs - 20_000L, 90_520.0, 1.0, true);
        engine.onCoinbaseUsdTrade(c2StartMs - 3_000L, 90_010.0, 1.0, false);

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
    void shouldBlockSub72CentLockInForbidPreTwapEarlyLockAtTau85sHoldWinnersInFinal60sScaleTo96CentsAndCutoffBelow3s() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        AlmachMakerStrategy strategy = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        EngineFixture fx = createFixture(book, strategy, 10_000.0);
        CoreTradingEngine engine = fx.engine();
        SimulatedClobExecutionEngine sim = fx.sim();

        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        long cEndMs = (cStartSec + 900L) * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        // 1. Sub-$0.72 Lock-In guard: at tau = 40s with marginal lead (+$2 -> UP $0.62/$0.64), fresh Lock-In refuses to enter!
        long tWeakLock = cEndMs - 40_000L;
        engine.onPolyBoltCryptoPrice(tWeakLock, "btcusd", "chainlink", 90_002.0, tWeakLock);
        engine.onCoinbaseUsdTrade(tWeakLock, 90_002.0, 0.3, true);
        engine.onPolyBoltCryptoTwap60s(tWeakLock, "btcusd", "chainlink", 90_001.5, 60, tWeakLock);
        setBook(book, tWeakLock, 6200, 6400, 3600, 3800);
        engine.onOrderBookUpdated(tWeakLock);
        assertThat(engine.getOpenOrderCount()).isZero();

        // 1b. Exact minLockInZTwap = 0.72 boundary at tau = 30s (sigRem ≈ $11.67):
        //     - z_TWAP ≈ 0.43 (< 0.72, projTwap ≈ 90,005) on $0.72/$0.74 book -> rejected!
        //     - z_TWAP ≈ 0.86 (>= 0.72, projTwap ≈ 90,010) with strong buy OFI on $0.72/$0.74 book -> accepted!
        long tZ30 = cEndMs - 30_000L;
        engine.onPolyBoltCryptoPrice(tZ30 - 500L, "btcusd", "chainlink", 90_005.0, tZ30 - 500L);
        engine.onCoinbaseUsdTrade(tZ30 - 500L, 90_005.0, 2.0, true);
        engine.onCoinbaseUsdTrade(tZ30, 90_005.0, 2.0, true);
        engine.onPolyBoltCryptoTwap60s(tZ30, "btcusd", "chainlink", 90_005.0, 60, tZ30);
        setBook(book, tZ30 + 30L, 7200, 7400, 2600, 2800);
        engine.onOrderBookUpdated(tZ30 + 30L);
        assertThat(engine.getOpenOrderCount()).isZero();

        long tZ30Pass = tZ30 + 1_000L;
        engine.onPolyBoltCryptoPrice(tZ30Pass, "btcusd", "chainlink", 90_010.0, tZ30Pass);
        engine.onCoinbaseUsdTrade(tZ30Pass, 90_010.0, 2.0, true);
        engine.onPolyBoltCryptoTwap60s(tZ30Pass, "btcusd", "chainlink", 90_010.0, 60, tZ30Pass);
        setBook(book, tZ30Pass + 30L, 7200, 7400, 2600, 2800);
        engine.onOrderBookUpdated(tZ30Pass + 30L);
        assertThat(engine.getOpenOrders())
                .filteredOn(o -> o.side() == TradeDirection.UP)
                .singleElement()
                .satisfies(o -> assertThat(o.limitPrice()).isBetween(0.72 - 1e-6, 0.73 + 1e-6));
        engine.getOpenOrders().forEach(o -> engine.cancelOrder(o.clientOrderId()));

        // 2. Bug B2 regression guard: at tau = 85s (> 60s TWAP window, 0% of settlement TWAP locked yet),
        //    strategy must NEVER quote high-price Lock-In ($0.74..$0.94) on a $0.80/$0.83 UP book!
        long c2StartSec = cStartSec + 900L;
        long c2StartMs = c2StartSec * 1_000L;
        long c2EndMs = (c2StartSec + 900L) * 1_000L;
        engine.resolveCandle(TradeDirection.UP, 90_002.0, c2StartMs);
        engine.beginCandleCycle(c2StartSec, c2StartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(c2StartMs, "btcusd", "chainlink", 90_000.0, 60, c2StartMs);

        long tPreTwap85 = c2EndMs - 85_000L;
        for (int step = 1; step <= 10; step++) {
            long ts = tPreTwap85 - (10 - step) * 10_000L;
            double px = 90_000.0 + step * 10.0;
            engine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", px, ts);
            engine.onCoinbaseUsdTrade(ts, px, 0.4, true);
        }
        engine.onCoinbaseUsdTrade(tPreTwap85 + 600L, 90_100.0, 0.4, true);
        setBook(book, tPreTwap85 + 600L, 8000, 8300, 1700, 2000);
        engine.onOrderBookUpdated(tPreTwap85 + 600L);
        assertThat(engine.getOpenOrderCount()).isZero();

        // 3. Once inside actual 60s TWAP Lock-In (tau = 45s, real 60s TWAP cushion locked):
        //    quotes UP @ $0.82 with Lock-In sizing (> 250 sh) and Winner-Hold refuses to pair DOWN @ $0.16!
        for (long ts = c2EndMs - 65_000L; ts <= c2EndMs - 45_000L; ts += 1_000L) {
            engine.onCoinbaseUsdTrade(ts, 90_100.0, 0.3, true);
            engine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_100.0, ts - 50L);
        }
        long tLock45 = c2EndMs - 45_000L;
        engine.onPolyBoltCryptoTwap60s(tLock45, "btcusd", "chainlink", 90_100.0, 60, tLock45);
        setBook(book, tLock45, 8000, 8300, 1700, 2000);
        engine.onOrderBookUpdated(tLock45);

        var lockOrder = engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .findFirst()
                .orElseThrow();
        assertThat(lockOrder.limitPrice()).isCloseTo(0.82, within(1e-6));
        assertThat(lockOrder.originalShares()).isGreaterThan(250.0);

        int lockFillTick = (int) Math.round(lockOrder.limitPrice() * 10_000.0);
        sim.onLastTrade(true, false, lockFillTick, 200.0, tLock45 + 200L, tLock45 + 200L);
        setBook(book, tLock45 + 400L, 8200, 8400, 1600, 1800);
        engine.onOrderBookUpdated(tLock45 + 400L);
        assertThat(engine.getOpenOrders()).noneMatch(o -> o.side() == TradeDirection.DOWN);

        // 4. Advance into deep Final Lock-In at tau = 20s (z_TWAP >= 2.2, UP book $0.96/$0.97): scales up to $0.96
        //    and reloads past 500 shares under maxUnpairedSharesPerSide = 3000!
        for (long ts = c2EndMs - 44_000L; ts <= c2EndMs - 20_000L; ts += 1_000L) {
            engine.onCoinbaseUsdTrade(ts, 90_100.0, 0.3, true);
            engine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_100.0, ts - 50L);
        }
        long t20s = c2EndMs - 20_000L;
        engine.onPolyBoltCryptoTwap60s(t20s, "btcusd", "chainlink", 90_100.0, 60, t20s);
        setBook(book, t20s, 9600, 9700, 300, 400);
        engine.onOrderBookUpdated(t20s);
        assertThat(engine.getOpenOrders())
                .filteredOn(o -> o.side() == TradeDirection.UP)
                .singleElement()
                .satisfies(o -> {
                    assertThat(o.limitPrice()).isCloseTo(0.96, within(1e-6));
                    assertThat(engine.getOpenShares(TradeDirection.UP) + o.originalShares()).isGreaterThan(550.0);
                });

        // Below 3s cutoff (tau = 2s): all resting orders cancelled immediately!
        engine.onCoinbaseUsdTrade(c2EndMs - 2_000L, 90_100.0, 0.3, true);
        assertThat(engine.getOpenOrderCount()).isZero();
    }

    @Test
    void shouldSupportZeroPre60MaxUnpairedSharesAndCancelEscapeOrderAbovePairCapInsideFinal60s() {
        AlmachMakerStrategy defaultStrategy = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        StrategyParameterService paramService = new StrategyParameterService(
                new StrategyRegistry(Map.of(defaultStrategy.getName(), defaultStrategy)));

        // Bug B3 & Iteration 9 default: AlmachMakerStrategyConfig.defaults() runs pure tau <= 60s (pre60MaxUnpairedShares = 0),
        // while 1..4 (< baseClipShares) fails fast
        assertThatThrownBy(() -> paramService.instantiateStrategy("AlmachMakerStrategy", Map.of("pre60MaxUnpairedShares", 3)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(defaultStrategy.getConfig().pre60MaxUnpairedShares()).isZero();

        PolymarketOrderBook book = new PolymarketOrderBook();
        EngineFixture fx = createFixture(book, defaultStrategy, 10_000.0);
        CoreTradingEngine engine = fx.engine();
        SimulatedClobExecutionEngine sim = fx.sim();

        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        long cEndMs = (cStartSec + 900L) * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        // 1. In tau > 60s (t = +90s, calm 50/50 $0.49/$0.50 book): pre60MaxUnpairedShares = 0 opens ZERO unpaired orders!
        long tPre = cStartMs + 90_000L;
        engine.onPolyBoltCryptoPrice(tPre, "btcusd", "chainlink", 90_000.0, tPre);
        engine.onKrakenUsdTrade(tPre, 90_000.0, 0.02, true);
        engine.onKrakenUsdTrade(tPre, 90_000.0, 0.02, false);
        setBook(book, tPre + 30L, 4900, 5000, 4900, 5000);
        engine.onOrderBookUpdated(tPre + 30L);
        assertThat(engine.getOpenOrderCount()).isZero();

        // 2. Inside tau <= 60s (tau = 30s, strong UP TWAP lock): pure tau <= 60s mode quotes Lock-In normally!
        for (long ts = cEndMs - 70_000L; ts <= cEndMs - 30_000L; ts += 1_000L) {
            engine.onCoinbaseUsdTrade(ts, 90_060.0, 0.4, true);
            engine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_060.0, ts - 50L);
        }
        long tLock30 = cEndMs - 30_000L;
        engine.onPolyBoltCryptoTwap60s(tLock30, "btcusd", "chainlink", 90_060.0, 60, tLock30);
        setBook(book, tLock30, 8400, 8600, 1400, 1600);
        engine.onOrderBookUpdated(tLock30);
        assertThat(engine.getOpenOrders()).filteredOn(o -> o.side() == TradeDirection.UP).hasSize(1);

        // 3. Bug B2 boundary guard: a Tier-2 Escape order resting above maxPairCostSum ($0.990) at tau = 65s
        //    is immediately cancelled / replaced once crossing into tau <= 60s!
        PolymarketOrderBook book2 = new PolymarketOrderBook();
        AlmachMakerStrategy strat2 = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        EngineFixture fx2 = createFixture(book2, strat2, 10_000.0);
        CoreTradingEngine eng2 = fx2.engine();
        SimulatedClobExecutionEngine sim2 = fx2.sim();

        eng2.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        eng2.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        long tSeed = cEndMs - 120_000L;
        eng2.setCurrentClockMs(tSeed);
        setBook(book2, tSeed, 5000, 5100, 4900, 5000);
        eng2.submitOrder(new OrderCommand(
                "seed-up-50", "pm-btc-15m", UP_TOKEN, strat2.getTimeframe(),
                "BUY", BigDecimal.valueOf(0.50), BigDecimal.valueOf(50), OrderType.GTC_POST_ONLY));
        sim2.onLastTrade(true, false, 5000, 150.0, tSeed + 10L, tSeed + 10L);
        assertThat(eng2.getOpenShares(TradeDirection.UP)).isCloseTo(50.0, within(1e-6));

        // At tau = 65s (> 60s), BTC breaks slightly DOWN (89,992 -> pDown ~ 0.58) so Tier-2 Escape rests DOWN @ $0.50..$0.52 (sum = $1.00..$1.02 > $0.990)
        for (long ts = cEndMs - 90_000L; ts <= cEndMs - 65_000L; ts += 1_000L) {
            eng2.onCoinbaseUsdTrade(ts, 89_992.0, 0.3, false);
            eng2.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 89_992.0, ts - 50L);
        }
        long t65 = cEndMs - 65_000L;
        eng2.onPolyBoltCryptoTwap60s(t65, "btcusd", "chainlink", 89_996.0, 60, t65);
        setBook(book2, t65, 4800, 4900, 5000, 5200);
        eng2.onOrderBookUpdated(t65);
        assertThat(eng2.getOpenOrders())
                .filteredOn(o -> o.side() == TradeDirection.DOWN)
                .singleElement()
                .satisfies(o -> assertThat(o.limitPrice()).isGreaterThanOrEqualTo(0.50));

        // Cross into tau = 58s (<= 60s): Escape above maxPairCostSum ($0.990 -> max DOWN $0.49) must NOT remain resting >= $0.50!
        long t58 = cEndMs - 58_000L;
        eng2.onPolyBoltCryptoTwap60s(t58, "btcusd", "chainlink", 89_998.0, 60, t58);
        eng2.onCoinbaseUsdTrade(t58 + 50L, 89_998.0, 0.2, false);
        assertThat(eng2.getOpenOrders())
                .filteredOn(o -> o.side() == TradeDirection.DOWN)
                .allSatisfy(o -> assertThat(o.limitPrice()).isLessThanOrEqualTo(0.49 + 1e-6));
    }

    @Test
    void shouldUnblockLockInReversalRescueAndEnforcePre60AndTauWeightedCancelShield() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        AlmachMakerStrategy strategy = strategyWithPre60Cap(140);
        EngineFixture fx = createFixture(book, strategy, 10_000.0);
        CoreTradingEngine engine = fx.engine();
        SimulatedClobExecutionEngine sim = fx.sim();

        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        long cEndMs = (cStartSec + 900L) * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        // 1. Pre-60s Cancel Shield: -$14 Direct-USD drop cancels UP bid in 50ms and enforces 1.5s re-entry cooldown!
        long tQuote = cStartMs + 120_000L;
        engine.onPolyBoltCryptoPrice(tQuote, "btcusd", "chainlink", 90_012.0, tQuote);
        engine.onCoinbaseUsdTrade(tQuote, 90_012.0, 0.5, true);
        setBook(book, tQuote, 5200, 5400, 4600, 4800);
        engine.onOrderBookUpdated(tQuote);
        assertThat(engine.getOpenOrders()).anyMatch(o -> o.side() == TradeDirection.UP);

        long tDrop = tQuote + 50L;
        engine.onCoinbaseUsdTrade(tDrop, 89_998.0, 1.0, false);
        assertThat(engine.getOpenOrders()).noneMatch(o -> o.side() == TradeDirection.UP);
        engine.onOrderBookUpdated(tDrop + 200L);
        assertThat(engine.getOpenOrders()).noneMatch(o -> o.side() == TradeDirection.UP);

        // 2. Seed 50 unescaped losing DOWN shares (@ $0.49), then enter tau = 30s with UP locked in ($0.66/$0.70):
        //    Lock-In Reversal rescues at $0.69 (>= $0.64 rescue floor, even below $0.72 fresh floor!) and scales!
        long tPre = cStartMs + 300_000L;
        engine.setCurrentClockMs(tPre);
        engine.getOpenOrders().forEach(o -> engine.cancelOrder(o.clientOrderId()));
        setBook(book, tPre, 4900, 5000, 4900, 5000);
        engine.submitOrder(new OrderCommand(
                "seed-down-50", "pm-btc-15m", DOWN_TOKEN, strategy.getTimeframe(),
                "BUY", BigDecimal.valueOf(0.49), BigDecimal.valueOf(50), OrderType.GTC_POST_ONLY));
        sim.onLastTrade(false, false, 4900, 150.0, tPre + 10L, tPre + 10L);
        assertThat(engine.getOpenShares(TradeDirection.DOWN)).isCloseTo(50.0, within(1e-6));

        for (long ts = cEndMs - 120_000L; ts <= cEndMs - 30_000L; ts += 1_000L) {
            double clSpot = ts < (cEndMs - 60_000L) ? 90_000.0 : 90_020.0;
            engine.onCoinbaseUsdTrade(ts, clSpot, 0.5, true);
            engine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", clSpot, ts - 50L);
        }
        long t30 = cEndMs - 30_000L;
        engine.onPolyBoltCryptoTwap60s(t30, "btcusd", "chainlink", 90_010.0, 60, t30);
        setBook(book, t30, 6600, 7000, 3000, 3400);
        engine.onOrderBookUpdated(t30);

        var flipOrder = engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .findFirst()
                .orElseThrow();
        assertThat(flipOrder.limitPrice()).isCloseTo(0.69, within(1e-6));
        assertThat(flipOrder.originalShares()).isBetween(1_200.0, 1_800.0);

        // Partial fill of 200 shares @ $0.69 -> burns 50 losing DOWN shares via MERGE, leaving 150 UP!
        sim.onLastTrade(true, false, 6900, 200.0, t30 + 150L, t30 + 150L);
        assertThat(engine.getOpenShares(TradeDirection.DOWN)).isCloseTo(0.0, within(1e-6));
        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(150.0, within(1e-6));

        // 3. Tau-weighted Cancel Shield at tau = 15s ($10 * 60 / 15 = $40 threshold):
        for (long ts = cEndMs - 29_000L; ts <= cEndMs - 15_000L; ts += 1_000L) {
            engine.onCoinbaseUsdTrade(ts, 90_120.0, 0.5, true);
            engine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_120.0, ts - 50L);
        }
        long t15 = cEndMs - 15_000L;
        engine.onPolyBoltCryptoTwap60s(t15, "btcusd", "chainlink", 90_065.0, 60, t15);
        setBook(book, t15, 8400, 8600, 1400, 1600);
        engine.onOrderBookUpdated(t15);
        assertThat(engine.getOpenOrders()).anyMatch(o -> o.side() == TradeDirection.UP);

        // -$18 dip (< $40 shield): order retained!
        engine.onCoinbaseUsdTrade(t15 + 50L, 90_102.0, 0.4, false);
        assertThat(engine.getOpenOrders()).anyMatch(o -> o.side() == TradeDirection.UP);

        // -$45 crash (>= $40 shield): cancelled immediately!
        engine.onCoinbaseUsdTrade(t15 + 700L, 90_075.0, 1.0, false);
        assertThat(engine.getOpenOrders()).noneMatch(o -> o.side() == TradeDirection.UP);
    }

    @Test
    void shouldEnforceMinLockInEdgeCentQuantizationAndSaturateAt3000MaxUnpairedShares() {
        AlmachMakerStrategy defaultStrategy = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        StrategyParameterService paramService = new StrategyParameterService(
                new StrategyRegistry(Map.of(defaultStrategy.getName(), defaultStrategy)));
        AlmachMakerStrategy looseEdgeStrategy = (AlmachMakerStrategy) paramService.instantiateStrategy(
                "AlmachMakerStrategy", Map.of("minLockInEdge", 0.004)).strategy();

        // 1. Compare default minLockInEdge = 0.018 vs loose 0.004 at tau = 30s (projTwap = 90,007.75 -> pUp ≈ 0.815):
        //    on an $0.81/$0.83 UP book, loose 0.004 joins $0.81 while calibrated 0.018 quotes 2c cheaper at $0.79!
        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        long cEndMs = (cStartSec + 900L) * 1_000L;
        long t30 = cEndMs - 30_000L;

        PolymarketOrderBook defBook = new PolymarketOrderBook();
        CoreTradingEngine defEngine = createFixture(defBook, defaultStrategy, 25_000.0).engine();
        defEngine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        defEngine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);
        defEngine.onPolyBoltCryptoPrice(t30 - 500L, "btcusd", "chainlink", 90_007.75, t30 - 500L);
        defEngine.onCoinbaseUsdTrade(t30 - 500L, 90_007.75, 2.0, true);
        defEngine.onCoinbaseUsdTrade(t30, 90_007.75, 2.0, true);
        defEngine.onPolyBoltCryptoTwap60s(t30, "btcusd", "chainlink", 90_007.75, 60, t30);
        setBook(defBook, t30 + 30L, 8100, 8300, 1700, 1900);
        defEngine.onOrderBookUpdated(t30 + 30L);

        PolymarketOrderBook looseBook = new PolymarketOrderBook();
        CoreTradingEngine looseEngine = createFixture(looseBook, looseEdgeStrategy, 25_000.0).engine();
        looseEngine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        looseEngine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);
        looseEngine.onPolyBoltCryptoPrice(t30 - 500L, "btcusd", "chainlink", 90_007.75, t30 - 500L);
        looseEngine.onCoinbaseUsdTrade(t30 - 500L, 90_007.75, 2.0, true);
        looseEngine.onCoinbaseUsdTrade(t30, 90_007.75, 2.0, true);
        looseEngine.onPolyBoltCryptoTwap60s(t30, "btcusd", "chainlink", 90_007.75, 60, t30);
        setBook(looseBook, t30 + 30L, 8100, 8300, 1700, 1900);
        looseEngine.onOrderBookUpdated(t30 + 30L);

        double defBid = defEngine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .mapToDouble(o -> o.limitPrice())
                .max()
                .orElse(0.0);
        double looseBid = looseEngine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .mapToDouble(o -> o.limitPrice())
                .max()
                .orElse(0.0);
        assertThat(defBid).isCloseTo(0.79, within(1e-6));
        assertThat(looseBid).isCloseTo(0.81, within(1e-6));

        // 2. Hard saturation at maxUnpairedSharesPerSide = 3000 (clips capped at maxClipShares = 1800, then remaining 1200)
        //    even when $25,000 equity (32.0% = $8,000) could fund > 9,500 sh @ $0.82:
        PolymarketOrderBook satBook = new PolymarketOrderBook();
        EngineFixture satFx = createFixture(satBook, new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults()), 25_000.0);
        CoreTradingEngine satEngine = satFx.engine();
        SimulatedClobExecutionEngine satSim = satFx.sim();
        satEngine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        satEngine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);
        for (long ts = cEndMs - 65_000L; ts <= cEndMs - 35_000L; ts += 1_000L) {
            satEngine.onCoinbaseUsdTrade(ts, 90_100.0, 0.5, true);
            satEngine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_100.0, ts - 50L);
        }
        long tSat1 = cEndMs - 35_000L;
        satEngine.onPolyBoltCryptoTwap60s(tSat1, "btcusd", "chainlink", 90_100.0, 60, tSat1);
        setBook(satBook, tSat1, 8000, 8300, 1700, 2000);
        satEngine.onOrderBookUpdated(tSat1);

        var clip1 = satEngine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.UP).findFirst().orElseThrow();
        assertThat(clip1.originalShares()).isCloseTo(1_800.0, within(1e-6));
        int tick1 = (int) Math.round(clip1.limitPrice() * 10_000.0);
        satSim.onLastTrade(true, false, tick1, 2_000.0, tSat1 + 100L, tSat1 + 100L);
        assertThat(satEngine.getOpenShares(TradeDirection.UP)).isCloseTo(1_800.0, within(1e-6));

        long tSat2 = tSat1 + 500L;
        satEngine.onCoinbaseUsdTrade(tSat2, 90_105.0, 0.5, true);
        satEngine.onPolyBoltCryptoPrice(tSat2, "btcusd", "chainlink", 90_105.0, tSat2 - 50L);
        setBook(satBook, tSat2, 8300, 8600, 1400, 1700);
        satEngine.onOrderBookUpdated(tSat2);

        var clip2 = satEngine.getOpenOrders().stream().filter(o -> o.side() == TradeDirection.UP).findFirst().orElseThrow();
        assertThat(clip2.originalShares()).isCloseTo(1_200.0, within(1e-6));
        int tick2 = (int) Math.round(clip2.limitPrice() * 10_000.0);
        satSim.onLastTrade(true, false, tick2, 1_500.0, tSat2 + 100L, tSat2 + 100L);
        assertThat(satEngine.getOpenShares(TradeDirection.UP)).isCloseTo(3_000.0, within(1e-6));

        // Once at 3,000 shares, zero additional UP orders may be opened!
        long tSat3 = tSat2 + 500L;
        satEngine.onCoinbaseUsdTrade(tSat3, 90_110.0, 0.5, true);
        satEngine.onPolyBoltCryptoPrice(tSat3, "btcusd", "chainlink", 90_110.0, tSat3 - 50L);
        setBook(satBook, tSat3, 8500, 8800, 1200, 1500);
        satEngine.onOrderBookUpdated(tSat3);
        assertThat(satEngine.getOpenOrders()).noneMatch(o -> o.side() == TradeDirection.UP);
    }

    @Test
    void shouldDebiasSpotTwapIndicatorLeadModelAndEnforceDualModelConfirmationGate() {
        AlmachMakerStrategy base = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        StrategyParameterService svc = new StrategyParameterService(
                new StrategyRegistry(Map.of(base.getName(), base)));

        AlmachMakerStrategy pbOnly = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy", Map.of("calcTwapWeight", 0.0, "requireCalcTwapConfirm", false)).strategy();
        AlmachMakerStrategy calcLead = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy", Map.of("calcTwapWeight", 1.0, "requireCalcTwapConfirm", false)).strategy();

        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        long cEndMs = (cStartSec + 900L) * 1_000L;

        PolymarketOrderBook pbBook = new PolymarketOrderBook();
        CoreTradingEngine pbEngine = createFixture(pbBook, pbOnly, 10_000.0).engine();
        PolymarketOrderBook calcBook = new PolymarketOrderBook();
        CoreTradingEngine calcEngine = createFixture(calcBook, calcLead, 10_000.0).engine();

        pbEngine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        pbEngine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);
        calcEngine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        calcEngine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        // 1. Feed 65s of constant -$100 basis on CEX ($89,900 vs Chainlink $90,000), then in the last 4s before tau = 15s
        //    CEX jumps +$25 ($89,925) while PolyBolt TWAP (lagging by 4s + 1.5s receipt) still sits flat at $90,000!
        for (long ts = cEndMs - 85_000L; ts <= cEndMs - 20_000L; ts += 1_000L) {
            pbEngine.onCoinbaseUsdTrade(ts, 89_900.0, 0.5, true);
            pbEngine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_000.0, ts - 50L);
            calcEngine.onCoinbaseUsdTrade(ts, 89_900.0, 0.5, true);
            calcEngine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_000.0, ts - 50L);
        }
        long tPbTwap = cEndMs - 19_000L;
        pbEngine.onPolyBoltCryptoTwap60s(tPbTwap, "btcusd", "chainlink", 90_000.0, 60, cEndMs - 20_500L);
        calcEngine.onPolyBoltCryptoTwap60s(tPbTwap, "btcusd", "chainlink", 90_000.0, 60, cEndMs - 20_500L);

        for (long ts = cEndMs - 19_000L; ts <= cEndMs - 15_000L; ts += 500L) {
            pbEngine.onCoinbaseUsdTrade(ts, 89_925.0, 0.5, true);
            calcEngine.onCoinbaseUsdTrade(ts, 89_925.0, 0.5, true);
        }
        long tEval = cEndMs - 15_000L;
        setBook(pbBook, tEval, 8400, 8600, 1400, 1600);
        pbEngine.onOrderBookUpdated(tEval);
        setBook(calcBook, tEval, 8400, 8600, 1400, 1600);
        calcEngine.onOrderBookUpdated(tEval);

        // De-biasing cancels the -$100 static offset and captures the 4s lead + shorter remaining variance (11s vs 15s)!
        assertThat(calcLead.getLastModelProbabilityUp()).isGreaterThan(pbOnly.getLastModelProbabilityUp());

        // 2. Dual-Model Confirmation Gate (requireCalcTwapConfirm = true):
        //    When stale PolyBolt TWAP still sits high ($90,012 -> z_PB > 0.65), but CEX SpotTwapIndicator rolled down
        //    during the 5s oracle lag ($89,970 -> z_Calc < 0.65), requireCalcTwapConfirm = true blocks the stale UP entry!
        AlmachMakerStrategy unconfirmed = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy", Map.of("calcTwapWeight", 0.0, "requireCalcTwapConfirm", false)).strategy();
        AlmachMakerStrategy confirmed = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy", Map.of("calcTwapWeight", 0.0, "requireCalcTwapConfirm", true)).strategy();

        PolymarketOrderBook uncBook = new PolymarketOrderBook();
        CoreTradingEngine uncEngine = createFixture(uncBook, unconfirmed, 10_000.0).engine();
        PolymarketOrderBook confBook = new PolymarketOrderBook();
        CoreTradingEngine confEngine = createFixture(confBook, confirmed, 10_000.0).engine();

        uncEngine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        uncEngine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);
        confEngine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        confEngine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        for (long ts = cEndMs - 95_000L; ts <= cEndMs - 31_000L; ts += 1_000L) {
            uncEngine.onCoinbaseUsdTrade(ts, 90_008.0, 0.4, true);
            uncEngine.onBinanceUsdtTrade(ts, 90_008.0, 0.4, true);
            uncEngine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_008.0, ts - 50L);
            confEngine.onCoinbaseUsdTrade(ts, 90_008.0, 0.4, true);
            confEngine.onBinanceUsdtTrade(ts, 90_008.0, 0.4, true);
            confEngine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_008.0, ts - 50L);
        }
        // Stale PolyBolt TWAP reported +$8 cushion at src = cEnd - 32s, Coinbase stays calm at $90,008,
        // while Binance Spot (45% of SpotTwapIndicator!) breaks down to $89,920 -> z_PB >= 0.65 but z_Calc < 0.65!
        long tStale = cEndMs - 30_000L;
        uncEngine.onPolyBoltCryptoTwap60s(tStale - 500L, "btcusd", "chainlink", 90_008.0, 60, cEndMs - 32_000L);
        confEngine.onPolyBoltCryptoTwap60s(tStale - 500L, "btcusd", "chainlink", 90_008.0, 60, cEndMs - 32_000L);
        uncEngine.onCoinbaseUsdTrade(tStale, 90_008.0, 0.4, true);
        confEngine.onCoinbaseUsdTrade(tStale, 90_008.0, 0.4, true);
        uncEngine.onBinanceUsdtTrade(tStale, 89_920.0, 5.0, true);
        confEngine.onBinanceUsdtTrade(tStale, 89_920.0, 5.0, true);

        setBook(uncBook, tStale + 50L, 7600, 7800, 2200, 2400);
        uncEngine.onOrderBookUpdated(tStale + 50L);
        setBook(confBook, tStale + 50L, 7600, 7800, 2200, 2400);
        confEngine.onOrderBookUpdated(tStale + 50L);

        assertThat(uncEngine.getOpenOrders()).anyMatch(o -> o.side() == TradeDirection.UP);
        assertThat(confEngine.getOpenOrders()).noneMatch(o -> o.side() == TradeDirection.UP);
    }

    @Test
    void shouldSkewLockInQuotesByClobPeerOrderbookImbalanceAndWakeImmediatelyOnAskWall() {
        AlmachMakerStrategy base = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        StrategyParameterService svc = new StrategyParameterService(
                new StrategyRegistry(Map.of(base.getName(), base)));

        AlmachMakerStrategy obiOff = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy", Map.of("clobImbalanceLogitWeight", 0.0)).strategy();
        AlmachMakerStrategy obiOn = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy", Map.of("clobImbalanceLogitWeight", 0.25)).strategy();

        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        long cEndMs = (cStartSec + 900L) * 1_000L;

        PolymarketOrderBook offBook = new PolymarketOrderBook();
        CoreTradingEngine offEngine = createFixture(offBook, obiOff, 10_000.0).engine();
        PolymarketOrderBook onBook = new PolymarketOrderBook();
        CoreTradingEngine onEngine = createFixture(onBook, obiOn, 10_000.0).engine();

        offEngine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        offEngine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);
        onEngine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        onEngine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        for (long ts = cEndMs - 95_000L; ts <= cEndMs - 30_000L; ts += 1_000L) {
            offEngine.onCoinbaseUsdTrade(ts, 90_007.75, 0.5, true);
            offEngine.onBinanceUsdtTrade(ts, 90_007.75, 0.5, true);
            offEngine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_007.75, ts - 50L);
            onEngine.onCoinbaseUsdTrade(ts, 90_007.75, 0.5, true);
            onEngine.onBinanceUsdtTrade(ts, 90_007.75, 0.5, true);
            onEngine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_007.75, ts - 50L);
        }
        long tEval = cEndMs - 30_000L;
        offEngine.onPolyBoltCryptoTwap60s(tEval, "btcusd", "chainlink", 90_007.75, 60, tEval - 1_200L);
        onEngine.onPolyBoltCryptoTwap60s(tEval, "btcusd", "chainlink", 90_007.75, 60, tEval - 1_200L);

        // 1. Strong bid support wall (600 sh @ $0.81 vs 5 sh @ $0.83 -> OBI_UP > +0.90) lifts obiOn fair prob & bid above obiOff!
        offBook.clearSideForSnapshot(true);
        offBook.setSnapshotLevel(true, true, 8100, 600.0);
        offBook.setSnapshotLevel(true, false, 8300, 5.0);
        offBook.finishBookSnapshot(true, tEval);
        offEngine.onOrderBookUpdated(tEval);

        onBook.clearSideForSnapshot(true);
        onBook.setSnapshotLevel(true, true, 8100, 600.0);
        onBook.setSnapshotLevel(true, false, 8300, 5.0);
        onBook.finishBookSnapshot(true, tEval);
        onEngine.onOrderBookUpdated(tEval);

        assertThat(obiOn.getLastModelProbabilityUp()).isGreaterThan(obiOff.getLastModelProbabilityUp() + 0.02);
        double offBidPx = offEngine.getOpenOrders().getFirst().limitPrice();
        double onBidPxBeforeWall = onEngine.getOpenOrders().getFirst().limitPrice();
        assertThat(onBidPxBeforeWall).isGreaterThan(offBidPx);

        // 2. Within 40 ms (< 200 ms bboUnchanged throttle!) with SAME BBO ($0.81 / $0.83), bid depth collapses to 5 sh
        //    and a 900-share ask wall lands at $0.83 (OBI flips from +0.91 to -0.94): obiOn must wake immediately and lower/cancel!
        long tWall = tEval + 40L;
        onBook.applyTickDelta(true, true, 8100, 5.0, tWall);
        onBook.applyTickDelta(true, false, 8300, 900.0, tWall);
        onEngine.onOrderBookUpdated(tWall);

        assertThat(obiOn.getLastModelProbabilityUp()).isLessThan(obiOff.getLastModelProbabilityUp() - 0.02);
        assertThat(onEngine.getOpenOrders().getFirst().limitPrice()).isLessThan(onBidPxBeforeWall);
    }

    @Test
    void shouldCapSizingAtInitialCapitalWhenCompoundProfitsFalseAndHonorStaticVolatilityMode() {
        AlmachMakerStrategy base = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        StrategyParameterService svc = new StrategyParameterService(
                new StrategyRegistry(Map.of(base.getName(), base)));

        AlmachMakerStrategy nonComp = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy", Map.of("compoundProfits", false, "useDynamicVolatility", true)).strategy();
        AlmachMakerStrategy comp = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy", Map.of("compoundProfits", true, "useDynamicVolatility", true)).strategy();
        AlmachMakerStrategy staticVol = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy", Map.of("compoundProfits", false, "useDynamicVolatility", false)).strategy();

        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        long cEndMs = (cStartSec + 900L) * 1_000L;

        PolymarketOrderBook ncBook = new PolymarketOrderBook();
        CoreTradingEngine ncEngine = createFixture(ncBook, nonComp, 10_000.0).engine();
        PolymarketOrderBook cpBook = new PolymarketOrderBook();
        CoreTradingEngine cpEngine = createFixture(cpBook, comp, 10_000.0).engine();
        PolymarketOrderBook stBook = new PolymarketOrderBook();
        CoreTradingEngine stEngine = createFixture(stBook, staticVol, 10_000.0).engine();

        ncEngine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        ncEngine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);
        cpEngine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        cpEngine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);
        stEngine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        stEngine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        // Simulate persisted PAPER/LIVE restart where cash starts at $15k (+50% profit) while allocated base is $10k:
        ncEngine.setInitialCapitalUsd(10_000.0);
        ncEngine.restoreAccountBalances(15_000.0, 15_000.0);
        cpEngine.setInitialCapitalUsd(10_000.0);
        cpEngine.restoreAccountBalances(15_000.0, 15_000.0);

        for (long ts = cEndMs - 95_000L; ts <= cEndMs - 30_000L; ts += 1_000L) {
            ncEngine.onCoinbaseUsdTrade(ts, 90_009.5, 0.5, true);
            ncEngine.onBinanceUsdtTrade(ts, 90_009.5, 0.5, true);
            ncEngine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_009.5, ts - 50L);
            cpEngine.onCoinbaseUsdTrade(ts, 90_009.5, 0.5, true);
            cpEngine.onBinanceUsdtTrade(ts, 90_009.5, 0.5, true);
            cpEngine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_009.5, ts - 50L);
            stEngine.onCoinbaseUsdTrade(ts, 90_009.5, 0.5, true);
            stEngine.onBinanceUsdtTrade(ts, 90_009.5, 0.5, true);
            stEngine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_009.5, ts - 50L);
        }
        long tEval = cEndMs - 30_000L;
        ncEngine.onPolyBoltCryptoTwap60s(tEval, "btcusd", "chainlink", 90_009.5, 60, tEval - 1_200L);
        cpEngine.onPolyBoltCryptoTwap60s(tEval, "btcusd", "chainlink", 90_009.5, 60, tEval - 1_200L);
        stEngine.onPolyBoltCryptoTwap60s(tEval, "btcusd", "chainlink", 90_009.5, 60, tEval - 1_200L);

        setBook(ncBook, tEval, 7900, 8100, 1900, 2100);
        ncEngine.onOrderBookUpdated(tEval);
        setBook(cpBook, tEval, 7900, 8100, 1900, 2100);
        cpEngine.onOrderBookUpdated(tEval);

        double ncSharesAt15k = ncEngine.getOpenOrders().getFirst().originalShares();
        double cpSharesAt15k = cpEngine.getOpenOrders().getFirst().originalShares();
        // compoundProfits=true scales 1.50x with $15k vs $10k initial equity; compoundProfits=false stays capped at $10k!
        assertThat(cpSharesAt15k).isCloseTo(ncSharesAt15k * 1.5, within(1.5));

        // In drawdown ($5,000 < $10,000 initial), compoundProfits=false safely scales down to actual $5,000 equity!
        ncEngine.restoreAccountBalances(5_000.0, 5_000.0);
        ncEngine.cancelAllOrders();
        double ncSharesAt5k = ncEngine.getOpenOrders().getFirst().originalShares();
        assertThat(ncSharesAt5k).isCloseTo(ncSharesAt15k * 0.5, within(1.5));

        // Inject elevated dynamic market volatility (sigma1sUsd = $28.0 >> static 0.65 bps = $5.85):
        // dynamic model shrinks probability toward 0.50, while static model ignores latestSig1sUsd!
        nonComp.onSpotVolatility(tEval + 300L, "btcusd", 28.0, 90.0, 20.0);
        staticVol.onSpotVolatility(tEval + 300L, "btcusd", 28.0, 90.0, 20.0);
        ncEngine.onPolyBoltCryptoPrice(tEval + 310L, "btcusd", "chainlink", 90_009.5, tEval + 260L);
        stEngine.onPolyBoltCryptoPrice(tEval + 310L, "btcusd", "chainlink", 90_009.5, tEval + 260L);
        assertThat(staticVol.getLastModelProbabilityUp()).isGreaterThan(nonComp.getLastModelProbabilityUp() + 0.08);
    }

    @Test
    void shouldPreserveFifoQueuePositionAcrossRollingLadderStepsAndBatchCancelOnShield() {
        AlmachMakerStrategy base = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        StrategyParameterService svc = new StrategyParameterService(
                new StrategyRegistry(Map.of(base.getName(), base)));
        AlmachMakerStrategy ladderStrat = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy", Map.of("ladderLevels", 2, "ladderStepCents", 1)).strategy();

        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        long cEndMs = (cStartSec + 900L) * 1_000L;

        PolymarketOrderBook book = new PolymarketOrderBook();
        EngineFixture fx = createFixture(book, ladderStrat, 10_000.0);
        CoreTradingEngine engine = fx.engine();
        SimulatedClobExecutionEngine sim = fx.sim();

        engine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        for (long ts = cEndMs - 95_000L; ts <= cEndMs - 30_000L; ts += 1_000L) {
            engine.onCoinbaseUsdTrade(ts, 90_007.75, 0.5, true);
            engine.onBinanceUsdtTrade(ts, 90_007.75, 0.5, true);
            engine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_007.75, ts - 50L);
        }
        long t0 = cEndMs - 30_000L;
        engine.onPolyBoltCryptoTwap60s(t0, "btcusd", "chainlink", 90_007.75, 60, t0 - 1_200L);

        // Initial thin depth (10 sh @ $0.79, 10 sh @ $0.78, ask @ $0.81 -> strictBelowAsk = $0.80)
        book.updateObservedLatency(t0, t0);
        book.tryAcceptServerTimestamp(true, t0);
        book.clearSideForSnapshot(true);
        book.setSnapshotLevel(true, true, 7900, 10.0);
        book.setSnapshotLevel(true, true, 7800, 10.0);
        book.setSnapshotLevel(true, false, 8100, 100.0);
        book.finishBookSnapshot(true, t0);
        book.tryAcceptServerTimestamp(false, t0);
        book.clearSideForSnapshot(false);
        book.setSnapshotLevel(false, true, 1900, 100.0);
        book.setSnapshotLevel(false, false, 2300, 100.0);
        book.finishBookSnapshot(false, t0);
        engine.onOrderBookUpdated(t0);

        // Ladder places 2 orders: primary @ $0.79 (~65%) and pre-quoted backup @ $0.78 (~35%)
        assertThat(engine.getOpenOrders()).hasSize(2);
        var initial79 = engine.getOpenOrders().stream()
                .filter(o -> Math.abs(o.limitPrice() - 0.79) < 1e-6)
                .findFirst().orElseThrow();
        var initial78 = engine.getOpenOrders().stream()
                .filter(o -> Math.abs(o.limitPrice() - 0.78) < 1e-6)
                .findFirst().orElseThrow();
        String cid79 = initial79.clientOrderId();
        assertThat(initial79.originalShares()).isGreaterThan(initial78.originalShares());

        // Deplete the 10 peer shares ahead of us at $0.79 -> queueAhead on cid79 becomes 0.0!
        // Then 600 late peer shares join behind us at $0.79 and $0.80:
        sim.onLastTrade(true, false, 7900, 10.0, t0 + 20L, t0 + 20L);
        book.applyTickDelta(true, true, 7900, 600.0, t0 + 30L);
        book.applyTickDelta(true, true, 8000, 600.0, t0 + 30L);

        // Step 1 (t1 = t0 + 200ms): CEX steps up -> desiredMc moves $0.79 -> $0.80!
        // $0.78 must be cancelled, $0.80 added, and cid79 MUST remain untouched (not re-submitted behind 600 sh)!
        long t1 = t0 + 200L;
        engine.onCoinbaseUsdTrade(t1, 90_010.5, 0.5, true);
        engine.onPolyBoltCryptoPrice(t1, "btcusd", "chainlink", 90_010.5, t1 - 50L);
        engine.onPolyBoltCryptoTwap60s(t1, "btcusd", "chainlink", 90_008.2, 60, t1 - 1_200L);
        engine.onOrderBookUpdated(t1);

        assertThat(engine.getOpenOrders())
                .extracting(o -> o.clientOrderId())
                .contains(cid79)
                .doesNotContain(initial78.clientOrderId());
        assertThat(engine.getOpenOrders().stream().anyMatch(o -> Math.abs(o.limitPrice() - 0.80) < 1e-6)).isTrue();

        // Step 2 (t2 = t0 + 450ms): CEX pulls back to 90_007.10 -> desiredMc returns $0.80 -> $0.79!
        // $0.80 must be cancelled, $0.78 re-staged, and cid79 STILL untouched at the very front of the 600-sh queue!
        long t2 = t0 + 450L;
        engine.onCoinbaseUsdTrade(t2, 90_007.10, 0.5, true);
        engine.onPolyBoltCryptoPrice(t2, "btcusd", "chainlink", 90_007.10, t2 - 50L);
        engine.onPolyBoltCryptoTwap60s(t2, "btcusd", "chainlink", 90_007.10, 60, t2 - 1_200L);
        engine.onOrderBookUpdated(t2);

        assertThat(engine.getOpenOrders()).hasSize(2);
        assertThat(engine.getOpenOrders()).extracting(o -> o.clientOrderId()).contains(cid79);
        assertThat(engine.getOpenOrders().stream().noneMatch(o -> Math.abs(o.limitPrice() - 0.80) < 1e-6)).isTrue();

        // Physical proof of preserved queueAhead == 0: a tiny 20-sh SELL at $0.79 fills our cid79 immediately
        // despite 600 peer shares sitting at $0.79!
        sim.onLastTrade(true, false, 7900, 20.0, t2 + 20L, t2 + 20L);
        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(20.0, within(1e-6));

        // Step 3: 50ms adverse CEX Cancel Shield shock (-$25) cancels ALL active UP ladder slots at once,
        // while preserving the profitable opposite-side DOWN Profit-Merge quote ($0.79 + $0.18 = $0.97 <= $0.990)!
        long tCrash = t2 + 60L;
        engine.onCoinbaseUsdTrade(tCrash, 89_980.0, 2.0, false);
        engine.onPolyBoltCryptoPrice(tCrash, "btcusd", "chainlink", 89_980.0, tCrash - 10L);
        assertThat(engine.getOpenOrders()).noneMatch(o -> o.side() == TradeDirection.UP);
        assertThat(engine.getOpenOrders()).anyMatch(o -> o.side() == TradeDirection.DOWN);
    }

    @Test
    void shouldPreStageLockInOrderBefore60sOnlyWhenPreQuoteLeadMsAndMinZAreSatisfied() {
        AlmachMakerStrategy base = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        StrategyParameterService svc = new StrategyParameterService(
                new StrategyRegistry(Map.of(base.getName(), base)));
        AlmachMakerStrategy defaultPreQuoteStrat = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        AlmachMakerStrategy disabledPreQuoteStrat = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy", Map.of("preQuoteLeadMs", 0L)).strategy();

        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        long cEndMs = (cStartSec + 900L) * 1_000L;
        long t66 = cEndMs - 66_000L; // tau = 66s (inside default 60s + 8s pre-quote window, outside 60s TWAP window!)

        PolymarketOrderBook disBook = new PolymarketOrderBook();
        CoreTradingEngine disEngine = createFixture(disBook, disabledPreQuoteStrat, 10_000.0).engine();
        PolymarketOrderBook pqBook = new PolymarketOrderBook();
        CoreTradingEngine pqEngine = createFixture(pqBook, defaultPreQuoteStrat, 10_000.0).engine();

        disEngine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        disEngine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);
        pqEngine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        pqEngine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        // 1. Weak lead (+$15 at tau=66s -> z_Pre60 ≈ 0.31 < 1.35): defaultPreQuoteStrat stays flat
        for (long ts = t66 - 30_000L; ts <= t66; ts += 1_000L) {
            disEngine.onCoinbaseUsdTrade(ts, 90_015.0, 0.5, true);
            disEngine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_015.0, ts - 50L);
            pqEngine.onCoinbaseUsdTrade(ts, 90_015.0, 0.5, true);
            pqEngine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_015.0, ts - 50L);
        }
        setBook(disBook, t66, 7800, 8100, 1900, 2200);
        disEngine.onOrderBookUpdated(t66);
        setBook(pqBook, t66, 7800, 8100, 1900, 2200);
        pqEngine.onOrderBookUpdated(t66);
        assertThat(disEngine.getOpenOrders()).isEmpty();
        assertThat(pqEngine.getOpenOrders()).isEmpty();

        // 2. Strong calm lead (+$68 at tau=64s -> z_Pre60 ≈ 1.45 >= 1.35): defaultPreQuoteStrat (8s lead) pre-stages @ >= $0.72,
        //    while disabledPreQuoteStrat (preQuoteLeadMs=0) remains strictly flat until tau <= 60s!
        for (long ts = t66 + 400L; ts <= cEndMs - 64_000L; ts += 400L) {
            double px = 90_015.0 + 53.0 * ((ts - t66) / 2_000.0);
            disEngine.onCoinbaseUsdTrade(ts, px, 0.5, true);
            disEngine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", px, ts - 50L);
            pqEngine.onCoinbaseUsdTrade(ts, px, 0.5, true);
            pqEngine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", px, ts - 50L);
        }
        long t64 = cEndMs - 64_000L;
        setBook(disBook, t64, 7800, 8100, 1900, 2200);
        disEngine.onOrderBookUpdated(t64);
        setBook(pqBook, t64, 7800, 8100, 1900, 2200);
        pqEngine.onOrderBookUpdated(t64);

        assertThat(disEngine.getOpenOrders()).isEmpty();
        assertThat(pqEngine.getOpenOrders()).hasSize(1);
        assertThat(pqEngine.getOpenOrders().getFirst().limitPrice()).isBetween(0.72, 0.80);
    }

    @Test
    void shouldSupport3LevelAnd2CentStepLaddersFallbackOnSmallClipsAndAvoidConstrainedBalanceChurn() {
        AlmachMakerStrategy base = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        StrategyParameterService svc = new StrategyParameterService(
                new StrategyRegistry(Map.of(base.getName(), base)));

        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        long cEndMs = (cStartSec + 900L) * 1_000L;
        long t0 = cEndMs - 30_000L;

        // 1. 3-level x 1c ladder (100 sh -> exact 50 / 30 / 20 split @ $0.79 / $0.78 / $0.77)
        AlmachMakerStrategy ladder3x1 = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy",
                Map.of("ladderLevels", 3, "ladderStepCents", 1, "maxUnpairedSharesPerSide", 100)).strategy();
        PolymarketOrderBook book3 = new PolymarketOrderBook();
        CoreTradingEngine eng3 = createFixture(book3, ladder3x1, 10_000.0).engine();
        warmLockInStateAtT30(eng3, book3, cStartSec, cStartMs, cEndMs, t0, 7900);

        assertThat(eng3.getOpenOrders()).hasSize(3);
        assertThat(eng3.getOpenOrders())
                .anySatisfy(o -> {
                    assertThat(o.limitPrice()).isCloseTo(0.79, within(1e-6));
                    assertThat(o.originalShares()).isCloseTo(50.0, within(1e-6));
                })
                .anySatisfy(o -> {
                    assertThat(o.limitPrice()).isCloseTo(0.78, within(1e-6));
                    assertThat(o.originalShares()).isCloseTo(30.0, within(1e-6));
                })
                .anySatisfy(o -> {
                    assertThat(o.limitPrice()).isCloseTo(0.77, within(1e-6));
                    assertThat(o.originalShares()).isCloseTo(20.0, within(1e-6));
                });

        // 2. Small-clip fallback on 3-level ladder: 20 sh (20*0.20=4 < 5) -> 2 levels (13 + 7); 12 sh (12*0.35=4 < 5) -> 1 level (12)
        AlmachMakerStrategy fallback20 = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy",
                Map.of("ladderLevels", 3, "ladderStepCents", 1, "maxUnpairedSharesPerSide", 20)).strategy();
        PolymarketOrderBook bookFb20 = new PolymarketOrderBook();
        CoreTradingEngine engFb20 = createFixture(bookFb20, fallback20, 10_000.0).engine();
        warmLockInStateAtT30(engFb20, bookFb20, cStartSec, cStartMs, cEndMs, t0, 7900);
        assertThat(engFb20.getOpenOrders()).hasSize(2);
        assertThat(engFb20.getOpenOrders().stream().mapToDouble(o -> o.originalShares()).sum())
                .isCloseTo(20.0, within(1e-6));

        AlmachMakerStrategy fallback12 = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy",
                Map.of("ladderLevels", 3, "ladderStepCents", 1, "maxUnpairedSharesPerSide", 12)).strategy();
        PolymarketOrderBook bookFb12 = new PolymarketOrderBook();
        CoreTradingEngine engFb12 = createFixture(bookFb12, fallback12, 10_000.0).engine();
        warmLockInStateAtT30(engFb12, bookFb12, cStartSec, cStartMs, cEndMs, t0, 7900);
        assertThat(engFb12.getOpenOrders()).hasSize(1);
        assertThat(engFb12.getOpenOrders().getFirst().originalShares()).isCloseTo(12.0, within(1e-6));

        // 3. 2-level x 2c ladder (100 sh -> exact 70 / 30 split @ $0.79 / $0.77)
        AlmachMakerStrategy ladder2x2 = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy",
                Map.of("ladderLevels", 2, "ladderStepCents", 2, "maxUnpairedSharesPerSide", 100)).strategy();
        PolymarketOrderBook book2x2 = new PolymarketOrderBook();
        CoreTradingEngine eng2x2 = createFixture(book2x2, ladder2x2, 10_000.0).engine();
        warmLockInStateAtT30(eng2x2, book2x2, cStartSec, cStartMs, cEndMs, t0, 7900);

        assertThat(eng2x2.getOpenOrders()).hasSize(2);
        assertThat(eng2x2.getOpenOrders())
                .anySatisfy(o -> {
                    assertThat(o.limitPrice()).isCloseTo(0.79, within(1e-6));
                    assertThat(o.originalShares()).isCloseTo(70.0, within(1e-6));
                })
                .anySatisfy(o -> {
                    assertThat(o.limitPrice()).isCloseTo(0.77, within(1e-6));
                    assertThat(o.originalShares()).isCloseTo(30.0, within(1e-6));
                });

        // 4. Constrained-balance ladder & pairing reconciliation during the real 5s mergeSettlementDelayMs window:
        //    998 paired shares merged at t0 - 1s lock $998.00 in pendingSettlementUsd, leaving $11.98 free cash while
        //    equityUsd stays $1,000.00 (outShares = [65, 35], affordable = 15 sh @ $0.78 -> 65 >= 15 * 4 = 60!)
        AlmachMakerStrategy constrainedStrat = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy",
                Map.of(
                        "ladderLevels", 2,
                        "ladderStepCents", 1,
                        "clipEquityFraction", 0.24,
                        "maxUnpairedEquityFraction", 0.85,
                        "maxUnpairedSharesPerSide", 100)).strategy();
        PolymarketOrderBook cBook = new PolymarketOrderBook();
        EngineFixture cFx = createFixture(cBook, constrainedStrat, 1_000.0);
        CoreTradingEngine cEng = cFx.engine();
        SimulatedClobExecutionEngine cSim = cFx.sim();

        cEng.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        cEng.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);
        for (long ts = cEndMs - 95_000L; ts <= t0 - 2_000L; ts += 1_000L) {
            cEng.onCoinbaseUsdTrade(ts, 90_007.75, 0.5, true);
            cEng.onBinanceUsdtTrade(ts, 90_007.75, 0.5, true);
            cEng.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_007.75, ts - 50L);
        }
        long tMerge = t0 - 1_500L;
        setBook(cBook, tMerge, 4900, 5100, 5000, 5200);
        cEng.setCurrentClockMs(tMerge);
        cEng.submitOrder(new OrderCommand(
                "seed-m-up", "pm-btc-15m", UP_TOKEN, constrainedStrat.getTimeframe(),
                "BUY", BigDecimal.valueOf(0.49), BigDecimal.valueOf(998), OrderType.GTC_POST_ONLY));
        cEng.submitOrder(new OrderCommand(
                "seed-m-dn", "pm-btc-15m", DOWN_TOKEN, constrainedStrat.getTimeframe(),
                "BUY", BigDecimal.valueOf(0.50), BigDecimal.valueOf(998), OrderType.GTC_POST_ONLY));
        cSim.onLastTrade(true, false, 4900, 1_100.0, tMerge + 10L, tMerge + 10L);
        cSim.onLastTrade(false, false, 5000, 1_100.0, tMerge + 20L, tMerge + 20L);
        cEng.requestMergePairedPositions();
        assertThat(cEng.getPendingSettlementUsd()).isCloseTo(998.0, within(1e-6));
        assertThat(cEng.getAccountBalanceUsd()).isCloseTo(11.98, within(1e-6));

        cEng.onCoinbaseUsdTrade(t0, 90_007.75, 0.5, true);
        cEng.onBinanceUsdtTrade(t0, 90_007.75, 0.5, true);
        cEng.onPolyBoltCryptoPrice(t0, "btcusd", "chainlink", 90_007.75, t0 - 50L);
        cEng.onPolyBoltCryptoTwap60s(t0, "btcusd", "chainlink", 90_007.75, 60, t0 - 1_200L);
        cBook.updateObservedLatency(t0, t0);
        cBook.tryAcceptServerTimestamp(true, t0);
        cBook.clearSideForSnapshot(true);
        cBook.setSnapshotLevel(true, true, 7800, 10.0);
        cBook.setSnapshotLevel(true, true, 7700, 10.0);
        cBook.setSnapshotLevel(true, false, 8100, 100.0);
        cBook.finishBookSnapshot(true, t0);
        cBook.tryAcceptServerTimestamp(false, t0);
        cBook.clearSideForSnapshot(false);
        cBook.setSnapshotLevel(false, true, 1900, 100.0);
        cBook.setSnapshotLevel(false, false, 2300, 100.0);
        cBook.finishBookSnapshot(false, t0);
        cEng.onOrderBookUpdated(t0);

        assertThat(cEng.getOpenOrders()).hasSize(1);
        var cappedUnpaired = cEng.getOpenOrders().getFirst();
        assertThat(cappedUnpaired.limitPrice()).isCloseTo(0.78, within(1e-6));
        assertThat(cappedUnpaired.originalShares()).isCloseTo(15.0, within(1e-6));
        String cidUnpaired = cappedUnpaired.clientOrderId();

        // Repeated ticks beyond 100ms LOCK_IN_REQUOTE_COOLDOWN_MS must NOT churn cidUnpaired
        cBook.applyTickDelta(true, true, 7800, 120.0, t0 + 150L);
        cEng.onOrderBookUpdated(t0 + 150L);
        cBook.applyTickDelta(true, true, 7800, 130.0, t0 + 300L);
        cEng.onOrderBookUpdated(t0 + 300L);
        assertThat(cEng.getOpenOrders()).hasSize(1);
        assertThat(cEng.getOpenOrders().getFirst().clientOrderId()).isEqualTo(cidUnpaired);

        // Fill the 15 UP shares @ $0.78, fund $1.00 free cash (5 sh @ $0.20 = $1.00 >= $1.00 min notional vs desired 15 sh),
        // and trigger adverse spot drop with DOWN bestBid = $0.20 so DOWN Profit-Merge @ $0.20 is active:
        cSim.onLastTrade(true, false, 7800, 150.0, t0 + 320L, t0 + 320L);
        assertThat(cEng.getOpenShares(TradeDirection.UP)).isCloseTo(15.0, within(1e-6));
        cEng.restoreAccountBalances(1.00, 1.00 + 15.0 * 0.78);

        long tPair = t0 + 400L;
        cBook.applyTickDelta(false, true, 2000, 100.0, tPair);
        cEng.onCoinbaseUsdTrade(tPair, 89_980.0, 2.0, false);
        cEng.onPolyBoltCryptoPrice(tPair, "btcusd", "chainlink", 89_980.0, tPair - 10L);
        cEng.onOrderBookUpdated(tPair);

        assertThat(cEng.getOpenOrders()).hasSize(1);
        var cappedPairing = cEng.getOpenOrders().getFirst();
        assertThat(cappedPairing.side()).isEqualTo(TradeDirection.DOWN);
        assertThat(cappedPairing.limitPrice()).isCloseTo(0.20, within(1e-6));
        assertThat(cappedPairing.originalShares()).isCloseTo(5.0, within(1e-6));
        String cidPairing = cappedPairing.clientOrderId();

        // a) Pairing sizeMismatch guard: repeated ticks > 100ms apart with $0.00 free cash must NOT churn cidPairing (5 < 15)
        cBook.applyTickDelta(false, true, 2000, 110.0, tPair + 150L);
        cEng.onOrderBookUpdated(tPair + 150L);
        assertThat(cEng.getOpenOrders()).hasSize(1);
        assertThat(cEng.getOpenOrders().getFirst().clientOrderId()).isEqualTo(cidPairing);

        // b) Pairing canStepUp guard: stepping DOWN bestBid to $0.21 ($0.78 + $0.21 = $0.990 <= maxPairCostSum)
        //    when $1.00 total cannot afford 5 sh @ $0.21 ($1.05) must retain the valid 5 sh @ $0.20 order!
        cBook.applyTickDelta(false, true, 2100, 50.0, tPair + 300L);
        cEng.onOrderBookUpdated(tPair + 300L);
        assertThat(cEng.getOpenOrders()).hasSize(1);
        assertThat(cEng.getOpenOrders().getFirst().clientOrderId()).isEqualTo(cidPairing);
    }

    @Test
    void shouldExecuteTakerPairingProfitAndEscapeMergesAndSurvive3000MsSpeedBumpRejection() {
        AlmachMakerStrategy base = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        StrategyParameterService svc = new StrategyParameterService(
                new StrategyRegistry(Map.of(base.getName(), base)));
        AlmachMakerStrategy takerPairStrat = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy",
                Map.of(
                        "enableTakerPairing", true,
                        "maxTakerPairCostSum", 0.992,
                        "maxTakerEscapeCostSum", 1.060,
                        "takerEscapeMaxZ", 0.05,
                        "minTakerEscapeEdge", 0.025)).strategy();

        long cStartSec = 1_795_199_400L; // post-switch 0.05 parabolic fee rate
        long cStartMs = cStartSec * 1_000L;
        long cEndMs = (cStartSec + 900L) * 1_000L;

        PolymarketOrderBook book = new PolymarketOrderBook();
        SpotTwapIndicator twap = new SpotTwapIndicator();
        FastSpotMicroIndicator fastMicro = new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults());
        SpotVolatilityIndicator spotVol = new SpotVolatilityIndicator(SpotVolatilityIndicatorConfig.defaults(), fastMicro);
        CoreTradingEngine engine = new CoreTradingEngine(
                book, List.of(twap, fastMicro, spotVol), takerPairStrat, "BTCUSDT", 10_000.0);
        // Full pessimistic 3000ms taker RTT (7ms net out + 2986ms CLOB + 7ms net in) + 40ms maker/cancel RTT (7+26+7)
        SimulatedClobExecutionEngine sim3000 = new SimulatedClobExecutionEngine(book, 2_986L, 26L, 0L);
        java.util.PriorityQueue<ScheduledAction> pq = new java.util.PriorityQueue<>(
                java.util.Comparator.comparingLong(ScheduledAction::ts).thenComparingLong(ScheduledAction::seq));
        long[] seqGen = {0L};
        sim3000.bind((ts, act) -> pq.add(new ScheduledAction(ts, ++seqGen[0], act)), engine::onExecutionReport);
        engine.setExecutionGateway(sim3000);

        engine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);
        long t0 = cEndMs - 30_000L;
        for (long ts = cEndMs - 95_000L; ts <= t0; ts += 1_000L) {
            engine.onCoinbaseUsdTrade(ts, 90_010.0, 0.5, true);
            engine.onBinanceUsdtTrade(ts, 90_010.0, 0.5, true);
            engine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_010.0, ts - 50L);
        }
        engine.onPolyBoltCryptoTwap60s(t0, "btcusd", "chainlink", 90_010.0, 60, t0 - 1_200L);
        setBook(book, t0, 7700, 7900, 2100, 2300);
        engine.onOrderBookUpdated(t0);
        drainScheduled(pq, engine, t0 + 50L);

        var openUpOrd = engine.getOpenOrders().stream()
                .filter(o -> o.side() == TradeDirection.UP)
                .findFirst().orElseThrow();
        int fillTick = (int) Math.round(openUpOrd.limitPrice() * 10_000.0);
        double peerQueue = book.getRestingDepthAtTick(true, true, fillTick);
        sim3000.onLastTrade(true, false, fillTick, peerQueue + 50.0, t0 + 100L, t0 + 100L);
        drainScheduled(pq, engine, t0 + 200L);
        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(50.0, within(1e-6));

        // 1. BTC drops to 89_990 -> zHeld < 0.05, DOWN jumps to $0.23/$0.24 (stranding passive $0.21 Profit-Merge bid by >= 2c!).
        //    Strategy cancels stranded $0.21 passive bid (40ms) and dispatches Escape FAK @ $0.24 ($0.78+$0.24+$0.00912=$1.029 <= 1.060).
        //    Maker pulls $0.24 ask mid-flight at +1500ms (< 2976ms) -> FAK rejects cleanly with $0 fee and restores passive bid!
        long tRev1 = t0 + 500L;
        engine.onCoinbaseUsdTrade(tRev1, 89_990.0, 1.0, false);
        engine.onPolyBoltCryptoPrice(tRev1, "btcusd", "chainlink", 89_990.0, tRev1 - 20L);
        engine.onPolyBoltCryptoTwap60s(tRev1, "btcusd", "chainlink", 89_999.0, 60, tRev1 - 500L);
        setBook(book, tRev1, 7400, 7600, 2300, 2400);
        engine.onOrderBookUpdated(tRev1);
        drainScheduled(pq, engine, tRev1 + 100L); // drains serialized maker place/cancel RTT (40ms + 40ms) so Escape FAK is now in flight!

        var inFlightFak1 = engine.getOpenOrders().stream()
                .filter(o -> o.orderType() == OrderType.FAK && o.side() == TradeDirection.DOWN)
                .findFirst().orElseThrow();
        assertThat(inFlightFak1.originalShares()).isCloseTo(50.0, within(1e-6));

        // Repeated book tick at +600ms while FAK is in the 3000ms speed bump must NOT submit a duplicate FAK!
        book.applyTickDelta(false, false, 2400, 95.0, tRev1 + 600L);
        engine.onOrderBookUpdated(tRev1 + 600L);
        assertThat(engine.getOpenOrders().stream().filter(o -> o.orderType() == OrderType.FAK).count()).isEqualTo(1L);

        // At +1500ms (inside 2976ms speed bump), makers pull $0.24 DOWN ask up to $0.35 -> FAK rejects at +3000ms,
        // and passive DOWN rescue quote is immediately restored on the REJECTED callback!
        book.applyTickDelta(false, false, 2400, 0.0, tRev1 + 1_500L);
        book.applyTickDelta(false, false, 3500, 100.0, tRev1 + 1_500L);
        drainScheduled(pq, engine, tRev1 + 3_200L);
        assertThat(engine.getOpenShares(TradeDirection.DOWN)).isCloseTo(0.0, within(1e-6));
        assertThat(engine.getOpenOrders())
                .anyMatch(o -> o.side() == TradeDirection.DOWN && o.orderType() == OrderType.GTC_POST_ONLY);

        // 2. Now DOWN ask drops to $0.19 ($0.78 + $0.19 + $0.007695 = $0.977695 <= 0.992 Taker Profit-Merge!):
        //    Stale $0.21 passive bid (> $0.19 ask) cancels in 40ms, and on CANCELLED strategy immediately dispatches
        //    50-sh Taker Profit-Merge FAK, surviving 3000ms and auto-merging all 50 shares!
        long tProf = tRev1 + 3_600L;
        drainScheduled(pq, engine, tProf - 1L);
        setBook(book, tProf, 7900, 8100, 1700, 1900);
        engine.onOrderBookUpdated(tProf);
        drainScheduled(pq, engine, tProf + 60L);
        assertThat(engine.getOpenOrders())
                .anyMatch(o -> o.side() == TradeDirection.DOWN && o.orderType() == OrderType.FAK
                        && Math.abs(o.originalShares() - 50.0) < 1e-6);

        drainScheduled(pq, engine, tProf + 3_200L); // 3000ms speed bump completes -> 50-sh FAK fills & auto-merges!
        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(0.0, within(1e-6));
        assertThat(engine.getOpenShares(TradeDirection.DOWN)).isCloseTo(0.0, within(1e-6));
        assertThat(engine.getCompletedTradesHistory()).isNotEmpty();
    }

    @Test
    void shouldExecuteStructuralBankedTwapTakerLockInOnlyInsideWindowAndRespectRiskCaps() {
        AlmachMakerStrategy base = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        StrategyParameterService svc = new StrategyParameterService(
                new StrategyRegistry(Map.of(base.getName(), base)));
        AlmachMakerStrategy takerLockStrat = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy",
                Map.of(
                        "clipEquityFraction", 0.024,
                        "maxUnpairedEquityFraction", 0.085,
                        "maxClipShares", 500,
                        "maxUnpairedSharesPerSide", 1_000,
                        "enableTakerLockIn", true,
                        "maxTakerLockInTauMs", 32_000L,
                        "minTakerBankedSigma", 1.15,
                        "minTakerLockInEdge", 0.038,
                        "minTakerLockInZ", 1.25)).strategy();

        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        long cEndMs = (cStartSec + 900L) * 1_000L;

        PolymarketOrderBook book = new PolymarketOrderBook();
        SpotTwapIndicator twap = new SpotTwapIndicator();
        FastSpotMicroIndicator fastMicro = new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults());
        SpotVolatilityIndicator spotVol = new SpotVolatilityIndicator(SpotVolatilityIndicatorConfig.defaults(), fastMicro);
        CoreTradingEngine engine = new CoreTradingEngine(
                book, List.of(twap, fastMicro, spotVol), takerLockStrat, "BTCUSDT", 10_000.0);
        SimulatedClobExecutionEngine sim3000 = new SimulatedClobExecutionEngine(book, 2_986L, 25L, 0L);
        java.util.PriorityQueue<ScheduledAction> pq = new java.util.PriorityQueue<>(
                java.util.Comparator.comparingLong(ScheduledAction::ts).thenComparingLong(ScheduledAction::seq));
        long[] seqGen = {0L};
        sim3000.bind((ts, act) -> pq.add(new ScheduledAction(ts, ++seqGen[0], act)), engine::onExecutionReport);
        engine.setExecutionGateway(sim3000);

        engine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

        // 1. At tau = 48s (> maxTakerLockInTauMs = 32s): even with strong +$30 BTC lead, NO Taker FAK is allowed!
        long t48 = cEndMs - 48_000L;
        for (long ts = cEndMs - 95_000L; ts <= t48; ts += 1_000L) {
            engine.onCoinbaseUsdTrade(ts, 90_030.0, 0.5, true);
            engine.onBinanceUsdtTrade(ts, 90_030.0, 0.5, true);
            engine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_030.0, ts - 50L);
        }
        engine.onPolyBoltCryptoTwap60s(t48, "btcusd", "chainlink", 90_030.0, 60, t48 - 1_200L);
        setBook(book, t48, 8200, 8400, 1600, 1800);
        engine.onOrderBookUpdated(t48);
        drainScheduled(pq, engine, t48 + 50L);
        assertThat(engine.getOpenOrders()).noneMatch(o -> o.orderType() == OrderType.FAK);

        // 2. Advance to tau = 22s (<= 32s): passive maker bid is STILL unfilled (openUp == 0), bankedSigma >> 1.15,
        //    and UP ask @ $0.84 offers > 10c net edge over P* ≈ 0.96 -> structural Banked-TWAP FAK fires once!
        long t22 = cEndMs - 22_000L;
        for (long ts = t48 + 1_000L; ts <= t22; ts += 1_000L) {
            engine.onCoinbaseUsdTrade(ts, 90_030.0, 0.5, true);
            engine.onBinanceUsdtTrade(ts, 90_030.0, 0.5, true);
            engine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_030.0, ts - 50L);
        }
        engine.onPolyBoltCryptoTwap60s(t22, "btcusd", "chainlink", 90_030.0, 60, t22 - 1_200L);
        setBook(book, t22, 8200, 8400, 1600, 1800);
        engine.onOrderBookUpdated(t22);

        var fakOrders = engine.getOpenOrders().stream().filter(o -> o.orderType() == OrderType.FAK).toList();
        assertThat(fakOrders).hasSize(1);
        String restingMakerIdAtSubmit = engine.getOpenOrders().stream()
                .filter(o -> o.orderType() == OrderType.GTC_POST_ONLY && o.side() == TradeDirection.UP)
                .findFirst().orElseThrow()
                .clientOrderId();
        // Combined passive + in-flight taker exposure must stay strictly <= lockMaxRiskUsd ($850 on $10,000)
        double totalCommittedNotional = engine.getOpenOrders().stream()
                .mapToDouble(o -> o.originalShares() * o.limitPrice())
                .sum();
        assertThat(totalCommittedNotional).isLessThanOrEqualTo(850.0 + 1e-6);

        // Intermediate spot + book tick at +500ms while FAK is still inside the 3000ms speed bump must NOT cancel
        // the resting passive maker bid (preserving its FIFO queueAhead) or submit a second FAK!
        long tMidFlight = t22 + 500L;
        engine.onCoinbaseUsdTrade(tMidFlight, 90_030.5, 0.5, true);
        engine.onPolyBoltCryptoPrice(tMidFlight, "btcusd", "chainlink", 90_030.5, tMidFlight - 30L);
        book.applyTickDelta(true, false, 8400, 95.0, tMidFlight);
        engine.onOrderBookUpdated(tMidFlight);
        drainScheduled(pq, engine, tMidFlight + 60L);
        assertThat(engine.getOpenOrders())
                .anyMatch(o -> restingMakerIdAtSubmit.equals(o.clientOrderId())
                        && o.orderType() == OrderType.GTC_POST_ONLY);
        assertThat(engine.getOpenOrders().stream().filter(o -> o.orderType() == OrderType.FAK).count()).isEqualTo(1L);

        // Drain 3000ms speed bump -> FAK fills, and subsequent ticks at tau = 18s do NOT fire a second Taker clip!
        drainScheduled(pq, engine, t22 + 3_100L);
        assertThat(engine.getOpenShares(TradeDirection.UP)).isGreaterThanOrEqualTo(5.0);

        long t18 = cEndMs - 18_000L;
        engine.onCoinbaseUsdTrade(t18, 90_030.0, 0.5, true);
        engine.onPolyBoltCryptoPrice(t18, "btcusd", "chainlink", 90_030.0, t18 - 50L);
        setBook(book, t18, 8200, 8400, 1600, 1800);
        engine.onOrderBookUpdated(t18);
        assertThat(engine.getOpenOrders()).noneMatch(o -> o.orderType() == OrderType.FAK);
    }

    @Test
    void shouldValidateIter19ParametersUnsubscribeWhenDisabledAndApplyFlowToxicitySignals() {
        AlmachMakerStrategy defaultStrat = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        StrategyParameterService svc = new StrategyParameterService(
                new StrategyRegistry(Map.of(defaultStrat.getName(), defaultStrat)));

        // 1. Default zero-overhead subscription check: SpotFlowToxicityIndicator stays completely unsubscribed when all weights == 0.0
        assertThat(defaultStrat.usesIndicatorListener(SpotFlowToxicityListener.class)).isFalse();
        SpotFlowToxicityIndicator unsubscribedInd =
                new SpotFlowToxicityIndicator(SpotFlowToxicityIndicatorConfig.defaults());
        PolymarketOrderBook defBook = new PolymarketOrderBook();
        CoreTradingEngine defEngine = new CoreTradingEngine(
                defBook,
                List.of(
                        new SpotTwapIndicator(),
                        new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults()),
                        unsubscribedInd),
                defaultStrat,
                "BTCUSDT",
                10_000.0);
        assertThat(unsubscribedInd.hasListeners()).isFalse();

        // Fail-fast parameter bounds validation
        assertThatThrownBy(() -> svc.instantiateStrategy("AlmachMakerStrategy", Map.of("crossVenueLeadBeta", -0.1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> svc.instantiateStrategy("AlmachMakerStrategy", Map.of("ofi5sLogitWeight", 2.5)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> svc.instantiateStrategy("AlmachMakerStrategy", Map.of("toxicSurgeShieldFactor", -1.0)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> svc.instantiateStrategy("AlmachMakerStrategy", Map.of("queueCollapseCancelRatio", 1.0)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> svc.instantiateStrategy("AlmachMakerStrategy", Map.of("queueCollapseMode", 4)))
                .isInstanceOf(IllegalArgumentException.class);

        // 2. 19.A + 19.B: Subscribes when enabled, adjusts model probability on Binance cross-venue lead + 5s OFI,
        //    and tightens 50ms Cancel Shield during an adverse VPIN surge!
        AlmachMakerStrategy toxStrat = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy",
                Map.of(
                        "crossVenueLeadBeta", 0.45,
                        "ofi5sLogitWeight", 0.24,
                        "toxicSurgeShieldFactor", 0.80)).strategy();
        assertThat(toxStrat.usesIndicatorListener(SpotFlowToxicityListener.class)).isTrue();

        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        long cEndMs = (cStartSec + 900L) * 1_000L;
        long t0 = cEndMs - 30_000L; // tau = 30s -> baseSpotShieldUsd = $10.0 * (60/30) = $20.0!

        PolymarketOrderBook baseBook = new PolymarketOrderBook();
        CoreTradingEngine baseEngine = createFixture(baseBook, defaultStrat, 10_000.0).engine();
        PolymarketOrderBook toxBook = new PolymarketOrderBook();
        CoreTradingEngine toxEngine = createFixture(toxBook, toxStrat, 10_000.0).engine();

        // Seed deep Lock-In lead (+$18.0 -> P*_UP ~ 0.97, resting bid capped at $0.80 by ask=$0.81 -> 17c edge cushion!)
        baseEngine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        baseEngine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);
        toxEngine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        toxEngine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);
        for (long ts = cEndMs - 95_000L; ts <= t0; ts += 1_000L) {
            baseEngine.onCoinbaseUsdTrade(ts, 90_018.0, 0.2, true);
            baseEngine.onBinanceUsdtTrade(ts, 90_018.0, 0.2, true);
            baseEngine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_018.0, ts - 50L);
            toxEngine.onCoinbaseUsdTrade(ts, 90_018.0, 0.2, true);
            toxEngine.onBinanceUsdtTrade(ts, 90_018.0, 0.2, true);
            toxEngine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_018.0, ts - 50L);
        }
        baseEngine.onPolyBoltCryptoTwap60s(t0, "btcusd", "chainlink", 90_018.0, 60, t0 - 1_200L);
        toxEngine.onPolyBoltCryptoTwap60s(t0, "btcusd", "chainlink", 90_018.0, 60, t0 - 1_200L);
        setBook(baseBook, t0, 7900, 8100, 1900, 2100);
        baseEngine.onOrderBookUpdated(t0);
        setBook(toxBook, t0, 7900, 8100, 1900, 2100);
        toxEngine.onOrderBookUpdated(t0);
        assertThat(baseEngine.getOpenOrders()).hasSize(1);
        assertThat(toxEngine.getOpenOrders()).hasSize(1);

        // Trigger a violent one-sided Binance sell cascade ($540k in 250ms @ -$18 below Coinbase) + a -$6.00 Coinbase drop:
        // Fair prob remains > 0.90 (far above $0.80 + 0.003 keepEdgeMargin) and -$6.00 < $20.0 baseSpotShieldUsd,
        // so defaultStrat keeps its UP bid resting, whereas toxStrat tightens upSpotShieldUsd < $5.00 and cancels immediately!
        for (int i = 1; i <= 6; i++) {
            long ts = t0 + i * 40L;
            baseEngine.onBinanceUsdtTrade(ts, 90_000.0, 1.0, false);
            toxEngine.onBinanceUsdtTrade(ts, 90_000.0, 1.0, false);
        }
        long tDrop = t0 + 280L;
        baseEngine.onCoinbaseUsdTrade(tDrop, 90_012.0, 0.5, false);
        toxEngine.onCoinbaseUsdTrade(tDrop, 90_012.0, 0.5, false);

        // Structural calibrated probability stays un-inflated on the opposite side while UP resting bid is pulled immediately:
        assertThat(toxStrat.getLastModelProbabilityUp()).isCloseTo(defaultStrat.getLastModelProbabilityUp(), within(1e-9));
        assertThat(baseEngine.getOpenOrders()).hasSize(1);
        assertThat(toxEngine.getOpenOrders()).isEmpty();
        assertThat(toxEngine.getOpenOrders()).noneMatch(o -> o.side() == TradeDirection.DOWN);
    }

    @Test
    void shouldCausallyDisambiguateMakerCancelEvacuationFromTradeDrivenQueueAdvancement() {
        AlmachMakerStrategy base = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        StrategyParameterService svc = new StrategyParameterService(
                new StrategyRegistry(Map.of(base.getName(), base)));

        AlmachMakerStrategy cancelOnlyStrat = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy",
                Map.of(
                        "queueCollapseCancelRatio", 0.70,
                        "queueCollapseMode", AlmachMakerStrategy.QUEUE_COLLAPSE_MODE_MAKER_CANCEL_ONLY)).strategy();
        AlmachMakerStrategy tradeOnlyStrat = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy",
                Map.of(
                        "queueCollapseCancelRatio", 0.70,
                        "queueCollapseMode", AlmachMakerStrategy.QUEUE_COLLAPSE_MODE_TRADE_ONLY)).strategy();

        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        long cEndMs = (cStartSec + 900L) * 1_000L;
        long t0 = cEndMs - 30_000L;

        PolymarketOrderBook cancelOnlyBook = new PolymarketOrderBook();
        EngineFixture cancelOnlyFx = createFixture(cancelOnlyBook, cancelOnlyStrat, 10_000.0);
        CoreTradingEngine cancelOnlyEng = cancelOnlyFx.engine();

        PolymarketOrderBook tradeOnlyBook = new PolymarketOrderBook();
        EngineFixture tradeOnlyFx = createFixture(tradeOnlyBook, tradeOnlyStrat, 10_000.0);
        CoreTradingEngine tradeOnlyEng = tradeOnlyFx.engine();

        // Warm CEX + TWAP first, then seed 300 peer shares at $0.79 (tick 7900, ask = $0.80 -> strictBelowAsk = $0.79)
        // BEFORE placing our passive UP bid so our resting bid sits at 7900 behind queueAhead = 300.0 shares!
        cancelOnlyEng.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        cancelOnlyEng.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);
        tradeOnlyEng.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        tradeOnlyEng.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);
        for (long ts = cEndMs - 95_000L; ts <= t0; ts += 1_000L) {
            cancelOnlyEng.onCoinbaseUsdTrade(ts, 90_010.0, 0.5, true);
            cancelOnlyEng.onBinanceUsdtTrade(ts, 90_010.0, 0.5, true);
            cancelOnlyEng.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_010.0, ts - 50L);
            tradeOnlyEng.onCoinbaseUsdTrade(ts, 90_010.0, 0.5, true);
            tradeOnlyEng.onBinanceUsdtTrade(ts, 90_010.0, 0.5, true);
            tradeOnlyEng.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_010.0, ts - 50L);
        }
        cancelOnlyEng.onPolyBoltCryptoTwap60s(t0, "btcusd", "chainlink", 90_010.0, 60, t0 - 1_200L);
        tradeOnlyEng.onPolyBoltCryptoTwap60s(t0, "btcusd", "chainlink", 90_010.0, 60, t0 - 1_200L);

        for (PolymarketOrderBook b : List.of(cancelOnlyBook, tradeOnlyBook)) {
            b.updateObservedLatency(t0, t0);
            b.tryAcceptServerTimestamp(true, t0);
            b.clearSideForSnapshot(true);
            b.setSnapshotLevel(true, true, 7900, 300.0);
            b.setSnapshotLevel(true, false, 8000, 100.0);
            b.finishBookSnapshot(true, t0);
            b.tryAcceptServerTimestamp(false, t0);
            b.clearSideForSnapshot(false);
            b.setSnapshotLevel(false, true, 2000, 100.0);
            b.setSnapshotLevel(false, false, 2100, 300.0);
            b.finishBookSnapshot(false, t0);
        }
        cancelOnlyEng.onOrderBookUpdated(t0);
        tradeOnlyEng.onOrderBookUpdated(t0);
        assertThat(cancelOnlyEng.getOpenOrders()).hasSize(1);
        assertThat(tradeOnlyEng.getOpenOrders()).hasSize(1);
        int placedTick = (int) Math.round(cancelOnlyEng.getOpenOrders().getFirst().limitPrice() * 10_000.0);
        assertThat(placedTick).isEqualTo(7900);
        String cancelOnlyFirstCid = cancelOnlyEng.getOpenOrders().getFirst().clientOrderId();

        // Set adverse CEX 1s OFI (signedOfi1s <= -0.35) without moving Direct-USD price enough to trip CEX Cancel Shield:
        cancelOnlyEng.onBinanceUsdtTrade(t0 + 20L, 90_010.0, 4.0, false);
        tradeOnlyEng.onBinanceUsdtTrade(t0 + 20L, 90_010.0, 4.0, false);

        // CASE 1: Out-of-order price_change drops 300 sh -> 80 sh (-73.3%) at tCollapse = t0 + 50ms,
        //         followed 20ms LATER (t0 + 70ms) by a CLOB last_trade_price leaving 20 sh ahead of us (stays unfilled)!
        long tCollapse1 = t0 + 50L;
        cancelOnlyBook.tryAcceptServerTimestamp(true, tCollapse1);
        cancelOnlyBook.applyTickDelta(true, true, 7900, 80.0, tCollapse1);
        cancelOnlyBook.tryAcceptServerTimestamp(false, tCollapse1);
        cancelOnlyBook.applyTickDelta(false, false, 2100, 80.0, tCollapse1);
        cancelOnlyEng.onOrderBookUpdated(tCollapse1);

        tradeOnlyBook.tryAcceptServerTimestamp(true, tCollapse1);
        tradeOnlyBook.applyTickDelta(true, true, 7900, 80.0, tCollapse1);
        tradeOnlyBook.tryAcceptServerTimestamp(false, tCollapse1);
        tradeOnlyBook.applyTickDelta(false, false, 2100, 80.0, tCollapse1);
        tradeOnlyEng.onOrderBookUpdated(tCollapse1);

        // At +0ms neither mode cancels prematurely before the 30ms causal disambiguation window:
        assertThat(cancelOnlyEng.getOpenOrders()).hasSize(1);
        assertThat(tradeOnlyEng.getOpenOrders()).hasSize(1);

        // At +20ms (t0 + 70ms), last_trade_price arrives (60 shares sold into peer bids ahead of us; queueAhead > 0 -> stays unfilled!):
        cancelOnlyFx.sim().onLastTrade(true, false, 7900, 60.0, t0 + 70L, t0 + 70L);
        tradeOnlyFx.sim().onLastTrade(true, false, 7900, 60.0, t0 + 70L, t0 + 70L);

        // At +35ms (t0 + 85ms) CEX tick wakes queue-collapse check:
        // - MAKER_CANCEL_ONLY sees correlated trade -> preserves our front-of-FIFO order untouched!
        // - TRADE_ONLY sees correlated trade + adverse OFI -> cancels immediately!
        cancelOnlyEng.onBinanceUsdtTrade(t0 + 85L, 90_010.0, 0.2, false);
        tradeOnlyEng.onBinanceUsdtTrade(t0 + 85L, 90_010.0, 0.2, false);
        assertThat(cancelOnlyEng.getOpenOrders())
                .extracting(o -> o.clientOrderId())
                .containsExactly(cancelOnlyFirstCid);
        assertThat(tradeOnlyEng.getOpenOrders()).isEmpty();

        // CASE 2: Re-seed 300 peer shares on BOTH books after shield cooldown expires (t2 = t0 + 600ms),
        //         then drop 300 sh -> 30 sh (-90%) with ZERO CLOB trade (pure competing maker cancel evacuation!):
        long t2 = t0 + 600L;
        cancelOnlyBook.tryAcceptServerTimestamp(true, t2);
        cancelOnlyBook.applyTickDelta(true, true, 7900, 300.0, t2);
        cancelOnlyBook.tryAcceptServerTimestamp(false, t2);
        cancelOnlyBook.applyTickDelta(false, false, 2100, 300.0, t2);
        cancelOnlyEng.onOrderBookUpdated(t2);

        tradeOnlyBook.tryAcceptServerTimestamp(true, t2);
        tradeOnlyBook.applyTickDelta(true, true, 7900, 300.0, t2);
        tradeOnlyBook.tryAcceptServerTimestamp(false, t2);
        tradeOnlyBook.applyTickDelta(false, false, 2100, 300.0, t2);
        tradeOnlyEng.onOrderBookUpdated(t2);
        assertThat(cancelOnlyEng.getOpenOrders()).hasSize(1);
        assertThat(tradeOnlyEng.getOpenOrders()).hasSize(1);
        String tradeOnlySecondCid = tradeOnlyEng.getOpenOrders().getFirst().clientOrderId();

        long tEvac = t2 + 100L;
        cancelOnlyBook.tryAcceptServerTimestamp(true, tEvac);
        cancelOnlyBook.applyTickDelta(true, true, 7900, 30.0, tEvac);
        cancelOnlyBook.tryAcceptServerTimestamp(false, tEvac);
        cancelOnlyBook.applyTickDelta(false, false, 2100, 30.0, tEvac);
        cancelOnlyEng.onOrderBookUpdated(tEvac);

        tradeOnlyBook.tryAcceptServerTimestamp(true, tEvac);
        tradeOnlyBook.applyTickDelta(true, true, 7900, 30.0, tEvac);
        tradeOnlyBook.tryAcceptServerTimestamp(false, tEvac);
        tradeOnlyBook.applyTickDelta(false, false, 2100, 30.0, tEvac);
        tradeOnlyEng.onOrderBookUpdated(tEvac);

        // 50ms later (tEvac + 50ms) with ZERO last_trade_price under adverse OFI (<= -0.35):
        // - MAKER_CANCEL_ONLY confirms pure maker evacuation -> cancels immediately!
        // - TRADE_ONLY ignores pure cancel flicker -> keeps resting order intact!
        cancelOnlyEng.onBinanceUsdtTrade(tEvac + 50L, 90_010.0, 1.5, false);
        tradeOnlyEng.onBinanceUsdtTrade(tEvac + 50L, 90_010.0, 1.5, false);
        assertThat(cancelOnlyEng.getOpenOrders()).isEmpty();
        assertThat(tradeOnlyEng.getOpenOrders())
                .extracting(o -> o.clientOrderId())
                .containsExactly(tradeOnlySecondCid);

        // Also verify QUEUE_COLLAPSE_MODE_ANY (1) cancels immediately on the initial depth collapse under adverse OFI:
        AlmachMakerStrategy anyModeStrat = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy",
                Map.of(
                        "queueCollapseCancelRatio", 0.70,
                        "queueCollapseMode", AlmachMakerStrategy.QUEUE_COLLAPSE_MODE_ANY)).strategy();
        PolymarketOrderBook anyBook = new PolymarketOrderBook();
        CoreTradingEngine anyEng = createFixture(anyBook, anyModeStrat, 10_000.0).engine();
        anyEng.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        anyEng.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);
        for (long ts = cEndMs - 95_000L; ts <= t0; ts += 1_000L) {
            anyEng.onCoinbaseUsdTrade(ts, 90_010.0, 0.5, true);
            anyEng.onBinanceUsdtTrade(ts, 90_010.0, 0.5, true);
            anyEng.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_010.0, ts - 50L);
        }
        anyEng.onPolyBoltCryptoTwap60s(t0, "btcusd", "chainlink", 90_010.0, 60, t0 - 1_200L);
        anyBook.updateObservedLatency(t0, t0);
        anyBook.tryAcceptServerTimestamp(true, t0);
        anyBook.clearSideForSnapshot(true);
        anyBook.setSnapshotLevel(true, true, 7900, 300.0);
        anyBook.setSnapshotLevel(true, false, 8000, 100.0);
        anyBook.finishBookSnapshot(true, t0);
        anyBook.tryAcceptServerTimestamp(false, t0);
        anyBook.clearSideForSnapshot(false);
        anyBook.setSnapshotLevel(false, true, 2000, 100.0);
        anyBook.setSnapshotLevel(false, false, 2100, 300.0);
        anyBook.finishBookSnapshot(false, t0);
        anyEng.onOrderBookUpdated(t0);
        assertThat(anyEng.getOpenOrders()).hasSize(1);
        anyEng.onBinanceUsdtTrade(t0 + 20L, 90_010.0, 4.0, false);
        anyBook.tryAcceptServerTimestamp(true, t0 + 50L);
        anyBook.applyTickDelta(true, true, 7900, 50.0, t0 + 50L);
        anyBook.tryAcceptServerTimestamp(false, t0 + 50L);
        anyBook.applyTickDelta(false, false, 2100, 50.0, t0 + 50L);
        anyEng.onOrderBookUpdated(t0 + 50L);
        assertThat(anyEng.getOpenOrders()).isEmpty();
    }

    @Test
    void shouldScaleHighConvictionClipsUpTo3000SharesWhileCappingMarginalLockInAndGating97CentTick() {
        AlmachMakerStrategy base = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        StrategyParameterService svc = new StrategyParameterService(
                new StrategyRegistry(Map.of(base.getName(), base)));

        AlmachMakerStrategy convStrat = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy",
                Map.of(
                        "clipEquityFraction", 0.024,
                        "maxUnpairedEquityFraction", 0.165,
                        "maxClipShares", 2_000,
                        "maxUnpairedSharesPerSide", 2_500,
                        "convictionSizingPower", 1.65,
                        "maxFreshEntryPrice", 0.97)).strategy();

        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        long cEndMs = (cStartSec + 900L) * 1_000L;
        long t0 = cEndMs - 30_000L;

        // 1. Marginal Lock-In (z_TWAP in [0.75, 1.35], bankedSigma < 0.90):
        //    clip stays conservative (~$240 / $0.76 = 315 sh, identical to power=1.0) and $0.97 is NOT unlocked!
        PolymarketOrderBook margBook = new PolymarketOrderBook();
        CoreTradingEngine margEng = createFixture(margBook, convStrat, 10_000.0).engine();
        margEng.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        margEng.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);
        for (long ts = cEndMs - 95_000L; ts <= t0; ts += 1_000L) {
            margEng.onCoinbaseUsdTrade(ts, 90_008.0, 0.5, true);
            margEng.onBinanceUsdtTrade(ts, 90_008.0, 0.5, true);
            margEng.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_008.0, ts - 50L);
        }
        margEng.onPolyBoltCryptoTwap60s(t0, "btcusd", "chainlink", 90_008.0, 60, t0 - 1_200L);
        setBook(margBook, t0, 7600, 7900, 2100, 2400);
        margEng.onOrderBookUpdated(t0);
        assertThat(margEng.getOpenOrders()).hasSize(1);
        double margShares = margEng.getOpenOrders().getFirst().originalShares();
        assertThat(margShares).isBetween(290.0, 330.0);

        // 2a. Ultra-deep slam-dunk Lock-In (z_TWAP >= 2.60 & bankedSigma >= 1.50, ask = $0.98):
        //     unlocks $0.97 tick AND scales single clip past the old 1,000-share limit (> 1,100 shares)!
        AlmachMakerStrategy ultraStrat = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy",
                Map.of(
                        "clipEquityFraction", 0.024,
                        "maxUnpairedEquityFraction", 0.165,
                        "maxClipShares", 2_000,
                        "maxUnpairedSharesPerSide", 2_500,
                        "convictionSizingPower", 1.65,
                        "maxFreshEntryPrice", 0.97,
                        "minLockInEdge", 0.015)).strategy();

        // When z_TWAP >= 2.60 on a $0.97/$0.98 book at tau = 40s (smooth +$1.50/s ramp from t-70s -> bankedSigma ≈ 0.69 < 1.50),
        // resolveFinalLockInCapMc MUST still clamp the quote at $0.96 (not $0.97)!
        PolymarketOrderBook unbankedBook = new PolymarketOrderBook();
        CoreTradingEngine unbankedEng = createFixture(
                unbankedBook, new AlmachMakerStrategy(ultraStrat.getConfig()), 10_000.0).engine();
        long t40 = cEndMs - 40_000L;
        unbankedEng.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        unbankedEng.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);
        double twapSum = 0.0;
        for (long ts = cEndMs - 100_000L; ts <= t40; ts += 1_000L) {
            double secFrom70 = (ts - (cEndMs - 70_000L)) / 1_000.0;
            double px = secFrom70 <= 0.0 ? 90_000.0 : (90_000.0 + 1.5 * secFrom70);
            if (ts > t40 - 60_000L) {
                twapSum += px;
            }
            unbankedEng.onCoinbaseUsdTrade(ts, px, 0.5, true);
            unbankedEng.onBinanceUsdtTrade(ts, px, 0.5, true);
            unbankedEng.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", px, ts - 50L);
        }
        unbankedEng.onPolyBoltCryptoTwap60s(t40, "btcusd", "chainlink", twapSum / 60.0, 60, t40 - 500L);
        setBook(unbankedBook, t40, 9700, 9800, 200, 300);
        unbankedEng.onOrderBookUpdated(t40);
        assertThat(unbankedEng.getOpenOrders()).hasSize(1);
        assertThat(unbankedEng.getOpenOrders().getFirst().limitPrice()).isCloseTo(0.96, within(1e-6));

        // 2b. Once bankedSigma >= 1.50 at tau = 15s, $0.97 tick unlocks cleanly!
        PolymarketOrderBook ultraBook = new PolymarketOrderBook();
        CoreTradingEngine ultraEng = createFixture(ultraBook, ultraStrat, 10_000.0).engine();
        long t15 = cEndMs - 15_000L;
        ultraEng.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        ultraEng.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);
        for (long ts = cEndMs - 95_000L; ts <= t15; ts += 1_000L) {
            ultraEng.onCoinbaseUsdTrade(ts, 90_045.0, 0.5, true);
            ultraEng.onBinanceUsdtTrade(ts, 90_045.0, 0.5, true);
            ultraEng.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_045.0, ts - 50L);
        }
        ultraEng.onPolyBoltCryptoTwap60s(t15, "btcusd", "chainlink", 90_045.0, 60, t15 - 1_200L);
        setBook(ultraBook, t15, 9600, 9800, 200, 400);
        ultraEng.onOrderBookUpdated(t15);

        assertThat(ultraEng.getOpenOrders()).hasSize(1);
        assertThat(ultraEng.getOpenOrders().getFirst().limitPrice()).isCloseTo(0.97, within(1e-6));
        assertThat(ultraEng.getOpenOrders().getFirst().originalShares()).isGreaterThan(1_100.0);
    }

    @Test
    void shouldEnforceLockInFlipModesDualModelConfirmAndPreQuoteClipScale() {
        AlmachMakerStrategy base = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        StrategyParameterService svc = new StrategyParameterService(
                new StrategyRegistry(Map.of(base.getName(), base)));

        long cStartSec = 1_795_199_400L;
        long cStartMs = cStartSec * 1_000L;
        long cEndMs = (cStartSec + 900L) * 1_000L;

        // 1a. Paired control isolating dual-model confirmation on Lock-In reversals (computeFreshOrAddBidMc):
        //     With calcTwapWeight = 0.0, stale PolyBolt TWAP + Coinbase sit at $90,020 (z_PB = lastZTwap >= 1.15, pUp > 0.85),
        //     while Binance Spot drops to $89,850 (dragging SpotTwapIndicator z_Calc < 1.15):
        //     requireCalcTwapConfirm = false submits the 80-share rescue bid, whereas requireCalcTwapConfirm = true rejects it!
        AlmachMakerStrategy unconfFlipStrat = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy",
                Map.of(
                        "lockInFlipMode", AlmachMakerStrategy.FLIP_MODE_RESCUE_CLOSE_ONLY,
                        "lockInFlipMinZ", 1.15,
                        "calcTwapWeight", 0.0,
                        "requireCalcTwapConfirm", false)).strategy();
        AlmachMakerStrategy confFlipStrat = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy",
                Map.of(
                        "lockInFlipMode", AlmachMakerStrategy.FLIP_MODE_RESCUE_CLOSE_ONLY,
                        "lockInFlipMinZ", 1.15,
                        "calcTwapWeight", 0.0,
                        "requireCalcTwapConfirm", true)).strategy();
        for (AlmachMakerStrategy strat : List.of(unconfFlipStrat, confFlipStrat)) {
            PolymarketOrderBook book = new PolymarketOrderBook();
            EngineFixture fx = createFixture(book, strat, 10_000.0);
            CoreTradingEngine eng = fx.engine();
            SimulatedClobExecutionEngine sim = fx.sim();
            eng.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
            eng.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

            long tSeed = cStartMs + 300_000L;
            eng.setCurrentClockMs(tSeed);
            setBook(book, tSeed, 1300, 1500, 8500, 8700);
            eng.submitOrder(new OrderCommand(
                    "seed-down-80", "pm-btc-15m", DOWN_TOKEN, strat.getTimeframe(),
                    "BUY", BigDecimal.valueOf(0.85), BigDecimal.valueOf(80), OrderType.GTC_POST_ONLY));
            sim.onLastTrade(false, false, 8500, 200.0, tSeed + 10L, tSeed + 10L);
            assertThat(eng.getOpenShares(TradeDirection.DOWN)).isCloseTo(80.0, within(1e-6));

            for (long ts = cEndMs - 95_000L; ts <= cEndMs - 31_000L; ts += 1_000L) {
                eng.onCoinbaseUsdTrade(ts, 90_020.0, 0.5, true);
                eng.onBinanceUsdtTrade(ts, 90_020.0, 0.5, true);
                eng.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_020.0, ts - 50L);
            }
            long t30 = cEndMs - 30_000L;
            eng.onPolyBoltCryptoTwap60s(t30 - 500L, "btcusd", "chainlink", 90_020.0, 60, cEndMs - 32_000L);
            eng.onCoinbaseUsdTrade(t30, 90_020.0, 0.5, true);
            eng.onBinanceUsdtTrade(t30, 89_850.0, 6.0, false);
            setBook(book, t30 + 50L, 8000, 8300, 1700, 2000);
            eng.onOrderBookUpdated(t30 + 50L);
            if (strat == unconfFlipStrat) {
                assertThat(eng.getOpenOrders())
                        .filteredOn(o -> o.side() == TradeDirection.UP)
                        .singleElement()
                        .satisfies(o -> assertThat(o.originalShares()).isCloseTo(80.0, within(1e-6)));
            } else {
                assertThat(eng.getOpenOrders()).noneMatch(o -> o.side() == TradeDirection.UP);
            }
        }

        // 1b. Held banked cushion guard (heldBankedSigma >= 0.35 blocks RESCUE_CLOSE_ONLY while RESCUE_AND_FLIP proceeds):
        AlmachMakerStrategy rescueStaticVol = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy",
                Map.of(
                        "lockInFlipMode", AlmachMakerStrategy.FLIP_MODE_RESCUE_CLOSE_ONLY,
                        "lockInFlipMinZ", 0.90,
                        "useDynamicVolatility", false)).strategy();
        AlmachMakerStrategy flipStaticVol = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy",
                Map.of(
                        "lockInFlipMode", AlmachMakerStrategy.FLIP_MODE_RESCUE_AND_FLIP,
                        "lockInFlipMinZ", 0.90,
                        "useDynamicVolatility", false)).strategy();
        for (AlmachMakerStrategy strat : List.of(rescueStaticVol, flipStaticVol)) {
            PolymarketOrderBook book = new PolymarketOrderBook();
            EngineFixture fx = createFixture(book, strat, 10_000.0);
            CoreTradingEngine eng = fx.engine();
            SimulatedClobExecutionEngine sim = fx.sim();
            eng.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
            eng.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

            long tSeed = cStartMs + 300_000L;
            eng.setCurrentClockMs(tSeed);
            setBook(book, tSeed, 1300, 1500, 8500, 8700);
            eng.submitOrder(new OrderCommand(
                    "seed-down-80", "pm-btc-15m", DOWN_TOKEN, strat.getTimeframe(),
                    "BUY", BigDecimal.valueOf(0.85), BigDecimal.valueOf(80), OrderType.GTC_POST_ONLY));
            sim.onLastTrade(false, false, 8500, 200.0, tSeed + 10L, tSeed + 10L);

            // DOWN banks strong -$25 cushion across [t-60s .. t-15s] (-lastBankedSigma >> 0.35), then late jump at t-14s..t-12s:
            for (long ts = cEndMs - 95_000L; ts <= cEndMs - 15_000L; ts += 1_000L) {
                eng.onCoinbaseUsdTrade(ts, 89_975.0, 0.5, false);
                eng.onBinanceUsdtTrade(ts, 89_975.0, 0.5, false);
                eng.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 89_975.0, ts - 50L);
            }
            long t12 = cEndMs - 12_000L;
            for (long ts = cEndMs - 14_000L; ts <= t12; ts += 1_000L) {
                eng.onCoinbaseUsdTrade(ts, 90_140.0, 0.8, true);
                eng.onBinanceUsdtTrade(ts, 90_140.0, 0.8, true);
                eng.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_140.0, ts - 50L);
            }
            eng.onPolyBoltCryptoTwap60s(t12, "btcusd", "chainlink", 89_983.25, 60, t12 - 200L);
            setBook(book, t12, 8200, 8500, 1500, 1800);
            eng.onOrderBookUpdated(t12);
            if (strat == rescueStaticVol) {
                assertThat(eng.getOpenOrders()).noneMatch(o -> o.side() == TradeDirection.UP);
            } else {
                assertThat(eng.getOpenOrders())
                        .filteredOn(o -> o.side() == TradeDirection.UP)
                        .singleElement()
                        .satisfies(o -> assertThat(o.originalShares()).isGreaterThan(80.0));
            }
        }

        // 1c. Confirmed reversal when heldBankedSigma < 0.35:
        //     HOLD (0) stays flat, RESCUE_CLOSE_ONLY (1) bids EXACTLY 80 shares, and RESCUE_AND_FLIP (2) adds netFlipSh (> 80)!
        AlmachMakerStrategy holdStrat = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy",
                Map.of("lockInFlipMode", AlmachMakerStrategy.FLIP_MODE_HOLD, "lockInFlipMinZ", 1.25)).strategy();
        AlmachMakerStrategy rescueOnlyStrat = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy",
                Map.of("lockInFlipMode", AlmachMakerStrategy.FLIP_MODE_RESCUE_CLOSE_ONLY, "lockInFlipMinZ", 1.25)).strategy();
        AlmachMakerStrategy fullFlipStrat = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy",
                Map.of("lockInFlipMode", AlmachMakerStrategy.FLIP_MODE_RESCUE_AND_FLIP, "lockInFlipMinZ", 1.25)).strategy();
        for (AlmachMakerStrategy strat : List.of(holdStrat, rescueOnlyStrat, fullFlipStrat)) {
            PolymarketOrderBook book = new PolymarketOrderBook();
            EngineFixture fx = createFixture(book, strat, 10_000.0);
            CoreTradingEngine eng = fx.engine();
            SimulatedClobExecutionEngine sim = fx.sim();
            eng.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
            eng.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);

            long tSeed = cStartMs + 300_000L;
            eng.setCurrentClockMs(tSeed);
            setBook(book, tSeed, 1300, 1500, 8500, 8700);
            eng.submitOrder(new OrderCommand(
                    "seed-down-80", "pm-btc-15m", DOWN_TOKEN, strat.getTimeframe(),
                    "BUY", BigDecimal.valueOf(0.85), BigDecimal.valueOf(80), OrderType.GTC_POST_ONLY));
            sim.onLastTrade(false, false, 8500, 200.0, tSeed + 10L, tSeed + 10L);

            long t12 = cEndMs - 12_000L;
            for (long ts = cEndMs - 95_000L; ts <= t12; ts += 1_000L) {
                double px = ts <= (cEndMs - 35_000L) ? 90_000.0 : 90_028.0;
                eng.onCoinbaseUsdTrade(ts, px, 0.8, true);
                eng.onBinanceUsdtTrade(ts, px, 0.8, true);
                eng.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", px, ts - 50L);
            }
            eng.onPolyBoltCryptoTwap60s(t12, "btcusd", "chainlink", 90_011.0, 60, t12 - 200L);
            setBook(book, t12, 8200, 8500, 1500, 1800);
            eng.onOrderBookUpdated(t12);
            if (strat == holdStrat) {
                assertThat(eng.getOpenOrders()).noneMatch(o -> o.side() == TradeDirection.UP);
            } else if (strat == rescueOnlyStrat) {
                assertThat(eng.getOpenOrders())
                        .filteredOn(o -> o.side() == TradeDirection.UP)
                        .singleElement()
                        .satisfies(o -> assertThat(o.originalShares()).isCloseTo(80.0, within(1e-6)));
            } else {
                assertThat(eng.getOpenOrders())
                        .filteredOn(o -> o.side() == TradeDirection.UP)
                        .singleElement()
                        .satisfies(o -> assertThat(o.originalShares()).isGreaterThan(80.0));
            }
        }

        // 2. preQuoteClipScale = 0.50 halves pre-60s clip at tau = 64s vs default 1.0, then restores full size at tau = 50s!
        AlmachMakerStrategy halfPreStrat = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy",
                Map.of("preQuoteClipScale", 0.50)).strategy();
        AlmachMakerStrategy fullPreStrat = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());

        long t64 = cEndMs - 64_000L;
        PolymarketOrderBook halfBook = new PolymarketOrderBook();
        CoreTradingEngine halfEng = createFixture(halfBook, halfPreStrat, 10_000.0).engine();
        PolymarketOrderBook fullBook = new PolymarketOrderBook();
        CoreTradingEngine fullEng = createFixture(fullBook, fullPreStrat, 10_000.0).engine();
        for (var pair : List.of(Map.entry(halfEng, halfBook), Map.entry(fullEng, fullBook))) {
            CoreTradingEngine e = pair.getKey();
            PolymarketOrderBook b = pair.getValue();
            e.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
            e.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);
            for (long ts = cEndMs - 100_000L; ts <= t64; ts += 1_000L) {
                e.onCoinbaseUsdTrade(ts, 90_070.0, 0.5, true);
                e.onBinanceUsdtTrade(ts, 90_070.0, 0.5, true);
                e.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_070.0, ts - 50L);
            }
            setBook(b, t64, 7400, 7700, 2300, 2600);
            e.onOrderBookUpdated(t64);
        }
        double halfPreSh = halfEng.getOpenOrders().getFirst().originalShares();
        double fullPreSh = fullEng.getOpenOrders().getFirst().originalShares();
        assertThat(halfPreSh).isBetween(fullPreSh * 0.48, fullPreSh * 0.52);

        // Advance both engines into Final Lock-In (tau = 50s <= 60s) on a fresh slot -> full Lock-In sizing restored!
        long t50 = cEndMs - 50_000L;
        for (var pair : List.of(Map.entry(halfEng, halfBook), Map.entry(fullEng, fullBook))) {
            CoreTradingEngine e = pair.getKey();
            PolymarketOrderBook b = pair.getValue();
            e.getOpenOrders().forEach(o -> e.cancelOrder(o.clientOrderId()));
            for (long ts = t64 + 1_000L; ts <= t50; ts += 1_000L) {
                e.onCoinbaseUsdTrade(ts, 90_070.0, 0.5, true);
                e.onBinanceUsdtTrade(ts, 90_070.0, 0.5, true);
                e.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_070.0, ts - 50L);
            }
            e.onPolyBoltCryptoTwap60s(t50, "btcusd", "chainlink", 90_070.0, 60, t50 - 200L);
            setBook(b, t50, 8200, 8500, 1500, 1800);
            e.onOrderBookUpdated(t50);
        }
        double halfLockSh = halfEng.getOpenOrders().getFirst().originalShares();
        double fullLockSh = fullEng.getOpenOrders().getFirst().originalShares();
        assertThat(halfLockSh).isCloseTo(fullLockSh, within(1e-6));
    }

    @Test
    void shouldRejectNegativeOffsetBoundaryTwapAndAcceptAuthoritativeOverride() {
        AlmachMakerStrategy strategy = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        createFixture(new PolymarketOrderBook(), strategy, 1_000.0);
        long candleStartMs = 1_796_473_800_000L;

        // Warm spot around 42073.08
        strategy.onFastSpotMicro(candleStartMs - 1_000L, "btcusd", 42_073.08, 0.0, 0.0);
        strategy.onPolymarketCryptoPrice(candleStartMs - 500L, "btcusd", "chainlink", 42_073.08, candleStartMs - 1_000L);

        // Late T-1s TWAP tick arrives 419ms AFTER candle boundary -> negative offset (-1000ms) must NOT lock target!
        strategy.onPolymarketCryptoTwap60s(
                candleStartMs + 419L, "btcusd", "chainlink", 42_073.08, 60, candleStartMs - 1_000L);
        assertThat(strategy.getLastModelProbabilityUp()).isNaN();

        // T+1s TWAP arrives with slightly wrong price 42072.00 -> locks (offset = +1000ms), spot at 42073.08 -> pUp > 0.5
        strategy.onPolymarketCryptoTwap60s(
                candleStartMs + 1_900L, "btcusd", "chainlink", 42_072.00, 60, candleStartMs + 1_000L);
        double probBeforeOverride = strategy.getLastModelProbabilityUp();
        assertThat(probBeforeOverride).isGreaterThan(0.5);

        // Authoritative Gamma override (offset = 0ms) at 42080.00 (> spot 42073.08) flips pUp < 0.5
        strategy.onPolymarketCryptoTwap60s(
                candleStartMs + 22_000L, "btcusd", "gamma-api", 42_080.00, 60, candleStartMs);
        assertThat(strategy.getLastModelProbabilityUp()).isLessThan(0.5);

        // Sticky Gamma target: subsequent non-Gamma T=0s tick must NOT overwrite Gamma's 42080.00
        strategy.onPolymarketCryptoTwap60s(
                candleStartMs + 23_000L, "btcusd", "chainlink", 42_060.00, 60, candleStartMs);
        assertThat(strategy.getLastModelProbabilityUp()).isLessThan(0.5);

        // "gamma-api" target without prior PolyBolt TWAP tick must NOT poison lastTwap60PriceUsd inside lock-in window
        strategy.reset();
        long candleEndMs = candleStartMs + 900_000L;
        long lockInEval = candleEndMs - 40_000L;
        strategy.onPolymarketCryptoTwap60s(
                candleStartMs + 20_000L, "btcusd", "gamma-api", 42_070.00, 60, candleStartMs);
        strategy.onPolymarketCryptoPrice(lockInEval - 500L, "btcusd", "chainlink", 42_075.00, lockInEval - 1_000L);
        strategy.onFastSpotMicro(lockInEval, "btcusd", 42_075.00, 0.0, 0.0);
        // Without a real PolyBolt TWAP tick, lock-in Layer 1a uses Chainlink spot (pUp > 0.5 only if target was set,
        // never using 42070.00 as lastTwap60PriceUsd; verify gamma override at 42080.00 still updates pUp < 0.5 cleanly)
        assertThat(strategy.getLastModelProbabilityUp()).isGreaterThan(0.5);
        strategy.onPolymarketCryptoTwap60s(
                lockInEval + 500L, "btcusd", "gamma-api", 42_080.00, 60, candleStartMs);
        assertThat(strategy.getLastModelProbabilityUp()).isLessThan(0.5);
    }

    private static void drainScheduled(
            java.util.PriorityQueue<ScheduledAction> pq,
            CoreTradingEngine engine,
            long upToMs) {
        while (!pq.isEmpty() && pq.peek().ts() <= upToMs) {
            ScheduledAction item = pq.poll();
            engine.setCurrentClockMs(item.ts());
            item.action().run();
        }
    }

    private static void warmLockInStateAtT30(
            CoreTradingEngine engine,
            PolymarketOrderBook book,
            long cStartSec,
            long cStartMs,
            long cEndMs,
            long t0,
            int topUpBidTick) {
        engine.beginCandleCycle(cStartSec, cStartSec + 900L, 90_000.0, UP_TOKEN, DOWN_TOKEN, true);
        engine.onPolyBoltCryptoTwap60s(cStartMs, "btcusd", "chainlink", 90_000.0, 60, cStartMs);
        for (long ts = cEndMs - 95_000L; ts <= t0; ts += 1_000L) {
            engine.onCoinbaseUsdTrade(ts, 90_007.75, 0.5, true);
            engine.onBinanceUsdtTrade(ts, 90_007.75, 0.5, true);
            engine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_007.75, ts - 50L);
        }
        engine.onPolyBoltCryptoTwap60s(t0, "btcusd", "chainlink", 90_007.75, 60, t0 - 1_200L);
        book.updateObservedLatency(t0, t0);
        book.tryAcceptServerTimestamp(true, t0);
        book.clearSideForSnapshot(true);
        if (topUpBidTick >= 7900) {
            book.setSnapshotLevel(true, true, 7900, 10.0);
        }
        book.setSnapshotLevel(true, true, 7800, 10.0);
        book.setSnapshotLevel(true, true, 7700, 10.0);
        book.setSnapshotLevel(true, false, 8100, 100.0);
        book.finishBookSnapshot(true, t0);
        book.tryAcceptServerTimestamp(false, t0);
        book.clearSideForSnapshot(false);
        book.setSnapshotLevel(false, true, 1900, 100.0);
        book.setSnapshotLevel(false, false, 2300, 100.0);
        book.finishBookSnapshot(false, t0);
        engine.onOrderBookUpdated(t0);
    }

    private static AlmachMakerStrategy strategyWithPre60Cap(int pre60MaxUnpairedShares) {
        AlmachMakerStrategy base = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        StrategyParameterService svc = new StrategyParameterService(
                new StrategyRegistry(Map.of(base.getName(), base)));
        return (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy", Map.of("pre60MaxUnpairedShares", pre60MaxUnpairedShares)).strategy();
    }

    private static EngineFixture createFixture(
            PolymarketOrderBook book,
            AlmachMakerStrategy strategy,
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
        engine.setMergeSettlementDelayMs(CoreTradingEngine.DEFAULT_MERGE_SETTLEMENT_DELAY_MS);
        engine.setExecutionGateway(sim);
        return new EngineFixture(engine, sim);
    }

    @Test
    void clobCongestionCircuitBreakerBlocksFreshAndAddQuotesCancelsUnpairedAndAllowsPairingUntilRecovered() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        AlmachMakerStrategy strategy = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        EngineFixture fx = createFixture(book, strategy, 10_000.0);
        CoreTradingEngine engine = fx.engine();

        // Candle [900_000 .. 1_800_000] (15m); lock-in starts at 1_740_000
        long candleStart = 900_000L;
        long t0 = 1_760_000L; // tau = 40s (inside final 60s Lock-In)
        engine.onPolyBoltCryptoTwap60s(candleStart, "btcusd", "chainlink", 90_000.0, 60, candleStart);
        for (long ts = t0 - 60_000L; ts <= t0; ts += 1_000L) {
            engine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_020.0, ts - 50L);
        }
        engine.onPolyBoltCryptoTwap60s(t0, "btcusd", "chainlink", 90_020.0, 60, t0 - 1_200L);
        setBook(book, t0, 7500, 7800, 2200, 2500);

        // 1. Healthy CLOB -> strategy places fresh Lock-In bid on UP
        engine.recordClobLatencySample(t0 - 1_000L, 120L, 20L, true);
        engine.onOrderBookUpdated(t0);
        assertThat(engine.getOpenOrders()).isNotEmpty();
        assertThat(engine.getOpenOrders()).anyMatch(o -> o.side() == TradeDirection.UP);

        // 2. Sudden CLOB congestion spike (1,200ms RTT >= 650ms trip threshold) -> immediately cancels resting unpaired bid!
        long tCong = t0 + 1_000L;
        engine.recordClobLatencySample(tCong, 1_200L, 50L, true);
        setBook(book, tCong, 7600, 7900, 2100, 2400);
        engine.onOrderBookUpdated(tCong);
        assertThat(engine.isClobCongestionTripped()).isTrue();
        assertThat(engine.getOpenOrders()).isEmpty();

        // 3. During cooldown (tCong + 5s), fresh entries remain blocked even when signal is strong
        long tMid = tCong + 5_000L;
        setBook(book, tMid, 7500, 7800, 2200, 2500);
        engine.onOrderBookUpdated(tMid);
        assertThat(engine.getOpenOrders()).isEmpty();

        // 4. After cooldown (15s) + 2 consecutive healthy samples (<= 300ms), breaker clears and fresh Lock-In resumes!
        long tRec1 = tCong + 15_500L;
        engine.recordClobLatencySample(tRec1, 130L, 15L, true);
        long tRec2 = tCong + 16_000L;
        engine.recordClobLatencySample(tRec2, 110L, 10L, true);
        setBook(book, tRec2, 7600, 7900, 2100, 2400);
        engine.onOrderBookUpdated(tRec2);
        assertThat(engine.isClobCongestionTripped()).isFalse();
        assertThat(engine.getOpenOrders()).isNotEmpty();
    }

    @Test
    void clobCongestionCircuitBreakerKeepsProfitMergePairingActiveForHeldInventory() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        AlmachMakerStrategy strategy = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        EngineFixture fx = createFixture(book, strategy, 10_000.0);
        CoreTradingEngine engine = fx.engine();

        long candleStart = 900_000L;
        long t0 = 1_760_000L; // tau = 40s
        engine.onPolyBoltCryptoTwap60s(candleStart, "btcusd", "chainlink", 90_000.0, 60, candleStart);
        for (long ts = t0 - 60_000L; ts <= t0; ts += 1_000L) {
            engine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_020.0, ts - 50L);
        }
        engine.onPolyBoltCryptoTwap60s(t0, "btcusd", "chainlink", 90_020.0, 60, t0 - 1_200L);
        setBook(book, t0, 7500, 7800, 2200, 2500);
        engine.onOrderBookUpdated(t0);

        // Fill the resting UP bid so we hold UP inventory at ~0.76
        fx.sim().onLastTrade(true, false, 7500, 500.0, t0 + 200L, t0 + 200L);
        assertThat(engine.getOpenShares(TradeDirection.UP)).isGreaterThanOrEqualTo(5.0);

        // Trip CLOB congestion breaker AND move spot back closer to target so DOWN fair value (~0.30)
        // makes DOWN Profit-Merge (vwapUp ~0.76 + 0.20 = 0.96 <= 0.99, edge ~0.10 >= 0.005) attractive!
        long tCong = t0 + 1_000L;
        engine.onPolyBoltCryptoPrice(tCong, "btcusd", "chainlink", 89_985.0, tCong - 50L);
        engine.onPolyBoltCryptoTwap60s(tCong, "btcusd", "chainlink", 90_001.5, 60, tCong - 1_200L);
        engine.recordClobLatencySample(tCong, 1_500L, 900L, true);
        setBook(book, tCong, 7700, 8000, 1900, 2200);
        engine.onOrderBookUpdated(tCong);

        // Must NOT place same-side UP add bid, MUST keep/place DOWN pairing bid!
        assertThat(engine.isClobCongestionTripped()).isTrue();
        assertThat(engine.getOpenOrders()).noneMatch(o -> o.side() == TradeDirection.UP);
        assertThat(engine.getOpenOrders()).anyMatch(o -> o.side() == TradeDirection.DOWN);
    }

    @Test
    void clobCongestionConfigParametersAreValidatedAndExposed() {
        AlmachMakerStrategy base = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        StrategyParameterService svc = new StrategyParameterService(
                new StrategyRegistry(Map.of(base.getName(), base)));

        var meta = svc.getStrategyMetadata("AlmachMakerStrategy");
        assertThat(meta.parameters()).anyMatch(p -> "clobCongestionTripRttMs".equals(p.name()));
        assertThat(meta.parameters()).anyMatch(p -> "clobCongestionTripWsLagMs".equals(p.name()));
        assertThat(meta.parameters()).anyMatch(p -> "clobCongestionRecoverRttMs".equals(p.name()));
        assertThat(meta.parameters()).anyMatch(p -> "clobCongestionCooldownMs".equals(p.name()));

        // Valid disabling via 0
        AlmachMakerStrategy disabled = (AlmachMakerStrategy) svc.instantiateStrategy(
                "AlmachMakerStrategy",
                Map.of("clobCongestionTripRttMs", 0L, "clobCongestionTripWsLagMs", 0L)).strategy();
        assertThat(disabled.getConfig().clobCongestionTripRttMs()).isZero();
        assertThat(disabled.getConfig().clobCongestionTripWsLagMs()).isZero();

        // Invalid recover >= trip fails fast
        assertThatThrownBy(() -> svc.instantiateStrategy(
                "AlmachMakerStrategy",
                Map.of("clobCongestionTripRttMs", 500L, "clobCongestionRecoverRttMs", 500L)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void shouldImmediatelyCancelAllRestingOrdersAndPauseQuotingWhenOrderBookDegrades() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        AlmachMakerStrategy strategy = new AlmachMakerStrategy(AlmachMakerStrategyConfig.defaults());
        EngineFixture fx = createFixture(book, strategy, 10_000.0);
        CoreTradingEngine engine = fx.engine();

        // Candle [900_000 .. 1_800_000] (15m); lock-in starts at 1_740_000
        long candleStart = 900_000L;
        long t0 = 1_760_000L; // tau = 40s
        engine.onPolyBoltCryptoTwap60s(candleStart, "btcusd", "chainlink", 90_000.0, 60, candleStart);
        for (long ts = t0 - 60_000L; ts <= t0; ts += 1_000L) {
            engine.onPolyBoltCryptoPrice(ts, "btcusd", "chainlink", 90_020.0, ts - 50L);
        }
        engine.onPolyBoltCryptoTwap60s(t0, "btcusd", "chainlink", 90_020.0, 60, t0 - 1_200L);
        setBook(book, t0, 7500, 7800, 2200, 2500);

        // 1. Healthy book -> strategy posts resting UP bid
        engine.onOrderBookUpdated(t0);
        assertThat(engine.getOpenOrders()).isNotEmpty();
        assertThat(engine.isOrderBookHealthy()).isTrue();

        // 2. Book degrades (frozen L2 depth + >$0.05 divergent exchange BBO hint) -> immediate cancel-all & pause
        long tDeg = t0 + 1_000L;
        book.applyBboHint(true, 1000, 1100, tDeg);
        book.applyBboHint(false, 8900, 9000, tDeg);
        engine.onOrderBookUpdated(tDeg);
        assertThat(engine.isOrderBookHealthy()).isFalse();
        assertThat(engine.getOpenOrders()).isEmpty();
        assertThat(engine.getDegradedOrderBookSkips()).isEqualTo(1L);

        // 3. Fresh full L2 snapshot restores healthy book -> quoting resumes cleanly
        long tRec = tDeg + 1_000L;
        setBook(book, tRec, 7500, 7800, 2200, 2500);
        engine.onOrderBookUpdated(tRec);
        assertThat(engine.isOrderBookHealthy()).isTrue();
        assertThat(engine.getOpenOrders()).isNotEmpty();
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
