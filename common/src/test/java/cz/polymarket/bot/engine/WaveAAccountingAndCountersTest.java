package cz.polymarket.bot.engine;

import cz.polymarket.bot.domain.OrderBookQuote;
import cz.polymarket.bot.domain.PolymarketFeeSchedule;
import cz.polymarket.bot.domain.Timeframe;
import cz.polymarket.bot.domain.TradeRecord;
import cz.polymarket.bot.orderbook.PolymarketOrderBook;
import cz.polymarket.bot.strategy.ExecutionReport;
import cz.polymarket.bot.strategy.OrderCommand;
import cz.polymarket.bot.strategy.OrderType;
import cz.polymarket.bot.strategy.StrategyContext;
import cz.polymarket.bot.strategy.TradeDirection;
import cz.polymarket.bot.strategy.TradingStrategy;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * Deterministic synthetic TDD verification for Wave A accounting, settlement, rebate, revert,
 * RTT, and order-counter invariants in {@link CoreTradingEngine}.
 */
class WaveAAccountingAndCountersTest {

    private static final class StubStrategy implements TradingStrategy {
        private double modelProbUp = 0.55;

        @Override
        public String getName() {
            return "StubWaveAStrategy";
        }

        @Override
        public Timeframe getTimeframe() {
            return Timeframe.FIVE_MINUTES;
        }

        @Override
        public void init(StrategyContext context) {
        }

        @Override
        public void onOrderBookQuote(OrderBookQuote quote) {
        }

        @Override
        public void onExecutionReport(ExecutionReport report) {
        }

        @Override
        public void onCandleResolution(TradeDirection outcome) {
        }

        @Override
        public void reset() {
        }

        @Override
        public double getLastModelProbabilityUp() {
            return modelProbUp;
        }
    }

    private static final class RecordingLiveGateway implements OrderExecutionGateway {
        final List<Long> redeemedCandles = new ArrayList<>();
        final List<Double> redeemedAmounts = new ArrayList<>();

        @Override
        public void executeOrder(OrderCommand command, TradeDirection side, boolean isBuy,
                                 int limitPriceMc, double normalizedShares, long submitTimestampMs) {
        }

        @Override
        public void cancelOrder(String clientOrderId, String clobOrderId, long cancelTimestampMs) {
        }

        @Override
        public void cancelAllOrders(List<String> clientOrderIds, List<String> clobOrderIds, long cancelTimestampMs) {
        }

        @Override
        public boolean isSimulated() {
            return false;
        }

        @Override
        public boolean supportsLivePositionSettlement() {
            return true;
        }

        @Override
        public void scheduleRedeemPositions(long settledCandleStartSec, double expectedPayoutUsd, long resolutionTimestampMs) {
            redeemedCandles.add(settledCandleStartSec);
            redeemedAmounts.add(expectedPayoutUsd);
        }
    }

    private static final class RecordingWalletGuard implements CollateralReservationGuard {
        double walletBalanceUsd;
        double reservedUsd;

        RecordingWalletGuard(double initialBalance) {
            this.walletBalanceUsd = initialBalance;
        }

        @Override
        public boolean tryReserveBuyCollateral(String instanceId, double amountUsd) {
            if (walletBalanceUsd - reservedUsd + 1e-6 < amountUsd) {
                return false;
            }
            reservedUsd += amountUsd;
            return true;
        }

        @Override
        public void releaseBuyCollateral(String instanceId, double amountUsd) {
            reservedUsd = Math.max(0.0, reservedUsd - amountUsd);
        }

        @Override
        public void releaseAllForInstance(String instanceId) {
            reservedUsd = 0.0;
        }

        @Override
        public void onBuyFillSettled(String instanceId, double spentUsd) {
            walletBalanceUsd = Math.max(0.0, walletBalanceUsd - spentUsd);
        }

        @Override
        public void onSellFillProceeds(String instanceId, double proceedsUsd) {
            walletBalanceUsd += proceedsUsd;
        }

        @Override
        public void adjustWalletBalanceUsd(double deltaUsd) {
            walletBalanceUsd = Math.max(0.0, walletBalanceUsd + deltaUsd);
        }

        @Override
        public double getAvailableGlobalUsd() {
            return Math.max(0.0, walletBalanceUsd - reservedUsd);
        }
    }

    private static CoreTradingEngine createEngine(PolymarketOrderBook book, double initialBalance) {
        book.setMarketTokenIds("UP-1", "DOWN-1");
        book.applyTickDelta(true, false, 4500, 100.0, 1_000L);
        book.applyTickDelta(false, false, 5500, 100.0, 1_000L);
        return new CoreTradingEngine(book, List.of(), new StubStrategy(), "BTC", initialBalance);
    }

    @Test
    @DisplayName("Late BUY on missed-rollover candle must defer to pendingMissedRolloverCandles instead of polluting new candle")
    void lateBuyOnMissedRolloverCandleMustNotPolluteNewCandle() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        CoreTradingEngine engine = createEngine(book, 1_000.0);
        RecordingLiveGateway gateway = new RecordingLiveGateway();
        engine.setExecutionGateway(gateway);

        List<Long> missedNotifications = new ArrayList<>();
        engine.setTradeLifecycleListener(new CoreTradingEngine.TradeLifecycleListener() {
            @Override
            public void onCandleRolloverMissed(long missedCandleStartSec) {
                missedNotifications.add(missedCandleStartSec);
            }
        });

        long c1Start = 1_800_000_000L;
        long c2Start = c1Start + 300L;
        engine.beginCandleCycle(c1Start, c2Start, 70_000.0, "UP-1", "DOWN-1", false);
        engine.setCurrentClockMs(c1Start * 1_000L + 10_000L);

        // Submit GTC maker order on C1, then miss rollover into C2 (PolyBolt outage > 10s -> C1 not in recentSettledOutcomes)
        engine.submitOrder(new OrderCommand(
                "c1-maker", "mkt-1", "UP-1", Timeframe.FIVE_MINUTES,
                "BUY", BigDecimal.valueOf(0.45), BigDecimal.valueOf(10), OrderType.GTC_POST_ONLY));
        // Advance PolyBolt TWAP past C2+15s so rollover is missed (triggers deferMissedRolloverCandle with empty openPositions)
        engine.onPolyBoltCryptoTwap60s(c2Start * 1_000L + 20_000L, "btcusd", "chainlink", 70_100.0, 60, c2Start * 1_000L + 20_000L);
        assertThat(engine.getActiveCandleStartSec()).isEqualTo(c2Start);
        assertThat(engine.getOpenPositions()).isEmpty();

        // Late /ws/user BUY fill from C1 arrives during C2
        engine.onExecutionReport(new ExecutionReport(
                "c1-maker", "0xclob-c1", "FILLED",
                BigDecimal.valueOf(0.45), BigDecimal.valueOf(10),
                c2Start * 1_000L + 21_000L, "late fill", true), c2Start * 1_000L + 21_000L, 5L);

        // Must NOT pollute C2 openPositions!
        assertThat(engine.getOpenPositions()).isEmpty();
        assertThat(engine.getOpenShares(TradeDirection.UP)).isZero();
        assertThat(missedNotifications).containsExactly(c1Start);

        // When Gamma settles C1 as UP, the deferred late BUY settles accurately
        List<TradeRecord> settled = engine.settleMissedRolloverCandle(c1Start, TradeDirection.UP, c2Start * 1_000L + 40_000L);
        assertThat(settled).hasSize(1);
        assertThat(settled.getFirst().intervalStartSec()).isEqualTo(c1Start);
        assertThat(settled.getFirst().netPnl()).isCloseTo(5.50, within(1e-9));
        assertThat(engine.getRealizedEquityUsd()).isCloseTo(1_005.50, within(1e-9));
    }

    @Test
    @DisplayName("Late SELL on settled candle deducts settled payout cleanly, keeps cash==equity, and survives subsequent Gamma flip")
    void lateSellOnSettledCandleKeepsCashAndEquityConsistentEvenAfterGammaFlip() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        CoreTradingEngine engine = createEngine(book, 1_000.0);
        RecordingWalletGuard wallet = new RecordingWalletGuard(1_000.0);
        engine.setCollateralReservationGuard("live-1", wallet);
        engine.setExecutionGateway(new RecordingLiveGateway());

        long c1Start = 1_800_000_000L;
        long c2Start = c1Start + 300L;
        engine.beginCandleCycle(c1Start, c2Start, 70_000.0, "UP-1", "DOWN-1", false);
        engine.setCurrentClockMs(c1Start * 1_000L + 5_000L);

        // Buy 10 UP @ 0.40 ($4.00)
        engine.submitOrder(new OrderCommand(
                "buy-1", "mkt-1", "UP-1", Timeframe.FIVE_MINUTES,
                "BUY", BigDecimal.valueOf(0.40), BigDecimal.valueOf(10), OrderType.GTC_POST_ONLY));
        engine.onExecutionReport(new ExecutionReport(
                "buy-1", "0xbuy-1", "FILLED", BigDecimal.valueOf(0.40), BigDecimal.valueOf(10),
                c1Start * 1_000L + 5_100L, "", true), c1Start * 1_000L + 5_100L, 10L);
        assertThat(engine.getCashBalanceUsd()).isCloseTo(996.0, within(1e-9));

        // Submit SELL 10 UP @ 0.75, then candle resolves UP ($10 payout queued in livePendingRedeemByCandle)
        engine.submitOrder(new OrderCommand(
                "sell-1", "mkt-1", "UP-1", Timeframe.FIVE_MINUTES,
                "SELL", BigDecimal.valueOf(0.75), BigDecimal.valueOf(10), OrderType.GTC_POST_ONLY));
        engine.resolveCandle(TradeDirection.UP, 70_100.0, c2Start * 1_000L);
        assertThat(engine.getRealizedEquityUsd()).isCloseTo(1_006.0, within(1e-9));
        assertThat(engine.getPendingSettlementUsd()).isCloseTo(10.0, within(1e-9));

        // Late SELL fill arrives @ 0.75 (0% maker fee -> $7.50 proceeds; cancels $10 pending redeem)
        engine.onExecutionReport(new ExecutionReport(
                "sell-1", "0xsell-1", "FILLED", BigDecimal.valueOf(0.75), BigDecimal.valueOf(10),
                c2Start * 1_000L + 1_000L, "", true), c2Start * 1_000L + 1_000L, 5L);

        assertThat(engine.getRealizedEquityUsd()).isCloseTo(1_003.50, within(1e-9));
        assertThat(engine.getCashBalanceUsd()).isCloseTo(1_003.50, within(1e-9));
        assertThat(engine.getPendingSettlementUsd()).isCloseTo(0.0, within(1e-9));
        assertThat(wallet.walletBalanceUsd).isCloseTo(1_003.50, within(1e-9));
        assertThat(engine.getCompletedTradesHistory()).hasSize(2);
        assertThat(engine.getCompletedTradesHistory().getLast().exitReason())
                .isEqualTo("Resolution (Late /ws/user SELL Adjustment)");

        // Even if Gamma later flips C1 from UP -> DOWN, the already-sold shares must NOT change equity or cash!
        Optional<CoreTradingEngine.CandleReconciliationResult> flip =
                engine.reconcileSettledCandleOutcome(c1Start, TradeDirection.DOWN, c2Start * 1_000L + 30_000L);
        assertThat(flip).isPresent();
        assertThat(flip.get().payoutDeltaUsd()).isCloseTo(0.0, within(1e-9));
        assertThat(engine.getRealizedEquityUsd()).isCloseTo(1_003.50, within(1e-9));
        assertThat(engine.getCashBalanceUsd()).isCloseTo(1_003.50, within(1e-9));
        assertThat(engine.getCompletedTradesHistory().getLast().balanceAfterTrade())
                .isCloseTo(1_003.50, within(1e-9));
    }

    @Test
    @DisplayName("Late SELL on missed-rollover candle closes deferred position FIFO instead of silently dropping")
    void lateSellOnMissedRolloverCandleClosesDeferredPositionFifo() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        CoreTradingEngine engine = createEngine(book, 1_000.0);
        long c1Start = 1_800_000_000L;
        long c2Start = c1Start + 300L;
        engine.beginCandleCycle(c1Start, c2Start, 70_000.0, "UP-1", "DOWN-1", false);
        engine.setCurrentClockMs(c1Start * 1_000L + 1_000L);

        engine.submitOrder(new OrderCommand(
                "b1", "mkt-1", "UP-1", Timeframe.FIVE_MINUTES,
                "BUY", BigDecimal.valueOf(0.40), BigDecimal.valueOf(10), OrderType.GTC_POST_ONLY));
        engine.onExecutionReport(new ExecutionReport(
                "b1", "0xb1", "FILLED", BigDecimal.valueOf(0.40), BigDecimal.valueOf(10),
                c1Start * 1_000L + 1_100L, "", true), c1Start * 1_000L + 1_100L, 5L);

        engine.submitOrder(new OrderCommand(
                "s1", "mkt-1", "UP-1", Timeframe.FIVE_MINUTES,
                "SELL", BigDecimal.valueOf(0.65), BigDecimal.valueOf(10), OrderType.GTC_POST_ONLY));

        // Trigger missed rollover into C2 -> position deferred into pendingMissedRolloverCandles
        engine.onPolyBoltCryptoTwap60s(c2Start * 1_000L + 20_000L, "btcusd", "chainlink", 70_050.0, 60, c2Start * 1_000L + 20_000L);

        // Late SELL arrives during C2 before Gamma settles C1
        engine.onExecutionReport(new ExecutionReport(
                "s1", "0xs1", "FILLED", BigDecimal.valueOf(0.65), BigDecimal.valueOf(10),
                c2Start * 1_000L + 21_000L, "", true), c2Start * 1_000L + 21_000L, 5L);

        assertThat(engine.getCashBalanceUsd()).isCloseTo(1_002.50, within(1e-9));
        assertThat(engine.getRealizedEquityUsd()).isCloseTo(1_002.50, within(1e-9));
        assertThat(engine.getCompletedTradesHistory()).hasSize(1);
        // Settling C1 later produces 0 remaining resolution trades
        assertThat(engine.settleMissedRolloverCandle(c1Start, TradeDirection.DOWN, c2Start * 1_000L + 40_000L)).isEmpty();
    }

    @Test
    @DisplayName("Gamma flip on already-redeemed candle C1 must NOT steal livePendingRedeemUsd belonging to candle C2")
    void gammaFlipOnRedeemedCandleMustNotCorruptSiblingPendingRedeem() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        CoreTradingEngine engine = createEngine(book, 1_000.0);
        RecordingWalletGuard wallet = new RecordingWalletGuard(1_000.0);
        engine.setCollateralReservationGuard("live-1", wallet);
        engine.setExecutionGateway(new RecordingLiveGateway());

        long c1Start = 1_800_000_000L;
        long c2Start = c1Start + 300L;
        long c3Start = c2Start + 300L;

        // C1: Buy 10 UP @ 0.40 ($4), resolve UP (+$10 payout), complete REDEEM -> cash = 1006, pending = 0
        engine.beginCandleCycle(c1Start, c2Start, 70_000.0, "UP-1", "DOWN-1", false);
        engine.setCurrentClockMs(c1Start * 1_000L + 1_000L);
        engine.submitOrder(new OrderCommand(
                "c1-b", "m1", "UP-1", Timeframe.FIVE_MINUTES,
                "BUY", BigDecimal.valueOf(0.40), BigDecimal.valueOf(10), OrderType.GTC_POST_ONLY));
        engine.onExecutionReport(new ExecutionReport(
                "c1-b", "0xc1", "FILLED", BigDecimal.valueOf(0.40), BigDecimal.valueOf(10),
                c1Start * 1_000L + 1_100L, "", true), c1Start * 1_000L + 1_100L, 5L);
        engine.resolveCandle(TradeDirection.UP, 70_010.0, c2Start * 1_000L);
        engine.onLiveRedeemCompleted(c1Start, 10.0);
        assertThat(engine.getCashBalanceUsd()).isCloseTo(1_006.0, within(1e-9));
        assertThat(engine.getLivePendingRedeemByCandleSnapshot()).isEmpty();

        // C2: Buy 20 UP @ 0.40 ($8), resolve UP (+$20 payout pending in livePendingRedeemByCandle[C2])
        engine.beginCandleCycle(c2Start, c3Start, 70_010.0, "UP-2", "DOWN-2", false);
        engine.setCurrentClockMs(c2Start * 1_000L + 1_000L);
        engine.submitOrder(new OrderCommand(
                "c2-b", "m2", "UP-2", Timeframe.FIVE_MINUTES,
                "BUY", BigDecimal.valueOf(0.40), BigDecimal.valueOf(20), OrderType.GTC_POST_ONLY));
        engine.onExecutionReport(new ExecutionReport(
                "c2-b", "0xc2", "FILLED", BigDecimal.valueOf(0.40), BigDecimal.valueOf(20),
                c2Start * 1_000L + 1_100L, "", true), c2Start * 1_000L + 1_100L, 5L);
        engine.resolveCandle(TradeDirection.UP, 70_020.0, c3Start * 1_000L);
        assertThat(engine.getCashBalanceUsd()).isCloseTo(998.0, within(1e-9));
        assertThat(engine.getPendingSettlementUsd()).isCloseTo(20.0, within(1e-9));

        // Gamma flips already-redeemed C1 from UP -> DOWN (-$10): must deduct from cash & wallet, NOT C2 pending redeem!
        engine.reconcileSettledCandleOutcome(c1Start, TradeDirection.DOWN, c3Start * 1_000L + 5_000L);
        assertThat(engine.getPendingSettlementUsd()).isCloseTo(20.0, within(1e-9));
        assertThat(engine.getLivePendingRedeemByCandleSnapshot()).containsEntry(c2Start, 20.0);
        assertThat(engine.getCashBalanceUsd()).isCloseTo(988.0, within(1e-9));
        assertThat(wallet.walletBalanceUsd).isCloseTo(988.0, within(1e-9));

        // Now C2 REDEEM completes (+$20) -> final cash == realizedEquity == 1008.0 (1000 - 4 - 8 + 20)
        engine.onLiveRedeemCompleted(c2Start, 20.0);
        assertThat(engine.getCashBalanceUsd()).isCloseTo(1_008.0, within(1e-9));
        assertThat(engine.getRealizedEquityUsd()).isCloseTo(1_008.0, within(1e-9));
        assertThat(engine.getPendingSettlementUsd()).isCloseTo(0.0, within(1e-9));
    }

    @Test
    @DisplayName("Late BUY on settled candle and deferredUnmergedPayoutUsd must register in livePendingRedeemByCandle and notify listener")
    void lateBuyAndDeferredUnmergedPayoutRegisterInLivePendingRedeemMap() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        CoreTradingEngine engine = createEngine(book, 1_000.0);
        engine.setExecutionGateway(new RecordingLiveGateway());
        List<Long> lateSettledNotified = new ArrayList<>();
        engine.setTradeLifecycleListener(new CoreTradingEngine.TradeLifecycleListener() {
            @Override
            public void onLateSettledTradeBooked(long candleStartSec) {
                lateSettledNotified.add(candleStartSec);
            }
        });

        long c1Start = 1_800_000_000L;
        long c2Start = c1Start + 300L;
        engine.beginCandleCycle(c1Start, c2Start, 70_000.0, "UP-1", "DOWN-1", false);
        engine.setCurrentClockMs(c1Start * 1_000L + 1_000L);

        // Submit resting order, then cancel at empty rollover
        engine.submitOrder(new OrderCommand(
                "late-buy-1", "m1", "UP-1", Timeframe.FIVE_MINUTES,
                "BUY", BigDecimal.valueOf(0.40), BigDecimal.valueOf(10), OrderType.GTC_POST_ONLY));
        // Also simulate failed mid-candle merge leaving deferredUnmergedPayoutUsd = $5
        engine.onLiveMergeCompleted(5.0, false);
        engine.resolveCandle(TradeDirection.UP, 70_050.0, c2Start * 1_000L);
        assertThat(engine.getLivePendingRedeemByCandleSnapshot()).containsEntry(c1Start, 5.0);

        // Late BUY fill arrives after resolution -> adds $10 payout into SAME candle key -> total $15
        engine.onExecutionReport(new ExecutionReport(
                "late-buy-1", "0xlate-1", "FILLED", BigDecimal.valueOf(0.40), BigDecimal.valueOf(10),
                c2Start * 1_000L + 500L, "", true), c2Start * 1_000L + 500L, 3L);
        assertThat(engine.getLivePendingRedeemByCandleSnapshot()).containsEntry(c1Start, 15.0);
        assertThat(engine.getPendingSettlementUsd()).isCloseTo(15.0, within(1e-9));
        assertThat(lateSettledNotified).containsExactly(c1Start);
    }

    @Test
    @DisplayName("Negative maker rebates (entryFee < 0) must be preserved across partial merge and partial MAKER_FILL_REVERTED")
    void negativeMakerRebatesPreservedOnPartialMergeAndPartialRevert() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        CoreTradingEngine engine = createEngine(book, 1_000.0);
        engine.setMakerFeeRate(-0.01); // -1% maker rebate

        long c1Start = 1_800_000_000L;
        engine.beginCandleCycle(c1Start, c1Start + 300L, 70_000.0, "UP-1", "DOWN-1", false);
        engine.setCurrentClockMs(c1Start * 1_000L + 1_000L);

        // Fill 20 UP @ 0.50 (negative rebate fee) and 10 DOWN @ 0.45
        engine.submitOrder(new OrderCommand(
                "up-reb", "m1", "UP-1", Timeframe.FIVE_MINUTES,
                "BUY", BigDecimal.valueOf(0.50), BigDecimal.valueOf(20), OrderType.GTC_POST_ONLY));
        engine.onExecutionReport(new ExecutionReport(
                "up-reb", "0xup", "FILLED", BigDecimal.valueOf(0.50), BigDecimal.valueOf(20),
                c1Start * 1_000L + 1_100L, "", true), c1Start * 1_000L + 1_100L, 2L);
        double expectedUpFee20 = PolymarketFeeSchedule.computeFeeUsd(20.0, 0.50, -0.01);
        assertThat(expectedUpFee20).isLessThan(0.0);

        engine.submitOrder(new OrderCommand(
                "dn-reb", "m1", "DOWN-1", Timeframe.FIVE_MINUTES,
                "BUY", BigDecimal.valueOf(0.45), BigDecimal.valueOf(10), OrderType.GTC_POST_ONLY));
        engine.onExecutionReport(new ExecutionReport(
                "dn-reb", "0xdn", "FILLED", BigDecimal.valueOf(0.45), BigDecimal.valueOf(10),
                c1Start * 1_000L + 1_200L, "", true), c1Start * 1_000L + 1_200L, 2L);

        // Partial merge of 10 shares leaves 10 UP shares -> remaining entryFee MUST stay half of expectedUpFee20 (negative!)
        assertThat(engine.requestMergePairedPositions()).isEqualTo(10L);
        assertThat(engine.getOpenPositions()).hasSize(1);
        assertThat(engine.getOpenPositions().getFirst().entryFee()).isCloseTo(expectedUpFee20 * 0.5, within(1e-9));

        // Partial MAKER_FILL_REVERTED of 5 UP shares leaves 5 UP shares -> remaining entryFee MUST stay 25% (negative!)
        engine.onExecutionReport(new ExecutionReport(
                "up-reb", "0xup", "MAKER_FILL_REVERTED", BigDecimal.valueOf(0.50), BigDecimal.valueOf(5),
                c1Start * 1_000L + 1_300L, "", true), c1Start * 1_000L + 1_300L, -1L);
        assertThat(engine.getOpenPositions()).hasSize(1);
        assertThat(engine.getOpenPositions().getFirst().shares()).isCloseTo(5.0, within(1e-9));
        assertThat(engine.getOpenPositions().getFirst().entryFee()).isCloseTo(expectedUpFee20 * 0.25, within(1e-9));
    }

    @Test
    @DisplayName("ordersFilled counts distinct filled orders (<= ordersSubmitted), fillEvents counts clips, MAKER_FILL_REVERTED restores active order, and resetAccountState clears all counters")
    void orderCountersRttSeparationRevertRestorationAndResetInvariants() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        CoreTradingEngine engine = createEngine(book, 1_000.0);

        long c1Start = 1_800_000_000L;
        engine.beginCandleCycle(c1Start, c1Start + 300L, 70_000.0, "UP-1", "DOWN-1", false);
        engine.setCurrentClockMs(c1Start * 1_000L + 1_000L);

        engine.submitOrder(new OrderCommand(
                "ord-1", "m1", "UP-1", Timeframe.FIVE_MINUTES,
                "BUY", BigDecimal.valueOf(0.45), BigDecimal.valueOf(15), OrderType.GTC_POST_ONLY));
        // HTTP NEW ack sets lastOrderRttMs = 42ms
        engine.onExecutionReport(new ExecutionReport(
                "ord-1", "0x1", "NEW", BigDecimal.valueOf(0.45), BigDecimal.ZERO,
                c1Start * 1_000L + 1_042L, "", false), c1Start * 1_000L + 1_042L, 42L);
        assertThat(engine.getLastOrderRttMs()).isEqualTo(42L);
        assertThat(engine.getMaxOrderRttMs()).isEqualTo(42L);

        // 3 partial maker fills (5 + 5 + 5) with wsExtraLagMs = 0 must NOT overwrite lastOrderRttMs and keep ordersFilled = 1!
        engine.onExecutionReport(new ExecutionReport(
                "ord-1", "0x1", "PARTIALLY_FILLED", BigDecimal.valueOf(0.45), BigDecimal.valueOf(5),
                c1Start * 1_000L + 1_100L, "", true), c1Start * 1_000L + 1_100L, 0L);
        assertThat(engine.getLastOrderRttMs()).isEqualTo(42L);
        assertThat(engine.getOrdersSubmitted()).isEqualTo(1L);
        assertThat(engine.getOrdersFilled()).isEqualTo(1L);
        assertThat(engine.getFillEvents()).isEqualTo(1L);

        // Revert the 5-share partial fill on active order -> restores remainingShares back to 15 and decrements ordersFilled to 0!
        engine.onExecutionReport(new ExecutionReport(
                "ord-1", "0x1", "MAKER_FILL_REVERTED", BigDecimal.valueOf(0.45), BigDecimal.valueOf(5),
                c1Start * 1_000L + 1_150L, "", true), c1Start * 1_000L + 1_150L, -1L);
        assertThat(engine.getOrdersFilled()).isEqualTo(0L);
        assertThat(engine.getOpenOrders()).hasSize(1);
        assertThat(engine.getOpenOrders().getFirst().remainingShares()).isCloseTo(15.0, within(1e-9));
        assertThat(engine.getOpenOrders().getFirst().status()).isEqualTo(OpenOrder.OrderStatus.OPEN);

        // Now fill in 3 clips (5 + 5 + 5) -> ordersFilled == 1, fillEvents == 4 (1 reverted + 3 new)
        engine.onExecutionReport(new ExecutionReport(
                "ord-1", "0x1", "PARTIALLY_FILLED", BigDecimal.valueOf(0.45), BigDecimal.valueOf(5),
                c1Start * 1_000L + 1_200L, "", true), c1Start * 1_000L + 1_200L, 0L);
        engine.onExecutionReport(new ExecutionReport(
                "ord-1", "0x1", "PARTIALLY_FILLED", BigDecimal.valueOf(0.45), BigDecimal.valueOf(5),
                c1Start * 1_000L + 1_300L, "", true), c1Start * 1_000L + 1_300L, 0L);
        engine.onExecutionReport(new ExecutionReport(
                "ord-1", "0x1", "FILLED", BigDecimal.valueOf(0.45), BigDecimal.valueOf(5),
                c1Start * 1_000L + 1_400L, "", true), c1Start * 1_000L + 1_400L, 0L);
        assertThat(engine.getOrdersSubmitted()).isEqualTo(1L);
        assertThat(engine.getOrdersFilled()).isEqualTo(1L);
        assertThat(engine.getFillEvents()).isEqualTo(4L);
        assertThat(engine.getLastOrderRttMs()).isEqualTo(42L);

        // Duplicate/orphaned REJECTED for unknown order must NOT increment ordersRejected
        engine.onExecutionReport(new ExecutionReport(
                "nonexistent-order", "", "REJECTED", BigDecimal.ZERO, BigDecimal.ZERO,
                c1Start * 1_000L + 1_500L, "dup", false), c1Start * 1_000L + 1_500L, -1L);
        assertThat(engine.getOrdersRejected()).isZero();

        // resetAccountState must clear ALL session counters, RTTs, and update initialCapitalUsd
        engine.resetAccountState(500.0, true, false);
        assertThat(engine.getCashBalanceUsd()).isEqualTo(500.0);
        assertThat(engine.getRealizedEquityUsd()).isEqualTo(500.0);
        assertThat(engine.getOrdersSubmitted()).isZero();
        assertThat(engine.getOrdersFilled()).isZero();
        assertThat(engine.getFillEvents()).isZero();
        assertThat(engine.getOrdersCancelled()).isZero();
        assertThat(engine.getOrdersRejected()).isZero();
        assertThat(engine.getLatePostCancelFills()).isZero();
        assertThat(engine.getLastOrderRttMs()).isZero();
        assertThat(engine.getMaxOrderRttMs()).isZero();
        assertThat(engine.getStaleQuotesSkipped()).isZero();

        // Verify restorePendingSettlements round-trip
        engine.restorePendingSettlements(12.5, Map.of(c1Start, 25.0), 4.0, 0.0, c1Start * 1_000L);
        assertThat(engine.getLivePendingMergeUsd()).isCloseTo(12.5, within(1e-9));
        assertThat(engine.getLivePendingRedeemByCandleSnapshot()).containsEntry(c1Start, 25.0);
        assertThat(engine.getUnmergedPairedPayoutUsd()).isCloseTo(4.0, within(1e-9));
        assertThat(engine.getPendingSettlementUsd()).isCloseTo(41.5, within(1e-9));
    }
}
