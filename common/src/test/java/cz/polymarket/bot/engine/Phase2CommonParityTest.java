package cz.polymarket.bot.engine;

import cz.polymarket.bot.domain.OrderBookQuote;
import cz.polymarket.bot.domain.Timeframe;
import cz.polymarket.bot.domain.TradeRecord;
import cz.polymarket.bot.indicators.FastSpotMicroIndicator;
import cz.polymarket.bot.indicators.FastSpotMicroIndicatorConfig;
import cz.polymarket.bot.indicators.SpotFeedDispatcher;
import cz.polymarket.bot.indicators.SpotFlowToxicityIndicator;
import cz.polymarket.bot.indicators.SpotFlowToxicityIndicatorConfig;
import cz.polymarket.bot.indicators.SpotTwapIndicator;
import cz.polymarket.bot.indicators.SpotVolatilityIndicator;
import cz.polymarket.bot.orderbook.PolymarketOrderBook;
import cz.polymarket.bot.strategy.ExecutionReport;
import cz.polymarket.bot.strategy.OrderCommand;
import cz.polymarket.bot.strategy.OrderType;
import cz.polymarket.bot.strategy.StrategyContext;
import cz.polymarket.bot.strategy.TradeDirection;
import cz.polymarket.bot.strategy.TradingStrategy;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * Deterministic unit tests for Phase 2 {@code common} parity features:
 * concurrent LIVE-to-PAPER {@link PolymarketOrderBook.OwnDepthLookup} isolation,
 * shared {@link SpotFeedDispatcher} per-trade ordering, and exact Gamma outcome reconciliation
 * plus missed-rollover deferred settlement in {@link CoreTradingEngine}.
 */
class Phase2CommonParityTest {

    @Test
    void shouldIsolatePaperPeerQueriesFifoQueuePostOnlyAndCrossThroughFromConcurrentLiveOrders() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        book.setMarketTokenIds("up-tok", "dn-tok");
        // Public /ws/market snapshot containing:
        // - True peer UP bid @ 0.48 (50 sh)
        // - Concurrent LIVE bot UP bid @ 0.49 (100 sh) — sole order at 0.49!
        // - True peer UP ask @ 0.52 (50 sh)
        // - Concurrent LIVE bot UP ask @ 0.50 (80 sh) — sole order at 0.50!
        book.clearSideForSnapshot(true);
        book.setSnapshotLevel(true, true, 4800, 50.0);
        book.setSnapshotLevel(true, true, 4900, 100.0);
        book.setSnapshotLevel(true, false, 5000, 80.0);
        book.setSnapshotLevel(true, false, 5200, 50.0);
        book.finishBookSnapshot(true, 1_000L);

        double[] liveBidAt49 = {100.0};
        double[] liveAskAt50 = {80.0};
        PolymarketOrderBook.OwnDepthLookup liveLookup = (isUpBid, upTick) -> {
            if (isUpBid && upTick == 4900) {
                return liveBidAt49[0];
            }
            if (!isUpBid && upTick == 5000) {
                return liveAskAt50[0];
            }
            return 0.0;
        };

        // 1. PolymarketOrderBook peer BBO ticks ignore LIVE resting quotes
        assertThat(book.getPeerBestBidTick(true, liveLookup)).isEqualTo(4800);
        assertThat(book.getPeerBestAskTick(true, liveLookup)).isEqualTo(5200);
        assertThat(book.getPeerBestBid(true, liveLookup)).isCloseTo(0.48, within(1e-9));

        // 2. PAPER CoreTradingEngine + SimulatedClobExecutionEngine wired with liveLookup
        List<ExecutionReport> reports = new ArrayList<>();
        StubStrategy strategy = new StubStrategy(reports);
        CoreTradingEngine paperCore = new CoreTradingEngine(book, List.of(), strategy, "BTCUSDT", 1_000.0);
        paperCore.setExternalLiveOwnUpDepthLookup(liveLookup);
        SimulatedClobExecutionEngine paperSim = new SimulatedClobExecutionEngine(book, 0L, 0L, 0L, 0L);
        paperSim.setExternalLiveOwnUpDepthLookup(liveLookup);
        paperSim.bind((ts, action) -> action.run(), paperCore::onExecutionReport);
        paperCore.setExecutionGateway(paperSim);
        paperCore.beginCandleCycle(1_796_500_200L, 1_796_500_500L, 60_000.0, "up-tok", "dn-tok", false);
        paperCore.setCurrentClockMs(1_000L);

        // Peer queries on PAPER match LIVE's peer view (LIVE @ 0.49 / 0.50 completely subtracted)
        assertThat(paperCore.getPeerBestBid(TradeDirection.UP)).isCloseTo(0.48, within(1e-9));
        assertThat(paperCore.getPeerRestingDepthAtTick(TradeDirection.UP, true, 4900)).isZero();
        assertThat(paperCore.getPeerRestingDepthAtTick(TradeDirection.UP, true, 4800)).isCloseTo(50.0, within(1e-9));

        // 3. PAPER places GTC_POST_ONLY UP BUY @ 0.50 -> MUST NOT be rejected against LIVE's own ask @ 0.50!
        //    (True peer best ask is 0.52 > 0.50!)
        paperCore.submitOrder(new OrderCommand(
                "paper-bid-50", "cond", "up-tok", Timeframe.FIVE_MINUTES, "BUY",
                BigDecimal.valueOf(0.50), BigDecimal.valueOf(10.0), OrderType.GTC_POST_ONLY));
        assertThat(paperCore.getOpenOrderCount()).isEqualTo(1);
        assertThat(paperCore.getOrdersRejected()).isZero();

        // 4. PAPER also places GTC_POST_ONLY UP BUY @ 0.49 (same tick as LIVE's 100 sh):
        //    Because LIVE's 100 sh is subtracted, PAPER has peerGapAhead == 0 (does NOT queue behind LIVE!),
        //    so a small 10-share sell trade @ 0.49 immediately fills PAPER @ 0.50 first (price priority) and next 10 sh fills @ 0.49!
        paperCore.submitOrder(new OrderCommand(
                "paper-bid-49", "cond", "up-tok", Timeframe.FIVE_MINUTES, "BUY",
                BigDecimal.valueOf(0.49), BigDecimal.valueOf(10.0), OrderType.GTC_POST_ONLY));
        assertThat(paperCore.getOpenOrderCount()).isEqualTo(2);

        // Book mutation when LIVE cancels its ask @ 0.50 -> MUST NOT trigger false strict cross-through on PAPER bid @ 0.50
        paperSim.onOrderBookMutated(1_010L);
        assertThat(paperCore.getOrdersFilled()).isZero();

        // 20-share sell trade sweeping down to 0.49 fills BOTH 10-share PAPER bids cleanly (zero LIVE queue ahead!)
        paperSim.onLastTrade(true, false, 4900, 20.0, 1_020L, 1_020L);
        assertThat(paperCore.getOrdersFilled()).isEqualTo(2);
        assertThat(paperCore.getOpenPositions().stream().mapToDouble(Position::shares).sum())
                .isCloseTo(20.0, within(1e-6));
    }

    @Test
    void shouldDispatchSpotTradesPerTradeInCanonicalOrderAndReplayWarmup() {
        SpotTwapIndicator twap = new SpotTwapIndicator();
        FastSpotMicroIndicator fast = new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults());
        SpotVolatilityIndicator vol = new SpotVolatilityIndicator(fast);
        SpotFlowToxicityIndicator tox = new SpotFlowToxicityIndicator(SpotFlowToxicityIndicatorConfig.defaults());

        SpotFeedDispatcher dispatcher = SpotFeedDispatcher.fromIndicators(List.of(twap, fast, vol, tox));

        AtomicInteger fastCallbacks = new AtomicInteger(0);
        fast.addListener((ts, sym, px, ofi, sync) -> fastCallbacks.incrementAndGet());

        // Warm-up replay populates all indicators even before strategy listeners attach to twap/tox
        long t0 = 1_796_500_000_000L;
        dispatcher.replayWarmupTrade(t0, 4, 0.9995, 100.0, true, "btcusd");
        dispatcher.replayWarmupTrade(t0 + 1_000L, 1, 60_000.0, 1.0, true, "btcusd");
        dispatcher.replayWarmupTrade(t0 + 2_000L, 2, 60_050.0, 1.0, true, "btcusd");
        dispatcher.replayWarmupTrade(t0 + 3_000L, 3, 59_950.0, 1.0, false, "btcusd");
        assertThat(twap.getUsdtUsdEma()).isCloseTo(0.9995, within(1e-6));
        assertThat(twap.getLastSpotPriceUsd()).isGreaterThan(59_900.0);

        // Live per-trade dispatch notifies once per individual trade
        int before = fastCallbacks.get();
        dispatcher.dispatchBinanceUsdtTrade(t0 + 4_000L, 60_010.0, 0.5, true, "btcusd");
        dispatcher.dispatchBinanceUsdtTrade(t0 + 4_010L, 60_080.0, 0.5, true, "btcusd");
        dispatcher.dispatchKrakenUsdTrade(t0 + 4_020L, 60_020.0, 0.5, false, "btcusd");
        assertThat(fastCallbacks.get() - before).isEqualTo(3);
    }

    @Test
    void shouldReconcileTightCandleFlipToExactCentAndSettleMissedRolloverViaGamma() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        book.setMarketTokenIds("up-rec", "dn-rec");
        book.clearSideForSnapshot(true);
        book.setSnapshotLevel(true, false, 5000, 100.0);
        book.finishBookSnapshot(true, 1_000L);

        StubStrategy strategy = new StubStrategy(new ArrayList<>());
        CoreTradingEngine engine = new CoreTradingEngine(book, List.of(), strategy, "BTCUSDT", 1_000.0);
        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 0L, 0L, 0L, 0L);
        sim.bind((ts, action) -> action.run(), engine::onExecutionReport);
        engine.setExecutionGateway(sim);
        engine.setTakerFeeRate(0.0);
        engine.setRedeemSettlementDelayMs(31_000L);

        AtomicLong missedCandleRef = new AtomicLong(0L);
        List<TradeRecord> closedTrades = new ArrayList<>();
        engine.setTradeLifecycleListener(new CoreTradingEngine.TradeLifecycleListener() {
            @Override
            public void onTradeClosed(TradeRecord tradeRecord) {
                closedTrades.add(tradeRecord);
            }

            @Override
            public void onCandleRolloverMissed(long missedCandleStartSec) {
                missedCandleRef.set(missedCandleStartSec);
            }
        });

        // 1. Candle 1: buy 20 UP @ 0.50 ($10.00 cost), locally resolves as UP (+$10.00 PnL, $20.00 pending REDEEM)
        long c1Start = 1_796_500_200L;
        long c1End = c1Start + 300L;
        engine.beginCandleCycle(c1Start, c1End, 60_000.0, "up-rec", "dn-rec", false);
        engine.setCurrentClockMs(c1Start * 1_000L + 10_000L);
        engine.submitOrder(new OrderCommand(
                "c1-buy", "cond", "up-rec", Timeframe.FIVE_MINUTES, "BUY",
                BigDecimal.valueOf(0.50), BigDecimal.valueOf(20.0), OrderType.FAK));
        assertThat(engine.getCashBalanceUsd()).isCloseTo(990.0, within(1e-6));

        engine.resolveCandle(TradeDirection.UP, 60_000.05, c1End * 1_000L);
        assertThat(engine.getRealizedEquityUsd()).isCloseTo(1_010.0, within(1e-6));

        // Gamma later reveals authoritative outcome was actually DOWN!
        // Reconciliation must flip PnL from +$10.00 to -$10.00 (delta = -$20.00) and deduct pending REDEEM cleanly!
        Optional<CoreTradingEngine.CandleReconciliationResult> reconOpt =
                engine.reconcileSettledCandleOutcome(c1Start, TradeDirection.DOWN, c1End * 1_000L + 15_000L);
        assertThat(reconOpt).isPresent();
        CoreTradingEngine.CandleReconciliationResult recon = reconOpt.get();
        assertThat(recon.previousOutcome()).isEqualTo(TradeDirection.UP);
        assertThat(recon.authoritativeOutcome()).isEqualTo(TradeDirection.DOWN);
        assertThat(recon.payoutDeltaUsd()).isCloseTo(-20.0, within(1e-6));
        assertThat(recon.correctedTrades()).hasSize(1);
        assertThat(recon.correctedTrades().getFirst().netPnl()).isCloseTo(-10.0, within(1e-6));
        assertThat(engine.getRealizedEquityUsd()).isCloseTo(990.0, within(1e-6));
        // Advance past 31s REDEEM window: pending $20.00 was cancelled so cash remains EXACTLY $990.00!
        engine.advanceAndFlushSettlements(c1End * 1_000L + 60_000L);
        assertThat(engine.getCashBalanceUsd()).isCloseTo(990.0, within(1e-6));

        // 2. Candle 2: buy 20 UP @ 0.50 ($10.00 cost), PolyBolt outage misses rollover (>10s offset)
        long c2Start = c1End;
        long c2End = c2Start + 300L;
        book.clearSideForSnapshot(true);
        book.setSnapshotLevel(true, false, 5000, 100.0);
        book.finishBookSnapshot(true, c2Start * 1_000L + 5_000L);
        engine.beginCandleCycle(c2Start, c2End, 60_000.0, "up-rec", "dn-rec", false);
        engine.setCurrentClockMs(c2Start * 1_000L + 10_000L);
        engine.submitOrder(new OrderCommand(
                "c2-buy", "cond", "up-rec", Timeframe.FIVE_MINUTES, "BUY",
                BigDecimal.valueOf(0.50), BigDecimal.valueOf(20.0), OrderType.FAK));
        assertThat(engine.getCashBalanceUsd()).isCloseTo(980.0, within(1e-6));

        // Next PolyBolt TWAP arrives 20s late into Candle 3 (> 10s boundary window) -> deferred, NOT abandoned!
        long c3LateMs = c2End * 1_000L + 20_000L;
        engine.onPolyBoltCryptoTwap60s(c3LateMs, "btcusd", "chainlink", 60_100.0, 60, c3LateMs);
        assertThat(missedCandleRef.get()).isEqualTo(c2Start);
        assertThat(engine.getCashBalanceUsd()).isCloseTo(980.0, within(1e-6)); // NOT refunded!

        // Gamma settles missed Candle 2 as UP (+$20.00 payout -> $1_000.00 cash & equity exact to the cent!)
        List<TradeRecord> fallbackSettled = engine.settleMissedRolloverCandle(c2Start, TradeDirection.UP, c3LateMs + 30_000L);
        assertThat(fallbackSettled).hasSize(1);
        assertThat(fallbackSettled.getFirst().netPnl()).isCloseTo(10.0, within(1e-6));
        assertThat(engine.getCashBalanceUsd()).isCloseTo(1_000.0, within(1e-6));
        assertThat(engine.getRealizedEquityUsd()).isCloseTo(1_000.0, within(1e-6));
    }

    @Test
    void shouldIsolatePaperTakerAndCrossThroughFillsFromConcurrentLiveOrdersInsidePeerBbo() {
        PolymarketOrderBook paperBook = new PolymarketOrderBook();
        paperBook.setMarketTokenIds("up-iso2", "dn-iso2");
        paperBook.clearSideForSnapshot(true);
        // LIVE rests 40 UP ASK shares at 0.48 (strictly inside peer ask at 0.49 with 15 shares)
        paperBook.setSnapshotLevel(true, false, 4800, 40.0);
        paperBook.setSnapshotLevel(true, false, 4900, 15.0);
        paperBook.setSnapshotLevel(true, true, 4600, 50.0);
        paperBook.finishBookSnapshot(true, 1_000L);

        PolymarketOrderBook.OwnDepthLookup liveLookup = (isUpBid, upTick) -> (!isUpBid && upTick == 4800) ? 40.0 : 0.0;

        List<ExecutionReport> reports = new ArrayList<>();
        CoreTradingEngine paperCore = new CoreTradingEngine(paperBook, List.of(), new StubStrategy(reports), "BTCUSDT", 1_000.0);
        SimulatedClobExecutionEngine paperSim = new SimulatedClobExecutionEngine(paperBook, 0L, 0L, 0L, 0L);
        paperCore.setExternalLiveOwnUpDepthLookup(liveLookup);
        paperSim.setExternalLiveOwnUpDepthLookup(liveLookup);
        paperSim.bind((ts, action) -> action.run(), paperCore::onExecutionReport);
        paperCore.setExecutionGateway(paperSim);
        paperCore.setTakerFeeRate(0.0);
        paperCore.beginCandleCycle(1_796_500_200L, 1_796_500_500L, 60_000.0, "up-iso2", "dn-iso2", false);
        paperCore.setCurrentClockMs(1_796_500_201_000L);

        // 1. Taker estimates & FAK at 0.48 MUST NOT see or fill against LIVE's 40 shares at 0.48!
        assertThat(paperCore.estimateBuyFillableShares(TradeDirection.UP, 0.48)).isCloseTo(0.0, within(1e-9));
        assertThat(paperCore.estimateBuyFillableShares(TradeDirection.UP, 0.49)).isCloseTo(15.0, within(1e-9));
        assertThat(paperCore.estimateBuyFillVwap(TradeDirection.UP, 10.0, 0.49)).isCloseTo(0.49, within(1e-9));
        paperCore.submitOrder(new OrderCommand(
                "fak-48", "cond", "up-iso2", Timeframe.FIVE_MINUTES, "BUY",
                BigDecimal.valueOf(0.48), BigDecimal.valueOf(10.0), OrderType.FAK));
        assertThat(paperCore.getOpenPositions()).isEmpty();

        // 2. Resting PAPER bid @ 0.50 crossed by LIVE @ 0.48 + peer @ 0.49 MUST consume ONLY peer's 15 shares at 0.49 (not LIVE's 40 @ 0.48)!
        paperBook.applyTickDelta(true, false, 4900, 0.0, 1_500L);
        paperBook.applyTickDelta(true, false, 5200, 30.0, 1_500L);
        paperCore.submitOrder(new OrderCommand(
                "mk-50", "cond", "up-iso2", Timeframe.FIVE_MINUTES, "BUY",
                BigDecimal.valueOf(0.50), BigDecimal.valueOf(20.0), OrderType.GTC_POST_ONLY));
        // Now true peer ask drops to 0.49 with 15 shares while LIVE still sits at 0.48 with 40 shares
        paperBook.applyTickDelta(true, false, 4900, 15.0, 2_000L);
        paperSim.onOrderBookMutated(2_000L);

        // Must fill strictly 15 shares (peer @ 0.49) and deplete 0.49 to 0.0 so a second mutation does NOT double-fill!
        double filledOnce = paperCore.getOpenPositions().stream().mapToDouble(Position::shares).sum();
        assertThat(filledOnce).isCloseTo(15.0, within(1e-6));
        assertThat(paperBook.getRestingDepthAtTick(true, false, 4900)).isCloseTo(0.0, within(1e-9));
        assertThat(paperBook.getRestingDepthAtTick(true, false, 4800)).isCloseTo(40.0, within(1e-9));
        paperSim.onOrderBookMutated(2_100L);
        double filledTwice = paperCore.getOpenPositions().stream().mapToDouble(Position::shares).sum();
        assertThat(filledTwice).isCloseTo(15.0, within(1e-6));
    }

    @Test
    void shouldReconcileLiveRelayerPendingRedeemWithoutCashCorruptionOnWinLossAndLossWinFlips() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        book.setMarketTokenIds("up-live", "dn-live");
        book.applyTickDelta(true, false, 5000, 100.0, 1_000L);

        List<Double> scheduledRedeems = new ArrayList<>();
        CoreTradingEngine liveEngine = new CoreTradingEngine(book, List.of(), new StubStrategy(new ArrayList<>()), "BTCUSDT", 12.0);
        liveEngine.setTakerFeeRate(0.0);
        liveEngine.setExecutionGateway(new OrderExecutionGateway() {
            @Override
            public boolean isSimulated() {
                return false;
            }

            @Override
            public boolean supportsLivePositionSettlement() {
                return true;
            }

            @Override
            public void executeOrder(OrderCommand command, TradeDirection side, boolean isBuy,
                                     int limitPriceMc, double normalizedShares, long submitTimestampMs) {
                liveEngine.onExecutionReport(new ExecutionReport(
                        command.clientOrderId(), "ex-1", "FILLED",
                        BigDecimal.valueOf(limitPriceMc * 1e-3), BigDecimal.valueOf(normalizedShares),
                        submitTimestampMs, "", false), submitTimestampMs, 5L);
            }

            @Override
            public void cancelOrder(String clientOrderId, String clobOrderId, long cancelTimestampMs) {
            }

            @Override
            public void cancelAllOrders(List<String> clientOrderIds, List<String> clobOrderIds, long cancelTimestampMs) {
            }

            @Override
            public void scheduleRedeemPositions(long settledCandleStartSec, double expectedPayoutUsd, long resolutionTimestampMs) {
                scheduledRedeems.add(expectedPayoutUsd);
            }
        });

        long c1Start = 1_796_500_200L;
        long c1End = c1Start + 300L;
        liveEngine.beginCandleCycle(c1Start, c1End, 60_000.0, "up-live", "dn-live", false);
        liveEngine.setCurrentClockMs(c1Start * 1_000L + 5_000L);
        // Buy 20 UP @ 0.50 -> $10.00 cost -> cashBalance = $2.00
        liveEngine.submitOrder(new OrderCommand(
                "live-buy-1", "cond", "up-live", Timeframe.FIVE_MINUTES, "BUY",
                BigDecimal.valueOf(0.50), BigDecimal.valueOf(20.0), OrderType.FAK));
        assertThat(liveEngine.getCashBalanceUsd()).isCloseTo(2.0, within(1e-6));

        // 1. Local PolyBolt resolves UP -> livePendingRedeemUsd = $20.00, cash stays $2.00
        liveEngine.resolveCandle(TradeDirection.UP, 60_000.05, c1End * 1_000L);
        assertThat(scheduledRedeems).containsExactly(20.0);
        assertThat(liveEngine.getPendingSettlementUsd()).isCloseTo(20.0, within(1e-6));
        assertThat(liveEngine.getCashBalanceUsd()).isCloseTo(2.0, within(1e-6));

        // 2. Gamma flips Candle 1 to DOWN (WIN -> LOSS) before redeem settles:
        //    livePendingRedeemUsd MUST drop to $0.00, cash MUST remain $2.00 (NOT clamped to $0!),
        //    and a late onLiveRedeemCompleted($20) MUST credit $0.00!
        liveEngine.reconcileSettledCandleOutcome(c1Start, TradeDirection.DOWN, c1End * 1_000L + 20_000L);
        assertThat(liveEngine.getPendingSettlementUsd()).isCloseTo(0.0, within(1e-6));
        assertThat(liveEngine.getCashBalanceUsd()).isCloseTo(2.0, within(1e-6));
        assertThat(liveEngine.getRealizedEquityUsd()).isCloseTo(2.0, within(1e-6));
        liveEngine.onLiveRedeemCompleted(c1Start, 20.0);
        assertThat(liveEngine.getCashBalanceUsd()).isCloseTo(2.0, within(1e-6));

        // 3. Flip back DOWN -> UP (LOSS -> WIN): must queue $20.00 via relayer (NOT premature cash credit!)
        //    and credit $20.00 only when onLiveRedeemCompleted confirms!
        liveEngine.reconcileSettledCandleOutcome(c1Start, TradeDirection.UP, c1End * 1_000L + 30_000L);
        assertThat(scheduledRedeems).containsExactly(20.0, 20.0);
        assertThat(liveEngine.getPendingSettlementUsd()).isCloseTo(20.0, within(1e-6));
        assertThat(liveEngine.getCashBalanceUsd()).isCloseTo(2.0, within(1e-6));
        liveEngine.onLiveRedeemCompleted(c1Start, 20.0);
        assertThat(liveEngine.getPendingSettlementUsd()).isCloseTo(0.0, within(1e-6));
        assertThat(liveEngine.getCashBalanceUsd()).isCloseTo(22.0, within(1e-6));
        assertThat(liveEngine.getRealizedEquityUsd()).isCloseTo(22.0, within(1e-6));
    }

    private static final class StubStrategy implements TradingStrategy {
        private final List<ExecutionReport> reports;

        StubStrategy(List<ExecutionReport> reports) {
            this.reports = reports;
        }

        @Override
        public String getName() {
            return "Phase2CommonStub";
        }

        @Override
        public Timeframe getTimeframe() {
            return Timeframe.FIVE_MINUTES;
        }

        @Override
        public void init(StrategyContext context) {
        }

        @Override
        public void reset() {
        }

        @Override
        public void onCandleResolution(TradeDirection actualOutcome) {
        }

        @Override
        public void onOrderBookQuote(OrderBookQuote quote) {
        }

        @Override
        public void onExecutionReport(ExecutionReport report) {
            reports.add(report);
        }
    }
}
