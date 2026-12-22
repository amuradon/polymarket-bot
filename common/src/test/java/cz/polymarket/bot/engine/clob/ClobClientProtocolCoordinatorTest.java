package cz.polymarket.bot.engine.clob;

import cz.polymarket.bot.domain.OrderBookQuote;
import cz.polymarket.bot.domain.Timeframe;
import cz.polymarket.bot.domain.TradeRecord;
import cz.polymarket.bot.engine.CoreTradingEngine;
import cz.polymarket.bot.engine.OrderExecutionGateway;
import cz.polymarket.bot.engine.SimulatedClobExecutionEngine;
import cz.polymarket.bot.engine.clob.ClobWireProtocol.ClobWireCancelResult;
import cz.polymarket.bot.engine.clob.ClobWireProtocol.ClobWireOrderResult;
import cz.polymarket.bot.engine.clob.ClobWireProtocol.ClobWireOrderState;
import cz.polymarket.bot.engine.clob.ClobWireProtocol.ClobWireSubmitItem;
import cz.polymarket.bot.engine.clob.ClobWireProtocol.ClobWireTransport;
import cz.polymarket.bot.engine.clob.ClobWireProtocol.ClobWireUserTradeEvent;
import cz.polymarket.bot.indicators.FastSpotMicroIndicator;
import cz.polymarket.bot.indicators.FastSpotMicroIndicatorConfig;
import cz.polymarket.bot.indicators.FastSpotMicroListener;
import cz.polymarket.bot.indicators.SpotFlowToxicityIndicator;
import cz.polymarket.bot.indicators.SpotFlowToxicityIndicatorConfig;
import cz.polymarket.bot.indicators.SpotTwapIndicator;
import cz.polymarket.bot.indicators.SpotVolatilityIndicator;
import cz.polymarket.bot.indicators.SpotVolatilityIndicatorConfig;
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
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * Deterministic verification of {@link ClobClientProtocolCoordinator}, {@link SimulatedClobExecutionEngine}
 * Server Stub parity, and {@link CoreTradingEngine} late/post-expiry maker fill &amp; {@code REDEEM} accounting.
 */
class ClobClientProtocolCoordinatorTest {

    private record ScheduledEvent(long tsMs, long seq, Runnable action) {
    }

    /**
     * Deterministic synthetic 4-rung passive UP maker ladder enforcing a hard {@code maxNetImbalanceShares} cap
     * and batch-cancelling on adverse fast-spot drops so Scenario A verifies {@link ClobClientProtocolCoordinator}
     * ambiguous-DELETE / delayed-{@code /ws/user} race protection independently of any production strategy.
     */
    private static final class SyntheticCappedLadderStrategy implements TradingStrategy, FastSpotMicroListener {
        private final int ladderLevels;
        private final int lotShares;
        private final int maxNetImbalanceShares;
        private final String[] slotIds;
        private final boolean[] cancelPending;
        private StrategyContext context;
        private double lastSpot = Double.NaN;
        private long seq = 0L;

        SyntheticCappedLadderStrategy(int ladderLevels, int lotShares, int maxNetImbalanceShares) {
            this.ladderLevels = ladderLevels;
            this.lotShares = lotShares;
            this.maxNetImbalanceShares = maxNetImbalanceShares;
            this.slotIds = new String[ladderLevels];
            this.cancelPending = new boolean[ladderLevels];
            java.util.Arrays.fill(this.slotIds, "");
        }

        @Override
        public Timeframe getTimeframe() {
            return Timeframe.FIVE_MINUTES;
        }

        @Override
        public void init(StrategyContext context) {
            this.context = context;
        }

        @Override
        public void onFastSpotMicro(
                long timestampMs, String symbol, double fastDirectUsd, double signedOfi1s, double syncMove500Usd) {
            if (!Double.isNaN(lastSpot) && (lastSpot - fastDirectUsd) >= 10.0) {
                List<String> toCancel = new ArrayList<>();
                for (int s = 0; s < ladderLevels; s++) {
                    if (!slotIds[s].isEmpty() && !cancelPending[s]) {
                        cancelPending[s] = true;
                        toCancel.add(slotIds[s]);
                    }
                }
                if (!toCancel.isEmpty()) {
                    context.getExecutionRouter().cancelOrders(toCancel);
                }
            }
            lastSpot = fastDirectUsd;
        }

        @Override
        public void onOrderBookQuote(OrderBookQuote quote) {
            if (context == null || quote == null || quote.bestBidUp() <= 0.05) {
                return;
            }
            double openUp = context.getOpenShares(TradeDirection.UP);
            int activeSlotCount = 0;
            for (int s = 0; s < ladderLevels; s++) {
                if (!slotIds[s].isEmpty()) {
                    activeSlotCount++;
                }
            }
            int remainingCap = maxNetImbalanceShares - (int) Math.round(openUp) - (activeSlotCount * lotShares);
            if (remainingCap < lotShares) {
                return;
            }
            int topCent = Math.max(5, (int) Math.floor(quote.bestBidUp() * 100.0 + 1e-6));
            List<OrderCommand> batch = new ArrayList<>();
            for (int s = 0; s < ladderLevels && remainingCap >= lotShares; s++) {
                if (!slotIds[s].isEmpty()) {
                    continue;
                }
                int cent = Math.max(1, topCent - s);
                String cid = "synth-up-" + (++seq);
                slotIds[s] = cid;
                cancelPending[s] = false;
                remainingCap -= lotShares;
                batch.add(new OrderCommand(
                        cid, "pm-updown", "UP-TOK", Timeframe.FIVE_MINUTES, "BUY",
                        BigDecimal.valueOf(cent, 2), BigDecimal.valueOf(lotShares), OrderType.GTC_POST_ONLY));
            }
            if (!batch.isEmpty()) {
                context.getExecutionRouter().submitOrders(batch);
            }
        }

        @Override
        public void onExecutionReport(ExecutionReport report) {
            if (report == null) {
                return;
            }
            String st = report.status();
            boolean terminal = "FILLED".equalsIgnoreCase(st)
                    || "CANCELLED".equalsIgnoreCase(st)
                    || "CANCELED".equalsIgnoreCase(st)
                    || "REJECTED".equalsIgnoreCase(st)
                    || "EXPIRED".equalsIgnoreCase(st);
            if (!terminal) {
                return;
            }
            for (int s = 0; s < ladderLevels; s++) {
                if (slotIds[s].equals(report.clientOrderId())) {
                    slotIds[s] = "";
                    cancelPending[s] = false;
                    return;
                }
            }
        }
    }

    @Test
    @DisplayName("Scenario A (btc-updown-5m-1796880300 reproduction): DELETE returning 'already matched' or '{}' before /ws/user TRADE never drops fills or exceeds maxNetImbalanceShares=40")
    void ambiguousDeleteBeforeUserWsTradeNeverOrphansFillsOrExceedsImbalanceCap() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        book.setMarketTokenIds("UP-TOK", "DOWN-TOK");
        TradingStrategy strategy = new SyntheticCappedLadderStrategy(4, 10, 40);

        FastSpotMicroIndicator fastMicro = new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults());
        CoreTradingEngine engine = new CoreTradingEngine(
                book,
                List.of(
                        new SpotTwapIndicator(),
                        fastMicro,
                        new SpotVolatilityIndicator(SpotVolatilityIndicatorConfig.defaults(), fastMicro),
                        new SpotFlowToxicityIndicator(SpotFlowToxicityIndicatorConfig.defaults())),
                strategy,
                "BTCUSDT",
                2_500.0);

        // Fast 34ms DELETE RTT (7+20+7) vs slow 442ms /ws/user TRADE push lag (7+435) — the exact race that caused 7,945 live orphans!
        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 100L, 20L, 435L);
        PriorityQueue<ScheduledEvent> pq = new PriorityQueue<>(
                Comparator.comparingLong(ScheduledEvent::tsMs).thenComparingLong(ScheduledEvent::seq));
        long[] seq = {0L};
        sim.bind((ts, act) -> pq.add(new ScheduledEvent(ts, ++seq[0], act)), engine::onExecutionReport);
        engine.setExecutionGateway(sim);

        long cStartSec = 1_796_880_300L;
        long cStartMs = cStartSec * 1_000L;
        engine.beginCandleCycle(cStartSec, cStartSec + 300L, 100_000.0, "UP-TOK", "DOWN-TOK", true);
        engine.applyAuthoritativeTargetPrice(cStartSec, 100_000.0, cStartMs);

        long t0 = cStartMs + 10_000L;
        setTwoSidedBook(book, t0, 4800, 5200, 10.0);
        engine.onPolyBoltCryptoPrice(t0, "btcusd", "chainlink", 100_000.0, t0);
        engine.onCoinbaseUsdTrade(t0, 100_000.0, 0.4, true);
        engine.onBinanceUsdtTrade(t0, 100_000.0, 0.4, true);
        engine.onOrderBookUpdated(t0);
        drainUpTo(pq, engine, t0 + 100L);
        assertThat(sim.getRestingOrderCount()).isGreaterThanOrEqualTo(4);

        // Simulate 3 repeated adverse sweep + CEX crash waves (each sweeping down to 40c on UP while strategy tries to cancel 15ms later!)
        for (int wave = 0; wave < 3; wave++) {
            long tWave = t0 + 500L + wave * 600L;
            // Taker sweeps UP bids down to 40c on server at tWave (server matches all 40 UP shares; /ws/user TRADE delayed +450ms!)
            sim.onLastTrade(true, false, 4000, 200.0, tWave, tWave);
            // 15ms later, CEX crashes -30 USD -> strategy urgently batch-cancels UP ladder (DELETE returns "already matched" at +65ms!)
            engine.onBinanceUsdtTrade(tWave + 15L, 99_970.0 - wave * 5.0, 0.5, false);
            engine.onCoinbaseUsdTrade(tWave + 20L, 99_970.0 - wave * 5.0, 0.5, false);
            setTwoSidedBook(book, tWave + 100L, 4200, 4600, 10.0);
            drainUpTo(pq, engine, tWave + 250L);
            // Strategy tries to re-quote at +260ms (WHILE /ws/user TRADE is STILL in flight!) — slots are held in AWAITING_WS_RESOLUTION!
            engine.onOrderBookUpdated(tWave + 260L);
            drainUpTo(pq, engine, tWave + 550L);
        }

        drainUpTo(pq, engine, t0 + 5_000L);
        assertThat(sim.getProtocolCoordinator().getAmbiguousCancelCount()).isGreaterThan(0L);
        // Net UP shares MUST NEVER exceed maxNetImbalanceShares = 40.0 (zero orphaned fills!)
        assertThat(engine.getOpenShares(TradeDirection.UP)).isLessThanOrEqualTo(40.0 + 1e-6);
        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(40.0, within(1e-6));
    }

    @Test
    @DisplayName("Scenarios B, C, D & E: Partial fill before explicit cancel, post-expiry fill triggering REDEEM, 2s GET /data/order fallback without double-count, and FAILED revert")
    void handlesPartialPostCancelFillPostExpiryRedeemRestFallbackAndFailedRevert() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        book.setMarketTokenIds("UP-TOK", "DOWN-TOK");

        Map<String, WireCallbackHolder> pendingCancels = new LinkedHashMap<>();
        Map<String, ClobWireOrderState> serverOrderStates = new LinkedHashMap<>();
        List<String> redeemedCalls = new ArrayList<>();
        AtomicReference<ClobClientProtocolCoordinator> coordRef = new AtomicReference<>();

        ClobWireTransport mockTransport = new ClobWireTransport() {
            @Override
            public void submitOrder(ClobWireSubmitItem item, ClobWireProtocol.WireCallback<ClobWireOrderResult> callback) {
                String id = item.precomputedOrderId();
                serverOrderStates.put(id, new ClobWireOrderState(
                        id, "LIVE", item.normalizedShares(), 0.0, item.limitPriceMc() / 1_000.0));
                callback.onComplete(new ClobWireOrderResult(true, id, "live", 0L, 0L, ""),
                        null, item.submitTimestampMs() + 30L, 30L);
            }

            @Override
            public void submitOrders(List<ClobWireSubmitItem> items, ClobWireProtocol.WireCallback<List<ClobWireOrderResult>> callback) {
                List<ClobWireOrderResult> out = new ArrayList<>(items.size());
                for (ClobWireSubmitItem it : items) {
                    out.add(new ClobWireOrderResult(true, it.precomputedOrderId(), "live", 0L, 0L, ""));
                }
                callback.onComplete(out, null, items.getFirst().submitTimestampMs() + 30L, 30L);
            }

            @Override
            public void cancelOrder(
                    String instanceId, String clobOrderId, boolean earlyInFlight,
                    long requestTimestampMs, Object contextAttachment,
                    ClobWireProtocol.WireCallback<ClobWireCancelResult> callback) {
                pendingCancels.put(clobOrderId, new WireCallbackHolder(callback));
            }

            @Override
            public void cancelOrders(
                    String instanceId, List<String> clobOrderIds, Predicate<String> earlyOrderIdPredicate,
                    long requestTimestampMs, Object contextAttachment,
                    ClobWireProtocol.WireCallback<ClobWireCancelResult> callback) {
                for (String id : clobOrderIds) {
                    pendingCancels.put(id, new WireCallbackHolder(callback));
                }
            }

            @Override
            public void cancelAllOrders(long requestTimestampMs, ClobWireProtocol.WireCallback<ClobWireCancelResult> callback) {
                callback.onComplete(new ClobWireCancelResult(List.of(), Map.of()), null, requestTimestampMs + 20L, 20L);
            }

            @Override
            public void queryOrderState(
                    String instanceId, String clobOrderId, long queryTsMs,
                    BiConsumer<Optional<ClobWireOrderState>, Throwable> callback) {
                callback.accept(Optional.ofNullable(serverOrderStates.get(clobOrderId)), null);
            }
        };

        NoopStrategy noopStrategy = new NoopStrategy();
        CoreTradingEngine engine = new CoreTradingEngine(
                book, List.of(new SpotTwapIndicator()), noopStrategy, "BTCUSDT", 1_000.0);
        ClobClientProtocolCoordinator coordinator = new ClobClientProtocolCoordinator(
                mockTransport,
                (instId, report, ts, rtt) -> engine.onExecutionReport(report, ts, rtt),
                null,
                2_000L);
        coordRef.set(coordinator);

        engine.setExecutionGateway(new OrderExecutionGateway() {
            private long seq = 0L;

            @Override
            public void executeOrder(
                    OrderCommand command, TradeDirection side, boolean isBuy,
                    int limitPriceMc, double normalizedShares, long submitTimestampMs) {
                String preId = "0xord-" + (++seq);
                coordinator.registerQueuedSubmit("inst-1", command, side, isBuy, limitPriceMc, normalizedShares, null);
                ClobWireSubmitItem item = new ClobWireSubmitItem(
                        "inst-1", command, side, isBuy, limitPriceMc, normalizedShares,
                        submitTimestampMs, "UP-TOK", preId, null);
                if (!coordinator.tryShortCircuitOrPublishPrecomputedId(item, submitTimestampMs)) {
                    coordinator.dispatchPreparedSubmit(item);
                }
            }

            @Override
            public void cancelOrder(String clientOrderId, String clobOrderId, long cancelTimestampMs) {
                coordinator.flagCancelRequested(clientOrderId);
                coordinator.cancelOrder("inst-1", clientOrderId, clobOrderId, cancelTimestampMs, null);
            }

            @Override
            public void cancelAllOrders(List<String> clientOrderIds, List<String> clobOrderIds, long timestampMs) {
                coordinator.retireActiveOrdersOnRollover();
            }

            @Override
            public boolean supportsLivePositionSettlement() {
                return true;
            }

            @Override
            public void scheduleRedeemPositions(long settledCandleStartSec, double expectedPayoutUsd, long resolutionTimestampMs) {
                redeemedCalls.add(settledCandleStartSec + ":" + expectedPayoutUsd);
            }
        });

        long c1Sec = 1_796_850_900L;
        long c1Ms = c1Sec * 1_000L;
        engine.beginCandleCycle(c1Sec, c1Sec + 300L, 100_000.0, "UP-TOK", "DOWN-TOK", true);
        setTwoSidedBook(book, c1Ms + 1_000L, 4800, 5200, 50.0);

        // --- Scenario B: Partial fill (4 of 10 sh) matched right before DELETE explicitly cancels remaining 6 sh ---
        engine.setCurrentClockMs(c1Ms + 2_000L);
        noopStrategy.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "ord-partial", "mkt", "UP-TOK", Timeframe.FIVE_MINUTES,
                "BUY", BigDecimal.valueOf(0.48), BigDecimal.valueOf(10), OrderType.GTC_POST_ONLY));
        assertThat(engine.getOpenOrders()).hasSize(1);

        engine.setCurrentClockMs(c1Ms + 2_100L);
        noopStrategy.ctx.getExecutionRouter().cancelOrder("ord-partial");
        // Explicit "canceled: [0xord-1]" arrives at +2,150ms BEFORE /ws/user TRADE for the 4 matched shares!
        pendingCancels.remove("0xord-1").callback().onComplete(
                new ClobWireCancelResult(List.of("0xord-1"), Map.of()), null, c1Ms + 2_150L, 50L);
        assertThat(engine.getOpenOrders()).isEmpty();
        assertThat(engine.getOpenShares(TradeDirection.UP)).isZero();

        // Late /ws/user TRADE for 4.0 shares arrives at +2,400ms -> booked via retainedByNormClobId + recentlyClosedOrders!
        coordinator.onUserTradeEvent(new ClobWireUserTradeEvent(
                "tr-b1", "0xord-1", "UP-TOK", true, true, 0.48, 4.0, 0, "MATCHED", c1Ms + 2_400L));
        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(4.0, within(1e-6));
        assertThat(engine.getLatePostCancelFills()).isEqualTo(1L);

        // Duplicate MINED / CONFIRMED for same tradeId MUST NOT double-count, while FAILED reverts and re-MATCHED restores!
        coordinator.onUserTradeEvent(new ClobWireUserTradeEvent(
                "tr-b1", "0xord-1", "UP-TOK", true, true, 0.48, 4.0, 0, "CONFIRMED", c1Ms + 2_600L));
        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(4.0, within(1e-6));

        coordinator.onUserTradeEvent(new ClobWireUserTradeEvent(
                "tr-b2-revert", "0xord-1", "UP-TOK", true, true, 0.48, 2.0, 0, "MATCHED", c1Ms + 2_700L));
        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(6.0, within(1e-6));
        coordinator.onUserTradeEvent(new ClobWireUserTradeEvent(
                "tr-b2-revert", "0xord-1", "UP-TOK", true, true, 0.48, 2.0, 0, "FAILED", c1Ms + 2_800L));
        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(4.0, within(1e-6));

        // --- Scenario D: Ambiguous empty "{}" DELETE + lost /ws/user frame -> 2,000ms GET /data/order fallback + delayed /ws/user dedup ---
        engine.setCurrentClockMs(c1Ms + 5_000L);
        noopStrategy.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "ord-fallback", "mkt", "UP-TOK", Timeframe.FIVE_MINUTES,
                "BUY", BigDecimal.valueOf(0.47), BigDecimal.valueOf(10), OrderType.GTC_POST_ONLY));
        engine.setCurrentClockMs(c1Ms + 5_100L);
        noopStrategy.ctx.getExecutionRouter().cancelOrder("ord-fallback");
        // Empty "{}" response (not_canceled omitted!) -> AWAITING_WS_RESOLUTION
        pendingCancels.remove("0xord-2").callback().onComplete(
                new ClobWireCancelResult(List.of(), Map.of()), null, c1Ms + 5_150L, 50L);
        assertThat(engine.getOpenOrders()).hasSize(1);
        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(4.0, within(1e-6));

        // Server actually matched 6.0 shares and cancelled 4.0 shares, /ws/user dropped!
        serverOrderStates.put("0xord-2", new ClobWireOrderState("0xord-2", "CANCELED", 10.0, 6.0, 0.47));
        coordinator.sweepExpiredAmbiguousCancels(c1Ms + 7_200L);
        assertThat(coordinator.getRestFallbackResolvedCount()).isEqualTo(1L);
        assertThat(engine.getOpenOrders()).isEmpty();
        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(10.0, within(1e-6));

        // 3 seconds later, delayed /ws/user TRADE for those 6.0 shares finally arrives -> absorbed with ZERO double-counting!
        coordinator.onUserTradeEvent(new ClobWireUserTradeEvent(
                "tr-d1", "0xord-2", "UP-TOK", true, true, 0.47, 6.0, 0, "CONFIRMED", c1Ms + 10_200L));
        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(10.0, within(1e-6));

        // --- Scenario C (btc-updown-5m-1796850900 reproduction): Late winning /ws/user TRADE arriving AFTER resolveCandle ---
        // Test BOTH sub-cases: (C1) arriving BETWEEN resolveCandle and beginCandleCycle (activeCandleStartSec still == c1Sec!),
        // and (C2) arriving AFTER beginCandleCycle rolled into c2Sec!
        engine.setCurrentClockMs(c1Ms + 295_000L);
        noopStrategy.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "ord-late-between", "mkt", "UP-TOK", Timeframe.FIVE_MINUTES,
                "BUY", BigDecimal.valueOf(0.46), BigDecimal.valueOf(5), OrderType.GTC_POST_ONLY));
        noopStrategy.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "ord-late-expiry", "mkt", "UP-TOK", Timeframe.FIVE_MINUTES,
                "BUY", BigDecimal.valueOf(0.46), BigDecimal.valueOf(10), OrderType.GTC_POST_ONLY));

        // Resolve candle c1Sec as UP winner BEFORE 0xord-3 or 0xord-4 /ws/user TRADEs arrive!
        List<TradeRecord> initialSettled = engine.resolveCandle(TradeDirection.UP, 100_050.0, c1Ms + 300_000L);
        assertThat(initialSettled).hasSize(2);
        assertThat(redeemedCalls).containsExactly(c1Sec + ":10.0");

        // (C1) Arrive BEFORE beginCandleCycle(c2Sec): must settle immediately & schedule REDEEM with ZERO leakage into openPositions!
        coordinator.onUserTradeEvent(new ClobWireUserTradeEvent(
                "tr-c1-between", "0xord-3", "UP-TOK", true, true, 0.46, 5.0, 0, "MATCHED", c1Ms + 300_050L));
        assertThat(engine.getOpenShares(TradeDirection.UP)).isZero();
        assertThat(engine.getCompletedTradesHistory()).hasSize(3);
        assertThat(redeemedCalls).containsExactly(c1Sec + ":10.0", c1Sec + ":5.0");

        // (C2) Roll into next candle c2Sec, THEN 500ms after c1 expiry the winning /ws/user TRADE for 0xord-4 (10 sh) arrives!
        long c2Sec = c1Sec + 300L;
        engine.beginCandleCycle(c2Sec, c2Sec + 300L, 100_050.0, "UP-TOK-2", "DOWN-TOK-2", true);
        coordinator.onUserTradeEvent(new ClobWireUserTradeEvent(
                "tr-c1-late", "0xord-4", "UP-TOK", true, true, 0.46, 10.0, 0, "MATCHED", c1Ms + 300_500L));

        // Immediate post-expiry settlement + immediate REDEEM scheduled for c1Sec (zero stranded CTF tokens, zero leakage into c2Sec!)
        assertThat(engine.getOpenShares(TradeDirection.UP)).isZero();
        assertThat(engine.getCompletedTradesHistory()).hasSize(4);
        assertThat(redeemedCalls).containsExactly(c1Sec + ":10.0", c1Sec + ":5.0", c1Sec + ":10.0");

        // --- Backstop transient CANCEL_REJECTED recovery: clears backstopCancelDispatched so subsequent retry succeeds! ---
        setTwoSidedBook(book, c2Sec * 1_000L + 1_000L, 4800, 5200, 50.0);
        AtomicReference<ClobWireProtocol.WireCallback<ClobWireOrderResult>> delayedPostCb = new AtomicReference<>();
        ClobWireTransport backstopTransport = new ClobWireTransport() {
            @Override
            public void submitOrder(ClobWireSubmitItem item, ClobWireProtocol.WireCallback<ClobWireOrderResult> cb) {
                delayedPostCb.set(cb);
            }

            @Override
            public void submitOrders(List<ClobWireSubmitItem> items, ClobWireProtocol.WireCallback<List<ClobWireOrderResult>> cb) {
            }

            @Override
            public void cancelOrder(String inst, String clobId, boolean early, long reqTs, Object att,
                                    ClobWireProtocol.WireCallback<ClobWireCancelResult> cb) {
                pendingCancels.put(clobId, new WireCallbackHolder(cb));
            }

            @Override
            public void cancelOrders(String inst, List<String> ids, Predicate<String> early, long reqTs, Object att,
                                     ClobWireProtocol.WireCallback<ClobWireCancelResult> cb) {
            }

            @Override
            public void cancelAllOrders(long reqTs, ClobWireProtocol.WireCallback<ClobWireCancelResult> cb) {
            }

            @Override
            public void queryOrderState(String inst, String clobId, long ts,
                                        BiConsumer<Optional<ClobWireOrderState>, Throwable> cb) {
                cb.accept(Optional.empty(), null);
            }
        };
        List<String> backstopReports = new ArrayList<>();
        ClobClientProtocolCoordinator bsCoord = new ClobClientProtocolCoordinator(
                backstopTransport,
                (inst, rep, ts, rtt) -> backstopReports.add(rep.status()),
                null,
                2_000L);
        OrderCommand bsCmd = new OrderCommand(
                "bs-retry-1", "mkt", "UP-TOK-2", Timeframe.FIVE_MINUTES,
                "BUY", BigDecimal.valueOf(0.45), BigDecimal.valueOf(10), OrderType.GTC_POST_ONLY);
        bsCoord.registerQueuedSubmit("inst-1", bsCmd, TradeDirection.UP, true, 450, 10.0, null);
        ClobWireSubmitItem bsItem = new ClobWireSubmitItem(
                "inst-1", bsCmd, TradeDirection.UP, true, 450, 10.0, 5_000L, "UP-TOK-2", "0xbs-1", null);
        bsCoord.tryShortCircuitOrPublishPrecomputedId(bsItem, 5_000L);
        bsCoord.dispatchPreparedSubmit(bsItem);

        // Overlapped early DELETE misses ("order can't be found") before POST lands
        bsCoord.flagCancelRequested("bs-retry-1");
        bsCoord.cancelOrder("inst-1", "bs-retry-1", "", 5_010L, null);
        pendingCancels.remove("0xbs-1").callback().onComplete(
                new ClobWireCancelResult(List.of(), Map.of("0xbs-1", "order can't be found")), null, 5_030L, 20L);
        // POST lands "live" -> triggers backstop DELETE
        delayedPostCb.get().onComplete(new ClobWireOrderResult(true, "0xbs-1", "live", 0L, 0L, ""), null, 5_040L, 40L);
        assertThat(pendingCancels).containsKey("0xbs-1");
        // Backstop DELETE fails transiently with transport error -> emits CANCEL_REJECTED and clears backstopCancelDispatched!
        pendingCancels.remove("0xbs-1").callback().onComplete(
                null, new IllegalStateException("Transient HTTP 503"), 5_070L, 30L);
        assertThat(backstopReports).containsExactly("NEW", "CANCEL_REJECTED");

        // Subsequent retry cancel MUST dispatch a fresh DELETE and complete CANCELLED!
        bsCoord.cancelOrder("inst-1", "bs-retry-1", "", 5_080L, null);
        assertThat(pendingCancels).containsKey("0xbs-1");
        pendingCancels.remove("0xbs-1").callback().onComplete(
                new ClobWireCancelResult(List.of("0xbs-1"), Map.of()), null, 5_110L, 30L);
        assertThat(backstopReports).containsExactly("NEW", "CANCEL_REJECTED", "CANCELLED");
    }

    @Test
    @DisplayName("Scenario E: Exact ExecutionReport sequence parity between SimulatedClobExecutionEngine Server Stub and Live ClobWireTransport")
    void exactReportParityBetweenSimulatedServerStubAndLiveTransport() {
        List<String> simSeq = runAmbiguousCancelSequenceOnSimulator();
        List<String> liveSeq = runAmbiguousCancelSequenceOnLiveWireTransport();
        assertThat(simSeq).containsExactly("NEW:0.0", "FILLED:10.0");
        assertThat(liveSeq).isEqualTo(simSeq);
    }

    @Test
    @DisplayName("Pre-send short-circuit CANCELLED must report rttMs = -1L instead of fake 0ms HTTP RTT")
    void preSendShortCircuitCancelReportsNegativeRttMs() {
        List<Long> observedRtts = new ArrayList<>();
        List<String> statuses = new ArrayList<>();
        ClobWireTransport noopTransport = new ClobWireTransport() {
            @Override
            public void submitOrder(ClobWireSubmitItem item, ClobWireProtocol.WireCallback<ClobWireOrderResult> cb) {
            }

            @Override
            public void submitOrders(List<ClobWireSubmitItem> items, ClobWireProtocol.WireCallback<List<ClobWireOrderResult>> cb) {
            }

            @Override
            public void cancelOrder(String inst, String clobId, boolean early, long reqTs, Object att,
                                    ClobWireProtocol.WireCallback<ClobWireCancelResult> cb) {
            }

            @Override
            public void cancelOrders(String inst, List<String> ids, Predicate<String> early, long reqTs, Object att,
                                     ClobWireProtocol.WireCallback<ClobWireCancelResult> cb) {
            }

            @Override
            public void cancelAllOrders(long reqTs, ClobWireProtocol.WireCallback<ClobWireCancelResult> cb) {
            }

            @Override
            public void queryOrderState(String inst, String clobId, long ts,
                                        BiConsumer<Optional<ClobWireOrderState>, Throwable> cb) {
            }
        };
        ClobClientProtocolCoordinator coord = new ClobClientProtocolCoordinator(
                noopTransport,
                (inst, rep, ts, rtt) -> {
                    statuses.add(rep.status());
                    observedRtts.add(rtt);
                },
                null,
                2_000L);

        // 1. tryShortCircuitBeforeSend
        OrderCommand cmd1 = new OrderCommand(
                "sc-1", "mkt", "UP-TOK", Timeframe.FIVE_MINUTES,
                "BUY", BigDecimal.valueOf(0.45), BigDecimal.valueOf(10), OrderType.GTC_POST_ONLY);
        coord.registerQueuedSubmit("inst-1", cmd1, TradeDirection.UP, true, 450, 10.0, null);
        coord.flagCancelRequested("sc-1");
        assertThat(coord.tryShortCircuitBeforeSend("sc-1", 1_000L)).isTrue();

        // 2. tryShortCircuitOrPublishPrecomputedId
        OrderCommand cmd2 = new OrderCommand(
                "sc-2", "mkt", "UP-TOK", Timeframe.FIVE_MINUTES,
                "BUY", BigDecimal.valueOf(0.45), BigDecimal.valueOf(10), OrderType.GTC_POST_ONLY);
        coord.registerQueuedSubmit("inst-1", cmd2, TradeDirection.UP, true, 450, 10.0, null);
        coord.flagCancelRequested("sc-2");
        ClobWireSubmitItem item2 = new ClobWireSubmitItem(
                "inst-1", cmd2, TradeDirection.UP, true, 450, 10.0, 2_000L, "UP-TOK", "0xpre-2", null);
        assertThat(coord.tryShortCircuitOrPublishPrecomputedId(item2, 2_000L)).isTrue();

        assertThat(statuses).containsExactly("CANCELLED", "CANCELLED");
        assertThat(observedRtts).containsExactly(-1L, -1L);
    }

    private static List<String> runAmbiguousCancelSequenceOnSimulator() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        book.setMarketTokenIds("UP-TOK", "DOWN-TOK");
        setTwoSidedBook(book, 1_000L, 4800, 5200, 0.0);
        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 100L, 20L, 300L);
        PriorityQueue<ScheduledEvent> pq = new PriorityQueue<>(
                Comparator.comparingLong(ScheduledEvent::tsMs).thenComparingLong(ScheduledEvent::seq));
        long[] seq = {0L};
        List<String> out = new ArrayList<>();
        sim.bind((ts, act) -> pq.add(new ScheduledEvent(ts, ++seq[0], act)),
                (rep, ts, rtt) -> out.add(rep.status() + ":" + rep.executedSize().doubleValue()));

        OrderCommand cmd = new OrderCommand(
                "parity-1", "mkt", "UP-TOK", Timeframe.FIVE_MINUTES,
                "BUY", BigDecimal.valueOf(0.48), BigDecimal.valueOf(10), OrderType.GTC_POST_ONLY);
        sim.executeOrder(cmd, TradeDirection.UP, true, 480, 10.0, 1_000L);
        while (!pq.isEmpty() && pq.peek().tsMs() <= 1_100L) {
            pq.poll().action().run();
        }
        // Match on server at 1,200ms, cancel at 1,210ms (returns "already matched" at 1,245ms, /ws/user TRADE arrives at 1,515ms)
        sim.onLastTrade(true, false, 4800, 15.0, 1_200L, 1_200L);
        sim.cancelOrder("parity-1", "", 1_210L);
        while (!pq.isEmpty() && pq.peek().tsMs() <= 2_000L) {
            pq.poll().action().run();
        }
        return out;
    }

    private static List<String> runAmbiguousCancelSequenceOnLiveWireTransport() {
        List<String> out = new ArrayList<>();
        AtomicReference<ClobWireProtocol.WireCallback<ClobWireCancelResult>> cancelCb = new AtomicReference<>();
        ClobWireTransport liveMock = new ClobWireTransport() {
            @Override
            public void submitOrder(ClobWireSubmitItem item, ClobWireProtocol.WireCallback<ClobWireOrderResult> cb) {
                cb.onComplete(new ClobWireOrderResult(true, item.precomputedOrderId(), "live", 0L, 0L, ""),
                        null, 1_035L, 35L);
            }

            @Override
            public void submitOrders(List<ClobWireSubmitItem> items, ClobWireProtocol.WireCallback<List<ClobWireOrderResult>> cb) {
            }

            @Override
            public void cancelOrder(String inst, String clobId, boolean early, long reqTs, Object att,
                                    ClobWireProtocol.WireCallback<ClobWireCancelResult> cb) {
                cancelCb.set(cb);
            }

            @Override
            public void cancelOrders(String inst, List<String> ids, Predicate<String> early, long reqTs, Object att,
                                     ClobWireProtocol.WireCallback<ClobWireCancelResult> cb) {
            }

            @Override
            public void cancelAllOrders(long reqTs, ClobWireProtocol.WireCallback<ClobWireCancelResult> cb) {
            }

            @Override
            public void queryOrderState(String inst, String clobId, long ts,
                                        BiConsumer<Optional<ClobWireOrderState>, Throwable> cb) {
                cb.accept(Optional.empty(), null);
            }
        };
        ClobClientProtocolCoordinator coord = new ClobClientProtocolCoordinator(
                liveMock,
                (inst, rep, ts, rtt) -> out.add(rep.status() + ":" + rep.executedSize().doubleValue()),
                null, 2_000L);
        OrderCommand cmd = new OrderCommand(
                "parity-1", "mkt", "UP-TOK", Timeframe.FIVE_MINUTES,
                "BUY", BigDecimal.valueOf(0.48), BigDecimal.valueOf(10), OrderType.GTC_POST_ONLY);
        coord.registerQueuedSubmit("LIVE", cmd, TradeDirection.UP, true, 480, 10.0, null);
        ClobWireSubmitItem item = new ClobWireSubmitItem(
                "LIVE", cmd, TradeDirection.UP, true, 480, 10.0, 1_000L, "UP-TOK", "0xlive-1", null);
        coord.tryShortCircuitOrPublishPrecomputedId(item, 1_000L);
        coord.dispatchPreparedSubmit(item);

        coord.flagCancelRequested("parity-1");
        coord.cancelOrder("LIVE", "parity-1", "0xlive-1", 1_210L, null);
        cancelCb.get().onComplete(new ClobWireCancelResult(
                List.of(), Map.of("0xlive-1", "order can't be found - already canceled or matched")),
                null, 1_245L, 35L);
        coord.onUserTradeEvent(new ClobWireUserTradeEvent(
                "tr-p1", "0xlive-1", "UP-TOK", true, true, 0.48, 10.0, 0, "MATCHED", 1_515L));
        return out;
    }

    private record WireCallbackHolder(ClobWireProtocol.WireCallback<ClobWireCancelResult> callback) {
    }

    private static final class NoopStrategy implements TradingStrategy {
        StrategyContext ctx;

        @Override
        public String getName() {
            return "NoopProtoStrategy";
        }

        @Override
        public void init(StrategyContext context) {
            this.ctx = context;
        }

        @Override
        public void onExecutionReport(ExecutionReport report) {
        }
    }

    private static void drainUpTo(PriorityQueue<ScheduledEvent> pq, CoreTradingEngine engine, long upToMs) {
        while (!pq.isEmpty() && pq.peek().tsMs() <= upToMs) {
            ScheduledEvent ev = pq.poll();
            engine.setCurrentClockMs(ev.tsMs());
            ev.action().run();
        }
    }

    private static void setTwoSidedBook(PolymarketOrderBook book, long tsMs, int upBidTick, int upAskTick, double peerDepth) {
        book.updateObservedLatency(tsMs, tsMs);
        book.tryAcceptServerTimestamp(true, tsMs);
        book.clearSideForSnapshot(true);
        for (int r = 0; r < 5; r++) {
            book.setSnapshotLevel(true, true, upBidTick - r * 100, peerDepth);
        }
        double askDepth = Math.max(10.0, peerDepth);
        book.setSnapshotLevel(true, false, upAskTick, askDepth);
        book.finishBookSnapshot(true, tsMs);

        int downBidTick = 10_000 - upAskTick;
        int downAskTick = 10_000 - upBidTick;
        book.tryAcceptServerTimestamp(false, tsMs);
        book.clearSideForSnapshot(false);
        book.setSnapshotLevel(false, true, downBidTick, askDepth);
        for (int r = 0; r < 5; r++) {
            book.setSnapshotLevel(false, false, downAskTick + r * 100, peerDepth);
        }
        book.finishBookSnapshot(false, tsMs);
    }
}
