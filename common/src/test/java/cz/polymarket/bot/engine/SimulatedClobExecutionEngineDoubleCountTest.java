package cz.polymarket.bot.engine;

import cz.polymarket.bot.domain.Timeframe;
import cz.polymarket.bot.engine.SimulatedClobExecutionEngine.HistoricalMakerFillMode;
import cz.polymarket.bot.orderbook.PolymarketOrderBook;
import cz.polymarket.bot.strategy.ExecutionReport;
import cz.polymarket.bot.strategy.OrderCommand;
import cz.polymarket.bot.strategy.OrderType;
import cz.polymarket.bot.strategy.TradeDirection;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

class SimulatedClobExecutionEngineDoubleCountTest {

    private static PolymarketOrderBook createBookWithQueue100At48c(long tsMs, long serverTsMs) {
        PolymarketOrderBook book = new PolymarketOrderBook();
        book.setMarketTokenIds("UP-1", "DOWN-1");
        book.tryAcceptServerTimestamp(true, serverTsMs);
        book.tryAcceptServerTimestamp(false, serverTsMs);
        book.applyTickDelta(true, true, 4800, 100.0, tsMs);
        book.applyTickDelta(true, false, 5200, 100.0, tsMs);
        book.applyTickDelta(false, true, 4800, 100.0, tsMs);
        book.applyTickDelta(false, false, 5300, 100.0, tsMs);
        return book;
    }

    @Test
    @DisplayName("price_change (100->10) followed 5ms later by last_trade_price (90) must subtract 90 once and match reverse order")
    void shouldNeverDoubleCountQueueAheadRegardlessOfPriceChangeVsLastTradeOrder() {
        // Order A: price_change (100 -> 10) BEFORE last_trade_price (90) (41.17% of live CLOB trades)
        PolymarketOrderBook bookA = createBookWithQueue100At48c(900L, 890L);
        SimulatedClobExecutionEngine simA = new SimulatedClobExecutionEngine(bookA, 0L, 0L, 0L, 0L);
        List<ExecutionReport> reportsA = new ArrayList<>();
        simA.bind(null, (r, ts, rtt) -> reportsA.add(r));

        simA.executeOrder(new OrderCommand(
                "mk-a", "mkt", "UP-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.480"), new BigDecimal("20"), OrderType.GTC_POST_ONLY
        ), TradeDirection.UP, true, 480, 20.0, 950L);
        assertThat(reportsA).extracting(ExecutionReport::status).containsExactly("NEW");

        // 1) price_change drops 4800 from 100 -> 10 at t=1000ms
        bookA.tryAcceptServerTimestamp(true, 990L);
        bookA.applyTickDelta(true, true, 4800, 10.0, 1_000L);
        simA.onOrderBookMutated(1_000L);
        // 2) last_trade_price for the same 90-share trade arrives 5ms later at t=1005ms
        simA.onLastTrade(true, false, 4800, 90.0, 1_005L, 1_005L);
        // Zero false fills! Queue ahead must now be exactly 10 shares!
        assertThat(reportsA).hasSize(1);
        assertThat(simA.getRestingOrderCount()).isEqualTo(1);

        // Next 25-share trade consumes remaining 10 queue + fills exactly 15 shares!
        simA.onLastTrade(true, false, 4800, 25.0, 1_100L, 1_100L);
        assertThat(reportsA).hasSize(2);
        assertThat(reportsA.getLast().status()).isEqualTo("PARTIALLY_FILLED");
        assertThat(reportsA.getLast().executedSize().doubleValue()).isCloseTo(15.0, within(1e-9));

        // Order B: last_trade_price (90) BEFORE price_change (100 -> 10) (58.83% of live CLOB trades)
        PolymarketOrderBook bookB = createBookWithQueue100At48c(900L, 890L);
        SimulatedClobExecutionEngine simB = new SimulatedClobExecutionEngine(bookB, 0L, 0L, 0L, 0L);
        List<ExecutionReport> reportsB = new ArrayList<>();
        simB.bind(null, (r, ts, rtt) -> reportsB.add(r));

        simB.executeOrder(new OrderCommand(
                "mk-b", "mkt", "UP-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.480"), new BigDecimal("20"), OrderType.GTC_POST_ONLY
        ), TradeDirection.UP, true, 480, 20.0, 950L);

        simB.onLastTrade(true, false, 4800, 90.0, 1_000L, 1_000L);
        bookB.tryAcceptServerTimestamp(true, 990L);
        bookB.applyTickDelta(true, true, 4800, 10.0, 1_005L);
        simB.onOrderBookMutated(1_005L);
        assertThat(reportsB).hasSize(1);

        simB.onLastTrade(true, false, 4800, 25.0, 1_100L, 1_100L);
        assertThat(reportsB).hasSize(2);
        assertThat(reportsB.getLast().status()).isEqualTo("PARTIALLY_FILLED");
        assertThat(reportsB.getLast().executedSize().doubleValue()).isCloseTo(15.0, within(1e-9));
    }

    @Test
    @DisplayName("price_change (100->0) followed by 112-share last_trade_price fills exact 12 surplus shares")
    void shouldFillExactSurplusWhenLevelClearedBeforeLastTradeArrives() {
        PolymarketOrderBook book = createBookWithQueue100At48c(900L, 890L);
        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 0L, 0L, 0L, 0L);
        List<ExecutionReport> reports = new ArrayList<>();
        sim.bind(null, (r, ts, rtt) -> reports.add(r));

        sim.executeOrder(new OrderCommand(
                "mk-surplus", "mkt", "UP-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.480"), new BigDecimal("20"), OrderType.GTC_POST_ONLY
        ), TradeDirection.UP, true, 480, 20.0, 950L);

        book.tryAcceptServerTimestamp(true, 990L);
        book.applyTickDelta(true, true, 4800, 0.0, 1_000L);
        sim.onOrderBookMutated(1_000L);
        sim.onLastTrade(true, false, 4800, 112.0, 1_005L, 1_005L);

        assertThat(reports).hasSize(2);
        assertThat(reports.getLast().status()).isEqualTo("PARTIALLY_FILLED");
        assertThat(reports.getLast().executedSize().doubleValue()).isCloseTo(12.0, within(1e-9));
    }

    @Test
    @DisplayName("Should support both TRADE_CORRELATED_FIFO (both frame orders) and CONSERVATIVE_LOWER_BOUND for untyped ec=3")
    void shouldSimulateHistoricalUntypedLastTradesInBothModes() {
        // 1. TRADE_CORRELATED_FIFO: ignores pure cancel, advances/fills on ec=3 within +-25ms even when ec=2 arrives first!
        PolymarketOrderBook bookFifo = createBookWithQueue100At48c(900L, 890L);
        SimulatedClobExecutionEngine simFifo = new SimulatedClobExecutionEngine(bookFifo, 0L, 0L, 0L, 0L);
        List<ExecutionReport> fifoReports = new ArrayList<>();
        simFifo.bind(null, (r, ts, rtt) -> fifoReports.add(r));

        simFifo.executeOrder(new OrderCommand(
                "mk-hist-fifo", "mkt", "UP-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.480"), new BigDecimal("10"), OrderType.GTC_POST_ONLY
        ), TradeDirection.UP, true, 480, 10.0, 950L);

        // Trade 1 (ec=3 before ec=2): 60 shares traded at server_ts=1000 -> queueAhead 100 -> 40, no fill
        simFifo.onUntypedLastTradeTimestamp(1_000L, 1_012L);
        bookFifo.tryAcceptServerTimestamp(true, 1_002L);
        bookFifo.applyTickDelta(true, true, 4800, 40.0, 1_015L);
        simFifo.onOrderBookMutated(1_015L);
        assertThat(fifoReports).hasSize(1);

        // Pure maker cancellation (no ec=3 near server_ts=2000) drops 40 -> 15 -> must NOT fill!
        bookFifo.tryAcceptServerTimestamp(true, 2_000L);
        bookFifo.applyTickDelta(true, true, 4800, 15.0, 2_015L);
        simFifo.onOrderBookMutated(2_015L);
        assertThat(fifoReports).hasSize(1);

        // Trade 2a: clearing strictly the 15 peer shares ahead (15 -> 0) with NO deeper sweep has 0 surplus -> 0 phantom fills!
        bookFifo.applyTickDelta(true, true, 4700, 50.0, 2_500L);
        bookFifo.applyTickDelta(false, false, 5300, 50.0, 2_500L);
        simFifo.onOrderBookMutated(2_500L);

        bookFifo.tryAcceptServerTimestamp(true, 3_000L);
        bookFifo.applyTickDelta(true, true, 4800, 0.0, 3_010L);
        bookFifo.applyTickDelta(false, false, 5200, 0.0, 3_010L);
        simFifo.onOrderBookMutated(3_010L);
        // Same-sweep 1ms later depletes 4700 from 50 -> 40 (10 surplus shares -> clustered 15 + 10 = 25 shares total!)
        bookFifo.tryAcceptServerTimestamp(true, 3_001L);
        bookFifo.applyTickDelta(true, true, 4700, 40.0, 3_011L);
        bookFifo.applyTickDelta(false, false, 5300, 40.0, 3_011L);
        simFifo.onOrderBookMutated(3_011L);
        assertThat(fifoReports).hasSize(1);
        simFifo.onUntypedLastTradeTimestamp(3_025L, 3_035L);
        assertThat(fifoReports).hasSize(2);
        assertThat(fifoReports.getLast().status()).isEqualTo("FILLED");
        assertThat(fifoReports.getLast().executedSize().doubleValue()).isCloseTo(10.0, within(1e-9));

        // 2. CONSERVATIVE_LOWER_BOUND: touch (4800 == 4800) does NOT fill; strict cross (4700 < 4800) fills capped by depth & consumes book!
        PolymarketOrderBook bookLb = createBookWithQueue100At48c(900L, 890L);
        SimulatedClobExecutionEngine simLb = new SimulatedClobExecutionEngine(bookLb, 0L, 0L, 0L, 0L);
        simLb.setHistoricalMakerFillMode(HistoricalMakerFillMode.CONSERVATIVE_LOWER_BOUND);
        List<ExecutionReport> lbReports = new ArrayList<>();
        simLb.bind(null, (r, ts, rtt) -> lbReports.add(r));

        simLb.executeOrder(new OrderCommand(
                "mk-hist-lb", "mkt", "UP-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.480"), new BigDecimal("10"), OrderType.GTC_POST_ONLY
        ), TradeDirection.UP, true, 480, 10.0, 950L);

        // Bid sweep without strict ask cross -> no fill in CONSERVATIVE_LOWER_BOUND
        simLb.onUntypedLastTradeTimestamp(1_000L, 1_010L);
        bookLb.tryAcceptServerTimestamp(true, 1_000L);
        bookLb.applyTickDelta(true, true, 4800, 0.0, 1_012L);
        simLb.onOrderBookMutated(1_012L);
        assertThat(lbReports).hasSize(1);

        // Touch at 4800 (4800 == 4800) does NOT auto-fill passive maker order
        bookLb.tryAcceptServerTimestamp(true, 1_500L);
        bookLb.applyTickDelta(true, false, 4800, 50.0, 1_512L);
        simLb.onOrderBookMutated(1_512L);
        assertThat(lbReports).hasSize(1);

        // Strict cross at 4700 with only 6 shares -> fills exact 6 shares (PARTIALLY_FILLED) and consumes all 6 shares from book!
        bookLb.tryAcceptServerTimestamp(true, 1_600L);
        bookLb.applyTickDelta(true, false, 4700, 6.0, 1_612L);
        simLb.onOrderBookMutated(1_612L);
        assertThat(lbReports).hasSize(2);
        assertThat(lbReports.getLast().status()).isEqualTo("PARTIALLY_FILLED");
        assertThat(lbReports.getLast().executedSize().doubleValue()).isCloseTo(6.0, within(1e-9));
        assertThat(bookLb.getRestingDepthAtTick(true, false, 4700)).isCloseTo(0.0, within(1e-9));
    }

    @Test
    @DisplayName("Untyped historical mode must clamp queueAhead on pure cancellations so subsequent partial trades fill accurately")
    void shouldClampQueueAheadOnPureCancelInUntypedHistoricalMode() {
        PolymarketOrderBook book = createBookWithQueue100At48c(900L, 890L);
        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 0L, 0L, 0L, 0L);
        List<ExecutionReport> reports = new ArrayList<>();
        sim.bind(null, (r, ts, rtt) -> reports.add(r));

        // Activate untypedHistoricalMode via an early ec=3 print before our order rests
        sim.onUntypedLastTradeTimestamp(910L, 920L);

        sim.executeOrder(new OrderCommand(
                "mk-clamp-untyped", "mkt", "UP-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.480"), new BigDecimal("10"), OrderType.GTC_POST_ONLY
        ), TradeDirection.UP, true, 480, 10.0, 950L);
        assertThat(reports).hasSize(1);

        // 1) Pure maker cancellation drops 4800 from 100 -> 10 sh (no ec=3) -> queueAhead must clamp to 10 sh without filling!
        book.tryAcceptServerTimestamp(true, 1_500L);
        book.applyTickDelta(true, true, 4800, 10.0, 1_512L);
        sim.onOrderBookMutated(1_512L);
        assertThat(reports).hasSize(1);

        // 2) Another maker joins behind us (+50 sh -> 60 sh total depth at 4800); our queueAhead remains 10 sh
        book.tryAcceptServerTimestamp(true, 2_000L);
        book.applyTickDelta(true, true, 4800, 60.0, 2_012L);
        sim.onOrderBookMutated(2_012L);
        assertThat(reports).hasSize(1);

        // 3) Trade of 25 sh (60 -> 35 sh, ec=2 before ec=3) consumes 10 queueAhead + fills all 10 resting shares!
        book.tryAcceptServerTimestamp(true, 3_000L);
        book.applyTickDelta(true, true, 4800, 35.0, 3_010L);
        sim.onOrderBookMutated(3_010L);
        assertThat(reports).hasSize(1);
        sim.onUntypedLastTradeTimestamp(3_005L, 3_015L);
        assertThat(reports).hasSize(2);
        assertThat(reports.getLast().status()).isEqualTo("FILLED");
        assertThat(reports.getLast().executedSize().doubleValue()).isCloseTo(10.0, within(1e-9));
    }

    @Test
    @DisplayName("Large maker clip must never fabricate shares on shallow L2 cross-through and must deplete opposite book")
    void shouldCapLargeMakerClipAtActualCrossThroughDepthAndDepleteOrderBook() {
        PolymarketOrderBook book = createBookWithQueue100At48c(900L, 890L);
        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 0L, 0L, 0L, 0L);
        List<ExecutionReport> reports = new ArrayList<>();
        sim.bind(null, (r, ts, rtt) -> reports.add(r));

        // Large 200-share maker bid @ 0.49 + second 100-share bid @ 0.48
        sim.executeOrder(new OrderCommand(
                "big-49", "mkt", "UP-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.490"), new BigDecimal("200"), OrderType.GTC_POST_ONLY
        ), TradeDirection.UP, true, 490, 200.0, 950L);
        sim.executeOrder(new OrderCommand(
                "big-48", "mkt", "UP-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.480"), new BigDecimal("100"), OrderType.GTC_POST_ONLY
        ), TradeDirection.UP, true, 480, 100.0, 951L);

        // Shallow ask steps down to 0.47 with only 12 shares -> ONLY top-priority 0.49 gets 12 shares; 0.48 gets 0!
        book.applyTickDelta(true, false, 4700, 12.0, 1_000L);
        sim.onOrderBookMutated(1_000L);

        assertThat(reports).hasSize(3);
        assertThat(reports.getLast().clientOrderId()).isEqualTo("big-49");
        assertThat(reports.getLast().status()).isEqualTo("PARTIALLY_FILLED");
        assertThat(reports.getLast().executedSize().doubleValue()).isCloseTo(12.0, within(1e-9));
        assertThat(book.getRestingDepthAtTick(true, false, 4700)).isCloseTo(0.0, within(1e-9));
        assertThat(sim.getRestingOrderCount()).isEqualTo(2);

        // Immediate follow-up book mutation repeating raw 12 @ 0.47 must NOT fill again (already consumed!)
        book.clearSideForSnapshot(true);
        book.setSnapshotLevel(true, false, 4700, 12.0);
        book.setSnapshotLevel(true, false, 5200, 100.0);
        book.finishBookSnapshot(true, 1_050L);
        sim.onOrderBookMutated(1_050L);
        assertThat(reports).hasSize(3);
    }

    @Test
    @DisplayName("Segmented FIFO queue must preserve peer gaps between own orders and share single aggressor volume budget")
    void shouldPreserveSegmentedFifoAndSharedAggressorBudgetAcrossMultipleOwnOrders() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        book.setMarketTokenIds("UP-1", "DOWN-1");
        book.applyTickDelta(true, true, 4900, 30.0, 900L);
        book.applyTickDelta(true, true, 4800, 50.0, 900L);
        book.applyTickDelta(true, false, 5200, 100.0, 900L);

        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 0L, 0L, 0L, 0L);
        List<ExecutionReport> reports = new ArrayList<>();
        sim.bind(null, (r, ts, rtt) -> reports.add(r));

        // 1. Order A (100 sh @ 0.49) arrives behind 30 peers
        sim.executeOrder(new OrderCommand(
                "ord-a", "mkt", "UP-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.490"), new BigDecimal("100"), OrderType.GTC_POST_ONLY
        ), TradeDirection.UP, true, 490, 100.0, 950L);

        // 2. Peer adds 40 shares BEHIND Order A (total peer depth 70 @ 0.49)
        book.applyTickDelta(true, true, 4900, 70.0, 960L);
        sim.onOrderBookMutated(960L);

        // 3. Order B (100 sh @ 0.49) arrives behind (30 peers + Order A 100 + 40 middle peers)
        //    Order C (100 sh @ 0.48) sits 1 tick lower
        sim.executeOrder(new OrderCommand(
                "ord-b", "mkt", "UP-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.490"), new BigDecimal("100"), OrderType.GTC_POST_ONLY
        ), TradeDirection.UP, true, 490, 100.0, 970L);
        sim.executeOrder(new OrderCommand(
                "ord-c", "mkt", "UP-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.480"), new BigDecimal("100"), OrderType.GTC_POST_ONLY
        ), TradeDirection.UP, true, 480, 100.0, 971L);

        // 4. Single 100-share SELL aggressor down to 0.48:
        //    30 consumes front peers -> 70 partially fills Order A -> budget exhausted! Order B and Order C get 0!
        sim.onLastTrade(true, false, 4800, 100.0, 1_000L, 1_000L);
        assertThat(reports).hasSize(4);
        assertThat(reports.getLast().clientOrderId()).isEqualTo("ord-a");
        assertThat(reports.getLast().status()).isEqualTo("PARTIALLY_FILLED");
        assertThat(reports.getLast().executedSize().doubleValue()).isCloseTo(70.0, within(1e-9));

        // 5. Next 90-share SELL aggressor @ 0.49:
        //    30 finishes Order A -> 40 consumes middle peer gap -> 20 partially fills Order B!
        sim.onLastTrade(true, false, 4900, 90.0, 1_100L, 1_100L);
        assertThat(reports).hasSize(6);
        assertThat(reports.get(4).clientOrderId()).isEqualTo("ord-a");
        assertThat(reports.get(4).status()).isEqualTo("FILLED");
        assertThat(reports.get(4).executedSize().doubleValue()).isCloseTo(30.0, within(1e-9));
        assertThat(reports.get(5).clientOrderId()).isEqualTo("ord-b");
        assertThat(reports.get(5).status()).isEqualTo("PARTIALLY_FILLED");
        assertThat(reports.get(5).executedSize().doubleValue()).isCloseTo(20.0, within(1e-9));
    }

    @Test
    @DisplayName("Pro-rata peer cancel and 150ms clamp deduplication must yield identical FIFO queue in both arrival orders")
    void shouldApplyProRataPeerCancelAndDeduplicate150MsLagInBothOrders() {
        // Case A: price_change (200 -> 140) arrives 90ms BEFORE last_trade_price (60) with 100 front + 100 tail peers
        PolymarketOrderBook bookA = new PolymarketOrderBook();
        bookA.applyTickDelta(true, true, 4800, 100.0, 900L);
        bookA.applyTickDelta(true, false, 5200, 100.0, 900L);
        SimulatedClobExecutionEngine simA = new SimulatedClobExecutionEngine(bookA, 0L, 0L, 0L, 0L);
        List<ExecutionReport> repA = new ArrayList<>();
        simA.bind(null, (r, ts, rtt) -> repA.add(r));
        simA.executeOrder(new OrderCommand(
                "ord-a", "mkt", "UP-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.480"), new BigDecimal("20"), OrderType.GTC_POST_ONLY
        ), TradeDirection.UP, true, 480, 20.0, 910L);
        bookA.applyTickDelta(true, true, 4800, 200.0, 920L);
        simA.onOrderBookMutated(920L);

        // price_change at t=1000 (200 -> 140), followed 90ms later by last_trade_price(60) at t=1090
        bookA.applyTickDelta(true, true, 4800, 140.0, 1_000L);
        simA.onOrderBookMutated(1_000L);
        simA.onLastTrade(true, false, 4800, 60.0, 1_090L, 1_090L);
        assertThat(repA).hasSize(1); // exact 40 front queue remaining, 0 false fills!

        // Subsequent 55-share trade consumes remaining 40 + fills exact 15 shares!
        simA.onLastTrade(true, false, 4800, 55.0, 1_300L, 1_300L);
        assertThat(repA).hasSize(2);
        assertThat(repA.getLast().executedSize().doubleValue()).isCloseTo(15.0, within(1e-9));

        // Case B: reverse arrival order (last_trade_price(60) 10ms BEFORE price_change(200 -> 140))
        PolymarketOrderBook bookB = new PolymarketOrderBook();
        bookB.applyTickDelta(true, true, 4800, 100.0, 900L);
        bookB.applyTickDelta(true, false, 5200, 100.0, 900L);
        SimulatedClobExecutionEngine simB = new SimulatedClobExecutionEngine(bookB, 0L, 0L, 0L, 0L);
        List<ExecutionReport> repB = new ArrayList<>();
        simB.bind(null, (r, ts, rtt) -> repB.add(r));
        simB.executeOrder(new OrderCommand(
                "ord-b", "mkt", "UP-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.480"), new BigDecimal("20"), OrderType.GTC_POST_ONLY
        ), TradeDirection.UP, true, 480, 20.0, 910L);
        bookB.applyTickDelta(true, true, 4800, 200.0, 920L);
        simB.onOrderBookMutated(920L);

        simB.onLastTrade(true, false, 4800, 60.0, 1_000L, 1_000L);
        bookB.applyTickDelta(true, true, 4800, 140.0, 1_010L);
        simB.onOrderBookMutated(1_010L);
        assertThat(repB).hasSize(1);

        simB.onLastTrade(true, false, 4800, 55.0, 1_300L, 1_300L);
        assertThat(repB).hasSize(2);
        assertThat(repB.getLast().executedSize().doubleValue()).isCloseTo(15.0, within(1e-9));

        // Case C: pure maker cancellation (no last_trade_price) reduces 100 front + 100 tail pro-rata (100 -> 70)
        PolymarketOrderBook bookC = new PolymarketOrderBook();
        bookC.applyTickDelta(true, true, 4800, 100.0, 900L);
        bookC.applyTickDelta(true, false, 5200, 100.0, 900L);
        SimulatedClobExecutionEngine simC = new SimulatedClobExecutionEngine(bookC, 0L, 0L, 0L, 0L);
        List<ExecutionReport> repC = new ArrayList<>();
        simC.bind(null, (r, ts, rtt) -> repC.add(r));
        simC.executeOrder(new OrderCommand(
                "ord-c", "mkt", "UP-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.480"), new BigDecimal("20"), OrderType.GTC_POST_ONLY
        ), TradeDirection.UP, true, 480, 20.0, 910L);
        bookC.applyTickDelta(true, true, 4800, 200.0, 920L);
        simC.onOrderBookMutated(920L);

        bookC.applyTickDelta(true, true, 4800, 140.0, 1_000L);
        simC.onOrderBookMutated(1_000L);
        // After 150ms TTL expires, an 80-share trade consumes pro-rata 70 front queue + fills exact 10 shares!
        simC.onLastTrade(true, false, 4800, 80.0, 1_300L, 1_300L);
        assertThat(repC).hasSize(2);
        assertThat(repC.getLast().executedSize().doubleValue()).isCloseTo(10.0, within(1e-9));
    }

    @Test
    @DisplayName("Single untyped event_code=3 must never fill both UP and DOWN sides simultaneously")
    void shouldNeverDoubleFillBothSidesFromSingleUntypedEventCode3() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        book.tryAcceptServerTimestamp(true, 900L);
        book.tryAcceptServerTimestamp(false, 900L);
        book.applyTickDelta(true, true, 4800, 10.0, 910L);
        book.applyTickDelta(true, false, 5200, 10.0, 910L);
        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 0L, 0L, 0L, 0L);
        List<ExecutionReport> reports = new ArrayList<>();
        sim.bind(null, (r, ts, rtt) -> reports.add(r));

        // Rest 2-sided spread-improving maker quotes (UP Bid @ 0.49, DOWN Bid @ 0.49 == UP Ask @ 0.51)
        sim.executeOrder(new OrderCommand(
                "up-49", "mkt", "UP-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.490"), new BigDecimal("20"), OrderType.GTC_POST_ONLY
        ), TradeDirection.UP, true, 490, 20.0, 920L);
        sim.executeOrder(new OrderCommand(
                "dn-49", "mkt", "DOWN-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.490"), new BigDecimal("20"), OrderType.GTC_POST_ONLY
        ), TradeDirection.DOWN, true, 490, 20.0, 921L);

        // Both BBO sides drop within 5ms, followed by ONLY ONE untyped ec=3 timestamp
        book.tryAcceptServerTimestamp(true, 1_000L);
        book.applyTickDelta(true, true, 4800, 2.0, 1_010L);
        sim.onOrderBookMutated(1_010L);
        book.tryAcceptServerTimestamp(true, 1_005L);
        book.applyTickDelta(true, false, 5200, 2.0, 1_015L);
        sim.onOrderBookMutated(1_015L);

        sim.onUntypedLastTradeTimestamp(1_030L, 1_040L);
        long fillEvents = reports.stream().filter(r -> r.makerFill()).count();
        assertThat(fillEvents).isEqualTo(1L);
        assertThat(reports.getLast().executedSize().doubleValue()).isCloseTo(8.0, within(1e-9));
    }

    @Test
    @DisplayName("Should enforce self-trade prevention and treat duplicate late cancel on closed order idempotently")
    void shouldEnforceSelfTradePreventionAndIgnoreLateDuplicateCancel() {
        PolymarketOrderBook book = createBookWithQueue100At48c(900L, 890L);
        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 0L, 0L, 0L, 0L);
        List<ExecutionReport> reports = new ArrayList<>();
        sim.bind(null, (r, ts, rtt) -> reports.add(r));

        // Rest BUY UP @ 0.49 (canon UP_BID @ 4900)
        sim.executeOrder(new OrderCommand(
                "bid-49", "mkt", "UP-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.490"), new BigDecimal("10"), OrderType.GTC_POST_ONLY
        ), TradeDirection.UP, true, 490, 10.0, 950L);
        // Submit SELL UP @ 0.49 (canon UP_ASK @ 4900) -> STP cancels resting bid-49 before resting ask-49
        sim.executeOrder(new OrderCommand(
                "ask-49", "mkt", "UP-1", Timeframe.FIFTEEN_MINUTES,
                "SELL", new BigDecimal("0.490"), new BigDecimal("10"), OrderType.GTC_POST_ONLY
        ), TradeDirection.UP, false, 490, 10.0, 960L);

        assertThat(reports).extracting(ExecutionReport::clientOrderId, ExecutionReport::status)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple("bid-49", "NEW"),
                        org.assertj.core.groups.Tuple.tuple("bid-49", "CANCELLED"),
                        org.assertj.core.groups.Tuple.tuple("ask-49", "NEW")
                );

        // Late cancel for already-closed bid-49 is a no-op (zero spurious CANCEL_REJECTED / CANCELLED)
        sim.cancelOrder("bid-49", "sim-maker-bid-49", 970L);
        assertThat(reports).hasSize(3);
    }

    @Test
    @DisplayName("Untyped multi-level sweep must replay best-to-worst so better-tick depletion never spills onto worse tick")
    void shouldReplayUntypedMultiLevelSweepBestToWorstWithoutSpillover() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        book.tryAcceptServerTimestamp(true, 900L);
        book.applyTickDelta(true, true, 4800, 15.0, 910L);
        book.applyTickDelta(true, true, 4700, 15.0, 910L);
        book.applyTickDelta(true, false, 5200, 100.0, 910L);
        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 0L, 0L, 0L, 0L);
        List<ExecutionReport> reports = new ArrayList<>();
        sim.bind(null, (r, ts, rtt) -> reports.add(r));

        // Rest ONLY at 4700 behind 15 peers (no own order at 4800!)
        sim.executeOrder(new OrderCommand(
                "ord-47", "mkt", "UP-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.470"), new BigDecimal("20"), OrderType.GTC_POST_ONLY
        ), TradeDirection.UP, true, 470, 20.0, 920L);

        // Sweep clears 4800 (15 -> 0) and takes 10 at 4700 (15 -> 5) within 1ms -> 15 at 4800 must NOT spill to 4700!
        book.tryAcceptServerTimestamp(true, 1_000L);
        book.applyTickDelta(true, true, 4800, 0.0, 1_010L);
        sim.onOrderBookMutated(1_010L);
        book.tryAcceptServerTimestamp(true, 1_001L);
        book.applyTickDelta(true, true, 4700, 5.0, 1_011L);
        sim.onOrderBookMutated(1_011L);
        sim.onUntypedLastTradeTimestamp(1_025L, 1_035L);

        // Only 10 shares traded at 4700 (< 15 peers ahead) -> ZERO phantom fill!
        assertThat(reports).hasSize(1);
    }

    @Test
    @DisplayName("Sweeping past a level with tail peers must deduct tail peers before spilling onto worse ticks (both arrival orders)")
    void shouldDeductTailPeersBeforeSpillingAcrossSweptPriceLevels() {
        for (boolean priceChangeFirst : new boolean[]{true, false}) {
            PolymarketOrderBook book = new PolymarketOrderBook();
            book.applyTickDelta(true, true, 4900, 20.0, 900L);
            book.applyTickDelta(true, true, 4800, 30.0, 900L);
            book.applyTickDelta(true, false, 5200, 100.0, 900L);
            SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 0L, 0L, 0L, 0L);
            List<ExecutionReport> reports = new ArrayList<>();
            sim.bind(null, (r, ts, rtt) -> reports.add(r));

            // ord-a (10 sh) @ 4900 behind 20 front peers; then 80 tail peers join behind ord-a (total 100 @ 4900)
            sim.executeOrder(new OrderCommand(
                    "ord-a", "mkt", "UP-1", Timeframe.FIFTEEN_MINUTES,
                    "BUY", new BigDecimal("0.490"), new BigDecimal("10"), OrderType.GTC_POST_ONLY
            ), TradeDirection.UP, true, 490, 10.0, 910L);
            book.applyTickDelta(true, true, 4900, 100.0, 920L);
            sim.onOrderBookMutated(920L);

            // ord-b (10 sh) @ 4800 behind 30 front peers
            sim.executeOrder(new OrderCommand(
                    "ord-b", "mkt", "UP-1", Timeframe.FIFTEEN_MINUTES,
                    "BUY", new BigDecimal("0.480"), new BigDecimal("10"), OrderType.GTC_POST_ONLY
            ), TradeDirection.UP, true, 480, 10.0, 930L);

            // 110-share sweep down to 4800: 20 front + 10 ord-a + 80 tail = 110 -> 0 leaks into 4800!
            if (priceChangeFirst) {
                book.applyTickDelta(true, true, 4900, 0.0, 1_000L);
                sim.onOrderBookMutated(1_000L);
                sim.onLastTrade(true, false, 4800, 110.0, 1_020L, 1_020L);
            } else {
                sim.onLastTrade(true, false, 4800, 110.0, 1_000L, 1_000L);
                book.applyTickDelta(true, true, 4900, 0.0, 1_020L);
                sim.onOrderBookMutated(1_020L);
            }

            assertThat(reports).filteredOn(ExecutionReport::makerFill)
                    .extracting(ExecutionReport::clientOrderId, r -> r.executedSize().doubleValue())
                    .containsExactly(org.assertj.core.groups.Tuple.tuple("ord-a", 10.0));
            assertThat(sim.getRestingOrderCount()).isEqualTo(1);
        }
    }

    @Test
    @DisplayName("Same-level multi-order pro-rata clamp must restore per-order gaps cleanly when matching trade arrives")
    void shouldRestorePerOrderProRataClampDeltasOnSameLevelTrade() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        book.applyTickDelta(true, true, 4800, 100.0, 900L);
        book.applyTickDelta(true, false, 5200, 100.0, 900L);
        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 0L, 0L, 0L, 0L);
        List<ExecutionReport> reports = new ArrayList<>();
        sim.bind(null, (r, ts, rtt) -> reports.add(r));

        // ord-1 (50 sh) behind 100 peers, then +100 middle peers, then ord-2 (50 sh)
        sim.executeOrder(new OrderCommand(
                "ord-1", "mkt", "UP-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.480"), new BigDecimal("50"), OrderType.GTC_POST_ONLY
        ), TradeDirection.UP, true, 480, 50.0, 910L);
        book.applyTickDelta(true, true, 4800, 200.0, 920L);
        sim.onOrderBookMutated(920L);
        sim.executeOrder(new OrderCommand(
                "ord-2", "mkt", "UP-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.480"), new BigDecimal("50"), OrderType.GTC_POST_ONLY
        ), TradeDirection.UP, true, 480, 50.0, 930L);

        // price_change (200 -> 80, rawDrop=120) arrives BEFORE last_trade_price (120):
        // restoring per-order clamp deltas must give ord-1 exact 20 fill while leaving ord-2's 100 middle peers intact!
        book.applyTickDelta(true, true, 4800, 80.0, 1_000L);
        sim.onOrderBookMutated(1_000L);
        sim.onLastTrade(true, false, 4800, 120.0, 1_030L, 1_030L);

        assertThat(reports).filteredOn(ExecutionReport::makerFill)
                .extracting(ExecutionReport::clientOrderId, r -> r.executedSize().doubleValue())
                .containsExactly(org.assertj.core.groups.Tuple.tuple("ord-1", 20.0));

        // Next 130-share trade finishes remaining 30 of ord-1 + 100 middle peers -> 0 fill on ord-2 yet!
        sim.onLastTrade(true, false, 4800, 130.0, 1_200L, 1_200L);
        assertThat(reports).filteredOn(ExecutionReport::makerFill)
                .extracting(ExecutionReport::clientOrderId, r -> r.executedSize().doubleValue())
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple("ord-1", 20.0),
                        org.assertj.core.groups.Tuple.tuple("ord-1", 30.0)
                );
    }

    @Test
    @DisplayName("Synchronous re-entrant order submissions inside onExecutionReport must never corrupt scratchOrders")
    void shouldHandleReentrantStrategySubmissionsDuringSynchronousReportDelivery() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        book.applyTickDelta(true, true, 4900, 0.0, 900L);
        book.applyTickDelta(true, true, 4800, 0.0, 900L);
        book.applyTickDelta(true, false, 5200, 100.0, 900L);
        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 0L, 0L, 0L, 0L);
        List<ExecutionReport> reports = new ArrayList<>();
        sim.bind(null, (r, ts, rtt) -> {
            reports.add(r);
            if ("FILLED".equals(r.status()) && "re-1".equals(r.clientOrderId())) {
                // Re-enter simulator mid-delivery by cancelling/submitting while multi-order sweep completes!
                sim.executeOrder(new OrderCommand(
                        "re-follow", "mkt", "UP-1", Timeframe.FIFTEEN_MINUTES,
                        "BUY", new BigDecimal("0.470"), new BigDecimal("10"), OrderType.GTC_POST_ONLY
                ), TradeDirection.UP, true, 470, 10.0, ts);
            }
        });

        sim.executeOrder(new OrderCommand(
                "re-1", "mkt", "UP-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.490"), new BigDecimal("10"), OrderType.GTC_POST_ONLY
        ), TradeDirection.UP, true, 490, 10.0, 910L);
        sim.executeOrder(new OrderCommand(
                "re-2", "mkt", "UP-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.480"), new BigDecimal("10"), OrderType.GTC_POST_ONLY
        ), TradeDirection.UP, true, 480, 10.0, 911L);

        // Single 20-share sweep fills BOTH re-1 and re-2 synchronously while callback submits re-follow
        sim.onLastTrade(true, false, 4800, 20.0, 1_000L, 1_000L);
        assertThat(reports).filteredOn(ExecutionReport::makerFill)
                .extracting(ExecutionReport::clientOrderId, ExecutionReport::status)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple("re-1", "FILLED"),
                        org.assertj.core.groups.Tuple.tuple("re-2", "FILLED")
                );
        assertThat(sim.getRestingOrderCount()).isEqualTo(1);
    }
}
