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
        SimulatedClobExecutionEngine simA = new SimulatedClobExecutionEngine(bookA, 0L, 0L);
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
        simA.onLastTrade(true, false, 4800, 90.0, 1_005L);
        // Zero false fills! Queue ahead must now be exactly 10 shares!
        assertThat(reportsA).hasSize(1);
        assertThat(simA.getRestingOrderCount()).isEqualTo(1);

        // Next 25-share trade consumes remaining 10 queue + fills exactly 15 shares!
        simA.onLastTrade(true, false, 4800, 25.0, 1_100L);
        assertThat(reportsA).hasSize(2);
        assertThat(reportsA.getLast().status()).isEqualTo("PARTIALLY_FILLED");
        assertThat(reportsA.getLast().executedSize().doubleValue()).isCloseTo(15.0, within(1e-9));

        // Order B: last_trade_price (90) BEFORE price_change (100 -> 10) (58.83% of live CLOB trades)
        PolymarketOrderBook bookB = createBookWithQueue100At48c(900L, 890L);
        SimulatedClobExecutionEngine simB = new SimulatedClobExecutionEngine(bookB, 0L, 0L);
        List<ExecutionReport> reportsB = new ArrayList<>();
        simB.bind(null, (r, ts, rtt) -> reportsB.add(r));

        simB.executeOrder(new OrderCommand(
                "mk-b", "mkt", "UP-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.480"), new BigDecimal("20"), OrderType.GTC_POST_ONLY
        ), TradeDirection.UP, true, 480, 20.0, 950L);

        simB.onLastTrade(true, false, 4800, 90.0, 1_000L);
        bookB.tryAcceptServerTimestamp(true, 990L);
        bookB.applyTickDelta(true, true, 4800, 10.0, 1_005L);
        simB.onOrderBookMutated(1_005L);
        assertThat(reportsB).hasSize(1);

        simB.onLastTrade(true, false, 4800, 25.0, 1_100L);
        assertThat(reportsB).hasSize(2);
        assertThat(reportsB.getLast().status()).isEqualTo("PARTIALLY_FILLED");
        assertThat(reportsB.getLast().executedSize().doubleValue()).isCloseTo(15.0, within(1e-9));
    }

    @Test
    @DisplayName("price_change (100->0) followed by 112-share last_trade_price fills exact 12 surplus shares")
    void shouldFillExactSurplusWhenLevelClearedBeforeLastTradeArrives() {
        PolymarketOrderBook book = createBookWithQueue100At48c(900L, 890L);
        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 0L, 0L);
        List<ExecutionReport> reports = new ArrayList<>();
        sim.bind(null, (r, ts, rtt) -> reports.add(r));

        sim.executeOrder(new OrderCommand(
                "mk-surplus", "mkt", "UP-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.480"), new BigDecimal("20"), OrderType.GTC_POST_ONLY
        ), TradeDirection.UP, true, 480, 20.0, 950L);

        book.tryAcceptServerTimestamp(true, 990L);
        book.applyTickDelta(true, true, 4800, 0.0, 1_000L);
        sim.onOrderBookMutated(1_000L);
        sim.onLastTrade(true, false, 4800, 112.0, 1_005L);

        assertThat(reports).hasSize(2);
        assertThat(reports.getLast().status()).isEqualTo("PARTIALLY_FILLED");
        assertThat(reports.getLast().executedSize().doubleValue()).isCloseTo(12.0, within(1e-9));
    }

    @Test
    @DisplayName("Should support both TRADE_CORRELATED_FIFO (both frame orders) and CONSERVATIVE_LOWER_BOUND for untyped ec=3")
    void shouldSimulateHistoricalUntypedLastTradesInBothModes() {
        // 1. TRADE_CORRELATED_FIFO: ignores pure cancel, advances/fills on ec=3 within +-25ms even when ec=2 arrives first!
        PolymarketOrderBook bookFifo = createBookWithQueue100At48c(900L, 890L);
        SimulatedClobExecutionEngine simFifo = new SimulatedClobExecutionEngine(bookFifo, 0L, 0L);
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

        // Trade 2 (ec=2 arrives BEFORE ec=3!): sweeps remaining 15 -> 0 at server_ts=3000 -> fills!
        bookFifo.tryAcceptServerTimestamp(true, 3_000L);
        bookFifo.applyTickDelta(true, true, 4800, 0.0, 3_010L);
        simFifo.onOrderBookMutated(3_010L);
        assertThat(fifoReports).hasSize(1);
        simFifo.onUntypedLastTradeTimestamp(3_005L, 3_014L);
        assertThat(fifoReports).hasSize(2);
        assertThat(fifoReports.getLast().status()).isEqualTo("FILLED");
        assertThat(fifoReports.getLast().executedSize().doubleValue()).isCloseTo(10.0, within(1e-9));

        // 2. CONSERVATIVE_LOWER_BOUND: fills when bestAsk <= limitTick (4800 <= 4800)
        PolymarketOrderBook bookLb = createBookWithQueue100At48c(900L, 890L);
        SimulatedClobExecutionEngine simLb = new SimulatedClobExecutionEngine(bookLb, 0L, 0L);
        simLb.setHistoricalMakerFillMode(HistoricalMakerFillMode.CONSERVATIVE_LOWER_BOUND);
        List<ExecutionReport> lbReports = new ArrayList<>();
        simLb.bind(null, (r, ts, rtt) -> lbReports.add(r));

        simLb.executeOrder(new OrderCommand(
                "mk-hist-lb", "mkt", "UP-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.480"), new BigDecimal("10"), OrderType.GTC_POST_ONLY
        ), TradeDirection.UP, true, 480, 10.0, 950L);

        // Bid sweep without bestAsk touching 0.48 -> no fill in CONSERVATIVE_LOWER_BOUND
        simLb.onUntypedLastTradeTimestamp(1_000L, 1_010L);
        bookLb.tryAcceptServerTimestamp(true, 1_000L);
        bookLb.applyTickDelta(true, true, 4800, 0.0, 1_012L);
        simLb.onOrderBookMutated(1_012L);
        assertThat(lbReports).hasSize(1);

        // Ask touches 0.48 (bestAsk <= limitTick) -> fills immediately!
        bookLb.tryAcceptServerTimestamp(true, 1_500L);
        bookLb.applyTickDelta(true, false, 4800, 50.0, 1_512L);
        simLb.onOrderBookMutated(1_512L);
        assertThat(lbReports).hasSize(2);
        assertThat(lbReports.getLast().status()).isEqualTo("FILLED");
    }

    @Test
    @DisplayName("Untyped historical mode must clamp queueAhead on pure cancellations so subsequent partial trades fill accurately")
    void shouldClampQueueAheadOnPureCancelInUntypedHistoricalMode() {
        PolymarketOrderBook book = createBookWithQueue100At48c(900L, 890L);
        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 0L, 0L);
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
}
