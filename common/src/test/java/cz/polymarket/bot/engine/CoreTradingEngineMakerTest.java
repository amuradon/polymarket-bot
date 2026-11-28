package cz.polymarket.bot.engine;

import cz.polymarket.bot.domain.Timeframe;
import cz.polymarket.bot.domain.TradeRecord;
import cz.polymarket.bot.indicators.FastSpotMicroIndicator;
import cz.polymarket.bot.indicators.FastSpotMicroIndicatorConfig;
import cz.polymarket.bot.indicators.SpotTwapIndicator;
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
import java.util.List;
import java.util.PriorityQueue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * Deterministic synthetic tests for Maker Orders ({@code GTC}, {@code GTC_POST_ONLY}, {@code FOK}),
 * collateral/share reservations, single &amp; bulk cancellations, FIFO {@code queueAhead},
 * binary complementarity fills, maker fees/rebates, cancel-in-flight race, and candle rollover auto-cancel.
 */
class CoreTradingEngineMakerTest {

    private record ScheduledTask(long tsMs, long seq, Runnable action) {}

    private static final class RecordingStrategy implements TradingStrategy {
        final List<ExecutionReport> reports = new ArrayList<>();
        StrategyContext ctx;

        @Override
        public void init(StrategyContext context) {
            this.ctx = context;
        }

        @Override
        public void onExecutionReport(ExecutionReport report) {
            reports.add(report);
        }

        @Override
        public double getLastModelProbabilityUp() {
            return 0.60;
        }
    }

    private static PolymarketOrderBook createBalancedBook(long tsMs) {
        PolymarketOrderBook book = new PolymarketOrderBook();
        book.setMarketTokenIds("UP-1", "DOWN-1");
        book.applyTickDelta(true, true, 4800, 100.0, tsMs);
        book.applyTickDelta(true, false, 5200, 100.0, tsMs);
        book.applyTickDelta(false, true, 4800, 100.0, tsMs);
        book.applyTickDelta(false, false, 5200, 100.0, tsMs);
        book.setLastObservedOneWayLatencyMs(12L);
        return book;
    }

    private static void drainQueue(
            PriorityQueue<ScheduledTask> pq,
            CoreTradingEngine engine,
            long upToMs) {
        while (!pq.isEmpty() && pq.peek().tsMs() <= upToMs) {
            ScheduledTask task = pq.poll();
            engine.setCurrentClockMs(task.tsMs());
            task.action().run();
        }
    }

    @Test
    @DisplayName("Should place passive GTC_POST_ONLY, track FIFO queueAhead & last_trade_price partial/full fills, and charge zero maker fee")
    void shouldRestPostOnlyFillFifoOnLastTradeWithZeroMakerFee() {
        PolymarketOrderBook book = createBalancedBook(1_000L);
        RecordingStrategy strategy = new RecordingStrategy();
        CoreTradingEngine engine = new CoreTradingEngine(
                book,
                new SpotTwapIndicator(),
                new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults()),
                strategy,
                "BTC",
                1_000.0
        );
        SimulatedClobExecutionEngine simClob = new SimulatedClobExecutionEngine(book, 220L, 40L);
        PriorityQueue<ScheduledTask> pq = new PriorityQueue<>(
                Comparator.comparingLong(ScheduledTask::tsMs).thenComparingLong(ScheduledTask::seq));
        long[] seq = {0L};
        simClob.bind((ts, action) -> pq.add(new ScheduledTask(ts, ++seq[0], action)), engine::onExecutionReport);
        engine.setExecutionGateway(simClob);
        engine.beginCandleCycle(100L, 1_000L, 70_000.0, "UP-1", "DOWN-1", false);

        // Existing depth at tick 4800 (UP BID) is 100 shares -> queueAhead = 100.0 when posted at t = 1020ms
        engine.setCurrentClockMs(1_000L);
        strategy.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "maker-up-1", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.480"), new BigDecimal("50"), OrderType.GTC_POST_ONLY
        ));

        // Reserved collateral immediately locked ($0.48 * 50 = $24.00)
        assertThat(strategy.ctx.getReservedBuyCollateralUsd()).isCloseTo(24.0, within(1e-6));
        assertThat(strategy.ctx.getOpenOrders()).hasSize(1);
        assertThat(strategy.ctx.getOpenOrders().getFirst().status()).isEqualTo(OpenOrder.OrderStatus.PENDING_NEW);

        // Drain outbound (1020ms) + inbound (1040ms) -> status becomes OPEN
        drainQueue(pq, engine, 1_050L);
        assertThat(strategy.reports).hasSize(1);
        assertThat(strategy.reports.getFirst().status()).isEqualTo("NEW");
        assertThat(strategy.ctx.getOpenOrders().getFirst().status()).isEqualTo(OpenOrder.OrderStatus.OPEN);
        assertThat(simClob.getRestingOrderCount()).isEqualTo(1);

        // Sell taker trades 80 shares @ 0.48 UP -> consumes only 80 of 100 queueAhead (still 0 filled for us)
        simClob.onLastTrade(true, false, 4800, 80.0, 1_100L);
        drainQueue(pq, engine, 1_150L);
        assertThat(engine.getOpenPositions()).isEmpty();
        assertThat(strategy.ctx.getOpenOrders().getFirst().remainingShares()).isCloseTo(50.0, within(1e-6));

        // Sell taker trades 40 shares @ 0.48 UP -> clears remaining 20 queueAhead and fills 20 of our 50 shares!
        simClob.onLastTrade(true, false, 4800, 40.0, 1_200L);
        drainQueue(pq, engine, 1_250L);
        assertThat(engine.getOpenPositions()).hasSize(1);
        assertThat(engine.getOpenPositions().getFirst().shares()).isCloseTo(20.0, within(1e-6));
        assertThat(engine.getOpenPositions().getFirst().entryFee()).isCloseTo(0.0, within(1e-9));
        assertThat(strategy.ctx.getOpenOrders()).hasSize(1);
        assertThat(strategy.ctx.getOpenOrders().getFirst().status()).isEqualTo(OpenOrder.OrderStatus.PARTIALLY_FILLED);
        assertThat(strategy.ctx.getOpenOrders().getFirst().remainingShares()).isCloseTo(30.0, within(1e-6));
        assertThat(strategy.ctx.getReservedBuyCollateralUsd()).isCloseTo(0.48 * 30.0, within(1e-6));
        assertThat(engine.getCashBalanceUsd()).isCloseTo(1_000.0 - 0.48 * 20.0, within(1e-6));

        // Binary complementarity: BUY taker on DOWN @ 0.52 is economically equivalent to SELL taker on UP @ 0.48!
        simClob.onLastTrade(false, true, 5200, 30.0, 1_300L);
        drainQueue(pq, engine, 1_350L);
        assertThat(strategy.ctx.getOpenOrders()).isEmpty();
        assertThat(strategy.ctx.getReservedBuyCollateralUsd()).isCloseTo(0.0, within(1e-9));
        assertThat(simClob.getRestingOrderCount()).isZero();
        assertThat(engine.getOpenPositions()).hasSize(2);
        assertThat(engine.getCashBalanceUsd()).isCloseTo(1_000.0 - 0.48 * 50.0, within(1e-6));
    }

    @Test
    @DisplayName("Should cap FIFO queueAhead on L2 book cancellations and fill on L2 cross-through")
    void shouldCapQueueAheadOnBookDeltaAndFillOnCrossThrough() {
        PolymarketOrderBook book = createBalancedBook(1_000L);
        RecordingStrategy strategy = new RecordingStrategy();
        CoreTradingEngine engine = new CoreTradingEngine(
                book,
                new SpotTwapIndicator(),
                new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults()),
                strategy,
                "BTC",
                1_000.0
        );
        SimulatedClobExecutionEngine simClob = new SimulatedClobExecutionEngine(book, 220L, 40L);
        PriorityQueue<ScheduledTask> pq = new PriorityQueue<>(
                Comparator.comparingLong(ScheduledTask::tsMs).thenComparingLong(ScheduledTask::seq));
        long[] seq = {0L};
        simClob.bind((ts, action) -> pq.add(new ScheduledTask(ts, ++seq[0], action)), engine::onExecutionReport);
        engine.setExecutionGateway(simClob);

        // Remove mirrored DOWN ask at 5200 so direct UP bid @ 4800 has clean queueAhead = 100.0
        book.applyTickDelta(false, false, 5200, 0.0, 1_000L);

        engine.setCurrentClockMs(1_000L);
        strategy.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "maker-up-cap", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.480"), new BigDecimal("25"), OrderType.GTC_POST_ONLY
        ));
        drainQueue(pq, engine, 1_050L);

        // Earlier makers at 4800 cancel 90 of 100 shares -> queueAhead shrinks from 100 to 10
        book.applyTickDelta(true, true, 4800, 10.0, 1_100L);
        simClob.onOrderBookMutated(1_100L);

        // Only 20 traded -> 10 ahead + 10 for us
        simClob.onLastTrade(true, false, 4800, 20.0, 1_110L);
        drainQueue(pq, engine, 1_150L);
        assertThat(strategy.ctx.getOpenOrders().getFirst().remainingShares()).isCloseTo(15.0, within(1e-6));

        // Book asks cross down to 0.47 (< 0.48 limit) -> remaining 15 shares fill immediately via cross-through!
        book.applyTickDelta(true, false, 4700, 200.0, 1_200L);
        simClob.onOrderBookMutated(1_200L);
        drainQueue(pq, engine, 1_250L);

        assertThat(strategy.ctx.getOpenOrders()).isEmpty();
        assertThat(engine.getOrdersFilled()).isEqualTo(2L);
        assertThat(engine.getOpenPositions()).hasSize(2);
    }

    @Test
    @DisplayName("Should reject GTC_POST_ONLY crossing the spread, enforce FOK all-or-nothing, and execute GTC partial taker + rest")
    void shouldHandlePostOnlyRejectFokAndGtcHybrid() {
        PolymarketOrderBook book = createBalancedBook(1_000L);
        RecordingStrategy strategy = new RecordingStrategy();
        CoreTradingEngine engine = new CoreTradingEngine(
                book,
                new SpotTwapIndicator(),
                new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults()),
                strategy,
                "BTC",
                1_000.0
        );
        SimulatedClobExecutionEngine simClob = new SimulatedClobExecutionEngine(book, 220L, 40L);
        simClob.bind(null, engine::onExecutionReport);
        engine.setExecutionGateway(simClob);

        // 1. GTC_POST_ONLY @ 0.52 crosses bestAsk 0.52 -> rejected cleanly, reservation freed
        engine.setCurrentClockMs(1_000L);
        strategy.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "po-cross", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.520"), new BigDecimal("20"), OrderType.GTC_POST_ONLY
        ));
        assertThat(strategy.reports.getLast().status()).isEqualTo("REJECTED");
        assertThat(strategy.reports.getLast().message()).contains("post-only");
        assertThat(strategy.ctx.getOpenOrders()).isEmpty();
        assertThat(strategy.ctx.getReservedBuyCollateralUsd()).isCloseTo(0.0, within(1e-9));

        // 2. FOK requesting 150 shares when ask @ 0.52 only has 100 -> rejected without touching book
        strategy.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "fok-miss", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.520"), new BigDecimal("150"), OrderType.FOK
        ));
        assertThat(strategy.reports.getLast().status()).isEqualTo("REJECTED");
        assertThat(strategy.reports.getLast().message()).contains("FOK");
        assertThat(book.getRestingDepthAtTick(true, false, 5200)).isCloseTo(100.0, within(1e-6));

        // 3. GTC BUY 120 @ 0.52: takes 100 as taker (taker fee) and rests remaining 20 as maker!
        strategy.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "gtc-hybrid", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.520"), new BigDecimal("120"), OrderType.GTC
        ));
        assertThat(engine.getOpenPositions()).hasSize(1);
        assertThat(engine.getOpenPositions().getFirst().shares()).isCloseTo(100.0, within(1e-6));
        assertThat(engine.getOpenPositions().getFirst().entryFee()).isGreaterThan(0.0);
        assertThat(strategy.ctx.getOpenOrders()).hasSize(1);
        assertThat(strategy.ctx.getOpenOrders().getFirst().remainingShares()).isCloseTo(20.0, within(1e-6));
        assertThat(strategy.ctx.getReservedBuyCollateralUsd())
                .isCloseTo(0.52 * 20.0 + 20.0 * 0.07 * 0.52 * 0.48, within(1e-5));
    }

    @Test
    @DisplayName("Should support simultaneous BUY UP + BUY DOWN quoting, SELL share reservation, over-sell rejection, and maker rebates")
    void shouldSupportTwoSidedQuotingShareReservationAndMakerRebates() {
        PolymarketOrderBook book = createBalancedBook(1_000L);
        RecordingStrategy strategy = new RecordingStrategy();
        CoreTradingEngine engine = new CoreTradingEngine(
                book,
                new SpotTwapIndicator(),
                new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults()),
                strategy,
                "BTC",
                100.0
        );
        engine.setMakerFeeRate(-0.02); // -2% maker rebate!
        SimulatedClobExecutionEngine simClob = new SimulatedClobExecutionEngine(book, 220L, 40L);
        simClob.bind(null, engine::onExecutionReport);
        engine.setExecutionGateway(simClob);

        // 1. Simultaneous BUY UP (50 @ 0.40 = $20) + BUY DOWN (50 @ 0.40 = $20)
        engine.setCurrentClockMs(1_000L);
        strategy.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "bid-up", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.400"), new BigDecimal("50"), OrderType.GTC_POST_ONLY
        ));
        strategy.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "bid-down", "mkt-1", "BTC-DOWN", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.400"), new BigDecimal("50"), OrderType.GTC_POST_ONLY
        ));
        assertThat(strategy.ctx.getOpenOrders()).hasSize(2);
        assertThat(strategy.ctx.getReservedBuyCollateralUsd()).isCloseTo(40.0, within(1e-6));
        assertThat(strategy.ctx.getOpenShares(TradeDirection.UP)).isCloseTo(0.0, within(1e-6));
        assertThat(strategy.ctx.getAvailableSharesToSell(TradeDirection.UP)).isCloseTo(0.0, within(1e-6));

        // 2. Overspending beyond unreserved cash ($60 remaining) rejects, without affecting the two open orders
        strategy.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "bid-too-big", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.500"), new BigDecimal("150"), OrderType.GTC_POST_ONLY
        ));
        assertThat(strategy.reports.getLast().status()).isEqualTo("REJECTED");
        assertThat(strategy.ctx.getOpenOrders()).hasSize(2);

        // Fill UP bid via L2 trade at 0.40 -> earns negative parabolic maker rebate: 50 * (-0.02) * 0.40 * 0.60 = -$0.24
        simClob.onLastTrade(true, false, 4000, 100.0, 1_100L);
        assertThat(engine.getOpenPositions()).hasSize(1);
        Position upPos = engine.getOpenPositions().getFirst();
        assertThat(upPos.entryFee()).isCloseTo(-0.24, within(1e-6));
        assertThat(engine.getCashBalanceUsd()).isCloseTo(100.0 - 20.0 + 0.24, within(1e-6));
        assertThat(strategy.ctx.getAvailableSharesToSell(TradeDirection.UP)).isCloseTo(50.0, within(1e-6));

        // 3. Rest SELL 30 UP @ 0.55 -> available shares drops from 50 to 20
        strategy.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "ask-up-1", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "SELL", new BigDecimal("0.550"), new BigDecimal("30"), OrderType.GTC_POST_ONLY
        ));
        assertThat(strategy.ctx.getAvailableSharesToSell(TradeDirection.UP)).isCloseTo(20.0, within(1e-6));

        // Submitting SELL 25 clamps to available 20 -> then a 3rd SELL rejects because 0 sellable shares remain!
        strategy.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "ask-up-clamp", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "SELL", new BigDecimal("0.560"), new BigDecimal("25"), OrderType.GTC_POST_ONLY
        ));
        assertThat(strategy.ctx.getAvailableSharesToSell(TradeDirection.UP)).isCloseTo(0.0, within(1e-6));
        assertThat(strategy.ctx.getOpenOrders().stream()
                .filter(o -> o.clientOrderId().equals("ask-up-clamp"))
                .findFirst().orElseThrow().originalShares()).isCloseTo(20.0, within(1e-6));

        strategy.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "ask-up-oversell", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "SELL", new BigDecimal("0.570"), new BigDecimal("10"), OrderType.GTC_POST_ONLY
        ));
        assertThat(strategy.reports.getLast().status()).isEqualTo("REJECTED");
        assertThat(strategy.reports.getLast().message()).contains("Insufficient available shares");

        // Cancel the 0.56 clamp order before filling ask-up-1 so only 30 shares close
        strategy.ctx.getExecutionRouter().cancelOrder("ask-up-clamp");

        // Fill SELL 30 UP @ 0.55 -> partial close preserves negative buy rebate pro-rata!
        simClob.onLastTrade(true, true, 5500, 100.0, 1_200L);
        assertThat(strategy.ctx.getOpenShares(TradeDirection.UP)).isCloseTo(20.0, within(1e-6));
        assertThat(strategy.ctx.getAvailableSharesToSell(TradeDirection.UP)).isCloseTo(20.0, within(1e-6));
        assertThat(engine.getOpenPositions()).hasSize(1);
        assertThat(engine.getOpenPositions().getFirst().entryFee()).isCloseTo(-0.24 * (20.0 / 50.0), within(1e-6));
        assertThat(engine.getCompletedTradesHistory()).hasSize(1);
        TradeRecord partialExit = engine.getCompletedTradesHistory().getFirst();
        // Allocated buy rebate (-0.24 * 0.6 = -0.144) + exit rebate (30 * -0.02 * 0.55 * 0.45 = -0.1485) = -0.2925
        assertThat(partialExit.feeUsd()).isCloseTo(-0.144 - 0.1485, within(1e-6));
    }

    @Test
    @DisplayName("Should handle cancel-in-flight race (fill arrives before cancel) and cancelAllOrders on rollover")
    void shouldHandleCancelInFlightRaceAndRolloverAutoCancel() {
        PolymarketOrderBook book = createBalancedBook(1_000L);
        RecordingStrategy strategy = new RecordingStrategy();
        CoreTradingEngine engine = new CoreTradingEngine(
                book,
                new SpotTwapIndicator(),
                new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults()),
                strategy,
                "BTC",
                500.0
        );
        SimulatedClobExecutionEngine simClob = new SimulatedClobExecutionEngine(book, 220L, 40L);
        PriorityQueue<ScheduledTask> pq = new PriorityQueue<>(
                Comparator.comparingLong(ScheduledTask::tsMs).thenComparingLong(ScheduledTask::seq));
        long[] seq = {0L};
        simClob.bind((ts, action) -> pq.add(new ScheduledTask(ts, ++seq[0], action)), engine::onExecutionReport);
        engine.setExecutionGateway(simClob);
        engine.beginCandleCycle(900L, 1_800L, 70_000.0, "UP-1", "DOWN-1", false);

        // Place resting order at 0.45 (no depth ahead on book at 4500)
        engine.setCurrentClockMs(901_000L);
        strategy.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "race-1", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.450"), new BigDecimal("20"), OrderType.GTC_POST_ONLY
        ));
        strategy.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "keep-1", "mkt-1", "BTC-DOWN", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.450"), new BigDecimal("20"), OrderType.GTC_POST_ONLY
        ));
        drainQueue(pq, engine, 901_050L);
        assertThat(simClob.getRestingOrderCount()).isEqualTo(2);

        // At t = 901100ms, strategy sends cancel("race-1") (arrives at CLOB at 901120ms, ACK at 901140ms)
        engine.setCurrentClockMs(901_100L);
        strategy.ctx.getExecutionRouter().cancelOrder("race-1");
        assertThat(strategy.ctx.getOpenOrders().stream()
                .filter(o -> o.clientOrderId().equals("race-1"))
                .findFirst().orElseThrow().status())
                .isEqualTo(OpenOrder.OrderStatus.PENDING_CANCEL);

        // At t = 901110ms (BEFORE cancel reaches matching engine at 901120ms), aggressive trade hits 0.45 UP!
        simClob.onLastTrade(true, false, 4500, 20.0, 901_110L);
        drainQueue(pq, engine, 901_200L);

        // Fill must win cleanly, position opened, and no spurious cancellation corruption!
        assertThat(engine.getOpenPositions()).hasSize(1);
        assertThat(strategy.ctx.getOpenOrders()).hasSize(1);
        assertThat(strategy.ctx.getOpenOrders().getFirst().clientOrderId()).isEqualTo("keep-1");

        // Candle settlement at t = 1800s auto-cancels remaining open order ("keep-1") and releases its collateral!
        engine.onPolyBoltCryptoTwap60s(1_800_050L, "btcusd", "chainlink", 70_050.0, 60, 1_800_000L);
        drainQueue(pq, engine, 1_800_200L);
        assertThat(strategy.ctx.getOpenOrders()).isEmpty();
        assertThat(strategy.ctx.getReservedBuyCollateralUsd()).isCloseTo(0.0, within(1e-9));
        assertThat(simClob.getRestingOrderCount()).isZero();
    }
}
