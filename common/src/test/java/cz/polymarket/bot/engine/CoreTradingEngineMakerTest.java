package cz.polymarket.bot.engine;

import cz.polymarket.bot.domain.OrderBookQuote;
import cz.polymarket.bot.domain.PolymarketFeeSchedule;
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
                List.of(
                        new SpotTwapIndicator(),
                        new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults())
                ),
                strategy,
                "BTC",
                1_000.0
        );
        SimulatedClobExecutionEngine simClob = new SimulatedClobExecutionEngine(book, 15L, 190L, 10L, 0L);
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
        simClob.onLastTrade(true, false, 4800, 80.0, 1_100L, 1_100L);
        drainQueue(pq, engine, 1_150L);
        assertThat(engine.getOpenPositions()).isEmpty();
        assertThat(strategy.ctx.getOpenOrders().getFirst().remainingShares()).isCloseTo(50.0, within(1e-6));

        // Sell taker trades 40 shares @ 0.48 UP -> clears remaining 20 queueAhead and fills 20 of our 50 shares!
        simClob.onLastTrade(true, false, 4800, 40.0, 1_200L, 1_200L);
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
        simClob.onLastTrade(false, true, 5200, 30.0, 1_300L, 1_300L);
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
                List.of(
                        new SpotTwapIndicator(),
                        new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults())
                ),
                strategy,
                "BTC",
                1_000.0
        );
        SimulatedClobExecutionEngine simClob = new SimulatedClobExecutionEngine(book, 15L, 190L, 10L, 0L);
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
        simClob.onLastTrade(true, false, 4800, 20.0, 1_110L, 1_110L);
        drainQueue(pq, engine, 1_150L);
        assertThat(strategy.ctx.getOpenOrders().getFirst().remainingShares()).isCloseTo(15.0, within(1e-6));

        // Book asks cross down to 0.47 (< 0.48 limit) -> remaining 15 shares fill immediately via cross-through!
        book.applyTickDelta(true, false, 4700, 200.0, 1_200L);
        simClob.onOrderBookMutated(1_200L);
        drainQueue(pq, engine, 1_250L);

        assertThat(strategy.ctx.getOpenOrders()).isEmpty();
        assertThat(engine.getOrdersSubmitted()).isEqualTo(1L);
        assertThat(engine.getOrdersFilled()).isEqualTo(1L);
        assertThat(engine.getFillEvents()).isEqualTo(2L);
        assertThat(engine.getOpenPositions()).hasSize(2);
    }

    @Test
    @DisplayName("Should reject GTC_POST_ONLY crossing the spread, enforce FOK all-or-nothing, and execute GTC partial taker + rest")
    void shouldHandlePostOnlyRejectFokAndGtcHybrid() {
        PolymarketOrderBook book = createBalancedBook(1_000L);
        RecordingStrategy strategy = new RecordingStrategy();
        CoreTradingEngine engine = new CoreTradingEngine(
                book,
                List.of(
                        new SpotTwapIndicator(),
                        new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults())
                ),
                strategy,
                "BTC",
                1_000.0
        );
        SimulatedClobExecutionEngine simClob = new SimulatedClobExecutionEngine(book, 15L, 190L, 10L, 0L);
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
                .isCloseTo(0.52 * 20.0 + PolymarketFeeSchedule.computeFeeUsd(20.0, 0.52, PolymarketFeeSchedule.CURRENT_TAKER_FEE_RATE),
                        within(1e-5));
    }

    @Test
    @DisplayName("Should support simultaneous BUY UP + BUY DOWN quoting, SELL share reservation, over-sell rejection, and maker rebates")
    void shouldSupportTwoSidedQuotingShareReservationAndMakerRebates() {
        PolymarketOrderBook book = createBalancedBook(1_000L);
        RecordingStrategy strategy = new RecordingStrategy();
        CoreTradingEngine engine = new CoreTradingEngine(
                book,
                List.of(
                        new SpotTwapIndicator(),
                        new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults())
                ),
                strategy,
                "BTC",
                100.0
        );
        engine.setMakerFeeRate(-0.02); // -2% maker rebate!
        SimulatedClobExecutionEngine simClob = new SimulatedClobExecutionEngine(book, 15L, 190L, 10L, 0L);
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
        simClob.onLastTrade(true, false, 4000, 100.0, 1_100L, 1_100L);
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
        simClob.onLastTrade(true, true, 5500, 100.0, 1_200L, 1_200L);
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
                List.of(
                        new SpotTwapIndicator(),
                        new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults())
                ),
                strategy,
                "BTC",
                500.0
        );
        SimulatedClobExecutionEngine simClob = new SimulatedClobExecutionEngine(book, 15L, 190L, 10L, 0L);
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
        simClob.onLastTrade(true, false, 4500, 20.0, 901_110L, 901_110L);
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

    @Test
    @DisplayName("Should allow 5-share GTC_POST_ONLY below $1.00 while enforcing $1.00 floor on FAK and non-post-only GTC")
    void shouldDistinguishPostOnlyMinimumFromTakerDollarNotionalMinimum() {
        PolymarketOrderBook book = createBalancedBook(1_000L);
        RecordingStrategy strategy = new RecordingStrategy();
        CoreTradingEngine engine = new CoreTradingEngine(
                book,
                List.of(
                        new SpotTwapIndicator(),
                        new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults())
                ),
                strategy,
                "BTC",
                100.0
        );
        SimulatedClobExecutionEngine simClob = new SimulatedClobExecutionEngine(book, 0L, 0L, 0L, 0L);
        simClob.bind((ts, action) -> action.run(), engine::onExecutionReport);
        engine.setExecutionGateway(simClob);
        engine.beginCandleCycle(900L, 1_800L, 70_000.0, "UP-1", "DOWN-1", false);
        engine.setCurrentClockMs(901_000L);

        // 1. FAK 5 shares @ $0.15 ($0.75 < $1.00) -> REJECTED
        strategy.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "fak-sub-dollar", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.150"), new BigDecimal("5"), OrderType.FAK
        ));
        assertThat(strategy.reports).hasSize(1);
        assertThat(strategy.reports.getLast().status()).isEqualTo("REJECTED");

        // 2. Non-post-only GTC 5 shares @ $0.15 ($0.75 < $1.00) -> REJECTED
        strategy.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "gtc-sub-dollar", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.150"), new BigDecimal("5"), OrderType.GTC
        ));
        assertThat(strategy.reports).hasSize(2);
        assertThat(strategy.reports.getLast().status()).isEqualTo("REJECTED");

        // 3. GTC_POST_ONLY 4 shares @ $0.50 (< 5 shares) -> REJECTED
        strategy.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "po-below-5sh", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.500"), new BigDecimal("4"), OrderType.GTC_POST_ONLY
        ));
        assertThat(strategy.reports).hasSize(3);
        assertThat(strategy.reports.getLast().status()).isEqualTo("REJECTED");

        // 4. GTC_POST_ONLY 5 shares @ $0.15 ($0.75 notional, >= 5 shares) -> ACCEPTED as OPEN with exact $0.75 reserved!
        strategy.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "po-5sh-15c", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.150"), new BigDecimal("5"), OrderType.GTC_POST_ONLY
        ));
        assertThat(strategy.reports).hasSize(4);
        assertThat(strategy.reports.getLast().status()).isEqualTo("NEW");
        assertThat(strategy.ctx.getOpenOrders()).hasSize(1);
        assertThat(strategy.ctx.getOpenOrders().getFirst().originalShares()).isEqualTo(5.0);
        assertThat(strategy.ctx.getReservedBuyCollateralUsd()).isCloseTo(0.75, within(1e-9));
    }

    @Test
    @DisplayName("Should expose zero-GC resting depth, O(1) position VWAP, cached OpenOrders snapshot, and maker book mutations")
    void shouldProvideZeroGcStrategyContextQueriesAndMakerBookMutations() {
        PolymarketOrderBook book = createBalancedBook(901_000L);
        List<OrderBookQuote> makerQuotes = new ArrayList<>();
        TradingStrategy makerStrategy = new TradingStrategy() {
            StrategyContext ctx;

            @Override
            public void init(StrategyContext context) {
                this.ctx = context;
            }

            @Override
            public boolean requiresAllBookMutations() {
                return true;
            }

            @Override
            public void onExecutionReport(ExecutionReport report) {
            }

            @Override
            public void onOrderBookQuote(OrderBookQuote quote) {
                makerQuotes.add(quote);
            }
        };

        CoreTradingEngine engine = new CoreTradingEngine(
                book,
                List.of(
                        new SpotTwapIndicator(),
                        new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults())
                ),
                makerStrategy,
                "BTC",
                500.0
        );
        SimulatedClobExecutionEngine simClob = new SimulatedClobExecutionEngine(book, 0L, 0L, 0L, 0L);
        simClob.bind((ts, action) -> action.run(), engine::onExecutionReport);
        engine.setExecutionGateway(simClob);
        engine.beginCandleCycle(900L, 1_800L, 70_000.0, "UP-1", "DOWN-1", false);
        engine.setCurrentClockMs(901_000L);

        StrategyContext ctx = engine;
        assertThat(ctx.getRestingDepthAtTick(TradeDirection.UP, true, 4800)).isCloseTo(100.0, within(1e-9));
        assertThat(ctx.getOpenOrderCount()).isZero();
        assertThat(ctx.getOpenPositionVwap(TradeDirection.UP)).isZero();

        // Dispatch initial quote, then mutate bestBid - 1c (4700) without touching BBO or ask depth1c
        engine.onOrderBookUpdated(901_010L);
        assertThat(makerQuotes).hasSize(1);
        book.applyTickDelta(true, true, 4700, 85.0, 901_020L);
        engine.onOrderBookUpdated(901_020L);
        assertThat(makerQuotes).hasSize(2);
        assertThat(ctx.getRestingDepthAtTick(TradeDirection.UP, true, 4700)).isCloseTo(85.0, within(1e-9));

        // Submit resting order and verify cached OpenOrders snapshot identity on repeated reads
        ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "mk-cache-1", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.470"), new BigDecimal("10"), OrderType.GTC_POST_ONLY
        ));
        assertThat(ctx.getOpenOrderCount()).isEqualTo(1);
        List<OpenOrder> snap1 = ctx.getOpenOrders();
        List<OpenOrder> snap2 = ctx.getOpenOrders();
        assertThat(snap2).isSameAs(snap1);

        // Partial fill of 4 sh @ 0.47 updates snapshot + O(1) VWAP
        simClob.onLastTrade(true, false, 4700, 89.0, 901_030L, 901_030L);
        List<OpenOrder> snapAfterPartial = ctx.getOpenOrders();
        assertThat(snapAfterPartial).isNotSameAs(snap1);
        assertThat(snapAfterPartial.getFirst().remainingShares()).isCloseTo(6.0, within(1e-9));
        assertThat(ctx.getOpenShares(TradeDirection.UP)).isCloseTo(4.0, within(1e-9));
        assertThat(ctx.getOpenPositionVwap(TradeDirection.UP)).isCloseTo(0.47, within(1e-9));

        // Add second position via taker buy of 6 sh @ 0.52 -> VWAP = (4*0.47 + 6*0.52)/10 = 0.500
        ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "tk-add-2", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.520"), new BigDecimal("6"), OrderType.FAK
        ));
        assertThat(ctx.getOpenShares(TradeDirection.UP)).isCloseTo(10.0, within(1e-9));
        assertThat(ctx.getOpenPositionVwap(TradeDirection.UP)).isCloseTo(0.50, within(1e-9));

        // Partial FIFO SELL of 4 sh closes the 0.47 position -> remaining 6 sh @ 0.52 VWAP!
        ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "sell-fifo", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "SELL", new BigDecimal("0.480"), new BigDecimal("4"), OrderType.FAK
        ));
        assertThat(ctx.getOpenShares(TradeDirection.UP)).isCloseTo(6.0, within(1e-9));
        assertThat(ctx.getOpenPositionVwap(TradeDirection.UP)).isCloseTo(0.52, within(1e-9));
    }

    @Test
    @DisplayName("Should preserve LIVE pending settlement across clock flushes, balance syncs, and failed mid-candle MERGE fallback")
    void shouldPreserveLivePendingSettlementAndFallbackFailedMergeIntoRedeem() {
        PolymarketOrderBook book = createBalancedBook(901_000L);
        RecordingStrategy strategy = new RecordingStrategy();
        CoreTradingEngine engine = new CoreTradingEngine(
                book,
                List.of(
                        new SpotTwapIndicator(),
                        new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults())
                ),
                strategy,
                "BTC",
                100.0
        );

        List<Double> scheduledRedeems = new ArrayList<>();
        engine.setExecutionGateway(new OrderExecutionGateway() {
            @Override
            public void executeOrder(
                    OrderCommand command, TradeDirection side, boolean isBuy,
                    int limitPriceMc, double normalizedShares, long submitTimestampMs) {
                engine.onExecutionReport(new ExecutionReport(
                        command.clientOrderId(), "0x-" + command.clientOrderId(), "FILLED",
                        command.price(), BigDecimal.valueOf(normalizedShares), submitTimestampMs, "Filled", true
                ), submitTimestampMs, 5L);
            }

            @Override
            public boolean supportsLivePositionSettlement() {
                return true;
            }

            @Override
            public void scheduleRedeemPositions(long settledCandleStartSec, double expectedPayoutUsd, long resolutionTimestampMs) {
                scheduledRedeems.add(expectedPayoutUsd);
            }
        });

        engine.beginCandleCycle(900L, 1_800L, 70_000.0, "UP-1", "DOWN-1", false);
        engine.setCurrentClockMs(910_000L);

        // Open 5 UP @ $0.48 ($2.40) and 5 DOWN @ $0.48 ($2.40) -> cash = $95.20
        strategy.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "live-up-5", "mkt-1", "UP-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.480"), new BigDecimal("5"), OrderType.GTC_POST_ONLY));
        strategy.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "live-dn-5", "mkt-1", "DOWN-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.480"), new BigDecimal("5"), OrderType.GTC_POST_ONLY));
        assertThat(engine.getCashBalanceUsd()).isCloseTo(95.20, within(1e-9));

        // Request LIVE MERGE -> pendingSettlementUsd = $5.00, realizedEquity = $100.20
        assertThat(engine.requestMergePairedPositions()).isEqualTo(5L);
        assertThat(engine.getPendingSettlementUsd()).isCloseTo(5.00, within(1e-9));

        // Simulate mid-candle LIVE MERGE failure -> unmerged pair stays in pendingSettlementUsd and schedules $5.00 REDEEM at T_end!
        engine.onLiveMergeCompleted(5.00, false);
        assertThat(engine.getPendingSettlementUsd()).isCloseTo(5.00, within(1e-9));
        engine.syncLiveCollateralBalanceUsd(95.20);
        assertThat(engine.getRealizedEquityUsd()).isCloseTo(100.20, within(1e-9));

        // Resolve candle with empty openPositions -> must still schedule $5.00 REDEEM and keep pendingSettlementUsd = $5.00 across flushes!
        engine.resolveCandle(TradeDirection.UP, 70_100.0, 1_800_000L);
        assertThat(scheduledRedeems).containsExactly(5.00);
        assertThat(engine.getPendingSettlementUsd()).isCloseTo(5.00, within(1e-9));

        // Advancing clock (triggering flushMaturedSettlements) must NOT wipe LIVE pendingSettlementUsd!
        engine.advanceAndFlushSettlements(1_805_000L);
        assertThat(engine.getPendingSettlementUsd()).isCloseTo(5.00, within(1e-9));
        engine.syncLiveCollateralBalanceUsd(95.20);
        assertThat(engine.getRealizedEquityUsd()).isCloseTo(100.20, within(1e-9));

        // Completing LIVE REDEEM releases $5.00 to cashBalanceUsd ($100.20) and clears pendingSettlementUsd
        engine.onLiveRedeemCompleted(900L, 5.00);
        assertThat(engine.getPendingSettlementUsd()).isCloseTo(0.0, within(1e-9));
        assertThat(engine.getCashBalanceUsd()).isCloseTo(100.20, within(1e-9));
    }

    @Test
    @DisplayName("Should subtract own resting quotes on LIVE gateway so computePeerBookImbalance matches PAPER/BACKTEST exactly")
    void shouldNeutralizeOwnRestingOrdersInComputePeerBookImbalanceOnLiveGateway() {
        // 1. Simulated gateway (PAPER / BACKTEST): book contains ONLY peer liquidity (UP bid @ $0.80 = 40 sh, UP ask @ $0.83 = 120 sh)
        PolymarketOrderBook simBook = new PolymarketOrderBook();
        simBook.setMarketTokenIds("UP-1", "DOWN-1");
        simBook.applyTickDelta(true, true, 8000, 40.0, 1_000L);
        simBook.applyTickDelta(true, false, 8300, 120.0, 1_000L);

        RecordingStrategy simStrat = new RecordingStrategy();
        CoreTradingEngine simEngine = new CoreTradingEngine(
                simBook, List.of(new SpotTwapIndicator()), simStrat, "BTC", 1_000.0);
        SimulatedClobExecutionEngine simGateway = new SimulatedClobExecutionEngine(simBook, 0L, 0L, 0L, 0L);
        simGateway.bind((ts, act) -> act.run(), simEngine::onExecutionReport);
        simEngine.setExecutionGateway(simGateway);
        simEngine.beginCandleCycle(900L, 1_800L, 70_000.0, "UP-1", "DOWN-1", false);
        simEngine.setCurrentClockMs(905_000L);

        // Submit stepped-inside BUY 100 UP @ $0.81 and pairing BUY 50 DOWN @ $0.17 (mirrored UP ask @ $0.83)
        simStrat.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "sim-u", "mkt-1", "UP-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.810"), new BigDecimal("100"), OrderType.GTC_POST_ONLY));
        simStrat.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "sim-d", "mkt-1", "DOWN-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.170"), new BigDecimal("50"), OrderType.GTC_POST_ONLY));

        double expectedSimObiUp = simStrat.ctx.computePeerBookImbalance(TradeDirection.UP, 300, 100.0, 25.0);

        // 2. LIVE gateway: public /ws/market feed INCLUDES our own 100 sh @ $0.81 UP bid and 50 sh @ $0.17 DOWN bid (+$0.83 UP ask -> 170 sh)!
        PolymarketOrderBook liveBook = new PolymarketOrderBook();
        liveBook.setMarketTokenIds("UP-1", "DOWN-1");
        liveBook.applyTickDelta(true, true, 8000, 40.0, 1_000L);
        liveBook.applyTickDelta(true, true, 8100, 100.0, 1_005L);
        liveBook.applyTickDelta(true, false, 8300, 170.0, 1_005L);
        liveBook.applyTickDelta(false, true, 1700, 170.0, 1_005L);

        RecordingStrategy liveStrat = new RecordingStrategy();
        CoreTradingEngine liveEngine = new CoreTradingEngine(
                liveBook, List.of(new SpotTwapIndicator()), liveStrat, "BTC", 1_000.0);
        liveEngine.setExecutionGateway((command, side, isBuy, limitPriceMc, normalizedShares, submitTs) ->
                liveEngine.onExecutionReport(new ExecutionReport(
                        command.clientOrderId(), "0x-" + command.clientOrderId(), "NEW",
                        command.price(), BigDecimal.ZERO, submitTs, "Resting", true), submitTs, 5L));
        liveEngine.beginCandleCycle(900L, 1_800L, 70_000.0, "UP-1", "DOWN-1", false);
        liveEngine.setCurrentClockMs(905_000L);

        liveStrat.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "live-u", "mkt-1", "UP-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.810"), new BigDecimal("100"), OrderType.GTC_POST_ONLY));
        liveStrat.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "live-d", "mkt-1", "DOWN-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.170"), new BigDecimal("50"), OrderType.GTC_POST_ONLY));

        double liveObiUp = liveStrat.ctx.computePeerBookImbalance(TradeDirection.UP, 300, 100.0, 25.0);
        double liveObiDown = liveStrat.ctx.computePeerBookImbalance(TradeDirection.DOWN, 300, 100.0, 25.0);

        assertThat(liveObiUp).isCloseTo(expectedSimObiUp, within(1e-12));
        assertThat(liveObiDown).isCloseTo(-expectedSimObiUp, within(1e-12));

        // 3. Wrapped PAPER gateway (delegating wrapper with isSimulated() == true, matching StrategyTradingEngine PAPER mode):
        //    private paper book holds ONLY peer liquidity, so own simulated resting orders must NOT be subtracted!
        PolymarketOrderBook paperBook = new PolymarketOrderBook();
        paperBook.setMarketTokenIds("UP-1", "DOWN-1");
        paperBook.applyTickDelta(true, true, 8000, 40.0, 1_000L);
        paperBook.applyTickDelta(true, false, 8300, 120.0, 1_000L);

        RecordingStrategy paperStrat = new RecordingStrategy();
        CoreTradingEngine paperEngine = new CoreTradingEngine(
                paperBook, List.of(new SpotTwapIndicator()), paperStrat, "BTC", 1_000.0);
        SimulatedClobExecutionEngine paperSim = new SimulatedClobExecutionEngine(paperBook, 0L, 0L, 0L, 0L);
        paperSim.bind((ts, act) -> act.run(), paperEngine::onExecutionReport);
        paperEngine.setExecutionGateway(new OrderExecutionGateway() {
            @Override
            public boolean isSimulated() {
                return true;
            }

            @Override
            public void executeOrder(
                    OrderCommand command, TradeDirection side, boolean isBuy,
                    int limitPriceMc, double normalizedShares, long submitTs) {
                paperSim.executeOrder(command, side, isBuy, limitPriceMc, normalizedShares, submitTs);
            }
        });
        paperEngine.beginCandleCycle(900L, 1_800L, 70_000.0, "UP-1", "DOWN-1", false);
        paperEngine.setCurrentClockMs(905_000L);

        paperStrat.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "paper-u", "mkt-1", "UP-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.800"), new BigDecimal("25"), OrderType.GTC_POST_ONLY));
        paperStrat.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "paper-d", "mkt-1", "DOWN-1", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.170"), new BigDecimal("50"), OrderType.GTC_POST_ONLY));

        assertThat(paperStrat.ctx.computePeerBookImbalance(TradeDirection.UP, 300, 100.0, 25.0))
                .isCloseTo(expectedSimObiUp, within(1e-12));
    }

    @Test
    @DisplayName("Should apply CLOB maker latency strictly outbound and pure network latency inbound for place, cancel, and passive fills")
    void shouldApplyClobLatencyOutboundOnlyAndNetworkLatencyBothWaysForMaker() {
        PolymarketOrderBook book = createBalancedBook(1_000L);
        RecordingStrategy strategy = new RecordingStrategy();
        CoreTradingEngine engine = new CoreTradingEngine(
                book,
                List.of(
                        new SpotTwapIndicator(),
                        new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults())
                ),
                strategy,
                "BTC",
                1_000.0
        );
        // 15ms one-way network + 970ms maker CLOB queue + 0ms extra /ws/user lag -> 985ms outbound, 15ms inbound (1000ms RTT)
        SimulatedClobExecutionEngine simClob = new SimulatedClobExecutionEngine(book, 15L, 190L, 970L, 0L);
        assertThat(simClob.computeNetworkOneWayDelayMs()).isEqualTo(15L);
        assertThat(simClob.computeMakerOutboundDelayMs()).isEqualTo(985L);
        assertThat(simClob.computeTakerOutboundDelayMs(1_000L)).isEqualTo(205L);

        PriorityQueue<ScheduledTask> pq = new PriorityQueue<>(
                Comparator.comparingLong(ScheduledTask::tsMs).thenComparingLong(ScheduledTask::seq));
        long[] seq = {0L};
        simClob.bind((ts, action) -> pq.add(new ScheduledTask(ts, ++seq[0], action)), engine::onExecutionReport);
        engine.setExecutionGateway(simClob);
        engine.beginCandleCycle(100L, 1_000L, 70_000.0, "UP-1", "DOWN-1", false);

        // 1. Place passive maker order at t=1000ms -> rests at 1985ms (985ms outbound), NEW report at 2000ms (+15ms network)
        engine.setCurrentClockMs(1_000L);
        strategy.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "maker-split-1", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.480"), new BigDecimal("50"), OrderType.GTC_POST_ONLY
        ));
        drainQueue(pq, engine, 1_984L);
        assertThat(simClob.getRestingOrderCount()).isZero();
        drainQueue(pq, engine, 1_999L);
        assertThat(simClob.getRestingOrderCount()).isEqualTo(1);
        assertThat(strategy.reports).isEmpty();
        drainQueue(pq, engine, 2_000L);
        assertThat(strategy.reports).hasSize(1);
        assertThat(strategy.reports.getLast().status()).isEqualTo("NEW");
        assertThat(strategy.reports.getLast().timestampMs()).isEqualTo(2_000L);

        // 2. Passive maker fill arrives on trade print at t=2500ms -> pure 15ms inbound return (2515ms), NO 970ms CLOB lag
        simClob.onLastTrade(true, false, 4800, 120.0, 2_500L, 2_500L);
        drainQueue(pq, engine, 2_514L);
        assertThat(strategy.reports).hasSize(1);
        drainQueue(pq, engine, 2_515L);
        assertThat(strategy.reports).hasSize(2);
        assertThat(strategy.reports.getLast().status()).isEqualTo("PARTIALLY_FILLED");
        assertThat(strategy.reports.getLast().timestampMs()).isEqualTo(2_515L);

        // 3. Cancel remaining resting order at t=3000ms -> arrives at CLOB at 3985ms (+985ms), CANCELLED ack at 4000ms (+15ms)
        engine.setCurrentClockMs(3_000L);
        strategy.ctx.getExecutionRouter().cancelOrder("maker-split-1");
        drainQueue(pq, engine, 3_984L);
        assertThat(simClob.getRestingOrderCount()).isEqualTo(1);
        drainQueue(pq, engine, 3_999L);
        assertThat(simClob.getRestingOrderCount()).isZero();
        assertThat(strategy.reports).hasSize(2);
        drainQueue(pq, engine, 4_000L);
        assertThat(strategy.reports).hasSize(3);
        assertThat(strategy.reports.getLast().status()).isEqualTo("CANCELLED");
        assertThat(strategy.reports.getLast().timestampMs()).isEqualTo(4_000L);
    }

    @Test
    @DisplayName("Should dispatch overlapped in-flight cancelOrder immediately using precomputed orderId and model adverse race before cancel arrival")
    void shouldDispatchOverlappedInFlightCancelOrderImmediatelyAndAllowAdverseFillBeforeArrival() {
        PolymarketOrderBook book = createBalancedBook(1_000L);
        RecordingStrategy strategy = new RecordingStrategy();
        CoreTradingEngine engine = new CoreTradingEngine(
                book,
                List.of(
                        new SpotTwapIndicator(),
                        new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults())
                ),
                strategy,
                "BTC",
                1_000.0
        );
        // 15ms network + 150ms maker CLOB -> 165ms outbound, 15ms HTTP return (180ms RTT), 120ms /ws/user fill lag (135ms fill return)
        SimulatedClobExecutionEngine simClob = new SimulatedClobExecutionEngine(book, 15L, 190L, 150L, 120L);
        PriorityQueue<ScheduledTask> pq = new PriorityQueue<>(
                Comparator.comparingLong(ScheduledTask::tsMs).thenComparingLong(ScheduledTask::seq));
        long[] seq = {0L};
        simClob.bind((ts, action) -> pq.add(new ScheduledTask(ts, ++seq[0], action)), engine::onExecutionReport);
        engine.setExecutionGateway(simClob);
        engine.beginCandleCycle(100L, 1_000L, 70_000.0, "UP-1", "DOWN-1", false);

        // 1. Submit maker order A at t=1000ms -> rests at 1165ms, HTTP NEW ack at 1180ms.
        //    Cancel requested while POST /order is still in flight at t=1030ms -> overlapped DELETE arrives at 1030 + 165 = 1195ms!
        engine.setCurrentClockMs(1_000L);
        strategy.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "inflight-cancel-ok", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.480"), new BigDecimal("20"), OrderType.GTC_POST_ONLY
        ));
        engine.setCurrentClockMs(1_030L);
        strategy.ctx.getExecutionRouter().cancelOrder("inflight-cancel-ok");

        // Order rests at t=1165ms and stays exposed ONLY until overlapped DELETE arrives at t=1195ms (30ms exposure vs 180ms!)
        drainQueue(pq, engine, 1_165L);
        assertThat(simClob.getRestingOrderCount()).isEqualTo(1);
        drainQueue(pq, engine, 1_180L);
        assertThat(strategy.reports).hasSize(1);
        assertThat(strategy.reports.getLast().status()).isEqualTo("NEW");
        assertThat(strategy.reports.getLast().timestampMs()).isEqualTo(1_180L);
        assertThat(simClob.getRestingOrderCount()).isEqualTo(1);

        // At t=1194ms (1ms before overlapped DELETE arrives at CLOB), order is still resting; at t=1195ms it is removed!
        drainQueue(pq, engine, 1_194L);
        assertThat(simClob.getRestingOrderCount()).isEqualTo(1);
        drainQueue(pq, engine, 1_195L);
        assertThat(simClob.getRestingOrderCount()).isZero();
        drainQueue(pq, engine, 1_210L);
        assertThat(strategy.reports).hasSize(2);
        assertThat(strategy.reports.getLast().status()).isEqualTo("CANCELLED");
        assertThat(strategy.reports.getLast().timestampMs()).isEqualTo(1_210L);

        // 2. Second order B: submitted at t=2000ms (rests at 2165ms), cancelled in flight at t=2100ms (overlapped DELETE arrives at 2265ms),
        //    adversely filled at t=2200ms (inside the 165..265ms race window before overlapped DELETE arrives!)
        engine.setCurrentClockMs(2_000L);
        strategy.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "inflight-adverse", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.490"), new BigDecimal("20"), OrderType.GTC_POST_ONLY
        ));
        engine.setCurrentClockMs(2_100L);
        strategy.ctx.getExecutionRouter().cancelOrder("inflight-adverse");
        drainQueue(pq, engine, 2_190L);
        assertThat(simClob.getRestingOrderCount()).isEqualTo(1);

        // Aggressive trade hits 0.490 UP at t=2200ms -> fills before overlapped DELETE arrives at 2265ms!
        // /ws/user fill notification arrives at 2200 + 15 + 120 = 2335ms; HTTP ambiguous not_canceled arrives at 2265 + 15 = 2280ms
        // and holds in AWAITING_WS_RESOLUTION (emitting neither premature CANCELLED nor retry-spamming CANCEL_REJECTED).
        simClob.onLastTrade(true, false, 4900, 25.0, 2_200L, 2_200L);
        assertThat(simClob.getRestingOrderCount()).isZero();
        drainQueue(pq, engine, 2_280L);
        assertThat(strategy.reports.getLast().status()).isEqualTo("NEW");
        assertThat(engine.getOpenOrders()).hasSize(1);
        drainQueue(pq, engine, 2_334L);
        assertThat(engine.getOpenShares(TradeDirection.UP)).isZero();
        drainQueue(pq, engine, 2_335L);
        assertThat(strategy.reports.getLast().status()).isEqualTo("FILLED");
        assertThat(strategy.reports.getLast().timestampMs()).isEqualTo(2_335L);
        assertThat(engine.getOpenShares(TradeDirection.UP)).isCloseTo(20.0, within(1e-6));
    }

    @Test
    @DisplayName("Should not emit spurious cancel for in-flight POST_ONLY rejection and should cancel in-flight orders early on cancelAllOrders")
    void shouldHandleInFlightRejectedPostOnlyAndCancelAllOrders() {
        PolymarketOrderBook book = createBalancedBook(1_000L);
        RecordingStrategy strategy = new RecordingStrategy();
        CoreTradingEngine engine = new CoreTradingEngine(
                book,
                List.of(
                        new SpotTwapIndicator(),
                        new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults())
                ),
                strategy,
                "BTC",
                1_000.0
        );
        SimulatedClobExecutionEngine simClob = new SimulatedClobExecutionEngine(book, 15L, 190L, 150L, 100L);
        PriorityQueue<ScheduledTask> pq = new PriorityQueue<>(
                Comparator.comparingLong(ScheduledTask::tsMs).thenComparingLong(ScheduledTask::seq));
        long[] seq = {0L};
        simClob.bind((ts, action) -> pq.add(new ScheduledTask(ts, ++seq[0], action)), engine::onExecutionReport);
        engine.setExecutionGateway(simClob);
        engine.beginCandleCycle(100L, 1_000L, 70_000.0, "UP-1", "DOWN-1", false);

        // 1. Marketable POST_ONLY cancelled while in flight -> REJECTED at 1180ms, NO follow-up CANCEL_REJECTED
        engine.setCurrentClockMs(1_000L);
        strategy.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "rej-po-1", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.520"), new BigDecimal("10"), OrderType.GTC_POST_ONLY
        ));
        engine.setCurrentClockMs(1_020L);
        strategy.ctx.getExecutionRouter().cancelOrder("rej-po-1");
        drainQueue(pq, engine, 2_000L);
        assertThat(strategy.reports).hasSize(1);
        assertThat(strategy.reports.getFirst().status()).isEqualTo("REJECTED");

        // 2. One already-acked resting order + one in-flight order when cancelAllOrders is called at t=3020ms
        engine.setCurrentClockMs(2_500L);
        strategy.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "acked-1", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.470"), new BigDecimal("10"), OrderType.GTC_POST_ONLY
        ));
        drainQueue(pq, engine, 2_700L); // acked-1 is resting and acknowledged at 2680ms

        engine.setCurrentClockMs(3_000L);
        strategy.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "inflight-2", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.480"), new BigDecimal("10"), OrderType.GTC_POST_ONLY
        ));
        engine.setCurrentClockMs(3_020L);
        strategy.ctx.getExecutionRouter().cancelAllOrders();

        // inflight-2 rests at 3165ms (acks NEW at 3180ms); bulk overlapped cancel sent at 3020ms arrives at 3020 + 165 = 3185ms
        // and removes BOTH acked-1 and inflight-2 in one atomic batch (CANCELLED reports delivered at 3200ms)!
        drainQueue(pq, engine, 3_180L);
        assertThat(simClob.getRestingOrderCount()).isEqualTo(2);
        assertThat(strategy.reports.stream().filter(r -> "inflight-2".equals(r.clientOrderId()) && "NEW".equals(r.status())).count()).isEqualTo(1);

        drainQueue(pq, engine, 3_200L);
        assertThat(simClob.getRestingOrderCount()).isZero();
        assertThat(strategy.reports.stream().filter(r -> "acked-1".equals(r.clientOrderId()) && "CANCELLED".equals(r.status())).count()).isEqualTo(1);
        assertThat(strategy.reports.stream().filter(r -> "inflight-2".equals(r.clientOrderId()) && "CANCELLED".equals(r.status())).count()).isEqualTo(1);
    }

    @Test
    @DisplayName("Should apply userWsLatencyMs to L2 strict cross-through passive fills while keeping HTTP acks on networkLatencyMs")
    void shouldApplyUserWsLatencyMsToStrictCrossThroughFills() {
        PolymarketOrderBook book = createBalancedBook(1_000L);
        RecordingStrategy strategy = new RecordingStrategy();
        CoreTradingEngine engine = new CoreTradingEngine(
                book,
                List.of(
                        new SpotTwapIndicator(),
                        new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults())
                ),
                strategy,
                "BTC",
                1_000.0
        );
        SimulatedClobExecutionEngine simClob = new SimulatedClobExecutionEngine(book, 15L, 190L, 10L, 120L);
        assertThat(simClob.getUserWsLatencyMs()).isEqualTo(120L);
        assertThat(simClob.computeUserWsInboundDelayMs()).isEqualTo(135L);

        PriorityQueue<ScheduledTask> pq = new PriorityQueue<>(
                Comparator.comparingLong(ScheduledTask::tsMs).thenComparingLong(ScheduledTask::seq));
        long[] seq = {0L};
        simClob.bind((ts, action) -> pq.add(new ScheduledTask(ts, ++seq[0], action)), engine::onExecutionReport);
        engine.setExecutionGateway(simClob);
        engine.beginCandleCycle(100L, 1_000L, 70_000.0, "UP-1", "DOWN-1", false);

        engine.setCurrentClockMs(1_000L);
        strategy.ctx.getExecutionRouter().submitOrder(new OrderCommand(
                "cross-ws-1", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.480"), new BigDecimal("20"), OrderType.GTC_POST_ONLY
        ));
        drainQueue(pq, engine, 1_040L); // rests at 1025ms, NEW ack at 1040ms
        assertThat(strategy.reports).hasSize(1);
        assertThat(strategy.reports.getLast().timestampMs()).isEqualTo(1_040L);

        // Strict cross-through at t=2000ms (ask drops to 0.470 < 0.480) -> /ws/user fill arrives at 2000 + 15 + 120 = 2135ms
        book.applyTickDelta(true, false, 4700, 30.0, 2_000L);
        simClob.onOrderBookMutated(2_000L);
        drainQueue(pq, engine, 2_134L);
        assertThat(strategy.reports).hasSize(1);
        drainQueue(pq, engine, 2_135L);
        assertThat(strategy.reports).hasSize(2);
        assertThat(strategy.reports.getLast().status()).isEqualTo("FILLED");
        assertThat(strategy.reports.getLast().timestampMs()).isEqualTo(2_135L);
    }
}
