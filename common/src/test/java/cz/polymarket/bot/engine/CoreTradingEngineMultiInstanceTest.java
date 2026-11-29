package cz.polymarket.bot.engine;

import cz.polymarket.bot.domain.OrderBookQuote;
import cz.polymarket.bot.domain.Timeframe;
import cz.polymarket.bot.domain.TradeRecord;
import cz.polymarket.bot.indicators.FastSpotMicroIndicator;
import cz.polymarket.bot.indicators.FastSpotMicroIndicatorConfig;
import cz.polymarket.bot.indicators.SpotTwapIndicator;
import cz.polymarket.bot.indicators.SpotTwapListener;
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
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for multi-instance {@link CoreTradingEngine} isolation, shared indicator listener non-clobbering,
 * {@link CollateralReservationGuard} shared live wallet coordination, per-instance bulk order cancellation,
 * and cooperative restart lifecycle delegation.
 */
class CoreTradingEngineMultiInstanceTest {

    @Test
    void shouldShareIndicatorsWithoutClobberingListenersAndPropagateRestartCallbacks() {
        SpotTwapIndicator twap = new SpotTwapIndicator();
        FastSpotMicroIndicator fastMicro = new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults());

        AtomicBoolean safeA = new AtomicBoolean(false);
        AtomicInteger shutdownCallsA = new AtomicInteger();
        AtomicInteger cancelCallsA = new AtomicInteger();
        AtomicInteger twapTicksA = new AtomicInteger();
        AtomicInteger twapTicksB = new AtomicInteger();

        Strategy5m strategyA = new Strategy5m(safeA, shutdownCallsA, cancelCallsA, twapTicksA);
        Strategy15m strategyB = new Strategy15m(twapTicksB);

        CoreTradingEngine engineA = new CoreTradingEngine(
                new PolymarketOrderBook(), List.of(twap, fastMicro), strategyA, "BTC", 1000.0);
        CoreTradingEngine engineB = new CoreTradingEngine(
                new PolymarketOrderBook(), List.of(twap, fastMicro), strategyB, "BTC", 1000.0);

        assertThat(engineA.getTimeframe()).isEqualTo(Timeframe.FIVE_MINUTES);
        assertThat(engineB.getTimeframe()).isEqualTo(Timeframe.FIFTEEN_MINUTES);

        // Detaching A must leave B attached and receiving TWAP events
        engineA.detachIndicatorListeners();
        long ts = 1_795_000_000_000L;
        twap.onUsdtUsdTrade(ts, 1.0);
        twap.onBinanceUsdtTrade(ts, 90_000.0, 1.0);
        twap.notifyListeners(ts, "BTCUSDT");

        assertThat(twapTicksA.get()).isZero();
        assertThat(twapTicksB.get()).isEqualTo(1);

        // Cooperative restart callbacks reach strategyA cleanly
        assertThat(strategyA.isSafeToRestart()).isFalse();
        strategyA.onShutdownRequested();
        assertThat(shutdownCallsA.get()).isEqualTo(1);
        safeA.set(true);
        assertThat(strategyA.isSafeToRestart()).isTrue();
        strategyA.onShutdownCancelled();
        assertThat(cancelCallsA.get()).isEqualTo(1);
    }

    @Test
    void shouldCoordinateSharedCollateralGuardAcrossConcurrentEnginesAndCancelOnlyOwnOrders() {
        SpotTwapIndicator twap = new SpotTwapIndicator();
        FastSpotMicroIndicator fastMicro = new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults());
        TestCollateralGuard sharedGuard = new TestCollateralGuard(100.0);

        NoopGateway gatewayA = new NoopGateway();
        NoopGateway gatewayB = new NoopGateway();

        CoreTradingEngine engineA = new CoreTradingEngine(
                new PolymarketOrderBook(), List.of(twap, fastMicro), new PassiveStrategy("A", Timeframe.FIVE_MINUTES), "BTC", 100.0);
        CoreTradingEngine engineB = new CoreTradingEngine(
                new PolymarketOrderBook(), List.of(twap, fastMicro), new PassiveStrategy("B", Timeframe.FIFTEEN_MINUTES), "BTC", 100.0);
        engineA.setExecutionGateway(gatewayA);
        engineB.setExecutionGateway(gatewayB);
        engineA.setCollateralReservationGuard("inst-a", sharedGuard);
        engineB.setCollateralReservationGuard("inst-b", sharedGuard);
        engineA.setMaxQuoteAgeMs(5_000L);
        engineB.setMaxQuoteAgeMs(5_000L);
        engineA.setEnforceClobMinimums(true);
        engineB.setEnforceClobMinimums(true);

        long candleStart = 1_795_000_000L;
        long ts = candleStart * 1_000L + 1_000L;
        engineA.setCurrentClockMs(ts);
        engineB.setCurrentClockMs(ts);
        engineA.beginCandleCycle(candleStart, candleStart + 300, 90_000.0, "tok-up", "tok-down", false);
        engineB.beginCandleCycle(candleStart, candleStart + 900, 90_000.0, "tok-up", "tok-down", false);

        OrderBookQuote quote = new OrderBookQuote(0.70, 0.50, 0.31, 0.29, 500.0, 500.0, ts);
        engineA.onDirectOrderBookQuote(quote);
        engineB.onDirectOrderBookQuote(quote);

        // Engine A places BUY 100 @ 0.70 ($70 reserved) -> accepted
        engineA.submitOrder(new OrderCommand("ord-a1", "mkt", "BTC-UP", Timeframe.FIVE_MINUTES,
                "BUY", BigDecimal.valueOf(0.70), BigDecimal.valueOf(100.0), OrderType.GTC_POST_ONLY));
        engineA.onExecutionReport(
                new ExecutionReport("ord-a1", "0xclob-a1", "NEW", BigDecimal.ZERO, BigDecimal.ZERO, ts + 100L, "ack", true),
                ts + 100L, 1L);
        assertThat(sharedGuard.getTotalReservedUsd()).isCloseTo(70.0, org.assertj.core.data.Offset.offset(1e-6));
        assertThat(sharedGuard.getAvailableGlobalUsd()).isCloseTo(30.0, org.assertj.core.data.Offset.offset(1e-6));

        // Engine B tries BUY 100 @ 0.50 ($50 needed, only $30 left) -> blocked by shared wallet guard
        engineB.submitOrder(new OrderCommand("ord-b1", "mkt", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", BigDecimal.valueOf(0.50), BigDecimal.valueOf(100.0), OrderType.GTC_POST_ONLY));
        assertThat(gatewayB.submittedClientIds).isEmpty();

        // Engine A calls cancelAllOrders() -> sends cancel request and releases $70 guard upon venue CANCELLED ack
        engineA.cancelAllOrders();
        assertThat(gatewayA.lastBatchCancelledClientIds).containsExactly("ord-a1");
        assertThat(gatewayA.lastBatchCancelledClobIds).containsExactly("0xclob-a1");
        assertThat(gatewayB.lastBatchCancelledClientIds).isEmpty();
        engineA.onExecutionReport(
                new ExecutionReport("ord-a1", "0xclob-a1", "CANCELLED", BigDecimal.ZERO, BigDecimal.ZERO, ts + 200L, "canceled", true),
                ts + 200L, 1L);
        assertThat(sharedGuard.getAvailableGlobalUsd()).isCloseTo(100.0, org.assertj.core.data.Offset.offset(1e-6));

        // Engine B can now place BUY 100 @ 0.50 ($50)
        engineB.submitOrder(new OrderCommand("ord-b2", "mkt", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", BigDecimal.valueOf(0.50), BigDecimal.valueOf(100.0), OrderType.GTC_POST_ONLY));
        assertThat(gatewayB.submittedClientIds).containsExactly("ord-b2");
        assertThat(sharedGuard.getTotalReservedUsd()).isCloseTo(50.0, org.assertj.core.data.Offset.offset(1e-6));
    }

    private static final class Strategy5m implements TradingStrategy, SpotTwapListener {
        private final AtomicBoolean safe;
        private final AtomicInteger shutdownCalls;
        private final AtomicInteger cancelCalls;
        private final AtomicInteger twapTicks;

        Strategy5m(AtomicBoolean safe, AtomicInteger shutdownCalls, AtomicInteger cancelCalls, AtomicInteger twapTicks) {
            this.safe = safe;
            this.shutdownCalls = shutdownCalls;
            this.cancelCalls = cancelCalls;
            this.twapTicks = twapTicks;
        }

        @Override
        public String getName() {
            return "StratA";
        }

        @Override
        public Timeframe getTimeframe() {
            return Timeframe.FIVE_MINUTES;
        }

        @Override
        public void init(StrategyContext context) {
            assertThat(context.getTimeframe()).isEqualTo(Timeframe.FIVE_MINUTES);
        }

        @Override
        public void onExecutionReport(ExecutionReport report) {
        }

        @Override
        public void onSpotTwap(long timestampMs, String symbol, double spotPrice, double twap60sPrice) {
            twapTicks.incrementAndGet();
        }

        @Override
        public void onShutdownRequested() {
            shutdownCalls.incrementAndGet();
        }

        @Override
        public void onShutdownCancelled() {
            cancelCalls.incrementAndGet();
        }

        @Override
        public boolean isSafeToRestart() {
            return safe.get();
        }
    }

    private static final class Strategy15m implements TradingStrategy, SpotTwapListener {
        private final AtomicInteger twapTicks;

        Strategy15m(AtomicInteger twapTicks) {
            this.twapTicks = twapTicks;
        }

        @Override
        public String getName() {
            return "StratB";
        }

        @Override
        public Timeframe getTimeframe() {
            return Timeframe.FIFTEEN_MINUTES;
        }

        @Override
        public void init(StrategyContext context) {
            assertThat(context.getTimeframe()).isEqualTo(Timeframe.FIFTEEN_MINUTES);
        }

        @Override
        public void onExecutionReport(ExecutionReport report) {
        }

        @Override
        public void onSpotTwap(long timestampMs, String symbol, double spotPrice, double twap60sPrice) {
            twapTicks.incrementAndGet();
        }
    }

    private static final class PassiveStrategy implements TradingStrategy {
        private final String name;
        private final Timeframe timeframe;

        PassiveStrategy(String name, Timeframe timeframe) {
            this.name = name;
            this.timeframe = timeframe;
        }

        @Override
        public String getName() {
            return name;
        }

        @Override
        public Timeframe getTimeframe() {
            return timeframe;
        }

        @Override
        public void init(StrategyContext context) {
        }

        @Override
        public void onExecutionReport(ExecutionReport report) {
        }
    }

    private static final class TestCollateralGuard implements CollateralReservationGuard {
        private double walletBalanceUsd;
        private double totalReservedUsd = 0.0;
        private final Map<String, Double> reservedByInstance = new ConcurrentHashMap<>();

        TestCollateralGuard(double walletBalanceUsd) {
            this.walletBalanceUsd = walletBalanceUsd;
        }

        @Override
        public synchronized boolean tryReserveBuyCollateral(String instanceId, double amountUsd) {
            if (getAvailableGlobalUsd() + 1e-6 < amountUsd) {
                return false;
            }
            totalReservedUsd += amountUsd;
            reservedByInstance.merge(instanceId, amountUsd, Double::sum);
            return true;
        }

        @Override
        public synchronized void releaseBuyCollateral(String instanceId, double amountUsd) {
            double current = reservedByInstance.getOrDefault(instanceId, 0.0);
            double release = Math.min(current, amountUsd);
            reservedByInstance.put(instanceId, Math.max(0.0, current - release));
            totalReservedUsd = Math.max(0.0, totalReservedUsd - release);
        }

        @Override
        public synchronized void releaseAllForInstance(String instanceId) {
            Double removed = reservedByInstance.remove(instanceId);
            if (removed != null) {
                totalReservedUsd = Math.max(0.0, totalReservedUsd - removed);
            }
        }

        @Override
        public synchronized void onBuyFillSettled(String instanceId, double spentUsd) {
            walletBalanceUsd = Math.max(0.0, walletBalanceUsd - spentUsd);
        }

        @Override
        public synchronized void onSellFillProceeds(String instanceId, double proceedsUsd) {
            walletBalanceUsd += proceedsUsd;
        }

        @Override
        public synchronized double getAvailableGlobalUsd() {
            return Math.max(0.0, walletBalanceUsd - totalReservedUsd);
        }

        synchronized double getTotalReservedUsd() {
            return totalReservedUsd;
        }
    }

    private static final class NoopGateway implements OrderExecutionGateway {
        final List<String> submittedClientIds = new ArrayList<>();
        final List<String> lastBatchCancelledClientIds = new ArrayList<>();
        final List<String> lastBatchCancelledClobIds = new ArrayList<>();

        @Override
        public void executeOrder(OrderCommand command, TradeDirection side, boolean isBuy,
                                 int limitPriceMc, double normalizedShares, long submitTimestampMs) {
            submittedClientIds.add(command.clientOrderId());
        }

        @Override
        public void cancelOrder(String clientOrderId, String clobOrderId, long cancelTimestampMs) {
        }

        @Override
        public void cancelAllOrders(List<String> clientOrderIds, List<String> clobOrderIds, long cancelTimestampMs) {
            lastBatchCancelledClientIds.clear();
            lastBatchCancelledClientIds.addAll(clientOrderIds);
            lastBatchCancelledClobIds.clear();
            lastBatchCancelledClobIds.addAll(clobOrderIds);
        }
    }
}
