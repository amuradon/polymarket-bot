package cz.polymarket.bot.engine;

import cz.polymarket.bot.domain.OrderBookQuote;
import cz.polymarket.bot.domain.Timeframe;
import cz.polymarket.bot.domain.TradeRecord;
import cz.polymarket.bot.indicators.FastSpotMicroIndicator;
import cz.polymarket.bot.indicators.FastSpotMicroIndicatorConfig;
import cz.polymarket.bot.indicators.SpotTwapIndicator;
import cz.polymarket.bot.indicators.SpotTwapIndicatorConfig;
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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

/**
 * Deterministic synthetic tests verifying {@link CoreTradingEngine} and {@link SimulatedClobExecutionEngine}.
 */
class CoreTradingEngineTest {

    private record ScheduledTask(long tsMs, long seq, Runnable action) {}

    @Test
    @DisplayName("Should reject FAK order when maker pulls liquidity during 196ms Taker Speed Bump")
    void shouldRejectFakOrderWhenLiquidityDisappearsDuringSpeedBump() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        book.setMarketTokenIds("UP-1", "DOWN-1");
        book.applyTickDelta(true, true, 4900, 200.0, 1_000L);
        book.applyTickDelta(true, false, 5000, 50.0, 1_000L);
        book.applyTickDelta(false, true, 4900, 200.0, 1_000L);
        book.applyTickDelta(false, false, 5100, 200.0, 1_000L);
        book.setLastObservedOneWayLatencyMs(5L);

        List<ExecutionReport> receivedReports = new ArrayList<>();
        TradingStrategy probeStrategy = new TradingStrategy() {
            private StrategyContext ctx;

            @Override
            public void init(StrategyContext context) {
                this.ctx = context;
            }

            @Override
            public void onExecutionReport(ExecutionReport report) {
                receivedReports.add(report);
            }

            @Override
            public double getLastModelProbabilityUp() {
                return 0.65;
            }
        };

        CoreTradingEngine engine = new CoreTradingEngine(
                book,
                List.of(
                        new SpotTwapIndicator(SpotTwapIndicatorConfig.defaults()),
                        new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults())
                ),
                probeStrategy,
                "BTC",
                1_000.0
        );

        SimulatedClobExecutionEngine simClob = new SimulatedClobExecutionEngine(book, 190L, 10L, 0L);
        assertThat(simClob.computeTakerOutboundDelayMs(1_000L)).isEqualTo(197L);
        assertThat(simClob.computeNetworkOneWayDelayMs(1_000L)).isEqualTo(7L);

        PriorityQueue<ScheduledTask> pq = new PriorityQueue<>(
                Comparator.comparingLong(ScheduledTask::tsMs).thenComparingLong(ScheduledTask::seq));
        long[] seqGen = {0L};
        simClob.bind((ts, action) -> pq.add(new ScheduledTask(ts, ++seqGen[0], action)), engine::onExecutionReport);
        engine.setExecutionGateway(simClob);

        engine.setCurrentClockMs(1_000L);
        engine.submitOrder(new OrderCommand(
                "fak-1", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.510"), new BigDecimal("25"), OrderType.FAK
        ));

        // At t = 1_120ms (before tMatch = 1_196ms), maker pulls both UP ask @ 0.50 and complementary DOWN bid @ 0.49 (UP ask 0.51)
        book.applyTickDelta(true, false, 5000, 0.0, 1_120L);
        book.applyTickDelta(false, true, 4900, 0.0, 1_120L);
        book.applyTickDelta(true, false, 5800, 200.0, 1_120L);

        while (!pq.isEmpty()) {
            ScheduledTask task = pq.poll();
            engine.setCurrentClockMs(task.tsMs());
            task.action().run();
        }

        assertThat(receivedReports).hasSize(1);
        assertThat(receivedReports.getFirst().status()).isEqualTo("REJECTED");
        assertThat(receivedReports.getFirst().message()).contains("no orders found to match with FAK order");
        assertThat(engine.getOrdersSubmitted()).isEqualTo(1L);
        assertThat(engine.getOrdersRejected()).isEqualTo(1L);
        assertThat(engine.getOrdersFilled()).isZero();
        assertThat(engine.getAccountBalanceUsd()).isCloseTo(1_000.0, within(1e-6));
    }

    @Test
    @DisplayName("Should reserve collateral across multi-clip BUY orders, close FIFO on SELL, and preserve strategy state across candles")
    void shouldHandleMultiClipCollateralFifoSellAndContinuousCandleRollover() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        book.setMarketTokenIds("UP-1", "DOWN-1");
        book.applyTickDelta(true, true, 4900, 200.0, 1_000L);
        book.applyTickDelta(true, false, 5000, 40.0, 1_000L);
        book.applyTickDelta(true, false, 5200, 60.0, 1_000L);
        book.applyTickDelta(false, true, 4800, 100.0, 1_000L);
        book.applyTickDelta(false, false, 5000, 100.0, 1_000L);

        int[] resetCount = {0};
        TradingStrategy spyStrategy = new TradingStrategy() {
            @Override
            public void init(StrategyContext context) {
            }

            @Override
            public void reset() {
                resetCount[0]++;
            }

            @Override
            public void onExecutionReport(ExecutionReport report) {
            }

            @Override
            public double getLastModelProbabilityUp() {
                return 0.68;
            }
        };

        CoreTradingEngine engine = new CoreTradingEngine(
                book,
                List.of(
                        new SpotTwapIndicator(SpotTwapIndicatorConfig.defaults()),
                        new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults())
                ),
                spyStrategy,
                "BTC",
                60.0 // Tight $60 initial capital!
        );
        SimulatedClobExecutionEngine simClob = new SimulatedClobExecutionEngine(book, 0L, 0L, 0L);
        simClob.bind(null, engine::onExecutionReport);
        engine.setExecutionGateway(simClob);
        engine.beginCandleCycle(1_800_000L, 1_800_900L, 70_000.0, "UP-1", "DOWN-1", false);

        // Clip 1: BUY 40 shares @ 0.50 ($20.00 + $0.70 fee = $20.70) -> succeeds
        engine.setCurrentClockMs(1_800_100_000L);
        engine.submitOrder(new OrderCommand(
                "buy-1", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.550"), new BigDecimal("40"), OrderType.FAK
        ));
        // Clip 2: BUY 40 shares @ 0.52 ($20.80 + $0.6989 fee = $21.50) -> succeeds (cash remaining ~$17.80)
        engine.setCurrentClockMs(1_800_200_000L);
        engine.submitOrder(new OrderCommand(
                "buy-2", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.550"), new BigDecimal("40"), OrderType.FAK
        ));
        // Clip 3: BUY 40 shares ($22+ required > ~$17.80 free cash) -> MUST reject for insufficient balance!
        engine.setCurrentClockMs(1_800_300_000L);
        engine.submitOrder(new OrderCommand(
                "buy-3", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.550"), new BigDecimal("40"), OrderType.FAK
        ));

        assertThat(engine.getOrdersFilled()).isEqualTo(2L);
        assertThat(engine.getOrdersRejected()).isZero();
        assertThat(engine.getOrdersRejectedLocal()).isEqualTo(1L);
        assertThat(engine.getOpenPositions()).hasSize(2);
        assertThat(engine.getOpenPositions().getFirst().modelProbability()).isCloseTo(0.68, within(1e-6));

        // Market rallies to 0.75/0.77; partial FIFO SELL of 50 shares @ 0.75 closes all 40 of buy-1 + 10 of buy-2
        book.applyTickDelta(true, false, 5200, 0.0, 1_800_350_000L);
        book.applyTickDelta(true, false, 7700, 200.0, 1_800_350_000L);
        book.applyTickDelta(true, true, 7500, 200.0, 1_800_350_000L);
        engine.setCurrentClockMs(1_800_400_000L);
        engine.submitOrder(new OrderCommand(
                "sell-1", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "SELL", new BigDecimal("0.700"), new BigDecimal("50"), OrderType.FAK
        ));

        assertThat(engine.getOpenPositions()).hasSize(1);
        assertThat(engine.getOpenPositions().getFirst().shares()).isCloseTo(30.0, within(1e-6));
        assertThat(engine.getCompletedTradesHistory()).hasSize(2);

        // Rollover via PolyBolt 60s TWAP at t = 1_800_900s (twapClose = 70_050 >= 70_000 -> UP wins!)
        engine.onPolyBoltCryptoTwap60s(1_800_900_100L, "btcusd", "chainlink", 70_050.0, 60, 1_800_900_000L);

        assertThat(engine.getOpenPositions()).isEmpty();
        assertThat(engine.getCompletedTradesHistory()).hasSize(3);
        assertThat(engine.getCashBalanceUsd()).isCloseTo(engine.getRealizedEquityUsd(), within(1e-6));
        assertThat(engine.getRealizedEquityUsd()).isGreaterThan(80.0);
        // Strategy reset() must NEVER be called on candle rollover!
        assertThat(resetCount[0]).isZero();
    }

    @Test
    @DisplayName("Should deduplicate unchanged executable quotes and skip stale quotes exceeding maxQuoteAgeMs")
    void shouldDeduplicateQuotesAndSkipStaleQuotes() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        List<OrderBookQuote> delivered = new ArrayList<>();
        TradingStrategy collectorStrategy = new TradingStrategy() {
            @Override
            public void init(StrategyContext context) {
            }

            @Override
            public void onExecutionReport(ExecutionReport report) {
            }

            @Override
            public void onOrderBookQuote(OrderBookQuote quote) {
                delivered.add(quote);
            }
        };

        CoreTradingEngine engine = new CoreTradingEngine(
                book,
                List.of(
                        new SpotTwapIndicator(SpotTwapIndicatorConfig.defaults()),
                        new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults())
                ),
                collectorStrategy,
                "BTC",
                1_000.0
        );
        // Default engine maxQuoteAgeMs is 0 (disabled) so delayed quotes are still delivered for defensive maker cancels
        book.applyTickDelta(true, true, 4900, 100.0, 1_000L);
        book.applyTickDelta(true, false, 5100, 100.0, 1_000L);
        book.applyTickDelta(false, true, 4900, 100.0, 1_000L);
        book.applyTickDelta(false, false, 5100, 100.0, 1_000L);
        engine.setCurrentClockMs(1_500L);
        engine.onOrderBookUpdated(1_500L);
        assertThat(delivered).hasSize(1);
        assertThat(engine.getStaleQuotesSkipped()).isZero();
        assertThat(engine.getMaxQuoteAgeMsObserved()).isEqualTo(500L);

        // Enabling explicit maxQuoteAgeMs=250ms enforces staleness gating on subsequent quotes
        engine.setMaxQuoteAgeMs(250L);

        // Deep level mutation at 0.80 does not change BBO or 1c depth -> must be deduplicated
        book.applyTickDelta(true, false, 8000, 500.0, 1_520L);
        engine.setCurrentClockMs(1_520L);
        engine.onOrderBookUpdated(1_520L);
        assertThat(delivered).hasSize(1);

        // 1c depth mutation at 0.515 increments nearBboBandVersion -> must dispatch!
        book.applyTickDelta(true, false, 5150, 75.0, 1_530L);
        engine.setCurrentClockMs(1_530L);
        engine.onOrderBookUpdated(1_530L);
        assertThat(delivered).hasSize(2);
        assertThat(book.getDepth1cUp()).isCloseTo(175.0, within(1e-6));

        // Advance clock 400ms ahead of book timestamp (age 400ms > 250ms) -> must skip stale quote!
        book.applyTickDelta(true, false, 5150, 90.0, 1_600L);
        engine.setCurrentClockMs(2_000L);
        engine.onOrderBookUpdated(2_000L);
        assertThat(delivered).hasSize(2);
        assertThat(engine.getStaleQuotesSkipped()).isEqualTo(1L);
    }

    @Test
    @DisplayName("Should validate setInitialCapitalUsd fail-fast and preserve initialCapitalUsd across resetAccountState")
    void shouldValidateSetInitialCapitalUsdFailFastAndPreserveAcrossResetAccountState() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        TradingStrategy noop = new TradingStrategy() {
            @Override public String getName() { return "Noop"; }
            @Override public void init(StrategyContext context) {}
            @Override public void onExecutionReport(ExecutionReport report) {}
            @Override public void onOrderBookQuote(OrderBookQuote quote) {}
        };
        CoreTradingEngine engine = new CoreTradingEngine(book, List.of(), noop, "BTCUSDT", 10_000.0);
        assertThat(engine.getInitialCapitalUsd()).isCloseTo(10_000.0, within(1e-6));
        assertThat(new StrategyContext() {
            @Override public cz.polymarket.bot.strategy.ExecutionRouter getExecutionRouter() { return null; }
        }.getInitialCapitalUsd()).isCloseTo(0.0, within(1e-6));

        assertThatThrownBy(() -> engine.setInitialCapitalUsd(Double.NaN))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> engine.setInitialCapitalUsd(Double.POSITIVE_INFINITY))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> engine.setInitialCapitalUsd(-0.01))
                .isInstanceOf(IllegalArgumentException.class);

        engine.setInitialCapitalUsd(8_000.0);
        engine.resetAccountState(12_500.0, true, true);
        assertThat(engine.getAccountBalanceUsd()).isCloseTo(12_500.0, within(1e-6));
        assertThat(engine.getInitialCapitalUsd()).isCloseTo(8_000.0, within(1e-6));
    }

    @Test
    @DisplayName("Should model 99.2% pre-match 3000ms taker speed bump (2976ms + 24ms), dynamic burst congestion, and StrategyContext takerFeeRate")
    void shouldModelPessimistic3000MsTakerSpeedBumpWith24MsReturnAndDynamicBurstCongestion() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        book.setMarketTokenIds("BTC-UP", "BTC-DOWN");
        book.applyTickDelta(true, true, 4900, 100.0, 1_000L);
        book.applyTickDelta(true, false, 5000, 100.0, 1_000L);
        book.applyTickDelta(false, true, 4900, 100.0, 1_000L);
        book.applyTickDelta(false, false, 5100, 100.0, 1_000L);

        List<ExecutionReport> reports = new ArrayList<>();
        StrategyContext[] capturedCtx = {null};
        TradingStrategy probe = new TradingStrategy() {
            @Override public String getName() { return "PessimisticLatencyProbe"; }
            @Override public void init(StrategyContext context) { capturedCtx[0] = context; }
            @Override public void onExecutionReport(ExecutionReport report) { reports.add(report); }
            @Override public void onOrderBookQuote(OrderBookQuote quote) {}
        };

        CoreTradingEngine engine = new CoreTradingEngine(book, List.of(), probe, "BTCUSDT", 1_000.0);
        // Pre-switch candle (< 1795191300) resolves 0.07; post-switch (>= 1795191300) resolves 0.05
        engine.beginCandleCycle(1_795_000_000L, 1_795_000_900L, 90_000.0, "BTC-UP", "BTC-DOWN", false);
        assertThat(capturedCtx[0].getTakerFeeRate()).isCloseTo(0.07, within(1e-9));
        engine.beginCandleCycle(1_795_200_000L, 1_795_200_900L, 90_000.0, "BTC-UP", "BTC-DOWN", false);
        assertThat(capturedCtx[0].getTakerFeeRate()).isCloseTo(0.05, within(1e-9));

        // 1. Pessimistic 3000ms taker speed bump: 2993ms outbound (7ms net + 2986ms CLOB) + 7ms inbound return
        SimulatedClobExecutionEngine sim3000 = new SimulatedClobExecutionEngine(book, 2_986L, 25L, 0L);
        assertThat(sim3000.computeNetworkOneWayDelayMs(1_000L)).isEqualTo(7L);
        assertThat(sim3000.computeTakerOutboundDelayMs(1_000L)).isEqualTo(2_993L);
        assertThatThrownBy(() -> sim3000.setMaxTakerClobLatencyMs(2_985L))
                .isInstanceOf(IllegalArgumentException.class);

        PriorityQueue<ScheduledTask> pq = new PriorityQueue<>(
                Comparator.comparingLong(ScheduledTask::tsMs).thenComparingLong(ScheduledTask::seq));
        long[] seq = {0L};
        sim3000.bind((ts, action) -> pq.add(new ScheduledTask(ts, ++seq[0], action)), engine::onExecutionReport);
        engine.setExecutionGateway(sim3000);

        engine.setCurrentClockMs(1_000L);
        engine.submitOrder(new OrderCommand(
                "fak-3000-pull", "mkt-1", "BTC-UP", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.500"), new BigDecimal("20"), OrderType.FAK
        ));

        // Maker cancels 0.50 ask at t = 3_900ms (2.90s after submit — inside 2993ms outbound speed bump!)
        book.applyTickDelta(true, false, 5000, 0.0, 3_900L);
        book.applyTickDelta(true, false, 5500, 100.0, 3_900L);
        while (!pq.isEmpty()) {
            ScheduledTask task = pq.poll();
            engine.setCurrentClockMs(task.tsMs());
            task.action().run();
        }
        assertThat(reports).hasSize(1);
        assertThat(reports.getFirst().status()).isEqualTo("REJECTED");
        assertThat(reports.getFirst().timestampMs()).isEqualTo(4_000L);

        // 2. Dynamic Burst-Congestion [320ms .. 2986ms] CLOB scaling + 7ms one-way network (total [334ms .. 3000ms])
        SimulatedClobExecutionEngine simDyn = new SimulatedClobExecutionEngine(book, 320L, 25L, 0L);
        simDyn.setMaxTakerClobLatencyMs(2_986L);
        assertThat(simDyn.getMaxTakerClobLatencyMs()).isEqualTo(2_986L);
        assertThat(simDyn.computeNetworkOneWayDelayMs(10_000L)).isEqualTo(7L);
        assertThat(simDyn.computeTakerOutboundDelayMs(10_000L)).isEqualTo(327L); // quiet: 7 + 320

        // Inject 55 book mutations across trailing 1s -> (55 - 15) * 20 = +800ms -> 1127ms outbound (1134ms RTT)
        for (int i = 0; i < 55; i++) {
            simDyn.onOrderBookMutated(10_100L + (i * 15L));
        }
        assertThat(simDyn.computeTakerOutboundDelayMs(10_950L)).isEqualTo(1_127L);

        // Inject 120 more mutations -> saturates cleanly at 2986ms CLOB cap (2993ms outbound, 3000ms RTT)
        for (int i = 0; i < 120; i++) {
            simDyn.onOrderBookMutated(10_960L + i);
        }
        assertThat(simDyn.computeTakerOutboundDelayMs(11_080L)).isEqualTo(2_993L);

        // 2 seconds later with zero mutations -> decays back to quiet 327ms outbound!
        assertThat(simDyn.computeTakerOutboundDelayMs(13_500L)).isEqualTo(327L);

        // 3. Dynamic [0 .. max] scaling must remain active even when base network and CLOB delays are 0
        SimulatedClobExecutionEngine simZeroBaseDyn = new SimulatedClobExecutionEngine(book, 0L, 0L, 0L);
        simZeroBaseDyn.setMaxTakerClobLatencyMs(1_000L);
        for (int i = 0; i < 30; i++) {
            simZeroBaseDyn.onOrderBookMutated(20_100L + (i * 15L));
        }
        assertThat(simZeroBaseDyn.computeTakerOutboundDelayMs(20_600L)).isEqualTo(300L);
    }

    @Test
    @DisplayName("Should apply authoritative target price only to matching candle and forward zero-offset boundary to strategy")
    void shouldApplyAuthoritativeTargetPriceToMatchingCandleOnly() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        long[] lastForwarded = new long[2];
        double[] lastPrice = new double[1];
        String[] lastSource = new String[1];
        TradingStrategy spyStrategy = new TradingStrategy() {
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
            public void onPolymarketCryptoTwap60s(
                    long timestampMs, String symbol, String source, double twapPrice, int windowSeconds, long twapTimestampMs) {
                lastForwarded[0] = timestampMs;
                lastForwarded[1] = twapTimestampMs;
                lastPrice[0] = twapPrice;
                lastSource[0] = source;
            }
        };

        CoreTradingEngine engine = new CoreTradingEngine(book, List.of(), spyStrategy, "BTCUSDT", 1_000.0);
        long candleStartSec = 1_796_473_800L;
        long candleEndSec = candleStartSec + 900L;
        engine.beginCandleCycle(candleStartSec, candleEndSec, 42_073.08, "UP-1", "DOWN-1", true);

        // Stale candle override must be rejected
        assertThat(engine.applyAuthoritativeTargetPrice(candleStartSec - 900L, 42_000.0, candleStartSec * 1_000L + 20_000L))
                .isFalse();
        assertThat(engine.getTwapOpenPrice()).isCloseTo(42_073.08, within(1e-9));

        // Invalid prices must be rejected
        assertThat(engine.applyAuthoritativeTargetPrice(candleStartSec, 0.0, candleStartSec * 1_000L + 20_000L))
                .isFalse();
        assertThat(engine.applyAuthoritativeTargetPrice(candleStartSec, Double.NaN, candleStartSec * 1_000L + 20_000L))
                .isFalse();

        // Valid authoritative Gamma override updates twapOpenPrice and replays zero-offset boundary into strategy
        long nowMs = candleStartSec * 1_000L + 22_000L;
        assertThat(engine.applyAuthoritativeTargetPrice(candleStartSec, 42_070.6560981891, nowMs)).isTrue();
        assertThat(engine.getTwapOpenPrice()).isCloseTo(42_070.6560981891, within(1e-9));
        assertThat(lastForwarded[0]).isEqualTo(nowMs);
        assertThat(lastForwarded[1]).isEqualTo(candleStartSec * 1_000L);
        assertThat(lastPrice[0]).isCloseTo(42_070.6560981891, within(1e-9));
        assertThat(lastSource[0]).isEqualTo("gamma-api");

        // Pre-HTTP/stale nowMs (< currentClockMs) must clamp deliveryTsMs to currentClockMs
        long newerClockMs = nowMs + 5_000L;
        engine.setCurrentClockMs(newerClockMs);
        assertThat(engine.applyAuthoritativeTargetPrice(candleStartSec, 42_071.12, nowMs)).isTrue();
        assertThat(lastForwarded[0]).isEqualTo(newerClockMs);

        // Expired candle (currentClockMs >= candleEndMs or nowMs >= candleEndMs) must be rejected without mutating twapOpenPrice
        long candleEndMs = candleEndSec * 1_000L;
        engine.setCurrentClockMs(candleEndMs);
        assertThat(engine.applyAuthoritativeTargetPrice(candleStartSec, 42_099.00, candleEndMs - 1_000L)).isFalse();
        assertThat(engine.getTwapOpenPrice()).isCloseTo(42_071.12, within(1e-9));
        assertThat(lastForwarded[0]).isEqualTo(newerClockMs);

        // replayActiveCandleTargetPriceIfPresent must deliver deliveryTsMs > boundaryTsMs across consecutive candles
        long[] replayDelivery = new long[2];
        double[] replayPrice = new double[1];
        String[] replaySource = new String[1];
        TradingStrategy replaySpy = new TradingStrategy() {
            @Override
            public String getName() {
                return "ReplaySpyStrategy";
            }

            @Override
            public void init(StrategyContext context) {}

            @Override
            public void onExecutionReport(ExecutionReport report) {}

            @Override
            public void onPolymarketCryptoTwap60s(long timestampMs, String symbol, String source,
                                                   double twap60s, int sampleCount, long windowEndMs) {
                replayDelivery[0] = timestampMs;
                replayDelivery[1] = windowEndMs;
                replayPrice[0] = twap60s;
                replaySource[0] = source;
            }
        };
        CoreTradingEngine replayEngine = new CoreTradingEngine(book, List.of(), replaySpy, "BTCUSDT", 1_000.0);
        long prevStartSec = candleStartSec - 900L;
        replayEngine.beginCandleCycle(prevStartSec, candleStartSec, 42_000.0, "UP-0", "DOWN-0", true);
        replayEngine.replayActiveCandleTargetPriceIfPresent();
        assertThat(replayPrice[0]).isCloseTo(42_000.0, within(1e-9));
        assertThat(replayDelivery[0]).isGreaterThan(prevStartSec * 1_000L);
        assertThat(replayDelivery[1]).isEqualTo(prevStartSec * 1_000L);
        assertThat(replaySource[0]).isEqualTo("restored-state");

        replayEngine.beginCandleCycle(candleStartSec, candleEndSec, 42_070.66, "UP-1", "DOWN-1", true);
        replayEngine.replayActiveCandleTargetPriceIfPresent();
        assertThat(replayPrice[0]).isCloseTo(42_070.66, within(1e-9));
        assertThat(replayDelivery[0]).isGreaterThan(candleStartSec * 1_000L);
        assertThat(replayDelivery[1]).isEqualTo(candleStartSec * 1_000L);
        assertThat(replaySource[0]).isEqualTo("restored-state");

        // applyAuthoritativeTargetPrice with nowMs == boundaryTsMs must also deliver deliveryTsMs > boundaryTsMs
        long nextStartSec = candleEndSec;
        long nextEndSec = nextStartSec + 900L;
        long nextBoundaryMs = nextStartSec * 1_000L;
        replayEngine.beginCandleCycle(nextStartSec, nextEndSec, 0.0, "UP-2", "DOWN-2", true);
        assertThat(replayEngine.applyAuthoritativeTargetPrice(nextStartSec, 42_155.88, nextBoundaryMs)).isTrue();
        assertThat(replayPrice[0]).isCloseTo(42_155.88, within(1e-9));
        assertThat(replayDelivery[0]).isGreaterThan(nextBoundaryMs);
        assertThat(replayDelivery[1]).isEqualTo(nextBoundaryMs);
        assertThat(replaySource[0]).isEqualTo("gamma-api");
    }

    @Test
    @DisplayName("Should preserve signed edge on regular and late fills and record modelProbability=1.00 with signed edge on Paired Merge")
    void shouldPreserveSignedEdgeOnFillsAndDeterministicProbabilityOnPairedMerge() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        book.setMarketTokenIds("UP-EDGE", "DOWN-EDGE");
        // UP asks @ 0.60, DOWN asks @ 0.52 (combined underwater pair = 1.03 when UP bought @ 0.51 + DOWN @ 0.52)
        book.applyTickDelta(true, false, 6000, 100.0, 1_000L);
        book.applyTickDelta(false, false, 5200, 100.0, 1_000L);

        double[] probUp = new double[]{0.55};
        TradingStrategy stubStrategy = new TradingStrategy() {
            @Override
            public String getName() {
                return "SignedEdgeStubStrategy";
            }

            @Override
            public void init(StrategyContext context) {}

            @Override
            public void onExecutionReport(ExecutionReport report) {}

            @Override
            public double getLastModelProbabilityUp() {
                return probUp[0];
            }
        };

        CoreTradingEngine engine = new CoreTradingEngine(book, List.of(), stubStrategy, "BTCUSDT", 1_000.0);
        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 0L, 0L, 0L);
        sim.bind((ts, action) -> action.run(), engine::onExecutionReport);
        engine.setExecutionGateway(sim);
        engine.setTakerFeeRate(0.0);

        long c1Start = 1_800_000_000L;
        long c1End = c1Start + 900L;
        engine.beginCandleCycle(c1Start, c1End, 70_000.0, "UP-EDGE", "DOWN-EDGE", false);
        engine.setCurrentClockMs(c1Start * 1_000L + 1_000L);

        // 1. Regular BUY fill above model probability (modelProb=0.55, entry=0.60 -> signed edge = -0.05)
        engine.submitOrder(new OrderCommand(
                "neg-edge-buy", "mkt", "UP-EDGE", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.60"), new BigDecimal("10"), OrderType.FAK));
        assertThat(engine.getOpenPositions()).hasSize(1);
        assertThat(engine.getOpenPositions().getFirst().modelProbability()).isCloseTo(0.55, within(1e-9));
        assertThat(engine.getOpenPositions().getFirst().edge()).isCloseTo(-0.05, within(1e-9));

        // 2. Late /ws/user BUY fill after prior cancellation with adverse fill price (modelProb=0.55, entry=0.58 -> edge = -0.03)
        engine.submitOrder(new OrderCommand(
                "late-neg-edge", "mkt", "UP-EDGE", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.58"), new BigDecimal("10"), OrderType.GTC_POST_ONLY));
        engine.cancelOrder("late-neg-edge");
        engine.onExecutionReport(new ExecutionReport(
                "late-neg-edge", "ex-late", "FILLED",
                new BigDecimal("0.58"), new BigDecimal("10"), c1Start * 1_000L + 2_000L, "", true),
                c1Start * 1_000L + 2_000L, 5L);
        assertThat(engine.getOpenPositions()).hasSize(2);
        assertThat(engine.getOpenPositions().get(1).edge()).isCloseTo(-0.03, within(1e-9));

        // 3. Settle candle 1 and verify both TradeRecords preserve exact negative edge
        engine.resolveCandle(TradeDirection.UP, 70_100.0, c1End * 1_000L);
        List<TradeRecord> historyAfterC1 = engine.getCompletedTradesHistory();
        assertThat(historyAfterC1).hasSize(2);
        assertThat(historyAfterC1.get(0).edge()).isCloseTo(-0.05, within(1e-9));
        assertThat(historyAfterC1.get(1).edge()).isCloseTo(-0.03, within(1e-9));

        // 4. Candle 2: Profitable Paired Merge (0.45 UP + 0.52 DOWN = 0.97 -> modelProbability=1.00, edge=+0.03)
        long c2Start = c1End;
        long c2End = c2Start + 900L;
        book.clear();
        book.setMarketTokenIds("UP-EDGE-2", "DOWN-EDGE-2");
        book.applyTickDelta(true, false, 4500, 100.0, c2Start * 1_000L);
        book.applyTickDelta(false, false, 5200, 100.0, c2Start * 1_000L);
        engine.beginCandleCycle(c2Start, c2End, 70_100.0, "UP-EDGE-2", "DOWN-EDGE-2", false);
        engine.setCurrentClockMs(c2Start * 1_000L + 1_000L);
        engine.submitOrder(new OrderCommand(
                "m1-up", "mkt", "UP-EDGE-2", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.45"), new BigDecimal("10"), OrderType.FAK));
        engine.submitOrder(new OrderCommand(
                "m1-dn", "mkt", "DOWN-EDGE-2", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.52"), new BigDecimal("10"), OrderType.FAK));
        assertThat(engine.requestMergePairedPositions()).isEqualTo(10L);
        TradeRecord profitMerge = engine.getCompletedTradesHistory().getLast();
        assertThat(profitMerge.side()).isEqualTo(TradeDirection.PAIRED);
        assertThat(profitMerge.exitReason()).isEqualTo("Paired Merge ($1.00)");
        assertThat(profitMerge.modelProbability()).isCloseTo(1.00, within(1e-9));
        assertThat(profitMerge.edge()).isCloseTo(0.03, within(1e-9));

        // 5. Underwater Paired Merge (0.51 UP + 0.52 DOWN = 1.03 -> modelProbability=1.00, edge=-0.03)
        book.clear();
        book.setMarketTokenIds("UP-EDGE-2", "DOWN-EDGE-2");
        book.applyTickDelta(true, false, 5100, 100.0, c2Start * 1_000L + 2_000L);
        book.applyTickDelta(false, false, 5200, 100.0, c2Start * 1_000L + 2_000L);
        engine.setCurrentClockMs(c2Start * 1_000L + 3_000L);
        engine.submitOrder(new OrderCommand(
                "m2-up", "mkt", "UP-EDGE-2", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.51"), new BigDecimal("10"), OrderType.FAK));
        engine.submitOrder(new OrderCommand(
                "m2-dn", "mkt", "DOWN-EDGE-2", Timeframe.FIFTEEN_MINUTES,
                "BUY", new BigDecimal("0.52"), new BigDecimal("10"), OrderType.FAK));
        assertThat(engine.requestMergePairedPositions()).isEqualTo(10L);
        TradeRecord lossMerge = engine.getCompletedTradesHistory().getLast();
        assertThat(lossMerge.side()).isEqualTo(TradeDirection.PAIRED);
        assertThat(lossMerge.exitReason()).isEqualTo("Paired Merge ($1.00)");
        assertThat(lossMerge.modelProbability()).isCloseTo(1.00, within(1e-9));
        assertThat(lossMerge.edge()).isCloseTo(-0.03, within(1e-9));
    }

    @Test
    @DisplayName("Should block degraded orderbook quotes, invoke onOrderBookDegraded once until recovery, and drop stale PolyBolt replay bursts")
    void shouldGuardAgainstDegradedOrderBookAndStalePolyBoltReconnectReplay() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        List<OrderBookQuote> deliveredQuotes = new ArrayList<>();
        List<Long> degradedTimestamps = new ArrayList<>();
        List<Double> deliveredPolyBoltPrices = new ArrayList<>();
        StrategyContext[] ctxHolder = {null};

        TradingStrategy spyStrategy = new TradingStrategy() {
            @Override public String getName() { return "DegradationSpy"; }
            @Override public void init(StrategyContext context) { ctxHolder[0] = context; }
            @Override public void onExecutionReport(ExecutionReport report) {}
            @Override public void onOrderBookQuote(OrderBookQuote quote) { deliveredQuotes.add(quote); }
            @Override public void onOrderBookDegraded(long timestampMs) { degradedTimestamps.add(timestampMs); }
            @Override public void onPolymarketCryptoPrice(long ts, String sym, String src, double px, long oracleTs) {
                deliveredPolyBoltPrices.add(px);
            }
        };

        CoreTradingEngine engine = new CoreTradingEngine(book, List.of(), spyStrategy, "BTCUSDT", 1_000.0);
        long t0 = 1_797_434_221_000L;
        book.applyTickDelta(true, true, 3_300, 100.0, t0);
        book.applyTickDelta(true, false, 3_400, 100.0, t0);
        book.applyTickDelta(false, true, 6_600, 100.0, t0);
        book.applyTickDelta(false, false, 6_700, 100.0, t0);
        book.applyTickDelta(false, false, 9_930, 100.0, t0);
        engine.onOrderBookUpdated(t0);
        assertThat(deliveredQuotes).hasSize(1);
        assertThat(ctxHolder[0].isOrderBookHealthy()).isTrue();

        // Dec 16 split-brain degradation: hint diverges 33.2c from stale book -> blocked & onOrderBookDegraded fires ONCE
        long tBad = t0 + 1_000L;
        book.clearSideForSnapshot(true);
        book.finishBookSnapshot(true, tBad - 100L);
        book.applyBboHint(true, 70, 80, tBad);
        book.applyBboHint(false, 9_920, 9_930, tBad);
        engine.onOrderBookUpdated(tBad);
        engine.onOrderBookUpdated(tBad + 100L);
        assertThat(deliveredQuotes).hasSize(1);
        assertThat(degradedTimestamps).containsExactly(tBad);
        assertThat(engine.getDegradedOrderBookSkips()).isEqualTo(2L);
        assertThat(ctxHolder[0].isOrderBookHealthy()).isFalse();

        // Recovery via fresh full snapshot -> resumes quote dispatch
        long tRecover = tBad + 500L;
        book.clearSideForSnapshot(true);
        book.setSnapshotLevel(true, true, 3_300, 100.0);
        book.setSnapshotLevel(true, false, 3_400, 100.0);
        book.finishBookSnapshot(true, tRecover);
        book.clearSideForSnapshot(false);
        book.setSnapshotLevel(false, true, 6_600, 100.0);
        book.setSnapshotLevel(false, false, 6_700, 100.0);
        book.finishBookSnapshot(false, tRecover);
        engine.onOrderBookUpdated(tRecover);
        assertThat(deliveredQuotes).hasSize(2);
        assertThat(ctxHolder[0].isOrderBookHealthy()).isTrue();

        // PolyBolt 120s reconnect replay burst: stale > 15s spot ticks dropped; live edge <= 15s accepted
        long nowMs = 1_797_600_000_000L;
        assertThat(engine.onPolyBoltCryptoPrice(nowMs, "btcusd", "chainlink", 45_000.0, nowMs - 119_000L)).isFalse();
        assertThat(engine.onPolyBoltCryptoPrice(nowMs, "btcusd", "chainlink", 45_100.0, nowMs - 20_000L)).isFalse();
        assertThat(engine.onPolyBoltCryptoPrice(nowMs, "btcusd", "chainlink", 45_250.0, nowMs - 1_200L)).isTrue();
        assertThat(deliveredPolyBoltPrices).containsExactly(45_250.0);
        assertThat(engine.getLastChainlinkSpotPrice()).isCloseTo(45_250.0, within(1e-6));
    }

    @Test
    @DisplayName("Should roll active candle forward on market rotation without TWAP, defer open positions to Gamma, and accept next priceToBeat")
    void shouldRolloverCandleCycleOnMarketRotationWithoutTwapAndAcceptNextPriceToBeat() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        List<Long> missedRollovers = new ArrayList<>();
        List<Double> forwardedGammaStrikes = new ArrayList<>();

        TradingStrategy spyStrategy = new TradingStrategy() {
            @Override public String getName() { return "NoTwapRolloverSpy"; }
            @Override public Timeframe getTimeframe() { return Timeframe.FIVE_MINUTES; }
            @Override public void init(StrategyContext context) {}
            @Override public void onOrderBookQuote(OrderBookQuote quote) {}
            @Override public void onExecutionReport(ExecutionReport report) {}
            @Override public void onPolymarketCryptoTwap60s(
                    long ts, String sym, String src, double px, int win, long oracleTs) {
                if ("gamma-api".equals(src)) {
                    forwardedGammaStrikes.add(px);
                }
            }
        };

        CoreTradingEngine engine = new CoreTradingEngine(book, List.of(), spyStrategy, "BTCUSDT", 1_000.0);
        SimulatedClobExecutionEngine sim = new SimulatedClobExecutionEngine(book, 0L, 0L, 0L);
        sim.bind((ts, action) -> action.run(), engine::onExecutionReport);
        engine.setExecutionGateway(sim);
        engine.setTradeLifecycleListener(new CoreTradingEngine.TradeLifecycleListener() {
            @Override
            public void onCandleRolloverMissed(long candleStartSec) {
                missedRollovers.add(candleStartSec);
            }
        });

        long c1Start = 1_797_870_000L;
        long c1End = c1Start + 300L;
        long c2Start = c1End;
        long c2End = c2Start + 300L;

        // Candle 1 starts and locks Gamma priceToBeat, then opens a position
        engine.beginCandleCycle(c1Start, c1End, 0.0, "C1-UP", "C1-DOWN", true);
        assertThat(engine.applyAuthoritativeTargetPrice(c1Start, 45_100.0, (c1Start + 15L) * 1_000L)).isTrue();
        assertThat(engine.getTwapOpenPrice()).isCloseTo(45_100.0, within(1e-6));

        book.applyTickDelta(true, false, 5_000, 100.0, (c1Start + 20L) * 1_000L);
        engine.setCurrentClockMs((c1Start + 20L) * 1_000L);
        engine.submitOrder(new OrderCommand(
                "buy-c1", "mkt-c1", "C1-UP", Timeframe.FIVE_MINUTES,
                "BUY", new BigDecimal("0.50"), new BigDecimal("10"), OrderType.FAK
        ));
        assertThat(engine.getOpenPositions()).hasSize(1);

        // Market rotates at c2Start without any PolyBolt TWAP tick -> must defer c1 positions and advance window
        engine.rolloverCandleCycleForMarketRotation(c2Start, c2End, "C2-UP", "C2-DOWN", c2Start * 1_000L);

        assertThat(missedRollovers).containsExactly(c1Start);
        assertThat(engine.getOpenPositions()).isEmpty();
        assertThat(engine.getActiveCandleStartSec()).isEqualTo(c2Start);
        assertThat(engine.getTwapOpenPrice()).isZero();
        assertThat(book.getUpTokenId()).isEqualTo("C2-UP");
        assertThat(book.getDownTokenId()).isEqualTo("C2-DOWN");

        // Next candle's Gamma priceToBeat arrives 15s later -> accepted and forwarded to strategy!
        assertThat(engine.applyAuthoritativeTargetPrice(c2Start, 45_250.0, (c2Start + 15L) * 1_000L)).isTrue();
        assertThat(engine.getTwapOpenPrice()).isCloseTo(45_250.0, within(1e-6));
        assertThat(forwardedGammaStrikes).containsExactly(45_100.0, 45_250.0);
    }
}
