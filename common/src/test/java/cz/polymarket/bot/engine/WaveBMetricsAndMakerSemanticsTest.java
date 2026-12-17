package cz.polymarket.bot.engine;

import cz.polymarket.bot.calculator.ExecutionMetrics;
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
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

/**
 * Targeted Wave B regression tests verifying fill-time maker edge semantics, removal of the synthetic +10c fallback,
 * {@link TradeDirection#PAIRED} with earliest leg timestamp on {@code Paired Merge}, and local vs. exchange rejections.
 */
class WaveBMetricsAndMakerSemanticsTest {

    @Test
    @DisplayName("Passive maker fill evaluates modelProbability and CLOB mid at fill time to expose adverse selection")
    void passiveMakerFillEvaluatesModelProbAndMidAtFillTime() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        book.setMarketTokenIds("UP-TOK", "DOWN-TOK");
        book.applyTickDelta(true, true, 5000, 50.0, 1_000L);
        book.applyTickDelta(true, false, 5200, 50.0, 1_000L);
        book.applyTickDelta(false, true, 4800, 50.0, 1_000L);
        book.applyTickDelta(false, false, 5000, 50.0, 1_000L);

        double[] pUp = new double[]{0.55};
        TradingStrategy strategy = new StubProbStrategy(pUp);
        CoreTradingEngine engine = new CoreTradingEngine(book, List.of(), strategy, "BTCUSDT", 1_000.0);
        engine.setMakerFeeRate(0.0);

        long c1Start = 1_795_000_200L;
        long c1End = c1Start + 300L;
        engine.beginCandleCycle(c1Start, c1End, 90_000.0, "UP-TOK", "DOWN-TOK", false);
        engine.setCurrentClockMs(c1Start * 1_000L + 1_000L);

        // Submit resting GTC_POST_ONLY BUY UP @ 0.50 when pUp = 0.55 (positive submit edge +0.05)
        engine.submitOrder(new OrderCommand(
                "maker-1", "mkt", "UP-TOK", Timeframe.FIVE_MINUTES,
                "BUY", new BigDecimal("0.50"), new BigDecimal("10"), OrderType.GTC_POST_ONLY));

        // 15 seconds later, spot drops -> pUp drops to 0.38, UP book shifts to 0.40 / 0.44 (DOWN to 0.56 / 0.60, UP mid = 0.42)
        pUp[0] = 0.38;
        long tFill = c1Start * 1_000L + 16_000L;
        book.applyTickDelta(true, true, 5000, 0.0, tFill);
        book.applyTickDelta(true, false, 5200, 0.0, tFill);
        book.applyTickDelta(false, true, 4800, 0.0, tFill);
        book.applyTickDelta(false, false, 5000, 0.0, tFill);
        book.applyTickDelta(true, true, 4000, 50.0, tFill);
        book.applyTickDelta(true, false, 4400, 50.0, tFill);
        book.applyTickDelta(false, true, 5600, 50.0, tFill);
        book.applyTickDelta(false, false, 6000, 50.0, tFill);

        // Resting bid gets toxically swept @ 0.50
        engine.onExecutionReport(new ExecutionReport(
                "maker-1", "ex-1", "FILLED",
                new BigDecimal("0.50"), new BigDecimal("10"),
                c1Start * 1_000L + 16_000L, "", true), c1Start * 1_000L + 16_000L, 12L);

        assertThat(engine.getOpenPositions()).hasSize(1);
        Position pos = engine.getOpenPositions().getFirst();
        assertThat(pos.modelProbability()).isCloseTo(0.38, within(1e-9));
        assertThat(pos.marketPrice()).isCloseTo(0.42, within(1e-9));
        assertThat(pos.edge()).isCloseTo(-0.12, within(1e-9));
    }

    @Test
    @DisplayName("Missing strategy probability falls back to CLOB reference price without fabricated +10c edge")
    void missingStrategyProbDoesNotFabricatePlusTenCentEdge() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        book.setMarketTokenIds("UP-TOK", "DOWN-TOK");
        book.applyTickDelta(true, true, 4800, 50.0, 1_000L);
        book.applyTickDelta(true, false, 5200, 50.0, 1_000L);
        book.applyTickDelta(false, true, 4800, 50.0, 1_000L);
        book.applyTickDelta(false, false, 5200, 50.0, 1_000L);

        double[] pUp = new double[]{Double.NaN};
        CoreTradingEngine engine = new CoreTradingEngine(book, List.of(), new StubProbStrategy(pUp), "BTCUSDT", 1_000.0);
        engine.setMakerFeeRate(0.0);

        long c1Start = 1_795_000_200L;
        engine.beginCandleCycle(c1Start, c1Start + 300L, 90_000.0, "UP-TOK", "DOWN-TOK", false);
        engine.setCurrentClockMs(c1Start * 1_000L + 1_000L);

        engine.submitOrder(new OrderCommand(
                "no-prob-maker", "mkt", "UP-TOK", Timeframe.FIVE_MINUTES,
                "BUY", new BigDecimal("0.48"), new BigDecimal("10"), OrderType.GTC_POST_ONLY));
        engine.onExecutionReport(new ExecutionReport(
                "no-prob-maker", "ex-2", "FILLED",
                new BigDecimal("0.48"), new BigDecimal("10"),
                c1Start * 1_000L + 2_000L, "", true), c1Start * 1_000L + 2_000L, 5L);

        Position pos = engine.getOpenPositions().getFirst();
        // Mid = (0.48 + 0.52) / 2 = 0.50 -> modelProb = 0.50, edge = +0.02 (NOT 0.62 / +0.14!)
        assertThat(pos.marketPrice()).isCloseTo(0.50, within(1e-9));
        assertThat(pos.modelProbability()).isCloseTo(0.50, within(1e-9));
        assertThat(pos.edge()).isCloseTo(0.02, within(1e-9));
    }

    @Test
    @DisplayName("Post-rollover late fill preserves original candle submit probability instead of reading next candle")
    void postRolloverLateFillDoesNotReadNextCandleProbOrBook() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        book.setMarketTokenIds("UP-C1", "DOWN-C1");
        book.applyTickDelta(true, true, 4900, 50.0, 1_000L);
        book.applyTickDelta(true, false, 5100, 50.0, 1_000L);

        double[] pUp = new double[]{0.54};
        CoreTradingEngine engine = new CoreTradingEngine(book, List.of(), new StubProbStrategy(pUp), "BTCUSDT", 1_000.0);
        engine.setMakerFeeRate(0.0);

        long c1Start = 1_795_000_200L;
        long c1End = c1Start + 300L;
        engine.beginCandleCycle(c1Start, c1End, 90_000.0, "UP-C1", "DOWN-C1", false);
        engine.setCurrentClockMs(c1Start * 1_000L + 5_000L);

        engine.submitOrder(new OrderCommand(
                "late-c1", "mkt", "UP-C1", Timeframe.FIVE_MINUTES,
                "BUY", new BigDecimal("0.49"), new BigDecimal("10"), OrderType.GTC_POST_ONLY));

        // Candle 1 resolves and rolls into Candle 2 with completely different pUp and book
        engine.resolveCandle(TradeDirection.UP, 90_100.0, c1End * 1_000L);
        book.clear();
        book.setMarketTokenIds("UP-C2", "DOWN-C2");
        book.applyTickDelta(true, true, 8000, 50.0, c1End * 1_000L + 1_000L);
        book.applyTickDelta(true, false, 8200, 50.0, c1End * 1_000L + 1_000L);
        pUp[0] = 0.85;
        engine.beginCandleCycle(c1End, c1End + 300L, 90_100.0, "UP-C2", "DOWN-C2", false);

        // Late /ws/user fill arrives for Candle 1 order
        engine.onExecutionReport(new ExecutionReport(
                "late-c1", "ex-late", "FILLED",
                new BigDecimal("0.49"), new BigDecimal("10"),
                c1End * 1_000L + 2_000L, "", true), c1End * 1_000L + 2_000L, 10L);

        TradeRecord lateRec = engine.getCompletedTradesHistory().getLast();
        assertThat(lateRec.modelProbability()).isCloseTo(0.54, within(1e-9));
        assertThat(lateRec.marketPrice()).isCloseTo(0.50, within(1e-9));
        assertThat(lateRec.edge()).isCloseTo(0.05, within(1e-9));
    }

    @Test
    @DisplayName("Paired Merge records TradeDirection.PAIRED and earliest timestamp across both UP and DOWN legs")
    void pairedMergeRecordsPairedDirectionAndEarliestLegTimestamp() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        book.setMarketTokenIds("UP-M", "DOWN-M");
        book.applyTickDelta(true, false, 4600, 50.0, 1_000L);
        book.applyTickDelta(false, false, 5000, 50.0, 1_000L);

        CoreTradingEngine engine = new CoreTradingEngine(
                book, List.of(), new StubProbStrategy(new double[]{0.50}), "BTCUSDT", 1_000.0);
        engine.setMakerFeeRate(0.0);

        long c1Start = 1_795_000_200L;
        engine.beginCandleCycle(c1Start, c1Start + 300L, 90_000.0, "UP-M", "DOWN-M", false);

        long downTsMs = c1Start * 1_000L + 10_000L;
        long upTsMs = c1Start * 1_000L + 45_000L;

        // DOWN leg opens 35 seconds BEFORE UP leg
        engine.setCurrentClockMs(downTsMs);
        engine.submitOrder(new OrderCommand(
                "dn-first", "mkt", "DOWN-M", Timeframe.FIVE_MINUTES,
                "BUY", new BigDecimal("0.50"), new BigDecimal("10"), OrderType.GTC_POST_ONLY));
        engine.onExecutionReport(new ExecutionReport(
                "dn-first", "ex-dn", "FILLED",
                new BigDecimal("0.50"), new BigDecimal("10"), downTsMs, "", true), downTsMs, 5L);

        engine.setCurrentClockMs(upTsMs);
        engine.submitOrder(new OrderCommand(
                "up-second", "mkt", "UP-M", Timeframe.FIVE_MINUTES,
                "BUY", new BigDecimal("0.46"), new BigDecimal("10"), OrderType.GTC_POST_ONLY));
        engine.onExecutionReport(new ExecutionReport(
                "up-second", "ex-up", "FILLED",
                new BigDecimal("0.46"), new BigDecimal("10"), upTsMs, "", true), upTsMs, 5L);

        assertThat(engine.requestMergePairedPositions()).isEqualTo(10L);
        TradeRecord merge = engine.getCompletedTradesHistory().getLast();
        assertThat(merge.side()).isEqualTo(TradeDirection.PAIRED);
        assertThat(merge.entryTimeUtc()).isEqualTo(Instant.ofEpochMilli(downTsMs).toString());
        assertThat(merge.exitReason()).isEqualTo("Paired Merge ($1.00)");
        assertThat(merge.edge()).isCloseTo(0.04, within(1e-9));

        // Position itself must still reject TradeDirection.PAIRED (only directional UP/DOWN tokens can be open positions)
        assertThatThrownBy(() -> new Position(
                "c1", "", TradeDirection.PAIRED, 0.5, 10.0, 5.0, 0.0, downTsMs, c1Start, "BTC", "", 0.5, 0.5, 0.0, 0.5, false))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("Separates local pre-submit rejections from exchange rejections and exposes ExecutionMetrics snapshot")
    void separatesLocalAndExchangeRejectionsInExecutionMetrics() {
        PolymarketOrderBook book = new PolymarketOrderBook();
        book.setMarketTokenIds("UP-R", "DOWN-R");
        CoreTradingEngine engine = new CoreTradingEngine(
                book, List.of(), new StubProbStrategy(new double[]{0.50}), "BTCUSDT", 10.0);
        engine.beginCandleCycle(1_795_000_200L, 1_795_000_500L, 90_000.0, "UP-R", "DOWN-R", false);
        engine.setCurrentClockMs(1_795_000_205_000L);

        // Local pre-submit rejection (below 5 shares minimum)
        engine.submitOrder(new OrderCommand(
                "local-min", "mkt", "UP-R", Timeframe.FIVE_MINUTES,
                "BUY", new BigDecimal("0.50"), new BigDecimal("2"), OrderType.GTC_POST_ONLY));
        // Local pre-submit rejection (insufficient cash for 50 @ $0.50 = $25 > $10)
        engine.submitOrder(new OrderCommand(
                "local-bal", "mkt", "UP-R", Timeframe.FIVE_MINUTES,
                "BUY", new BigDecimal("0.50"), new BigDecimal("50"), OrderType.GTC_POST_ONLY));

        // Valid submit -> exchange REJECTED
        engine.submitOrder(new OrderCommand(
                "ex-rej", "mkt", "UP-R", Timeframe.FIVE_MINUTES,
                "BUY", new BigDecimal("0.50"), new BigDecimal("10"), OrderType.GTC_POST_ONLY));
        engine.onExecutionReport(new ExecutionReport(
                "ex-rej", "", "REJECTED", BigDecimal.ZERO, BigDecimal.ZERO,
                1_795_000_206_000L, "Post-only crosses book", false), 1_795_000_206_000L, 15L);

        // Valid submit -> CANCELLED
        engine.submitOrder(new OrderCommand(
                "ex-can", "mkt", "UP-R", Timeframe.FIVE_MINUTES,
                "BUY", new BigDecimal("0.45"), new BigDecimal("10"), OrderType.GTC_POST_ONLY));
        engine.onExecutionReport(new ExecutionReport(
                "ex-can", "clob-can", "CANCELLED", BigDecimal.ZERO, BigDecimal.ZERO,
                1_795_000_207_000L, "Cancelled", false), 1_795_000_207_000L, 10L);

        // Valid submit -> FILLED
        engine.submitOrder(new OrderCommand(
                "ex-fil", "mkt", "UP-R", Timeframe.FIVE_MINUTES,
                "BUY", new BigDecimal("0.45"), new BigDecimal("10"), OrderType.GTC_POST_ONLY));
        engine.onExecutionReport(new ExecutionReport(
                "ex-fil", "clob-fil", "FILLED", new BigDecimal("0.45"), new BigDecimal("10"),
                1_795_000_208_000L, "", true), 1_795_000_208_000L, 10L);

        ExecutionMetrics em = engine.getExecutionMetrics();
        assertThat(em.ordersSubmitted()).isEqualTo(3L);
        assertThat(em.ordersFilled()).isEqualTo(1L);
        assertThat(em.fillEvents()).isEqualTo(1L);
        assertThat(em.ordersCancelled()).isEqualTo(1L);
        assertThat(em.ordersRejected()).isEqualTo(1L);
        assertThat(em.ordersRejectedLocal()).isEqualTo(2L);
        assertThat(em.latePostCancelFills()).isZero();
        assertThat(em.cancelToFillRatio()).isCloseTo(1.0, within(1e-9));
        assertThat(em.ordersFilled() + em.ordersCancelled() + em.ordersRejected()).isEqualTo(em.ordersSubmitted());

        engine.resetAccountState(100.0, true, false);
        assertThat(engine.getExecutionMetrics()).isEqualTo(ExecutionMetrics.EMPTY);
    }

    private static final class StubProbStrategy implements TradingStrategy {
        private final double[] pUp;

        StubProbStrategy(double[] pUp) {
            this.pUp = pUp;
        }

        @Override
        public String getName() {
            return "WaveBStub";
        }

        @Override
        public Timeframe getTimeframe() {
            return Timeframe.FIVE_MINUTES;
        }

        @Override
        public void init(StrategyContext context) {}

        @Override
        public void onExecutionReport(ExecutionReport report) {}

        @Override
        public double getLastModelProbabilityUp() {
            return pUp[0];
        }
    }
}
