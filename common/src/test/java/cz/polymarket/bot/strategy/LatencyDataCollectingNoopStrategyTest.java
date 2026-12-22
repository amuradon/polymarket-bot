package cz.polymarket.bot.strategy;

import cz.polymarket.bot.domain.OrderBookQuote;
import cz.polymarket.bot.domain.Timeframe;
import cz.polymarket.bot.indicators.FastSpotMicroListener;
import cz.polymarket.bot.indicators.SpotFlowToxicityListener;
import cz.polymarket.bot.indicators.SpotTwapListener;
import cz.polymarket.bot.indicators.SpotVolatilityIndicatorListener;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for {@link LatencyDataCollectingNoopStrategy} and {@link LatencyDataCollectingNoopStrategyConfig}.
 */
class LatencyDataCollectingNoopStrategyTest {

    @Test
    void shouldSupportBoth5mAnd15mTimeframesAndNeverEmitOrders() {
        LatencyDataCollectingNoopStrategy strategy5m =
                new LatencyDataCollectingNoopStrategy(new LatencyDataCollectingNoopStrategyConfig("5m"));
        LatencyDataCollectingNoopStrategy strategy15m =
                new LatencyDataCollectingNoopStrategy(LatencyDataCollectingNoopStrategyConfig.defaults());

        assertThat(strategy5m.getName()).isEqualTo("LatencyDataCollectingNoopStrategy");
        assertThat(strategy5m.getTimeframe()).isEqualTo(Timeframe.FIVE_MINUTES);
        assertThat(strategy15m.getTimeframe()).isEqualTo(Timeframe.FIFTEEN_MINUTES);
        assertThat(strategy5m.createInstance()).isNotSameAs(strategy5m);
        assertThat(strategy5m.createInstance().getTimeframe()).isEqualTo(Timeframe.FIVE_MINUTES);

        assertThat(strategy5m.requiresAllBookMutations()).isFalse();
        assertThat(strategy5m.usesIndicatorListener(SpotTwapListener.class)).isFalse();
        assertThat(strategy5m.usesIndicatorListener(FastSpotMicroListener.class)).isFalse();
        assertThat(strategy5m.usesIndicatorListener(SpotVolatilityIndicatorListener.class)).isFalse();
        assertThat(strategy5m.usesIndicatorListener(SpotFlowToxicityListener.class)).isFalse();
        assertThat(strategy5m.isSafeToRestart()).isTrue();
        assertThat(strategy5m.getLastModelProbabilityUp()).isNaN();

        List<OrderCommand> submitted = new ArrayList<>();
        List<String> cancelled = new ArrayList<>();
        ExecutionRouter router = new ExecutionRouter() {
            @Override
            public void submitOrder(OrderCommand command) {
                submitted.add(command);
            }

            @Override
            public void cancelOrder(String clientOrderId) {
                cancelled.add(clientOrderId);
            }

            @Override
            public void cancelAllOrders() {
                cancelled.add("ALL");
            }
        };
        StrategyContext ctx = () -> router;

        strategy5m.init(ctx);
        strategy5m.onPolymarketCryptoPrice(1_790_000_001_000L, "btcusd", "chainlink", 90_000.0, 1_790_000_001_000L);
        strategy5m.onPolymarketCryptoTwap60s(1_790_000_001_000L, "btcusd", "chainlink", 89_995.0, 60, 1_790_000_001_000L);
        strategy5m.onOrderBookQuote(new OrderBookQuote(0.49, 0.51, 0.49, 0.51, 1_790_000_002_000L));
        strategy5m.onExecutionReport(new ExecutionReport(
                "cid-1", "ex-1", "FILLED", BigDecimal.valueOf(5), BigDecimal.valueOf(0.50),
                1_790_000_003_000L, null, false));
        strategy5m.onOrderBookDegraded(1_790_000_004_000L);
        strategy5m.onCandleResolution(TradeDirection.UP);
        strategy5m.onShutdownRequested();
        strategy5m.onShutdownCancelled();

        assertThat(submitted).isEmpty();
        assertThat(cancelled).isEmpty();
        assertThat(strategy5m.isSafeToRestart()).isTrue();
    }

    @Test
    void shouldFailFastOnInvalidConfigOrNullContext() {
        assertThatThrownBy(() -> new LatencyDataCollectingNoopStrategyConfig("1h"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new LatencyDataCollectingNoopStrategy(null))
                .isInstanceOf(IllegalArgumentException.class);

        LatencyDataCollectingNoopStrategy strategy =
                new LatencyDataCollectingNoopStrategy(LatencyDataCollectingNoopStrategyConfig.defaults());
        assertThatThrownBy(() -> strategy.init(null))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
