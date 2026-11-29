package cz.polymarket.bot.stream;

import com.fasterxml.jackson.databind.ObjectMapper;
import cz.polymarket.bot.connector.binance.BinanceStreamType;
import cz.polymarket.bot.connector.ws.TimestampedFrame;
import cz.polymarket.bot.domain.OrderBookQuote;
import cz.polymarket.bot.indicators.FastSpotMicroIndicator;
import cz.polymarket.bot.indicators.FastSpotMicroIndicatorConfig;
import cz.polymarket.bot.indicators.SpotTwapIndicator;
import cz.polymarket.bot.indicators.SpotTwapListener;
import cz.polymarket.bot.strategy.ExecutionRouter;
import cz.polymarket.bot.strategy.OrderCommand;
import cz.polymarket.bot.strategy.UtterParameciumStrategy;
import cz.polymarket.bot.strategy.UtterParameciumStrategyConfig;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

/**
 * Unit tests for {@link SpotTwapProcessor} verifying zero-allocation parsing of
 * Binance Spot {@code aggTrades}, Kraken Spot {@code trade} updates ({@code USDTUSD} + {@code <ASSET>USD}),
 * and Coinbase Spot {@code matches} frames into {@link SpotTwapIndicator} and registered {@link SpotTwapListener}s.
 */
class SpotTwapProcessorTest {

    private ObjectMapper objectMapper;
    private SpotTwapIndicator indicator;
    private FastSpotMicroIndicator fastIndicator;
    private cz.polymarket.bot.indicators.SpotVolatilityIndicator volIndicator;
    private SpotTwapProcessor processor;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper();
        indicator = new SpotTwapIndicator();
        fastIndicator = new FastSpotMicroIndicator(FastSpotMicroIndicatorConfig.defaults());
        volIndicator = new cz.polymarket.bot.indicators.SpotVolatilityIndicator(fastIndicator);
        processor = new SpotTwapProcessor(objectMapper, List.of(indicator, fastIndicator, volIndicator), "BTCUSDT");
    }

    @Test
    void shouldValidateConstructorArguments() {
        assertThatThrownBy(() -> new SpotTwapProcessor(null, List.of(indicator, fastIndicator), "BTCUSDT"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SpotTwapProcessor(objectMapper, (List<cz.polymarket.bot.indicators.Indicator<?>>) null, "BTCUSDT"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SpotTwapProcessor(objectMapper, List.of(), "BTCUSDT"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void shouldProcessKrakenUsdtPegAndAggregateThreeVenueSpotTradesAcrossMultipleListeners() {
        List<double[]> recordedSpotTwap = new ArrayList<>();
        List<String> recordedSymbols = new ArrayList<>();
        List<double[]> secondarySpotTwap = new ArrayList<>();

        SpotTwapListener primaryListener = (timestampMs, symbol, spotPrice, twap60sPrice) -> {
            recordedSymbols.add(symbol);
            recordedSpotTwap.add(new double[]{timestampMs, spotPrice, twap60sPrice});
        };
        SpotTwapListener secondaryListener = (timestampMs, symbol, spotPrice, twap60sPrice) ->
                secondarySpotTwap.add(new double[]{timestampMs, spotPrice, twap60sPrice});

        indicator.addListener(primaryListener);
        indicator.addListener(secondaryListener);

        byte[] krakenUsdtBytes = """
                {"channel":"trade","type":"update","data":[{"symbol":"USDT/USD","side":"sell","price":0.9990,"qty":500.0,"trade_id":101}]}
                """.getBytes(StandardCharsets.UTF_8);
        processor.processKrakenFrameBytes("USDTUSD", krakenUsdtBytes, 1_000L);
        assertThat(indicator.getUsdtUsdEma()).isCloseTo(0.9990, within(1e-8));
        assertThat(recordedSpotTwap).isEmpty();
        assertThat(secondarySpotTwap).isEmpty();

        byte[] bookTickerBytes = """
                {"u":400900217,"s":"BTCUSDT","b":"70000.00","B":"1.25","a":"70000.10","A":"0.80"}
                """.getBytes(StandardCharsets.UTF_8);
        processor.processBinanceFrameBytes(BinanceStreamType.SPOT_BOOK_TICKER, bookTickerBytes, 1_000L);
        assertThat(recordedSpotTwap).isEmpty();

        byte[] binanceAggTradeBytes = """
                {"e":"aggTrade","E":1000,"s":"BTCUSDT","a":1001,"p":"70070.07007007","q":"1.00000000","m":true}
                """.getBytes(StandardCharsets.UTF_8);
        processor.processBinanceFrameBytes(BinanceStreamType.SPOT_AGG_TRADES, binanceAggTradeBytes, 1_000L);
        assertThat(recordedSpotTwap).hasSize(1);
        assertThat(secondarySpotTwap).hasSize(1);
        assertThat(recordedSymbols).containsExactly("btcusd");
        assertThat(recordedSpotTwap.getFirst()[1]).isCloseTo(70_000.0, within(1e-2));

        byte[] coinbaseMatchBytes = """
                {"type":"match","trade_id":1120371409,"side":"buy","size":"1.00000000","price":"70020.00","product_id":"BTC-USD"}
                """.getBytes(StandardCharsets.UTF_8);
        processor.processCoinbaseFrameBytes("BTCUSD", coinbaseMatchBytes, 1_000L);
        assertThat(recordedSpotTwap).hasSize(2);
        assertThat(secondarySpotTwap).hasSize(2);

        byte[] krakenBtcBytes = """
                {"channel":"trade","type":"update","data":[{"symbol":"BTC/USD","side":"buy","price":70040.0,"qty":1.0,"trade_id":202}]}
                """.getBytes(StandardCharsets.UTF_8);
        processor.processKrakenFrameBytes("BTCUSD", krakenBtcBytes, 1_000L);
        assertThat(recordedSpotTwap).hasSize(3);
        assertThat(secondarySpotTwap).hasSize(3);

        double expectedBlendedSpot = 0.415 * 70_000.0 + 0.345 * 70_020.0 + 0.240 * 70_040.0;
        assertThat(recordedSpotTwap.getLast()[1]).isCloseTo(expectedBlendedSpot, within(1e-2));
        assertThat(secondarySpotTwap.getLast()[1]).isCloseTo(expectedBlendedSpot, within(1e-2));
        assertThat(indicator.getLastSpotPriceUsd()).isCloseTo(expectedBlendedSpot, within(1e-2));
    }

    @Test
    void shouldDriveUtterParameciumStrategyBreakoutFromThreeSpotStreams() {
        UtterParameciumStrategy strategy = new UtterParameciumStrategy(UtterParameciumStrategyConfig.defaultModelV1());
        List<OrderCommand> submittedOrders = new ArrayList<>();
        strategy.init(() -> new ExecutionRouter() {
            @Override
            public void submitOrder(OrderCommand command) {
                submittedOrders.add(command);
            }

            @Override
            public void cancelOrder(String clientOrderId) {
            }
        });
        indicator.addListener(strategy);

        long candleStartMs = 1_785_542_400_000L;
        long candleEndMs = candleStartMs + 900_000L;
        strategy.onPolymarketCryptoTwap60s(candleStartMs, "btcusd", "chainlink", 90_000.00, 60, candleStartMs);

        processor.processKrakenFrame(
                "USDTUSD",
                "{\"channel\":\"trade\",\"type\":\"update\",\"data\":[{\"symbol\":\"USDT/USD\",\"price\":1.0000,\"qty\":500.0}]}",
                candleEndMs - 61_000L
        );

        long windowStartMs = candleEndMs - 60_000L;
        for (int s = 0; s <= 14; s++) {
            long ts = windowStartMs + s * 1_000L;
            double osc = (s % 2 == 0) ? 0.75 : -0.75;
            double spotVal = 89_995.00 + osc;
            processor.processBinanceFrame(
                    BinanceStreamType.SPOT_AGG_TRADES,
                    "{\"e\":\"aggTrade\",\"p\":\"" + spotVal + "\",\"q\":\"1.0\",\"m\":false}",
                    ts - 250L
            );
            processor.processCoinbaseFrame(
                    "BTCUSD",
                    "{\"type\":\"match\",\"price\":\"" + spotVal + "\",\"size\":\"1.0\"}",
                    ts - 220L
            );
            processor.processKrakenFrame(
                    "BTCUSD",
                    "{\"channel\":\"trade\",\"type\":\"update\",\"data\":[{\"symbol\":\"BTC/USD\",\"price\":" + spotVal + ",\"qty\":1.0}]}",
                    ts - 200L
            );
            strategy.onPolymarketCryptoPrice(ts, "btcusd", "chainlink", 89_997.00 + osc, ts);
        }

        long tau46Ms = candleEndMs - 46_000L;
        strategy.onOrderBookQuote(new OrderBookQuote(
                0.46, 0.44, 0.72, 0.70, 100.0, 100.0, tau46Ms + 100L
        ));
        assertThat(submittedOrders).isEmpty();

        long breakoutTs = tau46Ms + 400L;
        processor.processBinanceFrame(
                BinanceStreamType.SPOT_AGG_TRADES,
                "{\"e\":\"aggTrade\",\"p\":\"90018.00\",\"q\":\"2.5\",\"m\":false}",
                breakoutTs
        );
        processor.processCoinbaseFrame(
                "BTCUSD",
                "{\"type\":\"match\",\"price\":\"90018.50\",\"size\":\"1.8\"}",
                breakoutTs + 10L
        );
        processor.processKrakenFrame(
                "BTCUSD",
                "{\"channel\":\"trade\",\"type\":\"update\",\"data\":[{\"symbol\":\"BTC/USD\",\"price\":90018.25,\"qty\":1.2}]}",
                breakoutTs + 20L
        );

        assertThat(submittedOrders).hasSize(1);
        assertThat(submittedOrders.getFirst().token()).isEqualTo("BTC-UP");
        assertThat(submittedOrders.getFirst().side()).isEqualTo("BUY");
    }

    @Test
    void shouldProcessBinanceFrameBatchAndInvokeListenersOncePerBatch() {
        List<double[]> callbacks = new ArrayList<>();
        indicator.addListener((timestampMs, symbol, spotPrice, twap60sPrice) ->
                callbacks.add(new double[]{timestampMs, spotPrice, twap60sPrice}));

        List<TimestampedFrame> batch = List.of(
                new TimestampedFrame("{\"e\":\"aggTrade\",\"a\":101,\"p\":\"85000.00\",\"q\":\"1.0\"}".getBytes(StandardCharsets.UTF_8), 10_000L),
                new TimestampedFrame("{\"e\":\"aggTrade\",\"a\":102,\"p\":\"85010.00\",\"q\":\"1.0\"}".getBytes(StandardCharsets.UTF_8), 10_005L),
                new TimestampedFrame("{\"e\":\"aggTrade\",\"a\":103,\"p\":\"85030.00\",\"q\":\"2.0\"}".getBytes(StandardCharsets.UTF_8), 10_010L)
        );

        processor.processBinanceFrameBatch(batch);
        assertThat(callbacks).hasSize(1);
        assertThat((long) callbacks.getFirst()[0]).isEqualTo(10_010L);
    }

    @Test
    void shouldExtractExactVenueAggressorPolarityAndDirectUsdMicroVwapInSinglePass() {
        List<double[]> fastCallbacks = new ArrayList<>();
        fastIndicator.addListener((timestampMs, symbol, fastDirectUsd, signedOfi1s, syncMove500Usd) ->
                fastCallbacks.add(new double[]{timestampMs, fastDirectUsd, signedOfi1s, syncMove500Usd}));

        // 1. Coinbase "side":"sell" = resting maker sell = Taker BUY (positive regularized OFI)
        double cbNotional = 2.0 * 70_010.0;
        double expectedCbMag = cbNotional / (cbNotional + 6_400.0);
        processor.processCoinbaseFrame(
                "BTCUSD",
                "{\"type\":\"match\",\"side\":\"sell\",\"size\":\"2.0\",\"price\":\"70010.00\",\"product_id\":\"BTC-USD\"}",
                1_000L
        );
        assertThat(fastCallbacks).hasSize(1);
        assertThat(fastCallbacks.getLast()[2]).isCloseTo(expectedCbMag, within(1e-9));

        // 2. Reset and verify Coinbase "side":"buy" = resting maker buy = Taker SELL (negative regularized OFI)
        processor.reset();
        fastCallbacks.clear();
        processor.processCoinbaseFrame(
                "BTCUSD",
                "{\"type\":\"match\",\"side\":\"buy\",\"size\":\"2.0\",\"price\":\"70010.00\",\"product_id\":\"BTC-USD\"}",
                2_000L
        );
        assertThat(fastCallbacks).hasSize(1);
        assertThat(fastCallbacks.getLast()[2]).isCloseTo(-expectedCbMag, within(1e-9));

        // 3. Reset and verify Kraken "side":"buy" (+OFI) vs "side":"sell" (-OFI)
        double krNotional = 1.5 * 70_030.0;
        double expectedKrMag = krNotional / (krNotional + 6_400.0);
        processor.reset();
        fastCallbacks.clear();
        processor.processKrakenFrame(
                "BTCUSD",
                "{\"channel\":\"trade\",\"type\":\"update\",\"data\":[{\"symbol\":\"BTC/USD\",\"side\":\"buy\",\"price\":70030.0,\"qty\":1.5}]}",
                3_000L
        );
        assertThat(fastCallbacks.getLast()[2]).isCloseTo(expectedKrMag, within(1e-9));

        processor.reset();
        fastCallbacks.clear();
        processor.processKrakenFrame(
                "BTCUSD",
                "{\"channel\":\"trade\",\"type\":\"update\",\"data\":[{\"symbol\":\"BTC/USD\",\"side\":\"sell\",\"price\":70030.0,\"qty\":1.5}]}",
                4_000L
        );
        assertThat(fastCallbacks.getLast()[2]).isCloseTo(-expectedKrMag, within(1e-9));

        // 4. Reset and verify Binance "m":false (+OFI) vs "m":true (-OFI) + Direct-USD purity
        double bnNotional = 3.0 * 69_950.0;
        double expectedBnMag = bnNotional / (bnNotional + 6_400.0);
        processor.reset();
        fastCallbacks.clear();
        processor.processBinanceFrame(
                BinanceStreamType.SPOT_AGG_TRADES,
                "{\"e\":\"aggTrade\",\"p\":\"69950.00\",\"q\":\"3.0\",\"m\":false}",
                5_000L
        );
        assertThat(fastCallbacks.getLast()[2]).isCloseTo(expectedBnMag, within(1e-9));

        // Once Coinbase and Kraken arrive at 5_010 ms, fastDirectUsd blends strictly 0.70 * CB + 0.30 * KR
        processor.processCoinbaseFrame(
                "BTCUSD",
                "{\"type\":\"match\",\"side\":\"sell\",\"size\":\"1.0\",\"price\":\"70100.00\",\"product_id\":\"BTC-USD\"}",
                5_010L
        );
        processor.processKrakenFrame(
                "BTCUSD",
                "{\"channel\":\"trade\",\"type\":\"update\",\"data\":[{\"symbol\":\"BTC/USD\",\"side\":\"buy\",\"price\":70200.0,\"qty\":1.0}]}",
                5_010L
        );
        assertThat(fastCallbacks.getLast()[1]).isCloseTo(0.70 * 70_100.0 + 0.30 * 70_200.0, within(1e-6));
    }

    @Test
    void shouldSkipComputingUnusedIndicatorWhenOnlyOneOrNeitherHasListeners() {
        String krakenUsdt = "{\"channel\":\"trade\",\"type\":\"update\",\"data\":[{\"symbol\":\"USDT/USD\",\"side\":\"sell\",\"price\":0.9985,\"qty\":500.0}]}";
        String binanceTrade = "{\"e\":\"aggTrade\",\"p\":\"70000.00\",\"q\":\"1.0\",\"m\":false}";
        String coinbaseTrade = "{\"type\":\"match\",\"side\":\"sell\",\"size\":\"1.0\",\"price\":\"70020.00\",\"product_id\":\"BTC-USD\"}";
        String krakenTrade = "{\"channel\":\"trade\",\"type\":\"update\",\"data\":[{\"symbol\":\"BTC/USD\",\"side\":\"buy\",\"price\":70040.0,\"qty\":1.0}]}";

        // 1. Neither indicator has listeners -> both remain untouched
        assertThat(indicator.hasListeners()).isFalse();
        assertThat(fastIndicator.hasListeners()).isFalse();
        processor.processKrakenFrame("USDTUSD", krakenUsdt, 1_000L);
        processor.processBinanceFrame(BinanceStreamType.SPOT_AGG_TRADES, binanceTrade, 1_010L);
        processor.processCoinbaseFrame("BTCUSD", coinbaseTrade, 1_020L);
        processor.processKrakenFrame("BTCUSD", krakenTrade, 1_030L);

        assertThat(indicator.getLastSpotPriceUsd()).isNaN();
        assertThat(indicator.getLastAssetTimestampMs()).isEqualTo(-1L);
        assertThat(indicator.getUsdtUsdEma()).isEqualTo(1.0);
        assertThat(fastIndicator.getLastFastDirectUsd()).isNaN();
        assertThat(fastIndicator.getLastAssetTimestampMs()).isEqualTo(-1L);
        assertThat(fastIndicator.getUsdtUsdEma()).isEqualTo(1.0);

        // 2. Only FastSpotMicroListener registered (e.g. OraclePulseLockStrategy) -> SpotTwapIndicator untouched
        List<Double> fastPrices = new ArrayList<>();
        fastIndicator.addListener((ts, sym, fastDirectUsd, ofi, sync) -> fastPrices.add(fastDirectUsd));
        assertThat(fastIndicator.hasListeners()).isTrue();
        assertThat(indicator.hasListeners()).isFalse();

        processor.processKrakenFrame("USDTUSD", krakenUsdt, 2_000L);
        processor.processBinanceFrame(BinanceStreamType.SPOT_AGG_TRADES, binanceTrade, 2_010L);
        processor.processCoinbaseFrame("BTCUSD", coinbaseTrade, 2_020L);
        processor.processKrakenFrame("BTCUSD", krakenTrade, 2_030L);

        assertThat(fastPrices).hasSize(3);
        assertThat(fastIndicator.getLastFastDirectUsd()).isFinite();
        assertThat(fastIndicator.getLastAssetTimestampMs()).isEqualTo(2_030L);
        assertThat(fastIndicator.getUsdtUsdEma()).isCloseTo(0.9985, within(1e-8));
        assertThat(indicator.getLastSpotPriceUsd()).isNaN();
        assertThat(indicator.getLastAssetTimestampMs()).isEqualTo(-1L);
        assertThat(indicator.getUsdtUsdEma()).isEqualTo(1.0);

        // 3. Only SpotTwapListener registered (e.g. UtterParameciumStrategy) -> FastSpotMicroIndicator untouched
        fastIndicator.clearListeners();
        processor.reset();
        List<Double> twapPrices = new ArrayList<>();
        indicator.addListener((ts, sym, spotUsd, twap60sUsd) -> twapPrices.add(spotUsd));
        assertThat(indicator.hasListeners()).isTrue();
        assertThat(fastIndicator.hasListeners()).isFalse();

        processor.processKrakenFrame("USDTUSD", krakenUsdt, 3_000L);
        processor.processBinanceFrame(BinanceStreamType.SPOT_AGG_TRADES, binanceTrade, 3_010L);
        processor.processCoinbaseFrame("BTCUSD", coinbaseTrade, 3_020L);
        processor.processKrakenFrame("BTCUSD", krakenTrade, 3_030L);

        assertThat(twapPrices).hasSize(3);
        assertThat(indicator.getLastSpotPriceUsd()).isFinite();
        assertThat(indicator.getLastAssetTimestampMs()).isEqualTo(3_030L);
        assertThat(indicator.getUsdtUsdEma()).isCloseTo(0.9985, within(1e-8));
        assertThat(fastIndicator.getLastFastDirectUsd()).isNaN();
        assertThat(fastIndicator.getLastAssetTimestampMs()).isEqualTo(-1L);
        assertThat(fastIndicator.getUsdtUsdEma()).isEqualTo(1.0);

        // 4. Only SpotVolatilityIndicatorListener registered -> cascades into FastSpotMicroIndicator automatically!
        indicator.clearListeners();
        processor.reset();
        List<Double> sigmas = new ArrayList<>();
        volIndicator.addListener((ts, sym, sig1sUsd, rangeUsd, whipsawUsd) -> sigmas.add(sig1sUsd));
        assertThat(volIndicator.hasListeners()).isTrue();
        assertThat(fastIndicator.hasListeners()).isTrue();
        assertThat(indicator.hasListeners()).isFalse();

        processor.processCoinbaseFrame("BTCUSD", coinbaseTrade, 4_000L);
        processor.processKrakenFrame("BTCUSD", krakenTrade, 6_500L);

        assertThat(sigmas).hasSize(2);
        assertThat(volIndicator.getLastSigma1sUsd()).isPositive();
        assertThat(indicator.getLastSpotPriceUsd()).isNaN();
    }
}
