package cz.polymarket.bot.stream;

import com.fasterxml.jackson.databind.ObjectMapper;
import cz.polymarket.bot.connector.binance.BinanceStreamType;
import cz.polymarket.bot.connector.spot.SpotHistoryBackfillClient;
import cz.polymarket.bot.connector.ws.TimestampedFrame;
import cz.polymarket.bot.indicators.FastSpotMicroIndicator;
import cz.polymarket.bot.indicators.FastSpotMicroIndicatorConfig;
import cz.polymarket.bot.indicators.SpotTwapIndicator;
import cz.polymarket.bot.indicators.SpotTwapListener;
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
    void shouldProcessBinanceFrameBatchPerTradeWithZeroCoalescenceAndUpdateClocks() {
        List<double[]> callbacks = new ArrayList<>();
        List<Long> clockUpdates = new ArrayList<>();
        indicator.addListener((timestampMs, symbol, spotPrice, twap60sPrice) ->
                callbacks.add(new double[]{timestampMs, spotPrice, twap60sPrice}));

        List<TimestampedFrame> batch = List.of(
                new TimestampedFrame("{\"e\":\"aggTrade\",\"E\":9940,\"T\":9935,\"a\":101,\"p\":\"85000.00\",\"q\":\"1.0\",\"m\":false}".getBytes(StandardCharsets.UTF_8), 10_000L),
                new TimestampedFrame("{\"e\":\"aggTrade\",\"E\":9945,\"T\":9940,\"a\":102,\"p\":\"85010.00\",\"q\":\"1.0\",\"m\":false}".getBytes(StandardCharsets.UTF_8), 10_005L),
                new TimestampedFrame("{\"e\":\"aggTrade\",\"E\":9950,\"T\":9945,\"a\":103,\"p\":\"85030.00\",\"q\":\"2.0\",\"m\":false}".getBytes(StandardCharsets.UTF_8), 10_010L)
        );

        processor.requestLatencySamples();
        processor.processBinanceFrameBatch(batch, clockUpdates::add);
        assertThat(callbacks).hasSize(3);
        assertThat(clockUpdates).containsExactly(10_000L, 10_005L, 10_010L);
        assertThat((long) callbacks.getFirst()[0]).isEqualTo(10_000L);
        assertThat((long) callbacks.getLast()[0]).isEqualTo(10_010L);
        // EMA stays untouched on CPU #2 hot path until off-hot-path CPU #0 processes captured sample!
        assertThat(processor.getBinanceOneWayLatencyEmaMs()).isLessThan(0.0);
        processor.processPendingLatencySamples();
        assertThat(processor.getBinanceOneWayLatencyEmaMs()).isCloseTo(65.0, within(1e-6));
    }

    @Test
    void shouldNotifyPerTradeForMultiTradeKrakenFrameAndReplayWarmupHistory() {
        List<Double> prices = new ArrayList<>();
        indicator.addListener((ts, sym, spotUsd, twap60sUsd) -> prices.add(spotUsd));

        processor.requestLatencySamples();
        processor.processKrakenFrame("BTCUSD",
                """
                {"channel":"trade","type":"update","data":[
                    {"symbol":"BTC/USD","side":"buy","price":80000.0,"qty":0.5,"timestamp":"2026-11-28T12:00:00.000Z"},
                    {"symbol":"BTC/USD","side":"sell","price":80025.0,"qty":0.8,"timestamp":"2026-11-28T12:00:00.010Z"}
                ]}
                """,
                1_795_867_200_050L);

        assertThat(prices).hasSize(2);
        processor.processPendingLatencySamples();
        assertThat(processor.getKrakenOneWayLatencyEmaMs()).isCloseTo(40.0, within(1e-6));

        // Warm-up replay populates BOTH primary and derived SpotVolatilityIndicator even with ZERO listeners attached!
        indicator.clearListeners();
        processor.reset();
        int replayed = processor.replayWarmupTrades(List.of(
                new SpotHistoryBackfillClient.HistoricalSpotTrade(1_000L, SpotHistoryBackfillClient.VENUE_KRAKEN_USDT_USD, 1.0, 100.0, true),
                new SpotHistoryBackfillClient.HistoricalSpotTrade(2_000L, SpotHistoryBackfillClient.VENUE_BINANCE_USDT, 85_000.0, 1.0, true),
                new SpotHistoryBackfillClient.HistoricalSpotTrade(4_000L, SpotHistoryBackfillClient.VENUE_COINBASE_USD, 85_020.0, 1.0, false)
        ));
        assertThat(replayed).isEqualTo(3);
        assertThat(indicator.getLastSpotPriceUsd()).isFinite().isGreaterThan(80_000.0);
        assertThat(volIndicator.getLastSigma1sUsd()).isFinite().isPositive();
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

        // 2. Only FastSpotMicroListener registered -> SpotTwapIndicator untouched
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

        // 3. Only SpotTwapListener registered -> FastSpotMicroIndicator untouched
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
