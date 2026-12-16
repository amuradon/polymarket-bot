package cz.polymarket.bot.stream;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.ObjectMapper;
import cz.polymarket.bot.connector.binance.BinanceStreamType;
import cz.polymarket.bot.connector.kraken.KrakenStreamConnector;
import cz.polymarket.bot.connector.polymarket.PolymarketMarketInfo;
import cz.polymarket.bot.connector.polymarket.stream.PolymarketStreamParser;
import cz.polymarket.bot.connector.spot.SpotHistoryBackfillClient.HistoricalSpotTrade;
import cz.polymarket.bot.connector.ws.TimestampedFrame;
import cz.polymarket.bot.indicators.Indicator;
import cz.polymarket.bot.indicators.SpotFeedDispatcher;
import io.quarkus.logging.Log;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongConsumer;

/**
 * Shared zero-allocation CDI bean that streams live Binance Spot ({@code aggTrades}),
 * Kraken Spot ({@code trade} updates for {@code USDT/USD} and {@code <ASSET>/USD}), and
 * Coinbase Spot ({@code matches} for {@code <ASSET>-USD}) WebSocket frames in a single JSON pass
 * into all active {@link SpotFeedIndicator}s, cascading updates automatically through any derived
 * {@code Indicator-over-Indicator} layers (such as {@code SpotVolatilityIndicator}).
 */
@ApplicationScoped
public class SpotTwapProcessor {

    private static final double LATENCY_EMA_ALPHA = 0.05;
    private static final long MAX_PLAUSIBLE_ONE_WAY_LATENCY_MS = 10_000L;

    private final ObjectMapper objectMapper;
    private final List<Indicator<?>> indicators;
    private final SpotFeedDispatcher spotFeedDispatcher;
    private final String cryptoSymbol;

    private double[] scratchKrakenPrices = new double[32];
    private double[] scratchKrakenQtys = new double[32];
    private boolean[] scratchKrakenIsUsdt = new boolean[32];
    private boolean[] scratchKrakenIsBuy = new boolean[32];

    // Off-hot-path periodic CEX latency sampling: CPU #0 requests a sample every ~10s, CPU #2 hands off
    // a single raw frame reference strictly AFTER order dispatch, and CPU #0 parses timestamps & updates EMAs.
    private volatile boolean sampleBinanceLatency = false;
    private volatile boolean sampleKrakenLatency = false;
    private volatile boolean sampleCoinbaseLatency = false;
    private final AtomicReference<TimestampedFrame> pendingBinanceLatencySample = new AtomicReference<>();
    private final AtomicReference<TimestampedFrame> pendingKrakenLatencySample = new AtomicReference<>();
    private final AtomicReference<TimestampedFrame> pendingCoinbaseLatencySample = new AtomicReference<>();
    private volatile double binanceOneWayEmaMs = -1.0;
    private volatile double krakenOneWayEmaMs = -1.0;
    private volatile double coinbaseOneWayEmaMs = -1.0;

    /**
     * CDI constructor dynamically discovering all {@link Indicator} beans registered in the container.
     *
     * @param objectMapper       shared Jackson {@link ObjectMapper} used to create streaming {@link JsonParser} instances
     * @param indicatorInstances discovered primary and derived {@link Indicator} CDI beans
     * @param symbol             configured trading asset symbol (e.g. {@code "BTCUSDT"}, {@code "ETHUSDT"})
     */
    @Inject
    public SpotTwapProcessor(
            ObjectMapper objectMapper,
            Instance<Indicator<?>> indicatorInstances,
            @ConfigProperty(name = "polymarket.trading.symbol", defaultValue = "BTCUSDT")
            String symbol) {
        this(objectMapper, collectIndicators(indicatorInstances), symbol);
    }

    /**
     * Programmatic constructor accepting an explicit list of primary and derived {@link Indicator} instances.
     *
     * @param objectMapper shared Jackson {@link ObjectMapper}
     * @param indicators   non-empty list of market indicators
     * @param symbol       configured trading asset symbol (e.g. {@code "BTCUSDT"})
     */
    public SpotTwapProcessor(
            ObjectMapper objectMapper,
            List<? extends Indicator<?>> indicators,
            String symbol) {
        if (objectMapper == null) {
            throw new IllegalArgumentException("objectMapper cannot be null");
        }
        if (indicators == null || indicators.isEmpty()) {
            throw new IllegalArgumentException("indicators cannot be null or empty");
        }
        List<Indicator<?>> copy = new ArrayList<>(indicators.size());
        for (int i = 0, n = indicators.size(); i < n; i++) {
            Indicator<?> ind = indicators.get(i);
            if (ind == null) {
                throw new IllegalArgumentException("indicators cannot contain null elements");
            }
            copy.add(ind);
        }
        this.objectMapper = objectMapper;
        this.indicators = Collections.unmodifiableList(copy);
        this.spotFeedDispatcher = SpotFeedDispatcher.fromIndicators(copy);
        this.cryptoSymbol = PolymarketMarketInfo.normalizePolyBoltSymbol(symbol);
    }

    private static List<Indicator<?>> collectIndicators(Instance<Indicator<?>> indicatorInstances) {
        if (indicatorInstances == null) {
            throw new IllegalArgumentException("indicatorInstances cannot be null");
        }
        List<Indicator<?>> list = new ArrayList<>();
        for (Indicator<?> ind : indicatorInstances) {
            list.add(ind);
        }
        return list;
    }

    /** Returns the immutable list of all primary and derived indicators managed by this processor. */
    public List<Indicator<?>> getIndicators() {
        return indicators;
    }

    /**
     * Resolves a managed indicator by its class token, or {@code null} if absent.
     *
     * @param indicatorType target indicator class
     * @param <I>           indicator type
     * @return matching indicator instance, or {@code null}
     */
    public <I extends Indicator<?>> I getIndicator(Class<I> indicatorType) {
        if (indicatorType == null) {
            return null;
        }
        for (int i = 0, n = indicators.size(); i < n; i++) {
            Indicator<?> ind = indicators.get(i);
            if (indicatorType.isInstance(ind)) {
                return indicatorType.cast(ind);
            }
        }
        return null;
    }

    /**
     * Resets all managed primary and derived spot indicators.
     */
    public void reset() {
        for (int i = 0, n = indicators.size(); i < n; i++) {
            indicators.get(i).reset();
        }
    }

    /**
     * Replays chronologically sorted historical CEX warm-up trades through the shared
     * {@link SpotFeedDispatcher} at startup/restart so all primary and derived indicators
     * immediately match {@code BACKTEST}'s 15-minute warm-up state.
     *
     * @param trades chronologically sorted historical spot trades
     * @return number of replayed trades
     */
    public int replayWarmupTrades(List<HistoricalSpotTrade> trades) {
        if (trades == null || trades.isEmpty()) {
            return 0;
        }
        int replayed = 0;
        for (int i = 0, n = trades.size(); i < n; i++) {
            HistoricalSpotTrade t = trades.get(i);
            if (t == null || t.timestampMs() <= 0L || t.price() <= 0.0 || t.quantity() <= 0.0) {
                continue;
            }
            spotFeedDispatcher.replayWarmupTrade(
                    t.timestampMs(), t.venueCode(), t.price(), t.quantity(), t.isTakerBuy(), cryptoSymbol);
            replayed++;
        }
        return replayed;
    }

    /**
     * Requests a single raw frame handoff per venue (invoked periodically on {@code CPU #0}) so
     * exchange-timestamp parsing and EMA updates stay strictly off the {@code CPU #2} hot path.
     */
    public void requestLatencySamples() {
        this.sampleBinanceLatency = true;
        this.sampleKrakenLatency = true;
        this.sampleCoinbaseLatency = true;
    }

    /**
     * Parses any captured raw CEX latency samples on {@code CPU #0} and updates per-venue one-way
     * latency EMAs ({@code recvTs - exchangeEventTs}) for {@code ExchangeDelays} calibration.
     */
    public void processPendingLatencySamples() {
        TimestampedFrame bn = pendingBinanceLatencySample.getAndSet(null);
        if (bn != null) {
            long lagMs = extractBinanceLagMs(bn);
            if (lagMs >= 0L && lagMs <= MAX_PLAUSIBLE_ONE_WAY_LATENCY_MS) {
                double prev = binanceOneWayEmaMs;
                binanceOneWayEmaMs = prev < 0.0 ? lagMs : (prev + LATENCY_EMA_ALPHA * (lagMs - prev));
            }
        }
        TimestampedFrame kr = pendingKrakenLatencySample.getAndSet(null);
        if (kr != null) {
            long lagMs = extractKrakenLagMs(kr);
            if (lagMs >= 0L && lagMs <= MAX_PLAUSIBLE_ONE_WAY_LATENCY_MS) {
                double prev = krakenOneWayEmaMs;
                krakenOneWayEmaMs = prev < 0.0 ? lagMs : (prev + LATENCY_EMA_ALPHA * (lagMs - prev));
            }
        }
        TimestampedFrame cb = pendingCoinbaseLatencySample.getAndSet(null);
        if (cb != null) {
            long lagMs = extractCoinbaseLagMs(cb);
            if (lagMs >= 0L && lagMs <= MAX_PLAUSIBLE_ONE_WAY_LATENCY_MS) {
                double prev = coinbaseOneWayEmaMs;
                coinbaseOneWayEmaMs = prev < 0.0 ? lagMs : (prev + LATENCY_EMA_ALPHA * (lagMs - prev));
            }
        }
    }

    /**
     * Returns a concise formatted summary of observed live CEX one-way feed latencies (EMA in ms)
     * for calibrating {@code backtest.binance/kraken/coinbase.delay-ms}.
     *
     * @return formatted CEX one-way latency summary string
     */
    public String getObservedCexLatencySummary() {
        return String.format(Locale.ROOT, "binance=%.1fms, kraken=%.1fms, coinbase=%.1fms",
                binanceOneWayEmaMs, krakenOneWayEmaMs, coinbaseOneWayEmaMs);
    }

    /** Returns the observed Binance one-way latency EMA in ms ({@code < 0} if no samples yet). */
    public double getBinanceOneWayLatencyEmaMs() {
        return binanceOneWayEmaMs;
    }

    /** Returns the observed Kraken one-way latency EMA in ms ({@code < 0} if no samples yet). */
    public double getKrakenOneWayLatencyEmaMs() {
        return krakenOneWayEmaMs;
    }

    /** Returns the observed Coinbase one-way latency EMA in ms ({@code < 0} if no samples yet). */
    public double getCoinbaseOneWayLatencyEmaMs() {
        return coinbaseOneWayEmaMs;
    }

    /**
     * Parses and processes a Binance WebSocket text frame if it belongs to {@link BinanceStreamType#SPOT_AGG_TRADES}.
     *
     * @param streamType      Binance stream type
     * @param rawJson         raw JSON text frame
     * @param recvTimestampMs local receipt timestamp in milliseconds UTC
     */
    public void processBinanceFrame(
            BinanceStreamType streamType,
            String rawJson,
            long recvTimestampMs) {
        if (streamType != BinanceStreamType.SPOT_AGG_TRADES || rawJson == null || rawJson.isBlank()) {
            return;
        }
        processBinanceFrameBytes(
                streamType,
                rawJson.getBytes(StandardCharsets.UTF_8),
                recvTimestampMs
        );
    }

    /**
     * Parses and processes a raw UTF-8 {@code byte[]} Binance WebSocket frame if it belongs to
     * {@link BinanceStreamType#SPOT_AGG_TRADES}.
     *
     * @param streamType      Binance stream type
     * @param rawUtf8Bytes    raw UTF-8 JSON bytes
     * @param recvTimestampMs local receipt timestamp in milliseconds UTC
     */
    public void processBinanceFrameBytes(
            BinanceStreamType streamType,
            byte[] rawUtf8Bytes,
            long recvTimestampMs) {
        if (streamType != BinanceStreamType.SPOT_AGG_TRADES
                || rawUtf8Bytes == null
                || rawUtf8Bytes.length == 0
                || recvTimestampMs <= 0L) {
            return;
        }
        if (!spotFeedDispatcher.hasActiveListeners()) {
            return;
        }
        dispatchBinanceAggTradeBytes(rawUtf8Bytes, recvTimestampMs, null);
    }

    /**
     * Processes a batch of forward-progressing Binance {@code SPOT_AGG_TRADES} frames into active
     * indicators per individual trade (matching {@code BACKTEST}'s per-trade {@code CoreTradingEngine}
     * dispatch with zero batch coalescence so derived volatility and Cancel Shield observe every
     * intra-batch price excursion).
     *
     * @param batch               chronological batch of Binance {@code aggTrade} frames
     * @param perTradeClockUpdate optional callback invoked with each frame's {@code recvTs} right before dispatch
     */
    public void processBinanceFrameBatch(List<TimestampedFrame> batch, LongConsumer perTradeClockUpdate) {
        if (batch == null || batch.isEmpty()) {
            return;
        }
        if (!spotFeedDispatcher.hasActiveListeners()) {
            return;
        }
        for (int i = 0, n = batch.size(); i < n; i++) {
            TimestampedFrame frame = batch.get(i);
            if (frame == null) {
                continue;
            }
            byte[] rawBytes = frame.rawUtf8Bytes();
            long recvTs = frame.recvTs();
            if (rawBytes == null || rawBytes.length == 0 || recvTs <= 0L) {
                continue;
            }
            dispatchBinanceAggTradeBytes(rawBytes, recvTs, perTradeClockUpdate);
        }
    }

    private void dispatchBinanceAggTradeBytes(
            byte[] rawUtf8Bytes,
            long recvTimestampMs,
            LongConsumer perTradeClockUpdate) {
        try (JsonParser parser = objectMapper.createParser(rawUtf8Bytes)) {
            if (parser.nextToken() != JsonToken.START_OBJECT) {
                return;
            }
            double price = 0.0;
            double quantity = 1.0;
            boolean isTakerBuy = true;

            while (parser.nextToken() != JsonToken.END_OBJECT) {
                String field = parser.currentName();
                JsonToken token = parser.nextToken();
                if (field == null || token == null) {
                    break;
                }
                switch (field) {
                    case "p", "price" -> price = PolymarketStreamParser.parseCurrentNumberOrText(parser);
                    case "q", "qty", "quantity" -> {
                        double q = PolymarketStreamParser.parseCurrentNumberOrText(parser);
                        if (q > 0.0) {
                            quantity = q;
                        }
                    }
                    case "m", "isBuyerMaker" -> isTakerBuy = !parser.getValueAsBoolean(false);
                    default -> parser.skipChildren();
                }
            }

            if (price <= 0.0 || Double.isNaN(price)) {
                return;
            }
            if (perTradeClockUpdate != null) {
                perTradeClockUpdate.accept(recvTimestampMs);
            }
            spotFeedDispatcher.dispatchBinanceUsdtTrade(recvTimestampMs, price, quantity, isTakerBuy, cryptoSymbol);
            if (sampleBinanceLatency) {
                sampleBinanceLatency = false;
                pendingBinanceLatencySample.set(new TimestampedFrame(rawUtf8Bytes, recvTimestampMs));
            }
        } catch (Exception e) {
            Log.warnf("Failed to parse Binance SPOT_AGG_TRADES frame: %s", e.getMessage());
        }
    }

    /**
     * Parses and processes a Kraken Spot v2 {@code trade} update JSON text frame.
     *
     * @param streamSymbol    normalized Kraken stream symbol (e.g. {@code "USDTUSD"}, {@code "BTCUSD"})
     * @param rawJson         raw JSON text frame
     * @param recvTimestampMs local receipt timestamp in milliseconds UTC
     */
    public void processKrakenFrame(
            String streamSymbol,
            String rawJson,
            long recvTimestampMs) {
        if (rawJson == null || rawJson.isBlank()) {
            return;
        }
        processKrakenFrameBytes(
                streamSymbol,
                rawJson.getBytes(StandardCharsets.UTF_8),
                recvTimestampMs
        );
    }

    /**
     * Parses and processes a raw UTF-8 {@code byte[]} Kraken Spot v2 {@code trade} update frame.
     *
     * @param streamSymbol    normalized Kraken stream symbol (e.g. {@code "USDTUSD"}, {@code "BTCUSD"})
     * @param rawUtf8Bytes    raw UTF-8 JSON bytes
     * @param recvTimestampMs local receipt timestamp in milliseconds UTC
     */
    public void processKrakenFrameBytes(
            String streamSymbol,
            byte[] rawUtf8Bytes,
            long recvTimestampMs) {
        if (rawUtf8Bytes == null || rawUtf8Bytes.length == 0 || recvTimestampMs <= 0L) {
            return;
        }
        if (!spotFeedDispatcher.hasActiveListeners()) {
            return;
        }
        boolean defaultUsdtUsd = isUsdtUsdSymbol(streamSymbol);

        try (JsonParser parser = objectMapper.createParser(rawUtf8Bytes)) {
            if (parser.nextToken() != JsonToken.START_OBJECT) {
                return;
            }
            boolean isTradeChannel = false;
            boolean isUpdateType = false;
            int tradeCount = 0;

            while (parser.nextToken() != JsonToken.END_OBJECT) {
                String field = parser.currentName();
                JsonToken token = parser.nextToken();
                if (field == null || token == null) {
                    break;
                }
                switch (field) {
                    case "channel" -> {
                        String ch = parser.getValueAsString("");
                        if (!"trade".equals(ch)) {
                            return;
                        }
                        isTradeChannel = true;
                    }
                    case "type" -> {
                        String t = parser.getValueAsString("");
                        if (!"update".equals(t)) {
                            return;
                        }
                        isUpdateType = true;
                    }
                    case "data" -> {
                        if (token == JsonToken.START_ARRAY) {
                            tradeCount = streamKrakenDataArray(parser, defaultUsdtUsd);
                        } else {
                            parser.skipChildren();
                        }
                    }
                    default -> parser.skipChildren();
                }
            }

            if (!isTradeChannel || !isUpdateType || tradeCount <= 0) {
                return;
            }

            for (int i = 0; i < tradeCount; i++) {
                double price = scratchKrakenPrices[i];
                double qty = scratchKrakenQtys[i];
                if (scratchKrakenIsUsdt[i]) {
                    spotFeedDispatcher.dispatchUsdtUsdTrade(recvTimestampMs, price);
                } else {
                    spotFeedDispatcher.dispatchKrakenUsdTrade(
                            recvTimestampMs, price, qty, scratchKrakenIsBuy[i], cryptoSymbol);
                }
            }
            if (sampleKrakenLatency) {
                sampleKrakenLatency = false;
                pendingKrakenLatencySample.set(new TimestampedFrame(rawUtf8Bytes, recvTimestampMs));
            }
        } catch (Exception e) {
            Log.warnf("Failed to parse Kraken Spot trade frame: %s", e.getMessage());
        }
    }

    private int streamKrakenDataArray(JsonParser parser, boolean defaultUsdtUsd) throws IOException {
        int count = 0;
        while (parser.nextToken() != JsonToken.END_ARRAY) {
            if (parser.currentToken() == JsonToken.START_OBJECT) {
                double price = 0.0;
                double qty = 1.0;
                boolean isUsdt = defaultUsdtUsd;
                boolean isTakerBuy = true;
                while (parser.nextToken() != JsonToken.END_OBJECT) {
                    String field = parser.currentName();
                    parser.nextToken();
                    if (field == null) {
                        break;
                    }
                    switch (field) {
                        case "price" -> price = PolymarketStreamParser.parseCurrentNumberOrText(parser);
                        case "qty", "size", "quantity" -> {
                            double q = PolymarketStreamParser.parseCurrentNumberOrText(parser);
                            if (q > 0.0) {
                                qty = q;
                            }
                        }
                        case "symbol" -> {
                            String sym = parser.getValueAsString("");
                            if (!sym.isEmpty()) {
                                isUsdt = isUsdtUsdSymbol(sym);
                            }
                        }
                        case "side" -> {
                            String side = parser.getValueAsString("");
                            isTakerBuy = !"sell".equalsIgnoreCase(side);
                        }
                        default -> parser.skipChildren();
                    }
                }
                if (price > 0.0 && !Double.isNaN(price)) {
                    ensureKrakenScratchCapacity(count + 1);
                    scratchKrakenPrices[count] = price;
                    scratchKrakenQtys[count] = qty;
                    scratchKrakenIsUsdt[count] = isUsdt;
                    scratchKrakenIsBuy[count] = isTakerBuy;
                    count++;
                }
            } else {
                parser.skipChildren();
            }
        }
        return count;
    }

    private void ensureKrakenScratchCapacity(int required) {
        if (required <= scratchKrakenPrices.length) {
            return;
        }
        int newCap = Math.max(required, scratchKrakenPrices.length << 1);
        scratchKrakenPrices = Arrays.copyOf(scratchKrakenPrices, newCap);
        scratchKrakenQtys = Arrays.copyOf(scratchKrakenQtys, newCap);
        scratchKrakenIsUsdt = Arrays.copyOf(scratchKrakenIsUsdt, newCap);
        scratchKrakenIsBuy = Arrays.copyOf(scratchKrakenIsBuy, newCap);
    }

    private static boolean isUsdtUsdSymbol(String symbol) {
        if (symbol == null || symbol.isEmpty()) {
            return false;
        }
        return KrakenStreamConnector.USDTUSD_SYMBOL.equalsIgnoreCase(symbol)
                || "USDT/USD".equalsIgnoreCase(symbol)
                || "USDT-USD".equalsIgnoreCase(symbol);
    }

    /**
     * Parses and processes a Coinbase Spot {@code matches} JSON text frame.
     *
     * @param streamSymbol    normalized Coinbase stream symbol (e.g. {@code "BTCUSD"})
     * @param rawJson         raw JSON text frame
     * @param recvTimestampMs local receipt timestamp in milliseconds UTC
     */
    public void processCoinbaseFrame(
            String streamSymbol,
            String rawJson,
            long recvTimestampMs) {
        if (rawJson == null || rawJson.isBlank()) {
            return;
        }
        processCoinbaseFrameBytes(
                streamSymbol,
                rawJson.getBytes(StandardCharsets.UTF_8),
                recvTimestampMs
        );
    }

    /**
     * Parses and processes a raw UTF-8 {@code byte[]} Coinbase Spot {@code matches} frame.
     *
     * @param streamSymbol    normalized Coinbase stream symbol (e.g. {@code "BTCUSD"})
     * @param rawUtf8Bytes    raw UTF-8 JSON bytes
     * @param recvTimestampMs local receipt timestamp in milliseconds UTC
     */
    public void processCoinbaseFrameBytes(
            String streamSymbol,
            byte[] rawUtf8Bytes,
            long recvTimestampMs) {
        if (rawUtf8Bytes == null || rawUtf8Bytes.length == 0 || recvTimestampMs <= 0L) {
            return;
        }
        if (!spotFeedDispatcher.hasActiveListeners()) {
            return;
        }
        try (JsonParser parser = objectMapper.createParser(rawUtf8Bytes)) {
            if (parser.nextToken() != JsonToken.START_OBJECT) {
                return;
            }
            boolean isMatchType = false;
            double price = 0.0;
            double size = 1.0;
            boolean isTakerBuy = true;

            while (parser.nextToken() != JsonToken.END_OBJECT) {
                String field = parser.currentName();
                JsonToken token = parser.nextToken();
                if (field == null || token == null) {
                    break;
                }
                switch (field) {
                    case "type" -> {
                        String t = parser.getValueAsString("");
                        if (!"match".equals(t)) {
                            return;
                        }
                        isMatchType = true;
                    }
                    case "price" -> price = PolymarketStreamParser.parseCurrentNumberOrText(parser);
                    case "size", "qty", "quantity" -> {
                        double s = PolymarketStreamParser.parseCurrentNumberOrText(parser);
                        if (s > 0.0) {
                            size = s;
                        }
                    }
                    case "side" -> {
                        String side = parser.getValueAsString("");
                        if (!side.isEmpty()) {
                            isTakerBuy = "sell".equalsIgnoreCase(side);
                        }
                    }
                    default -> parser.skipChildren();
                }
            }

            if (!isMatchType || price <= 0.0 || Double.isNaN(price)) {
                return;
            }
            spotFeedDispatcher.dispatchCoinbaseUsdTrade(recvTimestampMs, price, size, isTakerBuy, cryptoSymbol);
            if (sampleCoinbaseLatency) {
                sampleCoinbaseLatency = false;
                pendingCoinbaseLatencySample.set(new TimestampedFrame(rawUtf8Bytes, recvTimestampMs));
            }
        } catch (Exception e) {
            Log.warnf("Failed to parse Coinbase Spot match frame: %s", e.getMessage());
        }
    }

    private long extractBinanceLagMs(TimestampedFrame frame) {
        try (JsonParser parser = objectMapper.createParser(frame.rawUtf8Bytes())) {
            if (parser.nextToken() != JsonToken.START_OBJECT) {
                return -1L;
            }
            long eventTsMs = 0L;
            while (parser.nextToken() != JsonToken.END_OBJECT) {
                String field = parser.currentName();
                parser.nextToken();
                if ("T".equals(field) || "E".equals(field)) {
                    long parsed = parser.getValueAsLong(0L);
                    if (parsed > 0L && (eventTsMs == 0L || "T".equals(field))) {
                        eventTsMs = parsed;
                    }
                } else {
                    parser.skipChildren();
                }
            }
            return eventTsMs > 0L ? (frame.recvTs() - eventTsMs) : -1L;
        } catch (Exception e) {
            return -1L;
        }
    }

    private long extractKrakenLagMs(TimestampedFrame frame) {
        try (JsonParser parser = objectMapper.createParser(frame.rawUtf8Bytes())) {
            if (parser.nextToken() != JsonToken.START_OBJECT) {
                return -1L;
            }
            long latestEventTsMs = 0L;
            while (parser.nextToken() != JsonToken.END_OBJECT) {
                String field = parser.currentName();
                JsonToken tok = parser.nextToken();
                if ("data".equals(field) && tok == JsonToken.START_ARRAY) {
                    while (parser.nextToken() != JsonToken.END_ARRAY) {
                        if (parser.currentToken() == JsonToken.START_OBJECT) {
                            while (parser.nextToken() != JsonToken.END_OBJECT) {
                                String itemField = parser.currentName();
                                parser.nextToken();
                                if ("timestamp".equals(itemField)) {
                                    long parsed = parseIsoTimestampMsQuiet(parser.getValueAsString(null));
                                    if (parsed > latestEventTsMs) {
                                        latestEventTsMs = parsed;
                                    }
                                } else {
                                    parser.skipChildren();
                                }
                            }
                        } else {
                            parser.skipChildren();
                        }
                    }
                } else {
                    parser.skipChildren();
                }
            }
            return latestEventTsMs > 0L ? (frame.recvTs() - latestEventTsMs) : -1L;
        } catch (Exception e) {
            return -1L;
        }
    }

    private long extractCoinbaseLagMs(TimestampedFrame frame) {
        try (JsonParser parser = objectMapper.createParser(frame.rawUtf8Bytes())) {
            if (parser.nextToken() != JsonToken.START_OBJECT) {
                return -1L;
            }
            while (parser.nextToken() != JsonToken.END_OBJECT) {
                String field = parser.currentName();
                parser.nextToken();
                if ("time".equals(field)) {
                    long parsed = parseIsoTimestampMsQuiet(parser.getValueAsString(null));
                    return parsed > 0L ? (frame.recvTs() - parsed) : -1L;
                } else {
                    parser.skipChildren();
                }
            }
            return -1L;
        } catch (Exception e) {
            return -1L;
        }
    }

    private static long parseIsoTimestampMsQuiet(String iso) {
        if (iso == null || iso.isEmpty()) {
            return 0L;
        }
        try {
            return Instant.parse(iso).toEpochMilli();
        } catch (Exception e) {
            return 0L;
        }
    }
}
