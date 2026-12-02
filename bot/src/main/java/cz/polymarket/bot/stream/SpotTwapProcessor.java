package cz.polymarket.bot.stream;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.ObjectMapper;
import cz.polymarket.bot.connector.binance.BinanceStreamType;
import cz.polymarket.bot.connector.kraken.KrakenStreamConnector;
import cz.polymarket.bot.connector.polymarket.PolymarketMarketInfo;
import cz.polymarket.bot.connector.polymarket.stream.PolymarketStreamParser;
import cz.polymarket.bot.connector.ws.TimestampedFrame;
import cz.polymarket.bot.indicators.FastSpotMicroIndicator;
import cz.polymarket.bot.indicators.Indicator;
import cz.polymarket.bot.indicators.SpotFeedIndicator;
import cz.polymarket.bot.indicators.SpotFlowToxicityIndicator;
import io.quarkus.logging.Log;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * Shared zero-allocation CDI bean that streams live Binance Spot ({@code aggTrades}),
 * Kraken Spot ({@code trade} updates for {@code USDT/USD} and {@code <ASSET>/USD}), and
 * Coinbase Spot ({@code matches} for {@code <ASSET>-USD}) WebSocket frames in a single JSON pass
 * into all active {@link SpotFeedIndicator}s, cascading updates automatically through any derived
 * {@code Indicator-over-Indicator} layers (such as {@code SpotVolatilityIndicator}).
 */
@ApplicationScoped
public class SpotTwapProcessor {

    private final ObjectMapper objectMapper;
    private final List<Indicator<?>> indicators;
    private final SpotFeedIndicator<?>[] spotFeedIndicators;
    private final boolean[] activeFeedFlags;
    private final String cryptoSymbol;

    private double[] scratchKrakenPrices = new double[32];
    private double[] scratchKrakenQtys = new double[32];
    private boolean[] scratchKrakenIsUsdt = new boolean[32];
    private boolean[] scratchKrakenIsBuy = new boolean[32];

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
        List<SpotFeedIndicator<?>> feeds = new ArrayList<>(indicators.size());
        for (int i = 0, n = indicators.size(); i < n; i++) {
            Indicator<?> ind = indicators.get(i);
            if (ind == null) {
                throw new IllegalArgumentException("indicators cannot contain null elements");
            }
            copy.add(ind);
            if (ind instanceof SpotFeedIndicator<?> feed) {
                if (ind instanceof SpotFlowToxicityIndicator) {
                    feeds.addFirst(feed);
                } else if (ind instanceof FastSpotMicroIndicator) {
                    int insertIdx = (!feeds.isEmpty() && feeds.getFirst() instanceof SpotFlowToxicityIndicator) ? 1 : 0;
                    feeds.add(insertIdx, feed);
                } else {
                    feeds.add(feed);
                }
            }
        }
        this.objectMapper = objectMapper;
        this.indicators = Collections.unmodifiableList(copy);
        this.spotFeedIndicators = feeds.toArray(SpotFeedIndicator<?>[]::new);
        this.activeFeedFlags = new boolean[this.spotFeedIndicators.length];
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

    private boolean snapshotActiveFeeds() {
        boolean anyActive = false;
        for (int i = 0, n = spotFeedIndicators.length; i < n; i++) {
            boolean active = spotFeedIndicators[i].hasListeners();
            activeFeedFlags[i] = active;
            if (active) {
                anyActive = true;
            }
        }
        return anyActive;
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
        if (!snapshotActiveFeeds()) {
            return;
        }
        if (!applyBinanceAggTradeBytes(rawUtf8Bytes, recvTimestampMs)) {
            return;
        }
        notifyActiveIndicators(recvTimestampMs);
    }

    /**
     * Processes a batch of forward-progressing Binance {@code SPOT_AGG_TRADES} frames into
     * active indicators without allocation and notifies registered listeners at most once for
     * the final aggregated state of the batch.
     *
     * @param batch chronological batch of deduplicated/fast-forwarded Binance {@code aggTrade} frames
     */
    public void processBinanceFrameBatch(List<TimestampedFrame> batch) {
        if (batch == null || batch.isEmpty()) {
            return;
        }
        if (!snapshotActiveFeeds()) {
            return;
        }
        boolean anyApplied = false;
        long latestRecvTs = 0L;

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
            if (applyBinanceAggTradeBytes(rawBytes, recvTs)) {
                anyApplied = true;
                if (recvTs > latestRecvTs) {
                    latestRecvTs = recvTs;
                }
            }
        }

        if (anyApplied) {
            notifyActiveIndicators(latestRecvTs);
        }
    }

    private boolean applyBinanceAggTradeBytes(
            byte[] rawUtf8Bytes,
            long recvTimestampMs) {
        try (JsonParser parser = objectMapper.createParser(rawUtf8Bytes)) {
            if (parser.nextToken() != JsonToken.START_OBJECT) {
                return false;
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
                return false;
            }
            for (int i = 0, n = spotFeedIndicators.length; i < n; i++) {
                if (activeFeedFlags[i]) {
                    spotFeedIndicators[i].ingestBinanceUsdtTrade(recvTimestampMs, price, quantity, isTakerBuy);
                }
            }
            return true;
        } catch (Exception e) {
            Log.warnf("Failed to parse Binance SPOT_AGG_TRADES frame: %s", e.getMessage());
            return false;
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
        if (!snapshotActiveFeeds()) {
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

            boolean updatedAssetSpot = false;
            int feedCount = spotFeedIndicators.length;
            for (int i = 0; i < tradeCount; i++) {
                double price = scratchKrakenPrices[i];
                double qty = scratchKrakenQtys[i];
                if (scratchKrakenIsUsdt[i]) {
                    for (int f = 0; f < feedCount; f++) {
                        if (activeFeedFlags[f]) {
                            spotFeedIndicators[f].ingestUsdtUsdTrade(recvTimestampMs, price);
                        }
                    }
                } else {
                    boolean isBuy = scratchKrakenIsBuy[i];
                    for (int f = 0; f < feedCount; f++) {
                        if (activeFeedFlags[f]) {
                            spotFeedIndicators[f].ingestKrakenUsdTrade(recvTimestampMs, price, qty, isBuy);
                        }
                    }
                    updatedAssetSpot = true;
                }
            }

            if (updatedAssetSpot) {
                notifyActiveIndicators(recvTimestampMs);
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
        if (!snapshotActiveFeeds()) {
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
            for (int i = 0, n = spotFeedIndicators.length; i < n; i++) {
                if (activeFeedFlags[i]) {
                    spotFeedIndicators[i].ingestCoinbaseUsdTrade(recvTimestampMs, price, size, isTakerBuy);
                }
            }
            notifyActiveIndicators(recvTimestampMs);
        } catch (Exception e) {
            Log.warnf("Failed to parse Coinbase Spot match frame: %s", e.getMessage());
        }
    }

    private void notifyActiveIndicators(long recvTimestampMs) {
        long effectiveTsMs = recvTimestampMs;
        int n = spotFeedIndicators.length;
        for (int i = 0; i < n; i++) {
            if (activeFeedFlags[i]) {
                long ts = spotFeedIndicators[i].getLastAssetTimestampMs();
                if (ts > effectiveTsMs) {
                    effectiveTsMs = ts;
                }
            }
        }
        for (int i = 0; i < n; i++) {
            if (activeFeedFlags[i]) {
                spotFeedIndicators[i].notifyListeners(effectiveTsMs, cryptoSymbol);
            }
        }
    }
}
