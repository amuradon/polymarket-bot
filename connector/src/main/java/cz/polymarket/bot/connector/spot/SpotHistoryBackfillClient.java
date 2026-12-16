package cz.polymarket.bot.connector.spot;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import cz.polymarket.bot.connector.polymarket.PolymarketMarketInfo;
import io.quarkus.logging.Log;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Unauthenticated public REST backfill client fetching recent historical spot trades from
 * Binance ({@code aggTrades}), Kraken ({@code <ASSET>USD} + {@code USDTUSD}), and Coinbase ({@code trades})
 * in parallel at application startup so live/paper spot indicators resume immediately with a full
 * 15-minute warm-up context across restarts and deployments (completing in ~1–3 seconds, never waiting 15 minutes).
 * <p>
 * Strictly fail-soft: any individual venue timeout or HTTP error logs a warning and degrades gracefully
 * without blocking startup.
 */
@ApplicationScoped
public class SpotHistoryBackfillClient {

    /** Venue code matching {@code SpotFeedDispatcher.replayWarmupTrade}: Binance {@code <ASSET>USDT}. */
    public static final int VENUE_BINANCE_USDT = 1;
    /** Venue code matching {@code SpotFeedDispatcher.replayWarmupTrade}: Coinbase {@code <ASSET>-USD}. */
    public static final int VENUE_COINBASE_USD = 2;
    /** Venue code matching {@code SpotFeedDispatcher.replayWarmupTrade}: Kraken {@code <ASSET>/USD}. */
    public static final int VENUE_KRAKEN_USD = 3;
    /** Venue code matching {@code SpotFeedDispatcher.replayWarmupTrade}: Kraken {@code USDT/USD}. */
    public static final int VENUE_KRAKEN_USDT_USD = 4;

    private static final int MAX_PAGES_PER_VENUE = 15;
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(4);
    private static final long TOTAL_BACKFILL_TIMEOUT_MS = 8_000L;

    /**
     * Immutable historical CEX spot trade returned for chronological warm-up replay.
     *
     * @param timestampMs exchange execution timestamp in epoch milliseconds UTC
     * @param venueCode   venue code ({@link #VENUE_BINANCE_USDT}..{@link #VENUE_KRAKEN_USDT_USD})
     * @param price       trade price
     * @param quantity    base-asset quantity
     * @param isTakerBuy  {@code true} when buyer was aggressor
     */
    public record HistoricalSpotTrade(
            long timestampMs,
            int venueCode,
            double price,
            double quantity,
            boolean isTakerBuy
    ) {
    }

    private final HttpClient httpClient;
    private final ObjectMapper objectMapper;
    private final String binanceRestUrl;
    private final String krakenRestUrl;
    private final String coinbaseRestUrl;

    /**
     * Constructs the multi-venue CEX spot backfill client.
     *
     * @param httpClient      shared Java HTTP client
     * @param objectMapper    shared Jackson mapper
     * @param binanceRestUrl  Binance Spot REST base URL
     * @param krakenRestUrl   Kraken Spot REST base URL
     * @param coinbaseRestUrl Coinbase Exchange REST base URL
     */
    @Inject
    public SpotHistoryBackfillClient(
            HttpClient httpClient,
            ObjectMapper objectMapper,
            @ConfigProperty(name = "polymarket.connector.binance.rest-url", defaultValue = "https://api.binance.com")
            String binanceRestUrl,
            @ConfigProperty(name = "polymarket.connector.kraken.rest-url", defaultValue = "https://api.kraken.com")
            String krakenRestUrl,
            @ConfigProperty(name = "polymarket.connector.coinbase.rest-url", defaultValue = "https://api.exchange.coinbase.com")
            String coinbaseRestUrl) {
        if (httpClient == null || objectMapper == null) {
            throw new IllegalArgumentException("httpClient and objectMapper cannot be null");
        }
        this.httpClient = httpClient;
        this.objectMapper = objectMapper;
        this.binanceRestUrl = trimTrailingSlash(binanceRestUrl);
        this.krakenRestUrl = trimTrailingSlash(krakenRestUrl);
        this.coinbaseRestUrl = trimTrailingSlash(coinbaseRestUrl);
    }

    /**
     * Fetches and chronologically merges recent spot trades across Binance, Kraken ({@code <ASSET>USD} +
     * {@code USDTUSD}), and Coinbase covering {@code [startMs, endMs]}.
     *
     * @param tradingSymbol configured trading asset symbol (e.g. {@code "BTCUSDT"}, {@code "ETHUSDT"}, {@code "SOLUSDT"})
     * @param startMs       inclusive window start in epoch milliseconds UTC
     * @param endMs         inclusive window end in epoch milliseconds UTC
     * @return chronologically sorted list of {@link HistoricalSpotTrade}
     */
    public List<HistoricalSpotTrade> fetchRecentTrades(String tradingSymbol, long startMs, long endMs) {
        if (tradingSymbol == null || tradingSymbol.isBlank() || endMs <= startMs) {
            return List.of();
        }
        String asset = PolymarketMarketInfo.normalizeAssetSlugPrefix(tradingSymbol).toUpperCase(Locale.ROOT);
        String binanceSym = asset + "USDT";
        String krakenAssetPair = ("BTC".equals(asset) ? "XBT" : asset) + "USD";
        String coinbaseProduct = asset + "-USD";

        CompletableFuture<List<HistoricalSpotTrade>> bnFuture = CompletableFuture.supplyAsync(
                () -> fetchBinanceAggTrades(binanceSym, startMs, endMs));
        CompletableFuture<List<HistoricalSpotTrade>> krAssetFuture = CompletableFuture.supplyAsync(
                () -> fetchKrakenTrades(krakenAssetPair, VENUE_KRAKEN_USD, startMs, endMs));
        CompletableFuture<List<HistoricalSpotTrade>> krUsdtFuture = CompletableFuture.supplyAsync(
                () -> fetchKrakenTrades("USDTUSD", VENUE_KRAKEN_USDT_USD, startMs, endMs));
        CompletableFuture<List<HistoricalSpotTrade>> cbFuture = CompletableFuture.supplyAsync(
                () -> fetchCoinbaseTrades(coinbaseProduct, startMs, endMs));

        long deadlineNs = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(TOTAL_BACKFILL_TIMEOUT_MS);
        List<HistoricalSpotTrade> merged = new ArrayList<>(4_096);
        collectSafely(bnFuture, deadlineNs, "Binance", merged);
        collectSafely(krAssetFuture, deadlineNs, "Kraken-" + krakenAssetPair, merged);
        collectSafely(krUsdtFuture, deadlineNs, "Kraken-USDTUSD", merged);
        collectSafely(cbFuture, deadlineNs, "Coinbase", merged);

        merged.sort(Comparator.comparingLong(HistoricalSpotTrade::timestampMs)
                .thenComparingInt(HistoricalSpotTrade::venueCode));
        return List.copyOf(merged);
    }

    private static void collectSafely(
            CompletableFuture<List<HistoricalSpotTrade>> future,
            long deadlineNs,
            String label,
            List<HistoricalSpotTrade> out) {
        try {
            long remainingMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(deadlineNs - System.nanoTime()));
            List<HistoricalSpotTrade> res = future.get(remainingMs, TimeUnit.MILLISECONDS);
            if (res != null && !res.isEmpty()) {
                out.addAll(res);
            }
        } catch (Exception e) {
            Log.warnf("Spot warm-up backfill for %s skipped/timed out: %s", label, e.getMessage());
            future.cancel(true);
        }
    }

    private List<HistoricalSpotTrade> fetchBinanceAggTrades(String binanceSymbol, long startMs, long endMs) {
        List<HistoricalSpotTrade> trades = new ArrayList<>(1_024);
        Set<Long> seenAggIds = new HashSet<>(2_048);
        String firstUrl = binanceRestUrl + "/api/v3/aggTrades?symbol=" + binanceSymbol
                + "&startTime=" + startMs + "&endTime=" + endMs + "&limit=1000";
        JsonNode firstArr = getJson(firstUrl);
        if (firstArr == null || !firstArr.isArray() || firstArr.isEmpty()) {
            return trades;
        }
        appendBinanceTrades(firstArr, startMs, endMs, seenAggIds, trades);
        if (firstArr.size() < 1000) {
            return trades;
        }
        // High-volume window (>1,000 aggTrades): walk backward in 60s chunks from endMs so the most recent
        // minutes right before live WS starts are always covered within MAX_PAGES_PER_VENUE requests.
        long winEnd = endMs;
        for (int page = 1; page < MAX_PAGES_PER_VENUE && winEnd > startMs; page++) {
            long winStart = Math.max(startMs, winEnd - 60_000L);
            String url = binanceRestUrl + "/api/v3/aggTrades?symbol=" + binanceSymbol
                    + "&startTime=" + winStart + "&endTime=" + winEnd + "&limit=1000";
            JsonNode arr = getJson(url);
            if (arr != null && arr.isArray() && !arr.isEmpty()) {
                appendBinanceTrades(arr, startMs, endMs, seenAggIds, trades);
            }
            winEnd = winStart - 1L;
        }
        return trades;
    }

    private static void appendBinanceTrades(
            JsonNode arr,
            long startMs,
            long endMs,
            Set<Long> seenAggIds,
            List<HistoricalSpotTrade> out) {
        for (JsonNode item : arr) {
            long ts = item.path("T").asLong(0L);
            long aggId = item.path("a").asLong(-1L);
            if (aggId >= 0L && !seenAggIds.add(aggId)) {
                continue;
            }
            double price = parsePositiveDouble(item.path("p"));
            double qty = parsePositiveDouble(item.path("q"));
            boolean isTakerBuy = !item.path("m").asBoolean(false);
            if (ts >= startMs && ts <= endMs && price > 0.0 && qty > 0.0) {
                out.add(new HistoricalSpotTrade(ts, VENUE_BINANCE_USDT, price, qty, isTakerBuy));
            }
        }
    }

    private List<HistoricalSpotTrade> fetchKrakenTrades(String pair, int venueCode, long startMs, long endMs) {
        List<HistoricalSpotTrade> trades = new ArrayList<>(512);
        long sinceNs = startMs * 1_000_000L;
        for (int page = 0; page < MAX_PAGES_PER_VENUE; page++) {
            String url = krakenRestUrl + "/0/public/Trades?pair=" + pair + "&since=" + sinceNs;
            JsonNode root = getJson(url);
            if (root == null || !root.isObject()) {
                break;
            }
            JsonNode result = root.path("result");
            if (!result.isObject()) {
                break;
            }
            JsonNode tradesArr = null;
            for (Map.Entry<String, JsonNode> entry : result.properties()) {
                if (!"last".equals(entry.getKey()) && entry.getValue().isArray()) {
                    tradesArr = entry.getValue();
                    break;
                }
            }
            if (tradesArr == null || tradesArr.isEmpty()) {
                break;
            }
            long maxTsInPage = 0L;
            for (JsonNode row : tradesArr) {
                if (!row.isArray() || row.size() < 4) {
                    continue;
                }
                double price = parsePositiveDouble(row.get(0));
                double qty = parsePositiveDouble(row.get(1));
                long tsMs = Math.round(row.get(2).asDouble(0.0) * 1_000.0);
                boolean isTakerBuy = !"s".equalsIgnoreCase(row.get(3).asText(""));
                if (tsMs > maxTsInPage) {
                    maxTsInPage = tsMs;
                }
                if (tsMs >= startMs && tsMs <= endMs && price > 0.0 && qty > 0.0) {
                    trades.add(new HistoricalSpotTrade(tsMs, venueCode, price, qty, isTakerBuy));
                }
            }
            long nextSinceNs = parsePositiveLong(result.path("last"));
            if (tradesArr.size() < 1000 || maxTsInPage >= endMs || nextSinceNs <= sinceNs) {
                break;
            }
            sinceNs = nextSinceNs;
        }
        return trades;
    }

    private List<HistoricalSpotTrade> fetchCoinbaseTrades(String productId, long startMs, long endMs) {
        List<HistoricalSpotTrade> trades = new ArrayList<>(512);
        String afterCursor = null;
        for (int page = 0; page < MAX_PAGES_PER_VENUE; page++) {
            String url = coinbaseRestUrl + "/products/" + productId + "/trades?limit=1000"
                    + (afterCursor != null ? ("&after=" + afterCursor) : "");
            HttpResponse<String> resp = sendGet(url);
            if (resp == null || resp.statusCode() != 200 || resp.body() == null || resp.body().isBlank()) {
                break;
            }
            JsonNode arr;
            try {
                arr = objectMapper.readTree(resp.body());
            } catch (Exception e) {
                break;
            }
            if (arr == null || !arr.isArray() || arr.isEmpty()) {
                break;
            }
            long minTsInPage = Long.MAX_VALUE;
            for (JsonNode item : arr) {
                long tsMs = parseIsoTimestampMs(item.path("time").asText(""));
                double price = parsePositiveDouble(item.path("price"));
                double qty = parsePositiveDouble(item.path("size"));
                // Coinbase Exchange trades: "sell" means maker was sell -> taker was buyer (matching SpotTwapProcessor)
                boolean isTakerBuy = "sell".equalsIgnoreCase(item.path("side").asText(""));
                if (tsMs > 0L && tsMs < minTsInPage) {
                    minTsInPage = tsMs;
                }
                if (tsMs >= startMs && tsMs <= endMs && price > 0.0 && qty > 0.0) {
                    trades.add(new HistoricalSpotTrade(tsMs, VENUE_COINBASE_USD, price, qty, isTakerBuy));
                }
            }
            String nextAfter = resp.headers().firstValue("cb-after").orElse(null);
            if (minTsInPage <= startMs || nextAfter == null || nextAfter.isBlank() || nextAfter.equals(afterCursor)) {
                break;
            }
            afterCursor = nextAfter;
        }
        return trades;
    }

    private JsonNode getJson(String url) {
        HttpResponse<String> resp = sendGet(url);
        if (resp == null || resp.statusCode() != 200 || resp.body() == null || resp.body().isBlank()) {
            return null;
        }
        try {
            return objectMapper.readTree(resp.body());
        } catch (Exception e) {
            return null;
        }
    }

    private HttpResponse<String> sendGet(String url) {
        try {
            HttpRequest req = HttpRequest.newBuilder()
                    .uri(URI.create(url))
                    .timeout(REQUEST_TIMEOUT)
                    .header("User-Agent", "polymarket-bot")
                    .header("Accept", "application/json")
                    .GET()
                    .build();
            return httpClient.send(req, HttpResponse.BodyHandlers.ofString());
        } catch (Exception e) {
            Log.debugf("Spot backfill GET %s failed: %s", url, e.getMessage());
            return null;
        }
    }

    private static double parsePositiveDouble(JsonNode node) {
        if (node == null || node.isMissingNode() || node.isNull()) {
            return 0.0;
        }
        double v;
        if (node.isNumber()) {
            v = node.asDouble();
        } else {
            try {
                v = Double.parseDouble(node.asText("").trim());
            } catch (NumberFormatException e) {
                return 0.0;
            }
        }
        return (Double.isFinite(v) && v > 0.0) ? v : 0.0;
    }

    private static long parsePositiveLong(JsonNode node) {
        if (node == null || node.isMissingNode() || node.isNull()) {
            return 0L;
        }
        if (node.isNumber()) {
            return node.asLong(0L);
        }
        try {
            return Long.parseLong(node.asText("").trim());
        } catch (NumberFormatException e) {
            return 0L;
        }
    }

    private static long parseIsoTimestampMs(String iso) {
        if (iso == null || iso.isBlank()) {
            return 0L;
        }
        try {
            return Instant.parse(iso.trim()).toEpochMilli();
        } catch (Exception e) {
            return 0L;
        }
    }

    private static String trimTrailingSlash(String url) {
        if (url == null || url.isBlank()) {
            return "";
        }
        return url.endsWith("/") ? url.substring(0, url.length() - 1) : url;
    }
}
