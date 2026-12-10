package cz.polymarket.bot.connector.polymarket;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.quarkus.logging.Log;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * REST client for Polymarket Gamma API ({@code https://gamma-api.polymarket.com}) supporting
 * market discovery by slug and resolution status polling with minimal JSON parsing.
 */
@ApplicationScoped
public class PolymarketGammaClient {

    private final String baseUrl;
    private final HttpClient httpClient;
    private final ObjectMapper objectMapper;

    /**
     * Constructs the Polymarket Gamma API client.
     *
     * @param baseUrl      Gamma API base URL
     * @param httpClient   shared HTTP client
     * @param objectMapper Jackson object mapper
     */
    @Inject
    public PolymarketGammaClient(
            @ConfigProperty(name = "polymarket.connector.gamma.base-url", defaultValue = "https://gamma-api.polymarket.com")
            String baseUrl,
            HttpClient httpClient,
            ObjectMapper objectMapper) {
        this.baseUrl = baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
        this.httpClient = httpClient;
        this.objectMapper = objectMapper;
    }

    /**
     * Queries the Gamma API ({@code GET /markets/slug/{slug}}) for a specific market by its slug,
     * extracting the condition ID, token IDs, closed status, and {@code priceToBeat} (when published
     * in {@code events[0].eventMetadata.priceToBeat}) needed for stream, target-price reconciliation,
     * and order management while preserving the raw JSON response.
     *
     * @param slug            market slug (e.g. btc-updown-15m-1789041600)
     * @param durationSeconds market interval duration in seconds (e.g. 900 for 15m)
     * @return parsed {@link PolymarketMarketInfo} if the market exists on Polymarket
     */
    public Optional<PolymarketMarketInfo> fetchMarketBySlug(String slug, long durationSeconds) {
        if (slug == null || slug.isBlank()) {
            return Optional.empty();
        }
        String encodedSlug = URLEncoder.encode(slug.trim(), StandardCharsets.UTF_8);
        String url = baseUrl + "/markets/slug/" + encodedSlug;

        try {
            if (Log.isTraceEnabled()) {
                Log.tracef("Gamma GET %s", url);
            }
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(url))
                    .timeout(Duration.ofSeconds(10))
                    .header("User-Agent", "polymarket-bot")
                    .header("Accept", "application/json")
                    .GET()
                    .build();

            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (Log.isTraceEnabled()) {
                Log.tracef("Gamma GET %s response (HTTP %d): %s", url, response.statusCode(), response.body());
            }
            if (response.statusCode() >= 500) {
                Log.errorf("Gamma API GET %s failed with HTTP %d", url, response.statusCode());
                return Optional.empty();
            }
            if (response.statusCode() != 200 || response.body() == null || response.body().isBlank()) {
                if (Log.isDebugEnabled()) {
                    Log.debugf("Gamma market %s not found or empty response (HTTP %d)", slug, response.statusCode());
                }
                return Optional.empty();
            }

            JsonNode root = objectMapper.readTree(response.body());
            if (root != null && root.isObject()) {
                return parseMarketNode(root, durationSeconds);
            }
        } catch (Exception e) {
            Log.errorf("Failed to fetch Gamma market for slug %s: %s", slug, e.getMessage());
        }
        return Optional.empty();
    }

    /**
     * Queries the Gamma API ({@code GET /markets?slug=...&closed=true&limit=...}) for a batch of market slugs,
     * returning parsed {@link PolymarketMarketInfo} records for all closed markets returned by Gamma.
     *
     * @param slugs           batch of market slugs to query
     * @param durationSeconds market interval duration in seconds
     * @return list of closed {@link PolymarketMarketInfo} records
     */
    public List<PolymarketMarketInfo> fetchClosedMarketsBySlugs(List<String> slugs, long durationSeconds) {
        if (slugs == null || slugs.isEmpty()) {
            return List.of();
        }
        StringBuilder query = new StringBuilder(slugs.size() * 36 + 32);
        query.append("/markets?");
        int added = 0;
        for (String slug : slugs) {
            if (slug == null || slug.isBlank()) {
                continue;
            }
            if (added > 0) {
                query.append('&');
            }
            query.append("slug=").append(URLEncoder.encode(slug.trim(), StandardCharsets.UTF_8));
            added++;
        }
        if (added == 0) {
            return List.of();
        }
        query.append("&closed=true&limit=").append(Math.max(100, added));
        String url = baseUrl + query;
        try {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(url))
                    .timeout(Duration.ofSeconds(15))
                    .header("User-Agent", "polymarket-bot")
                    .header("Accept", "application/json")
                    .GET()
                    .build();
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() != 200 || response.body() == null || response.body().isBlank()) {
                return List.of();
            }
            JsonNode root = objectMapper.readTree(response.body());
            JsonNode arr = root != null && root.isArray() ? root : (root != null ? root.path("markets") : null);
            if (arr == null || !arr.isArray()) {
                return List.of();
            }
            List<PolymarketMarketInfo> out = new ArrayList<>(arr.size());
            for (JsonNode item : arr) {
                parseMarketNode(item, durationSeconds).ifPresent(out::add);
            }
            return List.copyOf(out);
        } catch (Exception e) {
            Log.warnf("Failed to fetch closed Gamma markets batch (%d slugs): %s", added, e.getMessage());
            return List.of();
        }
    }

    /**
     * Resolves the settled winning binary outcome index ({@code 0} = Up/YES, {@code 1} = Down/NO) from a closed
     * Gamma market JSON payload, checking {@code outcomePrices} ({@code ["1","0"]} or {@code ["0","1"]}) first and
     * falling back to {@code eventMetadata.finalPrice >= priceToBeat}.
     *
     * @param info Gamma market metadata
     * @return {@link Optional} containing {@code 0} (Up/YES) or {@code 1} (Down/NO) when definitively resolved
     */
    public Optional<Integer> resolveWinningOutcomeIndex(PolymarketMarketInfo info) {
        if (info == null || !info.closed() || info.rawJson() == null || info.rawJson().isBlank()) {
            return Optional.empty();
        }
        try {
            JsonNode root = objectMapper.readTree(info.rawJson());
            List<String> prices = parseStringListField(root.get("outcomePrices"));
            if (prices.size() >= 2) {
                try {
                    double p0 = Double.parseDouble(prices.get(0).trim());
                    double p1 = Double.parseDouble(prices.get(1).trim());
                    if (p0 >= 0.99 && p1 <= 0.01) {
                        return Optional.of(0);
                    }
                    if (p1 >= 0.99 && p0 <= 0.01) {
                        return Optional.of(1);
                    }
                } catch (NumberFormatException numEx) {
                    Log.debugf("Non-numeric outcomePrices on Gamma market %s (%s); falling back to finalPrice",
                            info.slug(), numEx.getMessage());
                }
            }
            double pOpen = info.priceToBeat();
            double pClose = extractFinalPrice(root);
            if (pOpen > 0.0 && pClose > 0.0) {
                return Optional.of(pClose >= pOpen ? 0 : 1);
            }
        } catch (Exception e) {
            Log.debugf("Failed to resolve winning outcome index for Gamma market %s: %s", info.slug(), e.getMessage());
        }
        return Optional.empty();
    }

    private static double extractFinalPrice(JsonNode item) {
        JsonNode eventsNode = item.path("events");
        if (eventsNode.isArray() && !eventsNode.isEmpty()) {
            double fromEvent = parsePositivePrice(eventsNode.get(0).path("eventMetadata").path("finalPrice"));
            if (fromEvent > 0.0) {
                return fromEvent;
            }
        }
        double fromItemMeta = parsePositivePrice(item.path("eventMetadata").path("finalPrice"));
        if (fromItemMeta > 0.0) {
            return fromItemMeta;
        }
        return parsePositivePrice(item.path("finalPrice"));
    }

    private Optional<PolymarketMarketInfo> parseMarketNode(JsonNode item, long durationSeconds) {
        if (item == null || !item.isObject()) {
            return Optional.empty();
        }
        try {
            String slug = item.path("slug").asText("");
            String conditionId = item.path("conditionId").asText("");
            long startSec = extractStartSecFromSlug(slug);
            long endSec = startSec > 0 ? startSec + durationSeconds : 0L;
            List<String> clobTokens = parseStringListField(item.get("clobTokenIds"));
            if (clobTokens.isEmpty()) {
                clobTokens = parseStringListField(item.get("positionIds"));
            }
            if (clobTokens.isEmpty()) {
                return Optional.empty();
            }
            boolean closed = item.path("closed").asBoolean(false);
            double priceToBeat = extractPriceToBeat(item);
            return Optional.of(new PolymarketMarketInfo(
                    slug,
                    conditionId,
                    startSec,
                    endSec,
                    List.copyOf(clobTokens),
                    closed,
                    priceToBeat,
                    objectMapper.writeValueAsString(item)
            ));
        } catch (Exception e) {
            Log.warnf("Failed to parse Gamma market node: %s", e.getMessage());
            return Optional.empty();
        }
    }

    private static double extractPriceToBeat(JsonNode item) {
        JsonNode eventsNode = item.path("events");
        if (eventsNode.isArray() && !eventsNode.isEmpty()) {
            double fromEvent = parsePositivePrice(eventsNode.get(0).path("eventMetadata").path("priceToBeat"));
            if (fromEvent > 0.0) {
                return fromEvent;
            }
        }
        double fromItemMeta = parsePositivePrice(item.path("eventMetadata").path("priceToBeat"));
        if (fromItemMeta > 0.0) {
            return fromItemMeta;
        }
        return parsePositivePrice(item.path("priceToBeat"));
    }

    private static double parsePositivePrice(JsonNode node) {
        if (node == null || node.isMissingNode() || node.isNull()) {
            return 0.0;
        }
        double value = Double.NaN;
        if (node.isNumber()) {
            value = node.asDouble();
        } else if (node.isTextual()) {
            String raw = node.asText("").trim();
            if (!raw.isEmpty()) {
                try {
                    value = Double.parseDouble(raw);
                } catch (NumberFormatException ignored) {
                    return 0.0;
                }
            }
        }
        return (Double.isFinite(value) && value > 0.0) ? value : 0.0;
    }

    private long extractStartSecFromSlug(String slug) {
        if (slug == null || slug.isBlank()) {
            return 0L;
        }
        int lastDash = slug.lastIndexOf('-');
        if (lastDash >= 0 && lastDash + 1 < slug.length()) {
            try {
                return Long.parseLong(slug.substring(lastDash + 1));
            } catch (NumberFormatException ignored) {
            }
        }
        return 0L;
    }

    private List<String> parseStringListField(JsonNode fieldNode) {
        List<String> values = new ArrayList<>();
        if (fieldNode == null || fieldNode.isNull()) {
            return values;
        }
        try {
            JsonNode arrayNode = fieldNode;
            if (fieldNode.isTextual()) {
                arrayNode = objectMapper.readTree(fieldNode.asText());
            }
            if (arrayNode != null && arrayNode.isArray()) {
                for (JsonNode elem : arrayNode) {
                    String val = elem.asText();
                    if (val != null && !val.isBlank()) {
                        values.add(val);
                    }
                }
            }
        } catch (Exception ignored) {
        }
        return values;
    }
}
