package cz.polymarket.bot.connector.polymarket.clob;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import cz.polymarket.bot.connector.polymarket.auth.PolymarketCredentials;
import cz.polymarket.bot.connector.polymarket.auth.PolymarketSecretsResolver;
import io.quarkus.logging.Log;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/**
 * Low-latency REST client for Polymarket CLOB ({@code https://clob.polymarket.com}) implementing
 * Level 2 HMAC-SHA256 authentication, EIP-712 / EIP-1271 signed order submission ({@code POST /order}),
 * order cancellation ({@code DELETE /order}), conditional token balance lookup ({@code GET /balance-allowance}),
 * and connection-pool keepalive heartbeats ({@code GET /time}).
 */
@ApplicationScoped
public class PolymarketClobRestClient {

    private static final byte[] METHOD_POST_BYTES = "POST".getBytes(StandardCharsets.UTF_8);
    private static final byte[] METHOD_DELETE_BYTES = "DELETE".getBytes(StandardCharsets.UTF_8);
    private static final byte[] METHOD_GET_BYTES = "GET".getBytes(StandardCharsets.UTF_8);
    private static final byte[] PATH_ORDER_BYTES = "/order".getBytes(StandardCharsets.UTF_8);
    private static final byte[] PATH_ORDERS_BYTES = "/orders".getBytes(StandardCharsets.UTF_8);
    private static final byte[] PATH_CANCEL_ALL_BYTES = "/cancel-all".getBytes(StandardCharsets.UTF_8);
    private static final byte[] PATH_DATA_ORDERS_BYTES = "/data/orders".getBytes(StandardCharsets.UTF_8);
    private static final byte[] PATH_BALANCE_ALLOWANCE_BYTES = "/balance-allowance".getBytes(StandardCharsets.UTF_8);
    private static final byte[] PATH_BALANCE_ALLOWANCE_UPDATE_BYTES = "/balance-allowance/update".getBytes(StandardCharsets.UTF_8);
    private static final byte[] PATH_HEARTBEATS_BYTES = "/v1/heartbeats".getBytes(StandardCharsets.UTF_8);
    private static final byte[] EMPTY_BODY_BYTES = new byte[0];
    private static final int MAX_BATCH_CANCEL_IDS = 1_000;
    /** Maximum number of signed orders accepted per {@code POST /orders} batch call. */
    public static final int MAX_BATCH_POST_ORDERS = 15;

    private static final ThreadLocal<Mac> HMAC_SHA256_THREAD_LOCAL = ThreadLocal.withInitial(() -> {
        try {
            return Mac.getInstance("HmacSHA256");
        } catch (Exception e) {
            throw new IllegalStateException("HmacSHA256 unavailable", e);
        }
    });

    private final String baseUrl;
    private final URI orderUri;
    private final URI ordersUri;
    private final URI cancelAllUri;
    private final URI dataOrdersUri;
    private final URI heartbeatsUri;
    private final URI timeUri;
    private final HttpClient httpClient;
    private final ObjectMapper objectMapper;
    private final PolymarketSecretsResolver secretsResolver;
    private volatile PolymarketCredentials cachedCredentials;
    private volatile SecretKeySpec cachedHmacKeySpec;

    /**
     * Constructs the Polymarket CLOB REST client.
     *
     * @param baseUrl         Polymarket CLOB REST base URL (default {@code https://clob.polymarket.com})
     * @param httpClient      shared HTTP client
     * @param objectMapper    Jackson object mapper
     * @param secretsResolver Polymarket credentials resolver
     */
    @Inject
    public PolymarketClobRestClient(
            @ConfigProperty(name = "polymarket.connector.clob.rest-url", defaultValue = "https://clob.polymarket.com")
            String baseUrl,
            HttpClient httpClient,
            ObjectMapper objectMapper,
            PolymarketSecretsResolver secretsResolver) {
        this.baseUrl = baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
        this.orderUri = URI.create(this.baseUrl + "/order");
        this.ordersUri = URI.create(this.baseUrl + "/orders");
        this.cancelAllUri = URI.create(this.baseUrl + "/cancel-all");
        this.dataOrdersUri = URI.create(this.baseUrl + "/data/orders");
        this.heartbeatsUri = URI.create(this.baseUrl + "/v1/heartbeats");
        this.timeUri = URI.create(this.baseUrl + "/time");
        this.httpClient = httpClient;
        this.objectMapper = objectMapper;
        this.secretsResolver = secretsResolver;
    }

    /**
     * Submits a signed {@link ClobOrderEnvelope} asynchronously over HTTP/2 to {@code POST /order}.
     *
     * @param envelope signed order envelope
     * @return future completing with parsed {@link ClobOrderResponse}
     */
    public CompletableFuture<ClobOrderResponse> submitOrderAsync(ClobOrderEnvelope envelope) {
        return submitOrderAsyncInternal(envelope, false);
    }

    /**
     * Submits a synthetic latency-probe {@link ClobOrderEnvelope} asynchronously to {@code POST /order}
     * without emitting {@code ERROR}-level alerts across any non-2xx HTTP responses ({@code DEBUG} for 4xx,
     * {@code WARN} for {@code 429}/5xx) or serialization, transport, and JSON parse errors ({@code WARN}).
     *
     * @param envelope signed probe order envelope
     * @return future completing with parsed {@link ClobOrderResponse}
     */
    public CompletableFuture<ClobOrderResponse> submitProbeOrderAsync(ClobOrderEnvelope envelope) {
        return submitOrderAsyncInternal(envelope, true);
    }

    private CompletableFuture<ClobOrderResponse> submitOrderAsyncInternal(ClobOrderEnvelope envelope, boolean probeOrder) {
        try {
            byte[] bodyBytes = objectMapper.writeValueAsBytes(envelope);
            return submitRawOrderJsonAsync(bodyBytes, probeOrder);
        } catch (Exception e) {
            if (probeOrder) {
                Log.warnf("Failed to serialize CLOB probe order: %s", e.getMessage());
            } else {
                Log.errorf("Failed to serialize CLOB order: %s", e.getMessage());
            }
            return CompletableFuture.completedFuture(
                    new ClobOrderResponse(e.getMessage(), "", "0", "0", "error", List.of(), false));
        }
    }

    /**
     * Submits a signed {@link ClobOrderEnvelope} to {@code POST /order} with Level 2 HMAC-SHA256 headers.
     *
     * @param envelope signed order envelope
     * @return parsed {@link ClobOrderResponse}
     */
    public ClobOrderResponse submitOrder(ClobOrderEnvelope envelope) {
        try {
            return submitOrderAsync(envelope).join();
        } catch (Exception e) {
            Throwable cause = e instanceof CompletionException && e.getCause() != null ? e.getCause() : e;
            return new ClobOrderResponse(cause.getMessage(), "", "0", "0", "error", List.of(), false);
        }
    }

    /**
     * Submits pre-serialized signed order JSON bytes asynchronously via {@code HttpClient.sendAsync}
     * to {@code POST /order} with Level 2 HMAC-SHA256 headers.
     *
     * @param jsonBodyBytes UTF-8 JSON bytes of a signed {@link ClobOrderEnvelope}
     * @return future completing with parsed {@link ClobOrderResponse}
     */
    public CompletableFuture<ClobOrderResponse> submitRawOrderJsonAsync(byte[] jsonBodyBytes) {
        return submitRawOrderJsonAsync(jsonBodyBytes, false);
    }

    private CompletableFuture<ClobOrderResponse> submitRawOrderJsonAsync(byte[] jsonBodyBytes, boolean probeOrder) {
        PolymarketCredentials creds = requireL2Credentials();
        if (Log.isTraceEnabled()) {
            Log.tracef("CLOB POST /order request payload: %s", new String(jsonBodyBytes, StandardCharsets.UTF_8));
        }
        HttpRequest request = signedRequestBuilder(orderUri, creds, METHOD_POST_BYTES, PATH_ORDER_BYTES, jsonBodyBytes)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(jsonBodyBytes))
                .build();

        return httpClient.sendAsync(request, HttpResponse.BodyHandlers.ofString())
                .handle((response, ex) -> {
                    if (ex != null) {
                        Throwable root = unwrap(ex);
                        if (probeOrder) {
                            Log.warnf("CLOB probe POST /order transport error: %s", root.getMessage());
                        } else {
                            Log.errorf("CLOB POST /order transport error: %s", root.getMessage());
                        }
                        throw new IllegalStateException("CLOB POST /order transport error: " + root.getMessage(), root);
                    }
                    if (Log.isTraceEnabled()) {
                        Log.tracef("CLOB POST /order response (HTTP %d): %s", response.statusCode(), response.body());
                    }
                    if (response.statusCode() < 200 || response.statusCode() >= 300) {
                        String respBody = response.body() != null ? response.body() : "";
                        if (probeOrder) {
                            if (response.statusCode() >= 500 || response.statusCode() == 429) {
                                Log.warnf("CLOB probe POST /order returned HTTP %d: %s", response.statusCode(), respBody);
                            } else if (Log.isDebugEnabled()) {
                                Log.debugf("CLOB probe POST /order returned HTTP %d: %s", response.statusCode(), respBody);
                            }
                        } else if (response.statusCode() == 400 && isExpectedMicrostructureHttp400(respBody)) {
                            if (Log.isDebugEnabled()) {
                                Log.debugf("CLOB POST /order expected microstructure rejection (HTTP 400): %s", respBody);
                            }
                        } else {
                            Log.warnf("CLOB POST /order returned HTTP %d: %s", response.statusCode(), respBody);
                        }
                        return new ClobOrderResponse(
                                "HTTP " + response.statusCode() + ": " + respBody,
                                "",
                                "0",
                                "0",
                                "rejected",
                                List.of(),
                                false
                        );
                    }
                    try {
                        return objectMapper.readValue(response.body(), ClobOrderResponse.class);
                    } catch (Exception parseEx) {
                        if (probeOrder) {
                            Log.warnf("CLOB probe POST /order parse error: %s", parseEx.getMessage());
                        } else {
                            Log.errorf("CLOB POST /order transport error: %s", parseEx.getMessage());
                        }
                        throw new IllegalStateException("CLOB POST /order transport error: " + parseEx.getMessage(), parseEx);
                    }
                });
    }

    private static boolean isExpectedMicrostructureHttp400(String respBody) {
        if (respBody == null || respBody.isEmpty()) {
            return false;
        }
        if (respBody.contains("no orders found to match with FAK order")
                || respBody.contains("post-only")
                || respBody.contains("post only")) {
            return true;
        }
        String norm = respBody.toLowerCase(Locale.ROOT);
        return norm.contains("already canceled") || norm.contains("already cancelled");
    }

    /**
     * Submits pre-serialized signed order JSON bytes to {@code POST /order} with Level 2 HMAC-SHA256 headers.
     *
     * @param jsonBodyBytes UTF-8 JSON bytes of a signed {@link ClobOrderEnvelope}
     * @return parsed {@link ClobOrderResponse}
     */
    public ClobOrderResponse submitRawOrderJson(byte[] jsonBodyBytes) {
        return awaitSync(submitRawOrderJsonAsync(jsonBodyBytes));
    }

    /**
     * Submits up to {@link #MAX_BATCH_POST_ORDERS} ({@code 15}) signed {@link ClobOrderEnvelope}s atomically
     * over HTTP/2 to {@code POST /orders} with Level 2 HMAC-SHA256 authentication.
     *
     * @param envelopes non-empty list of 1..15 signed order envelopes
     * @return future completing with parsed list of {@link ClobOrderResponse}s aligned by index
     */
    public CompletableFuture<List<ClobOrderResponse>> submitOrdersAsync(List<ClobOrderEnvelope> envelopes) {
        if (envelopes == null || envelopes.isEmpty()) {
            throw new IllegalArgumentException("envelopes must be non-empty");
        }
        if (envelopes.size() > MAX_BATCH_POST_ORDERS) {
            throw new IllegalArgumentException(
                    "POST /orders batch size cannot exceed " + MAX_BATCH_POST_ORDERS + ", got " + envelopes.size());
        }
        PolymarketCredentials creds = requireL2Credentials();
        byte[] bodyBytes;
        try {
            bodyBytes = objectMapper.writeValueAsBytes(envelopes);
        } catch (Exception e) {
            return CompletableFuture.failedFuture(new IllegalStateException("Failed to serialize batch orders", e));
        }

        HttpRequest request = signedRequestBuilder(ordersUri, creds, METHOD_POST_BYTES, PATH_ORDERS_BYTES, bodyBytes)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(bodyBytes))
                .build();

        return httpClient.sendAsync(request, HttpResponse.BodyHandlers.ofString())
                .handle((response, ex) -> {
                    if (ex != null) {
                        Throwable root = unwrap(ex);
                        Log.errorf("CLOB POST /orders transport error: %s", root.getMessage());
                        throw new IllegalStateException("CLOB POST /orders transport error: " + root.getMessage(), root);
                    }
                    int code = response.statusCode();
                    String respBody = response.body() != null ? response.body() : "";
                    if (code < 200 || code >= 300) {
                        if (code == 400 && isExpectedMicrostructureHttp400(respBody)) {
                            if (Log.isDebugEnabled()) {
                                Log.debugf("CLOB POST /orders expected microstructure rejection (HTTP 400): %s", respBody);
                            }
                        } else {
                            Log.warnf("CLOB POST /orders returned HTTP %d: %s", code, respBody);
                        }
                        List<ClobOrderResponse> rejected = new ArrayList<>(envelopes.size());
                        for (int i = 0; i < envelopes.size(); i++) {
                            rejected.add(new ClobOrderResponse(
                                    "HTTP " + code + ": " + respBody, "", "0", "0", "rejected", List.of(), false));
                        }
                        return Collections.unmodifiableList(rejected);
                    }
                    try {
                        ClobOrderResponse[] parsed = objectMapper.readValue(respBody, ClobOrderResponse[].class);
                        return List.of(parsed);
                    } catch (Exception parseEx) {
                        throw new IllegalStateException("CLOB POST /orders parse error: " + parseEx.getMessage(), parseEx);
                    }
                });
    }

    /**
     * Cancels an open order asynchronously on the Polymarket CLOB via {@code DELETE /order}.
     *
     * @param orderId CLOB order ID ({@code 0x...})
     * @return future completing with parsed {@link ClobCancelResponse}
     */
    public CompletableFuture<ClobCancelResponse> cancelOrderAsync(String orderId) {
        if (orderId == null || orderId.isBlank()) {
            throw new IllegalArgumentException("orderId must not be blank");
        }
        PolymarketCredentials creds = requireL2Credentials();
        byte[] bodyBytes = ("{\"orderID\":\"" + orderId.trim() + "\"}").getBytes(StandardCharsets.UTF_8);
        if (Log.isTraceEnabled()) {
            Log.tracef("CLOB DELETE /order for orderId=%s", orderId);
        }
        HttpRequest request = signedRequestBuilder(orderUri, creds, METHOD_DELETE_BYTES, PATH_ORDER_BYTES, bodyBytes)
                .header("Content-Type", "application/json")
                .method("DELETE", HttpRequest.BodyPublishers.ofByteArray(bodyBytes))
                .build();

        return httpClient.sendAsync(request, HttpResponse.BodyHandlers.ofString())
                .handle((response, ex) -> parseCancelResponse("/order", "Failed to cancel CLOB order " + orderId, response, ex));
    }

    /**
     * Cancels an open order on the Polymarket CLOB via {@code DELETE /order}.
     *
     * @param orderId CLOB order ID ({@code 0x...})
     * @return parsed {@link ClobCancelResponse}
     */
    public ClobCancelResponse cancelOrder(String orderId) {
        return awaitSync(cancelOrderAsync(orderId));
    }

    /**
     * Batch-cancels a specific list of open CLOB orders asynchronously via {@code DELETE /orders},
     * automatically chunking requests exceeding 1,000 order IDs.
     *
     * @param orderIds list of CLOB order IDs owned by a single strategy instance
     * @return future completing with aggregated {@link ClobCancelResponse}
     */
    public CompletableFuture<ClobCancelResponse> cancelOrdersAsync(List<String> orderIds) {
        if (orderIds == null || orderIds.isEmpty()) {
            return CompletableFuture.completedFuture(new ClobCancelResponse(List.of(), Map.of()));
        }
        List<String> sanitized = new ArrayList<>(orderIds.size());
        for (String id : orderIds) {
            if (id != null && !id.isBlank()) {
                sanitized.add(id.trim());
            }
        }
        if (sanitized.isEmpty()) {
            return CompletableFuture.completedFuture(new ClobCancelResponse(List.of(), Map.of()));
        }
        if (sanitized.size() <= MAX_BATCH_CANCEL_IDS) {
            return sendCancelOrdersBatchAsync(sanitized);
        }

        List<CompletableFuture<ClobCancelResponse>> chunks = new ArrayList<>();
        for (int start = 0; start < sanitized.size(); start += MAX_BATCH_CANCEL_IDS) {
            int end = Math.min(sanitized.size(), start + MAX_BATCH_CANCEL_IDS);
            chunks.add(sendCancelOrdersBatchAsync(sanitized.subList(start, end)));
        }
        return CompletableFuture.allOf(chunks.toArray(CompletableFuture[]::new))
                .thenApply(ignored -> {
                    List<String> allCanceled = new ArrayList<>(sanitized.size());
                    Map<String, String> allNotCanceled = new LinkedHashMap<>();
                    for (CompletableFuture<ClobCancelResponse> chunkFuture : chunks) {
                        ClobCancelResponse chunk = chunkFuture.join();
                        if (chunk.canceled() != null) {
                            allCanceled.addAll(chunk.canceled());
                        }
                        if (chunk.notCanceled() != null) {
                            allNotCanceled.putAll(chunk.notCanceled());
                        }
                    }
                    return new ClobCancelResponse(
                            Collections.unmodifiableList(allCanceled),
                            Collections.unmodifiableMap(allNotCanceled));
                });
    }

    /**
     * Synchronously batch-cancels a specific list of open CLOB orders via {@code DELETE /orders}.
     *
     * @param orderIds list of CLOB order IDs
     * @return aggregated {@link ClobCancelResponse}
     */
    public ClobCancelResponse cancelOrders(List<String> orderIds) {
        return awaitSync(cancelOrdersAsync(orderIds));
    }

    /**
     * Cancels all open orders for the authenticated account asynchronously via {@code DELETE /cancel-all}.
     *
     * @return future completing with parsed {@link ClobCancelResponse}
     */
    public CompletableFuture<ClobCancelResponse> cancelAllOrdersAsync() {
        PolymarketCredentials creds = requireL2Credentials();
        if (Log.isTraceEnabled()) {
            Log.trace("CLOB DELETE /cancel-all");
        }
        HttpRequest request = signedRequestBuilder(cancelAllUri, creds, METHOD_DELETE_BYTES, PATH_CANCEL_ALL_BYTES, EMPTY_BODY_BYTES)
                .header("Content-Type", "application/json")
                .method("DELETE", HttpRequest.BodyPublishers.noBody())
                .build();

        return httpClient.sendAsync(request, HttpResponse.BodyHandlers.ofString())
                .handle((response, ex) -> parseCancelResponse("/cancel-all", "Failed to cancel all CLOB orders", response, ex));
    }

    /**
     * Cancels all open orders for the authenticated account on the Polymarket CLOB via {@code DELETE /cancel-all}.
     *
     * @return parsed {@link ClobCancelResponse}
     */
    public ClobCancelResponse cancelAllOrders() {
        return awaitSync(cancelAllOrdersAsync());
    }

    /**
     * Queries all active open orders for the authenticated account via {@code GET /data/orders}
     * for startup CLOB reconciliation. Supports both bare JSON arrays and {@code {"data": [...]}} envelopes.
     *
     * @return immutable list of {@link ClobOpenOrder} entries currently resting on the exchange
     */
    public List<ClobOpenOrder> getOpenOrders() {
        PolymarketCredentials creds = requireL2Credentials();
        HttpRequest request = signedRequestBuilder(dataOrdersUri, creds, METHOD_GET_BYTES, PATH_DATA_ORDERS_BYTES, EMPTY_BODY_BYTES)
                .GET()
                .build();
        try {
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() != 200 || response.body() == null || response.body().isBlank()) {
                Log.errorf("CLOB GET /data/orders returned HTTP %d: %s", response.statusCode(), response.body());
                throw new IllegalStateException("CLOB GET /data/orders HTTP " + response.statusCode());
            }
            JsonNode root = objectMapper.readTree(response.body());
            JsonNode arrayNode = root.isArray() ? root : root.path("data");
            if (!arrayNode.isArray()) {
                return List.of();
            }
            List<ClobOpenOrder> orders = new ArrayList<>(arrayNode.size());
            for (JsonNode entry : arrayNode) {
                orders.add(objectMapper.treeToValue(entry, ClobOpenOrder.class));
            }
            return Collections.unmodifiableList(orders);
        } catch (Exception e) {
            Log.errorf("Failed to query open CLOB orders from /data/orders: %s", e.getMessage());
            throw new IllegalStateException("Failed to query open CLOB orders: " + e.getMessage(), e);
        }
    }

    /**
     * Asynchronously queries the authoritative state of a single order by ID via {@code GET /data/order/{orderId}}.
     * <p>
     * Used as the {@code 2,000 ms} authoritative grace-timeout fallback when {@code DELETE /order(s)} returns an
     * ambiguous {@code not_canceled} response and the corresponding {@code /ws/user} frame was delayed or lost.
     * Returns {@link Optional#empty()} when the CLOB server responds with HTTP 404 or {@code null}/{@code not found},
     * and fails exceptionally on transport or HTTP 5xx errors so callers can retry safely.
     *
     * @param orderId Polymarket CLOB order identifier ({@code 0x...})
     * @return future completing with {@link Optional} of {@link ClobOpenOrder}
     */
    public CompletableFuture<Optional<ClobOpenOrder>> getOrderAsync(String orderId) {
        if (orderId == null || orderId.isBlank()) {
            throw new IllegalArgumentException("orderId must not be blank");
        }
        String cleanId = orderId.trim();
        for (int i = 0; i < cleanId.length(); i++) {
            char ch = cleanId.charAt(i);
            if (ch == '/' || ch == '?' || ch == '#' || Character.isWhitespace(ch)) {
                throw new IllegalArgumentException("Invalid characters in CLOB orderId: " + cleanId);
            }
        }
        PolymarketCredentials creds = requireL2Credentials();
        String cleanPath = "/data/order/" + cleanId;
        HttpRequest request = signedRequestBuilder(
                URI.create(baseUrl + cleanPath),
                creds,
                METHOD_GET_BYTES,
                cleanPath.getBytes(StandardCharsets.UTF_8),
                EMPTY_BODY_BYTES)
                .GET()
                .build();

        return httpClient.sendAsync(request, HttpResponse.BodyHandlers.ofString())
                .handle((response, ex) -> {
                    if (ex != null) {
                        Throwable root = unwrap(ex);
                        Log.warnf("CLOB GET %s failed: %s", cleanPath, root.getMessage());
                        throw new IllegalStateException("CLOB GET " + cleanPath + " failed: " + root.getMessage(), root);
                    }
                    int status = response.statusCode();
                    String body = response.body() != null ? response.body().trim() : "";
                    if (Log.isTraceEnabled()) {
                        Log.tracef("CLOB GET %s response (HTTP %d): %s", cleanPath, status, body);
                    }
                    if (status == 404) {
                        return Optional.empty();
                    }
                    if (status == 400) {
                        String lower = body.toLowerCase(Locale.ROOT);
                        if (lower.contains("not found") || lower.contains("can't be found") || lower.contains("does not exist")) {
                            return Optional.empty();
                        }
                    }
                    if (status != 200) {
                        Log.warnf("CLOB GET %s returned HTTP %d: %s", cleanPath, status, body);
                        throw new IllegalStateException("CLOB GET " + cleanPath + " HTTP " + status + ": " + body);
                    }
                    if (body.isEmpty() || "null".equalsIgnoreCase(body)) {
                        return Optional.empty();
                    }
                    try {
                        JsonNode root = objectMapper.readTree(body);
                        if (root == null || root.isNull() || root.isMissingNode()) {
                            return Optional.empty();
                        }
                        JsonNode orderNode = (root.has("order") && root.get("order").isObject())
                                ? root.get("order")
                                : root;
                        if (!orderNode.isObject()) {
                            return Optional.empty();
                        }
                        ClobOpenOrder parsed = objectMapper.treeToValue(orderNode, ClobOpenOrder.class);
                        if (parsed == null || (parsed.orderId() == null && parsed.status() == null)) {
                            return Optional.empty();
                        }
                        return Optional.of(parsed);
                    } catch (Exception parseEx) {
                        Log.warnf("Failed to parse CLOB GET %s response: %s", cleanPath, parseEx.getMessage());
                        throw new IllegalStateException("Failed to parse CLOB GET " + cleanPath, parseEx);
                    }
                });
    }

    private CompletableFuture<ClobCancelResponse> sendCancelOrdersBatchAsync(List<String> orderIds) {
        PolymarketCredentials creds = requireL2Credentials();
        byte[] bodyBytes;
        try {
            bodyBytes = objectMapper.writeValueAsBytes(orderIds);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to serialize batch cancel order IDs: " + e.getMessage(), e);
        }
        if (Log.isTraceEnabled()) {
            Log.tracef("CLOB DELETE /orders count=%d", orderIds.size());
        }
        HttpRequest request = signedRequestBuilder(ordersUri, creds, METHOD_DELETE_BYTES, PATH_ORDERS_BYTES, bodyBytes)
                .header("Content-Type", "application/json")
                .method("DELETE", HttpRequest.BodyPublishers.ofByteArray(bodyBytes))
                .build();

        return httpClient.sendAsync(request, HttpResponse.BodyHandlers.ofString())
                .handle((response, ex) -> parseCancelResponse("/orders", "Failed to batch-cancel CLOB orders", response, ex));
    }

    private ClobCancelResponse parseCancelResponse(
            String path,
            String errorPrefix,
            HttpResponse<String> response,
            Throwable ex) {
        if (ex != null) {
            Throwable root = unwrap(ex);
            Log.errorf("%s: %s", errorPrefix, root.getMessage());
            throw new IllegalStateException(errorPrefix + ": " + root.getMessage(), root);
        }
        if (Log.isTraceEnabled()) {
            Log.tracef("CLOB DELETE %s response (HTTP %d): %s", path, response.statusCode(), response.body());
        }
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            Log.errorf("CLOB DELETE %s returned HTTP %d: %s", path, response.statusCode(), response.body());
            throw new IllegalStateException("CLOB DELETE " + path + " HTTP " + response.statusCode() + ": " + response.body());
        }
        try {
            return objectMapper.readValue(response.body(), ClobCancelResponse.class);
        } catch (Exception parseEx) {
            Log.errorf("%s: %s", errorPrefix, parseEx.getMessage());
            throw new IllegalStateException(errorPrefix + ": " + parseEx.getMessage(), parseEx);
        }
    }

    private HttpRequest.Builder signedRequestBuilder(
            URI uri,
            PolymarketCredentials creds,
            byte[] methodBytes,
            byte[] cleanPathBytes,
            byte[] bodyBytes) {
        String timestampStr = String.valueOf(Instant.now().getEpochSecond());
        String signature = computeL2HmacSignatureFast(
                requireHmacKeySpec(creds),
                timestampStr,
                methodBytes,
                cleanPathBytes,
                bodyBytes
        );
        return HttpRequest.newBuilder()
                .uri(uri)
                .timeout(Duration.ofSeconds(10))
                .header("Accept", "application/json")
                .header("POLY_ADDRESS", creds.signerAddress())
                .header("POLY_API_KEY", creds.apiKey())
                .header("POLY_PASSPHRASE", creds.passphrase())
                .header("POLY_TIMESTAMP", timestampStr)
                .header("POLY_SIGNATURE", signature);
    }

    private static <T> T awaitSync(CompletableFuture<T> future) {
        try {
            return future.join();
        } catch (CompletionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new IllegalStateException(cause != null ? cause.getMessage() : e.getMessage(), cause != null ? cause : e);
        }
    }

    private static Throwable unwrap(Throwable t) {
        if (t instanceof CompletionException ce && ce.getCause() != null) {
            return ce.getCause();
        }
        return t;
    }

    /**
     * Queries {@code GET /balance-allowance?asset_type=COLLATERAL&signature_type=3}
     * and returns the available USDC collateral balance in micro-USDC ({@code 1 USDC = 1,000,000}).
     * <p>
     * Note: Polymarket L2 HMAC authentication signs only the base path {@code /balance-allowance}
     * without the query string.
     *
     * @return available USDC collateral balance in micro-USDC
     */
    public long getCollateralBalanceMicroUsdc() {
        return queryBalanceAllowanceMicroUnits(
                "?asset_type=COLLATERAL&signature_type=3",
                "collateral USDC"
        );
    }

    /**
     * Queries {@code GET /balance-allowance?asset_type=COLLATERAL&signature_type=3}
     * and returns the available USDC collateral balance in USD.
     *
     * @return available USDC collateral balance in USD
     */
    public double getCollateralBalanceUsd() {
        return getCollateralBalanceMicroUsdc() / 1_000_000.0;
    }

    /**
     * Queries {@code GET /balance-allowance?asset_type={CONDITIONAL|CONDITIONAL-V2}&signature_type=3&token_id={tokenId}}
     * and returns the conditional token balance in micro-shares ({@code 1 share = 1,000,000}),
     * automatically selecting {@code CONDITIONAL-V2} for Protocol V2 {@code PositionId}s.
     * <p>
     * Note: Polymarket L2 HMAC authentication signs only the base path {@code /balance-allowance}
     * without the query string.
     *
     * @param tokenId 256-bit decimal conditional token ID or Protocol V2 {@code PositionId}
     * @return balance in micro-shares
     */
    public long getConditionalTokenBalanceMicroShares(String tokenId) {
        return awaitSync(getConditionalTokenBalanceMicroSharesAsync(tokenId));
    }

    /**
     * Asynchronously queries {@code GET /balance-allowance?asset_type={CONDITIONAL|CONDITIONAL-V2}&signature_type=3&token_id={tokenId}}
     * and returns the conditional token balance in micro-shares ({@code 1 share = 1,000,000}) without blocking caller threads.
     *
     * @param tokenId 256-bit decimal conditional token ID or Protocol V2 {@code PositionId}
     * @return future completing with balance in micro-shares
     */
    public CompletableFuture<Long> getConditionalTokenBalanceMicroSharesAsync(String tokenId) {
        if (tokenId == null || tokenId.isBlank()) {
            throw new IllegalArgumentException("tokenId must not be blank");
        }
        String cleanId = tokenId.trim();
        String assetType = PolymarketEip712Signer.isV2PositionId(cleanId) ? "CONDITIONAL-V2" : "CONDITIONAL";
        String querySuffix = "?asset_type=" + assetType + "&signature_type=3&token_id="
                + URLEncoder.encode(cleanId, StandardCharsets.UTF_8);
        return queryBalanceAllowanceMicroUnitsAsync(querySuffix, "conditional token " + cleanId);
    }

    /**
     * Asynchronously notifies the Polymarket CLOB server ({@code GET /balance-allowance/update})
     * to refresh its cached on-chain balance and allowance state for the given asset type.
     *
     * @param assetType {@code "COLLATERAL"}, {@code "CONDITIONAL"}, or {@code "CONDITIONAL-V2"}
     * @param tokenId   optional 256-bit token/position ID (required for conditional assets, {@code null} for collateral)
     * @return future completing with {@code true} when CLOB returned HTTP 200
     */
    public CompletableFuture<Boolean> updateBalanceAllowanceAsync(String assetType, String tokenId) {
        if (assetType == null || assetType.isBlank()) {
            throw new IllegalArgumentException("assetType must not be blank");
        }
        PolymarketCredentials creds = requireL2Credentials();
        StringBuilder query = new StringBuilder(96);
        query.append("?asset_type=").append(URLEncoder.encode(assetType.trim(), StandardCharsets.UTF_8));
        query.append("&signature_type=3");
        if (tokenId != null && !tokenId.isBlank()) {
            query.append("&token_id=").append(URLEncoder.encode(tokenId.trim(), StandardCharsets.UTF_8));
        }
        URI targetUri = URI.create(baseUrl + "/balance-allowance/update" + query);
        HttpRequest request = signedRequestBuilder(
                targetUri, creds, METHOD_GET_BYTES, PATH_BALANCE_ALLOWANCE_UPDATE_BYTES, EMPTY_BODY_BYTES)
                .GET()
                .build();
        return httpClient.sendAsync(request, HttpResponse.BodyHandlers.ofString())
                .handle((resp, ex) -> {
                    if (ex != null || resp == null) {
                        Log.warnf("CLOB GET /balance-allowance/update failed for %s: %s",
                                assetType, ex != null ? ex.getMessage() : "null response");
                        return false;
                    }
                    if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
                        Log.warnf("CLOB GET /balance-allowance/update returned HTTP %d for %s: %s",
                                resp.statusCode(), assetType, resp.body());
                        return false;
                    }
                    return true;
                });
    }

    private long queryBalanceAllowanceMicroUnits(String querySuffix, String description) {
        return awaitSync(queryBalanceAllowanceMicroUnitsAsync(querySuffix, description));
    }

    private CompletableFuture<Long> queryBalanceAllowanceMicroUnitsAsync(String querySuffix, String description) {
        PolymarketCredentials creds = requireL2Credentials();
        String fullPathWithQuery = "/balance-allowance" + querySuffix;
        if (Log.isTraceEnabled()) {
            Log.tracef("CLOB GET %s", fullPathWithQuery);
        }
        HttpRequest request = signedRequestBuilder(
                URI.create(baseUrl + fullPathWithQuery),
                creds,
                METHOD_GET_BYTES,
                PATH_BALANCE_ALLOWANCE_BYTES,
                EMPTY_BODY_BYTES)
                .GET()
                .build();

        return httpClient.sendAsync(request, HttpResponse.BodyHandlers.ofString())
                .handle((response, ex) -> {
                    if (ex != null) {
                        Throwable root = unwrap(ex);
                        Log.errorf("Failed to query balance for %s: %s", description, root.getMessage());
                        throw new IllegalStateException("Failed to query balance for " + description, root);
                    }
                    if (Log.isTraceEnabled()) {
                        Log.tracef("CLOB GET %s response (HTTP %d): %s",
                                fullPathWithQuery, response.statusCode(), response.body());
                    }
                    if (response.statusCode() != 200 || response.body() == null || response.body().isBlank()) {
                        Log.errorf("CLOB GET /balance-allowance returned HTTP %d for %s",
                                response.statusCode(), description);
                        throw new IllegalStateException("CLOB GET /balance-allowance HTTP " + response.statusCode());
                    }
                    try {
                        JsonNode root = objectMapper.readTree(response.body());
                        String balanceStr = root.path("balance").asText("0").trim();
                        if (balanceStr.contains(".")) {
                            double val = Double.parseDouble(balanceStr);
                            return val > 0.0 && Double.isFinite(val) ? Math.round(val * 1_000_000.0) : 0L;
                        }
                        return Long.parseLong(balanceStr);
                    } catch (Exception parseEx) {
                        Log.errorf("Failed to query balance for %s: %s", description, parseEx.getMessage());
                        throw new IllegalStateException("Failed to query balance for " + description, parseEx);
                    }
                });
    }

    /**
     * Result of an asynchronous {@code POST /v1/heartbeats} dead-man's-switch request.
     *
     * @param httpStatus      HTTP status code (or {@code -1} on transport/local error)
     * @param nextHeartbeatId next {@code heartbeat_id} returned by CLOB (empty string on failure)
     * @param appSignMs       local L2 HMAC signing + serialization duration in milliseconds
     * @param httpTransitMs   external HTTP round-trip duration in milliseconds
     * @param error           optional error description when unsuccessful
     */
    public record HeartbeatResult(
            int httpStatus,
            String nextHeartbeatId,
            double appSignMs,
            double httpTransitMs,
            String error
    ) {
        /** Returns {@code true} when CLOB acknowledged the heartbeat with HTTP 200 and a non-empty ID. */
        public boolean isSuccess() {
            return httpStatus == 200 && nextHeartbeatId != null && !nextHeartbeatId.isEmpty();
        }
    }

    /**
     * Sends an authenticated CLOB dead-man's-switch order heartbeat asynchronously ({@code POST /v1/heartbeats}),
     * measuring local L2 HMAC preparation ({@code appSignMs}) separately from external HTTP transit ({@code httpTransitMs}).
     * If Polymarket CLOB returns HTTP 400 {@code "Invalid Heartbeat ID"} carrying the expected {@code heartbeat_id},
     * automatically retries once asynchronously with the server's expected {@code heartbeat_id}.
     *
     * @param heartbeatId previous {@code heartbeat_id} (or {@code ""} / {@code null} on first send)
     * @return future completing with {@link HeartbeatResult}
     */
    public CompletableFuture<HeartbeatResult> sendOrderHeartbeatAsync(String heartbeatId) {
        String cleanId = heartbeatId != null ? heartbeatId : "";
        return sendOrderHeartbeatAttemptAsync(cleanId, true);
    }

    private CompletableFuture<HeartbeatResult> sendOrderHeartbeatAttemptAsync(String heartbeatId, boolean retryOnMismatch) {
        PolymarketCredentials creds;
        try {
            creds = requireL2Credentials();
        } catch (Exception e) {
            return CompletableFuture.completedFuture(new HeartbeatResult(-1, "", 0.0, 0.0, e.getMessage()));
        }
        long t0Ns = System.nanoTime();
        HttpRequest request;
        try {
            byte[] bodyBytes = objectMapper.writeValueAsBytes(Map.of("heartbeat_id", heartbeatId));
            request = signedRequestBuilder(
                    heartbeatsUri, creds, METHOD_POST_BYTES, PATH_HEARTBEATS_BYTES, bodyBytes)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofByteArray(bodyBytes))
                    .build();
        } catch (Exception e) {
            double prepMs = (System.nanoTime() - t0Ns) * 1e-6;
            Log.warnf("CLOB POST /v1/heartbeats request build failed: %s", e.getMessage());
            return CompletableFuture.completedFuture(new HeartbeatResult(-1, "", prepMs, 0.0, e.getMessage()));
        }
        long t1Ns = System.nanoTime();
        double appSignMs = Math.max(0.0, (t1Ns - t0Ns) * 1e-6);

        return httpClient.sendAsync(request, HttpResponse.BodyHandlers.ofString())
                .handle((response, ex) -> {
                    long t2Ns = System.nanoTime();
                    double httpTransitMs = Math.max(0.0, (t2Ns - t1Ns) * 1e-6);
                    if (ex != null) {
                        Throwable root = unwrap(ex);
                        Log.warnf("CLOB POST /v1/heartbeats failed: %s", root.getMessage());
                        return CompletableFuture.completedFuture(
                                new HeartbeatResult(-1, "", appSignMs, httpTransitMs, root.getMessage()));
                    }
                    int status = response.statusCode();
                    String body = response.body() != null ? response.body() : "";
                    if (status == 200 && !body.isBlank()) {
                        try {
                            JsonNode root = objectMapper.readTree(body);
                            String nextId = root.path("heartbeat_id").asText("");
                            return CompletableFuture.completedFuture(
                                    new HeartbeatResult(status, nextId, appSignMs, httpTransitMs, null));
                        } catch (Exception parseEx) {
                            Log.warnf("CLOB POST /v1/heartbeats parse failed: %s", parseEx.getMessage());
                            return CompletableFuture.completedFuture(
                                    new HeartbeatResult(status, "", appSignMs, httpTransitMs, parseEx.getMessage()));
                        }
                    }
                    if (status == 400 && retryOnMismatch && body.contains("Invalid Heartbeat ID")) {
                        try {
                            JsonNode errNode = objectMapper.readTree(body);
                            String expectedId = errNode.path("heartbeat_id").asText("");
                            Log.debugf("CLOB POST /v1/heartbeats mismatch, resynchronizing with server heartbeat_id=%s", expectedId);
                            return sendOrderHeartbeatAttemptAsync(expectedId, false);
                        } catch (Exception parseEx) {
                            Log.warnf("CLOB POST /v1/heartbeats mismatch parse failed: %s", parseEx.getMessage());
                        }
                    }
                    Log.warnf("CLOB POST /v1/heartbeats returned HTTP %d: %s", status, body);
                    return CompletableFuture.completedFuture(
                            new HeartbeatResult(status, "", appSignMs, httpTransitMs, "HTTP " + status));
                })
                .thenCompose(f -> f);
    }

    /**
     * Sends a lightweight unauthenticated {@code GET /time} keepalive heartbeat asynchronously
     * over the shared HTTP/2 connection pool.
     *
     * @return future completing with HTTP status code (e.g. {@code 200}), or {@code -1} on transport failure
     */
    public CompletableFuture<Integer> pingKeepaliveAsync() {
        try {
            if (Log.isTraceEnabled()) {
                Log.trace("Sending CLOB GET /time keepalive request");
            }
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(timeUri)
                    .timeout(Duration.ofSeconds(5))
                    .header("Accept", "application/json")
                    .GET()
                    .build();
            return httpClient.sendAsync(request, HttpResponse.BodyHandlers.ofString())
                    .handle((response, ex) -> {
                        if (ex != null) {
                            Throwable root = unwrap(ex);
                            Log.errorf("CLOB GET /time keepalive failed: %s", root.getMessage());
                            return -1;
                        }
                        if (Log.isTraceEnabled()) {
                            Log.tracef("CLOB GET /time keepalive response (HTTP %d): %s", response.statusCode(), response.body());
                        }
                        if (response.statusCode() != 200) {
                            Log.errorf("CLOB GET /time keepalive returned HTTP %d", response.statusCode());
                        }
                        return response.statusCode();
                    });
        } catch (Exception e) {
            Log.errorf("CLOB GET /time keepalive failed: %s", e.getMessage());
            return CompletableFuture.completedFuture(-1);
        }
    }

    /**
     * Sends a lightweight unauthenticated {@code GET /time} keepalive heartbeat to keep the HTTP connection warm.
     *
     * @return true if the CLOB server responded with HTTP 200
     */
    public boolean pingKeepalive() {
        return pingKeepaliveAsync().join() == 200;
    }

    /**
     * Computes the Polymarket Level 2 HMAC-SHA256 signature encoded as URL-safe Base64.
     *
     * @param base64Secret URL-safe or standard Base64-encoded L2 secret
     * @param timestamp    Unix epoch seconds string
     * @param method       uppercase HTTP method ({@code "GET"}, {@code "POST"}, {@code "DELETE"})
     * @param requestPath  request path (any query string after {@code '?'} is automatically stripped)
     * @param bodyBytes    raw request body bytes (or empty array for GET)
     * @return URL-safe Base64 HMAC-SHA256 signature
     */
    public static String computeL2HmacSignature(
            String base64Secret,
            String timestamp,
            String method,
            String requestPath,
            byte[] bodyBytes) {
        try {
            byte[] keyBytes = decodeBase64Flexible(base64Secret.trim());
            int queryIdx = requestPath.indexOf('?');
            String cleanPath = queryIdx >= 0 ? requestPath.substring(0, queryIdx) : requestPath;
            return computeL2HmacSignatureFast(
                    new SecretKeySpec(keyBytes, "HmacSHA256"),
                    timestamp,
                    method.toUpperCase().getBytes(StandardCharsets.UTF_8),
                    cleanPath.getBytes(StandardCharsets.UTF_8),
                    bodyBytes
            );
        } catch (Exception e) {
            Log.fatalf("Failed to compute Polymarket L2 HMAC-SHA256 signature: %s", e.getMessage());
            throw new IllegalArgumentException("Failed to compute Polymarket L2 HMAC-SHA256 signature", e);
        }
    }

    private static String computeL2HmacSignatureFast(
            SecretKeySpec keySpec,
            String timestamp,
            byte[] methodBytes,
            byte[] cleanPathBytes,
            byte[] bodyBytes) {
        try {
            Mac mac = HMAC_SHA256_THREAD_LOCAL.get();
            mac.init(keySpec);
            mac.update(timestamp.getBytes(StandardCharsets.UTF_8));
            mac.update(methodBytes);
            mac.update(cleanPathBytes);
            if (bodyBytes != null && bodyBytes.length > 0) {
                mac.update(bodyBytes);
            }
            return Base64.getUrlEncoder().encodeToString(mac.doFinal());
        } catch (Exception e) {
            Log.fatalf("Failed to compute Polymarket L2 HMAC-SHA256 signature: %s", e.getMessage());
            throw new IllegalArgumentException("Failed to compute Polymarket L2 HMAC-SHA256 signature", e);
        }
    }

    private PolymarketCredentials requireL2Credentials() {
        PolymarketCredentials creds = this.cachedCredentials;
        if (creds != null) {
            return creds;
        }
        synchronized (this) {
            creds = this.cachedCredentials;
            if (creds != null) {
                return creds;
            }
            PolymarketCredentials resolved = secretsResolver.resolveCredentials();
            if (!resolved.hasL2Credentials() || resolved.signerAddress().isBlank()) {
                String msg = "Missing Polymarket CLOB L2 credentials (apiKey, secret, passphrase, signerAddress)";
                Log.fatal(msg);
                throw new IllegalStateException(msg);
            }
            byte[] keyBytes = decodeBase64Flexible(resolved.secret().trim());
            this.cachedHmacKeySpec = new SecretKeySpec(keyBytes, "HmacSHA256");
            this.cachedCredentials = resolved;
            return resolved;
        }
    }

    private SecretKeySpec requireHmacKeySpec(PolymarketCredentials creds) {
        SecretKeySpec spec = this.cachedHmacKeySpec;
        if (spec != null) {
            return spec;
        }
        byte[] keyBytes = decodeBase64Flexible(creds.secret().trim());
        spec = new SecretKeySpec(keyBytes, "HmacSHA256");
        this.cachedHmacKeySpec = spec;
        return spec;
    }

    private static byte[] decodeBase64Flexible(String secret) {
        try {
            return Base64.getUrlDecoder().decode(secret);
        } catch (IllegalArgumentException ignored) {
            return Base64.getDecoder().decode(secret);
        }
    }
}
