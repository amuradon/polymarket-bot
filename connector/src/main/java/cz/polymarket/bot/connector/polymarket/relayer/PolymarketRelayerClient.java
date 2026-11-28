package cz.polymarket.bot.connector.polymarket.relayer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import cz.polymarket.bot.connector.polymarket.auth.PolymarketCredentials;
import cz.polymarket.bot.connector.polymarket.auth.PolymarketSecretsResolver;
import cz.polymarket.bot.connector.polymarket.clob.PolymarketEip712Signer;
import io.quarkus.logging.Log;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.bouncycastle.jcajce.provider.digest.Keccak;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.math.BigInteger;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Gasless Polymarket Relayer v2 client ({@code https://relayer-v2.polymarket.com}) executing
 * {@code DepositWallet} EIP-712 {@code Batch} transactions for mid-candle {@code MERGE} and
 * post-resolution {@code REDEEM} via {@code collateral_adapter} ({@code 0xAdA100Db00Ca00073811820692005400218FcE1f})
 * into {@code pUSD} ({@code 0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB}).
 */
@ApplicationScoped
public class PolymarketRelayerClient {

    /** Polymarket DepositWallet factory address on Polygon Mainnet. */
    public static final String DEPOSIT_WALLET_FACTORY = "0x00000000000Fb5C9ADea0298D729A0CB3823Cc07";
    /** Polymarket V2 wrapped collateral token ({@code pUSD}) on Polygon Mainnet. */
    public static final String COLLATERAL_TOKEN_PUSD = "0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB";
    /** Gnosis Conditional Tokens Framework ({@code CTF}) contract on Polygon Mainnet. */
    public static final String CONDITIONAL_TOKENS_CTF = "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045";
    /** Polymarket standard CTF Collateral Adapter on Polygon Mainnet. */
    public static final String COLLATERAL_ADAPTER = "0xAdA100Db00Ca00073811820692005400218FcE1f";

    private static final long DEPOSIT_WALLET_DEADLINE_SEC = 600L;
    private static final int MAX_SUBMIT_RETRIES = 6;
    private static final byte[] SELECTOR_MERGE_POSITIONS =
            selector4("mergePositions(address,bytes32,bytes32,uint256[],uint256)");
    private static final byte[] SELECTOR_REDEEM_POSITIONS =
            selector4("redeemPositions(address,bytes32,bytes32,uint256[])");
    private static final byte[] SELECTOR_SET_APPROVAL_FOR_ALL =
            selector4("setApprovalForAll(address,bool)");
    private static final byte[] SELECTOR_IS_APPROVED_FOR_ALL =
            selector4("isApprovedForAll(address,address)");

    private static final Pattern NONCE_MISMATCH_PATTERN = Pattern.compile(
            "batch nonce\\s+(\\d+)\\s+does not match on-chain nonce\\s+(\\d+)",
            Pattern.CASE_INSENSITIVE);

    private final String relayerBaseUrl;
    private final URI submitUri;
    private final String polygonRpcUrl;
    private final HttpClient httpClient;
    private final ObjectMapper objectMapper;
    private final PolymarketSecretsResolver secretsResolver;
    private final long pollIntervalMs;
    private final int maxPolls;

    private volatile PolymarketCredentials cachedCredentials;
    private volatile PolymarketEip712Signer cachedSigner;
    private final AtomicBoolean collateralAdapterApproved = new AtomicBoolean(false);

    /**
     * Constructs the Polymarket Relayer v2 client via CDI.
     *
     * @param relayerBaseUrl  Relayer base URL (default {@code https://relayer-v2.polymarket.com})
     * @param polygonRpcUrl   optional Polygon JSON-RPC URL for {@code isApprovedForAll} pre-checks
     * @param httpClient      shared HTTP/2 client
     * @param objectMapper    shared Jackson {@link ObjectMapper}
     * @param secretsResolver Polymarket credentials resolver
     */
    @Inject
    public PolymarketRelayerClient(
            @ConfigProperty(name = "polymarket.connector.relayer.base-url", defaultValue = "https://relayer-v2.polymarket.com")
            String relayerBaseUrl,
            @ConfigProperty(name = "polymarket.connector.polygon.rpc-url")
            Optional<String> polygonRpcUrl,
            HttpClient httpClient,
            ObjectMapper objectMapper,
            PolymarketSecretsResolver secretsResolver) {
        this(relayerBaseUrl, polygonRpcUrl.orElse(""), httpClient, objectMapper, secretsResolver, 2_000L, 60);
    }

    /**
     * Constructs a {@link PolymarketRelayerClient} with explicit polling configuration.
     *
     * @param relayerBaseUrl  Relayer base URL
     * @param polygonRpcUrl   optional Polygon JSON-RPC URL (may be blank to skip RPC check)
     * @param httpClient      shared HTTP client
     * @param objectMapper    Jackson {@link ObjectMapper}
     * @param secretsResolver Polymarket credentials resolver
     * @param pollIntervalMs  delay between {@code GET /v1/account/transactions/{id}} polls in ms
     * @param maxPolls        maximum poll attempts before timeout
     */
    public PolymarketRelayerClient(
            String relayerBaseUrl,
            String polygonRpcUrl,
            HttpClient httpClient,
            ObjectMapper objectMapper,
            PolymarketSecretsResolver secretsResolver,
            long pollIntervalMs,
            int maxPolls) {
        String cleanBase = relayerBaseUrl.endsWith("/")
                ? relayerBaseUrl.substring(0, relayerBaseUrl.length() - 1)
                : relayerBaseUrl;
        this.relayerBaseUrl = cleanBase;
        this.submitUri = URI.create(cleanBase + "/submit");
        this.polygonRpcUrl = polygonRpcUrl != null ? polygonRpcUrl.trim() : "";
        this.httpClient = httpClient;
        this.objectMapper = objectMapper;
        this.secretsResolver = secretsResolver;
        this.pollIntervalMs = Math.max(20L, pollIntervalMs);
        this.maxPolls = Math.max(1, maxPolls);
    }

    /**
     * Returns {@code true} if Relayer credentials ({@code relayer_api_key} + signing keys) are configured.
     */
    public boolean isConfigured() {
        try {
            return resolveRelayerCredentials().hasRelayerCredentials();
        } catch (Exception ignored) {
            return false;
        }
    }

    /**
     * Asynchronously merges {@code amountMicroShares} balanced {@code UP + DOWN} conditional tokens for
     * {@code conditionId} back into {@code pUSD} via {@code collateral_adapter}.
     *
     * @param conditionId       32-byte hex market condition ID ({@code 0x...})
     * @param amountMicroShares balanced share amount in micro-units ({@code 1 share = 1_000_000})
     * @return future completing with {@link RelayerTransactionResult}
     */
    public CompletableFuture<RelayerTransactionResult> mergePositionsAsync(
            String conditionId,
            long amountMicroShares) {
        RelayerCall mergeCall = encodeMergePositionsCall(conditionId, amountMicroShares);
        String meta = "Merge " + amountMicroShares + " positions for condition " + conditionId;
        return executeWithApprovalCheckAsync(mergeCall, meta);
    }

    /**
     * Asynchronously redeems resolved winning conditional tokens for {@code conditionId} into {@code pUSD}
     * via {@code collateral_adapter}.
     *
     * @param conditionId 32-byte hex market condition ID ({@code 0x...})
     * @return future completing with {@link RelayerTransactionResult}
     */
    public CompletableFuture<RelayerTransactionResult> redeemPositionsAsync(String conditionId) {
        RelayerCall redeemCall = encodeRedeemPositionsCall(conditionId);
        String meta = "Redeem positions for condition " + conditionId;
        return executeWithApprovalCheckAsync(redeemCall, meta);
    }

    /**
     * Executes an arbitrary {@code DepositWallet} batch via Polymarket Relayer v2 and polls until terminal state.
     *
     * @param calls    non-empty list of contract calls
     * @param metadata human-readable transaction description ({@code <= 500} chars)
     * @return future completing with {@link RelayerTransactionResult}
     */
    public CompletableFuture<RelayerTransactionResult> executeBatchAsync(
            List<RelayerCall> calls,
            String metadata) {
        if (calls == null || calls.isEmpty()) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("calls must be non-empty"));
        }
        PolymarketCredentials creds;
        PolymarketEip712Signer signer;
        try {
            creds = requireRelayerCredentials();
            signer = requireSigner(creds);
        } catch (Exception e) {
            return CompletableFuture.failedFuture(e);
        }
        String safeMeta = metadata != null
                ? (metadata.length() > 500 ? metadata.substring(0, 500) : metadata)
                : "";
        return submitWithRetryAsync(creds, signer, List.copyOf(calls), safeMeta, null, 0)
                .thenCompose(submitResp -> pollTransactionAsync(
                        creds, submitResp.transactionId(), submitResp.transactionHash(), submitResp.state(), 0));
    }

    /**
     * ABI-encodes {@code mergePositions(address,bytes32,bytes32,uint256[],uint256)} targeting {@link #COLLATERAL_ADAPTER}
     * with {@link #COLLATERAL_TOKEN_PUSD} and binary partition {@code [1, 2]}.
     *
     * @param conditionId       32-byte hex condition ID
     * @param amountMicroShares merge amount in micro-shares ({@code > 0})
     * @return encoded {@link RelayerCall}
     */
    public static RelayerCall encodeMergePositionsCall(String conditionId, long amountMicroShares) {
        if (amountMicroShares <= 0L) {
            throw new IllegalArgumentException("amountMicroShares must be > 0, got " + amountMicroShares);
        }
        byte[] cond32 = parseBytes32(conditionId, "conditionId");
        byte[] collateral20 = parseAddress20(COLLATERAL_TOKEN_PUSD, "collateral");

        byte[] out = new byte[4 + 8 * 32];
        System.arraycopy(SELECTOR_MERGE_POSITIONS, 0, out, 0, 4);
        // word 0: address collateral
        System.arraycopy(collateral20, 0, out, 4 + 12, 20);
        // word 1: bytes32(0) parentCollectionId
        // word 2: bytes32 conditionId
        System.arraycopy(cond32, 0, out, 4 + 64, 32);
        // word 3: dynamic offset to uint256[] partition = 5 * 32 = 160
        putUint64Word(160L, out, 4 + 96);
        // word 4: uint256 amount
        putUint64Word(amountMicroShares, out, 4 + 128);
        // word 5: partition.length = 2
        putUint64Word(2L, out, 4 + 160);
        // word 6: partition[0] = 1
        putUint64Word(1L, out, 4 + 192);
        // word 7: partition[1] = 2
        putUint64Word(2L, out, 4 + 224);

        return new RelayerCall(COLLATERAL_ADAPTER, "0x" + HexFormat.of().formatHex(out));
    }

    /**
     * ABI-encodes {@code redeemPositions(address,bytes32,bytes32,uint256[])} targeting {@link #COLLATERAL_ADAPTER}
     * with {@link #COLLATERAL_TOKEN_PUSD} and binary indexSets {@code [1, 2]}.
     *
     * @param conditionId 32-byte hex condition ID
     * @return encoded {@link RelayerCall}
     */
    public static RelayerCall encodeRedeemPositionsCall(String conditionId) {
        byte[] cond32 = parseBytes32(conditionId, "conditionId");
        byte[] collateral20 = parseAddress20(COLLATERAL_TOKEN_PUSD, "collateral");

        byte[] out = new byte[4 + 7 * 32];
        System.arraycopy(SELECTOR_REDEEM_POSITIONS, 0, out, 0, 4);
        // word 0: address collateral
        System.arraycopy(collateral20, 0, out, 4 + 12, 20);
        // word 1: bytes32(0) parentCollectionId
        // word 2: bytes32 conditionId
        System.arraycopy(cond32, 0, out, 4 + 64, 32);
        // word 3: dynamic offset to uint256[] indexSets = 4 * 32 = 128
        putUint64Word(128L, out, 4 + 96);
        // word 4: indexSets.length = 2
        putUint64Word(2L, out, 4 + 128);
        // word 5: indexSets[0] = 1
        putUint64Word(1L, out, 4 + 160);
        // word 6: indexSets[1] = 2
        putUint64Word(2L, out, 4 + 192);

        return new RelayerCall(COLLATERAL_ADAPTER, "0x" + HexFormat.of().formatHex(out));
    }

    /**
     * ABI-encodes ERC-1155 {@code setApprovalForAll(address,bool)}.
     *
     * @param tokenAddress    ERC-1155 contract address (e.g. {@link #CONDITIONAL_TOKENS_CTF})
     * @param operatorAddress approved operator address (e.g. {@link #COLLATERAL_ADAPTER})
     * @param approved        approval flag
     * @return encoded {@link RelayerCall}
     */
    public static RelayerCall encodeSetApprovalForAllCall(
            String tokenAddress,
            String operatorAddress,
            boolean approved) {
        byte[] op20 = parseAddress20(operatorAddress, "operatorAddress");
        byte[] out = new byte[4 + 2 * 32];
        System.arraycopy(SELECTOR_SET_APPROVAL_FOR_ALL, 0, out, 0, 4);
        System.arraycopy(op20, 0, out, 4 + 12, 20);
        putUint64Word(approved ? 1L : 0L, out, 4 + 32);
        return new RelayerCall(
                PolymarketEip712Signer.toEip55ChecksumAddress(tokenAddress),
                "0x" + HexFormat.of().formatHex(out));
    }

    /**
     * ABI-encodes ERC-1155 {@code isApprovedForAll(address,address)} calldata for JSON-RPC {@code eth_call}.
     *
     * @param ownerAddress    ERC-1155 token holder address
     * @param operatorAddress operator address
     * @return {@code 0x}-prefixed calldata
     */
    public static String encodeIsApprovedForAllCalldata(String ownerAddress, String operatorAddress) {
        byte[] owner20 = parseAddress20(ownerAddress, "ownerAddress");
        byte[] op20 = parseAddress20(operatorAddress, "operatorAddress");
        byte[] out = new byte[4 + 2 * 32];
        System.arraycopy(SELECTOR_IS_APPROVED_FOR_ALL, 0, out, 0, 4);
        System.arraycopy(owner20, 0, out, 4 + 12, 20);
        System.arraycopy(op20, 0, out, 4 + 32 + 12, 20);
        return "0x" + HexFormat.of().formatHex(out);
    }

    private CompletableFuture<RelayerTransactionResult> executeWithApprovalCheckAsync(
            RelayerCall primaryCall,
            String metadata) {
        PolymarketCredentials creds;
        try {
            creds = requireRelayerCredentials();
        } catch (Exception e) {
            return CompletableFuture.failedFuture(e);
        }
        return resolveCallsWithOptionalApprovalAsync(creds, primaryCall)
                .thenCompose(calls -> executeBatchAsync(calls, metadata))
                .whenComplete((res, ex) -> {
                    if (ex == null && res != null && res.confirmed()) {
                        collateralAdapterApproved.set(true);
                    }
                });
    }

    private CompletableFuture<List<RelayerCall>> resolveCallsWithOptionalApprovalAsync(
            PolymarketCredentials creds,
            RelayerCall primaryCall) {
        if (collateralAdapterApproved.get() || polygonRpcUrl.isEmpty()) {
            return CompletableFuture.completedFuture(List.of(primaryCall));
        }
        String calldata = encodeIsApprovedForAllCalldata(creds.makerAddress(), COLLATERAL_ADAPTER);
        Map<String, Object> rpcReq = Map.of(
                "jsonrpc", "2.0",
                "id", 1,
                "method", "eth_call",
                "params", List.of(Map.of("to", CONDITIONAL_TOKENS_CTF, "data", calldata), "latest")
        );
        byte[] reqBytes;
        try {
            reqBytes = objectMapper.writeValueAsBytes(rpcReq);
        } catch (Exception e) {
            return CompletableFuture.completedFuture(List.of(primaryCall));
        }
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(polygonRpcUrl))
                .timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(reqBytes))
                .build();
        return httpClient.sendAsync(req, HttpResponse.BodyHandlers.ofString())
                .handle((resp, ex) -> {
                    if (ex == null && resp != null && resp.statusCode() == 200 && resp.body() != null) {
                        try {
                            JsonNode root = objectMapper.readTree(resp.body());
                            String resultHex = root.path("result").asText("");
                            if (resultHex.length() >= 66) {
                                boolean approved = new BigInteger(resultHex.substring(2), 16).signum() > 0;
                                if (approved) {
                                    collateralAdapterApproved.set(true);
                                    return List.of(primaryCall);
                                }
                                Log.info("CTF collateral_adapter approval missing on DepositWallet; prepending setApprovalForAll in gasless Batch");
                                RelayerCall approveCall = encodeSetApprovalForAllCall(
                                        CONDITIONAL_TOKENS_CTF, COLLATERAL_ADAPTER, true);
                                return List.of(approveCall, primaryCall);
                            }
                        } catch (Exception ignored) {
                            // fall through to primary call
                        }
                    }
                    return List.of(primaryCall);
                });
    }

    private record SubmitAck(String transactionId, String transactionHash, String state) {
    }

    private CompletableFuture<SubmitAck> submitWithRetryAsync(
            PolymarketCredentials creds,
            PolymarketEip712Signer signer,
            List<RelayerCall> calls,
            String metadata,
            BigInteger explicitNonce,
            int attempt) {
        CompletableFuture<BigInteger> nonceFuture = explicitNonce != null
                ? CompletableFuture.completedFuture(explicitNonce)
                : fetchWalletNonceAsync(creds);

        return nonceFuture.thenCompose(nonce -> {
            long deadlineSec = Instant.now().getEpochSecond() + DEPOSIT_WALLET_DEADLINE_SEC;
            String signature = signer.signDepositWalletBatch(creds.makerAddress(), calls, nonce, deadlineSec);
            byte[] payloadBytes = serializeSubmitPayload(creds, calls, nonce, deadlineSec, signature, metadata);

            HttpRequest submitReq = relayerRequestBuilder(submitUri, creds)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofByteArray(payloadBytes))
                    .build();

            return httpClient.sendAsync(submitReq, HttpResponse.BodyHandlers.ofString())
                    .thenCompose(resp -> handleSubmitHttpResponse(
                            creds, signer, calls, metadata, nonce, attempt, resp));
        });
    }

    private CompletableFuture<SubmitAck> handleSubmitHttpResponse(
            PolymarketCredentials creds,
            PolymarketEip712Signer signer,
            List<RelayerCall> calls,
            String metadata,
            BigInteger submittedNonce,
            int attempt,
            HttpResponse<String> resp) {
        int code = resp.statusCode();
        String body = resp.body() != null ? resp.body() : "";
        if (code >= 200 && code < 300) {
            try {
                JsonNode root = objectMapper.readTree(body);
                String txId = root.path("transactionID").asText("");
                if (txId.isEmpty()) {
                    txId = root.path("transaction_id").asText("");
                }
                String txHash = root.path("transactionHash").asText("");
                String state = root.path("state").asText("STATE_NEW");
                return CompletableFuture.completedFuture(new SubmitAck(txId, txHash, state));
            } catch (Exception e) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("Failed to parse Relayer /submit response: " + e.getMessage(), e));
            }
        }

        if (code == 400 && attempt < MAX_SUBMIT_RETRIES) {
            Matcher m = NONCE_MISMATCH_PATTERN.matcher(body);
            if (m.find()) {
                BigInteger onChainNonce = new BigInteger(m.group(2));
                if (submittedNonce.compareTo(onChainNonce) < 0) {
                    Log.debugf("Relayer nonce mismatch (submitted=%s, onChain=%s); retrying immediately",
                            submittedNonce, onChainNonce);
                    return submitWithRetryAsync(creds, signer, calls, metadata, onChainNonce, attempt + 1);
                }
            }
        }

        boolean retryable = attempt < MAX_SUBMIT_RETRIES && (code == 429
                || (code == 400 && (body.toLowerCase().contains("wallet busy")
                || body.toLowerCase().contains("wallet has in-flight action"))));
        if (retryable) {
            return CompletableFuture.supplyAsync(() -> null,
                            CompletableFuture.delayedExecutor(pollIntervalMs, TimeUnit.MILLISECONDS))
                    .thenCompose(ignored -> submitWithRetryAsync(creds, signer, calls, metadata, null, attempt + 1));
        }

        return CompletableFuture.failedFuture(
                new IllegalStateException("Relayer POST /submit failed (HTTP " + code + "): " + body));
    }

    private CompletableFuture<BigInteger> fetchWalletNonceAsync(PolymarketCredentials creds) {
        String encodedAddr = URLEncoder.encode(creds.signerAddress(), StandardCharsets.UTF_8);
        URI paramsUri = URI.create(relayerBaseUrl + "/v1/account/transactions/params?address=" + encodedAddr + "&type=WALLET");
        HttpRequest req = relayerRequestBuilder(paramsUri, creds).GET().build();
        return httpClient.sendAsync(req, HttpResponse.BodyHandlers.ofString())
                .thenApply(resp -> {
                    if (resp.statusCode() != 200 || resp.body() == null) {
                        throw new IllegalStateException(
                                "Relayer GET /v1/account/transactions/params HTTP " + resp.statusCode() + ": " + resp.body());
                    }
                    try {
                        JsonNode root = objectMapper.readTree(resp.body());
                        String nonceStr = root.path("nonce").asText("").trim();
                        if (nonceStr.isEmpty()) {
                            throw new IllegalStateException("Relayer returned empty nonce: " + resp.body());
                        }
                        return new BigInteger(nonceStr);
                    } catch (Exception e) {
                        throw new IllegalStateException("Failed parsing Relayer nonce: " + e.getMessage(), e);
                    }
                });
    }

    private CompletableFuture<RelayerTransactionResult> pollTransactionAsync(
            PolymarketCredentials creds,
            String txId,
            String fallbackHash,
            String initialState,
            int pollCount) {
        if ("STATE_CONFIRMED".equalsIgnoreCase(initialState)) {
            return CompletableFuture.completedFuture(
                    new RelayerTransactionResult(true, txId, fallbackHash, "STATE_CONFIRMED", ""));
        }
        if ("STATE_FAILED".equalsIgnoreCase(initialState) || "STATE_INVALID".equalsIgnoreCase(initialState)) {
            return CompletableFuture.completedFuture(
                    new RelayerTransactionResult(false, txId, fallbackHash, initialState, "Relayer rejected transaction"));
        }
        if (pollCount >= maxPolls) {
            return CompletableFuture.completedFuture(
                    new RelayerTransactionResult(false, txId, fallbackHash, "TIMEOUT", "Timed out polling Relayer tx " + txId));
        }

        return CompletableFuture.supplyAsync(() -> null,
                        CompletableFuture.delayedExecutor(pollCount == 0 ? Math.min(250L, pollIntervalMs) : pollIntervalMs,
                                TimeUnit.MILLISECONDS))
                .thenCompose(ignored -> {
                    URI txUri = URI.create(relayerBaseUrl + "/v1/account/transactions/"
                            + URLEncoder.encode(txId, StandardCharsets.UTF_8));
                    HttpRequest req = relayerRequestBuilder(txUri, creds).GET().build();
                    return httpClient.sendAsync(req, HttpResponse.BodyHandlers.ofString());
                })
                .thenCompose(resp -> {
                    if (resp.statusCode() != 200 || resp.body() == null) {
                        return pollTransactionAsync(creds, txId, fallbackHash, "STATE_EXECUTED", pollCount + 1);
                    }
                    try {
                        JsonNode root = objectMapper.readTree(resp.body());
                        JsonNode node = root.isArray() && !root.isEmpty() ? root.get(0) : root;
                        String state = node.path("state").asText("");
                        String hash = node.path("transaction_hash").asText("");
                        if (hash.isEmpty()) {
                            hash = node.path("transactionHash").asText(fallbackHash != null ? fallbackHash : "");
                        }
                        String err = node.path("error_msg").asText("");
                        if ("STATE_CONFIRMED".equalsIgnoreCase(state)) {
                            return CompletableFuture.completedFuture(
                                    new RelayerTransactionResult(true, txId, hash, state, ""));
                        }
                        if ("STATE_FAILED".equalsIgnoreCase(state) || "STATE_INVALID".equalsIgnoreCase(state)) {
                            return CompletableFuture.completedFuture(
                                    new RelayerTransactionResult(false, txId, hash, state, err));
                        }
                        return pollTransactionAsync(creds, txId, hash, state, pollCount + 1);
                    } catch (Exception e) {
                        return pollTransactionAsync(creds, txId, fallbackHash, "STATE_EXECUTED", pollCount + 1);
                    }
                });
    }

    private byte[] serializeSubmitPayload(
            PolymarketCredentials creds,
            List<RelayerCall> calls,
            BigInteger nonce,
            long deadlineSec,
            String signature,
            String metadata) {
        List<Map<String, String>> callMaps = new ArrayList<>(calls.size());
        for (RelayerCall c : calls) {
            Map<String, String> item = new LinkedHashMap<>(4);
            item.put("target", c.target());
            item.put("value", (c.value() != null ? c.value() : BigInteger.ZERO).toString());
            item.put("data", c.dataHex());
            callMaps.add(item);
        }
        Map<String, Object> dwParams = new LinkedHashMap<>(4);
        dwParams.put("depositWallet", creds.makerAddress());
        dwParams.put("deadline", Long.toString(deadlineSec));
        dwParams.put("calls", callMaps);

        Map<String, Object> body = new LinkedHashMap<>(8);
        body.put("type", "WALLET");
        body.put("from", creds.signerAddress());
        body.put("to", DEPOSIT_WALLET_FACTORY);
        body.put("nonce", nonce.toString());
        body.put("signature", signature);
        body.put("metadata", metadata);
        body.put("depositWalletParams", dwParams);

        try {
            return objectMapper.writeValueAsBytes(body);
        } catch (Exception e) {
            throw new IllegalStateException("Failed serializing Relayer payload", e);
        }
    }

    private static HttpRequest.Builder relayerRequestBuilder(URI uri, PolymarketCredentials creds) {
        return HttpRequest.newBuilder()
                .uri(uri)
                .timeout(Duration.ofSeconds(10))
                .header("Accept", "application/json")
                .header("RELAYER_API_KEY", creds.relayerApiKey())
                .header("RELAYER_API_KEY_ADDRESS", creds.signerAddress());
    }

    private PolymarketCredentials resolveRelayerCredentials() {
        PolymarketCredentials creds = this.cachedCredentials;
        if (creds != null) {
            return creds;
        }
        synchronized (this) {
            creds = this.cachedCredentials;
            if (creds != null) {
                return creds;
            }
            creds = secretsResolver.resolveCredentials();
            this.cachedCredentials = creds;
            return creds;
        }
    }

    private PolymarketCredentials requireRelayerCredentials() {
        PolymarketCredentials creds = resolveRelayerCredentials();
        if (!creds.hasRelayerCredentials()) {
            throw new IllegalStateException(
                    "Missing Polymarket Relayer credentials (polymarket.connector.relayer-api-key)");
        }
        return creds;
    }

    private PolymarketEip712Signer requireSigner(PolymarketCredentials creds) {
        PolymarketEip712Signer s = this.cachedSigner;
        if (s != null) {
            return s;
        }
        synchronized (this) {
            s = this.cachedSigner;
            if (s != null) {
                return s;
            }
            s = new PolymarketEip712Signer(creds.signerKeyHex());
            this.cachedSigner = s;
            return s;
        }
    }

    private static byte[] selector4(String fnSig) {
        Keccak.Digest256 digest = new Keccak.Digest256();
        byte[] full = digest.digest(fnSig.getBytes(StandardCharsets.US_ASCII));
        byte[] sel = new byte[4];
        System.arraycopy(full, 0, sel, 0, 4);
        return sel;
    }

    private static byte[] parseBytes32(String hex, String field) {
        if (hex == null) {
            throw new IllegalArgumentException(field + " must not be null");
        }
        String clean = hex.trim();
        if (clean.startsWith("0x") || clean.startsWith("0X")) {
            clean = clean.substring(2);
        }
        if (clean.length() != 64) {
            throw new IllegalArgumentException(field + " must be 32-byte hex (64 hex chars), got " + clean.length());
        }
        return HexFormat.of().parseHex(clean);
    }

    private static byte[] parseAddress20(String hex, String field) {
        if (hex == null) {
            throw new IllegalArgumentException(field + " must not be null");
        }
        String clean = hex.trim();
        if (clean.startsWith("0x") || clean.startsWith("0X")) {
            clean = clean.substring(2);
        }
        if (clean.length() != 40) {
            throw new IllegalArgumentException(field + " must be 20-byte hex (40 hex chars), got " + clean.length());
        }
        return HexFormat.of().parseHex(clean);
    }

    private static void putUint64Word(long val, byte[] dest, int offset) {
        int base = offset + 24;
        dest[base] = (byte) ((val >>> 56) & 0xFFL);
        dest[base + 1] = (byte) ((val >>> 48) & 0xFFL);
        dest[base + 2] = (byte) ((val >>> 40) & 0xFFL);
        dest[base + 3] = (byte) ((val >>> 32) & 0xFFL);
        dest[base + 4] = (byte) ((val >>> 24) & 0xFFL);
        dest[base + 5] = (byte) ((val >>> 16) & 0xFFL);
        dest[base + 6] = (byte) ((val >>> 8) & 0xFFL);
        dest[base + 7] = (byte) (val & 0xFFL);
    }
}
