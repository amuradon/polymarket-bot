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
import java.util.Arrays;
import java.util.Collections;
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
 * {@code DepositWallet} EIP-712 {@code Batch} transactions for mid-candle {@code MERGE}, post-resolution
 * {@code REDEEM}, and on-chain ERC-20 / ERC-1155 trading approvals across both:
 * <ul>
 *   <li><b>Legacy CTF</b>: {@code collateral_adapter} ({@code 0xAdA100Db...}) + {@code ConditionalTokens} ({@code 0x4D97DCd9...})</li>
 *   <li><b>Protocol V2</b>: {@code PROTOCOL_V2_ROUTER} ({@code 0x12121212...}) + {@code PositionManager} ({@code 0x006F54F7...})</li>
 * </ul>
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
    /** Polymarket Protocol V2 ExchangeV3 contract on Polygon Mainnet. */
    public static final String EXCHANGE_V3 = "0xe3333700cA9d93003F00f0F71f8515005F6c00Aa";
    /** Polymarket Protocol V2 Router contract ({@code merge}/{@code redeem}) on Polygon Mainnet. */
    public static final String PROTOCOL_V2_ROUTER = "0x12121212006e4CD160D18e3f00711DA5c3372600";
    /** Polymarket Protocol V2 ERC-1155 PositionManager contract on Polygon Mainnet. */
    public static final String POSITION_MANAGER_V2 = "0x006F54F7f9A22e0000CC2AB60031000000ae9fEF";

    private static final long DEPOSIT_WALLET_DEADLINE_SEC = 600L;
    private static final int MAX_SUBMIT_RETRIES = 6;
    private static final BigInteger MIN_ERC20_ALLOWANCE_THRESHOLD = BigInteger.TEN.pow(18);
    private static final byte[] SELECTOR_MERGE_POSITIONS =
            selector4("mergePositions(address,bytes32,bytes32,uint256[],uint256)");
    private static final byte[] SELECTOR_REDEEM_POSITIONS =
            selector4("redeemPositions(address,bytes32,bytes32,uint256[])");
    private static final byte[] SELECTOR_V2_MERGE =
            selector4("merge(bytes31,uint256)");
    private static final byte[] SELECTOR_V2_REDEEM =
            selector4("redeem(bytes31,uint256,uint256)");
    private static final byte[] SELECTOR_ERC20_APPROVE =
            selector4("approve(address,uint256)");
    private static final byte[] SELECTOR_ERC20_ALLOWANCE =
            selector4("allowance(address,address)");
    private static final byte[] SELECTOR_SET_APPROVAL_FOR_ALL =
            selector4("setApprovalForAll(address,bool)");
    private static final byte[] SELECTOR_IS_APPROVED_FOR_ALL =
            selector4("isApprovedForAll(address,address)");
    private static final byte[] SELECTOR_ERC1155_BALANCE_OF_BATCH =
            selector4("balanceOfBatch(address[],uint256[])");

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
    private final AtomicBoolean v2RouterApproved = new AtomicBoolean(false);
    private final AtomicBoolean v2TradingApprovalsEnsured = new AtomicBoolean(false);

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
     * Checks whether a market uses Polymarket Protocol V2 ({@code PositionManager} + {@code PROTOCOL_V2_ROUTER})
     * rather than legacy Gnosis CTF ({@code ConditionalTokens} + {@code collateral_adapter}).
     *
     * @param conditionId market condition ID ({@code 0x...}, optional)
     * @param yesAssetId  UP/YES outcome token or position ID (optional)
     * @param noAssetId   DOWN/NO outcome token or position ID (optional)
     * @return {@code true} if the market belongs to Protocol V2
     */
    public static boolean isProtocolV2Market(String conditionId, String yesAssetId, String noAssetId) {
        if (PolymarketEip712Signer.isV2PositionId(yesAssetId) || PolymarketEip712Signer.isV2PositionId(noAssetId)) {
            return true;
        }
        if ((yesAssetId == null || yesAssetId.isBlank())
                && (noAssetId == null || noAssetId.isBlank())
                && conditionId != null) {
            String clean = conditionId.trim();
            if (clean.startsWith("0x") || clean.startsWith("0X")) {
                return clean.length() == 64; // 31-byte bytes31 condition ID
            }
        }
        return false;
    }

    /**
     * Asynchronously merges {@code amountMicroShares} balanced {@code UP + DOWN} conditional tokens
     * back into {@code pUSD}, routing automatically between Protocol V2 ({@link #PROTOCOL_V2_ROUTER})
     * and legacy CTF ({@link #COLLATERAL_ADAPTER}).
     *
     * @param conditionId       market condition ID ({@code 0x...})
     * @param yesAssetId        UP/YES outcome token or Protocol V2 {@code positionId}
     * @param noAssetId         DOWN/NO outcome token or Protocol V2 {@code positionId}
     * @param amountMicroShares balanced share amount in micro-units ({@code 1 share = 1_000_000})
     * @return future completing with {@link RelayerTransactionResult}
     */
    public CompletableFuture<RelayerTransactionResult> mergePositionsAsync(
            String conditionId,
            String yesAssetId,
            String noAssetId,
            long amountMicroShares) {
        if (!isProtocolV2Market(conditionId, yesAssetId, noAssetId)) {
            RelayerCall mergeCall = encodeMergePositionsCall(conditionId, amountMicroShares);
            String meta = "Merge " + amountMicroShares + " positions for condition " + conditionId;
            return executeWithApprovalCheckAsync(
                    CONDITIONAL_TOKENS_CTF, COLLATERAL_ADAPTER, collateralAdapterApproved, List.of(mergeCall), meta);
        }

        PolymarketCredentials creds;
        try {
            creds = requireRelayerCredentials();
        } catch (Exception e) {
            return CompletableFuture.failedFuture(e);
        }
        String idForCondition = (yesAssetId != null && !yesAssetId.isBlank())
                ? yesAssetId
                : (noAssetId != null && !noAssetId.isBlank() ? noAssetId : conditionId);
        if (polygonRpcUrl.isEmpty()
                || yesAssetId == null || yesAssetId.isBlank()
                || noAssetId == null || noAssetId.isBlank()) {
            try {
                RelayerCall v2Merge = encodeV2RouterMergeCall(idForCondition, amountMicroShares);
                String meta = "Merge " + amountMicroShares + " V2 positions for condition " + idForCondition;
                return executeWithApprovalCheckAsync(
                        POSITION_MANAGER_V2, PROTOCOL_V2_ROUTER, v2RouterApproved, List.of(v2Merge), meta);
            } catch (Exception e) {
                return CompletableFuture.failedFuture(e);
            }
        }

        return queryErc1155BalanceOfBatchAsync(POSITION_MANAGER_V2, creds.makerAddress(), List.of(yesAssetId, noAssetId))
                .thenCompose(balances -> {
                    long available = balances.get(0).min(balances.get(1))
                            .min(BigInteger.valueOf(Long.MAX_VALUE))
                            .longValueExact();
                    long effectiveAmount = Math.min(amountMicroShares, available);
                    if (effectiveAmount <= 0L) {
                        return CompletableFuture.completedFuture(new RelayerTransactionResult(
                                false, "", "", "NO_BALANCE",
                                "No complementary Protocol V2 position balance to merge on-chain yet"));
                    }
                    RelayerCall v2Merge = encodeV2RouterMergeCall(idForCondition, effectiveAmount);
                    String meta = "Merge " + effectiveAmount + " V2 positions for condition " + idForCondition;
                    return executeWithApprovalCheckAsync(
                            POSITION_MANAGER_V2, PROTOCOL_V2_ROUTER, v2RouterApproved, List.of(v2Merge), meta);
                });
    }

    /**
     * Asynchronously redeems resolved conditional tokens back into {@code pUSD}, routing automatically
     * between Protocol V2 ({@link #PROTOCOL_V2_ROUTER}) and legacy CTF ({@link #COLLATERAL_ADAPTER}).
     *
     * @param conditionId market condition ID ({@code 0x...})
     * @param yesAssetId  UP/YES outcome token or Protocol V2 {@code positionId}
     * @param noAssetId   DOWN/NO outcome token or Protocol V2 {@code positionId}
     * @return future completing with {@link RelayerTransactionResult}
     */
    public CompletableFuture<RelayerTransactionResult> redeemPositionsAsync(
            String conditionId,
            String yesAssetId,
            String noAssetId) {
        if (!isProtocolV2Market(conditionId, yesAssetId, noAssetId)) {
            RelayerCall redeemCall = encodeRedeemPositionsCall(conditionId);
            String meta = "Redeem positions for condition " + conditionId;
            return executeWithApprovalCheckAsync(
                    CONDITIONAL_TOKENS_CTF, COLLATERAL_ADAPTER, collateralAdapterApproved, List.of(redeemCall), meta);
        }

        PolymarketCredentials creds;
        try {
            creds = requireRelayerCredentials();
        } catch (Exception e) {
            return CompletableFuture.failedFuture(e);
        }
        if (polygonRpcUrl.isEmpty()
                || yesAssetId == null || yesAssetId.isBlank()
                || noAssetId == null || noAssetId.isBlank()) {
            return CompletableFuture.completedFuture(new RelayerTransactionResult(
                    false, "", "", "MISSING_RPC_OR_ASSETS",
                    "Protocol V2 redeem requires polygonRpcUrl and both outcome positionIds"));
        }

        String idForCondition = yesAssetId;
        return queryErc1155BalanceOfBatchAsync(POSITION_MANAGER_V2, creds.makerAddress(), List.of(yesAssetId, noAssetId))
                .thenCompose(balances -> {
                    List<RelayerCall> calls = new ArrayList<>(2);
                    for (int outcomeIndex = 0; outcomeIndex < 2; outcomeIndex++) {
                        long bal = balances.get(outcomeIndex)
                                .min(BigInteger.valueOf(Long.MAX_VALUE))
                                .longValueExact();
                        if (bal > 0L) {
                            calls.add(encodeV2RouterRedeemCall(idForCondition, outcomeIndex, bal));
                        }
                    }
                    if (calls.isEmpty()) {
                        return CompletableFuture.completedFuture(new RelayerTransactionResult(
                                false, "", "", "NO_BALANCE",
                                "No Protocol V2 position balance to redeem on-chain yet"));
                    }
                    String meta = "Redeem V2 positions for condition " + idForCondition;
                    return executeWithApprovalCheckAsync(
                            POSITION_MANAGER_V2, PROTOCOL_V2_ROUTER, v2RouterApproved, calls, meta);
                });
    }

    /**
     * Ensures the configured DepositWallet has granted on-chain ERC-20 ({@link #COLLATERAL_TOKEN_PUSD})
     * and ERC-1155 ({@link #POSITION_MANAGER_V2}) approvals to both {@link #EXCHANGE_V3} and
     * {@link #PROTOCOL_V2_ROUTER}, submitting a single gasless Relayer batch if any are missing.
     *
     * @return future completing with {@code true} if a new approval batch was submitted and confirmed,
     * or {@code false} if all approvals were already present (or Relayer/RPC is not configured)
     */
    public CompletableFuture<Boolean> ensureV2TradingApprovalsAsync() {
        if (v2TradingApprovalsEnsured.get() || polygonRpcUrl.isEmpty() || !isConfigured()) {
            return CompletableFuture.completedFuture(false);
        }
        PolymarketCredentials creds = resolveRelayerCredentials();
        String wallet = creds.makerAddress();

        CompletableFuture<BigInteger> pusdExV3 = queryUint256EthCallAsync(
                COLLATERAL_TOKEN_PUSD, encodeErc20AllowanceCalldata(wallet, EXCHANGE_V3));
        CompletableFuture<BigInteger> pusdRouter = queryUint256EthCallAsync(
                COLLATERAL_TOKEN_PUSD, encodeErc20AllowanceCalldata(wallet, PROTOCOL_V2_ROUTER));
        CompletableFuture<Boolean> pmExV3 = queryBoolEthCallAsync(
                POSITION_MANAGER_V2, encodeIsApprovedForAllCalldata(wallet, EXCHANGE_V3));
        CompletableFuture<Boolean> pmRouter = queryBoolEthCallAsync(
                POSITION_MANAGER_V2, encodeIsApprovedForAllCalldata(wallet, PROTOCOL_V2_ROUTER));

        return CompletableFuture.allOf(pusdExV3, pusdRouter, pmExV3, pmRouter)
                .thenCompose(ignored -> {
                    List<RelayerCall> missing = new ArrayList<>(4);
                    if (pusdExV3.join().compareTo(MIN_ERC20_ALLOWANCE_THRESHOLD) < 0) {
                        missing.add(encodeErc20ApproveMaxCall(COLLATERAL_TOKEN_PUSD, EXCHANGE_V3));
                    }
                    if (pusdRouter.join().compareTo(MIN_ERC20_ALLOWANCE_THRESHOLD) < 0) {
                        missing.add(encodeErc20ApproveMaxCall(COLLATERAL_TOKEN_PUSD, PROTOCOL_V2_ROUTER));
                    }
                    if (!Boolean.TRUE.equals(pmExV3.join())) {
                        missing.add(encodeSetApprovalForAllCall(POSITION_MANAGER_V2, EXCHANGE_V3, true));
                    }
                    if (!Boolean.TRUE.equals(pmRouter.join())) {
                        v2RouterApproved.set(false);
                        missing.add(encodeSetApprovalForAllCall(POSITION_MANAGER_V2, PROTOCOL_V2_ROUTER, true));
                    } else {
                        v2RouterApproved.set(true);
                    }
                    if (missing.isEmpty()) {
                        v2TradingApprovalsEnsured.set(true);
                        return CompletableFuture.completedFuture(false);
                    }
                    Log.infof("Submitting %d missing Protocol V2 on-chain trading approval(s) via gasless Relayer",
                            missing.size());
                    return executeBatchAsync(missing, "Approve Polymarket Protocol V2 trading contracts")
                            .thenApply(res -> {
                                if (res != null && res.confirmed()) {
                                    v2RouterApproved.set(true);
                                    v2TradingApprovalsEnsured.set(true);
                                    return true;
                                }
                                throw new IllegalStateException(
                                        "Protocol V2 trading approval batch failed: state="
                                                + (res == null ? "null" : res.state())
                                                + ", txId=" + (res == null ? "" : res.transactionId())
                                                + ", error=" + (res == null ? "null result" : res.errorMessage()));
                            });
                });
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
     * ABI-encodes Protocol V2 Router {@code merge(bytes31,uint256)} targeting {@link #PROTOCOL_V2_ROUTER}.
     *
     * @param conditionOrPositionId 31-byte/32-byte V2 condition ID or decimal V2 {@code positionId}
     * @param amountMicroShares     merge amount in micro-shares ({@code > 0})
     * @return encoded {@link RelayerCall}
     */
    public static RelayerCall encodeV2RouterMergeCall(String conditionOrPositionId, long amountMicroShares) {
        if (amountMicroShares <= 0L) {
            throw new IllegalArgumentException("amountMicroShares must be > 0, got " + amountMicroShares);
        }
        byte[] cond31 = PolymarketEip712Signer.decodeV2ConditionId31(conditionOrPositionId);
        byte[] out = new byte[4 + 2 * 32];
        System.arraycopy(SELECTOR_V2_MERGE, 0, out, 0, 4);
        // word 0: bytes31 right-padded with 1 zero byte
        System.arraycopy(cond31, 0, out, 4, 31);
        // word 1: uint256 amount
        putUint64Word(amountMicroShares, out, 4 + 32);
        return new RelayerCall(PROTOCOL_V2_ROUTER, "0x" + HexFormat.of().formatHex(out));
    }

    /**
     * ABI-encodes Protocol V2 Router {@code redeem(bytes31,uint256,uint256)} targeting {@link #PROTOCOL_V2_ROUTER}.
     *
     * @param conditionOrPositionId 31-byte/32-byte V2 condition ID or decimal V2 {@code positionId}
     * @param outcomeIndex          binary outcome index ({@code 0} = UP/YES, {@code 1} = DOWN/NO)
     * @param amountMicroShares     redeem amount in micro-shares ({@code > 0})
     * @return encoded {@link RelayerCall}
     */
    public static RelayerCall encodeV2RouterRedeemCall(
            String conditionOrPositionId,
            int outcomeIndex,
            long amountMicroShares) {
        if (outcomeIndex != 0 && outcomeIndex != 1) {
            throw new IllegalArgumentException("outcomeIndex must be 0 or 1, got " + outcomeIndex);
        }
        if (amountMicroShares <= 0L) {
            throw new IllegalArgumentException("amountMicroShares must be > 0, got " + amountMicroShares);
        }
        byte[] cond31 = PolymarketEip712Signer.decodeV2ConditionId31(conditionOrPositionId);
        byte[] out = new byte[4 + 3 * 32];
        System.arraycopy(SELECTOR_V2_REDEEM, 0, out, 0, 4);
        // word 0: bytes31 right-padded with 1 zero byte
        System.arraycopy(cond31, 0, out, 4, 31);
        // word 1: uint256 outcomeIndex
        putUint64Word(outcomeIndex, out, 4 + 32);
        // word 2: uint256 amount
        putUint64Word(amountMicroShares, out, 4 + 64);
        return new RelayerCall(PROTOCOL_V2_ROUTER, "0x" + HexFormat.of().formatHex(out));
    }

    /**
     * ABI-encodes ERC-20 {@code approve(address,uint256)} with {@code MAX_UINT256}.
     *
     * @param tokenAddress   ERC-20 contract address (e.g. {@link #COLLATERAL_TOKEN_PUSD})
     * @param spenderAddress spender contract address
     * @return encoded {@link RelayerCall}
     */
    public static RelayerCall encodeErc20ApproveMaxCall(String tokenAddress, String spenderAddress) {
        byte[] spender20 = parseAddress20(spenderAddress, "spenderAddress");
        byte[] out = new byte[4 + 2 * 32];
        System.arraycopy(SELECTOR_ERC20_APPROVE, 0, out, 0, 4);
        System.arraycopy(spender20, 0, out, 4 + 12, 20);
        Arrays.fill(out, 4 + 32, 4 + 64, (byte) 0xFF);
        return new RelayerCall(
                PolymarketEip712Signer.toEip55ChecksumAddress(tokenAddress),
                "0x" + HexFormat.of().formatHex(out));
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
        return encodeTwoAddressCalldata(
                SELECTOR_IS_APPROVED_FOR_ALL, ownerAddress, "ownerAddress", operatorAddress, "operatorAddress");
    }

    /**
     * ABI-encodes ERC-20 {@code allowance(address,address)} calldata for JSON-RPC {@code eth_call}.
     *
     * @param ownerAddress   token owner address
     * @param spenderAddress spender address
     * @return {@code 0x}-prefixed calldata
     */
    public static String encodeErc20AllowanceCalldata(String ownerAddress, String spenderAddress) {
        return encodeTwoAddressCalldata(
                SELECTOR_ERC20_ALLOWANCE, ownerAddress, "ownerAddress", spenderAddress, "spenderAddress");
    }

    /**
     * ABI-encodes ERC-1155 {@code balanceOfBatch(address[],uint256[])} calldata targeting a single {@code ownerAddress}.
     *
     * @param ownerAddress token holder address
     * @param assetIds     non-empty list of decimal or {@code 0x}-hex uint256 asset IDs
     * @return {@code 0x}-prefixed calldata
     */
    public static String encodeErc1155BalanceOfBatchCalldata(String ownerAddress, List<String> assetIds) {
        if (assetIds == null || assetIds.isEmpty()) {
            throw new IllegalArgumentException("assetIds must be non-empty");
        }
        byte[] owner20 = parseAddress20(ownerAddress, "ownerAddress");
        int count = assetIds.size();
        long ownersOffset = 64L;
        long idsOffset = ownersOffset + 32L + (count * 32L);
        int totalWords = 2 + (1 + count) + (1 + count);
        byte[] out = new byte[4 + totalWords * 32];
        System.arraycopy(SELECTOR_ERC1155_BALANCE_OF_BATCH, 0, out, 0, 4);
        putUint64Word(ownersOffset, out, 4);
        putUint64Word(idsOffset, out, 4 + 32);

        int ownersLenPos = 4 + (int) ownersOffset;
        putUint64Word(count, out, ownersLenPos);
        for (int i = 0; i < count; i++) {
            System.arraycopy(owner20, 0, out, ownersLenPos + 32 + (i * 32) + 12, 20);
        }

        int idsLenPos = 4 + (int) idsOffset;
        putUint64Word(count, out, idsLenPos);
        for (int i = 0; i < count; i++) {
            putUint256DecimalOrHex(assetIds.get(i), out, idsLenPos + 32 + (i * 32));
        }
        return "0x" + HexFormat.of().formatHex(out);
    }

    /**
     * Decodes an ABI-encoded {@code uint256[]} return payload from {@code balanceOfBatch}.
     *
     * @param hexResult {@code 0x}-prefixed hex return data
     * @return decoded list of unsigned {@link BigInteger} values
     */
    public static List<BigInteger> decodeUint256ArrayResult(String hexResult) {
        if (hexResult == null || !hexResult.startsWith("0x") || hexResult.length() < 2 + 128) {
            throw new IllegalStateException("Malformed uint256[] RPC return data: " + hexResult);
        }
        byte[] raw = HexFormat.of().parseHex(hexResult.substring(2));
        if (raw.length < 64) {
            throw new IllegalStateException("Truncated uint256[] RPC return data");
        }
        int arrayOffset = readUint256(raw, 0).intValueExact();
        int len = readUint256(raw, arrayOffset).intValueExact();
        int elementsStart = arrayOffset + 32;
        if (raw.length < elementsStart + (len * 32)) {
            throw new IllegalStateException("Truncated uint256[] elements in RPC return data");
        }
        List<BigInteger> values = new ArrayList<>(len);
        for (int i = 0; i < len; i++) {
            values.add(readUint256(raw, elementsStart + (i * 32)));
        }
        return Collections.unmodifiableList(values);
    }

    private CompletableFuture<RelayerTransactionResult> executeWithApprovalCheckAsync(
            String erc1155TokenAddress,
            String operatorAddress,
            AtomicBoolean approvedCacheFlag,
            List<RelayerCall> primaryCalls,
            String metadata) {
        PolymarketCredentials creds;
        try {
            creds = requireRelayerCredentials();
        } catch (Exception e) {
            return CompletableFuture.failedFuture(e);
        }
        return resolveCallsWithOptionalApprovalAsync(
                creds, erc1155TokenAddress, operatorAddress, approvedCacheFlag, primaryCalls)
                .thenCompose(calls -> executeBatchAsync(calls, metadata))
                .whenComplete((res, ex) -> {
                    if (ex == null && res != null && res.confirmed()) {
                        approvedCacheFlag.set(true);
                    }
                });
    }

    private CompletableFuture<List<RelayerCall>> resolveCallsWithOptionalApprovalAsync(
            PolymarketCredentials creds,
            String erc1155TokenAddress,
            String operatorAddress,
            AtomicBoolean approvedCacheFlag,
            List<RelayerCall> primaryCalls) {
        if (approvedCacheFlag.get() || polygonRpcUrl.isEmpty()) {
            return CompletableFuture.completedFuture(primaryCalls);
        }
        String calldata = encodeIsApprovedForAllCalldata(creds.makerAddress(), operatorAddress);
        return sendEthCallHexAsync(erc1155TokenAddress, calldata)
                .handle((resultHex, ex) -> {
                    if (ex == null && resultHex != null && resultHex.length() >= 66) {
                        boolean approved = new BigInteger(resultHex.substring(2), 16).signum() > 0;
                        if (approved) {
                            approvedCacheFlag.set(true);
                            return primaryCalls;
                        }
                        Log.infof("ERC-1155 approval %s -> %s missing on DepositWallet; prepending setApprovalForAll in gasless Batch",
                                erc1155TokenAddress, operatorAddress);
                        List<RelayerCall> withApprove = new ArrayList<>(1 + primaryCalls.size());
                        withApprove.add(encodeSetApprovalForAllCall(erc1155TokenAddress, operatorAddress, true));
                        withApprove.addAll(primaryCalls);
                        return Collections.unmodifiableList(withApprove);
                    }
                    return primaryCalls;
                });
    }

    private CompletableFuture<List<BigInteger>> queryErc1155BalanceOfBatchAsync(
            String tokenAddress,
            String ownerAddress,
            List<String> assetIds) {
        String calldata = encodeErc1155BalanceOfBatchCalldata(ownerAddress, assetIds);
        return sendEthCallHexAsync(tokenAddress, calldata)
                .thenApply(PolymarketRelayerClient::decodeUint256ArrayResult);
    }

    private CompletableFuture<BigInteger> queryUint256EthCallAsync(String contractAddress, String calldata) {
        return sendEthCallHexAsync(contractAddress, calldata)
                .thenApply(resultHex -> {
                    if (resultHex == null || resultHex.length() < 66) {
                        throw new IllegalStateException("Malformed uint256 RPC return data: " + resultHex);
                    }
                    return new BigInteger(resultHex.substring(2, 66), 16);
                });
    }

    private CompletableFuture<Boolean> queryBoolEthCallAsync(String contractAddress, String calldata) {
        return queryUint256EthCallAsync(contractAddress, calldata).thenApply(v -> v.signum() > 0);
    }

    private CompletableFuture<String> sendEthCallHexAsync(String toAddress, String calldata) {
        Map<String, Object> rpcReq = Map.of(
                "jsonrpc", "2.0",
                "id", 1,
                "method", "eth_call",
                "params", List.of(Map.of("to", toAddress, "data", calldata), "latest")
        );
        byte[] reqBytes;
        try {
            reqBytes = objectMapper.writeValueAsBytes(rpcReq);
        } catch (Exception e) {
            return CompletableFuture.failedFuture(e);
        }
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(polygonRpcUrl))
                .timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(reqBytes))
                .build();
        return httpClient.sendAsync(req, HttpResponse.BodyHandlers.ofString())
                .thenApply(resp -> {
                    if (resp.statusCode() != 200 || resp.body() == null) {
                        throw new IllegalStateException("Polygon RPC HTTP " + resp.statusCode());
                    }
                    try {
                        JsonNode root = objectMapper.readTree(resp.body());
                        JsonNode errNode = root.get("error");
                        if (errNode != null && !errNode.isNull()) {
                            throw new IllegalStateException("Polygon RPC error: " + errNode.toString());
                        }
                        return root.path("result").asText("");
                    } catch (RuntimeException re) {
                        throw re;
                    } catch (Exception e) {
                        throw new IllegalStateException("Failed parsing Polygon RPC response", e);
                    }
                });
    }

    private static String encodeTwoAddressCalldata(
            byte[] selector,
            String firstAddr,
            String firstField,
            String secondAddr,
            String secondField) {
        byte[] first20 = parseAddress20(firstAddr, firstField);
        byte[] second20 = parseAddress20(secondAddr, secondField);
        byte[] out = new byte[4 + 2 * 32];
        System.arraycopy(selector, 0, out, 0, 4);
        System.arraycopy(first20, 0, out, 4 + 12, 20);
        System.arraycopy(second20, 0, out, 4 + 32 + 12, 20);
        return "0x" + HexFormat.of().formatHex(out);
    }

    private static void putUint256DecimalOrHex(String valueStr, byte[] dest, int offset) {
        if (valueStr == null || valueStr.isBlank()) {
            throw new IllegalArgumentException("uint256 assetId must not be blank");
        }
        String clean = valueStr.trim();
        BigInteger val = (clean.startsWith("0x") || clean.startsWith("0X"))
                ? new BigInteger(clean.substring(2), 16)
                : new BigInteger(clean, 10);
        if (val.signum() < 0) {
            throw new IllegalArgumentException("uint256 cannot be negative: " + valueStr);
        }
        byte[] raw = val.toByteArray();
        if (raw.length == 33 && raw[0] == 0) {
            System.arraycopy(raw, 1, dest, offset, 32);
        } else if (raw.length <= 32) {
            System.arraycopy(raw, 0, dest, offset + (32 - raw.length), raw.length);
        } else {
            throw new IllegalArgumentException("uint256 overflows 32 bytes: " + valueStr);
        }
    }

    private static BigInteger readUint256(byte[] buf, int offset) {
        if (offset < 0 || offset + 32 > buf.length) {
            throw new IllegalStateException("Out-of-bounds uint256 offset: " + offset);
        }
        byte[] slice = new byte[32];
        System.arraycopy(buf, offset, slice, 0, 32);
        return new BigInteger(1, slice);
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
