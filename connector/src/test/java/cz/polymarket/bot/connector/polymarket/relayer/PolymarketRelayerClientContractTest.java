package cz.polymarket.bot.connector.polymarket.relayer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import cz.polymarket.bot.connector.polymarket.auth.PolymarketSecretsResolver;
import cz.polymarket.bot.connector.polymarket.clob.PolymarketEip712Signer;
import io.vertx.core.Vertx;
import io.vertx.core.http.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Contract tests for {@link PolymarketRelayerClient} and {@link PolymarketEip712Signer#signDepositWalletBatch}.
 */
class PolymarketRelayerClientContractTest {

    private static final String TEST_PRIVATE_KEY =
            "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";
    private static final String TEST_SIGNER_EOA =
            "0x2c7536E3605D9C16a7a3D7b1898e529396a65c23";
    private static final String TEST_RELAYER_KEY = "relayer-live-key-001";
    private static final String TEST_CONDITION_ID =
            "0xabcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789";
    private static final String TEST_CTF_YES =
            "100885549506856203411133717430816201540241829528439305131467520579115934905067";
    private static final String TEST_CTF_NO =
            "100885549506856203411133717430816201540241829528439305131467520579115934905068";
    private static final String TEST_V2_COND31_HEX =
            "0135f08f990fbcf81d994d8dbbe5a3f4770000000000000000000000000000";
    private static final String TEST_V2_POS_UP = new BigInteger(TEST_V2_COND31_HEX + "00", 16).toString(10);
    private static final String TEST_V2_POS_DOWN = new BigInteger(TEST_V2_COND31_HEX + "01", 16).toString(10);

    private Vertx vertx;
    private HttpServer server;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @BeforeEach
    void setUp() {
        vertx = Vertx.vertx();
    }

    @AfterEach
    void tearDown() throws Exception {
        if (server != null) {
            server.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
        if (vertx != null) {
            vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void shouldEncodeMergeAndRedeemCalldataTargetingCollateralAdapterWithPusd() {
        RelayerCall merge = PolymarketRelayerClient.encodeMergePositionsCall(TEST_CONDITION_ID, 5_000_000L);
        assertThat(merge.target()).isEqualTo(PolymarketRelayerClient.COLLATERAL_ADAPTER);
        assertThat(merge.value()).isEqualTo(BigInteger.ZERO);
        // 4-byte selector + 8 * 32-byte words = 260 bytes = "0x" + 520 hex chars
        assertThat(merge.dataHex()).startsWith("0x").hasSize(2 + 520);
        // Word 0 contains pUSD lowercase hex address
        assertThat(merge.dataHex().toLowerCase())
                .contains(PolymarketRelayerClient.COLLATERAL_TOKEN_PUSD.substring(2).toLowerCase())
                .contains(TEST_CONDITION_ID.substring(2).toLowerCase());

        RelayerCall redeem = PolymarketRelayerClient.encodeRedeemPositionsCall(TEST_CONDITION_ID);
        assertThat(redeem.target()).isEqualTo(PolymarketRelayerClient.COLLATERAL_ADAPTER);
        // 4-byte selector + 7 * 32-byte words = 228 bytes = "0x" + 456 hex chars
        assertThat(redeem.dataHex()).startsWith("0x").hasSize(2 + 456);
        assertThat(redeem.dataHex().toLowerCase())
                .contains(PolymarketRelayerClient.COLLATERAL_TOKEN_PUSD.substring(2).toLowerCase())
                .contains(TEST_CONDITION_ID.substring(2).toLowerCase());
    }

    @Test
    void shouldDistinguishOwnerAndSessionKeyDepositWalletBatchSignatures() {
        PolymarketEip712Signer signer = new PolymarketEip712Signer(TEST_PRIVATE_KEY);
        String ownerBeaconWallet = PolymarketEip712Signer.deriveBeaconDepositWalletAddress(TEST_SIGNER_EOA);
        String ownerUupsWallet = PolymarketEip712Signer.deriveUupsDepositWalletAddress(TEST_SIGNER_EOA);
        String nonDerivedWallet = "0x70997970C51812dc3A010C7d01b50e0d17dc79C8";

        assertThat(PolymarketEip712Signer.isDepositWalletOwner(TEST_SIGNER_EOA, ownerBeaconWallet)).isTrue();
        assertThat(PolymarketEip712Signer.isDepositWalletOwner(TEST_SIGNER_EOA, ownerUupsWallet)).isTrue();
        assertThat(PolymarketEip712Signer.isDepositWalletOwner(TEST_SIGNER_EOA, nonDerivedWallet)).isFalse();
        assertThat(ownerBeaconWallet).isEqualTo("0xd2C50736787e5eeefA6c2E81496AE56d51D6b7B1");
        assertThat(ownerUupsWallet).isEqualTo("0xfd5041047Be8C192C725A66228F141196Fa3cF9C");

        List<RelayerCall> calls = List.of(PolymarketRelayerClient.encodeRedeemPositionsCall(TEST_CONDITION_ID));
        String ownerSig = signer.signDepositWalletBatch(ownerBeaconWallet, calls, BigInteger.valueOf(7L), 1_800_000_000L);
        // Exact byte-for-byte match with official Polymarket Python SDK (wallet.py + deposit_wallet.py)
        assertThat(ownerSig).isEqualTo(
                "0x2e395e1c5859750f847af45361ba5a62744625e42788e7b30918d4ef6618b9da"
                        + "0a5a5c7cf22234ee4fba8c7fc51930a2d5ce98acb4409a89bd1578e5c12188c31b");

        String sessionSig = signer.signDepositWalletBatch(nonDerivedWallet, calls, BigInteger.valueOf(7L), 1_800_000_000L);
        // SESSION_KEY wrapped signature: 256 bytes = "0x" + 512 hex chars matching official wallet.py
        assertThat(sessionSig).isEqualTo(
                "0x0000000000000000000000002c7536e3605d9c16a7a3d7b1898e529396a65c23"
                        + "0000000000000000000000000000000000000000000000000000000000000000"
                        + "0000000000000000000000000000000000000000000000000000000000000060"
                        + "0000000000000000000000000000000000000000000000000000000000000041"
                        + "fbb993323999acc9530ebbb879e8e08976b7b0fddfcef3d2a27b6e17f6443e6b"
                        + "56e0d2d0fa2a5cdc5bc988a62ea228d2a20c9bfc8dd8f2be511755f2c22c6674"
                        + "1b00000000000000000000000000000000000000000000000000000000000000"
                        + "6492649264926492649264926492649264926492649264926492649264926492");
    }

    @Test
    void shouldPrependSetApprovalForAllRecoverFromNonceMismatchAndPollUntilConfirmed() throws Exception {
        String beaconWallet = PolymarketEip712Signer.deriveBeaconDepositWalletAddress(TEST_SIGNER_EOA);
        List<JsonNode> submittedPayloads = new CopyOnWriteArrayList<>();
        AtomicInteger pollCalls = new AtomicInteger(0);
        AtomicBoolean sentStaleNonceMismatch = new AtomicBoolean(false);

        server = vertx.createHttpServer().requestHandler(req -> req.bodyHandler(buf -> {
            String path = req.path();
            String body = buf.toString(StandardCharsets.UTF_8);

            if ("POST".equals(req.method().name()) && "/rpc".equals(path)) {
                // Return false (0x00..00) for isApprovedForAll so client prepends setApprovalForAll
                req.response().putHeader("Content-Type", "application/json")
                        .end("{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":\"0x0000000000000000000000000000000000000000000000000000000000000000\"}");
                return;
            }

            // Every Relayer endpoint must include RELAYER_API_KEY and RELAYER_API_KEY_ADDRESS
            assertThat(req.getHeader("RELAYER_API_KEY")).isEqualTo(TEST_RELAYER_KEY);
            assertThat(req.getHeader("RELAYER_API_KEY_ADDRESS")).isEqualTo(TEST_SIGNER_EOA);

            if ("GET".equals(req.method().name()) && "/v1/account/transactions/params".equals(path)) {
                req.response().putHeader("Content-Type", "application/json")
                        .end("{\"address\":\"%s\",\"nonce\":\"4\"}".formatted(TEST_SIGNER_EOA));
            } else if ("POST".equals(req.method().name()) && "/submit".equals(path)) {
                try {
                    JsonNode payload = objectMapper.readTree(body);
                    submittedPayloads.add(payload);
                    if (sentStaleNonceMismatch.compareAndSet(false, true)) {
                        req.response().setStatusCode(400).putHeader("Content-Type", "application/json")
                                .end("{\"error\":\"batch nonce 4 does not match on-chain nonce 7\"}");
                    } else {
                        req.response().putHeader("Content-Type", "application/json")
                                .end("{\"state\":\"STATE_NEW\",\"transactionID\":\"tx-relayer-99\",\"transactionHash\":\"\"}");
                    }
                } catch (Exception e) {
                    req.response().setStatusCode(500).end(e.getMessage());
                }
            } else if ("GET".equals(req.method().name()) && path.startsWith("/v1/account/transactions/")) {
                int c = pollCalls.incrementAndGet();
                if (c == 1) {
                    req.response().putHeader("Content-Type", "application/json")
                            .end("{\"state\":\"STATE_MINED\",\"transaction_id\":\"tx-relayer-99\",\"transaction_hash\":\"0xdeadbeef\"}");
                } else {
                    req.response().putHeader("Content-Type", "application/json")
                            .end("{\"state\":\"STATE_CONFIRMED\",\"transaction_id\":\"tx-relayer-99\",\"transaction_hash\":\"0xdeadbeef\"}");
                }
            } else {
                req.response().setStatusCode(404).end();
            }
        }));

        int port = server.listen(0).toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS).actualPort();
        PolymarketSecretsResolver resolver = new PolymarketSecretsResolver(
                Optional.of(TEST_PRIVATE_KEY),
                Optional.of("api-key-1"),
                Optional.of("passphrase-1"),
                Optional.of("c2VjcmV0X2tleV9mb3JfdGVzdGluZ19wb2x5bWFya2V0X2htYWM="),
                Optional.of(beaconWallet),
                Optional.of(TEST_SIGNER_EOA),
                Optional.of(TEST_RELAYER_KEY)
        );
        PolymarketRelayerClient client = new PolymarketRelayerClient(
                "http://localhost:" + port,
                "http://localhost:" + port + "/rpc",
                HttpClient.newHttpClient(),
                objectMapper,
                resolver,
                30L,
                10
        );

        RelayerTransactionResult mergeRes = client.mergePositionsAsync(
                        TEST_CONDITION_ID, TEST_CTF_YES, TEST_CTF_NO, 5_000_000L)
                .get(5, TimeUnit.SECONDS);

        assertThat(mergeRes.confirmed()).isTrue();
        assertThat(mergeRes.transactionId()).isEqualTo("tx-relayer-99");
        assertThat(mergeRes.transactionHash()).isEqualTo("0xdeadbeef");
        assertThat(submittedPayloads).hasSize(2);
        assertThat(submittedPayloads.get(0).path("nonce").asText()).isEqualTo("4");
        assertThat(submittedPayloads.get(1).path("nonce").asText()).isEqualTo("7");
        assertThat(submittedPayloads.get(1).path("type").asText()).isEqualTo("WALLET");
        assertThat(submittedPayloads.get(1).path("to").asText())
                .isEqualTo(PolymarketRelayerClient.DEPOSIT_WALLET_FACTORY);

        // Batch must contain [setApprovalForAll(CTF -> COLLATERAL_ADAPTER), mergePositions(COLLATERAL_ADAPTER)]
        JsonNode callsArr = submittedPayloads.get(1).path("depositWalletParams").path("calls");
        assertThat(callsArr.size()).isEqualTo(2);
        assertThat(callsArr.get(0).path("target").asText()).isEqualTo(PolymarketRelayerClient.CONDITIONAL_TOKENS_CTF);
        assertThat(callsArr.get(1).path("target").asText()).isEqualTo(PolymarketRelayerClient.COLLATERAL_ADAPTER);
    }

    @Test
    void shouldEncodeAndExecuteProtocolV2MergeRedeemAndApprovalsViaRouter() throws Exception {
        assertThat(PolymarketRelayerClient.isProtocolV2Market("0x" + TEST_V2_COND31_HEX + "00", TEST_V2_POS_UP, TEST_V2_POS_DOWN))
                .isTrue();
        assertThat(PolymarketRelayerClient.isProtocolV2Market(TEST_CONDITION_ID, TEST_CTF_YES, TEST_CTF_NO))
                .isFalse();

        RelayerCall v2MergeCall = PolymarketRelayerClient.encodeV2RouterMergeCall(TEST_V2_POS_UP, 5_000_000L);
        assertThat(v2MergeCall.target()).isEqualTo(PolymarketRelayerClient.PROTOCOL_V2_ROUTER);
        assertThat(v2MergeCall.dataHex()).startsWith("0x5b63685e" + TEST_V2_COND31_HEX + "00");
        assertThat(v2MergeCall.dataHex()).hasSize(2 + (4 + 2 * 32) * 2);

        RelayerCall v2RedeemCall = PolymarketRelayerClient.encodeV2RouterRedeemCall(TEST_V2_POS_DOWN, 1, 7_500_000L);
        assertThat(v2RedeemCall.target()).isEqualTo(PolymarketRelayerClient.PROTOCOL_V2_ROUTER);
        assertThat(v2RedeemCall.dataHex()).startsWith("0xd217a3cc" + TEST_V2_COND31_HEX + "00");
        assertThat(v2RedeemCall.dataHex()).hasSize(2 + (4 + 3 * 32) * 2);

        String beaconWallet = PolymarketEip712Signer.deriveBeaconDepositWalletAddress(TEST_SIGNER_EOA);
        List<JsonNode> submittedPayloads = new CopyOnWriteArrayList<>();
        AtomicBoolean approvedV2OnChain = new AtomicBoolean(false);
        AtomicBoolean failNextSubmit = new AtomicBoolean(true);
        AtomicInteger nonceCounter = new AtomicInteger(10);

        server = vertx.createHttpServer().requestHandler(req -> req.bodyHandler(buf -> {
            String path = req.path();
            String body = buf.toString(StandardCharsets.UTF_8);

            if ("POST".equals(req.method().name()) && "/rpc".equals(path)) {
                try {
                    JsonNode rpc = objectMapper.readTree(body);
                    String to = rpc.path("params").get(0).path("to").asText("").toLowerCase();
                    String data = rpc.path("params").get(0).path("data").asText("").toLowerCase();
                    String resultHex;
                    if (data.startsWith("0x4e1273f4")) {
                        assertThat(to).isEqualTo(PolymarketRelayerClient.POSITION_MANAGER_V2.toLowerCase());
                        // balanceOfBatch: UP = 6_000_000 (0x5b8d80), DOWN = 4_000_000 (0x3d0900)
                        resultHex = "0x"
                                + "0000000000000000000000000000000000000000000000000000000000000020"
                                + "0000000000000000000000000000000000000000000000000000000000000002"
                                + "00000000000000000000000000000000000000000000000000000000005b8d80"
                                + "00000000000000000000000000000000000000000000000000000000003d0900";
                    } else if (data.startsWith("0xdd62ed3e")) {
                        assertThat(to).isEqualTo(PolymarketRelayerClient.COLLATERAL_TOKEN_PUSD.toLowerCase());
                        // allowance(pUSD, spender) -> 0 before approval, MAX after
                        resultHex = approvedV2OnChain.get()
                                ? "0xffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
                                : "0x0000000000000000000000000000000000000000000000000000000000000000";
                    } else if (data.startsWith("0xe985e9c5")) {
                        assertThat(to).isEqualTo(PolymarketRelayerClient.POSITION_MANAGER_V2.toLowerCase());
                        // isApprovedForAll -> false before approval, true after
                        resultHex = approvedV2OnChain.get()
                                ? "0x0000000000000000000000000000000000000000000000000000000000000001"
                                : "0x0000000000000000000000000000000000000000000000000000000000000000";
                    } else {
                        resultHex = "0x0000000000000000000000000000000000000000000000000000000000000000";
                    }
                    req.response().putHeader("Content-Type", "application/json")
                            .end("{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":\"" + resultHex + "\"}");
                } catch (Exception e) {
                    req.response().setStatusCode(500).end(e.getMessage());
                }
                return;
            }

            if ("GET".equals(req.method().name()) && "/v1/account/transactions/params".equals(path)) {
                req.response().putHeader("Content-Type", "application/json")
                        .end("{\"address\":\"%s\",\"nonce\":\"%d\"}".formatted(TEST_SIGNER_EOA, nonceCounter.getAndIncrement()));
            } else if ("POST".equals(req.method().name()) && "/submit".equals(path)) {
                try {
                    submittedPayloads.add(objectMapper.readTree(body));
                    if (failNextSubmit.compareAndSet(true, false)) {
                        req.response().putHeader("Content-Type", "application/json")
                                .end("{\"state\":\"STATE_FAILED\",\"transactionID\":\"tx-v2-fail\",\"error\":\"simulated revert\"}");
                        return;
                    }
                    approvedV2OnChain.set(true);
                    req.response().putHeader("Content-Type", "application/json")
                            .end("{\"state\":\"STATE_CONFIRMED\",\"transactionID\":\"tx-v2-1\",\"transactionHash\":\"0xbeef1234\"}");
                } catch (Exception e) {
                    req.response().setStatusCode(500).end(e.getMessage());
                }
            } else {
                req.response().setStatusCode(404).end();
            }
        }));

        int port = server.listen(0).toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS).actualPort();
        PolymarketSecretsResolver resolver = new PolymarketSecretsResolver(
                Optional.of(TEST_PRIVATE_KEY),
                Optional.of("api-key-1"),
                Optional.of("passphrase-1"),
                Optional.of("c2VjcmV0X2tleV9mb3JfdGVzdGluZ19wb2x5bWFya2V0X2htYWM="),
                Optional.of(beaconWallet),
                Optional.of(TEST_SIGNER_EOA),
                Optional.of(TEST_RELAYER_KEY)
        );
        PolymarketRelayerClient client = new PolymarketRelayerClient(
                "http://localhost:" + port,
                "http://localhost:" + port + "/rpc",
                HttpClient.newHttpClient(),
                objectMapper,
                resolver,
                30L,
                10
        );

        // 1. ensureV2TradingApprovalsAsync fails fast on STATE_FAILED (allowing retry) and then confirms all 4 approvals
        assertThatThrownBy(() -> client.ensureV2TradingApprovalsAsync().get(5, TimeUnit.SECONDS))
                .hasMessageContaining("STATE_FAILED");
        assertThat(client.ensureV2TradingApprovalsAsync().get(5, TimeUnit.SECONDS)).isTrue();
        assertThat(client.ensureV2TradingApprovalsAsync().get(5, TimeUnit.SECONDS)).isFalse();
        assertThat(submittedPayloads).hasSize(2);
        assertThat(submittedPayloads.get(1).path("depositWalletParams").path("calls").size()).isEqualTo(4);

        // 2. Protocol V2 merge clamps 10_000_000 request down to min(6M, 4M) = 4_000_000 and calls PROTOCOL_V2_ROUTER
        RelayerTransactionResult v2MergeRes = client.mergePositionsAsync(
                        "0x" + TEST_V2_COND31_HEX + "00", TEST_V2_POS_UP, TEST_V2_POS_DOWN, 10_000_000L)
                .get(5, TimeUnit.SECONDS);
        assertThat(v2MergeRes.confirmed()).isTrue();
        JsonNode mergeCallNode = submittedPayloads.get(2).path("depositWalletParams").path("calls").get(0);
        assertThat(mergeCallNode.path("target").asText()).isEqualTo(PolymarketRelayerClient.PROTOCOL_V2_ROUTER);
        assertThat(mergeCallNode.path("data").asText())
                .isEqualTo(PolymarketRelayerClient.encodeV2RouterMergeCall(TEST_V2_POS_UP, 4_000_000L).dataHex());

        // 3. Protocol V2 redeem encodes both non-zero outcomes (0 -> 6M, 1 -> 4M)
        RelayerTransactionResult v2RedeemRes = client.redeemPositionsAsync(
                        "0x" + TEST_V2_COND31_HEX + "00", TEST_V2_POS_UP, TEST_V2_POS_DOWN)
                .get(5, TimeUnit.SECONDS);
        assertThat(v2RedeemRes.confirmed()).isTrue();
        JsonNode redeemCalls = submittedPayloads.get(3).path("depositWalletParams").path("calls");
        assertThat(redeemCalls.size()).isEqualTo(2);
        assertThat(redeemCalls.get(0).path("data").asText())
                .isEqualTo(PolymarketRelayerClient.encodeV2RouterRedeemCall(TEST_V2_POS_UP, 0, 6_000_000L).dataHex());
        assertThat(redeemCalls.get(1).path("data").asText())
                .isEqualTo(PolymarketRelayerClient.encodeV2RouterRedeemCall(TEST_V2_POS_UP, 1, 4_000_000L).dataHex());
    }
}
