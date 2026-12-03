package cz.polymarket.bot.connector.polymarket.clob;

import cz.polymarket.bot.connector.polymarket.relayer.RelayerCall;
import org.bouncycastle.asn1.sec.SECNamedCurves;
import org.bouncycastle.asn1.x9.X9ECParameters;
import org.bouncycastle.crypto.digests.SHA256Digest;
import org.bouncycastle.crypto.params.ECDomainParameters;
import org.bouncycastle.crypto.signers.HMacDSAKCalculator;
import org.bouncycastle.jcajce.provider.digest.Keccak;
import org.bouncycastle.math.ec.ECPoint;
import org.bouncycastle.math.ec.FixedPointCombMultiplier;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Cryptographic EIP-712 + EIP-1271 Deposit Wallet ({@code signatureType = 3}) order and Relayer signer
 * for the Polymarket CTF Exchange (V2 {@code 0xE11118...} &amp; Protocol V2 ExchangeV3 {@code 0xe33337...})
 * on Polygon Mainnet ({@code chainId = 137}).
 * <p>
 * Produces deterministic RFC 6979 recoverable {@code secp256k1} signatures with the 252-byte
 * EIP-1271 {@code TypedDataSign} DepositWallet trailer (317 bytes for direct {@code OWNER} keys,
 * or 480 bytes with the {@code 0x6492...} {@code SESSION_KEY} envelope when the configured EOA
 * is a delegated session signer rather than the CREATE2 wallet owner).
 */
public final class PolymarketEip712Signer {

    /** Polygon Mainnet chain ID (137). */
    public static final long POLYGON_CHAIN_ID = 137L;

    /** Legacy Polymarket CTF Exchange v2 verifying contract on Polygon Mainnet. */
    public static final String POLYMARKET_CTF_EXCHANGE_ADDR = "0xE111180000d2663C0091e4f400237545B87B996B";

    /** Polymarket Protocol V2 ExchangeV3 verifying contract on Polygon Mainnet. */
    public static final String POLYMARKET_EXCHANGE_V3_ADDR = "0xe3333700cA9d93003F00f0F71f8515005F6c00Aa";

    /** Polymarket CTF Exchange EIP-712 protocol name. */
    public static final String PROTOCOL_NAME = "Polymarket CTF Exchange";

    /** Polymarket CTF Exchange v2 EIP-712 protocol version. */
    public static final String PROTOCOL_VERSION = "2";

    /** Polymarket ExchangeV3 (Protocol V2) EIP-712 protocol version. */
    public static final String PROTOCOL_VERSION_V3 = "3";

    /** 32-byte zero hex string used for {@code metadata} and {@code builder}. */
    public static final String BYTES32_ZERO = "0x0000000000000000000000000000000000000000000000000000000000000000";

    /** Polymarket Deposit Wallet EIP-1271 signature type (3). */
    public static final int POLYMARKET_SIGNATURE_TYPE_1271 = 3;

    /** Minimum marketable BUY order size on Polymarket (5 shares). */
    public static final long MIN_BUY_SHARES = 5L;

    /** Minimum marketable BUY order notional on Polymarket ($1.00 = 1,000,000 micro-USDC). */
    public static final long MIN_BUY_USDC_MICRO = 1_000_000L;

    /** Canonical EIP-712 {@code Order} struct type string (186 ASCII bytes = {@code 0x00ba}). */
    public static final String ORDER_TYPE_STRING =
            "Order(uint256 salt,address maker,address signer,uint256 tokenId,uint256 makerAmount,uint256 takerAmount,uint8 side,uint8 signatureType,uint256 timestamp,bytes32 metadata,bytes32 builder)";

    /** Canonical EIP-1271 DepositWallet {@code TypedDataSign} wrapper type string. */
    public static final String TYPED_DATA_SIGN_TYPE_STRING =
            "TypedDataSign(Order contents,string name,string version,uint256 chainId,address verifyingContract,bytes32 salt)"
                    + ORDER_TYPE_STRING;

    private static final byte[] ORDER_TYPE_BYTES = ORDER_TYPE_STRING.getBytes(StandardCharsets.US_ASCII);
    private static final X9ECParameters CURVE_PARAMS = SECNamedCurves.getByName("secp256k1");
    private static final ECDomainParameters CURVE = new ECDomainParameters(
            CURVE_PARAMS.getCurve(),
            CURVE_PARAMS.getG(),
            CURVE_PARAMS.getN(),
            CURVE_PARAMS.getH()
    );
    private static final BigInteger HALF_CURVE_ORDER = CURVE_PARAMS.getN().shiftRight(1);

    private static final byte[] DOMAIN_SEPARATOR_V2 =
            computeCtfExchangeDomainSeparator(POLYMARKET_CTF_EXCHANGE_ADDR, PROTOCOL_VERSION);
    private static final byte[] DOMAIN_SEPARATOR_V3 =
            computeCtfExchangeDomainSeparator(POLYMARKET_EXCHANGE_V3_ADDR, PROTOCOL_VERSION_V3);
    private static final byte[] ORDER_TYPE_HASH = keccak256(ORDER_TYPE_BYTES);
    private static final byte[] TYPED_DATA_SIGN_TYPE_HASH =
            keccak256(TYPED_DATA_SIGN_TYPE_STRING.getBytes(StandardCharsets.US_ASCII));
    private static final byte[] DEPOSIT_WALLET_NAME_HASH =
            keccak256("DepositWallet".getBytes(StandardCharsets.US_ASCII));
    private static final byte[] DEPOSIT_WALLET_VERSION_HASH =
            keccak256("1".getBytes(StandardCharsets.US_ASCII));
    private static final byte[] EIP712_DOMAIN_TYPE_HASH = keccak256(
            "EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)"
                    .getBytes(StandardCharsets.US_ASCII));
    private static final byte[] RELAYER_CALL_TYPE_HASH = keccak256(
            "Call(address target,uint256 value,bytes data)".getBytes(StandardCharsets.US_ASCII));
    private static final byte[] RELAYER_BATCH_TYPE_HASH = keccak256(
            "Batch(address wallet,uint256 nonce,uint256 deadline,Call[] calls)Call(address target,uint256 value,bytes data)"
                    .getBytes(StandardCharsets.US_ASCII));
    private static final byte[] SESSION_SIGNER_MAGIC_BYTES =
            HexFormat.of().parseHex("6492649264926492649264926492649264926492649264926492649264926492");

    /** Polymarket DepositWallet CREATE2 factory on Polygon Mainnet. */
    public static final String DEPOSIT_WALLET_FACTORY_ADDR = "0x00000000000Fb5C9ADea0298D729A0CB3823Cc07";
    private static final String DEPOSIT_WALLET_IMPL_ADDR = "0x58CA52ebe0DadfdF531Cde7062e76746de4Db1eB";
    private static final String DEPOSIT_WALLET_BEACON_ADDR = "0x7A18EDfe055488A3128f01F563e5B479D92ffc3a";
    private static final byte[] ERC1967_CONST1 =
            HexFormat.of().parseHex("cc3735a920a3ca505d382bbc545af43d6000803e6038573d6000fd5b3d6000f3");
    private static final byte[] ERC1967_CONST2 =
            HexFormat.of().parseHex("5155f3363d3d373d3d363d7f360894a13ba1a3210667c828492db98dca3e2076");
    private static final byte[] ERC1967_BEACON_CONST1 =
            HexFormat.of().parseHex("b3582b35133d50545afa5036515af43d6000803e604d573d6000fd5b3d6000f3");
    private static final byte[] ERC1967_BEACON_CONST2 =
            HexFormat.of().parseHex("1b60e01b36527fa3f0ad74e5423aebfd80d3ef4346578335a9a72aeaee59ff6c");
    private static final byte[] ERC1967_BEACON_CONST3 =
            HexFormat.of().parseHex("60195155f3363d3d373d3d363d602036600436635c60da");

    private record MakerCache(String input, String checksummed, byte[] bytes, boolean isOwner) {
    }

    private record TokenWordCache(String id, byte[] word, boolean isV2) {
    }

    private final BigInteger privateKeyScalar;
    private final String signerEoaAddress;
    private final byte[] signerEoaBytes;

    private volatile MakerCache cachedMaker;
    private volatile TokenWordCache cachedToken1;
    private volatile TokenWordCache cachedToken2;

    /**
     * Constructs a new {@link PolymarketEip712Signer} from a 32-byte hex-encoded secp256k1 private key.
     *
     * @param privateKeyHex 64-character hex string (with or without {@code 0x} prefix)
     */
    public PolymarketEip712Signer(String privateKeyHex) {
        byte[] keyBytes = decodeHexStrict(privateKeyHex, 32, "privateKeyHex");
        this.privateKeyScalar = new BigInteger(1, keyBytes);
        if (this.privateKeyScalar.signum() <= 0 || this.privateKeyScalar.compareTo(CURVE.getN()) >= 0) {
            throw new IllegalArgumentException("Invalid secp256k1 private key scalar");
        }
        this.signerEoaAddress = deriveEip55AddressFromPrivateKeyScalar(this.privateKeyScalar);
        this.signerEoaBytes = decodeHexStrict(this.signerEoaAddress, 20, "signerEoaAddress");
    }

    /**
     * Returns the EIP-55 checksummed EOA address corresponding to this signer's private key.
     *
     * @return EIP-55 checksummed EOA address ({@code 0x...})
     */
    public String getSignerEoaAddress() {
        return signerEoaAddress;
    }

    /**
     * Builds and signs a Polymarket CLOB {@code BUY} order envelope.
     *
     * @param makerAddress EIP-55 Deposit/Maker wallet address
     * @param ownerApiKey  Polymarket CLOB API key UUID
     * @param tokenId      256-bit decimal token ID string
     * @param priceMc      limit price in millicents ({@code 1..999}, where {@code 690 = $0.690})
     * @param shares       exact share quantity ({@code >= 5}, and {@code >= $1.00} notional when {@code !postOnly})
     * @param orderType    order time-in-force ({@code "FAK"}, {@code "FOK"}, or {@code "GTC"})
     * @param postOnly     {@code true} for post-only maker orders
     * @param salt         order salt
     * @param timestampMs  order timestamp in epoch milliseconds
     * @return signed {@link ClobOrderEnvelope}
     */
    public ClobOrderEnvelope buildSignedBuyOrder(
            String makerAddress,
            String ownerApiKey,
            String tokenId,
            int priceMc,
            long shares,
            String orderType,
            boolean postOnly,
            long salt,
            long timestampMs) {
        if (shares < MIN_BUY_SHARES) {
            throw new IllegalArgumentException("BUY order requires at least 5 shares, got " + shares);
        }
        int clampedPriceMc = Math.max(1, Math.min(999, priceMc));
        long pricePerShareMicroUsdc = clampedPriceMc * 1_000L;
        long makerAmountMicro = shares * pricePerShareMicroUsdc;
        if (!postOnly && makerAmountMicro < MIN_BUY_USDC_MICRO) {
            throw new IllegalArgumentException(
                    "Taker-capable BUY order requires at least $1.00 notional (1,000,000 micro-USDC), got "
                            + makerAmountMicro
            );
        }
        long takerAmountMicro = shares * 1_000_000L;

        return buildAndSignOrderEnvelope(
                makerAddress,
                ownerApiKey,
                tokenId,
                String.valueOf(makerAmountMicro),
                String.valueOf(takerAmountMicro),
                "BUY",
                orderType,
                postOnly,
                salt,
                timestampMs
        );
    }

    /**
     * Builds and signs a Polymarket CLOB {@code BUY} order envelope using a newly generated random salt
     * and the current epoch millisecond timestamp.
     *
     * @param makerAddress EIP-55 Deposit/Maker wallet address
     * @param ownerApiKey  Polymarket CLOB API key UUID
     * @param tokenId      256-bit decimal token ID string
     * @param priceMc      limit price in millicents ({@code 1..999})
     * @param shares       requested share quantity
     * @param orderType    order time-in-force ({@code "FAK"}, {@code "FOK"}, or {@code "GTC"})
     * @param postOnly     {@code true} for post-only maker orders
     * @return signed {@link ClobOrderEnvelope}
     */
    public ClobOrderEnvelope buildSignedBuyOrder(
            String makerAddress,
            String ownerApiKey,
            String tokenId,
            int priceMc,
            long shares,
            String orderType,
            boolean postOnly) {
        return buildSignedBuyOrder(
                makerAddress,
                ownerApiKey,
                tokenId,
                priceMc,
                shares,
                orderType,
                postOnly,
                generateOrderSalt(),
                System.currentTimeMillis()
        );
    }

    /**
     * Builds and signs a Polymarket CLOB {@code SELL} order envelope.
     *
     * @param makerAddress EIP-55 Deposit/Maker wallet address
     * @param ownerApiKey  Polymarket CLOB API key UUID
     * @param tokenId      256-bit decimal token ID string
     * @param limitPriceMc limit price in millicents ({@code 1..999})
     * @param microShares  share quantity in micro-shares ({@code 1 share = 1,000,000}), truncated to 2 decimals
     * @param orderType    order time-in-force ({@code "FAK"}, {@code "FOK"}, or {@code "GTC"})
     * @param postOnly     {@code true} for post-only maker orders
     * @param salt         order salt
     * @param timestampMs  order timestamp in epoch milliseconds
     * @return signed {@link ClobOrderEnvelope}
     */
    public ClobOrderEnvelope buildSignedSellOrder(
            String makerAddress,
            String ownerApiKey,
            String tokenId,
            int limitPriceMc,
            long microShares,
            String orderType,
            boolean postOnly,
            long salt,
            long timestampMs) {
        int clampedPriceMc = Math.max(1, Math.min(999, limitPriceMc));
        long tradableMicroShares = (Math.max(10_000L, microShares) / 10_000L) * 10_000L;
        long makerAmountMicro = tradableMicroShares;
        long takerAmountMicro = (tradableMicroShares * clampedPriceMc) / 1_000L;

        return buildAndSignOrderEnvelope(
                makerAddress,
                ownerApiKey,
                tokenId,
                String.valueOf(makerAmountMicro),
                String.valueOf(takerAmountMicro),
                "SELL",
                orderType,
                postOnly,
                salt,
                timestampMs
        );
    }

    /**
     * Builds and signs an arbitrary Polymarket CLOB order envelope.
     *
     * @param makerAddress EIP-55 Deposit/Maker wallet address
     * @param ownerApiKey  Polymarket CLOB API key UUID
     * @param tokenId      256-bit decimal token ID string
     * @param makerAmount  maker amount string in micro-units
     * @param takerAmount  taker amount string in micro-units
     * @param side         {@code "BUY"} or {@code "SELL"}
     * @param orderType    {@code "FAK"}, {@code "FOK"}, or {@code "GTC"}
     * @param postOnly     {@code true} for post-only maker orders
     * @param salt         order salt
     * @param timestampMs  order timestamp in epoch milliseconds
     * @return signed {@link ClobOrderEnvelope}
     */
    public ClobOrderEnvelope buildAndSignOrderEnvelope(
            String makerAddress,
            String ownerApiKey,
            String tokenId,
            String makerAmount,
            String takerAmount,
            String side,
            String orderType,
            boolean postOnly,
            long salt,
            long timestampMs) {
        String checksummedMaker = resolveChecksummedMaker(makerAddress);
        ClobOrderPayload unsignedOrder = new ClobOrderPayload(
                salt,
                checksummedMaker,
                checksummedMaker,
                tokenId.trim(),
                makerAmount,
                takerAmount,
                side,
                "0",
                String.valueOf(timestampMs),
                BYTES32_ZERO,
                BYTES32_ZERO,
                POLYMARKET_SIGNATURE_TYPE_1271,
                ""
        );
        String signatureHex = signOrder(unsignedOrder);
        ClobOrderPayload signedOrder = new ClobOrderPayload(
                unsignedOrder.salt(),
                unsignedOrder.maker(),
                unsignedOrder.signer(),
                unsignedOrder.tokenId(),
                unsignedOrder.makerAmount(),
                unsignedOrder.takerAmount(),
                unsignedOrder.side(),
                unsignedOrder.expiration(),
                unsignedOrder.timestamp(),
                unsignedOrder.metadata(),
                unsignedOrder.builder(),
                unsignedOrder.signatureType(),
                signatureHex
        );
        return new ClobOrderEnvelope(signedOrder, ownerApiKey, orderType, false, postOnly);
    }

    /**
     * Deterministically computes the Polymarket CTF Exchange EIP-712 {@code orderID} hash
     * ({@code keccak256(0x1901 || DOMAIN_SEPARATOR || structHash(order))}) before HTTP submission,
     * automatically selecting {@code ExchangeV3} ({@code version = "3"}) for Protocol V2 {@code PositionId}s
     * or {@code CTF Exchange v2} ({@code version = "2"}) for legacy CTF token IDs.
     *
     * @param order signed or unsigned order payload
     * @return {@code 0x}-prefixed 64-character lowercase hex order ID
     */
    public String computeOrderId(ClobOrderPayload order) {
        if (order == null) {
            throw new IllegalArgumentException("order must not be null");
        }
        TokenWordCache token = resolveToken(order.tokenId());
        byte[] contentsHash = computeOrderStructHash(order, token.word());
        byte[] domainSeparator = token.isV2() ? DOMAIN_SEPARATOR_V3 : DOMAIN_SEPARATOR_V2;
        byte[] eip712Input = new byte[2 + 32 + 32];
        eip712Input[0] = 0x19;
        eip712Input[1] = 0x01;
        System.arraycopy(domainSeparator, 0, eip712Input, 2, 32);
        System.arraycopy(contentsHash, 0, eip712Input, 34, 32);
        return "0x" + HexFormat.of().formatHex(keccak256(eip712Input));
    }

    /**
     * Computes the EIP-712 + EIP-1271 DepositWallet signature for the given {@link ClobOrderPayload},
     * automatically selecting {@code ExchangeV3} ({@code version = "3"}) for Protocol V2 {@code PositionId}s
     * vs. {@code CTF Exchange v2} ({@code version = "2"}) for legacy tokens, and automatically wrapping
     * the 317-byte {@code TypedDataSign} payload with the {@code 0x6492...} {@code SESSION_KEY} envelope
     * (480 bytes total) when the configured EOA key is a session signer rather than the DepositWallet owner.
     *
     * @param order order payload to sign
     * @return {@code 0x}-prefixed hex signature (636 chars for OWNER, 962 chars for SESSION_KEY)
     */
    public String signOrder(ClobOrderPayload order) {
        TokenWordCache token = resolveToken(order.tokenId());
        byte[] domainSeparator = token.isV2() ? DOMAIN_SEPARATOR_V3 : DOMAIN_SEPARATOR_V2;
        byte[] contentsHash = computeOrderStructHash(order, token.word());
        byte[] signerAddrBytes = resolveAddressBytes(order.signer(), "order.signer");

        // TypedDataSign(Order contents,string name,string version,uint256 chainId,address verifyingContract,bytes32 salt)
        byte[] typedDataBuf = new byte[7 * 32];
        System.arraycopy(TYPED_DATA_SIGN_TYPE_HASH, 0, typedDataBuf, 0, 32);
        System.arraycopy(contentsHash, 0, typedDataBuf, 32, 32);
        System.arraycopy(DEPOSIT_WALLET_NAME_HASH, 0, typedDataBuf, 64, 32);
        System.arraycopy(DEPOSIT_WALLET_VERSION_HASH, 0, typedDataBuf, 96, 32);
        encodeUint64(POLYGON_CHAIN_ID, typedDataBuf, 128);
        encodeAddressWord(signerAddrBytes, typedDataBuf, 160);
        // offset 192..224 is bytes32(0)

        byte[] typedDataSignStructHash = keccak256(typedDataBuf);

        byte[] eip712Payload = new byte[2 + 32 + 32];
        eip712Payload[0] = 0x19;
        eip712Payload[1] = 0x01;
        System.arraycopy(domainSeparator, 0, eip712Payload, 2, 32);
        System.arraycopy(typedDataSignStructHash, 0, eip712Payload, 34, 32);

        byte[] signingDigest = keccak256(eip712Payload);
        byte[] rawSig65 = signDigestRecoverable65(signingDigest);

        byte[] fullSig317 = new byte[65 + 32 + 32 + ORDER_TYPE_BYTES.length + 2];
        System.arraycopy(rawSig65, 0, fullSig317, 0, 65);

        // Append 252-byte EIP-1271 DepositWallet trailer
        System.arraycopy(domainSeparator, 0, fullSig317, 65, 32);
        System.arraycopy(contentsHash, 0, fullSig317, 97, 32);
        System.arraycopy(ORDER_TYPE_BYTES, 0, fullSig317, 129, ORDER_TYPE_BYTES.length);
        int lenOffset = 129 + ORDER_TYPE_BYTES.length;
        int typeLen = ORDER_TYPE_BYTES.length;
        fullSig317[lenOffset] = (byte) ((typeLen >>> 8) & 0xFF);
        fullSig317[lenOffset + 1] = (byte) (typeLen & 0xFF);

        if (resolveMakerIsOwner(order.maker())) {
            return "0x" + HexFormat.of().formatHex(fullSig317);
        }
        return "0x" + HexFormat.of().formatHex(wrapSessionSignerSignature(fullSig317));
    }

    /**
     * Signs a gasless Polymarket {@code DepositWallet} EIP-712 {@code Batch(address wallet,uint256 nonce,uint256 deadline,Call[] calls)}
     * payload under domain {@code DepositWallet} ({@code version = "1"}, {@code chainId = 137}, {@code verifyingContract = depositWallet}),
     * automatically applying either direct {@code OWNER} ECDSA signature or the {@code SESSION_KEY} EIP-6492-style
     * session-signer envelope per Polymarket's {@code wallet.py}.
     *
     * @param depositWallet EIP-55 DepositWallet address
     * @param calls         non-empty list of contract calls in the batch
     * @param nonce         on-chain DepositWallet batch nonce
     * @param deadlineSec   batch expiration Unix epoch seconds
     * @return {@code 0x}-prefixed lowercase hex signature ready for Relayer {@code POST /submit}
     */
    public String signDepositWalletBatch(
            String depositWallet,
            List<RelayerCall> calls,
            BigInteger nonce,
            long deadlineSec) {
        if (depositWallet == null || depositWallet.isBlank()) {
            throw new IllegalArgumentException("depositWallet must not be blank");
        }
        if (calls == null || calls.isEmpty()) {
            throw new IllegalArgumentException("calls must be non-empty");
        }
        if (nonce == null || nonce.signum() < 0) {
            throw new IllegalArgumentException("nonce must be non-negative");
        }
        if (deadlineSec <= 0L) {
            throw new IllegalArgumentException("deadlineSec must be positive");
        }

        byte[] walletBytes = decodeHexStrict(depositWallet, 20, "depositWallet");

        // Domain separator: EIP712Domain(name="DepositWallet", version="1", chainId=137, verifyingContract=depositWallet)
        byte[] domainBuf = new byte[5 * 32];
        System.arraycopy(EIP712_DOMAIN_TYPE_HASH, 0, domainBuf, 0, 32);
        System.arraycopy(DEPOSIT_WALLET_NAME_HASH, 0, domainBuf, 32, 32);
        System.arraycopy(DEPOSIT_WALLET_VERSION_HASH, 0, domainBuf, 64, 32);
        encodeUint64(POLYGON_CHAIN_ID, domainBuf, 96);
        encodeAddressWord(walletBytes, domainBuf, 128);
        byte[] depositDomainSeparator = keccak256(domainBuf);

        // Hash each Call(address target,uint256 value,bytes data)
        byte[] callHashesConcat = new byte[calls.size() * 32];
        byte[] singleCallBuf = new byte[4 * 32];
        for (int i = 0; i < calls.size(); i++) {
            RelayerCall call = calls.get(i);
            byte[] targetBytes = decodeHexStrict(call.target(), 20, "call.target");
            byte[] dataBytes = decodeHexArbitrary(call.dataHex(), "call.dataHex");
            byte[] dataHash = keccak256(dataBytes);
            BigInteger val = call.value() != null ? call.value() : BigInteger.ZERO;

            java.util.Arrays.fill(singleCallBuf, (byte) 0);
            System.arraycopy(RELAYER_CALL_TYPE_HASH, 0, singleCallBuf, 0, 32);
            encodeAddressWord(targetBytes, singleCallBuf, 32);
            encodeUint256(val, singleCallBuf, 64);
            System.arraycopy(dataHash, 0, singleCallBuf, 96, 32);
            byte[] callStructHash = keccak256(singleCallBuf);
            System.arraycopy(callStructHash, 0, callHashesConcat, i * 32, 32);
        }
        byte[] callsArrayHash = keccak256(callHashesConcat);

        // Hash Batch(address wallet,uint256 nonce,uint256 deadline,Call[] calls)
        byte[] batchBuf = new byte[5 * 32];
        System.arraycopy(RELAYER_BATCH_TYPE_HASH, 0, batchBuf, 0, 32);
        encodeAddressWord(walletBytes, batchBuf, 32);
        encodeUint256(nonce, batchBuf, 64);
        encodeUint64(deadlineSec, batchBuf, 96);
        System.arraycopy(callsArrayHash, 0, batchBuf, 128, 32);
        byte[] batchStructHash = keccak256(batchBuf);

        byte[] eip712Payload = new byte[2 + 32 + 32];
        eip712Payload[0] = 0x19;
        eip712Payload[1] = 0x01;
        System.arraycopy(depositDomainSeparator, 0, eip712Payload, 2, 32);
        System.arraycopy(batchStructHash, 0, eip712Payload, 34, 32);
        byte[] signingDigest = keccak256(eip712Payload);

        byte[] rawSig65 = signDigestRecoverable65(signingDigest);
        if (isDepositWalletOwner(this.signerEoaAddress, depositWallet)) {
            return "0x" + HexFormat.of().formatHex(rawSig65);
        }
        return "0x" + HexFormat.of().formatHex(wrapSessionSignerSignature(rawSig65));
    }

    /**
     * Checks whether {@code assetId} (decimal or {@code 0x}-hex uint256) occupies Polymarket's
     * Protocol V2 {@code PositionManager} ID namespace (bits {@code 40..103} all zero).
     *
     * @param assetId conditional token ID or Protocol V2 position ID
     * @return {@code true} if {@code assetId} is a Protocol V2 position ID targeting {@code ExchangeV3}
     */
    public static boolean isV2PositionId(String assetId) {
        byte[] word = parseUint256WordOrNull(assetId);
        return word != null && isV2PositionTokenWord(word);
    }

    /**
     * Extracts the 31-byte Protocol V2 condition ID ({@code bytes31}) from either a 31-byte hex condition ID
     * ({@code 0x} + 62 hex chars), a 32-byte outcome-padded condition ID ({@code 0x} + 64 hex chars ending in
     * {@code 00} or {@code 01}), or a decimal Protocol V2 {@code positionId}.
     *
     * @param conditionOrPositionId Protocol V2 condition ID or decimal {@code positionId}
     * @return 31-byte Protocol V2 {@code conditionId}
     */
    public static byte[] decodeV2ConditionId31(String conditionOrPositionId) {
        if (conditionOrPositionId == null || conditionOrPositionId.isBlank()) {
            throw new IllegalArgumentException("conditionOrPositionId must not be blank");
        }
        String clean = conditionOrPositionId.trim();
        if (clean.startsWith("0x") || clean.startsWith("0X")) {
            String hex = clean.substring(2);
            if (hex.length() == 62) {
                return HexFormat.of().parseHex(hex);
            }
            if (hex.length() == 64 && (hex.endsWith("00") || hex.endsWith("01"))) {
                return HexFormat.of().parseHex(hex.substring(0, 62));
            }
            throw new IllegalArgumentException(
                    "Protocol V2 conditionId must be 31-byte hex or 32-byte hex ending in 00/01, got " + clean);
        }
        byte[] word = parseUint256WordOrNull(clean);
        if (word == null || !isV2PositionTokenWord(word)) {
            throw new IllegalArgumentException("Not a valid Protocol V2 positionId: " + clean);
        }
        byte[] cond31 = new byte[31];
        System.arraycopy(word, 0, cond31, 0, 31);
        return cond31;
    }

    private byte[] wrapSessionSignerSignature(byte[] innerSig) {
        // SESSION_KEY wrapper: abi.encode(bytes32(signerId), bytes32(0), bytes(innerSig)) || SESSION_SIGNER_MAGIC_BYTES
        int sigLen = innerSig.length;
        int paddedSigLen = ((sigLen + 31) / 32) * 32;
        byte[] wrapped = new byte[4 * 32 + paddedSigLen + SESSION_SIGNER_MAGIC_BYTES.length];
        encodeAddressWord(this.signerEoaBytes, wrapped, 0);
        // word 1 (offset 32) = bytes32(0)
        encodeUint64(96L, wrapped, 64); // dynamic offset to bytes = 3 * 32 = 96
        encodeUint64(sigLen, wrapped, 96);
        System.arraycopy(innerSig, 0, wrapped, 128, sigLen);
        System.arraycopy(SESSION_SIGNER_MAGIC_BYTES, 0, wrapped, 128 + paddedSigLen, SESSION_SIGNER_MAGIC_BYTES.length);
        return wrapped;
    }

    /**
     * Checks whether {@code signerAddress} is the CREATE2 owner of {@code depositWalletAddress}
     * (matching either Beacon or UUPS Polymarket DepositWallet derivation).
     *
     * @param signerAddress        EOA signer address
     * @param depositWalletAddress DepositWallet address
     * @return {@code true} when {@code signerAddress} is the direct owner of {@code depositWalletAddress}
     */
    public static boolean isDepositWalletOwner(String signerAddress, String depositWalletAddress) {
        String walletChecksum = toEip55ChecksumAddress(depositWalletAddress);
        return walletChecksum.equals(deriveBeaconDepositWalletAddress(signerAddress))
                || walletChecksum.equals(deriveUupsDepositWalletAddress(signerAddress));
    }

    /**
     * Derives the Polymarket Beacon CREATE2 {@code DepositWallet} address for {@code signerAddress}.
     *
     * @param signerAddress EOA owner address
     * @return EIP-55 checksummed Beacon DepositWallet address
     */
    public static String deriveBeaconDepositWalletAddress(String signerAddress) {
        byte[] factoryBytes = decodeHexStrict(DEPOSIT_WALLET_FACTORY_ADDR, 20, "factory");
        byte[] signerBytes = decodeHexStrict(signerAddress, 20, "signerAddress");
        byte[] beaconBytes = decodeHexStrict(DEPOSIT_WALLET_BEACON_ADDR, 20, "beacon");
        byte[] args = new byte[64];
        encodeAddressWord(factoryBytes, args, 0);
        encodeAddressWord(signerBytes, args, 32);
        byte[] salt = keccak256(args);

        BigInteger prefixInt = new BigInteger("6100523D8160233D3973", 16)
                .add(BigInteger.valueOf(args.length).shiftLeft(56));
        byte[] prefix10 = toFixedBigEndianBytes(prefixInt, 10);
        byte[] bytecode = concatBytes(
                prefix10, beaconBytes, ERC1967_BEACON_CONST3, ERC1967_BEACON_CONST2, ERC1967_BEACON_CONST1, args);
        return computeCreate2Address(factoryBytes, salt, keccak256(bytecode));
    }

    /**
     * Derives the Polymarket UUPS CREATE2 {@code DepositWallet} address for {@code signerAddress}.
     *
     * @param signerAddress EOA owner address
     * @return EIP-55 checksummed UUPS DepositWallet address
     */
    public static String deriveUupsDepositWalletAddress(String signerAddress) {
        byte[] factoryBytes = decodeHexStrict(DEPOSIT_WALLET_FACTORY_ADDR, 20, "factory");
        byte[] signerBytes = decodeHexStrict(signerAddress, 20, "signerAddress");
        byte[] implBytes = decodeHexStrict(DEPOSIT_WALLET_IMPL_ADDR, 20, "implementation");
        byte[] args = new byte[64];
        encodeAddressWord(factoryBytes, args, 0);
        encodeAddressWord(signerBytes, args, 32);
        byte[] salt = keccak256(args);

        BigInteger prefixInt = new BigInteger("61003D3D8160233D3973", 16)
                .add(BigInteger.valueOf(args.length).shiftLeft(56));
        byte[] prefix10 = toFixedBigEndianBytes(prefixInt, 10);
        byte[] bytecode = concatBytes(
                prefix10, implBytes, new byte[]{0x60, 0x09}, ERC1967_CONST2, ERC1967_CONST1, args);
        return computeCreate2Address(factoryBytes, salt, keccak256(bytecode));
    }

    private byte[] signDigestRecoverable65(byte[] signingDigest) {
        HMacDSAKCalculator kCalculator = new HMacDSAKCalculator(new SHA256Digest());
        kCalculator.init(CURVE.getN(), privateKeyScalar, signingDigest);
        BigInteger n = CURVE.getN();
        BigInteger z = new BigInteger(1, signingDigest);

        BigInteger r;
        BigInteger s;
        int recId;
        while (true) {
            BigInteger k = kCalculator.nextK();
            ECPoint p = new FixedPointCombMultiplier().multiply(CURVE.getG(), k).normalize();
            BigInteger xR = p.getAffineXCoord().toBigInteger();
            BigInteger yR = p.getAffineYCoord().toBigInteger();
            r = xR.mod(n);
            if (r.signum() == 0) {
                continue;
            }
            recId = (yR.testBit(0) ? 1 : 0) | (xR.compareTo(n) >= 0 ? 2 : 0);
            s = k.modInverse(n).multiply(z.add(privateKeyScalar.multiply(r))).mod(n);
            if (s.signum() == 0) {
                continue;
            }
            if (s.compareTo(HALF_CURVE_ORDER) > 0) {
                s = n.subtract(s);
                recId ^= 1;
            }
            break;
        }
        byte[] sig65 = new byte[65];
        encodeUint256(r, sig65, 0);
        encodeUint256(s, sig65, 32);
        sig65[64] = (byte) (recId + 27);
        return sig65;
    }

    private static String computeCreate2Address(byte[] factory20, byte[] salt32, byte[] initCodeHash32) {
        byte[] raw = new byte[1 + 20 + 32 + 32];
        raw[0] = (byte) 0xFF;
        System.arraycopy(factory20, 0, raw, 1, 20);
        System.arraycopy(salt32, 0, raw, 21, 32);
        System.arraycopy(initCodeHash32, 0, raw, 53, 32);
        byte[] hash = keccak256(raw);
        byte[] addr20 = new byte[20];
        System.arraycopy(hash, 12, addr20, 0, 20);
        return toEip55ChecksumAddress(HexFormat.of().formatHex(addr20));
    }

    private static byte[] toFixedBigEndianBytes(BigInteger val, int len) {
        byte[] raw = val.toByteArray();
        byte[] out = new byte[len];
        if (raw.length == len + 1 && raw[0] == 0) {
            System.arraycopy(raw, 1, out, 0, len);
        } else if (raw.length <= len) {
            System.arraycopy(raw, 0, out, len - raw.length, raw.length);
        } else {
            throw new IllegalArgumentException("Value overflows " + len + " bytes");
        }
        return out;
    }

    private static byte[] concatBytes(byte[]... parts) {
        int total = 0;
        for (byte[] p : parts) {
            total += p.length;
        }
        byte[] out = new byte[total];
        int pos = 0;
        for (byte[] p : parts) {
            System.arraycopy(p, 0, out, pos, p.length);
            pos += p.length;
        }
        return out;
    }

    private static byte[] decodeHexArbitrary(String hex, String fieldName) {
        if (hex == null) {
            throw new IllegalArgumentException(fieldName + " must not be null");
        }
        String clean = hex.trim();
        if (clean.startsWith("0x") || clean.startsWith("0X")) {
            clean = clean.substring(2);
        }
        if ((clean.length() & 1) != 0) {
            throw new IllegalArgumentException(fieldName + " must have even hex length");
        }
        return clean.isEmpty() ? new byte[0] : HexFormat.of().parseHex(clean);
    }

    /**
     * Generates a 53-bit positive integer salt suitable for Polymarket CLOB JSON numbers.
     *
     * @return random salt in {@code [1, 2^53 - 1]}
     */
    public static long generateOrderSalt() {
        long raw = ThreadLocalRandom.current().nextLong() & ((1L << 53) - 1L);
        return raw == 0L ? 1L : raw;
    }

    /**
     * Derives the EIP-55 checksummed Ethereum address from a 32-byte hex-encoded secp256k1 private key.
     *
     * @param privateKeyHex 64-character hex string (with or without {@code 0x} prefix)
     * @return EIP-55 checksummed address ({@code 0x...})
     */
    public static String deriveEip55AddressFromPrivateKey(String privateKeyHex) {
        byte[] keyBytes = decodeHexStrict(privateKeyHex, 32, "privateKeyHex");
        BigInteger scalar = new BigInteger(1, keyBytes);
        return deriveEip55AddressFromPrivateKeyScalar(scalar);
    }

    /**
     * Formats a 20-byte hex address according to EIP-55 mixed-case checksum rules.
     *
     * @param addressHex 20-byte hex address (with or without {@code 0x} prefix)
     * @return EIP-55 checksummed address string ({@code 0x...})
     */
    public static String toEip55ChecksumAddress(String addressHex) {
        byte[] addrBytes = decodeHexStrict(addressHex, 20, "addressHex");
        String lowerHex = HexFormat.of().formatHex(addrBytes);
        byte[] hash = keccak256(lowerHex.getBytes(StandardCharsets.US_ASCII));

        StringBuilder out = new StringBuilder(42);
        out.append("0x");
        for (int i = 0; i < 40; i++) {
            char c = lowerHex.charAt(i);
            int nibble = (hash[i >>> 1] >>> ((i & 1) == 0 ? 4 : 0)) & 0x0F;
            if (c >= 'a' && c <= 'f' && nibble >= 8) {
                out.append((char) (c - 32));
            } else {
                out.append(c);
            }
        }
        return out.toString();
    }

    private static String deriveEip55AddressFromPrivateKeyScalar(BigInteger scalar) {
        ECPoint pubPoint = new FixedPointCombMultiplier().multiply(CURVE.getG(), scalar).normalize();
        byte[] uncompressed = pubPoint.getEncoded(false); // 65 bytes: 0x04 || X (32B) || Y (32B)
        byte[] xy = new byte[64];
        System.arraycopy(uncompressed, 1, xy, 0, 64);
        byte[] pubHash = keccak256(xy);
        byte[] addrBytes = new byte[20];
        System.arraycopy(pubHash, 12, addrBytes, 0, 20);
        return toEip55ChecksumAddress(HexFormat.of().formatHex(addrBytes));
    }

    private static byte[] computeCtfExchangeDomainSeparator(String verifyingContractAddr, String version) {
        byte[] typeHash = keccak256(
                "EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)"
                        .getBytes(StandardCharsets.US_ASCII)
        );
        byte[] nameHash = keccak256(PROTOCOL_NAME.getBytes(StandardCharsets.US_ASCII));
        byte[] versionHash = keccak256(version.getBytes(StandardCharsets.US_ASCII));
        byte[] contractBytes = decodeHexStrict(verifyingContractAddr, 20, "verifyingContract");

        byte[] buf = new byte[5 * 32];
        System.arraycopy(typeHash, 0, buf, 0, 32);
        System.arraycopy(nameHash, 0, buf, 32, 32);
        System.arraycopy(versionHash, 0, buf, 64, 32);
        encodeUint256(BigInteger.valueOf(POLYGON_CHAIN_ID), buf, 96);
        encodeAddressWord(contractBytes, buf, 128);
        return keccak256(buf);
    }

    private byte[] computeOrderStructHash(ClobOrderPayload order, byte[] tokenWord) {
        byte[] makerBytes = resolveAddressBytes(order.maker(), "order.maker");
        byte[] signerBytes = order.maker().equals(order.signer())
                ? makerBytes
                : resolveAddressBytes(order.signer(), "order.signer");
        int sideCode = "BUY".equalsIgnoreCase(order.side()) ? 0 : 1;

        byte[] buf = new byte[12 * 32];
        System.arraycopy(ORDER_TYPE_HASH, 0, buf, 0, 32);
        encodeUint64(order.salt(), buf, 32);
        encodeAddressWord(makerBytes, buf, 64);
        encodeAddressWord(signerBytes, buf, 96);
        System.arraycopy(tokenWord, 0, buf, 128, 32);
        encodeDecimalUint256(order.makerAmount(), buf, 160);
        encodeDecimalUint256(order.takerAmount(), buf, 192);
        encodeUint64(sideCode, buf, 224);
        encodeUint64(order.signatureType(), buf, 256);
        encodeDecimalUint256(order.timestamp(), buf, 288);
        if (!BYTES32_ZERO.equals(order.metadata())) {
            byte[] metadataBytes = decodeHexStrict(order.metadata(), 32, "order.metadata");
            System.arraycopy(metadataBytes, 0, buf, 320, 32);
        }
        if (!BYTES32_ZERO.equals(order.builder())) {
            byte[] builderBytes = decodeHexStrict(order.builder(), 32, "order.builder");
            System.arraycopy(builderBytes, 0, buf, 352, 32);
        }
        return keccak256(buf);
    }

    private String resolveChecksummedMaker(String makerAddress) {
        MakerCache cache = resolveOrCacheMaker(makerAddress);
        return cache.checksummed();
    }

    private boolean resolveMakerIsOwner(String makerAddress) {
        MakerCache cache = resolveOrCacheMaker(makerAddress);
        return cache.isOwner();
    }

    private MakerCache resolveOrCacheMaker(String makerAddress) {
        MakerCache cache = this.cachedMaker;
        if (cache != null && makerAddress != null
                && (makerAddress.equals(cache.input()) || makerAddress.equals(cache.checksummed()))) {
            return cache;
        }
        String checksummed = toEip55ChecksumAddress(makerAddress);
        byte[] bytes = decodeHexStrict(checksummed, 20, "makerAddress");
        boolean isOwner = isDepositWalletOwner(this.signerEoaAddress, checksummed);
        MakerCache updated = new MakerCache(makerAddress, checksummed, bytes, isOwner);
        this.cachedMaker = updated;
        return updated;
    }

    private byte[] resolveAddressBytes(String addressHex, String fieldName) {
        MakerCache cache = this.cachedMaker;
        if (cache != null && addressHex != null
                && (addressHex.equals(cache.checksummed()) || addressHex.equals(cache.input()))) {
            return cache.bytes();
        }
        return decodeHexStrict(addressHex, 20, fieldName);
    }

    private TokenWordCache resolveToken(String tokenId) {
        if (tokenId == null) {
            throw new IllegalArgumentException("tokenId must not be null");
        }
        String clean = tokenId.trim();
        TokenWordCache t1 = this.cachedToken1;
        if (t1 != null && clean.equals(t1.id())) {
            return t1;
        }
        TokenWordCache t2 = this.cachedToken2;
        if (t2 != null && clean.equals(t2.id())) {
            return t2;
        }
        byte[] word = parseUint256WordOrThrow(clean);
        boolean v2 = isV2PositionTokenWord(word);
        TokenWordCache created = new TokenWordCache(clean, word, v2);
        this.cachedToken2 = t1;
        this.cachedToken1 = created;
        return created;
    }

    private static boolean isV2PositionTokenWord(byte[] tokenWord32) {
        // Equivalent to (uint256 & (((1 << 64) - 1) << 40)) == 0 with non-zero conditionId31 in upper bits [0..18]
        for (int i = 19; i <= 26; i++) {
            if (tokenWord32[i] != 0) {
                return false;
            }
        }
        for (int i = 0; i <= 18; i++) {
            if (tokenWord32[i] != 0) {
                return true;
            }
        }
        return false;
    }

    private static byte[] parseUint256WordOrNull(String assetId) {
        if (assetId == null) {
            return null;
        }
        String clean = assetId.trim();
        if (clean.isEmpty()) {
            return null;
        }
        try {
            BigInteger val = (clean.startsWith("0x") || clean.startsWith("0X"))
                    ? new BigInteger(clean.substring(2), 16)
                    : new BigInteger(clean, 10);
            if (val.signum() < 0 || val.bitLength() > 256) {
                return null;
            }
            byte[] word = new byte[32];
            encodeUint256(val, word, 0);
            return word;
        } catch (RuntimeException ignored) {
            return null;
        }
    }

    private static byte[] parseUint256WordOrThrow(String cleanTokenId) {
        BigInteger val = (cleanTokenId.startsWith("0x") || cleanTokenId.startsWith("0X"))
                ? new BigInteger(cleanTokenId.substring(2), 16)
                : new BigInteger(cleanTokenId, 10);
        byte[] word = new byte[32];
        encodeUint256(val, word, 0);
        return word;
    }

    private static void encodeDecimalUint256(String decimalStr, byte[] dest, int offset) {
        String clean = decimalStr.trim();
        int len = clean.length();
        if (len > 0 && len <= 18 && clean.charAt(0) != '-') {
            long val = 0L;
            boolean allDigits = true;
            for (int i = 0; i < len; i++) {
                char c = clean.charAt(i);
                if (c >= '0' && c <= '9') {
                    val = val * 10L + (c - '0');
                } else {
                    allDigits = false;
                    break;
                }
            }
            if (allDigits) {
                encodeUint64(val, dest, offset);
                return;
            }
        }
        encodeUint256(new BigInteger(clean), dest, offset);
    }

    private static void encodeUint64(long value, byte[] dest, int offset) {
        if (value < 0L) {
            encodeUint256(BigInteger.valueOf(value), dest, offset);
            return;
        }
        int base = offset + 24;
        dest[base] = (byte) ((value >>> 56) & 0xFFL);
        dest[base + 1] = (byte) ((value >>> 48) & 0xFFL);
        dest[base + 2] = (byte) ((value >>> 40) & 0xFFL);
        dest[base + 3] = (byte) ((value >>> 32) & 0xFFL);
        dest[base + 4] = (byte) ((value >>> 24) & 0xFFL);
        dest[base + 5] = (byte) ((value >>> 16) & 0xFFL);
        dest[base + 6] = (byte) ((value >>> 8) & 0xFFL);
        dest[base + 7] = (byte) (value & 0xFFL);
    }

    private static void encodeUint256(BigInteger value, byte[] dest, int offset) {
        if (value.signum() < 0) {
            throw new IllegalArgumentException("uint256 cannot be negative: " + value);
        }
        byte[] raw = value.toByteArray();
        if (raw.length == 33 && raw[0] == 0) {
            System.arraycopy(raw, 1, dest, offset, 32);
        } else if (raw.length <= 32) {
            System.arraycopy(raw, 0, dest, offset + (32 - raw.length), raw.length);
        } else {
            throw new IllegalArgumentException("Value overflows uint256: " + value);
        }
    }

    private static void encodeAddressWord(byte[] addr20Bytes, byte[] dest, int offset) {
        System.arraycopy(addr20Bytes, 0, dest, offset + 12, 20);
    }

    private static byte[] decodeHexStrict(String hex, int expectedByteLen, String fieldName) {
        if (hex == null) {
            throw new IllegalArgumentException(fieldName + " must not be null");
        }
        String clean = hex.trim();
        if (clean.startsWith("0x") || clean.startsWith("0X")) {
            clean = clean.substring(2);
        }
        if (clean.length() != expectedByteLen * 2) {
            throw new IllegalArgumentException(
                    fieldName + " must be " + (expectedByteLen * 2) + " hex chars, got " + clean.length()
            );
        }
        return HexFormat.of().parseHex(clean);
    }

    private static byte[] keccak256(byte[] input) {
        Keccak.Digest256 digest = new Keccak.Digest256();
        return digest.digest(input);
    }
}
