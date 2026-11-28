package cz.polymarket.bot.connector.polymarket.relayer;

import java.math.BigInteger;

/**
 * Single EVM contract call inside a Polymarket {@code DepositWallet} EIP-712 {@code Batch} transaction.
 *
 * @param target  20-byte target contract address ({@code 0x...})
 * @param value   native MATIC/POL value in wei (typically {@link BigInteger#ZERO})
 * @param dataHex {@code 0x}-prefixed ABI-encoded calldata hex string
 */
public record RelayerCall(
        String target,
        BigInteger value,
        String dataHex
) {
    /**
     * Convenience constructor for zero-value contract calls.
     *
     * @param target  20-byte target contract address ({@code 0x...})
     * @param dataHex {@code 0x}-prefixed ABI-encoded calldata hex string
     */
    public RelayerCall(String target, String dataHex) {
        this(target, BigInteger.ZERO, dataHex);
    }
}
