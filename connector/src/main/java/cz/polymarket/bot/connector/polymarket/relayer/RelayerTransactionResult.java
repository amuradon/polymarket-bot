package cz.polymarket.bot.connector.polymarket.relayer;

/**
 * Terminal outcome of a gasless transaction submitted to {@code https://relayer-v2.polymarket.com}.
 *
 * @param confirmed       {@code true} when Relayer reached {@code STATE_CONFIRMED}
 * @param transactionId   Relayer transaction UUID/ID
 * @param transactionHash Polygon transaction hash ({@code 0x...}) when mined/confirmed
 * @param state           terminal Relayer state string (e.g. {@code STATE_CONFIRMED}, {@code STATE_FAILED})
 * @param errorMessage    failure message if {@code !confirmed}
 */
public record RelayerTransactionResult(
        boolean confirmed,
        String transactionId,
        String transactionHash,
        String state,
        String errorMessage
) {
}
