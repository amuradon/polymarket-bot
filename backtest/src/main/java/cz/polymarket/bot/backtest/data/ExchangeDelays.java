package cz.polymarket.bot.backtest.data;

/**
 * Immutable simulated one-way exchange WebSocket feed delays in milliseconds
 * used for per-run backtest engine configuration.
 *
 * @param binanceDelayMs simulated one-way feed delay for Binance in milliseconds
 * @param krakenDelayMs simulated one-way feed delay for Kraken in milliseconds
 * @param coinbaseDelayMs simulated one-way feed delay for Coinbase in milliseconds
 */
public record ExchangeDelays(
        long binanceDelayMs,
        long krakenDelayMs,
        long coinbaseDelayMs
) {
    /**
     * Validates that all exchange feed delays are non-negative.
     */
    public ExchangeDelays {
        if (binanceDelayMs < 0L) {
            throw new IllegalArgumentException("binanceDelayMs must be non-negative");
        }
        if (krakenDelayMs < 0L) {
            throw new IllegalArgumentException("krakenDelayMs must be non-negative");
        }
        if (coinbaseDelayMs < 0L) {
            throw new IllegalArgumentException("coinbaseDelayMs must be non-negative");
        }
    }
}
