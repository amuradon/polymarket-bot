package cz.polymarket.bot.strategy;

import java.math.BigDecimal;

/**
 * Execution report notification for an order (acknowledgement, incremental fill, cancellation, or rejection).
 * <p>
 * For {@code "PARTIALLY_FILLED"} and {@code "FILLED"} reports, {@code executedSize} represents the
 * <b>incremental</b> share quantity executed in this fill event at {@code executedPrice}.
 *
 * @param clientOrderId   strategy-assigned client order ID
 * @param exchangeOrderId exchange-assigned CLOB order ID (or empty if unavailable)
 * @param status          report status ({@code "NEW"}, {@code "PARTIALLY_FILLED"}, {@code "FILLED"},
 *                        {@code "CANCELLED"}, {@code "REJECTED"}, or {@code "EXPIRED"})
 * @param executedPrice   execution price for this fill (or {@link BigDecimal#ZERO} if non-fill)
 * @param executedSize    incremental executed share quantity for this fill (or {@link BigDecimal#ZERO} if non-fill)
 * @param timestampMs     report timestamp in epoch milliseconds UTC
 * @param message         diagnostic detail message
 * @param makerFill       {@code true} when this fill executed passively as a maker order, {@code false} for taker
 */
public record ExecutionReport(
        String clientOrderId,
        String exchangeOrderId,
        String status,
        BigDecimal executedPrice,
        BigDecimal executedSize,
        long timestampMs,
        String message,
        boolean makerFill
) {
    /**
     * Validates mandatory execution report fields.
     */
    public ExecutionReport {
        if (clientOrderId == null || clientOrderId.isBlank()) {
            throw new IllegalArgumentException("clientOrderId cannot be null or blank");
        }
        if (status == null || status.isBlank()) {
            throw new IllegalArgumentException("status cannot be null or blank");
        }
    }
}
