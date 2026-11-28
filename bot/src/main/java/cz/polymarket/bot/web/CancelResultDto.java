package cz.polymarket.bot.web;

/**
 * Confirmation payload for global or per-strategy order cancellation operations.
 *
 * @param scope               cancellation scope ({@code "INSTANCE"}, {@code "ORDER"}, or {@code "GLOBAL"})
 * @param instanceId          target instance ID (or {@code null} for global cancel)
 * @param canceledOrdersCount number of local tracked orders signalled for cancellation
 * @param message             summary status message
 */
public record CancelResultDto(
        String scope,
        String instanceId,
        int canceledOrdersCount,
        String message
) {
}
