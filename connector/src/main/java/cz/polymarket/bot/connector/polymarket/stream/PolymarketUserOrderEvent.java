package cz.polymarket.bot.connector.polymarket.stream;

/**
 * Normalized order lifecycle event parsed from the authenticated Polymarket CLOB User WebSocket channel ({@code /ws/user}).
 *
 * @param orderId      Polymarket CLOB order ID ({@code id})
 * @param eventSubType lifecycle event subtype ({@code "PLACEMENT"}, {@code "UPDATE"}, or {@code "CANCELLATION"})
 * @param status       order status (e.g. {@code "LIVE"}, {@code "CANCELED"}, {@code "MATCHED"})
 * @param assetId      CLOB conditional token ID ({@code asset_id})
 * @param side         order side ({@code "BUY"} or {@code "SELL"})
 * @param price        limit price per share in USD
 * @param originalSize original order size in shares
 * @param sizeMatched  cumulatively matched size in shares
 */
public record PolymarketUserOrderEvent(
        String orderId,
        String eventSubType,
        String status,
        String assetId,
        String side,
        double price,
        double originalSize,
        double sizeMatched
) {
}
