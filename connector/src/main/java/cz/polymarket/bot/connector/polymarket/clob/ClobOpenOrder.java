package cz.polymarket.bot.connector.polymarket.clob;

import com.fasterxml.jackson.annotation.JsonAlias;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Immutable snapshot of an order returned by Polymarket CLOB {@code GET /data/orders} or {@code GET /data/order/{id}}.
 *
 * @param orderId CLOB order identifier
 * @param market condition / market identifier
 * @param assetId conditional token ID
 * @param side order side ({@code BUY} or {@code SELL})
 * @param price limit price as decimal string
 * @param originalSize original order size in shares
 * @param sizeMatched matched size in shares
 * @param status order status (e.g. {@code LIVE})
 * @param orderType time-in-force / order type (e.g. {@code GTC})
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record ClobOpenOrder(
        @JsonProperty("id") @JsonAlias("orderID") String orderId,
        @JsonProperty("market") String market,
        @JsonProperty("asset_id") @JsonAlias("assetId") String assetId,
        @JsonProperty("side") String side,
        @JsonProperty("price") String price,
        @JsonProperty("original_size") @JsonAlias("originalSize") String originalSize,
        @JsonProperty("size_matched") @JsonAlias("sizeMatched") String sizeMatched,
        @JsonProperty("status") String status,
        @JsonProperty("order_type") @JsonAlias("orderType") String orderType
) {
}
