package cz.polymarket.bot.engine;

import cz.polymarket.bot.strategy.OrderType;
import cz.polymarket.bot.strategy.TradeDirection;

/**
 * Immutable snapshot of an active in-flight or resting order tracked by {@link CoreTradingEngine}.
 *
 * @param clientOrderId     strategy-assigned client order ID
 * @param clobOrderId       exchange-assigned CLOB order ID (empty until acknowledged)
 * @param side              outcome token direction ({@link TradeDirection#UP} or {@link TradeDirection#DOWN})
 * @param isBuy             {@code true} for {@code BUY}, {@code false} for {@code SELL}
 * @param orderType         order execution semantics ({@link OrderType})
 * @param limitPrice        clamped limit price in {@code (0.0, 1.0)}
 * @param originalShares    requested share quantity
 * @param filledShares      cumulatively filled share quantity so far
 * @param remainingShares   remaining open share quantity
 * @param status            current order lifecycle {@link OrderStatus}
 * @param submitTimestampMs submission timestamp in epoch milliseconds UTC
 */
public record OpenOrder(
        String clientOrderId,
        String clobOrderId,
        TradeDirection side,
        boolean isBuy,
        OrderType orderType,
        double limitPrice,
        double originalShares,
        double filledShares,
        double remainingShares,
        OrderStatus status,
        long submitTimestampMs
) {
    /**
     * Lifecycle status of an active order tracked by {@link CoreTradingEngine}.
     */
    public enum OrderStatus {
        /** Order submitted to gateway and awaiting exchange acknowledgement or immediate fill. */
        PENDING_NEW,
        /** Order acknowledged and resting on the CLOB order book. */
        OPEN,
        /** Order partially filled and remaining shares still resting on the book. */
        PARTIALLY_FILLED,
        /** Cancellation requested and awaiting terminal confirmation from the venue. */
        PENDING_CANCEL
    }

    /**
     * Normalizes optional identifiers.
     */
    public OpenOrder {
        clobOrderId = clobOrderId != null ? clobOrderId : "";
    }
}
