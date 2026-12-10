package cz.polymarket.bot.engine.clob;

import cz.polymarket.bot.strategy.OrderCommand;
import cz.polymarket.bot.strategy.TradeDirection;

import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiConsumer;

/**
 * Framework-free wire protocol records and asynchronous transport SPI representing Polymarket CLOB
 * REST endpoints ({@code POST /order}, {@code POST /orders}, {@code DELETE /order}, {@code DELETE /orders},
 * {@code DELETE /cancel-all}, {@code GET /data/order/{id}}) and authenticated {@code /ws/user} frames.
 * <p>
 * Shared identically across {@code LIVE} (backed by {@code PolymarketClobRestClient} and {@code /ws/user}),
 * {@code PAPER}, and {@code BACKTEST} (backed by {@code SimulatedClobExecutionEngine} acting as a
 * Polymarket CLOB server stub).
 */
public final class ClobWireProtocol {

    private ClobWireProtocol() {
    }

    /** Maximum number of orders accepted by Polymarket {@code POST /orders} in a single HTTP request. */
    public static final int MAX_BATCH_POST_ORDERS = 15;

    /**
     * Normalized order owner routing tuple linking a Polymarket CLOB {@code orderId} to its owning
     * strategy instance and client order identifier.
     *
     * @param instanceId    owning strategy instance identifier
     * @param clientOrderId strategy-assigned client order identifier
     */
    public record ClobOrderOwner(String instanceId, String clientOrderId) {
    }

    /**
     * Synchronous REST taker fill metadata emitted so shared wallet guards can deduplicate subsequent
     * {@code /ws/user} trade confirmations without double-counting cash deltas.
     *
     * @param clobOrderId    Polymarket CLOB order identifier
     * @param instanceId     owning strategy instance identifier
     * @param buy            {@code true} for {@code BUY}, {@code false} for {@code SELL}
     * @param shares         immediately filled share quantity
     * @param price          average execution price in USD
     * @param signedDeltaUsd net signed USDC cash delta including taker fee
     * @param timestampMs    fill completion timestamp in epoch milliseconds UTC
     */
    public record ClobLocalRestFill(
            String clobOrderId,
            String instanceId,
            boolean buy,
            double shares,
            double price,
            double signedDeltaUsd,
            long timestampMs
    ) {
    }

    /**
     * Prepared order submission request ready for wire dispatch after deterministic {@code precomputedOrderId}
     * derivation.
     *
     * @param instanceId         owning strategy instance identifier
     * @param command            original strategy order command
     * @param side               canonical binary trade direction ({@code UP} or {@code DOWN})
     * @param isBuy              {@code true} for {@code BUY}, {@code false} for {@code SELL}
     * @param limitPriceMc       normalized limit price in millicents ({@code 1..999})
     * @param normalizedShares   normalized share quantity
     * @param submitTimestampMs  submission timestamp in epoch milliseconds UTC
     * @param clobTokenId        resolved 256-bit conditional token ID
     * @param precomputedOrderId deterministic EIP-712 (or simulator) CLOB order hash
     * @param contextAttachment  opaque caller telemetry/envelope attachment (nullable)
     */
    public record ClobWireSubmitItem(
            String instanceId,
            OrderCommand command,
            TradeDirection side,
            boolean isBuy,
            int limitPriceMc,
            double normalizedShares,
            long submitTimestampMs,
            String clobTokenId,
            String precomputedOrderId,
            Object contextAttachment
    ) {
    }

    /**
     * Wire result returned by Polymarket {@code POST /order} or an individual element of {@code POST /orders}.
     *
     * @param success           {@code true} when order submission succeeded
     * @param orderId           assigned Polymarket CLOB order ID ({@code 0x...})
     * @param status            CLOB order status ({@code "live"}, {@code "matched"}, {@code "delayed"}, {@code "rejected"})
     * @param filledMicroShares immediately matched share quantity in micro-shares ({@code 1 share = 1,000,000})
     * @param filledMicroUsdc   immediately matched USDC notional in micro-USDC ({@code $1.00 = 1,000,000})
     * @param errorMsg          rejection error message, or empty string on success
     */
    public record ClobWireOrderResult(
            boolean success,
            String orderId,
            String status,
            long filledMicroShares,
            long filledMicroUsdc,
            String errorMsg
    ) {
        /** Returns immediately matched share quantity as a decimal {@code double}. */
        public double filledShares() {
            return filledMicroShares > 0L ? (filledMicroShares / 1_000_000.0) : 0.0;
        }

        /** Returns average immediate execution price in millicents ({@code 0} when unfilled). */
        public int avgPriceMc() {
            if (filledMicroShares <= 0L || filledMicroUsdc <= 0L) {
                return 0;
            }
            return (int) Math.round((filledMicroUsdc * 1_000.0) / filledMicroShares);
        }

        /**
         * Returns {@code true} when {@code POST /order(s)} was rejected with HTTP 400 {@code "Already canceled"}
         * because an overlapped {@code DELETE} pre-tombstoned {@code orderId} before {@code POST} reached matching.
         */
        public boolean isAlreadyCanceledRejection() {
            if (success || errorMsg == null || errorMsg.isBlank()) {
                return false;
            }
            String lower = errorMsg.toLowerCase(Locale.ROOT);
            return lower.contains("already canceled") || lower.contains("already cancelled");
        }
    }

    /**
     * Wire result returned by Polymarket {@code DELETE /order}, {@code DELETE /orders}, or {@code DELETE /cancel-all}.
     * <p>
     * Strictly distinguishes explicit matching-engine cancellation ({@link #isExplicitlyCanceled(String)})
     * from ambiguous absence from the resting book ({@link #isAlreadyGoneFromBook(String)} or omitted reason),
     * preventing already-matched orders from being falsely marked {@code CANCELLED} ahead of {@code /ws/user}.
     *
     * @param canceled    order IDs explicitly confirmed removed from the resting book by the matching engine
     * @param notCanceled map of {@code orderId -> reason} for orders that were not cancelled
     */
    public record ClobWireCancelResult(
            List<String> canceled,
            Map<String, String> notCanceled
    ) {
        public ClobWireCancelResult {
            canceled = canceled != null ? List.copyOf(canceled) : List.of();
            notCanceled = notCanceled != null ? Map.copyOf(notCanceled) : Map.of();
        }

        /**
         * Returns {@code true} strictly when {@code orderId} is explicitly listed in {@code canceled}
         * (case-insensitive). Never infers cancellation from an empty {@code notCanceled} map.
         *
         * @param orderId CLOB order ID to check
         * @return {@code true} only if explicitly confirmed cancelled
         */
        public boolean isExplicitlyCanceled(String orderId) {
            if (orderId == null || orderId.isBlank() || canceled.isEmpty()) {
                return false;
            }
            for (String c : canceled) {
                if (c != null && c.equalsIgnoreCase(orderId)) {
                    return true;
                }
            }
            return false;
        }

        /**
         * Returns the {@code not_canceled} reason string for {@code orderId} (case-insensitive), or {@code null}
         * if {@code orderId} is absent from {@code notCanceled}.
         *
         * @param orderId CLOB order ID to inspect
         * @return reason string or {@code null}
         */
        public String notCanceledReason(String orderId) {
            if (orderId == null || notCanceled.isEmpty()) {
                return null;
            }
            String exact = notCanceled.get(orderId);
            if (exact != null) {
                return exact;
            }
            for (Map.Entry<String, String> entry : notCanceled.entrySet()) {
                if (entry.getKey() != null && entry.getKey().equalsIgnoreCase(orderId)) {
                    return entry.getValue() != null ? entry.getValue() : "";
                }
            }
            return null;
        }

        /**
         * Returns {@code true} when {@code notCanceled} indicates the order no longer rests on the CLOB book
         * (e.g. {@code "already canceled or matched"}, {@code "order can't be found"}, {@code "filled"},
         * {@code "expired"}), as opposed to a transient server/rate-limit rejection where the order may still rest.
         *
         * @param orderId CLOB order ID to inspect
         * @return {@code true} when {@code notCanceled} reports the order is permanently gone from the book
         */
        public boolean isAlreadyGoneFromBook(String orderId) {
            String reason = notCanceledReason(orderId);
            if (reason == null) {
                return false;
            }
            String norm = reason.toLowerCase(Locale.ROOT);
            return norm.contains("already")
                    || norm.contains("not found")
                    || norm.contains("can't be found")
                    || norm.contains("cannot be found")
                    || norm.contains("does not exist")
                    || norm.contains("matched")
                    || norm.contains("filled")
                    || norm.contains("expired")
                    || norm.contains("closed");
        }
    }

    /**
     * Authoritative order snapshot returned by {@code GET /data/order/{id}} (used as the bounded grace
     * fallback when an ambiguous {@code DELETE} response is not followed by a {@code /ws/user} frame).
     *
     * @param orderId            CLOB order identifier
     * @param status             exchange order status (e.g. {@code "LIVE"}, {@code "MATCHED"}, {@code "CANCELED"})
     * @param originalSizeShares original order size in shares
     * @param sizeMatchedShares  cumulative matched size in shares
     * @param price              limit price in USD
     */
    public record ClobWireOrderState(
            String orderId,
            String status,
            double originalSizeShares,
            double sizeMatchedShares,
            double price
    ) {
    }

    /**
     * Canonical {@code /ws/user} trade execution notification (real or simulated by {@code SimulatedClobExecutionEngine}).
     *
     * @param tradeId      unique trade identifier
     * @param orderId      matched CLOB order identifier ({@code 0x...})
     * @param assetId      conditional token asset identifier
     * @param isBuy        {@code true} if our side of the trade is {@code BUY}, {@code false} for {@code SELL}
     * @param isMaker      {@code true} if our order was resting as maker, {@code false} if taker
     * @param price        execution price in USD
     * @param sizeShares   matched share quantity in this trade print
     * @param feeRateBps   applied fee rate in basis points ({@code < 0} to use default schedule)
     * @param status       settlement lifecycle status ({@code "MATCHED"}, {@code "MINED"}, {@code "CONFIRMED"}, {@code "RETRYING"}, {@code "FAILED"})
     * @param timestampMs  event receipt/delivery timestamp in epoch milliseconds UTC
     * @param wsExtraLagMs observed/simulated {@code /ws/user} extra push lag in ms ({@code -1} when measured externally)
     */
    public record ClobWireUserTradeEvent(
            String tradeId,
            String orderId,
            String assetId,
            boolean isBuy,
            boolean isMaker,
            double price,
            double sizeShares,
            int feeRateBps,
            String status,
            long timestampMs,
            long wsExtraLagMs
    ) {
        /** Convenience constructor when {@code wsExtraLagMs} is tracked externally ({@code -1L}). */
        public ClobWireUserTradeEvent(
                String tradeId,
                String orderId,
                String assetId,
                boolean isBuy,
                boolean isMaker,
                double price,
                double sizeShares,
                int feeRateBps,
                String status,
                long timestampMs) {
            this(tradeId, orderId, assetId, isBuy, isMaker, price, sizeShares, feeRateBps, status, timestampMs, -1L);
        }
    }

    /**
     * Canonical {@code /ws/user} order lifecycle event ({@code PLACEMENT}, {@code UPDATE}, {@code CANCELLATION}).
     *
     * @param orderId      CLOB order identifier ({@code 0x...})
     * @param eventSubType event subtype ({@code "PLACEMENT"}, {@code "UPDATE"}, {@code "CANCELLATION"})
     * @param status       order status ({@code "LIVE"}, {@code "CANCELED"}, {@code "MATCHED"})
     * @param timestampMs  event receipt/delivery timestamp in epoch milliseconds UTC
     */
    public record ClobWireUserOrderEvent(
            String orderId,
            String eventSubType,
            String status,
            long timestampMs
    ) {
        /** Returns {@code true} if this event represents an exchange-side cancellation notification. */
        public boolean isCancellation() {
            return "CANCELLATION".equalsIgnoreCase(eventSubType)
                    || "CANCELED".equalsIgnoreCase(status)
                    || "CANCELLED".equalsIgnoreCase(status)
                    || (status != null && status.toUpperCase(Locale.ROOT).startsWith("CANCELED_"));
        }
    }

    /**
     * Completion callback carrying the wire response, optional transport error, completion timestamp, and RTT.
     *
     * @param <T> wire response payload type
     */
    @FunctionalInterface
    public interface WireCallback<T> {
        /**
         * Invoked when the wire operation completes or fails.
         *
         * @param result   wire payload (nullable on error)
         * @param error    transport/HTTP failure (nullable on normal HTTP response)
         * @param finishMs completion timestamp in epoch milliseconds UTC
         * @param rttMs    measured or simulated round-trip latency in milliseconds
         */
        void onComplete(T result, Throwable error, long finishMs, long rttMs);
    }

    /**
     * Thin wire transport SPI implemented by live HTTP/2 REST (`PolymarketClobRestClient`) in {@code LIVE}
     * mode and by {@code SimulatedClobExecutionEngine}'s Polymarket server stub in {@code PAPER} and {@code BACKTEST}.
     */
    public interface ClobWireTransport {

        /** Dispatches {@code POST /order} for a single prepared order. */
        void submitOrder(ClobWireSubmitItem item, WireCallback<ClobWireOrderResult> callback);

        /** Dispatches {@code POST /orders} for a batch of prepared orders (up to 15 per chunk). */
        void submitOrders(List<ClobWireSubmitItem> items, WireCallback<List<ClobWireOrderResult>> callback);

        /**
         * Dispatches {@code DELETE /order} for a single CLOB order ID.
         *
         * @param instanceId        owning strategy instance ID
         * @param clobOrderId       target CLOB order ID
         * @param earlyInFlight     {@code true} when cancelling an in-flight {@code POST} via precomputed ID
         * @param requestTimestampMs cancellation initiation timestamp in epoch ms UTC
         * @param contextAttachment opaque caller telemetry attachment (nullable)
         * @param callback          completion callback
         */
        void cancelOrder(
                String instanceId,
                String clobOrderId,
                boolean earlyInFlight,
                long requestTimestampMs,
                Object contextAttachment,
                WireCallback<ClobWireCancelResult> callback);

        /**
         * Dispatches {@code DELETE /orders} for a batch of CLOB order IDs.
         *
         * @param instanceId        owning strategy instance ID
         * @param clobOrderIds      ordered list of CLOB order IDs to cancel
         * @param earlyOrderIdPredicate predicate returning {@code true} for IDs that are still in-flight pre-book
         * @param requestTimestampMs cancellation initiation timestamp in epoch ms UTC
         * @param contextAttachment opaque caller telemetry attachment (nullable)
         * @param callback          completion callback
         */
        void cancelOrders(
                String instanceId,
                List<String> clobOrderIds,
                java.util.function.Predicate<String> earlyOrderIdPredicate,
                long requestTimestampMs,
                Object contextAttachment,
                WireCallback<ClobWireCancelResult> callback);

        /** Dispatches global {@code DELETE /cancel-all}. */
        void cancelAllOrders(long requestTimestampMs, WireCallback<ClobWireCancelResult> callback);

        /**
         * Queries {@code GET /data/order/{id}} to resolve an ambiguous cancellation when no {@code /ws/user}
         * event arrived within the grace window.
         *
         * @param instanceId  owning strategy instance ID
         * @param clobOrderId CLOB order ID to inspect
         * @param queryTsMs   query timestamp in epoch milliseconds UTC
         * @param callback    callback receiving {@code Optional<ClobWireOrderState>} (or transport error)
         */
        void queryOrderState(
                String instanceId,
                String clobOrderId,
                long queryTsMs,
                BiConsumer<Optional<ClobWireOrderState>, Throwable> callback);
    }

    /** Normalizes a Polymarket CLOB order ID to trimmed lowercase ({@code ""} when null/blank). */
    public static String normalizeClobId(String id) {
        return id == null ? "" : id.trim().toLowerCase(Locale.ROOT);
    }
}
