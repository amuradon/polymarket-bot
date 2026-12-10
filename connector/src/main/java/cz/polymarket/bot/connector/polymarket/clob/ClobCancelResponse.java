package cz.polymarket.bot.connector.polymarket.clob;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Response payload returned by Polymarket CLOB {@code DELETE /order}, {@code DELETE /orders}, and {@code DELETE /cancel-all}.
 *
 * @param canceled    list of order IDs successfully canceled
 * @param notCanceled map of order IDs that could not be canceled to reason strings
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record ClobCancelResponse(
        List<String> canceled,
        @JsonProperty("not_canceled")
        Map<String, String> notCanceled
) {

    /**
     * Checks whether the specified {@code orderId} was explicitly listed in {@code canceled} (case-insensitive).
     * <p>
     * Returns {@code false} on empty responses or when {@code DELETE} encountered an order that had already
     * matched or left the book ({@code not_canceled}), preventing already-matched orders from being falsely
     * classified as cancelled ahead of {@code /ws/user}.
     *
     * @param orderId order ID to check
     * @return {@code true} strictly if {@code canceled} is non-null and contains {@code orderId}
     */
    public boolean isExplicitlyCanceled(String orderId) {
        if (orderId == null || orderId.isBlank() || canceled == null) {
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
     * Returns the {@code not_canceled} reason string for {@code orderId} (case-insensitive), or {@code null} if absent.
     *
     * @param orderId order ID to look up
     * @return reason string or {@code null}
     */
    public String notCanceledReason(String orderId) {
        if (orderId == null || notCanceled == null || notCanceled.isEmpty()) {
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
     * Returns {@code true} when {@code not_canceled} indicates the order no longer exists on the CLOB book
     * (already canceled, matched, expired, or not found), as opposed to a transient failure.
     *
     * @param orderId order ID to inspect
     * @return {@code true} if the order is permanently gone from the CLOB resting book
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
