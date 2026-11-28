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
     * Checks whether the specified {@code orderId} was confirmed canceled (case-insensitive).
     *
     * @param orderId order ID to check
     * @return {@code true} if present in {@code canceled} or absent from {@code notCanceled}
     */
    public boolean isCanceled(String orderId) {
        if (orderId == null || orderId.isBlank()) {
            return false;
        }
        if (canceled != null) {
            for (String c : canceled) {
                if (c != null && c.equalsIgnoreCase(orderId)) {
                    return true;
                }
            }
        }
        return notCanceledReason(orderId) == null;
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
