package cz.polymarket.bot.connector.polymarket.clob;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link ClobOrderResponse} tombstone rejection detection.
 */
class ClobOrderResponseTest {

    @Test
    void detectsAlreadyCanceledRejectionAcrossSpellingsAndIgnoresOtherResponses() {
        ClobOrderResponse tombstoneUs = new ClobOrderResponse(
                "HTTP 400: {\"error\":\"order 0x8131ca is invalid. Already canceled.\"}",
                "", "", "", "rejected", List.of(), false);
        ClobOrderResponse tombstoneUk = new ClobOrderResponse(
                "order 0xabc is invalid. ALREADY CANCELLED.",
                "", "", "", "rejected", List.of(), false);
        ClobOrderResponse postOnly = new ClobOrderResponse(
                "HTTP 400: {\"error\":\"invalid post-only order: order crosses book\"}",
                "", "", "", "rejected", List.of(), false);
        ClobOrderResponse okResp = new ClobOrderResponse(
                "Already canceled", "0x123", "0", "0", "live", List.of(), true);
        ClobOrderResponse emptyErr = new ClobOrderResponse(
                null, "", "", "", "rejected", List.of(), false);

        assertThat(tombstoneUs.isAlreadyCanceledRejection()).isTrue();
        assertThat(tombstoneUk.isAlreadyCanceledRejection()).isTrue();
        assertThat(postOnly.isAlreadyCanceledRejection()).isFalse();
        assertThat(okResp.isAlreadyCanceledRejection()).isFalse();
        assertThat(emptyErr.isAlreadyCanceledRejection()).isFalse();
    }
}
