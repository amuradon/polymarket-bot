package cz.polymarket.bot.connector.polymarket.clob;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link ClobCancelResponse} explicit vs. inferred cancellation predicates.
 */
class ClobCancelResponseTest {

    @Test
    void distinguishesExplicitlyCanceledFromEmptyResponseAndNotFoundRace() {
        String id1 = "0xAbCdEf01";
        String id2 = "0x99887766";

        ClobCancelResponse explicit = new ClobCancelResponse(List.of("0xabcdef01"), Map.of());
        assertThat(explicit.isExplicitlyCanceled(id1)).isTrue();
        assertThat(explicit.isExplicitlyCanceled("0xdeadbeef")).isFalse();
        assertThat(explicit.isExplicitlyCanceled(null)).isFalse();
        assertThat(explicit.isExplicitlyCanceled("   ")).isFalse();

        // Empty response: strictly NOT explicitly canceled (must defer to /ws/user or GET /data/order/{id})
        ClobCancelResponse empty = new ClobCancelResponse(List.of(), Map.of());
        assertThat(empty.isExplicitlyCanceled(id1)).isFalse();
        assertThat(empty.isAlreadyGoneFromBook(id1)).isFalse();
        assertThat(empty.notCanceledReason(id1)).isNull();

        // Ambiguous DELETE when order already matched or early overlapped DELETE beat slow POST
        ClobCancelResponse earlyRace = new ClobCancelResponse(
                List.of(),
                Map.of(id2.toLowerCase(), "order can't be found - already canceled or matched"));
        assertThat(earlyRace.isExplicitlyCanceled(id2)).isFalse();
        assertThat(earlyRace.isAlreadyGoneFromBook(id2)).isTrue();

        // Transient rate-limit / internal rejection where order may still rest on the book
        ClobCancelResponse transientErr = new ClobCancelResponse(
                List.of(),
                Map.of(id2.toLowerCase(), "rate limit exceeded"));
        assertThat(transientErr.isExplicitlyCanceled(id2)).isFalse();
        assertThat(transientErr.isAlreadyGoneFromBook(id2)).isFalse();
        assertThat(transientErr.notCanceledReason(id2)).isEqualTo("rate limit exceeded");
    }
}
