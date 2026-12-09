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

        // Empty response: isCanceled is lenient for legacy resting cancel-all, whereas isExplicitlyCanceled is strictly false
        ClobCancelResponse empty = new ClobCancelResponse(List.of(), Map.of());
        assertThat(empty.isCanceled(id1)).isTrue();
        assertThat(empty.isExplicitlyCanceled(id1)).isFalse();

        // Early overlapped DELETE arriving before slow POST: not_canceled reports "order can't be found"
        ClobCancelResponse earlyRace = new ClobCancelResponse(
                List.of(),
                Map.of(id2.toLowerCase(), "order can't be found - already canceled or matched"));
        assertThat(earlyRace.isExplicitlyCanceled(id2)).isFalse();
        assertThat(earlyRace.isCanceled(id2)).isFalse();
        assertThat(earlyRace.isAlreadyGoneFromBook(id2)).isTrue();
    }
}
