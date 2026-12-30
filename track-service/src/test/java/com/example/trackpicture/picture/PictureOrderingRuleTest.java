package com.example.trackpicture.picture;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Instant;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

class PictureOrderingRuleTest {

    private static final Instant T1 = Instant.parse("2026-06-01T10:00:00Z");
    private static final Instant T2 = Instant.parse("2026-06-01T10:00:05Z");
    private static final Instant T3 = Instant.parse("2026-06-01T10:00:10Z");

    @Test
    void firstUpdateOfATrackIsApplied() {
        assertThat(PictureOrderingRule.shouldReplace(null, T1)).isTrue();
    }

    @Test
    void newerUpdateReplacesTheCurrentState() {
        assertThat(PictureOrderingRule.shouldReplace(T1, T2)).isTrue();
    }

    @Test
    void olderUpdateDoesNotReplaceANewerState() {
        assertThat(PictureOrderingRule.shouldReplace(T2, T1)).isFalse();
    }

    @Test
    void updateWithTheSameTimestampDoesNotReplace() {
        assertThat(PictureOrderingRule.shouldReplace(T2, T2)).isFalse();
    }

    /**
     * Whatever the delivery order, and however many times a message is redelivered or replayed,
     * the Picture ends up holding the newest update.
     */
    @ParameterizedTest(name = "delivery order {0}")
    @MethodSource("deliveryOrders")
    void anyDeliveryOrderEndsInTheNewestState(List<Instant> deliveries) {
        Instant current = null;
        for (Instant incoming : deliveries) {
            if (PictureOrderingRule.shouldReplace(current, incoming)) {
                current = incoming;
            }
        }

        assertThat(current).isEqualTo(T3);
    }

    static Stream<List<Instant>> deliveryOrders() {
        return Stream.of(
                List.of(T1, T2, T3),             // in order
                List.of(T3, T2, T1),             // fully reversed
                List.of(T2, T3, T1),             // late arrival of the oldest
                List.of(T1, T3, T2),             // late arrival in the middle
                List.of(T1, T2, T2, T3, T3),     // redelivery
                List.of(T1, T2, T3, T1, T2, T3)  // full replay
        );
    }
}
