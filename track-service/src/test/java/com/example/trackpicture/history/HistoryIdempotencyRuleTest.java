package com.example.trackpicture.history;

import com.example.trackpicture.domain.TrackIdentity;
import com.example.trackpicture.domain.TrackUpdate;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class HistoryIdempotencyRuleTest {

    private static final Instant TIMESTAMP = Instant.parse("2026-06-01T10:00:00Z");

    @Test
    void updateSeenForTheFirstTimeIsInserted() {
        assertThat(HistoryIdempotencyRule.decide(null, update(37.98, 10500.0, TrackIdentity.FRIEND)))
                .isEqualTo(HistoryDecision.INSERT);
    }

    @Test
    void sameUpdateDeliveredAgainIsADuplicate() {
        TrackUpdate stored = update(37.98, 10500.0, TrackIdentity.FRIEND);
        TrackUpdate redelivered = update(37.98, 10500.0, TrackIdentity.FRIEND);

        assertThat(HistoryIdempotencyRule.decide(stored, redelivered)).isEqualTo(HistoryDecision.DUPLICATE);
    }

    @Test
    void sameIdentityWithDifferentPositionIsAConflict() {
        TrackUpdate stored = update(37.98, 10500.0, TrackIdentity.FRIEND);
        TrackUpdate incoming = update(38.50, 10500.0, TrackIdentity.FRIEND);

        assertThat(HistoryIdempotencyRule.decide(stored, incoming)).isEqualTo(HistoryDecision.CONFLICT);
    }

    @Test
    void sameIdentityWithDifferentClassificationIsAConflict() {
        TrackUpdate stored = update(37.98, 10500.0, TrackIdentity.UNKNOWN);
        TrackUpdate incoming = update(37.98, 10500.0, TrackIdentity.HOSTILE);

        assertThat(HistoryIdempotencyRule.decide(stored, incoming)).isEqualTo(HistoryDecision.CONFLICT);
    }

    @Test
    void optionalFieldReportedInOneAndMissingInTheOtherIsAConflict() {
        TrackUpdate stored = update(37.98, 10500.0, TrackIdentity.FRIEND);
        TrackUpdate incoming = update(37.98, null, TrackIdentity.FRIEND);

        assertThat(HistoryIdempotencyRule.decide(stored, incoming)).isEqualTo(HistoryDecision.CONFLICT);
    }

    private static TrackUpdate update(double latitude, Double altitude, TrackIdentity identity) {
        return new TrackUpdate("TRK-1", TIMESTAMP, latitude, 23.72, altitude, 270.5, identity);
    }
}
