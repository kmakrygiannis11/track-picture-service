package com.example.trackpicture.history;

import com.example.trackpicture.domain.TrackUpdate;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;

/**
 * The idempotency rule of the History: an update is stored once, however many times it is delivered.
 *
 * <p>Messages carry no message id, so the identity of an update is (trackId, timestamp). The caller looks
 * up the stored update with that identity and this rule classifies the incoming one against it.
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class HistoryIdempotencyRule {

    /**
     * @param stored the update already stored under the same (trackId, timestamp), or {@code null} if there is none
     */
    public static HistoryDecision decide(TrackUpdate stored, TrackUpdate incoming) {
        if (stored == null) {
            return HistoryDecision.INSERT;
        }
        return stored.equals(incoming) ? HistoryDecision.DUPLICATE : HistoryDecision.CONFLICT;
    }
}
