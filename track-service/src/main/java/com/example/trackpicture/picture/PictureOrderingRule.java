package com.example.trackpicture.picture;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * The ordering rule of the Picture: the state of a track is only ever replaced by a strictly newer one.
 *
 * <p>"Newer" is decided by the sensor timestamp, never by arrival order. Because the rule keeps the
 * maximum timestamp, applying the same set of updates in any order, any number of times, ends in the
 * same state. That is what makes out-of-order delivery, redelivery and replay safe for the Picture.
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class PictureOrderingRule {

    /**
     * @param currentTimestamp timestamp of the state currently held, or {@code null} if the track is not in the Picture
     * @return {@code true} if the incoming update must become the new state. An equal timestamp does not
     *         replace: it is either a duplicate or a conflicting message, and in both cases the first one wins.
     */
    public static boolean shouldReplace(Instant currentTimestamp, Instant incomingTimestamp) {
        return currentTimestamp == null || incomingTimestamp.isAfter(currentTimestamp);
    }
}
