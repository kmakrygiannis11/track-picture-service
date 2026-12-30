package com.example.trackpicture.picture;

import com.example.trackpicture.config.PictureProperties;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;

/**
 * Decides whether a track is active, stale or dropped from the age of its latest measurement.
 *
 * <p>Age is measured from the sensor timestamp, not from the moment we received the message: what matters
 * for a picture of the airspace is how old the position is. A measurement that reaches us late is therefore
 * stale or dropped right away. This assumes the clocks of the sources are synchronised with ours.
 *
 * <p>The status is a pure function of (timestamp, now), so nothing has to be stored or scheduled for it,
 * and it comes out the same after the Picture is rebuilt from the topic.
 */
@Component
@RequiredArgsConstructor
public class TrackStatusPolicy {

    private final PictureProperties properties;

    public TrackStatus statusOf(Instant timestamp, Instant now) {
        Duration age = Duration.between(timestamp, now);
        if (age.compareTo(properties.dropAfter()) >= 0) {
            return TrackStatus.DROPPED;
        }
        if (age.compareTo(properties.staleAfter()) >= 0) {
            return TrackStatus.STALE;
        }
        return TrackStatus.ACTIVE;
    }
}
