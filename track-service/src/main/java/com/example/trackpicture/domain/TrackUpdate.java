package com.example.trackpicture.domain;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.PositiveOrZero;
import jakarta.validation.constraints.Size;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

/**
 * A position update of a track: the message of the 'track-updates' topic and, once validated,
 * the object the rest of the application works with. The annotations are the constraints of the data model.
 *
 * <p>The pair (trackId, timestamp) is the identity of an update: two updates with the same pair are
 * the same message (a duplicate) if all other fields match, or a conflict if they do not.
 *
 * @param timestamp sensor time of the measurement (event time), in UTC
 * @param altitude  optional, {@code null} when the source did not report it
 * @param heading   optional, {@code null} when the source did not report it
 */
@JsonIgnoreProperties(ignoreUnknown = true) // the source may add fields without breaking us
public record TrackUpdate(

        @NotBlank
        @Size(max = 128) // matches the track_id column
        String trackId,

        @NotNull
        Instant timestamp,

        @NotNull
        @DecimalMin("-90")
        @DecimalMax("90")
        Double latitude,

        @NotNull
        @DecimalMin("-180")
        @DecimalMax("180")
        Double longitude,

        @PositiveOrZero
        Double altitude,

        @DecimalMin("0")
        @DecimalMax(value = "360", inclusive = false)
        Double heading,

        @NotNull
        TrackIdentity identity) {

    public TrackUpdate {
        // The database stores microseconds. Keeping the same precision everywhere means the identity
        // (trackId, timestamp) of an update is the same in memory, on the topic and in the database.
        if (timestamp != null) {
            timestamp = timestamp.truncatedTo(ChronoUnit.MICROS);
        }
    }
}
