package com.example.trackpicture.picture;

import com.example.trackpicture.domain.TrackIdentity;

import java.time.Instant;

/**
 * The latest known state of a track as the API reports it: the stored state plus its status.
 *
 * @param timestamp sensor time of the latest measurement
 * @param altitude  {@code null} when the latest update did not report it
 * @param heading   {@code null} when the latest update did not report it
 * @param status    computed at read time from the age of the latest measurement, never stored
 */
public record TrackState(
        String trackId,
        Instant timestamp,
        double latitude,
        double longitude,
        Double altitude,
        Double heading,
        TrackIdentity identity,
        TrackStatus status) {

    static TrackState of(TrackPicture picture, TrackStatus status) {
        return new TrackState(
                picture.getTrackId(),
                picture.getEventTime(),
                picture.getLatitude(),
                picture.getLongitude(),
                picture.getAltitude(),
                picture.getHeading(),
                picture.getIdentity(),
                status);
    }
}
