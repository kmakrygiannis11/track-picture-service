package com.example.trackpicture.picture;

/** How fresh the latest known state of a track is. Computed when the track is read, never stored. */
public enum TrackStatus {
    /** The latest measurement is recent. */
    ACTIVE,
    /** No measurement for longer than the stale threshold. */
    STALE,
    /** No measurement for longer than the drop threshold. */
    DROPPED
}
