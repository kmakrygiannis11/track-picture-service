package com.example.trackpicture.history;

import com.example.trackpicture.domain.TrackIdentity;
import com.example.trackpicture.domain.TrackUpdate;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;
import org.hibernate.annotations.CreationTimestamp;

import java.time.Instant;

/**
 * One unique, valid update of a track. Rows are inserted once and never changed.
 *
 * <p>The table is created by Flyway (V2__create_track_history.sql). The column and constraint details
 * below describe that table so the model can be read on its own; they must be kept in sync with it.
 */
@Entity
@Table(
        name = "track_history",
        // (track_id, event_time) is the identity of an update: the same update cannot be stored twice.
        // The index behind this constraint also serves the "history of a track in a time range" query.
        uniqueConstraints = @UniqueConstraint(
                name = "uq_track_history_track_id_event_time", columnNames = {"track_id", "event_time"}))
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED) // required by JPA to create objects when fetching from DB
public class TrackHistory {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    @Column(name = "id")
    private Long id;

    @Column(name = "track_id", nullable = false, updatable = false, length = 128)
    private String trackId;

    /** Sensor timestamp of the update. */
    @Column(name = "event_time", nullable = false, updatable = false)
    private Instant eventTime;

    @Column(name = "latitude", nullable = false, updatable = false)
    private double latitude;

    @Column(name = "longitude", nullable = false, updatable = false)
    private double longitude;

    @Column(name = "altitude", updatable = false)
    private Double altitude;

    @Column(name = "heading", updatable = false)
    private Double heading;

    @Enumerated(EnumType.STRING)
    @Column(name = "identity", nullable = false, updatable = false, length = 16)
    private TrackIdentity identity;

    @CreationTimestamp
    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt; // audit only

    public TrackHistory(TrackUpdate update) {
        this.trackId = update.trackId();
        this.eventTime = update.timestamp();
        this.latitude = update.latitude();
        this.longitude = update.longitude();
        this.altitude = update.altitude();
        this.heading = update.heading();
        this.identity = update.identity();
    }

    public TrackUpdate toTrackUpdate() {
        return new TrackUpdate(trackId, eventTime, latitude, longitude, altitude, heading, identity);
    }
}
