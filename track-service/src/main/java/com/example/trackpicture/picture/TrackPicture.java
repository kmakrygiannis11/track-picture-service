package com.example.trackpicture.picture;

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
import jakarta.persistence.Version;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;
import org.hibernate.annotations.CreationTimestamp;
import org.hibernate.annotations.UpdateTimestamp;

import java.time.Instant;

/**
 * The latest known state of one track. One row per track.
 *
 * <p>The table is created by Flyway (V1__create_track_picture.sql). The column and constraint
 * details below describe that table so the model can be read on its own; they must be kept in sync with it.
 */
@Entity
@Table(
        name = "track_picture",
        // One row per track: a second insert for the same track fails here.
        uniqueConstraints = @UniqueConstraint(name = "uq_track_picture_track_id", columnNames = "track_id"))
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED) // required by JPA
public class TrackPicture {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    @Column(name = "id")
    private Long id;

    @Column(name = "track_id", nullable = false, length = 128)
    private String trackId;

    /** Sensor timestamp of the state currently held. */
    @Column(name = "event_time", nullable = false)
    private Instant eventTime;

    @Column(name = "latitude", nullable = false)
    private double latitude;

    @Column(name = "longitude", nullable = false)
    private double longitude;

    @Column(name = "altitude")
    private Double altitude;

    @Column(name = "heading")
    private Double heading;

    @Enumerated(EnumType.STRING)
    @Column(name = "identity", nullable = false, length = 16)
    private TrackIdentity identity;

    /**
     * Optimistic lock. If two consumers ever update the same track at the same time, the second write
     * fails instead of silently overwriting the first; the message is then retried and sees the new state.
     */
    @Version
    @Column(name = "version", nullable = false)
    private Long version;

    @CreationTimestamp
    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt; // audit only

    @UpdateTimestamp
    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt; // audit only

    /**
     * Replaces the whole state with the given update; fields the update does not report become null.
     */
    public void apply(TrackUpdate update) {
        this.trackId = update.trackId();
        this.eventTime = update.timestamp();
        this.latitude = update.latitude();
        this.longitude = update.longitude();
        this.altitude = update.altitude();
        this.heading = update.heading();
        this.identity = update.identity();
    }
}
