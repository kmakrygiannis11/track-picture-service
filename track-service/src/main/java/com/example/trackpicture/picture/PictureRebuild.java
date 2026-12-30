package com.example.trackpicture.picture;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * A rebuild of the Picture that has been started. The row is the shared note, visible to every instance of
 * the application, that the Picture has already been emptied for this rebuild id.
 *
 * <p>The table is created by Flyway (V3__create_picture_rebuild.sql). Rows are written only by
 * {@link PictureRebuildRepository#registerIfNew(String)}.
 */
@Entity
@Table(name = "picture_rebuild")
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED) // required by JPA to create objects when fetching from DB
public class PictureRebuild {

    @Id
    @Column(name = "rebuild_id", length = 100)
    private String rebuildId;

    @Column(name = "started_at", nullable = false, updatable = false)
    private Instant startedAt;
}
