package com.example.trackpicture.history;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

public interface TrackHistoryRepository extends JpaRepository<TrackHistory, Long> {

    Optional<TrackHistory> findByTrackIdAndEventTime(String trackId, Instant eventTime);

    boolean existsByTrackId(String trackId);

    /**
     * The updates of a track in chronological order. Both bounds are optional ({@code null} = no bound);
     * {@code from} is inclusive and {@code to} is exclusive.
     *
     * <p>The casts are needed by PostgreSQL: in "? is null" it cannot tell the type of a null parameter
     * and rejects the query, so the type is stated explicitly.
     */
    @Query("""
            select h from TrackHistory h
            where h.trackId = :trackId
              and (cast(:from as Instant) is null or h.eventTime >= :from)
              and (cast(:to as Instant) is null or h.eventTime < :to)
            order by h.eventTime
            """)
    List<TrackHistory> findByTrackIdInRange(String trackId, Instant from, Instant to);
}
