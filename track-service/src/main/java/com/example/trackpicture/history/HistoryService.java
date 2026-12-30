package com.example.trackpicture.history;

import com.example.trackpicture.domain.TrackUpdate;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;

@Slf4j
@Service
@RequiredArgsConstructor
public class HistoryService {

    private final TrackHistoryRepository repository;

    /** Whether at least one update of the track has ever been stored. */
    @Transactional(readOnly = true)
    public boolean hasHistory(String trackId) {
        return repository.existsByTrackId(trackId);
    }

    /**
     * The updates of a track in chronological order, optionally limited to a time range.
     *
     * @param from inclusive lower bound, or {@code null} for no lower bound
     * @param to   exclusive upper bound, or {@code null} for no upper bound
     */
    @Transactional(readOnly = true)
    public List<TrackUpdate> findHistory(String trackId, Instant from, Instant to) {
        return repository.findByTrackIdInRange(trackId, from, to)
                .stream()
                .map(TrackHistory::toTrackUpdate)
                .toList();
    }

    /**
     * Stores an update unless an update with the same identity (trackId, timestamp) is already stored.
     *
     * <p>As in the Picture, updates of one track arrive one at a time. If two consumers ever insert the
     * same update concurrently, the unique constraint on (track_id, event_time) rejects the second insert;
     * that message is retried and is then recognized as a duplicate.
     */
    @Transactional
    public void recordHistory(TrackUpdate update) {
        TrackHistory stored = repository.findByTrackIdAndEventTime(update.trackId(), update.timestamp())
                .orElse(null);

        switch (HistoryIdempotencyRule.decide(stored == null ? null : stored.toTrackUpdate(), update)) {
            case INSERT -> repository.save(new TrackHistory(update));
            case DUPLICATE -> log.debug("History ignored duplicate update of track {} at {}",
                    update.trackId(), update.timestamp());
            // Same track and timestamp, different content: the stored update is kept and the incoming one is
            // only logged. A conflict means the source contradicts itself, so in production this is the place
            // to count it in a metric and raise an alert.
            case CONFLICT -> log.warn("Conflicting update for track {} at {}: kept {}, dropped {}",
                    update.trackId(), update.timestamp(), stored.toTrackUpdate(), update);
        }
    }
}
