package com.example.trackpicture.picture;

import com.example.trackpicture.domain.TrackUpdate;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

@Slf4j
@Service
@RequiredArgsConstructor
public class PictureService {

    private final TrackPictureRepository repository;
    private final PictureRebuildRepository rebuilds;
    private final TrackStatusPolicy statusPolicy;
    private final Clock clock;

    /** All tracks of the Picture, DROPPED ones included, each with its status at this moment. */
    @Transactional(readOnly = true)
    public List<TrackState> currentPicture() {
        Instant now = clock.instant(); // one moment for the whole answer
        return repository.findAll(Sort.by("trackId")).stream()
                .map(picture -> toState(picture, now))
                .toList();
    }

    @Transactional(readOnly = true)
    public Optional<TrackState> findTrack(String trackId) {
        return repository.findByTrackId(trackId).map(picture -> toState(picture, clock.instant()));
    }

    private TrackState toState(TrackPicture picture, Instant now) {
        return TrackState.of(picture, statusPolicy.statusOf(picture.getEventTime(), now));
    }

    /**
     * Applies an update to the Picture: read the current state, decide, write.
     *
     * <p>Kafka delivers the updates of one track one at a time, so two updates of the same track are not
     * applied concurrently. In the rare case that they are (two consumers briefly owning the same partition
     * during a rebalance), the unique constraint on track_id or the version check makes one of the two
     * writes fail; that message is retried and then sees the state written by the other.
     */
    @Transactional
    public void apply(TrackUpdate update) {
        // A track seen for the first time starts as an empty state, which any update replaces.
        TrackPicture picture = repository.findByTrackId(update.trackId()).orElseGet(TrackPicture::new);

        if (PictureOrderingRule.shouldReplace(picture.getEventTime(), update.timestamp())) {
            picture.apply(update);
            repository.save(picture);
        } else {
            log.debug("Picture ignored update of track {} at {}: not newer than the current state at {}",
                    update.trackId(), update.timestamp(), picture.getEventTime());
        }
    }

    /**
     * Starts the rebuild with this id: empties the Picture, unless the same rebuild has already been started
     * by an earlier run or by another instance of the application.
     *
     * <p>Recording the id and emptying the table are one transaction. An instance that starts at the same
     * moment waits for it to commit, so the table is emptied exactly once and before anyone starts reading
     * the topic again.
     *
     * @return true if this call emptied the Picture
     */
    @Transactional
    public boolean startRebuild(String rebuildId) {
        boolean firstToStart = rebuilds.registerIfNew(rebuildId) == 1;
        if (firstToStart) {
            repository.deleteAllInBatch();
        }
        return firstToStart;
    }
}
