package com.example.trackpicture.picture;

import com.example.trackpicture.config.PictureProperties;
import com.example.trackpicture.domain.TrackIdentity;
import com.example.trackpicture.domain.TrackUpdate;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.data.domain.Sort;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Plain unit test with a mocked repository: checks what the service does with the stored state. */
class PictureServiceTest {

    private static final Instant T1 = Instant.parse("2026-06-01T10:00:00Z");
    private static final Instant T2 = Instant.parse("2026-06-01T10:00:05Z");

    private static final Instant NOW = Instant.parse("2026-06-01T10:10:00Z");

    private final TrackPictureRepository repository = mock(TrackPictureRepository.class);
    private final PictureRebuildRepository rebuilds = mock(PictureRebuildRepository.class);
    private final TrackStatusPolicy statusPolicy = new TrackStatusPolicy(
            new PictureProperties(Duration.ofSeconds(30), Duration.ofMinutes(5), ""));
    private final PictureService service =
            new PictureService(repository, rebuilds, statusPolicy, Clock.fixed(NOW, ZoneOffset.UTC));

    @Test
    void currentPictureReportsEveryTrackWithItsStatusAtThisMoment() {
        when(repository.findAll(Sort.by("trackId"))).thenReturn(List.of(
                entity("TRK-A", NOW.minusSeconds(10)),
                entity("TRK-B", NOW.minusSeconds(60)),
                entity("TRK-C", NOW.minus(Duration.ofMinutes(10)))));

        List<TrackState> picture = service.currentPicture();

        assertThat(picture).extracting(TrackState::trackId).containsExactly("TRK-A", "TRK-B", "TRK-C");
        assertThat(picture).extracting(TrackState::status)
                .containsExactly(TrackStatus.ACTIVE, TrackStatus.STALE, TrackStatus.DROPPED);
    }

    @Test
    void findTrackReturnsTheStoredStateWithItsStatus() {
        when(repository.findByTrackId("TRK-1")).thenReturn(Optional.of(entity("TRK-1", NOW.minusSeconds(60))));

        assertThat(service.findTrack("TRK-1")).contains(new TrackState(
                "TRK-1", NOW.minusSeconds(60), 37.98, 23.72, 10500.0, 270.5, TrackIdentity.FRIEND, TrackStatus.STALE));
    }

    @Test
    void findTrackIsEmptyForATrackThatIsNotInThePicture() {
        when(repository.findByTrackId("NOPE")).thenReturn(Optional.empty());

        assertThat(service.findTrack("NOPE")).isEmpty();
    }

    @Test
    void firstUpdateOfATrackCreatesItsState() {
        when(repository.findByTrackId("TRK-1")).thenReturn(Optional.empty());

        service.apply(update(T1, 37.98, TrackIdentity.UNKNOWN));

        ArgumentCaptor<TrackPicture> saved = ArgumentCaptor.forClass(TrackPicture.class);
        verify(repository).save(saved.capture());
        assertThat(saved.getValue().getTrackId()).isEqualTo("TRK-1");
        assertThat(saved.getValue().getEventTime()).isEqualTo(T1);
        assertThat(saved.getValue().getLatitude()).isEqualTo(37.98);
    }

    @Test
    void newerUpdateReplacesTheWholeState() {
        TrackPicture current = stored(update(T1, 37.98, TrackIdentity.UNKNOWN));

        service.apply(new TrackUpdate("TRK-1", T2, 38.10, 23.90, null, null, TrackIdentity.HOSTILE));

        assertThat(current.getEventTime()).isEqualTo(T2);
        assertThat(current.getLatitude()).isEqualTo(38.10);
        assertThat(current.getIdentity()).isEqualTo(TrackIdentity.HOSTILE);
        assertThat(current.getAltitude()).as("not reported by the newer update").isNull();
    }

    @Test
    void olderUpdateLeavesTheStateUntouched() {
        TrackPicture current = stored(update(T2, 38.10, TrackIdentity.HOSTILE));

        service.apply(update(T1, 37.98, TrackIdentity.UNKNOWN));

        assertThat(current.getEventTime()).isEqualTo(T2);
        assertThat(current.getLatitude()).isEqualTo(38.10);
        assertThat(current.getIdentity()).isEqualTo(TrackIdentity.HOSTILE);
        verify(repository, never()).save(any());
    }

    @Test
    void updateWithTheSameTimestampLeavesTheStateUntouched() {
        TrackPicture current = stored(update(T1, 37.98, TrackIdentity.UNKNOWN));

        service.apply(update(T1, 55.55, TrackIdentity.HOSTILE));

        assertThat(current.getLatitude()).isEqualTo(37.98);
        assertThat(current.getIdentity()).isEqualTo(TrackIdentity.UNKNOWN);
    }

    @Test
    void rebuildThatIsStartedForTheFirstTimeEmptiesThePicture() {
        when(rebuilds.registerIfNew("2026-12-29-a")).thenReturn(1);

        assertThat(service.startRebuild("2026-12-29-a")).isTrue();

        verify(repository).deleteAllInBatch();
    }

    @Test
    void rebuildThatWasAlreadyStartedDoesNotEmptyThePictureAgain() {
        when(rebuilds.registerIfNew("2026-12-29-a")).thenReturn(0);

        assertThat(service.startRebuild("2026-12-29-a")).isFalse();

        verify(repository, never()).deleteAllInBatch();
    }

    private TrackPicture stored(TrackUpdate update) {
        TrackPicture entity = new TrackPicture();
        entity.apply(update);
        when(repository.findByTrackId(update.trackId())).thenReturn(Optional.of(entity));
        return entity;
    }

    private static TrackPicture entity(String trackId, Instant timestamp) {
        TrackPicture entity = new TrackPicture();
        entity.apply(new TrackUpdate(trackId, timestamp, 37.98, 23.72, 10500.0, 270.5, TrackIdentity.FRIEND));
        return entity;
    }

    private static TrackUpdate update(Instant timestamp, double latitude, TrackIdentity identity) {
        return new TrackUpdate("TRK-1", timestamp, latitude, 23.72, 10500.0, 270.5, identity);
    }
}
