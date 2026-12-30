package com.example.trackpicture.history;

import com.example.trackpicture.domain.TrackIdentity;
import com.example.trackpicture.domain.TrackUpdate;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.time.Instant;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Plain unit test with a mocked repository: checks what the service does with the stored update. */
class HistoryServiceTest {

    private static final Instant TIMESTAMP = Instant.parse("2026-06-01T10:00:00Z");
    private final TrackHistoryRepository repository = mock(TrackHistoryRepository.class);
    private final HistoryService service = new HistoryService(repository);

    @Test
    void updateSeenForTheFirstTimeIsStored() {
        when(repository.findByTrackIdAndEventTime("TRK-1", TIMESTAMP)).thenReturn(Optional.empty());

        service.recordHistory(update(37.98));

        ArgumentCaptor<TrackHistory> saved = ArgumentCaptor.forClass(TrackHistory.class);
        verify(repository).save(saved.capture());
        assertThat(saved.getValue().getTrackId()).isEqualTo("TRK-1");
        assertThat(saved.getValue().getEventTime()).isEqualTo(TIMESTAMP);
        assertThat(saved.getValue().toTrackUpdate()).isEqualTo(update(37.98));
    }

    @Test
    void duplicateIsNotStoredAgain() {
        when(repository.findByTrackIdAndEventTime("TRK-1", TIMESTAMP))
                .thenReturn(Optional.of(new TrackHistory(update(37.98))));

        service.recordHistory(update(37.98));

        verify(repository, never()).save(any());
    }

    @Test
    void conflictKeepsTheStoredUpdate() {
        when(repository.findByTrackIdAndEventTime("TRK-1", TIMESTAMP))
                .thenReturn(Optional.of(new TrackHistory(update(37.98))));

        service.recordHistory(update(55.55));

        verify(repository, never()).save(any());
    }

    private static TrackUpdate update(double latitude) {
        return new TrackUpdate("TRK-1", TIMESTAMP, latitude, 23.72, 10500.0, 270.5, TrackIdentity.FRIEND);
    }
}
