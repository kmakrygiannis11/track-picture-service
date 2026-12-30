package com.example.trackpicture.api;

import com.example.trackpicture.domain.TrackIdentity;
import com.example.trackpicture.domain.TrackUpdate;
import com.example.trackpicture.history.HistoryService;
import com.example.trackpicture.picture.PictureService;
import com.example.trackpicture.picture.TrackState;
import com.example.trackpicture.picture.TrackStatus;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Tests the web layer only (URLs, parameters, JSON, error responses) with the services mocked.
 * Spring starts just the controller and the MVC infrastructure; no Kafka and no database are needed.
 */
@WebMvcTest(TrackController.class)
class TrackControllerTest {

    private static final Instant T1 = Instant.parse("2026-06-01T10:00:00Z");
    private static final Instant T2 = Instant.parse("2026-06-01T10:00:05Z");

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private PictureService pictureService;

    @MockitoBean
    private HistoryService historyService;

    @Test
    void pictureReturnsEveryTrackWithItsStatus() throws Exception {
        when(pictureService.currentPicture()).thenReturn(List.of(
                new TrackState("TRK-1", T2, 37.98, 23.72, 10500.0, 270.5, TrackIdentity.FRIEND, TrackStatus.ACTIVE),
                new TrackState("TRK-2", T1, 40.10, 22.90, null, null, TrackIdentity.UNKNOWN, TrackStatus.DROPPED)));

        mockMvc.perform(get("/picture"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(2)))
                .andExpect(jsonPath("$[0].trackId").value("TRK-1"))
                .andExpect(jsonPath("$[0].timestamp").value("2026-06-01T10:00:05Z"))
                .andExpect(jsonPath("$[0].latitude").value(37.98))
                .andExpect(jsonPath("$[0].longitude").value(23.72))
                .andExpect(jsonPath("$[0].altitude").value(10500.0))
                .andExpect(jsonPath("$[0].heading").value(270.5))
                .andExpect(jsonPath("$[0].identity").value("FRIEND"))
                .andExpect(jsonPath("$[0].status").value("ACTIVE"))
                .andExpect(jsonPath("$[1].trackId").value("TRK-2"))
                .andExpect(jsonPath("$[1].altitude").value(nullValue()))
                .andExpect(jsonPath("$[1].status").value("DROPPED"));
    }

    @Test
    void emptyPictureIsAnEmptyList() throws Exception {
        when(pictureService.currentPicture()).thenReturn(List.of());

        mockMvc.perform(get("/picture"))
                .andExpect(status().isOk())
                .andExpect(content().json("[]"));
    }

    @Test
    void trackReturnsItsLatestState() throws Exception {
        when(pictureService.findTrack("TRK-1")).thenReturn(Optional.of(
                new TrackState("TRK-1", T2, 37.98, 23.72, 10500.0, 270.5, TrackIdentity.HOSTILE, TrackStatus.STALE)));

        mockMvc.perform(get("/tracks/TRK-1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.trackId").value("TRK-1"))
                .andExpect(jsonPath("$.timestamp").value("2026-06-01T10:00:05Z"))
                .andExpect(jsonPath("$.identity").value("HOSTILE"))
                .andExpect(jsonPath("$.status").value("STALE"));
    }

    @Test
    void unknownTrackIsNotFound() throws Exception {
        when(pictureService.findTrack("NOPE")).thenReturn(Optional.empty());

        mockMvc.perform(get("/tracks/NOPE"))
                .andExpect(status().isNotFound())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.status").value(404))
                .andExpect(jsonPath("$.detail").value("Track 'NOPE' is not in the Picture"));
    }

    @Test
    void historyWithoutBoundsReturnsAllUpdates() throws Exception {
        when(historyService.hasHistory("TRK-1")).thenReturn(true);
        when(historyService.findHistory("TRK-1", null, null)).thenReturn(List.of(
                new TrackUpdate("TRK-1", T1, 37.98, 23.72, 10500.0, 270.5, TrackIdentity.UNKNOWN),
                new TrackUpdate("TRK-1", T2, 38.10, 23.90, null, null, TrackIdentity.FRIEND)));

        mockMvc.perform(get("/tracks/TRK-1/history"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(2)))
                .andExpect(jsonPath("$[0].timestamp").value("2026-06-01T10:00:00Z"))
                .andExpect(jsonPath("$[0].identity").value("UNKNOWN"))
                .andExpect(jsonPath("$[1].timestamp").value("2026-06-01T10:00:05Z"))
                .andExpect(jsonPath("$[1].latitude").value(38.10))
                .andExpect(jsonPath("$[1].status").doesNotExist());
    }

    @Test
    void historyPassesTheTimeRangeToTheService() throws Exception {
        when(historyService.hasHistory("TRK-1")).thenReturn(true);
        when(historyService.findHistory("TRK-1", T1, T2)).thenReturn(List.of(
                new TrackUpdate("TRK-1", T1, 37.98, 23.72, 10500.0, 270.5, TrackIdentity.UNKNOWN)));

        mockMvc.perform(get("/tracks/TRK-1/history")
                        .param("from", "2026-06-01T10:00:00Z")
                        .param("to", "2026-06-01T10:00:05Z"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(1)));

        verify(historyService).findHistory("TRK-1", T1, T2);
    }

    @Test
    void historyOfAKnownTrackWithNothingInTheRangeIsAnEmptyList() throws Exception {
        when(historyService.hasHistory("TRK-1")).thenReturn(true);
        when(historyService.findHistory("TRK-1", T2, null)).thenReturn(List.of());

        mockMvc.perform(get("/tracks/TRK-1/history").param("from", "2026-06-01T10:00:05Z"))
                .andExpect(status().isOk())
                .andExpect(content().json("[]"));
    }

    @Test
    void historyOfAnUnknownTrackIsNotFound() throws Exception {
        when(historyService.hasHistory("NOPE")).thenReturn(false);

        mockMvc.perform(get("/tracks/NOPE/history"))
                .andExpect(status().isNotFound())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.detail").value("No history for track 'NOPE'"));
    }

    @Test
    void historyRejectsABoundThatIsNotATimestamp() throws Exception {
        mockMvc.perform(get("/tracks/TRK-1/history").param("from", "yesterday"))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.status").value(400));

        verify(historyService, never()).findHistory(any(), any(), any());
    }

    @Test
    void historyRejectsARangeThatEndsBeforeItStarts() throws Exception {
        mockMvc.perform(get("/tracks/TRK-1/history")
                        .param("from", "2026-06-01T10:00:05Z")
                        .param("to", "2026-06-01T10:00:00Z"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.detail").value("'from' must not be after 'to'"));

        verify(historyService, never()).findHistory(any(), any(), any());
    }
}
