package com.example.trackpicture.api;

import com.example.trackpicture.domain.TrackUpdate;
import com.example.trackpicture.history.HistoryService;
import com.example.trackpicture.picture.PictureService;
import com.example.trackpicture.picture.TrackState;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.time.Instant;
import java.util.List;

/**
 * Read-only API over the two views. Errors are returned as RFC 9457 problem details
 * (see spring.mvc.problemdetails.enabled).
 */
@RestController
@RequiredArgsConstructor
@Tag(name = "Tracks", description = "Read-only views of the tracks: the Picture and the History")
public class TrackController {

    private final PictureService pictureService;
    private final HistoryService historyService;

    @Operation(
            summary = "The Picture: latest known state of every track",
            description = "Returns all tracks, including STALE and DROPPED ones; the status field tells them apart.")
    @GetMapping("/picture")
    public List<TrackState> picture() {
        return pictureService.currentPicture();
    }

    @Operation(summary = "Latest known state of one track")
    @ApiResponse(responseCode = "200", description = "The track is in the Picture")
    @ApiResponse(responseCode = "404", description = "The track is not in the Picture",
            content = @Content(schema = @Schema(implementation = ProblemDetail.class)))
    @GetMapping("/tracks/{trackId}")
    public TrackState track(@PathVariable String trackId) {
        return pictureService.findTrack(trackId)
                .orElseThrow(() -> new ResponseStatusException(
                        HttpStatus.NOT_FOUND, "Track '%s' is not in the Picture".formatted(trackId)));
    }

    @Operation(
            summary = "History of one track",
            description = "All unique valid updates of the track in chronological order, optionally limited to a time range.")
    @ApiResponse(responseCode = "200", description = "The updates in the range; an empty list if there are none")
    @ApiResponse(responseCode = "400", description = "from or to is not an ISO-8601 instant, or from is after to",
            content = @Content(schema = @Schema(implementation = ProblemDetail.class)))
    @ApiResponse(responseCode = "404", description = "No update of the track has ever been stored",
            content = @Content(schema = @Schema(implementation = ProblemDetail.class)))
    @GetMapping("/tracks/{trackId}/history")
    public List<TrackUpdate> history(
            @PathVariable String trackId,
            @Parameter(description = "Inclusive lower bound of the sensor timestamp", example = "2026-06-01T10:00:00Z")
            @RequestParam(required = false) Instant from,
            @Parameter(description = "Exclusive upper bound of the sensor timestamp", example = "2026-06-01T11:00:00Z")
            @RequestParam(required = false) Instant to) {

        if (from != null && to != null && from.isAfter(to)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "'from' must not be after 'to'");
        }
        if (!historyService.hasHistory(trackId)) {
            throw new ResponseStatusException(
                    HttpStatus.NOT_FOUND, "No history for track '%s'".formatted(trackId));
        }
        return historyService.findHistory(trackId, from, to);
    }
}
