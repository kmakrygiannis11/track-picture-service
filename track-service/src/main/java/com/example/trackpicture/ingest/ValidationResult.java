package com.example.trackpicture.ingest;

import com.example.trackpicture.domain.TrackUpdate;

import java.util.List;

/**
 * Outcome of validating one raw message.
 *
 * @param update the usable update, or {@code null} if the message was rejected
 * @param errors why the message was rejected; empty if it is valid
 */
public record ValidationResult(TrackUpdate update, List<String> errors) {

    public static ValidationResult valid(TrackUpdate update) {
        return new ValidationResult(update, List.of());
    }

    public static ValidationResult invalid(List<String> errors) {
        return new ValidationResult(null, List.copyOf(errors));
    }

    public boolean isValid() {
        return errors.isEmpty();
    }

    /** All errors in one line, for the log entry and for the dead-letter message. */
    public String reason() {
        return String.join("; ", errors);
    }
}
