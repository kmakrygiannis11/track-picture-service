package com.example.trackpicture.ingest;

import com.example.trackpicture.config.IngestProperties;
import com.example.trackpicture.domain.TrackUpdate;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validator;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.MapperFeature;
import tools.jackson.databind.cfg.CoercionAction;
import tools.jackson.databind.cfg.CoercionInputShape;
import tools.jackson.databind.cfg.EnumFeature;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.type.LogicalType;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Validates the raw payload of an inbound message in three steps:
 * parse it into a {@link TrackUpdate}, check the constraints declared on that record,
 * and check the two rules the annotations do not cover (timestamp not in the future, altitude finite).
 *
 * <p>The payload arrives as plain text rather than through a Kafka JSON deserializer, so a message
 * that is not even valid JSON is rejected like any other invalid message instead of failing the consumer.
 */
@Component
@RequiredArgsConstructor
public class TrackUpdateValidator {

    // Own parser, so that what counts as a valid message does not change with the application's JSON settings.
    // It is strict about types: a value of the wrong type is rejected, not converted.
    private static final JsonMapper JSON = JsonMapper.builder()
            // The string "12.5" is not a number.
            .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
            // 1 is not an identity: an enum value is given by its name, not by its position.
            .enable(EnumFeature.FAIL_ON_NUMBERS_FOR_ENUMS)
            // 123, 12.5 and true are not a trackId: a trackId is a string.
            .withCoercionConfig(LogicalType.Textual, c -> c
                    .setCoercion(CoercionInputShape.Integer, CoercionAction.Fail)
                    .setCoercion(CoercionInputShape.Float, CoercionAction.Fail)
                    .setCoercion(CoercionInputShape.Boolean, CoercionAction.Fail))
            .build();

    private final Validator validator;
    private final Clock clock;
    private final IngestProperties properties;

    public ValidationResult validate(String payload) {
        if (!StringUtils.hasText(payload)) {
            return ValidationResult.invalid(List.of("payload: is empty"));
        }

        TrackUpdate update;
        try {
            update = JSON.readValue(payload, TrackUpdate.class);
        } catch (JacksonException e) {
            // Malformed JSON, or a field of the wrong type (including an unknown identity or a bad timestamp).
            return ValidationResult.invalid(List.of(fieldOf(e) + ": " + e.getOriginalMessage()));
        }
        if (update == null) {
            return ValidationResult.invalid(List.of("payload: is null"));
        }

        List<String> errors = new ArrayList<>();
        for (ConstraintViolation<TrackUpdate> violation : validator.validate(update)) {
            errors.add(violation.getPropertyPath() + ": " + violation.getMessage());
        }
        if (update.timestamp() != null && update.timestamp().isAfter(latestAcceptedTimestamp())) {
            errors.add("timestamp: is in the future beyond the allowed tolerance of " + properties.maxFutureSkew());
        }
        // Altitude is the only number without an upper bound, so infinity (the text "Infinity", or a number
        // too large to represent such as 1e999) would otherwise pass "altitude >= 0".
        if (update.altitude() != null && update.altitude().isInfinite()) {
            errors.add("altitude: must be a finite number");
        }

        return errors.isEmpty()
                ? ValidationResult.valid(update)
                : ValidationResult.invalid(errors);
    }

    /** The field a parsing error refers to, or "payload" when the message as a whole is unreadable. */
    private static String fieldOf(JacksonException e) {
        String field = e.getPath().isEmpty() ? null : e.getPath().getLast().getPropertyName();
        return field != null ? field : "payload";
    }

    private Instant latestAcceptedTimestamp() {
        return clock.instant().plus(properties.maxFutureSkew());
    }
}
