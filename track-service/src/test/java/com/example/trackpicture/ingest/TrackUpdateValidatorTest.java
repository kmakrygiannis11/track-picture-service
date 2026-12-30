package com.example.trackpicture.ingest;

import com.example.trackpicture.config.IngestProperties;
import com.example.trackpicture.domain.TrackIdentity;
import com.example.trackpicture.domain.TrackUpdate;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;

/** Plain unit test: the validator is built by hand, no Spring context is started. */
class TrackUpdateValidatorTest {

    private static final Instant NOW = Instant.parse("2026-06-01T12:00:00Z");
    private static final Validator BEAN_VALIDATOR = Validation.buildDefaultValidatorFactory().getValidator();
    private static final JsonMapper JSON = JsonMapper.builder().build();

    private final TrackUpdateValidator validator = new TrackUpdateValidator(
            BEAN_VALIDATOR, Clock.fixed(NOW, ZoneOffset.UTC), new IngestProperties(Duration.ofMinutes(1)));

    // ---------- valid messages ----------

    @Test
    void acceptsCompleteMessage() {
        TrackUpdate update = assertValid(message(m -> { }));

        assertThat(update).isEqualTo(new TrackUpdate(
                "TRK-1", Instant.parse("2026-06-01T11:59:00Z"), 37.98, 23.72, 10500.0, 270.5, TrackIdentity.FRIEND));
    }

    @Test
    void acceptsMessageWithoutOptionalFields() {
        TrackUpdate update = assertValid(message(m -> {
            m.remove("altitude");
            m.remove("heading");
        }));

        assertThat(update.altitude()).isNull();
        assertThat(update.heading()).isNull();
    }

    @Test
    void treatsNullOptionalFieldsAsNotReported() {
        TrackUpdate update = assertValid(message(m -> {
            m.put("altitude", null);
            m.put("heading", null);
        }));

        assertThat(update.altitude()).isNull();
        assertThat(update.heading()).isNull();
    }

    @ParameterizedTest(name = "{0} = {1}")
    @MethodSource("boundaryValues")
    void acceptsValuesOnTheBoundaries(String field, Object value) {
        assertValid(message(m -> m.put(field, value)));
    }

    static Stream<Arguments> boundaryValues() {
        return Stream.of(
                arguments("latitude", -90),
                arguments("latitude", 90),
                arguments("longitude", -180),
                arguments("longitude", 180),
                arguments("altitude", 0),
                arguments("heading", 0),
                arguments("heading", 359.999),
                arguments("trackId", "x".repeat(128)));
    }

    @Test
    void ignoresFieldsThatAreNotPartOfTheModel() {
        assertValid(message(m -> m.put("callsign", "AEE123")));
    }

    @Test
    void convertsTimestampWithOffsetToUtc() {
        TrackUpdate update = assertValid(message(m -> m.put("timestamp", "2026-06-01T13:30:00+02:00")));

        assertThat(update.timestamp()).isEqualTo(Instant.parse("2026-06-01T11:30:00Z"));
    }

    @Test
    void truncatesTimestampToMicroseconds() {
        TrackUpdate update = assertValid(message(m -> m.put("timestamp", "2026-06-01T11:00:00.123456789Z")));

        assertThat(update.timestamp()).isEqualTo(Instant.parse("2026-06-01T11:00:00.123456Z"));
    }

    @Test
    void acceptsTimestampSlightlyInTheFuture() {
        assertValid(message(m -> m.put("timestamp", NOW.plusSeconds(30).toString())));
    }

    // ---------- invalid messages ----------

    @ParameterizedTest(name = "{0}")
    @MethodSource("unreadablePayloads")
    void rejectsPayloadThatCannotBeReadAsATrackUpdate(String description, String payload) {
        ValidationResult result = validator.validate(payload);

        assertThat(result.isValid()).isFalse();
        assertThat(result.update()).isNull();
        assertThat(result.errors()).singleElement().asString().startsWith("payload:");
    }

    static Stream<Arguments> unreadablePayloads() {
        return Stream.of(
                arguments("null payload", null),
                arguments("empty payload", ""),
                arguments("blank payload", "   "),
                arguments("plain text", "not-json"),
                arguments("truncated JSON", "{\"trackId\":"),
                arguments("JSON null", "null"),
                arguments("JSON array", "[]"),
                arguments("JSON string", "\"TRK-1\""),
                arguments("trailing content after the object", message(m -> { }) + " extra"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("invalidFields")
    void rejectsMessageWithAnInvalidField(String description, String field, Consumer<Map<String, Object>> change) {
        ValidationResult result = validator.validate(message(change));

        assertThat(result.isValid()).isFalse();
        assertThat(result.update()).isNull();
        assertThat(result.errors()).singleElement().asString().startsWith(field + ":");
    }

    static Stream<Arguments> invalidFields() {
        return Stream.of(
                invalid("trackId missing", "trackId", m -> m.remove("trackId")),
                invalid("trackId null", "trackId", m -> m.put("trackId", null)),
                invalid("trackId blank", "trackId", m -> m.put("trackId", "   ")),
                invalid("trackId too long", "trackId", m -> m.put("trackId", "x".repeat(129))),
                invalid("trackId as number", "trackId", m -> m.put("trackId", 123)),
                invalid("trackId as decimal number", "trackId", m -> m.put("trackId", 12.5)),
                invalid("trackId as boolean", "trackId", m -> m.put("trackId", true)),

                invalid("timestamp missing", "timestamp", m -> m.remove("timestamp")),
                invalid("timestamp without zone", "timestamp", m -> m.put("timestamp", "2026-06-01T11:00:00")),
                invalid("timestamp not a date", "timestamp", m -> m.put("timestamp", "yesterday")),
                invalid("timestamp beyond the future tolerance", "timestamp",
                        m -> m.put("timestamp", NOW.plusSeconds(61).toString())),

                invalid("latitude missing", "latitude", m -> m.remove("latitude")),
                invalid("latitude above range", "latitude", m -> m.put("latitude", 90.0001)),
                invalid("latitude below range", "latitude", m -> m.put("latitude", -90.0001)),
                invalid("latitude as string", "latitude", m -> m.put("latitude", "37.98")),
                invalid("latitude as boolean", "latitude", m -> m.put("latitude", true)),

                invalid("longitude missing", "longitude", m -> m.remove("longitude")),
                invalid("longitude above range", "longitude", m -> m.put("longitude", 180.0001)),
                invalid("longitude below range", "longitude", m -> m.put("longitude", -180.0001)),

                invalid("altitude negative", "altitude", m -> m.put("altitude", -1)),
                invalid("altitude as string", "altitude", m -> m.put("altitude", "high")),
                invalid("altitude as the text Infinity", "altitude", m -> m.put("altitude", "Infinity")),
                invalid("altitude too large to be a number", "altitude", m -> m.put("altitude", new BigDecimal("1e999"))),

                invalid("heading equal to 360", "heading", m -> m.put("heading", 360)),
                invalid("heading negative", "heading", m -> m.put("heading", -0.1)),

                invalid("identity missing", "identity", m -> m.remove("identity")),
                invalid("identity unknown value", "identity", m -> m.put("identity", "ENEMY")),
                invalid("identity in lower case", "identity", m -> m.put("identity", "hostile")),
                invalid("identity as number", "identity", m -> m.put("identity", 1)));
    }

    @Test
    void reportsEveryBrokenConstraintOfAMessageAtOnce() {
        ValidationResult result = validator.validate(message(m -> {
            m.remove("trackId");
            m.put("latitude", 123);
            m.put("heading", 400);
        }));

        assertThat(result.errors()).hasSize(3);
        assertThat(result.reason()).contains("trackId:", "latitude:", "heading:");
    }

    // ---------- helpers ----------

    /** A valid message as JSON, after applying the given change to its fields. */
    private static String message(Consumer<Map<String, Object>> change) {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("trackId", "TRK-1");
        fields.put("timestamp", "2026-06-01T11:59:00Z");
        fields.put("latitude", 37.98);
        fields.put("longitude", 23.72);
        fields.put("altitude", 10500.0);
        fields.put("heading", 270.5);
        fields.put("identity", "FRIEND");
        change.accept(fields);
        return JSON.writeValueAsString(fields);
    }

    private static Arguments invalid(String description, String field, Consumer<Map<String, Object>> change) {
        return arguments(description, field, change);
    }

    private TrackUpdate assertValid(String payload) {
        ValidationResult result = validator.validate(payload);
        assertThat(result.errors()).isEmpty();
        assertThat(result.isValid()).isTrue();
        return result.update();
    }
}
