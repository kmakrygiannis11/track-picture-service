package com.example.trackpicture.picture;

import com.example.trackpicture.config.PictureProperties;
import jakarta.validation.Validation;
import jakarta.validation.ValidatorFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class TrackStatusPolicyTest {

    private static final Instant NOW = Instant.parse("2026-06-01T12:00:00Z");
    private static final Duration STALE_AFTER = Duration.ofSeconds(30);
    private static final Duration DROP_AFTER = Duration.ofMinutes(5);

    private final TrackStatusPolicy policy =
            new TrackStatusPolicy(new PictureProperties(STALE_AFTER, DROP_AFTER, ""));

    @ParameterizedTest(name = "measurement that is {0} old is {1}")
    @CsvSource({
            "PT0S,      ACTIVE",
            "PT29.999S, ACTIVE",
            "PT30S,     STALE",
            "PT4M59S,   STALE",
            "PT5M,      DROPPED",
            "PT1H,      DROPPED"
    })
    void statusFollowsTheAgeOfTheLatestMeasurement(Duration age, TrackStatus expected) {
        assertThat(policy.statusOf(NOW.minus(age), NOW)).isEqualTo(expected);
    }

    @Test
    void measurementSlightlyInTheFutureIsActive() {
        assertThat(policy.statusOf(NOW.plusSeconds(20), NOW)).isEqualTo(TrackStatus.ACTIVE);
    }

    @Test
    void measurementThatArrivesLateIsDroppedRightAway() {
        Instant sensorTime = NOW.minus(Duration.ofHours(2));

        assertThat(policy.statusOf(sensorTime, NOW)).isEqualTo(TrackStatus.DROPPED);
    }

    @Test
    void thresholdsThatDoNotMakeSenseViolateTheConstraintsOfTheProperties() {
        assertThat(violations(new PictureProperties(STALE_AFTER, DROP_AFTER, ""))).isEmpty();

        assertThat(violations(new PictureProperties(Duration.ZERO, DROP_AFTER, "")))
                .containsExactly("staleAfter");
        assertThat(violations(new PictureProperties(Duration.ofMinutes(5), Duration.ofMinutes(5), "")))
                .containsExactly("dropAfterGreaterThanStaleAfter");
    }

    /** The properties that violate a constraint; Spring runs the same validation when the application starts. */
    private static List<String> violations(PictureProperties properties) {
        try (ValidatorFactory factory = Validation.buildDefaultValidatorFactory()) {
            return factory.getValidator().validate(properties).stream()
                    .map(violation -> violation.getPropertyPath().toString())
                    .toList();
        }
    }
}
