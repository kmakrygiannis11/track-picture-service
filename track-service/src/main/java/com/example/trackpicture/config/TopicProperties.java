package com.example.trackpicture.config;

import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Names of the Kafka topics. They have no default here: application.yml is the single place that defines
 * them, and the application refuses to start if one is missing.
 *
 * @param inbound    raw messages of the external system; the application reads it but does not create it
 * @param validated  valid updates only, keyed by trackId; Picture and History read from here
 * @param deadLetter rejected messages, unchanged, with the rejection reason in a header
 */
@ConfigurationProperties("tracks.topics")
@Validated
public record TopicProperties(
        @NotBlank String inbound,
        @NotBlank String validated,
        @NotBlank String deadLetter) {
}
