package com.example.trackpicture.config;

import jakarta.validation.constraints.NotNull;
import org.hibernate.validator.constraints.time.DurationMin;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;

/**
 * @param maxFutureSkew how far ahead of our clock a timestamp may be before the message is rejected.
 *                      Tolerates small clock differences with the source while keeping far-future
 *                      timestamps out of the Picture, where nothing could ever replace them.
 */
@ConfigurationProperties("tracks.ingest")
@Validated
public record IngestProperties(@NotNull @DurationMin @DefaultValue("1m") Duration maxFutureSkew) {
}
