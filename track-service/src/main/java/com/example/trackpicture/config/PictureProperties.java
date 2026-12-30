package com.example.trackpicture.config;

import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import org.hibernate.validator.constraints.time.DurationMin;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.util.StringUtils;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;

/**
 * The application refuses to start if a value does not satisfy the constraints below.
 *
 * @param staleAfter age of the latest measurement after which a track is reported as STALE
 * @param dropAfter  age of the latest measurement after which a track is reported as DROPPED;
 *                   must be greater than staleAfter
 * @param rebuildId  name of a rebuild of the Picture, for example "2026-12-29-a"; empty means no rebuild.
 *                   The Picture is emptied once per id and rebuilt by reading the validated topic from
 *                   the beginning
 */
@ConfigurationProperties("tracks.picture")
@Validated
public record PictureProperties(
        @NotNull @DurationMin(inclusive = false) @DefaultValue("30s") Duration staleAfter,
        @NotNull @DefaultValue("5m") Duration dropAfter,
        @NotNull @Size(max = 100) @DefaultValue("") String rebuildId) { // 100 = length of the rebuild_id column

    @AssertTrue(message = "drop-after must be greater than stale-after")
    public boolean isDropAfterGreaterThanStaleAfter() {
        return dropAfter == null || staleAfter == null || dropAfter.compareTo(staleAfter) > 0;
    }

    public boolean rebuildRequested() {
        return StringUtils.hasText(rebuildId);
    }
}
