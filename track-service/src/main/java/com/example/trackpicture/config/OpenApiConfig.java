package com.example.trackpicture.config;

import io.swagger.v3.oas.annotations.OpenAPIDefinition;
import io.swagger.v3.oas.annotations.info.Info;
import org.springframework.context.annotation.Configuration;

/** Title and description of the generated OpenAPI document (Swagger UI at /swagger-ui.html). */
@Configuration
@OpenAPIDefinition(info = @Info(
        title = "Track Picture Service API",
        version = "v1",
        description = "Latest state (Picture) and full history (History) of air tracks, built from the track-updates topic."))
public class OpenApiConfig {
}
