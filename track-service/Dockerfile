# syntax=docker/dockerfile:1

# --- Build stage: compiles the application, so only Docker is needed to run the system ---
FROM maven:3.9-eclipse-temurin-25 AS build
WORKDIR /build
COPY pom.xml .
COPY src ./src
RUN --mount=type=cache,target=/root/.m2 mvn -B -q package -DskipTests

# --- Runtime stage ---
FROM eclipse-temurin:25-jre
WORKDIR /app
RUN useradd --system --no-create-home app
USER app
COPY --from=build /build/target/track-service.jar app.jar
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "app.jar"]
