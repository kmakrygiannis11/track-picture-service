package com.example.trackpicture.ingest;

import com.example.trackpicture.config.IngestProperties;
import com.example.trackpicture.config.TopicProperties;
import com.example.trackpicture.domain.TrackIdentity;
import com.example.trackpicture.domain.TrackUpdate;
import jakarta.validation.Validation;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Plain unit test: the real validator, and a mocked KafkaTemplate to observe what is published. */
class TrackUpdateIngestListenerTest {

    private static final Instant NOW = Instant.parse("2026-06-01T12:00:00Z");
    private static final TopicProperties TOPICS =
            new TopicProperties("track-updates", "track-updates.validated", "track-updates.dlt");
    private static final String VALID_PAYLOAD = """
            {"trackId":"TRK-1","timestamp":"2026-06-01T11:59:00Z","latitude":37.98,"longitude":23.72,
             "altitude":10500.0,"heading":270.5,"identity":"FRIEND"}""";

    private final JsonMapper jsonMapper = JsonMapper.builder().build();
    @SuppressWarnings("unchecked")
    private final KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);

    private final TrackUpdateIngestListener listener = new TrackUpdateIngestListener(
            new TrackUpdateValidator(
                    Validation.buildDefaultValidatorFactory().getValidator(),
                    Clock.fixed(NOW, ZoneOffset.UTC),
                    new IngestProperties(Duration.ofMinutes(1))),
            kafkaTemplate,
            jsonMapper,
            TOPICS);

    @BeforeEach
    void brokerAcknowledgesEveryWrite() {
        when(kafkaTemplate.send(anyRecord())).thenReturn(CompletableFuture.completedFuture(null));
    }

    @Test
    void validMessageIsPublishedToTheValidatedTopicKeyedByTrackId() {
        listener.onMessage(inbound("some-key-chosen-by-the-source", VALID_PAYLOAD));

        ProducerRecord<String, String> published = publishedRecord();
        assertThat(published.topic()).isEqualTo(TOPICS.validated());
        assertThat(published.key()).isEqualTo("TRK-1");
        assertThat(published.value()).contains("\"timestamp\":\"2026-06-01T11:59:00Z\"");
        assertThat(jsonMapper.readValue(published.value(), TrackUpdate.class)).isEqualTo(new TrackUpdate(
                "TRK-1", Instant.parse("2026-06-01T11:59:00Z"), 37.98, 23.72, 10500.0, 270.5, TrackIdentity.FRIEND));
    }

    @Test
    void invalidMessageIsPublishedUnchangedToTheDeadLetterTopicWithTheReason() {
        String payload = VALID_PAYLOAD.replace("37.98", "123");

        listener.onMessage(inbound("TRK-1", payload));

        ProducerRecord<String, String> published = publishedRecord();
        assertThat(published.topic()).isEqualTo(TOPICS.deadLetter());
        assertThat(published.key()).isEqualTo("TRK-1");
        assertThat(published.value()).isEqualTo(payload);
        assertThat(header(published, "rejection-reason")).startsWith("latitude:");
        assertThat(header(published, "original-topic")).isEqualTo(TOPICS.inbound());
        assertThat(header(published, "original-partition")).isEqualTo("2");
        assertThat(header(published, "original-offset")).isEqualTo("42");
    }

    @Test
    void messageThatIsNotJsonGoesToTheDeadLetterTopicToo() {
        listener.onMessage(inbound(null, "not-json"));

        ProducerRecord<String, String> published = publishedRecord();
        assertThat(published.topic()).isEqualTo(TOPICS.deadLetter());
        assertThat(published.value()).isEqualTo("not-json");
        assertThat(header(published, "rejection-reason")).startsWith("payload:");
    }

    /** The exception must reach the listener container, which then retries instead of committing the offset. */
    @Test
    void failureToPublishIsNotSwallowed() {
        when(kafkaTemplate.send(anyRecord()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("broker unavailable")));

        assertThatThrownBy(() -> listener.onMessage(inbound("TRK-1", VALID_PAYLOAD)))
                .hasRootCauseMessage("broker unavailable");
    }

    // ---------- helpers ----------

    private static ConsumerRecord<String, String> inbound(String key, String payload) {
        return new ConsumerRecord<>(TOPICS.inbound(), 2, 42L, key, payload);
    }

    private static ProducerRecord<String, String> anyRecord() {
        return any();
    }

    private ProducerRecord<String, String> publishedRecord() {
        @SuppressWarnings("unchecked")
        ArgumentCaptor<ProducerRecord<String, String>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafkaTemplate).send(captor.capture());
        return captor.getValue();
    }

    private static String header(ProducerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
}
