package com.example.trackpicture;

import com.example.trackpicture.config.TopicProperties;
import com.example.trackpicture.domain.TrackIdentity;
import com.example.trackpicture.domain.TrackUpdate;
import com.example.trackpicture.picture.PictureService;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.nullValue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * End-to-end test of the whole application against a real PostgreSQL and a real Kafka, started in Docker
 * by Testcontainers. Messages are written to the inbound topic exactly as an external producer would write
 * them, and the result is checked through the REST API.
 *
 * <p>Needs a running Docker; without one the test is skipped. Each test uses its own track ids, so the
 * tests do not affect each other although they share one application and one set of containers.
 */
@SpringBootTest
@AutoConfigureMockMvc
@Testcontainers(disabledWithoutDocker = true) // only for the "skip without Docker" behaviour
class TrackPictureIntegrationTest {

    @TestConfiguration
    static class TestBeans {

        // The containers are Spring beans, so Spring starts them before the application connects and stops
        // them only after the application has shut down. @ServiceConnection points the application to them
        // (datasource url, Kafka bootstrap servers) instead of the addresses in application.yml.
        @Bean
        @ServiceConnection
        PostgreSQLContainer postgres() {
            return new PostgreSQLContainer("postgres:18-alpine");
        }

        @Bean
        @ServiceConnection
        KafkaContainer kafka() {
            return new KafkaContainer("apache/kafka:4.4.0");
        }

        /** In docker-compose the inbound topic is created by the kafka-init container; here by the test. */
        @Bean
        NewTopic inboundTopic(TopicProperties topics) {
            return TopicBuilder.name(topics.inbound()).partitions(3).replicas(1).build();
        }
    }

    @Autowired
    private MockMvc mockMvc;
    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;
    @Autowired
    private JsonMapper jsonMapper;
    @Autowired
    private TopicProperties topics;
    @Autowired
    private Admin admin; // the application's own Kafka admin client
    @Autowired
    private KafkaContainer kafka;
    @Autowired
    private PictureService pictureService;

    @Test
    void pictureKeepsTheNewestTimestampAndHistoryKeepsEveryUniqueUpdate() throws Exception {
        Instant now = now();
        TrackUpdate first = update("IT-ORDER", now.minusSeconds(20), 37.90, TrackIdentity.UNKNOWN);
        TrackUpdate newest = update("IT-ORDER", now, 38.10, TrackIdentity.FRIEND);
        TrackUpdate late = update("IT-ORDER", now.minusSeconds(10), 38.00, TrackIdentity.UNKNOWN);
        TrackUpdate conflicting = update("IT-ORDER", now, 55.55, TrackIdentity.FRIEND);

        send(first);
        send(newest);
        send(late);        // out of order: older than the state the Picture already has
        send(newest);      // duplicate
        send(conflicting); // same track and timestamp as 'newest', different position
        awaitPipelineIdle();

        mockMvc.perform(get("/tracks/IT-ORDER"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.timestamp").value(now.toString()))
                .andExpect(jsonPath("$.latitude").value(38.10))
                .andExpect(jsonPath("$.identity").value("FRIEND"));

        mockMvc.perform(get("/tracks/IT-ORDER/history"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(3)))
                .andExpect(jsonPath("$[0].timestamp").value(now.minusSeconds(20).toString()))
                .andExpect(jsonPath("$[1].timestamp").value(now.minusSeconds(10).toString()))
                .andExpect(jsonPath("$[2].timestamp").value(now.toString()))
                .andExpect(jsonPath("$[2].latitude").value(38.10)); // the first of the two conflicting updates
    }

    @Test
    void invalidMessagesGoToTheDeadLetterTopicAndNowhereElse() throws Exception {
        String notJson = "not json " + UUID.randomUUID();
        String outOfRange = """
                {"trackId":"IT-INVALID","timestamp":"%s","latitude":123.4,"longitude":23.7,"identity":"FRIEND"}"""
                .formatted(now());

        send(null, notJson);
        send("IT-INVALID", outOfRange);
        awaitPipelineIdle();

        mockMvc.perform(get("/tracks/IT-INVALID")).andExpect(status().isNotFound());
        mockMvc.perform(get("/tracks/IT-INVALID/history")).andExpect(status().isNotFound());

        Map<String, String> rejected = readDeadLetterTopic(notJson, outOfRange);
        assertThat(rejected.get(notJson)).startsWith("payload:");
        assertThat(rejected.get(outOfRange)).isEqualTo("latitude: must be less than or equal to 90");
    }

    @Test
    void historyCanBeLimitedToATimeRange() throws Exception {
        Instant base = now().minus(1, ChronoUnit.HOURS);
        send(update("IT-RANGE", base, 37.90, TrackIdentity.NEUTRAL));
        send(update("IT-RANGE", base.plusSeconds(5), 38.00, TrackIdentity.NEUTRAL));
        send(update("IT-RANGE", base.plusSeconds(10), 38.10, TrackIdentity.NEUTRAL));
        awaitPipelineIdle();

        mockMvc.perform(get("/tracks/IT-RANGE/history"))
                .andExpect(jsonPath("$", hasSize(3)));

        mockMvc.perform(get("/tracks/IT-RANGE/history").param("from", base.plusSeconds(5).toString()))
                .andExpect(jsonPath("$", hasSize(2)))
                .andExpect(jsonPath("$[0].timestamp").value(base.plusSeconds(5).toString())); // from is inclusive

        mockMvc.perform(get("/tracks/IT-RANGE/history").param("to", base.plusSeconds(10).toString()))
                .andExpect(jsonPath("$", hasSize(2)))
                .andExpect(jsonPath("$[1].timestamp").value(base.plusSeconds(5).toString())); // to is exclusive

        mockMvc.perform(get("/tracks/IT-RANGE/history")
                        .param("from", base.plusSeconds(5).toString())
                        .param("to", base.plusSeconds(10).toString()))
                .andExpect(jsonPath("$", hasSize(1)))
                .andExpect(jsonPath("$[0].latitude").value(38.00));

        mockMvc.perform(get("/tracks/IT-RANGE/history").param("from", now().toString()))
                .andExpect(status().isOk())
                .andExpect(content().json("[]"));
    }

    @Test
    void statusFollowsTheAgeOfTheLatestMeasurement() throws Exception {
        Instant now = now();
        send(update("IT-ACTIVE", now, 37.90, TrackIdentity.FRIEND));
        send(update("IT-STALE", now.minus(2, ChronoUnit.MINUTES), 37.90, TrackIdentity.FRIEND));
        send("IT-DROPPED", """
                {"trackId":"IT-DROPPED","timestamp":"%s","latitude":37.9,"longitude":23.7,"identity":"HOSTILE"}"""
                .formatted(now.minus(1, ChronoUnit.HOURS)));
        awaitPipelineIdle();

        mockMvc.perform(get("/tracks/IT-ACTIVE")).andExpect(jsonPath("$.status").value("ACTIVE"));
        mockMvc.perform(get("/tracks/IT-STALE")).andExpect(jsonPath("$.status").value("STALE"));
        mockMvc.perform(get("/tracks/IT-DROPPED"))
                .andExpect(jsonPath("$.status").value("DROPPED"))
                .andExpect(jsonPath("$.altitude").value(nullValue())); // optional field that was not sent

        // The Picture lists every track, dropped ones included.
        mockMvc.perform(get("/picture"))
                .andExpect(jsonPath("$[?(@.trackId == 'IT-ACTIVE')].status").value("ACTIVE"))
                .andExpect(jsonPath("$[?(@.trackId == 'IT-DROPPED')].status").value("DROPPED"));
    }

    @Test
    void healthReportsTheLagOfEveryConsumerGroup() throws Exception {
        send(update("IT-HEALTH", now(), 37.90, TrackIdentity.FRIEND));
        awaitPipelineIdle();

        mockMvc.perform(get("/actuator/health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.components.consumerLag.status").value("UP"))
                .andExpect(jsonPath("$.components.consumerLag.details['track-ingest']").value(0))
                .andExpect(jsonPath("$.components.consumerLag.details['track-picture']").value(0))
                .andExpect(jsonPath("$.components.consumerLag.details['track-history']").value(0));
    }

    /**
     * Checks the "once per rebuild id" rule against the real database. Reading the topic again from the
     * beginning needs a restart with a rebuild id and is not covered here.
     */
    @Test
    void rebuildEmptiesThePictureOnlyTheFirstTimeItsIdIsUsed() throws Exception {
        String rebuildId = "it-" + UUID.randomUUID();
        send(update("IT-REBUILD-BEFORE", now(), 37.90, TrackIdentity.FRIEND));
        awaitPipelineIdle();
        mockMvc.perform(get("/tracks/IT-REBUILD-BEFORE")).andExpect(status().isOk());

        assertThat(pictureService.startRebuild(rebuildId)).isTrue();
        mockMvc.perform(get("/tracks/IT-REBUILD-BEFORE")).andExpect(status().isNotFound());

        send(update("IT-REBUILD-AFTER", now(), 37.90, TrackIdentity.FRIEND));
        awaitPipelineIdle();

        assertThat(pictureService.startRebuild(rebuildId)).isFalse(); // what a second instance would get
        mockMvc.perform(get("/tracks/IT-REBUILD-AFTER")).andExpect(status().isOk());
    }

    // ---------------------------------------------------------------------------------------- helpers

    private static Instant now() {
        return Instant.now().truncatedTo(ChronoUnit.SECONDS);
    }

    private static TrackUpdate update(String trackId, Instant timestamp, double latitude, TrackIdentity identity) {
        return new TrackUpdate(trackId, timestamp, latitude, 23.72, 10500.0, 270.5, identity);
    }

    private void send(TrackUpdate update) {
        send(update.trackId(), jsonMapper.writeValueAsString(update));
    }

    private void send(String key, String payload) {
        kafkaTemplate.send(topics.inbound(), key, payload).join();
    }

    /**
     * Waits until every message sent so far has gone through the whole pipeline: the ingest group has read
     * the inbound topic to its end, and then the Picture and History groups have read the validated topic to
     * its end. Offsets are committed after processing, so "read to the end" means "processed". This lets a
     * test also assert that something did NOT happen (an older update did not replace the state).
     */
    private void awaitPipelineIdle() {
        await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(250)).until(() ->
                hasReadToTheEnd("track-ingest", topics.inbound())
                        && hasReadToTheEnd("track-picture", topics.validated())
                        && hasReadToTheEnd("track-history", topics.validated()));
    }

    private boolean hasReadToTheEnd(String groupId, String topic) throws Exception {
        Map<TopicPartition, OffsetAndMetadata> committed =
                admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata().get();

        Map<TopicPartition, OffsetSpec> partitions = new HashMap<>();
        for (TopicPartitionInfo partition : admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic).partitions()) {
            partitions.put(new TopicPartition(topic, partition.partition()), OffsetSpec.latest());
        }
        Map<TopicPartition, ListOffsetsResultInfo> ends = admin.listOffsets(partitions).all().get();

        return ends.entrySet().stream().allMatch(end -> {
            OffsetAndMetadata position = committed.get(end.getKey());
            long endOffset = end.getValue().offset();
            return endOffset == 0 || (position != null && position.offset() >= endOffset);
        });
    }

    /**
     * Reads the dead-letter topic from its beginning until the expected payloads have been seen
     * (or 15 seconds have passed) and returns rejected payload -> rejection reason.
     */
    private Map<String, String> readDeadLetterTopic(String... expectedPayloads) {
        Properties config = new Properties();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        config.put(ConsumerConfig.GROUP_ID_CONFIG, "it-dead-letter-" + UUID.randomUUID());
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        Map<String, String> rejected = new HashMap<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(config)) {
            consumer.subscribe(List.of(topics.deadLetter()));
            Instant deadline = Instant.now().plusSeconds(15);
            while (!rejected.keySet().containsAll(List.of(expectedPayloads)) && Instant.now().isBefore(deadline)) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                    byte[] reason = record.headers().lastHeader("rejection-reason").value();
                    rejected.put(record.value(), new String(reason, StandardCharsets.UTF_8));
                }
            }
        }
        return rejected;
    }
}
