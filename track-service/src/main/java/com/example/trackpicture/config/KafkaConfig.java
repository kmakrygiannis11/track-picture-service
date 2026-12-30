package com.example.trackpicture.config;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class KafkaConfig {

    // The inbound topic is not declared here: it belongs to the external system.

    @Bean
    public NewTopic validatedTopic(TopicProperties topics) {
        return TopicBuilder.name(topics.validated())
                .partitions(3)
                .replicas(1)
                // Kept forever, so the Picture can be rebuilt by reading the topic from the beginning.
                .config(TopicConfig.RETENTION_MS_CONFIG, "-1")
                .build();
    }

    @Bean
    public NewTopic deadLetterTopic(TopicProperties topics) {
        return TopicBuilder.name(topics.deadLetter())
                .partitions(1)
                .replicas(1)
                .build();
    }

    /** Kafka admin client, used by the consumer-lag health indicator to read offsets. */
    @Bean(destroyMethod = "close")
    public Admin kafkaAdminClient(KafkaAdmin kafkaAdmin) {
        return Admin.create(kafkaAdmin.getConfigurationProperties());
    }

    /**
     * Used by every listener of the application. When a listener throws, the cause is an infrastructure
     * problem (broker or database unavailable), because invalid messages are handled as normal flow.
     * The record is retried every second until it succeeds: the partition waits, so no update is
     * skipped and the order within a track is kept.
     */
    @Bean
    public DefaultErrorHandler kafkaErrorHandler() {
        return new DefaultErrorHandler(new FixedBackOff(1000L, FixedBackOff.UNLIMITED_ATTEMPTS));
    }
}
