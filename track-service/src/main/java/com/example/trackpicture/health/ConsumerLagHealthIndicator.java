package com.example.trackpicture.health;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

/**
 * Shows in /actuator/health how far behind each consumer group of the application is.
 *
 * <p>The lag of a group is the number of messages that are in its topic but that the group has not
 * processed yet: for every partition, the end of the partition minus the offset the group has committed.
 * Offsets are committed after processing, so this counts unprocessed messages. Lag near zero means the
 * Picture and the History are up to date; lag that keeps growing means a consumer is stuck or too slow.
 *
 * <p>The component is named "consumerLag". It only shows the numbers: it reports UP whatever the lag is,
 * and DOWN only when Kafka cannot be asked.
 */
@Component("consumerLag")
@RequiredArgsConstructor
public class ConsumerLagHealthIndicator implements HealthIndicator {

    private static final long TIMEOUT_SECONDS = 5;

    private final Admin admin;
    private final KafkaListenerEndpointRegistry listeners;

    @Override
    public Health health() {
        try {
            // One entry per @KafkaListener of the application: its consumer group and the lag of that group.
            Map<String, Long> lagByGroup = new TreeMap<>();
            for (MessageListenerContainer listener : listeners.getListenerContainers()) {
                String groupId = listener.getGroupId();
                lagByGroup.put(groupId, lagOf(groupId, listener.getContainerProperties().getTopics()));
            }

            return Health.up().withDetails(lagByGroup).build();
        } catch (Exception e) {
            return Health.down(e).build();
        }
    }

    private long lagOf(String groupId, String[] topics) throws Exception {
        Map<TopicPartition, OffsetAndMetadata> committed = admin.listConsumerGroupOffsets(groupId)
                .partitionsToOffsetAndMetadata().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

        Map<TopicPartition, OffsetSpec> partitions = new HashMap<>();
        for (TopicDescription topic : admin.describeTopics(List.of(topics))
                .allTopicNames().get(TIMEOUT_SECONDS, TimeUnit.SECONDS).values()) {
            for (TopicPartitionInfo partition : topic.partitions()) {
                partitions.put(new TopicPartition(topic.name(), partition.partition()), OffsetSpec.latest());
            }
        }
        Map<TopicPartition, ListOffsetsResultInfo> ends =
                admin.listOffsets(partitions).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

        long lag = 0;
        for (Map.Entry<TopicPartition, ListOffsetsResultInfo> end : ends.entrySet()) {
            OffsetAndMetadata position = committed.get(end.getKey());
            // A partition the group has never committed on is unread from its beginning.
            lag += end.getValue().offset() - (position == null ? 0 : position.offset());
        }
        return lag;
    }
}
