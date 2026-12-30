package com.example.trackpicture.picture;

import com.example.trackpicture.config.PictureProperties;
import com.example.trackpicture.domain.TrackUpdate;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.ConsumerSeekAware;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

import java.util.Map;

/**
 * Feeds the Picture from the validated topic, with its own consumer group so that it progresses
 * independently of the History.
 *
 * <p>Also implements the rebuild: when {@code tracks.picture.rebuild-id} is set, the table is emptied
 * (once per rebuild id, see {@link PictureService#startRebuild(String)}) before consumption starts, and
 * every partition is read again from its first message. The result is the same Picture, because applying
 * updates is insensitive to order and repetition.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class PictureListener implements ConsumerSeekAware {

    private final PictureService pictureService;
    private final PictureProperties properties;
    private final JsonMapper jsonMapper;

    @KafkaListener(topics = "${tracks.topics.validated}", groupId = "track-picture")
    public void onMessage(String payload) {
        pictureService.apply(jsonMapper.readValue(payload, TrackUpdate.class));
    }

    /** Runs while the application is starting, before the listener begins to consume. */
    @PostConstruct
    void startRebuildIfRequested() {
        if (!properties.rebuildRequested()) {
            return;
        }
        if (pictureService.startRebuild(properties.rebuildId())) {
            log.warn("Rebuild '{}': emptied the Picture, it will be rebuilt from the validated topic",
                    properties.rebuildId());
        } else {
            log.warn("Rebuild '{}' was already started by an earlier run or another instance: "
                    + "the Picture is not emptied again", properties.rebuildId());
        }
    }

    /**
     * Called every time Kafka gives partitions to this consumer. While a rebuild id is set, each of them is
     * read again from its first message. Reading a partition more than once (after a restart, or when a
     * partition moves between instances) is harmless, it only costs time; never skipping one is what matters.
     */
    @Override
    public void onPartitionsAssigned(Map<TopicPartition, Long> assignments, ConsumerSeekCallback callback) {
        if (properties.rebuildRequested() && !assignments.isEmpty()) {
            log.warn("Rebuild '{}': reading {} from the beginning", properties.rebuildId(), assignments.keySet());
            callback.seekToBeginning(assignments.keySet());
        }
    }
}
