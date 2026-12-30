package com.example.trackpicture.ingest;

import com.example.trackpicture.config.TopicProperties;
import com.example.trackpicture.domain.TrackUpdate;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;

/**
 * The single entry point of inbound messages: validates each one and routes it to the validated topic
 * or to the dead-letter topic. Picture and History never see a message that did not pass through here.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class TrackUpdateIngestListener {

    private final TrackUpdateValidator validator;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final JsonMapper jsonMapper;
    private final TopicProperties topics;

    @KafkaListener(topics = "${tracks.topics.inbound}", groupId = "track-ingest")
    public void onMessage(ConsumerRecord<String, String> message) {
        ValidationResult result = validator.validate(message.value());
        if (result.isValid()) {
            publishValidated(result.update());
        } else {
            log.warn("Rejected message {}-{}@{}: {}",
                    message.topic(), message.partition(), message.offset(), result.reason());
            publishRejected(message, result.reason());
        }
    }

    private void publishValidated(TrackUpdate update) {
        // The key is always the trackId, whatever key the source used: all updates of a track land in the
        // same partition, which is what keeps them in order for Picture and History.
        send(new ProducerRecord<>(topics.validated(), update.trackId(),
                jsonMapper.writeValueAsString(update)));
    }

    private void publishRejected(ConsumerRecord<String, String> message, String reason) {
        ProducerRecord<String, String> record =
                new ProducerRecord<>(topics.deadLetter(), message.key(), message.value());
        record.headers()
                .add("rejection-reason", bytes(reason))
                .add("original-topic", bytes(message.topic()))
                .add("original-partition", bytes(String.valueOf(message.partition())))
                .add("original-offset", bytes(String.valueOf(message.offset())));
        send(record);
    }

    /**
     * Waits for the broker to acknowledge the write. The offset of the inbound message is committed only
     * after this method returns, so a message is never marked as processed before its outcome is safely stored.
     * If the write fails, the exception reaches the error handler and the message is retried.
     * A crash between the write and the commit produces a duplicate, which Picture and History tolerate.
     */
    private void send(ProducerRecord<String, String> record) {
        kafkaTemplate.send(record).join();
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
