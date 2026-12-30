package com.example.trackpicture.history;

import com.example.trackpicture.domain.TrackUpdate;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/**
 * Feeds the History from the validated topic, with its own consumer group so that it progresses
 * independently of the Picture.
 */
@Component
@RequiredArgsConstructor
public class HistoryListener {

    private final HistoryService historyService;
    private final JsonMapper jsonMapper;

    @KafkaListener(topics = "${tracks.topics.validated}", groupId = "track-history")
    public void onMessage(String payload) {
        historyService.recordHistory(jsonMapper.readValue(payload, TrackUpdate.class));
    }
}
