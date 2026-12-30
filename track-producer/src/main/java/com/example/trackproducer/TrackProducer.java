package com.example.trackproducer;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Properties;

/**
 * Sends a fixed scenario of sample messages to the 'track-updates' topic and prints what the
 * Track Picture Service is expected to do with them.
 *
 * <p>The scenario covers every case of the assignment: valid updates of three moving tracks, an
 * out-of-order update, a duplicate, a conflict (same track and timestamp, different content) and several
 * invalid messages. Timestamps are relative to the moment the program runs, so the tracks come out as
 * ACTIVE, STALE and DROPPED.
 *
 * <p>Run it with: {@code docker compose run --rm producer}
 */
public class TrackProducer {

    private static final String BOOTSTRAP_SERVERS = env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
    private static final String TOPIC = "track-updates";

    /**
     * One message of the scenario.
     *
     * @param shows   what the message demonstrates
     * @param key     Kafka key of the message; messages with the same key go to the same partition and
     *                are therefore read in the order they were sent. {@code null} means no key
     * @param payload the message itself, exactly as it is written to the topic
     */
    private record Message(String shows, String key, String payload) {
    }

    public static void main(String[] args) throws Exception {
        List<Message> scenario = scenario(Instant.now().truncatedTo(ChronoUnit.SECONDS));

        System.out.printf("Sending %d messages to topic '%s' on %s%n%n", scenario.size(), TOPIC, BOOTSTRAP_SERVERS);

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(config())) {
            int number = 1;
            for (Message message : scenario) {
                ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, message.key(), message.payload());

                // get() waits until the broker confirms that the message is stored,
                // so the messages are written one by one, in the order of the scenario.
                RecordMetadata stored = producer.send(record).get();

                System.out.printf("%2d. %s  (partition %d, offset %d)%n    %s%n",
                        number++, message.shows(), stored.partition(), stored.offset(), message.payload());
            }
        }

        printExpectedResult();
    }

    private static List<Message> scenario(Instant now) {
        String newest = update("TRK-ALPHA", now, 38.10, 23.90, "FRIEND");

        return List.of(
                // --- TRK-ALPHA: ordering, duplicate and conflict. Its latest measurement is "now" -> ACTIVE.
                new Message("VALID        first update of TRK-ALPHA", "TRK-ALPHA",
                        update("TRK-ALPHA", now.minusSeconds(20), 37.90, 23.70, "UNKNOWN")),
                new Message("VALID        newer update, replaces the previous state", "TRK-ALPHA",
                        update("TRK-ALPHA", now.minusSeconds(10), 38.00, 23.80, "UNKNOWN")),
                new Message("VALID        newest update, the state the Picture must end up with", "TRK-ALPHA",
                        newest),
                new Message("OUT-OF-ORDER older than the current state: History only, Picture unchanged", "TRK-ALPHA",
                        update("TRK-ALPHA", now.minusSeconds(15), 37.95, 23.75, "UNKNOWN")),
                new Message("DUPLICATE    exactly the same as message 3: ignored", "TRK-ALPHA",
                        newest),
                new Message("CONFLICT     same track and timestamp as message 3, other position: first one is kept", "TRK-ALPHA",
                        update("TRK-ALPHA", now, 55.55, 23.90, "FRIEND")),

                // --- Two more moving tracks, with older timestamps, to show the other two statuses.
                new Message("VALID        first update of TRK-BRAVO", "TRK-BRAVO",
                        update("TRK-BRAVO", now.minusSeconds(70), 40.00, 22.80, "NEUTRAL")),
                new Message("VALID        newer update, measured 1 minute ago, no altitude/heading -> STALE", "TRK-BRAVO",
                        """
                        {"trackId":"TRK-BRAVO","timestamp":"%s","latitude":40.10,"longitude":22.90,"identity":"NEUTRAL"}"""
                                .formatted(now.minus(1, ChronoUnit.MINUTES))),
                new Message("VALID        first update of TRK-CHARLIE", "TRK-CHARLIE",
                        update("TRK-CHARLIE", now.minus(10, ChronoUnit.MINUTES).minusSeconds(10), 34.90, 24.90, "HOSTILE")),
                new Message("VALID        newer update, measured 10 minutes ago -> DROPPED", "TRK-CHARLIE",
                        update("TRK-CHARLIE", now.minus(10, ChronoUnit.MINUTES), 35.00, 25.00, "HOSTILE")),

                // --- Invalid messages: none of them may reach the Picture or the History.
                new Message("INVALID      not JSON", null,
                        "this is not json"),
                new Message("INVALID      required field 'latitude' is missing", "TRK-REJECTED",
                        """
                        {"trackId":"TRK-REJECTED","timestamp":"%s","longitude":23.70,"identity":"FRIEND"}"""
                                .formatted(now)),
                new Message("INVALID      latitude out of range", "TRK-REJECTED",
                        update("TRK-REJECTED", now, 123.40, 23.70, "FRIEND")),
                new Message("INVALID      unknown identity", "TRK-REJECTED",
                        update("TRK-REJECTED", now, 37.90, 23.70, "ALIEN")),
                new Message("INVALID      timestamp 10 minutes in the future", "TRK-REJECTED",
                        update("TRK-REJECTED", now.plus(10, ChronoUnit.MINUTES), 37.90, 23.70, "FRIEND")));
    }

    /** A track update with all fields, as JSON. */
    private static String update(String trackId, Instant timestamp, double latitude, double longitude, String identity) {
        return """
                {"trackId":"%s","timestamp":"%s","latitude":%s,"longitude":%s,"altitude":10500,"heading":270.5,"identity":"%s"}"""
                .formatted(trackId, timestamp, latitude, longitude, identity);
    }

    private static Properties config() {
        Properties config = new Properties();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        // Keys and values are plain text; the JSON is built by this program.
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        // A write counts as successful only when the broker has fully acknowledged it.
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        return config;
    }

    private static void printExpectedResult() {
        System.out.println("""

                Expected result (give the service a second or two to process the messages)

                  GET http://localhost:8080/picture
                      TRK-ALPHA    ACTIVE   latitude 38.1  (message 3: the newest timestamp wins, not the last message)
                      TRK-BRAVO    STALE    latitude 40.1, altitude and heading are null (message 8 did not report them)
                      TRK-CHARLIE  DROPPED  latitude 35.0
                      The status follows the age of the timestamp, so it changes as time passes.

                  GET http://localhost:8080/tracks/TRK-ALPHA/history
                      4 new updates in chronological order (messages 1, 4, 2, 3).
                      The duplicate and the conflict are not stored.
                      TRK-BRAVO and TRK-CHARLIE have 2 new updates each.

                  Topic track-updates.dlt
                      5 new messages (11 to 15), each with the reason in the 'rejection-reason' header.

                  Conflict
                      One WARN line "Conflicting update for track TRK-ALPHA" in the service log
                      (docker compose logs track-service).
                """);
    }

    private static String env(String name, String defaultValue) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? defaultValue : value;
    }
}
