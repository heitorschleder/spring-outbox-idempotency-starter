package io.github.heitorschleder.reliability.outbox;

import java.util.Map;

/**
 * A message to publish once the current transaction commits.
 *
 * @param topic destination topic
 * @param key partition key (nullable); messages with the same key keep their order in Kafka
 * @param type event type, sent as the {@code message-type} header
 * @param payload message body, usually JSON
 * @param headers extra headers (nullable)
 */
public record OutboxMessage(String topic, String key, String type, String payload, Map<String, String> headers) {

    public OutboxMessage {
        require(topic, "topic");
        require(type, "type");
        if (payload == null) {
            throw new IllegalArgumentException("payload is required");
        }
        headers = headers == null ? Map.of() : Map.copyOf(headers);
    }

    private static void require(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " is required");
        }
    }
}
