package io.github.heitorschleder.reliability.outbox;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;

/** SQL for {@code outbox_message}. */
class OutboxRepository {

    private static final TypeReference<Map<String, String>> HEADERS = new TypeReference<>() {};

    private final JdbcClient jdbc;
    private final ObjectMapper json;

    OutboxRepository(JdbcClient jdbc, ObjectMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    void insert(UUID messageId, OutboxMessage message, String traceParent) {
        jdbc.sql("""
                        INSERT INTO outbox_message (message_id, topic, message_key, type, payload, headers, trace_parent)
                        VALUES (:messageId, :topic, :key, :type, :payload, CAST(:headers AS jsonb), :traceParent)
                        """)
                .param("messageId", messageId)
                .param("topic", message.topic())
                .param("key", message.key())
                .param("type", message.type())
                .param("payload", message.payload())
                .param("headers", write(message.headers()))
                .param("traceParent", traceParent)
                .update();
    }

    /** The oldest unpublished messages, locked so that other relays skip them. */
    List<PendingMessage> lockUnpublished(int limit) {
        return jdbc.sql("""
                        SELECT id, message_id, topic, message_key, type, payload, headers::text AS headers, trace_parent
                        FROM outbox_message WHERE published_at IS NULL
                        ORDER BY id LIMIT :limit FOR UPDATE SKIP LOCKED
                        """)
                .param("limit", limit)
                .query((rs, row) -> new PendingMessage(
                        rs.getLong("id"),
                        rs.getObject("message_id", UUID.class),
                        rs.getString("topic"),
                        rs.getString("message_key"),
                        rs.getString("type"),
                        rs.getString("payload"),
                        read(rs.getString("headers")),
                        rs.getString("trace_parent")))
                .list();
    }

    void markPublished(long id) {
        jdbc.sql("UPDATE outbox_message SET published_at = now() WHERE id = :id").param("id", id).update();
    }

    void markFailed(long id, String error) {
        jdbc.sql("UPDATE outbox_message SET attempts = attempts + 1, last_error = :error WHERE id = :id")
                .param("id", id)
                .param("error", error)
                .update();
    }

    Outbox.Backlog backlog() {
        return jdbc.sql("""
                        SELECT count(*) AS pending,
                               coalesce(extract(epoch FROM now() - min(created_at)), 0) AS oldest_seconds
                        FROM outbox_message WHERE published_at IS NULL
                        """)
                .query((rs, row) -> new Outbox.Backlog(rs.getLong("pending"),
                        Duration.ofMillis(Math.round(rs.getDouble("oldest_seconds") * 1000))))
                .single();
    }

    private String write(Map<String, String> headers) {
        try {
            return json.writeValueAsString(headers);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("headers could not be serialized", e);
        }
    }

    private Map<String, String> read(String headers) {
        try {
            return json.readValue(headers, HEADERS);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("stored headers are not a JSON object of strings", e);
        }
    }
}
