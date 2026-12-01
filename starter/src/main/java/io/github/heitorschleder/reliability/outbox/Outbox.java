package io.github.heitorschleder.reliability.outbox;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Queues messages in the caller's transaction, so a message exists exactly when the state change it describes
 * does. {@link OutboxRelay} sends them afterwards, at least once.
 */
public class Outbox {

    /** Unpublished messages and how long the oldest one has waited (zero when there are none). */
    public record Backlog(long pending, Duration oldestAge) {}

    private final OutboxRepository repository;
    private final ObjectMapper json;
    private final OutboxTracing tracing;

    public Outbox(JdbcClient jdbc, ObjectMapper json) {
        this(jdbc, json, OutboxTracing.NONE);
    }

    /** @param tracing stores the caller's trace context with each message */
    public Outbox(JdbcClient jdbc, ObjectMapper json, OutboxTracing tracing) {
        this.repository = new OutboxRepository(jdbc, json);
        this.json = json;
        this.tracing = tracing;
    }

    /**
     * Queues {@code message} and returns its id (the {@code message-id} header consumers dedupe on).
     *
     * @throws IllegalStateException when no transaction is active: without one the message and the state
     *     change could not commit together
     */
    public UUID append(OutboxMessage message) {
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("Outbox.append must run inside a transaction");
        }
        UUID messageId = UUID.randomUUID();
        repository.insert(messageId, message, tracing.capture());
        return messageId;
    }

    /** Queues {@code payload} serialized as JSON, without extra headers. */
    public UUID append(String topic, String key, String type, Object payload) {
        try {
            return append(new OutboxMessage(topic, key, type, json.writeValueAsString(payload), Map.of()));
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("payload of " + type + " could not be serialized", e);
        }
    }

    /** Current backlog, for health checks and metrics. One query. */
    public Backlog backlog() {
        return repository.backlog();
    }
}
