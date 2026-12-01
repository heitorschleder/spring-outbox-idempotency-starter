package io.github.heitorschleder.reliability.outbox;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Sends outbox messages oldest first. Delivery is at least once: a crash between a send and the commit sends the
 * message again, so consumers dedupe on the {@code message-id} header (see {@code Inbox}). A batch stops at the
 * first failure, so a later message never overtakes an earlier one from the same relay.
 */
public class OutboxRelay {

    /** Hooks for metrics. */
    public interface Observer {
        Observer NONE = new Observer() {};

        default void published(PendingMessage message) {}

        default void failed(PendingMessage message, Exception cause) {}
    }

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final OutboxRepository repository;
    private final OutboxSender sender;
    private final TransactionTemplate tx;
    private final int batchSize;
    private final Observer observer;
    private final OutboxTracing tracing;

    public OutboxRelay(JdbcClient jdbc, OutboxSender sender, TransactionTemplate tx, ObjectMapper json, int batchSize,
            Observer observer) {
        this(jdbc, sender, tx, json, batchSize, observer, OutboxTracing.NONE);
    }

    /** @param tracing wraps each send in a span continuing the trace stored with the message */
    public OutboxRelay(JdbcClient jdbc, OutboxSender sender, TransactionTemplate tx, ObjectMapper json, int batchSize,
            Observer observer, OutboxTracing tracing) {
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize must be at least 1");
        }
        this.repository = new OutboxRepository(jdbc, json);
        this.sender = sender;
        this.tx = tx;
        this.batchSize = batchSize;
        this.observer = observer;
        this.tracing = tracing;
    }

    /**
     * Sends batches while they come back full, so a backlog drains at the broker's speed instead of one batch per
     * tick. Stops at a short batch (nothing left) or a failure (retried on the next call).
     */
    public void drain() {
        while (publishBatch() == batchSize && !Thread.currentThread().isInterrupted()) {
            // next batch
        }
    }

    /** Sends up to one batch in one transaction; returns how many messages were published. */
    public int publishBatch() {
        Integer published = tx.execute(status -> {
            int count = 0;
            for (PendingMessage message : repository.lockUnpublished(batchSize)) {
                try {
                    tracing.send(message, sender);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                } catch (Exception e) {
                    log.warn("outbox message {} ({}) not sent: {}", message.messageId(), message.type(), e.toString());
                    repository.markFailed(message.id(), e.toString());
                    observer.failed(message, e);
                    break;
                }
                repository.markPublished(message.id());
                observer.published(message);
                count++;
            }
            return count;
        });
        return published == null ? 0 : published;
    }
}
