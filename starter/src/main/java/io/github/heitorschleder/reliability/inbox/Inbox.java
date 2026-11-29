package io.github.heitorschleder.reliability.inbox;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Drops repeat deliveries of a message. Call {@link #firstDelivery} in the same transaction as the consumer's
 * effect: the effect and the "seen" mark commit together, or neither does and the next delivery retries.
 */
public class Inbox {

    private final JdbcClient jdbc;

    public Inbox(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Records that {@code consumer} received {@code messageId}. Returns {@code true} the first time and
     * {@code false} for every redelivery. A concurrent delivery of the same id waits for this transaction.
     *
     * @throws IllegalStateException when no transaction is active
     */
    public boolean firstDelivery(String consumer, String messageId) {
        require(consumer, "consumer");
        require(messageId, "messageId");
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("Inbox.firstDelivery must run inside a transaction");
        }
        return jdbc.sql("""
                        INSERT INTO inbox_message (consumer, message_id) VALUES (:consumer, :messageId)
                        ON CONFLICT (consumer, message_id) DO NOTHING
                        """)
                .param("consumer", consumer)
                .param("messageId", messageId)
                .update() == 1;
    }

    private static void require(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " is required");
        }
    }
}
