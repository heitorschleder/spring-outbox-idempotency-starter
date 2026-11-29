package io.github.heitorschleder.reliability.outbox;

/**
 * Delivers one outbox message to a broker. Must return only after the broker acknowledged it, and throw on any
 * failure: the relay marks the message published only when this method returns.
 */
@FunctionalInterface
public interface OutboxSender {

    void send(PendingMessage message) throws Exception;
}
