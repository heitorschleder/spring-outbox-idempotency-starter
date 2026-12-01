package io.github.heitorschleder.reliability.outbox;

/**
 * Carries trace context across the outbox, where it cannot travel by itself: {@link Outbox#append} stores the
 * caller's context on the row, and {@link OutboxRelay} sends the message inside a span that continues it.
 */
public interface OutboxTracing {

    /** Stores nothing and sends the message as is. */
    OutboxTracing NONE = new OutboxTracing() {
        @Override
        public String capture() {
            return null;
        }

        @Override
        public void send(PendingMessage message, OutboxSender sender) throws Exception {
            sender.send(message);
        }
    };

    /** The calling thread's trace context as a W3C {@code traceparent} value, or null when there is none. */
    String capture();

    /**
     * Sends {@code message} through {@code sender} inside a span that continues {@link PendingMessage#traceParent()}
     * (a new trace when it is null). Calls the sender exactly once and rethrows its failure unchanged.
     */
    void send(PendingMessage message, OutboxSender sender) throws Exception;
}
