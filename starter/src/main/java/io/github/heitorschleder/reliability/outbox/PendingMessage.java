package io.github.heitorschleder.reliability.outbox;

import java.util.Map;
import java.util.UUID;

/**
 * An outbox row waiting to be sent. {@code messageId} is stable across retries; consumers dedupe on it.
 * {@code traceParent} is the W3C trace context of the transaction that queued it, or null.
 */
public record PendingMessage(long id, UUID messageId, String topic, String key, String type, String payload,
        Map<String, String> headers, String traceParent) {}
