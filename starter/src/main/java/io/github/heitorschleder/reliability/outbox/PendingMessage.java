package io.github.heitorschleder.reliability.outbox;

import java.util.Map;
import java.util.UUID;

/** An outbox row waiting to be sent. {@code messageId} is stable across retries; consumers dedupe on it. */
public record PendingMessage(
        long id, UUID messageId, String topic, String key, String type, String payload, Map<String, String> headers) {}
