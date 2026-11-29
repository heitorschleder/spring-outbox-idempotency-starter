package io.github.heitorschleder.reliability.idempotency;

/**
 * A response as first produced for an idempotency key. {@code body} is the JSON exactly as stored;
 * {@code replayed} marks a repeat delivery of an earlier response.
 */
public record IdempotentResponse(int status, String body, boolean replayed) {}
