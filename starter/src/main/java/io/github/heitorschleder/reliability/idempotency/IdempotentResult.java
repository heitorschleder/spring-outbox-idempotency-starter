package io.github.heitorschleder.reliability.idempotency;

/** What the guarded work produced: the HTTP status and the body to serialize as JSON. */
public record IdempotentResult(int status, Object body) {}
