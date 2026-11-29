package io.github.heitorschleder.reliability.idempotency;

/** A request that cannot be handled because of its idempotency key. Carries the HTTP status to answer with. */
public abstract sealed class IdempotencyException extends RuntimeException
        permits IdempotencyKeyConflictException, IdempotencyInProgressException, InvalidIdempotencyKeyException {

    protected IdempotencyException(String message) {
        super(message);
    }

    /** HTTP status a client should receive. */
    public abstract int status();

    /** Stable, machine-readable error code. */
    public abstract String type();

    /** Short human-readable summary. */
    public abstract String title();
}
