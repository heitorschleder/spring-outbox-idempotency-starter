package io.github.heitorschleder.reliability.idempotency;

/** The key was already used for a different request. */
public final class IdempotencyKeyConflictException extends IdempotencyException {

    public IdempotencyKeyConflictException(String key) {
        super("Idempotency-Key " + key + " was already used with a different request");
    }

    @Override
    public int status() {
        return 409;
    }

    @Override
    public String type() {
        return "idempotency-key-conflict";
    }

    @Override
    public String title() {
        return "Idempotency key reused";
    }
}
