package io.github.heitorschleder.reliability.idempotency;

/** The key is missing, blank or too long. */
public final class InvalidIdempotencyKeyException extends IdempotencyException {

    public InvalidIdempotencyKeyException(String message) {
        super(message);
    }

    @Override
    public int status() {
        return 400;
    }

    @Override
    public String type() {
        return "invalid-idempotency-key";
    }

    @Override
    public String title() {
        return "Invalid idempotency key";
    }
}
