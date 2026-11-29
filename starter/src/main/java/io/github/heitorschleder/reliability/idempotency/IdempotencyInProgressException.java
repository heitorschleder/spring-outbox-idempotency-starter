package io.github.heitorschleder.reliability.idempotency;

/** The first request with this key has not finished yet; the client should retry later. */
public final class IdempotencyInProgressException extends IdempotencyException {

    public IdempotencyInProgressException(String key) {
        super("A request with Idempotency-Key " + key + " is still being processed");
    }

    @Override
    public int status() {
        return 409;
    }

    @Override
    public String type() {
        return "idempotency-in-progress";
    }

    @Override
    public String title() {
        return "Request still in progress";
    }
}
