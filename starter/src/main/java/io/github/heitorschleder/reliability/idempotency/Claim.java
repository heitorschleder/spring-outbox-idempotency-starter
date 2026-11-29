package io.github.heitorschleder.reliability.idempotency;

/** Outcome of {@link IdempotencyStore#claim}. */
public sealed interface Claim {

    /** First use of the key: the caller does the work. */
    record New() implements Claim {}

    /** The key already finished: send this response again. */
    record Replay(IdempotentResponse response) implements Claim {}

    /** The key was claimed in an earlier, committed transaction and has no response yet. */
    record InProgress() implements Claim {}
}
