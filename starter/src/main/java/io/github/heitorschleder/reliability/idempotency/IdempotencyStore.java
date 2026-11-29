package io.github.heitorschleder.reliability.idempotency;

import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Low-level access to {@code idempotency_record}. Every method runs in the caller's transaction, so a claim
 * disappears when the work it guards rolls back. Use {@link Idempotency} unless the work spans several
 * transactions (for example, it waits on another service and completes later).
 */
public class IdempotencyStore {

    private final JdbcClient jdbc;

    public IdempotencyStore(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Claims {@code key} in {@code scope}. If another open transaction holds the same key, Postgres makes this
     * call wait until that transaction ends; then it sees the committed outcome (or claims the key itself if
     * the other transaction rolled back).
     *
     * @throws IdempotencyKeyConflictException when the key was used with a different {@code requestHash}
     */
    public Claim claim(String scope, String key, String requestHash) {
        int inserted = jdbc.sql("""
                        INSERT INTO idempotency_record (scope, key, request_hash, status)
                        VALUES (:scope, :key, :hash, 'IN_PROGRESS')
                        ON CONFLICT (scope, key) DO NOTHING
                        """)
                .param("scope", scope)
                .param("key", key)
                .param("hash", requestHash)
                .update();
        if (inserted == 1) {
            return new Claim.New();
        }
        record Existing(String hash, String status, Integer responseStatus, String body) {}
        Existing existing = jdbc.sql("""
                        SELECT request_hash, status, response_status, response_body
                        FROM idempotency_record WHERE scope = :scope AND key = :key
                        """)
                .param("scope", scope)
                .param("key", key)
                .query((rs, row) -> new Existing(
                        rs.getString("request_hash"),
                        rs.getString("status"),
                        (Integer) rs.getObject("response_status"),
                        rs.getString("response_body")))
                .single();
        if (!existing.hash().equals(requestHash)) {
            throw new IdempotencyKeyConflictException(key);
        }
        if (existing.status().equals("DONE")) {
            return new Claim.Replay(new IdempotentResponse(existing.responseStatus(), existing.body(), true));
        }
        return new Claim.InProgress();
    }

    /** Stores the response for a claimed key and returns it as sent the first time. */
    public IdempotentResponse complete(String scope, String key, int status, String body) {
        int updated = jdbc.sql("""
                        UPDATE idempotency_record SET status = 'DONE', response_status = :status, response_body = :body
                        WHERE scope = :scope AND key = :key AND status = 'IN_PROGRESS'
                        """)
                .param("scope", scope)
                .param("key", key)
                .param("status", status)
                .param("body", body)
                .update();
        if (updated != 1) {
            throw new IllegalStateException("Idempotency-Key " + key + " in scope " + scope + " is not claimed");
        }
        return new IdempotentResponse(status, body, false);
    }

    /** Forgets a claim so the next request with the key is evaluated again. */
    public void release(String scope, String key) {
        jdbc.sql("DELETE FROM idempotency_record WHERE scope = :scope AND key = :key")
                .param("scope", scope)
                .param("key", key)
                .update();
    }
}
