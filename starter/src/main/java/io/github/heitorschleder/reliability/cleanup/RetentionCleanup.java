package io.github.heitorschleder.reliability.cleanup;

import java.time.Duration;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Deletes rows past their retention: stored idempotent responses (by creation time), published outbox messages
 * (by publish time; unpublished messages are never deleted) and inbox marks (by receive time).
 */
public class RetentionCleanup {

    /** Rows deleted per table. */
    public record Result(int idempotency, int outbox, int inbox) {}

    private final JdbcClient jdbc;
    private final Duration idempotencyRetention;
    private final Duration outboxRetention;
    private final Duration inboxRetention;

    public RetentionCleanup(JdbcClient jdbc, Duration idempotencyRetention, Duration outboxRetention,
            Duration inboxRetention) {
        this.jdbc = jdbc;
        this.idempotencyRetention = idempotencyRetention;
        this.outboxRetention = outboxRetention;
        this.inboxRetention = inboxRetention;
    }

    public Result run() {
        int idempotency = delete("DELETE FROM idempotency_record WHERE created_at < now() - make_interval(secs => :seconds)",
                idempotencyRetention);
        int outbox = delete("DELETE FROM outbox_message WHERE published_at < now() - make_interval(secs => :seconds)",
                outboxRetention);
        int inbox = delete("DELETE FROM inbox_message WHERE received_at < now() - make_interval(secs => :seconds)",
                inboxRetention);
        return new Result(idempotency, outbox, inbox);
    }

    private int delete(String sql, Duration retention) {
        return jdbc.sql(sql).param("seconds", (double) retention.toSeconds()).update();
    }
}
