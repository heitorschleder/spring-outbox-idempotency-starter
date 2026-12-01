package io.github.heitorschleder.reliability.cleanup;

import java.time.Clock;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Deletes rows past their retention: stored idempotent responses (by creation time), published outbox messages
 * (by publish time; unpublished messages are never deleted) and inbox marks (by receive time). A table whose
 * retention is null is kept forever and never queried, so an app can leave out tables it does not use.
 */
public class RetentionCleanup {

    /** Rows deleted per table. */
    public record Result(int idempotency, int outbox, int inbox) {}

    private final JdbcClient jdbc;
    private final Clock clock;
    private final Duration idempotencyRetention;
    private final Duration outboxRetention;
    private final Duration inboxRetention;

    /**
     * @param clock source of "now" for the cutoff (not the database's clock), so a fixed clock makes it testable
     * @param idempotencyRetention age of stored responses to delete, or null to keep them
     * @param outboxRetention age of published messages to delete, or null to keep them
     * @param inboxRetention age of inbox marks to delete, or null to keep them
     * @throws IllegalArgumentException when a retention is zero or negative
     */
    public RetentionCleanup(JdbcClient jdbc, Clock clock, Duration idempotencyRetention, Duration outboxRetention,
            Duration inboxRetention) {
        this.jdbc = jdbc;
        this.clock = clock;
        this.idempotencyRetention = requirePositive(idempotencyRetention, "idempotency");
        this.outboxRetention = requirePositive(outboxRetention, "outbox");
        this.inboxRetention = requirePositive(inboxRetention, "inbox");
    }

    /** Whether any table has a retention, i.e. whether {@link #run()} can delete anything. */
    public boolean hasWork() {
        return idempotencyRetention != null || outboxRetention != null || inboxRetention != null;
    }

    public Result run() {
        OffsetDateTime now = OffsetDateTime.ofInstant(clock.instant(), ZoneOffset.UTC);
        return new Result(
                delete("DELETE FROM idempotency_record WHERE created_at < :cutoff", now, idempotencyRetention),
                delete("DELETE FROM outbox_message WHERE published_at < :cutoff", now, outboxRetention),
                delete("DELETE FROM inbox_message WHERE received_at < :cutoff", now, inboxRetention));
    }

    private int delete(String sql, OffsetDateTime now, Duration retention) {
        if (retention == null) {
            return 0;
        }
        return jdbc.sql(sql).param("cutoff", now.minus(retention)).update();
    }

    private static Duration requirePositive(Duration retention, String table) {
        if (retention != null && (retention.isZero() || retention.isNegative())) {
            throw new IllegalArgumentException(table + " retention must be positive");
        }
        return retention;
    }
}
