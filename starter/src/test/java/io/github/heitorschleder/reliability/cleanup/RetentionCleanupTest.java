package io.github.heitorschleder.reliability.cleanup;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.heitorschleder.reliability.PostgresTestSupport;
import java.time.Duration;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;

class RetentionCleanupTest {

    JdbcTemplate jdbc;
    RetentionCleanup cleanup;

    @BeforeEach
    void setUp() {
        DataSource dataSource = PostgresTestSupport.freshDatabaseWithSchema();
        jdbc = new JdbcTemplate(dataSource);
        cleanup = new RetentionCleanup(JdbcClient.create(dataSource), Duration.ofHours(24), Duration.ofDays(7), Duration.ofDays(7));
    }

    void idempotency(String key, String age) {
        jdbc.update("INSERT INTO idempotency_record (scope, key, request_hash, status, created_at) "
                + "VALUES ('default', ?, 'h', 'DONE', now() - CAST(? AS interval))", key, age);
    }

    void outbox(String type, String createdAge, String publishedAge) {
        jdbc.update("INSERT INTO outbox_message (message_id, topic, type, payload, created_at, published_at) "
                + "VALUES (?, 'orders', ?, '{}', now() - CAST(? AS interval), now() - CAST(? AS interval))",
                UUID.randomUUID(), type, createdAge, publishedAge);
    }

    void inbox(String id, String age) {
        jdbc.update("INSERT INTO inbox_message (consumer, message_id, received_at) "
                + "VALUES ('notifier', ?, now() - CAST(? AS interval))", id, age);
    }

    @Test
    void deletesOnlyExpiredRows() {
        idempotency("old", "25 hours");
        idempotency("new", "23 hours");
        outbox("old", "8 days", "8 days");
        outbox("new", "8 days", "6 days");
        inbox("old", "8 days");
        inbox("new", "6 days");

        assertThat(cleanup.run()).isEqualTo(new RetentionCleanup.Result(1, 1, 1));

        assertThat(jdbc.queryForList("SELECT key FROM idempotency_record", String.class)).containsExactly("new");
        assertThat(jdbc.queryForList("SELECT type FROM outbox_message", String.class)).containsExactly("new");
        assertThat(jdbc.queryForList("SELECT message_id FROM inbox_message", String.class)).containsExactly("new");
    }

    @Test
    void keepsUnpublishedOutboxRowsForever() {
        jdbc.update("INSERT INTO outbox_message (message_id, topic, type, payload, created_at) "
                + "VALUES (?, 'orders', 'stuck', '{}', now() - interval '30 days')", UUID.randomUUID());

        assertThat(cleanup.run().outbox()).isZero();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM outbox_message", Integer.class)).isEqualTo(1);
    }
}
