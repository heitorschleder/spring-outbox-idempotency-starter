package io.github.heitorschleder.reliability.cleanup;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.heitorschleder.reliability.PostgresTestSupport;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;

class RetentionCleanupTest {

    static final Instant NOW = Instant.parse("2026-12-01T12:00:00Z");
    static final Clock CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);

    DataSource dataSource;
    JdbcTemplate jdbc;

    @BeforeEach
    void setUp() {
        dataSource = PostgresTestSupport.freshDatabaseWithSchema();
        jdbc = new JdbcTemplate(dataSource);
    }

    RetentionCleanup cleanup(Duration idempotency, Duration outbox, Duration inbox) {
        return new RetentionCleanup(JdbcClient.create(dataSource), CLOCK, idempotency, outbox, inbox);
    }

    static Timestamp ago(Duration age) {
        return Timestamp.from(NOW.minus(age));
    }

    void idempotency(String key, Duration age) {
        jdbc.update("INSERT INTO idempotency_record (scope, key, request_hash, status, created_at) "
                + "VALUES ('default', ?, 'h', 'DONE', ?)", key, ago(age));
    }

    void outbox(String type, Duration publishedAge) {
        jdbc.update("INSERT INTO outbox_message (message_id, topic, type, payload, created_at, published_at) "
                + "VALUES (?, 'orders', ?, '{}', ?, ?)", UUID.randomUUID(), type, ago(publishedAge), ago(publishedAge));
    }

    void inbox(String id, Duration age) {
        jdbc.update("INSERT INTO inbox_message (consumer, message_id, received_at) VALUES ('notifier', ?, ?)", id, ago(age));
    }

    void oneOldAndOneNewRowPerTable() {
        idempotency("old", Duration.ofHours(25));
        idempotency("new", Duration.ofHours(23));
        outbox("old", Duration.ofDays(7).plusHours(1));
        outbox("new", Duration.ofDays(7).minusHours(1));
        inbox("old", Duration.ofDays(7).plusHours(1));
        inbox("new", Duration.ofDays(7).minusHours(1));
    }

    int count(String table) {
        return jdbc.queryForObject("SELECT count(*) FROM " + table, Integer.class);
    }

    @Test
    void deletesOnlyRowsOlderThanTheirRetention() {
        oneOldAndOneNewRowPerTable();

        assertThat(cleanup(Duration.ofHours(24), Duration.ofDays(7), Duration.ofDays(7)).run())
                .isEqualTo(new RetentionCleanup.Result(1, 1, 1));

        assertThat(jdbc.queryForList("SELECT key FROM idempotency_record", String.class)).containsExactly("new");
        assertThat(jdbc.queryForList("SELECT type FROM outbox_message", String.class)).containsExactly("new");
        assertThat(jdbc.queryForList("SELECT message_id FROM inbox_message", String.class)).containsExactly("new");
    }

    @Test
    void keepsEverythingWhenNoRetentionIsSet() {
        oneOldAndOneNewRowPerTable();
        RetentionCleanup cleanup = cleanup(null, null, null);

        assertThat(cleanup.hasWork()).isFalse();
        assertThat(cleanup.run()).isEqualTo(new RetentionCleanup.Result(0, 0, 0));
        assertThat(count("idempotency_record") + count("outbox_message") + count("inbox_message")).isEqualTo(6);
    }

    @Test
    void skipsTablesWithoutRetention() {
        oneOldAndOneNewRowPerTable();
        jdbc.execute("DROP TABLE inbox_message");

        RetentionCleanup cleanup = cleanup(Duration.ofHours(24), Duration.ofDays(7), null);

        assertThat(cleanup.hasWork()).isTrue();
        assertThat(cleanup.run()).isEqualTo(new RetentionCleanup.Result(1, 1, 0));
    }

    @Test
    void keepsUnpublishedOutboxRowsForever() {
        jdbc.update("INSERT INTO outbox_message (message_id, topic, type, payload, created_at) "
                + "VALUES (?, 'orders', 'stuck', '{}', ?)", UUID.randomUUID(), ago(Duration.ofDays(30)));

        assertThat(cleanup(null, Duration.ofDays(7), null).run().outbox()).isZero();
        assertThat(count("outbox_message")).isEqualTo(1);
    }

    @Test
    void rejectsNonPositiveRetention() {
        assertThatThrownBy(() -> cleanup(Duration.ZERO, null, null))
                .isInstanceOf(IllegalArgumentException.class).hasMessage("idempotency retention must be positive");
        assertThatThrownBy(() -> cleanup(null, Duration.ofSeconds(-1), null))
                .isInstanceOf(IllegalArgumentException.class).hasMessage("outbox retention must be positive");
        assertThatThrownBy(() -> cleanup(null, null, Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class).hasMessage("inbox retention must be positive");
    }
}
