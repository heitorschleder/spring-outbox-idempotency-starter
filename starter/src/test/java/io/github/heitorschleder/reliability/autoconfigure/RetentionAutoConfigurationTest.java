package io.github.heitorschleder.reliability.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.heitorschleder.reliability.PostgresTestSupport;
import io.github.heitorschleder.reliability.cleanup.RetentionCleanup;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.JdbcTemplate;

class RetentionAutoConfigurationTest {

    ApplicationContextRunner runner() {
        return new ApplicationContextRunner()
                .withConfiguration(SchemaInitializationTest.JDBC)
                .withPropertyValues(PostgresTestSupport.properties(PostgresTestSupport.freshDatabaseUrl()))
                .withPropertyValues("reliability.jdbc.initialize-schema=always", "reliability.outbox.relay.enabled=false");
    }

    @Test
    void noCleanupJobByDefault() {
        runner().run(context -> assertThat(context.getBean(ReliabilityScheduler.class).jobNames())
                .doesNotContain("retention cleanup"));
    }

    @Test
    void cleanupJobOnceARetentionIsSet() {
        runner().withPropertyValues("reliability.outbox.retention=24h").run(context ->
                assertThat(context.getBean(ReliabilityScheduler.class).jobNames()).contains("retention cleanup"));
    }

    @Test
    void cleanupUsesTheApplicationsClock() {
        Instant now = Instant.parse("2030-01-01T00:00:00Z");
        runner().withPropertyValues("reliability.idempotency.retention=24h")
                .withBean(Clock.class, () -> Clock.fixed(now, ZoneOffset.UTC))
                .run(context -> {
                    // Two days before the fixed clock: expired for it, in the future for the wall clock.
                    context.getBean(JdbcTemplate.class).update("INSERT INTO idempotency_record "
                            + "(scope, key, request_hash, status, created_at) VALUES ('default', 'k', 'h', 'DONE', ?)",
                            Timestamp.from(now.minusSeconds(2 * 86400)));
                    assertThat(context.getBean(RetentionCleanup.class).run().idempotency()).isEqualTo(1);
                });
    }
}
