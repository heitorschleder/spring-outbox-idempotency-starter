package io.github.heitorschleder.reliability.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.heitorschleder.reliability.PostgresTestSupport;
import io.github.heitorschleder.reliability.cleanup.RetentionCleanup;
import io.github.heitorschleder.reliability.idempotency.Idempotency;
import io.github.heitorschleder.reliability.inbox.Inbox;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceTransactionManagerAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.JdbcClientAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.JdbcTemplateAutoConfiguration;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.autoconfigure.transaction.TransactionAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.JdbcTemplate;

class SchemaInitializationTest {

    static final AutoConfigurations JDBC = AutoConfigurations.of(
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            TransactionAutoConfiguration.class, JdbcTemplateAutoConfiguration.class,
            JdbcClientAutoConfiguration.class, JacksonAutoConfiguration.class, ReliabilityAutoConfiguration.class);

    @Test
    void alwaysCreatesTables() {
        String url = PostgresTestSupport.freshDatabaseUrl();
        var runner = new ApplicationContextRunner()
                .withConfiguration(JDBC)
                .withPropertyValues(PostgresTestSupport.properties(url))
                .withPropertyValues("reliability.jdbc.initialize-schema=always");
        runner.run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).hasSingleBean(Idempotency.class).hasSingleBean(Inbox.class)
                    .hasSingleBean(RetentionCleanup.class).hasSingleBean(ReliabilityScheduler.class);
            assertThat(tables(context.getBean(JdbcTemplate.class)))
                    .contains("idempotency_record", "outbox_message", "inbox_message");
        });
        // The script is idempotent: a second start against the same database works.
        runner.run(context -> assertThat(context).hasNotFailed());
    }

    @Test
    void cleanupDisabledByProperty() {
        new ApplicationContextRunner()
                .withConfiguration(JDBC)
                .withPropertyValues(PostgresTestSupport.properties(PostgresTestSupport.freshDatabaseUrl()))
                .withPropertyValues("reliability.cleanup.enabled=false")
                .run(context -> assertThat(context).hasNotFailed().doesNotHaveBean(RetentionCleanup.class));
    }

    @Test
    void neverIsTheDefault() {
        String url = PostgresTestSupport.freshDatabaseUrl();
        new ApplicationContextRunner()
                .withConfiguration(JDBC)
                .withPropertyValues(PostgresTestSupport.properties(url))
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(tables(context.getBean(JdbcTemplate.class)))
                            .doesNotContain("idempotency_record", "outbox_message", "inbox_message");
                });
    }

    @Test
    void backsOffWithoutDataSource() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(JacksonAutoConfiguration.class, ReliabilityAutoConfiguration.class))
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).doesNotHaveBean(ReliabilitySchemaInitializer.class);
                    assertThat(context).doesNotHaveBean(Idempotency.class);
                });
    }

    static List<String> tables(JdbcTemplate jdbc) {
        return jdbc.queryForList(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'", String.class);
    }
}
