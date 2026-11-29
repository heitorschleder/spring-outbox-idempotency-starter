package io.github.heitorschleder.reliability.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.heitorschleder.reliability.PostgresTestSupport;
import java.util.Map;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

class OutboxTest {

    DataSource dataSource;
    JdbcTemplate jdbc;
    TransactionTemplate tx;
    Outbox outbox;

    @BeforeEach
    void setUp() {
        dataSource = PostgresTestSupport.freshDatabaseWithSchema();
        jdbc = new JdbcTemplate(dataSource);
        tx = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
        outbox = new Outbox(JdbcClient.create(dataSource), new ObjectMapper());
    }

    @Test
    void appendOutsideTransactionFails() {
        assertThatThrownBy(() -> outbox.append("orders", "o-1", "order.placed", Map.of()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Outbox.append must run inside a transaction");
    }

    @Test
    void appendStoresMessageInCallerTransaction() {
        UUID id = tx.execute(s -> outbox.append(new OutboxMessage(
                "orders", "o-1", "order.placed", "{\"id\":\"o-1\"}", Map.of("tenant", "t-1"))));

        Map<String, Object> row = jdbc.queryForMap("SELECT * FROM outbox_message WHERE message_id = ?", id);
        assertThat(row).containsEntry("topic", "orders").containsEntry("message_key", "o-1")
                .containsEntry("type", "order.placed").containsEntry("payload", "{\"id\":\"o-1\"}");
        assertThat(row.get("headers").toString()).isEqualTo("{\"tenant\": \"t-1\"}");
        assertThat(row.get("published_at")).isNull();
    }

    @Test
    void objectPayloadIsSerializedAsJson() {
        tx.execute(s -> outbox.append("orders", null, "order.placed", Map.of("quantity", 2)));

        assertThat(jdbc.queryForObject("SELECT payload FROM outbox_message", String.class)).isEqualTo("{\"quantity\":2}");
    }

    @Test
    void appendIsRolledBackWithTransaction() {
        tx.executeWithoutResult(s -> {
            outbox.append("orders", "o-1", "order.placed", Map.of());
            s.setRollbackOnly();
        });

        assertThat(jdbc.queryForObject("SELECT count(*) FROM outbox_message", Integer.class)).isZero();
    }

    @Test
    void rejectsMessagesWithoutTopicTypeOrPayload() {
        assertThatThrownBy(() -> new OutboxMessage(" ", null, "t", "{}", Map.of())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new OutboxMessage("orders", null, null, "{}", Map.of())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new OutboxMessage("orders", null, "t", null, Map.of())).isInstanceOf(IllegalArgumentException.class);
        assertThat(new OutboxMessage("orders", null, "t", "{}", null).headers()).isEmpty();
    }

    @Test
    void backlogReportsPendingAndOldestAge() {
        assertThat(outbox.backlog()).isEqualTo(new Outbox.Backlog(0, java.time.Duration.ZERO));
        tx.execute(s -> outbox.append("orders", "o-1", "order.placed", Map.of()));
        jdbc.update("UPDATE outbox_message SET created_at = now() - interval '90 seconds'");

        Outbox.Backlog backlog = outbox.backlog();
        assertThat(backlog.pending()).isEqualTo(1);
        assertThat(backlog.oldestAge().toSeconds()).isBetween(89L, 120L);
    }
}
