package io.github.heitorschleder.reliability.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.heitorschleder.reliability.PostgresTestSupport;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.IntStream;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

class OutboxRelayTest {

    DataSource dataSource;
    JdbcTemplate jdbc;
    TransactionTemplate tx;
    Outbox outbox;
    RecordingSender sender = new RecordingSender();

    @BeforeEach
    void setUp() {
        dataSource = PostgresTestSupport.freshDatabaseWithSchema();
        jdbc = new JdbcTemplate(dataSource);
        tx = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
        outbox = new Outbox(JdbcClient.create(dataSource), new ObjectMapper());
    }

    OutboxRelay relay(int batchSize, OutboxRelay.Observer observer) {
        return new OutboxRelay(JdbcClient.create(dataSource), sender, tx, new ObjectMapper(), batchSize, observer);
    }

    void appendTypes(int count) {
        tx.executeWithoutResult(s -> IntStream.rangeClosed(1, count).forEach(i ->
                outbox.append(new OutboxMessage("orders", "o-1", "e" + i, "{}", Map.of("n", String.valueOf(i))))));
    }

    int unpublished() {
        return jdbc.queryForObject("SELECT count(*) FROM outbox_message WHERE published_at IS NULL", Integer.class);
    }

    @Test
    void relaySendsInInsertionOrder() {
        appendTypes(5);

        assertThat(relay(100, OutboxRelay.Observer.NONE).publishBatch()).isEqualTo(5);

        assertThat(sender.sentTypes()).containsExactly("e1", "e2", "e3", "e4", "e5");
        assertThat(sender.sent.get(0).headers()).containsEntry("n", "1");
        assertThat(sender.sent.get(0).topic()).isEqualTo("orders");
        assertThat(sender.sent.get(0).key()).isEqualTo("o-1");
        assertThat(unpublished()).isZero();
    }

    @Test
    void failureStopsBatchAndRetriesInOrder() {
        appendTypes(5);
        sender.failOnceWhen(m -> m.type().equals("e3"));
        OutboxRelay relay = relay(100, OutboxRelay.Observer.NONE);

        assertThat(relay.publishBatch()).isEqualTo(2);
        assertThat(sender.sentTypes()).containsExactly("e1", "e2");
        Map<String, Object> failed = jdbc.queryForMap("SELECT attempts, last_error FROM outbox_message WHERE type = 'e3'");
        assertThat(failed.get("attempts")).isEqualTo(1);
        assertThat((String) failed.get("last_error")).isEqualTo("java.io.IOException: broker unreachable");
        assertThat(unpublished()).isEqualTo(3);

        assertThat(relay.publishBatch()).isEqualTo(3);
        assertThat(sender.sentTypes()).containsExactly("e1", "e2", "e3", "e4", "e5");
        assertThat(unpublished()).isZero();
    }

    @Test
    void drainEmptiesBacklogLargerThanBatch() {
        appendTypes(25);

        relay(10, OutboxRelay.Observer.NONE).drain();

        assertThat(sender.sent).hasSize(25);
        assertThat(unpublished()).isZero();
    }

    @Test
    void concurrentRelaysSendEachMessageOnce() throws Exception {
        appendTypes(200);
        sender.delay(1);
        OutboxRelay first = relay(10, OutboxRelay.Observer.NONE);
        OutboxRelay second = relay(10, OutboxRelay.Observer.NONE);
        ExecutorService pool = Executors.newFixedThreadPool(2);

        List<Future<?>> runs = List.of(pool.submit(first::drain), pool.submit(second::drain));
        for (Future<?> run : runs) {
            run.get();
        }
        pool.shutdown();

        assertThat(sender.sent).hasSize(200);
        assertThat(sender.sent.stream().map(PendingMessage::messageId).distinct()).hasSize(200);
        assertThat(unpublished()).isZero();
    }

    @Test
    void metricsReportBacklogAndSends() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        OutboxMetrics metrics = new OutboxMetrics(registry, outbox);
        appendTypes(3);
        sender.failOnceWhen(m -> m.type().equals("e2"));

        assertThat(registry.get("reliability.outbox.pending").gauge().value()).isEqualTo(3);
        OutboxRelay relay = relay(100, metrics);
        relay.drain();
        relay.drain();

        assertThat(registry.get("reliability.outbox.pending").gauge().value()).isZero();
        assertThat(registry.get("reliability.outbox.oldest.age").gauge().value()).isZero();
        assertThat(registry.get("reliability.outbox.sent").tag("result", "published").counter().count()).isEqualTo(3);
        assertThat(registry.get("reliability.outbox.sent").tag("result", "failed").counter().count()).isEqualTo(1);
    }
}
