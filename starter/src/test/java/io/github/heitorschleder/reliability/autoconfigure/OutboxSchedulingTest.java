package io.github.heitorschleder.reliability.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.heitorschleder.reliability.PostgresTestSupport;
import io.github.heitorschleder.reliability.outbox.Outbox;
import io.github.heitorschleder.reliability.outbox.OutboxRelay;
import io.github.heitorschleder.reliability.outbox.OutboxSender;
import io.github.heitorschleder.reliability.outbox.PendingMessage;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.transaction.support.TransactionTemplate;

@ExtendWith(OutputCaptureExtension.class)
class OutboxSchedulingTest {

    final List<PendingMessage> sent = new CopyOnWriteArrayList<>();

    ApplicationContextRunner runner() {
        return new ApplicationContextRunner()
                .withConfiguration(SchemaInitializationTest.JDBC)
                .withPropertyValues(PostgresTestSupport.properties(PostgresTestSupport.freshDatabaseUrl()))
                .withPropertyValues("reliability.jdbc.initialize-schema=always", "reliability.outbox.relay.interval=100ms")
                .withBean(OutboxSender.class, () -> sent::add);
    }

    @Test
    void relayRunsOnSchedule() {
        runner().run(context -> {
            assertThat(context).hasSingleBean(Outbox.class).hasSingleBean(OutboxRelay.class);
            context.getBean(TransactionTemplate.class).executeWithoutResult(s ->
                    context.getBean(Outbox.class).append("orders", "o-1", "order.placed", Map.of()));

            await().atMost(Duration.ofSeconds(5)).until(() -> sent.size() == 1);
            assertThat(sent.get(0).type()).isEqualTo("order.placed");
        });
    }

    @Test
    void relayDisabledByProperty() {
        runner().withPropertyValues("reliability.outbox.relay.enabled=false").run(context -> {
            assertThat(context).hasSingleBean(Outbox.class).doesNotHaveBean(OutboxRelay.class);
        });
    }

    @Test
    void noRelayWithoutSenderIsLogged(CapturedOutput output) {
        new ApplicationContextRunner()
                .withConfiguration(SchemaInitializationTest.JDBC)
                .withPropertyValues(PostgresTestSupport.properties(PostgresTestSupport.freshDatabaseUrl()))
                .run(context -> assertThat(context).hasNotFailed().hasSingleBean(Outbox.class).doesNotHaveBean(OutboxRelay.class));

        assertThat(output).contains("no OutboxSender bean");
    }
}
