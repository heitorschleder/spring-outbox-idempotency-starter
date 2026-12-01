package io.github.heitorschleder.reliability.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.heitorschleder.reliability.PostgresTestSupport;
import io.github.heitorschleder.reliability.outbox.OutboxSender;
import io.github.heitorschleder.reliability.outbox.kafka.KafkaOutboxSender;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

class KafkaHeaderNamesAutoConfigurationTest {

    ApplicationContextRunner runner() {
        return new ApplicationContextRunner()
                .withConfiguration(SchemaInitializationTest.JDBC)
                .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class))
                .withPropertyValues(PostgresTestSupport.properties(PostgresTestSupport.freshDatabaseUrl()))
                .withPropertyValues("reliability.outbox.relay.enabled=false");
    }

    @Test
    void defaultHeaderNames() {
        runner().run(context -> {
            KafkaOutboxSender sender = (KafkaOutboxSender) context.getBean(OutboxSender.class);
            assertThat(sender.messageIdHeader()).isEqualTo("message-id");
            assertThat(sender.messageTypeHeader()).isEqualTo("message-type");
        });
    }

    @Test
    void headerNamesFromProperties() {
        runner().withPropertyValues("reliability.outbox.kafka.message-id-header=event-id",
                "reliability.outbox.kafka.message-type-header=event-type").run(context -> {
            KafkaOutboxSender sender = (KafkaOutboxSender) context.getBean(OutboxSender.class);
            assertThat(sender.messageIdHeader()).isEqualTo("event-id");
            assertThat(sender.messageTypeHeader()).isEqualTo("event-type");
        });
    }
}
