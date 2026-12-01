package io.github.heitorschleder.reliability.outbox.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.heitorschleder.reliability.outbox.PendingMessage;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.kafka.KafkaContainer;

class KafkaOutboxSenderTest {

    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.1");

    @BeforeAll
    static void start() {
        KAFKA.start();
    }

    @AfterAll
    static void stop() {
        KAFKA.stop();
    }

    static KafkaTemplate<String, String> template(String bootstrap, Map<String, Object> extra) {
        Map<String, Object> config = new java.util.HashMap<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class));
        config.putAll(extra);
        return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(config));
    }

    @Test
    void deliversWithHeaders() throws Exception {
        var sender = new KafkaOutboxSender(template(KAFKA.getBootstrapServers(), Map.of()), Duration.ofSeconds(10));
        UUID messageId = UUID.randomUUID();

        sender.send(new PendingMessage(1, messageId, "orders.v1", "o-1", "order.placed", "{\"id\":\"o-1\"}",
                Map.of("tenant", "t-1"), null));

        try (var consumer = new KafkaConsumer<String, String>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"), new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(List.of("orders.v1"));
            ConsumerRecord<String, String> record = null;
            long deadline = System.currentTimeMillis() + 15_000;
            while (record == null && System.currentTimeMillis() < deadline) {
                for (var r : consumer.poll(Duration.ofMillis(500))) {
                    record = r;
                }
            }
            assertThat(record).isNotNull();
            assertThat(record.key()).isEqualTo("o-1");
            assertThat(record.value()).isEqualTo("{\"id\":\"o-1\"}");
            assertThat(header(record, "message-id")).isEqualTo(messageId.toString());
            assertThat(header(record, "message-type")).isEqualTo("order.placed");
            assertThat(header(record, "tenant")).isEqualTo("t-1");
        }
    }

    @Test
    void unreachableBrokerFailsWithinTimeout() {
        var template = template("localhost:1", Map.of(ProducerConfig.MAX_BLOCK_MS_CONFIG, 1000));
        var sender = new KafkaOutboxSender(template, Duration.ofSeconds(2));
        long started = System.nanoTime();

        assertThatThrownBy(() -> sender.send(new PendingMessage(1, UUID.randomUUID(), "orders.v1", null, "t", "{}", Map.of(), null)))
                .isInstanceOf(Exception.class);
        assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(5));
    }

    static String header(ConsumerRecord<String, String> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }
}
