package io.github.heitorschleder.sample;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
class OrderFlowTest {

    @Container
    @ServiceConnection
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    @ServiceConnection
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.1");

    @Autowired
    TestRestTemplate http;

    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    KafkaTemplate<String, String> kafka;

    ResponseEntity<Map> place(String key, String item) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        if (key != null) {
            headers.set("Idempotency-Key", key);
        }
        return http.exchange("/orders", HttpMethod.POST,
                new HttpEntity<>("{\"item\":\"" + item + "\",\"quantity\":2}", headers), Map.class);
    }

    int notifications(Object orderId) {
        return ((Number) http.getForObject("/orders/" + orderId, Map.class).get("notifications")).intValue();
    }

    @Test
    void samePostTwiceCreatesOneOrderAndOneNotification() {
        ResponseEntity<Map> first = place("order-key-1", "tea");
        ResponseEntity<Map> second = place("order-key-1", "tea");

        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(second.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(second.getHeaders().getFirst("Idempotent-Replayed")).isEqualTo("true");
        assertThat(second.getBody()).isEqualTo(first.getBody());
        Object orderId = first.getBody().get("id");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM orders WHERE item = 'tea'", Integer.class)).isEqualTo(1);
        await().atMost(Duration.ofSeconds(20)).until(() -> notifications(orderId) == 1);
    }

    @Test
    void redeliveredEventIsIgnored() throws Exception {
        Object orderId = place("order-key-2", "coffee").getBody().get("id");
        await().atMost(Duration.ofSeconds(20)).until(() -> notifications(orderId) == 1);
        Map<String, Object> sent = jdbc.queryForMap(
                "SELECT message_id::text AS id, payload FROM outbox_message WHERE message_key = ?", orderId.toString());

        // The same event again, as after a relay crash between the send and the commit.
        var duplicate = new ProducerRecord<>(OrderService.TOPIC, orderId.toString(), (String) sent.get("payload"));
        duplicate.headers().add("message-id", ((String) sent.get("id")).getBytes(StandardCharsets.UTF_8));
        duplicate.headers().add("message-type", "order.placed".getBytes(StandardCharsets.UTF_8));
        kafka.send(duplicate).get();
        // A later order on the same single-partition topic is consumed after the duplicate.
        Object laterId = place("order-key-3", "juice").getBody().get("id");
        await().atMost(Duration.ofSeconds(20)).until(() -> notifications(laterId) == 1);

        assertThat(notifications(orderId)).isEqualTo(1);
    }

    @Test
    void missingKeyIs400Problem() {
        ResponseEntity<Map> response = place(null, "water");

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getBody()).containsEntry("type", "urn:problem:invalid-idempotency-key");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM orders WHERE item = 'water'", Integer.class)).isZero();
    }

    @Test
    void sameKeyDifferentOrderIs409Problem() {
        place("order-key-4", "bread");
        ResponseEntity<Map> response = place("order-key-4", "cake");

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(response.getBody()).containsEntry("type", "urn:problem:idempotency-key-conflict");
    }
}
