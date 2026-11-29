package io.github.heitorschleder.sample;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.heitorschleder.reliability.inbox.Inbox;
import io.github.heitorschleder.reliability.outbox.kafka.KafkaOutboxSender;
import java.nio.charset.StandardCharsets;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Stands in for a downstream service (here: "send the customer a confirmation"). The outbox delivers at least
 * once, so the same event can arrive twice; the inbox makes the effect happen once.
 */
@Component
class OrderPlacedListener {

    static final String CONSUMER = "sample-notifier";
    private static final Logger log = LoggerFactory.getLogger(OrderPlacedListener.class);

    private final Inbox inbox;
    private final JdbcClient jdbc;
    private final ObjectMapper json;

    OrderPlacedListener(Inbox inbox, JdbcClient jdbc, ObjectMapper json) {
        this.inbox = inbox;
        this.jdbc = jdbc;
        this.json = json;
    }

    @KafkaListener(topics = OrderService.TOPIC, groupId = CONSUMER)
    @Transactional
    void on(ConsumerRecord<String, String> record) throws JsonProcessingException {
        Header messageId = record.headers().lastHeader(KafkaOutboxSender.MESSAGE_ID_HEADER);
        if (messageId == null) {
            log.warn("skipping record without a message-id header at offset {}", record.offset());
            return;
        }
        if (!inbox.firstDelivery(CONSUMER, new String(messageId.value(), StandardCharsets.UTF_8))) {
            log.info("duplicate delivery of order {} ignored", record.key());
            return;
        }
        Order order = json.readValue(record.value(), Order.class);
        jdbc.sql("INSERT INTO order_notification (order_id) VALUES (:orderId)").param("orderId", order.id()).update();
    }
}
