package io.github.heitorschleder.reliability.outbox.kafka;

import io.github.heitorschleder.reliability.outbox.OutboxSender;
import io.github.heitorschleder.reliability.outbox.PendingMessage;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;

/**
 * Sends outbox messages with a String-keyed, String-valued {@link KafkaTemplate} (Spring Boot's default
 * serializers). Headers: {@code message-id}, {@code message-type} and the message's own headers.
 */
public class KafkaOutboxSender implements OutboxSender {

    public static final String MESSAGE_ID_HEADER = "message-id";
    public static final String MESSAGE_TYPE_HEADER = "message-type";

    private final KafkaTemplate<String, String> kafka;
    private final Duration timeout;

    public KafkaOutboxSender(KafkaTemplate<String, String> kafka, Duration timeout) {
        this.kafka = kafka;
        this.timeout = timeout;
    }

    @Override
    public void send(PendingMessage message) throws Exception {
        var record = new ProducerRecord<>(message.topic(), message.key(), message.payload());
        record.headers().add(MESSAGE_ID_HEADER, bytes(message.messageId().toString()));
        record.headers().add(MESSAGE_TYPE_HEADER, bytes(message.type()));
        for (Map.Entry<String, String> header : message.headers().entrySet()) {
            record.headers().add(header.getKey(), bytes(header.getValue()));
        }
        try {
            // KafkaTemplate may also throw directly (e.g. metadata timeout); that propagates as is.
            kafka.send(record).get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException e) {
            throw e.getCause() instanceof Exception cause ? cause : e;
        }
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
