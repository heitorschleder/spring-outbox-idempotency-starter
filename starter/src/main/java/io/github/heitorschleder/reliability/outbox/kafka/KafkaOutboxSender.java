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
 * serializers). Headers: the message id and type (named {@code message-id} and {@code message-type} unless
 * configured otherwise) and the message's own headers.
 */
public class KafkaOutboxSender implements OutboxSender {

    public static final String MESSAGE_ID_HEADER = "message-id";
    public static final String MESSAGE_TYPE_HEADER = "message-type";

    private final KafkaTemplate<String, String> kafka;
    private final Duration timeout;
    private final String messageIdHeader;
    private final String messageTypeHeader;

    public KafkaOutboxSender(KafkaTemplate<String, String> kafka, Duration timeout) {
        this(kafka, timeout, MESSAGE_ID_HEADER, MESSAGE_TYPE_HEADER);
    }

    /** @param messageIdHeader header carrying the message id consumers dedupe on; messageTypeHeader the event type */
    public KafkaOutboxSender(KafkaTemplate<String, String> kafka, Duration timeout, String messageIdHeader,
            String messageTypeHeader) {
        this.kafka = kafka;
        this.timeout = timeout;
        this.messageIdHeader = requireName(messageIdHeader, "messageIdHeader");
        this.messageTypeHeader = requireName(messageTypeHeader, "messageTypeHeader");
    }

    public String messageIdHeader() {
        return messageIdHeader;
    }

    public String messageTypeHeader() {
        return messageTypeHeader;
    }

    @Override
    public void send(PendingMessage message) throws Exception {
        var record = new ProducerRecord<>(message.topic(), message.key(), message.payload());
        record.headers().add(messageIdHeader, bytes(message.messageId().toString()));
        record.headers().add(messageTypeHeader, bytes(message.type()));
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

    private static String requireName(String name, String what) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException(what + " must not be blank");
        }
        return name;
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
