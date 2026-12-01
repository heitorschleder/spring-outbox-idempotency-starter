package io.github.heitorschleder.reliability.outbox.tracing;

import io.github.heitorschleder.reliability.outbox.OutboxSender;
import io.github.heitorschleder.reliability.outbox.OutboxTracing;
import io.github.heitorschleder.reliability.outbox.PendingMessage;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import java.util.HashMap;
import java.util.Map;

/**
 * {@link OutboxTracing} on Micrometer Tracing (Brave or OpenTelemetry bridge). Stores the W3C {@code traceparent}
 * of the current span; the relay opens an {@code outbox.publish} span continuing it, so spans created during the
 * send join the request's trace. With Spring Kafka that needs {@code spring.kafka.template.observation-enabled=true},
 * which creates the producer span and its {@code traceparent} record header. Needs W3C propagation, the default in
 * Spring Boot.
 */
public class MicrometerOutboxTracing implements OutboxTracing {

    static final String TRACEPARENT = "traceparent";
    static final String SPAN_NAME = "outbox.publish";

    private final Tracer tracer;
    private final Propagator propagator;

    public MicrometerOutboxTracing(Tracer tracer, Propagator propagator) {
        this.tracer = tracer;
        this.propagator = propagator;
    }

    @Override
    public String capture() {
        Span span = tracer.currentSpan();
        if (span == null) {
            return null;
        }
        Map<String, String> carrier = new HashMap<>();
        propagator.inject(span.context(), carrier, Map::put);
        return carrier.get(TRACEPARENT);
    }

    @Override
    public void send(PendingMessage message, OutboxSender sender) throws Exception {
        Span.Builder builder = message.traceParent() == null
                ? tracer.spanBuilder().setNoParent()
                : propagator.extract(Map.of(TRACEPARENT, message.traceParent()), Map::get);
        Span span = builder.name(SPAN_NAME)
                .tag("message.type", message.type())
                .tag("message.id", message.messageId().toString())
                .start();
        try (Tracer.SpanInScope scope = tracer.withSpan(span)) {
            sender.send(message);
        } catch (Exception e) {
            span.error(e);
            throw e;
        } finally {
            span.end();
        }
    }
}
