package io.github.heitorschleder.reliability.outbox.tracing;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.heitorschleder.reliability.PostgresTestSupport;
import io.github.heitorschleder.reliability.outbox.Outbox;
import io.github.heitorschleder.reliability.outbox.OutboxRelay;
import io.github.heitorschleder.reliability.outbox.OutboxSender;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.otel.bridge.OtelBaggageManager;
import io.micrometer.tracing.otel.bridge.OtelCurrentTraceContext;
import io.micrometer.tracing.otel.bridge.OtelPropagator;
import io.micrometer.tracing.otel.bridge.OtelTracer;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

class MicrometerOutboxTracingTest {

    InMemorySpanExporter spans = InMemorySpanExporter.create();
    Tracer tracer;
    MicrometerOutboxTracing tracing;
    DataSource dataSource;
    JdbcTemplate jdbc;
    TransactionTemplate tx;
    Outbox outbox;

    @BeforeEach
    void setUp() {
        OpenTelemetrySdk otel = OpenTelemetrySdk.builder()
                .setTracerProvider(SdkTracerProvider.builder().addSpanProcessor(SimpleSpanProcessor.create(spans)).build())
                .setPropagators(ContextPropagators.create(W3CTraceContextPropagator.getInstance()))
                .build();
        io.opentelemetry.api.trace.Tracer otelTracer = otel.getTracer("test");
        OtelCurrentTraceContext context = new OtelCurrentTraceContext();
        tracer = new OtelTracer(otelTracer, context, event -> {}, new OtelBaggageManager(context, List.of(), List.of()));
        tracing = new MicrometerOutboxTracing(tracer, new OtelPropagator(otel.getPropagators(), otelTracer));

        dataSource = PostgresTestSupport.freshDatabaseWithSchema();
        jdbc = new JdbcTemplate(dataSource);
        tx = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
        outbox = new Outbox(JdbcClient.create(dataSource), new ObjectMapper(), tracing);
    }

    OutboxRelay relay(OutboxSender sender) {
        return new OutboxRelay(JdbcClient.create(dataSource), sender, tx, new ObjectMapper(), 10,
                OutboxRelay.Observer.NONE, tracing);
    }

    UUID append() {
        return tx.execute(s -> outbox.append("orders", "o-1", "order.placed", Map.of("id", "o-1")));
    }

    SpanData span(String name) {
        return spans.getFinishedSpanItems().stream().filter(s -> s.getName().equals(name)).findFirst().orElseThrow();
    }

    @Test
    void storesTheCallersTraceParentAndContinuesIt() {
        Span request = tracer.nextSpan().name("request").start();
        UUID messageId;
        try (Tracer.SpanInScope scope = tracer.withSpan(request)) {
            messageId = append();
        } finally {
            request.end();
        }
        String traceId = request.context().traceId();
        assertThat(jdbc.queryForObject("SELECT trace_parent FROM outbox_message", String.class))
                .startsWith("00-" + traceId + "-");

        AtomicReference<Span> current = new AtomicReference<>();
        assertThat(relay(m -> current.set(tracer.currentSpan())).publishBatch()).isEqualTo(1);

        SpanData publish = span("outbox.publish");
        assertThat(publish.getTraceId()).isEqualTo(traceId);
        assertThat(publish.getParentSpanId()).isEqualTo(request.context().spanId());
        assertThat(publish.getAttributes().get(AttributeKey.stringKey("message.type"))).isEqualTo("order.placed");
        assertThat(publish.getAttributes().get(AttributeKey.stringKey("message.id"))).isEqualTo(messageId.toString());
        assertThat(current.get()).isNotNull();
        assertThat(current.get().context().spanId()).isEqualTo(publish.getSpanId());
    }

    @Test
    void startsANewTraceWithoutStoredContext() {
        append();
        assertThat(jdbc.queryForObject("SELECT trace_parent FROM outbox_message", String.class)).isNull();

        assertThat(relay(m -> {}).publishBatch()).isEqualTo(1);

        assertThat(span("outbox.publish").getParentSpanContext().isValid()).isFalse();
    }

    @Test
    void recordsTheFailureOnTheSpan() {
        append();

        assertThat(relay(m -> {
            throw new java.io.IOException("broker unreachable");
        }).publishBatch()).isZero();

        assertThat(span("outbox.publish").getStatus().getStatusCode()).isEqualTo(StatusCode.ERROR);
        assertThat(jdbc.queryForObject("SELECT attempts FROM outbox_message", Integer.class)).isEqualTo(1);
    }
}
