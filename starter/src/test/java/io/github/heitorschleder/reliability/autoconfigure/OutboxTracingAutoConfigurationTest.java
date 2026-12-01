package io.github.heitorschleder.reliability.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.heitorschleder.reliability.PostgresTestSupport;
import io.github.heitorschleder.reliability.outbox.Outbox;
import io.github.heitorschleder.reliability.outbox.OutboxTracing;
import io.github.heitorschleder.reliability.outbox.tracing.MicrometerOutboxTracing;
import io.micrometer.tracing.Tracer;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.autoconfigure.opentelemetry.OpenTelemetryAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.tracing.MicrometerTracingAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.tracing.NoopTracerAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.tracing.OpenTelemetryTracingAutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

class OutboxTracingAutoConfigurationTest {

    // Listed before the tracing auto-configurations on purpose: the starter must be ordered after them.
    static final AutoConfigurations TRACING = AutoConfigurations.of(ReliabilityAutoConfiguration.class,
            OpenTelemetryAutoConfiguration.class, OpenTelemetryTracingAutoConfiguration.class,
            MicrometerTracingAutoConfiguration.class, NoopTracerAutoConfiguration.class);

    ApplicationContextRunner runner() {
        return new ApplicationContextRunner()
                .withConfiguration(SchemaInitializationTest.JDBC)
                .withConfiguration(TRACING)
                .withPropertyValues(PostgresTestSupport.properties(PostgresTestSupport.freshDatabaseUrl()))
                .withPropertyValues("reliability.jdbc.initialize-schema=always", "reliability.outbox.relay.enabled=false");
    }

    static String appendInsideSpan(org.springframework.context.ApplicationContext context) {
        Tracer tracer = context.getBean(Tracer.class);
        var span = tracer.nextSpan().name("request").start();
        try (Tracer.SpanInScope scope = tracer.withSpan(span)) {
            context.getBean(TransactionTemplate.class).executeWithoutResult(s ->
                    context.getBean(Outbox.class).append("orders", "o-1", "order.placed", Map.of()));
        } finally {
            span.end();
        }
        return context.getBean(JdbcTemplate.class).queryForObject("SELECT trace_parent FROM outbox_message", String.class);
    }

    @Test
    void usesMicrometerTracingWhenTheAppHasIt() {
        runner().run(context -> {
            assertThat(context).hasNotFailed().getBean(OutboxTracing.class).isInstanceOf(MicrometerOutboxTracing.class);
            assertThat(appendInsideSpan(context)).startsWith("00-");
        });
    }

    @Test
    void noopTracerStoresNothing() {
        new ApplicationContextRunner()
                .withConfiguration(SchemaInitializationTest.JDBC)
                .withConfiguration(AutoConfigurations.of(NoopTracerAutoConfiguration.class))
                .withPropertyValues(PostgresTestSupport.properties(PostgresTestSupport.freshDatabaseUrl()))
                .withPropertyValues("reliability.jdbc.initialize-schema=always", "reliability.outbox.relay.enabled=false")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(appendInsideSpan(context)).isNull();
                });
    }

    @Test
    void anApplicationsOwnOutboxTracingWins() {
        OutboxTracing custom = new OutboxTracing() {
            @Override
            public String capture() {
                return "custom";
            }

            @Override
            public void send(io.github.heitorschleder.reliability.outbox.PendingMessage message,
                    io.github.heitorschleder.reliability.outbox.OutboxSender sender) throws Exception {
                sender.send(message);
            }
        };
        runner().withBean("custom", OutboxTracing.class, () -> custom).run(context -> {
            assertThat(context).hasNotFailed().doesNotHaveBean(MicrometerOutboxTracing.class);
            assertThat(appendInsideSpan(context)).isEqualTo("custom");
        });
    }

    @Test
    void disabledByProperty() {
        runner().withPropertyValues("reliability.outbox.tracing.enabled=false").run(context -> {
            assertThat(context).hasNotFailed().doesNotHaveBean(OutboxTracing.class);
            assertThat(appendInsideSpan(context)).isNull();
        });
    }

    @Test
    void absentWithoutMicrometerTracing() {
        new ApplicationContextRunner()
                .withClassLoader(new FilteredClassLoader(Tracer.class))
                .withConfiguration(SchemaInitializationTest.JDBC)
                .withPropertyValues(PostgresTestSupport.properties(PostgresTestSupport.freshDatabaseUrl()))
                .withPropertyValues("reliability.jdbc.initialize-schema=always", "reliability.outbox.relay.enabled=false")
                .run(context -> assertThat(context).hasNotFailed().hasSingleBean(Outbox.class)
                        .doesNotHaveBean(OutboxTracing.class));
    }
}
