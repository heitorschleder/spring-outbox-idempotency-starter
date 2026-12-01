package io.github.heitorschleder.reliability.autoconfigure;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.heitorschleder.reliability.cleanup.RetentionCleanup;
import io.github.heitorschleder.reliability.idempotency.Idempotency;
import io.github.heitorschleder.reliability.inbox.Inbox;
import io.github.heitorschleder.reliability.idempotency.IdempotencyStore;
import io.github.heitorschleder.reliability.idempotency.web.IdempotencyProblemHandler;
import io.github.heitorschleder.reliability.outbox.Outbox;
import io.github.heitorschleder.reliability.outbox.OutboxMetrics;
import io.github.heitorschleder.reliability.outbox.OutboxRelay;
import io.github.heitorschleder.reliability.outbox.OutboxSender;
import io.github.heitorschleder.reliability.outbox.OutboxTracing;
import io.github.heitorschleder.reliability.outbox.tracing.MicrometerOutboxTracing;
import io.github.heitorschleder.reliability.outbox.kafka.KafkaOutboxSender;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceTransactionManagerAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.JdbcClientAutoConfiguration;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.autoconfigure.transaction.TransactionAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.sql.init.dependency.DatabaseInitializationDependencyConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Wires idempotency, outbox and inbox for an application that has a {@link DataSource}. Optional parts (Kafka
 * sender, problem responses, metrics) switch on when their libraries and beans are present.
 */
@AutoConfiguration(
        after = {DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            TransactionAutoConfiguration.class, JdbcClientAutoConfiguration.class, JacksonAutoConfiguration.class},
        afterName = {"org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration",
            "org.springframework.boot.actuate.autoconfigure.metrics.CompositeMeterRegistryAutoConfiguration",
            "org.springframework.boot.actuate.autoconfigure.metrics.export.simple.SimpleMetricsExportAutoConfiguration",
            "org.springframework.boot.actuate.autoconfigure.tracing.MicrometerTracingAutoConfiguration",
            "org.springframework.boot.actuate.autoconfigure.tracing.BraveAutoConfiguration",
            "org.springframework.boot.actuate.autoconfigure.tracing.OpenTelemetryTracingAutoConfiguration",
            "org.springframework.boot.actuate.autoconfigure.tracing.NoopTracerAutoConfiguration"})
@ConditionalOnBean(DataSource.class)
@EnableConfigurationProperties(ReliabilityProperties.class)
@Import(DatabaseInitializationDependencyConfigurer.class)
public class ReliabilityAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(ReliabilityAutoConfiguration.class);

    @Bean
    @ConditionalOnMissingBean
    ReliabilitySchemaInitializer reliabilitySchemaInitializer(DataSource dataSource, ReliabilityProperties properties) {
        return new ReliabilitySchemaInitializer(dataSource, properties.getJdbc().getInitializeSchema());
    }

    @Bean
    @ConditionalOnMissingBean
    IdempotencyStore idempotencyStore(DataSource dataSource) {
        return new IdempotencyStore(JdbcClient.create(dataSource));
    }

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnBean(PlatformTransactionManager.class)
    Idempotency idempotency(IdempotencyStore store, PlatformTransactionManager transactionManager,
            ObjectProvider<ObjectMapper> objectMapper, ReliabilityProperties properties) {
        return new Idempotency(store, new TransactionTemplate(transactionManager),
                objectMapper.getIfAvailable(ObjectMapper::new), properties.getIdempotency().getMaxKeyLength());
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
    @ConditionalOnClass(name = "org.springframework.web.servlet.DispatcherServlet")
    @ConditionalOnProperty(name = "reliability.idempotency.web.problem-details", matchIfMissing = true)
    static class WebConfiguration {

        @Bean
        @ConditionalOnMissingBean
        IdempotencyProblemHandler idempotencyProblemHandler() {
            return new IdempotencyProblemHandler();
        }
    }

    @Bean
    @ConditionalOnMissingBean
    Outbox outbox(DataSource dataSource, ObjectProvider<ObjectMapper> objectMapper,
            ObjectProvider<OutboxTracing> tracing) {
        return new Outbox(JdbcClient.create(dataSource), objectMapper.getIfAvailable(ObjectMapper::new),
                tracing.getIfAvailable(() -> OutboxTracing.NONE));
    }

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnBean({OutboxSender.class, PlatformTransactionManager.class})
    @ConditionalOnProperty(name = "reliability.outbox.relay.enabled", matchIfMissing = true)
    OutboxRelay outboxRelay(DataSource dataSource, OutboxSender sender, PlatformTransactionManager transactionManager,
            ObjectProvider<ObjectMapper> objectMapper, ObjectProvider<OutboxRelay.Observer> observer,
            ObjectProvider<OutboxTracing> tracing, ReliabilityProperties properties) {
        return new OutboxRelay(JdbcClient.create(dataSource), sender, new TransactionTemplate(transactionManager),
                objectMapper.getIfAvailable(ObjectMapper::new), properties.getOutbox().getRelay().getBatchSize(),
                observer.getIfAvailable(() -> OutboxRelay.Observer.NONE),
                tracing.getIfAvailable(() -> OutboxTracing.NONE));
    }

    @Bean
    @ConditionalOnMissingBean
    Inbox inbox(DataSource dataSource) {
        return new Inbox(JdbcClient.create(dataSource));
    }

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(name = "reliability.cleanup.enabled", matchIfMissing = true)
    RetentionCleanup retentionCleanup(DataSource dataSource, ObjectProvider<Clock> clock,
            ReliabilityProperties properties) {
        return new RetentionCleanup(JdbcClient.create(dataSource), clock.getIfAvailable(Clock::systemUTC),
                properties.getIdempotency().getRetention(),
                properties.getOutbox().getRetention(), properties.getInbox().getRetention());
    }

    @Bean
    @ConditionalOnMissingBean
    ReliabilityScheduler reliabilityScheduler(ObjectProvider<OutboxRelay> relay, ObjectProvider<RetentionCleanup> cleanup,
            ReliabilityProperties properties) {
        List<ReliabilityScheduler.Job> jobs = new ArrayList<>();
        OutboxRelay outboxRelay = relay.getIfAvailable();
        if (outboxRelay != null) {
            jobs.add(new ReliabilityScheduler.Job("outbox relay", properties.getOutbox().getRelay().getInterval(),
                    outboxRelay::drain));
        } else if (properties.getOutbox().getRelay().isEnabled()) {
            log.warn("Outbox relay is enabled but there is no OutboxSender bean (add spring-kafka and a KafkaTemplate, "
                    + "or define one); outbox messages will be stored but not sent");
        }
        cleanup.stream().filter(RetentionCleanup::hasWork).forEach(c -> jobs.add(
                new ReliabilityScheduler.Job("retention cleanup", properties.getCleanup().getInterval(), c::run)));
        return new ReliabilityScheduler(jobs);
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(KafkaTemplate.class)
    static class KafkaConfiguration {

        /** Expects Spring Boot's default String serializers for keys and values. */
        @Bean
        @ConditionalOnMissingBean(OutboxSender.class)
        @ConditionalOnBean(KafkaTemplate.class)
        @SuppressWarnings("unchecked")
        KafkaOutboxSender kafkaOutboxSender(KafkaTemplate<?, ?> kafka, ReliabilityProperties properties) {
            var outbox = properties.getOutbox();
            return new KafkaOutboxSender((KafkaTemplate<String, String>) kafka, outbox.getRelay().getSendTimeout(),
                    outbox.getKafka().getMessageIdHeader(), outbox.getKafka().getMessageTypeHeader());
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = "io.micrometer.tracing.Tracer")
    @ConditionalOnProperty(name = "reliability.outbox.tracing.enabled", matchIfMissing = true)
    static class TracingConfiguration {

        @Bean
        @ConditionalOnMissingBean(OutboxTracing.class)
        @ConditionalOnBean({Tracer.class, Propagator.class})
        MicrometerOutboxTracing micrometerOutboxTracing(Tracer tracer, Propagator propagator) {
            return new MicrometerOutboxTracing(tracer, propagator);
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(MeterRegistry.class)
    static class MetricsConfiguration {

        @Bean
        @ConditionalOnMissingBean
        @ConditionalOnBean(MeterRegistry.class)
        OutboxMetrics outboxMetrics(MeterRegistry registry, Outbox outbox) {
            return new OutboxMetrics(registry, outbox);
        }
    }
}
