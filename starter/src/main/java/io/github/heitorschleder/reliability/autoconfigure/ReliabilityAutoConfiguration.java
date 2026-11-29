package io.github.heitorschleder.reliability.autoconfigure;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.heitorschleder.reliability.idempotency.Idempotency;
import io.github.heitorschleder.reliability.idempotency.IdempotencyStore;
import io.github.heitorschleder.reliability.idempotency.web.IdempotencyProblemHandler;
import javax.sql.DataSource;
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
        afterName = "org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration")
@ConditionalOnBean(DataSource.class)
@EnableConfigurationProperties(ReliabilityProperties.class)
@Import(DatabaseInitializationDependencyConfigurer.class)
public class ReliabilityAutoConfiguration {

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
}
