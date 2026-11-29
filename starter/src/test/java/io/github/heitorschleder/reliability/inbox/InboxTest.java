package io.github.heitorschleder.reliability.inbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.heitorschleder.reliability.PostgresTestSupport;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

class InboxTest {

    TransactionTemplate tx;
    Inbox inbox;

    @BeforeEach
    void setUp() {
        DataSource dataSource = PostgresTestSupport.freshDatabaseWithSchema();
        tx = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
        inbox = new Inbox(JdbcClient.create(dataSource));
    }

    boolean first(String consumer, String messageId) {
        return Boolean.TRUE.equals(tx.execute(s -> inbox.firstDelivery(consumer, messageId)));
    }

    @Test
    void firstTrueThenFalse() {
        assertThat(first("notifier", "m-1")).isTrue();
        assertThat(first("notifier", "m-1")).isFalse();
    }

    @Test
    void rollbackForgetsDelivery() {
        tx.executeWithoutResult(s -> {
            assertThat(inbox.firstDelivery("notifier", "m-1")).isTrue();
            s.setRollbackOnly();
        });

        assertThat(first("notifier", "m-1")).isTrue();
    }

    @Test
    void parallelDeliveriesOnlyOneWins() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(10);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Boolean>> results = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            results.add(pool.submit(() -> {
                start.await();
                return first("notifier", "m-1");
            }));
        }
        start.countDown();
        int winners = 0;
        for (Future<Boolean> result : results) {
            winners += result.get() ? 1 : 0;
        }
        pool.shutdown();

        assertThat(winners).isEqualTo(1);
    }

    @Test
    void consumersAreIndependent() {
        assertThat(first("notifier", "m-1")).isTrue();
        assertThat(first("billing", "m-1")).isTrue();
    }

    @Test
    void outsideTransactionFails() {
        assertThatThrownBy(() -> inbox.firstDelivery("notifier", "m-1"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Inbox.firstDelivery must run inside a transaction");
    }

    @Test
    void rejectsMissingIds() {
        assertThatThrownBy(() -> first("notifier", null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> first(" ", "m-1")).isInstanceOf(IllegalArgumentException.class);
    }
}
