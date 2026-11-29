package io.github.heitorschleder.reliability.idempotency;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.heitorschleder.reliability.PostgresTestSupport;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

class IdempotencyStoreTest {

    @Test
    void inProgressClaimIsReported() {
        DataSource dataSource = PostgresTestSupport.freshDatabaseWithSchema();
        var tx = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
        var store = new IdempotencyStore(JdbcClient.create(dataSource));

        // A caller that splits its work across transactions commits the claim before completing it.
        assertThat(claim(tx, store, "default", "k1", "h1")).isInstanceOf(Claim.New.class);

        assertThat(claim(tx, store, "default", "k1", "h1")).isInstanceOf(Claim.InProgress.class);
        var idempotency = new Idempotency(store, tx, new ObjectMapper(), 255);
        assertThatThrownBy(() -> idempotency.execute("default", "k1", "h1", () -> new IdempotentResult(200, "x")))
                .isInstanceOf(IdempotencyInProgressException.class)
                .satisfies(e -> assertThat(((IdempotencyException) e).status()).isEqualTo(409));

        tx.executeWithoutResult(s -> store.complete("default", "k1", 200, "{\"done\":true}"));
        assertThat(claim(tx, store, "default", "k1", "h1"))
                .isEqualTo(new Claim.Replay(new IdempotentResponse(200, "{\"done\":true}", true)));
    }

    static Claim claim(TransactionTemplate tx, IdempotencyStore store, String scope, String key, String hash) {
        return tx.execute(s -> store.claim(scope, key, hash));
    }

    @Test
    void releaseLetsTheKeyBeUsedAgain() {
        DataSource dataSource = PostgresTestSupport.freshDatabaseWithSchema();
        var tx = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
        var store = new IdempotencyStore(JdbcClient.create(dataSource));

        tx.execute(s -> store.claim("default", "k1", "h1"));
        tx.executeWithoutResult(s -> store.release("default", "k1"));

        assertThat(claim(tx, store, "default", "k1", "h2")).isInstanceOf(Claim.New.class);
    }
}
