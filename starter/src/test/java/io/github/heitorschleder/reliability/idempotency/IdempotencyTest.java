package io.github.heitorschleder.reliability.idempotency;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.heitorschleder.reliability.PostgresTestSupport;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

class IdempotencyTest {

    DataSource dataSource;
    JdbcTemplate jdbc;
    Idempotency idempotency;
    AtomicInteger runs = new AtomicInteger();

    @BeforeEach
    void setUp() {
        dataSource = PostgresTestSupport.freshDatabaseWithSchema();
        jdbc = new JdbcTemplate(dataSource);
        var tx = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
        idempotency = new Idempotency(new IdempotencyStore(JdbcClient.create(dataSource)), tx, new ObjectMapper(), 255);
    }

    IdempotentResponse call(String scope, String key, String fingerprint, Object body) {
        return idempotency.execute(scope, key, fingerprint, () -> {
            runs.incrementAndGet();
            return new IdempotentResult(201, body);
        });
    }

    @Test
    void firstCallRunsWorkAndStoresResponse() {
        IdempotentResponse response = call("default", "k1", "h1", Map.of("id", 7));

        assertThat(response.status()).isEqualTo(201);
        assertThat(response.body()).isEqualTo("{\"id\":7}");
        assertThat(response.replayed()).isFalse();
        assertThat(jdbc.queryForObject("SELECT status FROM idempotency_record WHERE key = 'k1'", String.class))
                .isEqualTo("DONE");
    }

    @Test
    void replayReturnsExactFirstBody() {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("z", 1);
        body.put("a", 2);
        IdempotentResponse first = call("default", "k1", "h1", body);
        IdempotentResponse second = call("default", "k1", "h1", Map.of("other", true));

        assertThat(first.body()).isEqualTo("{\"z\":1,\"a\":2}");
        assertThat(second.body()).isEqualTo(first.body());
        assertThat(second.status()).isEqualTo(201);
        assertThat(second.replayed()).isTrue();
        assertThat(runs).hasValue(1);
    }

    @Test
    void differentRequestSameKeyConflicts() {
        call("default", "k1", "h1", Map.of());

        assertThatThrownBy(() -> call("default", "k1", "h2", Map.of()))
                .isInstanceOf(IdempotencyKeyConflictException.class)
                .satisfies(e -> assertThat(((IdempotencyException) e).status()).isEqualTo(409));
        assertThat(runs).hasValue(1);
    }

    @Test
    void parallelDuplicatesRunWorkOnce() throws Exception {
        int threads = 10;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<IdempotentResponse>> futures = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                start.await();
                return idempotency.execute("default", "same", "h1", () -> {
                    runs.incrementAndGet();
                    sleep(200);
                    return new IdempotentResult(201, Map.of("order", "o-1"));
                });
            }));
        }
        start.countDown();
        List<IdempotentResponse> responses = new ArrayList<>();
        for (Future<IdempotentResponse> future : futures) {
            responses.add(future.get());
        }
        pool.shutdown();

        assertThat(runs).hasValue(1);
        assertThat(responses).extracting(IdempotentResponse::status).containsOnly(201);
        assertThat(responses).extracting(IdempotentResponse::body).containsOnly("{\"order\":\"o-1\"}");
        assertThat(responses).filteredOn(IdempotentResponse::replayed).hasSize(threads - 1);
    }

    @Test
    void failedWorkLeavesNoRecord() {
        assertThatThrownBy(() -> idempotency.execute("default", "k1", "h1", () -> {
            throw new IllegalStateException("insufficient stock");
        })).isInstanceOf(IllegalStateException.class).hasMessage("insufficient stock");

        assertThat(jdbc.queryForObject("SELECT count(*) FROM idempotency_record", Integer.class)).isZero();
        call("default", "k1", "h1", Map.of());
        assertThat(runs).hasValue(1);
    }

    @Test
    void scopesAreIndependent() {
        call("tenant-a", "k1", "h1", Map.of());
        IdempotentResponse other = call("tenant-b", "k1", "h1", Map.of());

        assertThat(other.replayed()).isFalse();
        assertThat(runs).hasValue(2);
    }

    @Test
    void rejectsBlankAndTooLongKeys() {
        for (String bad : new String[] {null, "", " ", "x".repeat(256)}) {
            assertThatThrownBy(() -> call("default", bad, "h1", Map.of()))
                    .isInstanceOf(InvalidIdempotencyKeyException.class)
                    .satisfies(e -> assertThat(((IdempotencyException) e).status()).isEqualTo(400));
        }
        assertThat(call("default", "x".repeat(255), "h1", Map.of()).status()).isEqualTo(201);
        assertThat(runs).hasValue(1);
    }

    @Test
    void fingerprintIgnoresMapKeyOrder() {
        Map<String, Object> forward = new LinkedHashMap<>();
        forward.put("amount", 100);
        forward.put("currency", "BRL");
        Map<String, Object> reverse = new LinkedHashMap<>();
        reverse.put("currency", "BRL");
        reverse.put("amount", 100);

        String hash = idempotency.fingerprint("POST /orders", forward);
        assertThat(hash).hasSize(64).isEqualTo(idempotency.fingerprint("POST /orders", reverse));
        assertThat(idempotency.fingerprint("POST /refunds", forward)).isNotEqualTo(hash);
        assertThat(idempotency.fingerprint("POST /orders", Map.of("amount", 101, "currency", "BRL"))).isNotEqualTo(hash);
    }

    @Test
    void fingerprintIgnoresKeyOrderOfJsonTrees() throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        var forward = mapper.readTree("{\"amount\":100,\"payer\":{\"name\":\"Ana\",\"doc\":\"1\"}}");
        var reverse = mapper.readTree("{\"payer\":{\"doc\":\"1\",\"name\":\"Ana\"},\"amount\":100}");

        assertThat(idempotency.fingerprint("POST /orders", forward)).isEqualTo(idempotency.fingerprint("POST /orders", reverse));
    }

    static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
