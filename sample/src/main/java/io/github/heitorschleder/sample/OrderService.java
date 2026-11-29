package io.github.heitorschleder.sample;

import io.github.heitorschleder.reliability.idempotency.Idempotency;
import io.github.heitorschleder.reliability.idempotency.IdempotentResponse;
import io.github.heitorschleder.reliability.idempotency.IdempotentResult;
import io.github.heitorschleder.reliability.outbox.Outbox;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

@Service
public class OrderService {

    public static final String TOPIC = "sample.orders.v1";

    /** Single-tenant service: every key lives in one scope. A multi-tenant service passes the tenant id. */
    private static final String SCOPE = "default";

    private final Idempotency idempotency;
    private final Outbox outbox;
    private final JdbcClient jdbc;

    OrderService(Idempotency idempotency, Outbox outbox, JdbcClient jdbc) {
        this.idempotency = idempotency;
        this.outbox = outbox;
        this.jdbc = jdbc;
    }

    /** Inserts the order and queues {@code order.placed} in one transaction, once per idempotency key. */
    public IdempotentResponse place(String idempotencyKey, PlaceOrder request) {
        String fingerprint = idempotency.fingerprint("POST /orders", request);
        return idempotency.execute(SCOPE, idempotencyKey, fingerprint, () -> {
            // Postgres stores microseconds; truncating keeps the response equal to what a later read returns.
            Order order = new Order(UUID.randomUUID(), request.item(), request.quantity(),
                    Instant.now().truncatedTo(ChronoUnit.MICROS));
            jdbc.sql("INSERT INTO orders (id, item, quantity, created_at) VALUES (:id, :item, :quantity, :createdAt)")
                    .param("id", order.id())
                    .param("item", order.item())
                    .param("quantity", order.quantity())
                    .param("createdAt", java.sql.Timestamp.from(order.createdAt()))
                    .update();
            outbox.append(TOPIC, order.id().toString(), "order.placed", order);
            return new IdempotentResult(201, order);
        });
    }

    public Optional<OrderView> find(UUID id) {
        return jdbc.sql("""
                        SELECT o.id, o.item, o.quantity, o.created_at,
                               (SELECT count(*) FROM order_notification n WHERE n.order_id = o.id) AS notifications
                        FROM orders o WHERE o.id = :id
                        """)
                .param("id", id)
                .query((rs, row) -> new OrderView(
                        rs.getObject("id", UUID.class),
                        rs.getString("item"),
                        rs.getInt("quantity"),
                        rs.getTimestamp("created_at").toInstant(),
                        rs.getInt("notifications")))
                .optional();
    }

    /** An order and how many notifications its {@code order.placed} event produced (1 when dedupe works). */
    public record OrderView(UUID id, String item, int quantity, Instant createdAt, int notifications) {}
}
