# spring-outbox-idempotency-starter

A Spring Boot starter for Postgres-backed services that must not do things twice. It covers three cases:
- **Idempotent writes:** a retried `POST` with the same `Idempotency-Key` returns the first response and does not
  run the work again.
- **Transactional outbox:** an event is queued in the same transaction as the change it describes, then relayed to
  Kafka.
- **Inbox:** a consumer drops a redelivered event instead of applying it twice.

It was extracted from the payments service of [vintem](https://github.com/heitorschleder/vintem), where these
three cases decide whether a customer is charged once or twice.

- No annotations and no AOP. You call `Idempotency.execute`, `Outbox.append` and `Inbox.firstDelivery` from your
  own code, so the transaction boundaries are visible where they matter.
- Plain JDBC (`JdbcClient`). No JPA requirement.
- **PostgreSQL only.** It relies on `INSERT … ON CONFLICT` and `SELECT … FOR UPDATE SKIP LOCKED`.

## Install

The artifact is not published to a remote repository. Install it locally:

```bash
./gradlew :starter:publishToMavenLocal
```

```kotlin
repositories { mavenLocal() }
dependencies { implementation("io.github.heitorschleder:spring-outbox-idempotency-starter:0.1.0-SNAPSHOT") }
```

Then create the tables. The recommended way is to copy
[`schema-postgresql.sql`](starter/src/main/resources/io/github/heitorschleder/reliability/schema-postgresql.sql)
into your own Flyway or Liquibase migrations, as the sample does. For a quick start you can set
`reliability.jdbc.initialize-schema=always` instead; the script is safe to run more than once.

## Use

### Idempotent writes

```java
public IdempotentResponse place(String idempotencyKey, PlaceOrder request) {
    String fingerprint = idempotency.fingerprint("POST /orders", request);
    return idempotency.execute(tenantId, idempotencyKey, fingerprint, () -> {
        Order order = orders.insert(request);
        outbox.append("orders.v1", order.id().toString(), "order.placed", order);
        return new IdempotentResult(201, order);
    });
}

// Controller
return IdempotentResponses.toResponseEntity(service.place(idempotencyKey, request));
```

| Situation | Result |
|---|---|
| First request with the key | The work runs. The status and JSON body are stored in the same transaction. |
| Same key, same request | The stored response, byte for byte, with the header `Idempotent-Replayed: true`. The work does not run. |
| Same key, different request | `409`, problem type `urn:problem:idempotency-key-conflict`. |
| Same key sent concurrently | One request runs. The others wait on the row lock, then get the replay. |
| The work throws | Everything rolls back, including the claim, so a retry runs the work again. |
| Missing, blank or too-long key | `400`, problem type `urn:problem:invalid-idempotency-key`. |

The scope (`tenantId` above) keeps the keys of different tenants apart. A single-tenant service passes a constant.
The fingerprint hashes the operation name and the request JSON with map keys sorted.

If the work spans several transactions (for example, it waits for another service and completes later), use
`IdempotencyStore` directly: `claim`, then `complete` or `release`. A request that arrives in between gets
`409 urn:problem:idempotency-in-progress`.

### Outbox

`Outbox.append` must run inside a transaction and throws when there is none. The relay runs on the starter's own
thread, so your application does not need `@EnableScheduling`. It works like this:
- It locks the oldest unpublished rows with `FOR UPDATE SKIP LOCKED`, so several instances can relay at the same
  time without sending a row twice.
- It sends each row and marks it published.
- It stops the batch at the first failure, so a later message from that relay does not overtake an earlier one.

Kafka records carry the headers `message-id` (stable across retries), `message-type`, and any headers you passed.
With Spring Kafka on the classpath and a `KafkaTemplate` bean, the Kafka sender is configured for you. It expects
Spring Boot's default String serializers. To use another broker, define your own `OutboxSender` bean.

Delivery is **at least once**: if the process dies after Kafka acknowledges a message and before the commit, the
message is sent again. Consumers dedupe with the inbox.

`send-timeout` only bounds the wait for the acknowledgement. Before that, `KafkaTemplate.send` can block for the
producer's `max.block.ms` (60 s by default) when the broker is unreachable. During that time the relay holds a
database transaction and row locks. Set the producer timeouts below `send-timeout`, as the sample does:

```yaml
spring.kafka.producer:
  acks: all
  properties:
    enable.idempotence: true
    max.block.ms: 5000
    request.timeout.ms: 5000
    delivery.timeout.ms: 10000
```

### Inbox

```java
@KafkaListener(topics = "orders.v1", groupId = "notifier")
@Transactional
void on(ConsumerRecord<String, String> record) {
    String messageId = new String(record.headers().lastHeader("message-id").value(), UTF_8);
    if (!inbox.firstDelivery("notifier", messageId)) {
        return; // already processed
    }
    notifications.insert(...);
}
```

The "seen" mark and the effect commit together, or neither does.

### Metrics

With Micrometer present, the starter registers:
- `reliability.outbox.pending`: messages not yet sent.
- `reliability.outbox.oldest.age`: age of the oldest unsent message, in seconds.
- `reliability.outbox.sent`, tagged `result=published|failed`.

A rising `oldest.age` means the broker is unreachable or the relay is stuck. Writes keep working meanwhile.

## Guarantees and limits

- **Ordering.** One relay sends messages in insertion order. If several replicas relay (the default, since
  `relay.enabled` is `true` everywhere), two of them can send messages with the same key out of order. For strict
  per-key order, run the relay on one instance (`reliability.outbox.relay.enabled=false` on the others). See
  [ADR 0003](docs/adr/0003-relay-ordering-and-delivery.md).
- **A message that always fails blocks the relay.** Examples: a record over the broker's size limit, a missing
  topic with auto-create off, a denied topic. There is no attempt limit, by design (ADR 0003). Watch
  `reliability.outbox.oldest.age`, then park the row by hand once you have looked at `last_error`:

  ```sql
  SELECT id, type, attempts, last_error FROM outbox_message WHERE published_at IS NULL ORDER BY id LIMIT 5;
  -- After deciding the message can be skipped (keep a copy elsewhere first if you need it):
  UPDATE outbox_message SET published_at = now(), last_error = 'skipped by hand: ' || last_error WHERE id = <id>;
  ```
- **One DataSource, one JDBC transaction manager.** The starter uses the application's `DataSource` and
  `PlatformTransactionManager` beans by type. Its SQL must run in the same transaction as your changes, so the
  transaction manager has to manage that `DataSource` (`DataSourceTransactionManager` or `JpaTransactionManager`).
- **READ COMMITTED.** Concurrent duplicate requests rely on Postgres's default isolation level. Under REPEATABLE
  READ or SERIALIZABLE, the waiting duplicate fails with a serialization error instead of getting the replay.
- **Waiting duplicates hold a connection.** Each one keeps a pooled connection until the first request commits.
  A retry storm against a slow endpoint can use up the pool.
- **Retention is enforced by the cleanup job.** It is not checked on read. A stored response keeps replaying until
  the next cleanup removes it, and forever with `reliability.cleanup.enabled=false`. The same holds for inbox marks.

## Configuration

| Property | Default | Meaning |
|---|---|---|
| `reliability.jdbc.initialize-schema` | `never` | `always` creates the tables at startup |
| `reliability.idempotency.retention` | `24h` | Age after which the cleanup deletes a stored response. A deleted key counts as new |
| `reliability.idempotency.max-key-length` | `255` | Longest accepted key |
| `reliability.idempotency.web.problem-details` | `true` | Map idempotency errors to RFC 9457 responses (servlet apps) |
| `reliability.outbox.relay.enabled` | `true` | Whether this instance relays |
| `reliability.outbox.relay.interval` | `500ms` | Pause between two drains |
| `reliability.outbox.relay.batch-size` | `100` | Rows locked and sent per transaction |
| `reliability.outbox.relay.send-timeout` | `10s` | How long a send waits for the acknowledgement (see the producer timeouts above) |
| `reliability.outbox.retention` | `7d` | How long published rows are kept. Unpublished rows are never deleted |
| `reliability.inbox.retention` | `7d` | Age after which the cleanup forgets a processed message id |
| `reliability.cleanup.enabled` | `true` | Delete expired rows on a schedule |
| `reliability.cleanup.interval` | `1h` | Pause between two cleanups |

## Run the sample

`sample/` is a small order service that uses all three tools. It needs Docker:

```bash
docker compose up --build
```

```bash
# Same request twice: one order, the second response is a replay
curl -i -X POST 127.0.0.1:8510/orders -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-1' -d '{"item":"tea","quantity":2}'
curl -i -X POST 127.0.0.1:8510/orders -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-1' -d '{"item":"tea","quantity":2}'   # Idempotent-Replayed: true

# The order.placed event went through Kafka and was applied once
curl 127.0.0.1:8510/orders/<id>                                      # "notifications": 1

# Same key, different request
curl -i -X POST 127.0.0.1:8510/orders -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-1' -d '{"item":"cake","quantity":1}'  # 409 problem
```

To see the outbox handle an outage, run `docker compose stop kafka` and place an order. The order is saved, and its
message waits in `outbox_message` with `attempts` and `last_error` filled in. After `docker compose start kafka`, the
message goes out and the notification appears.

## Tests

```bash
./gradlew build
```

The integration tests start Postgres 16 and Kafka with Testcontainers, so Docker must be running. They cover:
- concurrent duplicate requests;
- two relays draining at once;
- a failed send followed by an in-order retry;
- redelivered events;
- the full sample flow.

## Decisions

See [`docs/adr/`](docs/adr/). A Portuguese study guide is in [`docs/how-it-works.pt-BR.md`](docs/how-it-works.pt-BR.md).

---

Built with AI under the direction and review of Heitor Schleder.
