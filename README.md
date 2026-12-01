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
dependencies { implementation("io.github.heitorschleder:spring-outbox-idempotency-starter:0.2.0-SNAPSHOT") }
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
If your consumers already read other names, set `reliability.outbox.kafka.message-id-header` and
`message-type-header`.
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

### Tracing

The outbox hands a message from the request thread to the relay through the database, and no trace context travels
that way by itself. When the application has Micrometer Tracing (a `Tracer` and a `Propagator` bean, e.g.
`micrometer-tracing-bridge-otel` with Spring Boot Actuator), the starter:
- stores the W3C `traceparent` of the current span in `outbox_message.trace_parent` when you call `Outbox.append`;
- sends the message inside an `outbox.publish` span (tags `message.type`, `message.id`) that continues it.

Spans created during the send join the request's trace. For the trace to reach the consumer, Spring Kafka has to
create those spans and the `traceparent` record header, which it does only when observation is on (both are off by
default):

```yaml
spring.kafka:
  template.observation-enabled: true   # producer span + traceparent header on each record
  listener.observation-enabled: true   # consumers continue the trace from that header
```

Then one trace shows the request, the outbox hop and the consumer. Without them the trace ends at `outbox.publish`.
Rows queued outside a traced request get `NULL` and start a new trace.
Only W3C propagation is supported (Spring Boot's default). Turn it off with
`reliability.outbox.tracing.enabled=false`, or plug in another implementation by defining an `OutboxTracing` bean. See
[ADR 0004](docs/adr/0004-trace-context-and-opt-in-retention.md).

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
- **Rows are kept forever unless you set a retention.** Each table has its own setting, and the cleanup only
  touches tables that have one. Set `reliability.idempotency.retention=24h` to forget keys after a day (a key
  seen again after that runs the work again), and `reliability.outbox.retention=7d` to prune published messages.
- **Retention is enforced by the cleanup job.** It is not checked on read. A stored response keeps replaying until
  the next cleanup removes it. The same holds for inbox marks. The cutoff uses the application's `Clock` bean if
  there is one (the system clock otherwise), so a fixed clock can drive it in tests.

## Configuration

| Property | Default | Meaning |
|---|---|---|
| `reliability.jdbc.initialize-schema` | `never` | `always` creates the tables at startup |
| `reliability.idempotency.retention` | unset (keep) | Age after which the cleanup deletes a stored response. A deleted key counts as new |
| `reliability.idempotency.max-key-length` | `255` | Longest accepted key |
| `reliability.idempotency.web.problem-details` | `true` | Map idempotency errors to RFC 9457 responses (servlet apps) |
| `reliability.outbox.relay.enabled` | `true` | Whether this instance relays |
| `reliability.outbox.relay.interval` | `500ms` | Pause between two drains |
| `reliability.outbox.relay.batch-size` | `100` | Rows locked and sent per transaction |
| `reliability.outbox.relay.send-timeout` | `10s` | How long a send waits for the acknowledgement (see the producer timeouts above) |
| `reliability.outbox.retention` | unset (keep) | How long published rows are kept. Unpublished rows are never deleted |
| `reliability.outbox.kafka.message-id-header` | `message-id` | Kafka header with the message id |
| `reliability.outbox.kafka.message-type-header` | `message-type` | Kafka header with the message type |
| `reliability.outbox.tracing.enabled` | `true` | Store and continue the caller's trace (needs Micrometer Tracing) |
| `reliability.inbox.retention` | unset (keep) | Age after which the cleanup forgets a processed message id |
| `reliability.cleanup.enabled` | `true` | Delete expired rows on a schedule (only tables with a retention) |
| `reliability.cleanup.interval` | `1h` | Pause between two cleanups |

## Upgrading from 0.1.0

- Add the trace column to your migrations (the sample's `V3__outbox_trace_parent.sql`):
  `ALTER TABLE outbox_message ADD COLUMN trace_parent TEXT;`. With `initialize-schema=always` the starter adds it.
- Retention is now off by default. To keep 0.1.0's behaviour set `reliability.idempotency.retention=24h`,
  `reliability.outbox.retention=7d` and `reliability.inbox.retention=7d`.
- `PendingMessage` has a new last component, `traceParent`. Custom `OutboxSender`s that only read it need no change.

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
- trace context stored on append and continued by the relay (OpenTelemetry SDK, in-memory exporter);
- retention per table against a fixed clock;
- the full sample flow.

## Decisions

See [`docs/adr/`](docs/adr/). A Portuguese study guide is in [`docs/how-it-works.pt-BR.md`](docs/how-it-works.pt-BR.md).

---

Built with AI under the direction and review of Heitor Schleder.
