# S1 — spring-outbox-idempotency-starter Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A Spring Boot starter that gives any Postgres-backed service three reliability tools extracted from
vintem's payments service: idempotent request handling, a transactional outbox relayed to Kafka, and an inbox
that drops duplicate deliveries.

**Architecture:** One `java-library` module (`starter/`) with plain JDBC (`JdbcClient`) and a Spring Boot
auto-configuration, plus a `sample/` order service that uses it end to end (`docker compose up`). No AOP and
no annotations: callers invoke `Idempotency.execute(...)`, `Outbox.append(...)` and `Inbox.firstDelivery(...)`
inside their own transactions, so the guarantees are visible in the calling code. The relay and the cleanup
run on the starter's own single-thread scheduler (a `SmartLifecycle`), so the app does not need
`@EnableScheduling`.

**Tech Stack:** Java 21 toolchain, Spring Boot 3.5.16 (BOM via `io.spring.dependency-management` 1.1.7),
Gradle 9.5.1 Kotlin DSL, Postgres 16, spring-kafka, Micrometer (optional), JUnit 5 + Testcontainers
(`postgres:16-alpine`, `apache/kafka:3.9.1`).

**Spec:** `docs/superpowers/specs/2026-11-29-portfolio-roadmap-design.md` (satellite "Spring starter de
outbox/idempotência"); backlog item S1 in `docs/superpowers/plans/2026-11-29-roadmap-backlog.md`.
Source of the extraction: `vintem` `services/payments/.../idempotency/IdempotencyStore.java`,
`.../outbox/OutboxRelay.java`, `OutboxRepository.java`, `OutboxMetrics.java`, ADR 0003 and 0005.

## Global Constraints

- Repo `heitorschleder/spring-outbox-idempotency-starter`, **private**, created from `repo-template`.
- Maven coordinates `io.github.heitorschleder:spring-outbox-idempotency-starter:0.1.0-SNAPSHOT`;
  base package `io.github.heitorschleder.reliability`. `maven-publish` configured for `publishToMavenLocal`
  only — never publish to a remote repository.
- Configuration prefix `reliability.*`.
- Postgres only (uses `ON CONFLICT`, `FOR UPDATE SKIP LOCKED`); README says so.
- Public text in English; `docs/how-it-works.pt-BR.md` in Portuguese.
- README ends with "Built with AI under the direction and review of Heitor Schleder."
- Every commit ends with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- No brand names of reference companies.

## Review Focus

1. Same `Idempotency-Key` sent by 10 threads at once → the work runs once, all 10 get the same status and
   body (Task 2, `parallelDuplicatesRunWorkOnce`).
2. Kafka unreachable → `append` keeps working, rows stay unpublished with `attempts`/`last_error`, and once
   Kafka is back they go out in insertion order (Task 4, `failureStopsBatchAndRetriesInOrder`).
3. Two relay instances (two app replicas) → every message sent exactly once by the relays
   (Task 4, `concurrentRelaysSendEachMessageOnce`).
4. Replay must be byte-identical to the first response, including key order → body stored as `TEXT`, not
   `jsonb` (jsonb reorders keys) (Task 2, `replayReturnsExactFirstBody`).
5. Same request with map keys in a different order must not be a conflict → fingerprint serializes with
   `ORDER_MAP_ENTRIES_BY_KEYS` (Task 2, `fingerprintIgnoresMapKeyOrder`).

---

## File Structure

```
settings.gradle.kts, build.gradle.kts (root: nothing but common config), gradle/wrapper/* (copied from vintem)
.github/workflows/ci.yml                     ./gradlew build on temurin 21
starter/build.gradle.kts
starter/src/main/resources/io/github/heitorschleder/reliability/schema-postgresql.sql
starter/src/main/resources/META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports
starter/src/main/java/io/github/heitorschleder/reliability/
  autoconfigure/ReliabilityAutoConfiguration.java   all beans, conditions
  autoconfigure/ReliabilityProperties.java          @ConfigurationProperties("reliability")
  autoconfigure/ReliabilityScheduler.java           SmartLifecycle owning a single-thread ScheduledExecutorService
  idempotency/Idempotency.java                      high-level template
  idempotency/IdempotencyStore.java                 low-level claim/complete/release (split transactions)
  idempotency/IdempotentResult.java, IdempotentResponse.java, Claim.java
  idempotency/IdempotencyException.java (+ KeyConflict, InProgress, InvalidKey subclasses)
  idempotency/web/IdempotencyProblemHandler.java    @RestControllerAdvice → ProblemDetail
  outbox/Outbox.java, OutboxMessage.java, PendingMessage.java, OutboxSender.java
  outbox/OutboxRelay.java, OutboxRepository.java (package-private), OutboxMetrics.java
  outbox/kafka/KafkaOutboxSender.java
  inbox/Inbox.java
  cleanup/RetentionCleanup.java
starter/src/test/java/.../PostgresTestSupport.java  shared static container + DataSource
sample/ (Spring Boot app, Flyway, Dockerfile), compose.yaml
docs/adr/0001-*.md … , docs/how-it-works.pt-BR.md, README.md
```

Schema (`schema-postgresql.sql`, idempotent with `IF NOT EXISTS`):

```sql
CREATE TABLE IF NOT EXISTS idempotency_record (
    scope           TEXT        NOT NULL,
    key             TEXT        NOT NULL,
    request_hash    TEXT        NOT NULL,
    status          TEXT        NOT NULL CHECK (status IN ('IN_PROGRESS', 'DONE')),
    response_status INT,
    response_body   TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (scope, key)
);
CREATE TABLE IF NOT EXISTS outbox_message (
    id           BIGSERIAL PRIMARY KEY,
    message_id   UUID        NOT NULL UNIQUE,
    topic        TEXT        NOT NULL,
    message_key  TEXT,
    type         TEXT        NOT NULL,
    payload      TEXT        NOT NULL,
    headers      JSONB       NOT NULL DEFAULT '{}',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ,
    attempts     INT         NOT NULL DEFAULT 0,
    last_error   TEXT
);
CREATE INDEX IF NOT EXISTS outbox_message_unpublished ON outbox_message (id) WHERE published_at IS NULL;
CREATE TABLE IF NOT EXISTS inbox_message (
    consumer    TEXT        NOT NULL,
    message_id  TEXT        NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, message_id)
);
```

Properties (`ReliabilityProperties`, defaults in parentheses):
`reliability.jdbc.initialize-schema` (`never`, Boot `DatabaseInitializationMode`),
`reliability.idempotency.retention` (`24h`), `reliability.idempotency.max-key-length` (`255`),
`reliability.idempotency.web.problem-details` (`true`),
`reliability.outbox.relay.enabled` (`true`), `.interval` (`500ms`), `.batch-size` (`100`), `.send-timeout` (`10s`),
`reliability.outbox.retention` (`7d`), `reliability.inbox.retention` (`7d`), `reliability.cleanup.interval` (`1h`).

---

### Task 1: Repo scaffold, schema and auto-configuration skeleton

**Files:** create the root Gradle files, wrapper, CI, `starter/build.gradle.kts`, schema SQL, imports file,
`ReliabilityAutoConfiguration`, `ReliabilityProperties`, `PostgresTestSupport`;
Test: `starter/src/test/java/.../autoconfigure/SchemaInitializationTest.java`

**Interfaces — Produces:** `ReliabilityProperties` (records/nested classes per the property list);
`ReliabilityAutoConfiguration` annotated `@AutoConfiguration(after = {DataSourceAutoConfiguration.class,
JdbcClientAutoConfiguration.class, KafkaAutoConfiguration.class})`, `@ConditionalOnBean(DataSource.class)`;
bean `ReliabilitySchemaInitializer extends DataSourceScriptDatabaseInitializer` using the schema resource and
`initialize-schema` mode. `PostgresTestSupport.dataSource()` returns a `DataSource` on a static
`postgres:16-alpine` container and `PostgresTestSupport.reset()` truncates the three tables.

- [ ] Step 1: `gh repo create heitorschleder/spring-outbox-idempotency-starter --private --template heitorschleder/repo-template --clone` from `~/projects/portfolio`; branch `s1-outbox-idempotency-starter`.
- [ ] Step 2: Write `SchemaInitializationTest` with `ApplicationContextRunner` (auto-configs: DataSource, JdbcClient, Reliability):
  `alwaysCreatesTables` — with `reliability.jdbc.initialize-schema=always`, `information_schema.tables` contains `idempotency_record`, `outbox_message`, `inbox_message`; running the context twice does not fail.
  `neverIsTheDefault` — on a fresh database with no property, none of the tables exist.
  `backsOffWithoutDataSource` — no DataSource → no `Idempotency`/`Outbox` beans, context starts.
- [ ] Step 3: Run `./gradlew :starter:test` → fails (classes missing).
- [ ] Step 4: Implement the files above. `starter` dependencies: `api` spring-boot-autoconfigure, spring-boot-starter-jdbc, jackson-databind; `compileOnly` + `testImplementation` spring-kafka, spring-webmvc, micrometer-core; `runtimeOnly` postgresql (test); `annotationProcessor` spring-boot-configuration-processor.
- [ ] Step 5: Tests pass; CI file replaced with the vintem Java workflow. Commit.

### Task 2: Idempotency store and template

**Files:** `idempotency/*` (not `web/`); Test: `IdempotencyTest.java`, `IdempotencyStoreTest.java`

**Interfaces — Produces:**
- `record IdempotentResult(int status, Object body)`
- `record IdempotentResponse(int status, String body, boolean replayed)`
- `sealed interface Claim { record New(); record Replay(IdempotentResponse response); record InProgress() }`
- `IdempotencyStore`: `Claim claim(String scope, String key, String requestHash)` (INSERT … ON CONFLICT DO
  NOTHING, then SELECT; hash mismatch → `IdempotencyKeyConflictException`), `IdempotentResponse complete(String scope,
  String key, int status, String body)`, `void release(String scope, String key)`. All run in the caller's transaction.
- `Idempotency`: `String fingerprint(String operation, Object request)` (SHA-256 hex of `operation + "\n" + json`,
  mapper copy with `SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS`);
  `IdempotentResponse execute(String scope, String key, String fingerprint, Supplier<IdempotentResult> work)` —
  validates key, then in a `TransactionTemplate` (joins an outer transaction): New → run work, serialize body
  with the app's `ObjectMapper`, `complete`; Replay → return it; InProgress → `IdempotencyInProgressException`.
  An exception from `work` propagates and rolls the claim back.
- Exceptions: abstract `IdempotencyException extends RuntimeException` with `int status()` and `String type()`;
  `IdempotencyKeyConflictException` (409, `idempotency-key-conflict`), `IdempotencyInProgressException`
  (409, `idempotency-in-progress`), `InvalidIdempotencyKeyException` (400, `invalid-idempotency-key`).

- [ ] Step 1: Write tests (Postgres container, `initialize-schema=always`):
  `firstCallRunsWorkAndStoresResponse` — status 201, `replayed=false`, row `DONE`.
  `replayReturnsExactFirstBody` — body `Map` built as `LinkedHashMap` `{"z":1,"a":2}`; second call returns body string equal to the first (`{"z":1,"a":2}`), `replayed=true`, work counter stays 1.
  `differentRequestSameKeyConflicts` — `IdempotencyKeyConflictException`, `status()==409`.
  `parallelDuplicatesRunWorkOnce` — 10 threads on a `CountDownLatch`, same key, work sleeps 200 ms: counter == 1, all 10 responses same status/body, exactly 9 `replayed`.
  `failedWorkLeavesNoRecord` — work throws `IllegalStateException`; it propagates; table empty; retry runs work.
  `scopesAreIndependent` — same key in scope `a` and `b` both run work.
  `rejectsBlankAndTooLongKeys` — `null`, `" "`, 256 chars → `InvalidIdempotencyKeyException`; 255 chars ok.
  `fingerprintIgnoresMapKeyOrder` — `Map.of` vs `LinkedHashMap` with reversed insertion give the same hash; different operation gives another.
  `IdempotencyStoreTest.inProgressClaimIsReported` — claim New in committed tx without complete; a second claim returns `InProgress`; `execute` throws `IdempotencyInProgressException`.
- [ ] Step 2: run → fail. Step 3: implement. Step 4: run → pass. Step 5: commit.

### Task 3: ProblemDetail mapping and response helper

**Files:** `idempotency/web/IdempotencyProblemHandler.java`, `idempotency/web/IdempotentResponses.java`;
Test: `IdempotencyProblemHandlerTest.java` (MockMvc standalone with a tiny test controller)

**Interfaces — Produces:** `static ResponseEntity<String> IdempotentResponses.toResponseEntity(IdempotentResponse r)`
— status, body, `Content-Type: application/json`, header `Idempotent-Replayed: true` only when replayed. It lives
in `web/` because spring-web is `compileOnly`; the core stays usable without it. Handler bean registered only for servlet web apps and when
`reliability.idempotency.web.problem-details=true`; maps `IdempotencyException` → `ProblemDetail`
with `status()`, `type = URI "urn:problem:" + type()`, title, detail = message.

- [ ] Step 1: Tests: `conflictBecomes409Problem` (JSON `type` = `urn:problem:idempotency-key-conflict`), `invalidKeyBecomes400`, `replayedResponseHasHeader`, `firstResponseHasNoHeader`, context-runner test `handlerAbsentWhenDisabled`.
- [ ] Steps 2–5: fail, implement, pass, commit.

### Task 4: Outbox, relay, Kafka sender, metrics

**Files:** `outbox/*`, `outbox/kafka/KafkaOutboxSender.java`, `autoconfigure/ReliabilityScheduler.java`;
Tests: `OutboxTest.java`, `OutboxRelayTest.java` (fake sender), `KafkaOutboxSenderTest.java` (Kafka container)

**Interfaces — Produces:**
- `record OutboxMessage(String topic, String key, String type, String payload, Map<String,String> headers)` — topic/type/payload required.
- `Outbox`: `UUID append(OutboxMessage message)`; `UUID append(String topic, String key, String type, Object payload)` (serializes with the app's `ObjectMapper`). Throws `IllegalStateException("Outbox.append must run inside a transaction")` when `TransactionSynchronizationManager.isActualTransactionActive()` is false.
- `record PendingMessage(long id, UUID messageId, String topic, String key, String type, String payload, Map<String,String> headers)`
- `interface OutboxSender { void send(PendingMessage message) throws Exception; }` — returns only after the broker acknowledged.
- `OutboxRelay`: `int publishBatch()` (one transaction: lock oldest unpublished `ORDER BY id LIMIT :batch FOR UPDATE SKIP LOCKED`, send each, mark published; first failure → `attempts+1`, `last_error = cause.toString()`, stop the batch); `void drain()` (repeat while a batch comes back full).
- `KafkaOutboxSender(KafkaTemplate<String,String> kafka, Duration timeout)` — `ProducerRecord(topic, key, payload)` with headers `message-id`, `message-type` plus the message headers; waits `get(timeout)`; unwraps `ExecutionException`.
- `OutboxMetrics` (when a `MeterRegistry` bean exists): gauges `reliability.outbox.pending`, `reliability.outbox.oldest.age` (seconds), counter `reliability.outbox.sent` tagged `result=published|failed`.
- `ReliabilityScheduler implements SmartLifecycle`: `scheduleWithFixedDelay` for `relay.drain()` every `interval` (if relay enabled and an `OutboxSender` bean exists) and for the cleanup (Task 6); exceptions logged, never kill the schedule; `stop()` shuts the executor down.
- Auto-config: `KafkaOutboxSender` bean `@ConditionalOnBean(KafkaTemplate.class)` `@ConditionalOnMissingBean(OutboxSender.class)`.

- [ ] Step 1: Tests:
  `appendOutsideTransactionFails`; `appendIsRolledBackWithTransaction` (row count 0 after rollback);
  `relaySendsInInsertionOrder` (fake sender records ids: 1..5 order, all `published_at` set);
  `failureStopsBatchAndRetriesInOrder` (sender fails on message 3 once: first batch sends 1,2; row 3 has `attempts=1`, `last_error` contains the exception; next batch sends 3,4,5);
  `drainEmptiesBacklogLargerThanBatch` (batch-size 10, 25 rows → one `drain()` publishes 25);
  `concurrentRelaysSendEachMessageOnce` (200 rows, two relays drain on two threads; fake sender sleeps 1 ms; every id sent once, total 200);
  `KafkaOutboxSenderTest.deliversWithHeaders` (consumer reads key, payload, `message-id`, `message-type`, custom header);
  `KafkaOutboxSenderTest.unreachableBrokerFailsWithinTimeout` (bootstrap `localhost:1`, `max.block.ms=1000`, timeout 2 s → `send` throws within 5 s);
  `metricsReportBacklog` (SimpleMeterRegistry: 3 pending → gauge 3, after drain 0, counter published 3);
  scheduler context test `relayRunsOnSchedule` (interval 100 ms, append, await published within 5 s) and `relayDisabledByProperty`.
- [ ] Steps 2–5: fail, implement, pass, commit.

### Task 5: Inbox

**Files:** `inbox/Inbox.java`; Test: `InboxTest.java`

**Interfaces — Produces:** `boolean Inbox.firstDelivery(String consumer, String messageId)` — INSERT … ON
CONFLICT DO NOTHING in the caller's transaction (same `IllegalStateException` guard as `Outbox.append`);
`true` only for the first. The sample reads the `message-id` header itself; no Kafka helper.

- [ ] Step 1: Tests: `firstTrueThenFalse`; `rollbackForgetsDelivery` (tx rolled back → next call true);
  `parallelDeliveriesOnlyOneWins` (10 threads → exactly one true); `consumersAreIndependent`; `outsideTransactionFails`.
- [ ] Steps 2–5.

### Task 6: Retention cleanup

**Files:** `cleanup/RetentionCleanup.java`, scheduler wiring; Test: `RetentionCleanupTest.java`

**Interfaces — Produces:** `RetentionCleanup.Result run()` (`record Result(int idempotency, int outbox, int inbox)`)
deleting idempotency rows with `created_at < now() - retention`, outbox rows with
`published_at < now() - retention` (unpublished rows are never deleted), inbox rows with
`received_at < now() - retention`. Uses `Clock`-free SQL with an interval parameter
(`now() - make_interval(secs => :seconds)`).

- [ ] Step 1: Tests (back-date rows with UPDATE): `deletesOnlyExpiredRows` (old/new of each table → counts 1/1/1, new rows remain);
  `keepsUnpublishedOutboxRowsForever` (30-day-old unpublished row survives).
- [ ] Steps 2–5.

### Task 7: Sample service, compose, docs

**Files:** `sample/build.gradle.kts`, `sample/Dockerfile`, `sample/src/main/java/.../sample/{SampleApplication,
OrderController, OrderService, OrderPlacedListener}.java`, `sample/src/main/resources/{application.yml,
db/migration/V1__reliability.sql (copy of the starter schema), V2__orders.sql}`, `compose.yaml`, `README.md`,
`docs/adr/0001-extract-reliability-starter.md`, `0002-schema-ownership.md`, `0003-relay-ordering-and-delivery.md`,
`docs/how-it-works.pt-BR.md`; Test: `sample/src/test/java/.../OrderFlowTest.java` (Postgres + Kafka containers)

**Behavior:** `POST /orders` (`Idempotency-Key` header required, body `{"item": String, "quantity": int>0}`) →
in one transaction insert `orders`, `outbox.append("sample.orders.v1", orderId, "order.placed", order)`,
respond 201 via `Idempotency.execute(scope "default", …)`. `GET /orders/{id}` → order + `notifications` count.
`OrderPlacedListener` (`@KafkaListener` on `sample.orders.v1`, group `sample-notifier`) → in a transaction,
`inbox.firstDelivery("sample-notifier", messageId)` then insert into `order_notification(order_id)` (no
unique constraint on purpose: the inbox is what prevents duplicates). Compose: `postgres:16-alpine`,
`apache/kafka:3.9.1` (KRaft single node), `sample` built from `sample/Dockerfile`, published on
`127.0.0.1:8510`. Flyway owns the schema in the sample (`initialize-schema=never`) — the recommended setup.

- [ ] Step 1: Tests: `samePostTwiceCreatesOneOrderAndOneNotification` (second response replayed with same id, `orders` count 1, eventually exactly 1 notification);
  `redeliveredEventIsIgnored` (re-publish the same Kafka record with the same `message-id` → still 1 notification);
  `missingKeyIs400Problem`.
- [ ] Step 2–4: fail, implement, pass.
- [ ] Step 5: `docker compose up -d --build`, run the README curl commands (POST twice, GET shows `notifications: 1`), `docker compose down -v`.
- [ ] Step 6: README (what, why, install via `publishToMavenLocal` or `includeBuild`, usage snippets for the three tools, properties table, guarantees and limits, Postgres-only, run the sample), ADRs, pt-BR guide. Commit.
