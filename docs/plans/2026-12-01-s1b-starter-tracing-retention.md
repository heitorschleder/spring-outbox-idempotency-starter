# S1b — Starter: trace context on outbox rows, opt-in retention — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Give `spring-outbox-idempotency-starter` what vintem's payments service needs to adopt it in S1c: the request's
W3C `traceparent` stored on each outbox row and continued by the relay, retention that is off unless configured, and
Kafka header names that vintem's consumers already use.

**Architecture:** A new `OutboxTracing` hook (capture on `Outbox.append`, wrap the send in `OutboxRelay`) with a
no-op default and a Micrometer Tracing implementation auto-configured when a `Tracer` and `Propagator` exist. The
trace value lives in a new nullable `outbox_message.trace_parent` column. Retention per table becomes optional (unset =
keep forever) and the cutoff is computed from a `Clock` so apps can test it with a fixed clock.

**Tech Stack:** Java 21, Spring Boot 3.5.16, Micrometer Tracing 1.5 (compileOnly; tests use the OTel bridge and
`opentelemetry-sdk-testing`), Postgres 16 via Testcontainers.

**Spec:** backlog item S1b in `docs/superpowers/plans/2026-11-29-roadmap-backlog.md`; vintem code it must match:
`vintem/services/payments/src/main/java/dev/vintem/payments/outbox/{TraceParent,OutboxRelay,OutboxRepository}.java`.

## What vintem needs (read 2026-12-01)

| vintem today | starter 0.1.0 | S1b |
|---|---|---|
| `outbox_event.trace_parent` = W3C traceparent of the request; relay opens span `outbox.publish` continuing it (tags `event.type`, `event.id`), Kafka producer span hangs off it | no trace context | `OutboxTracing` hook + `MicrometerOutboxTracing`; column `trace_parent` |
| keeps idempotency and outbox rows forever (P9 later: 24 h) | cleanup on by default (24 h / 7 d / 7 d) and always touches all three tables (vintem has no inbox table) | each retention optional, default unset → nothing deleted; `Clock`-based cutoff |
| Kafka headers `event-id`, `event-type` | `message-id`, `message-type` fixed | header names configurable, defaults unchanged |
| idempotency rows linked to payment operations, completed asynchronously | scope/key only | **out of scope**: S1c keeps vintem's own idempotency store (record in ADR) |

## Global Constraints

- Java 21 toolchain, Spring Boot 3.x, Gradle Kotlin DSL, Postgres 16.
- Version becomes `0.2.0-SNAPSHOT`; no publishing (only `publishToMavenLocal`).
- Public text in English; `docs/how-it-works.pt-BR.md` in Portuguese.
- Every commit ends with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Apps without Micrometer Tracing must behave exactly as before apart from the retention default.

## Review Focus

- App with Micrometer Tracing on the classpath but tracing disabled (Boot's `NoopTracerAutoConfiguration`) → rows get `NULL`, relay works, no exception.
- Send fails inside the traced wrapper → span ends with the error, message marked failed, batch stops (same as untraced).
- `retention: 0s` or negative → startup fails with a clear message, not a cleanup that deletes everything.
- Only some retentions set (vintem: no `inbox_message` table) → cleanup never queries the unset tables.
- Existing database created by 0.1.0 schema without `trace_parent` → `initialize-schema=always` adds the column (`ADD COLUMN IF NOT EXISTS`); README tells migration owners to add it.

---

### Task 1: Trace context hook on the outbox

**Files:**
- Create: `starter/src/main/java/io/github/heitorschleder/reliability/outbox/OutboxTracing.java`
- Create: `starter/src/main/java/io/github/heitorschleder/reliability/outbox/tracing/MicrometerOutboxTracing.java`
- Modify: `Outbox.java`, `OutboxRelay.java`, `OutboxRepository.java`, `PendingMessage.java`, `schema-postgresql.sql`, `ReliabilityAutoConfiguration.java`, `ReliabilityProperties.java`, `starter/build.gradle.kts`
- Test: `outbox/tracing/MicrometerOutboxTracingTest.java`, `autoconfigure/OutboxTracingAutoConfigurationTest.java`, existing outbox tests updated for the new `PendingMessage` component

**Interfaces:**
- `public interface OutboxTracing { OutboxTracing NONE; @Nullable String capture(); void send(PendingMessage message, OutboxSender sender) throws Exception; }` — `send` must call `sender.send(message)` once and rethrow its failure.
- `PendingMessage` gains a last component `String traceParent` (nullable).
- `new Outbox(JdbcClient, ObjectMapper, OutboxTracing)`; the two-arg constructor delegates with `NONE`.
- `new OutboxRelay(JdbcClient, OutboxSender, TransactionTemplate, ObjectMapper, int, Observer, OutboxTracing)`; the six-arg one delegates with `NONE`.
- `new MicrometerOutboxTracing(Tracer, Propagator)`: `capture()` injects the current span into a map and returns `carrier.get("traceparent")` (null without a current span); `send` builds a span with `propagator.extract(Map.of("traceparent", v), Map::get)` (or `tracer.spanBuilder().setNoParent()` when null), name `outbox.publish`, tags `message.type`, `message.id`, puts it in scope around the send, `span.error(e)` on failure, always `end()`.
- Property `reliability.outbox.tracing.enabled` (default `true`).

- [ ] **Step 1: Failing tests.** `MicrometerOutboxTracingTest` with a real OTel SDK (`SdkTracerProvider` + `InMemorySpanExporter` + `SimpleSpanProcessor`, `OtelTracer`, `OtelPropagator` with W3C propagator), Postgres via `PostgresTestSupport`:
  - `storesTheCallersTraceParentAndContinuesIt`: inside span `request`, `outbox.append(...)` in a transaction; then `relay.publishBatch()` with a sender recording `tracer.currentSpan()`; assert the row's `trace_parent` starts with `00-<request traceId>-`, the exported `outbox.publish` span has the request's trace id, parent span id = request span id, attributes `message.type`/`message.id`, and the sender saw that span as current.
  - `startsANewTraceWithoutStoredContext`: append outside any span → `trace_parent IS NULL`; relay span has no parent.
  - `recordsTheFailureOnTheSpan`: sender throws → span status ERROR, message `attempts = 1`, `publishBatch()` returns 0.
  - `OutboxTracingAutoConfigurationTest` (`ApplicationContextRunner` with the actuator tracing auto-configs + `ReliabilityAutoConfiguration`): with OTel bridge → `OutboxTracing` bean is `MicrometerOutboxTracing`; with `reliability.outbox.tracing.enabled=false` → no `OutboxTracing` bean and `Outbox` still works; with `FilteredClassLoader(Tracer.class)` → no bean.
- [ ] **Step 2:** `./gradlew :starter:test --tests '*Tracing*'` → compile failure / FAIL.
- [ ] **Step 3: Implement.** Schema: `trace_parent TEXT` in `CREATE TABLE` plus `ALTER TABLE outbox_message ADD COLUMN IF NOT EXISTS trace_parent TEXT;`. Repository inserts/reads the column. Auto-config: nested `TracingConfiguration` `@ConditionalOnClass(name = "io.micrometer.tracing.Tracer")`, `@ConditionalOnProperty("reliability.outbox.tracing.enabled", matchIfMissing = true)`, bean `@ConditionalOnBean({Tracer.class, Propagator.class})`; add `afterName` for `MicrometerTracingAutoConfiguration`, `BraveAutoConfiguration`, `OpenTelemetryTracingAutoConfiguration`, `NoopTracerAutoConfiguration` (package `org.springframework.boot.actuate.autoconfigure.tracing`). `outbox` and `outboxRelay` beans take `ObjectProvider<OutboxTracing>` defaulting to `NONE`. Gradle: `compileOnly("io.micrometer:micrometer-tracing")`; tests add `micrometer-tracing-bridge-otel`, `opentelemetry-sdk-testing`, `spring-boot-actuator-autoconfigure`.
- [ ] **Step 4:** `./gradlew :starter:test` → all green.
- [ ] **Step 5:** commit `feat: carry the caller's trace context through the outbox`.

### Task 2: Retention off unless configured, cutoff from a Clock

**Files:**
- Modify: `cleanup/RetentionCleanup.java`, `ReliabilityProperties.java`, `ReliabilityAutoConfiguration.java`, `sample/src/main/resources/application.yml`
- Test: `cleanup/RetentionCleanupTest.java`, `autoconfigure/RetentionAutoConfigurationTest.java`

**Interfaces:**
- `new RetentionCleanup(JdbcClient jdbc, Clock clock, @Nullable Duration idempotency, @Nullable Duration outbox, @Nullable Duration inbox)`; null = keep that table forever and never query it; zero/negative → `IllegalArgumentException("<table> retention must be positive")`. Cutoff `clock.instant().minus(retention)` bound as `OffsetDateTime` UTC. `boolean hasWork()` = any retention set. `Result` unchanged.
- Properties: `reliability.{idempotency,outbox,inbox}.retention` default `null`.
- Auto-config: cleanup bean when `reliability.cleanup.enabled` (default true); clock = `ObjectProvider<Clock>.getIfAvailable(Clock::systemUTC)`; scheduler adds the cleanup job only when `hasWork()`.

- [ ] **Step 1: Failing tests.** Rows inserted with absolute timestamps; `Clock.fixed(2026-12-01T12:00Z)`:
  - `deletesOnlyRowsOlderThanTheirRetention` (24 h / 7 d / 7 d, cutoff ±1 h either side).
  - `keepsEverythingWhenNoRetentionIsSet` → `Result(0,0,0)`, all rows remain.
  - `skipsTablesWithoutRetention`: drop `inbox_message`, set idempotency+outbox only → runs without error.
  - `keepsUnpublishedOutboxRowsForever` (kept).
  - `rejectsNonPositiveRetention` for `Duration.ZERO` and `-1s`.
  - `RetentionAutoConfigurationTest`: default properties → scheduler has no cleanup job (expose `List<String> jobNames()` on `ReliabilityScheduler`); with `reliability.outbox.retention=24h` → job present; a `Clock` bean is used.
- [ ] **Step 2:** run → FAIL.
- [ ] **Step 3:** implement; sample `application.yml` sets `reliability.idempotency.retention: 24h`, `outbox.retention: 7d`, `inbox.retention: 7d` so the sample keeps its behaviour.
- [ ] **Step 4:** `./gradlew build` → green.
- [ ] **Step 5:** commit `feat: retention is opt-in per table and uses a Clock`.

### Task 3: Configurable Kafka header names

**Files:** `outbox/kafka/KafkaOutboxSender.java`, `ReliabilityProperties.java`, `ReliabilityAutoConfiguration.java`; test `KafkaOutboxSenderTest.java`.

**Interfaces:** `new KafkaOutboxSender(KafkaTemplate<String,String>, Duration, String messageIdHeader, String messageTypeHeader)`; old constructor uses `message-id`/`message-type`. Properties `reliability.outbox.kafka.message-id-header`, `reliability.outbox.kafka.message-type-header`.

- [ ] **Step 1:** failing test `usesConfiguredHeaderNames` (`event-id`/`event-type` on the received record, no `message-id`).
- [ ] **Step 2:** run → FAIL. **Step 3:** implement. **Step 4:** green.
- [ ] **Step 5:** commit `feat: configurable Kafka header names for the message id and type`.

### Task 4: Docs and version

- ADR `docs/adr/0004-trace-context-and-opt-in-retention.md` (column vs header, W3C only, default-off retention reverses part of S1's 24 h default, idempotency linking left to vintem).
- README: "Tracing", updated retention table, "Upgrading from 0.1.0" (`ALTER TABLE outbox_message ADD COLUMN trace_parent TEXT`, retention now opt-in, `PendingMessage` has a new component). pt-BR guide: same in Portuguese.
- `build.gradle.kts` version `0.2.0-SNAPSHOT`; sample migration adds the column.
- `./gradlew build` and `docker compose up --build` on the sample (duplicate POST replay, event delivered), then `down`.
- Commit `docs: tracing, opt-in retention, upgrade notes; 0.2.0-SNAPSHOT`.
