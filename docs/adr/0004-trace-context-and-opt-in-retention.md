# 0004 — Trace context on outbox rows, retention off by default

- Status: proposed
- Date: 2026-12-01

## Context and problem

vintem's payments service, which this starter was extracted from, could not adopt 0.1.0:
- Its outbox stores the request's W3C `traceparent` and the relay continues it, so one trace runs from the HTTP
  request through Kafka to the webhook consumer. The starter dropped the trace at the database.
- It keeps idempotency keys and outbox rows forever (a 24 h window is planned). The starter deleted rows after
  24 h / 7 d by default, and its cleanup always queried all three tables, including `inbox_message`, which vintem
  does not have.
- Its consumers read the Kafka headers `event-id` and `event-type`; the starter's names were fixed.

## Decision

- **Tracing hook.** `OutboxTracing` has two methods: `capture()` runs in `Outbox.append` and returns the value
  stored with the row, and `send(message, sender)` wraps the relay's send. The default is `NONE`.
  `MicrometerOutboxTracing` is configured when Micrometer Tracing provides a `Tracer` and a `Propagator`. It stores
  the W3C `traceparent` and sends inside an `outbox.publish` span that continues it, tagged with `message.type`
  and `message.id`.
- **A column, not a header.** The value goes in a new nullable `outbox_message.trace_parent`. Putting it in
  `headers` would forward the request's `traceparent` to Kafka next to the one the instrumented producer writes
  for its own span.
- **The trace reaches consumers only with Spring Kafka observation on** (`spring.kafka.template.observation-enabled`
  and `listener.observation-enabled`, both off by default, both on in vintem). The starter does not switch them on:
  they change the application's own Kafka instrumentation. The README says so.
- **W3C only.** The column holds one `traceparent` string. B3-only setups would need their own `OutboxTracing`.
- **Retention per table, unset by default.** A table without a retention is never queried, and the cleanup job is
  not scheduled when no table has one. This reverses the 24 h / 7 d defaults chosen in S1: deleting data should be
  a decision the application makes, and an upgrade must not start deleting rows an app relied on.
- **Cutoff from a `Clock`.** The cutoff is computed in Java from the application's `Clock` bean (system UTC clock
  otherwise) and passed to the `DELETE`, so retention can be tested with a fixed clock. App and database clocks
  must roughly agree; a skew of seconds does not matter for windows of hours.
- **Header names** are properties, with the old names as defaults.

## Consequences

- Apps that own their schema add one column when they upgrade (README, "Upgrading from 0.1.0").
- `PendingMessage` gained a component, which is a source-incompatible change for code that constructs it. The
  artifact is not published, and the version moves to 0.2.0-SNAPSHOT.
- Not covered: vintem's idempotency records are linked to payment operations and completed by a background job
  after the request returns. The starter's `Idempotency.execute` completes in the request. vintem keeps its own
  idempotency store when it adopts the outbox (S1c).
