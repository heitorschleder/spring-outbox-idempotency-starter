# 0003 — Relay ordering and at-least-once delivery

- Status: proposed
- Date: 2026-11-29

## Context and problem

The relay moves rows from `outbox_message` to the broker. It has to work when the broker is down and when several
application instances run at once. It also has to keep events about the same entity in order.

## Decision

- Each run locks the oldest unpublished rows (`ORDER BY id … FOR UPDATE SKIP LOCKED`), sends them one by one and
  waits for each acknowledgement. It marks each row published in the same transaction.
- On the first failure the row gets `attempts + 1` and `last_error`, and the batch stops. A later message from this
  relay never overtakes an earlier one.
- A run keeps taking batches while they come back full, so a backlog drains at the broker's speed.
- The relay and the cleanup run on a single daemon thread that the starter owns (a `SmartLifecycle`). They do not
  depend on the application's `@EnableScheduling`.
- `OutboxSender` is the only extension point. The Kafka implementation is configured when a `KafkaTemplate`
  exists. The message key keeps one entity's messages in one partition.

## Consequences

- No message is lost while Postgres is up, however long the broker is down.
- Delivery is at least once. A crash between the acknowledgement and the commit sends the message again. The
  stable `message-id` header and the `Inbox` make that harmless for consumers.
- With several relay instances, each instance keeps order within its own batch. Two instances can interleave
  messages, so ordering is guaranteed per instance, not globally. A system that needs strict ordering per key
  across instances should run one relay (`reliability.outbox.relay.enabled=false` elsewhere), or use log-based
  change data capture.
- One failing message holds up every message behind it from that relay, including other topics. That is the price
  of the ordering guarantee. The `reliability.outbox.oldest.age` metric makes it visible.
- A row lock is held for each message during the send. This is fine at the volumes this starter targets.
