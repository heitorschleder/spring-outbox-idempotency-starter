# 0001 — Explicit calls instead of annotations

- Status: proposed
- Date: 2026-11-29

## Context and problem

The starter packages three patterns from vintem's payments service: idempotent writes, a transactional outbox and
an inbox. Each one is correct only inside a transaction that also holds the business change. A library can expose
them in two ways: annotations backed by AOP (`@Idempotent` on a controller method), or plain method calls.

## Considered options

- **Annotation and aspect.** Less code at the call site. But the transaction boundary becomes invisible. The
  request body has to be read twice to get the fingerprint, and the aspect has to guess the scope (the tenant) and
  how to serialize the response.
- **Explicit calls.** The caller writes `idempotency.execute(scope, key, fingerprint, work)` and
  `outbox.append(...)` inside the work.

## Decision

Explicit calls. `Idempotency.execute` opens a transaction, or joins the caller's. `Outbox.append` and
`Inbox.firstDelivery` refuse to run without a transaction.

## Consequences

- A reviewer can see in one method that the claim, the change and the event commit together.
- Each endpoint has about three more lines.
- There is no hidden behavior to debug. The stack trace goes through code the reader wrote.
