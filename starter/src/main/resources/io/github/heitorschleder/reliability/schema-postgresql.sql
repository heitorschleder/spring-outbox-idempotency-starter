-- Tables used by spring-outbox-idempotency-starter (PostgreSQL). Safe to run more than once.
-- Recommended: copy this file into your own migrations instead of reliability.jdbc.initialize-schema=always.

CREATE TABLE IF NOT EXISTS idempotency_record (
    scope           TEXT        NOT NULL,
    key             TEXT        NOT NULL,
    request_hash    TEXT        NOT NULL,
    status          TEXT        NOT NULL CHECK (status IN ('IN_PROGRESS', 'DONE')),
    response_status INT,
    -- TEXT, not JSONB: jsonb reorders keys, and a replay must be byte-identical to the first response.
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
    last_error   TEXT,
    -- W3C traceparent of the transaction that queued the message (NULL when it was not traced).
    trace_parent TEXT
);

-- Added in 0.2.0; a no-op on tables created by this file.
ALTER TABLE outbox_message ADD COLUMN IF NOT EXISTS trace_parent TEXT;

CREATE INDEX IF NOT EXISTS outbox_message_unpublished ON outbox_message (id) WHERE published_at IS NULL;

CREATE TABLE IF NOT EXISTS inbox_message (
    consumer    TEXT        NOT NULL,
    message_id  TEXT        NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, message_id)
);
