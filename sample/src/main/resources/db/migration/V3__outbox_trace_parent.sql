-- Starter 0.2.0 stores the W3C traceparent of the transaction that queued each outbox message.
ALTER TABLE outbox_message ADD COLUMN trace_parent TEXT;
