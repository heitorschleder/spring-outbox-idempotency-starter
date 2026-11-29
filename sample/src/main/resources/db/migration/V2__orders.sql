CREATE TABLE orders (
    id         UUID PRIMARY KEY,
    item       TEXT        NOT NULL,
    quantity   INT         NOT NULL CHECK (quantity > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- No unique constraint on order_id on purpose: the inbox is what keeps a redelivered event from adding a row.
CREATE TABLE order_notification (
    id         BIGSERIAL PRIMARY KEY,
    order_id   UUID        NOT NULL REFERENCES orders (id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
