CREATE TABLE device (
    endpoint_id      TEXT PRIMARY KEY,
    product_id       TEXT NOT NULL,
    product_revision TEXT NOT NULL,
    scope            TEXT NOT NULL,
    enabled          BOOLEAN NOT NULL DEFAULT TRUE,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
