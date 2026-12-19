CREATE TABLE product (
    product_id TEXT PRIMARY KEY,
    name       TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE product_revision (
    product_id      TEXT NOT NULL REFERENCES product(product_id),
    revision        TEXT NOT NULL,
    payload_format  TEXT NOT NULL CHECK (payload_format IN ('VENDOR_FRAME','PROTOBUF')),
    wire_encoding   TEXT NOT NULL CHECK (wire_encoding IN ('RAW_BYTES','HEX_TEXT')),
    frame_max_bytes INTEGER NOT NULL,
    plugin_id       TEXT NOT NULL,
    matrix_json     JSONB NOT NULL,
    mapping_json    JSONB NOT NULL,
    status          TEXT NOT NULL CHECK (status IN ('DRAFT','RELEASED')),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (product_id, revision)
);

CREATE TABLE connection_record (
    scope             TEXT NOT NULL,
    endpoint_id       TEXT NOT NULL,
    connection_id     UUID NOT NULL,
    node_id           TEXT NOT NULL,
    boot_id           TEXT NOT NULL,
    epoch             BIGINT NOT NULL,
    connected_at      TIMESTAMPTZ,
    disconnected_at   TIMESTAMPTZ,
    disconnect_reason TEXT,
    estimated         BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (endpoint_id, connection_id)
);

CREATE TABLE session_event_seen (
    event_id      UUID PRIMARY KEY,
    endpoint_id   TEXT NOT NULL,
    connection_id UUID NOT NULL,
    seen_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);