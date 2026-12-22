-- +goose Up
CREATE TABLE events (
    stream_id      uuid        NOT NULL,
    version        int         NOT NULL,
    event_id       uuid        NOT NULL UNIQUE,
    type           text        NOT NULL,
    schema_version smallint    NOT NULL,
    payload        jsonb       NOT NULL,
    metadata       jsonb       NOT NULL,
    recorded_at    timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT events_pkey PRIMARY KEY (stream_id, version)
);

CREATE TABLE payment_view (
    id               uuid        PRIMARY KEY,
    merchant_id      text        NOT NULL,
    status           text        NOT NULL,
    amount_minor     bigint      NOT NULL,
    currency         char(3)     NOT NULL,
    fee_minor        bigint,
    refunded_minor   bigint      NOT NULL DEFAULT 0,
    decline_category text,
    decline_code     text,
    version          int         NOT NULL,
    created_at       timestamptz NOT NULL,
    updated_at       timestamptz NOT NULL
);
CREATE INDEX payment_view_merchant ON payment_view (merchant_id, id DESC);

CREATE TABLE refund_view (
    id           uuid        PRIMARY KEY,
    payment_id   uuid        NOT NULL REFERENCES payment_view (id),
    status       text        NOT NULL,
    amount_minor bigint      NOT NULL,
    currency     char(3)     NOT NULL,
    reason       text,
    failure_code text,
    created_at   timestamptz NOT NULL,
    updated_at   timestamptz NOT NULL
);
CREATE INDEX refund_view_payment ON refund_view (payment_id, id);

CREATE TABLE idempotency_keys (
    merchant_id   text        NOT NULL,
    key           text        NOT NULL,
    request_hash  bytea       NOT NULL,
    resource_id   uuid        NOT NULL,
    state         text        NOT NULL CHECK (state IN ('in_progress', 'done')),
    locked_until  timestamptz NOT NULL,
    response_code int,
    response_body bytea,
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (merchant_id, key)
);

CREATE TABLE outbox (
    id           bigserial   PRIMARY KEY,
    topic        text        NOT NULL,
    key          text        NOT NULL,
    payload      jsonb       NOT NULL,
    headers      jsonb       NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);
CREATE INDEX outbox_unpublished_by_id ON outbox (id) WHERE published_at IS NULL;
CREATE INDEX outbox_unpublished_by_key ON outbox (key, id) WHERE published_at IS NULL;

-- +goose Down
DROP TABLE outbox;
DROP TABLE idempotency_keys;
DROP TABLE refund_view;
DROP TABLE payment_view;
DROP TABLE events;
