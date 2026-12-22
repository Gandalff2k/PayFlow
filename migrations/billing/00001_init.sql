-- +goose Up
CREATE TABLE plans (
    id             uuid        PRIMARY KEY,
    merchant_id    text        NOT NULL,
    name           text        NOT NULL,
    amount_minor   bigint      NOT NULL CHECK (amount_minor > 0),
    currency       char(3)     NOT NULL,
    interval       text        NOT NULL CHECK (interval IN ('month', 'day', 'minute')),
    interval_count int         NOT NULL CHECK (interval_count > 0),
    created_at     timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX plans_merchant ON plans (merchant_id, id DESC);

CREATE TABLE subscriptions (
    id             uuid        PRIMARY KEY,
    merchant_id    text        NOT NULL,
    plan_id        uuid        NOT NULL REFERENCES plans (id),
    customer_ref   text        NOT NULL,
    card_token     text        NOT NULL,
    status         text        NOT NULL,
    anchor_at      timestamptz NOT NULL,
    paid_periods   int         NOT NULL DEFAULT 0,
    end_reason     text,
    version        int         NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX subscriptions_merchant ON subscriptions (merchant_id, id DESC);

CREATE TABLE renewals (
    subscription_id  uuid        NOT NULL REFERENCES subscriptions (id),
    period           int         NOT NULL,
    attempt          int         NOT NULL,
    renewal_id       uuid        NOT NULL UNIQUE,
    status           text        NOT NULL CHECK (status IN ('pending', 'captured', 'declined')),
    payment_id       uuid,
    decline_category text,
    decline_code     text,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (subscription_id, period, attempt)
);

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

CREATE TABLE inbox (
    consumer     text        NOT NULL,
    event_id     uuid        NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, event_id)
);

CREATE TABLE scheduled_tasks (
    id       bigserial   PRIMARY KEY,
    kind     text        NOT NULL,
    key      text        NOT NULL,
    due_at   timestamptz NOT NULL,
    payload  jsonb       NOT NULL,
    attempts int         NOT NULL DEFAULT 0,
    UNIQUE (kind, key)
);
CREATE INDEX scheduled_tasks_due ON scheduled_tasks (due_at);

-- +goose Down
DROP TABLE scheduled_tasks;
DROP TABLE inbox;
DROP TABLE outbox;
DROP TABLE idempotency_keys;
DROP TABLE renewals;
DROP TABLE subscriptions;
DROP TABLE plans;
