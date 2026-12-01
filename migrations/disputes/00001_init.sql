-- +goose Up
CREATE TABLE disputes (
    id              uuid        PRIMARY KEY,
    bank            text        NOT NULL,
    case_id         text        NOT NULL,
    payment_id      uuid        NOT NULL,
    merchant_id     text        NOT NULL DEFAULT '',
    subscription_id uuid,
    amount_minor    bigint      NOT NULL,
    currency        char(3)     NOT NULL,
    fee_minor       bigint      NOT NULL,
    reason          text        NOT NULL,
    fraud           boolean     NOT NULL,
    respond_by      timestamptz NOT NULL,
    status          text        NOT NULL,
    funds           text        NOT NULL,
    announced       boolean     NOT NULL DEFAULT false,
    evidence        jsonb,
    response        jsonb,
    resolution      text        NOT NULL DEFAULT '',
    version         int         NOT NULL,
    created_at      timestamptz NOT NULL,
    updated_at      timestamptz NOT NULL,
    UNIQUE (bank, case_id)
);
CREATE INDEX disputes_merchant ON disputes (merchant_id, id DESC);
CREATE INDEX disputes_payment ON disputes (payment_id);

-- One row per saga step, written in the transaction that makes it due and run under a lease.
CREATE TABLE saga_steps (
    dispute_id  uuid        NOT NULL REFERENCES disputes (id),
    step        text        NOT NULL,
    status      text        NOT NULL CHECK (status IN ('pending', 'done')),
    attempts    int         NOT NULL DEFAULT 0,
    lease_until timestamptz NOT NULL DEFAULT now(),
    last_error  text        NOT NULL DEFAULT '',
    created_at  timestamptz NOT NULL DEFAULT now(),
    done_at     timestamptz,
    PRIMARY KEY (dispute_id, step)
);
CREATE INDEX saga_steps_due ON saga_steps (lease_until) WHERE status = 'pending';

CREATE TABLE bank_notices (
    bank        text        NOT NULL,
    case_id     text        NOT NULL,
    type        text        NOT NULL,
    seq         int         NOT NULL,
    payload     jsonb       NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (bank, case_id, type)
);

CREATE TABLE feed_cursors (
    bank      text PRIMARY KEY,
    epoch     text NOT NULL DEFAULT '',
    after_seq int  NOT NULL DEFAULT 0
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
DROP TABLE outbox;
DROP TABLE feed_cursors;
DROP TABLE bank_notices;
DROP TABLE saga_steps;
DROP TABLE disputes;
