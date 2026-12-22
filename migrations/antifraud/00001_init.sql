-- +goose Up
CREATE TABLE blocklist (
    kind       text        NOT NULL CHECK (kind IN ('card', 'device', 'ip', 'email')),
    value      text        NOT NULL CHECK (value <> ''),
    reason     text        NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (kind, value)
);

-- One row per checked payment: the answer to a repeated Check and the console's list.
CREATE TABLE decisions (
    payment_id   uuid        PRIMARY KEY,
    merchant_id  text        NOT NULL,
    decision     text        NOT NULL CHECK (decision IN ('approve', 'decline')),
    rules        text[]      NOT NULL DEFAULT '{}',
    card_token   text        NOT NULL,
    device_id    text,
    ip           text,
    email        text,
    device_cards int         NOT NULL DEFAULT 0,
    ip_cards     int         NOT NULL DEFAULT 0,
    amount_minor bigint      NOT NULL,
    currency     char(3)     NOT NULL,
    latency_us   int         NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX decisions_merchant ON decisions (merchant_id, created_at DESC);

-- +goose Down
DROP TABLE decisions;
DROP TABLE blocklist;
