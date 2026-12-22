-- +goose Up
CREATE TABLE postings (
    id              uuid        PRIMARY KEY,
    source_event_id uuid        NOT NULL UNIQUE,
    kind            text        NOT NULL,
    payment_id      uuid        NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE entries (
    id           bigserial PRIMARY KEY,
    posting_id   uuid      NOT NULL REFERENCES postings (id),
    account      text      NOT NULL,
    currency     char(3)   NOT NULL,
    amount_minor bigint    NOT NULL
);
CREATE INDEX entries_account ON entries (account, currency);
CREATE INDEX entries_posting ON entries (posting_id);

CREATE TABLE inbox (
    consumer     text        NOT NULL,
    event_id     uuid        NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, event_id)
);

-- +goose Down
DROP TABLE inbox;
DROP TABLE entries;
DROP TABLE postings;
