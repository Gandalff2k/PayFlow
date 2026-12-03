-- +goose Up
-- One data key per customer (subject) for the customer fields of PaymentCreated. Erasing a
-- customer deletes its keys; the events stay, sealed with keys that no longer exist.
CREATE TABLE subject_keys (
    id            uuid        PRIMARY KEY,
    -- HMAC of merchant and email, or 'payment:<id>' for a payment without an email.
    subject       text        NOT NULL,
    merchant_id   text        NOT NULL,
    master_key_id text        NOT NULL,
    nonce         bytea,
    wrapped_key   bytea,
    created_at    timestamptz NOT NULL DEFAULT now(),
    erased_at     timestamptz,
    CHECK ((wrapped_key IS NULL) = (erased_at IS NOT NULL))
);
-- A customer who pays again after an erasure gets a new key.
CREATE UNIQUE INDEX subject_keys_live ON subject_keys (subject) WHERE erased_at IS NULL;

CREATE TABLE subject_payments (
    key_id     uuid NOT NULL REFERENCES subject_keys (id),
    payment_id uuid NOT NULL,
    PRIMARY KEY (key_id, payment_id)
);
CREATE INDEX subject_payments_payment ON subject_payments (payment_id);

CREATE TABLE erasures (
    id                   uuid        PRIMARY KEY,
    merchant_id          text        NOT NULL,
    subject              text        NOT NULL,
    payments             int         NOT NULL,
    created_at           timestamptz NOT NULL DEFAULT now(),
    antifraud_applied_at timestamptz
);
CREATE INDEX erasures_subject ON erasures (subject, created_at DESC);

-- +goose Down
DROP TABLE erasures;
DROP TABLE subject_payments;
DROP TABLE subject_keys;
