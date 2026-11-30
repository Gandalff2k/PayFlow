-- +goose Up
-- The PAN exists here only as AES-256-GCM ciphertext; the token is the associated data, so a
-- ciphertext copied into another row does not decrypt.
CREATE TABLE cards (
    token       text        PRIMARY KEY,
    fingerprint text        NOT NULL,
    key_id      text        NOT NULL,
    nonce       bytea       NOT NULL,
    ciphertext  bytea       NOT NULL,
    last4       char(4)     NOT NULL,
    brand       text        NOT NULL,
    exp_month   smallint    NOT NULL CHECK (exp_month BETWEEN 1 AND 12),
    exp_year    smallint    NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX cards_fingerprint ON cards (fingerprint);

-- +goose Down
DROP TABLE cards;
