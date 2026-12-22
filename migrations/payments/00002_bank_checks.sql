-- +goose Up
-- One row per bank operation (charge attempt or refund) whose outcome payments does not know yet.
-- Inserted when the operation starts, deleted when the bank's answer is recorded; a row that
-- comes due is worked by the recovery worker.
CREATE TABLE bank_checks (
    operation_id uuid        PRIMARY KEY,
    payment_id   uuid        NOT NULL,
    operation    text        NOT NULL CHECK (operation IN ('charge', 'refund')),
    action       text        NOT NULL CHECK (action IN ('inquire', 'reverse', 'resend')),
    bank         text        NOT NULL,
    claims       int         NOT NULL DEFAULT 0,
    retries      int         NOT NULL DEFAULT 0,
    due_at       timestamptz NOT NULL,
    locked_until timestamptz,
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX bank_checks_due ON bank_checks (due_at);
CREATE INDEX bank_checks_payment ON bank_checks (payment_id);

-- +goose Down
DROP TABLE bank_checks;
