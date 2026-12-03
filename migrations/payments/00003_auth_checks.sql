-- +goose Up
-- One row per payment waiting for its 3DS challenge, inserted with AuthenticationRequired and
-- deleted with AuthenticationCompleted. A row past due_at (the challenge's expiry) is swept: the
-- ACS is asked once more, and the payment is charged or declined.
CREATE TABLE auth_checks (
    payment_id   uuid        PRIMARY KEY,
    due_at       timestamptz NOT NULL,
    locked_until timestamptz,
    claims       int         NOT NULL DEFAULT 0,
    created_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX auth_checks_due ON auth_checks (due_at);

-- +goose Down
DROP TABLE auth_checks;
