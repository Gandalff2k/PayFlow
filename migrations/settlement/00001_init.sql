-- +goose Up
CREATE TABLE files (
    id            text        PRIMARY KEY,
    bank          text        NOT NULL,
    period        bigint      NOT NULL,
    period_start  timestamptz,
    period_end    timestamptz,
    status        text        NOT NULL CHECK (status IN ('ingested', 'matched', 'booked', 'rejected')),
    reject_reason text        NOT NULL DEFAULT '',
    lines         int         NOT NULL DEFAULT 0,
    totals        jsonb       NOT NULL DEFAULT '[]',
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now(),
    UNIQUE (bank, period)
);

-- match_status: unmatched; missing (a discrepancy is raised, the line can still match late);
-- matched, mismatch, duplicate (final). matched_in is the file whose matching settled the line.
CREATE TABLE file_lines (
    file_id      text        NOT NULL REFERENCES files (id),
    line_no      int         NOT NULL,
    bank         text        NOT NULL,
    period       bigint      NOT NULL,
    type         text        NOT NULL,
    reference    text        NOT NULL,
    item_ref     text        NOT NULL,
    currency     char(3)     NOT NULL,
    gross_minor  bigint      NOT NULL,
    fee_minor    bigint      NOT NULL,
    net_minor    bigint      NOT NULL,
    booked_at    timestamptz NOT NULL,
    match_status text        NOT NULL DEFAULT 'unmatched',
    matched_in   text,
    PRIMARY KEY (file_id, line_no)
);
CREATE INDEX file_lines_key ON file_lines (bank, type, item_ref);
CREATE INDEX file_lines_open ON file_lines (bank, period) WHERE match_status IN ('unmatched', 'missing');
CREATE INDEX file_lines_settled ON file_lines (matched_in) WHERE match_status = 'matched';

-- One row per ledger posting that changed a bank's receivable. kind uses the file's words
-- (capture, refund, chargeback) so the match is a plain equality.
CREATE TABLE book_items (
    bank          text        NOT NULL,
    seq           bigint      NOT NULL,
    kind          text        NOT NULL,
    ledger_kind   text        NOT NULL,
    external_ref  text        NOT NULL,
    payment_id    uuid,
    currency      char(3)     NOT NULL,
    amount_minor  bigint      NOT NULL,
    created_at    timestamptz NOT NULL,
    pulled_period bigint      NOT NULL,
    match_status  text        NOT NULL DEFAULT 'unmatched',
    PRIMARY KEY (bank, seq)
);
CREATE INDEX book_items_key ON book_items (bank, kind, external_ref);
CREATE INDEX book_items_open ON book_items (bank, pulled_period) WHERE match_status IN ('unmatched', 'missing');

CREATE TABLE ledger_cursors (
    bank  text PRIMARY KEY,
    after text NOT NULL DEFAULT ''
);

CREATE TABLE discrepancies (
    id             uuid        PRIMARY KEY,
    bank           text        NOT NULL,
    file_id        text        NOT NULL,
    kind           text        NOT NULL,
    item_type      text        NOT NULL,
    item_ref       text        NOT NULL,
    payment_id     uuid,
    currency       char(3)     NOT NULL,
    expected_minor bigint,
    actual_minor   bigint,
    status         text        NOT NULL CHECK (status IN ('open', 'auto_resolved')),
    created_at     timestamptz NOT NULL DEFAULT now(),
    resolved_at    timestamptz
);
CREATE INDEX discrepancies_file ON discrepancies (file_id);
CREATE INDEX discrepancies_open ON discrepancies (bank, item_type, item_ref) WHERE status = 'open';

CREATE TABLE payout_runs (
    id         uuid        PRIMARY KEY,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE payouts (
    id           uuid        PRIMARY KEY,
    run_id       uuid        NOT NULL REFERENCES payout_runs (id),
    merchant_id  text        NOT NULL,
    currency     char(3)     NOT NULL,
    amount_minor bigint      NOT NULL DEFAULT 0,
    status       text        NOT NULL CHECK (status IN ('reserving', 'transferring', 'completing', 'cancelling', 'paid', 'failed', 'nothing')),
    rail_ref     text        NOT NULL DEFAULT '',
    failure_code text        NOT NULL DEFAULT '',
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now(),
    UNIQUE (run_id, merchant_id, currency)
);
CREATE INDEX payouts_merchant ON payouts (merchant_id, created_at DESC);

-- The outbound work of files and payouts, one row per (kind, key), run under a lease.
CREATE TABLE steps (
    kind        text        NOT NULL,
    key         text        NOT NULL,
    status      text        NOT NULL CHECK (status IN ('pending', 'done')),
    attempts    int         NOT NULL DEFAULT 0,
    lease_until timestamptz NOT NULL DEFAULT now(),
    last_error  text        NOT NULL DEFAULT '',
    created_at  timestamptz NOT NULL DEFAULT now(),
    done_at     timestamptz,
    PRIMARY KEY (kind, key)
);
CREATE INDEX steps_due ON steps (lease_until) WHERE status = 'pending';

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
DROP TABLE steps;
DROP TABLE payouts;
DROP TABLE payout_runs;
DROP TABLE discrepancies;
DROP TABLE ledger_cursors;
DROP TABLE book_items;
DROP TABLE file_lines;
DROP TABLE files;
