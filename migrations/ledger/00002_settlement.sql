-- +goose Up
-- seq orders the receivable feed; xid is the writing transaction. A sequence value is taken
-- before commit, so a posting can become visible after one with a higher seq. The feed reads in
-- (xid, seq) order and only below the oldest running transaction, which never skips a posting.
ALTER TABLE postings
    ADD COLUMN seq          bigserial,
    ADD COLUMN xid          xid8 NOT NULL DEFAULT pg_current_xact_id(),
    ADD COLUMN external_ref text,
    ALTER COLUMN payment_id DROP NOT NULL;

UPDATE postings SET external_ref = payment_id::text WHERE kind = 'payment_captured';

CREATE INDEX postings_feed ON postings (xid, seq);
CREATE INDEX postings_payment ON postings (payment_id, kind);

-- +goose Down
DROP INDEX postings_payment;
DROP INDEX postings_feed;
DELETE FROM entries WHERE posting_id IN (SELECT id FROM postings WHERE payment_id IS NULL);
DELETE FROM postings WHERE payment_id IS NULL;
ALTER TABLE postings
    ALTER COLUMN payment_id SET NOT NULL,
    DROP COLUMN external_ref,
    DROP COLUMN xid,
    DROP COLUMN seq;
