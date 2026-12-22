-- +goose Up
-- Filled by the live projection for new events and by `payments rebuild-views` for old rows.
ALTER TABLE payment_view
    ADD COLUMN bank            text,
    ADD COLUMN risk_score      int,
    ADD COLUMN three_ds_result text;
CREATE INDEX payment_view_merchant_bank ON payment_view (merchant_id, bank, id DESC);

-- +goose Down
DROP INDEX payment_view_merchant_bank;
ALTER TABLE payment_view DROP COLUMN three_ds_result, DROP COLUMN risk_score, DROP COLUMN bank;
