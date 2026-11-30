-- +goose Up
-- Vault's fingerprint of the card; NULL for decisions made before vault.
ALTER TABLE decisions ADD COLUMN card_fingerprint text;

-- +goose Down
ALTER TABLE decisions DROP COLUMN card_fingerprint;
