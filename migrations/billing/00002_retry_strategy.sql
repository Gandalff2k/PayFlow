-- +goose Up
ALTER TABLE subscriptions
    ADD COLUMN retry_strategy text NOT NULL DEFAULT 'fixed' CHECK (retry_strategy IN ('fixed', 'smart'));

-- +goose Down
ALTER TABLE subscriptions DROP COLUMN retry_strategy;
