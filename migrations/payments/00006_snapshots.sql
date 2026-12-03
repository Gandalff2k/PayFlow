-- +goose Up
-- A cache of each payment's state at some version; deleting rows is always safe (stage 10).
CREATE TABLE snapshots (
    stream_id      uuid        PRIMARY KEY,
    version        int         NOT NULL,
    schema_version smallint    NOT NULL,
    state          jsonb       NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now()
);

-- +goose Down
DROP TABLE snapshots;
