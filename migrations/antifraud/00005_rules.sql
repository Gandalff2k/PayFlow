-- +goose Up
-- Rules as data. Every change is a new version; at most one active and one shadow
-- version per rule.
CREATE TABLE rules (
    rule_id text NOT NULL,
    version int NOT NULL CHECK (version > 0),
    kind text NOT NULL CHECK (kind IN ('list', 'velocity', 'amount', 'link')),
    params jsonb NOT NULL,
    action text NOT NULL CHECK (action IN ('score', 'decline')),
    weight int NOT NULL CHECK (
        weight BETWEEN 0 AND 100
    ),
    applies_to text NOT NULL CHECK (applies_to IN ('cit', 'mit', 'all')),
    mode text NOT NULL CHECK (mode IN ('shadow', 'active', 'retired')),
    note text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT now(),
    activated_at timestamptz,
    retired_at timestamptz,
    PRIMARY KEY (rule_id, version)
);
CREATE UNIQUE INDEX rules_one_active ON rules (rule_id)
WHERE mode = 'active';
CREATE UNIQUE INDEX rules_one_shadow ON rules (rule_id)
WHERE mode = 'shadow';
-- The newest row is in use.
CREATE TABLE scoring (
    version serial PRIMARY KEY,
    challenge_at int NOT NULL,
    decline_at int NOT NULL,
    note text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT now(),
    CHECK (
        1 <= challenge_at
        AND challenge_at <= decline_at
        AND decline_at <= 100
    )
);
-- One number the replicas poll: any change to rules, scoring or the blocklist bumps it in the
-- changing transaction.
CREATE TABLE ruleset (
    id boolean PRIMARY KEY DEFAULT true CHECK (id),
    version bigint NOT NULL
);
INSERT INTO ruleset (id, version)
VALUES (true, 1);
-- +goose StatementBegin
CREATE FUNCTION bump_ruleset() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
UPDATE ruleset
SET version = version + 1;
RETURN NULL;
END $$;
-- +goose StatementEnd
CREATE TRIGGER rules_changed
AFTER
INSERT
    OR
UPDATE
    OR DELETE ON rules FOR EACH STATEMENT EXECUTE FUNCTION bump_ruleset();
CREATE TRIGGER scoring_changed
AFTER
INSERT
    OR
UPDATE
    OR DELETE ON scoring FOR EACH STATEMENT EXECUTE FUNCTION bump_ruleset();
CREATE TRIGGER blocklist_changed
AFTER
INSERT
    OR
UPDATE
    OR DELETE ON blocklist FOR EACH STATEMENT EXECUTE FUNCTION bump_ruleset();
-- One row per rule version that fired on a check, active or shadow.
CREATE TABLE rule_hits (
    payment_id uuid NOT NULL,
    rule_id text NOT NULL,
    version int NOT NULL,
    mode text NOT NULL CHECK (mode IN ('shadow', 'active')),
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (payment_id, rule_id, version)
);
CREATE INDEX rule_hits_rule ON rule_hits (rule_id, version);
ALTER TABLE decisions
ADD COLUMN score int NOT NULL DEFAULT 0,
    ADD COLUMN shadow_decision text CHECK (
        shadow_decision IN ('approve', 'decline', 'challenge')
    ),
    ADD COLUMN ruleset_version bigint;
CREATE INDEX decisions_created ON decisions (created_at);
INSERT INTO rules (
        rule_id,
        version,
        kind,
        params,
        action,
        weight,
        applies_to,
        mode,
        note,
        activated_at
    )
VALUES (
        'blocklist',
        1,
        'list',
        '{"entities": ["card", "device", "ip", "email"]}',
        'decline',
        0,
        'all',
        'active',
        'stage 4 rule',
        now()
    ),
    (
        'device_card_velocity',
        1,
        'velocity',
        '{"key": "device", "count": "distinct_cards", "window": "10m", "threshold": 3}',
        'decline',
        0,
        'all',
        'active',
        'stage 4 rule',
        now()
    ),
    (
        'ip_card_velocity',
        1,
        'velocity',
        '{"key": "ip", "count": "distinct_cards", "window": "10m", "threshold": 5}',
        'decline',
        0,
        'all',
        'active',
        'stage 4 rule',
        now()
    ),
    (
        'link_to_blocked',
        1,
        'link',
        '{"max_hops": 2}',
        'score',
        80,
        'cit',
        'active',
        'a card, device or email linked to a blocked one',
        now()
    );
INSERT INTO scoring (challenge_at, decline_at, note)
VALUES (40, 80, 'initial');
-- +goose Down
ALTER TABLE decisions DROP COLUMN ruleset_version,
    DROP COLUMN shadow_decision,
    DROP COLUMN score;
DROP INDEX decisions_created;
DROP TABLE rule_hits;
DROP TRIGGER blocklist_changed ON blocklist;
DROP TABLE ruleset;
DROP TABLE scoring;
DROP TABLE rules;
DROP FUNCTION bump_ruleset();