-- Rows from version 1 get the time of the upgrade: their real arrival time was never stored.
ALTER TABLE ledger_events ADD COLUMN received_at timestamptz NOT NULL DEFAULT now();

-- A posted event may name the pending event it replaces, and a void one names the pending event it cancels.
-- It is not a foreign key because either can arrive first.
ALTER TABLE ledger_events
    ADD COLUMN settles text NOT NULL DEFAULT '',
    DROP CONSTRAINT ledger_events_state_check,
    ADD CONSTRAINT ledger_events_state_check CHECK (
        (state = 'posted') OR (state = 'pending' AND settles = '') OR (state = 'void' AND settles <> '')
    );

CREATE FUNCTION refuse_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% is append-only: % refused', TG_TABLE_NAME, TG_OP;
END $$;
CREATE TRIGGER append_only BEFORE UPDATE OR DELETE OR TRUNCATE ON ledger_events
    FOR EACH STATEMENT EXECUTE FUNCTION refuse_change();

-- One row per event ID and content, so a sender that repeats a refused delivery raises a counter.
CREATE TABLE dead_letters (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id text NOT NULL,
    payout text NOT NULL,
    kind text NOT NULL,
    state text NOT NULL,
    cents bigint NOT NULL,
    settles text NOT NULL,
    reason text NOT NULL,
    deliveries bigint NOT NULL DEFAULT 1,
    first_seen timestamptz NOT NULL DEFAULT now(),
    last_seen timestamptz NOT NULL DEFAULT now(),
    resolved_at timestamptz,
    note text,
    CHECK ((resolved_at IS NULL) = (note IS NULL)),
    UNIQUE (event_id, payout, kind, state, cents, settles)
);

CREATE TABLE bank_corrections (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    payout text NOT NULL REFERENCES bank_settlements,
    old_cents bigint NOT NULL,
    new_cents bigint NOT NULL,
    note text NOT NULL,
    corrected_at timestamptz NOT NULL DEFAULT now()
);
CREATE TRIGGER append_only BEFORE UPDATE OR DELETE OR TRUNCATE ON bank_corrections
    FOR EACH STATEMENT EXECUTE FUNCTION refuse_change();
