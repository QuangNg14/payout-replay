CREATE TABLE ledger_events (
    id text PRIMARY KEY,
    payout text NOT NULL,
    kind text NOT NULL,
    state text NOT NULL CHECK (state IN ('posted', 'pending')),
    cents bigint NOT NULL CHECK (
        (kind = 'charge' AND cents > 0) OR
        (kind IN ('refund', 'fee') AND cents < 0)
    )
);

CREATE TABLE bank_settlements (
    payout text PRIMARY KEY,
    cents bigint NOT NULL
);
