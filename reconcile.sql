-- $1 is how many microseconds a payout may wait for its bank row after its last posted event.
WITH settled AS (
    SELECT DISTINCT settles AS id, payout FROM ledger_events WHERE settles <> ''
), ledger AS (
    SELECT payout,
           SUM(cents) FILTER (WHERE state = 'posted') AS expected,
           COALESCE(SUM(cents) FILTER (WHERE state = 'pending' AND settled.id IS NULL), 0) AS pending,
           MAX(received_at) FILTER (WHERE state = 'posted') AS last_posted
    FROM ledger_events LEFT JOIN settled USING (id, payout)
    GROUP BY payout
    HAVING bool_or(state = 'posted' OR state = 'pending' AND settled.id IS NULL)
)
SELECT payout, expected, bank.cents, expected - bank.cents AS variance,
       COALESCE(pending, 0),
       COALESCE(bank.cents IS NULL AND last_posted > now() - $1 * interval '1 microsecond', false) AS waiting
FROM ledger FULL OUTER JOIN bank_settlements AS bank USING (payout)
ORDER BY payout;
