WITH ledger AS (
    SELECT payout,
           SUM(cents) FILTER (WHERE state = 'posted') AS expected,
           COALESCE(SUM(cents) FILTER (WHERE state = 'pending'), 0) AS pending
    FROM ledger_events
    GROUP BY payout
)
SELECT payout, expected, bank.cents, expected - bank.cents AS variance,
       COALESCE(pending, 0)
FROM ledger FULL OUTER JOIN bank_settlements AS bank USING (payout)
ORDER BY payout;
