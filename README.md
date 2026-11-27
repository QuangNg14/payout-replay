# Payout Replay

A Go CLI that asks two questions: did every posted event affect the payout exactly once, and does the resulting balance agree with the bank? It compares one serial consumer with two concurrent workers on real PostgreSQL, using an [invented settlement](fixtures/settlement.json).

| Payout | Posted ledger | Bank | Ledger minus bank | Pending, excluded |
| --- | ---: | ---: | ---: | ---: |
| `po-fern` | $77.00 | $75.00 | +$2.00 | $10.00 |
| `po-reed` | $75.00 | no row | not comparable | $0.00 |
| `po-willow` | no row | $77.00 | not comparable | $0.00 |

`po-fern` has a $100 charge, a $20 refund and a $3 fee. The other two payouts deliberately share amounts with it: matching by amount would hide the discrepancy. The [report query](reconcile.sql) joins by payout ID and keeps unmatched rows on either side.

## Run locally

Use Go 1.22+, Python 3.9+ and a local PostgreSQL server installation with `initdb` and `pg_ctl` (tested with PostgreSQL 16). The first Go build downloads one module. No Docker, existing database, bank account, or cloud service is needed.

```powershell
# From the repository root. Omit PG_BIN if pg_ctl is on PATH.
$env:PG_BIN = 'C:\Program Files\PostgreSQL\16\bin'
python scripts\local.py demo
python scripts\local.py test
```

Each invocation creates a fresh password-protected cluster in the OS temp directory, listens only on `127.0.0.1`, and stops and removes the cluster at the end. Use a regular user, not root. `go test ./...` alone exercises formatting and status logic; **`local.py test` also runs the PostgreSQL integration tests**. A missing server is an error, not a skipped integration pass.

## What the replay proves

1. The two workers start separate `READ COMMITTED` transactions and receive the same refund ID. The primary key arbitrates the insert; the ledger row itself is the effect. A duplicate with different content is rejected rather than silently accepted.
2. The winning transaction commits with synchronous commit and fsync enabled, then its caller receives a simulated lost acknowledgement. An independent read sees one committed refund of -2,000 cents before another delivery retries it. The duplicate and the retry add no new effect.
3. A separate scenario sends the same deliveries serially. The CLI compares the full ordered event rows, payout rows and replay counters, not just the $77 total. A difference exits with an error.

## What survives a worker restart?

The same demo and integration suite also run two fresh databases. In each, a separate Go process inserts the synthetic refund and exits abruptly without acknowledging it. PostgreSQL stays up. The parent reads the refund from a separate connection **before** launching a fresh worker, which delivers the same refund ID twice. For comparison, the serial lost-ack fixture also delivers the refund three times overall.

| First worker exits | Refund visible before restart | First restarted delivery | Second restarted delivery | Duplicate deliveries ignored |
| --- | ---: | --- | --- | ---: |
| After the insert, immediately before `COMMIT` | 0 rows / $0.00 | Inserts the refund | Duplicate | 1 |
| After `COMMIT` returns, before acknowledgement | 1 row / -$20.00 | Duplicate | Duplicate | 2 |

Both exits produce no acknowledgement, but only the second loses an acknowledgement for a **committed** posting. The counters are observations for this run, not durable delivery receipts. The CLI compares all five final event rows and three reconciliation rows against the serial baseline: one -$20 refund, $77 posted against $75 bank, and $10 pending excluded.

**Scope:** This tests worker-process loss on synthetic data with PostgreSQL running, fsync on and synchronous commits. It does not simulate a database or machine crash, power loss, disabled fsync, a real payment network, or exactly-once transport.
