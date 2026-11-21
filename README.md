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

**Scope:** Synthetic USD amounts in integer cents, one bank row per payout, immutable event IDs, and a local acknowledgement fault. This demonstrates idempotent database effects, not exactly-once transport, bank connectivity, crash recovery after a power failure, or production throughput.
