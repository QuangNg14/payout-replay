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
python scripts\local.py bench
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

## Local load benchmark

`bench` replays 200 namespaced copies of the settlement fixture. Each worker count gets a fresh database and the same 1,200 attempts: 1,000 distinct events plus 200 identical refund redeliveries. Each worker takes every Nth attempt and waits for its own commit before issuing another. This is a closed-loop load, not an external arrival-rate or saturation test. All worker connections are open before timing. Latency is elapsed time per **delivery attempt**, including duplicates, from `BEGIN` through successful `COMMIT`; p50/p95 are nearest-rank percentiles. Throughput divides all attempts by wall time and excludes setup and reconciliation.

One ascending sweep on Windows x64, Intel Core Ultra 7 165H, Go 1.27.4, local PostgreSQL 16.16, fsync and synchronous commits on:

| Workers | Attempts/s | p50 ms | p95 ms | Duplicates suppressed | Time in posting SQL |
|---:|---:|---:|---:|---:|---:|
| 1 | 233.4 | 3.059 | 10.320 | 200 | 52.6% |
| 2 | 557.1 | 2.255 | 7.058 | 200 | 52.7% |
| 4 | 374.7 | 3.262 | 30.951 | 200 | 52.9% |
| 8 | 1,999.9 | 2.989 | 7.880 | 200 | 48.5% |

At every level the CLI compares the full sorted ledger against the generated events and all reconciliation rows against serial. Each matched payout stays at $77 vs $75, or **+$400 total across the 200 matched payouts**. The ledger-only and bank-only payouts remain separate.

The largest measured latency component was the posting call (insert plus payload comparison on duplicates), not commit. At eight workers the aggregate elapsed-time shares were 16.7% begin, 48.5% post, and 34.8% commit. These client-side timers include server waits and round trips; they do **not** isolate index lock waits, storage latency, or CPU. Four workers had the worst tail in this sweep. This evidence does not justify removing the duplicate-content check, weakening durability, or claiming a universally optimal worker count. This is a workstation experiment, not a live service or an SLO.

## Operator checks and safe replay

These are read-only diagnostics against the scenario database, not automatic corrections. `local.py` deletes its private cluster on exit. Use `bench` to reproduce the measurements without keeping a database running.

| Signal | Diagnose | Action |
|---|---|---|
| Non-zero variance or unmatched payout | Run [`reconcile.sql`](reconcile.sql). Compare the posted, bank, and excluded pending columns **by payout ID**. | Check the original bank row and events. Replaying a correct ledger cannot repair a bank discrepancy. |
| Pending entry persists beyond the source's settlement deadline | `SELECT id, payout, cents FROM ledger_events WHERE state = 'pending' ORDER BY payout, id;` Compare IDs with the previous reading and the source's timestamps. | The fixture has no event-age column or pending-to-posted transition. A single query cannot establish age. Escalate a genuinely overdue source event; do not edit the existing ID. |
| Duplicate rate spikes | The benchmark reports suppressed attempts (`200 / 1200` here). For sender attempt logs imported to an analyst table `attempts(event_id)`, use `SELECT count(*) AS attempts, count(*) - count(DISTINCT event_id) AS repeated_ids FROM attempts;` | Compare retries with successful duplicate acknowledgements. Repeated IDs alone cannot prove suppression; a changed payload must fail. The deduplicated ledger cannot reconstruct delivery counts. |

Before retrying, read the stored receipt with `SELECT * FROM ledger_events WHERE id = 'evt-refund';` (use the actual namespaced ID for `bench`). Redeliver only the original ID, payout, signed cents, kind and state through the existing transaction path. A missing receipt may insert; an identical receipt must not post twice; stop on a content mismatch. Never delete a receipt, invent a new ID, or net unrelated payouts to clear the signal. Re-run reconciliation and verify the refund row count and variance. `local.py demo` exercises these steps safely on fresh synthetic data.
