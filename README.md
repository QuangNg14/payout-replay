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

`bench` runs five trials per worker count, each in a fresh database on the same disposable PostgreSQL cluster. Each trial replays 3,000 namespaced copies of the fixture: 18,000 delivery attempts, including 3,000 identical refund redeliveries. Each worker takes every Nth attempt and waits for its own commit before issuing another. This is a closed-loop load, not an external arrival-rate or saturation test. All worker connections are open before timing. Latency is elapsed time per **delivery attempt**, including duplicates, from `BEGIN` through successful `COMMIT`; p50/p95 are nearest-rank percentiles within each trial. Throughput divides all attempts by wall time and excludes setup and reconciliation.

The first round runs 1, 2, 4, then 8 workers; each subsequent round rotates the starting position. Across 20 trials (360,000 attempts), measured load windows lasted 7.118 to 180.710 seconds. Windows x64, Intel Core Ultra 7 165H, Go 1.27.4, local PostgreSQL 16.16, fsync and synchronous commits on. Each cell gives the **median [minimum, maximum] of five trial measurements**; latency samples are not pooled.

| Workers | Attempts/s | p50 ms | p95 ms | Time in posting SQL (%) |
|---:|---:|---:|---:|---:|
| 1 | 125.3 [99.6, 207.5] | 3.441 [2.848, 5.733] | 27.365 [14.259, 30.898] | 49.8 [48.6, 51.9] |
| 2 | 398.0 [187.6, 489.9] | 3.007 [2.651, 4.189] | 14.627 [9.742, 30.958] | 49.5 [44.2, 51.6] |
| 4 | 633.7 [560.2, 1,080.6] | 3.265 [2.517, 3.812] | 15.884 [9.858, 22.121] | 46.3 [37.3, 51.5] |
| 8 | 1,627.0 [742.1, 2,528.8] | 2.883 [2.354, 4.601] | 10.683 [5.385, 42.345] | 43.2 [37.5, 47.3] |

All 20 trials suppressed exactly 3,000 duplicates. The CLI compares all 15,000 sorted ledger events against the generated inputs and all 9,000 reconciliation rows against the first serial trial. Each matched payout stays at $77 vs $75, or **+$6,000 total across 3,000 matched payouts**. The ledger-only and bank-only payouts remain separate.

Median throughput increased at every level; median p95 did not. Four workers had a higher median p95 than two, and their ranges overlapped. Eight workers had both the lowest median p95 and the worst individual p95 (42.345 ms). Posting SQL was the largest measured phase in 17 of 20 trials; commit was largest in the other three. These client-side timers include server waits and round trips; they do **not** isolate index lock waits, storage latency, or CPU. This is a workstation experiment, not a live service, an SLO, or grounds for weakening durability or the duplicate-content check.

## Example operator checks and replay procedure

The queries below illustrate how an operator could investigate these signals. The CLI runs a fixed synthetic fixture in a disposable PostgreSQL cluster; it does not offer a SQL prompt or accept an event ID for replay. `local.py` removes the cluster on exit.

| Signal | Diagnose | Action |
|---|---|---|
| Non-zero variance or unmatched payout | Run [`reconcile.sql`](reconcile.sql). Compare the posted, bank, and excluded pending columns **by payout ID**. | Check the original bank row and events. Replaying a correct ledger cannot repair a bank discrepancy. |
| Pending entry persists beyond the source's settlement deadline | `SELECT id, payout, cents FROM ledger_events WHERE state = 'pending' ORDER BY payout, id;` Compare IDs with the previous reading and the source's timestamps. | The fixture has no event-age column or pending-to-posted transition. A single query cannot establish age. Escalate a genuinely overdue source event; do not edit the existing ID. |
| Duplicate rate spikes | The benchmark reports suppressed attempts (`3,000 / 18,000` per trial here). For sender attempt logs imported to an analyst table `attempts(event_id)`, use `SELECT count(*) AS attempts, count(*) - count(DISTINCT event_id) AS repeated_ids FROM attempts;` | Compare retries with successful duplicate acknowledgements. Repeated IDs alone cannot prove suppression; a changed payload must fail. The deduplicated ledger cannot reconstruct delivery counts. |

**Example replay procedure:** For the fixture refund, the receipt lookup would be `SELECT * FROM ledger_events WHERE id = 'evt-refund';`. A system with an operator replay tool would redeliver the original ID, payout, signed cents, kind and state, then verify the refund row count and reconciliation variance. A missing receipt may insert; an identical receipt must not post twice; stop on a content mismatch. Never delete a receipt, invent a new ID, or net unrelated payouts to clear the signal. In this repository, `local.py demo` demonstrates that behavior for the fixture refund only.
