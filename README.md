# Payout Replay

Receives payout events over HTTP, posts each one to an append-only PostgreSQL ledger exactly once, and tells you which payouts do not match the bank. Senders may retry, repeat and race as much as they like; the receiver and the database may crash. It is one Go binary with one dependency, the PostgreSQL driver.

- `serve` takes signed webhooks and answers 200 only after the commit.
- `load`, `bank` and `reconcile` do the same from files, without the HTTP part.
- `redeliver` and `deadletters` are for the person who has to find out what went wrong.
- A [crash drill](#crash-drill) kills the receiver and crashes PostgreSQL while events arrive, then checks every row.

## Try it in the browser

[![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://codespaces.new/QuangNg14/payout-replay?quickstart=1)

It starts the receiver, PostgreSQL and Prometheus on your own free GitHub allowance, in a few minutes. Then `.devcontainer/tour.sh` sends an event twice, changes it, and shows the $2 that the bank and the ledger disagree on. Delete the codespace afterwards.

## Run it on your data

With Docker, this starts the receiver, PostgreSQL with a volume, and Prometheus with alert rules:

```sh
printf 'POSTGRES_PASSWORD=%s\nWEBHOOK_SECRETS=%s\n' "$(openssl rand -hex 24)" "$(openssl rand -hex 32)" > .env
docker compose up -d --build
. ./.env                         # so the example below can sign with the secret
```

With your own PostgreSQL (tested with 16) and Go 1.22+:

```sh
go build -o payout-replay .
export DATABASE_URL='postgres://user:password@host:5432/payouts'     # append ?sslmode=disable for a server without TLS
export WEBHOOK_SECRETS="$(openssl rand -hex 32)"                     # or WEBHOOK_SECRETS_FILE=/path
./payout-replay migrate
./payout-replay serve            # events on :8080, health and metrics on 127.0.0.1:9000
```

### Send an event

An event is one flat JSON object. `kind` is `charge` (positive cents), `refund` or `fee` (negative cents); `state` is `posted`, `pending` or `void`. A posted event may name the pending one it replaces in `settles`, and a void one must name the pending one it cancels. Both have to belong to the same payout, and either may arrive first. Unknown fields, fractions and numbers beyond ±10^15 are refused.

```sh
body='{"id":"evt-1","payout":"po-1","kind":"charge","state":"posted","cents":10000}'
t=$(date +%s)
sig=$(printf '%s.%s' "$t" "$body" | openssl dgst -sha256 -hmac "$WEBHOOK_SECRETS" -r | cut -d' ' -f1)
curl -i -H "Payout-Signature: t=$t,v1=$sig" --data-binary "$body" http://127.0.0.1:8080/events
```

The signature is HMAC-SHA256 over the timestamp, a dot and the raw body. It is valid for five minutes either way, so a sender signs each retry again. To change the secret, put the new and the old one in `WEBHOOK_SECRETS`, separated by a space (and in quotes in `.env`), and restart; switch the sender; then remove the old one.

| Answer | Meaning | The sender should |
| --- | --- | --- |
| 200 `posted` or `duplicate` | The event is committed | stop |
| 400, 413 | Not a valid event, or a body over 64 KiB | fix it |
| 401 | Wrong signature or timestamp | fix it |
| 409 `conflict` | This ID is already in the ledger with different content. The delivery is kept as a dead letter | stop, and ask a person |
| 503 `busy` or `failed`, `Retry-After: 1` | Every database slot is taken, or the outcome is unknown | send it again |
| no answer | Unknown | send it again |

### Files, the bank and the difference

```sh
./payout-replay load events.csv -workers 8      # id,payout,kind,state,cents and optionally settles, or .jsonl
./payout-replay bank settled.csv                # payout,cents                 or .jsonl
./payout-replay reconcile -bank-lag 72h -pending-older-than 72h
```

`load` checks the whole file first and loads nothing if one line is wrong; the error names the line. Running it again is safe. `bank` records all rows of a file or none. It refuses a changed amount unless you pass `-correct "why"`, which stores the old amount, the new one and the note.

`reconcile` gives every payout one status:

| Status | Meaning | Needs a person |
| --- | --- | --- |
| `matched` | The posted events add up to the bank's amount | no |
| `variance` | They do not | yes |
| `bank-only` | The bank paid something that no event explains | yes |
| `ledger-only` | No bank row, and its last posted event is older than `-bank-lag` (0 unless you set it) | yes |
| `awaiting-bank` | No bank row yet, but that recently posted | no |
| `pending-only` | Nothing is posted yet | no |

A pending event counts until a posted or void one names it in `settles`. `-pending-older-than` also lists those that have waited too long.

With compose, commands run as `docker compose run --rm receiver reconcile`, and a file has to be mounted: `docker compose run --rm -v "$PWD/events.csv:/events.csv:ro" receiver load /events.csv`.

Exit codes suit a scheduled job: 0 when there is nothing to look at, 1 when a person should look (a variance, an unmatched or overdue payout, a rejected event, a refused bank row), 2 when the command could not finish. `reconcile -json` prints integer cents.

## Crash drill

`python3 scripts/local.py drill` starts a disposable PostgreSQL and sends a stream through `serve` with 16 concurrent senders that retry until they read a 200. Every third event is sent twice at once and every fifth again later. Meanwhile the receiver is killed with SIGKILL and PostgreSQL is stopped with `pg_ctl stop -m immediate`, which skips the shutdown checkpoint and forces crash recovery; the drill confirms each recovery in the server log. At the end it compares every ledger row with what was sent, and `reconcile -json` with an answer worked out separately from the input.

```
events sent               100000
deliveries, with repeats  153294
delivery attempts         157947
answered "duplicate"      53517
commits with a lost reply 223
receiver kills (SIGKILL)  100
database crashes          25
lost                      0
double posted             0
changed or unexpected     0
reconciliation            as expected
time                      41s
```

Two more runs also ended with nothing lost, double posted or changed, with 202 and 215 lost replies. Measured on a Linux VM with 4 shared cores of an Intel Xeon at 2.10 GHz, Go 1.27.5 and PostgreSQL 16.16 on the same machine, fsync and synchronous commits on.

As a control, the same drill with `synchronous_commit` forced off in a scratch copy reported 248, 238 and 232 lost events in three runs, so it does notice a real loss.

A lost reply is the case that matters most: the event was committed but the sender never read `posted`, so it sent the event again and got `duplicate`. A double posting would show up as a second row, or as a second `posted` answer for the same event. CI runs a shorter drill of 5,000 events, 12 kills and 3 crashes on every push.

## How it works

**The receipt is the ledger row.** One transaction inserts the event with its ID as the primary key. There is no separate "seen" table or balance that could disagree with it. The rest follows:

- **The process dies between commit and reply, or the connection drops during `COMMIT`.** The sender gets no answer or a 503 and sends again. It finds the row (`duplicate`) or it does not (`posted`).
- **Two deliveries race for one ID.** The second insert waits for the first transaction. If that commits, the second compares content and answers `duplicate` or 409. If it rolls back, the second one posts.
- **Changed content.** The dead letter is written in the same transaction that found the difference, before the 409. There is one row per event ID and content with a counter, so a retry loop does not grow the table. Only a holder of the secret can add rows.
- **Overload.** `-slots` (8) bounds the concurrent transactions. Bodies are read and signatures checked before a slot is taken, so slow or unsigned requests cannot hold one. A delivery that finds no slot within half a second gets a 503.
- **PostgreSQL vanishes without closing connections.** A delivery gives up after 5 seconds, and its connection after 10, so slots come back without waiting for TCP.
- **Stopping.** On SIGTERM, `serve` stops accepting, finishes the requests in progress for up to 20 seconds, and exits 0.

Triggers refuse `UPDATE`, `DELETE` and `TRUNCATE` on the ledger and on the bank corrections. The owner of a table can drop its triggers, so run `serve` as a role that owns nothing and has only this:

```sql
CREATE ROLE receiver LOGIN PASSWORD '...';
GRANT SELECT, INSERT ON ledger_events TO receiver;
GRANT SELECT, INSERT, UPDATE ON dead_letters TO receiver;
GRANT SELECT ON bank_settlements, payout_schema TO receiver;
```

`migrate` runs in one transaction under an advisory lock, so several copies may start together. Every connection asks for `synchronous_commit = on`, whatever the database's default is. If the database is unreachable, the schema is not the version this binary was built for, or `fsync` is off, `/readyz` fails and every command except `serve` and `migrate` refuses to run. `serve` keeps accepting whatever the database will commit, so route traffic by `/readyz`.

## When something is wrong

`/healthz`, `/readyz` and `/metrics` are on their own address because they have no authentication. [deploy/alerts.yml](deploy/alerts.yml) watches for a receiver that is down, 503s, open dead letters, unreconciled payouts and failing ledger checks.

| Signal | Look | Then |
| --- | --- | --- |
| `payout_dead_letters_open` above 0 | `payout-replay deadletters` shows what differs from the ledger | Ask the sender which version is right. If the ledger is wrong, have the difference sent as a new event with a new ID; nothing in the ledger is edited. Then `deadletters resolve -note "..." NUMBER`. The same content arriving again only raises its counter. |
| `payout_unreconciled_payouts` above 0 | `payout-replay reconcile` shows posted, bank and pending per payout | Compare the bank's row and the sender's events by payout ID. Do not net payouts that happen to share an amount. |
| An event is said to be missing | `payout-replay redeliver -id ID -from events.jsonl` prints the receipt before and after | A missing one is posted, an identical one changes nothing, changed content is refused. |
| Pending for too long | `payout-replay reconcile -pending-older-than 72h` | Ask the sender. If the money posted without naming this event, or never will, have a `void` event sent. |
| 503s, or `/readyz` fails | The JSON log on stderr has the database's error | Fix the database. Senders retry. |

## Limits

- **One flat event format.** A payment provider's own webhook needs a small adapter that translates it and signs the result. Nothing here has talked to a real payment network or bank.
- **One currency per database**, in integer cents. Tables print with a dollar sign.
- **One bank row per payout.** A payout settled in several parts has to be added up first.
- **Settling is all or nothing.** One event settles the whole pending one, whatever the two amounts are, because a capture is often smaller than its authorization. The part that was not captured is not tracked.
- **Not tested: power loss, a full disk, disk corruption, or failover to a replica.** The drill crashes processes on a machine that stays up. An asynchronous replica can lack events that were already acknowledged.
- **No TLS and no rate limit.** Put a proxy in front.
- **Every reconciliation reads the whole ledger**, and `serve` does so every 30 seconds for its gauges. With 1,000,000 events in 200,000 payouts, `reconcile -json` takes 1.6 seconds on the drill's machine (4.5 as a table, which is slow to align). If it ever takes 30, the gauges disappear and an alert says so.
- **`load` holds its file in memory.** 100,000 events took 18 seconds with 4 workers on the same machine.
- **It has never served real money.**

## The demo, tests and benchmark

These need no existing database. The demo replays an [invented settlement](fixtures/settlement.json) serially and with two concurrent workers, and compares the results:

| Payout | Posted ledger | Bank | Ledger minus bank | Pending, excluded |
| --- | ---: | ---: | ---: | ---: |
| `po-fern` | $77.00 | $75.00 | +$2.00 | $10.00 |
| `po-reed` | $75.00 | no row | not comparable | $0.00 |
| `po-willow` | no row | $77.00 | not comparable | $0.00 |

`po-fern` has a $100 charge, a $20 refund and a $3 fee. The other two payouts deliberately share amounts with it: matching by amount would hide the discrepancy. The [report query](reconcile.sql) joins by payout ID and keeps unmatched rows on either side.

With Docker, nothing else is needed. PostgreSQL 16 starts inside the container and is gone when it exits:

```sh
docker build -t payout-replay .
docker run --rm payout-replay          # the demo above
docker run --rm payout-replay test     # unit and PostgreSQL integration tests, with the short drill
docker run --rm payout-replay drill    # the long drill
docker run --rm payout-replay bench    # the load benchmark below; takes a while
```

Without Docker, use Go 1.22+, Python 3.9+ and a local PostgreSQL server installation with `initdb` and `pg_ctl` (tested with PostgreSQL 16).

```powershell
# From the repository root. Omit PG_BIN if pg_ctl is on PATH.
$env:PG_BIN = 'C:\Program Files\PostgreSQL\16\bin'
python scripts\local.py demo      # or test, drill, bench
```

Each invocation creates a fresh password-protected cluster in the OS temp directory, listens only on `127.0.0.1`, and stops and removes the cluster at the end. Use a regular user, not root. `go test ./...` alone runs the tests that need no database; **`local.py test` also runs the PostgreSQL integration tests**. A missing server is an error, not a skipped integration pass. `scripts/smoke.sh` checks the compose stack. CI runs all of these except the long drill and the benchmark, plus the race detector, staticcheck, `govulncheck` and the alert rule tests.

The benchmark numbers below were measured on the first version of the schema. Since then an event also has an arrival time, `settles` and the append-only trigger.

To see whether the tests notice a mistake, 52 were put into the code one at a time: a reply sent before the commit, a dead letter not recorded, a signature that leaves out the timestamp, a drill that loses acknowledged events, and so on. All 52 now make a test fail. Counting a void event as posted money did so only after a test was strengthened.

### What the replay proves

1. The two workers start separate `READ COMMITTED` transactions and receive the same refund ID. The primary key arbitrates the insert; the ledger row itself is the effect. A duplicate with different content is rejected rather than silently accepted.
2. The winning transaction commits with synchronous commit and fsync enabled, then its caller receives a simulated lost acknowledgement. An independent read sees one committed refund of -2,000 cents before another delivery retries it. The duplicate and the retry add no new effect.
3. A separate scenario sends the same deliveries serially. The CLI compares the full ordered event rows, payout rows and replay counters, not just the $77 total. A difference exits with an error.

### What survives a worker restart?

The same demo and integration suite also run two fresh databases. In each, a separate Go process inserts the synthetic refund and exits abruptly without acknowledging it. PostgreSQL stays up. The parent reads the refund from a separate connection **before** launching a fresh worker, which delivers the same refund ID twice. For comparison, the serial lost-ack fixture also delivers the refund three times overall.

| First worker exits | Refund visible before restart | First restarted delivery | Second restarted delivery | Duplicate deliveries ignored |
| --- | ---: | --- | --- | ---: |
| After the insert, immediately before `COMMIT` | 0 rows / $0.00 | Inserts the refund | Duplicate | 1 |
| After `COMMIT` returns, before acknowledgement | 1 row / -$20.00 | Duplicate | Duplicate | 2 |

Both exits produce no acknowledgement, but only the second loses an acknowledgement for a **committed** posting. The counters are observations for this run, not durable delivery receipts. The CLI compares all five final event rows and three reconciliation rows against the serial baseline: one -$20 refund, $77 posted against $75 bank, and $10 pending excluded.

**Scope:** This tests worker-process loss on synthetic data with PostgreSQL running, fsync on and synchronous commits. The [crash drill](#crash-drill) covers a database crash. Neither simulates power loss, disabled fsync, a real payment network, or exactly-once transport.

### Local load benchmark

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
