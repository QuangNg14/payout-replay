//go:build integration

package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

// command runs the program as a separate process, checks its exit code and returns what it printed.
func command(t *testing.T, ctx context.Context, code int, args ...string) string {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	out, err := exec.CommandContext(ctx, exe, args...).CombinedOutput()
	got := 0
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		got = exit.ExitCode()
	} else if err != nil {
		t.Fatal(err)
	}
	if got != code {
		t.Fatalf("%s: exit code %d, want %d\n%s", strings.Join(args, " "), got, code, out)
	}
	return string(out)
}

func contains(t *testing.T, text string, want ...string) {
	t.Helper()
	for _, w := range want {
		if !strings.Contains(text, w) {
			t.Fatalf("no %q in:\n%s", w, text)
		}
	}
}

func eventLines(t *testing.T, events ...Event) string {
	t.Helper()
	var b bytes.Buffer
	for _, e := range events {
		if err := json.NewEncoder(&b).Encode(e); err != nil {
			t.Fatal(err)
		}
	}
	return b.String()
}

func TestMigrate(t *testing.T) {
	ctx := testContext(t)
	open := func(name string) *sql.DB {
		db, err := openScenario(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		dsn, err := localDSN("payout_replay_" + name)
		if err != nil {
			t.Fatal(err)
		}
		t.Setenv("DATABASE_URL", dsn)
		return db
	}
	open("migrate_race")
	contains(t, command(t, ctx, exitFailed, "reconcile"), "schema is version 0", "run payout-replay migrate")
	first := 0
	for _, out := range concurrently(6, func(int) string { return command(t, ctx, exitDone, "migrate") }) {
		if strings.Contains(out, "version 2, was 0") {
			first++
		} else {
			contains(t, out, "version 2, was 2")
		}
	}
	if first != 1 {
		t.Errorf("%d processes created the schema", first)
	}
	contains(t, command(t, ctx, exitDone, "migrate"), "version 2, was 2")

	// Version 1 as the first release created it, with a row in it.
	db := open("migrate_upgrade")
	mustExec(t, ctx, db, schemaSQL)
	mustExec(t, ctx, db, `INSERT INTO ledger_events VALUES ('evt-1', 'po-1', 'charge', 'posted', 10000)`)
	contains(t, command(t, ctx, exitDone, "migrate"), "version 2, was 1")
	if got := ledger(t, ctx, db); !reflect.DeepEqual(got, []Event{charge}) {
		t.Errorf("the upgrade changed the ledger: %+v", got)
	}
	mustExec(t, ctx, db, `INSERT INTO payout_schema(version) VALUES (3)`)
	contains(t, command(t, ctx, exitFailed, "migrate"), "use a newer binary")
}

func TestLedgerIsAppendOnly(t *testing.T) {
	ctx := testContext(t)
	db := testLedger(t, ctx, "append_only")
	if _, err := accept(ctx, db, charge); err != nil {
		t.Fatal(err)
	}
	mustExec(t, ctx, db, `INSERT INTO bank_settlements VALUES ('po-1', 1);
		INSERT INTO bank_corrections(payout,old_cents,new_cents,note) VALUES ('po-1', 2, 1, 'typo')`)
	for _, change := range []string{
		`UPDATE ledger_events SET cents = 1`, `UPDATE ledger_events SET cents = 1 WHERE false`,
		`DELETE FROM ledger_events`, `TRUNCATE ledger_events`,
		`INSERT INTO ledger_events VALUES ('evt-1','po-1','charge','posted',1) ON CONFLICT (id) DO UPDATE SET cents = 1`,
		`UPDATE bank_corrections SET note = ''`, `DELETE FROM bank_corrections`, `TRUNCATE bank_corrections`,
	} {
		if _, err := db.ExecContext(ctx, change); err == nil || !strings.Contains(err.Error(), "is append-only") {
			t.Errorf("%s: %v", change, err)
		}
	}
	if got := ledger(t, ctx, db); !reflect.DeepEqual(got, []Event{charge}) {
		t.Errorf("ledger: %+v", got)
	}
}

func TestLoad(t *testing.T) {
	ctx := testContext(t)
	db := testLedger(t, ctx, "load")
	events, _, _ := drillData(60)
	good := eventLines(t, events...)

	bad := writeFile(t, "bad.jsonl", good+`{"id":"evt-x","payout":"po-1","kind":"charge","state":"posted","cents":1.5}`)
	contains(t, command(t, ctx, exitFailed, "load", bad), "nothing was loaded", "bad.jsonl line 301")
	if got := ledger(t, ctx, db); len(got) != 0 {
		t.Fatalf("an invalid file loaded %d events", len(got))
	}

	file := writeFile(t, "events.jsonl", good)
	contains(t, command(t, ctx, exitDone, "load", file, "-workers", "8"), "300 events: 300 posted, 0 duplicate, 0 rejected")
	contains(t, command(t, ctx, exitDone, "load", "-workers", "1", file), "300 events: 0 posted, 300 duplicate, 0 rejected")
	csv := writeFile(t, "more.csv", "id,payout,kind,state,cents\nevt-a,po-a,charge,posted,5\nevt-000000-charge,po-000000,charge,posted,10001\nevt-b,po-a,fee,posted,-1\n")
	contains(t, command(t, ctx, exitReview, "load", csv), "3 events: 2 posted, 0 duplicate, 1 rejected", "rejected evt-000000-charge")
	contains(t, command(t, ctx, exitDone, "deadletters"), "evt-000000-charge", "cents is 10001, the ledger has 10000")

	got := map[Event]bool{}
	for _, e := range ledger(t, ctx, db) {
		got[e] = true
	}
	for _, e := range append(events, Event{"evt-a", "po-a", "charge", "posted", 5, ""}, Event{"evt-b", "po-a", "fee", "posted", -1, ""}) {
		if !got[e] {
			t.Errorf("not in the ledger: %+v", e)
		}
	}
	if len(got) != 302 {
		t.Errorf("%d events in the ledger", len(got))
	}
	command(t, ctx, exitFailed, "load", "-workers", "0", file)
	command(t, ctx, exitFailed, "load", file, file)
	command(t, ctx, exitFailed, "load", "-unknown", file)
	t.Setenv("DATABASE_URL", "host=127.0.0.1 port=1 sslmode=disable")
	contains(t, command(t, ctx, exitFailed, "load", file), "connection refused")
}

func TestLoadStopsAtADatabaseError(t *testing.T) {
	ctx := testContext(t)
	db := testLedger(t, ctx, "load_error")
	events, _, _ := drillData(4)
	mustExec(t, ctx, db, `ALTER TABLE ledger_events ADD CONSTRAINT no_pending CHECK (state <> 'pending')`)
	file := writeFile(t, "events.jsonl", eventLines(t, events...))
	contains(t, command(t, ctx, exitFailed, "load", "-workers", "1", file), "20 events: 4 posted, 0 duplicate, 0 rejected", "run the same command again")
	mustExec(t, ctx, db, `ALTER TABLE ledger_events DROP CONSTRAINT no_pending`)
	contains(t, command(t, ctx, exitDone, "load", file), "16 posted, 4 duplicate")
}

func TestBank(t *testing.T) {
	ctx := testContext(t)
	db := testLedger(t, ctx, "bank")
	amounts := func() string {
		var s string
		if err := db.QueryRowContext(ctx, `SELECT string_agg(payout || '=' || cents, ' ' ORDER BY payout) FROM bank_settlements`).Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	first := writeFile(t, "first.csv", "payout,cents\npo-1,100\npo-2,200\n")
	contains(t, command(t, ctx, exitDone, "bank", first), "2 rows: 2 new, 0 unchanged, 0 corrected")
	contains(t, command(t, ctx, exitDone, "bank", first), "2 rows: 0 new, 2 unchanged, 0 corrected")

	changed := writeFile(t, "changed.jsonl", `{"payout":"po-0","cents":1}`+"\n"+`{"payout":"po-2","cents":250}`+"\n")
	contains(t, command(t, ctx, exitReview, "bank", changed), "payout po-2 is recorded as $2.00 and the file says $2.50", "nothing was recorded")
	if got := amounts(); got != "po-1=100 po-2=200" {
		t.Fatalf("a refused file changed the bank rows: %s", got)
	}
	contains(t, command(t, ctx, exitDone, "bank", "-correct", "restated by the bank", changed), "2 rows: 1 new, 0 unchanged, 1 corrected")
	contains(t, command(t, ctx, exitDone, "bank", "-correct", "again", changed), "0 new, 2 unchanged, 0 corrected")
	if got := amounts(); got != "po-0=1 po-1=100 po-2=250" {
		t.Errorf("bank rows: %s", got)
	}
	var corrections string
	if err := db.QueryRowContext(ctx, `SELECT string_agg(concat_ws(' ', payout, old_cents, new_cents, note), ';') FROM bank_corrections`).Scan(&corrections); err != nil {
		t.Fatal(err)
	}
	if corrections != "po-2 200 250 restated by the bank" {
		t.Errorf("corrections: %s", corrections)
	}
}

func TestReconcile(t *testing.T) {
	ctx := testContext(t)
	db := testLedger(t, ctx, "reconcile")
	add := func(events ...Event) {
		t.Helper()
		for _, e := range events {
			if _, err := accept(ctx, db, e); err != nil {
				t.Fatal(err)
			}
		}
	}
	bank := func(row string) {
		t.Helper()
		command(t, ctx, exitDone, "bank", "-correct", "test", writeFile(t, "bank.csv", "payout,cents\n"+row+"\n"))
	}
	pending := Event{"evt-3", "po-9", "charge", "pending", 50, ""}
	add(charge, Event{"evt-2", "po-1", "fee", "posted", -300, ""}, pending)
	contains(t, command(t, ctx, exitReview, "reconcile"), "ledger-only", "pending-only", "2 payouts, 1 unreconciled")
	contains(t, command(t, ctx, exitDone, "reconcile", "-bank-lag", "1h"), "awaiting-bank", "2 payouts, 0 unreconciled")
	contains(t, command(t, ctx, exitReview, "reconcile", "-bank-lag", "1us"), "ledger-only", "2 payouts, 1 unreconciled")
	bank("po-1,9700")
	contains(t, command(t, ctx, exitDone, "reconcile"), "matched", "2 payouts, 0 unreconciled")
	contains(t, command(t, ctx, exitDone, "reconcile", "-pending-older-than", "1h"), "0 unreconciled")
	time.Sleep(20 * time.Millisecond)
	contains(t, command(t, ctx, exitReview, "reconcile", "-pending-older-than", "10ms"), "0 unreconciled", "overdue pending: evt-3")
	bank("po-1,9699")
	contains(t, command(t, ctx, exitReview, "reconcile"), "variance", "$0.01")
	bank("po-1,9700")
	bank("po-5,1")
	contains(t, command(t, ctx, exitReview, "reconcile"), "bank-only")

	var got reportJSON
	if err := json.Unmarshal([]byte(command(t, ctx, exitReview, "reconcile", "-json", "-pending-older-than", "10ms")), &got); err != nil {
		t.Fatal(err)
	}
	total, zero, one := int64(9700), int64(0), int64(1)
	if want := []payoutJSON{
		{"po-1", "matched", &total, &total, &zero, 0}, {"po-5", "bank-only", nil, &one, nil, 0}, {"po-9", "pending-only", nil, nil, nil, 50},
	}; !reflect.DeepEqual(got.Payouts, want) || len(got.Overdue) != 1 || got.Overdue[0].Event != pending || got.Overdue[0].ReceivedAt.IsZero() {
		t.Errorf("JSON report: %+v", got)
	}

	// The posted event may come first, may be repeated, and settles a pending one of its own payout only.
	add(Event{"evt-5", "po-9", "charge", "posted", 45, "evt-4"}, Event{"evt-4", "po-9", "charge", "pending", 50, ""},
		Event{"evt-6", "po-1", "charge", "posted", 1, "evt-3"}, Event{"evt-7", "po-1", "charge", "posted", 1, ""})
	bank("po-1,9702")
	bank("po-9,45")
	bank("po-5,1")
	contains(t, command(t, ctx, exitReview, "reconcile", "-pending-older-than", "1us"), "3 payouts, 1 unreconciled", "$0.50", "overdue pending: evt-3")
	add(Event{"evt-8", "po-9", "charge", "posted", 5, "evt-3"})
	bank("po-9,50")
	got = reportJSON{}
	if err := json.Unmarshal([]byte(command(t, ctx, exitReview, "reconcile", "-json", "-pending-older-than", "1us")), &got); err != nil {
		t.Fatal(err)
	}
	fifty := int64(50)
	if last := got.Payouts[len(got.Payouts)-1]; !reflect.DeepEqual(last, payoutJSON{"po-9", "matched", &fifty, &fifty, &zero, 0}) || len(got.Overdue) != 0 {
		t.Errorf("both pending events are settled: %+v", got)
	}

	// A canceled authorization leaves nothing to reconcile.
	add(Event{"evt-9", "po-7", "charge", "pending", 60, ""})
	contains(t, command(t, ctx, exitReview, "reconcile", "-pending-older-than", "1us"), "4 payouts", "po-7", "overdue pending: evt-9")
	add(Event{"evt-10", "po-7", "charge", "void", 60, "evt-9"},
		Event{"evt-11", "po-1", "charge", "pending", 7, ""}, Event{"evt-12", "po-1", "charge", "void", 7, "evt-11"})
	if out := command(t, ctx, exitReview, "reconcile", "-pending-older-than", "1us"); strings.Contains(out, "po-7") || strings.Contains(out, "overdue") {
		t.Errorf("a canceled event is still reported:\n%s", out)
	}
	bank("po-7,60")
	contains(t, command(t, ctx, exitReview, "reconcile"), "4 payouts, 2 unreconciled")

	changed := Event{"evt-8", "po-9", "charge", "posted", 5, "evt-4"}
	if outcome, err := accept(ctx, db, changed); outcome != conflict || err != nil {
		t.Errorf("another settled event under the same ID: %s, %v", outcome, err)
	}
	contains(t, command(t, ctx, exitDone, "deadletters"), "settles is evt-4, the ledger has evt-3")

	mustExec(t, ctx, db, `ALTER TABLE bank_settlements RENAME TO gone`)
	contains(t, command(t, ctx, exitFailed, "reconcile"), `"bank_settlements" does not exist`)
	t.Setenv("DATABASE_URL", "host=127.0.0.1 port=1 sslmode=disable")
	command(t, ctx, exitFailed, "reconcile")
}

func TestRedeliver(t *testing.T) {
	ctx := testContext(t)
	db := testLedger(t, ctx, "redeliver")
	other := charge
	other.ID = "evt-2"
	file := writeFile(t, "events.jsonl", eventLines(t, other, charge))
	contains(t, command(t, ctx, exitDone, "redeliver", "-id", "evt-1", "-from", file),
		"before  no receipt\nafter   evt-1  po-1  charge  posted  $100.00  received ", "\nposted\n")
	contains(t, command(t, ctx, exitDone, "redeliver", "-id", "evt-1", "-from", file), "before  evt-1  po-1", "after   evt-1  po-1", "\nduplicate, nothing changed\n")
	changed := charge
	changed.Cents = 1
	contains(t, command(t, ctx, exitReview, "redeliver", "-id", "evt-1", "-from", writeFile(t, "changed.jsonl", eventLines(t, changed))),
		"after   evt-1  po-1  charge  posted  $100.00", "\nrefused")
	contains(t, command(t, ctx, exitFailed, "redeliver", "-id", "evt-9", "-from", file), `no event "evt-9"`)
	command(t, ctx, exitFailed, "redeliver", "-id", "evt-1")
	if got := ledger(t, ctx, db); !reflect.DeepEqual(got, []Event{charge}) {
		t.Errorf("ledger: %+v", got)
	}
}

func TestDeadLetters(t *testing.T) {
	ctx := testContext(t)
	db := testLedger(t, ctx, "deadletters")
	changed := charge
	changed.Cents = 1
	for _, e := range []Event{charge, changed, changed} {
		if _, err := accept(ctx, db, e); err != nil {
			t.Fatal(err)
		}
	}
	contains(t, command(t, ctx, exitDone, "deadletters"), "evt-1  2           ", "cents is 1, the ledger has 10000")
	command(t, ctx, exitFailed, "deadletters", "resolve", "1")
	command(t, ctx, exitFailed, "deadletters", "resolve", "7", "-note", "no such number")
	command(t, ctx, exitDone, "deadletters", "resolve", "1", "-note", "sender's bug, ledger is right")
	contains(t, command(t, ctx, exitFailed, "deadletters", "resolve", "1", "-note", "second note"), "not open")
	if outcome, err := accept(ctx, db, changed); outcome != conflict || err != nil {
		t.Fatalf("%s, %v", outcome, err)
	}
	if out := command(t, ctx, exitDone, "deadletters"); strings.Contains(out, "evt-1") {
		t.Errorf("a resolved dead letter is listed as open:\n%s", out)
	}
	contains(t, command(t, ctx, exitDone, "deadletters", "-all"), "evt-1  3 ", "sender's bug, ledger is right")
}

func TestUsage(t *testing.T) {
	ctx := testContext(t)
	contains(t, command(t, ctx, exitFailed, "unknown"), "usage: payout-replay")
	contains(t, command(t, ctx, exitDone, "help"), "usage: payout-replay")
	t.Setenv("DATABASE_URL", "")
	contains(t, command(t, ctx, exitFailed, "migrate"), "set DATABASE_URL")
	t.Setenv("DATABASE_URL", "host=127.0.0.1 port=1 sslmode=disable")
	contains(t, command(t, ctx, exitFailed, "serve"), "set one of WEBHOOK_SECRETS")
}

func TestCrashDrill(t *testing.T) {
	if os.Getenv("PAYOUT_PGDATA") == "" {
		t.Fatal("run through scripts/local.py")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	r, err := drill(ctx, filepath.Base(t.Name()), drillPlan{payouts: 1000, senders: 16, kills: 12, crashes: 3})
	if err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	r.print(&out)
	t.Logf("\n%s", out.String())
	if r.kills != 12 || r.crashes != 3 || r.attempts <= r.deliveries {
		t.Errorf("the drill did not disturb the stream: %+v", r)
	}
}
