//go:build integration

package main

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"reflect"
	"testing"
	"time"
)

func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "refund-worker" {
		os.Exit(workerMain(os.Args[1:]))
	}
	os.Exit(m.Run())
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func testDB(t *testing.T, ctx context.Context, name string) *sql.DB {
	t.Helper()
	db, err := openScenario(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if _, err = db.ExecContext(ctx, schemaSQL); err != nil {
		t.Fatal(err)
	}
	return db
}

func TestPostgresSerialAndConcurrentReplay(t *testing.T) {
	ctx := testContext(t)
	f, err := loadFixture()
	if err != nil {
		t.Fatal(err)
	}
	serial, err := runScenario(ctx, f, false)
	if err != nil {
		t.Fatal(err)
	}
	workers, err := runScenario(ctx, f, true)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(serial, workers) {
		t.Fatalf("serial and workers differ:\n%+v\n%+v", serial, workers)
	}
	if workers.Replay != (Replay{LostAcks: 1, Duplicates: 2, BeforeRetryRows: 1, BeforeRetryCents: -2000}) {
		t.Fatalf("unexpected refund delivery outcomes: %+v", workers.Replay)
	}
	refunds := 0
	for _, e := range workers.Events {
		if e.Kind == "refund" {
			refunds++
			if e.Cents != -2000 || e.ID != "evt-refund" || e.State != "posted" {
				t.Fatalf("unexpected refund: %+v", e)
			}
		}
	}
	if refunds != 1 || len(workers.Events) != 5 || len(workers.Settlements) != 3 {
		t.Fatalf("unexpected final state: %+v", workers)
	}
	first, ledgerOnly, bankOnly := workers.Settlements[0], workers.Settlements[1], workers.Settlements[2]
	if first.Payout != "po-fern" || first.Status() != "variance" || *first.Expected != 7700 ||
		*first.Bank != 7500 || *first.Variance != 200 || first.Pending != 1000 {
		t.Errorf("wrong payout reconciliation: %+v", first)
	}
	if ledgerOnly.Payout != "po-reed" || ledgerOnly.Status() != "ledger-only" || *ledgerOnly.Expected != 7500 || ledgerOnly.Variance != nil {
		t.Errorf("unrelated ledger payout was matched: %+v", ledgerOnly)
	}
	if bankOnly.Payout != "po-willow" || bankOnly.Status() != "bank-only" || *bankOnly.Bank != 7700 || bankOnly.Variance != nil {
		t.Errorf("unrelated bank payout was matched: %+v", bankOnly)
	}
}

func TestPostgresCommitVisibleAfterLostAcknowledgement(t *testing.T) {
	ctx := testContext(t)
	db := testDB(t, ctx, "ack")
	db.SetMaxIdleConns(0) // Each delivery and the independent read use a fresh connection.
	refund := Event{"id", "payout", "refund", "posted", -2000}
	if _, err := deliver(ctx, db, refund, true); !errors.Is(err, errLostAck) {
		t.Fatalf("expected lost acknowledgement, got %v", err)
	}
	var before int64
	if err := db.QueryRowContext(ctx, `SELECT cents FROM ledger_events WHERE id='id'`).Scan(&before); err != nil || before != -2000 {
		t.Fatalf("committed effect not visible before retry: %d, %v", before, err)
	}
	if inserted, err := deliver(ctx, db, refund, false); err != nil || inserted {
		t.Fatalf("retry inserted=%v, err=%v", inserted, err)
	}
	var rows, amount int64
	if err := db.QueryRowContext(ctx, `SELECT count(*),sum(cents) FROM ledger_events`).Scan(&rows, &amount); err != nil || rows != 1 || amount != -2000 {
		t.Fatalf("after retry: %d rows, %d cents, %v", rows, amount, err)
	}
}

func TestPostgresRejectsChangedReplayAndInvalidPosting(t *testing.T) {
	ctx := testContext(t)
	db := testDB(t, ctx, "conflict")
	e := Event{"id", "payout", "fee", "posted", 3}
	if _, err := deliver(ctx, db, e, false); err == nil {
		t.Fatal("positive fee accepted")
	}

	e.Cents = -3
	if ok, err := deliver(ctx, db, e, false); !ok || err != nil {
		t.Fatalf("valid posting after rollback: inserted=%v err=%v", ok, err)
	}
	e.Cents = -500
	if _, err := deliver(ctx, db, e, false); !errors.Is(err, errChangedEvent) {
		t.Fatalf("expected conflicting replay, got %v", err)
	}
	rows, err := report(ctx, db)
	if err != nil || len(rows) != 1 || *rows[0].Expected != -3 {
		t.Fatalf("original posting not preserved: %+v, %v", rows, err)
	}
}

func TestPostgresWorkerExitAndRestart(t *testing.T) {
	f, err := loadFixture()
	if err != nil {
		t.Fatal(err)
	}
	ctx := testContext(t)
	db, err := openScenario(ctx, "crash_reference")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	serial, err := exercise(ctx, db, f, func(e Event) (Replay, error) { return replay(ctx, db, e, false) })
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		boundary string
		want     Replay
	}{
		{beforeCommit, Replay{RetryInserts: 1, Duplicates: 1}},
		{afterCommit, Replay{LostAcks: 1, Duplicates: 2, BeforeRetryRows: 1, BeforeRetryCents: -2000}},
	} {
		t.Run(tc.boundary, func(t *testing.T) {
			got, err := crashScenario(testContext(t), f, tc.boundary)
			if err != nil {
				t.Fatal(err)
			}
			if got.Replay != tc.want || got.Replay.RetryInserts+got.Replay.Duplicates != serial.Replay.Duplicates {
				t.Fatalf("replay=%+v want=%+v; serial=%+v", got.Replay, tc.want, serial.Replay)
			}
			if !reflect.DeepEqual(got.Events, serial.Events) || !reflect.DeepEqual(got.Settlements, serial.Settlements) {
				t.Fatalf("recovered events or settlements differ from serial: %+v", got)
			}
			refunds := 0
			for _, e := range got.Events {
				if e.Kind == "refund" && e.State == "posted" && e.Cents == -2000 {
					refunds++
				}
			}
			payout := got.Settlements[0]
			if refunds != 1 || payout.Payout != "po-fern" || payout.Status() != "variance" ||
				*payout.Expected != 7700 || *payout.Bank != 7500 || *payout.Variance != 200 {
				t.Fatalf("unexpected refund count %d or reconciliation %+v", refunds, payout)
			}
			t.Logf("before retry: %d rows, %d cents; committed without ack: %d; restart inserted: %d; duplicates: %d; final posted/bank/variance: %d/%d/%d cents",
				got.Replay.BeforeRetryRows, got.Replay.BeforeRetryCents, got.Replay.LostAcks, got.Replay.RetryInserts, got.Replay.Duplicates, *payout.Expected, *payout.Bank, *payout.Variance)
		})
	}
}
