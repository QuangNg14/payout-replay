package main

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"time"
)

//go:embed schema.sql
var schemaSQL string

//go:embed reconcile.sql
var reconcileSQL string

type Event struct {
	ID     string `json:"id"`
	Payout string `json:"payout"`
	Kind   string `json:"kind"`
	State  string `json:"state"`
	Cents  int64  `json:"cents"`
	// Settles is the ID of the pending event that this one replaces, or cancels if its state is void.
	Settles string `json:"settles,omitempty"`
}

var errLostAck = errors.New("acknowledgement lost after commit")
var errChangedEvent = errors.New("event ID reused with different content")

// The receipt is the ledger entry: there is no second balance write to double-apply.
func receive(ctx context.Context, tx *sql.Tx, e Event, loseAck bool) (bool, error) {
	defer tx.Rollback()
	inserted, err := post(ctx, tx, e)
	if err != nil {
		return false, err
	}
	if err = tx.Commit(); err != nil {
		return false, fmt.Errorf("commit event %q: %w", e.ID, err)
	}
	if inserted && loseAck {
		return false, errLostAck
	}
	return inserted, nil
}

func post(ctx context.Context, tx *sql.Tx, e Event) (bool, error) {
	r, err := tx.ExecContext(ctx, `INSERT INTO ledger_events(id,payout,kind,state,cents,settles)
		VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT (id) DO NOTHING`, e.ID, e.Payout, e.Kind, e.State, e.Cents, e.Settles)
	if err != nil {
		return false, fmt.Errorf("insert event %q: %w", e.ID, err)
	}
	n, err := r.RowsAffected()
	if err != nil {
		return false, err
	}
	if n == 0 {
		// At READ COMMITTED this next statement sees the winning transaction.
		var same bool
		err = tx.QueryRowContext(ctx, `SELECT (payout,kind,state,cents,settles) = ($2,$3,$4,$5,$6)
			FROM ledger_events WHERE id = $1`, e.ID, e.Payout, e.Kind, e.State, e.Cents, e.Settles).Scan(&same)
		if err != nil {
			return false, fmt.Errorf("compare event %q: %w", e.ID, err)
		}
		if !same {
			return false, fmt.Errorf("%w: %s", errChangedEvent, e.ID)
		}
	}
	return n == 1, nil
}

func begin(ctx context.Context, db *sql.DB) (*sql.Tx, error) {
	return db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

func deliver(ctx context.Context, db *sql.DB, e Event, loseAck bool) (bool, error) {
	tx, err := begin(ctx, db)
	if err != nil {
		return false, err
	}
	return receive(ctx, tx, e, loseAck)
}

type Settlement struct {
	Payout   string
	Expected *int64
	Bank     *int64
	Variance *int64
	Pending  int64 // without the events that another has settled
	Waiting  bool  // for a bank row that is not due yet
}

func (s Settlement) Status() string {
	switch {
	case s.Expected == nil && s.Bank == nil:
		return "pending-only"
	case s.Expected == nil:
		return "bank-only"
	case s.Bank == nil && s.Waiting:
		return "awaiting-bank"
	case s.Bank == nil:
		return "ledger-only"
	case *s.Variance != 0:
		return "variance"
	default:
		return "matched"
	}
}

// unreconciled is false while there is nothing to match: no event is posted, or the bank row is not due yet.
func (s Settlement) unreconciled() bool {
	switch s.Status() {
	case "variance", "ledger-only", "bank-only":
		return true
	}
	return false
}

// report calls a payout without a bank row ledger-only once bankLag has passed since its last posted event.
func report(ctx context.Context, db *sql.DB, bankLag time.Duration) ([]Settlement, error) {
	var result []Settlement
	err := eachSettlement(ctx, db, bankLag, func(s Settlement) { result = append(result, s) })
	return result, err
}

func eachSettlement(ctx context.Context, db *sql.DB, bankLag time.Duration, f func(Settlement)) error {
	rows, err := db.QueryContext(ctx, reconcileSQL, bankLag.Microseconds())
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var s Settlement
		if err := rows.Scan(&s.Payout, &s.Expected, &s.Bank, &s.Variance, &s.Pending, &s.Waiting); err != nil {
			return err
		}
		f(s)
	}
	return rows.Err()
}
