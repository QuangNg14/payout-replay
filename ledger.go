package main

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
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
	r, err := tx.ExecContext(ctx, `INSERT INTO ledger_events(id,payout,kind,state,cents)
		VALUES ($1,$2,$3,$4,$5) ON CONFLICT (id) DO NOTHING`, e.ID, e.Payout, e.Kind, e.State, e.Cents)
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
		err = tx.QueryRowContext(ctx, `SELECT (payout,kind,state,cents) = ($2,$3,$4,$5)
			FROM ledger_events WHERE id = $1`, e.ID, e.Payout, e.Kind, e.State, e.Cents).Scan(&same)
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
	Pending  int64
}

func (s Settlement) Status() string {
	switch {
	case s.Expected == nil && s.Bank == nil:
		return "pending-only"
	case s.Expected == nil:
		return "bank-only"
	case s.Bank == nil:
		return "ledger-only"
	case *s.Variance != 0:
		return "variance"
	default:
		return "matched"
	}
}

func report(ctx context.Context, db *sql.DB) ([]Settlement, error) {
	rows, err := db.QueryContext(ctx, reconcileSQL)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []Settlement
	for rows.Next() {
		var s Settlement
		if err := rows.Scan(&s.Payout, &s.Expected, &s.Bank, &s.Variance, &s.Pending); err != nil {
			return nil, err
		}
		result = append(result, s)
	}
	return result, rows.Err()
}
