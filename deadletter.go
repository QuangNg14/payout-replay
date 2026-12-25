package main

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	posted    = "posted"
	duplicate = "duplicate"
	conflict  = "conflict"
)

// accept posts an event and returns only once its outcome is committed. If the ID is already in
// the ledger with different content, what it commits is a dead letter. After an error the event
// may or may not be in the ledger; sending it again is safe either way.
func accept(ctx context.Context, db *sql.DB, e Event) (string, error) {
	tx, err := begin(ctx, db)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	outcome := duplicate
	inserted, err := post(ctx, tx, e)
	if errors.Is(err, errChangedEvent) {
		outcome, err = conflict, recordDeadLetter(ctx, tx, e)
	} else if inserted {
		outcome = posted
	}
	if err != nil {
		return "", err
	}
	if err := tx.Commit(); err != nil {
		return "", fmt.Errorf("commit event %q, outcome unknown: %w", e.ID, err)
	}
	return outcome, nil
}

type Receipt struct {
	Event
	ReceivedAt time.Time `json:"received_at"`
}

type querier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func findReceipt(ctx context.Context, q querier, id string) (Receipt, error) {
	var r Receipt
	err := q.QueryRowContext(ctx, `SELECT id,payout,kind,state,cents,settles,received_at FROM ledger_events WHERE id = $1`, id).
		Scan(&r.ID, &r.Payout, &r.Kind, &r.State, &r.Cents, &r.Settles, &r.ReceivedAt)
	return r, err
}

// The counter is the only thing a repeated delivery changes, resolved or not: an operator has
// already judged this exact content.
func recordDeadLetter(ctx context.Context, tx *sql.Tx, e Event) error {
	r, err := findReceipt(ctx, tx, e.ID)
	if err != nil {
		return fmt.Errorf("read receipt %q: %w", e.ID, err)
	}
	var differs []string
	for _, f := range []struct{ name, got, want string }{
		{"payout", e.Payout, r.Payout}, {"kind", e.Kind, r.Kind}, {"state", e.State, r.State},
		{"cents", fmt.Sprint(e.Cents), fmt.Sprint(r.Cents)},
		{"settles", cmp.Or(e.Settles, "nothing"), cmp.Or(r.Settles, "nothing")},
	} {
		if f.got != f.want {
			differs = append(differs, fmt.Sprintf("%s is %s, the ledger has %s", f.name, f.got, f.want))
		}
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO dead_letters(event_id,payout,kind,state,cents,settles,reason)
		VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT (event_id,payout,kind,state,cents,settles)
		DO UPDATE SET deliveries = dead_letters.deliveries + 1, last_seen = now()`,
		e.ID, e.Payout, e.Kind, e.State, e.Cents, e.Settles, strings.Join(differs, "; "))
	if err != nil {
		return fmt.Errorf("record dead letter for %q: %w", e.ID, err)
	}
	return nil
}

type DeadLetter struct {
	Number     int64
	Event      Event
	Reason     string
	Deliveries int64
	LastSeen   time.Time
	Note       *string
}

func deadLetters(ctx context.Context, db *sql.DB, all bool) ([]DeadLetter, error) {
	rows, err := db.QueryContext(ctx, `SELECT id,event_id,payout,kind,state,cents,settles,reason,deliveries,last_seen,note
		FROM dead_letters WHERE $1 OR resolved_at IS NULL ORDER BY id`, all)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var letters []DeadLetter
	for rows.Next() {
		var d DeadLetter
		e := &d.Event
		if err := rows.Scan(&d.Number, &e.ID, &e.Payout, &e.Kind, &e.State, &e.Cents, &e.Settles, &d.Reason, &d.Deliveries, &d.LastSeen, &d.Note); err != nil {
			return nil, err
		}
		letters = append(letters, d)
	}
	return letters, rows.Err()
}

// resolve reports false if there is no open dead letter with that number, so a note is never overwritten.
func resolve(ctx context.Context, db *sql.DB, number int64, note string) (bool, error) {
	r, err := db.ExecContext(ctx, `UPDATE dead_letters SET resolved_at = now(), note = $2
		WHERE id = $1 AND resolved_at IS NULL`, number, note)
	if err != nil {
		return false, err
	}
	n, err := r.RowsAffected()
	return n == 1, err
}
