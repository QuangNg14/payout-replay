package main

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
)

//go:embed fixtures/settlement.json
var fixtureJSON []byte

type Fixture struct {
	Events []Event
	Bank   []struct {
		Payout string
		Cents  int64
	}
	RedeliverID string `json:"redeliver_id"`
}

func loadFixture() (Fixture, error) {
	var f Fixture
	err := json.Unmarshal(fixtureJSON, &f)
	return f, err
}

type Replay struct {
	LostAcks         int
	Duplicates       int
	RetryInserts     int
	BeforeRetryRows  int
	BeforeRetryCents int64
}

func (r *Replay) observe(ctx context.Context, db *sql.DB, event Event) error {
	return db.QueryRowContext(ctx, `SELECT count(*), COALESCE(sum(cents),0)
		FROM ledger_events WHERE id=$1 AND state='posted'`, event.ID).Scan(&r.BeforeRetryRows, &r.BeforeRetryCents)
}

// Both modes send the same three deliveries. Only scheduling changes.
func replay(ctx context.Context, db *sql.DB, event Event, parallel bool) (Replay, error) {
	var r Replay
	count := func(inserted bool, err error) error {
		switch {
		case errors.Is(err, errLostAck):
			r.LostAcks++
		case err != nil:
			return err
		case !inserted:
			r.Duplicates++
		default:
			return errors.New("new posting received an unexpected acknowledgement")
		}
		return nil
	}
	if parallel {
		// Keep two separate backend transactions open before releasing either worker.
		left, err := begin(ctx, db)
		if err != nil {
			return r, err
		}
		right, err := begin(ctx, db)
		if err != nil {
			left.Rollback()
			return r, err
		}
		type delivery struct {
			inserted bool
			err      error
		}
		start := make(chan struct{})
		results := make(chan delivery, 2)
		for _, tx := range []*sql.Tx{left, right} {
			go func(tx *sql.Tx) {
				<-start
				inserted, err := receive(ctx, tx, event, true)
				results <- delivery{inserted, err}
			}(tx)
		}
		close(start)
		var deliveryErr error
		for i := 0; i < 2; i++ {
			d := <-results
			deliveryErr = errors.Join(deliveryErr, count(d.inserted, d.err))
		}
		if deliveryErr != nil {
			return r, deliveryErr
		}
	} else {
		for i := 0; i < 2; i++ {
			if err := count(deliver(ctx, db, event, true)); err != nil {
				return r, err
			}
		}
	}
	if err := r.observe(ctx, db, event); err != nil {
		return r, err
	}
	if r.LostAcks != 1 || r.Duplicates != 1 || r.BeforeRetryRows != 1 || r.BeforeRetryCents != event.Cents {
		return r, fmt.Errorf("unexpected database state before retry: %+v", r)
	}
	inserted, err := deliver(ctx, db, event, false)
	if err != nil {
		return r, err
	}
	if inserted {
		return r, errors.New("retry posted a second effect")
	}
	r.Duplicates++
	return r, nil
}

type Outcome struct {
	Replay      Replay
	Settlements []Settlement
	Events      []Event
}

func initialize(ctx context.Context, db *sql.DB, f Fixture) error {
	if _, err := migrate(ctx, db); err != nil {
		return fmt.Errorf("initialize empty ledger: %w", err)
	}
	for _, b := range f.Bank {
		if _, err := db.ExecContext(ctx, `INSERT INTO bank_settlements(payout,cents) VALUES ($1,$2)`, b.Payout, b.Cents); err != nil {
			return err
		}
	}
	return nil
}

func exercise(ctx context.Context, db *sql.DB, f Fixture, redeliver func(Event) (Replay, error)) (Outcome, error) {
	var o Outcome
	if err := initialize(ctx, db, f); err != nil {
		return o, err
	}
	var err error
	for _, e := range f.Events {
		if e.ID == f.RedeliverID {
			o.Replay, err = redeliver(e)
		} else {
			_, err = deliver(ctx, db, e, false)
		}
		if err != nil {
			return o, err
		}
	}
	return snapshot(ctx, db, o)
}

func snapshot(ctx context.Context, db *sql.DB, o Outcome) (Outcome, error) {
	var err error
	o.Settlements, err = report(ctx, db, 0)
	if err != nil {
		return o, err
	}
	rows, err := db.QueryContext(ctx, `SELECT id,payout,kind,state,cents,settles FROM ledger_events ORDER BY id`)
	if err != nil {
		return o, err
	}
	defer rows.Close()
	for rows.Next() {
		var e Event
		if err := rows.Scan(&e.ID, &e.Payout, &e.Kind, &e.State, &e.Cents, &e.Settles); err != nil {
			return o, err
		}
		o.Events = append(o.Events, e)
	}
	return o, rows.Err()
}
