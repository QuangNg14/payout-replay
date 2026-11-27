package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"time"
)

const (
	beforeCommit = "before_commit"
	afterCommit  = "after_commit"
	crashExit    = 73
)

func crashScenario(ctx context.Context, f Fixture, boundary string) (Outcome, error) {
	db, err := openScenario(ctx, boundary)
	if err != nil {
		return Outcome{}, err
	}
	defer db.Close()
	return exercise(ctx, db, f, func(e Event) (Replay, error) {
		return restartRefund(ctx, db, boundary, e)
	})
}

func restartRefund(ctx context.Context, db *sql.DB, boundary string, e Event) (Replay, error) {
	var r Replay
	exe, err := os.Executable()
	if err != nil {
		return r, err
	}
	run := func(action string) ([]byte, error) {
		cmd := exec.CommandContext(ctx, exe, "refund-worker", boundary, action)
		cmd.Stderr = os.Stderr
		return cmd.Output()
	}
	out, err := run("crash")
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != crashExit || len(out) != 0 {
		return r, fmt.Errorf("worker did not exit at %s without an acknowledgement: %v, stdout=%q", boundary, err, out)
	}
	if err := r.observe(ctx, db, e); err != nil {
		return r, err
	}
	if boundary == afterCommit {
		if r.BeforeRetryRows != 1 || r.BeforeRetryCents != e.Cents {
			return r, fmt.Errorf("committed refund not visible after exit: %+v", r)
		}
		r.LostAcks++
	} else if r.BeforeRetryRows != 0 || r.BeforeRetryCents != 0 {
		return r, fmt.Errorf("uncommitted refund survived exit: %+v", r)
	}
	out, err = run("retry")
	if err != nil {
		return r, fmt.Errorf("restarted worker: %w", err)
	}
	var inserts []bool
	if err := json.Unmarshal(out, &inserts); err != nil || len(inserts) != 2 {
		return r, fmt.Errorf("unexpected retry acknowledgements: %q", out)
	}
	if inserts[0] != (boundary == beforeCommit) || inserts[1] {
		return r, fmt.Errorf("unexpected retry effects at %s: %v", boundary, inserts)
	}
	for _, inserted := range inserts {
		if inserted {
			r.RetryInserts++
		} else {
			r.Duplicates++
		}
	}
	return r, nil
}

// The integration test executable dispatches the same worker as the demo executable.
func workerMain(args []string) int {
	if len(args) != 3 || args[0] != "refund-worker" ||
		(args[1] != beforeCommit && args[1] != afterCommit) || (args[2] != "crash" && args[2] != "retry") {
		fmt.Fprintln(os.Stderr, "expected refund-worker <before_commit|after_commit> <crash|retry>")
		return 2
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := refundWorker(ctx, args[1], args[2]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

func refundWorker(ctx context.Context, boundary, action string) error {
	f, err := loadFixture()
	if err != nil {
		return err
	}
	var refund Event
	for _, e := range f.Events {
		if e.ID == f.RedeliverID {
			refund = e
			break
		}
	}
	if refund.ID == "" {
		return errors.New("fixture has no refund to replay")
	}
	db, err := connectLocal("payout_replay_" + boundary)
	if err != nil {
		return err
	}
	defer db.Close()
	if action == "retry" {
		var applied [2]bool
		for i := range applied {
			applied[i], err = deliver(ctx, db, refund, false)
			if err != nil {
				return err
			}
		}
		return json.NewEncoder(os.Stdout).Encode(applied)
	}
	tx, err := begin(ctx, db)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	applied, err := post(ctx, tx, refund)
	if err != nil {
		return err
	}
	if !applied {
		return errors.New("expected a fresh refund insert at the crash boundary")
	}
	if boundary == afterCommit {
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit before worker exit: %w", err)
		}
	}
	// Deliberately skip deferred cleanup and emit no acknowledgement.
	os.Exit(crashExit)
	return nil
}
