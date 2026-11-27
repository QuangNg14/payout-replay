package main

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"os"
	"reflect"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/lib/pq"
)

func connectLocal(name string) (*sql.DB, error) {
	port, err := strconv.ParseUint(os.Getenv("PAYOUT_PORT"), 10, 16)
	if err != nil || port == 0 {
		return nil, fmt.Errorf("run with scripts/local.py to start a disposable PostgreSQL cluster")
	}
	dsn := fmt.Sprintf("host=127.0.0.1 port=%d sslmode=disable user=replay_demo connect_timeout=3 ", port)
	return sql.Open("postgres", dsn+"dbname="+name)
}

// Each scenario owns a new database inside the disposable cluster.
func openScenario(ctx context.Context, name string) (*sql.DB, error) {
	admin, err := connectLocal("postgres")
	if err != nil {
		return nil, err
	}
	defer admin.Close()
	var safe bool
	err = admin.QueryRowContext(ctx, `SELECT current_setting('cluster_name')='payout_replay_demo'
		AND current_setting('fsync')='on' AND current_setting('synchronous_commit')='on'`).Scan(&safe)
	if err != nil {
		return nil, err
	}
	if !safe {
		return nil, fmt.Errorf("refusing to initialize: expected a payout demo cluster with durable commits")
	}
	dbName := "payout_replay_" + name
	if _, err := admin.ExecContext(ctx, "CREATE DATABASE "+pq.QuoteIdentifier(dbName)); err != nil {
		return nil, fmt.Errorf("create fresh scenario database: %w", err)
	}
	return connectLocal(dbName)
}

func cents(n *int64) string {
	if n == nil {
		return "-"
	}
	all := strconv.FormatInt(*n, 10)
	digits := strings.TrimPrefix(all, "-")
	sign := all[:len(all)-len(digits)]
	if len(digits) < 3 {
		digits = strings.Repeat("0", 3-len(digits)) + digits
	}
	return sign + "$" + digits[:len(digits)-2] + "." + digits[len(digits)-2:]
}

func runScenario(ctx context.Context, f Fixture, parallel bool) (Outcome, error) {
	name := "serial"
	if parallel {
		name = "workers"
	}
	db, err := openScenario(ctx, name)
	if err != nil {
		return Outcome{}, err
	}
	defer db.Close()
	return exercise(ctx, db, f, func(e Event) (Replay, error) { return replay(ctx, db, e, parallel) })
}

func demo(ctx context.Context, w io.Writer) error {
	f, err := loadFixture()
	if err != nil {
		return err
	}
	serial, err := runScenario(ctx, f, false)
	if err != nil {
		return err
	}
	workers, err := runScenario(ctx, f, true)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(serial, workers) {
		return fmt.Errorf("serial and two-worker results differ")
	}
	fmt.Fprintln(w, "Synthetic USD settlement | variance = posted ledger - bank")
	out := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(out, "PAYOUT\tPOSTED\tBANK\tVARIANCE\tPENDING (excluded)\tSTATUS")
	for _, s := range workers.Settlements {
		fmt.Fprintf(out, "%s\t%s\t%s\t%s\t%s\t%s\n", s.Payout, cents(s.Expected), cents(s.Bank), cents(s.Variance), cents(&s.Pending), s.Status())
	}
	if err := out.Flush(); err != nil {
		return err
	}
	r := workers.Replay
	fmt.Fprintf(w, "\n%s: %d lost acknowledgement; before retry: %d refund row (%s); %d duplicate deliveries ignored in total.\n",
		f.RedeliverID, r.LostAcks, r.BeforeRetryRows, cents(&r.BeforeRetryCents), r.Duplicates)
	fmt.Fprintf(w, "Serial = two workers: %d event rows and %d payout rows agree.\n", len(workers.Events), len(workers.Settlements))
	for _, boundary := range []string{beforeCommit, afterCommit} {
		recovered, err := crashScenario(ctx, f, boundary)
		if err != nil {
			return fmt.Errorf("%s: %w", boundary, err)
		}
		r := recovered.Replay
		if !reflect.DeepEqual(serial.Events, recovered.Events) || !reflect.DeepEqual(serial.Settlements, recovered.Settlements) ||
			r.RetryInserts+r.Duplicates != serial.Replay.Duplicates || (boundary == afterCommit && r != serial.Replay) {
			return fmt.Errorf("%s: recovery differs from serial baseline: %+v", boundary, r)
		}
		fmt.Fprintf(w, "%s: before restart %d refund row(s) (%s); restarted worker: %d insert(s), %d duplicate(s); final ledger and settlements match serial.\n",
			boundary, r.BeforeRetryRows, cents(&r.BeforeRetryCents), r.RetryInserts, r.Duplicates)
	}
	return nil
}

func main() {
	if len(os.Args) == 2 && os.Args[1] == "bench" {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Minute)
		defer cancel()
		if err := benchmark(ctx, os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	if len(os.Args) > 1 {
		os.Exit(workerMain(os.Args[1:]))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if err := demo(ctx, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
