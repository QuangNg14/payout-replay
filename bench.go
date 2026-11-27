package main

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"reflect"
	"sort"
	"sync"
	"time"
)

func loadEvents(f Fixture, copies int) (Fixture, []Event) {
	var scaled Fixture
	var deliveries []Event
	for i := 0; i < copies; i++ {
		prefix := fmt.Sprintf("%04d-", i)
		for _, b := range f.Bank {
			b.Payout = prefix + b.Payout
			scaled.Bank = append(scaled.Bank, b)
		}
		for _, e := range f.Events {
			refund := e.ID == f.RedeliverID
			e.ID, e.Payout = prefix+e.ID, prefix+e.Payout
			scaled.Events = append(scaled.Events, e)
			deliveries = append(deliveries, e)
			if refund {
				deliveries = append(deliveries, e)
			}
		}
	}
	return scaled, deliveries
}

type timing struct {
	latency, begin, posting, commit time.Duration
	inserted                        bool
}

func timedDelivery(ctx context.Context, db *sql.DB, e Event) (timing, error) {
	var s timing
	start := time.Now()
	tx, err := begin(ctx, db)
	if err != nil {
		return s, err
	}
	defer tx.Rollback()
	begun := time.Now()
	s.inserted, err = post(ctx, tx, e)
	if err != nil {
		return s, err
	}
	posted := time.Now()
	if err := tx.Commit(); err != nil {
		return s, err
	}
	end := time.Now()
	s.latency, s.begin, s.posting, s.commit = end.Sub(start), begun.Sub(start), posted.Sub(begun), end.Sub(posted)
	return s, nil
}

func measureLoad(ctx context.Context, f Fixture, deliveries []Event, workers int) (Outcome, []timing, time.Duration, error) {
	var o Outcome
	db, err := openScenario(ctx, fmt.Sprintf("load_%d", workers))
	if err != nil {
		return o, nil, 0, err
	}
	defer db.Close()
	if err := initialize(ctx, db, f); err != nil {
		return o, nil, 0, err
	}
	db.SetMaxOpenConns(workers)
	db.SetMaxIdleConns(workers)
	var warm []*sql.Conn
	for i := 0; i < workers; i++ {
		conn, err := db.Conn(ctx)
		if err != nil {
			for _, c := range warm {
				c.Close()
			}
			return o, nil, 0, err
		}
		warm = append(warm, conn)
	}
	for _, c := range warm {
		c.Close()
	}
	samples := make([]timing, len(deliveries))
	errors := make([]error, workers)
	var wg sync.WaitGroup
	gate := make(chan struct{})
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			<-gate
			for i := w; i < len(deliveries); i += workers {
				samples[i], errors[w] = timedDelivery(ctx, db, deliveries[i])
				if errors[w] != nil {
					return
				}
			}
		}(w)
	}
	start := time.Now()
	close(gate)
	wg.Wait()
	elapsed := time.Since(start)
	for _, err := range errors {
		if err != nil {
			return o, nil, 0, err
		}
	}
	o, err = snapshot(ctx, db, o)
	return o, samples, elapsed, err
}

func benchmark(ctx context.Context, w io.Writer) error {
	f, err := loadFixture()
	if err != nil {
		return err
	}
	work, events := loadEvents(f, 200)
	expected := append([]Event(nil), work.Events...)
	sort.Slice(expected, func(i, j int) bool { return expected[i].ID < expected[j].ID })
	var serial Outcome
	fmt.Fprintln(w, "workers attempts/s p50_ms p95_ms duplicates variance_cents begin_pct post_pct commit_pct")
	for _, n := range []int{1, 2, 4, 8} {
		o, samples, elapsed, err := measureLoad(ctx, work, events, n)
		if err != nil {
			return err
		}
		var phase timing
		duplicates := 0
		for _, s := range samples {
			phase.latency += s.latency
			phase.begin += s.begin
			phase.posting += s.posting
			phase.commit += s.commit
			if !s.inserted {
				duplicates++
			}
		}
		if !reflect.DeepEqual(expected, o.Events) || duplicates != len(events)-len(expected) {
			return fmt.Errorf("%d workers: unexpected ledger or duplicate count", n)
		}
		var variance int64
		for _, row := range o.Settlements {
			if row.Variance != nil {
				variance += *row.Variance
			}
		}
		if n == 1 {
			serial = o
		}
		if !reflect.DeepEqual(serial, o) || variance != 200*200 {
			return fmt.Errorf("%d workers: reconciliation mismatch", n)
		}
		sort.Slice(samples, func(i, j int) bool { return samples[i].latency < samples[j].latency })
		pct := func(p int) float64 {
			return float64(samples[(len(samples)*p+99)/100-1].latency) / float64(time.Millisecond)
		}
		share := func(d time.Duration) float64 { return 100 * float64(d) / float64(phase.latency) }
		fmt.Fprintf(w, "%d %.1f %.3f %.3f %d %d %.1f %.1f %.1f\n", n, float64(len(events))/elapsed.Seconds(),
			pct(50), pct(95), duplicates, variance, share(phase.begin), share(phase.posting), share(phase.commit))
	}
	return nil
}
