package main

import (
	"fmt"
	"io"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

var latencyBuckets = []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

type ledgerGauges struct {
	openDeadLetters int
	unreconciled    map[string]int
}

type metrics struct {
	inFlight   atomic.Int64
	ledger     atomic.Pointer[ledgerGauges]
	mu         sync.Mutex
	deliveries map[string]int
	buckets    []int // one more than latencyBuckets, for slower deliveries
	seconds    float64
}

func newMetrics() *metrics {
	m := &metrics{deliveries: map[string]int{}, buckets: make([]int, len(latencyBuckets)+1)}
	for outcome := range statusCodes {
		m.deliveries[outcome] = 0 // rate() needs the zero before the first increment
	}
	return m
}

func (m *metrics) observe(outcome string, took time.Duration) {
	i, _ := slices.BinarySearch(latencyBuckets, took.Seconds())
	m.mu.Lock()
	defer m.mu.Unlock()
	m.deliveries[outcome]++
	m.buckets[i]++
	m.seconds += took.Seconds()
}

func (m *metrics) write(w io.Writer) {
	head := func(name, kind, help string) { fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, kind) }
	labels := func(name, label string, values map[string]int) {
		keys := make([]string, 0, len(values))
		for k := range values {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			fmt.Fprintf(w, "%s{%s=%q} %d\n", name, label, k, values[k])
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	head("payout_deliveries_total", "counter", "Deliveries answered, by outcome.")
	labels("payout_deliveries_total", "outcome", m.deliveries)
	head("payout_delivery_duration_seconds", "histogram", "Time from the request's headers to its answer.")
	total := 0
	for i, n := range m.buckets {
		total += n
		le := "+Inf"
		if i < len(latencyBuckets) {
			le = strconv.FormatFloat(latencyBuckets[i], 'g', -1, 64)
		}
		fmt.Fprintf(w, "payout_delivery_duration_seconds_bucket{le=%q} %d\n", le, total)
	}
	fmt.Fprintf(w, "payout_delivery_duration_seconds_sum %g\npayout_delivery_duration_seconds_count %d\n", m.seconds, total)
	head("payout_deliveries_in_flight", "gauge", "Deliveries being handled now.")
	fmt.Fprintf(w, "payout_deliveries_in_flight %d\n", m.inFlight.Load())
	if g := m.ledger.Load(); g != nil {
		head("payout_dead_letters_open", "gauge", "Refused deliveries nobody has resolved.")
		fmt.Fprintf(w, "payout_dead_letters_open %d\n", g.openDeadLetters)
		head("payout_unreconciled_payouts", "gauge", "Payouts whose ledger and bank amounts do not match, by status.")
		labels("payout_unreconciled_payouts", "status", g.unreconciled)
	}
}
