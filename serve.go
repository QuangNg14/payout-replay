package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	signatureHeader = "Payout-Signature"
	tolerance       = 5 * time.Minute
	maxBody         = 64 << 10
	slotWait        = 500 * time.Millisecond
	deliveryTimeout = 5 * time.Second
	ledgerInterval  = 30 * time.Second

	invalid      = "invalid"
	unauthorized = "unauthorized"
	tooLarge     = "too_large"
	busy         = "busy"
	failed       = "failed"
)

var statusCodes = map[string]int{
	posted:       http.StatusOK,
	duplicate:    http.StatusOK,
	conflict:     http.StatusConflict,
	invalid:      http.StatusBadRequest,
	unauthorized: http.StatusUnauthorized,
	tooLarge:     http.StatusRequestEntityTooLarge,
	busy:         http.StatusServiceUnavailable,
	failed:       http.StatusServiceUnavailable,
}

// loadSecrets returns one secret, or two while the sender moves from one to the other.
func loadSecrets() ([]string, error) {
	text, path := os.Getenv("WEBHOOK_SECRETS"), os.Getenv("WEBHOOK_SECRETS_FILE")
	if (text == "") == (path == "") {
		return nil, errors.New("set one of WEBHOOK_SECRETS and WEBHOOK_SECRETS_FILE")
	}
	if path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		text = string(data)
	}
	secrets := strings.Fields(text)
	if len(secrets) < 1 || len(secrets) > 2 {
		return nil, fmt.Errorf("expected one or two webhook secrets separated by white space, found %d", len(secrets))
	}
	for i, s := range secrets {
		if len(s) < 32 {
			return nil, fmt.Errorf("webhook secret %d is shorter than 32 characters", i+1)
		}
	}
	return secrets, nil
}

func signature(secret, timestamp string, body []byte) []byte {
	mac := hmac.New(sha256.New, []byte(secret))
	io.WriteString(mac, timestamp+".")
	mac.Write(body)
	return mac.Sum(nil)
}

// verify checks a "t=UNIX_SECONDS,v1=HEX" header. The sender may repeat v1, once per secret.
func verify(secrets []string, header string, body []byte, now time.Time) error {
	var timestamp string
	var given [][]byte
	for _, part := range strings.Split(header, ",") {
		key, value, _ := strings.Cut(strings.TrimSpace(part), "=")
		switch key {
		case "t":
			timestamp = value
		case "v1":
			if s, err := hex.DecodeString(value); err == nil {
				given = append(given, s)
			}
		}
	}
	valid := false
	for _, secret := range secrets {
		want := signature(secret, timestamp, body)
		for _, s := range given {
			valid = hmac.Equal(s, want) || valid
		}
	}
	if !valid {
		return errors.New("no valid signature in " + signatureHeader)
	}
	sent, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil || time.Unix(sent, 0).Sub(now).Abs() > tolerance {
		return fmt.Errorf("the signature's timestamp is not within %s of now", tolerance)
	}
	return nil
}

type receiver struct {
	db      *sql.DB
	ops     *sql.DB // separate, so a full delivery pool cannot starve readiness and the gauges
	secrets []string
	slots   chan struct{}
	wait    time.Duration
	timeout time.Duration
	bankLag time.Duration
	metrics *metrics
	log     *slog.Logger
}

func newReceiver(db, ops *sql.DB, secrets []string, slots int, bankLag time.Duration, log *slog.Logger) *receiver {
	db.SetMaxOpenConns(slots)
	db.SetMaxIdleConns(slots)
	ops.SetMaxOpenConns(2)
	return &receiver{db: db, ops: ops, secrets: secrets, slots: make(chan struct{}, slots),
		wait: slotWait, timeout: deliveryTimeout, bankLag: bankLag, metrics: newMetrics(), log: log}
}

// receive takes a database slot only after the slow and the unauthenticated parts are over.
func (s *receiver) receive(w http.ResponseWriter, r *http.Request) (id, outcome string, err error) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	var large *http.MaxBytesError
	if errors.As(err, &large) {
		return "", tooLarge, err
	}
	if err != nil {
		return "", invalid, fmt.Errorf("read the body: %w", err)
	}
	if err := verify(s.secrets, r.Header.Get(signatureHeader), body, time.Now()); err != nil {
		return "", unauthorized, err
	}
	var e Event
	if err := decodeStrict(body, &e); err != nil {
		return "", invalid, err
	}
	if err := e.validate(); err != nil {
		return "", invalid, err
	}
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	case <-time.After(s.wait):
		return e.ID, busy, errors.New("every database slot is busy")
	}
	// A sender that hangs up does not stop its event: finishing costs less than a new connection.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), s.timeout)
	defer cancel()
	outcome, err = accept(ctx, s.db, e)
	switch {
	case err != nil:
		return e.ID, failed, err
	case outcome == conflict:
		return e.ID, conflict, errChangedEvent
	}
	return e.ID, outcome, nil
}

func (s *receiver) events(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	s.metrics.inFlight.Add(1)
	defer s.metrics.inFlight.Add(-1)
	id, outcome, err := s.receive(w, r)
	took := time.Since(start)
	s.metrics.observe(outcome, took)

	reply := struct {
		Outcome string `json:"outcome"`
		Error   string `json:"error,omitempty"`
	}{Outcome: outcome}
	level := slog.LevelInfo
	attrs := []slog.Attr{slog.String("outcome", outcome), slog.Float64("ms", float64(took.Microseconds())/1000)}
	if id != "" {
		attrs = append(attrs, slog.String("event", id))
	}
	if err != nil {
		level, reply.Error = slog.LevelWarn, err.Error()
		attrs = append(attrs, slog.String("error", err.Error()))
	}
	if outcome == failed {
		level, reply.Error = slog.LevelError, "the outcome is unknown; send the event again"
	}
	s.log.LogAttrs(r.Context(), level, "delivery", attrs...)

	w.Header().Set("Content-Type", "application/json")
	if statusCodes[outcome] == http.StatusServiceUnavailable {
		w.Header().Set("Retry-After", "1")
	}
	w.WriteHeader(statusCodes[outcome])
	json.NewEncoder(w).Encode(reply)
}

func (s *receiver) eventsHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /events", s.events)
	return mux
}

func (s *receiver) opsHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "ok\n") })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := checkDatabase(ctx, s.ops); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		io.WriteString(w, "ready\n")
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		s.metrics.write(w)
	})
	return mux
}

// readLedger aggregates the whole ledger, so it runs on a timer and not on every scrape.
func (s *receiver) readLedger(ctx context.Context) (*ledgerGauges, error) {
	g := ledgerGauges{unreconciled: map[string]int{"variance": 0, "ledger-only": 0, "bank-only": 0}}
	err := eachSettlement(ctx, s.ops, s.bankLag, func(row Settlement) {
		if row.unreconciled() {
			g.unreconciled[row.Status()]++
		}
	})
	if err != nil {
		return nil, err
	}
	err = s.ops.QueryRowContext(ctx, `SELECT count(*) FROM dead_letters WHERE resolved_at IS NULL`).Scan(&g.openDeadLetters)
	return &g, err
}

func (s *receiver) watchLedger(ctx context.Context) {
	tick := time.NewTicker(ledgerInterval)
	defer tick.Stop()
	for {
		g, err := s.readLedger(ctx)
		if err != nil {
			g = nil // no gauge is better than a stale one
			if ctx.Err() == nil {
				s.log.Warn("ledger check failed", "error", err.Error())
			}
		}
		s.metrics.ledger.Store(g)
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// serve runs until ctx ends, then finishes the requests in progress.
func serve(ctx context.Context, s *receiver, addr, opsAddr string) error {
	events, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	ops, err := net.Listen("tcp", opsAddr)
	if err != nil {
		events.Close()
		return err
	}
	server := func(h http.Handler) *http.Server {
		return &http.Server{Handler: h, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second,
			WriteTimeout: 30 * time.Second, IdleTimeout: time.Minute, MaxHeaderBytes: 16 << 10,
			ErrorLog: slog.NewLogLogger(s.log.Handler(), slog.LevelWarn)}
	}
	eventServer, opsServer := server(s.eventsHandler()), server(s.opsHandler())
	defer opsServer.Close()
	stopped := make(chan error, 2)
	go func() { stopped <- eventServer.Serve(events) }()
	go func() { stopped <- opsServer.Serve(ops) }()
	go s.watchLedger(ctx)
	s.log.Info("listening", "events", events.Addr().String(), "ops", ops.Addr().String())
	select {
	case err := <-stopped:
		return err
	case <-ctx.Done():
	}
	s.log.Info("stopping")
	drain, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := eventServer.Shutdown(drain); err != nil {
		return fmt.Errorf("requests still in progress: %w", err)
	}
	s.log.Info("stopped")
	return nil
}
