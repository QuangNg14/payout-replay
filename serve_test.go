//go:build integration

package main

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lib/pq"
)

const testSecret = "test-secret-0123456789-0123456789"

var charge = Event{"evt-1", "po-1", "charge", "posted", 10000, ""}

// testLedger returns a direct connection to a new database at the newest schema, and points DATABASE_URL at it.
func testLedger(t *testing.T, ctx context.Context, name string) *sql.DB {
	t.Helper()
	db, err := openScenario(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if _, err := migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	dsn, err := localDSN("payout_replay_" + name)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("DATABASE_URL", dsn)
	return db
}

type lockedBuffer struct {
	mu sync.Mutex
	bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.Buffer.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.Buffer.String()
}

// testReceiver serves DATABASE_URL in this process and returns the URL of /events.
func testReceiver(t *testing.T, slots int, patience time.Duration) (*receiver, string, *lockedBuffer) {
	t.Helper()
	open := func() *sql.DB {
		db, err := openDB(patience)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		return db
	}
	logs := &lockedBuffer{}
	s := newReceiver(open(), open(), []string{testSecret}, slots, 0, slog.New(slog.NewJSONHandler(logs, nil)))
	server := httptest.NewServer(s.eventsHandler())
	t.Cleanup(server.Close)
	return s, server.URL + "/events", logs
}

type answer struct {
	status  int
	outcome string
	err     error
}

func send(ctx context.Context, url string, e Event) answer {
	body, _ := json.Marshal(e)
	status, outcome, err := postSigned(ctx, http.DefaultClient, url, testSecret, body)
	return answer{status, outcome, err}
}

func expect(t *testing.T, got answer, status int, outcome string) {
	t.Helper()
	if got != (answer{status, outcome, nil}) {
		t.Fatalf("got %+v, want %d %s", got, status, outcome)
	}
}

func ledger(t *testing.T, ctx context.Context, db *sql.DB) []Event {
	t.Helper()
	o, err := snapshot(ctx, db, Outcome{})
	if err != nil {
		t.Fatal(err)
	}
	return o.Events
}

func mustExec(t *testing.T, ctx context.Context, db interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}, query string, args ...any) {
	t.Helper()
	if _, err := db.ExecContext(ctx, query, args...); err != nil {
		t.Fatal(err)
	}
}

// waitForLock returns once n sessions of this database wait for another transaction.
func waitForLock(t *testing.T, ctx context.Context, db *sql.DB, n int) {
	t.Helper()
	for {
		var waiting int
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock'`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting >= n {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestReceiverOutcomes(t *testing.T) {
	ctx := testContext(t)
	db := testLedger(t, ctx, "outcomes")
	s, url, logs := testReceiver(t, 4, time.Minute)

	expect(t, send(ctx, url, charge), 200, posted)
	expect(t, send(ctx, url, charge), 200, duplicate)
	reordered := []byte(`{ "cents":10000, "state":"posted", "kind":"charge", "payout":"po-1", "id":"evt-1" }`)
	status, outcome, err := postSigned(ctx, http.DefaultClient, url, testSecret, reordered)
	expect(t, answer{status, outcome, err}, 200, duplicate)

	cheaper, moved := charge, charge
	cheaper.Cents = 9000
	moved.Payout, moved.State = "po-2", "pending"
	expect(t, send(ctx, url, cheaper), 409, conflict)
	expect(t, send(ctx, url, cheaper), 409, conflict)
	expect(t, send(ctx, url, moved), 409, conflict)
	letters, err := deadLetters(ctx, db, false)
	if err != nil || len(letters) != 2 {
		t.Fatalf("expected one dead letter per content: %+v, %v", letters, err)
	}
	if d := letters[0]; d.Event != cheaper || d.Deliveries != 2 || d.Reason != "cents is 9000, the ledger has 10000" {
		t.Errorf("wrong dead letter: %+v", d)
	}
	if d := letters[1]; d.Event != moved || d.Deliveries != 1 || d.Reason != "payout is po-2, the ledger has po-1; state is pending, the ledger has posted" {
		t.Errorf("wrong dead letter: %+v", d)
	}

	refund := charge
	refund.ID, refund.Kind = "evt-2", "refund"
	expect(t, send(ctx, url, refund), 400, invalid)
	body, _ := json.Marshal(charge)
	status, outcome, err = postSigned(ctx, http.DefaultClient, url, testSecret+"x", body)
	expect(t, answer{status, outcome, err}, 401, unauthorized)
	status, outcome, err = postSigned(ctx, http.DefaultClient, url, testSecret, append(body, make([]byte, maxBody)...))
	expect(t, answer{status, outcome, err}, 413, tooLarge)
	if resp, err := http.Get(url); err != nil || resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("GET /events: %v, %v", resp, err)
	}
	if got := ledger(t, ctx, db); !reflect.DeepEqual(got, []Event{charge}) {
		t.Errorf("ledger: %+v", got)
	}

	want := map[string]int{posted: 1, duplicate: 2, conflict: 3, invalid: 1, unauthorized: 1, tooLarge: 1, busy: 0, failed: 0}
	if !reflect.DeepEqual(s.metrics.deliveries, want) || s.metrics.inFlight.Load() != 0 {
		t.Errorf("metrics: %v, %d in flight", s.metrics.deliveries, s.metrics.inFlight.Load())
	}
	if text := logs.String(); strings.Count(text, "\n") != 9 || strings.Contains(text, testSecret) || strings.Contains(text, "v1=") {
		t.Errorf("logs:\n%s", text)
	}
}

// The constraint fails at COMMIT, after the INSERT succeeded.
func TestReplyWaitsForCommit(t *testing.T) {
	ctx := testContext(t)
	db := testLedger(t, ctx, "commit_fails")
	_, url, _ := testReceiver(t, 1, time.Minute)
	mustExec(t, ctx, db, `CREATE FUNCTION fail() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'no commit'; END $$;
		CREATE CONSTRAINT TRIGGER fail AFTER INSERT ON ledger_events DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fail()`)
	expect(t, send(ctx, url, charge), 503, failed)
	if got := ledger(t, ctx, db); len(got) != 0 {
		t.Fatalf("ledger: %+v", got)
	}
	mustExec(t, ctx, db, `DROP TRIGGER fail ON ledger_events`)
	expect(t, send(ctx, url, charge), 200, posted)
}

const (
	forward int32 = iota
	loseCommit
	loseCommitReply
	freeze
)

// testProxy puts a broken network between DATABASE_URL and PostgreSQL.
func testProxy(t *testing.T) *atomic.Int32 {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	var mode atomic.Int32
	server := "127.0.0.1:" + os.Getenv("PAYOUT_PORT")
	pipe := func(from, to net.Conn, committing *atomic.Bool, fromClient bool) {
		defer from.Close()
		defer to.Close()
		buf := make([]byte, 64<<10)
		for {
			n, err := from.Read(buf)
			if err != nil {
				return
			}
			if mode.Load() == freeze {
				for mode.Load() == freeze { // open but silent, as when a machine vanishes
					time.Sleep(10 * time.Millisecond)
				}
				return
			}
			if fromClient && bytes.Contains(buf[:n], []byte("COMMIT\x00")) {
				if mode.Load() == loseCommit {
					return
				}
				committing.Store(mode.Load() == loseCommitReply)
			} else if !fromClient && committing.Load() {
				return
			}
			if _, err := to.Write(buf[:n]); err != nil {
				return
			}
		}
	}
	go func() {
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			backend, err := net.Dial("tcp", server)
			if err != nil {
				client.Close()
				continue
			}
			committing := new(atomic.Bool)
			go pipe(client, backend, committing, true)
			go pipe(backend, client, committing, false)
		}
	}()
	port := fmt.Sprintf("port=%d", ln.Addr().(*net.TCPAddr).Port)
	t.Setenv("DATABASE_URL", strings.Replace(os.Getenv("DATABASE_URL"), "port="+os.Getenv("PAYOUT_PORT"), port, 1))
	return &mode
}

func TestConnectionLostDuringCommit(t *testing.T) {
	ctx := testContext(t)
	db := testLedger(t, ctx, "lost_commit")
	network := testProxy(t)
	_, url, _ := testReceiver(t, 1, time.Minute)

	network.Store(loseCommit)
	expect(t, send(ctx, url, charge), 503, failed)
	if got := ledger(t, ctx, db); len(got) != 0 {
		t.Fatalf("the commit never arrived, but the ledger has %+v", got)
	}
	network.Store(forward)
	expect(t, send(ctx, url, charge), 200, posted)

	second := charge
	second.ID = "evt-2"
	network.Store(loseCommitReply)
	expect(t, send(ctx, url, second), 503, failed)
	if got := ledger(t, ctx, db); !reflect.DeepEqual(got, []Event{charge, second}) {
		t.Fatalf("the commit arrived, but the ledger has %+v", got)
	}
	network.Store(forward)
	expect(t, send(ctx, url, second), 200, duplicate)

	changed := charge
	changed.Cents++
	network.Store(loseCommitReply)
	expect(t, send(ctx, url, changed), 503, failed)
	network.Store(forward)
	expect(t, send(ctx, url, changed), 409, conflict)
	if letters, err := deadLetters(ctx, db, false); err != nil || len(letters) != 1 || letters[0].Deliveries != 2 {
		t.Fatalf("dead letters: %+v, %v", letters, err)
	}
}

func TestVanishedDatabaseFreesItsSlot(t *testing.T) {
	ctx := testContext(t)
	testLedger(t, ctx, "vanished")
	network := testProxy(t)
	s, url, _ := testReceiver(t, 1, 600*time.Millisecond)
	s.timeout = 300 * time.Millisecond
	expect(t, send(ctx, url, charge), 200, posted)
	network.Store(freeze)
	defer network.Store(forward) // or a stuck request would hang the cleanup
	soon, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	expect(t, send(soon, url, charge), 503, failed)
	network.Store(forward)
	expect(t, send(ctx, url, charge), 200, duplicate)
}

func TestRacingDeliveries(t *testing.T) {
	ctx := testContext(t)
	db := testLedger(t, ctx, "races")
	s, url, _ := testReceiver(t, 8, time.Minute)
	s.wait = time.Minute
	const n = 24
	race := func(event func(i int) Event) (counts map[string]int, winner Event) {
		answers := concurrently(n, func(i int) answer { return send(ctx, url, event(i)) })
		counts = map[string]int{}
		for i, a := range answers {
			if a.err != nil {
				t.Fatal(a.err)
			}
			counts[a.outcome]++
			if a.outcome == posted {
				winner = event(i)
			}
		}
		return counts, winner
	}
	counts, _ := race(func(int) Event { return charge })
	if !reflect.DeepEqual(counts, map[string]int{posted: 1, duplicate: n - 1}) {
		t.Errorf("same content: %v", counts)
	}
	counts, winner := race(func(i int) Event { return Event{"evt-2", "po-1", "charge", "posted", int64(i + 1), ""} })
	if !reflect.DeepEqual(counts, map[string]int{posted: 1, conflict: n - 1}) {
		t.Errorf("different content: %v", counts)
	}
	if got := ledger(t, ctx, db); !reflect.DeepEqual(got, []Event{charge, winner}) {
		t.Errorf("ledger %+v, acknowledged %+v", got, winner)
	}
	if letters, err := deadLetters(ctx, db, false); err != nil || len(letters) != n-1 {
		t.Errorf("%d dead letters, %v", len(letters), err)
	}
}

// concurrently calls f for 0 to n-1 at the same time.
func concurrently[T any](n int, f func(int) T) []T {
	results := make([]T, n)
	var wg sync.WaitGroup
	for i := range results {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i] = f(i)
		}(i)
	}
	wg.Wait()
	return results
}

// Changed content that arrives before the first version commits waits for it, then follows its fate.
func TestChangedContentWaitsForTheFirst(t *testing.T) {
	ctx := testContext(t)
	db := testLedger(t, ctx, "waits")
	_, url, _ := testReceiver(t, 2, time.Minute)
	changed := charge
	changed.Cents = 1
	for _, commit := range []bool{false, true} {
		tx, err := begin(ctx, db)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		first := charge
		if commit {
			first.ID, changed.ID = "evt-2", "evt-2"
		}
		if _, err := post(ctx, tx, first); err != nil {
			t.Fatal(err)
		}
		reply := make(chan answer, 1)
		go func() { reply <- send(ctx, url, changed) }()
		waitForLock(t, ctx, db, 1)
		if commit {
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			expect(t, <-reply, 409, conflict)
		} else {
			tx.Rollback()
			expect(t, <-reply, 200, posted)
		}
	}
}

func TestBusyReceiverRefusesInsteadOfQueueing(t *testing.T) {
	ctx := testContext(t)
	db := testLedger(t, ctx, "busy")
	s, url, _ := testReceiver(t, 1, time.Minute)
	s.wait = 50 * time.Millisecond
	ops := httptest.NewServer(s.opsHandler())
	defer ops.Close()
	tx, err := begin(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := post(ctx, tx, charge); err != nil {
		t.Fatal(err)
	}
	first := make(chan answer, 1)
	go func() { first <- send(ctx, url, charge) }()
	waitForLock(t, ctx, db, 1)

	other := charge
	other.ID = "evt-2"
	expect(t, send(ctx, url, other), 503, busy)
	body, _ := json.Marshal(other)
	status, outcome, err := postSigned(ctx, http.DefaultClient, url, "wrong secret", body)
	expect(t, answer{status, outcome, err}, 401, unauthorized) // decided without a slot
	if status, text := get(t, ops.URL+"/readyz"); status != 200 {
		t.Errorf("a full receiver is not ready: %s", text)
	}
	if _, text := get(t, ops.URL+"/metrics"); !strings.Contains(text, "payout_deliveries_in_flight 1\n") {
		t.Errorf("metrics:\n%s", text)
	}
	tx.Rollback()
	expect(t, <-first, 200, posted)
	expect(t, send(ctx, url, other), 200, posted)
}

func get(t *testing.T, url string) (int, string) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	text, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, string(text)
}

func TestRetryAfterAndSenderThatHangsUp(t *testing.T) {
	ctx := testContext(t)
	db := testLedger(t, ctx, "hang_up")
	s, url, _ := testReceiver(t, 1, time.Minute)
	s.wait = time.Millisecond
	tx, err := begin(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := post(ctx, tx, charge); err != nil {
		t.Fatal(err)
	}
	impatient, hangUp := context.WithCancel(ctx)
	gone := make(chan answer, 1)
	go func() { gone <- send(impatient, url, charge) }()
	waitForLock(t, ctx, db, 1)

	recorder := httptest.NewRecorder()
	body := `{"id":"evt-2","payout":"po-1","kind":"fee","state":"posted","cents":-1}`
	req := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(body))
	now := fmt.Sprint(time.Now().Unix())
	req.Header.Set(signatureHeader, fmt.Sprintf("t=%s,v1=%x", now, signature(testSecret, now, []byte(body))))
	s.eventsHandler().ServeHTTP(recorder, req)
	if recorder.Code != 503 || recorder.Header().Get("Retry-After") != "1" {
		t.Errorf("busy: %d %v", recorder.Code, recorder.Header())
	}

	hangUp()
	if a := <-gone; a.err == nil {
		t.Fatalf("expected no answer, got %+v", a)
	}
	tx.Rollback()
	for len(ledger(t, ctx, db)) == 0 { // the event is posted although nobody waits for the answer
		time.Sleep(5 * time.Millisecond)
	}
}

func TestReadiness(t *testing.T) {
	ctx := testContext(t)
	db, err := openScenario(ctx, "readiness")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	dsn, err := localDSN("payout_replay_readiness")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("DATABASE_URL", dsn)
	s, _, _ := testReceiver(t, 1, time.Minute)
	ops := httptest.NewServer(s.opsHandler())
	defer ops.Close()
	ready := func(want int, reason string) {
		t.Helper()
		if status, text := get(t, ops.URL+"/readyz"); status != want || !strings.Contains(text, reason) {
			t.Errorf("readyz: %d %s, want %d %s", status, text, want, reason)
		}
		if status, _ := get(t, ops.URL+"/healthz"); status != 200 {
			t.Errorf("healthz: %d", status)
		}
	}
	ready(503, "schema is version 0")
	if _, err := migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	ready(200, "ready")
	mustExec(t, ctx, db, `INSERT INTO payout_schema(version) VALUES (99)`)
	ready(503, "schema is version 99")
	mustExec(t, ctx, db, `DELETE FROM payout_schema WHERE version = 99`)
	admin, err := connectLocal("postgres")
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	s.ops.SetMaxIdleConns(0) // this change is for new connections
	mustExec(t, ctx, admin, `ALTER DATABASE payout_replay_readiness ALLOW_CONNECTIONS false`)
	ready(503, "not currently accepting connections")
}

func TestCommitsAreDurable(t *testing.T) {
	ctx := testContext(t)
	db := testLedger(t, ctx, "durable")
	mustExec(t, ctx, db, `ALTER DATABASE payout_replay_durable SET synchronous_commit = off`)
	db.SetMaxIdleConns(0) // the default is for new connections
	if err := checkDatabase(ctx, db); err == nil || !strings.Contains(err.Error(), "synchronous_commit is off") {
		t.Errorf("a plain connection: %v", err)
	}
	for _, url := range []string{os.Getenv("DATABASE_URL"), "postgres://replay_demo@127.0.0.1:" + os.Getenv("PAYOUT_PORT") + "/payout_replay_durable?sslmode=disable"} {
		t.Setenv("DATABASE_URL", url)
		ours, err := openDB(0)
		if err != nil {
			t.Fatal(err)
		}
		defer ours.Close()
		if err := checkDatabase(ctx, ours); err != nil {
			t.Errorf("%s: %v", url, err)
		}
	}
	fresh, err := openDB(0)
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	fresh.SetMaxIdleConns(0)
	setFsync := func(change string, durable bool) {
		mustExec(t, ctx, db, change)
		mustExec(t, ctx, db, `SELECT pg_reload_conf()`)
		for (checkDatabase(ctx, fresh) == nil) != durable { // the reload takes a moment
			if ctx.Err() != nil {
				t.Fatalf("%s did not change the check", change)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	defer setFsync(`ALTER SYSTEM RESET fsync`, true)
	setFsync(`ALTER SYSTEM SET fsync = off`, false)
	if err := checkDatabase(ctx, fresh); err == nil || !strings.Contains(err.Error(), "fsync") {
		t.Error(err)
	}
}

func TestLedgerGauges(t *testing.T) {
	ctx := testContext(t)
	db := testLedger(t, ctx, "gauges")
	s, url, _ := testReceiver(t, 1, time.Minute)
	changed := charge
	changed.Cents++
	expect(t, send(ctx, url, charge), 200, posted)
	expect(t, send(ctx, url, changed), 409, conflict)
	expect(t, send(ctx, url, Event{"evt-2", "po-2", "charge", "posted", 100, ""}), 200, posted)
	expect(t, send(ctx, url, Event{"evt-3", "po-3", "charge", "pending", 100, ""}), 200, posted)
	mustExec(t, ctx, db, `INSERT INTO bank_settlements VALUES ('po-2', 99), ('po-4', 1)`)

	watch, stop := context.WithCancel(ctx)
	stop() // one reading, then it returns
	g, err := s.readLedger(ctx)
	if err != nil || g.openDeadLetters != 1 || !reflect.DeepEqual(g.unreconciled, map[string]int{"variance": 1, "ledger-only": 1, "bank-only": 1}) {
		t.Fatalf("gauges: %+v, %v", g, err)
	}
	s.bankLag = time.Hour
	if soon, err := s.readLedger(ctx); err != nil || soon.unreconciled["ledger-only"] != 0 || soon.unreconciled["variance"] != 1 {
		t.Fatalf("gauges before the bank row is due: %+v, %v", soon, err)
	}
	s.metrics.ledger.Store(g)
	var out strings.Builder
	s.metrics.write(&out)
	if !strings.Contains(out.String(), "payout_dead_letters_open 1\n") || !strings.Contains(out.String(), `payout_unreconciled_payouts{status="variance"} 1`) {
		t.Errorf("metrics:\n%s", out.String())
	}
	s.watchLedger(watch)
	if s.metrics.ledger.Load() != nil {
		t.Error("a failed check left the old gauges in place")
	}
}

// startReceiver runs serve as a separate process and returns the URL of /events and a function
// that waits for its exit and returns the log.
func startReceiver(t *testing.T, ctx context.Context) (*exec.Cmd, string, func() (string, error)) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("WEBHOOK_SECRETS", testSecret)
	cmd := exec.CommandContext(ctx, exe, "serve", "-addr", "127.0.0.1:0", "-ops-addr", "127.0.0.1:0")
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cmd.Process.Kill() })
	lines := bufio.NewReader(stderr)
	first, err := lines.ReadString('\n')
	if err != nil {
		t.Fatalf("%q, %v", first, err)
	}
	var listening struct{ Events string }
	if err := json.Unmarshal([]byte(first), &listening); err != nil {
		t.Fatalf("%q, %v", first, err)
	}
	return cmd, "http://" + listening.Events + "/events", func() (string, error) {
		rest, _ := io.ReadAll(lines)
		return first + string(rest), cmd.Wait()
	}
}

func TestSIGTERMFinishesRequestsInProgress(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows has no SIGTERM")
	}
	ctx := testContext(t)
	db := testLedger(t, ctx, "sigterm")
	receiver, url, wait := startReceiver(t, ctx)
	tx, err := begin(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := post(ctx, tx, charge); err != nil {
		t.Fatal(err)
	}
	reply := make(chan answer, 1)
	go func() { reply <- send(ctx, url, charge) }()
	waitForLock(t, ctx, db, 1)
	if err := receiver.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	refused := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	for {
		resp, err := refused.Get(url)
		if err != nil {
			break
		}
		resp.Body.Close()
		time.Sleep(5 * time.Millisecond)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	expect(t, <-reply, 200, duplicate)
	log, err := wait()
	if err != nil {
		t.Errorf("exit after SIGTERM: %v\n%s", err, log)
	}
	for _, line := range strings.Split(strings.TrimSpace(log), "\n") {
		if !json.Valid([]byte(line)) {
			t.Errorf("not JSON: %s", line)
		}
	}
	if strings.Contains(log, testSecret) || strings.Contains(log, os.Getenv("PGPASSWORD")) {
		t.Errorf("a secret is in the log:\n%s", log)
	}
}

func TestReceiverStartsWithoutADatabase(t *testing.T) {
	t.Setenv("DATABASE_URL", "host=127.0.0.1 port=1 sslmode=disable")
	ctx := testContext(t)
	_, url, _ := startReceiver(t, ctx)
	expect(t, send(ctx, url, charge), 503, failed)
}

// The grants in the README are enough for serve, and give it no way to change the ledger.
func TestReceiverRole(t *testing.T) {
	ctx := testContext(t)
	db := testLedger(t, ctx, "role")
	mustExec(t, ctx, db, `CREATE ROLE receiver LOGIN PASSWORD `+pq.QuoteLiteral(os.Getenv("PGPASSWORD")))
	mustExec(t, ctx, db, readmeGrants(t))
	t.Setenv("DATABASE_URL", strings.Replace(os.Getenv("DATABASE_URL"), "user=replay_demo", "user=receiver", 1))
	s, url, _ := testReceiver(t, 1, time.Minute)
	changed := charge
	changed.Cents++
	expect(t, send(ctx, url, charge), 200, posted)
	expect(t, send(ctx, url, charge), 200, duplicate)
	expect(t, send(ctx, url, changed), 409, conflict)
	expect(t, send(ctx, url, changed), 409, conflict)
	if err := checkDatabase(ctx, s.ops); err != nil {
		t.Error(err)
	}
	if _, err := s.readLedger(ctx); err != nil {
		t.Error(err)
	}
	for _, change := range []string{`UPDATE ledger_events SET cents = 1`, `ALTER TABLE ledger_events DISABLE TRIGGER append_only`, `INSERT INTO bank_settlements VALUES ('po-1', 1)`} {
		if _, err := s.db.ExecContext(ctx, change); err == nil {
			t.Errorf("the receiver's role can run %s", change)
		}
	}
}

func readmeGrants(t *testing.T) string {
	t.Helper()
	readme, err := os.ReadFile("README.md")
	if err != nil {
		t.Fatal(err)
	}
	var grants []string
	for _, line := range strings.Split(string(readme), "\n") {
		if strings.HasPrefix(line, "GRANT ") {
			grants = append(grants, line)
		}
	}
	return strings.Join(grants, "\n")
}
