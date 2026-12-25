package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type drillPlan struct {
	payouts, senders, kills, crashes int
}

type drillResult struct {
	events, deliveries, attempts, duplicates int
	lostReplies                              int // committed, but no sender ever read "posted"
	kills, crashes                           int
	lost, doublePosted, changed, unexpected  int
	took                                     time.Duration
}

const drillSecret = "drill-secret-that-guards-nothing-real"

func fullDrill(ctx context.Context, w io.Writer) error {
	r, err := drill(ctx, "drill", drillPlan{payouts: 20000, senders: 16, kills: 100, crashes: 25})
	if err != nil {
		return err
	}
	r.print(w)
	return nil
}

func (r drillResult) print(w io.Writer) {
	fmt.Fprintf(w, `events sent               %d
deliveries, with repeats  %d
delivery attempts         %d
answered "duplicate"      %d
commits with a lost reply %d
receiver kills (SIGKILL)  %d
database crashes          %d
lost                      %d
double posted             %d
changed or unexpected     %d
reconciliation            as expected
time                      %s
`, r.events, r.deliveries, r.attempts, r.duplicates, r.lostReplies, r.kills, r.crashes,
		r.lost, r.doublePosted, r.changed+r.unexpected, r.took.Round(time.Second))
}

// drillData returns events, bank rows and the reconciliation a person would work out from them:
// of every ten payouts one is $2 over the bank, one has no bank row, and one bank row has no payout.
// In every fourth payout a posted event settles the pending one.
func drillData(payouts int) (events []Event, bank []BankRow, want []payoutJSON) {
	for i := 0; i < payouts; i++ {
		n := int64(i)
		payout := fmt.Sprintf("po-%06d", i)
		charge, refund, fee, second, pending := 10000+n, -(1000 + n%700), -(30 + n%50), 2500+n%900, 700+n
		for _, e := range []Event{
			{ID: "charge", Kind: "charge", State: "posted", Cents: charge}, {ID: "refund", Kind: "refund", State: "posted", Cents: refund},
			{ID: "fee", Kind: "fee", State: "posted", Cents: fee}, {ID: "second", Kind: "charge", State: "posted", Cents: second},
			{ID: "pending", Kind: "charge", State: "pending", Cents: pending},
		} {
			if i%4 == 0 && e.ID == "second" { // usually arrives before the pending event it settles
				e.Settles = fmt.Sprintf("evt-%06d-pending", i)
			}
			e.ID, e.Payout = fmt.Sprintf("evt-%06d-%s", i, e.ID), payout
			events = append(events, e)
		}
		if i%4 == 0 {
			pending = 0
		}
		total := charge + refund + fee + second
		settled, variance, row := total, int64(0), payoutJSON{Payout: payout, Status: "matched", Posted: &total, Pending: pending}
		switch i % 10 {
		case 3:
			settled, variance, row.Status = total-200, 200, "variance"
		case 6:
			row.Status = "ledger-only"
			want = append(want, row)
			continue
		case 9:
			extra := "unknown-" + payout
			bank = append(bank, BankRow{extra, &total})
			want = append(want, payoutJSON{Payout: extra, Status: "bank-only", Bank: &total})
		}
		bank = append(bank, BankRow{payout, &settled})
		row.Bank, row.Variance = &settled, &variance
		want = append(want, row)
	}
	slices.SortFunc(want, func(a, b payoutJSON) int { return strings.Compare(a.Payout, b.Payout) })
	return events, bank, want
}

// drillDeliveries lists indexes into events. Every third event is repeated at once, so two senders
// race for its ID, and every fifth comes back a few hundred deliveries later.
func drillDeliveries(events int) []int {
	const later = 200
	var deliveries []int
	for i := 0; i < events; i++ {
		deliveries = append(deliveries, i)
		if i%3 == 0 {
			deliveries = append(deliveries, i)
		}
		if back := i - later; back >= 0 && back%5 == 0 {
			deliveries = append(deliveries, back)
		}
	}
	return deliveries
}

// program runs this same binary as a separate process against one scenario database.
type program struct {
	exe  string
	env  []string
	logs *os.File
}

func (p program) command(ctx context.Context, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, p.exe, args...)
	cmd.Env, cmd.Stderr = p.env, p.logs
	return cmd
}

func (p program) receiver(ctx context.Context, addr string) (*exec.Cmd, error) {
	cmd := p.command(ctx, "serve", "-addr", addr, "-ops-addr", "127.0.0.1:0")
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	for start := time.Now(); time.Since(start) < 20*time.Second; time.Sleep(5 * time.Millisecond) {
		if conn, err := net.Dial("tcp", addr); err == nil {
			conn.Close()
			return cmd, nil
		}
	}
	cmd.Process.Kill()
	cmd.Wait()
	return nil, errors.New("the receiver did not start")
}

// crashPostgres stops the server without a checkpoint or a goodbye to its clients, and starts it again.
func crashPostgres(ctx context.Context) error {
	ctl, data := os.Getenv("PAYOUT_PG_CTL"), os.Getenv("PAYOUT_PGDATA")
	log := filepath.Join(filepath.Dir(data), "postgres.log")
	recoveries := func() int {
		text, _ := os.ReadFile(log)
		return bytes.Count(text, []byte("automatic recovery in progress"))
	}
	before := recoveries()
	if err := exec.CommandContext(ctx, ctl, "-D", data, "-w", "-m", "immediate", "stop").Run(); err != nil {
		return fmt.Errorf("crash PostgreSQL: %w", err)
	}
	if err := exec.CommandContext(ctx, ctl, "-D", data, "-l", log, "-w", "-t", "60", "start").Run(); err != nil {
		return fmt.Errorf("restart PostgreSQL: %w", err)
	}
	if recoveries() != before+1 {
		return errors.New("PostgreSQL restarted without crash recovery")
	}
	return nil
}

// drill sends a stream through a receiver that keeps being killed, on a database that keeps
// crashing, and compares the ledger and the reconciliation with what was sent.
func drill(ctx context.Context, name string, plan drillPlan) (r drillResult, err error) {
	if os.Getenv("PAYOUT_PGDATA") == "" {
		return r, errors.New("run with scripts/local.py: the drill crashes its database")
	}
	db, err := openScenario(ctx, name)
	if err != nil {
		return r, err
	}
	defer db.Close()
	dir, err := os.MkdirTemp("", "payout-drill-")
	if err != nil {
		return r, err
	}
	defer os.RemoveAll(dir)
	logs, err := os.Create(filepath.Join(dir, "log"))
	if err != nil {
		return r, err
	}
	defer logs.Close()
	defer func() {
		if err != nil {
			text, _ := os.ReadFile(logs.Name())
			err = fmt.Errorf("%w; the program's last output:\n%s", err, text[max(0, len(text)-2000):])
		}
	}()
	exe, err := os.Executable()
	if err != nil {
		return r, err
	}
	dsn, err := localDSN("payout_replay_" + name)
	if err != nil {
		return r, err
	}
	p := program{exe, append(os.Environ(), "DATABASE_URL="+dsn, "WEBHOOK_SECRETS="+drillSecret), logs}

	events, bank, want := drillData(plan.payouts)
	var bankCSV bytes.Buffer
	fmt.Fprintln(&bankCSV, "payout,cents")
	for _, b := range bank {
		fmt.Fprintf(&bankCSV, "%s,%d\n", b.Payout, *b.Cents)
	}
	bankFile := filepath.Join(dir, "bank.csv")
	if err := os.WriteFile(bankFile, bankCSV.Bytes(), 0o600); err != nil {
		return r, err
	}
	for _, args := range [][]string{{"migrate"}, {"bank", bankFile}} {
		if err := p.command(ctx, args...).Run(); err != nil {
			return r, fmt.Errorf("%s: %w", args[0], err)
		}
	}

	free, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return r, err
	}
	addr := free.Addr().String()
	free.Close()
	receiver, err := p.receiver(ctx, addr)
	if err != nil {
		return r, err
	}
	defer func() {
		receiver.Process.Kill()
		receiver.Wait()
	}()

	deliveries := drillDeliveries(len(events))
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	start := time.Now()
	s := newSender(addr, events)
	var senders sync.WaitGroup
	for i := 0; i < plan.senders; i++ {
		senders.Add(1)
		go func() {
			defer senders.Done()
			for {
				next := int(s.next.Add(1)) - 1
				if next >= len(deliveries) {
					return
				}
				if err := s.deliver(ctx, deliveries[next]); err != nil {
					cancel(err)
					return
				}
			}
		}()
	}

	// Faults are spread over the stream by progress, not by time, so each one hits it on any machine.
	faults := plan.kills + plan.crashes
	for i := 0; i < faults && err == nil; i++ {
		for ctx.Err() == nil && int(s.acknowledged.Load()) < (i+1)*len(deliveries)/(faults+1) {
			time.Sleep(time.Millisecond)
		}
		if ctx.Err() != nil {
			break
		}
		if (i+1)*plan.crashes/faults > i*plan.crashes/faults {
			err = crashPostgres(ctx)
			r.crashes++
			continue
		}
		receiver.Process.Kill()
		receiver.Wait()
		r.kills++
		var restarted *exec.Cmd
		if restarted, err = p.receiver(ctx, addr); err == nil {
			receiver = restarted
		}
	}
	if err != nil {
		cancel(err)
	}
	senders.Wait()
	if err := context.Cause(ctx); err != nil {
		return r, err
	}
	r.took = time.Since(start)

	o, err := snapshot(ctx, db, Outcome{})
	if err != nil {
		return r, err
	}
	r.events, r.deliveries, r.attempts, r.duplicates = len(events), len(deliveries), int(s.attempts.Load()), int(s.duplicates.Load())
	rows := map[string][]Event{}
	for _, e := range o.Events {
		rows[e.ID] = append(rows[e.ID], e)
	}
	for i, e := range events {
		switch got := rows[e.ID]; {
		case len(got) == 0:
			r.lost++
		case got[0] != e:
			r.changed++
		}
		// Two "posted" answers would mean that an acknowledged event disappeared and was posted again.
		posts := s.posted[i].Load()
		if len(rows[e.ID]) > 1 || posts > 1 {
			r.doublePosted++
		}
		if posts == 0 {
			r.lostReplies++
		}
		delete(rows, e.ID)
	}
	r.unexpected = len(rows)
	if r.lost+r.doublePosted+r.changed+r.unexpected > 0 {
		return r, fmt.Errorf("%d events lost, %d double posted, %d changed, %d unexpected", r.lost, r.doublePosted, r.changed, r.unexpected)
	}
	return r, checkReconcile(ctx, p, want)
}

func checkReconcile(ctx context.Context, p program, want []payoutJSON) error {
	out, err := p.command(ctx, "reconcile", "-json").Output()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != exitReview {
		return fmt.Errorf("reconcile: expected exit code %d for the planted differences, got %v", exitReview, err)
	}
	var got reportJSON
	if err := json.Unmarshal(out, &got); err != nil {
		return err
	}
	if !reflect.DeepEqual(got.Payouts, want) {
		return errors.New("the reconciliation differs from the expected one")
	}
	return nil
}

// sender repeats each delivery until the receiver acknowledges it, as a payment provider would.
type sender struct {
	client                                   *http.Client
	url                                      string
	events                                   []Event
	next, acknowledged, attempts, duplicates atomic.Int64
	posted                                   []atomic.Int32 // "posted" answers by event
}

func newSender(addr string, events []Event) *sender {
	transport := &http.Transport{MaxIdleConnsPerHost: runtime.NumCPU() * 8}
	return &sender{client: &http.Client{Transport: transport, Timeout: 15 * time.Second},
		url: "http://" + addr + "/events", events: events, posted: make([]atomic.Int32, len(events))}
}

func (s *sender) deliver(ctx context.Context, i int) error {
	body, err := json.Marshal(s.events[i])
	if err != nil {
		return err
	}
	for ; ; time.Sleep(20 * time.Millisecond) {
		if err := ctx.Err(); err != nil {
			return err
		}
		s.attempts.Add(1)
		status, outcome, err := postSigned(ctx, s.client, s.url, drillSecret, body)
		switch {
		case err != nil || status == http.StatusServiceUnavailable:
			continue
		case status != http.StatusOK:
			return fmt.Errorf("event %s: unexpected answer %d %s", s.events[i].ID, status, outcome)
		case outcome == posted:
			s.posted[i].Add(1)
		default:
			s.duplicates.Add(1)
		}
		s.acknowledged.Add(1)
		return nil
	}
}

func postSigned(ctx context.Context, client *http.Client, url, secret string, body []byte) (status int, outcome string, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return 0, "", err
	}
	now := strconv.FormatInt(time.Now().Unix(), 10)
	req.Header.Set(signatureHeader, "t="+now+",v1="+hex.EncodeToString(signature(secret, now, body)))
	resp, err := client.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	var reply struct{ Outcome string }
	err = json.NewDecoder(resp.Body).Decode(&reply)
	return resp.StatusCode, reply.Outcome, err
}
