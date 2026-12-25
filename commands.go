package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"text/tabwriter"
	"time"
)

const usage = `usage: payout-replay COMMAND

Against the database in DATABASE_URL:
  migrate                               create or upgrade the schema
  serve [-addr :8080] [-ops-addr 127.0.0.1:9000] [-slots 8] [-bank-lag 72h]
                                        receive signed events on POST /events
  load [-workers 4] FILE                post events from a .csv or .jsonl file
  bank [-correct NOTE] FILE             record settled amounts from a .csv or .jsonl file
  reconcile [-json] [-bank-lag DURATION] [-pending-older-than DURATION]
                                        compare the ledger with the bank
  redeliver -id ID -from FILE           deliver one event again from a file
  deadletters [-all]                    list refused deliveries
  deadletters resolve -note TEXT NUMBER

serve also needs WEBHOOK_SECRETS or WEBHOOK_SECRETS_FILE.
Exit codes: 0 done, 1 a person must look at the result, 2 the command could not finish.

Against a disposable cluster, started by scripts/local.py: demo, bench, drill
`

// Exit codes of the operator commands. They return an error only for exitFailed.
const (
	exitDone   = 0
	exitReview = 1
	exitFailed = 2
)

var commands = map[string]func(ctx context.Context, name string, args []string) (int, error){
	"serve":       serveCommand,
	"migrate":     migrateCommand,
	"load":        loadCommand,
	"bank":        bankCommand,
	"reconcile":   reconcileCommand,
	"redeliver":   redeliverCommand,
	"deadletters": deadLettersCommand,
}

// parse accepts flags before and after the other arguments, and wants exactly n of those. A bad
// flag exits with 2, which is exitFailed.
func parse(fs *flag.FlagSet, args []string, n int) ([]string, error) {
	var rest []string
	fs.Parse(args)
	for fs.NArg() > 0 {
		rest = append(rest, fs.Arg(0))
		fs.Parse(fs.Args()[1:])
	}
	if len(rest) != n {
		return nil, fmt.Errorf("%s: expected %d argument(s) besides flags, got %d", fs.Name(), n, len(rest))
	}
	return rest, nil
}

// openCurrent opens DATABASE_URL and refuses a schema this binary does not know.
func openCurrent(ctx context.Context) (*sql.DB, error) {
	db, err := openDB(0)
	if err != nil {
		return nil, err
	}
	if err := checkDatabase(ctx, db); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func serveCommand(ctx context.Context, name string, args []string) (int, error) {
	fs := flag.NewFlagSet(name, flag.ExitOnError)
	addr := fs.String("addr", ":8080", "address for POST /events")
	opsAddr := fs.String("ops-addr", "127.0.0.1:9000", "address for /healthz, /readyz and /metrics; they have no authentication")
	slots := fs.Int("slots", 8, "events posted at the same time, each on its own database connection")
	bankLag := fs.Duration("bank-lag", 72*time.Hour, "how long after its last event a payout may lack a bank row before the gauges count it")
	if _, err := parse(fs, args, 0); err != nil {
		return exitFailed, err
	}
	if *slots < 1 || *bankLag < 0 {
		return exitFailed, errors.New("-slots must be at least 1 and -bank-lag not negative")
	}
	secrets, err := loadSecrets()
	if err != nil {
		return exitFailed, err
	}
	// The context ends a slow delivery first; the longer patience is for a server that stopped answering.
	db, err := openDB(2 * deliveryTimeout)
	if err != nil {
		return exitFailed, err
	}
	defer db.Close()
	ops, err := openDB(30 * time.Second)
	if err != nil {
		return exitFailed, err
	}
	defer ops.Close()
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	if err := serve(ctx, newReceiver(db, ops, secrets, *slots, *bankLag, log), *addr, *opsAddr); err != nil {
		return exitFailed, err
	}
	return exitDone, nil
}

func migrateCommand(ctx context.Context, name string, args []string) (int, error) {
	if _, err := parse(flag.NewFlagSet(name, flag.ExitOnError), args, 0); err != nil {
		return exitFailed, err
	}
	db, err := openDB(0)
	if err != nil {
		return exitFailed, err
	}
	defer db.Close()
	from, err := migrate(ctx, db)
	if err != nil {
		return exitFailed, err
	}
	fmt.Printf("schema version %d, was %d\n", len(migrations), from)
	return exitDone, nil
}

func loadCommand(ctx context.Context, name string, args []string) (int, error) {
	fs := flag.NewFlagSet(name, flag.ExitOnError)
	workers := fs.Int("workers", 4, "events posted at the same time")
	file, err := parse(fs, args, 1)
	if err != nil {
		return exitFailed, err
	}
	if *workers < 1 {
		return exitFailed, errors.New("-workers must be at least 1")
	}
	events, err := readEvents(file[0])
	if err != nil {
		return exitFailed, fmt.Errorf("nothing was loaded: %w", err)
	}
	db, err := openCurrent(ctx)
	if err != nil {
		return exitFailed, err
	}
	defer db.Close()
	outcomes, err := load(ctx, db, events, *workers)
	count := map[string]int{}
	for i, outcome := range outcomes {
		count[outcome]++
		if outcome == conflict {
			fmt.Fprintf(os.Stderr, "rejected %s: %v\n", events[i].ID, errChangedEvent)
		}
	}
	fmt.Printf("%d events: %d posted, %d duplicate, %d rejected\n", len(events), count[posted], count[duplicate], count[conflict])
	if err != nil {
		return exitFailed, fmt.Errorf("stopped early, run the same command again: %w", err)
	}
	if count[conflict] > 0 {
		return exitReview, nil
	}
	return exitDone, nil
}

// load returns one outcome per event, empty for those it did not finish before an error.
func load(ctx context.Context, db *sql.DB, events []Event, workers int) ([]string, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	db.SetMaxOpenConns(workers)
	db.SetMaxIdleConns(workers)
	outcomes := make([]string, len(events))
	var next atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				i := int(next.Add(1)) - 1
				if i >= len(events) {
					return
				}
				outcome, err := accept(ctx, db, events[i])
				if err != nil {
					cancel(err)
					return
				}
				outcomes[i] = outcome
			}
		}()
	}
	wg.Wait()
	return outcomes, context.Cause(ctx)
}

func bankCommand(ctx context.Context, name string, args []string) (int, error) {
	fs := flag.NewFlagSet(name, flag.ExitOnError)
	note := fs.String("correct", "", "accept changed amounts and record each one with this `note`")
	file, err := parse(fs, args, 1)
	if err != nil {
		return exitFailed, err
	}
	rows, err := readBank(file[0])
	if err != nil {
		return exitFailed, fmt.Errorf("nothing was recorded: %w", err)
	}
	db, err := openCurrent(ctx)
	if err != nil {
		return exitFailed, err
	}
	defer db.Close()
	r, err := recordBank(ctx, db, rows, *note)
	if err != nil {
		return exitFailed, fmt.Errorf("stopped, run the same command again: %w", err)
	}
	if len(r.refused) > 0 {
		for _, c := range r.refused {
			fmt.Fprintf(os.Stderr, "payout %s is recorded as %s and the file says %s\n", c.payout, cents(&c.old), cents(&c.new))
		}
		fmt.Fprintln(os.Stderr, "nothing was recorded; if the file is right, run again with -correct NOTE")
		return exitReview, nil
	}
	fmt.Printf("%d rows: %d new, %d unchanged, %d corrected\n", len(rows), r.added, r.unchanged, r.corrected)
	return exitDone, nil
}

type bankChange struct {
	payout   string
	old, new int64
}

type bankResult struct {
	added, unchanged, corrected int
	refused                     []bankChange
}

// recordBank records every row or, on a refusal or an error, none.
func recordBank(ctx context.Context, db *sql.DB, rows []BankRow, note string) (bankResult, error) {
	var r bankResult
	tx, err := begin(ctx, db)
	if err != nil {
		return r, err
	}
	defer tx.Rollback()
	// One file at a time, so two of them cannot both compare with an amount the other is changing. Reads go on.
	if _, err := tx.ExecContext(ctx, `LOCK TABLE bank_settlements IN SHARE ROW EXCLUSIVE MODE`); err != nil {
		return r, err
	}
	for _, b := range rows {
		c := bankChange{payout: b.Payout, new: *b.Cents}
		err := tx.QueryRowContext(ctx, `SELECT cents FROM bank_settlements WHERE payout = $1`, b.Payout).Scan(&c.old)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			r.added++
			_, err = tx.ExecContext(ctx, `INSERT INTO bank_settlements(payout,cents) VALUES ($1,$2)`, b.Payout, c.new)
		case err != nil:
		case c.old == c.new:
			r.unchanged++
		case note == "":
			r.refused = append(r.refused, c)
		default:
			r.corrected++
			_, err = tx.ExecContext(ctx, `WITH changed AS (UPDATE bank_settlements SET cents = $2 WHERE payout = $1)
				INSERT INTO bank_corrections(payout,old_cents,new_cents,note) VALUES ($1,$3,$2,$4)`, b.Payout, c.new, c.old, note)
		}
		if err != nil {
			return r, fmt.Errorf("payout %q: %w", b.Payout, err)
		}
	}
	if len(r.refused) > 0 {
		return r, nil
	}
	return r, tx.Commit()
}

func reconcileCommand(ctx context.Context, name string, args []string) (int, error) {
	fs := flag.NewFlagSet(name, flag.ExitOnError)
	asJSON := fs.Bool("json", false, "print JSON instead of a table")
	bankLag := fs.Duration("bank-lag", 0, "how long after its last event a payout may lack a bank row, such as 72h")
	age := fs.Duration("pending-older-than", 0, "also list events that nothing has settled this long after they were received, such as 72h")
	if _, err := parse(fs, args, 0); err != nil {
		return exitFailed, err
	}
	if *age < 0 || *bankLag < 0 {
		return exitFailed, errors.New("-pending-older-than and -bank-lag must not be negative")
	}
	db, err := openCurrent(ctx)
	if err != nil {
		return exitFailed, err
	}
	defer db.Close()
	rows, err := report(ctx, db, *bankLag)
	if err != nil {
		return exitFailed, err
	}
	overdue := []Receipt{}
	if *age > 0 {
		if overdue, err = overduePending(ctx, db, *age); err != nil {
			return exitFailed, err
		}
	}
	if *asJSON {
		err = printJSON(os.Stdout, rows, overdue)
	} else {
		err = printReport(os.Stdout, rows, overdue)
	}
	if err != nil {
		return exitFailed, err
	}
	if len(overdue) > 0 {
		return exitReview, nil
	}
	for _, s := range rows {
		if s.unreconciled() {
			return exitReview, nil
		}
	}
	return exitDone, nil
}

// The database measures the age, because its clock set received_at.
func overduePending(ctx context.Context, db *sql.DB, age time.Duration) ([]Receipt, error) {
	rows, err := db.QueryContext(ctx, `SELECT id,payout,kind,state,cents,received_at FROM ledger_events p
		WHERE state = 'pending' AND received_at < now() - $1 * interval '1 microsecond'
		  AND NOT EXISTS (SELECT 1 FROM ledger_events s WHERE s.settles = p.id AND s.payout = p.payout) ORDER BY received_at, id`, age.Microseconds())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	overdue := []Receipt{}
	for rows.Next() {
		var r Receipt
		if err := rows.Scan(&r.ID, &r.Payout, &r.Kind, &r.State, &r.Cents, &r.ReceivedAt); err != nil {
			return nil, err
		}
		overdue = append(overdue, r)
	}
	return overdue, rows.Err()
}

type payoutJSON struct {
	Payout   string `json:"payout"`
	Status   string `json:"status"`
	Posted   *int64 `json:"posted_cents"`
	Bank     *int64 `json:"bank_cents"`
	Variance *int64 `json:"variance_cents"`
	Pending  int64  `json:"pending_cents"`
}

type reportJSON struct {
	Payouts []payoutJSON `json:"payouts"`
	Overdue []Receipt    `json:"overdue_pending"`
}

func printJSON(w io.Writer, rows []Settlement, overdue []Receipt) error {
	r := reportJSON{Payouts: []payoutJSON{}, Overdue: overdue}
	for _, s := range rows {
		r.Payouts = append(r.Payouts, payoutJSON{s.Payout, s.Status(), s.Expected, s.Bank, s.Variance, s.Pending})
	}
	e := json.NewEncoder(w)
	e.SetIndent("", "  ")
	return e.Encode(r)
}

func printReport(w io.Writer, rows []Settlement, overdue []Receipt) error {
	if err := printSettlements(w, rows); err != nil {
		return err
	}
	unreconciled := 0
	for _, s := range rows {
		if s.unreconciled() {
			unreconciled++
		}
	}
	fmt.Fprintf(w, "\n%d payouts, %d unreconciled\n", len(rows), unreconciled)
	for _, r := range overdue {
		fmt.Fprintf(w, "overdue pending: %s\n", r)
	}
	return nil
}

func (r Receipt) String() string {
	settles := ""
	if r.Settles != "" {
		settles = "  settles " + r.Settles
	}
	return fmt.Sprintf("%s  %s  %s  %s  %s%s  received %s", r.ID, r.Payout, r.Kind, r.State, cents(&r.Cents), settles, r.ReceivedAt.UTC().Format(time.RFC3339))
}

func redeliverCommand(ctx context.Context, name string, args []string) (int, error) {
	fs := flag.NewFlagSet(name, flag.ExitOnError)
	id := fs.String("id", "", "event to deliver")
	from := fs.String("from", "", "`file` that has the event as it was first sent")
	if _, err := parse(fs, args, 0); err != nil {
		return exitFailed, err
	}
	if *id == "" || *from == "" {
		return exitFailed, errors.New("redeliver: -id and -from are both needed")
	}
	events, err := readEvents(*from)
	if err != nil {
		return exitFailed, err
	}
	var e Event
	for _, candidate := range events {
		if candidate.ID == *id {
			e = candidate
		}
	}
	if e.ID == "" {
		return exitFailed, fmt.Errorf("%s has no event %q", *from, *id)
	}
	db, err := openCurrent(ctx)
	if err != nil {
		return exitFailed, err
	}
	defer db.Close()
	show := func(when string) error {
		r, err := findReceipt(ctx, db, e.ID)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			fmt.Printf("%s  no receipt\n", when)
		case err != nil:
			return err
		default:
			fmt.Printf("%s  %s\n", when, r)
		}
		return nil
	}
	if err := show("before"); err != nil {
		return exitFailed, err
	}
	inserted, delivery := deliver(ctx, db, e, false)
	if delivery != nil && !errors.Is(delivery, errChangedEvent) {
		return exitFailed, fmt.Errorf("stopped, run the same command again: %w", delivery)
	}
	if err := show("after "); err != nil {
		return exitFailed, err
	}
	switch {
	case delivery != nil:
		fmt.Printf("refused  the file has different content for %s\n", e.ID)
		return exitReview, nil
	case inserted:
		fmt.Println("posted")
	default:
		fmt.Println("duplicate, nothing changed")
	}
	return exitDone, nil
}

func deadLettersCommand(ctx context.Context, name string, args []string) (int, error) {
	if len(args) > 0 && args[0] == "resolve" {
		return resolveCommand(ctx, name+" resolve", args[1:])
	}
	fs := flag.NewFlagSet(name, flag.ExitOnError)
	all := fs.Bool("all", false, "include resolved ones")
	if _, err := parse(fs, args, 0); err != nil {
		return exitFailed, err
	}
	db, err := openCurrent(ctx)
	if err != nil {
		return exitFailed, err
	}
	defer db.Close()
	letters, err := deadLetters(ctx, db, *all)
	if err != nil {
		return exitFailed, err
	}
	out := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(out, "NUMBER\tEVENT\tDELIVERIES\tLAST SEEN\tREASON\tRESOLVED")
	for _, d := range letters {
		note := "-"
		if d.Note != nil {
			note = *d.Note
		}
		fmt.Fprintf(out, "%d\t%s\t%d\t%s\t%s\t%s\n", d.Number, d.Event.ID, d.Deliveries, d.LastSeen.UTC().Format(time.RFC3339), d.Reason, note)
	}
	if err := out.Flush(); err != nil {
		return exitFailed, err
	}
	return exitDone, nil
}

func resolveCommand(ctx context.Context, name string, args []string) (int, error) {
	fs := flag.NewFlagSet(name, flag.ExitOnError)
	note := fs.String("note", "", "what was found and done")
	rest, err := parse(fs, args, 1)
	if err != nil {
		return exitFailed, err
	}
	number, err := strconv.ParseInt(rest[0], 10, 64)
	if err != nil || *note == "" {
		return exitFailed, fmt.Errorf("%s: expected a number from the list and a -note", name)
	}
	db, err := openCurrent(ctx)
	if err != nil {
		return exitFailed, err
	}
	defer db.Close()
	found, err := resolve(ctx, db, number, *note)
	if err != nil {
		return exitFailed, err
	}
	if !found {
		return exitFailed, fmt.Errorf("dead letter %d is not open", number)
	}
	fmt.Printf("dead letter %d resolved\n", number)
	return exitDone, nil
}

// run is main without os.Exit, so the test binary can stand in for the program.
func run(args []string) int {
	name := "demo"
	if len(args) > 0 {
		name = args[0]
	}
	if command, ok := commands[name]; ok {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		context.AfterFunc(ctx, stop) // a second signal ends the process at once
		code, err := command(ctx, name, args[1:])
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
		}
		return code
	}
	local := func(limit time.Duration, f func(context.Context, io.Writer) error) int {
		ctx, cancel := context.WithTimeout(context.Background(), limit)
		defer cancel()
		if err := f(ctx, os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		return 0
	}
	switch name {
	case "demo":
		return local(2*time.Minute, demo)
	case "bench":
		return local(60*time.Minute, benchmark)
	case "drill":
		return local(30*time.Minute, fullDrill)
	case "refund-worker":
		return workerMain(args)
	case "help", "-h", "-help", "--help":
		fmt.Print(usage)
		return exitDone
	}
	fmt.Fprint(os.Stderr, usage)
	return exitFailed
}
