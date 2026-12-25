package main

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	"github.com/lib/pq"
)

//go:embed schema_v2.sql
var schemaV2SQL string

// A file does not change once released.
var migrations = []string{schemaSQL, schemaV2SQL}

// openDB connects to DATABASE_URL. A read that waits longer than patience fails; zero waits forever.
func openDB(patience time.Duration) (*sql.DB, error) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		return nil, errors.New("set DATABASE_URL, for example postgres://user:password@host:5432/payouts")
	}
	// The parse errors can quote the password, so they are not passed on.
	invalid := errors.New("DATABASE_URL is not a valid PostgreSQL connection string")
	settings := url
	if strings.HasPrefix(url, "postgres://") || strings.HasPrefix(url, "postgresql://") {
		var err error
		if settings, err = pq.ParseURL(url); err != nil {
			return nil, invalid
		}
	}
	// Wins over a default of off, with which a crash loses events that were already acknowledged.
	connector, err := pq.NewConnector(settings + " synchronous_commit=on")
	if err != nil {
		return nil, invalid
	}
	connector.Dialer(dialer{patience})
	return sql.OpenDB(connector), nil
}

type dialer struct{ patience time.Duration }

func (d dialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	conn, err := (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, network, address)
	if err != nil || d.patience == 0 {
		return conn, err
	}
	return impatientConn{conn, d.patience}, nil
}

func (d dialer) Dial(network, address string) (net.Conn, error) {
	return d.DialContext(context.Background(), network, address)
}

func (d dialer) DialTimeout(network, address string, timeout time.Duration) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return d.DialContext(ctx, network, address)
}

// When a context ends, lib/pq asks the server to cancel and keeps reading. If the server's machine
// has vanished, only a read deadline frees the connection before TCP gives up many minutes later.
type impatientConn struct {
	net.Conn
	patience time.Duration
}

func (c impatientConn) Read(b []byte) (int, error) {
	if err := c.SetReadDeadline(time.Now().Add(c.patience)); err != nil {
		return 0, err
	}
	return c.Conn.Read(b)
}

// migrate brings the schema to the newest version in one transaction and reports where it started.
func migrate(ctx context.Context, db *sql.DB) (from int, err error) {
	tx, err := begin(ctx, db)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	// A second process waits here, then finds nothing left to do. The number only has to be unique to this program.
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(7246203931)`); err != nil {
		return 0, err
	}
	if _, err = tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS payout_schema (
		version int PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())`); err != nil {
		return 0, err
	}
	// Version 1 was once created without a version number.
	err = tx.QueryRowContext(ctx, `SELECT COALESCE(max(version),
		CASE WHEN to_regclass('ledger_events') IS NULL THEN 0 ELSE 1 END) FROM payout_schema`).Scan(&from)
	if err != nil {
		return 0, err
	}
	if from > len(migrations) {
		return from, fmt.Errorf("the schema is version %d and this binary knows %d: use a newer binary", from, len(migrations))
	}
	for v := from; v < len(migrations); v++ {
		if _, err = tx.ExecContext(ctx, migrations[v]); err != nil {
			return from, fmt.Errorf("upgrade to version %d: %w", v+1, err)
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO payout_schema(version) VALUES ($1)`, v+1); err != nil {
			return from, err
		}
	}
	return from, tx.Commit()
}

// checkDatabase refuses a schema this binary was not written for, and a server that acknowledges
// a commit before it is on disk.
func checkDatabase(ctx context.Context, db *sql.DB) error {
	var version int
	var durable bool
	err := db.QueryRowContext(ctx, `SELECT COALESCE(max(version), 0), current_setting('fsync') = 'on'
		AND current_setting('synchronous_commit') <> 'off' FROM payout_schema`).Scan(&version, &durable)
	var missing *pq.Error
	if errors.As(err, &missing) && missing.Code.Name() == "undefined_table" {
		err = nil
	}
	switch {
	case err != nil:
		return err
	case version != len(migrations):
		return fmt.Errorf("the schema is version %d and this binary needs %d: run payout-replay migrate", version, len(migrations))
	case !durable:
		return errors.New("fsync or synchronous_commit is off, so an acknowledged event could be lost in a crash")
	}
	return nil
}
