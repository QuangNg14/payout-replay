package main

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	maxText = 200 // bytes in an ID; keeps every unique index entry well inside PostgreSQL's limit
	// Ten trillion in major units. Thousands of these still add up inside int64, so one absurd
	// event, which could never be deleted, cannot break every later reconciliation.
	maxCents = 1_000_000_000_000_000
)

func (e Event) validate() error {
	if err := checkText("id", e.ID); err != nil {
		return err
	}
	if err := checkText("payout", e.Payout); err != nil {
		return err
	}
	switch {
	case e.State != "posted" && e.State != "pending" && e.State != "void":
		return errors.New(`state must be "posted", "pending" or "void"`)
	case e.Kind != "charge" && e.Kind != "refund" && e.Kind != "fee":
		return errors.New(`kind must be "charge", "refund" or "fee"`)
	case e.State == "pending" && e.Settles != "":
		return errors.New("a pending event cannot settle another")
	case e.State == "void" && e.Settles == "":
		return errors.New("a void event must name the pending event it cancels in settles")
	case e.Settles != "" && e.Settles == e.ID:
		return errors.New("an event cannot settle itself")
	case e.Kind == "charge" && e.Cents <= 0:
		return errors.New("a charge needs positive cents")
	case e.Kind != "charge" && e.Cents >= 0:
		return fmt.Errorf("a %s needs negative cents", e.Kind)
	}
	if e.Settles != "" {
		if err := checkText("settles", e.Settles); err != nil {
			return err
		}
	}
	return checkCents(e.Cents)
}

// checkText refuses IDs that would look equal to a person but not to the join, and bytes PostgreSQL cannot store.
func checkText(field, s string) error {
	switch {
	case s == "":
		return fmt.Errorf("%s is missing", field)
	case len(s) > maxText:
		return fmt.Errorf("%s is longer than %d bytes", field, maxText)
	case strings.TrimSpace(s) != s:
		return fmt.Errorf("%s starts or ends with a space", field)
	}
	for _, r := range s {
		// JSON decoding turns invalid UTF-8 into RuneError, which would merge different IDs.
		if r == utf8.RuneError || !unicode.IsPrint(r) {
			return fmt.Errorf("%s has an unprintable or invalid character", field)
		}
	}
	return nil
}

func checkCents(n int64) error {
	if n > maxCents || n < -maxCents {
		return fmt.Errorf("cents is beyond %d", int64(maxCents))
	}
	return nil
}

func parseCents(s string) (int64, error) {
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("cents %.40q is not a whole number that fits in 64 bits", s)
	}
	return n, nil
}

func decodeStrict(data []byte, v any) error {
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return err
	}
	if _, err := d.Token(); err != io.EOF {
		return errors.New("text after the JSON object")
	}
	return nil
}

// A nil amount tells a missing field from a real zero.
type BankRow struct {
	Payout string `json:"payout"`
	Cents  *int64 `json:"cents"`
}

func readEvents(path string) ([]Event, error) {
	type origin struct {
		line  int
		event Event
	}
	seen := map[string]origin{}
	parse := func(f []string) (Event, error) {
		n, err := parseCents(f[4])
		e := Event{ID: f[0], Payout: f[1], Kind: f[2], State: f[3], Cents: n}
		if len(f) > 5 {
			e.Settles = f[5]
		}
		return e, err
	}
	return readRows(path, []string{"id", "payout", "kind", "state", "cents"}, []string{"settles"}, parse, func(line int, e Event) error {
		if err := e.validate(); err != nil {
			return err
		}
		if first, ok := seen[e.ID]; ok && first.event != e {
			return fmt.Errorf("event %q is already on line %d with different content", e.ID, first.line)
		}
		seen[e.ID] = origin{line, e}
		return nil
	})
}

func readBank(path string) ([]BankRow, error) {
	type origin struct {
		line  int
		cents int64
	}
	seen := map[string]origin{}
	parse := func(f []string) (BankRow, error) {
		n, err := parseCents(f[1])
		return BankRow{f[0], &n}, err
	}
	return readRows(path, []string{"payout", "cents"}, nil, parse, func(line int, b BankRow) error {
		if err := checkText("payout", b.Payout); err != nil {
			return err
		}
		if b.Cents == nil {
			return errors.New("cents is missing")
		}
		if first, ok := seen[b.Payout]; ok && first.cents != *b.Cents {
			return fmt.Errorf("payout %q is already on line %d with a different amount", b.Payout, first.line)
		}
		seen[b.Payout] = origin{line, *b.Cents}
		return checkCents(*b.Cents)
	})
}

// readRows returns every row or, for the first bad line, an error that names it. The whole file is
// held in memory, so what was checked is what gets loaded.
func readRows[T any](path string, columns, optional []string, parse func([]string) (T, error), check func(int, T) error) ([]T, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	data = bytes.TrimPrefix(data, []byte("\ufeff")) // Excel starts a UTF-8 CSV with one
	var rows []T
	add := func(line int, row T, err error) error {
		if err == nil {
			err = check(line, row)
		}
		if err != nil {
			return fmt.Errorf("%s line %d: %w", path, line, err)
		}
		rows = append(rows, row)
		return nil
	}
	switch strings.ToLower(filepath.Ext(path)) {
	case ".jsonl", ".ndjson":
		for i, line := range bytes.Split(data, []byte("\n")) {
			if len(bytes.TrimSpace(line)) == 0 {
				continue
			}
			var row T
			err := decodeStrict(line, &row)
			if err := add(i+1, row, err); err != nil {
				return nil, err
			}
		}
	case ".csv":
		r := csv.NewReader(bytes.NewReader(data))
		header, err := r.Read()
		if err != nil || !slices.Equal(header, columns) && !slices.Equal(header, slices.Concat(columns, optional)) {
			return nil, fmt.Errorf("%s: the first line must be %s", path, strings.Join(columns, ","))
		}
		for {
			fields, err := r.Read()
			if err == io.EOF {
				break
			}
			if err != nil {
				return nil, fmt.Errorf("%s: %w", path, err) // names the line itself
			}
			line, _ := r.FieldPos(0)
			row, err := parse(fields)
			if err := add(line, row, err); err != nil {
				return nil, err
			}
		}
	default:
		return nil, fmt.Errorf("%s: expected a .csv or .jsonl file", path)
	}
	return rows, nil
}
