package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeFile(t *testing.T, name, text string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestEventJSON(t *testing.T) {
	const good = `{"id":"evt-1","payout":"po-1","kind":"charge","state":"posted","cents":100}`
	swap := func(old, new string) string { return strings.Replace(good, old, new, 1) }
	for _, tc := range []struct{ body, want string }{
		{good, ""},
		{swap("100", "1000000000000000"), ""},
		{swap(`"evt-1"`, `"evt é 1"`), ""},
		{swap("100", "1000000000000001"), "beyond"},
		{swap("100", "9223372036854775808"), "cannot unmarshal"},
		{swap("100", "100.0"), "cannot unmarshal"},
		{swap("100", "1e2"), "cannot unmarshal"},
		{swap("100", `"100"`), "cannot unmarshal"},
		{swap("100", "null"), "positive cents"},
		{swap(`,"cents":100`, ""), "positive cents"},
		{swap("100", "-100"), "positive cents"},
		{swap("charge", "refund"), "negative cents"},
		{swap("charge", "fee"), "negative cents"},
		{swap("charge", "gift"), "kind must be"},
		{swap("posted", "settled"), "state must be"},
		{swap("evt-1", ""), "id is missing"},
		{swap(`"payout":"po-1",`, ""), "payout is missing"},
		{swap("po-1", "po-1 "), "space"},
		{swap("evt-1", `a\u0000b`), "invalid character"},
		{swap("evt-1", "a\xffb"), "invalid character"},
		{swap("evt-1", `a\ud800b`), "invalid character"},
		{swap("evt-1", strings.Repeat("x", 201)), "longer than"},
		{swap(`"cents"`, `"currency":"USD","cents"`), "unknown field"},
		{swap("100", `100,"settles":"evt-0"`), ""},
		{swap("100", `100,"settles":"evt-1"`), "settle itself"},
		{swap("100", `100,"settles":" evt-0"`), "settles starts or ends with a space"},
		{swap(`"posted","cents":100`, `"pending","cents":100,"settles":"evt-0"`), "cannot settle another"},
		{swap(`"posted","cents":100`, `"void","cents":100,"settles":"evt-0"`), ""},
		{swap("posted", "void"), "must name the pending event"},
		{good + good, "after the JSON"},
		{"null", "id is missing"},
		{"[]", "cannot unmarshal"},
		{"", "EOF"},
	} {
		var e Event
		err := decodeStrict([]byte(tc.body), &e)
		if err == nil {
			err = e.validate()
		}
		if (tc.want == "") != (err == nil) || err != nil && !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: got %v, want %q", tc.body, err, tc.want)
		}
	}
}

func TestEventFilesNameTheBadLine(t *testing.T) {
	const line = `{"id":"%s","payout":"po-1","kind":"charge","state":"posted","cents":%s}` + "\n"
	jsonl := func(id, cents string) string { return fmt.Sprintf(line, id, cents) }
	const header = "id,payout,kind,state,cents\n"
	for _, tc := range []struct {
		name, text string
		rows       int
		want       string
	}{
		{"a.jsonl", jsonl("a", "1") + "\n" + jsonl("b", "2") + jsonl("a", "1"), 3, ""},
		{"a.ndjson", strings.TrimSpace(jsonl("a", "1")), 1, ""},
		{"a.jsonl", jsonl("a", "1") + "\n" + jsonl("b", "2.5"), 0, "line 3"},
		{"a.jsonl", jsonl("a", "1") + jsonl("b", "1") + jsonl("a", "2"), 0, "line 3: event \"a\" is already on line 1"},
		{"a.csv", header + "a,po-1,charge,posted,1\nb,po-1,fee,pending,-1\n", 2, ""},
		{"a.CSV", "\ufeffid,payout,kind,state,cents\r\na,po-1,charge,posted,1\r\n", 1, ""},
		{"a.csv", header + "a,po-1,charge,posted,1\nb,po-1,charge,posted,12.50\n", 0, "line 3"},
		{"a.csv", "id,payout,kind,state,cents,settles\na,po-1,charge,pending,1,\nb,po-1,charge,posted,1,a\n", 2, ""},
		{"a.csv", "id,payout,kind,state,cents,settles\na,po-1,charge,pending,1,b\n", 0, "line 2: a pending event"},
		{"a.csv", header + "a,po-1,charge,posted,9223372036854775808\n", 0, "line 2"},
		{"a.csv", header + "a,po-1,charge,posted\n", 0, "line 2"},
		{"a.csv", header + "\"a\nb\",po-1,charge,posted,1\n", 0, "line 2"},
		{"a.csv", header + "a,po-1,charge,posted,1\n\"b,po-1,charge,posted,1\n", 0, "line"},
		{"a.csv", "payout,id,kind,state,cents\n", 0, "first line must be id,payout,kind,state,cents"},
		{"a.csv", "", 0, "first line"},
		{"a.txt", header, 0, "expected a .csv or .jsonl"},
	} {
		rows, err := readEvents(writeFile(t, tc.name, tc.text))
		if (tc.want == "") != (err == nil) || err != nil && !strings.Contains(err.Error(), tc.want) || len(rows) != tc.rows {
			t.Errorf("%s %q: got %d rows, %v; want %d, %q", tc.name, tc.text, len(rows), err, tc.rows, tc.want)
		}
	}
}

func TestBankFiles(t *testing.T) {
	for _, tc := range []struct {
		name, text string
		rows       int
		want       string
	}{
		{"b.csv", "payout,cents\npo-1,7500\npo-2,-20\npo-1,7500\n", 3, ""},
		{"b.jsonl", `{"payout":"po-1","cents":0}`, 1, ""},
		{"b.jsonl", `{"payout":"po-1"}`, 0, "line 1: cents is missing"},
		{"b.jsonl", `{"payout":"po-1","cents":75.5}`, 0, "line 1"},
		{"b.csv", "payout,cents\npo-1,7500\npo-1,7501\n", 0, "line 3: payout \"po-1\" is already on line 2"},
		{"b.csv", "payout,cents\npo-1,1000000000000001\n", 0, "line 2"},
		{"b.csv", "payout,cents\n,1\n", 0, "line 2: payout is missing"},
	} {
		rows, err := readBank(writeFile(t, tc.name, tc.text))
		if (tc.want == "") != (err == nil) || err != nil && !strings.Contains(err.Error(), tc.want) || len(rows) != tc.rows {
			t.Errorf("%q: got %d rows, %v; want %d, %q", tc.text, len(rows), err, tc.rows, tc.want)
		}
	}
}

func TestSignature(t *testing.T) {
	const (
		first  = "0123456789abcdef0123456789abcdef"
		second = "fedcba9876543210fedcba9876543210"
		body   = `{"id":"evt-1"}`
		// printf '1766649600.{"id":"evt-1"}' | openssl dgst -sha256 -hmac 0123456789abcdef0123456789abcdef
		byFirst = "79656e5652860f1e94287377215a09b6f885b4751d3879fa55e118115f760ddb"
	)
	now := time.Unix(1766649600, 0)
	bySecond := fmt.Sprintf("%x", signature(second, "1766649600", []byte(body)))
	both := []string{first, second}
	for _, tc := range []struct {
		name    string
		secrets []string
		header  string
		body    string
		now     time.Time
		ok      bool
	}{
		{"valid", []string{first}, "t=1766649600,v1=" + byFirst, body, now, true},
		{"space after the comma", []string{first}, "t=1766649600, v1=" + byFirst, body, now, true},
		{"old secret during a rotation", both, "t=1766649600,v1=" + byFirst, body, now, true},
		{"new secret during a rotation", both, "t=1766649600,v1=" + bySecond, body, now, true},
		{"one signature per secret", []string{second}, "t=1766649600,v1=" + byFirst + ",v1=" + bySecond, body, now, true},
		{"secret no longer active", []string{second}, "t=1766649600,v1=" + byFirst, body, now, false},
		{"other body", []string{first}, "t=1766649600,v1=" + byFirst, body + " ", now, false},
		{"other timestamp", []string{first}, "t=1766649601,v1=" + byFirst, body, now, false},
		{"at the tolerance", []string{first}, "t=1766649600,v1=" + byFirst, body, now.Add(tolerance), true},
		{"too old", []string{first}, "t=1766649600,v1=" + byFirst, body, now.Add(tolerance + time.Second), false},
		{"too far ahead", []string{first}, "t=1766649600,v1=" + byFirst, body, now.Add(-tolerance - time.Second), false},
		{"signed text that is no time", []string{first}, fmt.Sprintf("t=soon,v1=%x", signature(first, "soon", []byte(body))), body, now, false},
		{"cut short", []string{first}, "t=1766649600,v1=" + byFirst[:32], body, now, false},
		{"not hex", []string{first}, "t=1766649600,v1=zz", body, now, false},
		{"other version", []string{first}, "t=1766649600,v0=" + byFirst, body, now, false},
		{"no signature", []string{first}, "t=1766649600", body, now, false},
		{"empty", []string{first}, "", body, now, false},
	} {
		if err := verify(tc.secrets, tc.header, []byte(tc.body), tc.now); (err == nil) != tc.ok {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
}

func TestSecrets(t *testing.T) {
	one, two := strings.Repeat("a", 32), strings.Repeat("b", 40)
	for _, tc := range []struct {
		env, file string
		want      int
	}{
		{one, "", 1}, {one + " " + two, "", 2}, {"", one + "\n" + two + "\n", 2},
		{"", "", 0}, {one, two, 0}, {one + " " + two + " " + one, "", 0}, {one + " short", "", 0}, {"", "\n", 0},
	} {
		t.Setenv("WEBHOOK_SECRETS", tc.env)
		t.Setenv("WEBHOOK_SECRETS_FILE", "")
		if tc.file != "" {
			t.Setenv("WEBHOOK_SECRETS_FILE", writeFile(t, "secrets", tc.file))
		}
		secrets, err := loadSecrets()
		if len(secrets) != tc.want || (err == nil) != (tc.want > 0) {
			t.Errorf("%+v: got %d secrets, %v", tc, len(secrets), err)
		}
		if err != nil && (strings.Contains(err.Error(), "aaa") || strings.Contains(err.Error(), "short\"")) {
			t.Errorf("the error shows a secret: %v", err)
		}
	}
}

func TestDatabaseURLErrorHidesThePassword(t *testing.T) {
	for _, url := range []string{"postgres://user:hun/ter2@host/db", "postgres://user:hunter2@host:port/db", "password=hunter2 garbage", ""} {
		t.Setenv("DATABASE_URL", url)
		_, err := openDB(0)
		if err == nil || strings.Contains(err.Error(), "hun") {
			t.Errorf("%q: %v", url, err)
		}
	}
}

func TestMetricsHistogram(t *testing.T) {
	m := newMetrics()
	for _, took := range []time.Duration{time.Millisecond, 3 * time.Millisecond, time.Minute} {
		m.observe(posted, took)
	}
	var out strings.Builder
	m.write(&out)
	for _, want := range []string{
		`payout_deliveries_total{outcome="posted"} 3`, `payout_deliveries_total{outcome="busy"} 0`,
		`_bucket{le="0.001"} 1`, `_bucket{le="0.0025"} 1`, `_bucket{le="0.005"} 2`, `_bucket{le="10"} 2`, `_bucket{le="+Inf"} 3`,
		"payout_delivery_duration_seconds_sum 60.004", "payout_delivery_duration_seconds_count 3",
	} {
		if !strings.Contains(out.String(), want+"\n") {
			t.Errorf("no %q in\n%s", want, out.String())
		}
	}
	if strings.Contains(out.String(), "payout_dead_letters_open") {
		t.Error("a gauge that was never read is shown")
	}
}
