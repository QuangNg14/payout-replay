package main

import (
	"math"
	"testing"
)

func TestMoneyDistinguishesMissingZeroAndSignedCents(t *testing.T) {
	if got := cents(nil); got != "-" {
		t.Fatalf("missing amount rendered as %s", got)
	}
	for n, want := range map[int64]string{0: "$0.00", -3: "-$0.03", 77: "$0.77", 7700: "$77.00", math.MinInt64: "-$92233720368547758.08"} {
		if got := cents(&n); got != want {
			t.Errorf("cents(%d) = %s, want %s", n, got, want)
		}
	}
}

func TestStatusDistinguishesUnmatchedFromZero(t *testing.T) {
	var zero int64
	for _, tc := range []struct {
		row  Settlement
		want string
	}{
		{Settlement{Pending: 100}, "pending-only"},
		{Settlement{Expected: &zero}, "ledger-only"},
		{Settlement{Expected: &zero, Waiting: true}, "awaiting-bank"},
		{Settlement{Bank: &zero}, "bank-only"},
		{Settlement{Expected: &zero, Bank: &zero, Variance: &zero}, "matched"},
	} {
		if got := tc.row.Status(); got != tc.want {
			t.Errorf("%+v: %s, want %s", tc.row, got, tc.want)
		}
	}
}
