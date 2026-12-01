package ledger

import (
	"fmt"
	"maps"
	"math"
	"math/rand"
	"reflect"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

var t0 = time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

// base returns a fresh copy of the base balances used by every scenario.
func base() map[string]int64 {
	return map[string]int64{"A1": 200_000, "A2": 50_000}
}

func auth(id, acc, tx string, amt int64) Event {
	return Event{EventID: id, Type: Authorization, AccountID: acc, TxID: tx, Amount: amt, TS: t0}
}

func rev(id, acc, tx string, amt int64) Event {
	return Event{EventID: id, Type: Reversal, AccountID: acc, TxID: tx, Amount: amt, TS: t0}
}

func at(ev Event, ts time.Time) Event {
	ev.TS = ts
	return ev
}

// want is the expected verdict for one event.
type want struct {
	outcome   Outcome
	reason    Reason
	field     string
	partial   bool
	remaining int64
}

// applied: fully applied event; remaining is what is still reversible afterwards.
func applied(remaining int64) want { return want{outcome: Applied, remaining: remaining} }

// partial: applied reversal that left something to reverse.
func partial(remaining int64) want {
	return want{outcome: Applied, partial: true, remaining: remaining}
}

// dup: duplicate of an event whose first verdict was w.
func dup(w want) want {
	w.outcome = Duplicate
	return w
}

func rejected(r Reason) want { return want{outcome: Rejected, reason: r} }

func invalid(field string) want {
	return want{outcome: Rejected, reason: ReasonInvalidEvent, field: field}
}

func checkResult(t *testing.T, label string, ev Event, got Result, w want) {
	t.Helper()
	if got.Outcome != w.outcome || got.Reason != w.reason {
		t.Errorf("%s: got outcome=%q reason=%q, want outcome=%q reason=%q",
			label, got.Outcome, got.Reason, w.outcome, w.reason)
		return
	}
	if got.Field != w.field {
		t.Errorf("%s: got Field=%q, want %q", label, got.Field, w.field)
	}
	if got.EventID != ev.EventID {
		t.Errorf("%s: got Result.EventID=%q, want %q", label, got.EventID, ev.EventID)
	}
	if w.outcome == Applied || w.outcome == Duplicate {
		if got.TxID != ev.TxID || got.AccountID != ev.AccountID || got.Type != ev.Type {
			t.Errorf("%s: result does not echo the event: got tx=%q account=%q type=%q, want tx=%q account=%q type=%q",
				label, got.TxID, got.AccountID, got.Type, ev.TxID, ev.AccountID, ev.Type)
		}
		if got.Partial != w.partial {
			t.Errorf("%s: got Partial=%v, want %v", label, got.Partial, w.partial)
		}
		if got.Remaining != w.remaining {
			t.Errorf("%s: got Remaining=%d, want %d", label, got.Remaining, w.remaining)
		}
	}
}

func checkBalances(t *testing.T, label string, got, wantBal map[string]int64) {
	t.Helper()
	if !maps.Equal(got, wantBal) {
		t.Errorf("%s: got balances %v, want %v", label, got, wantBal)
	}
}

func checkTx(t *testing.T, st *State, txID string, wantTx Tx) {
	t.Helper()
	got, ok := st.Tx(txID)
	if !ok {
		t.Errorf("Tx(%q): not found, want %+v", txID, wantTx)
		return
	}
	if got != wantTx {
		t.Errorf("Tx(%q): got %+v, want %+v", txID, got, wantTx)
	}
}

// ---------------------------------------------------------------------------
// ApplyEvents / ApplyEventsDetailed: scenarios (rules table 001 + B1..B25)
// ---------------------------------------------------------------------------

func TestApplyEventsScenarios(t *testing.T) {
	tests := []struct {
		name     string
		initial  map[string]int64
		events   []Event
		wantBal  map[string]int64
		wantRes  []want
		wantTxs  map[string]Tx // optional: final tx states
		wantNoTx []string      // optional: tx ids that must not exist
	}{
		{
			name: "statement example",
			events: []Event{
				auth("e1", "A1", "t1", 100_000),
				auth("e2", "A1", "t2", 50_000),
				rev("e3", "A1", "t2", 50_000),
			},
			wantBal: map[string]int64{"A1": 100_000, "A2": 50_000},
			wantRes: []want{applied(100_000), applied(50_000), applied(0)},
			wantTxs: map[string]Tx{
				"t1": {TxID: "t1", AccountID: "A1", Authorized: 100_000, Reversed: 0, Status: TxAuthorized},
				"t2": {TxID: "t2", AccountID: "A1", Authorized: 50_000, Reversed: 50_000, Status: TxReversed},
			},
		},
		{
			name: "B1 duplicate event is applied once",
			events: []Event{
				auth("e1", "A1", "t1", 100_000),
				auth("e1", "A1", "t1", 100_000),
			},
			wantBal: map[string]int64{"A1": 100_000, "A2": 50_000},
			wantRes: []want{applied(100_000), dup(applied(100_000))},
		},
		{
			name: "duplicate with a different ts is still a duplicate",
			events: []Event{
				auth("e1", "A1", "t1", 100_000),
				at(auth("e1", "A1", "t1", 100_000), t0.Add(time.Hour)),
			},
			wantBal: map[string]int64{"A1": 100_000, "A2": 50_000},
			wantRes: []want{applied(100_000), dup(applied(100_000))},
		},
		{
			name: "duplicate sent many times never moves the balance again",
			events: []Event{
				auth("e1", "A1", "t1", 100_000),
				auth("e1", "A1", "t1", 100_000),
				auth("e1", "A1", "t1", 100_000),
				auth("e1", "A1", "t1", 100_000),
			},
			wantBal: map[string]int64{"A1": 100_000, "A2": 50_000},
			wantRes: []want{applied(100_000), dup(applied(100_000)), dup(applied(100_000)), dup(applied(100_000))},
		},
		{
			name: "duplicate reversal does not refund twice",
			events: []Event{
				auth("e1", "A1", "t1", 50_000),
				rev("e2", "A1", "t1", 50_000),
				rev("e2", "A1", "t1", 50_000),
			},
			wantBal: map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes: []want{applied(50_000), applied(0), dup(applied(0))},
		},
		{
			name: "duplicate partial reversal keeps the first result",
			events: []Event{
				auth("e1", "A1", "t1", 50_000),
				rev("e2", "A1", "t1", 30_000),
				rev("e2", "A1", "t1", 30_000),
			},
			wantBal: map[string]int64{"A1": 180_000, "A2": 50_000},
			wantRes: []want{applied(50_000), partial(20_000), dup(partial(20_000))},
			wantTxs: map[string]Tx{
				"t1": {TxID: "t1", AccountID: "A1", Authorized: 50_000, Reversed: 30_000, Status: TxPartiallyReversed},
			},
		},
		{
			name: "duplicate authorization after its reversal is still a duplicate",
			events: []Event{
				auth("e1", "A1", "t1", 50_000),
				rev("e2", "A1", "t1", 50_000),
				auth("e1", "A1", "t1", 50_000),
			},
			wantBal: map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes: []want{applied(50_000), applied(0), dup(applied(50_000))},
		},
		{
			name: "B2 same event_id with different amount conflicts",
			events: []Event{
				auth("e1", "A1", "t1", 100_000),
				auth("e1", "A1", "t1", 70_000),
			},
			wantBal: map[string]int64{"A1": 100_000, "A2": 50_000},
			wantRes: []want{applied(100_000), rejected(ReasonEventIDConflict)},
		},
		{
			name: "same event_id with different tx_id conflicts",
			events: []Event{
				auth("e1", "A1", "t1", 10_000),
				auth("e1", "A1", "t2", 10_000),
			},
			wantBal:  map[string]int64{"A1": 190_000, "A2": 50_000},
			wantRes:  []want{applied(10_000), rejected(ReasonEventIDConflict)},
			wantNoTx: []string{"t2"},
		},
		{
			name: "same event_id with different account conflicts",
			events: []Event{
				auth("e1", "A1", "t1", 10_000),
				auth("e1", "A2", "t1", 10_000),
			},
			wantBal: map[string]int64{"A1": 190_000, "A2": 50_000},
			wantRes: []want{applied(10_000), rejected(ReasonEventIDConflict)},
		},
		{
			name: "same event_id with different type conflicts",
			events: []Event{
				auth("e1", "A1", "t1", 10_000),
				rev("e1", "A1", "t1", 10_000),
			},
			wantBal: map[string]int64{"A1": 190_000, "A2": 50_000},
			wantRes: []want{applied(10_000), rejected(ReasonEventIDConflict)},
			wantTxs: map[string]Tx{
				"t1": {TxID: "t1", AccountID: "A1", Authorized: 10_000, Reversed: 0, Status: TxAuthorized},
			},
		},
		{
			name: "full reversal restores the balance",
			events: []Event{
				auth("e1", "A1", "t1", 50_000),
				rev("e2", "A1", "t1", 50_000),
			},
			wantBal: map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes: []want{applied(50_000), applied(0)},
			wantTxs: map[string]Tx{
				"t1": {TxID: "t1", AccountID: "A1", Authorized: 50_000, Reversed: 50_000, Status: TxReversed},
			},
		},
		{
			name: "B3 second reversal after full reversal is rejected",
			events: []Event{
				auth("e1", "A1", "t1", 50_000),
				rev("e2", "A1", "t1", 50_000),
				rev("e3", "A1", "t1", 50_000),
			},
			wantBal: map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes: []want{applied(50_000), applied(0), rejected(ReasonTxAlreadyReversed)},
		},
		{
			name: "small reversal after full reversal is rejected as already reversed",
			events: []Event{
				auth("e1", "A1", "t1", 50_000),
				rev("e2", "A1", "t1", 50_000),
				rev("e3", "A1", "t1", 1),
			},
			wantBal: map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes: []want{applied(50_000), applied(0), rejected(ReasonTxAlreadyReversed)},
		},
		{
			name: "B4 reversal without authorization",
			events: []Event{
				rev("e1", "A1", "t404", 50_000),
			},
			wantBal:  map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes:  []want{rejected(ReasonAuthorizationNotFound)},
			wantNoTx: []string{"t404"},
		},
		{
			name: "B5 reversal before its authorization leaves the purchase discounted",
			events: []Event{
				rev("e2", "A1", "t1", 50_000),
				auth("e1", "A1", "t1", 50_000),
			},
			wantBal: map[string]int64{"A1": 150_000, "A2": 50_000},
			wantRes: []want{rejected(ReasonAuthorizationNotFound), applied(50_000)},
			wantTxs: map[string]Tx{
				"t1": {TxID: "t1", AccountID: "A1", Authorized: 50_000, Reversed: 0, Status: TxAuthorized},
			},
		},
		{
			name: "B6 resending a rejected reversal after the authorization applies it",
			events: []Event{
				rev("e2", "A1", "t1", 50_000),
				auth("e1", "A1", "t1", 50_000),
				rev("e2", "A1", "t1", 50_000),
			},
			wantBal: map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes: []want{rejected(ReasonAuthorizationNotFound), applied(50_000), applied(0)},
			wantTxs: map[string]Tx{
				"t1": {TxID: "t1", AccountID: "A1", Authorized: 50_000, Reversed: 50_000, Status: TxReversed},
			},
		},
		{
			name: "rejected event_id is not remembered even with different content",
			events: []Event{
				auth("e1", "A2", "t1", 60_000), // insufficient funds
				auth("e1", "A2", "t1", 40_000), // same id, now valid
			},
			wantBal: map[string]int64{"A1": 200_000, "A2": 10_000},
			wantRes: []want{rejected(ReasonInsufficientFunds), applied(40_000)},
		},
		{
			name: "B7 partial reversal",
			events: []Event{
				auth("e1", "A1", "t1", 50_000),
				rev("e2", "A1", "t1", 30_000),
			},
			wantBal: map[string]int64{"A1": 180_000, "A2": 50_000},
			wantRes: []want{applied(50_000), partial(20_000)},
			wantTxs: map[string]Tx{
				"t1": {TxID: "t1", AccountID: "A1", Authorized: 50_000, Reversed: 30_000, Status: TxPartiallyReversed},
			},
		},
		{
			name: "B7 partial reversal completed by a second reversal",
			events: []Event{
				auth("e1", "A1", "t1", 50_000),
				rev("e2", "A1", "t1", 30_000),
				rev("e3", "A1", "t1", 20_000),
			},
			wantBal: map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes: []want{applied(50_000), partial(20_000), applied(0)},
			wantTxs: map[string]Tx{
				"t1": {TxID: "t1", AccountID: "A1", Authorized: 50_000, Reversed: 50_000, Status: TxReversed},
			},
		},
		{
			name: "B7 reversal greater than what is left is rejected, not trimmed",
			events: []Event{
				auth("e1", "A1", "t1", 50_000),
				rev("e2", "A1", "t1", 30_000),
				rev("e3", "A1", "t1", 30_000),
			},
			wantBal: map[string]int64{"A1": 180_000, "A2": 50_000},
			wantRes: []want{applied(50_000), partial(20_000), rejected(ReasonExceedsReversible)},
			wantTxs: map[string]Tx{
				"t1": {TxID: "t1", AccountID: "A1", Authorized: 50_000, Reversed: 30_000, Status: TxPartiallyReversed},
			},
		},
		{
			name: "reversal greater than the authorization is rejected",
			events: []Event{
				auth("e1", "A1", "t1", 50_000),
				rev("e2", "A1", "t1", 50_001),
			},
			wantBal: map[string]int64{"A1": 150_000, "A2": 50_000},
			wantRes: []want{applied(50_000), rejected(ReasonExceedsReversible)},
		},
		{
			name: "several partial reversals until exhausted then already reversed",
			events: []Event{
				auth("e1", "A1", "t1", 50_000),
				rev("e2", "A1", "t1", 10_000),
				rev("e3", "A1", "t1", 10_000),
				rev("e4", "A1", "t1", 29_999),
				rev("e5", "A1", "t1", 2),
				rev("e6", "A1", "t1", 1),
				rev("e7", "A1", "t1", 1),
			},
			wantBal: map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes: []want{
				applied(50_000), partial(40_000), partial(30_000), partial(1),
				rejected(ReasonExceedsReversible), applied(0), rejected(ReasonTxAlreadyReversed),
			},
			wantTxs: map[string]Tx{
				"t1": {TxID: "t1", AccountID: "A1", Authorized: 50_000, Reversed: 50_000, Status: TxReversed},
			},
		},
		{
			name: "B8 reversal on another account moves neither balance",
			events: []Event{
				auth("e1", "A1", "t1", 50_000),
				rev("e2", "A2", "t1", 50_000),
			},
			wantBal: map[string]int64{"A1": 150_000, "A2": 50_000},
			wantRes: []want{applied(50_000), rejected(ReasonAccountMismatch)},
			wantTxs: map[string]Tx{
				"t1": {TxID: "t1", AccountID: "A1", Authorized: 50_000, Reversed: 0, Status: TxAuthorized},
			},
		},
		{
			name: "B9 authorization greater than balance",
			events: []Event{
				auth("e1", "A2", "t1", 60_000),
			},
			wantBal:  map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes:  []want{rejected(ReasonInsufficientFunds)},
			wantNoTx: []string{"t1"},
		},
		{
			name: "authorization one peso above balance",
			events: []Event{
				auth("e1", "A2", "t1", 50_001),
			},
			wantBal: map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes: []want{rejected(ReasonInsufficientFunds)},
		},
		{
			name: "B10 authorization exactly equal to balance leaves zero",
			events: []Event{
				auth("e1", "A2", "t1", 50_000),
			},
			wantBal: map[string]int64{"A1": 200_000, "A2": 0},
			wantRes: []want{applied(50_000)},
		},
		{
			name: "authorization on a zero balance is insufficient funds",
			events: []Event{
				auth("e1", "A2", "t1", 50_000),
				auth("e2", "A2", "t2", 1),
			},
			wantBal: map[string]int64{"A1": 200_000, "A2": 0},
			wantRes: []want{applied(50_000), rejected(ReasonInsufficientFunds)},
		},
		{
			name: "insufficient funds does not burn the tx_id",
			events: []Event{
				auth("e1", "A2", "t1", 60_000),
				auth("e2", "A2", "t1", 20_000),
			},
			wantBal: map[string]int64{"A1": 200_000, "A2": 30_000},
			wantRes: []want{rejected(ReasonInsufficientFunds), applied(20_000)},
		},
		{
			name: "funds released by a reversal can be spent again",
			events: []Event{
				auth("e1", "A2", "t1", 50_000),
				auth("e2", "A2", "t2", 10_000),
				rev("e3", "A2", "t1", 50_000),
				auth("e4", "A2", "t2", 10_000),
			},
			wantBal: map[string]int64{"A1": 200_000, "A2": 40_000},
			wantRes: []want{applied(50_000), rejected(ReasonInsufficientFunds), applied(0), applied(10_000)},
		},
		{
			name:    "B11 amount zero authorization",
			events:  []Event{auth("e1", "A1", "t1", 0)},
			wantBal: map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes: []want{rejected(ReasonInvalidAmount)},
		},
		{
			name: "amount zero reversal",
			events: []Event{
				auth("e1", "A1", "t1", 50_000),
				rev("e2", "A1", "t1", 0),
			},
			wantBal: map[string]int64{"A1": 150_000, "A2": 50_000},
			wantRes: []want{applied(50_000), rejected(ReasonInvalidAmount)},
		},
		{
			name:     "B12 negative amount authorization",
			events:   []Event{auth("e1", "A1", "t1", -5_000)},
			wantBal:  map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes:  []want{rejected(ReasonInvalidAmount)},
			wantNoTx: []string{"t1"},
		},
		{
			name: "negative amount reversal does not discount",
			events: []Event{
				auth("e1", "A1", "t1", 50_000),
				rev("e2", "A1", "t1", -5_000),
			},
			wantBal: map[string]int64{"A1": 150_000, "A2": 50_000},
			wantRes: []want{applied(50_000), rejected(ReasonInvalidAmount)},
		},
		{
			name:    "math.MinInt64 amount",
			events:  []Event{auth("e1", "A1", "t1", math.MinInt64)},
			wantBal: map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes: []want{rejected(ReasonInvalidAmount)},
		},
		{
			name:    "amount above DefaultMaxAmount",
			events:  []Event{auth("e1", "A1", "t1", DefaultMaxAmount+1)},
			wantBal: map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes: []want{rejected(ReasonAmountOutOfRange)},
		},
		{
			name:    "amount above DefaultMaxAmount on a rich account is still out of range",
			initial: map[string]int64{"A1": 5 * DefaultMaxAmount},
			events:  []Event{auth("e1", "A1", "t1", DefaultMaxAmount+1)},
			wantBal: map[string]int64{"A1": 5 * DefaultMaxAmount},
			wantRes: []want{rejected(ReasonAmountOutOfRange)},
		},
		{
			name:    "amount exactly DefaultMaxAmount is accepted",
			initial: map[string]int64{"A1": 2 * DefaultMaxAmount},
			events: []Event{
				auth("e1", "A1", "t1", DefaultMaxAmount),
				rev("e2", "A1", "t1", DefaultMaxAmount),
			},
			wantBal: map[string]int64{"A1": 2 * DefaultMaxAmount},
			wantRes: []want{applied(DefaultMaxAmount), applied(0)},
		},
		{
			name:    "amount exactly DefaultMaxAmount without funds is insufficient funds, not out of range",
			events:  []Event{auth("e1", "A1", "t1", DefaultMaxAmount)},
			wantBal: map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes: []want{rejected(ReasonInsufficientFunds)},
		},
		{
			name:    "B15 math.MaxInt64 amount authorization",
			events:  []Event{auth("e1", "A1", "t1", math.MaxInt64)},
			wantBal: map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes: []want{rejected(ReasonAmountOutOfRange)},
		},
		{
			name: "B15 math.MaxInt64 amount reversal",
			events: []Event{
				auth("e1", "A1", "t1", 50_000),
				rev("e2", "A1", "t1", math.MaxInt64),
			},
			wantBal: map[string]int64{"A1": 150_000, "A2": 50_000},
			wantRes: []want{applied(50_000), rejected(ReasonAmountOutOfRange)},
		},
		{
			name:     "B16 unknown account authorization does not create the account",
			events:   []Event{auth("e1", "A9", "t1", 1_000)},
			wantBal:  map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes:  []want{rejected(ReasonUnknownAccount)},
			wantNoTx: []string{"t1"},
		},
		{
			name:    "B16 unknown account reversal does not create the account",
			events:  []Event{rev("e1", "A9", "t1", 1_000)},
			wantBal: map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes: []want{rejected(ReasonUnknownAccount)},
		},
		{
			name: "reversal from an unknown account for an existing tx",
			events: []Event{
				auth("e1", "A1", "t1", 50_000),
				rev("e2", "A9", "t1", 50_000),
			},
			wantBal: map[string]int64{"A1": 150_000, "A2": 50_000},
			wantRes: []want{applied(50_000), rejected(ReasonUnknownAccount)},
		},
		{
			name:    "account ids are case sensitive",
			events:  []Event{auth("e1", "a1", "t1", 1_000)},
			wantBal: map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes: []want{rejected(ReasonUnknownAccount)},
		},
		{
			name: "B17 unknown type",
			events: []Event{
				{EventID: "e1", Type: "REFUND", AccountID: "A1", TxID: "t1", Amount: 1_000, TS: t0},
			},
			wantBal:  map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes:  []want{rejected(ReasonUnknownType)},
			wantNoTx: []string{"t1"},
		},
		{
			name: "B17 lowercase type is unknown",
			events: []Event{
				{EventID: "e1", Type: "authorization", AccountID: "A1", TxID: "t1", Amount: 1_000, TS: t0},
				auth("e2", "A1", "t2", 1_000),
				{EventID: "e3", Type: "reversal", AccountID: "A1", TxID: "t2", Amount: 1_000, TS: t0},
			},
			wantBal: map[string]int64{"A1": 199_000, "A2": 50_000},
			wantRes: []want{rejected(ReasonUnknownType), applied(1_000), rejected(ReasonUnknownType)},
		},
		{
			name: "B18 missing event_id",
			events: []Event{
				{Type: Authorization, AccountID: "A1", TxID: "t1", Amount: 1_000, TS: t0},
			},
			wantBal:  map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes:  []want{invalid("event_id")},
			wantNoTx: []string{"t1"},
		},
		{
			name: "B18 missing type",
			events: []Event{
				{EventID: "e1", AccountID: "A1", TxID: "t1", Amount: 1_000, TS: t0},
			},
			wantBal: map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes: []want{invalid("type")},
		},
		{
			name: "B18 missing account_id",
			events: []Event{
				{EventID: "e1", Type: Authorization, TxID: "t1", Amount: 1_000, TS: t0},
			},
			wantBal: map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes: []want{invalid("account_id")},
		},
		{
			name: "B18 missing tx_id",
			events: []Event{
				{EventID: "e1", Type: Authorization, AccountID: "A1", Amount: 1_000, TS: t0},
			},
			wantBal: map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes: []want{invalid("tx_id")},
		},
		{
			name: "B18 missing tx_id on a reversal",
			events: []Event{
				auth("e1", "A1", "t1", 1_000),
				{EventID: "e2", Type: Reversal, AccountID: "A1", Amount: 1_000, TS: t0},
			},
			wantBal: map[string]int64{"A1": 199_000, "A2": 50_000},
			wantRes: []want{applied(1_000), invalid("tx_id")},
		},
		{
			name: "B19 zero ts",
			events: []Event{
				{EventID: "e1", Type: Authorization, AccountID: "A1", TxID: "t1", Amount: 1_000},
			},
			wantBal:  map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes:  []want{invalid("ts")},
			wantNoTx: []string{"t1"},
		},
		{
			name: "missing amount (zero value) is an invalid amount",
			events: []Event{
				{EventID: "e1", Type: Authorization, AccountID: "A1", TxID: "t1", TS: t0},
			},
			wantBal: map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes: []want{rejected(ReasonInvalidAmount)},
		},
		{
			name:    "zero value event is invalid",
			events:  []Event{{}},
			wantBal: map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes: []want{{outcome: Rejected, reason: ReasonInvalidEvent, field: "event_id"}},
		},
		{
			name: "B20 statement events out of order by ts",
			events: []Event{
				at(rev("e3", "A1", "t2", 50_000), t0.Add(2*time.Minute)),
				at(auth("e2", "A1", "t2", 50_000), t0.Add(time.Minute)),
				at(auth("e1", "A1", "t1", 100_000), t0),
			},
			wantBal: map[string]int64{"A1": 50_000, "A2": 50_000},
			wantRes: []want{rejected(ReasonAuthorizationNotFound), applied(50_000), applied(100_000)},
		},
		{
			name: "ts is informative: older ts arriving later is processed in arrival order",
			events: []Event{
				at(auth("e1", "A1", "t1", 50_000), t0.Add(time.Hour)),
				at(rev("e2", "A1", "t1", 50_000), t0.Add(-time.Hour)),
			},
			wantBal: map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes: []want{applied(50_000), applied(0)},
		},
		{
			name: "B21 reused tx_id while authorized",
			events: []Event{
				auth("e1", "A1", "t1", 50_000),
				auth("e2", "A1", "t1", 50_000),
			},
			wantBal: map[string]int64{"A1": 150_000, "A2": 50_000},
			wantRes: []want{applied(50_000), rejected(ReasonTxAlreadyExists)},
			wantTxs: map[string]Tx{
				"t1": {TxID: "t1", AccountID: "A1", Authorized: 50_000, Reversed: 0, Status: TxAuthorized},
			},
		},
		{
			name: "B21 reused tx_id while partially reversed",
			events: []Event{
				auth("e1", "A1", "t1", 50_000),
				rev("e2", "A1", "t1", 30_000),
				auth("e3", "A1", "t1", 10_000),
			},
			wantBal: map[string]int64{"A1": 180_000, "A2": 50_000},
			wantRes: []want{applied(50_000), partial(20_000), rejected(ReasonTxAlreadyExists)},
		},
		{
			name: "B21 reused tx_id after full reversal",
			events: []Event{
				auth("e1", "A1", "t1", 50_000),
				rev("e2", "A1", "t1", 50_000),
				auth("e3", "A1", "t1", 50_000),
			},
			wantBal: map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes: []want{applied(50_000), applied(0), rejected(ReasonTxAlreadyExists)},
			wantTxs: map[string]Tx{
				"t1": {TxID: "t1", AccountID: "A1", Authorized: 50_000, Reversed: 50_000, Status: TxReversed},
			},
		},
		{
			name: "tx_id is global: reuse from another account is rejected",
			events: []Event{
				auth("e1", "A1", "t1", 50_000),
				auth("e2", "A2", "t1", 10_000),
			},
			wantBal: map[string]int64{"A1": 150_000, "A2": 50_000},
			wantRes: []want{applied(50_000), rejected(ReasonTxAlreadyExists)},
		},
		{
			name: "reused tx_id wins over insufficient funds",
			events: []Event{
				auth("e1", "A2", "t1", 50_000),
				auth("e2", "A2", "t1", 50_000),
			},
			wantBal: map[string]int64{"A1": 200_000, "A2": 0},
			wantRes: []want{applied(50_000), rejected(ReasonTxAlreadyExists)},
		},
		{
			name:    "B22 empty events",
			events:  []Event{},
			wantBal: map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes: []want{},
		},
		{
			name:    "B22 nil events",
			events:  nil,
			wantBal: map[string]int64{"A1": 200_000, "A2": 50_000},
			wantRes: []want{},
		},
		{
			name: "B25 invalid event in the middle does not stop the batch",
			events: []Event{
				auth("e1", "A1", "t1", 10_000),
				auth("e2", "A1", "t2", -1),
				auth("e3", "A2", "t3", 5_000),
			},
			wantBal:  map[string]int64{"A1": 190_000, "A2": 45_000},
			wantRes:  []want{applied(10_000), rejected(ReasonInvalidAmount), applied(5_000)},
			wantNoTx: []string{"t2"},
		},
		{
			name: "every kind of rejection in one batch leaves valid events applied",
			events: []Event{
				auth("e1", "A1", "t1", 100_000),
				{EventID: "", Type: Authorization, AccountID: "A1", TxID: "tx", Amount: 1, TS: t0},
				{EventID: "e2", Type: "CAPTURE", AccountID: "A1", TxID: "tx", Amount: 1, TS: t0},
				auth("e3", "A1", "tx", 0),
				auth("e4", "A1", "tx", DefaultMaxAmount+1),
				auth("e1", "A1", "t1", 1),
				auth("e5", "A9", "tx", 1),
				auth("e6", "A1", "tx", 100_001),
				auth("e7", "A1", "t1", 1),
				rev("e8", "A1", "tx", 1),
				rev("e9", "A2", "t1", 1),
				rev("e10", "A1", "t1", 100_001),
				rev("e11", "A1", "t1", 100_000),
				rev("e12", "A1", "t1", 1),
				auth("e13", "A2", "t2", 50_000),
			},
			wantBal: map[string]int64{"A1": 200_000, "A2": 0},
			wantRes: []want{
				applied(100_000),
				invalid("event_id"),
				rejected(ReasonUnknownType),
				rejected(ReasonInvalidAmount),
				rejected(ReasonAmountOutOfRange),
				rejected(ReasonEventIDConflict),
				rejected(ReasonUnknownAccount),
				rejected(ReasonInsufficientFunds),
				rejected(ReasonTxAlreadyExists),
				rejected(ReasonAuthorizationNotFound),
				rejected(ReasonAccountMismatch),
				rejected(ReasonExceedsReversible),
				applied(0),
				rejected(ReasonTxAlreadyReversed),
				applied(50_000),
			},
			wantNoTx: []string{"tx"},
		},
		{
			name: "accounts are independent",
			events: []Event{
				auth("e1", "A1", "t1", 200_000),
				auth("e2", "A2", "t2", 50_000),
				rev("e3", "A2", "t2", 20_000),
			},
			wantBal: map[string]int64{"A1": 0, "A2": 20_000},
			wantRes: []want{applied(200_000), applied(50_000), partial(30_000)},
		},
		{
			name:    "nil initial balances with events rejects everything as unknown account",
			initial: map[string]int64{},
			events: []Event{
				auth("e1", "A1", "t1", 1_000),
				rev("e2", "A1", "t1", 1_000),
			},
			wantBal: map[string]int64{},
			wantRes: []want{rejected(ReasonUnknownAccount), rejected(ReasonUnknownAccount)},
		},
		{
			name:    "account with zero initial balance exists but has no funds",
			initial: map[string]int64{"A1": 0},
			events:  []Event{auth("e1", "A1", "t1", 1)},
			wantBal: map[string]int64{"A1": 0},
			wantRes: []want{rejected(ReasonInsufficientFunds)},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			initial := tc.initial
			if initial == nil {
				initial = base()
			}
			snapshot := maps.Clone(initial)

			gotBal, gotRes := ApplyEventsDetailed(initial, tc.events)

			checkBalances(t, "ApplyEventsDetailed", gotBal, tc.wantBal)
			if len(gotRes) != len(tc.wantRes) {
				t.Fatalf("got %d results, want %d (one per event): %+v", len(gotRes), len(tc.wantRes), gotRes)
			}
			for i, w := range tc.wantRes {
				checkResult(t, fmt.Sprintf("event #%d (%s)", i, tc.events[i].EventID), tc.events[i], gotRes[i], w)
			}

			// ApplyEvents must agree with the detailed variant.
			checkBalances(t, "ApplyEvents", ApplyEvents(initial, tc.events), tc.wantBal)

			// B24: the input map is never mutated.
			if !maps.Equal(initial, snapshot) {
				t.Errorf("initial balances were mutated: got %v, want %v", initial, snapshot)
			}

			// The same scenario event by event through State.
			st := NewState(initial)
			for i, ev := range tc.events {
				checkResult(t, fmt.Sprintf("State.Apply #%d (%s)", i, ev.EventID), ev, st.Apply(ev), tc.wantRes[i])
			}
			checkBalances(t, "State.Balances", st.Balances(), tc.wantBal)
			for id, wantTx := range tc.wantTxs {
				checkTx(t, st, id, wantTx)
			}
			for _, id := range tc.wantNoTx {
				if got, ok := st.Tx(id); ok {
					t.Errorf("Tx(%q): got %+v, want no transaction (rejected events create none)", id, got)
				}
			}
		})
	}
}

// ---------------------------------------------------------------------------
// ApplyEvents: inputs, copies and purity
// ---------------------------------------------------------------------------

func TestApplyEventsNilAndEmptyInputs(t *testing.T) {
	tests := []struct {
		name    string
		initial map[string]int64
		events  []Event
		wantBal map[string]int64
		wantRes int
	}{
		{"nil initial and nil events", nil, nil, map[string]int64{}, 0},
		{"nil initial and empty events", nil, []Event{}, map[string]int64{}, 0},
		{"empty initial and nil events", map[string]int64{}, nil, map[string]int64{}, 0},
		{"nil initial with events", nil, []Event{auth("e1", "A1", "t1", 1_000)}, map[string]int64{}, 1},
		{"base initial and nil events", base(), nil, base(), 0},
		{"base initial and empty events", base(), []Event{}, base(), 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			checkBalances(t, "ApplyEvents", ApplyEvents(tc.initial, tc.events), tc.wantBal)

			gotBal, gotRes := ApplyEventsDetailed(tc.initial, tc.events)
			checkBalances(t, "ApplyEventsDetailed", gotBal, tc.wantBal)
			if len(gotRes) != tc.wantRes {
				t.Fatalf("got %d results, want %d: %+v", len(gotRes), tc.wantRes, gotRes)
			}
			for i, r := range gotRes {
				checkResult(t, fmt.Sprintf("event #%d", i), tc.events[i], r, rejected(ReasonUnknownAccount))
			}
		})
	}
}

func TestApplyEventsDoesNotMutateInitialBalances(t *testing.T) {
	events := []Event{
		auth("e1", "A1", "t1", 100_000),
		auth("e2", "A2", "t2", 50_000),
		rev("e3", "A1", "t1", 40_000),
		auth("e4", "A9", "t3", 1_000),
	}
	tests := []struct {
		name string
		call func(map[string]int64) map[string]int64
	}{
		{"ApplyEvents", func(m map[string]int64) map[string]int64 { return ApplyEvents(m, events) }},
		{"ApplyEventsDetailed", func(m map[string]int64) map[string]int64 {
			got, _ := ApplyEventsDetailed(m, events)
			return got
		}},
		{"ApplyEvents with no events", func(m map[string]int64) map[string]int64 { return ApplyEvents(m, nil) }},
		{"ApplyEventsDetailed with no events", func(m map[string]int64) map[string]int64 {
			got, _ := ApplyEventsDetailed(m, nil)
			return got
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			initial := base()
			got := tc.call(initial)

			if !maps.Equal(initial, base()) {
				t.Fatalf("initial balances were mutated: got %v, want %v", initial, base())
			}
			if got == nil {
				t.Fatalf("returned map is nil, want a copy")
			}
			// The returned map must be a different map: writing to it must not
			// leak into the caller's input.
			got["A1"] = -1
			got["ZZ"] = 7
			if !maps.Equal(initial, base()) {
				t.Errorf("returned map aliases the initial map: after writing to the result, initial = %v", initial)
			}
		})
	}
}

func TestApplyEventsDoesNotMutateEventsSlice(t *testing.T) {
	events := []Event{
		auth("e1", "A1", "t1", 100_000),
		auth("e2", "A1", "t2", 50_000),
		rev("e3", "A1", "t2", 50_000),
		auth("e4", "A9", "t3", -1),
	}
	before := append([]Event(nil), events...)
	ApplyEventsDetailed(base(), events)
	if !reflect.DeepEqual(events, before) {
		t.Errorf("events slice was mutated: got %+v, want %+v", events, before)
	}
}

func TestApplyEventsDetailedReturnsOneResultPerEventInOrder(t *testing.T) {
	events := []Event{
		auth("e1", "A1", "t1", 10_000),
		auth("e2", "A1", "t2", 0),
		rev("e3", "A1", "t9", 10_000),
		auth("e4", "A9", "t3", 10_000),
		{EventID: "e5", Type: "REFUND", AccountID: "A1", TxID: "t1", Amount: 1, TS: t0},
		rev("e6", "A1", "t1", 4_000),
		auth("e1", "A1", "t1", 10_000),
		rev("e7", "A1", "t1", 6_000),
	}
	wants := []want{
		applied(10_000),
		rejected(ReasonInvalidAmount),
		rejected(ReasonAuthorizationNotFound),
		rejected(ReasonUnknownAccount),
		rejected(ReasonUnknownType),
		partial(6_000),
		dup(applied(10_000)),
		applied(0),
	}

	gotBal, gotRes := ApplyEventsDetailed(base(), events)

	checkBalances(t, "balances", gotBal, base())
	if len(gotRes) != len(events) {
		t.Fatalf("got %d results, want %d (one per event)", len(gotRes), len(events))
	}
	for i, ev := range events {
		t.Run(fmt.Sprintf("%d_%s", i, ev.EventID), func(t *testing.T) {
			checkResult(t, "result", ev, gotRes[i], wants[i])
		})
	}
}

func TestDuplicateReturnsCopyOfFirstResult(t *testing.T) {
	tests := []struct {
		name   string
		setup  []Event
		ev     Event
		resend Event
	}{
		{
			name:   "authorization",
			ev:     auth("e1", "A1", "t1", 100_000),
			resend: auth("e1", "A1", "t1", 100_000),
		},
		{
			name:   "full reversal",
			setup:  []Event{auth("e1", "A1", "t1", 50_000)},
			ev:     rev("e2", "A1", "t1", 50_000),
			resend: rev("e2", "A1", "t1", 50_000),
		},
		{
			name:   "partial reversal resent after the tx was fully reversed",
			setup:  []Event{auth("e1", "A1", "t1", 50_000)},
			ev:     rev("e2", "A1", "t1", 30_000),
			resend: at(rev("e2", "A1", "t1", 30_000), t0.Add(24*time.Hour)),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st := NewState(base())
			for _, ev := range tc.setup {
				if r := st.Apply(ev); r.Outcome != Applied {
					t.Fatalf("setup %s: got %+v, want Applied", ev.EventID, r)
				}
			}
			first := st.Apply(tc.ev)
			if first.Outcome != Applied {
				t.Fatalf("first send: got %+v, want Applied", first)
			}
			if tc.name == "partial reversal resent after the tx was fully reversed" {
				if r := st.Apply(rev("e3", "A1", "t1", 20_000)); r.Outcome != Applied {
					t.Fatalf("completing reversal: got %+v, want Applied", r)
				}
			}
			before := st.Balances()

			second := st.Apply(tc.resend)

			wantSecond := first
			wantSecond.Outcome = Duplicate
			if second != wantSecond {
				t.Errorf("duplicate result: got %+v, want the first result with Outcome=DUPLICATE: %+v", second, wantSecond)
			}
			checkBalances(t, "balances after duplicate", st.Balances(), before)
		})
	}
}

func TestApplyEventsIsDeterministic(t *testing.T) {
	for _, seed := range []int64{1, 7, 2026} {
		t.Run(fmt.Sprintf("seed_%d", seed), func(t *testing.T) {
			events := randomEvents(rand.New(rand.NewSource(seed)), 800)

			bal1, res1 := ApplyEventsDetailed(base(), events)
			bal2, res2 := ApplyEventsDetailed(base(), events)
			bal3 := ApplyEvents(base(), events)

			if !maps.Equal(bal1, bal2) {
				t.Errorf("balances differ between two identical runs: %v vs %v", bal1, bal2)
			}
			if !reflect.DeepEqual(res1, res2) {
				t.Errorf("results differ between two identical runs")
			}
			if !maps.Equal(bal1, bal3) {
				t.Errorf("ApplyEvents and ApplyEventsDetailed disagree: %v vs %v", bal3, bal1)
			}

			// Batch and event-by-event processing must agree.
			st := NewState(base())
			for i, ev := range events {
				if r := st.Apply(ev); r != res1[i] {
					t.Fatalf("event #%d: State.Apply = %+v, ApplyEventsDetailed = %+v", i, r, res1[i])
				}
			}
			if !maps.Equal(st.Balances(), bal1) {
				t.Errorf("State balances %v differ from batch balances %v", st.Balances(), bal1)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Decide: pure rules
// ---------------------------------------------------------------------------

func TestDecide(t *testing.T) {
	authorized := func(amt int64) *Tx {
		return &Tx{TxID: "t1", AccountID: "A1", Authorized: amt, Status: TxAuthorized}
	}
	partially := func(amt, reversed int64) *Tx {
		return &Tx{TxID: "t1", AccountID: "A1", Authorized: amt, Reversed: reversed, Status: TxPartiallyReversed}
	}
	reversed := func(amt int64) *Tx {
		return &Tx{TxID: "t1", AccountID: "A1", Authorized: amt, Reversed: amt, Status: TxReversed}
	}
	priorAuth := func() *AppliedEvent {
		return &AppliedEvent{
			Event: auth("e1", "A1", "t1", 100),
			Result: Result{
				EventID: "e1", TxID: "t1", AccountID: "A1", Type: Authorization,
				Outcome: Applied, Remaining: 100,
			},
		}
	}

	tests := []struct {
		name      string
		ev        Event
		snap      Snapshot
		want      want
		wantDelta int64
		wantTx    *Tx
	}{
		// --- authorization
		{
			name:      "authorization applied",
			ev:        auth("e1", "A1", "t1", 100_000),
			snap:      Snapshot{AccountExists: true, Balance: 200_000},
			want:      applied(100_000),
			wantDelta: -100_000,
			wantTx:    &Tx{TxID: "t1", AccountID: "A1", Authorized: 100_000, Reversed: 0, Status: TxAuthorized},
		},
		{
			name:      "authorization equal to balance",
			ev:        auth("e1", "A1", "t1", 50_000),
			snap:      Snapshot{AccountExists: true, Balance: 50_000},
			want:      applied(50_000),
			wantDelta: -50_000,
			wantTx:    &Tx{TxID: "t1", AccountID: "A1", Authorized: 50_000, Status: TxAuthorized},
		},
		{
			name:      "authorization of one peso",
			ev:        auth("e1", "A1", "t1", 1),
			snap:      Snapshot{AccountExists: true, Balance: 1},
			want:      applied(1),
			wantDelta: -1,
			wantTx:    &Tx{TxID: "t1", AccountID: "A1", Authorized: 1, Status: TxAuthorized},
		},
		{
			name: "authorization greater than balance",
			ev:   auth("e1", "A1", "t1", 50_001),
			snap: Snapshot{AccountExists: true, Balance: 50_000},
			want: rejected(ReasonInsufficientFunds),
		},
		{
			name: "authorization on zero balance",
			ev:   auth("e1", "A1", "t1", 1),
			snap: Snapshot{AccountExists: true, Balance: 0},
			want: rejected(ReasonInsufficientFunds),
		},
		{
			name: "authorization for an existing authorized tx",
			ev:   auth("e2", "A1", "t1", 10),
			snap: Snapshot{AccountExists: true, Balance: 1_000, Tx: authorized(100)},
			want: rejected(ReasonTxAlreadyExists),
		},
		{
			name: "authorization for an existing partially reversed tx",
			ev:   auth("e2", "A1", "t1", 10),
			snap: Snapshot{AccountExists: true, Balance: 1_000, Tx: partially(100, 40)},
			want: rejected(ReasonTxAlreadyExists),
		},
		{
			name: "authorization for an existing reversed tx",
			ev:   auth("e2", "A1", "t1", 10),
			snap: Snapshot{AccountExists: true, Balance: 1_000, Tx: reversed(100)},
			want: rejected(ReasonTxAlreadyExists),
		},
		{
			name: "authorization for a tx that belongs to another account",
			ev:   auth("e2", "A2", "t1", 10),
			snap: Snapshot{AccountExists: true, Balance: 1_000, Tx: authorized(100)},
			want: rejected(ReasonTxAlreadyExists),
		},
		{
			name: "existing tx wins over insufficient funds",
			ev:   auth("e2", "A1", "t1", 5_000),
			snap: Snapshot{AccountExists: true, Balance: 1_000, Tx: authorized(100)},
			want: rejected(ReasonTxAlreadyExists),
		},

		// --- reversal
		{
			name:      "full reversal",
			ev:        rev("e2", "A1", "t1", 50_000),
			snap:      Snapshot{AccountExists: true, Balance: 150_000, Tx: authorized(50_000)},
			want:      applied(0),
			wantDelta: 50_000,
			wantTx:    &Tx{TxID: "t1", AccountID: "A1", Authorized: 50_000, Reversed: 50_000, Status: TxReversed},
		},
		{
			name:      "partial reversal",
			ev:        rev("e2", "A1", "t1", 30_000),
			snap:      Snapshot{AccountExists: true, Balance: 150_000, Tx: authorized(50_000)},
			want:      partial(20_000),
			wantDelta: 30_000,
			wantTx:    &Tx{TxID: "t1", AccountID: "A1", Authorized: 50_000, Reversed: 30_000, Status: TxPartiallyReversed},
		},
		{
			name:      "second partial reversal still partial",
			ev:        rev("e3", "A1", "t1", 10_000),
			snap:      Snapshot{AccountExists: true, Balance: 180_000, Tx: partially(50_000, 30_000)},
			want:      partial(10_000),
			wantDelta: 10_000,
			wantTx:    &Tx{TxID: "t1", AccountID: "A1", Authorized: 50_000, Reversed: 40_000, Status: TxPartiallyReversed},
		},
		{
			name:      "reversal that completes a partially reversed tx",
			ev:        rev("e3", "A1", "t1", 20_000),
			snap:      Snapshot{AccountExists: true, Balance: 180_000, Tx: partially(50_000, 30_000)},
			want:      applied(0),
			wantDelta: 20_000,
			wantTx:    &Tx{TxID: "t1", AccountID: "A1", Authorized: 50_000, Reversed: 50_000, Status: TxReversed},
		},
		{
			name:      "reversal on a zero balance account",
			ev:        rev("e2", "A1", "t1", 50_000),
			snap:      Snapshot{AccountExists: true, Balance: 0, Tx: authorized(50_000)},
			want:      applied(0),
			wantDelta: 50_000,
			wantTx:    &Tx{TxID: "t1", AccountID: "A1", Authorized: 50_000, Reversed: 50_000, Status: TxReversed},
		},
		{
			name: "reversal exceeding what is left",
			ev:   rev("e3", "A1", "t1", 30_000),
			snap: Snapshot{AccountExists: true, Balance: 180_000, Tx: partially(50_000, 30_000)},
			want: rejected(ReasonExceedsReversible),
		},
		{
			name: "reversal exceeding the authorization by one peso",
			ev:   rev("e2", "A1", "t1", 50_001),
			snap: Snapshot{AccountExists: true, Balance: 150_000, Tx: authorized(50_000)},
			want: rejected(ReasonExceedsReversible),
		},
		{
			name: "reversal of a fully reversed tx",
			ev:   rev("e3", "A1", "t1", 50_000),
			snap: Snapshot{AccountExists: true, Balance: 200_000, Tx: reversed(50_000)},
			want: rejected(ReasonTxAlreadyReversed),
		},
		{
			name: "reversal of a fully reversed tx with a bigger amount is still already reversed",
			ev:   rev("e3", "A1", "t1", 90_000),
			snap: Snapshot{AccountExists: true, Balance: 200_000, Tx: reversed(50_000)},
			want: rejected(ReasonTxAlreadyReversed),
		},
		{
			name: "reversal without authorization",
			ev:   rev("e2", "A1", "t1", 50_000),
			snap: Snapshot{AccountExists: true, Balance: 200_000},
			want: rejected(ReasonAuthorizationNotFound),
		},
		{
			name: "reversal on another account",
			ev:   rev("e2", "A2", "t1", 50_000),
			snap: Snapshot{AccountExists: true, Balance: 50_000, Tx: authorized(50_000)},
			want: rejected(ReasonAccountMismatch),
		},
		{
			name: "account mismatch wins over already reversed",
			ev:   rev("e2", "A2", "t1", 50_000),
			snap: Snapshot{AccountExists: true, Balance: 50_000, Tx: reversed(50_000)},
			want: rejected(ReasonAccountMismatch),
		},
		{
			name: "account mismatch wins over exceeds reversible",
			ev:   rev("e2", "A2", "t1", 90_000),
			snap: Snapshot{AccountExists: true, Balance: 50_000, Tx: authorized(50_000)},
			want: rejected(ReasonAccountMismatch),
		},
		{
			name: "reversal that would overflow the balance",
			ev:   rev("e2", "A1", "t1", 100),
			snap: Snapshot{AccountExists: true, Balance: math.MaxInt64 - 10, Tx: authorized(100)},
			want: rejected(ReasonBalanceOverflow),
		},
		{
			name: "reversal of one peso on a math.MaxInt64 balance overflows",
			ev:   rev("e2", "A1", "t1", 1),
			snap: Snapshot{AccountExists: true, Balance: math.MaxInt64, Tx: authorized(100)},
			want: rejected(ReasonBalanceOverflow),
		},
		{
			name:      "reversal landing exactly on math.MaxInt64 is applied",
			ev:        rev("e2", "A1", "t1", 100),
			snap:      Snapshot{AccountExists: true, Balance: math.MaxInt64 - 100, Tx: authorized(100)},
			want:      applied(0),
			wantDelta: 100,
			wantTx:    &Tx{TxID: "t1", AccountID: "A1", Authorized: 100, Reversed: 100, Status: TxReversed},
		},
		{
			name: "exceeds reversible wins over overflow",
			ev:   rev("e2", "A1", "t1", 101),
			snap: Snapshot{AccountExists: true, Balance: math.MaxInt64, Tx: authorized(100)},
			want: rejected(ReasonExceedsReversible),
		},

		// --- account
		{
			name: "unknown account authorization",
			ev:   auth("e1", "A9", "t1", 1_000),
			snap: Snapshot{AccountExists: false},
			want: rejected(ReasonUnknownAccount),
		},
		{
			name: "unknown account ignores the snapshot balance",
			ev:   auth("e1", "A9", "t1", 1_000),
			snap: Snapshot{AccountExists: false, Balance: 999_999},
			want: rejected(ReasonUnknownAccount),
		},
		{
			name: "unknown account reversal",
			ev:   rev("e1", "A9", "t1", 1_000),
			snap: Snapshot{AccountExists: false},
			want: rejected(ReasonUnknownAccount),
		},
		{
			name: "unknown account wins over tx rules",
			ev:   rev("e2", "A9", "t1", 50_000),
			snap: Snapshot{AccountExists: false, Tx: authorized(50_000)},
			want: rejected(ReasonUnknownAccount),
		},

		// --- amount
		{
			name: "amount zero",
			ev:   auth("e1", "A1", "t1", 0),
			snap: Snapshot{AccountExists: true, Balance: 200_000},
			want: rejected(ReasonInvalidAmount),
		},
		{
			name: "amount negative",
			ev:   auth("e1", "A1", "t1", -5_000),
			snap: Snapshot{AccountExists: true, Balance: 200_000},
			want: rejected(ReasonInvalidAmount),
		},
		{
			name: "amount math.MinInt64",
			ev:   rev("e2", "A1", "t1", math.MinInt64),
			snap: Snapshot{AccountExists: true, Balance: 200_000, Tx: authorized(100)},
			want: rejected(ReasonInvalidAmount),
		},
		{
			name: "invalid amount wins over unknown account",
			ev:   auth("e1", "A9", "t1", 0),
			snap: Snapshot{AccountExists: false},
			want: rejected(ReasonInvalidAmount),
		},
		{
			name: "amount above default cap",
			ev:   auth("e1", "A1", "t1", DefaultMaxAmount+1),
			snap: Snapshot{AccountExists: true, Balance: math.MaxInt64},
			want: rejected(ReasonAmountOutOfRange),
		},
		{
			name:      "amount exactly at default cap",
			ev:        auth("e1", "A1", "t1", DefaultMaxAmount),
			snap:      Snapshot{AccountExists: true, Balance: 3 * DefaultMaxAmount},
			want:      applied(DefaultMaxAmount),
			wantDelta: -DefaultMaxAmount,
			wantTx:    &Tx{TxID: "t1", AccountID: "A1", Authorized: DefaultMaxAmount, Status: TxAuthorized},
		},
		{
			name:      "amount one below default cap",
			ev:        auth("e1", "A1", "t1", DefaultMaxAmount-1),
			snap:      Snapshot{AccountExists: true, Balance: 3 * DefaultMaxAmount},
			want:      applied(DefaultMaxAmount - 1),
			wantDelta: -(DefaultMaxAmount - 1),
			wantTx:    &Tx{TxID: "t1", AccountID: "A1", Authorized: DefaultMaxAmount - 1, Status: TxAuthorized},
		},
		{
			name: "amount math.MaxInt64",
			ev:   auth("e1", "A1", "t1", math.MaxInt64),
			snap: Snapshot{AccountExists: true, Balance: math.MaxInt64},
			want: rejected(ReasonAmountOutOfRange),
		},
		{
			name: "reversal amount math.MaxInt64",
			ev:   rev("e2", "A1", "t1", math.MaxInt64),
			snap: Snapshot{AccountExists: true, Balance: 1, Tx: authorized(100)},
			want: rejected(ReasonAmountOutOfRange),
		},
		{
			name: "out of range wins over unknown account",
			ev:   auth("e1", "A9", "t1", DefaultMaxAmount+1),
			snap: Snapshot{AccountExists: false},
			want: rejected(ReasonAmountOutOfRange),
		},
		{
			name: "negative MaxAmount means default cap: above is rejected",
			ev:   auth("e1", "A1", "t1", DefaultMaxAmount+1),
			snap: Snapshot{AccountExists: true, Balance: math.MaxInt64, MaxAmount: -1},
			want: rejected(ReasonAmountOutOfRange),
		},
		{
			name:      "negative MaxAmount means default cap: at cap is applied",
			ev:        auth("e1", "A1", "t1", DefaultMaxAmount),
			snap:      Snapshot{AccountExists: true, Balance: math.MaxInt64, MaxAmount: -1},
			want:      applied(DefaultMaxAmount),
			wantDelta: -DefaultMaxAmount,
			wantTx:    &Tx{TxID: "t1", AccountID: "A1", Authorized: DefaultMaxAmount, Status: TxAuthorized},
		},
		{
			name:      "custom cap: amount at cap is applied",
			ev:        auth("e1", "A1", "t1", 1_000),
			snap:      Snapshot{AccountExists: true, Balance: 200_000, MaxAmount: 1_000},
			want:      applied(1_000),
			wantDelta: -1_000,
			wantTx:    &Tx{TxID: "t1", AccountID: "A1", Authorized: 1_000, Status: TxAuthorized},
		},
		{
			name: "custom cap: amount above cap is rejected",
			ev:   auth("e1", "A1", "t1", 1_001),
			snap: Snapshot{AccountExists: true, Balance: 200_000, MaxAmount: 1_000},
			want: rejected(ReasonAmountOutOfRange),
		},
		{
			name:      "custom cap above the default allows bigger amounts",
			ev:        auth("e1", "A1", "t1", DefaultMaxAmount+1),
			snap:      Snapshot{AccountExists: true, Balance: math.MaxInt64, MaxAmount: 2 * DefaultMaxAmount},
			want:      applied(DefaultMaxAmount + 1),
			wantDelta: -(DefaultMaxAmount + 1),
			wantTx:    &Tx{TxID: "t1", AccountID: "A1", Authorized: DefaultMaxAmount + 1, Status: TxAuthorized},
		},

		// --- type and required fields
		{
			name: "unknown type",
			ev:   Event{EventID: "e1", Type: "REFUND", AccountID: "A1", TxID: "t1", Amount: 1_000, TS: t0},
			snap: Snapshot{AccountExists: true, Balance: 200_000},
			want: rejected(ReasonUnknownType),
		},
		{
			name: "lowercase authorization is unknown",
			ev:   Event{EventID: "e1", Type: "authorization", AccountID: "A1", TxID: "t1", Amount: 1_000, TS: t0},
			snap: Snapshot{AccountExists: true, Balance: 200_000},
			want: rejected(ReasonUnknownType),
		},
		{
			name: "lowercase reversal is unknown",
			ev:   Event{EventID: "e2", Type: "reversal", AccountID: "A1", TxID: "t1", Amount: 100, TS: t0},
			snap: Snapshot{AccountExists: true, Balance: 200_000, Tx: authorized(100)},
			want: rejected(ReasonUnknownType),
		},
		{
			name: "mixed case type is unknown",
			ev:   Event{EventID: "e1", Type: "Authorization", AccountID: "A1", TxID: "t1", Amount: 1_000, TS: t0},
			snap: Snapshot{AccountExists: true, Balance: 200_000},
			want: rejected(ReasonUnknownType),
		},
		{
			name: "type with trailing space is unknown",
			ev:   Event{EventID: "e1", Type: "AUTHORIZATION ", AccountID: "A1", TxID: "t1", Amount: 1_000, TS: t0},
			snap: Snapshot{AccountExists: true, Balance: 200_000},
			want: rejected(ReasonUnknownType),
		},
		{
			name: "unknown type wins over invalid amount",
			ev:   Event{EventID: "e1", Type: "REFUND", AccountID: "A1", TxID: "t1", Amount: 0, TS: t0},
			snap: Snapshot{AccountExists: true, Balance: 200_000},
			want: rejected(ReasonUnknownType),
		},
		{
			name: "unknown type wins over unknown account",
			ev:   Event{EventID: "e1", Type: "REFUND", AccountID: "A9", TxID: "t1", Amount: 1_000, TS: t0},
			snap: Snapshot{AccountExists: false},
			want: rejected(ReasonUnknownType),
		},
		{
			name: "missing event_id",
			ev:   Event{Type: Authorization, AccountID: "A1", TxID: "t1", Amount: 1_000, TS: t0},
			snap: Snapshot{AccountExists: true, Balance: 200_000},
			want: invalid("event_id"),
		},
		{
			name: "missing type",
			ev:   Event{EventID: "e1", AccountID: "A1", TxID: "t1", Amount: 1_000, TS: t0},
			snap: Snapshot{AccountExists: true, Balance: 200_000},
			want: invalid("type"),
		},
		{
			name: "missing account_id",
			ev:   Event{EventID: "e1", Type: Authorization, TxID: "t1", Amount: 1_000, TS: t0},
			snap: Snapshot{AccountExists: false},
			want: invalid("account_id"),
		},
		{
			name: "missing tx_id",
			ev:   Event{EventID: "e1", Type: Reversal, AccountID: "A1", Amount: 1_000, TS: t0},
			snap: Snapshot{AccountExists: true, Balance: 200_000},
			want: invalid("tx_id"),
		},
		{
			name: "zero ts",
			ev:   Event{EventID: "e1", Type: Authorization, AccountID: "A1", TxID: "t1", Amount: 1_000},
			snap: Snapshot{AccountExists: true, Balance: 200_000},
			want: invalid("ts"),
		},
		{
			name: "zero ts on a reversal",
			ev:   Event{EventID: "e2", Type: Reversal, AccountID: "A1", TxID: "t1", Amount: 100},
			snap: Snapshot{AccountExists: true, Balance: 200_000, Tx: authorized(100)},
			want: invalid("ts"),
		},
		{
			name: "missing field wins over unknown type",
			ev:   Event{Type: "REFUND", AccountID: "A1", TxID: "t1", Amount: 1_000, TS: t0},
			snap: Snapshot{AccountExists: true, Balance: 200_000},
			want: invalid("event_id"),
		},
		{
			name: "missing field wins over invalid amount",
			ev:   Event{EventID: "e1", Type: Authorization, AccountID: "A1", Amount: -1, TS: t0},
			snap: Snapshot{AccountExists: true, Balance: 200_000},
			want: invalid("tx_id"),
		},
		{
			name: "missing field wins over a prior applied event",
			ev:   Event{EventID: "e1", Type: Authorization, AccountID: "A1", TxID: "t1", Amount: 100},
			snap: Snapshot{AccountExists: true, Balance: 200_000, Tx: authorized(100), Prior: priorAuth()},
			want: invalid("ts"),
		},

		// --- idempotency (Prior)
		{
			name: "prior with same content is a duplicate",
			ev:   auth("e1", "A1", "t1", 100),
			snap: Snapshot{AccountExists: true, Balance: 900, Tx: authorized(100), Prior: priorAuth()},
			want: dup(applied(100)),
		},
		{
			name: "prior with same content and different ts is a duplicate",
			ev:   at(auth("e1", "A1", "t1", 100), t0.Add(72*time.Hour)),
			snap: Snapshot{AccountExists: true, Balance: 900, Tx: authorized(100), Prior: priorAuth()},
			want: dup(applied(100)),
		},
		{
			name: "duplicate is reported even when the balance is now zero",
			ev:   auth("e1", "A1", "t1", 100),
			snap: Snapshot{AccountExists: true, Balance: 0, Tx: authorized(100), Prior: priorAuth()},
			want: dup(applied(100)),
		},
		{
			name: "duplicate authorization of a tx already reversed",
			ev:   auth("e1", "A1", "t1", 100),
			snap: Snapshot{AccountExists: true, Balance: 1_000, Tx: reversed(100), Prior: priorAuth()},
			want: dup(applied(100)),
		},
		{
			name: "prior with different amount conflicts",
			ev:   auth("e1", "A1", "t1", 70),
			snap: Snapshot{AccountExists: true, Balance: 900, Tx: authorized(100), Prior: priorAuth()},
			want: rejected(ReasonEventIDConflict),
		},
		{
			name: "prior with different type conflicts",
			ev:   rev("e1", "A1", "t1", 100),
			snap: Snapshot{AccountExists: true, Balance: 900, Tx: authorized(100), Prior: priorAuth()},
			want: rejected(ReasonEventIDConflict),
		},
		{
			name: "prior with different account conflicts",
			ev:   auth("e1", "A2", "t1", 100),
			snap: Snapshot{AccountExists: true, Balance: 50_000, Tx: authorized(100), Prior: priorAuth()},
			want: rejected(ReasonEventIDConflict),
		},
		{
			name: "prior with different tx_id conflicts",
			ev:   auth("e1", "A1", "t2", 100),
			snap: Snapshot{AccountExists: true, Balance: 900, Prior: priorAuth()},
			want: rejected(ReasonEventIDConflict),
		},
		{
			name: "event_id conflict wins over unknown account",
			ev:   auth("e1", "A9", "t1", 100),
			snap: Snapshot{AccountExists: false, Tx: authorized(100), Prior: priorAuth()},
			want: rejected(ReasonEventIDConflict),
		},
		{
			name: "invalid amount wins over event_id conflict",
			ev:   auth("e1", "A1", "t1", 0),
			snap: Snapshot{AccountExists: true, Balance: 900, Tx: authorized(100), Prior: priorAuth()},
			want: rejected(ReasonInvalidAmount),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Deep copies to prove Decide does not write through the pointers.
			var txBefore *Tx
			if tc.snap.Tx != nil {
				c := *tc.snap.Tx
				txBefore = &c
			}
			var priorBefore *AppliedEvent
			if tc.snap.Prior != nil {
				c := *tc.snap.Prior
				priorBefore = &c
			}

			d := Decide(tc.ev, tc.snap)

			checkResult(t, "Decide", tc.ev, d.Result, tc.want)
			if d.BalanceDelta != tc.wantDelta {
				t.Errorf("BalanceDelta: got %d, want %d", d.BalanceDelta, tc.wantDelta)
			}
			switch {
			case tc.wantTx == nil && d.Tx != nil:
				t.Errorf("Decision.Tx: got %+v, want nil for outcome %q", *d.Tx, tc.want.outcome)
			case tc.wantTx != nil && d.Tx == nil:
				t.Errorf("Decision.Tx: got nil, want %+v", *tc.wantTx)
			case tc.wantTx != nil && *d.Tx != *tc.wantTx:
				t.Errorf("Decision.Tx: got %+v, want %+v", *d.Tx, *tc.wantTx)
			}
			if d.Tx != nil && d.Tx.Remaining() != d.Result.Remaining {
				t.Errorf("Result.Remaining=%d disagrees with Decision.Tx.Remaining()=%d", d.Result.Remaining, d.Tx.Remaining())
			}
			if tc.want.outcome == Duplicate {
				wantRes := priorBefore.Result
				wantRes.Outcome = Duplicate
				if d.Result != wantRes {
					t.Errorf("duplicate result: got %+v, want copy of the first result with Outcome=DUPLICATE: %+v", d.Result, wantRes)
				}
			}

			if txBefore != nil && *tc.snap.Tx != *txBefore {
				t.Errorf("Decide mutated Snapshot.Tx: got %+v, want %+v", *tc.snap.Tx, *txBefore)
			}
			if priorBefore != nil && *tc.snap.Prior != *priorBefore {
				t.Errorf("Decide mutated Snapshot.Prior: got %+v, want %+v", *tc.snap.Prior, *priorBefore)
			}
		})
	}
}

func TestDecideDoesNotMutateSnapshotTx(t *testing.T) {
	tests := []struct {
		name string
		ev   Event
		tx   Tx
	}{
		{"full reversal", rev("e2", "A1", "t1", 50_000), Tx{TxID: "t1", AccountID: "A1", Authorized: 50_000, Status: TxAuthorized}},
		{"partial reversal", rev("e2", "A1", "t1", 30_000), Tx{TxID: "t1", AccountID: "A1", Authorized: 50_000, Status: TxAuthorized}},
		{"completing reversal", rev("e3", "A1", "t1", 20_000), Tx{TxID: "t1", AccountID: "A1", Authorized: 50_000, Reversed: 30_000, Status: TxPartiallyReversed}},
		{"rejected reversal", rev("e3", "A1", "t1", 99_000), Tx{TxID: "t1", AccountID: "A1", Authorized: 50_000, Reversed: 30_000, Status: TxPartiallyReversed}},
		{"rejected authorization", auth("e2", "A1", "t1", 10), Tx{TxID: "t1", AccountID: "A1", Authorized: 50_000, Status: TxAuthorized}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tx := tc.tx
			snap := Snapshot{AccountExists: true, Balance: 100_000, Tx: &tx}

			d1 := Decide(tc.ev, snap)
			if tx != tc.tx {
				t.Fatalf("Snapshot.Tx was mutated: got %+v, want %+v", tx, tc.tx)
			}
			if d1.Tx != nil && d1.Tx == snap.Tx {
				t.Errorf("Decision.Tx aliases Snapshot.Tx; committing it would change the snapshot")
			}

			// Pure function: calling it again with the same inputs gives the same answer.
			d2 := Decide(tc.ev, snap)
			if d1.Result != d2.Result || d1.BalanceDelta != d2.BalanceDelta {
				t.Errorf("Decide is not repeatable: first %+v / %d, second %+v / %d",
					d1.Result, d1.BalanceDelta, d2.Result, d2.BalanceDelta)
			}
			if (d1.Tx == nil) != (d2.Tx == nil) || (d1.Tx != nil && *d1.Tx != *d2.Tx) {
				t.Errorf("Decide is not repeatable: Tx differs between two calls")
			}

			// Mutating the returned Tx must not reach the snapshot either.
			if d1.Tx != nil {
				d1.Tx.Reversed = -1
				if tx != tc.tx {
					t.Errorf("writing to Decision.Tx changed Snapshot.Tx: %+v", tx)
				}
			}
		})
	}
}

// ---------------------------------------------------------------------------
// State
// ---------------------------------------------------------------------------

func TestNewStateCopiesInitialBalances(t *testing.T) {
	initial := base()
	st := NewState(initial)

	initial["A1"] = 1
	initial["A9"] = 999
	checkBalances(t, "after mutating the caller's map", st.Balances(), base())

	if r := st.Apply(auth("e1", "A9", "t1", 10)); r.Reason != ReasonUnknownAccount {
		t.Errorf("account added to the caller's map after NewState: got %+v, want UNKNOWN_ACCOUNT", r)
	}
	if r := st.Apply(auth("e2", "A1", "t2", 200_000)); r.Outcome != Applied {
		t.Errorf("authorization for the original A1 balance: got %+v, want Applied", r)
	}
	if initial["A1"] != 1 {
		t.Errorf("State.Apply wrote to the caller's map: A1 = %d, want 1", initial["A1"])
	}
}

func TestNewStateWithNilBalances(t *testing.T) {
	st := NewState(nil)
	if r := st.Apply(auth("e1", "A1", "t1", 10)); r.Outcome != Rejected || r.Reason != ReasonUnknownAccount {
		t.Errorf("got %+v, want Rejected/UNKNOWN_ACCOUNT", r)
	}
	if got := st.Balances(); len(got) != 0 {
		t.Errorf("Balances: got %v, want empty", got)
	}
	if _, ok := st.Tx("t1"); ok {
		t.Errorf("Tx(t1) exists after a rejected event")
	}
}

func TestStateBalancesReturnsACopy(t *testing.T) {
	st := NewState(base())
	got := st.Balances()
	got["A1"] = 0
	got["A9"] = 5
	delete(got, "A2")
	checkBalances(t, "after mutating the returned map", st.Balances(), base())
}

func TestStateTx(t *testing.T) {
	st := NewState(base())

	if tx, ok := st.Tx("t1"); ok {
		t.Fatalf("Tx(t1) before any event: got %+v, want not found", tx)
	}

	steps := []struct {
		name   string
		ev     Event
		want   want
		wantTx *Tx
	}{
		{"rejected authorization creates no tx", auth("e0", "A1", "t1", 999_999), rejected(ReasonInsufficientFunds), nil},
		{"rejected reversal creates no tx", rev("e0", "A1", "t1", 10), rejected(ReasonAuthorizationNotFound), nil},
		{"authorization", auth("e1", "A1", "t1", 50_000), applied(50_000),
			&Tx{TxID: "t1", AccountID: "A1", Authorized: 50_000, Reversed: 0, Status: TxAuthorized}},
		{"rejected reversal keeps the tx", rev("e2", "A1", "t1", 60_000), rejected(ReasonExceedsReversible),
			&Tx{TxID: "t1", AccountID: "A1", Authorized: 50_000, Reversed: 0, Status: TxAuthorized}},
		{"mismatched reversal keeps the tx", rev("e3", "A2", "t1", 50_000), rejected(ReasonAccountMismatch),
			&Tx{TxID: "t1", AccountID: "A1", Authorized: 50_000, Reversed: 0, Status: TxAuthorized}},
		{"partial reversal", rev("e4", "A1", "t1", 30_000), partial(20_000),
			&Tx{TxID: "t1", AccountID: "A1", Authorized: 50_000, Reversed: 30_000, Status: TxPartiallyReversed}},
		{"duplicate partial reversal keeps the tx", rev("e4", "A1", "t1", 30_000), dup(partial(20_000)),
			&Tx{TxID: "t1", AccountID: "A1", Authorized: 50_000, Reversed: 30_000, Status: TxPartiallyReversed}},
		{"final reversal", rev("e5", "A1", "t1", 20_000), applied(0),
			&Tx{TxID: "t1", AccountID: "A1", Authorized: 50_000, Reversed: 50_000, Status: TxReversed}},
		{"reversal after final keeps the tx", rev("e6", "A1", "t1", 1), rejected(ReasonTxAlreadyReversed),
			&Tx{TxID: "t1", AccountID: "A1", Authorized: 50_000, Reversed: 50_000, Status: TxReversed}},
		{"reused tx_id keeps the tx", auth("e7", "A1", "t1", 1), rejected(ReasonTxAlreadyExists),
			&Tx{TxID: "t1", AccountID: "A1", Authorized: 50_000, Reversed: 50_000, Status: TxReversed}},
	}
	for _, step := range steps {
		t.Run(step.name, func(t *testing.T) {
			checkResult(t, "Apply", step.ev, st.Apply(step.ev), step.want)
			got, ok := st.Tx("t1")
			if step.wantTx == nil {
				if ok {
					t.Errorf("Tx(t1): got %+v, want not found", got)
				}
				return
			}
			if !ok {
				t.Fatalf("Tx(t1): not found, want %+v", *step.wantTx)
			}
			if got != *step.wantTx {
				t.Errorf("Tx(t1): got %+v, want %+v", got, *step.wantTx)
			}
			if got.Remaining() != step.wantTx.Authorized-step.wantTx.Reversed {
				t.Errorf("Remaining(): got %d, want %d", got.Remaining(), step.wantTx.Authorized-step.wantTx.Reversed)
			}
		})
	}
	checkBalances(t, "final", st.Balances(), base())
}

func TestStateSetMaxAmount(t *testing.T) {
	tests := []struct {
		name    string
		max     int64
		setMax  bool
		initial int64
		amount  int64
		want    want
	}{
		{"default cap: at cap", 0, false, 2 * DefaultMaxAmount, DefaultMaxAmount, applied(DefaultMaxAmount)},
		{"default cap: above cap", 0, false, 2 * DefaultMaxAmount, DefaultMaxAmount + 1, rejected(ReasonAmountOutOfRange)},
		{"lower cap: at cap", 1_000, true, 200_000, 1_000, applied(1_000)},
		{"lower cap: above cap", 1_000, true, 200_000, 1_001, rejected(ReasonAmountOutOfRange)},
		{"higher cap: above default is applied", 3 * DefaultMaxAmount, true, 4 * DefaultMaxAmount, 2 * DefaultMaxAmount, applied(2 * DefaultMaxAmount)},
		{"higher cap: above cap", 3 * DefaultMaxAmount, true, 4 * DefaultMaxAmount, 3*DefaultMaxAmount + 1, rejected(ReasonAmountOutOfRange)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st := NewState(map[string]int64{"A1": tc.initial})
			if tc.setMax {
				st.SetMaxAmount(tc.max)
			}
			ev := auth("e1", "A1", "t1", tc.amount)
			checkResult(t, "Apply", ev, st.Apply(ev), tc.want)

			wantBal := tc.initial
			if tc.want.outcome == Applied {
				wantBal -= tc.amount
			}
			checkBalances(t, "balance", st.Balances(), map[string]int64{"A1": wantBal})
		})
	}
}

// A balance near math.MaxInt64 must survive an authorization + reversal round
// trip without wrapping, and the overflow guard must not fire on the way back.
func TestStateNearMaxInt64Balance(t *testing.T) {
	tests := []struct {
		name    string
		initial int64
	}{
		{"math.MaxInt64", math.MaxInt64},
		{"math.MaxInt64 minus 10", math.MaxInt64 - 10},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st := NewState(map[string]int64{"A1": tc.initial})

			a := auth("e1", "A1", "t1", 100)
			checkResult(t, "authorization", a, st.Apply(a), applied(100))
			checkBalances(t, "after authorization", st.Balances(), map[string]int64{"A1": tc.initial - 100})

			// More than what was authorized can never come back, so the
			// balance cannot be pushed past its starting point.
			over := rev("e2", "A1", "t1", 111)
			checkResult(t, "oversized reversal", over, st.Apply(over), rejected(ReasonExceedsReversible))
			checkBalances(t, "after oversized reversal", st.Balances(), map[string]int64{"A1": tc.initial - 100})

			r := rev("e3", "A1", "t1", 100)
			checkResult(t, "reversal", r, st.Apply(r), applied(0))
			got := st.Balances()
			checkBalances(t, "after reversal", got, map[string]int64{"A1": tc.initial})
			if got["A1"] < 0 {
				t.Errorf("balance wrapped around: %d", got["A1"])
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Invariants (property style, deterministic seeds)
// ---------------------------------------------------------------------------

// randomEvents builds a deterministic sequence mixing valid events, verbatim
// resends, event_id reuse with other content, unknown accounts/types, invalid
// amounts and reversals of every flavour.
func randomEvents(r *rand.Rand, n int) []Event {
	accounts := []string{"A1", "A1", "A1", "A2", "A2", "A9"}
	amounts := []int64{1_000, 5_000, 20_000, 30_000, 50_000, 70_000}
	badAmounts := []int64{0, -5_000, DefaultMaxAmount + 1, math.MaxInt64}

	events := make([]Event, 0, n)
	authAmount := map[string]int64{}   // amount of the last authorization generated per tx
	authAccount := map[string]string{} // account of that authorization
	nextTx := 0

	for i := 0; i < n; i++ {
		roll := r.Intn(100)
		switch {
		case roll < 15 && len(events) > 0: // verbatim resend
			events = append(events, events[r.Intn(len(events))])
			continue
		case roll < 20 && len(events) > 0: // same event_id, different content
			ev := events[r.Intn(len(events))]
			ev.Amount += 1
			events = append(events, ev)
			continue
		}

		ev := Event{
			EventID:   fmt.Sprintf("e%d", i),
			AccountID: accounts[r.Intn(len(accounts))],
			Amount:    amounts[r.Intn(len(amounts))],
			TS:        t0.Add(time.Duration(r.Intn(3600)) * time.Second),
		}
		if r.Intn(100) < 5 {
			ev.Amount = badAmounts[r.Intn(len(badAmounts))]
		}

		isAuth := nextTx == 0 || r.Intn(100) < 40
		if isAuth {
			ev.Type = Authorization
			if nextTx > 0 && r.Intn(100) < 10 {
				ev.TxID = fmt.Sprintf("t%d", r.Intn(nextTx)) // reused tx_id
			} else {
				ev.TxID = fmt.Sprintf("t%d", nextTx)
				nextTx++
				authAmount[ev.TxID] = ev.Amount
				authAccount[ev.TxID] = ev.AccountID
			}
		} else {
			ev.Type = Reversal
			ev.TxID = fmt.Sprintf("t%d", r.Intn(nextTx+2)) // sometimes a tx that does not exist yet
			if a, ok := authAmount[ev.TxID]; ok && a > 0 {
				if r.Intn(100) < 85 {
					ev.AccountID = authAccount[ev.TxID]
				}
				switch r.Intn(4) {
				case 0:
					ev.Amount = a // full
				case 1:
					ev.Amount = a/2 + 1 // partial; twice exceeds
				case 2:
					ev.Amount = a / 4 // small partial
				}
			}
		}
		if r.Intn(100) < 3 {
			ev.Type = "REFUND"
		}
		if r.Intn(100) < 2 {
			ev.TS = time.Time{}
		}
		events = append(events, ev)
	}
	return events
}

func TestInvariantsWithPseudoRandomEvents(t *testing.T) {
	for _, seed := range []int64{1, 42, 2026, 987654321} {
		t.Run(fmt.Sprintf("seed_%d", seed), func(t *testing.T) {
			initial := base()
			events := randomEvents(rand.New(rand.NewSource(seed)), 3_000)
			st := NewState(initial)

			// Model built ONLY from what the ledger reports as Applied.
			authorized := map[string]int64{}
			reversedSum := map[string]int64{}
			txAccount := map[string]string{}
			appliedIDs := map[string]Result{}
			counts := map[Outcome]int{}
			appliedByType := map[EventType]int{}

			for i, ev := range events {
				before := st.Balances()
				res := st.Apply(ev)
				after := st.Balances()
				counts[res.Outcome]++

				// Accounts are never created or removed; balance never negative.
				if len(after) != len(initial) {
					t.Fatalf("event #%d %+v: accounts changed: %v", i, ev, after)
				}
				for acc, bal := range after {
					if _, ok := initial[acc]; !ok {
						t.Fatalf("event #%d %+v: account %q was created", i, ev, acc)
					}
					if bal < 0 {
						t.Fatalf("event #%d %+v: balance of %s is negative: %d", i, ev, acc, bal)
					}
				}

				switch res.Outcome {
				case Applied:
					if res.Reason != ReasonNone {
						t.Fatalf("event #%d: Applied with reason %q", i, res.Reason)
					}
					if _, seen := appliedIDs[ev.EventID]; seen {
						t.Fatalf("event #%d %+v: event_id applied twice", i, ev)
					}
					appliedIDs[ev.EventID] = res
					appliedByType[ev.Type]++

					wantAfter := maps.Clone(before)
					switch ev.Type {
					case Authorization:
						if _, exists := authorized[ev.TxID]; exists {
							t.Fatalf("event #%d %+v: second authorization applied for the same tx_id", i, ev)
						}
						if ev.Amount > before[ev.AccountID] {
							t.Fatalf("event #%d %+v: authorization applied above the balance %d", i, ev, before[ev.AccountID])
						}
						authorized[ev.TxID] = ev.Amount
						txAccount[ev.TxID] = ev.AccountID
						wantAfter[ev.AccountID] -= ev.Amount
					case Reversal:
						if _, exists := authorized[ev.TxID]; !exists {
							t.Fatalf("event #%d %+v: reversal applied without an applied authorization", i, ev)
						}
						if txAccount[ev.TxID] != ev.AccountID {
							t.Fatalf("event #%d %+v: reversal applied on another account (tx belongs to %s)", i, ev, txAccount[ev.TxID])
						}
						reversedSum[ev.TxID] += ev.Amount
						if reversedSum[ev.TxID] > authorized[ev.TxID] {
							t.Fatalf("event #%d %+v: reversals sum %d exceeds authorized %d",
								i, ev, reversedSum[ev.TxID], authorized[ev.TxID])
						}
						wantAfter[ev.AccountID] += ev.Amount
					default:
						t.Fatalf("event #%d %+v: unknown type was applied", i, ev)
					}
					if ev.Amount <= 0 || ev.Amount > DefaultMaxAmount {
						t.Fatalf("event #%d %+v: invalid amount was applied", i, ev)
					}
					if !maps.Equal(after, wantAfter) {
						t.Fatalf("event #%d %+v: balances after = %v, want %v", i, ev, after, wantAfter)
					}

					remaining := authorized[ev.TxID] - reversedSum[ev.TxID]
					if res.Remaining != remaining {
						t.Fatalf("event #%d %+v: Remaining = %d, want %d", i, ev, res.Remaining, remaining)
					}
					if wantPartial := ev.Type == Reversal && remaining > 0; res.Partial != wantPartial {
						t.Fatalf("event #%d %+v: Partial = %v, want %v", i, ev, res.Partial, wantPartial)
					}
					tx, ok := st.Tx(ev.TxID)
					if !ok {
						t.Fatalf("event #%d %+v: applied but Tx not found", i, ev)
					}
					wantStatus := TxAuthorized
					switch {
					case remaining == 0:
						wantStatus = TxReversed
					case reversedSum[ev.TxID] > 0:
						wantStatus = TxPartiallyReversed
					}
					wantTx := Tx{TxID: ev.TxID, AccountID: ev.AccountID, Authorized: authorized[ev.TxID],
						Reversed: reversedSum[ev.TxID], Status: wantStatus}
					if tx != wantTx {
						t.Fatalf("event #%d %+v: Tx = %+v, want %+v", i, ev, tx, wantTx)
					}

				case Duplicate:
					first, seen := appliedIDs[ev.EventID]
					if !seen {
						t.Fatalf("event #%d %+v: Duplicate of an event that was never applied", i, ev)
					}
					first.Outcome = Duplicate
					if res != first {
						t.Fatalf("event #%d: duplicate result %+v, want copy of first %+v", i, res, first)
					}
					if !maps.Equal(after, before) {
						t.Fatalf("event #%d %+v: Duplicate moved the balance: %v -> %v", i, ev, before, after)
					}

				case Rejected:
					if res.Reason == ReasonNone {
						t.Fatalf("event #%d %+v: Rejected without a reason", i, ev)
					}
					if !maps.Equal(after, before) {
						t.Fatalf("event #%d %+v: Rejected (%s) moved the balance: %v -> %v", i, ev, res.Reason, before, after)
					}

				default:
					t.Fatalf("event #%d %+v: unknown outcome %q", i, ev, res.Outcome)
				}
			}

			// Final balance == initial − Σ(authorized − reversed), per account.
			wantFinal := maps.Clone(initial)
			for tx, a := range authorized {
				wantFinal[txAccount[tx]] -= a - reversedSum[tx]
			}
			checkBalances(t, "final balances vs initial − Σ(authorized − reversed)", st.Balances(), wantFinal)

			// The batch API must tell the same story.
			batchBal, batchRes := ApplyEventsDetailed(initial, events)
			checkBalances(t, "ApplyEventsDetailed", batchBal, wantFinal)
			if len(batchRes) != len(events) {
				t.Fatalf("ApplyEventsDetailed returned %d results, want %d", len(batchRes), len(events))
			}
			if !maps.Equal(initial, base()) {
				t.Errorf("initial balances were mutated: %v", initial)
			}

			// Guard against a vacuous run: the sequence must exercise every outcome.
			if appliedByType[Authorization] == 0 || appliedByType[Reversal] == 0 ||
				counts[Duplicate] == 0 || counts[Rejected] == 0 {
				t.Errorf("sequence is not representative: applied auth=%d, applied rev=%d, duplicates=%d, rejected=%d",
					appliedByType[Authorization], appliedByType[Reversal], counts[Duplicate], counts[Rejected])
			}
		})
	}
}
