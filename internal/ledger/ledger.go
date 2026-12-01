package ledger

import "math"

// Decide is the single source of truth for the balance rules. It is a pure
// function: it never mutates the event or the snapshot, and the Tx it returns
// is always a fresh copy.
func Decide(ev Event, s Snapshot) Decision {
	if reason, field := Validate(ev, s.MaxAmount); reason != ReasonNone {
		d := reject(ev, reason)
		d.Result.Field = field
		return d
	}
	if s.Prior != nil {
		if !sameFingerprint(ev, s.Prior.Event) {
			return reject(ev, ReasonEventIDConflict)
		}
		first := s.Prior.Result
		first.Outcome = Duplicate
		return Decision{Result: first}
	}
	if !s.AccountExists {
		return reject(ev, ReasonUnknownAccount)
	}
	if ev.Type == Authorization {
		return decideAuthorization(ev, s)
	}
	return decideReversal(ev, s)
}

// Validate checks what can be judged from the event alone, without any state:
// required fields, known type and amount range. It returns ReasonNone when the
// event is well formed; field is set only with ReasonInvalidEvent. The API uses
// it to reject bad input at reception, before anything is stored.
func Validate(ev Event, maxAmount int64) (reason Reason, field string) {
	if f := missingField(ev); f != "" {
		return ReasonInvalidEvent, f
	}
	if ev.Type != Authorization && ev.Type != Reversal {
		return ReasonUnknownType, ""
	}
	if ev.Amount <= 0 {
		return ReasonInvalidAmount, ""
	}
	if ev.Amount > effectiveMax(maxAmount) {
		return ReasonAmountOutOfRange, ""
	}
	return ReasonNone, ""
}

// decideAuthorization judges an already validated AUTHORIZATION event.
func decideAuthorization(ev Event, s Snapshot) Decision {
	if s.Tx != nil {
		return reject(ev, ReasonTxAlreadyExists)
	}
	if ev.Amount > s.Balance {
		return reject(ev, ReasonInsufficientFunds)
	}
	// 0 < Amount <= Balance, so Balance - Amount cannot underflow.
	res := baseResult(ev)
	res.Outcome = Applied
	res.Remaining = ev.Amount
	return Decision{
		Result:       res,
		BalanceDelta: -ev.Amount,
		Tx: &Tx{
			TxID:       ev.TxID,
			AccountID:  ev.AccountID,
			Authorized: ev.Amount,
			Status:     TxAuthorized,
		},
	}
}

// decideReversal judges an already validated REVERSAL event.
func decideReversal(ev Event, s Snapshot) Decision {
	if s.Tx == nil {
		return reject(ev, ReasonAuthorizationNotFound)
	}
	if s.Tx.AccountID != ev.AccountID {
		return reject(ev, ReasonAccountMismatch)
	}
	if s.Tx.Status == TxReversed {
		return reject(ev, ReasonTxAlreadyReversed)
	}
	if ev.Amount > s.Tx.Remaining() {
		return reject(ev, ReasonExceedsReversible)
	}
	if s.Balance > math.MaxInt64-ev.Amount {
		return reject(ev, ReasonBalanceOverflow)
	}

	tx := *s.Tx // copy: the snapshot's transaction is never touched
	tx.Reversed += ev.Amount
	remaining := tx.Remaining()
	tx.Status = TxReversed
	if remaining > 0 {
		tx.Status = TxPartiallyReversed
	}

	res := baseResult(ev)
	res.Outcome = Applied
	res.Partial = remaining > 0
	res.Remaining = remaining
	return Decision{Result: res, BalanceDelta: ev.Amount, Tx: &tx}
}

// missingField returns the JSON name of the first required field that is
// absent, or "" when all are present.
func missingField(ev Event) string {
	switch {
	case ev.EventID == "":
		return "event_id"
	case ev.Type == "":
		return "type"
	case ev.AccountID == "":
		return "account_id"
	case ev.TxID == "":
		return "tx_id"
	case ev.TS.IsZero():
		return "ts"
	}
	return ""
}

// sameFingerprint reports whether two events carry the same content. TS is
// informative and deliberately left out.
func sameFingerprint(a, b Event) bool {
	return a.Type == b.Type &&
		a.AccountID == b.AccountID &&
		a.TxID == b.TxID &&
		a.Amount == b.Amount
}

// effectiveMax resolves the per-event cap, falling back to DefaultMaxAmount.
func effectiveMax(max int64) int64 {
	if max <= 0 {
		return DefaultMaxAmount
	}
	return max
}

// baseResult copies the event identifiers into a Result.
func baseResult(ev Event) Result {
	return Result{
		EventID:   ev.EventID,
		TxID:      ev.TxID,
		AccountID: ev.AccountID,
		Type:      ev.Type,
	}
}

// reject builds a Rejected decision that moves nothing.
func reject(ev Event, reason Reason) Decision {
	res := baseResult(ev)
	res.Outcome = Rejected
	res.Reason = reason
	return Decision{Result: res}
}

// State is the in-memory ledger used by ApplyEvents. It is not safe for
// concurrent use.
type State struct {
	balances  map[string]int64
	txs       map[string]Tx
	applied   map[string]AppliedEvent
	maxAmount int64
}

// NewState builds a State from a copy of the initial balances, with the
// per-event cap set to DefaultMaxAmount.
func NewState(initial map[string]int64) *State {
	balances := make(map[string]int64, len(initial))
	for id, balance := range initial {
		balances[id] = balance
	}
	return &State{
		balances:  balances,
		txs:       make(map[string]Tx),
		applied:   make(map[string]AppliedEvent),
		maxAmount: DefaultMaxAmount,
	}
}

// SetMaxAmount changes the per-event cap. A value <= 0 restores DefaultMaxAmount.
func (s *State) SetMaxAmount(max int64) {
	s.maxAmount = effectiveMax(max)
}

// Apply judges one event with Decide and commits the decision when it is
// Applied. Duplicate and Rejected events leave the state untouched.
func (s *State) Apply(ev Event) Result {
	snap := Snapshot{MaxAmount: s.maxAmount}
	snap.Balance, snap.AccountExists = s.balances[ev.AccountID]
	if tx, ok := s.txs[ev.TxID]; ok {
		snap.Tx = &tx
	}
	if prior, ok := s.applied[ev.EventID]; ok {
		snap.Prior = &prior
	}

	d := Decide(ev, snap)
	if d.Result.Outcome == Applied {
		s.balances[ev.AccountID] += d.BalanceDelta
		s.txs[ev.TxID] = *d.Tx
		s.applied[ev.EventID] = AppliedEvent{Event: ev, Result: d.Result}
	}
	return d.Result
}

// Balances returns a copy of the available balance per account.
func (s *State) Balances() map[string]int64 {
	out := make(map[string]int64, len(s.balances))
	for id, balance := range s.balances {
		out[id] = balance
	}
	return out
}

// Tx returns the current state of a transaction, if it exists.
func (s *State) Tx(txID string) (Tx, bool) {
	tx, ok := s.txs[txID]
	return tx, ok
}

// ApplyEvents returns the available balance per account after applying the
// events in arrival order. It never mutates initialBalances, rejected events
// do not stop the batch, and the returned map is always fresh and non-nil.
func ApplyEvents(initialBalances map[string]int64, events []Event) map[string]int64 {
	balances, _ := ApplyEventsDetailed(initialBalances, events)
	return balances
}

// ApplyEventsDetailed is ApplyEvents plus one Result per event, in the same
// order as the input.
func ApplyEventsDetailed(initialBalances map[string]int64, events []Event) (map[string]int64, []Result) {
	state := NewState(initialBalances)
	results := make([]Result, 0, len(events))
	for _, ev := range events {
		results = append(results, state.Apply(ev))
	}
	return state.Balances(), results
}
