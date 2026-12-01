// Package ledger is the pure core: it decides what each processor event does
// to an account's available balance. No I/O, no clock, no logging, no globals.
//
// Business rules are summarised in the README ("Reglas de negocio").
package ledger

import "time"

// DefaultMaxAmount is the business cap per event, in whole Colombian pesos.
const DefaultMaxAmount int64 = 1_000_000_000

// EventType is the kind of notification sent by the card processor.
type EventType string

const (
	Authorization EventType = "AUTHORIZATION"
	Reversal      EventType = "REVERSAL"
)

// Event is one processor notification. Amount is whole COP (no cents), so it
// is an int64 and never a float. Strict wire parsing (rejecting decimals,
// strings, etc.) belongs to the API layer; the core validates the value.
type Event struct {
	EventID   string    `json:"event_id"`
	Type      EventType `json:"type"`
	AccountID string    `json:"account_id"`
	TxID      string    `json:"tx_id"`
	Amount    int64     `json:"amount"`
	TS        time.Time `json:"ts"`
}

// Outcome is the final verdict for one event. The balance moves only on Applied.
type Outcome string

const (
	Applied   Outcome = "APPLIED"
	Duplicate Outcome = "DUPLICATE" // same event_id and same content as an already applied event
	Rejected  Outcome = "REJECTED"
)

// Reason explains a Rejected outcome. Empty for Applied and Duplicate.
type Reason string

const (
	ReasonNone                  Reason = ""
	ReasonInvalidEvent          Reason = "INVALID_EVENT"           // missing required field; Result.Field names it
	ReasonInvalidAmount         Reason = "INVALID_AMOUNT"          // zero or negative
	ReasonAmountOutOfRange      Reason = "AMOUNT_OUT_OF_RANGE"     // above the per-event cap
	ReasonUnknownType           Reason = "UNKNOWN_EVENT_TYPE"      //
	ReasonEventIDConflict       Reason = "EVENT_ID_CONFLICT"       // event_id already applied with different content
	ReasonUnknownAccount        Reason = "UNKNOWN_ACCOUNT"         // accounts are never created by events
	ReasonInsufficientFunds     Reason = "INSUFFICIENT_FUNDS"      // authorization greater than available balance
	ReasonTxAlreadyExists       Reason = "TX_ALREADY_EXISTS"       // second authorization for a tx_id, in any state
	ReasonAuthorizationNotFound Reason = "AUTHORIZATION_NOT_FOUND" // reversal for a tx_id never authorized
	ReasonAccountMismatch       Reason = "ACCOUNT_MISMATCH"        // reversal account differs from the authorization's
	ReasonTxAlreadyReversed     Reason = "TX_ALREADY_REVERSED"     // nothing left to reverse
	ReasonExceedsReversible     Reason = "EXCEEDS_REVERSIBLE"      // reversal greater than what is left to reverse
	ReasonBalanceOverflow       Reason = "BALANCE_OVERFLOW"        // applying would overflow int64
)

// TxStatus is the state of a transaction (see the state machine in the README).
type TxStatus string

const (
	TxAuthorized        TxStatus = "AUTHORIZED"
	TxPartiallyReversed TxStatus = "PARTIALLY_REVERSED"
	TxReversed          TxStatus = "REVERSED" // final
)

// Tx is a purchase identified by a globally unique tx_id.
type Tx struct {
	TxID       string
	AccountID  string
	Authorized int64 // amount discounted by the authorization
	Reversed   int64 // sum of applied reversals; never exceeds Authorized
	Status     TxStatus
}

// Remaining is what can still be reversed.
func (t Tx) Remaining() int64 { return t.Authorized - t.Reversed }

// Result is the per-event answer.
type Result struct {
	EventID   string
	TxID      string
	AccountID string
	Type      EventType
	Outcome   Outcome
	Reason    Reason
	Field     string // set with ReasonInvalidEvent: the offending field's JSON name
	Partial   bool   // applied reversal that left something to reverse
	Remaining int64  // for applied events: tx amount still reversible afterwards
}

// Decision is what Decide computes for one event, without mutating anything.
// The caller commits it atomically (all or nothing): when Result.Outcome is
// Applied, add BalanceDelta to the account balance, store Tx as the new
// transaction state and remember the event_id with its fingerprint and Result.
// For any other outcome nothing must be written to balances or transactions.
type Decision struct {
	Result       Result
	BalanceDelta int64 // negative for an authorization, positive for a reversal, 0 otherwise
	Tx           *Tx   // new transaction state when Applied; nil otherwise
}

// AppliedEvent is what is remembered about an applied event for idempotency.
// Only applied events are remembered: a rejected event is re-evaluated if the
// processor sends it again (e.g. a reversal that arrived before its authorization).
type AppliedEvent struct {
	Event  Event  // content fingerprint: Type, AccountID, TxID, Amount (TS is not part of it)
	Result Result // the Applied result returned the first time
}

// Snapshot is the state Decide needs to judge one event.
type Snapshot struct {
	AccountExists bool
	Balance       int64         // available balance of ev.AccountID; ignored when !AccountExists
	Tx            *Tx           // transaction with ev.TxID, nil if none
	Prior         *AppliedEvent // already applied event with the same EventID, nil if none
	MaxAmount     int64         // per-event cap; <= 0 means DefaultMaxAmount
}

// Contract implemented in ledger.go:
//
//	// Decide is the single source of truth for the rules. Pure function.
//	// Checks, in this order:
//	//  1. required fields (event_id, type, account_id, tx_id, ts non-zero) -> INVALID_EVENT + Field
//	//  2. type known                                  -> UNKNOWN_EVENT_TYPE
//	//  3. amount > 0                                  -> INVALID_AMOUNT
//	//  4. amount <= cap                               -> AMOUNT_OUT_OF_RANGE
//	//  5. Prior != nil: same fingerprint -> Duplicate (copy of the first Result with Outcome=Duplicate);
//	//                   different        -> EVENT_ID_CONFLICT
//	//  6. account exists                              -> UNKNOWN_ACCOUNT
//	//  7. AUTHORIZATION: Tx != nil -> TX_ALREADY_EXISTS; amount > balance -> INSUFFICIENT_FUNDS;
//	//     else Applied, delta = -amount, Tx{Authorized: amount, Status: AUTHORIZED}, Remaining = amount
//	//  8. REVERSAL: Tx == nil -> AUTHORIZATION_NOT_FOUND; other account -> ACCOUNT_MISMATCH;
//	//     Status REVERSED -> TX_ALREADY_REVERSED; amount > Remaining -> EXCEEDS_REVERSIBLE;
//	//     balance+amount overflows -> BALANCE_OVERFLOW;
//	//     else Applied, delta = +amount, Reversed += amount, Status PARTIALLY_REVERSED or REVERSED,
//	//     Partial = remaining > 0, Remaining = what is left
//	func Decide(ev Event, s Snapshot) Decision
//
//	// State is the in-memory state used by ApplyEvents (not safe for concurrent use).
//	type State struct { ... }
//	func NewState(initial map[string]int64) *State      // copies initial; MaxAmount = DefaultMaxAmount
//	func (s *State) SetMaxAmount(max int64)
//	func (s *State) Apply(ev Event) Result              // Decide + commit when Applied
//	func (s *State) Balances() map[string]int64         // copy
//	func (s *State) Tx(txID string) (Tx, bool)
//
//	// ApplyEvents returns the available balance per account after applying the
//	// events in arrival order. Never mutates initialBalances. Invalid or rejected
//	// events do not stop the batch. Nil/empty inputs return a copy of the initial balances.
//	func ApplyEvents(initialBalances map[string]int64, events []Event) map[string]int64
//	func ApplyEventsDetailed(initialBalances map[string]int64, events []Event) (map[string]int64, []Result)
