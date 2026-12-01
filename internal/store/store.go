// Package store defines how the service persists balances, transactions and
// events. Implementations: memory (tests) and postgres (the real service).
package store

import (
	"context"
	"errors"
	"time"

	"saldo-tarjetas/internal/ledger"
)

// EventStatus is the processing state of a received notification.
type EventStatus string

const (
	StatusReceived EventStatus = "RECEIVED" // stored before the 204, waiting for the worker
	StatusApplied  EventStatus = "APPLIED"  // balance moved; final
	StatusRejected EventStatus = "REJECTED" // business rejection; re-evaluated if the event is sent again
	StatusFailed   EventStatus = "FAILED"   // our fault after retries; re-evaluated if the event is sent again
)

// EventRecord is the stored notification plus its processing result.
type EventRecord struct {
	Seq         int64 // arrival order; the worker processes ascending Seq
	Event       ledger.Event
	Status      EventStatus
	Reason      ledger.Reason
	Field       string
	Partial     bool
	Remaining   int64
	ReceivedAt  time.Time
	ProcessedAt time.Time // zero while RECEIVED
}

// AcceptOutcome tells the API what happened when storing an incoming event.
type AcceptOutcome string

const (
	// AcceptedNew: first time this event_id is seen; stored as RECEIVED.
	AcceptedNew AcceptOutcome = "NEW"
	// AcceptedDuplicate: same event_id and same content, already RECEIVED or
	// APPLIED. Nothing is written; the balance cannot move twice.
	AcceptedDuplicate AcceptOutcome = "DUPLICATE"
	// AcceptedRetry: same event_id whose previous attempt ended REJECTED or
	// FAILED. Stored content is replaced by the incoming one, status goes back
	// to RECEIVED with a new Seq, so it is evaluated again (rejections are not
	// remembered).
	AcceptedRetry AcceptOutcome = "RETRY"
)

var (
	// ErrEventIDConflict: event_id already RECEIVED or APPLIED with different
	// content (type, account, tx_id or amount). Nothing is written.
	ErrEventIDConflict = errors.New("event_id reused with different content")
	// ErrEventNotFound is returned by Process and MarkFailed for unknown ids.
	ErrEventNotFound = errors.New("event not found")
	// ErrNotPending is returned by Process when the event is not RECEIVED
	// (e.g. another worker already finished it). Not a failure.
	ErrNotPending = errors.New("event is not pending")
)

// Store is safe for concurrent use.
type Store interface {
	// Accept durably stores the event before the API answers 204.
	Accept(ctx context.Context, ev ledger.Event) (AcceptOutcome, error)

	// Process evaluates one RECEIVED event and commits the outcome as a single
	// all-or-nothing unit: lock the account, load the transaction, call
	// ledger.Decide, then write balance + transaction + event status together.
	// A business rejection is a successful Process (status REJECTED, nil error).
	// On error nothing is written and the event stays RECEIVED.
	Process(ctx context.Context, eventID string, maxAmount int64) (ledger.Result, error)

	// MarkFailed moves a RECEIVED event to FAILED after retries were exhausted.
	MarkFailed(ctx context.Context, eventID string) error

	// PendingEventIDs returns RECEIVED events in arrival order (ascending Seq).
	PendingEventIDs(ctx context.Context, limit int) ([]string, error)

	// GetEvent returns the record for an event_id; ok is false if unknown.
	GetEvent(ctx context.Context, eventID string) (rec EventRecord, ok bool, err error)

	// Balance returns the available balance of an account; ok is false if unknown.
	Balance(ctx context.Context, accountID string) (balance int64, ok bool, err error)

	// Ping checks the store is reachable (health endpoint).
	Ping(ctx context.Context) error

	Close()
}
