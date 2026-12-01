// Package obs holds the shared logging vocabulary: step names, attribute keys
// and helpers. Only identifiers are ever logged; amounts, balances, remaining
// amounts, raw bodies and connection strings must never reach a log line.
package obs

import (
	"context"
	"log/slog"

	"saldo-tarjetas/internal/ledger"
)

// Steps of an event's life. Every log line carries exactly one of them.
const (
	StepReceived  = "received"  // well-formed JSON arrived at the API
	StepInvalid   = "invalid"   // refused at reception (400/413/422)
	StepAccepted  = "accepted"  // stored as RECEIVED (new or retry)
	StepDuplicate = "duplicate" // same event_id and content; nothing written
	StepConflict  = "conflict"  // event_id reused with different content
	StepApplied   = "applied"   // balance moved
	StepRejected  = "rejected"  // business rejection
	StepRetry     = "retry"     // processing attempt failed; will try again
	StepFailed    = "failed"    // our fault: store error or retries exhausted
	StepSkipped   = "skipped"   // nothing to do (already processed elsewhere)
	StepRequest   = "request"   // one line per HTTP request
	StepPanic     = "panic"     // recovered panic
	StepWorker    = "worker"    // worker lifecycle and polling
	StepServer    = "server"    // process lifecycle
)

// Attribute keys shared by the API and the worker.
const (
	KeyStep      = "step"
	KeyRequestID = "request_id"
	KeyEventID   = "event_id"
	KeyTxID      = "tx_id"
	KeyAccountID = "account_id"
	KeyType      = "type"
	KeyOutcome   = "outcome"
	KeyReason    = "reason"
	KeyField     = "field"
	KeyAttempt   = "attempt"
	KeyDuration  = "duration_ms"
	KeyStatus    = "status"
	KeyError     = "error"
)

type ctxKey struct{}

// WithRequestID returns a context carrying the request id.
func WithRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, ctxKey{}, id)
}

// RequestID returns the request id stored in ctx, or "".
func RequestID(ctx context.Context) string {
	id, _ := ctx.Value(ctxKey{}).(string)
	return id
}

// Step builds the mandatory step attribute.
func Step(step string) slog.Attr { return slog.String(KeyStep, step) }

// Err builds the error attribute from the error text.
func Err(err error) slog.Attr { return slog.String(KeyError, err.Error()) }

// EventAttrs returns the identifiers of an event. Empty ones are omitted and
// the amount is deliberately left out.
func EventAttrs(ev ledger.Event) []slog.Attr {
	return idAttrs(ev.EventID, ev.TxID, ev.AccountID, string(ev.Type))
}

// ResultAttrs returns the identifiers and verdict of a processed event.
// Remaining is deliberately left out.
func ResultAttrs(res ledger.Result) []slog.Attr {
	attrs := idAttrs(res.EventID, res.TxID, res.AccountID, string(res.Type))
	attrs = append(attrs, slog.String(KeyOutcome, string(res.Outcome)))
	if res.Reason != ledger.ReasonNone {
		attrs = append(attrs, slog.String(KeyReason, string(res.Reason)))
	}
	if res.Field != "" {
		attrs = append(attrs, slog.String(KeyField, res.Field))
	}
	return attrs
}

// Log writes one line for a step. The request id is added when ctx has one.
func Log(ctx context.Context, logger *slog.Logger, level slog.Level, step string, attrs ...slog.Attr) {
	all := make([]slog.Attr, 0, len(attrs)+2)
	all = append(all, Step(step))
	if id := RequestID(ctx); id != "" {
		all = append(all, slog.String(KeyRequestID, id))
	}
	all = append(all, attrs...)
	logger.LogAttrs(ctx, level, step, all...)
}

func idAttrs(eventID, txID, accountID, typ string) []slog.Attr {
	attrs := make([]slog.Attr, 0, 7)
	for _, kv := range [...][2]string{
		{KeyEventID, eventID},
		{KeyTxID, txID},
		{KeyAccountID, accountID},
		{KeyType, typ},
	} {
		if kv[1] != "" {
			attrs = append(attrs, slog.String(kv[0], kv[1]))
		}
	}
	return attrs
}
