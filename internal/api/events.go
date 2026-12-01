package api

import (
	"errors"
	"log/slog"
	"net/http"

	"saldo-tarjetas/internal/ledger"
	"saldo-tarjetas/internal/obs"
	"saldo-tarjetas/internal/store"
)

// postEvent receives one processor event. It only stores it: 204 means
// "durably received", not "applied". The verdict is read with GET /events/{id}.
func (h *handler) postEvent(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	r.Body = http.MaxBytesReader(w, r.Body, MaxBodyBytes)

	ev, derr := decodeEvent(r.Body)
	if derr != nil {
		h.log(ctx, slog.LevelWarn, obs.StepInvalid, append(obs.EventAttrs(ev),
			slog.String(obs.KeyReason, derr.code),
			slog.String(obs.KeyField, derr.field))...)
		writeError(w, derr.status, derr.code, derr.field)
		return
	}
	ids := obs.EventAttrs(ev)
	h.log(ctx, slog.LevelInfo, obs.StepReceived, ids...)

	if reason, field := ledger.Validate(ev, h.maxAmount); reason != ledger.ReasonNone {
		attrs := append(ids, slog.String(obs.KeyReason, string(reason)))
		if field != "" {
			attrs = append(attrs, slog.String(obs.KeyField, field))
		}
		h.log(ctx, slog.LevelWarn, obs.StepInvalid, attrs...)
		writeError(w, http.StatusUnprocessableEntity, string(reason), field)
		return
	}

	outcome, err := h.st.Accept(ctx, ev)
	switch {
	case errors.Is(err, store.ErrEventIDConflict):
		h.log(ctx, slog.LevelWarn, obs.StepConflict,
			append(ids, slog.String(obs.KeyReason, codeEventIDConflict))...)
		writeError(w, http.StatusConflict, codeEventIDConflict, "")
		return
	case err != nil:
		h.unavailable(w, r, err, ids...)
		return
	}

	withOutcome := append(ids, slog.String(obs.KeyOutcome, string(outcome)))
	if outcome == store.AcceptedDuplicate {
		h.log(ctx, slog.LevelInfo, obs.StepDuplicate, withOutcome...)
	} else {
		h.log(ctx, slog.LevelInfo, obs.StepAccepted, withOutcome...)
		h.notify()
	}
	w.WriteHeader(http.StatusNoContent)
}

// eventView is the GET /events/{event_id} body. Amounts are not echoed;
// partial and remaining only exist for applied events.
type eventView struct {
	EventID   string `json:"event_id"`
	TxID      string `json:"tx_id"`
	AccountID string `json:"account_id"`
	Type      string `json:"type"`
	Status    string `json:"status"`
	Reason    string `json:"reason,omitempty"`
	Field     string `json:"field,omitempty"`
	Partial   *bool  `json:"partial,omitempty"`
	Remaining *int64 `json:"remaining,omitempty"`
	Retryable bool   `json:"retryable"`
}

func newEventView(rec store.EventRecord) eventView {
	v := eventView{
		EventID:   rec.Event.EventID,
		TxID:      rec.Event.TxID,
		AccountID: rec.Event.AccountID,
		Type:      string(rec.Event.Type),
		Status:    string(rec.Status),
		Reason:    string(rec.Reason),
		Field:     rec.Field,
		Retryable: retryable(rec),
	}
	if rec.Status == store.StatusApplied {
		v.Partial, v.Remaining = &rec.Partial, &rec.Remaining
	}
	return v
}

// retryable tells the processor whether sending the same event again can end
// differently: our own failures, and a reversal that outran its authorization.
func retryable(rec store.EventRecord) bool {
	switch rec.Status {
	case store.StatusFailed:
		return true
	case store.StatusRejected:
		return rec.Reason == ledger.ReasonAuthorizationNotFound
	}
	return false
}

func (h *handler) getEvent(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("event_id")
	rec, ok, err := h.st.GetEvent(r.Context(), id)
	if err != nil {
		h.unavailable(w, r, err, slog.String(obs.KeyEventID, id))
		return
	}
	if !ok {
		writeError(w, http.StatusNotFound, codeEventNotFound, "")
		return
	}
	writeJSON(w, http.StatusOK, newEventView(rec))
}
