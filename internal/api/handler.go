// Package api is the HTTP layer: strict parsing, reception-time validation
// and read endpoints. Balances are only ever moved by the worker.
package api

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"saldo-tarjetas/internal/obs"
	"saldo-tarjetas/internal/store"
)

// MaxBodyBytes is the largest accepted POST /events body.
const MaxBodyBytes = 64 << 10

// pingTimeout bounds the health check so a hung store answers 503 quickly.
const pingTimeout = 2 * time.Second

// Error codes that do not come from the ledger's reason catalogue.
const (
	codeInvalidFormat   = "INVALID_FORMAT"
	codeEventIDConflict = "EVENT_ID_CONFLICT"
	codeEventNotFound   = "EVENT_NOT_FOUND"
	codeAccountNotFound = "ACCOUNT_NOT_FOUND"
	codeUnavailable     = "UNAVAILABLE"
	codeInternal        = "INTERNAL"
)

type handler struct {
	st        store.Store
	notify    func()
	logger    *slog.Logger
	maxAmount int64
}

// NewHandler builds the service routes. notify is called after an event is
// stored so the worker wakes up; it must not block. A nil notify is allowed.
func NewHandler(st store.Store, notify func(), logger *slog.Logger, maxAmount int64) http.Handler {
	if logger == nil {
		logger = slog.Default()
	}
	if notify == nil {
		notify = func() {}
	}
	h := &handler{st: st, notify: notify, logger: logger, maxAmount: maxAmount}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /events", h.postEvent)
	mux.HandleFunc("GET /events/{event_id}", h.getEvent)
	mux.HandleFunc("GET /accounts/{account_id}/balance", h.getBalance)
	mux.HandleFunc("GET /healthz", h.healthz)
	return withObservability(logger, mux)
}

// log writes one structured line for a step of this request.
func (h *handler) log(ctx context.Context, level slog.Level, step string, attrs ...slog.Attr) {
	obs.Log(ctx, h.logger, level, step, attrs...)
}

// unavailable answers 503 for store failures: our fault, safe to retry.
func (h *handler) unavailable(w http.ResponseWriter, r *http.Request, err error, attrs ...slog.Attr) {
	h.log(r.Context(), slog.LevelError, obs.StepFailed,
		append(attrs, slog.String(obs.KeyOutcome, codeUnavailable), obs.Err(err))...)
	w.Header().Set("Retry-After", "1")
	writeJSON(w, http.StatusServiceUnavailable, errorBody{Error: codeUnavailable, Retryable: true})
}

func (h *handler) healthz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), pingTimeout)
	defer cancel()
	if err := h.st.Ping(ctx); err != nil {
		h.unavailable(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}
