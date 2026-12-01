// Package worker applies accepted events to the ledger in the background,
// one at a time and in arrival order.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"saldo-tarjetas/internal/ledger"
	"saldo-tarjetas/internal/obs"
	"saldo-tarjetas/internal/store"
)

// Options tunes the worker. Zero values fall back to the defaults.
type Options struct {
	MaxAmount    int64                           // per-event cap handed to the store; <= 0 means the ledger default
	EventTimeout time.Duration                   // budget for one store call (default 5s)
	MaxAttempts  int                             // tries per event before FAILED (default 3)
	Backoff      func(attempt int) time.Duration // wait after failed attempt n, 1-based (default 100ms, 200ms, 400ms...)
	PollInterval time.Duration                   // safety-net poll when nobody calls Notify (default 1s)
	BatchSize    int                             // pending ids fetched per query (default 100)
	Now          func() time.Time                // clock used for duration_ms (default time.Now)
}

// DefaultBackoff is exponential: 100ms, 200ms, 400ms... capped at 5s.
func DefaultBackoff(attempt int) time.Duration {
	const base, limit = 100 * time.Millisecond, 5 * time.Second
	if attempt < 1 {
		attempt = 1
	}
	if attempt > 7 {
		return limit
	}
	return min(base<<(attempt-1), limit)
}

func (o Options) withDefaults() Options {
	if o.EventTimeout <= 0 {
		o.EventTimeout = 5 * time.Second
	}
	if o.MaxAttempts <= 0 {
		o.MaxAttempts = 3
	}
	if o.Backoff == nil {
		o.Backoff = DefaultBackoff
	}
	if o.PollInterval <= 0 {
		o.PollInterval = time.Second
	}
	if o.BatchSize <= 0 {
		o.BatchSize = 100
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	return o
}

// Worker is the single goroutine that processes RECEIVED events. Being alone
// is what guarantees arrival order.
type Worker struct {
	st     store.Store
	logger *slog.Logger
	opts   Options
	wake   chan struct{}
	done   chan struct{}
}

// New builds a Worker. Call Run exactly once.
func New(st store.Store, logger *slog.Logger, opts Options) *Worker {
	if logger == nil {
		logger = slog.Default()
	}
	return &Worker{
		st:     st,
		logger: logger,
		opts:   opts.withDefaults(),
		wake:   make(chan struct{}, 1),
		done:   make(chan struct{}),
	}
}

// Notify wakes the worker up without ever blocking the caller. Several calls
// while the worker is busy collapse into one wake-up.
func (w *Worker) Notify() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// Done is closed when Run returns.
func (w *Worker) Done() <-chan struct{} { return w.done }

// Run processes pending events until ctx is cancelled. It drains on start
// (resuming events left RECEIVED by a previous crash), on every Notify and on
// every poll tick. The event in flight at shutdown is allowed to finish.
func (w *Worker) Run(ctx context.Context) {
	defer close(w.done)
	obs.Log(ctx, w.logger, slog.LevelInfo, obs.StepWorker, slog.String(obs.KeyOutcome, "started"))
	defer obs.Log(ctx, w.logger, slog.LevelInfo, obs.StepWorker, slog.String(obs.KeyOutcome, "stopped"))

	ticker := time.NewTicker(w.opts.PollInterval)
	defer ticker.Stop()
	for {
		w.drain(ctx)
		select {
		case <-ctx.Done():
			return
		case <-w.wake:
		case <-ticker.C:
		}
	}
}

// drain processes pending events batch by batch until none is left. It gives
// up until the next wake-up when the store is failing, so a broken store never
// turns into a hot loop.
func (w *Worker) drain(ctx context.Context) {
	for ctx.Err() == nil {
		ids, err := w.pending(ctx)
		if err != nil {
			if ctx.Err() == nil {
				obs.Log(ctx, w.logger, slog.LevelError, obs.StepWorker,
					slog.String(obs.KeyOutcome, "pending_query_failed"), obs.Err(err))
			}
			return
		}
		if len(ids) == 0 {
			return
		}
		for _, id := range ids {
			if ctx.Err() != nil {
				return
			}
			if !w.handle(ctx, id) {
				return
			}
		}
	}
}

func (w *Worker) pending(ctx context.Context) ([]string, error) {
	qctx, cancel := context.WithTimeout(ctx, w.opts.EventTimeout)
	defer cancel()
	return w.st.PendingEventIDs(qctx, w.opts.BatchSize)
}

// handle takes one event to a final state, retrying store errors with backoff.
// It reports false when the event could not leave RECEIVED (shutdown during a
// backoff, or the store is down); the event is then picked up again later.
func (w *Worker) handle(ctx context.Context, eventID string) bool {
	start := w.opts.Now()
	var lastErr error
	for attempt := 1; attempt <= w.opts.MaxAttempts; attempt++ {
		res, err := w.process(ctx, eventID)
		if err == nil {
			w.logResult(ctx, res, eventID, attempt, start)
			return true
		}
		if errors.Is(err, store.ErrNotPending) || errors.Is(err, store.ErrEventNotFound) {
			obs.Log(ctx, w.logger, slog.LevelDebug, obs.StepSkipped,
				slog.String(obs.KeyEventID, eventID), obs.Err(err))
			return true
		}
		lastErr = err
		if attempt == w.opts.MaxAttempts {
			break
		}
		obs.Log(ctx, w.logger, slog.LevelWarn, obs.StepRetry,
			slog.String(obs.KeyEventID, eventID),
			slog.Int(obs.KeyAttempt, attempt),
			obs.Err(err))
		if !sleep(ctx, w.opts.Backoff(attempt)) {
			return false // shutting down: the event stays RECEIVED and is resumed on next start
		}
	}
	return w.fail(ctx, eventID, lastErr, start)
}

// process runs one attempt. Its context is detached from ctx's cancellation so
// that a shutdown lets the in-flight event finish, bounded by EventTimeout.
// A panic is turned into an error: one bad event never kills the worker.
func (w *Worker) process(ctx context.Context, eventID string) (res ledger.Result, err error) {
	evCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.opts.EventTimeout)
	defer cancel()
	defer func() {
		if r := recover(); r != nil {
			obs.Log(ctx, w.logger, slog.LevelError, obs.StepPanic,
				slog.String(obs.KeyEventID, eventID),
				slog.String(obs.KeyError, fmt.Sprint(r)))
			err = fmt.Errorf("panic while processing event: %v", r)
		}
	}()
	return w.st.Process(evCtx, eventID, w.opts.MaxAmount)
}

// fail marks the event FAILED once the attempts are exhausted.
func (w *Worker) fail(ctx context.Context, eventID string, cause error, start time.Time) bool {
	err := w.markFailed(ctx, eventID)
	if errors.Is(err, store.ErrNotPending) || errors.Is(err, store.ErrEventNotFound) {
		err = nil // someone else already finished it
	}
	attrs := []slog.Attr{
		slog.String(obs.KeyEventID, eventID),
		slog.Int(obs.KeyAttempt, w.opts.MaxAttempts),
		slog.Int64(obs.KeyDuration, w.since(start)),
		obs.Err(cause),
	}
	if err != nil {
		attrs = append(attrs, slog.String(obs.KeyOutcome, "mark_failed_error"),
			slog.String("mark_failed_error", err.Error()))
		obs.Log(ctx, w.logger, slog.LevelError, obs.StepFailed, attrs...)
		return false
	}
	attrs = append(attrs, slog.String(obs.KeyOutcome, string(store.StatusFailed)))
	obs.Log(ctx, w.logger, slog.LevelError, obs.StepFailed, attrs...)
	return true
}

func (w *Worker) markFailed(ctx context.Context, eventID string) (err error) {
	mctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.opts.EventTimeout)
	defer cancel()
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic while marking event failed: %v", r)
		}
	}()
	return w.st.MarkFailed(mctx, eventID)
}

func (w *Worker) logResult(ctx context.Context, res ledger.Result, eventID string, attempt int, start time.Time) {
	if res.EventID == "" {
		res.EventID = eventID
	}
	step, level := obs.StepApplied, slog.LevelInfo
	switch res.Outcome {
	case ledger.Rejected:
		step, level = obs.StepRejected, slog.LevelWarn
	case ledger.Duplicate:
		step = obs.StepDuplicate
	}
	attrs := append(obs.ResultAttrs(res),
		slog.Int(obs.KeyAttempt, attempt),
		slog.Int64(obs.KeyDuration, w.since(start)))
	obs.Log(ctx, w.logger, level, step, attrs...)
}

func (w *Worker) since(start time.Time) int64 {
	return w.opts.Now().Sub(start).Milliseconds()
}

// sleep waits for d or until ctx is cancelled; it reports whether the full
// wait happened.
func sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}
