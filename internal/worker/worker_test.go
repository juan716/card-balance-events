package worker_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"saldo-tarjetas/internal/ledger"
	"saldo-tarjetas/internal/store"
	"saldo-tarjetas/internal/store/memory"
	"saldo-tarjetas/internal/worker"
)

const (
	seedA1 int64 = 200000
	seedA2 int64 = 50000

	waitDeadline = 5 * time.Second
	// neverPoll makes the safety-net ticker irrelevant, so a test proves that
	// the start-up drain or Notify did the work.
	neverPoll = time.Hour
)

var t0 = time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)

var errDB = errors.New("db down")

// ---- helpers ---------------------------------------------------------------

func newStore() *memory.Store {
	return memory.New(map[string]int64{"A1": seedA1, "A2": seedA2})
}

func auth(id, account, tx string, amount int64) ledger.Event {
	return ledger.Event{EventID: id, Type: ledger.Authorization, AccountID: account, TxID: tx, Amount: amount, TS: t0}
}

func reversal(id, account, tx string, amount int64) ledger.Event {
	return ledger.Event{EventID: id, Type: ledger.Reversal, AccountID: account, TxID: tx, Amount: amount, TS: t0}
}

func opts(poll time.Duration) worker.Options {
	return worker.Options{
		MaxAttempts:  3,
		Backoff:      func(int) time.Duration { return 0 },
		PollInterval: poll,
	}
}

// start runs the worker in a goroutine and stops it when the test ends.
func start(t *testing.T, st store.Store, o worker.Options) (*worker.Worker, context.CancelFunc) {
	t.Helper()
	w := worker.New(st, slog.New(slog.DiscardHandler), o)
	ctx, cancel := context.WithCancel(context.Background())
	go w.Run(ctx)
	t.Cleanup(func() {
		cancel()
		waitClosed(t, w.Done(), "worker Done after cancel")
	})
	return w, cancel
}

// silenceDefaultLogger keeps tests that exercise the nil-logger fallback from
// writing to stderr.
func silenceDefaultLogger(t *testing.T) {
	t.Helper()
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.DiscardHandler))
	t.Cleanup(func() { slog.SetDefault(prev) })
}

// waitFor polls cond until it is true or the deadline expires.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(waitDeadline)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func waitClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(waitDeadline):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func accept(t *testing.T, st store.Store, ev ledger.Event) store.AcceptOutcome {
	t.Helper()
	out, err := st.Accept(context.Background(), ev)
	if err != nil {
		t.Fatalf("Accept(%s): %v", ev.EventID, err)
	}
	return out
}

func record(t *testing.T, st store.Store, id string) store.EventRecord {
	t.Helper()
	rec, ok, err := st.GetEvent(context.Background(), id)
	if err != nil || !ok {
		t.Fatalf("GetEvent(%s) = ok %v, err %v", id, ok, err)
	}
	return rec
}

func waitStatus(t *testing.T, st store.Store, id string, want store.EventStatus) store.EventRecord {
	t.Helper()
	waitFor(t, fmt.Sprintf("event %s to be %s", id, want), func() bool {
		rec, ok, err := st.GetEvent(context.Background(), id)
		return err == nil && ok && rec.Status == want
	})
	return record(t, st, id)
}

func assertBalances(t *testing.T, st store.Store, a1, a2 int64) {
	t.Helper()
	for account, want := range map[string]int64{"A1": a1, "A2": a2} {
		got, ok, err := st.Balance(context.Background(), account)
		if err != nil || !ok {
			t.Fatalf("Balance(%s) = ok %v, err %v", account, ok, err)
		}
		if got != want {
			t.Errorf("balance %s = %d, want %d", account, got, want)
		}
	}
}

// hookStore wraps a store and lets a test intercept the worker-facing calls.
type hookStore struct {
	store.Store
	process    func(ctx context.Context, id string, max int64) (ledger.Result, error)
	pending    func(ctx context.Context, limit int) ([]string, error)
	markFailed func(ctx context.Context, id string) error
}

func (h *hookStore) Process(ctx context.Context, id string, max int64) (ledger.Result, error) {
	if h.process != nil {
		return h.process(ctx, id, max)
	}
	return h.Store.Process(ctx, id, max)
}

func (h *hookStore) PendingEventIDs(ctx context.Context, limit int) ([]string, error) {
	if h.pending != nil {
		return h.pending(ctx, limit)
	}
	return h.Store.PendingEventIDs(ctx, limit)
}

func (h *hookStore) MarkFailed(ctx context.Context, id string) error {
	if h.markFailed != nil {
		return h.markFailed(ctx, id)
	}
	return h.Store.MarkFailed(ctx, id)
}

// ---- happy path and ordering ----------------------------------------------

func TestWorker_StatementExample(t *testing.T) {
	st := newStore()
	w, _ := start(t, st, opts(neverPoll))

	accept(t, st, auth("e1", "A1", "t1", 100000))
	accept(t, st, auth("e2", "A1", "t2", 50000))
	accept(t, st, reversal("e3", "A1", "t2", 50000))
	w.Notify()

	for _, id := range []string{"e1", "e2", "e3"} {
		waitStatus(t, st, id, store.StatusApplied)
	}
	assertBalances(t, st, 100000, 50000)

	if rec := record(t, st, "e3"); rec.Partial || rec.Remaining != 0 {
		t.Errorf("e3 partial=%v remaining=%d, want full reversal", rec.Partial, rec.Remaining)
	}
}

func TestWorker_ArrivalOrder_AuthorizationThenReversal(t *testing.T) {
	st := newStore()
	// Both are pending before the worker starts: only arrival order can make
	// the reversal find its authorization.
	accept(t, st, auth("a1", "A1", "t1", 80000))
	accept(t, st, reversal("r1", "A1", "t1", 80000))
	start(t, st, opts(neverPoll))

	a := waitStatus(t, st, "a1", store.StatusApplied)
	r := waitStatus(t, st, "r1", store.StatusApplied)
	if !a.ProcessedAt.Before(r.ProcessedAt) && !a.ProcessedAt.Equal(r.ProcessedAt) {
		t.Errorf("authorization processed at %v after reversal at %v", a.ProcessedAt, r.ProcessedAt)
	}
	assertBalances(t, st, seedA1, seedA2)
}

func TestWorker_ArrivalOrder_ManyEventsAcrossBatches(t *testing.T) {
	st := newStore()
	var order []string
	var mu sync.Mutex
	hs := &hookStore{Store: st}
	hs.process = func(ctx context.Context, id string, max int64) (ledger.Result, error) {
		mu.Lock()
		order = append(order, id)
		mu.Unlock()
		return st.Process(ctx, id, max)
	}

	const n = 25
	var want []string
	for i := range n {
		id := fmt.Sprintf("e%02d", i)
		want = append(want, id)
		accept(t, st, auth(id, "A1", fmt.Sprintf("t%02d", i), 1000))
	}
	o := opts(neverPoll)
	o.BatchSize = 4 // forces several pending queries in one drain
	start(t, hs, o)

	waitStatus(t, st, want[n-1], store.StatusApplied)
	mu.Lock()
	defer mu.Unlock()
	if fmt.Sprint(order) != fmt.Sprint(want) {
		t.Errorf("processing order = %v, want %v", order, want)
	}
	assertBalances(t, st, seedA1-n*1000, seedA2)
}

func TestWorker_ReversalBeforeAuthorization_RejectedThenAppliedOnRetry(t *testing.T) {
	st := newStore()
	w, _ := start(t, st, opts(neverPoll))

	accept(t, st, reversal("r1", "A1", "t1", 30000))
	accept(t, st, auth("a1", "A1", "t1", 80000))
	w.Notify()

	rej := waitStatus(t, st, "r1", store.StatusRejected)
	if rej.Reason != ledger.ReasonAuthorizationNotFound {
		t.Fatalf("reason = %q, want AUTHORIZATION_NOT_FOUND", rej.Reason)
	}
	waitStatus(t, st, "a1", store.StatusApplied)
	assertBalances(t, st, seedA1-80000, seedA2)

	// The processor sends the same reversal again: now it applies.
	if out := accept(t, st, reversal("r1", "A1", "t1", 30000)); out != store.AcceptedRetry {
		t.Fatalf("re-accept outcome = %s, want RETRY", out)
	}
	w.Notify()

	rec := waitStatus(t, st, "r1", store.StatusApplied)
	if rec.Reason != ledger.ReasonNone || !rec.Partial || rec.Remaining != 50000 {
		t.Errorf("record = reason %q partial %v remaining %d, want partial with 50000 left",
			rec.Reason, rec.Partial, rec.Remaining)
	}
	assertBalances(t, st, seedA1-80000+30000, seedA2)
}

func TestWorker_BusinessRejectionsDoNotMoveBalanceNorStopTheQueue(t *testing.T) {
	st := newStore()
	accept(t, st, auth("big", "A2", "t1", seedA2+1))    // INSUFFICIENT_FUNDS
	accept(t, st, auth("ghost", "ZZ", "t2", 1000))      // UNKNOWN_ACCOUNT
	accept(t, st, auth("ok", "A2", "t3", 20000))        // APPLIED
	accept(t, st, auth("again", "A2", "t3", 20000))     // TX_ALREADY_EXISTS
	accept(t, st, reversal("over", "A2", "t3", 20001))  // EXCEEDS_REVERSIBLE
	accept(t, st, reversal("cross", "A1", "t3", 20000)) // ACCOUNT_MISMATCH
	start(t, st, opts(neverPoll))

	want := map[string]ledger.Reason{
		"big":   ledger.ReasonInsufficientFunds,
		"ghost": ledger.ReasonUnknownAccount,
		"again": ledger.ReasonTxAlreadyExists,
		"over":  ledger.ReasonExceedsReversible,
		"cross": ledger.ReasonAccountMismatch,
	}
	for id, reason := range want {
		if rec := waitStatus(t, st, id, store.StatusRejected); rec.Reason != reason {
			t.Errorf("%s reason = %q, want %q", id, rec.Reason, reason)
		}
	}
	waitStatus(t, st, "ok", store.StatusApplied)
	assertBalances(t, st, seedA1, seedA2-20000)
}

func TestWorker_MaxAmountIsHandedToTheStore(t *testing.T) {
	st := newStore()
	accept(t, st, auth("e1", "A1", "t1", 1001))
	accept(t, st, auth("e2", "A1", "t2", 1000))
	o := opts(neverPoll)
	o.MaxAmount = 1000
	start(t, st, o)

	if rec := waitStatus(t, st, "e1", store.StatusRejected); rec.Reason != ledger.ReasonAmountOutOfRange {
		t.Errorf("reason = %q, want AMOUNT_OUT_OF_RANGE", rec.Reason)
	}
	waitStatus(t, st, "e2", store.StatusApplied)
	assertBalances(t, st, seedA1-1000, seedA2)
}

// ---- wake-ups ---------------------------------------------------------------

func TestWorker_CrashRecovery_PendingEventsPickedUpWithoutNotify(t *testing.T) {
	st := newStore()
	// Left RECEIVED by a previous process that died before applying them.
	accept(t, st, auth("e1", "A1", "t1", 100000))
	accept(t, st, auth("e2", "A1", "t2", 50000))
	accept(t, st, reversal("e3", "A1", "t2", 50000))

	start(t, st, opts(neverPoll)) // no Notify, no poll tick: only the start-up drain

	for _, id := range []string{"e1", "e2", "e3"} {
		waitStatus(t, st, id, store.StatusApplied)
	}
	assertBalances(t, st, 100000, 50000)
}

func TestWorker_PollPicksUpEventsWithoutNotify(t *testing.T) {
	st := newStore()
	start(t, st, opts(2*time.Millisecond))

	accept(t, st, auth("first", "A1", "t0", 1000))
	waitStatus(t, st, "first", store.StatusApplied)
	accept(t, st, auth("e1", "A1", "t1", 1000)) // nobody calls Notify
	waitStatus(t, st, "e1", store.StatusApplied)
	assertBalances(t, st, seedA1-2000, seedA2)
}

func TestWorker_NotifyNeverBlocks(t *testing.T) {
	t.Run("worker not running", func(t *testing.T) {
		w := worker.New(newStore(), slog.New(slog.DiscardHandler), opts(neverPoll))
		done := make(chan struct{})
		go func() {
			defer close(done)
			for range 100000 {
				w.Notify()
			}
		}()
		waitClosed(t, done, "100000 Notify calls with nobody listening")
	})

	t.Run("concurrent callers while the worker is busy", func(t *testing.T) {
		st := newStore()
		release := make(chan struct{})
		entered := make(chan struct{})
		var once sync.Once
		hs := &hookStore{Store: st}
		hs.process = func(ctx context.Context, id string, max int64) (ledger.Result, error) {
			once.Do(func() { close(entered) })
			<-release
			return st.Process(ctx, id, max)
		}
		accept(t, st, auth("e1", "A1", "t1", 1000))
		w, _ := start(t, hs, opts(neverPoll))
		waitClosed(t, entered, "worker to be busy")

		done := make(chan struct{})
		go func() {
			defer close(done)
			var wg sync.WaitGroup
			for range 50 {
				wg.Go(func() {
					for range 2000 {
						w.Notify()
					}
				})
			}
			wg.Wait()
		}()
		waitClosed(t, done, "concurrent Notify calls while the worker is busy")

		// Events accepted while busy are not lost: the collapsed wake-up drains them.
		accept(t, st, auth("e2", "A1", "t2", 1000))
		w.Notify()
		close(release)
		waitStatus(t, st, "e1", store.StatusApplied)
		waitStatus(t, st, "e2", store.StatusApplied)
		assertBalances(t, st, seedA1-2000, seedA2)
	})
}

// ---- failures ---------------------------------------------------------------

func TestWorker_TransientFailure_AppliedExactlyOnce(t *testing.T) {
	st := newStore()
	var calls atomic.Int64
	hs := &hookStore{Store: st}
	hs.process = func(ctx context.Context, id string, max int64) (ledger.Result, error) {
		calls.Add(1)
		return st.Process(ctx, id, max)
	}
	var backoffs []int
	var mu sync.Mutex
	o := opts(neverPoll)
	o.Backoff = func(attempt int) time.Duration {
		mu.Lock()
		backoffs = append(backoffs, attempt)
		mu.Unlock()
		return 0
	}

	st.FailNextProcess(2, errDB)
	accept(t, st, auth("e1", "A1", "t1", 60000))
	w, _ := start(t, hs, o)

	waitStatus(t, st, "e1", store.StatusApplied)
	assertBalances(t, st, seedA1-60000, seedA2)
	if got := calls.Load(); got != 3 {
		t.Errorf("Process calls = %d, want 3 (2 failures + 1 success)", got)
	}
	mu.Lock()
	if fmt.Sprint(backoffs) != "[1 2]" {
		t.Errorf("backoff attempts = %v, want [1 2]", backoffs)
	}
	mu.Unlock()

	// Nothing is left pending and nothing is applied a second time.
	accept(t, st, auth("e2", "A1", "t2", 1))
	w.Notify()
	waitStatus(t, st, "e2", store.StatusApplied)
	assertBalances(t, st, seedA1-60001, seedA2)
	if got := calls.Load(); got != 4 {
		t.Errorf("Process calls = %d, want 4", got)
	}
}

func TestWorker_PersistentFailure_FailedThenAppliedOnRetry(t *testing.T) {
	st := newStore()
	var calls atomic.Int64
	hs := &hookStore{Store: st}
	hs.process = func(ctx context.Context, id string, max int64) (ledger.Result, error) {
		calls.Add(1)
		return st.Process(ctx, id, max)
	}

	st.FailNextProcess(10, errDB)
	accept(t, st, auth("e1", "A1", "t1", 60000))
	w, _ := start(t, hs, opts(neverPoll))

	rec := waitStatus(t, st, "e1", store.StatusFailed)
	if rec.ProcessedAt.IsZero() {
		t.Error("ProcessedAt is zero for a FAILED event")
	}
	assertBalances(t, st, seedA1, seedA2)
	if got := calls.Load(); got != 3 {
		t.Errorf("Process calls = %d, want exactly MaxAttempts = 3", got)
	}

	// The store recovers and the processor sends the event again.
	st.FailNextProcess(0, nil)
	if out := accept(t, st, auth("e1", "A1", "t1", 60000)); out != store.AcceptedRetry {
		t.Fatalf("re-accept outcome = %s, want RETRY", out)
	}
	w.Notify()

	waitStatus(t, st, "e1", store.StatusApplied)
	assertBalances(t, st, seedA1-60000, seedA2)
	if got := calls.Load(); got != 4 {
		t.Errorf("Process calls = %d, want 4 (applied once)", got)
	}
}

func TestWorker_FailedEventDoesNotBlockLaterEvents(t *testing.T) {
	st := newStore()
	hs := &hookStore{Store: st}
	hs.process = func(ctx context.Context, id string, max int64) (ledger.Result, error) {
		if id == "bad" {
			return ledger.Result{}, errDB
		}
		return st.Process(ctx, id, max)
	}
	accept(t, st, auth("bad", "A1", "t1", 60000))
	accept(t, st, auth("good", "A1", "t2", 1000))
	start(t, hs, opts(neverPoll))

	waitStatus(t, st, "bad", store.StatusFailed)
	waitStatus(t, st, "good", store.StatusApplied)
	assertBalances(t, st, seedA1-1000, seedA2)
}

func TestWorker_PanicInProcess_DoesNotKillTheWorker(t *testing.T) {
	st := newStore()
	var panics atomic.Int64
	hs := &hookStore{Store: st}
	hs.process = func(ctx context.Context, id string, max int64) (ledger.Result, error) {
		switch id {
		case "always-panics":
			panics.Add(1)
			panic("boom: always")
		case "panics-once":
			if panics.CompareAndSwap(3, 4) {
				panic("boom: once")
			}
		}
		return st.Process(ctx, id, max)
	}

	accept(t, st, auth("always-panics", "A1", "t1", 60000))
	accept(t, st, auth("panics-once", "A1", "t2", 7000))
	accept(t, st, auth("after", "A1", "t3", 1000))
	w, _ := start(t, hs, opts(neverPoll))

	waitStatus(t, st, "always-panics", store.StatusFailed)
	waitStatus(t, st, "panics-once", store.StatusApplied)
	waitStatus(t, st, "after", store.StatusApplied)
	assertBalances(t, st, seedA1-8000, seedA2)

	select {
	case <-w.Done():
		t.Fatal("worker stopped after a panic")
	default:
	}

	// Still alive for events that arrive later.
	accept(t, st, auth("later", "A2", "t4", 500))
	w.Notify()
	waitStatus(t, st, "later", store.StatusApplied)
	assertBalances(t, st, seedA1-8000, seedA2-500)
}

func TestWorker_PanicInMarkFailed_DoesNotKillTheWorker(t *testing.T) {
	st := newStore()
	var markCalls atomic.Int64
	hs := &hookStore{Store: st}
	hs.process = func(ctx context.Context, id string, max int64) (ledger.Result, error) {
		if id == "bad" {
			return ledger.Result{}, errDB
		}
		return st.Process(ctx, id, max)
	}
	hs.markFailed = func(ctx context.Context, id string) error {
		if markCalls.Add(1) == 1 {
			panic("boom in MarkFailed")
		}
		return st.MarkFailed(ctx, id)
	}
	accept(t, st, auth("bad", "A1", "t1", 60000))
	w, _ := start(t, hs, opts(2*time.Millisecond))

	// First MarkFailed panics: the event stays RECEIVED and the next poll retries it.
	waitStatus(t, st, "bad", store.StatusFailed)
	if got := markCalls.Load(); got < 2 {
		t.Errorf("MarkFailed calls = %d, want at least 2", got)
	}
	select {
	case <-w.Done():
		t.Fatal("worker stopped after a panic in MarkFailed")
	default:
	}
	assertBalances(t, st, seedA1, seedA2)
}

func TestWorker_PendingQueryFailure_RecoversOnNextWakeUp(t *testing.T) {
	st := newStore()
	var queries atomic.Int64
	hs := &hookStore{Store: st}
	hs.pending = func(ctx context.Context, limit int) ([]string, error) {
		if queries.Add(1) <= 3 {
			return nil, errDB
		}
		return st.PendingEventIDs(ctx, limit)
	}
	accept(t, st, auth("e1", "A1", "t1", 1000))
	start(t, hs, opts(2*time.Millisecond))

	waitStatus(t, st, "e1", store.StatusApplied)
	assertBalances(t, st, seedA1-1000, seedA2)
}

func TestWorker_EventFinishedElsewhereIsSkipped(t *testing.T) {
	st := newStore()
	var calls atomic.Int64
	hs := &hookStore{Store: st}
	// Another instance wins the race: by the time this worker calls Process
	// the event is already APPLIED.
	hs.process = func(ctx context.Context, id string, max int64) (ledger.Result, error) {
		calls.Add(1)
		if id == "e1" {
			if _, err := st.Process(ctx, id, max); err != nil {
				return ledger.Result{}, err
			}
		}
		return st.Process(ctx, id, max) // ErrNotPending for e1
	}
	accept(t, st, auth("e1", "A1", "t1", 1000))
	accept(t, st, auth("e2", "A1", "t2", 1000))
	start(t, hs, opts(neverPoll))

	waitStatus(t, st, "e2", store.StatusApplied)
	if got := record(t, st, "e1").Status; got != store.StatusApplied {
		t.Errorf("e1 status = %s, want APPLIED (ErrNotPending must not mark it FAILED)", got)
	}
	assertBalances(t, st, seedA1-2000, seedA2)
	if got := calls.Load(); got != 2 {
		t.Errorf("Process calls = %d, want 2 (ErrNotPending is not retried)", got)
	}
}

func TestWorker_EventTimeoutBoundsOneAttempt(t *testing.T) {
	st := newStore()
	var calls atomic.Int64
	sawDeadline := make(chan bool, 1)
	hs := &hookStore{Store: st}
	hs.process = func(ctx context.Context, id string, max int64) (ledger.Result, error) {
		if calls.Add(1) == 1 {
			_, has := ctx.Deadline()
			sawDeadline <- has
			<-ctx.Done() // a hung store call: only the per-event timeout frees it
			return ledger.Result{}, ctx.Err()
		}
		return st.Process(ctx, id, max)
	}
	accept(t, st, auth("e1", "A1", "t1", 1000))
	o := opts(neverPoll)
	o.EventTimeout = 20 * time.Millisecond
	start(t, hs, o)

	select {
	case has := <-sawDeadline:
		if !has {
			t.Error("Process context has no deadline")
		}
	case <-time.After(waitDeadline):
		t.Fatal("Process never called")
	}
	waitStatus(t, st, "e1", store.StatusApplied)
	assertBalances(t, st, seedA1-1000, seedA2)
}

// ---- shutdown ---------------------------------------------------------------

func TestWorker_Shutdown_RunReturnsAndDoneCloses(t *testing.T) {
	st := newStore()
	w := worker.New(st, slog.New(slog.DiscardHandler), opts(neverPoll))
	ctx, cancel := context.WithCancel(context.Background())
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		w.Run(ctx)
	}()

	accept(t, st, auth("e1", "A1", "t1", 1000))
	w.Notify()
	waitStatus(t, st, "e1", store.StatusApplied)

	select {
	case <-w.Done():
		t.Fatal("Done closed before the context was cancelled")
	default:
	}
	cancel()
	waitClosed(t, returned, "Run to return")
	waitClosed(t, w.Done(), "Done to close")
}

func TestWorker_Shutdown_AlreadyCancelledContext(t *testing.T) {
	st := newStore()
	accept(t, st, auth("e1", "A1", "t1", 1000))
	w := worker.New(st, slog.New(slog.DiscardHandler), opts(neverPoll))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	go w.Run(ctx)
	waitClosed(t, w.Done(), "Done to close")

	// Nothing was half-done: the event waits for the next start.
	if got := record(t, st, "e1").Status; got != store.StatusReceived {
		t.Errorf("status = %s, want RECEIVED", got)
	}
	assertBalances(t, st, seedA1, seedA2)
}

func TestWorker_Shutdown_InFlightProcessFinishesBeforeDone(t *testing.T) {
	st := newStore()
	entered := make(chan struct{})
	release := make(chan struct{})
	ctxErrAfterCancel := make(chan error, 16)
	var once sync.Once
	hs := &hookStore{Store: st}
	hs.process = func(ctx context.Context, id string, max int64) (ledger.Result, error) {
		once.Do(func() { close(entered) })
		<-release
		ctxErrAfterCancel <- ctx.Err()
		return st.Process(ctx, id, max)
	}

	accept(t, st, auth("e1", "A1", "t1", 60000))
	accept(t, st, auth("e2", "A1", "t2", 1000)) // must NOT be started after the cancel
	w := worker.New(hs, slog.New(slog.DiscardHandler), opts(neverPoll))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go w.Run(ctx)

	waitClosed(t, entered, "Process to be in flight")
	cancel()

	// Process is still blocked, so Done cannot be closed yet.
	select {
	case <-w.Done():
		t.Fatal("Done closed while a Process call was still in flight")
	default:
	}

	close(release)
	waitClosed(t, w.Done(), "Done to close after the in-flight event finished")

	if err := <-ctxErrAfterCancel; err != nil {
		t.Errorf("in-flight Process context was cancelled by the shutdown: %v", err)
	}
	if got := record(t, st, "e1").Status; got != store.StatusApplied {
		t.Errorf("in-flight event status = %s, want APPLIED", got)
	}
	if got := record(t, st, "e2").Status; got != store.StatusReceived {
		t.Errorf("next event status = %s, want RECEIVED (left for the next start)", got)
	}
	assertBalances(t, st, seedA1-60000, seedA2)
}

func TestWorker_Shutdown_DuringBackoffLeavesEventReceived(t *testing.T) {
	st := newStore()
	inBackoff := make(chan struct{})
	o := opts(neverPoll)
	o.Backoff = func(int) time.Duration {
		close(inBackoff)
		return time.Hour
	}
	st.FailNextProcess(1, errDB)
	accept(t, st, auth("e1", "A1", "t1", 60000))

	w := worker.New(st, slog.New(slog.DiscardHandler), o)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go w.Run(ctx)

	waitClosed(t, inBackoff, "worker to enter the backoff")
	cancel()
	waitClosed(t, w.Done(), "Done to close during a backoff")

	if got := record(t, st, "e1").Status; got != store.StatusReceived {
		t.Errorf("status = %s, want RECEIVED (not FAILED: retries were not exhausted)", got)
	}
	assertBalances(t, st, seedA1, seedA2)

	// A new worker (next process start) resumes it.
	start(t, st, opts(neverPoll))
	waitStatus(t, st, "e1", store.StatusApplied)
	assertBalances(t, st, seedA1-60000, seedA2)
}

// ---- options ----------------------------------------------------------------

func TestDefaultBackoff(t *testing.T) {
	cases := []struct {
		attempt int
		want    time.Duration
	}{
		{-5, 100 * time.Millisecond},
		{0, 100 * time.Millisecond},
		{1, 100 * time.Millisecond},
		{2, 200 * time.Millisecond},
		{3, 400 * time.Millisecond},
		{6, 3200 * time.Millisecond},
		{7, 5 * time.Second},
		{8, 5 * time.Second},
		{64, 5 * time.Second},
		{1 << 30, 5 * time.Second},
	}
	for _, tc := range cases {
		if got := worker.DefaultBackoff(tc.attempt); got != tc.want {
			t.Errorf("DefaultBackoff(%d) = %v, want %v", tc.attempt, got, tc.want)
		}
	}
}

func TestWorker_ZeroOptionsAndNilLoggerUseDefaults(t *testing.T) {
	st := newStore()
	accept(t, st, auth("e1", "A1", "t1", 1000))
	silenceDefaultLogger(t)
	w := worker.New(st, nil, worker.Options{})
	ctx, cancel := context.WithCancel(context.Background())
	go w.Run(ctx)
	defer func() {
		cancel()
		waitClosed(t, w.Done(), "Done to close")
	}()

	waitStatus(t, st, "e1", store.StatusApplied)
	assertBalances(t, st, seedA1-1000, seedA2)
}
