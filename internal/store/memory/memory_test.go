package memory

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"saldo-tarjetas/internal/ledger"
	"saldo-tarjetas/internal/store"
)

var (
	ctx = context.Background()
	t0  = time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
)

func auth(id, account, tx string, amount int64) ledger.Event {
	return ledger.Event{EventID: id, Type: ledger.Authorization, AccountID: account, TxID: tx, Amount: amount, TS: t0}
}

func rev(id, account, tx string, amount int64) ledger.Event {
	return ledger.Event{EventID: id, Type: ledger.Reversal, AccountID: account, TxID: tx, Amount: amount, TS: t0}
}

func mustAccept(t *testing.T, s *Store, ev ledger.Event, want store.AcceptOutcome) {
	t.Helper()
	got, err := s.Accept(ctx, ev)
	if err != nil {
		t.Fatalf("Accept(%s): unexpected error: %v", ev.EventID, err)
	}
	if got != want {
		t.Fatalf("Accept(%s) = %s, want %s", ev.EventID, got, want)
	}
}

func mustProcess(t *testing.T, s *Store, id string) ledger.Result {
	t.Helper()
	res, err := s.Process(ctx, id, 0)
	if err != nil {
		t.Fatalf("Process(%s): unexpected error: %v", id, err)
	}
	return res
}

func mustEvent(t *testing.T, s *Store, id string) store.EventRecord {
	t.Helper()
	rec, ok, err := s.GetEvent(ctx, id)
	if err != nil || !ok {
		t.Fatalf("GetEvent(%s): ok=%v err=%v", id, ok, err)
	}
	return rec
}

func wantBalance(t *testing.T, s *Store, account string, want int64) {
	t.Helper()
	got, ok, err := s.Balance(ctx, account)
	if err != nil || !ok {
		t.Fatalf("Balance(%s): ok=%v err=%v", account, ok, err)
	}
	if got != want {
		t.Fatalf("Balance(%s) = %d, want %d", account, got, want)
	}
}

func TestNewCopiesSeed(t *testing.T) {
	seed := map[string]int64{"A1": 200000}
	s := New(seed)
	seed["A1"] = 1
	seed["A2"] = 5
	wantBalance(t, s, "A1", 200000)
	if _, ok, _ := s.Balance(ctx, "A2"); ok {
		t.Fatal("account added to the seed after New must not exist")
	}
}

func TestAcceptNew(t *testing.T) {
	s := New(map[string]int64{"A1": 200000})
	s.now = func() time.Time { return t0.Add(time.Hour) }
	ev := auth("e1", "A1", "t1", 100000)
	mustAccept(t, s, ev, store.AcceptedNew)

	rec := mustEvent(t, s, "e1")
	want := store.EventRecord{Seq: 1, Event: ev, Status: store.StatusReceived, ReceivedAt: t0.Add(time.Hour)}
	if rec != want {
		t.Fatalf("record = %+v, want %+v", rec, want)
	}
	wantBalance(t, s, "A1", 200000) // Accept never moves money
}

// TestAcceptExisting covers every branch for an event_id that is already stored.
func TestAcceptExisting(t *testing.T) {
	first := auth("e1", "A1", "t1", 1000)
	otherAmount := auth("e1", "A1", "t1", 2000)
	otherTS := first
	otherTS.TS = t0.Add(time.Minute)

	tests := []struct {
		name    string
		seed    int64               // balance of A1
		prepare func(*Store) error  // brings e1 to the wanted status
		status  store.EventStatus   // status e1 must have before the second Accept
		second  ledger.Event        // what is sent again
		want    store.AcceptOutcome // expected outcome ("" with wantErr)
		wantErr error               // expected error
		after   store.EventStatus   // status after the second Accept
		content ledger.Event        // stored content after the second Accept
		newSeq  bool                // the second Accept must assign a new Seq
		balance int64               // A1 afterwards
	}{
		{
			name: "duplicate while RECEIVED", seed: 5000,
			prepare: func(*Store) error { return nil }, status: store.StatusReceived,
			second: first, want: store.AcceptedDuplicate,
			after: store.StatusReceived, content: first, balance: 5000,
		},
		{
			name: "duplicate while RECEIVED ignores ts", seed: 5000,
			prepare: func(*Store) error { return nil }, status: store.StatusReceived,
			second: otherTS, want: store.AcceptedDuplicate,
			after: store.StatusReceived, content: first, balance: 5000,
		},
		{
			name: "duplicate after APPLIED", seed: 5000,
			prepare: func(s *Store) error { _, err := s.Process(ctx, "e1", 0); return err }, status: store.StatusApplied,
			second: first, want: store.AcceptedDuplicate,
			after: store.StatusApplied, content: first, balance: 4000,
		},
		{
			name: "conflict while RECEIVED", seed: 5000,
			prepare: func(*Store) error { return nil }, status: store.StatusReceived,
			second: otherAmount, wantErr: store.ErrEventIDConflict,
			after: store.StatusReceived, content: first, balance: 5000,
		},
		{
			name: "conflict after APPLIED", seed: 5000,
			prepare: func(s *Store) error { _, err := s.Process(ctx, "e1", 0); return err }, status: store.StatusApplied,
			second: otherAmount, wantErr: store.ErrEventIDConflict,
			after: store.StatusApplied, content: first, balance: 4000,
		},
		{
			name: "retry after REJECTED replaces content", seed: 500, // insufficient funds for 1000
			prepare: func(s *Store) error { _, err := s.Process(ctx, "e1", 0); return err }, status: store.StatusRejected,
			second: auth("e1", "A1", "t9", 300), want: store.AcceptedRetry,
			after: store.StatusReceived, content: auth("e1", "A1", "t9", 300), newSeq: true, balance: 500,
		},
		{
			name: "retry after FAILED replaces content", seed: 5000,
			prepare: func(s *Store) error { return s.MarkFailed(ctx, "e1") }, status: store.StatusFailed,
			second: otherAmount, want: store.AcceptedRetry,
			after: store.StatusReceived, content: otherAmount, newSeq: true, balance: 5000,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := New(map[string]int64{"A1": tc.seed})
			mustAccept(t, s, first, store.AcceptedNew)
			mustAccept(t, s, auth("other", "A1", "tx-other", 1), store.AcceptedNew) // takes Seq 2
			if err := tc.prepare(s); err != nil {
				t.Fatalf("prepare: %v", err)
			}
			before := mustEvent(t, s, "e1")
			if before.Status != tc.status {
				t.Fatalf("status before = %s, want %s", before.Status, tc.status)
			}

			got, err := s.Accept(ctx, tc.second)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
			if got != tc.want {
				t.Fatalf("outcome = %q, want %q", got, tc.want)
			}

			after := mustEvent(t, s, "e1")
			if after.Status != tc.after {
				t.Errorf("status after = %s, want %s", after.Status, tc.after)
			}
			if after.Event != tc.content {
				t.Errorf("stored content = %+v, want %+v", after.Event, tc.content)
			}
			if tc.newSeq {
				if after.Seq != 3 {
					t.Errorf("Seq = %d, want a new one (3)", after.Seq)
				}
				if after.Reason != "" || after.Field != "" || after.Partial || after.Remaining != 0 || !after.ProcessedAt.IsZero() {
					t.Errorf("result fields not cleared on retry: %+v", after)
				}
			} else if after != before {
				t.Errorf("record changed: %+v -> %+v", before, after)
			}
			wantBalance(t, s, "A1", tc.balance)
		})
	}
}

func TestProcessHappyPath(t *testing.T) {
	// The example from the statement.
	s := New(map[string]int64{"A1": 200000, "A2": 50000})
	s.now = func() time.Time { return t0.Add(time.Hour) }
	events := []ledger.Event{
		auth("e1", "A1", "t1", 100000),
		auth("e2", "A1", "t2", 50000),
		rev("e3", "A1", "t2", 50000),
	}
	for _, ev := range events {
		mustAccept(t, s, ev, store.AcceptedNew)
	}
	for _, ev := range events {
		res := mustProcess(t, s, ev.EventID)
		if res.Outcome != ledger.Applied || res.EventID != ev.EventID {
			t.Fatalf("Process(%s) = %+v, want Applied", ev.EventID, res)
		}
		rec := mustEvent(t, s, ev.EventID)
		if rec.Status != store.StatusApplied || rec.Reason != ledger.ReasonNone || !rec.ProcessedAt.Equal(t0.Add(time.Hour)) {
			t.Fatalf("record %s = %+v, want APPLIED with ProcessedAt", ev.EventID, rec)
		}
	}
	wantBalance(t, s, "A1", 100000)
	wantBalance(t, s, "A2", 50000)

	if rec := mustEvent(t, s, "e1"); rec.Remaining != 100000 || rec.Partial {
		t.Errorf("e1: Remaining=%d Partial=%v, want 100000 false", rec.Remaining, rec.Partial)
	}
	if rec := mustEvent(t, s, "e3"); rec.Remaining != 0 || rec.Partial {
		t.Errorf("e3: Remaining=%d Partial=%v, want 0 false", rec.Remaining, rec.Partial)
	}
}

func TestProcessBusinessRejection(t *testing.T) {
	tests := []struct {
		name   string
		ev     ledger.Event
		max    int64
		reason ledger.Reason
		field  string
	}{
		{"insufficient funds", auth("e1", "A1", "t1", 1001), 0, ledger.ReasonInsufficientFunds, ""},
		{"unknown account", auth("e1", "nope", "t1", 10), 0, ledger.ReasonUnknownAccount, ""},
		{"authorization not found", rev("e1", "A1", "t1", 10), 0, ledger.ReasonAuthorizationNotFound, ""},
		{"above the cap passed to Process", auth("e1", "A1", "t1", 600), 500, ledger.ReasonAmountOutOfRange, ""},
		{"missing field", ledger.Event{EventID: "e1", Type: ledger.Authorization, AccountID: "A1", Amount: 10, TS: t0}, 0, ledger.ReasonInvalidEvent, "tx_id"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := New(map[string]int64{"A1": 1000})
			mustAccept(t, s, tc.ev, store.AcceptedNew)

			res, err := s.Process(ctx, "e1", tc.max)
			if err != nil {
				t.Fatalf("a business rejection must not be an error, got %v", err)
			}
			if res.Outcome != ledger.Rejected || res.Reason != tc.reason || res.Field != tc.field {
				t.Fatalf("result = %+v, want Rejected/%s/%q", res, tc.reason, tc.field)
			}
			rec := mustEvent(t, s, "e1")
			if rec.Status != store.StatusRejected || rec.Reason != tc.reason || rec.Field != tc.field || rec.ProcessedAt.IsZero() {
				t.Fatalf("record = %+v, want REJECTED/%s/%q", rec, tc.reason, tc.field)
			}
			wantBalance(t, s, "A1", 1000)
		})
	}
}

func TestProcessUnknownEvent(t *testing.T) {
	s := New(nil)
	if _, err := s.Process(ctx, "ghost", 0); !errors.Is(err, store.ErrEventNotFound) {
		t.Fatalf("err = %v, want ErrEventNotFound", err)
	}
}

func TestProcessAlreadyProcessed(t *testing.T) {
	s := New(map[string]int64{"A1": 1000})
	mustAccept(t, s, auth("applied", "A1", "t1", 400), store.AcceptedNew)
	mustAccept(t, s, auth("rejected", "A1", "t2", 5000), store.AcceptedNew)
	mustAccept(t, s, auth("failed", "A1", "t3", 100), store.AcceptedNew)
	mustProcess(t, s, "applied")
	mustProcess(t, s, "rejected")
	if err := s.MarkFailed(ctx, "failed"); err != nil {
		t.Fatal(err)
	}

	for _, id := range []string{"applied", "rejected", "failed"} {
		before := mustEvent(t, s, id)
		if _, err := s.Process(ctx, id, 0); !errors.Is(err, store.ErrNotPending) {
			t.Fatalf("Process(%s) err = %v, want ErrNotPending", id, err)
		}
		if after := mustEvent(t, s, id); after != before {
			t.Fatalf("record %s changed: %+v -> %+v", id, before, after)
		}
	}
	wantBalance(t, s, "A1", 600)
}

func TestMarkFailed(t *testing.T) {
	s := New(map[string]int64{"A1": 1000})
	s.now = func() time.Time { return t0.Add(time.Hour) }
	if err := s.MarkFailed(ctx, "ghost"); !errors.Is(err, store.ErrEventNotFound) {
		t.Fatalf("unknown id: err = %v, want ErrEventNotFound", err)
	}

	mustAccept(t, s, auth("e1", "A1", "t1", 100), store.AcceptedNew)
	if err := s.MarkFailed(ctx, "e1"); err != nil {
		t.Fatal(err)
	}
	rec := mustEvent(t, s, "e1")
	if rec.Status != store.StatusFailed || !rec.ProcessedAt.Equal(t0.Add(time.Hour)) {
		t.Fatalf("record = %+v, want FAILED", rec)
	}
	if err := s.MarkFailed(ctx, "e1"); !errors.Is(err, store.ErrNotPending) {
		t.Fatalf("second MarkFailed: err = %v, want ErrNotPending", err)
	}
	wantBalance(t, s, "A1", 1000)

	// An APPLIED event can never be turned into FAILED.
	mustAccept(t, s, auth("e2", "A1", "t2", 100), store.AcceptedNew)
	mustProcess(t, s, "e2")
	if err := s.MarkFailed(ctx, "e2"); !errors.Is(err, store.ErrNotPending) {
		t.Fatalf("MarkFailed on APPLIED: err = %v, want ErrNotPending", err)
	}
	if rec := mustEvent(t, s, "e2"); rec.Status != store.StatusApplied {
		t.Fatalf("status = %s, want APPLIED", rec.Status)
	}
}

func TestPendingEventIDsOrderAndLimit(t *testing.T) {
	s := New(map[string]int64{"A1": 1000})
	// Ids chosen so that neither map order nor lexical order matches arrival.
	for i, id := range []string{"z", "m", "a", "k", "b"} {
		mustAccept(t, s, auth(id, "A1", fmt.Sprintf("t%d", i), 10), store.AcceptedNew)
	}

	check := func(limit int, want ...string) {
		t.Helper()
		got, err := s.PendingEventIDs(ctx, limit)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) == 0 && len(want) == 0 {
			return
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("PendingEventIDs(%d) = %v, want %v", limit, got, want)
		}
	}

	check(10, "z", "m", "a", "k", "b")
	check(2, "z", "m")
	check(0, "z", "m", "a", "k", "b") // no limit

	mustProcess(t, s, "m") // APPLIED: leaves the queue
	if err := s.MarkFailed(ctx, "z"); err != nil {
		t.Fatal(err)
	}
	check(10, "a", "k", "b")

	mustAccept(t, s, auth("z", "A1", "t0", 10), store.AcceptedRetry) // back, at the end
	check(10, "a", "k", "b", "z")
	check(3, "a", "k", "b")

	for _, id := range []string{"a", "k", "b", "z"} {
		mustProcess(t, s, id)
	}
	check(10)
}

func TestPartialReversalPersisted(t *testing.T) {
	s := New(map[string]int64{"A1": 200000})
	mustAccept(t, s, auth("e1", "A1", "t1", 100000), store.AcceptedNew)
	mustAccept(t, s, rev("e2", "A1", "t1", 30000), store.AcceptedNew)
	mustAccept(t, s, rev("e3", "A1", "t1", 70000), store.AcceptedNew)
	mustAccept(t, s, rev("e4", "A1", "t1", 1), store.AcceptedNew)

	mustProcess(t, s, "e1")
	res := mustProcess(t, s, "e2")
	if res.Outcome != ledger.Applied || !res.Partial || res.Remaining != 70000 {
		t.Fatalf("partial reversal result = %+v", res)
	}
	rec := mustEvent(t, s, "e2")
	if rec.Status != store.StatusApplied || !rec.Partial || rec.Remaining != 70000 {
		t.Fatalf("partial reversal record = %+v, want APPLIED Partial Remaining=70000", rec)
	}
	wantBalance(t, s, "A1", 130000)

	mustProcess(t, s, "e3")
	rec = mustEvent(t, s, "e3")
	if rec.Status != store.StatusApplied || rec.Partial || rec.Remaining != 0 {
		t.Fatalf("final reversal record = %+v, want APPLIED !Partial Remaining=0", rec)
	}
	wantBalance(t, s, "A1", 200000)

	if res := mustProcess(t, s, "e4"); res.Reason != ledger.ReasonTxAlreadyReversed {
		t.Fatalf("reversal after full reversal = %+v, want TX_ALREADY_REVERSED", res)
	}
	wantBalance(t, s, "A1", 200000)
}

func TestFailNextProcessWritesNothing(t *testing.T) {
	boom := errors.New("boom")
	s := New(map[string]int64{"A1": 1000})
	mustAccept(t, s, auth("e1", "A1", "t1", 400), store.AcceptedNew)
	before := mustEvent(t, s, "e1")

	s.FailNextProcess(2, boom)
	for i := 0; i < 2; i++ {
		if _, err := s.Process(ctx, "e1", 0); !errors.Is(err, boom) {
			t.Fatalf("attempt %d: err = %v, want boom", i+1, err)
		}
		if after := mustEvent(t, s, "e1"); after != before {
			t.Fatalf("attempt %d: record changed: %+v", i+1, after)
		}
		wantBalance(t, s, "A1", 1000)
		if ids, _ := s.PendingEventIDs(ctx, 10); len(ids) != 1 || ids[0] != "e1" {
			t.Fatalf("attempt %d: pending = %v, want [e1]", i+1, ids)
		}
	}

	// The third attempt goes through: the fault did not leave anything half done.
	if res := mustProcess(t, s, "e1"); res.Outcome != ledger.Applied {
		t.Fatalf("result = %+v, want Applied", res)
	}
	wantBalance(t, s, "A1", 600)
}

func TestReversalBeforeAuthorizationThenResent(t *testing.T) {
	s := New(map[string]int64{"A1": 1000})
	reversal := rev("r1", "A1", "t1", 400)

	mustAccept(t, s, reversal, store.AcceptedNew)
	if res := mustProcess(t, s, "r1"); res.Reason != ledger.ReasonAuthorizationNotFound {
		t.Fatalf("early reversal = %+v, want AUTHORIZATION_NOT_FOUND", res)
	}
	wantBalance(t, s, "A1", 1000)

	mustAccept(t, s, auth("a1", "A1", "t1", 400), store.AcceptedNew)
	mustProcess(t, s, "a1")
	wantBalance(t, s, "A1", 600)

	// Same reversal sent again: the rejection is not remembered.
	mustAccept(t, s, reversal, store.AcceptedRetry)
	if res := mustProcess(t, s, "r1"); res.Outcome != ledger.Applied {
		t.Fatalf("resent reversal = %+v, want Applied", res)
	}
	rec := mustEvent(t, s, "r1")
	if rec.Status != store.StatusApplied || rec.Reason != ledger.ReasonNone {
		t.Fatalf("record = %+v, want APPLIED without reason", rec)
	}
	wantBalance(t, s, "A1", 1000)

	// And once applied, sending it a third time cannot move money again.
	mustAccept(t, s, reversal, store.AcceptedDuplicate)
	if _, err := s.Process(ctx, "r1", 0); !errors.Is(err, store.ErrNotPending) {
		t.Fatalf("err = %v, want ErrNotPending", err)
	}
	wantBalance(t, s, "A1", 1000)
}

func TestCancelledContext(t *testing.T) {
	s := New(map[string]int64{"A1": 1000})
	mustAccept(t, s, auth("e1", "A1", "t1", 400), store.AcceptedNew)

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := s.Accept(cancelled, auth("e2", "A1", "t2", 1)); !errors.Is(err, context.Canceled) {
		t.Fatalf("Accept err = %v, want context.Canceled", err)
	}
	if _, err := s.Process(cancelled, "e1", 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("Process err = %v, want context.Canceled", err)
	}
	if err := s.Ping(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatalf("Ping err = %v, want context.Canceled", err)
	}
	if _, ok, _ := s.GetEvent(ctx, "e2"); ok {
		t.Fatal("event accepted with a cancelled context")
	}
	if rec := mustEvent(t, s, "e1"); rec.Status != store.StatusReceived {
		t.Fatalf("status = %s, want RECEIVED", rec.Status)
	}
	wantBalance(t, s, "A1", 1000)
	if err := s.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	s.Close()
}

// --- concurrency (run with -race) ---

func TestConcurrentDistinctAuthorizations(t *testing.T) {
	const n = 100
	s := New(map[string]int64{"A1": 200000})

	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := fmt.Sprintf("e%d", i)
			if _, err := s.Accept(ctx, auth(id, "A1", fmt.Sprintf("t%d", i), 1000)); err != nil {
				errs <- err
				return
			}
			res, err := s.Process(ctx, id, 0)
			if err != nil {
				errs <- err
				return
			}
			if res.Outcome != ledger.Applied {
				errs <- fmt.Errorf("%s: outcome %s (%s)", id, res.Outcome, res.Reason)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	wantBalance(t, s, "A1", 100000)

	// Seq values are unique and dense.
	seen := make(map[int64]bool, n)
	for i := 0; i < n; i++ {
		rec := mustEvent(t, s, fmt.Sprintf("e%d", i))
		if rec.Seq < 1 || rec.Seq > n || seen[rec.Seq] {
			t.Fatalf("bad Seq %d for e%d", rec.Seq, i)
		}
		seen[rec.Seq] = true
	}
}

func TestConcurrentOverdraftNeverGoesNegative(t *testing.T) {
	const n = 100 // 100 x 1000 against a balance of 30000: exactly 30 fit
	s := New(map[string]int64{"A1": 30000})

	var wg sync.WaitGroup
	var mu sync.Mutex
	applied, rejected := 0, 0
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := fmt.Sprintf("e%d", i)
			if _, err := s.Accept(ctx, auth(id, "A1", fmt.Sprintf("t%d", i), 1000)); err != nil {
				t.Error(err)
				return
			}
			res, err := s.Process(ctx, id, 0)
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			switch {
			case res.Outcome == ledger.Applied:
				applied++
			case res.Reason == ledger.ReasonInsufficientFunds:
				rejected++
			default:
				t.Errorf("%s: unexpected result %+v", id, res)
			}
		}(i)
	}
	wg.Wait()
	if applied != 30 || rejected != 70 {
		t.Fatalf("applied=%d rejected=%d, want 30 and 70", applied, rejected)
	}
	wantBalance(t, s, "A1", 0)
}

func TestConcurrentAcceptSameEvent(t *testing.T) {
	const n = 50
	s := New(map[string]int64{"A1": 1000})
	ev := auth("e1", "A1", "t1", 400)

	outcomes := make(chan store.AcceptOutcome, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			out, err := s.Accept(ctx, ev)
			if err != nil {
				t.Error(err)
				return
			}
			outcomes <- out
		}()
	}
	close(start)
	wg.Wait()
	close(outcomes)

	count := map[store.AcceptOutcome]int{}
	for out := range outcomes {
		count[out]++
	}
	if count[store.AcceptedNew] != 1 || count[store.AcceptedDuplicate] != n-1 {
		t.Fatalf("outcomes = %v, want 1 NEW and %d DUPLICATE", count, n-1)
	}
	if ids, _ := s.PendingEventIDs(ctx, 0); len(ids) != 1 {
		t.Fatalf("pending = %v, want exactly one", ids)
	}
	if rec := mustEvent(t, s, "e1"); rec.Seq != 1 {
		t.Fatalf("Seq = %d, want 1", rec.Seq)
	}
}

func TestConcurrentProcessSameEvent(t *testing.T) {
	const n = 50
	s := New(map[string]int64{"A1": 1000})
	mustAccept(t, s, auth("e1", "A1", "t1", 400), store.AcceptedNew)

	start := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	applied, notPending := 0, 0
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			res, err := s.Process(ctx, "e1", 0)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil && res.Outcome == ledger.Applied:
				applied++
			case errors.Is(err, store.ErrNotPending):
				notPending++
			default:
				t.Errorf("unexpected result %+v, err %v", res, err)
			}
		}()
	}
	close(start)
	wg.Wait()

	if applied != 1 || notPending != n-1 {
		t.Fatalf("applied=%d notPending=%d, want 1 and %d", applied, notPending, n-1)
	}
	wantBalance(t, s, "A1", 600)
}
