package postgres

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"saldo-tarjetas/internal/ledger"
	"saldo-tarjetas/internal/store"
)

// Integration tests: they need a real Postgres and are skipped unless
// TEST_DATABASE_URL (URL form, postgres://...) is set. Each test works in its
// own throw-away schema, so existing tables are never touched.

var t0 = time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)

func auth(id, account, tx string, amount int64) ledger.Event {
	return ledger.Event{EventID: id, Type: ledger.Authorization, AccountID: account, TxID: tx, Amount: amount, TS: t0}
}

func rev(id, account, tx string, amount int64) ledger.Event {
	return ledger.Event{EventID: id, Type: ledger.Reversal, AccountID: account, TxID: tx, Amount: amount, TS: t0}
}

// testURL creates a schema with a random name and returns a connection URL
// whose search_path points only at it. The schema is dropped on cleanup.
func testURL(t *testing.T) string {
	t.Helper()
	base := os.Getenv("TEST_DATABASE_URL")
	if base == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping Postgres integration test")
	}
	ctx := context.Background()

	suffix := make([]byte, 8)
	if _, err := rand.Read(suffix); err != nil {
		t.Fatal(err)
	}
	schema := "saldo_test_" + hex.EncodeToString(suffix)
	quoted := pgx.Identifier{schema}.Sanitize()

	admin, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatalf("connect to TEST_DATABASE_URL: %v", err)
	}
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+quoted); err != nil {
		admin.Close(ctx)
		t.Fatalf("create schema: %v", err)
	}
	t.Cleanup(func() {
		// Registered first, so it runs after the stores are closed.
		if _, err := admin.Exec(ctx, "DROP SCHEMA "+quoted+" CASCADE"); err != nil {
			t.Errorf("drop schema %s: %v", schema, err)
		}
		admin.Close(ctx)
	})

	u, err := url.Parse(base)
	if err != nil {
		t.Fatalf("TEST_DATABASE_URL must be a postgres:// URL: %v", err)
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	return u.String()
}

func openTest(t *testing.T, seed map[string]int64) *Store {
	t.Helper()
	return openURL(t, testURL(t), seed)
}

func openURL(t *testing.T, dbURL string, seed map[string]int64) *Store {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s, err := Open(ctx, dbURL, seed)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(s.Close)
	return s
}

func testCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func mustAccept(t *testing.T, s *Store, ev ledger.Event, want store.AcceptOutcome) {
	t.Helper()
	got, err := s.Accept(testCtx(t), ev)
	if err != nil {
		t.Fatalf("Accept(%s): %v", ev.EventID, err)
	}
	if got != want {
		t.Fatalf("Accept(%s) = %s, want %s", ev.EventID, got, want)
	}
}

func mustProcess(t *testing.T, s *Store, id string) ledger.Result {
	t.Helper()
	res, err := s.Process(testCtx(t), id, 0)
	if err != nil {
		t.Fatalf("Process(%s): %v", id, err)
	}
	return res
}

func mustEvent(t *testing.T, s *Store, id string) store.EventRecord {
	t.Helper()
	rec, ok, err := s.GetEvent(testCtx(t), id)
	if err != nil || !ok {
		t.Fatalf("GetEvent(%s): ok=%v err=%v", id, ok, err)
	}
	return rec
}

func wantBalance(t *testing.T, s *Store, account string, want int64) {
	t.Helper()
	got, ok, err := s.Balance(testCtx(t), account)
	if err != nil || !ok {
		t.Fatalf("Balance(%s): ok=%v err=%v", account, ok, err)
	}
	if got != want {
		t.Fatalf("Balance(%s) = %d, want %d", account, got, want)
	}
}

func TestPostgresStatementExample(t *testing.T) {
	s := openTest(t, map[string]int64{"A1": 200000, "A2": 50000})
	ctx := testCtx(t)
	if err := s.Ping(ctx); err != nil {
		t.Fatal(err)
	}

	events := []ledger.Event{
		auth("e1", "A1", "t1", 100000),
		auth("e2", "A1", "t2", 50000),
		rev("e3", "A1", "t2", 50000),
	}
	for _, ev := range events {
		mustAccept(t, s, ev, store.AcceptedNew)
	}

	pending, err := s.PendingEventIDs(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(pending) != "[e1 e2 e3]" {
		t.Fatalf("pending = %v, want [e1 e2 e3]", pending)
	}
	if limited, _ := s.PendingEventIDs(ctx, 2); fmt.Sprint(limited) != "[e1 e2]" {
		t.Fatalf("pending with limit 2 = %v, want [e1 e2]", limited)
	}

	for _, id := range pending {
		if res := mustProcess(t, s, id); res.Outcome != ledger.Applied {
			t.Fatalf("Process(%s) = %+v, want Applied", id, res)
		}
	}
	wantBalance(t, s, "A1", 100000)
	wantBalance(t, s, "A2", 50000)

	rec := mustEvent(t, s, "e3")
	if rec.Status != store.StatusApplied || rec.Partial || rec.Remaining != 0 || rec.ProcessedAt.IsZero() || rec.ReceivedAt.IsZero() {
		t.Fatalf("e3 record = %+v", rec)
	}
	if rec.Event != events[2] {
		t.Fatalf("e3 stored content = %+v, want %+v", rec.Event, events[2])
	}
	if left, _ := s.PendingEventIDs(ctx, 10); len(left) != 0 {
		t.Fatalf("pending after processing = %v, want none", left)
	}

	if _, ok, err := s.GetEvent(ctx, "ghost"); ok || err != nil {
		t.Fatalf("GetEvent(ghost): ok=%v err=%v", ok, err)
	}
	if _, ok, err := s.Balance(ctx, "ghost"); ok || err != nil {
		t.Fatalf("Balance(ghost): ok=%v err=%v", ok, err)
	}
	if _, err := s.Process(ctx, "ghost", 0); !errors.Is(err, store.ErrEventNotFound) {
		t.Fatalf("Process(ghost) err = %v, want ErrEventNotFound", err)
	}
	if _, err := s.Process(ctx, "e1", 0); !errors.Is(err, store.ErrNotPending) {
		t.Fatalf("Process(e1) again err = %v, want ErrNotPending", err)
	}
	wantBalance(t, s, "A1", 100000)
}

func TestPostgresDuplicateConflictAndRetry(t *testing.T) {
	s := openTest(t, map[string]int64{"A1": 1000})
	ctx := testCtx(t)
	first := auth("e1", "A1", "t1", 400)

	mustAccept(t, s, first, store.AcceptedNew)
	mustAccept(t, s, first, store.AcceptedDuplicate) // while RECEIVED
	if _, err := s.Accept(ctx, auth("e1", "A1", "t1", 401)); !errors.Is(err, store.ErrEventIDConflict) {
		t.Fatalf("conflict while RECEIVED: err = %v", err)
	}

	mustProcess(t, s, "e1")
	mustAccept(t, s, first, store.AcceptedDuplicate) // after APPLIED
	if _, err := s.Accept(ctx, auth("e1", "A1", "t2", 400)); !errors.Is(err, store.ErrEventIDConflict) {
		t.Fatalf("conflict after APPLIED: err = %v", err)
	}
	if rec := mustEvent(t, s, "e1"); rec.Status != store.StatusApplied || rec.Event != first {
		t.Fatalf("e1 record changed: %+v", rec)
	}
	wantBalance(t, s, "A1", 600)

	// Business rejections: nil error, REJECTED record, balance untouched.
	mustAccept(t, s, auth("big", "A1", "t-big", 5000), store.AcceptedNew)
	if res := mustProcess(t, s, "big"); res.Reason != ledger.ReasonInsufficientFunds {
		t.Fatalf("big = %+v, want INSUFFICIENT_FUNDS", res)
	}
	mustAccept(t, s, auth("ghost-acc", "nope", "t-ghost", 10), store.AcceptedNew)
	if res := mustProcess(t, s, "ghost-acc"); res.Reason != ledger.ReasonUnknownAccount {
		t.Fatalf("ghost-acc = %+v, want UNKNOWN_ACCOUNT", res)
	}
	wantBalance(t, s, "A1", 600)

	// Reversal before its authorization: rejected, then re-sent and applied.
	reversal := rev("r1", "A1", "t9", 100)
	mustAccept(t, s, reversal, store.AcceptedNew)
	if res := mustProcess(t, s, "r1"); res.Reason != ledger.ReasonAuthorizationNotFound {
		t.Fatalf("early reversal = %+v", res)
	}
	seqBefore := mustEvent(t, s, "r1").Seq
	mustAccept(t, s, auth("a9", "A1", "t9", 300), store.AcceptedNew)
	mustProcess(t, s, "a9")

	mustAccept(t, s, reversal, store.AcceptedRetry)
	rec := mustEvent(t, s, "r1")
	if rec.Status != store.StatusReceived || rec.Seq <= seqBefore || rec.Reason != "" || !rec.ProcessedAt.IsZero() {
		t.Fatalf("requeued record = %+v (seq before %d)", rec, seqBefore)
	}
	res := mustProcess(t, s, "r1")
	if res.Outcome != ledger.Applied || !res.Partial || res.Remaining != 200 {
		t.Fatalf("resent reversal = %+v, want Applied partial with 200 remaining", res)
	}
	rec = mustEvent(t, s, "r1")
	if rec.Status != store.StatusApplied || !rec.Partial || rec.Remaining != 200 {
		t.Fatalf("partial reversal record = %+v", rec)
	}
	wantBalance(t, s, "A1", 400) // 600 - 300 + 100

	// FAILED is also re-evaluated when sent again, with the new content.
	mustAccept(t, s, auth("f1", "A1", "t-f", 50), store.AcceptedNew)
	if err := s.MarkFailed(ctx, "f1"); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkFailed(ctx, "f1"); !errors.Is(err, store.ErrNotPending) {
		t.Fatalf("second MarkFailed err = %v, want ErrNotPending", err)
	}
	if err := s.MarkFailed(ctx, "ghost"); !errors.Is(err, store.ErrEventNotFound) {
		t.Fatalf("MarkFailed(ghost) err = %v, want ErrEventNotFound", err)
	}
	mustAccept(t, s, auth("f1", "A1", "t-f", 60), store.AcceptedRetry)
	if res := mustProcess(t, s, "f1"); res.Outcome != ledger.Applied {
		t.Fatalf("f1 = %+v, want Applied", res)
	}
	wantBalance(t, s, "A1", 340)
}

func TestPostgresOpenIsIdempotentAndKeepsBalances(t *testing.T) {
	dbURL := testURL(t)
	s1 := openURL(t, dbURL, map[string]int64{"A1": 1000})
	mustAccept(t, s1, auth("e1", "A1", "t1", 400), store.AcceptedNew)
	mustProcess(t, s1, "e1")

	// A restart with the same seed must not reset A1, and adds new accounts.
	s2 := openURL(t, dbURL, map[string]int64{"A1": 1000, "A2": 70})
	wantBalance(t, s2, "A1", 600)
	wantBalance(t, s2, "A2", 70)
	if rec := mustEvent(t, s2, "e1"); rec.Status != store.StatusApplied {
		t.Fatalf("e1 after reopen = %+v", rec)
	}
}

func TestPostgresConcurrentAcceptAndProcess(t *testing.T) {
	const n = 50
	s := openTest(t, map[string]int64{"A1": 200000})
	ctx := testCtx(t)

	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := fmt.Sprintf("e%d", i)
			if _, err := s.Accept(ctx, auth(id, "A1", fmt.Sprintf("t%d", i), 1000)); err != nil {
				errs <- fmt.Errorf("accept %s: %w", id, err)
				return
			}
			res, err := s.Process(ctx, id, 0)
			if err != nil {
				errs <- fmt.Errorf("process %s: %w", id, err)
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
	wantBalance(t, s, "A1", 200000-n*1000)
}

func TestPostgresConcurrentSameEvent(t *testing.T) {
	const n = 50
	s := openTest(t, map[string]int64{"A1": 1000})
	ctx := testCtx(t)
	ev := auth("e1", "A1", "t1", 400)

	// The same event from n goroutines: exactly one NEW.
	var wg sync.WaitGroup
	var mu sync.Mutex
	count := map[store.AcceptOutcome]int{}
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out, err := s.Accept(ctx, ev)
			if err != nil {
				t.Errorf("accept: %v", err)
				return
			}
			mu.Lock()
			count[out]++
			mu.Unlock()
		}()
	}
	wg.Wait()
	if count[store.AcceptedNew] != 1 || count[store.AcceptedDuplicate] != n-1 {
		t.Fatalf("outcomes = %v, want 1 NEW and %d DUPLICATE", count, n-1)
	}

	// Processed from n goroutines: applied exactly once.
	applied, notPending := 0, 0
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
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
	wg.Wait()
	if applied != 1 || notPending != n-1 {
		t.Fatalf("applied=%d notPending=%d, want 1 and %d", applied, notPending, n-1)
	}
	wantBalance(t, s, "A1", 600)
}
