// Package memory is an in-process store.Store used by tests and local runs.
// Nothing survives a restart.
package memory

import (
	"context"
	"sort"
	"sync"
	"time"

	"saldo-tarjetas/internal/ledger"
	"saldo-tarjetas/internal/store"
)

var _ store.Store = (*Store)(nil)

// Store keeps balances, transactions and events in maps guarded by one mutex.
type Store struct {
	mu       sync.Mutex
	now      func() time.Time // injectable clock; defaults to time.Now
	seq      int64
	balances map[string]int64
	txs      map[string]ledger.Tx
	events   map[string]*store.EventRecord

	failN   int   // remaining Process calls that must fail (test hook)
	failErr error // error returned while failN > 0
}

// New builds a Store whose accounts are a copy of seed.
func New(seed map[string]int64) *Store {
	balances := make(map[string]int64, len(seed))
	for id, balance := range seed {
		balances[id] = balance
	}
	return &Store{
		now:      time.Now,
		balances: balances,
		txs:      make(map[string]ledger.Tx),
		events:   make(map[string]*store.EventRecord),
	}
}

// FailNextProcess makes the next n Process calls return err without writing
// anything. It is a fault-injection hook for tests.
func (s *Store) FailNextProcess(n int, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failN = n
	s.failErr = err
}

// Accept implements store.Store.
func (s *Store) Accept(ctx context.Context, ev ledger.Event) (store.AcceptOutcome, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	rec, ok := s.events[ev.EventID]
	if !ok {
		s.seq++
		s.events[ev.EventID] = &store.EventRecord{
			Seq:        s.seq,
			Event:      ev,
			Status:     store.StatusReceived,
			ReceivedAt: s.now(),
		}
		return store.AcceptedNew, nil
	}

	if rec.Status == store.StatusReceived || rec.Status == store.StatusApplied {
		if !sameContent(rec.Event, ev) {
			return "", store.ErrEventIDConflict
		}
		return store.AcceptedDuplicate, nil
	}

	// REJECTED or FAILED: forget the previous attempt and queue it again.
	s.seq++
	*rec = store.EventRecord{
		Seq:        s.seq,
		Event:      ev,
		Status:     store.StatusReceived,
		ReceivedAt: s.now(),
	}
	return store.AcceptedRetry, nil
}

// Process implements store.Store. The whole decision and its commit happen
// under the mutex, so it is atomic with respect to every other method.
func (s *Store) Process(ctx context.Context, eventID string, maxAmount int64) (ledger.Result, error) {
	if err := ctx.Err(); err != nil {
		return ledger.Result{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.failN > 0 {
		s.failN--
		return ledger.Result{}, s.failErr
	}

	rec, ok := s.events[eventID]
	if !ok {
		return ledger.Result{}, store.ErrEventNotFound
	}
	if rec.Status != store.StatusReceived {
		return ledger.Result{}, store.ErrNotPending
	}

	ev := rec.Event
	snap := ledger.Snapshot{MaxAmount: maxAmount}
	snap.Balance, snap.AccountExists = s.balances[ev.AccountID]
	if tx, ok := s.txs[ev.TxID]; ok {
		snap.Tx = &tx
	}

	d := ledger.Decide(ev, snap)
	if d.Result.Outcome == ledger.Applied {
		s.balances[ev.AccountID] += d.BalanceDelta
		s.txs[ev.TxID] = *d.Tx
		rec.Status = store.StatusApplied
	} else {
		rec.Status = store.StatusRejected
	}
	rec.Reason = d.Result.Reason
	rec.Field = d.Result.Field
	rec.Partial = d.Result.Partial
	rec.Remaining = d.Result.Remaining
	rec.ProcessedAt = s.now()
	return d.Result, nil
}

// MarkFailed implements store.Store. It returns store.ErrNotPending when the
// event is no longer RECEIVED.
func (s *Store) MarkFailed(ctx context.Context, eventID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	rec, ok := s.events[eventID]
	if !ok {
		return store.ErrEventNotFound
	}
	if rec.Status != store.StatusReceived {
		return store.ErrNotPending
	}
	rec.Status = store.StatusFailed
	rec.ProcessedAt = s.now()
	return nil
}

// PendingEventIDs implements store.Store. A limit <= 0 means no limit.
func (s *Store) PendingEventIDs(ctx context.Context, limit int) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	pending := make([]*store.EventRecord, 0, len(s.events))
	for _, rec := range s.events {
		if rec.Status == store.StatusReceived {
			pending = append(pending, rec)
		}
	}
	sort.Slice(pending, func(i, j int) bool { return pending[i].Seq < pending[j].Seq })
	if limit > 0 && len(pending) > limit {
		pending = pending[:limit]
	}
	ids := make([]string, len(pending))
	for i, rec := range pending {
		ids[i] = rec.Event.EventID
	}
	return ids, nil
}

// GetEvent implements store.Store.
func (s *Store) GetEvent(ctx context.Context, eventID string) (store.EventRecord, bool, error) {
	if err := ctx.Err(); err != nil {
		return store.EventRecord{}, false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	rec, ok := s.events[eventID]
	if !ok {
		return store.EventRecord{}, false, nil
	}
	return *rec, true, nil
}

// Balance implements store.Store.
func (s *Store) Balance(ctx context.Context, accountID string) (int64, bool, error) {
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	balance, ok := s.balances[accountID]
	return balance, ok, nil
}

// Ping implements store.Store; the memory store is always reachable.
func (s *Store) Ping(ctx context.Context) error { return ctx.Err() }

// Close implements store.Store; there is nothing to release.
func (s *Store) Close() {}

// sameContent compares the idempotency fingerprint of two events: type,
// account, tx_id and amount. TS is informative and left out.
func sameContent(a, b ledger.Event) bool {
	return a.Type == b.Type &&
		a.AccountID == b.AccountID &&
		a.TxID == b.TxID &&
		a.Amount == b.Amount
}
