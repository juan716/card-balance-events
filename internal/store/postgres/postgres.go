// Package postgres is the durable store.Store used by the real service.
// Every Accept and every Process is one database transaction; concurrency is
// resolved by row locks and unique keys, so several instances can share the
// same database.
package postgres

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"saldo-tarjetas/internal/ledger"
	"saldo-tarjetas/internal/store"
)

var _ store.Store = (*Store)(nil)

//go:embed schema.sql
var schemaSQL string

// schemaLockKey serialises schema creation between instances starting at the
// same time (CREATE ... IF NOT EXISTS is not safe under concurrency).
const schemaLockKey int64 = 0x53414c444f // "SALDO"

// Store is a store.Store backed by a pgx connection pool.
type Store struct {
	pool *pgxpool.Pool
}

// Open connects to databaseURL, applies the schema and inserts the seed
// accounts that do not exist yet. Existing balances are never overwritten.
func Open(ctx context.Context, databaseURL string, seed map[string]int64) (*Store, error) {
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return nil, fmt.Errorf("postgres: create pool: %w", err)
	}
	s := &Store{pool: pool}
	if err := s.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	if err := s.bootstrap(ctx, seed); err != nil {
		pool.Close()
		return nil, err
	}
	return s, nil
}

// bootstrap applies the schema and the seed in one transaction.
func (s *Store) bootstrap(ctx context.Context, seed map[string]int64) error {
	return s.inTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, schemaLockKey); err != nil {
			return fmt.Errorf("postgres: lock schema: %w", err)
		}
		// No arguments: pgx sends it with the simple protocol, which accepts
		// several statements at once.
		if _, err := tx.Exec(ctx, schemaSQL); err != nil {
			return fmt.Errorf("postgres: apply schema: %w", err)
		}
		for accountID, balance := range seed {
			_, err := tx.Exec(ctx,
				`INSERT INTO accounts (account_id, balance) VALUES ($1, $2)
				 ON CONFLICT (account_id) DO NOTHING`,
				accountID, balance)
			if err != nil {
				return fmt.Errorf("postgres: seed account %q: %w", accountID, err)
			}
		}
		return nil
	})
}

// inTx runs fn in a transaction: commit when fn returns nil, roll back
// everything otherwise.
func (s *Store) inTx(ctx context.Context, fn func(tx pgx.Tx) error) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("postgres: begin: %w", err)
	}
	// After a successful commit this is a no-op. The caller's context may
	// already be cancelled, and the rollback must still reach the server.
	defer func() {
		rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = tx.Rollback(rollbackCtx)
	}()

	if err := fn(tx); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("postgres: commit: %w", err)
	}
	return nil
}

// Accept implements store.Store.
func (s *Store) Accept(ctx context.Context, ev ledger.Event) (store.AcceptOutcome, error) {
	var outcome store.AcceptOutcome
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		// The primary key decides the race: of two simultaneous inserts of the
		// same event_id, the second one waits for the first and inserts nothing.
		tag, err := tx.Exec(ctx,
			`INSERT INTO events (event_id, type, account_id, tx_id, amount, ts, status)
			 VALUES ($1, $2, $3, $4, $5, $6, $7)
			 ON CONFLICT (event_id) DO NOTHING`,
			ev.EventID, string(ev.Type), ev.AccountID, ev.TxID, ev.Amount, ev.TS, string(store.StatusReceived))
		if err != nil {
			return fmt.Errorf("postgres: accept %q: insert: %w", ev.EventID, err)
		}
		if tag.RowsAffected() == 1 {
			outcome = store.AcceptedNew
			return nil
		}

		var (
			stored ledger.Event
			typ    string
			status string
		)
		err = tx.QueryRow(ctx,
			`SELECT type, account_id, tx_id, amount, status
			 FROM events WHERE event_id = $1 FOR UPDATE`,
			ev.EventID).Scan(&typ, &stored.AccountID, &stored.TxID, &stored.Amount, &status)
		if err != nil {
			return fmt.Errorf("postgres: accept %q: load existing: %w", ev.EventID, err)
		}
		stored.Type = ledger.EventType(typ)

		switch store.EventStatus(status) {
		case store.StatusReceived, store.StatusApplied:
			if !sameContent(stored, ev) {
				return store.ErrEventIDConflict
			}
			outcome = store.AcceptedDuplicate
			return nil
		case store.StatusRejected, store.StatusFailed:
			// Forget the previous attempt and queue the incoming content.
			_, err := tx.Exec(ctx,
				`UPDATE events
				 SET type = $2, account_id = $3, tx_id = $4, amount = $5, ts = $6,
				     status = $7, seq = nextval('events_seq'),
				     reason = '', field = '', partial = false, remaining = 0,
				     received_at = now(), processed_at = NULL
				 WHERE event_id = $1`,
				ev.EventID, string(ev.Type), ev.AccountID, ev.TxID, ev.Amount, ev.TS, string(store.StatusReceived))
			if err != nil {
				return fmt.Errorf("postgres: accept %q: requeue: %w", ev.EventID, err)
			}
			outcome = store.AcceptedRetry
			return nil
		default:
			return fmt.Errorf("postgres: accept %q: unexpected stored status %q", ev.EventID, status)
		}
	})
	if err != nil {
		return "", err
	}
	return outcome, nil
}

// Process implements store.Store. Lock order is always event, account,
// transaction; the account row lock makes events of one account run one
// after another.
func (s *Store) Process(ctx context.Context, eventID string, maxAmount int64) (ledger.Result, error) {
	var result ledger.Result
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		ev, status, err := lockEvent(ctx, tx, eventID)
		if err != nil {
			return err
		}
		if status != store.StatusReceived {
			return store.ErrNotPending
		}

		snap := ledger.Snapshot{MaxAmount: maxAmount}

		err = tx.QueryRow(ctx,
			`SELECT balance FROM accounts WHERE account_id = $1 FOR UPDATE`,
			ev.AccountID).Scan(&snap.Balance)
		switch {
		case err == nil:
			snap.AccountExists = true
		case errors.Is(err, pgx.ErrNoRows):
			// Unknown account: Decide rejects it.
		default:
			return fmt.Errorf("postgres: process %q: lock account: %w", eventID, err)
		}

		var (
			current  ledger.Tx
			txStatus string
		)
		err = tx.QueryRow(ctx,
			`SELECT tx_id, account_id, authorized, reversed, status
			 FROM transactions WHERE tx_id = $1 FOR UPDATE`,
			ev.TxID).Scan(&current.TxID, &current.AccountID, &current.Authorized, &current.Reversed, &txStatus)
		switch {
		case err == nil:
			current.Status = ledger.TxStatus(txStatus)
			snap.Tx = &current
		case errors.Is(err, pgx.ErrNoRows):
			// No transaction with this tx_id yet.
		default:
			return fmt.Errorf("postgres: process %q: lock transaction: %w", eventID, err)
		}

		d := ledger.Decide(ev, snap)

		final := store.StatusRejected
		if d.Result.Outcome == ledger.Applied {
			final = store.StatusApplied
			if err := applyDecision(ctx, tx, ev, snap.Tx, d); err != nil {
				return fmt.Errorf("postgres: process %q: %w", eventID, err)
			}
		}

		tag, err := tx.Exec(ctx,
			`UPDATE events
			 SET status = $2, reason = $3, field = $4, partial = $5, remaining = $6, processed_at = now()
			 WHERE event_id = $1 AND status = $7`,
			eventID, string(final), string(d.Result.Reason), d.Result.Field, d.Result.Partial, d.Result.Remaining,
			string(store.StatusReceived))
		if err != nil {
			return fmt.Errorf("postgres: process %q: update event: %w", eventID, err)
		}
		if tag.RowsAffected() != 1 {
			return fmt.Errorf("postgres: process %q: event row was not updated", eventID)
		}

		result = d.Result
		return nil
	})
	if err != nil {
		return ledger.Result{}, err
	}
	return result, nil
}

// lockEvent loads the event row and locks it for the rest of the transaction.
func lockEvent(ctx context.Context, tx pgx.Tx, eventID string) (ledger.Event, store.EventStatus, error) {
	var (
		ev     ledger.Event
		typ    string
		status string
	)
	err := tx.QueryRow(ctx,
		`SELECT event_id, type, account_id, tx_id, amount, ts, status
		 FROM events WHERE event_id = $1 FOR UPDATE`,
		eventID).Scan(&ev.EventID, &typ, &ev.AccountID, &ev.TxID, &ev.Amount, &ev.TS, &status)
	if errors.Is(err, pgx.ErrNoRows) {
		return ledger.Event{}, "", store.ErrEventNotFound
	}
	if err != nil {
		return ledger.Event{}, "", fmt.Errorf("postgres: lock event %q: %w", eventID, err)
	}
	ev.Type = ledger.EventType(typ)
	ev.TS = ev.TS.UTC()
	return ev, store.EventStatus(status), nil
}

// applyDecision writes the balance and the transaction of an Applied
// decision. Both writes are conditional, as a safety net on top of the row
// locks: if the state is not the one Decide saw, nothing matches, an error is
// returned and the caller rolls back.
func applyDecision(ctx context.Context, tx pgx.Tx, ev ledger.Event, before *ledger.Tx, d ledger.Decision) error {
	tag, err := tx.Exec(ctx,
		`UPDATE accounts SET balance = balance + $2
		 WHERE account_id = $1 AND balance + $2 >= 0`,
		ev.AccountID, d.BalanceDelta)
	if err != nil {
		return fmt.Errorf("update balance: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return errors.New("update balance: account state changed, nothing written")
	}

	if before == nil {
		// Plain insert, not an upsert: if another account authorised the same
		// tx_id meanwhile, the primary key fails this transaction instead of
		// overwriting theirs; the retry is then rejected by Decide.
		_, err := tx.Exec(ctx,
			`INSERT INTO transactions (tx_id, account_id, authorized, reversed, status)
			 VALUES ($1, $2, $3, $4, $5)`,
			d.Tx.TxID, d.Tx.AccountID, d.Tx.Authorized, d.Tx.Reversed, string(d.Tx.Status))
		if err != nil {
			return fmt.Errorf("insert transaction: %w", err)
		}
		return nil
	}

	tag, err = tx.Exec(ctx,
		`UPDATE transactions SET reversed = $2, status = $3
		 WHERE tx_id = $1 AND reversed = $4 AND status = $5`,
		d.Tx.TxID, d.Tx.Reversed, string(d.Tx.Status), before.Reversed, string(before.Status))
	if err != nil {
		return fmt.Errorf("update transaction: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return errors.New("update transaction: transaction state changed, nothing written")
	}
	return nil
}

// MarkFailed implements store.Store. It returns store.ErrNotPending when the
// event is no longer RECEIVED.
func (s *Store) MarkFailed(ctx context.Context, eventID string) error {
	return s.inTx(ctx, func(tx pgx.Tx) error {
		_, status, err := lockEvent(ctx, tx, eventID)
		if err != nil {
			return err
		}
		if status != store.StatusReceived {
			return store.ErrNotPending
		}
		_, err = tx.Exec(ctx,
			`UPDATE events SET status = $2, processed_at = now() WHERE event_id = $1`,
			eventID, string(store.StatusFailed))
		if err != nil {
			return fmt.Errorf("postgres: mark failed %q: %w", eventID, err)
		}
		return nil
	})
}

// PendingEventIDs implements store.Store. A limit <= 0 means no limit.
func (s *Store) PendingEventIDs(ctx context.Context, limit int) ([]string, error) {
	var sqlLimit *int64 // NULL = LIMIT ALL
	if limit > 0 {
		l := int64(limit)
		sqlLimit = &l
	}
	rows, err := s.pool.Query(ctx,
		`SELECT event_id FROM events WHERE status = $1 ORDER BY seq LIMIT $2`,
		string(store.StatusReceived), sqlLimit)
	if err != nil {
		return nil, fmt.Errorf("postgres: pending events: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("postgres: pending events: %w", err)
	}
	return ids, nil
}

// GetEvent implements store.Store.
func (s *Store) GetEvent(ctx context.Context, eventID string) (store.EventRecord, bool, error) {
	var (
		rec         store.EventRecord
		typ         string
		status      string
		reason      string
		processedAt *time.Time
	)
	err := s.pool.QueryRow(ctx,
		`SELECT seq, event_id, type, account_id, tx_id, amount, ts,
		        status, reason, field, partial, remaining, received_at, processed_at
		 FROM events WHERE event_id = $1`,
		eventID).Scan(
		&rec.Seq, &rec.Event.EventID, &typ, &rec.Event.AccountID, &rec.Event.TxID, &rec.Event.Amount, &rec.Event.TS,
		&status, &reason, &rec.Field, &rec.Partial, &rec.Remaining, &rec.ReceivedAt, &processedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return store.EventRecord{}, false, nil
	}
	if err != nil {
		return store.EventRecord{}, false, fmt.Errorf("postgres: get event %q: %w", eventID, err)
	}
	rec.Event.Type = ledger.EventType(typ)
	rec.Event.TS = rec.Event.TS.UTC()
	rec.Status = store.EventStatus(status)
	rec.Reason = ledger.Reason(reason)
	rec.ReceivedAt = rec.ReceivedAt.UTC()
	if processedAt != nil {
		rec.ProcessedAt = processedAt.UTC()
	}
	return rec, true, nil
}

// Balance implements store.Store.
func (s *Store) Balance(ctx context.Context, accountID string) (int64, bool, error) {
	var balance int64
	err := s.pool.QueryRow(ctx,
		`SELECT balance FROM accounts WHERE account_id = $1`, accountID).Scan(&balance)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("postgres: balance of %q: %w", accountID, err)
	}
	return balance, true, nil
}

// Ping implements store.Store.
func (s *Store) Ping(ctx context.Context) error {
	if err := s.pool.Ping(ctx); err != nil {
		return fmt.Errorf("postgres: ping: %w", err)
	}
	return nil
}

// Close implements store.Store and releases the pool.
func (s *Store) Close() { s.pool.Close() }

// sameContent compares the idempotency fingerprint of two events: type,
// account, tx_id and amount. TS is informative and left out.
func sameContent(a, b ledger.Event) bool {
	return a.Type == b.Type &&
		a.AccountID == b.AccountID &&
		a.TxID == b.TxID &&
		a.Amount == b.Amount
}
