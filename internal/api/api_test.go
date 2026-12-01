package api_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"saldo-tarjetas/internal/api"
	"saldo-tarjetas/internal/ledger"
	"saldo-tarjetas/internal/store"
	"saldo-tarjetas/internal/store/memory"
)

const (
	seedA1 int64 = 200000
	seedA2 int64 = 50000
)

// ---- helpers ---------------------------------------------------------------

func newStore() *memory.Store {
	return memory.New(map[string]int64{"A1": seedA1, "A2": seedA2})
}

func discardLogger() *slog.Logger { return slog.New(slog.DiscardHandler) }

// newHandler builds the API over st with a counting notify.
func newHandler(st store.Store) (http.Handler, *atomic.Int64) {
	var notified atomic.Int64
	h := api.NewHandler(st, func() { notified.Add(1) }, discardLogger(), ledger.DefaultMaxAmount)
	return h, &notified
}

func do(h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func postEvent(h http.Handler, body string) *httptest.ResponseRecorder {
	return do(h, http.MethodPost, "/events", body)
}

// eventJSON builds a well-formed event body; amount is a raw JSON literal so
// tests can send anything in its place.
func eventJSON(id, typ, account, tx, amount string) string {
	return fmt.Sprintf(`{"event_id":%q,"type":%q,"account_id":%q,"tx_id":%q,"amount":%s,"ts":"2026-11-30T10:00:00Z"}`,
		id, typ, account, tx, amount)
}

func authJSON(id, account, tx string, amount int64) string {
	return eventJSON(id, "AUTHORIZATION", account, tx, fmt.Sprint(amount))
}

func reversalJSON(id, account, tx string, amount int64) string {
	return eventJSON(id, "REVERSAL", account, tx, fmt.Sprint(amount))
}

type errorResponse struct {
	Error     string `json:"error"`
	Field     string `json:"field"`
	Retryable bool   `json:"retryable"`
}

func assertError(t *testing.T, rec *httptest.ResponseRecorder, status int, code, field string) {
	t.Helper()
	if rec.Code != status {
		t.Fatalf("status = %d, want %d (body %s)", rec.Code, status, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}
	var body errorResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("error body is not JSON: %v (%s)", err, rec.Body.String())
	}
	if body.Error != code {
		t.Errorf("error = %q, want %q", body.Error, code)
	}
	if body.Field != field {
		t.Errorf("field = %q, want %q", body.Field, field)
	}
}

func assertNoContent(t *testing.T, rec *httptest.ResponseRecorder) {
	t.Helper()
	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want 204 (body %s)", rec.Code, rec.Body.String())
	}
	if rec.Body.Len() != 0 {
		t.Errorf("204 body = %q, want empty", rec.Body.String())
	}
}

func balanceOf(t *testing.T, st store.Store, account string) int64 {
	t.Helper()
	b, ok, err := st.Balance(context.Background(), account)
	if err != nil || !ok {
		t.Fatalf("Balance(%s) = ok %v, err %v", account, ok, err)
	}
	return b
}

func assertBalances(t *testing.T, st store.Store, a1, a2 int64) {
	t.Helper()
	if got := balanceOf(t, st, "A1"); got != a1 {
		t.Errorf("balance A1 = %d, want %d", got, a1)
	}
	if got := balanceOf(t, st, "A2"); got != a2 {
		t.Errorf("balance A2 = %d, want %d", got, a2)
	}
}

// assertUntouched checks that nothing was stored and no balance moved.
func assertUntouched(t *testing.T, st store.Store) {
	t.Helper()
	assertBalances(t, st, seedA1, seedA2)
	ids, err := st.PendingEventIDs(context.Background(), 0)
	if err != nil {
		t.Fatalf("PendingEventIDs: %v", err)
	}
	if len(ids) != 0 {
		t.Errorf("store has pending events %v, want none", ids)
	}
}

func mustProcess(t *testing.T, st store.Store, id string) ledger.Result {
	t.Helper()
	res, err := st.Process(context.Background(), id, 0)
	if err != nil {
		t.Fatalf("Process(%s): %v", id, err)
	}
	return res
}

func statusOf(t *testing.T, st store.Store, id string) store.EventStatus {
	t.Helper()
	rec, ok, err := st.GetEvent(context.Background(), id)
	if err != nil || !ok {
		t.Fatalf("GetEvent(%s) = ok %v, err %v", id, ok, err)
	}
	return rec.Status
}

func getJSONMap(t *testing.T, h http.Handler, path string, wantStatus int) map[string]any {
	t.Helper()
	rec := do(h, http.MethodGet, path, "")
	if rec.Code != wantStatus {
		t.Fatalf("GET %s = %d, want %d (body %s)", path, rec.Code, wantStatus, rec.Body.String())
	}
	var m map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &m); err != nil {
		t.Fatalf("GET %s body is not JSON: %v", path, err)
	}
	return m
}

// fakeStore wraps a real store and lets a test break individual methods.
type fakeStore struct {
	store.Store
	acceptErr     error
	getEventErr   error
	balanceErr    error
	pingErr       error
	panicGetEvent bool
	panicAccept   bool
}

func (f *fakeStore) Accept(ctx context.Context, ev ledger.Event) (store.AcceptOutcome, error) {
	if f.panicAccept {
		panic("accept exploded")
	}
	if f.acceptErr != nil {
		return "", f.acceptErr
	}
	return f.Store.Accept(ctx, ev)
}

func (f *fakeStore) GetEvent(ctx context.Context, id string) (store.EventRecord, bool, error) {
	if f.panicGetEvent {
		panic("get event exploded")
	}
	if f.getEventErr != nil {
		return store.EventRecord{}, false, f.getEventErr
	}
	return f.Store.GetEvent(ctx, id)
}

func (f *fakeStore) Balance(ctx context.Context, id string) (int64, bool, error) {
	if f.balanceErr != nil {
		return 0, false, f.balanceErr
	}
	return f.Store.Balance(ctx, id)
}

func (f *fakeStore) Ping(ctx context.Context) error {
	if f.pingErr != nil {
		return f.pingErr
	}
	return f.Store.Ping(ctx)
}

// ---- POST /events: accept, idempotency ------------------------------------

func TestPostEvent_Valid_204EmptyBodyAndNotify(t *testing.T) {
	st := newStore()
	h, notified := newHandler(st)

	rec := postEvent(h, authJSON("e1", "A1", "t1", 100000))
	assertNoContent(t, rec)
	if got := notified.Load(); got != 1 {
		t.Errorf("notify calls = %d, want 1", got)
	}
	if got := statusOf(t, st, "e1"); got != store.StatusReceived {
		t.Errorf("status = %s, want RECEIVED", got)
	}
	// 204 means stored, not applied: the API never moves balances.
	assertBalances(t, st, seedA1, seedA2)
}

func TestPostEvent_AcceptsHarmlessVariations(t *testing.T) {
	cases := map[string]string{
		"unknown fields ignored":   `{"event_id":"e1","type":"AUTHORIZATION","account_id":"A1","tx_id":"t1","amount":1000,"ts":"2026-11-30T10:00:00Z","extra":{"a":[1,2]}}`,
		"trailing newline":         authJSON("e1", "A1", "t1", 1000) + "\n",
		"surrounding whitespace":   "  \n" + authJSON("e1", "A1", "t1", 1000) + " \t\n",
		"ts with offset":           `{"event_id":"e1","type":"AUTHORIZATION","account_id":"A1","tx_id":"t1","amount":1000,"ts":"2026-11-30T05:00:00-05:00"}`,
		"amount exactly the cap":   authJSON("e1", "A1", "t1", ledger.DefaultMaxAmount),
		"amount one peso":          authJSON("e1", "A1", "t1", 1),
		"unknown account accepted": authJSON("e1", "NOPE", "t1", 1000), // judged by the worker, not at reception
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			st := newStore()
			h, notified := newHandler(st)
			assertNoContent(t, postEvent(h, body))
			if notified.Load() != 1 {
				t.Errorf("notify calls = %d, want 1", notified.Load())
			}
			assertBalances(t, st, seedA1, seedA2)
		})
	}
}

func TestPostEvent_Duplicate_204WithoutNotify(t *testing.T) {
	t.Run("while RECEIVED", func(t *testing.T) {
		st := newStore()
		h, notified := newHandler(st)
		assertNoContent(t, postEvent(h, authJSON("e1", "A1", "t1", 100000)))
		assertNoContent(t, postEvent(h, authJSON("e1", "A1", "t1", 100000)))
		if got := notified.Load(); got != 1 {
			t.Errorf("notify calls = %d, want 1 (duplicate must not notify)", got)
		}
		assertBalances(t, st, seedA1, seedA2)
	})

	t.Run("after APPLIED", func(t *testing.T) {
		st := newStore()
		h, notified := newHandler(st)
		assertNoContent(t, postEvent(h, authJSON("e1", "A1", "t1", 100000)))
		mustProcess(t, st, "e1")
		assertBalances(t, st, 100000, seedA2)

		assertNoContent(t, postEvent(h, authJSON("e1", "A1", "t1", 100000)))
		if got := notified.Load(); got != 1 {
			t.Errorf("notify calls = %d, want 1 (duplicate must not notify)", got)
		}
		if got := statusOf(t, st, "e1"); got != store.StatusApplied {
			t.Errorf("status = %s, want APPLIED", got)
		}
		assertBalances(t, st, 100000, seedA2) // not discounted twice
	})

	t.Run("different ts is still the same event", func(t *testing.T) {
		st := newStore()
		h, notified := newHandler(st)
		assertNoContent(t, postEvent(h, authJSON("e1", "A1", "t1", 100000)))
		other := `{"event_id":"e1","type":"AUTHORIZATION","account_id":"A1","tx_id":"t1","amount":100000,"ts":"2027-01-01T00:00:00Z"}`
		assertNoContent(t, postEvent(h, other))
		if got := notified.Load(); got != 1 {
			t.Errorf("notify calls = %d, want 1", got)
		}
	})
}

func TestPostEvent_RetryAfterRejection_204AndNotify(t *testing.T) {
	st := newStore()
	h, notified := newHandler(st)

	// A reversal that outran its authorization is rejected...
	assertNoContent(t, postEvent(h, reversalJSON("r1", "A1", "t1", 30000)))
	if res := mustProcess(t, st, "r1"); res.Reason != ledger.ReasonAuthorizationNotFound {
		t.Fatalf("reason = %q, want AUTHORIZATION_NOT_FOUND", res.Reason)
	}
	assertBalances(t, st, seedA1, seedA2)

	// ...and sending it again queues it for a new evaluation.
	assertNoContent(t, postEvent(h, reversalJSON("r1", "A1", "t1", 30000)))
	if got := notified.Load(); got != 2 {
		t.Errorf("notify calls = %d, want 2 (retry must notify)", got)
	}
	if got := statusOf(t, st, "r1"); got != store.StatusReceived {
		t.Errorf("status = %s, want RECEIVED again", got)
	}
	assertBalances(t, st, seedA1, seedA2)
}

func TestPostEvent_RetryAfterFailed_204AndNotify(t *testing.T) {
	st := newStore()
	h, notified := newHandler(st)
	assertNoContent(t, postEvent(h, authJSON("e1", "A1", "t1", 1000)))
	if err := st.MarkFailed(context.Background(), "e1"); err != nil {
		t.Fatal(err)
	}
	assertNoContent(t, postEvent(h, authJSON("e1", "A1", "t1", 1000)))
	if got := notified.Load(); got != 2 {
		t.Errorf("notify calls = %d, want 2", got)
	}
	if got := statusOf(t, st, "e1"); got != store.StatusReceived {
		t.Errorf("status = %s, want RECEIVED again", got)
	}
}

func TestPostEvent_SameEventIDDifferentContent_409(t *testing.T) {
	variants := map[string]string{
		"different amount":  authJSON("e1", "A1", "t1", 99999),
		"different account": authJSON("e1", "A2", "t1", 100000),
		"different tx_id":   authJSON("e1", "A1", "t9", 100000),
		"different type":    reversalJSON("e1", "A1", "t1", 100000),
	}
	for _, applied := range []bool{false, true} {
		for name, body := range variants {
			t.Run(fmt.Sprintf("%s/applied=%v", name, applied), func(t *testing.T) {
				st := newStore()
				h, notified := newHandler(st)
				assertNoContent(t, postEvent(h, authJSON("e1", "A1", "t1", 100000)))
				wantA1 := seedA1
				if applied {
					mustProcess(t, st, "e1")
					wantA1 = 100000
				}

				rec := postEvent(h, body)
				assertError(t, rec, http.StatusConflict, "EVENT_ID_CONFLICT", "")
				if got := notified.Load(); got != 1 {
					t.Errorf("notify calls = %d, want 1 (conflict must not notify)", got)
				}
				assertBalances(t, st, wantA1, seedA2)

				// The stored event is still the original one.
				stored, _, _ := st.GetEvent(context.Background(), "e1")
				if stored.Event.Amount != 100000 || stored.Event.AccountID != "A1" ||
					stored.Event.TxID != "t1" || stored.Event.Type != ledger.Authorization {
					t.Errorf("stored event was overwritten: %+v", stored.Event)
				}
			})
		}
	}
}

// ---- POST /events: strict amount ------------------------------------------

func TestPostEvent_StrictAmount_400InvalidFormat(t *testing.T) {
	const prefix = `{"event_id":"e1","type":"AUTHORIZATION","account_id":"A1","tx_id":"t1","ts":"2026-11-30T10:00:00Z"`
	cases := map[string]string{
		"string":             prefix + `,"amount":"50000"}`,
		"decimal":            prefix + `,"amount":50000.5}`,
		"decimal zero cents": prefix + `,"amount":50000.00}`,
		"exponent":           prefix + `,"amount":5e4}`,
		"upper exponent":     prefix + `,"amount":5E4}`,
		"null":               prefix + `,"amount":null}`,
		"missing":            prefix + `}`,
		"true":               prefix + `,"amount":true}`,
		"false":              prefix + `,"amount":false}`,
		"array":              prefix + `,"amount":[50000]}`,
		"object":             prefix + `,"amount":{"value":50000}}`,
		"empty string":       prefix + `,"amount":""}`,
		"negative decimal":   prefix + `,"amount":-1.0}`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			st := newStore()
			h, notified := newHandler(st)
			rec := postEvent(h, body)
			assertError(t, rec, http.StatusBadRequest, "INVALID_FORMAT", "amount")
			if notified.Load() != 0 {
				t.Error("notify called for an invalid event")
			}
			assertUntouched(t, st)
		})
	}
}

func TestPostEvent_AmountBeyondInt64_422OutOfRange(t *testing.T) {
	// decode.go documents: a well-formed integer that does not fit in int64
	// is out of range (422 AMOUNT_OUT_OF_RANGE, field amount).
	cases := map[string]string{
		"int64 max + 1":  "9223372036854775808",
		"huge":           "99999999999999999999999999999999999999",
		"int64 min - 1":  "-9223372036854775809",
		"huge negative":  "-99999999999999999999999999999999999999",
		"uint64 max + 1": "18446744073709551616",
	}
	for name, amount := range cases {
		t.Run(name, func(t *testing.T) {
			st := newStore()
			h, notified := newHandler(st)
			rec := postEvent(h, eventJSON("e1", "AUTHORIZATION", "A1", "t1", amount))
			if rec.Code < 400 || rec.Code > 499 {
				t.Fatalf("status = %d, want a 4xx", rec.Code)
			}
			assertError(t, rec, http.StatusUnprocessableEntity, "AMOUNT_OUT_OF_RANGE", "amount")
			if notified.Load() != 0 {
				t.Error("notify called for an invalid event")
			}
			assertUntouched(t, st)
		})
	}
}

// ---- POST /events: 422 from ledger.Validate --------------------------------

func TestPostEvent_Validation_422(t *testing.T) {
	cases := []struct {
		name  string
		body  string
		code  string
		field string
	}{
		{"amount zero", authJSON("e1", "A1", "t1", 0), "INVALID_AMOUNT", ""},
		{"amount negative zero", eventJSON("e1", "AUTHORIZATION", "A1", "t1", "-0"), "INVALID_AMOUNT", ""},
		{"amount negative", authJSON("e1", "A1", "t1", -50000), "INVALID_AMOUNT", ""},
		{"amount int64 min", eventJSON("e1", "AUTHORIZATION", "A1", "t1", "-9223372036854775808"), "INVALID_AMOUNT", ""},
		{"amount above cap", authJSON("e1", "A1", "t1", ledger.DefaultMaxAmount+1), "AMOUNT_OUT_OF_RANGE", ""},
		{"amount int64 max", eventJSON("e1", "AUTHORIZATION", "A1", "t1", "9223372036854775807"), "AMOUNT_OUT_OF_RANGE", ""},
		{"unknown type", eventJSON("e1", "REFUND", "A1", "t1", "1000"), "UNKNOWN_EVENT_TYPE", ""},
		{"lowercase type", eventJSON("e1", "authorization", "A1", "t1", "1000"), "UNKNOWN_EVENT_TYPE", ""},
		{"mixed case type", eventJSON("e1", "Reversal", "A1", "t1", "1000"), "UNKNOWN_EVENT_TYPE", ""},
		{"type with spaces", eventJSON("e1", " AUTHORIZATION ", "A1", "t1", "1000"), "UNKNOWN_EVENT_TYPE", ""},
		{"empty event_id", eventJSON("", "AUTHORIZATION", "A1", "t1", "1000"), "INVALID_EVENT", "event_id"},
		{"empty type", eventJSON("e1", "", "A1", "t1", "1000"), "INVALID_EVENT", "type"},
		{"empty account_id", eventJSON("e1", "AUTHORIZATION", "", "t1", "1000"), "INVALID_EVENT", "account_id"},
		{"empty tx_id", eventJSON("e1", "AUTHORIZATION", "A1", "", "1000"), "INVALID_EVENT", "tx_id"},
	}
	for _, missing := range []string{"event_id", "type", "account_id", "tx_id", "ts"} {
		full := map[string]any{
			"event_id": "e1", "type": "AUTHORIZATION", "account_id": "A1",
			"tx_id": "t1", "amount": 1000, "ts": "2026-11-30T10:00:00Z",
		}
		delete(full, missing)
		b, err := json.Marshal(full)
		if err != nil {
			t.Fatal(err)
		}
		cases = append(cases, struct {
			name  string
			body  string
			code  string
			field string
		}{"missing " + missing, string(b), "INVALID_EVENT", missing})
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := newStore()
			h, notified := newHandler(st)
			rec := postEvent(h, tc.body)
			assertError(t, rec, http.StatusUnprocessableEntity, tc.code, tc.field)
			if notified.Load() != 0 {
				t.Error("notify called for an invalid event")
			}
			assertUntouched(t, st)
		})
	}
}

func TestPostEvent_CustomMaxAmount(t *testing.T) {
	st := newStore()
	h := api.NewHandler(st, nil, discardLogger(), 1000) // nil notify is allowed

	assertError(t, postEvent(h, authJSON("e1", "A1", "t1", 1001)),
		http.StatusUnprocessableEntity, "AMOUNT_OUT_OF_RANGE", "")
	assertUntouched(t, st)
	assertNoContent(t, postEvent(h, authJSON("e2", "A1", "t2", 1000)))
}

func TestNewHandler_NilLoggerAndNotify(t *testing.T) {
	prev := slog.Default()
	slog.SetDefault(discardLogger())
	t.Cleanup(func() { slog.SetDefault(prev) })

	st := newStore()
	h := api.NewHandler(st, nil, nil, 0) // 0 falls back to the ledger default cap

	if rec := do(h, http.MethodGet, "/accounts/A1/balance", ""); rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	assertError(t, postEvent(h, authJSON("e1", "A1", "t1", ledger.DefaultMaxAmount+1)),
		http.StatusUnprocessableEntity, "AMOUNT_OUT_OF_RANGE", "")
	assertUntouched(t, st)
}

// ---- POST /events: malformed bodies ---------------------------------------

func TestPostEvent_MalformedBody_400(t *testing.T) {
	valid := authJSON("e1", "A1", "t1", 1000)
	const head = `{"event_id":"e1","type":"AUTHORIZATION","account_id":"A1","tx_id":"t1","amount":1000`
	cases := []struct {
		name  string
		body  string
		field string
	}{
		{"empty body", "", "body"},
		{"only whitespace", "   \n", "body"},
		{"truncated json", `{"event_id":"e1","type":`, "body"},
		{"not json", "event_id=e1&amount=1000", "body"},
		{"array body", `[]`, "body"},
		{"array of events", `[` + valid + `]`, "body"},
		{"null body", `null`, "body"},
		{"string body", `"hello"`, "body"},
		{"number body", `42`, "body"},
		{"trailing object", valid + valid, "body"},
		{"trailing garbage", valid + " x", "body"},
		{"trailing comma value", valid + ",1", "body"},
		{"amount with leading plus", eventJSON("e1", "AUTHORIZATION", "A1", "t1", "+1000"), "body"},
		{"amount with leading zeros", eventJSON("e1", "AUTHORIZATION", "A1", "t1", "001000"), "body"},
		{"amount hex", eventJSON("e1", "AUTHORIZATION", "A1", "t1", "0x10"), "body"},
		{"amount NaN", eventJSON("e1", "AUTHORIZATION", "A1", "t1", "NaN"), "body"},
		{"event_id number", `{"event_id":123,"type":"AUTHORIZATION","account_id":"A1","tx_id":"t1","amount":1000,"ts":"2026-11-30T10:00:00Z"}`, "event_id"},
		{"event_id null", `{"event_id":null,"type":"AUTHORIZATION","account_id":"A1","tx_id":"t1","amount":1000,"ts":"2026-11-30T10:00:00Z"}`, "event_id"},
		{"type number", `{"event_id":"e1","type":1,"account_id":"A1","tx_id":"t1","amount":1000,"ts":"2026-11-30T10:00:00Z"}`, "type"},
		{"type array", `{"event_id":"e1","type":["AUTHORIZATION"],"account_id":"A1","tx_id":"t1","amount":1000,"ts":"2026-11-30T10:00:00Z"}`, "type"},
		{"account_id bool", `{"event_id":"e1","type":"AUTHORIZATION","account_id":true,"tx_id":"t1","amount":1000,"ts":"2026-11-30T10:00:00Z"}`, "account_id"},
		{"account_id null", `{"event_id":"e1","type":"AUTHORIZATION","account_id":null,"tx_id":"t1","amount":1000,"ts":"2026-11-30T10:00:00Z"}`, "account_id"},
		{"tx_id object", `{"event_id":"e1","type":"AUTHORIZATION","account_id":"A1","tx_id":{"id":"t1"},"amount":1000,"ts":"2026-11-30T10:00:00Z"}`, "tx_id"},
		{"tx_id number", `{"event_id":"e1","type":"AUTHORIZATION","account_id":"A1","tx_id":7,"amount":1000,"ts":"2026-11-30T10:00:00Z"}`, "tx_id"},
		{"ts number", head + `,"ts":1764496800}`, "ts"},
		{"ts null", head + `,"ts":null}`, "ts"},
		{"ts empty string", head + `,"ts":""}`, "ts"},
		{"ts date only", head + `,"ts":"2026-11-30"}`, "ts"},
		{"ts without zone", head + `,"ts":"2026-11-30T10:00:00"}`, "ts"},
		{"ts with space separator", head + `,"ts":"2026-11-30 10:00:00Z"}`, "ts"},
		{"ts impossible date", head + `,"ts":"2026-02-30T10:00:00Z"}`, "ts"},
		{"ts garbage", head + `,"ts":"yesterday"}`, "ts"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := newStore()
			h, notified := newHandler(st)
			rec := postEvent(h, tc.body)
			assertError(t, rec, http.StatusBadRequest, "INVALID_FORMAT", tc.field)
			if notified.Load() != 0 {
				t.Error("notify called for an invalid event")
			}
			assertUntouched(t, st)
		})
	}
}

func TestPostEvent_BodyTooLarge_413(t *testing.T) {
	padding := strings.Repeat("a", api.MaxBodyBytes)
	cases := map[string]string{
		"oversized field":              `{"event_id":"e1","type":"AUTHORIZATION","account_id":"A1","tx_id":"t1","amount":1000,"ts":"2026-11-30T10:00:00Z","pad":"` + padding + `"}`,
		"valid event then huge blanks": authJSON("e1", "A1", "t1", 1000) + strings.Repeat(" ", api.MaxBodyBytes),
		"endless garbage":              padding + padding,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			st := newStore()
			h, notified := newHandler(st)
			rec := postEvent(h, body)
			if name == "endless garbage" {
				// Not JSON at all: refused as soon as the first bytes are read.
				if rec.Code != http.StatusBadRequest && rec.Code != http.StatusRequestEntityTooLarge {
					t.Fatalf("status = %d, want 400 or 413", rec.Code)
				}
			} else {
				assertError(t, rec, http.StatusRequestEntityTooLarge, "INVALID_FORMAT", "body")
			}
			if notified.Load() != 0 {
				t.Error("notify called for an oversized body")
			}
			assertUntouched(t, st)
		})
	}

	t.Run("body just under the limit is accepted", func(t *testing.T) {
		st := newStore()
		h, _ := newHandler(st)
		base := `{"event_id":"e1","type":"AUTHORIZATION","account_id":"A1","tx_id":"t1","amount":1000,"ts":"2026-11-30T10:00:00Z","pad":""}`
		body := strings.Replace(base, `"pad":""`, `"pad":"`+strings.Repeat("a", api.MaxBodyBytes-len(base))+`"`, 1)
		if len(body) != api.MaxBodyBytes {
			t.Fatalf("test bug: body is %d bytes", len(body))
		}
		assertNoContent(t, postEvent(h, body))
	})
}

// ---- store failures ---------------------------------------------------------

func assertUnavailable(t *testing.T, rec *httptest.ResponseRecorder) {
	t.Helper()
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503 (body %s)", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Retry-After"); got == "" {
		t.Error("Retry-After header missing")
	}
	var body errorResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("body is not JSON: %v", err)
	}
	if body.Error != "UNAVAILABLE" || !body.Retryable {
		t.Errorf("body = %+v, want error UNAVAILABLE retryable true", body)
	}
	if strings.Contains(rec.Body.String(), "connection refused") {
		t.Errorf("internal error text leaked to the client: %s", rec.Body.String())
	}
}

func TestPostEvent_StoreFailure_503Retryable(t *testing.T) {
	mem := newStore()
	st := &fakeStore{Store: mem, acceptErr: errors.New("dial tcp: connection refused")}
	h, notified := newHandler(st)

	rec := postEvent(h, authJSON("e1", "A1", "t1", 1000))
	assertUnavailable(t, rec)
	if notified.Load() != 0 {
		t.Error("notify called although nothing was stored")
	}
	assertUntouched(t, mem)

	// Once the store is back, the processor's retry of the same event works.
	st.acceptErr = nil
	assertNoContent(t, postEvent(h, authJSON("e1", "A1", "t1", 1000)))
	if notified.Load() != 1 {
		t.Errorf("notify calls = %d, want 1", notified.Load())
	}
}

func TestReads_StoreFailure_503Retryable(t *testing.T) {
	boom := errors.New("dial tcp: connection refused")
	t.Run("GET event", func(t *testing.T) {
		h, _ := newHandler(&fakeStore{Store: newStore(), getEventErr: boom})
		assertUnavailable(t, do(h, http.MethodGet, "/events/e1", ""))
	})
	t.Run("GET balance", func(t *testing.T) {
		h, _ := newHandler(&fakeStore{Store: newStore(), balanceErr: boom})
		assertUnavailable(t, do(h, http.MethodGet, "/accounts/A1/balance", ""))
	})
}

// ---- GET /events/{id} -------------------------------------------------------

func TestGetEvent_Received(t *testing.T) {
	st := newStore()
	h, _ := newHandler(st)
	assertNoContent(t, postEvent(h, authJSON("e1", "A1", "t1", 100000)))

	m := getJSONMap(t, h, "/events/e1", http.StatusOK)
	want := map[string]any{
		"event_id": "e1", "tx_id": "t1", "account_id": "A1",
		"type": "AUTHORIZATION", "status": "RECEIVED", "retryable": false,
	}
	for k, v := range want {
		if m[k] != v {
			t.Errorf("%s = %v, want %v", k, m[k], v)
		}
	}
	for _, absent := range []string{"partial", "remaining", "reason", "field", "amount"} {
		if _, ok := m[absent]; ok {
			t.Errorf("%q must not be present for a RECEIVED event: %v", absent, m)
		}
	}
}

func TestGetEvent_Applied_PartialAndRemainingPresent(t *testing.T) {
	st := newStore()
	h, _ := newHandler(st)
	for _, body := range []string{
		authJSON("e1", "A1", "t1", 100000),
		reversalJSON("e2", "A1", "t1", 30000),
		reversalJSON("e3", "A1", "t1", 70000),
	} {
		assertNoContent(t, postEvent(h, body))
	}
	for _, id := range []string{"e1", "e2", "e3"} {
		mustProcess(t, st, id)
	}

	cases := []struct {
		id        string
		partial   bool
		remaining float64
	}{
		{"e1", false, 100000}, // authorization: everything is still reversible
		{"e2", true, 70000},   // partial reversal
		{"e3", false, 0},      // full reversal: zero values must still be present
	}
	for _, tc := range cases {
		t.Run(tc.id, func(t *testing.T) {
			m := getJSONMap(t, h, "/events/"+tc.id, http.StatusOK)
			if m["status"] != "APPLIED" {
				t.Fatalf("status = %v, want APPLIED", m["status"])
			}
			partial, ok := m["partial"]
			if !ok || partial != tc.partial {
				t.Errorf("partial = %v (present %v), want %v", partial, ok, tc.partial)
			}
			remaining, ok := m["remaining"]
			if !ok || remaining != tc.remaining {
				t.Errorf("remaining = %v (present %v), want %v", remaining, ok, tc.remaining)
			}
			if m["retryable"] != false {
				t.Errorf("retryable = %v, want false", m["retryable"])
			}
			if _, ok := m["reason"]; ok {
				t.Errorf("reason must be absent for APPLIED: %v", m)
			}
			if _, ok := m["amount"]; ok {
				t.Errorf("amount must not be echoed: %v", m)
			}
		})
	}
	assertBalances(t, st, seedA1, seedA2)
}

func TestGetEvent_Rejected_ReasonAndRetryable(t *testing.T) {
	cases := []struct {
		name      string
		setup     []string // events accepted and processed first
		body      string
		id        string
		reason    string
		retryable bool
	}{
		{"authorization not found is retryable", nil,
			reversalJSON("r1", "A1", "t1", 1000), "r1", "AUTHORIZATION_NOT_FOUND", true},
		{"insufficient funds", nil,
			authJSON("e1", "A2", "t1", seedA2+1), "e1", "INSUFFICIENT_FUNDS", false},
		{"unknown account", nil,
			authJSON("e1", "ZZ", "t1", 1000), "e1", "UNKNOWN_ACCOUNT", false},
		{"tx already exists", []string{authJSON("e1", "A1", "t1", 1000)},
			authJSON("e2", "A1", "t1", 1000), "e2", "TX_ALREADY_EXISTS", false},
		{"exceeds reversible", []string{authJSON("e1", "A1", "t1", 1000)},
			reversalJSON("r1", "A1", "t1", 1001), "r1", "EXCEEDS_REVERSIBLE", false},
		{"account mismatch", []string{authJSON("e1", "A1", "t1", 1000)},
			reversalJSON("r1", "A2", "t1", 1000), "r1", "ACCOUNT_MISMATCH", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := newStore()
			h, _ := newHandler(st)
			for _, body := range tc.setup {
				assertNoContent(t, postEvent(h, body))
			}
			ids, _ := st.PendingEventIDs(context.Background(), 0)
			for _, id := range ids {
				mustProcess(t, st, id)
			}
			a1, a2 := balanceOf(t, st, "A1"), balanceOf(t, st, "A2")

			assertNoContent(t, postEvent(h, tc.body))
			mustProcess(t, st, tc.id)

			m := getJSONMap(t, h, "/events/"+tc.id, http.StatusOK)
			if m["status"] != "REJECTED" {
				t.Fatalf("status = %v, want REJECTED", m["status"])
			}
			if m["reason"] != tc.reason {
				t.Errorf("reason = %v, want %s", m["reason"], tc.reason)
			}
			if m["retryable"] != tc.retryable {
				t.Errorf("retryable = %v, want %v", m["retryable"], tc.retryable)
			}
			for _, absent := range []string{"partial", "remaining"} {
				if _, ok := m[absent]; ok {
					t.Errorf("%q must be absent for REJECTED: %v", absent, m)
				}
			}
			assertBalances(t, st, a1, a2) // a rejection never moves money
		})
	}
}

func TestGetEvent_Failed_Retryable(t *testing.T) {
	st := newStore()
	h, _ := newHandler(st)
	assertNoContent(t, postEvent(h, authJSON("e1", "A1", "t1", 1000)))
	if err := st.MarkFailed(context.Background(), "e1"); err != nil {
		t.Fatal(err)
	}

	m := getJSONMap(t, h, "/events/e1", http.StatusOK)
	if m["status"] != "FAILED" {
		t.Errorf("status = %v, want FAILED", m["status"])
	}
	if m["retryable"] != true {
		t.Errorf("retryable = %v, want true", m["retryable"])
	}
	assertBalances(t, st, seedA1, seedA2)
}

func TestGetEvent_Unknown_404(t *testing.T) {
	h, _ := newHandler(newStore())
	assertError(t, do(h, http.MethodGet, "/events/nope", ""), http.StatusNotFound, "EVENT_NOT_FOUND", "")
}

// ---- GET /accounts/{id}/balance, /healthz, routing --------------------------

func TestGetBalance(t *testing.T) {
	st := newStore()
	h, _ := newHandler(st)

	for account, want := range map[string]float64{"A1": 200000, "A2": 50000} {
		m := getJSONMap(t, h, "/accounts/"+account+"/balance", http.StatusOK)
		if m["account_id"] != account || m["balance"] != want {
			t.Errorf("body = %v, want account_id %s balance %v", m, account, want)
		}
	}

	// The balance read reflects what the worker applied.
	assertNoContent(t, postEvent(h, authJSON("e1", "A1", "t1", 100000)))
	mustProcess(t, st, "e1")
	if m := getJSONMap(t, h, "/accounts/A1/balance", http.StatusOK); m["balance"] != float64(100000) {
		t.Errorf("balance = %v, want 100000", m["balance"])
	}

	assertError(t, do(h, http.MethodGet, "/accounts/ZZ/balance", ""), http.StatusNotFound, "ACCOUNT_NOT_FOUND", "")
}

func TestHealthz(t *testing.T) {
	t.Run("ok", func(t *testing.T) {
		h, _ := newHandler(newStore())
		m := getJSONMap(t, h, "/healthz", http.StatusOK)
		if m["status"] != "ok" {
			t.Errorf("body = %v, want status ok", m)
		}
	})
	t.Run("ping fails", func(t *testing.T) {
		h, _ := newHandler(&fakeStore{Store: newStore(), pingErr: errors.New("dial tcp: connection refused")})
		assertUnavailable(t, do(h, http.MethodGet, "/healthz", ""))
	})
}

func TestRouting_UnknownPathAndMethod(t *testing.T) {
	st := newStore()
	h, _ := newHandler(st)
	cases := []struct {
		method, path string
		want         int
	}{
		{http.MethodGet, "/nope", http.StatusNotFound},
		{http.MethodGet, "/events", http.StatusMethodNotAllowed},
		{http.MethodPut, "/events", http.StatusMethodNotAllowed},
		{http.MethodDelete, "/events/e1", http.StatusMethodNotAllowed},
		{http.MethodPost, "/accounts/A1/balance", http.StatusMethodNotAllowed},
	}
	for _, tc := range cases {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			rec := do(h, tc.method, tc.path, authJSON("e1", "A1", "t1", 1000))
			if rec.Code != tc.want {
				t.Errorf("status = %d, want %d", rec.Code, tc.want)
			}
			if rec.Header().Get(api.HeaderRequestID) == "" {
				t.Error("X-Request-Id missing")
			}
			assertUntouched(t, st)
		})
	}
}

// ---- middleware -------------------------------------------------------------

func TestRequestID_PresentAndUnique(t *testing.T) {
	h, _ := newHandler(newStore())
	pattern := regexp.MustCompile(`^[0-9a-f]{16}$`)
	seen := map[string]bool{}

	requests := []struct{ method, path, body string }{
		{http.MethodPost, "/events", authJSON("e1", "A1", "t1", 1000)},      // 204
		{http.MethodPost, "/events", authJSON("e1", "A1", "t1", 1000)},      // 204 duplicate
		{http.MethodPost, "/events", authJSON("e1", "A1", "t1", 2000)},      // 409
		{http.MethodPost, "/events", `{"amount":"1"}`},                      // 400
		{http.MethodPost, "/events", authJSON("e2", "A1", "t2", 0)},         // 422
		{http.MethodGet, "/events/e1", ""},                                  // 200
		{http.MethodGet, "/events/nope", ""},                                // 404
		{http.MethodGet, "/accounts/A1/balance", ""},                        // 200
		{http.MethodGet, "/healthz", ""},                                    // 200
		{http.MethodGet, "/does-not-exist", ""},                             // 404 unmatched
		{http.MethodPost, "/events", strings.Repeat("x", api.MaxBodyBytes)}, // 400
	}
	for _, rq := range requests {
		rec := do(h, rq.method, rq.path, rq.body)
		id := rec.Header().Get(api.HeaderRequestID)
		if !pattern.MatchString(id) {
			t.Errorf("%s %s: X-Request-Id = %q, want 16 hex chars", rq.method, rq.path, id)
		}
		if seen[id] {
			t.Errorf("request id %q repeated", id)
		}
		seen[id] = true
	}
}

func TestRequestID_ClientValueIsNotTrusted(t *testing.T) {
	h, _ := newHandler(newStore())
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	req.Header.Set(api.HeaderRequestID, "client-supplied\ninjected")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if got := rec.Header().Get(api.HeaderRequestID); strings.Contains(got, "client") {
		t.Errorf("X-Request-Id = %q, must be generated by the server", got)
	}
}

func TestPanic_500InternalAndServerKeepsServing(t *testing.T) {
	mem := newStore()
	st := &fakeStore{Store: mem, panicGetEvent: true, panicAccept: true}
	h, notified := newHandler(st)
	srv := httptest.NewServer(h)
	defer srv.Close()
	client := srv.Client()
	client.Timeout = 5 * time.Second

	check500 := func(resp *http.Response, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("request failed (connection dropped?): %v", err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusInternalServerError {
			t.Fatalf("status = %d, want 500 (body %s)", resp.StatusCode, raw)
		}
		var body errorResponse
		if err := json.Unmarshal(raw, &body); err != nil || body.Error != "INTERNAL" {
			t.Errorf("body = %s, want error INTERNAL", raw)
		}
		if strings.Contains(string(raw), "exploded") {
			t.Errorf("panic text leaked to the client: %s", raw)
		}
		if resp.Header.Get(api.HeaderRequestID) == "" {
			t.Error("X-Request-Id missing on 500")
		}
	}

	check500(client.Get(srv.URL + "/events/e1"))
	check500(client.Post(srv.URL+"/events", "application/json", strings.NewReader(authJSON("e1", "A1", "t1", 1000))))
	if notified.Load() != 0 {
		t.Error("notify called although Accept panicked")
	}
	assertUntouched(t, mem)

	// The server survived both panics.
	for range 3 {
		resp, err := client.Get(srv.URL + "/accounts/A1/balance")
		if err != nil {
			t.Fatalf("server stopped serving after a panic: %v", err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200", resp.StatusCode)
		}
	}
	st.panicAccept = false
	resp, err := client.Post(srv.URL+"/events", "application/json", strings.NewReader(authJSON("e1", "A1", "t1", 1000)))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("status = %d, want 204 once the store recovered", resp.StatusCode)
	}
}
