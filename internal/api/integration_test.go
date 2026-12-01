package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"saldo-tarjetas/internal/api"
	"saldo-tarjetas/internal/ledger"
	"saldo-tarjetas/internal/store/memory"
	"saldo-tarjetas/internal/worker"
)

const waitDeadline = 5 * time.Second

// service is the whole thing in-process: API + worker over a memory store.
type service struct {
	st     *memory.Store
	url    string
	client *http.Client
	stop   func() // stops the server and the worker; safe to call twice
}

func startService(t *testing.T, logger *slog.Logger) *service {
	t.Helper()
	st := newStore()
	w := worker.New(st, logger, worker.Options{
		MaxAttempts:  3,
		Backoff:      func(int) time.Duration { return 0 },
		PollInterval: 10 * time.Millisecond,
	})
	ctx, cancel := context.WithCancel(context.Background())
	go w.Run(ctx)

	srv := httptest.NewServer(api.NewHandler(st, w.Notify, logger, ledger.DefaultMaxAmount))
	client := srv.Client()
	client.Timeout = waitDeadline

	var once sync.Once
	stop := func() {
		once.Do(func() {
			srv.Close()
			cancel()
			select {
			case <-w.Done():
			case <-time.After(waitDeadline):
				t.Error("worker did not stop")
			}
		})
	}
	t.Cleanup(stop)
	return &service{st: st, url: srv.URL, client: client, stop: stop}
}

func (s *service) post(t *testing.T, body string) (int, string) {
	t.Helper()
	status, raw, err := s.tryPost(body)
	if err != nil {
		t.Fatalf("POST /events: %v", err)
	}
	return status, raw
}

// tryPost is safe to call from goroutines other than the test's.
func (s *service) tryPost(body string) (int, string, error) {
	resp, err := s.client.Post(s.url+"/events", "application/json", strings.NewReader(body))
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	return resp.StatusCode, string(raw), err
}

func (s *service) get(t *testing.T, path string) (int, map[string]any) {
	t.Helper()
	resp, err := s.client.Get(s.url + path)
	if err != nil {
		t.Fatalf("GET %s: %v", path, err)
	}
	defer resp.Body.Close()
	var m map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&m); err != nil {
		t.Fatalf("GET %s: body is not JSON: %v", path, err)
	}
	return resp.StatusCode, m
}

// waitEvent polls GET /events/{id} until it reaches the wanted status.
func (s *service) waitEvent(t *testing.T, id, want string) map[string]any {
	t.Helper()
	deadline := time.Now().Add(waitDeadline)
	for {
		status, m := s.get(t, "/events/"+id)
		if status == http.StatusOK && m["status"] == want {
			return m
		}
		if time.Now().After(deadline) {
			t.Fatalf("event %s never reached %s; last answer %d %v", id, want, status, m)
		}
		time.Sleep(time.Millisecond)
	}
}

func (s *service) balance(t *testing.T, account string) int64 {
	t.Helper()
	status, m := s.get(t, "/accounts/"+account+"/balance")
	if status != http.StatusOK {
		t.Fatalf("GET balance %s = %d %v", account, status, m)
	}
	return int64(m["balance"].(float64))
}

func TestIntegration_StatementExampleOverHTTP(t *testing.T) {
	s := startService(t, discardLogger())

	// The exact events of the statement.
	events := []string{
		`{"event_id":"e1","type":"AUTHORIZATION","account_id":"A1","tx_id":"t1","amount":100000,"ts":"2026-11-30T10:00:00Z"}`,
		`{"event_id":"e2","type":"AUTHORIZATION","account_id":"A1","tx_id":"t2","amount":50000,"ts":"2026-11-30T10:01:00Z"}`,
		`{"event_id":"e3","type":"REVERSAL","account_id":"A1","tx_id":"t2","amount":50000,"ts":"2026-11-30T10:05:00Z"}`,
	}
	for _, body := range events {
		if status, raw := s.post(t, body); status != http.StatusNoContent || raw != "" {
			t.Fatalf("POST = %d %q, want 204 with empty body", status, raw)
		}
	}
	for _, id := range []string{"e1", "e2", "e3"} {
		s.waitEvent(t, id, "APPLIED")
	}

	if got := s.balance(t, "A1"); got != 100000 {
		t.Errorf("A1 = %d, want 100000", got)
	}
	if got := s.balance(t, "A2"); got != 50000 {
		t.Errorf("A2 = %d, want 50000", got)
	}

	// Sending the whole batch again changes nothing.
	for _, body := range events {
		if status, _ := s.post(t, body); status != http.StatusNoContent {
			t.Fatalf("re-POST = %d, want 204", status)
		}
	}
	for _, id := range []string{"e1", "e2", "e3"} {
		s.waitEvent(t, id, "APPLIED")
	}
	if got := s.balance(t, "A1"); got != 100000 {
		t.Errorf("A1 after re-sending = %d, want 100000", got)
	}
}

func TestIntegration_ReversalBeforeAuthorization_RetryApplies(t *testing.T) {
	s := startService(t, discardLogger())

	rev := reversalJSON("r1", "A1", "t1", 40000)
	if status, _ := s.post(t, rev); status != http.StatusNoContent {
		t.Fatalf("POST reversal = %d", status)
	}
	m := s.waitEvent(t, "r1", "REJECTED")
	if m["reason"] != "AUTHORIZATION_NOT_FOUND" || m["retryable"] != true {
		t.Fatalf("event = %v, want AUTHORIZATION_NOT_FOUND retryable", m)
	}
	if got := s.balance(t, "A1"); got != seedA1 {
		t.Fatalf("A1 = %d, want untouched %d", got, seedA1)
	}

	if status, _ := s.post(t, authJSON("a1", "A1", "t1", 40000)); status != http.StatusNoContent {
		t.Fatalf("POST authorization = %d", status)
	}
	s.waitEvent(t, "a1", "APPLIED")
	if status, _ := s.post(t, rev); status != http.StatusNoContent {
		t.Fatalf("POST reversal retry = %d", status)
	}
	m = s.waitEvent(t, "r1", "APPLIED")
	if m["partial"] != false || m["remaining"] != float64(0) {
		t.Errorf("event = %v, want full reversal", m)
	}
	if got := s.balance(t, "A1"); got != seedA1 {
		t.Errorf("A1 = %d, want %d", got, seedA1)
	}
}

func TestIntegration_100ConcurrentDistinctAuthorizations(t *testing.T) {
	s := startService(t, discardLogger())
	const n = 100

	statuses := make([]int, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			body := authJSON(fmt.Sprintf("e%03d", i), "A1", fmt.Sprintf("t%03d", i), 1000)
			statuses[i], _, errs[i] = s.tryPost(body)
		})
	}
	wg.Wait()
	for i := range n {
		if errs[i] != nil {
			t.Fatalf("POST #%d: %v", i, errs[i])
		}
		if statuses[i] != http.StatusNoContent {
			t.Fatalf("POST #%d = %d, want 204", i, statuses[i])
		}
	}

	for i := range n {
		s.waitEvent(t, fmt.Sprintf("e%03d", i), "APPLIED")
	}
	if got := s.balance(t, "A1"); got != seedA1-n*1000 {
		t.Errorf("A1 = %d, want exactly %d", got, seedA1-n*1000)
	}
	if got := s.balance(t, "A2"); got != seedA2 {
		t.Errorf("A2 = %d, want %d", got, seedA2)
	}
}

func TestIntegration_SameEvent50TimesConcurrently_AppliedOnce(t *testing.T) {
	s := startService(t, discardLogger())
	const n = 50
	body := authJSON("e1", "A1", "t1", 1000)

	statuses := make([]int, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() { statuses[i], _, errs[i] = s.tryPost(body) })
	}
	wg.Wait()
	for i := range n {
		if errs[i] != nil {
			t.Fatalf("POST #%d: %v", i, errs[i])
		}
		if statuses[i] != http.StatusNoContent {
			t.Fatalf("POST #%d = %d, want 204", i, statuses[i])
		}
	}

	s.waitEvent(t, "e1", "APPLIED")
	// A sentinel event processed after every copy of e1 proves the queue is
	// drained before the balance is read.
	if status, _ := s.post(t, authJSON("sentinel", "A2", "t-sentinel", 1)); status != http.StatusNoContent {
		t.Fatalf("POST sentinel = %d", status)
	}
	s.waitEvent(t, "sentinel", "APPLIED")

	if got := s.balance(t, "A1"); got != seedA1-1000 {
		t.Errorf("A1 = %d, want %d (applied exactly once)", got, seedA1-1000)
	}
	if status, _ := s.post(t, body); status != http.StatusNoContent {
		t.Errorf("late duplicate = %d, want 204", status)
	}
	if got := s.balance(t, "A1"); got != seedA1-1000 {
		t.Errorf("A1 after late duplicate = %d, want %d", got, seedA1-1000)
	}
}

func TestIntegration_ConcurrentOverdraftNeverGoesNegative(t *testing.T) {
	s := startService(t, discardLogger())
	// 30 authorizations of 10000 against A2 = 50000: exactly 5 can fit.
	const n = 30
	var wg sync.WaitGroup
	errs := make([]error, n)
	for i := range n {
		wg.Go(func() {
			_, _, errs[i] = s.tryPost(authJSON(fmt.Sprintf("o%02d", i), "A2", fmt.Sprintf("ot%02d", i), 10000))
		})
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("POST #%d: %v", i, err)
		}
	}

	applied, rejected := 0, 0
	deadline := time.Now().Add(waitDeadline)
	for i := range n {
		id := fmt.Sprintf("o%02d", i)
		for {
			_, m := s.get(t, "/events/"+id)
			if m["status"] == "APPLIED" {
				applied++
				break
			}
			if m["status"] == "REJECTED" {
				if m["reason"] != "INSUFFICIENT_FUNDS" {
					t.Errorf("%s reason = %v, want INSUFFICIENT_FUNDS", id, m["reason"])
				}
				rejected++
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("event %s never finished: %v", id, m)
			}
			time.Sleep(time.Millisecond)
		}
	}
	if applied != 5 || rejected != n-5 {
		t.Errorf("applied = %d, rejected = %d; want 5 and %d", applied, rejected, n-5)
	}
	if got := s.balance(t, "A2"); got != 0 {
		t.Errorf("A2 = %d, want 0", got)
	}
}

// ---- logs -------------------------------------------------------------------

// syncBuffer is a goroutine-safe log sink.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// forbiddenKeys walks a decoded log line looking for attribute keys that must
// never exist, at any nesting level.
func forbiddenKeys(v any, path string, found *[]string) {
	switch x := v.(type) {
	case map[string]any:
		for k, child := range x {
			switch strings.ToLower(k) {
			case "amount", "balance", "remaining", "body", "authorized", "reversed", "database_url":
				*found = append(*found, path+k)
			}
			forbiddenKeys(child, path+k+".", found)
		}
	case []any:
		for _, child := range x {
			forbiddenKeys(child, path, found)
		}
	}
}

func TestLogs_EveryStepIsLoggedWithoutSensitiveData(t *testing.T) {
	var sink syncBuffer
	logger := slog.New(slog.NewJSONHandler(&sink, &slog.HandlerOptions{Level: slog.LevelDebug}))
	s := startService(t, logger)

	// Distinctive figures: none of them may ever show up in a log line.
	const (
		amount       = 73519
		otherAmount  = 73520
		a1After      = 126481 // 200000 - 73519
		a2Amount     = 13577
		a2After      = 36423 // 50000 - 13577
		rawBodyToken = "RAW-BODY-MARKER-4111111111111111"
		queryToken   = "QUERY-MARKER"
	)
	expectStatus := func(what string, got, want int) {
		t.Helper()
		if got != want {
			t.Fatalf("%s: status = %d, want %d", what, got, want)
		}
	}

	// applied
	st, _ := s.post(t, authJSON("e-applied", "A1", "t-applied", amount))
	expectStatus("applied", st, 204)
	s.waitEvent(t, "e-applied", "APPLIED")
	// duplicate
	st, _ = s.post(t, authJSON("e-applied", "A1", "t-applied", amount))
	expectStatus("duplicate", st, 204)
	// conflict
	st, _ = s.post(t, authJSON("e-applied", "A1", "t-applied", otherAmount))
	expectStatus("conflict", st, 409)
	// rejected by the ledger
	st, _ = s.post(t, reversalJSON("e-rejected", "A1", "t-unknown", amount))
	expectStatus("rejected", st, 204)
	s.waitEvent(t, "e-rejected", "REJECTED")
	// invalid: format, validation, malformed and oversized bodies
	st, _ = s.post(t, eventJSON("e-inv-string", "AUTHORIZATION", "A1", "t-inv", `"73519"`))
	expectStatus("invalid string amount", st, 400)
	st, _ = s.post(t, eventJSON("e-inv-decimal", "AUTHORIZATION", "A1", "t-inv", `73519.50`))
	expectStatus("invalid decimal amount", st, 400)
	st, _ = s.post(t, eventJSON("e-inv-negative", "AUTHORIZATION", "A1", "t-inv", `-73519`))
	expectStatus("invalid negative amount", st, 422)
	st, _ = s.post(t, eventJSON("e-inv-huge", "AUTHORIZATION", "A1", "t-inv", `73519000000000000000000000`))
	expectStatus("invalid huge amount", st, 422)
	st, _ = s.post(t, `{"event_id":"e-inv-broken","card":"`+rawBodyToken+`","amount":73519,`)
	expectStatus("malformed", st, 400)
	st, _ = s.post(t, `{"event_id":"e-inv-type","type":"AUTHORIZATION","account_id":"A1","tx_id":7,"note":"`+rawBodyToken+`","amount":73519}`)
	expectStatus("wrong typed field", st, 400)
	st, _ = s.post(t, `{"event_id":"e-inv-big","pad":"`+strings.Repeat(rawBodyToken, 3000)+`"}`)
	expectStatus("too large", st, 413)
	// transient store failure: retried, then applied
	s.st.FailNextProcess(2, errors.New("db down"))
	st, _ = s.post(t, authJSON("e-retry", "A2", "t-retry", a2Amount))
	expectStatus("retry", st, 204)
	s.waitEvent(t, "e-retry", "APPLIED")
	// persistent store failure: FAILED
	s.st.FailNextProcess(10, errors.New("db down"))
	st, _ = s.post(t, authJSON("e-failed", "A2", "t-failed", a2Amount))
	expectStatus("failed", st, 204)
	m := s.waitEvent(t, "e-failed", "FAILED")
	if m["retryable"] != true {
		t.Errorf("FAILED event retryable = %v, want true", m["retryable"])
	}
	s.st.FailNextProcess(0, nil)
	// reads, including a query string that must not be logged
	if status, _ := s.get(t, "/events/e-applied?"+queryToken+"=73519"); status != 200 {
		t.Fatalf("GET event = %d", status)
	}
	if got := s.balance(t, "A1"); got != a1After {
		t.Fatalf("A1 = %d, want %d", got, a1After)
	}
	if got := s.balance(t, "A2"); got != a2After {
		t.Fatalf("A2 = %d, want %d", got, a2After)
	}
	if status, _ := s.get(t, "/healthz"); status != 200 {
		t.Fatalf("GET healthz = %d", status)
	}
	if status, _ := s.get(t, "/events/e-unknown"); status != 404 {
		t.Fatalf("GET unknown event = %d", status)
	}

	s.stop() // everything is flushed: the worker logged "stopped"

	forbiddenText := []string{
		fmt.Sprint(amount), fmt.Sprint(otherAmount), fmt.Sprint(a1After),
		fmt.Sprint(a2Amount), fmt.Sprint(a2After),
		rawBodyToken, "4111111111111111", queryToken, `"card"`,
	}
	steps := map[string]int{}
	stepsByEvent := map[string]map[string]bool{}
	lines := strings.Split(strings.TrimSpace(sink.String()), "\n")
	if len(lines) < 20 {
		t.Fatalf("only %d log lines captured", len(lines))
	}
	for _, line := range lines {
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Errorf("log line is not valid JSON: %v\n%s", err, line)
			continue
		}
		step, _ := entry["step"].(string)
		if step == "" {
			t.Errorf("log line without a step attribute: %s", line)
		}
		if entry["msg"] != step {
			t.Errorf("msg = %v, step = %q: they should match (%s)", entry["msg"], step, line)
		}
		steps[step]++
		if id, ok := entry["event_id"].(string); ok {
			if stepsByEvent[id] == nil {
				stepsByEvent[id] = map[string]bool{}
			}
			stepsByEvent[id][step] = true
		}

		var bad []string
		forbiddenKeys(entry, "", &bad)
		if len(bad) > 0 {
			t.Errorf("sensitive attribute keys %v in log line: %s", bad, line)
		}

		// The timestamp and the random request id are the only places where
		// the forbidden digits could appear by chance; leave them out of the scan.
		delete(entry, "time")
		delete(entry, "request_id")
		scrubbed, err := json.Marshal(entry)
		if err != nil {
			t.Fatal(err)
		}
		for _, text := range forbiddenText {
			if strings.Contains(string(scrubbed), text) {
				t.Errorf("log line contains %q: %s", text, line)
			}
		}
	}

	for _, step := range []string{
		"received", "invalid", "accepted", "duplicate", "conflict",
		"applied", "rejected", "retry", "failed", "request", "worker",
	} {
		if steps[step] == 0 {
			t.Errorf("step %q never logged; steps seen: %v", step, steps)
		}
	}

	wantByEvent := map[string][]string{
		"e-applied":      {"received", "accepted", "applied", "duplicate", "conflict"},
		"e-rejected":     {"received", "accepted", "rejected"},
		"e-inv-string":   {"invalid"},
		"e-inv-negative": {"received", "invalid"},
		"e-retry":        {"received", "accepted", "retry", "applied"},
		"e-failed":       {"received", "accepted", "retry", "failed"},
	}
	for id, want := range wantByEvent {
		for _, step := range want {
			if !stepsByEvent[id][step] {
				t.Errorf("event %s: step %q not logged (got %v)", id, step, stepsByEvent[id])
			}
		}
	}
	for _, id := range []string{"e-rejected", "e-inv-string", "e-inv-negative", "e-failed"} {
		if stepsByEvent[id]["applied"] {
			t.Errorf("event %s logged as applied", id)
		}
	}
}

func TestLogs_RequestLineUsesRoutePatternAndRequestID(t *testing.T) {
	var sink syncBuffer
	logger := slog.New(slog.NewJSONHandler(&sink, &slog.HandlerOptions{Level: slog.LevelDebug}))
	h := api.NewHandler(newStore(), nil, logger, 0)

	rec := do(h, http.MethodGet, "/events/secret-looking-id?token=abc123", "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", rec.Code)
	}
	requestID := rec.Header().Get(api.HeaderRequestID)

	var requestLine map[string]any
	for _, line := range strings.Split(strings.TrimSpace(sink.String()), "\n") {
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("invalid JSON log line: %s", line)
		}
		if entry["request_id"] != requestID {
			t.Errorf("request_id = %v, want the X-Request-Id %q: %s", entry["request_id"], requestID, line)
		}
		if strings.Contains(line, "abc123") || strings.Contains(line, "token") {
			t.Errorf("query string leaked into the log: %s", line)
		}
		if entry["step"] == "request" {
			requestLine = entry
		}
	}
	if requestLine == nil {
		t.Fatal("no request line logged")
	}
	if requestLine["route"] != "GET /events/{event_id}" {
		t.Errorf("route = %v, want the mux pattern", requestLine["route"])
	}
	if requestLine["method"] != "GET" || requestLine["status"] != float64(404) {
		t.Errorf("request line = %v, want method GET status 404", requestLine)
	}
	if _, ok := requestLine["duration_ms"]; !ok {
		t.Errorf("duration_ms missing: %v", requestLine)
	}
}

func TestLogs_PanicIsLoggedAsErrorWith500(t *testing.T) {
	var sink syncBuffer
	logger := slog.New(slog.NewJSONHandler(&sink, &slog.HandlerOptions{Level: slog.LevelDebug}))
	h := api.NewHandler(&fakeStore{Store: newStore(), panicGetEvent: true}, nil, logger, 0)

	rec := do(h, http.MethodGet, "/events/e1", "")
	assertError(t, rec, http.StatusInternalServerError, "INTERNAL", "")

	var sawPanic, sawRequest bool
	for _, line := range strings.Split(strings.TrimSpace(sink.String()), "\n") {
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("invalid JSON log line: %s", line)
		}
		switch entry["step"] {
		case "panic":
			sawPanic = true
			if entry["level"] != "ERROR" {
				t.Errorf("panic line level = %v, want ERROR", entry["level"])
			}
		case "request":
			sawRequest = true
			if entry["status"] != float64(500) || entry["level"] != "ERROR" {
				t.Errorf("request line = %v, want status 500 at ERROR", entry)
			}
		}
	}
	if !sawPanic || !sawRequest {
		t.Errorf("panic logged = %v, request logged = %v; want both", sawPanic, sawRequest)
	}
}
