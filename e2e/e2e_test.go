//go:build e2e

// Package e2e_test is the end-to-end suite (scenarios E1-E12).
//
// It builds the real server binary, starts one process per scenario against a
// throw-away Postgres schema and talks to it over real HTTP. Reception is
// asynchronous (204), so every verdict is read by polling GET /events/{id}
// until it is final.
//
// Run with:
//
//	set -a && . ./dev.env && set +a && go test -tags e2e -race -count=1 -v ./e2e/
package e2e_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	initialA1 = 200_000
	initialA2 = 50_000

	startTimeout = 20 * time.Second       // schema bootstrap + first /healthz
	finalTimeout = 15 * time.Second       // an event leaving RECEIVED
	stopTimeout  = 15 * time.Second       // graceful shutdown after SIGTERM
	pollEvery    = 10 * time.Millisecond  // polling period, always under a deadline
	lockTimeout  = 300 * time.Millisecond // E11: makes the worker's row lock fail fast

	statusReceived = "RECEIVED"
	statusApplied  = "APPLIED"
	statusRejected = "REJECTED"
	statusFailed   = "FAILED"

	eventTS = "2026-11-30T10:00:00Z"
)

// serverBin is the real server binary, built once by TestMain.
var serverBin string

func TestMain(m *testing.M) {
	os.Exit(runMain(m))
}

func runMain(m *testing.M) int {
	if os.Getenv("TEST_DATABASE_URL") == "" {
		return m.Run() // every test skips itself
	}
	dir, err := os.MkdirTemp("", "saldo-e2e-")
	if err != nil {
		fmt.Fprintln(os.Stderr, "e2e: temp dir:", err)
		return 1
	}
	defer os.RemoveAll(dir)

	// The binary is built with the race detector: a data race inside the
	// service prints a non-JSON report and exits non-zero, and both are
	// asserted when each server stops.
	serverBin = filepath.Join(dir, "server")
	build := exec.Command("go", "build", "-race", "-o", serverBin, "./cmd/server")
	build.Dir = ".." // module root
	if out, err := build.CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "e2e: build server: %v\n%s", err, out)
		return 1
	}
	return m.Run()
}

// ---------------------------------------------------------------------------
// Database: one throw-away schema per scenario
// ---------------------------------------------------------------------------

// database is the isolated schema of one scenario.
type database struct {
	t      *testing.T
	schema string
	url    string // base URL + search_path=<schema>; secret, never logged
}

// newDatabase creates a schema with a random name and drops it on cleanup.
func newDatabase(t *testing.T) *database {
	t.Helper()
	base := os.Getenv("TEST_DATABASE_URL")
	if base == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping end-to-end test")
	}
	u, err := url.Parse(base)
	if err != nil || !strings.HasPrefix(u.Scheme, "postgres") {
		t.Fatal("TEST_DATABASE_URL must be a postgres:// URL")
	}
	ctx := context.Background()

	suffix := make([]byte, 8)
	if _, err := rand.Read(suffix); err != nil {
		t.Fatal(err)
	}
	schema := "e2e_" + hex.EncodeToString(suffix)
	quoted := pgx.Identifier{schema}.Sanitize()

	admin, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatalf("connect to TEST_DATABASE_URL: %v", scrub(err))
	}
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+quoted); err != nil {
		admin.Close(ctx)
		t.Fatalf("create schema: %v", scrub(err))
	}
	// Registered first, so it runs last: after servers and connections are gone.
	t.Cleanup(func() {
		if _, err := admin.Exec(ctx, "DROP SCHEMA "+quoted+" CASCADE"); err != nil {
			t.Errorf("drop schema %s: %v", schema, scrub(err))
		}
		admin.Close(ctx)
	})

	return &database{t: t, schema: schema, url: withParam(t, base, "search_path", schema)}
}

// withParam returns rawURL with one more query parameter. pgx forwards the
// parameters it does not know to Postgres as session runtime parameters.
func withParam(t *testing.T, rawURL, key, value string) string {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatal("database URL is not a valid URL")
	}
	q := u.Query()
	q.Set(key, value)
	u.RawQuery = q.Encode()
	return u.String()
}

// connect opens a direct connection to the scenario's schema.
func (db *database) connect() *pgx.Conn {
	db.t.Helper()
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, db.url)
	if err != nil {
		db.t.Fatalf("connect to schema: %v", scrub(err))
	}
	db.t.Cleanup(func() { conn.Close(ctx) })
	return conn
}

// queryInt runs a query returning one integer on its own connection.
func (db *database) queryInt(sql string, args ...any) int64 {
	db.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, db.url)
	if err != nil {
		db.t.Fatalf("connect to schema: %v", scrub(err))
	}
	defer conn.Close(ctx)
	var n int64
	if err := conn.QueryRow(ctx, sql, args...).Scan(&n); err != nil {
		db.t.Fatalf("query %q: %v", sql, scrub(err))
	}
	return n
}

// rowLock is an open transaction holding FOR UPDATE on one account row.
type rowLock struct {
	t        *testing.T
	conn     *pgx.Conn
	pid      int64 // backend pid of the holder
	released bool
}

// lockAccount blocks the account row exactly where the worker needs it.
func (db *database) lockAccount(account string) *rowLock {
	db.t.Helper()
	ctx := context.Background()
	l := &rowLock{t: db.t, conn: db.connect()}
	if _, err := l.conn.Exec(ctx, "BEGIN"); err != nil {
		db.t.Fatalf("begin: %v", scrub(err))
	}
	var balance int64
	err := l.conn.QueryRow(ctx,
		`SELECT balance FROM accounts WHERE account_id = $1 FOR UPDATE`, account).Scan(&balance)
	if err != nil {
		db.t.Fatalf("lock account %s: %v", account, scrub(err))
	}
	if err := l.conn.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&l.pid); err != nil {
		db.t.Fatalf("backend pid: %v", scrub(err))
	}
	db.t.Cleanup(l.release) // never leave the row locked behind a failed test
	return l
}

func (l *rowLock) release() {
	if l.released {
		return
	}
	l.released = true
	if _, err := l.conn.Exec(context.Background(), "ROLLBACK"); err != nil {
		l.t.Errorf("release row lock: %v", scrub(err))
	}
}

// waitBlocked waits until some other session is waiting for this lock.
func (db *database) waitBlocked(l *rowLock) {
	db.t.Helper()
	deadline := time.Now().Add(finalTimeout)
	for {
		n := db.queryInt(
			`SELECT count(*) FROM pg_stat_activity WHERE $1::int = ANY (pg_blocking_pids(pid))`, l.pid)
		if n > 0 {
			return
		}
		if time.Now().After(deadline) {
			db.t.Fatalf("no session got blocked by the test's row lock within %s", finalTimeout)
		}
		time.Sleep(pollEvery)
	}
}

// scrub removes the connection strings and the password from an error text.
func scrub(err error) string {
	msg := err.Error()
	for _, s := range secrets() {
		msg = strings.ReplaceAll(msg, s, "[redacted]")
	}
	return msg
}

// secrets lists what must never appear in any output: the URL and its password.
func secrets() []string {
	base := os.Getenv("TEST_DATABASE_URL")
	out := []string{base}
	if u, err := url.Parse(base); err == nil && u.User != nil {
		if pw, ok := u.User.Password(); ok && pw != "" {
			out = append(out, pw, url.QueryEscape(pw), url.PathEscape(pw))
		}
	}
	return out
}

// ---------------------------------------------------------------------------
// Server process
// ---------------------------------------------------------------------------

// syncBuffer is a concurrency-safe buffer for the child's stdout+stderr.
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

// server is one running instance of the real binary.
type server struct {
	t       *testing.T
	baseURL string
	cmd     *exec.Cmd
	out     *syncBuffer
	exited  chan struct{} // closed when the process is gone
	waitErr error         // valid after exited is closed
	stopped bool
	killed  bool
}

var httpClient = &http.Client{
	Timeout:   15 * time.Second,
	Transport: &http.Transport{MaxIdleConns: 200, MaxIdleConnsPerHost: 200},
}

// startServer launches the binary against databaseURL on a free port and
// waits for /healthz. The process is always stopped on cleanup, where its
// output is also checked for hygiene (JSON only, nothing sensitive).
func startServer(t *testing.T, databaseURL string) *server {
	t.Helper()
	var last *server
	for attempt := 1; attempt <= 3; attempt++ { // a free port can be stolen before the child binds it
		s, err := launch(t, databaseURL)
		if err == nil {
			t.Cleanup(func() {
				s.stop()
				if t.Failed() {
					t.Logf("server log tail:\n%s", s.logTail(40))
				}
			})
			return s
		}
		last = s
		t.Logf("start attempt %d: %v", attempt, err)
	}
	t.Fatalf("server did not start; log tail:\n%s", last.logTail(40))
	return nil
}

func launch(t *testing.T, databaseURL string) (*server, error) {
	t.Helper()
	port := freePort(t)
	s := &server{
		t:       t,
		baseURL: "http://127.0.0.1:" + strconv.Itoa(port),
		out:     &syncBuffer{},
		exited:  make(chan struct{}),
	}
	s.cmd = exec.Command(serverBin)
	// Explicit environment: nothing leaks in from the developer's shell.
	s.cmd.Env = []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + os.Getenv("HOME"),
		"DATABASE_URL=" + databaseURL,
		"PORT=" + strconv.Itoa(port),
		"LOG_LEVEL=debug",
		// The race runtime sleeps 1 s at exit by default; keep shutdown quick.
		"GORACE=atexit_sleep_ms=50",
	}
	s.cmd.Stdout = s.out
	s.cmd.Stderr = s.out
	if err := s.cmd.Start(); err != nil {
		t.Fatalf("start server binary: %v", err)
	}
	go func() {
		s.waitErr = s.cmd.Wait()
		close(s.exited)
	}()

	deadline := time.Now().Add(startTimeout)
	for {
		select {
		case <-s.exited:
			s.stopped = true
			return s, fmt.Errorf("server exited during startup: %v", s.waitErr)
		default:
		}
		resp, err := httpClient.Get(s.baseURL + "/healthz")
		if err == nil {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return s, nil
			}
		}
		if time.Now().After(deadline) {
			s.kill()
			return s, fmt.Errorf("/healthz not 200 within %s", startTimeout)
		}
		time.Sleep(pollEvery)
	}
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("find a free port: %v", err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// stop sends SIGTERM, expects a clean exit and checks the output hygiene.
// It is idempotent.
func (s *server) stop() {
	s.t.Helper()
	if s.stopped {
		return
	}
	s.stopped = true
	// A burst leaves client connections that were dialled but never used;
	// net/http's Shutdown waits 5 s for those before closing them.
	httpClient.CloseIdleConnections()
	_ = s.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-s.exited:
		if s.waitErr != nil {
			s.t.Errorf("server did not exit cleanly after SIGTERM: %v", s.waitErr)
		}
	case <-time.After(stopTimeout):
		_ = s.cmd.Process.Kill()
		<-s.exited
		s.t.Errorf("server did not stop within %s of SIGTERM; killed", stopTimeout)
	}
	s.checkHygiene()
}

// kill simulates a crash: SIGKILL, no graceful shutdown.
func (s *server) kill() {
	s.t.Helper()
	if s.stopped {
		return
	}
	s.stopped, s.killed = true, true
	_ = s.cmd.Process.Kill()
	<-s.exited
	s.checkHygiene()
}

func (s *server) logTail(n int) string {
	lines := strings.Split(strings.TrimRight(s.out.String(), "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}

// ---------------------------------------------------------------------------
// Log inspection
// ---------------------------------------------------------------------------

// forbiddenKeys must never be a log attribute, at any depth.
var forbiddenKeys = []string{"amount", "balance", "remaining"}

// logLines parses the captured output. Every line must be a JSON object: a
// stray print, a panic trace or a race report fails the test.
func (s *server) logLines() []map[string]any {
	s.t.Helper()
	var lines []map[string]any
	for i, raw := range strings.Split(s.out.String(), "\n") {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		var line map[string]any
		if err := json.Unmarshal([]byte(raw), &line); err != nil {
			s.t.Errorf("server output line %d is not a JSON object: %q", i+1, raw)
			continue
		}
		lines = append(lines, line)
	}
	return lines
}

// checkHygiene runs for every server of every scenario once it has stopped.
func (s *server) checkHygiene() {
	s.t.Helper()
	out := s.out.String()
	for _, secret := range secrets() {
		if strings.Contains(out, secret) {
			s.t.Errorf("server output contains the database URL or its password")
			break
		}
	}
	for i, line := range s.logLines() {
		if key := findKey(line, forbiddenKeys); key != "" {
			s.t.Errorf("server log line %d carries the forbidden key %q", i+1, key)
		}
	}
}

// findKey returns the first forbidden key found anywhere inside v.
func findKey(v any, forbidden []string) string {
	switch x := v.(type) {
	case map[string]any:
		for k, child := range x {
			for _, f := range forbidden {
				if strings.EqualFold(k, f) {
					return k
				}
			}
			if found := findKey(child, forbidden); found != "" {
				return found
			}
		}
	case []any:
		for _, child := range x {
			if found := findKey(child, forbidden); found != "" {
				return found
			}
		}
	}
	return ""
}

// assertNoDigits fails if any log line shows one of the given digit strings
// (amounts or balances). The time and request_id values are random-looking
// and are ignored. Call it after the server has stopped.
func (s *server) assertNoDigits(digits ...string) {
	s.t.Helper()
	for i, line := range s.logLines() {
		delete(line, "time")
		delete(line, "request_id")
		rest, err := json.Marshal(line)
		if err != nil {
			s.t.Fatalf("re-encode log line %d: %v", i+1, err)
		}
		for _, d := range digits {
			if strings.Contains(string(rest), d) {
				s.t.Errorf("server log line %d leaks the digits %s: %s", i+1, d, rest)
			}
		}
	}
}

// countSteps counts the log lines of one step for one event_id.
func countSteps(lines []map[string]any, step, eventID string) int {
	n := 0
	for _, line := range lines {
		if line["step"] == step && line["event_id"] == eventID {
			n++
		}
	}
	return n
}

// ---------------------------------------------------------------------------
// HTTP helpers
// ---------------------------------------------------------------------------

// event is a well-formed processor event.
type event struct {
	ID, Type, Account, Tx string
	Amount                int64
}

func auth(id, account, tx string, amount int64) event {
	return event{ID: id, Type: "AUTHORIZATION", Account: account, Tx: tx, Amount: amount}
}

func rev(id, account, tx string, amount int64) event {
	return event{ID: id, Type: "REVERSAL", Account: account, Tx: tx, Amount: amount}
}

func (e event) body() string {
	return fmt.Sprintf(`{"event_id":%q,"type":%q,"account_id":%q,"tx_id":%q,"amount":%d,"ts":%q}`,
		e.ID, e.Type, e.Account, e.Tx, e.Amount, eventTS)
}

// apiError is the single error shape of the API.
type apiError struct {
	Error     string `json:"error"`
	Field     string `json:"field"`
	Retryable bool   `json:"retryable"`
}

// eventView is the GET /events/{id} body.
type eventView struct {
	EventID   string `json:"event_id"`
	TxID      string `json:"tx_id"`
	AccountID string `json:"account_id"`
	Type      string `json:"type"`
	Status    string `json:"status"`
	Reason    string `json:"reason"`
	Field     string `json:"field"`
	Partial   *bool  `json:"partial"`
	Remaining *int64 `json:"remaining"`
	Retryable bool   `json:"retryable"`
}

// do performs one request and returns the status and the raw body. It does
// not touch testing.T, so it is safe from any goroutine.
func (s *server) do(method, path, body string) (int, []byte, error) {
	var rd io.Reader
	if method == http.MethodPost {
		rd = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, s.baseURL+path, rd)
	if err != nil {
		return 0, nil, err
	}
	if method == http.MethodPost {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, nil, err
	}
	if resp.Header.Get("X-Request-Id") == "" {
		return 0, nil, fmt.Errorf("%s %s: response %d without X-Request-Id", method, path, resp.StatusCode)
	}
	return resp.StatusCode, data, nil
}

// postEvent sends a raw body to POST /events and returns the status and, for
// non-204 answers, the decoded error.
func (s *server) postEvent(body string) (int, apiError) {
	s.t.Helper()
	status, data, err := s.do(http.MethodPost, "/events", body)
	if err != nil {
		s.t.Fatalf("POST /events: %v", err)
	}
	var e apiError
	if status != http.StatusNoContent {
		if err := json.Unmarshal(data, &e); err != nil {
			s.t.Fatalf("POST /events answered %d with a non-JSON body %q", status, data)
		}
	}
	return status, e
}

// send posts a well-formed event and requires 204.
func (s *server) send(e event) {
	s.t.Helper()
	if status, apiErr := s.postEvent(e.body()); status != http.StatusNoContent {
		s.t.Fatalf("POST event %s: got %d %s, want 204", e.ID, status, apiErr.Error)
	}
}

// sendAll posts the bodies concurrently, released at the same instant, and
// returns the status of each one (0 on a transport error, already reported).
func (s *server) sendAll(bodies []string) []int {
	s.t.Helper()
	statuses := make([]int, len(bodies))
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i, body := range bodies {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			status, _, err := s.do(http.MethodPost, "/events", body)
			if err != nil {
				s.t.Errorf("concurrent POST %d: %v", i, err)
				return
			}
			statuses[i] = status
		}()
	}
	close(start)
	wg.Wait()
	return statuses
}

// getEvent reads GET /events/{id}; the view is only filled on 200.
func (s *server) getEvent(id string) (int, eventView) {
	s.t.Helper()
	status, data, err := s.do(http.MethodGet, "/events/"+url.PathEscape(id), "")
	if err != nil {
		s.t.Fatalf("GET event %s: %v", id, err)
	}
	var v eventView
	if status == http.StatusOK {
		if err := json.Unmarshal(data, &v); err != nil {
			s.t.Fatalf("GET event %s: bad body %q", id, data)
		}
	}
	return status, v
}

// waitFinal polls the event until it leaves RECEIVED, under a deadline.
func (s *server) waitFinal(id string) eventView {
	s.t.Helper()
	deadline := time.Now().Add(finalTimeout)
	for {
		status, v := s.getEvent(id)
		if status != http.StatusOK {
			s.t.Fatalf("GET event %s: got %d, want 200", id, status)
		}
		if v.Status != statusReceived {
			return v
		}
		if time.Now().After(deadline) {
			s.t.Fatalf("event %s still RECEIVED after %s", id, finalTimeout)
		}
		time.Sleep(pollEvery)
	}
}

// expect waits for the final status and checks it together with the reason
// ("" for none) and the documented retryable flag.
func (s *server) expect(id, status, reason string) eventView {
	s.t.Helper()
	v := s.waitFinal(id)
	if v.Status != status || v.Reason != reason {
		s.t.Fatalf("event %s: got %s %q, want %s %q", id, v.Status, v.Reason, status, reason)
	}
	wantRetry := status == statusFailed || (status == statusRejected && reason == "AUTHORIZATION_NOT_FOUND")
	if v.Retryable != wantRetry {
		s.t.Errorf("event %s (%s %q): retryable = %v, want %v", id, status, reason, v.Retryable, wantRetry)
	}
	if applied := status == statusApplied; (v.Partial != nil) != applied || (v.Remaining != nil) != applied {
		s.t.Errorf("event %s (%s): partial/remaining must be present only when applied", id, status)
	}
	return v
}

// expectApplied also checks the partial flag and what is left to reverse.
func (s *server) expectApplied(id string, partial bool, remaining int64) {
	s.t.Helper()
	v := s.expect(id, statusApplied, "")
	if v.Partial == nil || v.Remaining == nil {
		return // already reported by expect
	}
	if *v.Partial != partial || *v.Remaining != remaining {
		s.t.Errorf("event %s: partial=%v remaining=%d, want partial=%v remaining=%d",
			id, *v.Partial, *v.Remaining, partial, remaining)
	}
}

// expectNotStored requires GET /events/{id} to answer 404 EVENT_NOT_FOUND.
func (s *server) expectNotStored(id string) {
	s.t.Helper()
	status, data, err := s.do(http.MethodGet, "/events/"+url.PathEscape(id), "")
	if err != nil {
		s.t.Fatalf("GET event %s: %v", id, err)
	}
	var e apiError
	_ = json.Unmarshal(data, &e)
	if status != http.StatusNotFound || e.Error != "EVENT_NOT_FOUND" {
		s.t.Errorf("event %s must not be stored: GET answered %d %q, want 404 EVENT_NOT_FOUND", id, status, e.Error)
	}
}

// balance reads GET /accounts/{id}/balance and requires 200.
func (s *server) balance(account string) int64 {
	s.t.Helper()
	status, data, err := s.do(http.MethodGet, "/accounts/"+url.PathEscape(account)+"/balance", "")
	if err != nil {
		s.t.Fatalf("GET balance %s: %v", account, err)
	}
	if status != http.StatusOK {
		s.t.Fatalf("GET balance %s: got %d, want 200", account, status)
	}
	var v struct {
		AccountID string `json:"account_id"`
		Balance   *int64 `json:"balance"`
	}
	if err := json.Unmarshal(data, &v); err != nil || v.Balance == nil || v.AccountID != account {
		s.t.Fatalf("GET balance %s: bad body %q", account, data)
	}
	return *v.Balance
}

func (s *server) expectBalance(account string, want int64) {
	s.t.Helper()
	if got := s.balance(account); got != want {
		s.t.Errorf("balance of %s = %d, want %d", account, got, want)
	}
}

// expectInitialBalances checks that neither seed account has moved.
func (s *server) expectInitialBalances() {
	s.t.Helper()
	s.expectBalance("A1", initialA1)
	s.expectBalance("A2", initialA2)
}

// start is the common opening of a scenario: clean schema + running server.
func start(t *testing.T) (*server, *database) {
	t.Helper()
	db := newDatabase(t)
	return startServer(t, db.url), db
}

// ---------------------------------------------------------------------------
// Scenarios
// ---------------------------------------------------------------------------

// E1: the three events of the statement.
func TestE01_StatementScenario(t *testing.T) {
	s, _ := start(t)
	s.expectInitialBalances()

	s.send(auth("e1", "A1", "t1", 100_000))
	s.send(auth("e2", "A1", "t2", 50_000))
	s.send(rev("e3", "A1", "t2", 50_000))

	s.expectApplied("e1", false, 100_000)
	s.expectApplied("e2", false, 50_000)
	s.expectApplied("e3", false, 0)
	s.expectBalance("A1", 100_000)
	s.expectBalance("A2", initialA2)
}

// E2: a repeated event is accepted and changes nothing; the same event_id
// with different content is a conflict.
func TestE02_DuplicateAndEventIDConflict(t *testing.T) {
	s, db := start(t)

	first := auth("e1", "A1", "t1", 100_000)
	s.send(first)
	s.expectApplied("e1", false, 100_000)
	s.expectBalance("A1", 100_000)

	s.send(first) // exact resend
	s.expectApplied("e1", false, 100_000)
	s.expectBalance("A1", 100_000)

	// ts is informative: a different ts is still the same event.
	otherTS := strings.Replace(first.body(), eventTS, "2026-12-01T08:30:00Z", 1)
	if status, apiErr := s.postEvent(otherTS); status != http.StatusNoContent {
		t.Errorf("resend with another ts: got %d %s, want 204", status, apiErr.Error)
	}
	s.expectApplied("e1", false, 100_000)
	s.expectBalance("A1", 100_000)

	status, apiErr := s.postEvent(auth("e1", "A1", "t1", 70_000).body())
	if status != http.StatusConflict || apiErr.Error != "EVENT_ID_CONFLICT" {
		t.Errorf("same event_id, other amount: got %d %q, want 409 EVENT_ID_CONFLICT", status, apiErr.Error)
	}
	s.expectApplied("e1", false, 100_000) // the stored event is untouched
	s.expectBalance("A1", 100_000)
	s.expectBalance("A2", initialA2)
	if n := db.queryInt(`SELECT count(*) FROM transactions`); n != 1 {
		t.Errorf("transactions stored = %d, want 1", n)
	}
}

// E3: a second, different reversal of a fully reversed transaction.
func TestE03_DoubleReversal(t *testing.T) {
	s, _ := start(t)

	s.send(auth("a1", "A1", "t1", 50_000))
	s.expectApplied("a1", false, 50_000)
	s.expectBalance("A1", 150_000)

	s.send(rev("r1", "A1", "t1", 50_000))
	s.expectApplied("r1", false, 0)
	s.expectBalance("A1", initialA1)

	s.send(rev("r2", "A1", "t1", 50_000))
	s.expect("r2", statusRejected, "TX_ALREADY_REVERSED")
	s.expectInitialBalances() // returned exactly once
}

// E3b: partial reversals never return more than what was authorized.
func TestE03b_PartialReversal(t *testing.T) {
	s, _ := start(t)

	s.send(auth("a1", "A1", "t1", 50_000))
	s.expectApplied("a1", false, 50_000)

	s.send(rev("r1", "A1", "t1", 30_000))
	s.expectApplied("r1", true, 20_000)
	s.expectBalance("A1", 180_000)

	s.send(rev("r2", "A1", "t1", 30_000))
	s.expect("r2", statusRejected, "EXCEEDS_REVERSIBLE")
	s.expectBalance("A1", 180_000)

	s.send(rev("r3", "A1", "t1", 20_000))
	s.expectApplied("r3", false, 0)
	s.expectInitialBalances()
}

// E4: a reversal that outruns its authorization is rejected as retryable and
// applies when the very same event is sent again later.
func TestE04_ReversalWithoutAuthorization(t *testing.T) {
	s, _ := start(t)

	reversal := rev("r1", "A1", "t1", 50_000)
	s.send(reversal)
	if v := s.expect("r1", statusRejected, "AUTHORIZATION_NOT_FOUND"); !v.Retryable {
		t.Errorf("AUTHORIZATION_NOT_FOUND must be retryable")
	}
	s.expectInitialBalances()

	s.send(auth("a1", "A1", "t1", 50_000))
	s.expectApplied("a1", false, 50_000)
	s.expectBalance("A1", 150_000)

	s.send(reversal) // same event_id, same content: the rejection was not memorised
	s.expectApplied("r1", false, 0)
	s.expectInitialBalances()
}

// E5: invalid amounts are refused at reception and never stored.
func TestE05_InvalidAmountsAtReception(t *testing.T) {
	s, _ := start(t)

	cases := []struct {
		name   string
		amount string // raw JSON for the amount member; "" omits the member
		status int
		code   string
		field  string
	}{
		{"zero", `0`, 422, "INVALID_AMOUNT", ""},
		{"negative", `-5000`, 422, "INVALID_AMOUNT", ""},
		{"decimal", `1000.5`, 400, "INVALID_FORMAT", "amount"},
		{"decimal_with_zero_cents", `1000.00`, 400, "INVALID_FORMAT", "amount"},
		{"string", `"1000"`, 400, "INVALID_FORMAT", "amount"},
		{"exponent", `1e3`, 400, "INVALID_FORMAT", "amount"},
		{"null", `null`, 400, "INVALID_FORMAT", "amount"},
		{"missing", ``, 400, "INVALID_FORMAT", "amount"},
		{"above_cap", `1000000001`, 422, "AMOUNT_OUT_OF_RANGE", ""},
		{"beyond_int64", `9223372036854775808`, 422, "AMOUNT_OUT_OF_RANGE", "amount"},
		{"far_beyond_int64", `123456789012345678901234567890`, 422, "AMOUNT_OUT_OF_RANGE", "amount"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			id := "bad-" + tc.name
			member := ""
			if tc.amount != "" {
				member = `,"amount":` + tc.amount
			}
			body := fmt.Sprintf(`{"event_id":%q,"type":"AUTHORIZATION","account_id":"A1","tx_id":%q,"ts":%q%s}`,
				id, "tx-"+tc.name, eventTS, member)

			status, apiErr := s.postEvent(body)
			if status != tc.status || apiErr.Error != tc.code {
				t.Errorf("amount %s: got %d %q, want %d %q", tc.name, status, apiErr.Error, tc.status, tc.code)
			}
			if tc.field != "" && apiErr.Field != tc.field {
				t.Errorf("amount %s: field = %q, want %q", tc.name, apiErr.Field, tc.field)
			}
			s.expectNotStored(id)
		})
	}
	s.expectInitialBalances()
}

// E5b: the balance never goes negative, and can reach exactly zero.
func TestE05b_InsufficientFunds(t *testing.T) {
	s, _ := start(t)

	s.send(auth("a1", "A2", "t1", 50_001))
	s.expect("a1", statusRejected, "INSUFFICIENT_FUNDS")
	s.expectBalance("A2", initialA2)

	s.send(auth("a2", "A2", "t2", 50_000))
	s.expectApplied("a2", false, 50_000)
	s.expectBalance("A2", 0)

	s.send(auth("a3", "A2", "t3", 1))
	s.expect("a3", statusRejected, "INSUFFICIENT_FUNDS")
	s.expectBalance("A2", 0)
	s.expectBalance("A1", initialA1)
}

// E6: unknown account, reversal on another account and reused tx_id.
func TestE06_UnknownAccountMismatchAndTxReuse(t *testing.T) {
	s, db := start(t)

	s.send(auth("u1", "A9", "t9", 1_000))
	s.expect("u1", statusRejected, "UNKNOWN_ACCOUNT")
	status, data, err := s.do(http.MethodGet, "/accounts/A9/balance", "")
	if err != nil {
		t.Fatalf("GET balance A9: %v", err)
	}
	var apiErr apiError
	_ = json.Unmarshal(data, &apiErr)
	if status != http.StatusNotFound || apiErr.Error != "ACCOUNT_NOT_FOUND" {
		t.Errorf("GET balance A9: got %d %q, want 404 ACCOUNT_NOT_FOUND", status, apiErr.Error)
	}
	if n := db.queryInt(`SELECT count(*) FROM accounts`); n != 2 {
		t.Errorf("accounts stored = %d, want 2 (events never create accounts)", n)
	}

	s.send(auth("a1", "A1", "t1", 50_000))
	s.expectApplied("a1", false, 50_000)

	s.send(rev("r1", "A2", "t1", 50_000)) // authorized on A1
	s.expect("r1", statusRejected, "ACCOUNT_MISMATCH")
	s.expectBalance("A1", 150_000)
	s.expectBalance("A2", initialA2)

	s.send(auth("a2", "A1", "t1", 10_000)) // tx_id still authorized
	s.expect("a2", statusRejected, "TX_ALREADY_EXISTS")
	s.send(auth("a3", "A2", "t1", 10_000)) // tx_id is global, not per account
	s.expect("a3", statusRejected, "TX_ALREADY_EXISTS")
	s.expectBalance("A1", 150_000)
	s.expectBalance("A2", initialA2)

	s.send(rev("r2", "A1", "t1", 50_000))
	s.expectApplied("r2", false, 0)
	s.send(auth("a4", "A1", "t1", 10_000)) // nor after it was reversed
	s.expect("a4", statusRejected, "TX_ALREADY_EXISTS")
	s.expectInitialBalances()
}

// E7: malformed requests are refused with the documented code.
func TestE07_MalformedRequests(t *testing.T) {
	s, _ := start(t)

	// valid builds a correct event and lets a case break one member.
	valid := func(id string, override map[string]string) string {
		members := map[string]string{
			"event_id":   strconv.Quote(id),
			"type":       `"AUTHORIZATION"`,
			"account_id": `"A1"`,
			"tx_id":      strconv.Quote("tx-" + id),
			"amount":     `1000`,
			"ts":         strconv.Quote(eventTS),
		}
		var parts []string
		for _, k := range []string{"event_id", "type", "account_id", "tx_id", "amount", "ts"} {
			v := members[k]
			if o, ok := override[k]; ok {
				v = o
			}
			if v != "" { // "" drops the member
				parts = append(parts, strconv.Quote(k)+":"+v)
			}
		}
		return "{" + strings.Join(parts, ",") + "}"
	}

	cases := []struct {
		name   string
		id     string // event_id to look up afterwards; "" when the body has none
		body   string
		status int
		code   string
		field  string
	}{
		{"invalid_json", "", `{"event_id":"m1","type":`, 400, "INVALID_FORMAT", "body"},
		{"not_json", "", `hello`, 400, "INVALID_FORMAT", "body"},
		{"empty_body", "", ``, 400, "INVALID_FORMAT", "body"},
		{"array_body", "m-array", "[" + valid("m-array", nil) + "]", 400, "INVALID_FORMAT", "body"},
		{"null_body", "", `null`, 400, "INVALID_FORMAT", "body"},
		{"string_body", "", `"AUTHORIZATION"`, 400, "INVALID_FORMAT", "body"},
		{"two_objects", "m-two", valid("m-two", nil) + valid("m-two-b", nil), 400, "INVALID_FORMAT", "body"},
		{"body_over_64KiB", "m-big", strings.Replace(valid("m-big", nil), "{",
			`{"padding":"`+strings.Repeat("x", 70<<10)+`",`, 1), 413, "INVALID_FORMAT", "body"},

		{"missing_event_id", "", valid("m-noid", map[string]string{"event_id": ""}), 422, "INVALID_EVENT", "event_id"},
		{"missing_type", "m-notype", valid("m-notype", map[string]string{"type": ""}), 422, "INVALID_EVENT", "type"},
		{"missing_account_id", "m-noacc", valid("m-noacc", map[string]string{"account_id": ""}), 422, "INVALID_EVENT", "account_id"},
		{"missing_tx_id", "m-notx", valid("m-notx", map[string]string{"tx_id": ""}), 422, "INVALID_EVENT", "tx_id"},
		{"missing_ts", "m-nots", valid("m-nots", map[string]string{"ts": ""}), 422, "INVALID_EVENT", "ts"},
		{"empty_event_id", "", valid("m-emptyid", map[string]string{"event_id": `""`}), 422, "INVALID_EVENT", "event_id"},
		{"empty_account_id", "m-emptyacc", valid("m-emptyacc", map[string]string{"account_id": `""`}), 422, "INVALID_EVENT", "account_id"},
		{"empty_tx_id", "m-emptytx", valid("m-emptytx", map[string]string{"tx_id": `""`}), 422, "INVALID_EVENT", "tx_id"},
		{"empty_type", "m-emptytype", valid("m-emptytype", map[string]string{"type": `""`}), 422, "INVALID_EVENT", "type"},

		{"numeric_event_id", "", valid("m-numid", map[string]string{"event_id": `123`}), 400, "INVALID_FORMAT", "event_id"},
		{"null_account_id", "m-nullacc", valid("m-nullacc", map[string]string{"account_id": `null`}), 400, "INVALID_FORMAT", "account_id"},

		{"ts_not_a_date", "m-badts", valid("m-badts", map[string]string{"ts": `"yesterday"`}), 400, "INVALID_FORMAT", "ts"},
		{"ts_empty", "m-emptyts", valid("m-emptyts", map[string]string{"ts": `""`}), 400, "INVALID_FORMAT", "ts"},
		{"ts_without_zone", "m-nozone", valid("m-nozone", map[string]string{"ts": `"2026-11-30T10:00:00"`}), 400, "INVALID_FORMAT", "ts"},
		{"ts_number", "m-numts", valid("m-numts", map[string]string{"ts": `1764496800`}), 400, "INVALID_FORMAT", "ts"},

		{"unknown_type", "m-refund", valid("m-refund", map[string]string{"type": `"REFUND"`}), 422, "UNKNOWN_EVENT_TYPE", ""},
		{"lowercase_type", "m-lower", valid("m-lower", map[string]string{"type": `"authorization"`}), 422, "UNKNOWN_EVENT_TYPE", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			status, apiErr := s.postEvent(tc.body)
			if status != tc.status || apiErr.Error != tc.code {
				t.Errorf("got %d %q, want %d %q", status, apiErr.Error, tc.status, tc.code)
			}
			if tc.field != "" && apiErr.Field != tc.field {
				t.Errorf("field = %q, want %q", apiErr.Field, tc.field)
			}
			if tc.id != "" {
				s.expectNotStored(tc.id)
			}
		})
	}
	s.expectInitialBalances()

	// The service is still healthy and still accepts a correct event.
	s.send(auth("ok", "A1", "t-ok", 1_000))
	s.expectApplied("ok", false, 1_000)
	s.expectBalance("A1", initialA1-1_000)
}

// E8: 100 distinct authorizations at once land exactly.
func TestE08_BurstOnOneAccount(t *testing.T) {
	s, db := start(t)

	const n, amount = 100, 1_000
	bodies := make([]string, n)
	for i := range bodies {
		bodies[i] = auth(fmt.Sprintf("b%03d", i), "A1", fmt.Sprintf("t%03d", i), amount).body()
	}
	for i, status := range s.sendAll(bodies) {
		if status != http.StatusNoContent {
			t.Errorf("burst POST %d: got %d, want 204", i, status)
		}
	}
	for i := range bodies {
		s.expectApplied(fmt.Sprintf("b%03d", i), false, amount)
	}
	s.expectBalance("A1", initialA1-n*amount) // 100000 exactly
	s.expectBalance("A2", initialA2)
	if got := db.queryInt(`SELECT count(*) FROM transactions`); got != n {
		t.Errorf("transactions stored = %d, want %d", got, n)
	}
}

// E9: the same event sent 50 times at once is discounted exactly once.
func TestE09_SameEventInParallel(t *testing.T) {
	s, db := start(t)

	const n, amount = 50, 40_000
	body := auth("same", "A1", "t1", amount).body()
	bodies := make([]string, n)
	for i := range bodies {
		bodies[i] = body
	}
	for i, status := range s.sendAll(bodies) {
		if status != http.StatusNoContent {
			t.Errorf("parallel POST %d: got %d, want 204", i, status)
		}
	}
	s.expectApplied("same", false, amount)
	s.expectBalance("A1", initialA1-amount)
	s.expectBalance("A2", initialA2)
	if got := db.queryInt(`SELECT count(*) FROM transactions`); got != 1 {
		t.Errorf("transactions stored = %d, want 1", got)
	}
	if got := db.queryInt(`SELECT count(*) FROM events`); got != 1 {
		t.Errorf("events stored = %d, want 1", got)
	}

	// "One applied and 49 duplicates", as the service itself reports it.
	s.stop()
	lines := s.logLines()
	if got := countSteps(lines, "accepted", "same"); got != 1 {
		t.Errorf("accepted log lines = %d, want 1", got)
	}
	if got := countSteps(lines, "duplicate", "same"); got != n-1 {
		t.Errorf("duplicate log lines = %d, want %d", got, n-1)
	}
	if got := countSteps(lines, "applied", "same"); got != 1 {
		t.Errorf("applied log lines = %d, want 1", got)
	}
}

// E10: an authorization and its reversal racing each other. Whatever order
// wins, the balance must match what the statuses say.
func TestE10_AuthorizationAndReversalAtOnce(t *testing.T) {
	s, _ := start(t)

	const rounds, amount = 20, 1_000
	want := int64(initialA1)
	bothApplied, reversalFirst := 0, 0
	for i := range rounds {
		authID, revID, tx := fmt.Sprintf("a%02d", i), fmt.Sprintf("r%02d", i), fmt.Sprintf("t%02d", i)
		statuses := s.sendAll([]string{
			auth(authID, "A1", tx, amount).body(),
			rev(revID, "A1", tx, amount).body(),
		})
		if statuses[0] != http.StatusNoContent || statuses[1] != http.StatusNoContent {
			t.Fatalf("round %d: POST statuses %v, want both 204", i, statuses)
		}

		a, r := s.waitFinal(authID), s.waitFinal(revID)
		switch {
		case a.Status == statusApplied && r.Status == statusApplied:
			bothApplied++ // the authorization won: the money came back
		case a.Status == statusApplied && r.Status == statusRejected && r.Reason == "AUTHORIZATION_NOT_FOUND":
			reversalFirst++ // the reversal won: the purchase stays discounted
			want -= amount
			if !r.Retryable {
				t.Errorf("round %d: rejected reversal must be retryable", i)
			}
		default:
			t.Fatalf("round %d: impossible combination: authorization %s %q, reversal %s %q",
				i, a.Status, a.Reason, r.Status, r.Reason)
		}
		if got := s.balance("A1"); got != want {
			t.Fatalf("round %d: balance of A1 = %d, want %d (authorization %s, reversal %s %q)",
				i, got, want, a.Status, r.Status, r.Reason)
		}
	}
	s.expectBalance("A2", initialA2)
	t.Logf("%d rounds: both applied %d, reversal arrived first %d, final A1 = %d",
		rounds, bothApplied, reversalFirst, want)
}

// E11: a failure in the middle of processing leaves nothing half done, and
// the resent event applies exactly once. The failure is provoked from outside:
// the test holds the account row lock and the server runs with a short
// Postgres lock_timeout, so every attempt of the worker errors out.
func TestE11_FailureMidProcessing(t *testing.T) {
	const amount, after = 73_519, 126_481 // distinctive digits for the log check

	db := newDatabase(t)
	s := startServer(t, withParam(t, db.url, "lock_timeout", strconv.Itoa(int(lockTimeout.Milliseconds()))+"ms"))

	lock := db.lockAccount("A1")
	ev := auth("f1", "A1", "t1", amount)
	began := time.Now()
	s.send(ev)

	if v := s.expect("f1", statusFailed, ""); !v.Retryable {
		t.Errorf("a FAILED event must be retryable")
	}
	elapsed := time.Since(began)
	// Without lock_timeout each attempt would wait the worker's 5 s budget.
	if elapsed > 4*time.Second {
		t.Errorf("event took %s to fail: lock_timeout does not seem to be in effect", elapsed)
	}

	// Nothing half done, seen both through the API and straight from the
	// database while the row is still locked.
	s.expectInitialBalances()
	if got := db.queryInt(`SELECT balance FROM accounts WHERE account_id = 'A1'`); got != initialA1 {
		t.Errorf("stored balance of A1 after the failure = %d, want %d", got, initialA1)
	}
	if got := db.queryInt(`SELECT count(*) FROM transactions`); got != 0 {
		t.Errorf("transactions stored after the failure = %d, want 0", got)
	}

	lock.release()
	s.send(ev) // same event again
	s.expectApplied("f1", false, amount)
	s.expectBalance("A1", after)

	s.send(ev) // and once more: now a plain duplicate
	s.expectApplied("f1", false, amount)
	s.expectBalance("A1", after)
	s.expectBalance("A2", initialA2)
	if got := db.queryInt(`SELECT count(*) FROM transactions`); got != 1 {
		t.Errorf("transactions stored = %d, want 1", got)
	}

	s.stop()
	lines := s.logLines()
	// The failure really was the lock timeout (SQLSTATE 55P03), three times.
	retries, lockTimeouts := 0, 0
	for _, line := range lines {
		if line["event_id"] != "f1" || (line["step"] != "retry" && line["step"] != "failed") {
			continue
		}
		retries++
		if msg, _ := line["error"].(string); strings.Contains(msg, "55P03") {
			lockTimeouts++
		}
	}
	if retries != 3 || lockTimeouts != 3 {
		t.Errorf("failed attempts logged = %d (with lock timeout 55P03: %d), want 3 and 3", retries, lockTimeouts)
	}
	if got := countSteps(lines, "failed", "f1"); got != 1 {
		t.Errorf("failed log lines = %d, want 1", got)
	}
	if got := countSteps(lines, "applied", "f1"); got != 1 {
		t.Errorf("applied log lines = %d, want 1", got)
	}
	s.assertNoDigits(strconv.Itoa(amount), strconv.Itoa(after))
}

// E11b: the process dies while an event is in flight; a new process on the
// same database resumes it and applies it exactly once.
func TestE11b_CrashRecovery(t *testing.T) {
	const amount = 60_000

	db := newDatabase(t)
	first := startServer(t, db.url)

	lock := db.lockAccount("A1")
	ev := auth("c1", "A1", "t1", amount)
	first.send(ev)

	db.waitBlocked(lock) // the worker is now stuck in the middle of Process
	if _, v := first.getEvent("c1"); v.Status != statusReceived {
		t.Fatalf("event before the crash: status %q, want RECEIVED", v.Status)
	}
	first.kill()
	lock.release()

	if got := db.queryInt(`SELECT count(*) FROM events WHERE event_id = 'c1' AND status = 'RECEIVED'`); got != 1 {
		t.Errorf("after the crash the event must still be RECEIVED in the database")
	}
	if got := db.queryInt(`SELECT balance FROM accounts WHERE account_id = 'A1'`); got != initialA1 {
		t.Errorf("stored balance of A1 after the crash = %d, want %d", got, initialA1)
	}

	second := startServer(t, db.url) // same schema: must resume on its own
	second.expectApplied("c1", false, amount)
	second.expectBalance("A1", initialA1-amount)
	second.expectBalance("A2", initialA2)
	if got := db.queryInt(`SELECT count(*) FROM transactions`); got != 1 {
		t.Errorf("transactions stored = %d, want 1", got)
	}

	second.send(ev) // the processor retries after the outage: plain duplicate
	second.expectApplied("c1", false, amount)
	second.expectBalance("A1", initialA1-amount)

	second.stop()
	if got := countSteps(second.logLines(), "applied", "c1"); got != 1 {
		t.Errorf("applied log lines in the second process = %d, want 1", got)
	}
}

// E12: every step leaves a structured line with the identifiers, and no line
// ever shows an amount, a balance or a secret.
func TestE12_LogsCarryStepsAndNoSensitiveData(t *testing.T) {
	const amount, after = 73_519, 126_481

	s, _ := start(t)

	applied := auth("ok", "A1", "t-ok", amount)
	s.send(applied)
	s.expectApplied("ok", false, amount)
	s.expectBalance("A1", after)

	s.send(applied) // duplicate
	s.expectApplied("ok", false, amount)

	if status, apiErr := s.postEvent(auth("ok", "A1", "t-ok", amount+1).body()); status != http.StatusConflict {
		t.Fatalf("conflict: got %d %q, want 409", status, apiErr.Error)
	}

	s.send(auth("poor", "A2", "t-poor", amount)) // A2 only has 50000
	s.expect("poor", statusRejected, "INSUFFICIENT_FUNDS")

	if status, _ := s.postEvent(strings.Replace(auth("bad-decimal", "A1", "t-bad", amount).body(),
		`"amount":73519`, `"amount":73519.5`, 1)); status != http.StatusBadRequest {
		t.Fatalf("decimal amount: got %d, want 400", status)
	}
	if status, _ := s.postEvent(auth("bad-negative", "A1", "t-neg", -amount).body()); status != http.StatusUnprocessableEntity {
		t.Fatalf("negative amount: got %d, want 422", status)
	}
	s.expectBalance("A1", after)
	s.expectBalance("A2", initialA2)

	s.stop() // flushes the lines written after each response
	lines := s.logLines()
	if len(lines) == 0 {
		t.Fatal("the server logged nothing")
	}
	for i, line := range lines {
		if step, _ := line["step"].(string); step == "" {
			t.Errorf("log line %d has no step attribute: %v", i+1, line)
		}
	}

	wantSteps := []struct{ step, eventID string }{
		{"received", "ok"},
		{"accepted", "ok"},
		{"applied", "ok"},
		{"duplicate", "ok"},
		{"conflict", "ok"},
		{"received", "poor"},
		{"accepted", "poor"},
		{"rejected", "poor"},
		{"invalid", "bad-decimal"},
		{"invalid", "bad-negative"},
	}
	for _, w := range wantSteps {
		if countSteps(lines, w.step, w.eventID) == 0 {
			t.Errorf("no log line with step=%s for event_id=%s", w.step, w.eventID)
		}
	}
	// Lines about an event also say which purchase it belongs to.
	for i, line := range lines {
		switch line["step"] {
		case "received", "accepted", "applied", "rejected", "duplicate", "conflict":
			if id, _ := line["event_id"].(string); id == "" {
				t.Errorf("log line %d (step %v) has no event_id", i+1, line["step"])
			}
			if tx, _ := line["tx_id"].(string); tx == "" {
				t.Errorf("log line %d (step %v) has no tx_id", i+1, line["step"])
			}
		}
	}
	if got := countSteps(lines, "applied", "ok"); got != 1 {
		t.Errorf("applied log lines for the event = %d, want 1", got)
	}

	// Forbidden keys and secrets are checked by stop() for every scenario;
	// here the distinctive digits prove no amount or balance slipped through.
	s.assertNoDigits(strconv.Itoa(amount), strconv.Itoa(after))
}
