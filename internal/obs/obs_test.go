package obs_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"saldo-tarjetas/internal/ledger"
	"saldo-tarjetas/internal/obs"
)

func attrMap(attrs []slog.Attr) map[string]string {
	m := make(map[string]string, len(attrs))
	for _, a := range attrs {
		m[a.Key] = a.Value.String()
	}
	return m
}

func assertNoSensitiveKeys(t *testing.T, attrs []slog.Attr) {
	t.Helper()
	for _, a := range attrs {
		switch a.Key {
		case "amount", "balance", "remaining", "partial", "ts":
			t.Errorf("attribute %q must never be logged", a.Key)
		}
		if strings.Contains(a.Value.String(), "73519") {
			t.Errorf("attribute %q carries the amount: %v", a.Key, a.Value)
		}
	}
}

func TestEventAttrs_OnlyIdentifiers(t *testing.T) {
	ev := ledger.Event{
		EventID: "e1", Type: ledger.Authorization, AccountID: "A1", TxID: "t1",
		Amount: 73519, TS: time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC),
	}
	attrs := obs.EventAttrs(ev)
	assertNoSensitiveKeys(t, attrs)

	got := attrMap(attrs)
	want := map[string]string{"event_id": "e1", "tx_id": "t1", "account_id": "A1", "type": "AUTHORIZATION"}
	if len(got) != len(want) {
		t.Errorf("attrs = %v, want exactly %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %q, want %q", k, got[k], v)
		}
	}
}

func TestEventAttrs_EmptyIdentifiersAreOmitted(t *testing.T) {
	if attrs := obs.EventAttrs(ledger.Event{Amount: 73519}); len(attrs) != 0 {
		t.Errorf("attrs = %v, want none for an event without identifiers", attrs)
	}
	got := attrMap(obs.EventAttrs(ledger.Event{EventID: "e1", Amount: 73519}))
	if len(got) != 1 || got["event_id"] != "e1" {
		t.Errorf("attrs = %v, want only event_id", got)
	}
}

func TestResultAttrs(t *testing.T) {
	cases := []struct {
		name string
		res  ledger.Result
		want map[string]string
	}{
		{
			"applied",
			ledger.Result{EventID: "e1", TxID: "t1", AccountID: "A1", Type: ledger.Reversal,
				Outcome: ledger.Applied, Partial: true, Remaining: 73519},
			map[string]string{"event_id": "e1", "tx_id": "t1", "account_id": "A1", "type": "REVERSAL", "outcome": "APPLIED"},
		},
		{
			"rejected with reason",
			ledger.Result{EventID: "e1", TxID: "t1", AccountID: "A1", Type: ledger.Authorization,
				Outcome: ledger.Rejected, Reason: ledger.ReasonInsufficientFunds},
			map[string]string{"event_id": "e1", "tx_id": "t1", "account_id": "A1", "type": "AUTHORIZATION",
				"outcome": "REJECTED", "reason": "INSUFFICIENT_FUNDS"},
		},
		{
			"rejected with field",
			ledger.Result{EventID: "e1", Outcome: ledger.Rejected, Reason: ledger.ReasonInvalidEvent, Field: "tx_id"},
			map[string]string{"event_id": "e1", "outcome": "REJECTED", "reason": "INVALID_EVENT", "field": "tx_id"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			attrs := obs.ResultAttrs(tc.res)
			assertNoSensitiveKeys(t, attrs)
			got := attrMap(attrs)
			if len(got) != len(tc.want) {
				t.Errorf("attrs = %v, want exactly %v", got, tc.want)
			}
			for k, v := range tc.want {
				if got[k] != v {
					t.Errorf("%s = %q, want %q", k, got[k], v)
				}
			}
		})
	}
}

func TestRequestID(t *testing.T) {
	if got := obs.RequestID(context.Background()); got != "" {
		t.Errorf("RequestID of a bare context = %q, want empty", got)
	}
	ctx := obs.WithRequestID(context.Background(), "abc123")
	if got := obs.RequestID(ctx); got != "abc123" {
		t.Errorf("RequestID = %q, want abc123", got)
	}
	child, cancel := context.WithCancel(ctx)
	defer cancel()
	if got := obs.RequestID(child); got != "abc123" {
		t.Errorf("RequestID of a derived context = %q, want abc123", got)
	}
}

func TestLog_StepAndRequestID(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	obs.Log(context.Background(), logger, slog.LevelInfo, obs.StepWorker, slog.String(obs.KeyOutcome, "started"))
	obs.Log(obs.WithRequestID(context.Background(), "req-1"), logger, slog.LevelWarn, obs.StepRetry,
		slog.String(obs.KeyEventID, "e1"), slog.Int(obs.KeyAttempt, 2), obs.Err(errors.New("db down")))

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("got %d lines, want 2:\n%s", len(lines), buf.String())
	}
	var first, second map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &first); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(lines[1]), &second); err != nil {
		t.Fatal(err)
	}

	if first["step"] != "worker" || first["msg"] != "worker" || first["level"] != "INFO" || first["outcome"] != "started" {
		t.Errorf("first line = %v", first)
	}
	if _, ok := first["request_id"]; ok {
		t.Errorf("request_id present without a request: %v", first)
	}
	if second["step"] != "retry" || second["level"] != "WARN" || second["request_id"] != "req-1" ||
		second["event_id"] != "e1" || second["attempt"] != float64(2) || second["error"] != "db down" {
		t.Errorf("second line = %v", second)
	}
}

func TestLog_RespectsLevel(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn}))
	obs.Log(context.Background(), logger, slog.LevelDebug, obs.StepSkipped)
	obs.Log(context.Background(), logger, slog.LevelInfo, obs.StepApplied)
	if buf.Len() != 0 {
		t.Errorf("lines below the handler level were written:\n%s", buf.String())
	}
	obs.Log(context.Background(), logger, slog.LevelError, obs.StepFailed)
	if !strings.Contains(buf.String(), `"step":"failed"`) {
		t.Errorf("error line missing:\n%s", buf.String())
	}
}

func TestSteps_AreDistinct(t *testing.T) {
	steps := []string{
		obs.StepReceived, obs.StepInvalid, obs.StepAccepted, obs.StepDuplicate, obs.StepConflict,
		obs.StepApplied, obs.StepRejected, obs.StepRetry, obs.StepFailed, obs.StepSkipped,
		obs.StepRequest, obs.StepPanic, obs.StepWorker, obs.StepServer,
	}
	seen := map[string]bool{}
	for _, s := range steps {
		if s == "" || seen[s] {
			t.Errorf("step %q is empty or repeated", s)
		}
		seen[s] = true
	}
}
