package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"

	"saldo-tarjetas/internal/ledger"
)

// decodeError is a reception-time refusal detected while parsing the body.
type decodeError struct {
	status int    // HTTP status to answer
	code   string // error code for the body
	field  string // offending JSON field, or "body"
}

func (e *decodeError) Error() string { return e.code + ": " + e.field }

func badFormat(field string) *decodeError {
	return &decodeError{status: http.StatusBadRequest, code: codeInvalidFormat, field: field}
}

// decodeEvent parses exactly one JSON object into an Event, strictly:
// strings must be JSON strings, amount must be an integer literal (it never
// goes through float64) and ts must be RFC 3339. Unknown fields are ignored.
// Absent string fields and ts are left empty for ledger.Validate to report;
// an absent amount is a format error. On failure the returned event carries
// whatever identifiers were readable, for logging only.
func decodeEvent(body io.Reader) (ledger.Event, *decodeError) {
	var ev ledger.Event

	dec := json.NewDecoder(body)
	var raw map[string]json.RawMessage
	if err := dec.Decode(&raw); err != nil {
		return ev, bodyError(err)
	}
	if raw == nil { // the literal null
		return ev, badFormat("body")
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		if tooLarge(err) {
			return ev, bodyError(err)
		}
		return ev, badFormat("body") // trailing data after the object
	}

	var typ string
	for _, f := range []struct {
		name string
		dst  *string
	}{
		{"event_id", &ev.EventID},
		{"type", &typ},
		{"account_id", &ev.AccountID},
		{"tx_id", &ev.TxID},
	} {
		v, ok := raw[f.name]
		if !ok {
			continue
		}
		s, isString := jsonString(v)
		if !isString {
			return ev, badFormat(f.name)
		}
		*f.dst = s
		if f.name == "type" {
			ev.Type = ledger.EventType(s)
		}
	}

	amount, derr := parseAmount(raw["amount"])
	if derr != nil {
		return ev, derr
	}
	ev.Amount = amount

	if v, ok := raw["ts"]; ok {
		s, isString := jsonString(v)
		if !isString {
			return ev, badFormat("ts")
		}
		ts, err := time.Parse(time.RFC3339, s)
		if err != nil {
			return ev, badFormat("ts")
		}
		ev.TS = ts
	}
	return ev, nil
}

// parseAmount accepts only an integer literal (-?[0-9]+). Strings, null,
// decimals (even 50000.00), exponents and a missing field are format errors.
// A well-formed integer that does not fit in int64 is out of range.
func parseAmount(raw json.RawMessage) (int64, *decodeError) {
	lit := bytes.TrimSpace(raw)
	if !isIntegerLiteral(lit) {
		return 0, badFormat("amount")
	}
	n, err := strconv.ParseInt(string(lit), 10, 64)
	if err != nil {
		return 0, &decodeError{
			status: http.StatusUnprocessableEntity,
			code:   string(ledger.ReasonAmountOutOfRange),
			field:  "amount",
		}
	}
	return n, nil
}

// isIntegerLiteral reports whether b matches ^-?[0-9]+$.
func isIntegerLiteral(b []byte) bool {
	if len(b) > 0 && b[0] == '-' {
		b = b[1:]
	}
	if len(b) == 0 {
		return false
	}
	for _, c := range b {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

// jsonString decodes raw only if it is a JSON string (null is not).
func jsonString(raw json.RawMessage) (string, bool) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || raw[0] != '"' {
		return "", false
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", false
	}
	return s, true
}

func bodyError(err error) *decodeError {
	if tooLarge(err) {
		return &decodeError{status: http.StatusRequestEntityTooLarge, code: codeInvalidFormat, field: "body"}
	}
	return badFormat("body")
}

func tooLarge(err error) bool {
	var mbe *http.MaxBytesError
	return errors.As(err, &mbe)
}
