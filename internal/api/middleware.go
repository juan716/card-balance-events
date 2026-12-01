package api

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"saldo-tarjetas/internal/obs"
)

// HeaderRequestID carries the id that ties a response to its log lines.
const HeaderRequestID = "X-Request-Id"

// withObservability assigns a request id (echoed as X-Request-Id), recovers
// panics as 500 INTERNAL and logs one line per request. The line carries the
// method and the route pattern, never the body or the query string.
func withObservability(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		id := newRequestID()
		ctx := obs.WithRequestID(r.Context(), id)
		r = r.WithContext(ctx)
		w.Header().Set(HeaderRequestID, id)
		rec := &statusRecorder{ResponseWriter: w}

		defer func() {
			if p := recover(); p != nil {
				if p == http.ErrAbortHandler {
					panic(p)
				}
				obs.Log(ctx, logger, slog.LevelError, obs.StepPanic,
					slog.String(obs.KeyError, fmt.Sprint(p)))
				if !rec.wrote {
					writeError(rec, http.StatusInternalServerError, codeInternal, "")
				}
			}
			level := slog.LevelInfo
			if rec.status() >= http.StatusInternalServerError {
				level = slog.LevelError
			}
			obs.Log(ctx, logger, level, obs.StepRequest,
				slog.String("method", r.Method),
				slog.String("route", route(r)),
				slog.Int(obs.KeyStatus, rec.status()),
				slog.Int64(obs.KeyDuration, time.Since(start).Milliseconds()))
		}()

		next.ServeHTTP(rec, r)
	})
}

// route is the matched mux pattern, so path values never reach the log line
// through here (handlers log the ids they need as proper attributes).
func route(r *http.Request) string {
	if r.Pattern != "" {
		return r.Pattern
	}
	return "unmatched"
}

// newRequestID returns 16 random hex characters.
func newRequestID() string {
	var b [8]byte
	_, _ = rand.Read(b[:]) // crypto/rand.Read never fails
	return hex.EncodeToString(b[:])
}

// statusRecorder remembers the status code for the request log line.
type statusRecorder struct {
	http.ResponseWriter
	code  int
	wrote bool
}

func (s *statusRecorder) WriteHeader(code int) {
	if !s.wrote {
		s.code, s.wrote = code, true
	}
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusRecorder) Write(b []byte) (int, error) {
	if !s.wrote {
		s.code, s.wrote = http.StatusOK, true
	}
	return s.ResponseWriter.Write(b)
}

func (s *statusRecorder) status() int {
	if !s.wrote {
		return http.StatusOK
	}
	return s.code
}

// Unwrap lets http.ResponseController reach the underlying writer.
func (s *statusRecorder) Unwrap() http.ResponseWriter { return s.ResponseWriter }
