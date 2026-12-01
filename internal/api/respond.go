package api

import (
	"encoding/json"
	"net/http"
)

// errorBody is the single error shape of the API.
type errorBody struct {
	Error     string `json:"error"`
	Field     string `json:"field,omitempty"`
	Retryable bool   `json:"retryable,omitempty"`
}

// writeJSON writes v with the given status. Bodies are tiny, so an encoding
// or write error can only mean the client went away.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, code, field string) {
	writeJSON(w, status, errorBody{Error: code, Field: field})
}
