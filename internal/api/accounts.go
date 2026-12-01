package api

import (
	"log/slog"
	"net/http"

	"saldo-tarjetas/internal/obs"
)

type balanceView struct {
	AccountID string `json:"account_id"`
	Balance   int64  `json:"balance"`
}

func (h *handler) getBalance(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("account_id")
	balance, ok, err := h.st.Balance(r.Context(), id)
	if err != nil {
		h.unavailable(w, r, err, slog.String(obs.KeyAccountID, id))
		return
	}
	if !ok {
		writeError(w, http.StatusNotFound, codeAccountNotFound, "")
		return
	}
	writeJSON(w, http.StatusOK, balanceView{AccountID: id, Balance: balance})
}
