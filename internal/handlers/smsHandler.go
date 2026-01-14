package handlers

import (
	"encoding/json"
	"net/http"
	"strings"

	"sms-store/internal/service"
)

type SMSHandler struct {
	service *service.SMSService
}

func NewSMSHandler(service *service.SMSService) *SMSHandler {
	return &SMSHandler{service: service}
}

func (h *SMSHandler) GetUserMessages(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// Expected: /v1/user/{userId}/messages
	parts := strings.Split(r.URL.Path, "/")
	if len(parts) != 5 || parts[4] != "messages" {
		http.NotFound(w, r)
		return
	}

	userID := parts[3]

	records, err := h.service.GetUserMessages(r.Context(), userID)
	if err != nil {
		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(records)
}
