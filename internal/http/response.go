package http

import (
	"encoding/json"
	"net/http"
)

// errorResponse - стандартная ошибка
type errorResponse struct {
	Error string `json:"error"`
}

// writeJSON отправляет JSON клиенту
func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json") // ответ в json
	w.WriteHeader(status)
	encoder := json.NewEncoder(w)
	_ = encoder.Encode(data)
}

// writeError отправляет клиенту ошибку
func writeError(w http.ResponseWriter, status int, message string) {
	// отправляем ошибку через json
	writeJSON(w, status, errorResponse{
		Error: message,
	})
}
