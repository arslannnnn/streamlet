package http

import (
	"log"
	"net/http"
	"time"
)

// ResponseWriter + http статус код
type responseWriter struct {
	http.ResponseWriter
	statusCode int
}

// LoggingMiddleware логирует запросы
func LoggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now() // момент начала обработки

		// обертка ResponseWriter для перехвата http статуса
		rw := &responseWriter{
			ResponseWriter: w,
			statusCode:     http.StatusOK, // статус по умолчанию
		}

		next.ServeHTTP(rw, r) // передача запроса next хэндлеру

		duration := time.Since(start) // сколько времени с момента start (время обработки)

		log.Printf(
			"method=%s path=%s status=%d duration=%s",
			r.Method,      // http метод
			r.URL.Path,    // путь запроса
			rw.statusCode, // http код
			duration,      // время обработки запроса
		)
	})
}

// WriteHeader передает http статус ResponseWriter
func (rw *responseWriter) WriteHeader(statusCode int) {
	rw.statusCode = statusCode // сохраняем статус

	rw.ResponseWriter.WriteHeader(statusCode)
}
