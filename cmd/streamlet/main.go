package main

import (
	"log"
	"net/http"

	"github.com/arslannnnn/streamlet/internal/broker"
	httpHandler "github.com/arslannnnn/streamlet/internal/http"
)

func main() {
	b := broker.NewBroker()                                 // брокер - хранит все очереди в памяти
	handler := httpHandler.NewHandler(b)                    // хендлер - принимает запросы и вызывает брокера
	loggedHandler := httpHandler.LoggingMiddleware(handler) // оборачиваем хендлер для логирования запросов
	log.Println("streamlet broker started")

	// запуск сервера
	if err := http.ListenAndServe(":8080", loggedHandler); err != nil {
		log.Fatal(err)
	}
}
