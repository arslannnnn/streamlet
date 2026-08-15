package http

import (
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/arslannnnn/streamlet/internal/broker"
	"github.com/arslannnnn/streamlet/internal/queue"
	"github.com/arslannnnn/streamlet/pkg/models"
	"github.com/google/uuid"
)

// Handler - http слой
type Handler struct {
	broker *broker.Broker // ссылка на брокер
}

// NewHandler создает новый handler
func NewHandler(b *broker.Broker) *Handler {
	return &Handler{broker: b}
}

// ServeHTTP обрабатывает входящие HTTP-запросы
func (h *Handler) ServeHTTP(
	w http.ResponseWriter, // ответ клиенту
	r *http.Request, // входящий http запрос
) {
	path := r.URL.Path

	// post /queues - создание новой очереди
	if path == "/queues" && r.Method == http.MethodPost {
		h.handleCreateQueue(w, r)
		return
	}

	// /queues/ - действие над конкретной очередью
	if strings.HasPrefix(path, "/queues/") {
		h.handleQueueAction(w, r)
		return
	}

	// если такого маршрута нет - 404
	http.NotFound(w, r)
}

// запрос на создание очереди
type createQueueRequest struct {
	Name string `json:"name"` // имя очереди
}

// handleCreateQueue обрабатывает post /queues
func (h *Handler) handleCreateQueue(w http.ResponseWriter, r *http.Request) {
	var req createQueueRequest // данные из json запроса

	// декодер для чтения json из тела запроса
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json") // если json кривой
		return
	}

	// ошибка при отсутствии имени
	if req.Name == "" {
		writeError(w, http.StatusBadRequest, "name required")
		return
	}

	// создание очереди
	err := h.broker.CreateQueue(req.Name)
	if err != nil {
		// ошибка если очередь уже существует
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	// 201 Created & информация об очереди
	writeJSON(w, http.StatusCreated, map[string]string{
		"message": "queue created",
		"name":    req.Name,
	})
}

func (h *Handler) handleQueueAction(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(r.URL.Path, "/") // разбиваем путь на части

	// должно быть минимум 4 части
	if len(parts) < 4 {
		http.NotFound(w, r)
		return
	}

	queueName := parts[2] // имя очереди
	action := parts[3]    // самое действие

	// получаем очередь из брокера
	q, err := h.broker.GetQueue(queueName)
	if err != nil {
		http.Error(w, "queue not found", http.StatusNotFound)
		return
	}

	switch action {
	case "publish":
		h.handlePublish(w, r, q)

	case "consume":
		h.handleConsume(w, r, q)

	case "ack":
		h.handleAck(w, r, q)

	case "stats":
		h.handleStats(w, r, q)

	default:
		http.NotFound(w, r)
	}
}

// структура запроса publish
type PublishRequest struct {
	Body string `json:"body"` // текст сообщения
}

func (h *Handler) handlePublish(w http.ResponseWriter, r *http.Request, q *queue.Queue) {
	var req PublishRequest // декод json клиента

	// чтение json из тела http запроса
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json")
		return
	}

	// модель сообщения для Queue
	msg := &models.Message{
		ID:        generateID(),     // uuid сообщения
		Body:      []byte(req.Body), // из string в []byte
		CreatedAt: time.Now(),       // время публикации
	}

	q.Publish(msg)

	// 202 Accepted & id
	writeJSON(w, http.StatusAccepted, map[string]string{
		"message":    "message published",
		"message_id": msg.ID,
	})
}

// handleConsume выдает сообщение из очереди
func (h *Handler) handleConsume(w http.ResponseWriter, _ *http.Request, q *queue.Queue) {

	// Consume забирает соо из ready в inFlight на 10 sec
	msg, deliveryID := q.Consume("http-consumer", 10*time.Second)

	// nil == получить соо не удалось
	if msg == nil {
		writeError(w, http.StatusNoContent, "no message")
		return
	}

	// ответ
	writeJSON(w, http.StatusOK, map[string]string{
		"message":     string(msg.Body),
		"delivery_id": deliveryID,
	})
}

// структура для чтения json запроса и подтверждения сообщения
type AckRequest struct {
	DeliveryID string `json:"delivery_id"` // id доставки соо, которую нужно подтвердить
}

// handleAck подтверждает что consumer успешно обработал сообщение
func (h *Handler) handleAck(w http.ResponseWriter, r *http.Request, q *queue.Queue) {
	var req AckRequest // сюда распарсим json из тела запроса

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json")
		return
	}

	// пустой delivery_id - некорректный запрос
	if req.DeliveryID == "" {
		writeError(w, http.StatusBadRequest, "delivery_id required")
		return
	}

	// если такого delivery_id нет
	if ok := q.Ack(req.DeliveryID); !ok {
		writeError(w, http.StatusBadRequest, "invalid delivery_id")
		return
	}

	// подтверждение успешно принято
	writeJSON(w, http.StatusOK, map[string]string{
		"message": "message acknowledged",
	})
}

// handleStats возвращает текущую статистику очереди
func (h *Handler) handleStats(w http.ResponseWriter, _ *http.Request, q *queue.Queue) {

	// текущее состояние очереди
	stats := q.Stats()

	writeJSON(w, http.StatusOK, stats)
}

// генерация уникального id
func generateID() string {
	return uuid.New().String() //  uuid в string
}
