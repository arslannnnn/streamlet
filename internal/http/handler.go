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
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) { // w - ответ клиенту , r - входящий http запрос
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
		http.Error(w, "invalid json", http.StatusBadRequest) // если json кривой
		return
	}

	// ошибка при отсутствии имени
	if req.Name == "" {
		http.Error(w, "name required", http.StatusBadRequest)
		return
	}

	// создание очереди
	err := h.broker.CreateQueue(req.Name)
	if err != nil {
		// ошибка если очередь уже существует
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	// ок - 201 Created
	w.WriteHeader(http.StatusCreated)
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

func (h *Handler) handlePublish(
	w http.ResponseWriter, // объект для отправки http ответа
	r *http.Request, //  входящий http запрос
	q *queue.Queue, // очередь
) {
	var req PublishRequest

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}

	msg := &models.Message{
		ID:        generateID(),
		Body:      []byte(req.Body), // из string в []byte
		CreatedAt: time.Now(),
	}

	q.Publish(msg)

	w.WriteHeader(http.StatusAccepted)
}

// handleConsume выдает сообщение из очереди
func (h *Handler) handleConsume(w http.ResponseWriter, r *http.Request, q *queue.Queue) {
	msg, deliveryID := q.Consume("http-consumer", 10*time.Second)

	if msg == nil {
		http.Error(w, "no message", http.StatusNoContent)
		return
	}

	// ответ
	resp := map[string]string{
		"message":     string(msg.Body), // из []byte в string
		"delivery_id": deliveryID,
	}

	json.NewEncoder(w).Encode(resp) // запись json в ответ
}

// структура для чтения json запроса и подтверждения сообщения
type ackRequest struct {
	DeliveryID string `json:"delivery_id"` // id доставки, которую нужно подтвердить
}

// handleAck подтверждает что consumer успешно обработал сообщение
func (h *Handler) handleAck(w http.ResponseWriter, r *http.Request, q *queue.Queue) {
	var req ackRequest // сюда распарсим json из тела запроса

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}

	// проверка что delivery_id передан
	if req.DeliveryID == "" {
		http.Error(w, "delivery_id required", http.StatusBadRequest)
		return
	}

	// подтверждение прошло успешно
	ok := q.Ack(req.DeliveryID)

	// такого delivery_id нет
	if !ok {
		http.Error(w, "invalid delivery_id", http.StatusBadRequest)
		return
	}

	// подтверждение принято
	w.WriteHeader(http.StatusOK)
}

// handleStats возвращает текущую статистику очереди
func (h *Handler) handleStats(w http.ResponseWriter, r *http.Request, q *queue.Queue) {

	// добавление http заголовка
	w.Header().Set("Content-Type", "application/json")

	stats := q.Stats()

	if err := json.NewEncoder(w).Encode(stats); err != nil {
		http.Error(w, "failed to encode response", http.StatusInternalServerError)
		return
	}
}

// генерация уникального id
func generateID() string {
	return uuid.New().String() //  uuid в string
}
