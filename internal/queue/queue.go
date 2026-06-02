package queue

import (
	"sync"
	"time"

	"github.com/arslannnnn/streamlet/pkg/models"
	"github.com/google/uuid"
)

// сообщение выданное консьюмеру
type InFlightMessage struct {
	Message    *models.Message
	ConsumerID string
	Deadline   time.Time
}

// структура очереди
type Queue struct {
	name           string                      // имя очереди
	mu             sync.Mutex                  // мьютекс для защиты состояния очереди
	ready          []*models.Message           // сообщения готовые к выдаче
	inFlight       map[string]*InFlightMessage //сообщения в обработке (key = deliveryID)
	cond           *sync.Cond                  // сигнализация для консьюмеров
	closed         bool                        // флаг закрытия очереди
	stopCh         chan struct{}               // канал для остановки фоновой горутины
	publishedTotal uint64                      // всего опубликованных сообщений
	deliveredTotal uint64                      // всего выдано консьюмеру
	ackedTotal     uint64                      // всего подтверждено Ack
	requeuedTotal  uint64                      // всего возвращено после таймаута
}

// NewQueue создает новую очередь
func NewQueue(name string) *Queue {
	q := &Queue{
		name:     name,
		ready:    make([]*models.Message, 0),
		inFlight: make(map[string]*InFlightMessage),
		stopCh:   make(chan struct{}),
	}

	q.cond = sync.NewCond(&q.mu)

	go q.requeueExpiredMessages() // фоновая горутина которая возвращает просроченные соо обратно в ready

	return q
}

// Publish добавляет соо в очередь
func (q *Queue) Publish(msg *models.Message) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.closed {
		return
	}

	q.ready = append(q.ready, msg) // добавление сообщения в конец очереди
	q.publishedTotal++
	q.cond.Signal() // сигнал ожидающему консьюмеру
}

// Consume забирает сообщение из очереди
func (q *Queue) Consume(consumerID string, visibilityTimeout time.Duration) (*models.Message, string) {
	q.mu.Lock()
	defer q.mu.Unlock()

	for len(q.ready) == 0 && !q.closed { // пока в очереди нет соо и очередь не закрыта
		q.cond.Wait() // ждем
	}

	if q.closed { // если очередь закрыта
		return nil, ""
	}

	msg := q.ready[0]     // 1ое соо из ready
	q.ready = q.ready[1:] // удаление 1ого элемента

	deliveryID := generateDeliveryID() // уникальный delivery ID

	// сохранение соо в inFlight пока консьюмер не отправит в ack
	q.inFlight[deliveryID] = &InFlightMessage{
		Message:    msg,
		ConsumerID: consumerID,
		Deadline:   time.Now().Add(visibilityTimeout),
	}

	q.deliveredTotal++

	return msg, deliveryID
}

// Ack подтверждает обработку сообщения
func (q *Queue) Ack(deliveryID string) bool {
	q.mu.Lock()
	defer q.mu.Unlock()

	if _, ok := q.inFlight[deliveryID]; !ok {
		return false
	}

	delete(q.inFlight, deliveryID)

	q.ackedTotal++

	return true
}

// генерация deliveryID
func generateDeliveryID() string {
	id := uuid.New()

	return id.String()
}

// воркер который возвращает просроченные сообщения
func (q *Queue) requeueExpiredMessages() {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	// бесконечный цикл для воркера
	for {
		select {
		case <-ticker.C: // case срабатывает на каждом тике таймера
			q.mu.Lock()

			if q.closed {
				q.mu.Unlock()
				return
			}

			now := time.Now() // текущее время для проверки дедлайнов

			// проверка всех inflight сообщений на истекший делайн
			for deliveryID, inFlightMsg := range q.inFlight {
				if now.Before(inFlightMsg.Deadline) {
					continue
				}

				inFlightMsg.Message.DeliveryCount++
				q.ready = append(q.ready, inFlightMsg.Message)
				delete(q.inFlight, deliveryID)
				q.requeuedTotal++
				q.cond.Signal()
			}
			q.mu.Unlock()
		case <-q.stopCh:
			return
		}
	}
}

// Close останавливает очередь и будит консьюмеров
func (q *Queue) Close() {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.closed {
		return
	}

	q.closed = true // очередь закрыта
	close(q.stopCh) // закрытие канала для всех кто его слушает

	q.cond.Broadcast() // будит всех ожидающих консьюмеров
}
