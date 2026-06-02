package broker

import (
	"errors"
	"sync"

	"github.com/arslannnnn/streamlet/internal/queue"
)

var (
	ErrQueueExists   = errors.New("queue already exists") // очередь уже существует
	ErrQueueNotFound = errors.New("queue not found")      // очередь не найдена
)

// Broker хранит все очереди
type Broker struct {
	mu     sync.RWMutex            // можно параллельно читать (RLock)
	queues map[string]*queue.Queue // мапа очередей , индексированных по имени
}

// конструктор NewBroker() создает новый брокер
func NewBroker() *Broker {
	return &Broker{
		queues: make(map[string]*queue.Queue),
	}
}

// CreateQueue создает новую очередь
func (b *Broker) CreateQueue(name string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	// если очередь уже есть - err
	if _, exists := b.queues[name]; exists { // exists - bool
		return ErrQueueExists
	}

	q := queue.NewQueue(name) // создаем новую очередь
	b.queues[name] = q        // сохраняем в мапе

	return nil
}

// GetQueue возвращает очередь по имени
func (b *Broker) GetQueue(name string) (*queue.Queue, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	q, exists := b.queues[name]
	if !exists {
		return nil, ErrQueueNotFound
	}

	return q, nil
}

// DeleteQueue удаляет очередь
func (b *Broker) DeleteQueue(name string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	q, exists := b.queues[name]
	if !exists {
		return ErrQueueNotFound
	}

	q.Close()              // остановка очереди
	delete(b.queues, name) // удаление из мапы (delete удаляет по ключу)

	return nil
}

// ListQueue возвращает список имен всех очередей
func (b *Broker) ListQueue() []string {
	b.mu.RLock()
	defer b.mu.RUnlock()

	names := make([]string, 0, len(b.queues))

	for name := range b.queues {
		names = append(names, name)
	}

	return names
}

// ListStats возвращает статистику по всем очередям
func (b *Broker) ListStats() map[string]queue.Stats {
	b.mu.RLock()
	defer b.mu.RUnlock()

	result := make(map[string]queue.Stats)

	for name, q := range b.queues {
		result[name] = q.Stats()
	}

	return result
}
