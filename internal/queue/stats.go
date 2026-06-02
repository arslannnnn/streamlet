package queue

// статистика по одной очереди
type Stats struct {
	Name           string `json:"name"`            // имя очереди
	Ready          int    `json:"ready"`           // скок соо готовых к выдачи now
	InFlight       int    `json:"in_flight"`       // соо в обработке now
	PublishedTotal uint64 `json:"published_total"` // всего опубликованных соо oat
	DeliveredTotal uint64 `json:"delivered_total"` // скок раз соо были выданы консьюмерам oat
	AckedTotal     uint64 `json:"acked_total"`     // успешно подтвержденные соо oat
	RequeuedTotal  uint64 `json:"requeued_total"`  // вернувшиеся по таймауту соо oat
}

// Stats возвращает текущую статистику очереди
func (q *Queue) Stats() Stats {
	q.mu.Lock()
	defer q.mu.Unlock()

	return Stats{
		Name:           q.name,
		Ready:          len(q.ready),
		InFlight:       len(q.inFlight),
		PublishedTotal: q.publishedTotal,
		DeliveredTotal: q.deliveredTotal,
		AckedTotal:     q.ackedTotal,
		RequeuedTotal:  q.requeuedTotal,
	}
}
