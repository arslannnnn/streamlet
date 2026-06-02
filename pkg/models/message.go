package models

import "time"

type Message struct {
	ID        string    // уникальный id соо
	Body      []byte    // содержимое
	CreatedAt time.Time // время создания

	DeliveryCount int // сколько раз соо доставлялось
}
