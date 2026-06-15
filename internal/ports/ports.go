package ports

import (
	"context"
	"time"

	"github.com/ikermy/history/internal/domain"
)

// ItemRepository описывает операции с GeneratedItem в бд (п.4.1.1 ТЗ)
type ItemRepository interface {
	Create(ctx context.Context, item *domain.GeneratedItem) error // (п.4.3 ТЗ)
	GetByID(ctx context.Context, id string) (*domain.GeneratedItem, error)
	GetByUserID(ctx context.Context, userID string, filter domain.Filter) ([]domain.GeneratedItem, int64, error) // (п.6.2 ТЗ)
	Update(ctx context.Context, item *domain.GeneratedItem) error                                                // (п.7.5.2 ТЗ)
	SoftDelete(ctx context.Context, id, userID string) error                                                     // (п.7.1 ТЗ)
	HardDeleteExpired(ctx context.Context, barCodeOlderThan, failedOlderThan time.Time) (int64, error)           // (п.7.3 ТЗ)

	// Дополнительные методы
	GetByIDs(ctx context.Context, userID string, ids []string) ([]domain.GeneratedItem, error)
	GetLastByUser(ctx context.Context, userID string) (*domain.GeneratedItem, error)
	GetStats(ctx context.Context, userID string, from, to time.Time) (*domain.Stats, error) // (п.8.1 ТЗ)
	GetBulkStats(ctx context.Context, userID string, batchID string) (*domain.Stats, error) // (п.5.3 ТЗ)
}

// BatchHistoryRepository описывает операции с BatchHistory в бд (п.4.1.1 ТЗ)
type BatchHistoryRepository interface {
	Create(ctx context.Context, batch *domain.BatchHistory) error
	GetByID(ctx context.Context, batchID string) (*domain.BatchHistory, error)
	Update(ctx context.Context, batch *domain.BatchHistory) error
	Upsert(ctx context.Context, batch *domain.BatchHistory) error                                          // (п.6 аудита): потокобезопасный INSERT ... ON CONFLICT DO UPDATE
	GetByUserID(ctx context.Context, userID string, page, limit int) ([]domain.BatchHistory, int64, error) // (п.5.1 ТЗ)
}

// FailedGenerationRepository описывает операции с FailedGeneration в бд (п.4.1.1 ТЗ)
type FailedGenerationRepository interface {
	Create(ctx context.Context, failed *domain.FailedGeneration) error // (п.4.3 ТЗ)
	GetByUserID(ctx context.Context, userID string, page, limit int) ([]domain.FailedGeneration, int64, error)
}

// DLQRepository описывает операции с DLQ (п.13.7 ТЗ)
type DLQRepository interface {
	Save(ctx context.Context, msg *DLQMessage) error
	GetStats(ctx context.Context) (map[string]int, map[string]int, int, error)
	GetByID(ctx context.Context, id int64) (*DLQMessage, error)
	Delete(ctx context.Context, id int64) error
}

// EventPublisher описывает методы публикации сообщений в Kafka
type EventPublisher interface {
	PublishBarcodeEdited(ctx context.Context, event BarcodeEditedEvent) error
	PublishToDLQ(ctx context.Context, topic string, payload []byte, err error, retryCount int) error
}

// DLQMessage представляет структуру сообщения в Dead Letter Queue
type DLQMessage struct {
	ID            int64     `json:"id,omitempty"`
	OriginalTopic string    `json:"originalTopic"`
	Payload       []byte    `json:"payload"`
	Error         string    `json:"error"`
	RetryCount    int       `json:"retryCount"`
	Timestamp     time.Time `json:"timestamp"`
	NextRetryAt   time.Time `json:"nextRetryAt"`
}

// Структура события для Kafka
type BarcodeEditedEvent struct {
	ID        string    `json:"id"`
	Field     string    `json:"field"`
	NewValue  any       `json:"newValue"`
	NewUrl    string    `json:"newUrl"`
	Timestamp time.Time `json:"timestamp"`
}
