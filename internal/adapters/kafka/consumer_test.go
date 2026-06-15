package kafka

import (
	"context"
	"database/sql"
	"encoding/json"
	"testing"
	"time"

	"github.com/ikermy/history/internal/domain"
	"github.com/ikermy/history/internal/ports"
	"github.com/segmentio/kafka-go"
)

type MockItemRepo struct {
	ports.ItemRepository
	Items       map[string]*domain.GeneratedItem
	CreatedItem *domain.GeneratedItem
	UpdatedItem *domain.GeneratedItem
}

func (m *MockItemRepo) Create(ctx context.Context, item *domain.GeneratedItem) error {
	m.CreatedItem = item
	return nil
}

func (m *MockItemRepo) GetByID(ctx context.Context, id string) (*domain.GeneratedItem, error) {
	if item, ok := m.Items[id]; ok {
		return item, nil
	}
	return nil, nil // should return sql.ErrNoRows in real repo
}

func (m *MockItemRepo) Update(ctx context.Context, item *domain.GeneratedItem) error {
	m.UpdatedItem = item
	return nil
}

type MockBatchRepo struct {
	ports.BatchHistoryRepository
	Items         map[string]*domain.BatchHistory
	CreatedBatch  *domain.BatchHistory
	UpdatedBatch  *domain.BatchHistory
	UpsertedBatch *domain.BatchHistory
}

func (m *MockBatchRepo) GetByID(ctx context.Context, id string) (*domain.BatchHistory, error) {
	if item, ok := m.Items[id]; ok {
		return item, nil
	}
	return nil, sql.ErrNoRows
}

func (m *MockBatchRepo) Create(ctx context.Context, batch *domain.BatchHistory) error {
	m.CreatedBatch = batch
	return nil
}

func (m *MockBatchRepo) Update(ctx context.Context, batch *domain.BatchHistory) error {
	m.UpdatedBatch = batch
	return nil
}

func (m *MockBatchRepo) Upsert(ctx context.Context, batch *domain.BatchHistory) error {
	m.UpsertedBatch = batch
	return nil
}

type MockPublisher struct {
	ports.EventPublisher
	DLQTopic string
}

func (m *MockPublisher) PublishToDLQ(ctx context.Context, topic string, payload []byte, err error, retry int) error {
	m.DLQTopic = topic
	return nil
}

func TestConsumer_HandleBarcodeNew(t *testing.T) {
	repo := &MockItemRepo{}
	publisher := &MockPublisher{}
	c := &Consumer{
		historyRepo: repo,
		publisher:   publisher,
	}

	payload := GeneratedPayload{
		ID:         "build-123",
		UserID:     "user-456",
		BarcodeURL: "url1",
		Fields:     json.RawMessage(`{"name": "test"}`),
		Billing:    json.RawMessage(`{"transactionId": "tx-789"}`),
		CreatedAt:  time.Now(),
	}

	val, _ := json.Marshal(payload)
	msg := kafka.Message{
		Value: val,
		Key:   []byte("build-123"),
	}

	c.handleBarcodeNew(context.Background(), msg)

	if repo.CreatedItem == nil {
		t.Fatal("expected item to be created")
	}
	if repo.CreatedItem.ID != "build-123" {
		t.Errorf("expected ID build-123, got %s", repo.CreatedItem.ID)
	}
}

func TestConsumer_HandleBarcodeEdited(t *testing.T) {
	itemID := "item-1"
	initialURL := "old"
	repo := &MockItemRepo{
		Items: map[string]*domain.GeneratedItem{
			itemID: {ID: itemID, BarcodeURL: initialURL, EditsUsed: 0},
		},
	}
	publisher := &MockPublisher{}
	c := &Consumer{
		historyRepo: repo,
		publisher:   publisher,
	}

	newURL := "new-url"
	payload := EditedPayload{
		ID:        itemID,
		NewUrl:    newURL,
		Timestamp: time.Now(),
	}
	val, _ := json.Marshal(payload)
	msg := kafka.Message{Value: val}

	c.handleBarcodeEdited(context.Background(), msg)

	if repo.UpdatedItem == nil {
		t.Fatal("expected item to be updated")
	}
	if repo.UpdatedItem.EditsUsed != 1 {
		t.Errorf("expected EditsUsed 1, got %d", repo.UpdatedItem.EditsUsed)
	}

	if repo.UpdatedItem.BarcodeURL != newURL {
		t.Errorf("expected URL %s, got %s", newURL, repo.UpdatedItem.BarcodeURL)
	}
}

func TestConsumer_HandleBulkStatus(t *testing.T) {
	repo := &MockBatchRepo{Items: make(map[string]*domain.BatchHistory)}
	publisher := &MockPublisher{}
	c := &Consumer{
		batchRepo: repo,
		publisher: publisher,
	}

	batchID := "batch-1"
	payload := BulkStatusPayload{
		BatchID:   batchID,
		UserID:    "u1",
		Requested: 10,
		Status:    domain.BatchStatusFull,
	}
	val, _ := json.Marshal(payload)
	msg := kafka.Message{Value: val}

	t.Run("Create new batch", func(t *testing.T) {
		c.handleBulkStatus(context.Background(), msg)
		if repo.UpsertedBatch == nil {
			t.Fatal("expected batch to be upserted")
		}
		if repo.UpsertedBatch.BatchID != batchID {
			t.Errorf("expected batch ID %s, got %s", batchID, repo.UpsertedBatch.BatchID)
		}
	})

	t.Run("Create new batch - Partial Generated", func(t *testing.T) {
		batchID2 := "batch-2"
		payload2 := BulkStatusPayload{
			BatchID:   batchID2,
			UserID:    "u1",
			Requested: 10,
			Generated: 5,
			Status:    domain.BatchStatusPartialGenerated,
		}
		val, _ := json.Marshal(payload2)
		msg2 := kafka.Message{Value: val}

		c.handleBulkStatus(context.Background(), msg2)
		if repo.UpsertedBatch == nil || repo.UpsertedBatch.BatchID != batchID2 {
			t.Fatal("expected batch-2 to be upserted")
		}
		if repo.UpsertedBatch.Status != domain.BatchStatusPartialGenerated {
			t.Errorf("expected status PARTIAL_GENERATED, got %s", repo.UpsertedBatch.Status)
		}
	})

	t.Run("Create new batch - Failed", func(t *testing.T) {
		batchID3 := "batch-3"
		payload3 := BulkStatusPayload{
			BatchID: batchID3,
			UserID:  "u1",
			Status:  domain.BatchStatusFailed,
		}
		val, _ := json.Marshal(payload3)
		msg3 := kafka.Message{Value: val}

		c.handleBulkStatus(context.Background(), msg3)
		if repo.UpsertedBatch == nil || repo.UpsertedBatch.BatchID != batchID3 {
			t.Fatal("expected batch-3 to be upserted")
		}
		if repo.UpsertedBatch.Status != domain.BatchStatusFailed {
			t.Errorf("expected status FAILED, got %s", repo.UpsertedBatch.Status)
		}
	})
}
