package usecase

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/ikermy/history/internal/domain"
	"github.com/ikermy/history/internal/ports"
)

// MockItemRepository is a manual mock for ports.ItemRepository
type MockItemRepository struct {
	ports.ItemRepository
	Items        map[string]*domain.GeneratedItem
	UpdateCalled bool
}

func (m *MockItemRepository) GetByID(ctx context.Context, id string) (*domain.GeneratedItem, error) {
	item, ok := m.Items[id]
	if !ok {
		return nil, ErrNotFound
	}
	return item, nil
}

func (m *MockItemRepository) Update(ctx context.Context, item *domain.GeneratedItem) error {
	m.UpdateCalled = true
	m.Items[item.ID] = item
	return nil
}

func (m *MockItemRepository) GetByUserID(ctx context.Context, userID string, filter domain.Filter) ([]domain.GeneratedItem, int64, error) {
	var result []domain.GeneratedItem
	for _, item := range m.Items {
		if item.UserID == userID {
			result = append(result, *item)
		}
	}
	return result, int64(len(result)), nil
}

func (m *MockItemRepository) GetByIDs(ctx context.Context, userID string, ids []string) ([]domain.GeneratedItem, error) {
	var result []domain.GeneratedItem
	for _, id := range ids {
		if item, ok := m.Items[id]; ok {
			if userID == "" || item.UserID == userID {
				result = append(result, *item)
			}
		}
	}
	return result, nil
}

func (m *MockItemRepository) SoftDelete(ctx context.Context, id, userID string) error {
	if item, ok := m.Items[id]; ok {
		if item.UserID != userID {
			return ErrAccessDenied
		}
		now := time.Now()
		item.DeletedAt = &now
		return nil
	}
	return ErrNotFound
}

func (m *MockItemRepository) GetStats(ctx context.Context, userID string, from, to time.Time) (*domain.Stats, error) {
	return &domain.Stats{TotalRecords: int64(len(m.Items))}, nil
}

func (m *MockItemRepository) GetBulkStats(ctx context.Context, userID string, batchID string) (*domain.Stats, error) {
	return &domain.Stats{TotalRecords: 10}, nil
}

func (m *MockItemRepository) GetLastByUser(ctx context.Context, userID string) (*domain.GeneratedItem, error) {
	return nil, sql.ErrNoRows
}

// MockBatchRepository is a manual mock for ports.BatchHistoryRepository
type MockBatchRepository struct {
	ports.BatchHistoryRepository
}

func (m *MockBatchRepository) GetByUserID(ctx context.Context, userID string, page, limit int) ([]domain.BatchHistory, int64, error) {
	return nil, 0, nil
}

// MockFailedRepository is a manual mock for ports.FailedGenerationRepository
type MockFailedRepository struct {
	ports.FailedGenerationRepository
	FailedRecords []domain.FailedGeneration
}

func (m *MockFailedRepository) Create(ctx context.Context, f *domain.FailedGeneration) error {
	m.FailedRecords = append(m.FailedRecords, *f)
	return nil
}

func (m *MockFailedRepository) GetByUserID(ctx context.Context, userID string, page, limit int) ([]domain.FailedGeneration, int64, error) {
	return m.FailedRecords, int64(len(m.FailedRecords)), nil
}

// MockPublisher is a manual mock for ports.EventPublisher
type MockPublisher struct {
	ports.EventPublisher
	PublishedEvent *ports.BarcodeEditedEvent
}

func (m *MockPublisher) PublishBarcodeEdited(ctx context.Context, event ports.BarcodeEditedEvent) error {
	m.PublishedEvent = &event
	return nil
}

func TestHistoryUseCase_AdminEditStatus(t *testing.T) {
	ctx := context.Background()
	itemID := "test-id"
	initialURL := "old-url"

	items := map[string]*domain.GeneratedItem{
		itemID: {
			ID:         itemID,
			BarcodeURL: initialURL,
			EditsUsed:  1,
			EditsLimit: 1,
			UserID:     "user-1",
		},
	}

	repo := &MockItemRepository{Items: items}
	publisher := &MockPublisher{}
	uc := NewHistoryUseCase(repo, nil, nil, nil, publisher, 1)

	t.Run("Enable editing (reset EditsUsed)", func(t *testing.T) {
		repo.UpdateCalled = false
		publisher.PublishedEvent = nil

		_, err := uc.AdminEditStatus(ctx, itemID, true, nil)
		if err != nil {
			t.Fatalf("AdminEditStatus failed: %v", err)
		}

		if repo.Items[itemID].EditsUsed != 0 {
			t.Errorf("Expected EditsUsed to be 0, got %d", repo.Items[itemID].EditsUsed)
		}
		if !repo.UpdateCalled {
			t.Error("Expected repository Update to be called")
		}
		if publisher.PublishedEvent == nil {
			t.Error("Expected event to be published to Kafka")
		}
		if publisher.PublishedEvent.NewValue != true {
			t.Errorf("Expected event NewValue to be true, got %v", publisher.PublishedEvent.NewValue)
		}
	})

	t.Run("Override URL", func(t *testing.T) {
		newURL := "new-url-override"
		_, err := uc.AdminEditStatus(ctx, itemID, false, &newURL)
		if err != nil {
			t.Fatalf("AdminEditStatus failed: %v", err)
		}

		if repo.Items[itemID].BarcodeURL != newURL {
			t.Errorf("Expected URL to be %s, got %s", newURL, repo.Items[itemID].BarcodeURL)
		}
		if publisher.PublishedEvent.NewUrl != newURL {
			t.Errorf("Expected event NewUrl to be %s, got %s", newURL, publisher.PublishedEvent.NewUrl)
		}
	})

}

func TestHistoryUseCase_GetBarcode(t *testing.T) {
	ctx := context.Background()
	itemID := "test-id"
	userID := "user-123"

	items := map[string]*domain.GeneratedItem{
		itemID: {ID: itemID, UserID: userID},
	}

	repo := &MockItemRepository{Items: items}
	uc := NewHistoryUseCase(repo, nil, nil, nil, nil, 1)

	t.Run("Success as owner", func(t *testing.T) {
		item, err := uc.GetBarcode(ctx, itemID, userID, false)
		if err != nil {
			t.Fatalf("意外なエラー: %v", err)
		}
		if item.ID != itemID {
			t.Errorf("expected %s, got %s", itemID, item.ID)
		}
	})

	t.Run("Success as admin", func(t *testing.T) {
		item, err := uc.GetBarcode(ctx, itemID, "other-user", true)
		if err != nil {
			t.Fatalf("意外なエラー: %v", err)
		}
		if item.ID != itemID {
			t.Errorf("expected %s, got %s", itemID, item.ID)
		}
	})

	t.Run("Access denied", func(t *testing.T) {
		_, err := uc.GetBarcode(ctx, itemID, "other-user", false)
		if !errors.Is(err, ErrAccessDenied) {
			t.Errorf("expected access denied error, got %v", err)
		}
	})

	t.Run("Not found", func(t *testing.T) {
		_, err := uc.GetBarcode(ctx, "non-existent", userID, false)
		if !errors.Is(err, ErrNotFound) {
			t.Errorf("expected not found error, got %v", err)
		}
	})
}

func TestHistoryUseCase_GetStatus(t *testing.T) {
	ctx := context.Background()
	itemID := "test-id"
	userID := "user-123"

	items := map[string]*domain.GeneratedItem{
		itemID: {ID: itemID, UserID: userID, EditsUsed: 0, EditsLimit: 1},
	}

	repo := &MockItemRepository{Items: items}
	uc := NewHistoryUseCase(repo, nil, nil, nil, nil, 1)

	t.Run("Can edit", func(t *testing.T) {
		canEdit, err := uc.GetStatus(ctx, itemID, userID)
		if err != nil {
			t.Fatalf("意外なエラー: %v", err)
		}
		if !canEdit {
			t.Error("expected canEdit to be true")
		}
	})

	t.Run("Cannot edit after limit", func(t *testing.T) {
		repo.Items[itemID].EditsUsed = 1
		canEdit, err := uc.GetStatus(ctx, itemID, userID)
		if err != nil {
			t.Fatalf("意外なエラー: %v", err)
		}
		if canEdit {
			t.Error("expected canEdit to be false")
		}
	})
}

func TestHistoryUseCase_DeleteBarcode(t *testing.T) {
	ctx := context.Background()
	itemID := "test-id"
	userID := "user-123"

	items := map[string]*domain.GeneratedItem{
		itemID: {ID: itemID, UserID: userID},
	}

	repo := &MockItemRepository{Items: items}
	uc := NewHistoryUseCase(repo, nil, nil, nil, nil, 1)

	t.Run("Soft delete as owner", func(t *testing.T) {
		err := uc.DeleteBarcode(ctx, itemID, userID, false)
		if err != nil {
			t.Fatalf("意外なエラー: %v", err)
		}
		if repo.Items[itemID].DeletedAt == nil {
			t.Error("expected DeletedAt to be set")
		}
	})
}

func TestHistoryUseCase_GetStats(t *testing.T) {
	ctx := context.Background()
	repo := &MockItemRepository{Items: make(map[string]*domain.GeneratedItem)}
	uc := NewHistoryUseCase(repo, nil, nil, nil, nil, 1)

	t.Run("Get stats default range", func(t *testing.T) {
		_, err := uc.GetStats(ctx, "user-1", time.Time{}, time.Time{})
		if err != nil {
			t.Fatalf("GetStats failed: %v", err)
		}
	})
}

func TestHistoryUseCase_SaveFailedGeneration(t *testing.T) {
	ctx := context.Background()
	failedRepo := &MockFailedRepository{}
	uc := NewHistoryUseCase(nil, nil, failedRepo, nil, nil, 1)

	t.Run("Save failed record", func(t *testing.T) {
		failed := &domain.FailedGeneration{ID: "f1", UserID: "u1"}
		err := uc.SaveFailedGeneration(ctx, failed)
		if err != nil {
			t.Fatalf("failed to save: %v", err)
		}
		if len(failedRepo.FailedRecords) != 1 {
			t.Errorf("expected 1 record, got %d", len(failedRepo.FailedRecords))
		}
	})
}

func TestHistoryUseCase_GetHistory(t *testing.T) {
	ctx := context.Background()
	userID := "user-123"

	items := map[string]*domain.GeneratedItem{
		"1": {ID: "1", UserID: userID, ItemType: "PDF417"},
		"2": {ID: "2", UserID: userID, ItemType: "CODE128"},
		"3": {ID: "3", UserID: "other", ItemType: "PDF417"},
	}

	repo := &MockItemRepository{Items: items}
	uc := NewHistoryUseCase(repo, nil, nil, nil, nil, 1)

	t.Run("Get all for user", func(t *testing.T) {
		res, total, err := uc.GetHistory(ctx, userID, domain.Filter{})
		if err != nil {
			t.Fatalf("GetHistory failed: %v", err)
		}
		if total != 2 {
			t.Errorf("Expected 2 items, got %d", total)
		}
		if len(res) != 2 {
			t.Errorf("Expected result length 2, got %d", len(res))
		}
	})
}

func TestHistoryUseCase_GetBulkStats(t *testing.T) {
	ctx := context.Background()
	repo := &MockItemRepository{Items: make(map[string]*domain.GeneratedItem)}
	uc := NewHistoryUseCase(repo, nil, nil, nil, nil, 1)

	t.Run("Get bulk stats", func(t *testing.T) {
		stats, err := uc.GetBulkStats(ctx, "u1", "batch-1")
		if err != nil {
			t.Fatalf("GetBulkStats failed: %v", err)
		}
		if stats.TotalRecords != 10 {
			t.Errorf("Expected 10 records, got %d", stats.TotalRecords)
		}
	})
}

func TestHistoryUseCase_BatchGetBarcodes(t *testing.T) {
	ctx := context.Background()
	items := map[string]*domain.GeneratedItem{
		"1": {ID: "1", UserID: "u1"},
		"2": {ID: "2", UserID: "u1"},
	}
	repo := &MockItemRepository{Items: items}
	uc := NewHistoryUseCase(repo, nil, nil, nil, nil, 1)

	t.Run("Batch get", func(t *testing.T) {
		res, err := uc.BatchGetBarcodes(ctx, "u1", []string{"1", "2"})
		if err != nil {
			t.Fatalf("BatchGetBarcodes failed: %v", err)
		}
		if len(res) != 2 {
			t.Errorf("Expected 2 items, got %d", len(res))
		}
	})
}

func TestHistoryUseCase_DLQMethods(t *testing.T) {
	ctx := context.Background()
	dlvRepo := &MockDLQRepoInHistory{
		StatsTotal: 5,
	}
	publisher := &MockPublisher{}
	uc := NewHistoryUseCase(nil, nil, nil, dlvRepo, publisher, 1)

	t.Run("AdminGetDLQStats", func(t *testing.T) {
		_, _, total, err := uc.AdminGetDLQStats(ctx)
		if err != nil {
			t.Fatalf("AdminGetDLQStats failed: %v", err)
		}
		if total != 5 {
			t.Errorf("Expected 5, got %d", total)
		}
	})

	t.Run("AdminReprocessDLQ", func(t *testing.T) {
		dlvRepo.Msg = &ports.DLQMessage{ID: 1, OriginalTopic: "topic", Payload: []byte("pay")}
		err := uc.AdminReprocessDLQ(ctx, 1)
		if err != nil {
			t.Fatalf("AdminReprocessDLQ failed: %v", err)
		}
		if !dlvRepo.DeleteCalled {
			t.Error("Expected delete to be called")
		}
	})
}

type MockDLQRepoInHistory struct {
	ports.DLQRepository
	StatsTotal   int
	Msg          *ports.DLQMessage
	DeleteCalled bool
}

func (m *MockDLQRepoInHistory) GetStats(ctx context.Context) (map[string]int, map[string]int, int, error) {
	return nil, nil, m.StatsTotal, nil
}

func (m *MockDLQRepoInHistory) GetByID(ctx context.Context, id int64) (*ports.DLQMessage, error) {
	return m.Msg, nil
}

func (m *MockDLQRepoInHistory) Delete(ctx context.Context, id int64) error {
	m.DeleteCalled = true
	return nil
}

func (m *MockPublisher) PublishToDLQ(ctx context.Context, topic string, payload []byte, err error, retryCount int) error {
	return nil
}
