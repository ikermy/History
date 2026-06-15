package http

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/ikermy/history/internal/domain"
	"github.com/ikermy/history/internal/ports"
	"github.com/ikermy/history/internal/usecase"
)

func TestHandler_Healthz(t *testing.T) {
	gin.SetMode(gin.TestMode)
	h := NewHandler(nil, nil)

	r := gin.Default()
	r.GET("/healthz", h.Healthz)

	w := httptest.NewRecorder()
	req, _ := http.NewRequest("GET", "/healthz", nil)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
}

func TestHandler_GetHistory(t *testing.T) {
	gin.SetMode(gin.TestMode)

	// We need mocked repos to create a real UseCase
	uc := usecase.NewHistoryUseCase(&MockItemRepoFull{}, nil, nil, nil, nil, 1)
	h := NewHandler(uc, nil)

	r := gin.Default()
	r.GET("/history", func(c *gin.Context) {
		c.Set("userID", "user-1")
		h.GetHistory(c)
	})

	w := httptest.NewRecorder()
	req, _ := http.NewRequest("GET", "/history?limit=10&page=1", nil)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d. body: %s", w.Code, w.Body.String())
	}
}

func TestHandler_GetBarcode(t *testing.T) {
	gin.SetMode(gin.TestMode)
	itemID := "item-1"
	userID := "user-1"

	items := map[string]*domain.GeneratedItem{
		itemID: {ID: itemID, UserID: userID},
	}

	uc := usecase.NewHistoryUseCase(&MockItemRepoFull{Items: items}, nil, nil, nil, nil, 1)
	h := NewHandler(uc, nil)

	r := gin.Default()
	r.GET("/barcode/:id", func(c *gin.Context) {
		c.Set("userID", userID)
		h.GetBarcode(c)
	})

	t.Run("Success", func(t *testing.T) {
		w := httptest.NewRecorder()
		req, _ := http.NewRequest("GET", "/barcode/"+itemID, nil)
		r.ServeHTTP(w, req)

		if w.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", w.Code)
		}
	})

	t.Run("Forbidden", func(t *testing.T) {
		r2 := gin.Default()
		r2.GET("/barcode/:id", func(c *gin.Context) {
			c.Set("userID", "other-user")
			h.GetBarcode(c)
		})

		w := httptest.NewRecorder()
		req, _ := http.NewRequest("GET", "/barcode/"+itemID, nil)
		r2.ServeHTTP(w, req)

		if w.Code != http.StatusForbidden {
			t.Errorf("expected 403, got %d", w.Code)
		}
	})
}

func TestHandler_GetStatus(t *testing.T) {
	gin.SetMode(gin.TestMode)
	itemID := "item-1"
	userID := "user-1"

	items := map[string]*domain.GeneratedItem{
		itemID: {ID: itemID, UserID: userID, EditsUsed: 0, EditsLimit: 1},
	}

	uc := usecase.NewHistoryUseCase(&MockItemRepoFull{Items: items}, nil, nil, nil, nil, 1)
	h := NewHandler(uc, nil)

	r := gin.Default()
	r.GET("/barcode/:id/status", func(c *gin.Context) {
		c.Set("userID", userID)
		h.GetStatus(c)
	})

	w := httptest.NewRecorder()
	req, _ := http.NewRequest("GET", "/barcode/"+itemID+"/status", nil)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
}

func TestHandler_AdminEditStatus(t *testing.T) {
	gin.SetMode(gin.TestMode)
	itemID := "item-1"

	items := map[string]*domain.GeneratedItem{
		itemID: {ID: itemID, UserID: "u1", EditsUsed: 1, EditsLimit: 1, BarcodeURL: "http://old-url"},
	}

	publisher := &MockPublisherHttp{}
	uc := usecase.NewHistoryUseCase(&MockItemRepoFull{Items: items}, nil, nil, nil, publisher, 1)
	h := NewHandler(uc, nil)

	r := gin.Default()
	r.PATCH("/admin/barcode/:id", h.AdminEditStatus)

	t.Run("Success full update", func(t *testing.T) {
		body := `{"status": true, "barcodeUrl": "http://new-url"}`
		w := httptest.NewRecorder()
		req, _ := http.NewRequest("PATCH", "/admin/barcode/"+itemID, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		r.ServeHTTP(w, req)

		if w.Code != http.StatusOK {
			t.Errorf("expected 200, got %d. body: %s", w.Code, w.Body.String())
		}
	})
}

type MockPublisherHttp struct {
	ports.EventPublisher
}

func (m *MockPublisherHttp) PublishBarcodeEdited(ctx context.Context, event ports.BarcodeEditedEvent) error {
	return nil
}

type MockItemRepoFull struct {
	ports.ItemRepository
	Items map[string]*domain.GeneratedItem
}

func (m *MockItemRepoFull) GetByID(ctx context.Context, id string) (*domain.GeneratedItem, error) {
	if item, ok := m.Items[id]; ok {
		return item, nil
	}
	return nil, nil // sql.ErrNoRows would be better but requires more logic
}

func (m *MockItemRepoFull) GetByUserID(ctx context.Context, userID string, filter domain.Filter) ([]domain.GeneratedItem, int64, error) {
	return []domain.GeneratedItem{}, 0, nil
}

func (m *MockItemRepoFull) Update(ctx context.Context, item *domain.GeneratedItem) error {
	m.Items[item.ID] = item
	return nil
}

func TestHandler_GetBulkHistoryStats(t *testing.T) {
	gin.SetMode(gin.TestMode)
	batchID := "batch-1"

	uc := usecase.NewHistoryUseCase(&MockItemRepoFull{}, nil, nil, nil, nil, 1)
	h := NewHandler(uc, nil)

	r := gin.Default()
	r.GET("/bulk/:batchId/stats", func(c *gin.Context) {
		c.Set("userID", "user-1")
		h.GetBulkHistoryStats(c)
	})

	w := httptest.NewRecorder()
	req, _ := http.NewRequest("GET", "/bulk/"+batchID+"/stats", nil)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
}

func TestHandler_InternalGetBarcode(t *testing.T) {
	gin.SetMode(gin.TestMode)
	itemID := "item-1"
	items := map[string]*domain.GeneratedItem{
		itemID: {ID: itemID, UserID: "u1", EditsUsed: 0},
	}

	uc := usecase.NewHistoryUseCase(&MockItemRepoFull{Items: items}, nil, nil, nil, nil, 1)
	h := NewHandler(uc, nil)

	r := gin.Default()
	r.GET("/internal/barcode/:id", h.InternalGetBarcode)

	w := httptest.NewRecorder()
	req, _ := http.NewRequest("GET", "/internal/barcode/"+itemID, nil)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
}

func TestHandler_InternalCheckFreeEdit(t *testing.T) {
	gin.SetMode(gin.TestMode)
	itemID := "item-1"
	items := map[string]*domain.GeneratedItem{
		itemID: {ID: itemID, UserID: "u1", EditsUsed: 0, EditsLimit: 1},
	}

	uc := usecase.NewHistoryUseCase(&MockItemRepoFull{Items: items}, nil, nil, nil, nil, 1)
	h := NewHandler(uc, nil)

	r := gin.Default()
	r.GET("/internal/barcode/:id/check", h.InternalCheckFreeEdit)

	w := httptest.NewRecorder()
	req, _ := http.NewRequest("GET", "/internal/barcode/"+itemID+"/check", nil)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d. body: %s", w.Code, w.Body.String())
	}
}

func TestHandler_AdminDLQ(t *testing.T) {
	gin.SetMode(gin.TestMode)

	dlqRepo := &MockDLQRepoInHistory{StatsTotal: 5, Msg: &ports.DLQMessage{ID: 1}}
	publisher := &MockPublisher{}
	uc := usecase.NewHistoryUseCase(nil, nil, nil, dlqRepo, publisher, 1)
	h := NewHandler(uc, nil)

	r := gin.Default()
	r.GET("/admin/dlq/stats", h.AdminGetDLQStats)
	r.POST("/admin/dlq/reprocess/:messageId", h.AdminReprocessDLQ)

	t.Run("Stats", func(t *testing.T) {
		w := httptest.NewRecorder()
		req, _ := http.NewRequest("GET", "/admin/dlq/stats", nil)
		r.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", w.Code)
		}
	})

	t.Run("Reprocess", func(t *testing.T) {
		w := httptest.NewRecorder()
		req, _ := http.NewRequest("POST", "/admin/dlq/reprocess/1", nil)
		r.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", w.Code)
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

type MockPublisher struct {
	ports.EventPublisher
}

func (m *MockPublisher) PublishToDLQ(ctx context.Context, topic string, payload []byte, err error, retryCount int) error {
	return nil
}

func (m *MockItemRepoFull) GetByIDs(ctx context.Context, userID string, ids []string) ([]domain.GeneratedItem, error) {
	return []domain.GeneratedItem{}, nil
}

func (m *MockItemRepoFull) GetBulkStats(ctx context.Context, userID string, batchID string) (*domain.Stats, error) {
	return &domain.Stats{}, nil
}

func TestHandler_InternalBatchGetBarcodes(t *testing.T) {
	gin.SetMode(gin.TestMode)

	uc := usecase.NewHistoryUseCase(&MockItemRepoFull{}, nil, nil, nil, nil, 1)
	h := NewHandler(uc, nil)

	r := gin.Default()
	r.POST("/internal/history/batch", h.InternalBatchGetBarcodes)

	body := `{"ids": ["1", "2"]}`
	w := httptest.NewRecorder()
	req, _ := http.NewRequest("POST", "/internal/history/batch", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
}

func TestHandler_InternalFailedGeneration(t *testing.T) {
	gin.SetMode(gin.TestMode)

	failedRepo := &MockFailedRepository{}
	uc := usecase.NewHistoryUseCase(nil, nil, failedRepo, nil, nil, 1)
	h := NewHandler(uc, nil)

	r := gin.Default()
	r.POST("/internal/failed-generation", h.InternalFailedGeneration)

	body := `{"id": "f1", "userId": "u1", "errorCode": "E1", "errorMessage": "msg"}`
	w := httptest.NewRecorder()
	req, _ := http.NewRequest("POST", "/internal/failed-generation", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)

	if w.Code != http.StatusCreated {
		t.Errorf("expected 201, got %d", w.Code)
	}
}

type MockFailedRepository struct {
	ports.FailedGenerationRepository
	FailedRecords []domain.FailedGeneration
}

func (m *MockFailedRepository) Create(ctx context.Context, f *domain.FailedGeneration) error {
	m.FailedRecords = append(m.FailedRecords, *f)
	return nil
}
