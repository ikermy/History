package usecase

import (
	"context"
	"testing"
	"time"

	"github.com/ikermy/history/internal/ports"
)

type MockCleanupRepo struct {
	ports.ItemRepository
	deletedCount int64
	err          error
}

func (m *MockCleanupRepo) HardDeleteExpired(ctx context.Context, b, f time.Time) (int64, error) {
	return m.deletedCount, m.err
}

func TestCleanupService_runCleanup(t *testing.T) {
	ctx := context.Background()
	repo := &MockCleanupRepo{deletedCount: 5}
	service := NewCleanupService(repo, 90, 30)

	t.Run("Success cleanup", func(t *testing.T) {
		service.runCleanup(ctx)
		// No panic and log output (not easy to test log)
		// We can check if HardDeleteExpired was called if we add a flag
	})
}
