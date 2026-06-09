package usecase

import (
	"context"
	"testing"
	"time"

	"github.com/ikermy/history/internal/ports"
)

type MockDLQRepo struct {
	ports.DLQRepository
	StatsTotal int
}

func (m *MockDLQRepo) GetStats(ctx context.Context) (map[string]int, map[string]int, int, error) {
	return nil, nil, m.StatsTotal, nil
}

func TestDLQMonitor_Check(t *testing.T) {
	repo := &MockDLQRepo{StatsTotal: 150}
	monitor := NewDLQMonitor(repo)

	// check just prints to log, so we just verify it doesn't crash
	monitor.check(context.Background())
}

func TestDLQMonitor_StartStop(t *testing.T) {
	repo := &MockDLQRepo{StatsTotal: 10}
	monitor := NewDLQMonitor(repo)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()

	// This will stop almost immediately due to ctx.Done()
	// In a real test with ticker we might need to mock time,
	// but here we just test it starts and stops gracefully.
	monitor.Start(ctx)
}

