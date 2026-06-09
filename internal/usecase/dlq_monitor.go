package usecase

import (
	"context"
	"log"
	"time"

	"github.com/ikermy/history/internal/ports"
)

type DLQMonitor struct {
	repo ports.DLQRepository
}

func NewDLQMonitor(repo ports.DLQRepository) *DLQMonitor {
	return &DLQMonitor{repo: repo}
}

func (m *DLQMonitor) Start(ctx context.Context) {
	ticker := time.NewTicker(1 * time.Hour)
	defer ticker.Stop()

	log.Println("DLQ monitor: started")

	for {
		select {
		case <-ctx.Done():
			log.Println("DLQ monitor: stopped")
			return
		case <-ticker.C:
			m.check(ctx)
		}
	}
}

func (m *DLQMonitor) check(ctx context.Context) {
	_, _, total, err := m.repo.GetStats(ctx)
	if err != nil {
		log.Printf("DLQ monitor: failed to get stats: %v", err)
		return
	}

	if total > 100 {
		// В реальном приложении здесь был бы вызов Slack/Telegram/PagerDuty
		log.Printf("ALERT: DLQ depth is high: %d messages", total)
	} else {
		log.Printf("DLQ monitor: current depth %d", total)
	}
}

