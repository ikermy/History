package usecase

import (
	"context"
	"log"
	"time"

	"github.com/ikermy/history/internal/metrics" // (п.10.1 ТЗ)
	"github.com/ikermy/history/internal/ports"
)

type CleanupService struct {
	itemRepo         ports.ItemRepository
	barcodeRetention time.Duration
	failedRetention  time.Duration
}

func NewCleanupService(itemRepo ports.ItemRepository, barcodeRetentionDays, failedRetentionDays int) *CleanupService {
	return &CleanupService{
		itemRepo:         itemRepo,
		barcodeRetention: time.Duration(barcodeRetentionDays) * 24 * time.Hour,
		failedRetention:  time.Duration(failedRetentionDays) * 24 * time.Hour,
	}
}

func (s *CleanupService) Start(ctx context.Context) {
	log.Printf("cleanup service: starting background monitor with barcode retention: %v, failed retention: %v", s.barcodeRetention, s.failedRetention)

	// Запустим сразу один раз при старте
	s.runCleanup(ctx)

	ticker := time.NewTicker(12 * time.Hour) // Проверяем дважды в день
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Println("cleanup service: stopping background monitor")
			return
		case <-ticker.C:
			s.runCleanup(ctx)
		}
	}
}

func (s *CleanupService) runCleanup(ctx context.Context) { // (п.7.3 ТЗ)
	log.Println("cleanup service: running DB maintenance...")

	barcodeOlderThan := time.Now().Add(-s.barcodeRetention)
	failedOlderThan := time.Now().Add(-s.failedRetention)

	deletedCount, err := s.itemRepo.HardDeleteExpired(ctx, barcodeOlderThan, failedOlderThan)
	if err != nil {
		log.Printf("cleanup service error: %v", err)
		return
	}

	if deletedCount > 0 {
		metrics.CleanupDeleted.Add(float64(deletedCount)) // (п.10.1 ТЗ)
	}

	log.Printf("cleanup service: DB maintenance complete. Hard-deleted %d expired/soft-deleted records", deletedCount)
}
