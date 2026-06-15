package usecase

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/ikermy/history/internal/domain"
	"github.com/ikermy/history/internal/ports"
)

var (
	ErrNotFound     = errors.New("not found")
	ErrAccessDenied = errors.New("access denied")
)

type HistoryUseCase struct {
	itemRepo   ports.ItemRepository
	batchRepo  ports.BatchHistoryRepository
	failedRepo ports.FailedGenerationRepository
	dlqRepo    ports.DLQRepository
	publisher  ports.EventPublisher
	freeEdits  int
}

func NewHistoryUseCase(
	itemRepo ports.ItemRepository,
	batchRepo ports.BatchHistoryRepository,
	failedRepo ports.FailedGenerationRepository,
	dlqRepo ports.DLQRepository,
	publisher ports.EventPublisher,
	freeEdits int,
) *HistoryUseCase {
	return &HistoryUseCase{
		itemRepo:   itemRepo,
		batchRepo:  batchRepo,
		failedRepo: failedRepo,
		dlqRepo:    dlqRepo,
		publisher:  publisher,
		freeEdits:  freeEdits,
	}
}

func (u *HistoryUseCase) GetHistory(ctx context.Context, userID string, filter domain.Filter) ([]domain.GeneratedItem, int64, error) { // (п.6.2 ТЗ)
	return u.itemRepo.GetByUserID(ctx, userID, filter)
}

func (u *HistoryUseCase) GetBarcode(ctx context.Context, id, userID string, isAdmin bool) (*domain.GeneratedItem, error) { // (п.8.1 ТЗ)
	item, err := u.itemRepo.GetByID(ctx, id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}

	if !isAdmin && item.UserID != userID {
		return nil, ErrAccessDenied
	}

	return item, nil
}

func (u *HistoryUseCase) GetStatus(ctx context.Context, id, userID string) (bool, error) { // (п.7.5.1 ТЗ)
	item, err := u.itemRepo.GetByID(ctx, id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, ErrNotFound
		}
		return false, err
	}

	if item.UserID != userID {
		return false, ErrAccessDenied
	}

	// Исправленный баг инверсии (п.7.5.1 ТЗ): canEdit = edits_used < edits_limit
	return item.CanEdit(), nil
}

func (u *HistoryUseCase) DeleteBarcode(ctx context.Context, id, userID string, isAdmin bool) error { // (п.7.1 ТЗ)
	item, err := u.itemRepo.GetByID(ctx, id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		return err
	}

	if !isAdmin && item.UserID != userID {
		return ErrAccessDenied
	}

	// Используем Soft Delete
	return u.itemRepo.SoftDelete(ctx, id, item.UserID)
}

func (u *HistoryUseCase) AdminGetBarcodes(ctx context.Context, targetUserID string, page, limit int) ([]domain.GeneratedItem, int64, error) { // (п.8.1 ТЗ)
	filter := domain.Filter{
		Page:  page,
		Limit: limit,
	}
	return u.itemRepo.GetByUserID(ctx, targetUserID, filter)
}

func (u *HistoryUseCase) AdminEditStatus(ctx context.Context, id string, canEdit bool, barcodeURL *string) (*domain.GeneratedItem, error) { // (п.7.5.2 ТЗ)
	item, err := u.itemRepo.GetByID(ctx, id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}

	if canEdit {
		// Даем возможность отредактировать: сбрасываем edits_used в 0
		item.EditsUsed = 0
	} else {
		// Запрещаем редактирование: выставляем edits_used равным лимиту
		item.EditsUsed = item.EditsLimit
	}

	// Если передан новый URL, обновляем его
	if barcodeURL != nil && *barcodeURL != "" {
		item.BarcodeURL = *barcodeURL
		item.EditsUsed++ // инкрементируем счетчик при ручной правке админом
	}

	item.UpdatedAt = time.Now()

	if err := u.itemRepo.Update(ctx, item); err != nil {
		return nil, fmt.Errorf("failed to update barcode status: %w", err)
	}

	// (п.12 аудита): Публикуем Kafka-событие, чтобы избежать split-brain с BFF
	// Если Kafka недоступна — роняем запрос целиком, чтобы клиент повторил (fail-close)
	err = u.publisher.PublishBarcodeEdited(ctx, ports.BarcodeEditedEvent{
		ID:        item.ID,
		Field:     "editFlag",
		NewValue:  canEdit,
		NewUrl:    item.BarcodeURL,
		Timestamp: item.UpdatedAt,
	})
	if err != nil {
		return nil, fmt.Errorf("kafka publish failed after DB update, DB may be out of sync: %w", err)
	}

	return item, nil
}

func (u *HistoryUseCase) GetStats(ctx context.Context, userID string, from, to time.Time) (*domain.Stats, error) { // (п.8.1 ТЗ)
	if from.IsZero() {
		from = time.Now().AddDate(0, 0, -30) // дефолт за 30 дней
	}
	if to.IsZero() {
		to = time.Now()
	}
	return u.itemRepo.GetStats(ctx, userID, from, to)
}

func (u *HistoryUseCase) GetBulkStats(ctx context.Context, userID string, batchID string) (*domain.Stats, error) { // (п.5.3 ТЗ)
	return u.itemRepo.GetBulkStats(ctx, userID, batchID)
}

// === Методы для Batch-операций (п.5.1 ТЗ) ===

func (u *HistoryUseCase) CheckFreeEdit(ctx context.Context, id string) (bool, error) { // (п.7.5.1 ТЗ)
	item, err := u.itemRepo.GetByID(ctx, id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, ErrNotFound
		}
		return false, err
	}
	return item.CanEdit(), nil
}

func (u *HistoryUseCase) BatchGetBarcodes(ctx context.Context, userID string, ids []string) ([]domain.GeneratedItem, error) { // (п.5.1 ТЗ)
	return u.itemRepo.GetByIDs(ctx, userID, ids)
}

func (u *HistoryUseCase) GetLastByUser(ctx context.Context, userID string) (*domain.GeneratedItem, error) { // (п.8.1 ТЗ)
	item, err := u.itemRepo.GetLastByUser(ctx, userID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	return item, nil
}

func (u *HistoryUseCase) GetBatchesByUserID(ctx context.Context, userID string, page, limit int) ([]domain.BatchHistory, int64, error) { // (п.5.1 ТЗ)
	return u.batchRepo.GetByUserID(ctx, userID, page, limit)
}

func (u *HistoryUseCase) SaveFailedGeneration(ctx context.Context, f *domain.FailedGeneration) error { // (п.4.3 ТЗ): handleBarcodeFailed
	return u.failedRepo.Create(ctx, f)
}

func (u *HistoryUseCase) GetFailedByUserID(ctx context.Context, userID string, page, limit int) ([]domain.FailedGeneration, int64, error) { // (п.8.1 ТЗ)
	return u.failedRepo.GetByUserID(ctx, userID, page, limit)
}

// === DLQ Management (п.13.7 ТЗ) ===

func (u *HistoryUseCase) AdminGetDLQStats(ctx context.Context) (map[string]int, map[string]int, int, error) {
	return u.dlqRepo.GetStats(ctx)
}

func (u *HistoryUseCase) AdminReprocessDLQ(ctx context.Context, id int64) error {
	msg, err := u.dlqRepo.GetByID(ctx, id)
	if err != nil {
		return err
	}

	// Повторная публикация в Kafka для обработки консьюмером
	// Или прямая обработка здесь. Лучше через Kafka, так как это асинхронно и надежно.
	err = u.publisher.PublishToDLQ(ctx, msg.OriginalTopic, msg.Payload, errors.New("manual reprocess"), 0)
	if err != nil {
		return err
	}

	// После успешной переподачи удаляем из таблицы DLQ
	return u.dlqRepo.Delete(ctx, id)
}

func (u *HistoryUseCase) SaveToDLQ(ctx context.Context, msg *ports.DLQMessage) error {
	return u.dlqRepo.Save(ctx, msg)
}
