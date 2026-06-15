package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"time"

	"github.com/ikermy/history/internal/domain"
	"github.com/ikermy/history/internal/metrics" // (п.10.1 ТЗ)
	"github.com/ikermy/history/internal/ports"
	"github.com/segmentio/kafka-go"
)

const (
	dlqWorkerPoolSize = 1000 // (п.7 аудита): макс. количество параллельных горутин для DLQ-ретраев
	dlqMaxRetries     = 10   // (п.3 аудита): макс. количество ретраев для DLQ-сообщения
)

type Consumer struct {
	brokers        []string
	historyRepo    ports.ItemRepository
	batchRepo      ports.BatchHistoryRepository
	dlqRepo        ports.DLQRepository
	publisher      ports.EventPublisher
	freeEditsLimit int // (п.17 аудита): количество бесплатных правок из конфига
	readerGen      *kafka.Reader
	readerEdit     *kafka.Reader
	readerBulk     *kafka.Reader
	readerDLQ      *kafka.Reader
	dlqWorkerPool  chan struct{} // (п.7 аудита): семафор для ограничения параллельных DLQ-воркеров
}

func NewConsumer(brokers []string, historyRepo ports.ItemRepository, batchRepo ports.BatchHistoryRepository, dlqRepo ports.DLQRepository, publisher ports.EventPublisher, freeEditsLimit int) *Consumer {
	log.Printf("kafka consumer: initializing readers with brokers: %v, freeEditsLimit: %d", brokers, freeEditsLimit)

	readerGen := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		GroupID:  "history-gen-group",
		Topic:    "barcode.generated",
		MinBytes: 10e3, // 10KB
		MaxBytes: 10e6, // 10MB
	})

	readerEdit := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		GroupID:  "history-edit-group",
		Topic:    "barcode.edited",
		MinBytes: 10e3,
		MaxBytes: 10e6,
	})

	readerBulk := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		GroupID:  "history-bulk-group",
		Topic:    "bulk.status",
		MinBytes: 10e3,
		MaxBytes: 10e6,
	})

	readerDLQ := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		GroupID:  "history-dlq-group",
		Topic:    "history.dlq",
		MinBytes: 10e3,
		MaxBytes: 10e6,
	})

	return &Consumer{
		brokers:        brokers,
		historyRepo:    historyRepo,
		batchRepo:      batchRepo,
		dlqRepo:        dlqRepo,
		publisher:      publisher,
		freeEditsLimit: freeEditsLimit,
		readerGen:      readerGen,
		readerEdit:     readerEdit,
		readerBulk:     readerBulk,
		readerDLQ:      readerDLQ,
		dlqWorkerPool:  make(chan struct{}, dlqWorkerPoolSize), // (п.7 аудита): лимит параллельных DLQ-воркеров
	}
}

func (c *Consumer) Start(ctx context.Context) {
	go c.consumeGenerated(ctx)
	go c.consumeEdited(ctx)
	go c.consumeBulk(ctx)
	go c.consumeDLQ(ctx)
}

func (c *Consumer) Close() {
	if err := c.readerGen.Close(); err != nil {
		log.Printf("error closing readerGen: %v", err)
	}
	if err := c.readerEdit.Close(); err != nil {
		log.Printf("error closing readerEdit: %v", err)
	}
	if err := c.readerBulk.Close(); err != nil {
		log.Printf("error closing readerBulk: %v", err)
	}
	if err := c.readerDLQ.Close(); err != nil {
		log.Printf("error closing readerDLQ: %v", err)
	}
}

type GeneratedPayload struct {
	ID          string          `json:"buildId"`            // (п.4.2 ТЗ)
	UserID      string          `json:"userId"`             // (п.4.2 ТЗ)
	BatchID     *string         `json:"batchId,omitempty"`  // (п.4.2 ТЗ) - исправлено с bulkId на batchId
	Revision    *string         `json:"revision,omitempty"` // (п.4.2 ТЗ)
	BarcodeType string          `json:"barcodeType"`        // (п.10 аудита): тип баркода от BFF (CODE128, PDF417 и т.д.)
	BarcodeURL  string          `json:"barcodeUrl"`         // (п.4.2 ТЗ): URL-строка согласно уточнению
	Fields      json.RawMessage `json:"fields"`             // (п.4.2 ТЗ)
	Billing     json.RawMessage `json:"billing"`            // (п.4.2 ТЗ) - используем RawMessage для гибкости
	CreatedAt   time.Time       `json:"createdAt"`          // (п.9 аудита): исправлено с timestamp на createdAt
}

type EditedPayload struct {
	ID        string          `json:"id"`        // (п.4.3 ТЗ)
	Field     string          `json:"field"`     // (п.4.3 ТЗ)
	NewValue  json.RawMessage `json:"newValue"`  // (п.4.3 ТЗ)
	NewUrl    string          `json:"newUrl"`    // (п.4.3 ТЗ)
	Timestamp time.Time       `json:"timestamp"` // (п.4.3 ТЗ)
}

type BulkStatusPayload struct {
	BatchID       string             `json:"batchId"`
	UserID        string             `json:"userId"`
	Requested     int                `json:"requested"`
	Approved      int                `json:"approved"`
	Generated     int                `json:"generated"`
	Failed        int                `json:"failed"`
	Status        domain.BatchStatus `json:"status"`
	TotalCharged  int                `json:"totalCharged"`
	TotalReleased int                `json:"totalReleased"`
}

func (c *Consumer) consumeGenerated(ctx context.Context) {
	log.Printf("kafka consumer: started consuming barcode.generated")
	for {
		msg, err := c.readerGen.ReadMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return
			}
			log.Printf("error reading from barcode.generated: %v", err)
			time.Sleep(1 * time.Second)
			continue
		}

		c.handleBarcodeNew(ctx, msg)
	}
}

func (c *Consumer) handleBarcodeNew(ctx context.Context, msg kafka.Message) { // (п.4.3 ТЗ)
	var payload GeneratedPayload
	if err := json.Unmarshal(msg.Value, &payload); err != nil {
		log.Printf("failed to unmarshal barcode.generated message: %v", err)
		metrics.KafkaErrorsTotal.WithLabelValues("barcode.generated").Inc()
		metrics.DLQMessagesTotal.Inc()
		c.saveToDLQ(ctx, "barcode.generated", msg.Value, err, 0)
		return
	}

	// (п.10 аудита): Используем BarcodeType из Kafka-сообщения, дефолт PDF417 если пусто
	barcodeType := payload.BarcodeType
	if barcodeType == "" {
		barcodeType = "PDF417"
	}

	item := &domain.GeneratedItem{
		ID:         payload.ID,
		UserID:     payload.UserID,
		ItemType:   barcodeType,
		Source:     domain.SourceSingle,
		Revision:   payload.Revision,
		BatchID:    payload.BatchID,
		BarcodeURL: payload.BarcodeURL,
		Fields:     payload.Fields,
		Billing:    payload.Billing,
		EditsLimit: c.freeEditsLimit, // (п.17 аудита): используем значение из конфига
		CreatedAt:  payload.CreatedAt,
		UpdatedAt:  payload.CreatedAt,
	}
	if item.BatchID != nil && *item.BatchID != "" {
		item.Source = domain.SourceBulk
	}

	if item.ID == "" {
		item.ID = string(msg.Key)
	}

	if err := c.historyRepo.Create(ctx, item); err != nil {
		log.Printf("failed to store generated item ID %s to database: %v", item.ID, err)
		metrics.KafkaErrorsTotal.WithLabelValues("barcode.generated").Inc()
		metrics.DLQMessagesTotal.Inc()
		c.saveToDLQ(ctx, "barcode.generated", msg.Value, err, 0)
	} else {
		log.Printf("kafka consumer: successfully saved barcode %s", item.ID)
		metrics.KafkaMessagesProcessed.WithLabelValues("barcode.generated").Inc()
		metrics.RecordsTotal.Inc()
	}
}

func (c *Consumer) consumeEdited(ctx context.Context) {
	log.Printf("kafka consumer: started consuming barcode.edited")
	for {
		msg, err := c.readerEdit.ReadMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return
			}
			log.Printf("error reading from barcode.edited: %v", err)
			time.Sleep(1 * time.Second)
			continue
		}

		c.handleBarcodeEdited(ctx, msg)
	}
}

func (c *Consumer) handleBarcodeEdited(ctx context.Context, msg kafka.Message) { // (п.4.3 ТЗ)
	var payload EditedPayload
	if err := json.Unmarshal(msg.Value, &payload); err != nil {
		log.Printf("failed to unmarshal barcode.edited message: %v", err)
		metrics.KafkaErrorsTotal.WithLabelValues("barcode.edited").Inc()
		metrics.DLQMessagesTotal.Inc()
		c.saveToDLQ(ctx, "barcode.edited", msg.Value, err, 0)
		return
	}

	item, err := c.historyRepo.GetByID(ctx, payload.ID)
	if err != nil {
		log.Printf("item %s not found for edit update: %v", payload.ID, err)
		metrics.KafkaErrorsTotal.WithLabelValues("barcode.edited").Inc()
		metrics.DLQMessagesTotal.Inc()
		c.saveToDLQ(ctx, "barcode.edited", msg.Value, err, 0)
		return
	}

	item.EditsUsed++

	item.BarcodeURL = payload.NewUrl
	item.UpdatedAt = payload.Timestamp

	// (п.7.5.2 ТЗ): Обновление существующей записи
	if err := c.historyRepo.Update(ctx, item); err != nil {
		log.Printf("failed to update edited item %s in database: %v", item.ID, err)
		metrics.KafkaErrorsTotal.WithLabelValues("barcode.edited").Inc()
		metrics.DLQMessagesTotal.Inc()
		c.saveToDLQ(ctx, "barcode.edited", msg.Value, err, 0)
	} else {
		log.Printf("kafka consumer: successfully updated edited barcode %s, edits used: %d", item.ID, item.EditsUsed)
		metrics.KafkaMessagesProcessed.WithLabelValues("barcode.edited").Inc()
	}
}

func (c *Consumer) consumeBulk(ctx context.Context) {
	log.Printf("kafka consumer: started consuming bulk.status")
	for {
		msg, err := c.readerBulk.ReadMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return
			}
			log.Printf("error reading from bulk.status: %v", err)
			time.Sleep(1 * time.Second)
			continue
		}

		c.handleBulkStatus(ctx, msg)
	}
}

func batchStatusOrDefault(status domain.BatchStatus) domain.BatchStatus {
	if status == "" {
		return domain.BatchStatusPending
	}
	return status
}

func (c *Consumer) handleBulkStatus(ctx context.Context, msg kafka.Message) {
	var payload BulkStatusPayload
	if err := json.Unmarshal(msg.Value, &payload); err != nil {
		log.Printf("failed to unmarshal bulk.status message: %v", err)
		metrics.KafkaErrorsTotal.WithLabelValues("bulk.status").Inc()
		c.saveToDLQ(ctx, "bulk.status", msg.Value, err, 0)
		return
	}

	batch := &domain.BatchHistory{
		BatchID:       payload.BatchID,
		UserID:        payload.UserID,
		Requested:     payload.Requested,
		Approved:      payload.Approved,
		Generated:     payload.Generated,
		Failed:        payload.Failed,
		Status:        batchStatusOrDefault(payload.Status),
		TotalCharged:  payload.TotalCharged,
		TotalReleased: payload.TotalReleased,
		CreatedAt:     time.Now(),
		UpdatedAt:     time.Now(),
	}

	if err := c.batchRepo.Upsert(ctx, batch); err != nil {
		log.Printf("failed to upsert batch history %s: %v", batch.BatchID, err)
		metrics.KafkaErrorsTotal.WithLabelValues("bulk.status").Inc()
		c.saveToDLQ(ctx, "bulk.status", msg.Value, err, 0)
	} else {
		log.Printf("kafka consumer: successfully upserted batch history %s", batch.BatchID)
		metrics.KafkaMessagesProcessed.WithLabelValues("bulk.status").Inc()
	}
}

func (c *Consumer) saveToDLQ(ctx context.Context, topic string, payload []byte, err error, retryCount int) {
	// 1. Публикуем в Kafka (для асинхронного ретрая)
	if dlqErr := c.publisher.PublishToDLQ(ctx, topic, payload, err, retryCount); dlqErr != nil {
		log.Printf("failed to publish to Kafka DLQ: %v", dlqErr)
	}

	// 2. Сохраняем в БД (для админки)
	backoff := time.Duration(1<<uint(retryCount)) * time.Second
	dlqMsg := &ports.DLQMessage{
		OriginalTopic: topic,
		Payload:       payload,
		Error:         err.Error(),
		RetryCount:    retryCount,
		Timestamp:     time.Now(),
		NextRetryAt:   time.Now().Add(backoff),
	}
	if saveErr := c.dlqRepo.Save(ctx, dlqMsg); saveErr != nil {
		log.Printf("failed to save DLQ message to database: %v", saveErr)
	}
}

func (c *Consumer) consumeDLQ(ctx context.Context) {
	log.Printf("kafka consumer: started consuming history.dlq")
	for {
		msg, err := c.readerDLQ.ReadMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return
			}
			log.Printf("error reading from history.dlq: %v", err)
			time.Sleep(1 * time.Second)
			continue
		}

		var dlqMsg ports.DLQMessage
		if err := json.Unmarshal(msg.Value, &dlqMsg); err != nil {
			log.Printf("failed to unmarshal DLQ message: %v", err)
			continue
		}

		// (п.7 аудита): захват слота воркер-пула — блокируется, если все dlqWorkerPoolSize заняты
		select {
		case c.dlqWorkerPool <- struct{}{}:
		case <-ctx.Done():
			return
		}

		go func(msg kafka.Message, dlqMsg ports.DLQMessage) {
			defer func() { <-c.dlqWorkerPool }() // просто читаю в никуда что бы освободить канал

			c.processDLQMessage(ctx, dlqMsg)
		}(msg, dlqMsg)
	}
}

func (c *Consumer) processDLQMessage(ctx context.Context, dlqMsg ports.DLQMessage) {
	// (п.3 аудита): неблокирующее ожидание — таймер вместо time.Sleep
	if time.Now().Before(dlqMsg.NextRetryAt) {
		select {
		case <-time.After(time.Until(dlqMsg.NextRetryAt)):
		case <-ctx.Done():
			log.Printf("DLQ processing cancelled for message %d", dlqMsg.ID)
			return
		}
	}

	// Route based on original topic
	var processErr error
	metrics.DLQRetriesTotal.Inc()
	switch dlqMsg.OriginalTopic {
	case "barcode.generated":
		processErr = c.handleBarcodeNewInternal(ctx, dlqMsg.Payload)
	case "barcode.edited":
		processErr = c.handleBarcodeEditedInternal(ctx, dlqMsg.Payload)
	case "bulk.status":
		processErr = c.handleBulkStatusInternal(ctx, dlqMsg.Payload)
	default:
		log.Printf("unknown original topic in DLQ: %s", dlqMsg.OriginalTopic)
		return
	}

	if processErr != nil {
		log.Printf("failed to reprocess message from DLQ (retry %d): %v", dlqMsg.RetryCount, processErr)
		if dlqMsg.RetryCount < dlqMaxRetries {
			if dlqErr := c.publisher.PublishToDLQ(ctx, dlqMsg.OriginalTopic, dlqMsg.Payload, processErr, dlqMsg.RetryCount+1); dlqErr != nil {
				log.Printf("failed to publish to DLQ: %v", dlqErr)
			}
		} else {
			log.Printf("max retries (%d) reached for DLQ message %d", dlqMaxRetries, dlqMsg.ID)
		}
	} else {
		// (п.8 аудита): удаляем успешно обработанное сообщение из таблицы dlq_messages
		log.Printf("successfully reprocessed DLQ message %d from topic %s, deleting from DB", dlqMsg.ID, dlqMsg.OriginalTopic)
		if delErr := c.dlqRepo.Delete(ctx, dlqMsg.ID); delErr != nil {
			log.Printf("failed to delete DLQ message %d from database: %v", dlqMsg.ID, delErr)
		}
	}
}

func (c *Consumer) handleBarcodeNewInternal(ctx context.Context, data []byte) error {
	var payload GeneratedPayload
	if err := json.Unmarshal(data, &payload); err != nil {
		return err
	}
	// (п.10 аудита): Используем BarcodeType из Kafka-сообщения, дефолт PDF417 если пусто
	barcodeType := payload.BarcodeType
	if barcodeType == "" {
		barcodeType = "PDF417"
	}

	item := &domain.GeneratedItem{
		ID:         payload.ID,
		UserID:     payload.UserID,
		ItemType:   barcodeType,
		Source:     domain.SourceSingle,
		Revision:   payload.Revision,
		BatchID:    payload.BatchID,
		BarcodeURL: payload.BarcodeURL,
		Fields:     payload.Fields,
		Billing:    payload.Billing,
		EditsLimit: c.freeEditsLimit, // (п.17 аудита): используем значение из конфига
		CreatedAt:  payload.CreatedAt,
		UpdatedAt:  payload.CreatedAt,
	}
	if item.BatchID != nil && *item.BatchID != "" {
		item.Source = domain.SourceBulk
	}
	return c.historyRepo.Create(ctx, item)
}

func (c *Consumer) handleBarcodeEditedInternal(ctx context.Context, data []byte) error {
	var payload EditedPayload
	if err := json.Unmarshal(data, &payload); err != nil {
		return err
	}
	item, err := c.historyRepo.GetByID(ctx, payload.ID)
	if err != nil {
		return err
	}
	item.EditsUsed++
	item.BarcodeURL = payload.NewUrl
	item.UpdatedAt = payload.Timestamp
	return c.historyRepo.Update(ctx, item)
}

func (c *Consumer) handleBulkStatusInternal(ctx context.Context, data []byte) error {
	var payload BulkStatusPayload
	if err := json.Unmarshal(data, &payload); err != nil {
		return err
	}
	batch := &domain.BatchHistory{
		BatchID:       payload.BatchID,
		UserID:        payload.UserID,
		Requested:     payload.Requested,
		Approved:      payload.Approved,
		Generated:     payload.Generated,
		Failed:        payload.Failed,
		Status:        batchStatusOrDefault(payload.Status),
		TotalCharged:  payload.TotalCharged,
		TotalReleased: payload.TotalReleased,
		CreatedAt:     time.Now(),
		UpdatedAt:     time.Now(),
	}
	return c.batchRepo.Upsert(ctx, batch)
}
