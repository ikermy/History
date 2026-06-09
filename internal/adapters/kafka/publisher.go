package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/ikermy/history/internal/ports"
	"github.com/segmentio/kafka-go"
)

type Publisher struct {
	brokers    []string
	writerEdit *kafka.Writer
	writerDLQ  *kafka.Writer
}

func NewPublisher(brokers []string) *Publisher {
	return &Publisher{
		brokers: brokers,
		writerEdit: &kafka.Writer{
			Addr:     kafka.TCP(brokers...),
			Topic:    "barcode.edited",
			Balancer: &kafka.LeastBytes{},
			Async:    false,
		},
		writerDLQ: &kafka.Writer{
			Addr:     kafka.TCP(brokers...),
			Topic:    "history.dlq",
			Balancer: &kafka.LeastBytes{},
			Async:    false,
		},
	}
}

func (p *Publisher) Close() error {
	if p.writerEdit != nil {
		err := p.writerEdit.Close()
		if err != nil {
			return err
		}
	}
	if p.writerDLQ != nil {
		err := p.writerDLQ.Close()
		if err != nil {
			return err
		}
	}
	return nil
}

func (p *Publisher) PublishBarcodeEdited(ctx context.Context, event ports.BarcodeEditedEvent) error { // (п.7.5.2 ТЗ)
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("failed to marshal edited event: %w", err)
	}

	err = p.writerEdit.WriteMessages(ctx, kafka.Message{
		Key:   []byte(event.ID),
		Value: payload,
		Time:  time.Now(),
	})
	if err != nil {
		return fmt.Errorf("failed to write kafka message: %w", err)
	}

	return nil
}

func (p *Publisher) PublishToDLQ(ctx context.Context, topic string, payload []byte, err error, retryCount int) error { // (п.13 ТЗ)
	// Exponential backoff: 1s -> 2s -> 4s -> 8s -> 16s...
	backoff := time.Duration(1<<uint(retryCount)) * time.Second
	if backoff > 24*time.Hour {
		backoff = 24 * time.Hour
	}

	dlqMsg := ports.DLQMessage{
		OriginalTopic: topic,
		Payload:       payload,
		Error:         err.Error(),
		RetryCount:    retryCount,
		Timestamp:     time.Now(),
		NextRetryAt:   time.Now().Add(backoff),
	}

	data, marshalErr := json.Marshal(dlqMsg)
	if marshalErr != nil {
		return fmt.Errorf("failed to marshal DLQ message: %w", marshalErr)
	}

	return p.writerDLQ.WriteMessages(ctx, kafka.Message{
		Value: data,
		Time:  time.Now(),
	})
}
