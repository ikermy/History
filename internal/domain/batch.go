package domain

import (
	"time"
)

type BatchStatus string

const (
	BatchStatusPending          BatchStatus = "PENDING" // начальный статус, выставляется БД по умолчанию
	BatchStatusFull             BatchStatus = "FULL"
	BatchStatusPartialApproved  BatchStatus = "PARTIAL_APPROVED"
	BatchStatusPartialGenerated BatchStatus = "PARTIAL_GENERATED"
	BatchStatusFailed           BatchStatus = "FAILED"
)

type BatchHistory struct {
	BatchID       string      `json:"batchId"` // (п.4.1.1 ТЗ)
	UserID        string      `json:"userId"`  // (п.4.1.1 ТЗ)
	Requested     int         `json:"requested"`
	Approved      int         `json:"approved"`
	Generated     int         `json:"generated"`
	Failed        int         `json:"failed"`
	Status        BatchStatus `json:"status"` // (п.4.1.1 ТЗ): FULL, PARTIAL_APPROVED, PARTIAL_GENERATED, FAILED
	TotalCharged  int         `json:"totalCharged"`
	TotalReleased int         `json:"totalReleased"`
	StartedAt     *time.Time  `json:"startedAt,omitempty"`   // NEW (п.4.1.1 ТЗ)
	CompletedAt   *time.Time  `json:"completedAt,omitempty"` // NEW (п.4.1.1 ТЗ)
	CreatedAt     time.Time   `json:"createdAt"`
	UpdatedAt     time.Time   `json:"updatedAt"`
}
