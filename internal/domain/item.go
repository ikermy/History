package domain

import (
	"encoding/json"
	"time"
)

type Source string

const (
	SourceSingle Source = "SINGLE"
	SourceBulk   Source = "BULK"
	SourceAPI    Source = "API"
)

type GeneratedItem struct {
	ID                   string          `json:"id"`
	UserID               string          `json:"userId"`
	ItemType             string          `json:"itemType"`             // (п.9.1 ТЗ): PDF417, CODE128
	Source               Source          `json:"source"`               // (п.9.1 ТЗ): SINGLE | BULK | API
	Revision             *string         `json:"revision,omitempty"`   // (п.9.1 ТЗ)
	BatchID              *string         `json:"batchId,omitempty"`    // (п.9.1 ТЗ)
	BarcodeURL           string          `json:"barcodeUrl"`           // (п.9.1 ТЗ): URL-строка согласно уточнению
	Fields               json.RawMessage `json:"fields,omitempty"`     // (п.9.1 ТЗ): "data" Json
	Billing              json.RawMessage `json:"billing,omitempty"`    // разбивка стоимости
	EditsUsed            int             `json:"editsUsed"`
	EditsLimit           int             `json:"editsLimit"`
	ExpiresAt            *time.Time      `json:"expiresAt,omitempty"` // (п.9.1 ТЗ)
	DeletedAt            *time.Time      `json:"deletedAt,omitempty"` // (п.9.1 ТЗ)
	CreatedAt            time.Time       `json:"createdAt"`           // (п.9.1 ТЗ)
	UpdatedAt            time.Time       `json:"updatedAt"`           // (п.9.1 ТЗ)
}

// CanEdit возвращает true, если количество правок не превысило лимит (п.7.5.1 ТЗ)
func (i *GeneratedItem) CanEdit() bool {
	return i.EditsUsed < i.EditsLimit
}
