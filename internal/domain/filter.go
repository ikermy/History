package domain

import "time"

type Filter struct {
	ItemType   *string    `json:"itemType,omitempty"`
	Source     *Source    `json:"source,omitempty"`
	BatchID    *string    `json:"batchId,omitempty"`
	Revision   *string    `json:"revision,omitempty"`
	Edited     *bool      `json:"edited,omitempty"` // если true, то filter EditsUsed > 0, если false – EditsUsed == 0
	DateFrom   *time.Time `json:"dateFrom,omitempty"`
	DateTo     *time.Time `json:"dateTo,omitempty"`
	FieldQuery *string    `json:"fieldQuery,omitempty"` // полнотекстовый поиск по json-полям: check if any value matches

	SortBy  string `json:"sortBy,omitempty"`  // "created_at", "updated_at"
	SortDir string `json:"sortDir,omitempty"` // "asc", "desc"
	Page    int    `json:"page"`
	Limit   int    `json:"limit"`
}

type Stats struct {
	TotalRecords      int64          `json:"totalRecords"`
	BySource          map[string]int `json:"bySource"`
	ByType            map[string]int `json:"byType"`
	TotalEdits        int64          `json:"totalEdits"`
	TotalFailed       int64          `json:"totalFailed"`
	FailedByErrorCode map[string]int `json:"failedByErrorCode"`
}

