package domain

import "time"

type FailedGeneration struct {
	ID           string     `json:"id"`
	UserID       string     `json:"userId"`             // (п.9.1 ТЗ)
	Revision     *string    `json:"revision,omitempty"` // (п.9.1 ТЗ)
	ErrorCode    string     `json:"errorCode"`          // (п.9.1 ТЗ)
	ErrorMessage string     `json:"errorMessage"`       // (п.9.1 ТЗ)
	ExpiresAt    *time.Time `json:"expiresAt,omitempty"` // (п.9.1 ТЗ)
	CreatedAt    time.Time  `json:"createdAt"`          // (п.9.1 ТЗ)
}
