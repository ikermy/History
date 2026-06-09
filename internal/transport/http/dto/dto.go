package dto

import "github.com/ikermy/history/internal/domain"

type GetHistoryQuery struct {
	Page       int     `form:"page,default=1"`
	Limit      int     `form:"limit,default=20"`
	Type       *string `form:"type"`
	Edited     *bool   `form:"edited"`
	SortBy     string  `form:"sortBy,default=createdAt"`
	SortDir    string  `form:"sortDir,default=desc"`
	Revision   *string `form:"revision"`
	Source     *string `form:"source"`
	From       string  `form:"from"` // YYYY-MM-DD
	To         string  `form:"to"`   // YYYY-MM-DD
	FieldQuery *string `form:"search"`
}

type AdminGetHistoryQuery struct {
	UserID string `form:"userId" binding:"required"`
	Page   int    `form:"page,default=1"`
	Limit  int    `form:"limit,default=20"`
}

type EditStatusRequest struct {
	Status     bool    `json:"status"` // canEdit
	BarcodeURL *string `json:"barcodeUrl,omitempty"`
}

type CreateFailedRequest struct {
	ID            string  `json:"id" binding:"required"`
	UserID        string  `json:"userId" binding:"required"`
	Revision      *string `json:"revision,omitempty"`
	ErrorCode     string  `json:"errorCode" binding:"required"`
	ErrorMessage  string  `json:"errorMessage" binding:"required"`
	ExpiresAtDays int     `json:"expiresAtDays,default=30"`
}

type BatchGetRequest struct {
	IDs []string `json:"ids" binding:"required"`
}

type PaginationMeta struct {
	Page       int   `json:"page"`
	Limit      int   `json:"limit"`
	Total      int64 `json:"total"`
	TotalPages int   `json:"totalPages"`
}

type HistoryResponse struct {
	Data []domain.GeneratedItem `json:"data"`
	Meta PaginationMeta         `json:"meta"`
}
