package http

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/ikermy/history/internal/domain"
	"github.com/ikermy/history/internal/metrics" // (п.10.1 ТЗ)
	"github.com/ikermy/history/internal/transport/http/dto"
	"github.com/ikermy/history/internal/usecase"
	"github.com/prometheus/client_golang/prometheus"
)

type Handler struct {
	uc   *usecase.HistoryUseCase
	conn *sql.DB
}

func NewHandler(uc *usecase.HistoryUseCase, conn *sql.DB) *Handler {
	return &Handler{
		uc:   uc,
		conn: conn,
	}
}

// === HEALTH CHECKS ===

func (h *Handler) Healthz(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

func (h *Handler) Readyz(c *gin.Context) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Second)
	defer cancel()

	if err := h.conn.PingContext(ctx); err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"status": "error", "message": "database ping failed"})
		return
	}

	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

// === USER ENDPOINTS ===

func (h *Handler) GetHistory(c *gin.Context) { // (п.8.1 ТЗ)
	// GetHistory godoc
	// @Summary Get barcode history
	// @Description Returns paginated list of generated barcodes for the user
	// @Tags history
	// @Accept  json
	// @Produce  json
	// @Param   type   query   string  false  "Barcode type"
	// @Param   page   query   int     false  "Page number"
	// @Param   limit  query   int     false  "Items per page"
	// @Success 200 {object} dto.HistoryResponse
	// @Failure 401 {object} map[string]interface{}
	// @Router /v1/history [get]
	timer := prometheus.NewTimer(metrics.SearchDuration) // (п.10.1 ТЗ)
	defer timer.ObserveDuration()

	userID := c.GetString("userID")
	if userID == "" {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "user ID not found in context"})
		return
	}

	var req dto.GetHistoryQuery
	if err := c.ShouldBindQuery(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	filter := domain.Filter{
		ItemType:   req.Type,
		Source:     convertSource(req.Source),
		Edited:     req.Edited,
		SortBy:     req.SortBy,
		SortDir:    req.SortDir,
		Page:       req.Page,
		Limit:      req.Limit,
		FieldQuery: req.FieldQuery,
		Revision:   req.Revision,
	}

	if req.From != "" {
		if t, err := time.Parse("2006-01-02", req.From); err == nil {
			filter.DateFrom = &t
		}
	}
	if req.To != "" {
		if t, err := time.Parse("2006-01-02", req.To); err == nil {
			// На всякий случай сдвигаем на конец дня
			t = t.Add(23*time.Hour + 59*time.Minute + 59*time.Second)
			filter.DateTo = &t
		}
	}

	items, total, err := h.uc.GetHistory(c.Request.Context(), userID, filter)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	totalPages := int(math.Ceil(float64(total) / float64(req.Limit)))

	c.JSON(http.StatusOK, dto.HistoryResponse{
		Data: items,
		Meta: dto.PaginationMeta{
			Page:       req.Page,
			Limit:      req.Limit,
			Total:      total,
			TotalPages: totalPages,
		},
	})
}

func (h *Handler) GetBarcode(c *gin.Context) { // (п.8.1 ТЗ)
	userID := c.GetString("userID")
	id := c.Param("id")

	item, err := h.uc.GetBarcode(c.Request.Context(), id, userID, false)
	if err != nil {
		h.handleError(c, err)
		return
	}

	c.JSON(http.StatusOK, item)
}

func (h *Handler) GetStatus(c *gin.Context) { // (п.7.5.1 ТЗ)
	userID := c.GetString("userID")
	id := c.Param("id")

	canEdit, err := h.uc.GetStatus(c.Request.Context(), id, userID)
	if err != nil {
		h.handleError(c, err)
		return
	}

	// Отвечаем {"canEdit": canEdit} в соответствии с ТЗ (исправленный баг инверсии)
	c.JSON(http.StatusOK, gin.H{"canEdit": canEdit})
}

func (h *Handler) DeleteBarcode(c *gin.Context) { // (п.7.1 ТЗ): Soft delete
	userID := c.GetString("userID")
	id := c.Param("id")

	err := h.uc.DeleteBarcode(c.Request.Context(), id, userID, false)
	if err != nil {
		h.handleError(c, err)
		return
	}

	c.JSON(http.StatusOK, gin.H{"message": "Deleted successfully"})
}

func (h *Handler) BatchGetBarcodes(c *gin.Context) { // (п.5.1 ТЗ)
	userID := c.GetString("userID")
	if userID == "" {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "user ID not found in context"})
		return
	}

	var req dto.BatchGetRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	items, err := h.uc.BatchGetBarcodes(c.Request.Context(), userID, req.IDs)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, items)
}

func (h *Handler) GetStats(c *gin.Context) { // (п.8.1 ТЗ)
	userID := c.GetString("userID")

	fromStr := c.Query("from")
	toStr := c.Query("to")

	var from, to time.Time
	var err error
	// (п.15 аудита): Валидация формата дат, возвращаем 400 при ошибке
	if fromStr != "" {
		from, err = time.Parse("2006-01-02", fromStr)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid 'from' date format, expected YYYY-MM-DD"})
			return
		}
	}
	if toStr != "" {
		to, err = time.Parse("2006-01-02", toStr)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid 'to' date format, expected YYYY-MM-DD"})
			return
		}
		// Сдвигаем на конец дня, чтобы включить все записи за указанную дату
		to = to.Add(24*time.Hour - time.Nanosecond)
	}

	stats, err := h.uc.GetStats(c.Request.Context(), userID, from, to)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, stats)
}

// GetBulkHistory godoc
// @Summary Get bulk history
// @Description Returns all barcodes in a batch with stats
// @Tags bulk
// @Accept  json
// @Produce  json
// @Param   batchId  path  string  true  "Batch ID"
// @Success 200 {object} map[string]interface{}
// @Router /v1/history/bulk/{batchId} [get]
func (h *Handler) GetBulkHistory(c *gin.Context) { // (п.8.1 ТЗ: bulk query)
	userID := c.GetString("userID")
	batchID := c.Param("batchId")

	filter := domain.Filter{
		BatchID: &batchID,
		Page:    1,
		Limit:   1000, // возвращаем весь батч
	}

	items, _, err := h.uc.GetHistory(c.Request.Context(), userID, filter)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	stats, err := h.uc.GetBulkStats(c.Request.Context(), userID, batchID) // (п.5.3 ТЗ)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
	}

	c.JSON(http.StatusOK, gin.H{
		"data":  items,
		"stats": stats,
	})
}

// GetBulkHistoryStats godoc
// @Summary Get bulk history stats
// @Description Returns stats for a specific batch
// @Tags bulk
// @Accept  json
// @Produce  json
// @Param   batchId  path  string  true  "Batch ID"
// @Success 200 {object} domain.Stats
// @Router /v1/history/bulk/{batchId}/stats [get]
func (h *Handler) GetBulkHistoryStats(c *gin.Context) {
	userID := c.GetString("userID")
	if userID == "" {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "user ID not found in context"})
		return
	}

	batchID := c.Param("batchId")

	stats, err := h.uc.GetBulkStats(c.Request.Context(), userID, batchID)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, stats)
}

// === ADMIN ENDPOINTS ===

func (h *Handler) AdminGetBarcodes(c *gin.Context) { // (п.8.1 ТЗ)
	var query dto.AdminGetHistoryQuery
	if err := c.ShouldBindQuery(&query); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	items, total, err := h.uc.AdminGetBarcodes(c.Request.Context(), query.UserID, query.Page, query.Limit)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	totalPages := int(math.Ceil(float64(total) / float64(query.Limit)))

	c.JSON(http.StatusOK, dto.HistoryResponse{
		Data: items,
		Meta: dto.PaginationMeta{
			Page:       query.Page,
			Limit:      query.Limit,
			Total:      total,
			TotalPages: totalPages,
		},
	})
}

func (h *Handler) AdminGetBarcode(c *gin.Context) { // (п.8.1 ТЗ)
	id := c.Param("id")

	// Передаем isAdmin = true, чтобы пропустить проверку ownership
	item, err := h.uc.GetBarcode(c.Request.Context(), id, "", true)
	if err != nil {
		h.handleError(c, err)
		return
	}

	// Согласно ТЗ в NestJS возвращался объект {"barcode": Barcode}
	c.JSON(http.StatusOK, gin.H{"barcode": item})
}

func (h *Handler) AdminDeleteBarcode(c *gin.Context) { // (п.7.1 ТЗ)
	id := c.Param("id")

	err := h.uc.DeleteBarcode(c.Request.Context(), id, "", true)
	if err != nil {
		h.handleError(c, err)
		return
	}

	c.JSON(http.StatusOK, gin.H{"message": "Deleted successfully"})
}

func (h *Handler) AdminEditStatus(c *gin.Context) { // (п.7.5.2 ТЗ)
	id := c.Param("id")

	var req dto.EditStatusRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	item, err := h.uc.AdminEditStatus(c.Request.Context(), id, req.Status, req.BarcodeURL)
	if err != nil {
		h.handleError(c, err)
		return
	}

	// Согласно ТЗ NestJS: {"barcode": Barcode}
	c.JSON(http.StatusOK, gin.H{"barcode": item})
}

// AdminReprocessDLQ (п.13.7 ТЗ): Ручная обработка DLQ
func (h *Handler) AdminReprocessDLQ(c *gin.Context) {
	messageIDStr := c.Param("messageId")
	var id int64
	_, err := fmt.Sscanf(messageIDStr, "%d", &id)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid message ID"})
		return
	}

	log.Printf("admin: reprocess message %d from DLQ requested", id)
	err = h.uc.AdminReprocessDLQ(c.Request.Context(), id)
	if err != nil {
		h.handleError(c, err)
		return
	}

	c.JSON(http.StatusOK, gin.H{"success": true, "message": "Manual reprocess triggered"})
}

// AdminGetDLQStats (п.13.7 ТЗ): Статистика DLQ
func (h *Handler) AdminGetDLQStats(c *gin.Context) {
	byTopic, byError, total, err := h.uc.AdminGetDLQStats(c.Request.Context())
	if err != nil {
		h.handleError(c, err)
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"totalMessages": total,
		"byTopic":       byTopic,
		"byError":       byError,
	})
}

// === INTERNAL ENDPOINTS (FOR BFF) ===

func (h *Handler) InternalGetBarcode(c *gin.Context) { // (п.14 ТЗ: Приложение)
	id := c.Param("id")

	item, err := h.uc.GetBarcode(c.Request.Context(), id, "", true)
	if err != nil {
		h.handleError(c, err)
		return
	}

	// (п.14 ТЗ: Приложение): BFF internal endpoint ожидает СТРОГИЙ DTO:
	// id, userId, revision, barcodeType, barcodeUrl, fields, editFlag, createdAt
	response := gin.H{
		"id":          item.ID,
		"userId":      item.UserID,
		"revision":    item.Revision,
		"barcodeType": item.ItemType,
		"barcodeUrl":  item.BarcodeURL,
		"fields":      item.Fields,
		"editFlag":    item.EditsUsed > 0,
		"createdAt":   item.CreatedAt,
	}

	c.JSON(http.StatusOK, response)
}

func (h *Handler) InternalCheckFreeEdit(c *gin.Context) { // (п.14 ТЗ: Приложение)
	id := c.Param("id")

	item, err := h.uc.GetBarcode(c.Request.Context(), id, "", true)
	if err != nil {
		h.handleError(c, err)
		return
	}

	// (п.14 ТЗ: Приложение): canEdit, editFlag, editsUsed, editsAllowed
	c.JSON(http.StatusOK, gin.H{
		"canEdit":      item.CanEdit(),
		"editFlag":     item.EditsUsed > 0,
		"editsUsed":    item.EditsUsed,
		"editsAllowed": item.EditsLimit,
	})
}

func (h *Handler) InternalFailedGeneration(c *gin.Context) { // (п.4.3 ТЗ)
	var req dto.CreateFailedRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	expiresAt := time.Now().Add(time.Duration(req.ExpiresAtDays) * 24 * time.Hour)

	failed := &domain.FailedGeneration{
		ID:           req.ID,
		UserID:       req.UserID,
		Revision:     req.Revision,
		ErrorCode:    req.ErrorCode,
		ErrorMessage: req.ErrorMessage,
		ExpiresAt:    &expiresAt,
		CreatedAt:    time.Now(),
	}

	if err := h.uc.SaveFailedGeneration(c.Request.Context(), failed); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusCreated, failed)
}

// InternalBatchGetBarcodes (Discrepancy #3)
func (h *Handler) InternalBatchGetBarcodes(c *gin.Context) {
	var req dto.BatchGetRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	items, err := h.uc.BatchGetBarcodes(c.Request.Context(), "", req.IDs)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, items)
}

func (h *Handler) handleError(c *gin.Context, err error) {
	if errors.Is(err, usecase.ErrNotFound) {
		c.JSON(http.StatusNotFound, gin.H{"error": "barcode not found"})
		return
	}
	if errors.Is(err, usecase.ErrAccessDenied) {
		c.JSON(http.StatusForbidden, gin.H{"error": "forbidden"})
		return
	}
	// (п.18 аудита): Логируем реальную ошибку, клиенту отдаём обезличенное сообщение
	log.Printf("internal server error: %v", err)
	c.JSON(http.StatusInternalServerError, gin.H{"error": "internal server error"})
}

// === UTILS ===

func convertSource(s *string) *domain.Source {
	if s == nil {
		return nil
	}
	src := domain.Source(strings.ToUpper(*s))
	if src == domain.SourceSingle || src == domain.SourceBulk || src == domain.SourceAPI {
		return &src
	}
	return nil
}
