package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ikermy/history/internal/domain"
	"github.com/ikermy/history/internal/ports"
	_ "github.com/jackc/pgx/v5/stdlib"
)

const (
	sqlTimeToCancel     = 5 * time.Second
	cleanupBatchSize    = 5000             // (п.13 аудита): размер чанка для порционного удаления
	cleanupBatchTimeout = 30 * time.Second // (п.13 аудита): таймаут на один чанк больше, т.к. работаем маленькими порциями
	maxPageLimit        = 100              // (п.4 аудита): жесткий верхний лимит пагинации для защиты от OOM/DoS
)

type DB struct {
	conn *sql.DB
}

func New(ctx context.Context, dsn string) (*DB, error) {
	conn, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %w", err)
	}

	conn.SetMaxOpenConns(100)
	conn.SetMaxIdleConns(100)
	conn.SetConnMaxLifetime(5 * time.Minute)

	pingCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := conn.PingContext(pingCtx); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("failed to ping database: %w", err)
	}

	return &DB{conn: conn}, nil
}

func (d *DB) Close() error {
	if d.conn != nil {
		return d.conn.Close()
	}
	return nil
}

func (d *DB) Conn() *sql.DB {
	return d.conn
}

// === Реализация ItemRepository === (п.4.1.1 ТЗ)

type ItemRepository struct {
	conn *sql.DB
}

func NewItemRepository(conn *sql.DB) *ItemRepository {
	return &ItemRepository{conn: conn}
}

func (r *ItemRepository) Create(ctx context.Context, item *domain.GeneratedItem) error {
	query := `
		INSERT INTO barcodes (
			id, barcode_url, item_type, source, revision, batch_id, fields, billing, 
			edits_used, edits_limit, user_id, expires_at, deleted_at, 
			created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
	`
	dbCtx, cancel := context.WithTimeout(ctx, sqlTimeToCancel)
	defer cancel()

	fieldsJSON, _ := json.Marshal(item.Fields)
	billingJSON, _ := json.Marshal(item.Billing)

	_, err := r.conn.ExecContext(dbCtx, query,
		item.ID, item.BarcodeURL, item.ItemType, string(item.Source), item.Revision, item.BatchID,
		fieldsJSON, billingJSON,
		item.EditsUsed, item.EditsLimit, item.UserID,
		item.ExpiresAt, item.DeletedAt, item.CreatedAt, item.UpdatedAt,
	)
	if err != nil {
		return fmt.Errorf("execute create query failed: %w", err)
	}
	return nil
}

func (r *ItemRepository) GetByID(ctx context.Context, id string) (*domain.GeneratedItem, error) { // (п.8.1 ТЗ)
	query := `
		SELECT id, barcode_url, item_type, source, revision, batch_id, fields, billing, 
		       edits_used, edits_limit, user_id, expires_at, deleted_at, 
		       created_at, updated_at
		FROM barcodes
		WHERE id = $1 AND deleted_at IS NULL
	`
	dbCtx, cancel := context.WithTimeout(ctx, sqlTimeToCancel)
	defer cancel()

	row := r.conn.QueryRowContext(dbCtx, query, id)

	var item domain.GeneratedItem
	var fieldsRaw, billingRaw []byte
	var sourceStr string

	err := row.Scan(
		&item.ID, &item.BarcodeURL, &item.ItemType, &sourceStr, &item.Revision, &item.BatchID,
		&fieldsRaw, &billingRaw,
		&item.EditsUsed, &item.EditsLimit, &item.UserID,
		&item.ExpiresAt, &item.DeletedAt, &item.CreatedAt, &item.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, sql.ErrNoRows
		}
		return nil, fmt.Errorf("scan barcode failed: %w", err)
	}

	item.Source = domain.Source(sourceStr)
	item.Fields = fieldsRaw
	item.Billing = billingRaw

	return &item, nil
}

func (r *ItemRepository) GetByUserID(ctx context.Context, userID string, filter domain.Filter) ([]domain.GeneratedItem, int64, error) { // (п.6.2 ТЗ)
	dbCtx, cancel := context.WithTimeout(ctx, sqlTimeToCancel)
	defer cancel()

	whereClauses := []string{"user_id = $1", "deleted_at IS NULL"}
	args := []any{userID}
	placeholderCounter := 2

	if filter.ItemType != nil {
		whereClauses = append(whereClauses, fmt.Sprintf("item_type = $%d", placeholderCounter))
		args = append(args, *filter.ItemType)
		placeholderCounter++
	}
	if filter.Source != nil {
		whereClauses = append(whereClauses, fmt.Sprintf("source = $%d", placeholderCounter))
		args = append(args, string(*filter.Source))
		placeholderCounter++
	}
	if filter.BatchID != nil {
		whereClauses = append(whereClauses, fmt.Sprintf("batch_id = $%d", placeholderCounter))
		args = append(args, *filter.BatchID)
		placeholderCounter++
	}
	if filter.Revision != nil {
		whereClauses = append(whereClauses, fmt.Sprintf("revision = $%d", placeholderCounter))
		args = append(args, *filter.Revision)
		placeholderCounter++
	}
	if filter.Edited != nil {
		if *filter.Edited {
			whereClauses = append(whereClauses, "edits_used > 0")
		} else {
			whereClauses = append(whereClauses, "edits_used = 0")
		}
	}
	if filter.DateFrom != nil {
		whereClauses = append(whereClauses, fmt.Sprintf("created_at >= $%d", placeholderCounter))
		args = append(args, *filter.DateFrom)
		placeholderCounter++
	}
	if filter.DateTo != nil {
		whereClauses = append(whereClauses, fmt.Sprintf("created_at <= $%d", placeholderCounter))
		args = append(args, *filter.DateTo)
		placeholderCounter++
	}
	if filter.FieldQuery != nil {
		whereClauses = append(whereClauses, fmt.Sprintf("fields::text ILIKE $%d", placeholderCounter))
		args = append(args, "%"+*filter.FieldQuery+"%")
		placeholderCounter++
	}

	whereSQL := "WHERE " + whereClauses[0]
	for _, clause := range whereClauses[1:] {
		whereSQL += " AND " + clause
	}

	countQuery := fmt.Sprintf("SELECT COUNT(*) FROM barcodes %s", whereSQL)
	var total int64
	err := r.conn.QueryRowContext(dbCtx, countQuery, args...).Scan(&total)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to count barcodes: %w", err)
	}

	sortBy := "created_at"
	if filter.SortBy == "updatedAt" || filter.SortBy == "updated_at" {
		sortBy = "updated_at"
	} else if filter.SortBy == "createdAt" || filter.SortBy == "created_at" {
		sortBy = "created_at"
	}
	sortDir := "DESC"
	if strings.ToLower(filter.SortDir) == "asc" {
		sortDir = "ASC"
	}

	page := filter.Page
	if page < 1 {
		page = 1
	}
	limit := filter.Limit
	if limit < 1 {
		limit = 10
	}
	if limit > maxPageLimit {
		limit = maxPageLimit
	}
	offset := (page - 1) * limit

	selectQuery := fmt.Sprintf(`
		SELECT id, barcode_url, item_type, source, revision, batch_id, fields, billing, 
		       edits_used, edits_limit, user_id, expires_at, deleted_at, 
		       created_at, updated_at
		FROM barcodes
		%s
		ORDER BY %s %s
		LIMIT $%d OFFSET $%d
	`, whereSQL, sortBy, sortDir, placeholderCounter, placeholderCounter+1)

	args = append(args, limit, offset)

	rows, err := r.conn.QueryContext(dbCtx, selectQuery, args...)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to query barcodes: %w", err)
	}
	defer rows.Close()

	var items []domain.GeneratedItem
	for rows.Next() {
		var item domain.GeneratedItem
		var fieldsRaw, billingRaw []byte
		var sourceStr string

		err = rows.Scan(
			&item.ID, &item.BarcodeURL, &item.ItemType, &sourceStr, &item.Revision, &item.BatchID,
			&fieldsRaw, &billingRaw,
			&item.EditsUsed, &item.EditsLimit, &item.UserID,
			&item.ExpiresAt, &item.DeletedAt, &item.CreatedAt, &item.UpdatedAt,
		)
		if err != nil {
			return nil, 0, fmt.Errorf("failed to scan barcode row: %w", err)
		}

		item.Source = domain.Source(sourceStr)
		item.Fields = fieldsRaw
		item.Billing = billingRaw

		items = append(items, item)
	}

	return items, total, nil
}

func (r *ItemRepository) Update(ctx context.Context, item *domain.GeneratedItem) error { // (п.7.5.2 ТЗ)
	query := `
		UPDATE barcodes
		SET barcode_url = $1, fields = $2, billing = $3, edits_used = $4, edits_limit = $5, 
		    expires_at = $6, deleted_at = $7, updated_at = $8
		WHERE id = $9
	`
	dbCtx, cancel := context.WithTimeout(ctx, sqlTimeToCancel)
	defer cancel()

	fieldsJSON, _ := json.Marshal(item.Fields)
	billingJSON, _ := json.Marshal(item.Billing)

	_, err := r.conn.ExecContext(dbCtx, query,
		item.BarcodeURL, fieldsJSON, billingJSON, item.EditsUsed, item.EditsLimit,
		item.ExpiresAt, item.DeletedAt, item.UpdatedAt, item.ID,
	)
	if err != nil {
		return fmt.Errorf("execute update barcode query failed: %w", err)
	}
	return nil
}

func (r *ItemRepository) SoftDelete(ctx context.Context, id, userID string) error { // (п.7.1 ТЗ)
	query := `
		UPDATE barcodes
		SET deleted_at = NOW(), updated_at = NOW()
		WHERE id = $1 AND user_id = $2 AND deleted_at IS NULL
	`
	dbCtx, cancel := context.WithTimeout(ctx, sqlTimeToCancel)
	defer cancel()

	result, err := r.conn.ExecContext(dbCtx, query, id, userID)
	if err != nil {
		return fmt.Errorf("execute soft delete query failed: %w", err)
	}

	rows, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rows == 0 {
		return sql.ErrNoRows
	}
	return nil
}

func (r *ItemRepository) HardDeleteExpired(ctx context.Context, barCodeOlderThan, failedOlderThan time.Time) (int64, error) { // (п.7.3 ТЗ)
	// (п.13 аудита): порционное удаление чанками по cleanupBatchSize, чтобы избежать отмены
	// контекста по таймауту при большом количестве записей (poison-pill rollback loop).
	var totalDeleted int64

	// Удаляем failed_generations чанками
	for {
		chunkCtx, chunkCancel := context.WithTimeout(ctx, cleanupBatchTimeout)
		failedQuery := `DELETE FROM failed_generations WHERE ctid IN (
			SELECT ctid FROM failed_generations WHERE created_at < $1 LIMIT $2
		)`
		res, err := r.conn.ExecContext(chunkCtx, failedQuery, failedOlderThan, cleanupBatchSize)
		chunkCancel()
		if err != nil {
			if totalDeleted > 0 {
				return totalDeleted, fmt.Errorf("partial failure clearing failed generations: %w", err)
			}
			return 0, fmt.Errorf("failed to clear failed generations: %w", err)
		}
		affected, _ := res.RowsAffected()
		totalDeleted += affected
		if affected == 0 {
			break
		}
	}

	// Удаляем barcodes чанками
	for {
		chunkCtx, chunkCancel := context.WithTimeout(ctx, cleanupBatchTimeout)
		barcodeQuery := `DELETE FROM barcodes WHERE ctid IN (
			SELECT ctid FROM barcodes
			WHERE (deleted_at IS NOT NULL AND deleted_at < $1)
			   OR (expires_at IS NOT NULL AND expires_at < $1)
			LIMIT $2
		)`
		res, err := r.conn.ExecContext(chunkCtx, barcodeQuery, barCodeOlderThan, cleanupBatchSize)
		chunkCancel()
		if err != nil {
			if totalDeleted > 0 {
				return totalDeleted, fmt.Errorf("partial failure deleting expired barcodes: %w", err)
			}
			return totalDeleted, fmt.Errorf("failed to hard delete expired barcodes: %w", err)
		}
		affected, _ := res.RowsAffected()
		totalDeleted += affected
		if affected == 0 {
			break
		}
	}

	return totalDeleted, nil
}

func (r *ItemRepository) GetByIDs(ctx context.Context, userID string, ids []string) ([]domain.GeneratedItem, error) {
	if len(ids) == 0 {
		return nil, nil
	}

	dbCtx, cancel := context.WithTimeout(ctx, sqlTimeToCancel)
	defer cancel()

	placeholders := make([]string, len(ids))
	args := make([]any, 0, len(ids)+1)
	for i, id := range ids {
		placeholders[i] = fmt.Sprintf("$%d", i+1)
		args = append(args, id)
	}

	userIDClause := ""
	if userID != "" {
		userIDClause = fmt.Sprintf(" AND user_id = $%d", len(ids)+1)
		args = append(args, userID)
	}

	query := fmt.Sprintf(`
		SELECT id, barcode_url, item_type, source, revision, batch_id, fields, billing, 
		       edits_used, edits_limit, user_id, expires_at, deleted_at, 
		       created_at, updated_at
		FROM barcodes
		WHERE id IN (%s) AND deleted_at IS NULL%s
	`, strings.Join(placeholders, ", "), userIDClause)

	rows, err := r.conn.QueryContext(dbCtx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to query barcodes by ids: %w", err)
	}
	defer rows.Close()

	var items []domain.GeneratedItem
	for rows.Next() {
		var item domain.GeneratedItem
		var fieldsRaw, billingRaw []byte
		var sourceStr string

		err = rows.Scan(
			&item.ID, &item.BarcodeURL, &item.ItemType, &sourceStr, &item.Revision, &item.BatchID,
			&fieldsRaw, &billingRaw,
			&item.EditsUsed, &item.EditsLimit, &item.UserID,
			&item.ExpiresAt, &item.DeletedAt, &item.CreatedAt, &item.UpdatedAt,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to scan barcode row by ids: %w", err)
		}

		item.Source = domain.Source(sourceStr)
		item.Fields = fieldsRaw
		item.Billing = billingRaw

		items = append(items, item)
	}

	return items, nil
}

func (r *ItemRepository) GetLastByUser(ctx context.Context, userID string) (*domain.GeneratedItem, error) {
	query := `
		SELECT id, barcode_url, item_type, source, revision, batch_id, fields, billing, 
		       edits_used, edits_limit, user_id, expires_at, deleted_at, 
		       created_at, updated_at
		FROM barcodes
		WHERE user_id = $1 AND deleted_at IS NULL
		ORDER BY created_at DESC
		LIMIT 1
	`
	dbCtx, cancel := context.WithTimeout(ctx, sqlTimeToCancel)
	defer cancel()

	row := r.conn.QueryRowContext(dbCtx, query, userID)

	var item domain.GeneratedItem
	var fieldsRaw, billingRaw []byte
	var sourceStr string

	err := row.Scan(
		&item.ID, &item.BarcodeURL, &item.ItemType, &sourceStr, &item.Revision, &item.BatchID,
		&fieldsRaw, &billingRaw,
		&item.EditsUsed, &item.EditsLimit, &item.UserID,
		&item.ExpiresAt, &item.DeletedAt, &item.CreatedAt, &item.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, sql.ErrNoRows
		}
		return nil, fmt.Errorf("scan last barcode failed: %w", err)
	}

	item.Source = domain.Source(sourceStr)
	item.Fields = fieldsRaw
	item.Billing = billingRaw

	return &item, nil
}

func (r *ItemRepository) GetStats(ctx context.Context, userID string, from, to time.Time) (*domain.Stats, error) { // (п.8.1 ТЗ)
	dbCtx, cancel := context.WithTimeout(ctx, sqlTimeToCancel)
	defer cancel()

	stats := &domain.Stats{
		BySource:          make(map[string]int),
		ByType:            make(map[string]int),
		FailedByErrorCode: make(map[string]int),
	}

	barcodeQuery := `
		SELECT source, item_type, COUNT(*), SUM(edits_used)
		FROM barcodes
		WHERE user_id = $1 AND deleted_at IS NULL AND created_at >= $2 AND created_at <= $3
		GROUP BY source, item_type
	`
	rows, err := r.conn.QueryContext(dbCtx, barcodeQuery, userID, from, to)
	if err != nil {
		return nil, fmt.Errorf("failed to get barcode stats: %w", err)
	}
	defer rows.Close()

	var totalRecords int64
	var totalEdits int64

	for rows.Next() {
		var srcStr, typeStr string
		var count int
		var edits sql.NullInt64

		if err := rows.Scan(&srcStr, &typeStr, &count, &edits); err != nil {
			return nil, fmt.Errorf("failed to scan barcode stats row: %w", err)
		}

		stats.BySource[srcStr] += count
		stats.ByType[typeStr] += count
		totalRecords += int64(count)
		if edits.Valid {
			totalEdits += edits.Int64
		}
	}

	stats.TotalRecords = totalRecords
	stats.TotalEdits = totalEdits

	failedQuery := `
		SELECT error_code, COUNT(*)
		FROM failed_generations
		WHERE user_id = $1 AND created_at >= $2 AND created_at <= $3
		GROUP BY error_code
	`
	failedRows, err := r.conn.QueryContext(dbCtx, failedQuery, userID, from, to)
	if err != nil {
		return nil, fmt.Errorf("failed to get failed generation stats: %w", err)
	}
	defer failedRows.Close()

	var totalFailed int64
	for failedRows.Next() {
		var code string
		var count int

		if err := failedRows.Scan(&code, &count); err != nil {
			return nil, fmt.Errorf("failed to scan failed stats row: %w", err)
		}

		stats.FailedByErrorCode[code] = count
		totalFailed += int64(count)
	}

	stats.TotalFailed = totalFailed
	return stats, nil
}

func (r *ItemRepository) GetBulkStats(ctx context.Context, userID string, batchID string) (*domain.Stats, error) { // (п.5.3 ТЗ)
	dbCtx, cancel := context.WithTimeout(ctx, sqlTimeToCancel)
	defer cancel()

	stats := &domain.Stats{
		BySource:          make(map[string]int),
		ByType:            make(map[string]int),
		FailedByErrorCode: make(map[string]int),
	}

	barcodeQuery := `
		SELECT source, item_type, COUNT(*), SUM(edits_used)
		FROM barcodes
		WHERE batch_id = $1 AND deleted_at IS NULL AND user_id = $2
		GROUP BY source, item_type
	`
	rows, err := r.conn.QueryContext(dbCtx, barcodeQuery, batchID, userID)
	if err != nil {
		return nil, fmt.Errorf("failed to get batch barcode stats: %w", err)
	}
	defer rows.Close()

	var totalRecords int64
	var totalEdits int64

	for rows.Next() {
		var srcStr, typeStr string
		var count int
		var edits sql.NullInt64

		if err := rows.Scan(&srcStr, &typeStr, &count, &edits); err != nil {
			return nil, fmt.Errorf("failed to scan batch barcode stats row: %w", err)
		}

		stats.BySource[srcStr] += count
		stats.ByType[typeStr] += count
		totalRecords += int64(count)
		if edits.Valid {
			totalEdits += edits.Int64
		}
	}

	stats.TotalRecords = totalRecords
	stats.TotalEdits = totalEdits

	return stats, nil
}

// === Реализация BatchHistoryRepository === (п.4.1.1 ТЗ)

type BatchHistoryRepository struct {
	conn *sql.DB
}

func NewBatchHistoryRepository(conn *sql.DB) *BatchHistoryRepository {
	return &BatchHistoryRepository{conn: conn}
}

func (r *BatchHistoryRepository) Create(ctx context.Context, batch *domain.BatchHistory) error { // (п.4.1.1 ТЗ)
	query := `
		INSERT INTO batch_history (
			batch_id, user_id, requested, approved, generated, failed, status, 
			total_charged, total_released, started_at, completed_at, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
	`
	dbCtx, cancel := context.WithTimeout(ctx, sqlTimeToCancel)
	defer cancel()

	_, err := r.conn.ExecContext(dbCtx, query,
		batch.BatchID, batch.UserID, batch.Requested, batch.Approved, batch.Generated,
		batch.Failed, string(batch.Status), batch.TotalCharged, batch.TotalReleased,
		batch.StartedAt, batch.CompletedAt, batch.CreatedAt, batch.UpdatedAt,
	)
	if err != nil {
		return fmt.Errorf("execute create batch query failed: %w", err)
	}
	return nil
}

func (r *BatchHistoryRepository) GetByID(ctx context.Context, batchID string) (*domain.BatchHistory, error) { // (п.4.1.1 ТЗ)
	query := `
		SELECT batch_id, user_id, requested, approved, generated, failed, status, 
		       total_charged, total_released, started_at, completed_at, created_at, updated_at
		FROM batch_history
		WHERE batch_id = $1
	`
	dbCtx, cancel := context.WithTimeout(ctx, sqlTimeToCancel)
	defer cancel()

	row := r.conn.QueryRowContext(dbCtx, query, batchID)

	var batch domain.BatchHistory
	var statusStr string

	err := row.Scan(
		&batch.BatchID, &batch.UserID, &batch.Requested, &batch.Approved, &batch.Generated,
		&batch.Failed, &statusStr, &batch.TotalCharged, &batch.TotalReleased,
		&batch.StartedAt, &batch.CompletedAt, &batch.CreatedAt, &batch.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, sql.ErrNoRows
		}
		return nil, fmt.Errorf("scan batch history failed: %w", err)
	}

	batch.Status = domain.BatchStatus(statusStr)
	return &batch, nil
}

func (r *BatchHistoryRepository) Update(ctx context.Context, batch *domain.BatchHistory) error { // (п.4.1.1 ТЗ)
	query := `
		UPDATE batch_history
		SET requested = $1, approved = $2, generated = $3, failed = $4, status = $5, 
		    total_charged = $6, total_released = $7, started_at = $8, completed_at = $9, updated_at = $10
		WHERE batch_id = $11
	`
	dbCtx, cancel := context.WithTimeout(ctx, sqlTimeToCancel)
	defer cancel()

	_, err := r.conn.ExecContext(dbCtx, query,
		batch.Requested, batch.Approved, batch.Generated, batch.Failed, string(batch.Status),
		batch.TotalCharged, batch.TotalReleased, batch.StartedAt, batch.CompletedAt, batch.UpdatedAt, batch.BatchID,
	)
	if err != nil {
		return fmt.Errorf("execute update batch query failed: %w", err)
	}
	return nil
}

func (r *BatchHistoryRepository) Upsert(ctx context.Context, batch *domain.BatchHistory) error { // (п.6 аудита): потокобезопасный UPSERT
	query := `
		INSERT INTO batch_history (
			batch_id, user_id, requested, approved, generated, failed, status, 
			total_charged, total_released, started_at, completed_at, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
		ON CONFLICT (batch_id) DO UPDATE SET
			user_id = EXCLUDED.user_id,
			requested = EXCLUDED.requested,
			approved = EXCLUDED.approved,
			generated = EXCLUDED.generated,
			failed = EXCLUDED.failed,
			status = EXCLUDED.status,
			total_charged = EXCLUDED.total_charged,
			total_released = EXCLUDED.total_released,
			started_at = COALESCE(EXCLUDED.started_at, batch_history.started_at),
			completed_at = COALESCE(EXCLUDED.completed_at, batch_history.completed_at),
			updated_at = EXCLUDED.updated_at
	`
	dbCtx, cancel := context.WithTimeout(ctx, sqlTimeToCancel)
	defer cancel()

	_, err := r.conn.ExecContext(dbCtx, query,
		batch.BatchID, batch.UserID, batch.Requested, batch.Approved, batch.Generated,
		batch.Failed, string(batch.Status), batch.TotalCharged, batch.TotalReleased,
		batch.StartedAt, batch.CompletedAt, batch.CreatedAt, batch.UpdatedAt,
	)
	if err != nil {
		return fmt.Errorf("execute upsert batch query failed: %w", err)
	}
	return nil
}

func (r *BatchHistoryRepository) GetByUserID(ctx context.Context, userID string, page, limit int) ([]domain.BatchHistory, int64, error) { // (п.5.1 ТЗ)
	dbCtx, cancel := context.WithTimeout(ctx, sqlTimeToCancel)
	defer cancel()

	if page < 1 {
		page = 1
	}
	if limit < 1 {
		limit = 10
	}
	if limit > maxPageLimit {
		limit = maxPageLimit
	}
	offset := (page - 1) * limit

	var total int64
	countQuery := "SELECT COUNT(*) FROM batch_history WHERE user_id = $1"
	err := r.conn.QueryRowContext(dbCtx, countQuery, userID).Scan(&total)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to count batches: %w", err)
	}

	query := `
		SELECT batch_id, user_id, requested, approved, generated, failed, status, 
		       total_charged, total_released, started_at, completed_at, created_at, updated_at
		FROM batch_history
		WHERE user_id = $1
		ORDER BY created_at DESC
		LIMIT $2 OFFSET $3
	`
	rows, err := r.conn.QueryContext(dbCtx, query, userID, limit, offset)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to query batch histories: %w", err)
	}
	defer rows.Close()

	var batches []domain.BatchHistory
	for rows.Next() {
		var batch domain.BatchHistory
		var statusStr string

		err = rows.Scan(
			&batch.BatchID, &batch.UserID, &batch.Requested, &batch.Approved, &batch.Generated,
			&batch.Failed, &statusStr, &batch.TotalCharged, &batch.TotalReleased,
			&batch.StartedAt, &batch.CompletedAt, &batch.CreatedAt, &batch.UpdatedAt,
		)
		if err != nil {
			return nil, 0, fmt.Errorf("failed to scan batch history row: %w", err)
		}

		batch.Status = domain.BatchStatus(statusStr)
		batches = append(batches, batch)
	}

	return batches, total, nil
}

// === Реализация FailedGenerationRepository === (п.4.1.1 ТЗ)

type FailedGenerationRepository struct {
	conn *sql.DB
}

func NewFailedGenerationRepository(conn *sql.DB) *FailedGenerationRepository {
	return &FailedGenerationRepository{conn: conn}
}

func (r *FailedGenerationRepository) Create(ctx context.Context, failed *domain.FailedGeneration) error { // (п.4.3 ТЗ)
	query := `
		INSERT INTO failed_generations (
			id, user_id, revision, error_code, error_message, 
			expires_at, created_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7)
	`
	dbCtx, cancel := context.WithTimeout(ctx, sqlTimeToCancel)
	defer cancel()

	_, err := r.conn.ExecContext(dbCtx, query,
		failed.ID, failed.UserID, failed.Revision, failed.ErrorCode, failed.ErrorMessage,
		failed.ExpiresAt, failed.CreatedAt,
	)
	if err != nil {
		return fmt.Errorf("execute create failed generation failed: %w", err)
	}
	return nil
}

func (r *FailedGenerationRepository) GetByUserID(ctx context.Context, userID string, page, limit int) ([]domain.FailedGeneration, int64, error) { // (п.8.1 ТЗ)
	dbCtx, cancel := context.WithTimeout(ctx, sqlTimeToCancel)
	defer cancel()

	if page < 1 {
		page = 1
	}
	if limit < 1 {
		limit = 10
	}
	if limit > maxPageLimit {
		limit = maxPageLimit
	}
	offset := (page - 1) * limit

	var total int64
	countQuery := "SELECT COUNT(*) FROM failed_generations WHERE user_id = $1"
	err := r.conn.QueryRowContext(dbCtx, countQuery, userID).Scan(&total)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to count failed generations: %w", err)
	}

	query := `
		SELECT id, user_id, revision, error_code, error_message, 
		       expires_at, created_at
		FROM failed_generations
		WHERE user_id = $1
		ORDER BY created_at DESC
		LIMIT $2 OFFSET $3
	`
	rows, err := r.conn.QueryContext(dbCtx, query, userID, limit, offset)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	var result []domain.FailedGeneration
	for rows.Next() {
		var f domain.FailedGeneration
		if err := rows.Scan(&f.ID, &f.UserID, &f.Revision, &f.ErrorCode, &f.ErrorMessage, &f.ExpiresAt, &f.CreatedAt); err != nil {
			return nil, 0, err
		}
		result = append(result, f)
	}

	return result, total, err
}

// === DLQ Repository (п.13.7 ТЗ) ===

type DLQRepository struct {
	conn *sql.DB
}

func NewDLQRepository(conn *sql.DB) *DLQRepository {
	return &DLQRepository{conn: conn}
}

func (r *DLQRepository) Save(ctx context.Context, msg *ports.DLQMessage) error {
	query := `INSERT INTO dlq_messages (original_topic, payload, error_message, retry_count, timestamp, next_retry_at)
			  VALUES ($1, $2, $3, $4, $5, $6) RETURNING id`
	dbCtx, cancel := context.WithTimeout(ctx, sqlTimeToCancel)
	defer cancel()
	return r.conn.QueryRowContext(dbCtx, query, msg.OriginalTopic, msg.Payload, msg.Error, msg.RetryCount, msg.Timestamp, msg.NextRetryAt).Scan(&msg.ID)
}

func (r *DLQRepository) GetStats(ctx context.Context) (map[string]int, map[string]int, int, error) {
	dbCtx, cancel := context.WithTimeout(ctx, sqlTimeToCancel)
	defer cancel()

	byTopic := make(map[string]int)
	byError := make(map[string]int)
	var total int

	rows, err := r.conn.QueryContext(dbCtx, "SELECT original_topic, COUNT(*) FROM dlq_messages GROUP BY original_topic")
	if err == nil {
		defer rows.Close()
		for rows.Next() {
			var topic string
			var count int
			if err := rows.Scan(&topic, &count); err == nil {
				byTopic[topic] = count
				total += count
			}
		}
	}

	rowsErr, err := r.conn.QueryContext(dbCtx, "SELECT error_message, COUNT(*) FROM dlq_messages GROUP BY error_message")
	if err == nil {
		defer rowsErr.Close()
		for rowsErr.Next() {
			var errMsg string
			var count int
			if err := rowsErr.Scan(&errMsg, &count); err == nil {
				byError[errMsg] = count
			}
		}
	}

	return byTopic, byError, total, nil
}

func (r *DLQRepository) GetByID(ctx context.Context, id int64) (*ports.DLQMessage, error) {
	var msg ports.DLQMessage
	query := `SELECT id, original_topic, payload, error_message, retry_count, timestamp, next_retry_at FROM dlq_messages WHERE id = $1`
	dbCtx, cancel := context.WithTimeout(ctx, sqlTimeToCancel)
	defer cancel()
	err := r.conn.QueryRowContext(dbCtx, query, id).Scan(&msg.ID, &msg.OriginalTopic, &msg.Payload, &msg.Error, &msg.RetryCount, &msg.Timestamp, &msg.NextRetryAt)
	if err != nil {
		return nil, err
	}
	return &msg, nil
}

func (r *DLQRepository) Delete(ctx context.Context, id int64) error {
	dbCtx, cancel := context.WithTimeout(ctx, sqlTimeToCancel)
	defer cancel()
	_, err := r.conn.ExecContext(dbCtx, "DELETE FROM dlq_messages WHERE id = $1", id)
	return err
}
