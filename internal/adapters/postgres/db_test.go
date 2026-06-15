package postgres

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/ikermy/history/internal/domain"
)

func TestItemRepository_GetByID(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("an error '%s' was not expected when opening a stub database connection", err)
	}
	defer db.Close()

	repo := NewItemRepository(db)
	itemID := "test-id"

	t.Run("Success", func(t *testing.T) {
		rows := sqlmock.NewRows([]string{
			"id", "barcode_url", "item_type", "source", "revision", "batch_id", "fields", "billing",
			"edits_used", "edits_limit", "user_id", "expires_at", "deleted_at",
			"created_at", "updated_at",
		}).AddRow(
			itemID, "url-string", "PDF417", "SINGLE", "rev1", nil, []byte("{}"), []byte("{}"),
			0, 1, "user-1", nil, nil, time.Now(), time.Now(),
		)

		mock.ExpectQuery("SELECT (.+) FROM barcodes WHERE id = (.+)").
			WithArgs(itemID).
			WillReturnRows(rows)

		item, err := repo.GetByID(context.Background(), itemID)
		if err != nil {
			t.Errorf("error was not expected: %s", err)
		}
		if item == nil || item.ID != itemID {
			t.Errorf("expected item id %s, got %v", itemID, item)
		}
	})

	t.Run("NotFound", func(t *testing.T) {
		mock.ExpectQuery("SELECT (.+) FROM barcodes WHERE id = (.+)").
			WithArgs("unknown").
			WillReturnError(sql.ErrNoRows)

		_, err := repo.GetByID(context.Background(), "unknown")
		if !errors.Is(err, sql.ErrNoRows) {
			t.Errorf("expected sql.ErrNoRows, got %v", err)
		}
	})
}

func TestItemRepository_SoftDelete(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("an error '%s' was not expected when opening a stub database connection", err)
	}
	defer db.Close()

	repo := NewItemRepository(db)
	itemID := "test-id"
	userID := "user-1"

	t.Run("Success", func(t *testing.T) {
		mock.ExpectExec("UPDATE barcodes SET deleted_at = NOW(.+)").
			WithArgs(itemID, userID).
			WillReturnResult(sqlmock.NewResult(1, 1))

		err := repo.SoftDelete(context.Background(), itemID, userID)
		if err != nil {
			t.Errorf("error was not expected: %s", err)
		}
	})

	t.Run("No rows affected", func(t *testing.T) {
		mock.ExpectExec("UPDATE barcodes SET deleted_at = NOW(.+)").
			WithArgs("wrong-id", userID).
			WillReturnResult(sqlmock.NewResult(0, 0))

		err := repo.SoftDelete(context.Background(), "wrong-id", userID)
		if !errors.Is(err, sql.ErrNoRows) {
			t.Errorf("expected sql.ErrNoRows, got %v", err)
		}
	})
}

func TestItemRepository_Create(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("error opening stub db: %v", err)
	}
	defer db.Close()

	repo := NewItemRepository(db)
	item := &domain.GeneratedItem{
		ID:         "id1",
		ItemType:   "PDF417",
		Source:     domain.SourceSingle,
		UserID:     "u1",
		EditsLimit: 1,
		CreatedAt:  time.Now(),
		UpdatedAt:  time.Now(),
	}

	mock.ExpectExec("INSERT INTO barcodes").
		WillReturnResult(sqlmock.NewResult(1, 1))

	err = repo.Create(context.Background(), item)
	if err != nil {
		t.Errorf("expected no error, got %v", err)
	}
}

func TestFailedGenerationRepository_Create(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("error opening stub db: %v", err)
	}
	defer db.Close()

	repo := NewFailedGenerationRepository(db)
	failed := &domain.FailedGeneration{
		ID:           "f1",
		UserID:       "u1",
		ErrorCode:    "ERR01",
		ErrorMessage: "Something went wrong",
		CreatedAt:    time.Now(),
	}

	mock.ExpectExec("INSERT INTO failed_generations").
		WithArgs(failed.ID, failed.UserID, failed.Revision, failed.ErrorCode, failed.ErrorMessage,
			failed.ExpiresAt, failed.CreatedAt).
		WillReturnResult(sqlmock.NewResult(1, 1))

	err = repo.Create(context.Background(), failed)
	if err != nil {
		t.Errorf("expected no error, got %v", err)
	}
}

func TestFailedGenerationRepository_GetByUserID(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("error opening stub db: %v", err)
	}
	defer db.Close()

	repo := NewFailedGenerationRepository(db)
	userID := "u1"

	t.Run("Success", func(t *testing.T) {
		mock.ExpectQuery("SELECT COUNT(.+) FROM failed_generations WHERE user_id = (.+)").
			WithArgs(userID).
			WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(1))

		mock.ExpectQuery("SELECT (.+) FROM failed_generations WHERE user_id = (.+)").
			WithArgs(userID, 10, 0).
			WillReturnRows(sqlmock.NewRows([]string{
				"id", "user_id", "revision", "error_code", "error_message", "expires_at", "created_at",
			}).AddRow("f1", userID, nil, "E1", "Msg", time.Now(), time.Now()))

		items, total, err := repo.GetByUserID(context.Background(), userID, 1, 10)
		if err != nil {
			t.Errorf("expected no error, got %v", err)
		}
		if total != 1 || len(items) != 1 {
			t.Errorf("expected 1 item, got %d (total %d)", len(items), total)
		}
	})
}

func TestItemRepository_Update(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("error opening stub db: %v", err)
	}
	defer db.Close()

	repo := NewItemRepository(db)
	item := &domain.GeneratedItem{
		ID:         "id1",
		EditsUsed:  2,
		EditsLimit: 5,
		UpdatedAt:  time.Now(),
	}

	mock.ExpectExec("UPDATE barcodes SET").
		WithArgs(sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), 2, 5, nil, nil, item.UpdatedAt, "id1").
		WillReturnResult(sqlmock.NewResult(1, 1))

	err = repo.Update(context.Background(), item)
	if err != nil {
		t.Errorf("expected no error, got %v", err)
	}
}

func TestItemRepository_GetByUserID(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("error opening stub db: %v", err)
	}
	defer db.Close()

	repo := NewItemRepository(db)
	userID := "u1"

	t.Run("Basic search", func(t *testing.T) {
		mock.ExpectQuery("SELECT COUNT(.+) FROM barcodes WHERE user_id = (.+)").
			WithArgs(userID).
			WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(1))

		mock.ExpectQuery("SELECT (.+) FROM barcodes WHERE user_id = (.+)").
			WillReturnRows(sqlmock.NewRows([]string{
				"id", "barcode_url", "item_type", "source", "revision", "batch_id", "fields", "billing",
				"edits_used", "edits_limit", "user_id", "expires_at", "deleted_at",
				"created_at", "updated_at",
			}).AddRow("id1", "url", "PDF417", "SINGLE", nil, nil, []byte("{}"), []byte("{}"), 0, 1, userID, nil, nil, time.Now(), time.Now()))

		items, total, err := repo.GetByUserID(context.Background(), userID, domain.Filter{Limit: 10, Page: 1})
		if err != nil {
			t.Errorf("error was not expected: %s", err)
		}
		if total != 1 || len(items) != 1 {
			t.Errorf("expected 1 item, got %d", len(items))
		}
	})

	t.Run("Limit exceeds maxPageLimit", func(t *testing.T) {
		// Request with limit=10000 should be capped to maxPageLimit (100)
		mock.ExpectQuery("SELECT COUNT(.+) FROM barcodes WHERE user_id = (.+)").
			WithArgs(userID).
			WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(1))

		mock.ExpectQuery("SELECT (.+) FROM barcodes WHERE user_id = (.+)").
			WithArgs(userID, 100, 0).
			WillReturnRows(sqlmock.NewRows([]string{
				"id", "barcode_url", "item_type", "source", "revision", "batch_id", "fields", "billing",
				"edits_used", "edits_limit", "user_id", "expires_at", "deleted_at",
				"created_at", "updated_at",
			}).AddRow("id1", "url", "PDF417", "SINGLE", nil, nil, []byte("{}"), []byte("{}"), 0, 1, userID, nil, nil, time.Now(), time.Now()))

		items, total, err := repo.GetByUserID(context.Background(), userID, domain.Filter{Limit: 10000, Page: 1})
		if err != nil {
			t.Errorf("error was not expected: %s", err)
		}
		if total != 1 || len(items) != 1 {
			t.Errorf("expected 1 item, got %d", len(items))
		}
	})
}

func TestItemRepository_GetByIDs(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("error opening stub db: %v", err)
	}
	defer db.Close()

	repo := NewItemRepository(db)
	ids := []string{"id1", "id2"}

	mock.ExpectQuery(`SELECT (.+) FROM barcodes WHERE id IN \(\$1, \$2\) AND deleted_at IS NULL`).
		WithArgs("id1", "id2").
		WillReturnRows(sqlmock.NewRows([]string{
			"id", "barcode_url", "item_type", "source", "revision", "batch_id", "fields", "billing",
			"edits_used", "edits_limit", "user_id", "expires_at", "deleted_at",
			"created_at", "updated_at",
		}).AddRow("id1", "url", "PDF417", "SINGLE", nil, nil, []byte("{}"), []byte("{}"), 0, 1, "u1", nil, nil, time.Now(), time.Now()))

	items, err := repo.GetByIDs(context.Background(), "", ids)
	if err != nil {
		t.Errorf("expected no error, got %v", err)
	}
	if len(items) != 1 {
		t.Errorf("expected 1 item, got %d", len(items))
	}
}

func TestItemRepository_HardDeleteExpired(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("error opening stub db: %v", err)
	}
	defer db.Close()

	repo := NewItemRepository(db)
	now := time.Now()

	// (п.13 аудита): чанковое удаление — первый чанк возвращает 3 строки, второй — 0 (выход)
	mock.ExpectExec("DELETE FROM failed_generations WHERE ctid IN").
		WithArgs(now, 5000).
		WillReturnResult(sqlmock.NewResult(0, 3))
	mock.ExpectExec("DELETE FROM failed_generations WHERE ctid IN").
		WithArgs(now, 5000).
		WillReturnResult(sqlmock.NewResult(0, 0))

	// Первый чанк barcodes возвращает 5 строк, второй — 0 (выход)
	mock.ExpectExec("DELETE FROM barcodes WHERE ctid IN").
		WithArgs(now, 5000).
		WillReturnResult(sqlmock.NewResult(0, 5))
	mock.ExpectExec("DELETE FROM barcodes WHERE ctid IN").
		WithArgs(now, 5000).
		WillReturnResult(sqlmock.NewResult(0, 0))

	count, err := repo.HardDeleteExpired(context.Background(), now, now)
	if err != nil {
		t.Errorf("expected no error, got %v", err)
	}
	if count != 8 {
		t.Errorf("expected 8 deleted records, got %d", count)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("not all expectations were met: %v", err)
	}
}

func TestBatchHistoryRepository_Create(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("error opening stub db: %v", err)
	}
	defer db.Close()

	repo := NewBatchHistoryRepository(db)

	t.Run("Create Full", func(t *testing.T) {
		batch := &domain.BatchHistory{
			BatchID:   "b1",
			UserID:    "u1",
			Status:    domain.BatchStatusFull,
			CreatedAt: time.Now(),
			UpdatedAt: time.Now(),
		}
		mock.ExpectExec("INSERT INTO batch_history").WillReturnResult(sqlmock.NewResult(1, 1))
		err = repo.Create(context.Background(), batch)
		if err != nil {
			t.Errorf("expected no error, got %v", err)
		}
	})

	t.Run("Create Partial Approved", func(t *testing.T) {
		batch := &domain.BatchHistory{
			BatchID:   "b2",
			UserID:    "u1",
			Status:    domain.BatchStatusPartialApproved,
			CreatedAt: time.Now(),
			UpdatedAt: time.Now(),
		}
		mock.ExpectExec("INSERT INTO batch_history").WillReturnResult(sqlmock.NewResult(1, 1))
		err = repo.Create(context.Background(), batch)
		if err != nil {
			t.Errorf("expected no error, got %v", err)
		}
	})
}

func TestBatchHistoryRepository_Upsert(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("error opening stub db: %v", err)
	}
	defer db.Close()

	repo := NewBatchHistoryRepository(db)

	t.Run("Insert new record", func(t *testing.T) {
		batch := &domain.BatchHistory{
			BatchID:       "b1",
			UserID:        "u1",
			Requested:     10,
			Approved:      8,
			Generated:     5,
			Failed:        0,
			Status:        domain.BatchStatusPartialGenerated,
			TotalCharged:  100,
			TotalReleased: 0,
			CreatedAt:     time.Now(),
			UpdatedAt:     time.Now(),
		}

		mock.ExpectExec("INSERT INTO batch_history .+ ON CONFLICT .+ DO UPDATE SET").
			WithArgs(batch.BatchID, batch.UserID, batch.Requested, batch.Approved, batch.Generated,
				batch.Failed, string(batch.Status), batch.TotalCharged, batch.TotalReleased,
				batch.StartedAt, batch.CompletedAt, batch.CreatedAt, batch.UpdatedAt).
			WillReturnResult(sqlmock.NewResult(1, 1))

		err = repo.Upsert(context.Background(), batch)
		if err != nil {
			t.Errorf("expected no error, got %v", err)
		}
	})

	t.Run("Update existing record (upsert)", func(t *testing.T) {
		batch := &domain.BatchHistory{
			BatchID:       "b1",
			UserID:        "u1",
			Requested:     20,
			Approved:      15,
			Generated:     15,
			Failed:        0,
			Status:        domain.BatchStatusFull,
			TotalCharged:  200,
			TotalReleased: 50,
			CreatedAt:     time.Now(),
			UpdatedAt:     time.Now(),
		}

		mock.ExpectExec("INSERT INTO batch_history .+ ON CONFLICT .+ DO UPDATE SET").
			WithArgs(batch.BatchID, batch.UserID, batch.Requested, batch.Approved, batch.Generated,
				batch.Failed, string(batch.Status), batch.TotalCharged, batch.TotalReleased,
				batch.StartedAt, batch.CompletedAt, batch.CreatedAt, batch.UpdatedAt).
			WillReturnResult(sqlmock.NewResult(1, 1))

		err = repo.Upsert(context.Background(), batch)
		if err != nil {
			t.Errorf("expected no error, got %v", err)
		}
	})
}

func TestBatchHistoryRepository_GetByID(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("error opening stub db: %v", err)
	}
	defer db.Close()

	repo := NewBatchHistoryRepository(db)
	batchID := "b1"

	mock.ExpectQuery("SELECT (.+) FROM batch_history WHERE batch_id = (.+)").
		WithArgs(batchID).
		WillReturnRows(sqlmock.NewRows([]string{
			"batch_id", "user_id", "requested", "approved", "generated", "failed", "status",
			"total_charged", "total_released", "started_at", "completed_at", "created_at", "updated_at",
		}).AddRow(batchID, "u1", 10, 10, 10, 0, "FULL", 100, 0, nil, nil, time.Now(), time.Now()))

	batch, err := repo.GetByID(context.Background(), batchID)
	if err != nil {
		t.Errorf("expected no error, got %v", err)
	}
	if batch.BatchID != batchID {
		t.Errorf("expected batch id %s, got %s", batchID, batch.BatchID)
	}
}

func TestItemRepository_GetStats(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("error opening stub db: %v", err)
	}
	defer db.Close()

	repo := NewItemRepository(db)
	userID := "u1"
	from := time.Now().Add(-24 * time.Hour)
	to := time.Now()

	t.Run("Success", func(t *testing.T) {
		// 1. Mock for barcode stats
		mock.ExpectQuery("SELECT source, item_type, COUNT").
			WithArgs(userID, from, to).
			WillReturnRows(sqlmock.NewRows([]string{"source", "item_type", "count", "edits"}).
				AddRow("SINGLE", "PDF417", 10, 5))

		// 2. Mock for failed stats
		mock.ExpectQuery("SELECT error_code, COUNT").
			WithArgs(userID, from, to).
			WillReturnRows(sqlmock.NewRows([]string{"error_code", "count"}).
				AddRow("ERR01", 2))

		stats, err := repo.GetStats(context.Background(), userID, from, to)
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
		if stats.TotalRecords != 10 {
			t.Errorf("expected 10 records, got %d", stats.TotalRecords)
		}
		if stats.TotalEdits != 5 {
			t.Errorf("expected 5 edits, got %d", stats.TotalEdits)
		}
		if stats.FailedByErrorCode["ERR01"] != 2 {
			t.Errorf("expected 2 failed ERR01, got %d", stats.FailedByErrorCode["ERR01"])
		}
	})
}
