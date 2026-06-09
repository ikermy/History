-- Скрипт инициализации PostgreSQL базы данных для History Service

CREATE TABLE IF NOT EXISTS barcodes (
    id VARCHAR(50) PRIMARY KEY,
    barcode_url TEXT NOT NULL,
    item_type VARCHAR(50) NOT NULL,
    source VARCHAR(50) NOT NULL,
    revision VARCHAR(50),
    batch_id VARCHAR(50),
    fields JSONB,
    billing JSONB,
    edits_used INT DEFAULT 0,
    edits_limit INT DEFAULT 1,
    user_id VARCHAR(50) NOT NULL,
    expires_at TIMESTAMP,
    deleted_at TIMESTAMP,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

-- Индексы для оптимизации
CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE INDEX IF NOT EXISTS idx_barcodes_fields_trgm ON barcodes USING GIN ((fields::text) gin_trgm_ops);
CREATE INDEX IF NOT EXISTS idx_barcodes_user_id ON barcodes(user_id) WHERE deleted_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_barcodes_created_at ON barcodes(created_at);
CREATE INDEX IF NOT EXISTS idx_barcodes_item_type ON barcodes(item_type);
CREATE INDEX IF NOT EXISTS idx_barcodes_revision ON barcodes(revision); -- (п.11.1 ТЗ)
CREATE INDEX IF NOT EXISTS idx_barcodes_expires ON barcodes(expires_at); -- (п.11.1 ТЗ)
CREATE INDEX IF NOT EXISTS idx_barcodes_fields_gin ON barcodes USING GIN (fields);

CREATE TABLE IF NOT EXISTS batch_history (
    batch_id VARCHAR(50) PRIMARY KEY,
    user_id VARCHAR(50) NOT NULL,
    requested INT NOT NULL DEFAULT 0,
    approved INT NOT NULL DEFAULT 0,
    generated INT NOT NULL DEFAULT 0,
    failed INT NOT NULL DEFAULT 0,
    status VARCHAR(50) NOT NULL DEFAULT 'PENDING',
    total_charged INT NOT NULL DEFAULT 0,
    total_released INT NOT NULL DEFAULT 0,
    started_at TIMESTAMP,
    completed_at TIMESTAMP,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_batch_history_user_id ON batch_history(user_id);

CREATE TABLE IF NOT EXISTS failed_generations (
    id VARCHAR(50) PRIMARY KEY,
    user_id VARCHAR(50) NOT NULL,
    revision VARCHAR(50),
    error_code VARCHAR(100) NOT NULL,
    error_message TEXT NOT NULL,
    expires_at TIMESTAMP,
    created_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_failed_generations_user_id ON failed_generations(user_id);
CREATE INDEX IF NOT EXISTS idx_failed_generations_created_at ON failed_generations(created_at);

-- DLQ Table (п.13.7 ТЗ)
CREATE TABLE IF NOT EXISTS dlq_messages (
    id SERIAL PRIMARY KEY,
    original_topic VARCHAR(100) NOT NULL,
    payload BYTEA NOT NULL,
    error_message TEXT NOT NULL,
    retry_count INT DEFAULT 0,
    timestamp TIMESTAMP NOT NULL DEFAULT NOW(),
    next_retry_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_dlq_messages_next_retry ON dlq_messages(next_retry_at);
