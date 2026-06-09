# History Service на Go

Высокопроизводительный микросервис на языке Go для хранения и управления историей генераций баркодов. Проект разработан с использованием **Clean Architecture (Чистая архитектура)** в стиле BFF сервиса и заменяет медленный NestJS прототип.

## Стек технологий
* **Язык**: Go 1.25
* **БД**: PostgreSQL 15 & `database/sql` (драйвер `jackc/pgx/v5`)
* **HTTP роутер**: Gin framework (с настраиваемым CORS)
* **Message Broker**: Kafka (`segmentio/kafka-go`)
* **Безопасность**: JWT (валидация), Service API Key, **Rate Limiting** (100 req/sec на пользователя)
* **Документация**: Swagger/OpenAPI (через Swaggo)

---

## Архитектура проекта (Clean Architecture)
* `cmd/server/main.go` — точка входа, инициализирует порты, адаптеры, запускает graceful shutdown.
* `internal/domain` — чистые доменные модели (`GeneratedItem`, `BatchHistory`, `FailedGeneration`, `Filter`, `Stats`).
* `internal/ports/ports.go` — интерфейсы портов для репозиториев бд и Kafka-паблишера.
* `internal/adapters` — реализация инфраструктурных адаптеров.
* `internal/usecase` — бизнес-логика (сервисы истории, крона-очистки, **DLQ Monitor**).
* `internal/transport/http` — http хендлеры, middleware авторизации и лимитирования.
* `docs/` — автоматически генерируемая документация Swagger.

---

## API Документация
Запущенный сервис предоставляет интерактивную документацию Swagger UI:
* **URL**: `http://localhost:6001/swagger/index.html`

---

## Основные возможности и соответствие ТЗ
1. **P0: Исправлен баг инверсии `canEdit`** (п.7.5.1 ТЗ) — Метод возвращает `edits_used < edits_limit`.
2. **P0: CORS & Security** — Поддержка `x-internal-api-key` и Rate Limiter (защита от DDoS).
3. **P1: Реализован Soft Delete** (п.7.1 ТЗ).
4. **P1: Полнотекстовый поиск** — Оптимизирован через `pg_trgm` GIN-индекс для поля `fields`.
5. **п.10.1 ТЗ: Мониторинг** — Prometheus метрики на `/metrics`.
6. **п.13.7 ТЗ: DLQ Management** — Эндпоинты управления и фоновый мониторинг глубины очереди (alert при >100).
7. **п.5.3 ТЗ: Bulk Stats** — Выделенный эндпоинт статистики батча `/api/v1/history/bulk/:batchId/stats`.
8. **Внутренний API** — Специальные маршруты для BFF с доступом по `ServiceKey`.

---

## Запуск в Docker

Для сборки и запуска всего окружения (History Service + PostgreSQL + Kafka) выполните:

```bash
docker-compose up -d --build
```


База данных инициализируется автоматически скриптом `migrations/init.sql`.

---

## Запуск в локальном режиме

1. Укажите переменные окружения:
   ```bash
   $env:PORT="6001"
   $env:DATABASE_URL="postgres://postgres:postgres@localhost:5432/history"
   $env:JWT_ACCESS_SECRET="your-32-chars-shared-jwt-access-secret"
   $env:SERVICE_KEY="bff-to-history-internal-api-key-98765"
   $env:KAFKA_BROKERS="localhost:9092"
   ```

2. Запустите проект:
   ```bash
   go run cmd/server/main.go
   ```
